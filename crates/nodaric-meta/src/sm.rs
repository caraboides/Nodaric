//! Die Shard-State-Machine: Objekt-Metadaten als redb-Zeilen unter dem
//! Gruppen-Präfix, konsens-geführt über eine eigene OpenRaft-Gruppe pro Shard.
//!
//! Zeilenlayout (geteilte `SM_TABLE`): Schluessel = Gruppe (8 B BE) ++ MetaKey,
//! Wert = Version (8 B BE, = Index des committeten Log-Eintrags) ++ Objektbytes.
//! Der angewandte Zeiger (`last_applied`, `last_membership`) liegt als
//! Mini-JSON in einer eigenen Tabelle (`SM_STATE_TABLE`, Schluessel = reines
//! Gruppen-Präfix), damit die Datenbereich-Iteration (Snapshot, `list`) nur
//! Objektzeilen sieht. Haltbarkeit wie überall im Plan: alle Zeilen-Änderungen
//! EINER apply-Batch + Marker in EINEM `redb`-Tx; `tx.commit()` (fsync) vor der
//! Antwort an den Client.

use std::fmt;
use std::io;
use std::ops::Bound;
use std::sync::Arc;

use futures::stream::TryStreamExt;
use futures::StreamExt;
use nodaric_raftbase::{GroupId, NodeId, NodeInfo, SnapshotBytes};
use nodaric_store::{group_bounds, group_key, Store, SM_TABLE};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, OptionalSend, Raft, StoredMembership};
use redb::{ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

openraft::declare_raft_types!(
    /// Eine Meta-Shard-Gruppe: 16-Byte-`NodeId`, Kommando = Put/Delete.
    pub MetaTypeConfig:
        NodeId = NodeId,
        Node = NodeInfo,
        D = MetaCmd,
        R = MetaResp,
);

/// `Raft`-Alias dieser Gruppe (Form wie `ConfigRaft` in nodaric-config).
pub type MetaRaft = Raft<MetaTypeConfig, MetaStateMachine>;

/// Marker-Zeile pro Gruppe: die JSON {last_applied, last_membership, counters}
/// -Zeile, die der State-Machine beim Start liest (Analogon zur `STATE`-Zeile
/// der Config-Gruppe, aber eigene Tabelle, damit `SM_TABLE` reine Daten enthält).
pub const SM_STATE_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("meta_sm_state");

/// Kommando einer Meta-Shard-Gruppe. Der Schlüssel ist das kodierte MetaKey
/// (`bucket ++ [0] ++ pfad`, Task 9); für die SM ist es opakes Material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum MetaCmd {
    #[error("Put({})", String::from_utf8_lossy(key))]
    Put { key: Vec<u8>, value: Vec<u8> },
    #[error("Delete({})", String::from_utf8_lossy(key))]
    Delete { key: Vec<u8> },
}

/// Antwort auf jeden client_write: `version` = Index des angewandten Log-Eintrags
/// (Konvention wie in nodaric-config: Log-Index als Versionsnummer), `existed` =
/// ob der Schlüssel vorher vorhanden war (Put: ersetzt, Delete: wirklich geloescht).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaResp {
    pub version: u64,
    pub existed: bool,
}

impl MetaResp {
    fn for_log(log_index: u64) -> Self {
        Self {
            version: log_index,
            existed: false,
        }
    }
}

impl fmt::Display for MetaResp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "version={} existed={}", self.version, self.existed)
    }
}

/// Gelesener Objekt-Wert: Versions-Index plus Nutzbytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaValue {
    pub version: u64,
    pub value: Vec<u8>,
}

/// Ein Treffer aus `list` (Schlüssel + Wert mit Version).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub key: Vec<u8>,
    pub version: u64,
    pub value: Vec<u8>,
}

#[derive(Debug, Default)]
struct SmInner {
    last_applied: Option<LogIdOf<MetaTypeConfig>>,
    last_membership: StoredMembershipOf<MetaTypeConfig>,
    /// Zähler dieser Gruppe (Task 12); wird im selben Apply-Tx wie die
    /// Datenzeilen in der Marker-Zeile haltbar.
    counters: SmCounters,
    /// Zuletzt gebaut/instalierte Snapshot-Daten (RAM-Cache). Nach Restart ist
    /// er leer; `get_current_snapshot` baut den Snapshot dann faul aus redb
    /// nach (kein persistierter Snapshot-Zeiger — fuer Task 13/18 genuegt der
    /// Nachbau, sonst auf Dateiablage hochziehen).
    snapshot: Option<(SnapshotMetaOf<MetaTypeConfig>, Vec<u8>)>,
}

/// Gruppen-Zaehler fuer den Planner (Task 12, Spec §6 Auto-Split-Eingaben).
/// Haltbarkeit: dieselbe Marker-Zeile wie `last_applied` (ein Tx pro Batch),
/// Replikationsgleichheit: alle Replikate wenden dieselben Entries an, der
/// Stand auf allen ist identisch. `size_bytes` ist die AKTUELLE Speichergroesse
/// (Summe key.len()+value.len() ueber die Zeilen), `writes_total` die
/// kumulative Zahl angewandter Put+Delete-Kommandos.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SmCounters {
    #[serde(default)]
    pub writes_total: u64,
    #[serde(default)]
    pub size_bytes: u64,
}

/// Persistierte Marker-Zeile des angewandten Zustands.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
struct SmPersist {
    last_applied: Option<LogIdOf<MetaTypeConfig>>,
    last_membership: StoredMembershipOf<MetaTypeConfig>,
    #[serde(default)]
    counters: SmCounters,
}

/// Die persistierte State-Machine einer Meta-Shard-Gruppe.
#[derive(Clone)]
pub struct MetaStateMachine {
    store: Arc<Store>,
    group: GroupId,
    inner: Arc<tokio::sync::Mutex<SmInner>>,
    /// Quiesce-Gate (Task 13, Split Teil A).
    gate: QuiesceGate,
}

/// Quiesce-Gate einer Gruppe (Task 13): `Some((w, expires))` parkt am Apply-Kopf
/// jeden Batch, dessen ERSTER Eintrag ueber `w` liegt — Batches, die schon
/// laufen oder bei `<= w` starten, laufen ganz durch (straddle: der
/// applied-Zeiger darf ueber den Watermark hinausschiessen; die rechte Gruppe
/// wird spaeter aus dem Snapshot am stabilen applied-Punkt geimpft, nicht aus
/// der Watermark-Zahl). `None` = offen. Das Parken geschieht OHNE inneres
/// Mutex und OHNE Writer-Tx, deshalb laufen Reads (`get`/`list`), Stats und
/// Snapshot-Bau waehrend des Quiesce weiter. Geteilte Klemme: der Clone der
/// SM (und damit die Route auf jedem Knoten, der die Gruppe hostet) schaltet
/// dasselbe Gate — Quiesce muss auf ALLEN Replikaten gesetzt werden, damit
/// bei Fuehrungswechsel im Fenster kein ungegatester Nachfolger acken kann.
///
/// Task 14 (Haertung gegen den T13-Rest „rollback-POST-Fehler -> Gate bleibt
/// zu"): das Gate traegt eine ABLAUFFRIST. Laeuft sie ab, entlaesst sich das
/// Gate selbst (warn) und die Writes fliessen weiter — ein Quiesce war nie
/// dafuer gedacht, einen lebenden Treiber zu ueberleben. Sicherheit: die
/// Auto-Entlassung oeffnet das Crash-Fenster erneut, aber der Witness-Check
/// des Commits (`applied > stable => re-prepare`, split.rs) schliesst es vor
/// jedem Map-COMMIT wieder — eine geackte Schreibung ueber dem Impfpunkt wird
/// nie blind committet.
#[derive(Clone)]
pub struct QuiesceGate {
    tx: Arc<tokio::sync::watch::Sender<Option<(u64, tokio::time::Instant)>>>,
}

/// Standard-Ablauffrist eines Gates (Task 14 Backstop). Deutlich ueber einem
/// normalen Prepare+Commit-Durchlauf (~2–6 s), weit unter menschlicher
/// Reaktionszeit — ein hängengebliebener Treiber blockiert die Gruppe nicht
/// dauerhaft.
pub const GATE_TTL: std::time::Duration = std::time::Duration::from_secs(10);

impl Default for QuiesceGate {
    fn default() -> Self {
        Self {
            tx: Arc::new(tokio::sync::watch::channel(None).0),
        }
    }
}

impl QuiesceGate {
    /// Gate schliessen: neue Batches mit Start > `watermark` parken bis zum
    /// Release oder bis die Standard-TTL ablaeuft (Auto-Release mit warn).
    pub fn quiesce(&self, watermark: u64) {
        self.quiesce_ttl(watermark, GATE_TTL);
    }

    /// Gate mit ausdruecklicher Frist schliessen (Test-Seam der
    /// Quiesce-Route: `ttl_ms`; der Treiber nutzt die Standard-TTL).
    pub fn quiesce_ttl(&self, watermark: u64, ttl: std::time::Duration) {
        let expires = tokio::time::Instant::now() + ttl;
        self.tx.send_replace(Some((watermark, expires)));
    }

    /// Gate oeffnen: geparkte Batches laufen in Order ab.
    pub fn resume(&self) {
        self.tx.send_replace(None);
    }

    pub fn is_gated(&self) -> bool {
        self.tx.borrow().is_some()
    }

    fn subscribe(&self) -> tokio::sync::watch::Receiver<Option<(u64, tokio::time::Instant)>> {
        self.tx.subscribe()
    }
}

pub type SnapshotData = SnapshotBytes;

fn io_err<E: fmt::Display>(e: E) -> io::Error {
    io::Error::other(e.to_string())
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Oeffnet eine Lesetabelle; eine fehlende Tabelle (frische DB) bedeutet leer.
type ReadOnlyRows = redb::ReadOnlyTable<&'static [u8], &'static [u8]>;

fn read_table(
    rx: &redb::ReadTransaction,
    def: TableDefinition<'_, &[u8], &[u8]>,
) -> Result<Option<ReadOnlyRows>, io::Error> {
    match rx.open_table(def) {
        Ok(t) => Ok(Some(t)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(io_err(e)),
    }
}

/// Wertbytes einer Zeile: Version (8 B BE) ++ Objektbytes.
fn encode_row_value(version: u64, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + value.len());
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(value);
    out
}

fn decode_row_value(bytes: &[u8]) -> Result<MetaValue, io::Error> {
    let version = bytes
        .get(..8)
        .and_then(|b| TryInto::<[u8; 8]>::try_into(b).ok())
        .ok_or_else(|| invalid_data("SM-Zeile zu kurz fuer Versions-Präfix"))?;
    Ok(MetaValue {
        version: u64::from_be_bytes(version),
        value: bytes[8..].to_vec(),
    })
}

/// (start inklusiv, ende exklusiv) einer Gruppe als redb-Reichweite.
fn group_bounds_ref<'a>(
    start: &'a [u8],
    end: &'a Option<Vec<u8>>,
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    (
        Bound::Included(start),
        match end {
            Some(e) => Bound::Excluded(e.as_slice()),
            None => Bound::Unbounded,
        },
    )
}

impl MetaStateMachine {
    /// Oeffnet die SM über die geteilte Datenbank und liest den persistierten
    /// angewandten Zeiger (fehlende Marker-Zeile = frische Gruppe).
    pub fn open(store: Arc<Store>, group: GroupId) -> Result<Self, io::Error> {
        let inner = load_persisted(&store, group)?;
        Ok(Self {
            store,
            group,
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            gate: QuiesceGate::default(),
        })
    }

    /// Das Quiesce-Gate dieser Gruppe (Task 13): teilen alle Klone dieser SM.
    pub fn gate(&self) -> QuiesceGate {
        self.gate.clone()
    }

    /// Punkt-Lesehilfe (Task 9): aktueller Wert + Version eines Schlüssels.
    pub fn get(&self, key: &[u8]) -> Result<Option<MetaValue>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, SM_TABLE)? else {
            return Ok(None);
        };
        let row_key = group_key(self.group.0, key);
        match table.get(&row_key[..]).map_err(io_err)? {
            Some(g) => decode_row_value(g.value()).map(Some),
            None => Ok(None),
        }
    }

    /// Sortierter Präfix-Scan (Task 10): Schlüssel mit `prefix`, streng nach
    /// `start_after`, hoechstens `limit` Treffer (Limit am Scan, nicht danach).
    /// Die SM bleibt roh — Delimiter/Cursor-Semantik sitzen im API-Merge
    /// (`api::merge_list`), nicht hier.
    pub fn list(
        &self,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<ListEntry>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, SM_TABLE)? else {
            return Ok(Vec::new());
        };
        let (_gstart, gend) = group_bounds(self.group.0);
        // Cursor: start_after exklusiv, aber nie unterhalb des Präfix-Anfangs.
        let lo_key = match start_after {
            Some(after) if after >= prefix => group_key(self.group.0, after),
            _ => group_key(self.group.0, prefix),
        };
        let after_used = matches!(start_after, Some(a) if a >= prefix);
        let low = if after_used {
            Bound::Excluded(lo_key.as_slice())
        } else {
            Bound::Included(lo_key.as_slice())
        };
        let high = match gend.as_deref() {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        let mut out = Vec::new();
        let mut iter = table.range::<&[u8]>((low, high)).map_err(io_err)?;
        while let Some((k, v)) = iter.next().transpose().map_err(io_err)? {
            if out.len() >= limit {
                break; // Limit am Scan, nicht nachtraeglich
            }
            let inner_key = &k.value()[8..];
            if !inner_key.starts_with(prefix) {
                break; // sortiert: Präfix-Fenster verlassen
            }
            let value = decode_row_value(v.value())?;
            out.push(ListEntry {
                key: inner_key.to_vec(),
                version: value.version,
                value: value.value,
            });
        }
        Ok(out)
    }

    /// Wendet ein Kommando auf eine offene Schreibtransaktion an und liefert die
    /// Antwort (Versionsnummer = Log-Index). Ein Batch-`apply` und die Tests
    /// nutzen genau diesen Schritt. Die Zaehler (Task 12) laufen HIER mit —
    /// derselbe Tx wie die Zeilen, also dauerhaft mit der Schreibung verwurzelt.
    /// Exaktheit: `size_bytes` bleibt stets die Summe `key.len()+value.len()`
    /// ueber die vorhandenen Zeilen — beim Ueberschreiben werden die ALTEN
    /// Wertbytes abgezogen, ein Delete mindert nur bei vorhandener Zeile.
    fn exec(
        tx: &mut redb::WriteTransaction,
        group: GroupId,
        log_index: u64,
        cmd: &MetaCmd,
        counters: &mut SmCounters,
    ) -> Result<MetaResp, io::Error> {
        let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
        counters.writes_total += 1;
        match cmd {
            MetaCmd::Put { key, value } => {
                let row_key = group_key(group.0, key);
                // Alte Wertlaenge (ohne Versions-Praefix) holen; das Guard
                // faellt am Ende des Ausdrucks, ehe `insert` mutable braucht.
                let old = table
                    .get(&row_key[..])
                    .map_err(io_err)?
                    .map(|g| g.value().len().saturating_sub(8) as u64);
                let encoded = encode_row_value(log_index, value);
                table
                    .insert(&row_key[..], encoded.as_slice())
                    .map_err(io_err)?;
                match old {
                    None => counters.size_bytes += key.len() as u64 + value.len() as u64,
                    Some(o) => {
                        counters.size_bytes = counters
                            .size_bytes
                            .saturating_sub(o)
                            .saturating_add(value.len() as u64)
                    }
                }
                Ok(MetaResp {
                    version: log_index,
                    existed: old.is_some(),
                })
            }
            MetaCmd::Delete { key } => {
                let row_key = group_key(group.0, key);
                let removed = table
                    .remove(&row_key[..])
                    .map_err(io_err)?
                    .map(|g| g.value().len().saturating_sub(8) as u64);
                if let Some(o) = removed {
                    counters.size_bytes = counters.size_bytes.saturating_sub(key.len() as u64 + o);
                }
                Ok(MetaResp {
                    version: log_index,
                    existed: removed.is_some(),
                })
            }
        }
    }

    /// Schreibt die Marker-Zeile (last_applied + last_membership + Zaehler) in
    /// eine offene Transaktion; Commit (fsync) uebernimmt der Aufrufer.
    fn write_marker(
        tx: &mut redb::WriteTransaction,
        group: GroupId,
        inner: &SmInner,
    ) -> Result<(), io::Error> {
        let json = serde_json::to_vec(&SmPersist {
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            counters: inner.counters,
        })
        .map_err(io_err)?;
        let key = group_bounds(group.0).0;
        let mut table = tx.open_table(SM_STATE_TABLE).map_err(io_err)?;
        table.insert(&key[..], json.as_slice()).map_err(io_err)?;
        Ok(())
    }

    /// Zählerstand dieser Gruppe von Platte (Marker-Zeile) — Lesequelle der
    /// Stats-Route (Task 12); fehlt die Zeile (nie angewandt): Nullen.
    pub fn counters(&self) -> Result<SmCounters, io::Error> {
        read_counters(&self.store, self.group)
    }

    /// Snapshot des aktuellen persistierten Stands als (Meta, Datenbytes).
    /// Task 13: angebbar am SM-Klon DIREKT (Split-Snapshot-Route), weil der
    /// Apply-Worker waehrend des Quiesce geparkt ist und der
    /// `with_state_machine`-Kanal dahinter haengt. Holt sich das innere Mutex
    /// kurz — der parked `apply` haelt es nicht.
    pub async fn snapshot_now(
        &self,
    ) -> Result<(SnapshotMetaOf<MetaTypeConfig>, Vec<u8>), io::Error> {
        let mut inner = self.inner.lock().await;
        // Datenstand = zuletzt committeter (und fsyncter) Apply-Durchlauf.
        let rx = self.store.reader().map_err(io_err)?;
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        if let Some(table) = read_table(&rx, SM_TABLE)? {
            let (start, end) = group_bounds(self.group.0);
            let mut iter = table
                .range::<&[u8]>(group_bounds_ref(&start, &end))
                .map_err(io_err)?;
            while let Some((k, v)) = iter.next().transpose().map_err(io_err)? {
                rows.push((k.value()[8..].to_vec(), v.value().to_vec()));
            }
        }
        drop(rx);
        let last_applied = inner
            .last_applied
            .as_ref()
            .map(|id| id.index())
            .unwrap_or(0);
        let data = encode_snapshot(&rows, last_applied, inner.counters.writes_total)?;
        let meta = SnapshotMetaOf::<MetaTypeConfig> {
            last_log_id: inner.last_applied,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some((meta.clone(), data.clone()));
        Ok((meta, data))
    }

    /// Split-Filter (Task 13, Spec §5): Mutter-Snapshot streng parsen (T7-
    /// Regel — defekt => `InvalidData`, nie ein halbes Bild), Zeilen
    /// `>= split_key` behalten, Format unveraendert (gleiche Trailler) neu
    /// kodieren. Reine Funktion ohne Zustandsaenderung; die Atomaritaet des
    /// Installs traegt der gestrenge Parse-vor-Schreib in `install_snapshot`.
    pub fn filter_snapshot(data: &[u8], split_key: &[u8]) -> Result<Vec<u8>, io::Error> {
        let (rows, trailer_applied, writes_total) = parse_snapshot(data)?;
        let kept: Vec<(Vec<u8>, Vec<u8>)> = rows
            .into_iter()
            .filter(|(key, _)| key.as_slice() >= split_key)
            .collect();
        encode_snapshot(&kept, trailer_applied, writes_total)
    }

    /// Median-Split-Key (Task 16, Spec §6): der EXAKTE Schluessel-Median
    /// dieser Gruppe innerhalb der Shard-Range `[start, end)` — zwei Paelle
    /// ueber den sortierten Scan (Werte werden nie entkodiert, O(1)
    /// Rueckhalt): Pass 1 zaehlt, Pass 2 behaelt nur den Schluessel am Index
    /// `count / 2` (bei gerader Zahl die OBERE Mitte — Contract wie bisher:
    /// n=5 -> Index 2, n=6 -> Index 3). Beide Kinder sind nicht-leer und der
    /// Schnitt ist balanciert, egal wie die Zeilen ueber die Range liegen
    /// (Review I1: ein first-N-Fenster hätte bei KB-Zeilen schon bei ~10k
    /// Zeilen — laengst unter 64 MiB — einen linksschiefen Median geliefert).
    /// Unter zwei verschiedenen Schluesseln in der Range -> `None`
    /// (degeneriert: ein Kind waere leer — der Planner darf nicht splitten).
    /// Die Range-Grenze haelt Mutter-Residuen jenseits der committeten Range
    /// (T14-Superset) aussen vor: ein Split-Key aus dem Residuum
    /// waere ausserhalb `[start, end)` und von `compute_plan` verworfen.
    ///
    /// shortcut: O(2n) Schluessel-Iterationen je Split-Entscheidung, der
    /// Speicher waechst nicht mit n — fuer Shards bis zur Groessenschwelle
    /// (~64 MiB, bei KB-Zeilen bis ~64k Schluessel) billig; erst bei
    /// deutlich groesseren Gruppen auf persistenten Zaehler oder
    /// Counter-Suche hochziehen.
    pub fn median_key(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Result<Option<Vec<u8>>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, SM_TABLE)? else {
            return Ok(None);
        };
        let (gstart, gend) = group_bounds(self.group.0);
        let high = match gend.as_deref() {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        let range = (Bound::Included(gstart.as_slice()), high);
        // Pass 1: nur zaehlen — Range-Semantik wie im Einzelscan zuvor
        // (sortiert, Abbruch am Range-Ende).
        let mut count = 0usize;
        {
            let mut iter = table.range::<&[u8]>(range).map_err(io_err)?;
            while let Some((k, _)) = iter.next().transpose().map_err(io_err)? {
                let inner = &k.value()[8..];
                if inner < start {
                    continue;
                }
                if end.is_some_and(|e| inner >= e) {
                    break; // sortiert: Range verlassen
                }
                count += 1;
            }
        }
        if count < 2 {
            return Ok(None);
        }
        // Pass 2: nur der mittlere Schluessel. Ein `None` am Ende ist
        // unerreichbar (der Zaehler hat Index count/2 garantiert passiert).
        let want = count / 2;
        let mut seen = 0usize;
        let mut iter = table.range::<&[u8]>(range).map_err(io_err)?;
        while let Some((k, _)) = iter.next().transpose().map_err(io_err)? {
            let inner = &k.value()[8..];
            if inner < start {
                continue;
            }
            if end.is_some_and(|e| inner >= e) {
                break;
            }
            if seen == want {
                return Ok(Some(inner.to_vec()));
            }
            seen += 1;
        }
        Ok(None)
    }
}

/// Die Marker-Zeile einer Gruppe lesen (None = nie angewandt).
fn load_persist_row(store: &Store, group: GroupId) -> Result<Option<SmPersist>, io::Error> {
    let rx = store.reader().map_err(io_err)?;
    let Some(table) = read_table(&rx, SM_STATE_TABLE)? else {
        return Ok(None);
    };
    let key = group_bounds(group.0).0;
    let Some(json) = table
        .get(&key[..])
        .map_err(io_err)?
        .map(|v| v.value().to_vec())
    else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&json).map_err(io_err)?))
}

/// Zählerstand einer Gruppe direkt von Platte (Marker-Zeile, Task 12).
pub fn read_counters(store: &Store, group: GroupId) -> Result<SmCounters, io::Error> {
    Ok(load_persist_row(store, group)?
        .map(|p| p.counters)
        .unwrap_or_default())
}

fn load_persisted(store: &Store, group: GroupId) -> Result<SmInner, io::Error> {
    Ok(match load_persist_row(store, group)? {
        Some(persist) => SmInner {
            last_applied: persist.last_applied,
            last_membership: persist.last_membership,
            counters: persist.counters,
            snapshot: None,
        },
        None => SmInner::default(),
    })
}

/// Snapshot-Kodierung: u64 BE Anzahl, dann je (u32 BE klen, key, u32 BE vlen,
/// wertbytes inkl. Versions-Präfix), Abschluss u64 BE last_applied (Index)
/// ++ u64 BE writes_total (Task-12-Zaehler — nach Log-Purge gibt es keine
/// Replay-Quelle mehr, also muss der Snapshot ihn traegen; size_bytes wird am
/// Install aus den Zeilen nachgerechnet und ist damit immer exakt).
fn encode_snapshot(
    rows: &[(Vec<u8>, Vec<u8>)],
    last_applied: u64,
    writes_total: u64,
) -> Result<Vec<u8>, io::Error> {
    let mut out = Vec::new();
    out.extend_from_slice(&(rows.len() as u64).to_be_bytes());
    for (key, value) in rows {
        let klen = u32::try_from(key.len()).map_err(io_err)?;
        let vlen = u32::try_from(value.len()).map_err(io_err)?;
        out.extend_from_slice(&klen.to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(&vlen.to_be_bytes());
        out.extend_from_slice(value);
    }
    out.extend_from_slice(&last_applied.to_be_bytes());
    out.extend_from_slice(&writes_total.to_be_bytes());
    Ok(out)
}

/// Strenger Parser: jeder Strukturen-Fehler (abgeschnitten, muell, Anhang) wird
/// `InvalidData`, BEOR das Ziel angefasst wird. Die Trailler-Last-Applied wird
/// gelesen (Format), der massgebliche Zeiger kommt aus der Snapshot-Metazeile.
/// Rueckgabe: (Zeilen, Trailler-Last-Applied, writes_total aus dem Trailler).
type SnapshotRows = Vec<(Vec<u8>, Vec<u8>)>;

fn parse_snapshot(data: &[u8]) -> Result<(SnapshotRows, u64, u64), io::Error> {
    let mut cur = SnapshotCursor::new(data);
    let count = cur.u64()?;
    let mut rows = Vec::new();
    for _ in 0..count {
        let key = cur.bytes_u32()?;
        let value = cur.bytes_u32()?;
        rows.push((key, value));
    }
    let trailer_applied = cur.u64()?;
    let writes_total = cur.u64()?;
    if !cur.done() {
        return Err(invalid_data("Snapshot: Anhang nach Trailler"));
    }
    Ok((rows, trailer_applied, writes_total))
}

struct SnapshotCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> SnapshotCursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], io::Error> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|e| *e <= self.data.len())
            .ok_or_else(|| invalid_data("Snapshot abgeschnitten"))?;
        let out = &self.data[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u64(&mut self) -> Result<u64, io::Error> {
        let b: [u8; 8] = self.take(8)?.try_into().unwrap();
        Ok(u64::from_be_bytes(b))
    }

    fn u32(&mut self) -> Result<u32, io::Error> {
        let b: [u8; 4] = self.take(4)?.try_into().unwrap();
        Ok(u32::from_be_bytes(b))
    }

    fn bytes_u32(&mut self) -> Result<Vec<u8>, io::Error> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn done(&self) -> bool {
        self.pos == self.data.len()
    }
}

impl RaftSnapshotBuilder<MetaTypeConfig> for MetaStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<MetaTypeConfig, SnapshotData>, io::Error> {
        let (meta, data) = self.snapshot_now().await?;
        Ok(SnapshotOf::<MetaTypeConfig, SnapshotData> {
            meta,
            snapshot: SnapshotBytes::new(data),
        })
    }
}

impl RaftStateMachine<MetaTypeConfig> for MetaStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<MetaTypeConfig>>,
            StoredMembershipOf<MetaTypeConfig>,
        ),
        io::Error,
    > {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<MetaTypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        // Quiesce-Gate VOR Mutex und Writer-Tx (Task 13): der erste Eintrag
        // entscheidet. Batches mit Start <= Watermark laufen ganz durch
        // (straddle — applied darf ueber den Watermark schiessen; geimpft wird
        // die rechte Gruppe aus dem Snapshot am stabilen Punkt, nicht aus der
        // Watermark-Zahl). Batches mit Start > Watermark parken hier, bis das
        // Gate sich oeffnet: ohne Mutex, ohne Tx — Reads, Stats und
        // Snapshot-Bau bleiben moeglich, und der Worker haelt die Entries im
        // Aufruf (nichts geht verloren, der Nachlauf bleibt in Order, weil
        // openraft die Apply-Kommandos sequenziell speist). Task 14: die
        // Park-Schleife respektiert die Gate-TTL — Ablauf => Auto-Release mit
        // warn (der Witness-Check des Commits haelt die Korrektur bereit).
        let mut rx = self.gate.subscribe();
        let mut head: Vec<EntryResponder<MetaTypeConfig>> = Vec::new();
        loop {
            let Some((watermark, expires)) = *rx.borrow_and_update() else {
                break; // offen
            };
            if head.is_empty() {
                match entries.try_next().await? {
                    None => break, // leerer Batch: nichts zu tun
                    Some(pair) => head.push(pair),
                }
            }
            if head[0].0.log_id().index() <= watermark {
                break; // straddle- oder unterhalb: Batch laeuft komplett
            }
            let now = tokio::time::Instant::now();
            if now >= expires {
                tracing::warn!(
                    "quiesce-gate {}: TTL abgelaufen — auto-release (wasser {watermark})",
                    self.group.0
                );
                self.gate.resume();
                break;
            }
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        break; // Absender gefallen: nicht fuer immer blockieren
                    }
                }
                _ = tokio::time::sleep_until(expires) => {}
            }
        }
        let batch = futures::stream::iter(head.into_iter().map(Ok)).chain(entries);
        let mut entries = Box::pin(batch);
        let mut inner = self.inner.lock().await;
        // Ein Tx pro Batch: alle Zeilen-Änderungen + Marker, fsync vor Antwort.
        let mut tx = self.store.writer().map_err(io_err)?;
        let mut responders = Vec::new();
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id();
            inner.last_applied = Some(log_id);
            let resp = match entry.payload {
                EntryPayload::Normal(cmd) => MetaStateMachine::exec(
                    &mut tx,
                    self.group,
                    log_id.index(),
                    &cmd,
                    &mut inner.counters,
                )?,
                EntryPayload::Membership(mem) => {
                    inner.last_membership = StoredMembership::new(Some(log_id), mem);
                    MetaResp::for_log(log_id.index())
                }
                EntryPayload::Blank => MetaResp::for_log(log_id.index()),
            };
            responders.push((responder, resp));
        }
        MetaStateMachine::write_marker(&mut tx, self.group, &inner)?;
        // fsync-before-reply: erst Commit (redb synct), dann den Client antworten.
        tx.commit().map_err(io_err)?;
        for (responder, resp) in responders {
            if let Some(responder) = responder {
                responder.send(resp);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<MetaTypeConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        // Streng parsen, BEV etwas geschrieben wird: defekter Snapshot = Fehler,
        // der bestehende Zustand bleibt unangetastet.
        let (rows, _trailer_applied, writes_total) = parse_snapshot(&data)?;
        // Task 12: size_bytes am Install aus den Zeilen nachgerechnet — exakt,
        // auch nach Log-Purge (keine Replay-Quelle). writes_total kommt aus dem
        // Trailler (Stand des Build-Knotens; identische Entries, also korrekt).
        let size_bytes = rows.iter().fold(0u64, |acc, (k, v)| {
            acc + k.len() as u64 + v.len().saturating_sub(8) as u64
        });
        let mut inner = self.inner.lock().await;
        let mut tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
            // ERSETZE den Gruppenbereich: alte Zeilen raus, Snapshot-Zeilen rein.
            let (start, end) = group_bounds(self.group.0);
            let stale: Vec<Vec<u8>> = table
                .range::<&[u8]>(group_bounds_ref(&start, &end))
                .map_err(io_err)?
                .map(|r| r.map(|(k, _)| k.value().to_vec()))
                .collect::<Result<_, _>>()
                .map_err(io_err)?;
            for k in stale {
                table.remove(&k[..]).map_err(io_err)?;
            }
            for (key, value) in &rows {
                let row_key = group_key(self.group.0, key);
                table
                    .insert(&row_key[..], value.as_slice())
                    .map_err(io_err)?;
            }
        }
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.counters = SmCounters {
            writes_total,
            size_bytes,
        };
        inner.snapshot = Some((meta.clone(), data));
        MetaStateMachine::write_marker(&mut tx, self.group, &inner)?;
        tx.commit().map_err(io_err)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<MetaTypeConfig, SnapshotData>>, io::Error> {
        let cached = self.inner.lock().await.snapshot.clone();
        if let Some((meta, data)) = cached {
            return Ok(Some(SnapshotOf::<MetaTypeConfig, SnapshotData> {
                meta,
                snapshot: SnapshotBytes::new(data),
            }));
        }
        // Cache-Fehlanzeige (Restart: RAM-Cache leer) -> faul aus redb nachbauen.
        // Ein None waere hier giftig: openraft 0.10.2 waehlt einen zurueckgebliebe-
        // nen Follower ohne Snapshot und ohne Log mit StorageError->Fatal aus dem
        // Haupt-Loop — die Gruppe waere tot. Kein verschachtelter Lock: das obere
        // Guard ist gefallen, ehe build_snapshot (wie ueblich) selbst lockt.
        self.build_snapshot().await.map(Some)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_raftbase::LogStore;
    use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
    use openraft::type_config::alias::EntryOf;
    use openraft::vote::RaftLeaderIdExt;
    use openraft::RaftTypeConfig;
    use tempfile::TempDir;

    fn test_store(dir: &TempDir) -> Arc<Store> {
        Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap())
    }

    fn leader(term: u64) -> <MetaTypeConfig as RaftTypeConfig>::LeaderId {
        <MetaTypeConfig as RaftTypeConfig>::LeaderId::new_committed(term, NodeId([7; 16]))
    }

    fn log_id(term: u64, index: u64) -> LogIdOf<MetaTypeConfig> {
        LogIdOf::<MetaTypeConfig>::new(leader(term), index)
    }

    fn put(key: &[u8], value: &[u8]) -> MetaCmd {
        MetaCmd::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        }
    }

    fn del(key: &[u8]) -> MetaCmd {
        MetaCmd::Delete { key: key.to_vec() }
    }

    async fn apply_batch(sm: &mut MetaStateMachine, term: u64, cmds: &[(u64, MetaCmd)]) {
        let items: Vec<Result<EntryResponder<MetaTypeConfig>, io::Error>> = cmds
            .iter()
            .map(|(index, cmd)| {
                let entry =
                    EntryOf::<MetaTypeConfig>::new_normal(log_id(term, *index), cmd.clone());
                Ok((entry, None))
            })
            .collect();
        sm.apply(futures::stream::iter(items)).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn apply_put_delete_order() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();

        apply_batch(
            &mut sm,
            1,
            &[
                (1, put(b"a", b"v1")),
                (2, put(b"a", b"v2")),
                (3, put(b"b", b"w")),
                (4, del(b"a")),
            ],
        )
        .await;

        // Version = Log-Index, monoton; die letzte Schreibung gewinnt.
        assert_eq!(sm.get(b"a").unwrap(), None, "Delete hat a entfernt");
        let b = sm.get(b"b").unwrap().expect("b vorhanden");
        assert_eq!((b.version, b.value.as_slice()), (3, &b"w"[..]));
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 4)),
            "applied-Zeiger = letzter Eintrag"
        );

        // existed-Semantik am reinen Apply-Schritt (uncommittet, eigene Tx).
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 5, &put(b"c", b"x"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (5, false), "neuer Schluessel");
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 6, &put(b"c", b"y"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (6, true), "Ueberschreiben");
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 7, &del(b"c"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (7, true), "Delete vorhanden");
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 8, &del(b"c"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (8, false), "Delete fehlend");
        // Zaehler am selben Schritt: 4 Writes, Groesse endet bei 0 (alle raus).
        assert_eq!((c.writes_total, c.size_bytes), (4, 0), "delta am exec");
        tx.abort().unwrap();
    }

    /// Task 12: die Zaehler laufen exakt mit — Put, Ueberschreiben (alte
    /// Zeilenbytes ABZIEHEN, nicht doppelt zaehlen), Delete vorhanden (Groesse
    /// schwindet), Delete fehlend (unveraendert, zaehlt trotzdem als Write) —
    /// und sie ueberleben einen Neustart ueber die Marker-Zeile.
    #[tokio::test(flavor = "multi_thread")]
    async fn counters_exact_through_put_delete_and_reload() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.redb");
        let store = Arc::new(Store::open(&path).unwrap());
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();
        apply_batch(
            &mut sm,
            1,
            &[
                (1, put(b"a", b"v1")),   // + (1+2) = 3
                (2, put(b"a", b"")),     // ueberschreibt: alte 2 Wertbytes raus -> 1
                (3, put(b"bb", b"xyz")), // + (2+3) = 6
                (4, del(b"a")),          // - (1+0) = 5
                (5, del(b"missing")),    // keine Groessen-Aenderung, Zaehlung +1
            ],
        )
        .await;
        let c = sm.counters().unwrap();
        assert_eq!(
            (c.size_bytes, c.writes_total),
            (5, 5),
            "size = Summe ueber Zeilen (bb: 2+3), writes = Put+Delete angewandt"
        );

        // Neustart: die Marker-Zeile traegt die Zaehler (derselbe Tx wie die
        // Datenzeilen), read_counters liest sie direkt von Platte.
        drop(sm);
        drop(store);
        let store = Arc::new(Store::open(&path).unwrap());
        assert_eq!(
            read_counters(&store, GroupId(1)).unwrap(),
            SmCounters {
                writes_total: 5,
                size_bytes: 5
            },
            "Marker-Reload traegt die Zaehler exakt"
        );
        let sm = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();
        assert_eq!(sm.counters().unwrap().size_bytes, 5);

        // Gruppe ohne Marker-Zeile (nie angewandt) = Null, kein Fehler.
        assert_eq!(
            read_counters(&store, GroupId(9)).unwrap(),
            SmCounters::default()
        );
    }

    /// Task 12: Snapshot-Bau/-Install traegt die Zaehler — `size_bytes` wird am
    /// Install aus den Zeilen EXAKT nachgerechnet (nach Log-Purge gibt es keine
    /// Replay-Quelle mehr), `writes_total` kommt im Trailler mit. Ein Install
    /// UEBERSCHREIBT eigene Zaehler des Ziels (wie die Zeilen), und die
    /// Zielgruppe zehlt danach ab dem Snapshot-Stand weiter.
    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_install_carries_counters() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(12)).unwrap();
        apply_batch(
            &mut a,
            1,
            &[(1, put(b"x", b"1")), (2, put(b"y", b"22")), (3, del(b"x"))],
        )
        .await;
        let ca = a.counters().unwrap();
        assert_eq!((ca.size_bytes, ca.writes_total), (3, 3));
        let snap = a.build_snapshot().await.unwrap();

        let mut b = MetaStateMachine::open(store.clone(), GroupId(13)).unwrap();
        apply_batch(
            &mut b,
            7,
            &[(100, put(b"old", b"junk")), (101, put(b"muell", b"xx"))],
        )
        .await;
        assert!(
            b.counters().unwrap().size_bytes > 3,
            "Muell zaehlt vorher mit"
        );
        b.install_snapshot(&snap.meta, snap.snapshot.clone())
            .await
            .unwrap();
        let cb = b.counters().unwrap();
        assert_eq!(
            (cb.size_bytes, cb.writes_total),
            (3, 3),
            "Install: size aus Snapshot-Zeilen exakt, writes aus dem Trailler"
        );

        // Weiterzaehlen ab Snapshot-Stand.
        apply_batch(&mut b, 7, &[(200, put(b"z", b"abc"))]).await;
        let cb = b.counters().unwrap();
        assert_eq!((cb.size_bytes, cb.writes_total), (7, 4));

        // Und der Stand liegt auf Platte (Marker im Install-/Apply-Tx):
        let sm = MetaStateMachine::open(store.clone(), GroupId(13)).unwrap();
        assert_eq!(
            (
                sm.counters().unwrap().size_bytes,
                sm.counters().unwrap().writes_total
            ),
            (7, 4),
            "Zaehler nach Reload persistent"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn build_then_install_snapshot_matches_state() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(10)).unwrap();
        apply_batch(
            &mut a,
            1,
            &[
                (1, put(b"bucket\x00key1", b"val1")),
                (2, put(&[0x00, 0xff, 0x01], &[0xf0, 0x00, 0x9c])),
                (3, put(b"z", b"")),
                (4, del(b"bucket\x00key1")),
                (5, put(b"\xff\xff", b"tail")),
            ],
        )
        .await;
        let snap = a.build_snapshot().await.unwrap();
        let data = snap.snapshot.clone().into_inner();

        let mut b = MetaStateMachine::open(store.clone(), GroupId(11)).unwrap();
        // B mit eigenem Muell fuellen — ein Install muss ihn ERSETZEN.
        apply_batch(&mut b, 7, &[(100, put(b"old", b"junk"))]).await;
        b.install_snapshot(&snap.meta, SnapshotBytes::new(data.clone()))
            .await
            .unwrap();

        for key in [&[0x00u8, 0xff, 0x01][..], b"z", b"\xff\xff"] {
            assert_eq!(
                b.get(key).unwrap(),
                a.get(key).unwrap(),
                "Snapshot-Schluessel gleich: {key:?}"
            );
        }
        assert_eq!(
            b.get(b"bucket\x00key1").unwrap(),
            None,
            "geloescht bleibt draussen"
        );
        assert_eq!(b.get(b"old").unwrap(), None, "Install ersetzt Zielzeilen");
        assert_eq!(b.list(b"", None, 100).unwrap().len(), 3);
        assert_eq!(
            b.applied_state().await.unwrap().0,
            snap.meta.last_log_id,
            "applied-Zeiger aus Snapshot-Meta"
        );

        // Defekter Snapshot (letztes Byte fehlt) -> Fehler, Zielzustand unangetastet.
        let mut truncated = data.clone();
        truncated.pop();
        let err = b
            .install_snapshot(&snap.meta, SnapshotBytes::new(truncated))
            .await
            .expect_err("abgeschnittener Snapshot muss ablehnen");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            b.list(b"", None, 100).unwrap().len(),
            3,
            "Zeilen bleiben stehen"
        );
        assert_eq!(b.applied_state().await.unwrap().0, snap.meta.last_log_id);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_roundtrip_empty_and_single_key() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        // Leerer Zustand: nur Anzahl + Trailler (last_applied, writes_total).
        let mut a = MetaStateMachine::open(store.clone(), GroupId(20)).unwrap();
        let snap = a.build_snapshot().await.unwrap();
        assert_eq!(snap.snapshot.clone().into_inner().len(), 24);
        let mut b = MetaStateMachine::open(store.clone(), GroupId(21)).unwrap();
        b.install_snapshot(&snap.meta, snap.snapshot.clone())
            .await
            .unwrap();
        assert!(b.list(b"", None, 10).unwrap().is_empty());
        assert_eq!(b.applied_state().await.unwrap().0, None);

        // Einzelschluessel mit leerem Wert.
        apply_batch(&mut a, 2, &[(1, put(b"k", b""))]).await;
        let snap2 = a.build_snapshot().await.unwrap();
        b.install_snapshot(&snap2.meta, snap2.snapshot.clone())
            .await
            .unwrap();
        let v = b.get(b"k").unwrap().expect("k vorhanden");
        assert_eq!((v.version, v.value.as_slice()), (1, &b""[..]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn restart_replays_committed_entries() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.redb");
        {
            let store = Arc::new(Store::open(&path).unwrap());
            let mut sm = MetaStateMachine::open(store.clone(), GroupId(3)).unwrap();
            let mut log = LogStore::<MetaTypeConfig>::new(store.clone(), GroupId(3));
            let entries: Vec<EntryOf<MetaTypeConfig>> = [
                (1u64, put(b"k1", b"eins")),
                (2, put(b"k2", b"zwei")),
                (3, del(b"k1")),
            ]
            .into_iter()
            .map(|(i, c)| EntryOf::<MetaTypeConfig>::new_normal(log_id(1, i), c))
            .collect();
            log.append(entries, IOFlushed::noop()).await.unwrap();
            log.save_committed(Some(log_id(1, 3))).await.unwrap();
            apply_batch(
                &mut sm,
                1,
                &[
                    (1, put(b"k1", b"eins")),
                    (2, put(b"k2", b"zwei")),
                    (3, del(b"k1")),
                ],
            )
            .await;
        }
        // Neustart: frische Store-Instanz auf derselben Datei.
        let store = Arc::new(Store::open(&path).unwrap());
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(3)).unwrap();
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 3)),
            "applied-Zeiger aus Marker-Zeile wiederhergestellt"
        );
        // LogStore sieht dieselbe Datei und denselben committed-Stand: Raft
        // wuerde nur Entries > applied replayen (hier: keine).
        let mut log = LogStore::<MetaTypeConfig>::new(store.clone(), GroupId(3));
        assert_eq!(
            log.read_committed().await.unwrap().as_ref(),
            Some(&log_id(1, 3))
        );
        assert_eq!(log.try_get_log_entries(0..10).await.unwrap().len(), 3);
        // Angewandte Werte sind unveraendert lesbar.
        assert_eq!(sm.get(b"k1").unwrap(), None);
        assert_eq!(sm.get(b"k2").unwrap().map(|v| v.version), Some(2));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn get_current_snapshot_rebuilds_after_restart() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.redb");
        let before;
        {
            let store = Arc::new(Store::open(&path).unwrap());
            let mut a = MetaStateMachine::open(store.clone(), GroupId(30)).unwrap();
            apply_batch(
                &mut a,
                1,
                &[
                    (1, put(b"k1", b"eins")),
                    (2, put(b"k2", b"zwei")),
                    (3, del(b"k1")),
                ],
            )
            .await;
            before = a.build_snapshot().await.unwrap();
        }
        // Neustart: RAM-Cache leer — get_current_snapshot muss faul aus redb
        // nachbauen (None waere fuer nachziehende Follower ein Gruppen-Konter).
        let store = Arc::new(Store::open(&path).unwrap());
        let mut a = MetaStateMachine::open(store.clone(), GroupId(30)).unwrap();
        let after = a
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("Snapshot wird nach Restart nachgebaut");
        assert_eq!(after.meta.last_log_id, before.meta.last_log_id);
        let rebuilt = after.snapshot.into_inner();
        assert_eq!(
            rebuilt,
            before.snapshot.clone().into_inner(),
            "Nachbau ist inhaltsgleich (Schluessel+Versionen)"
        );
        let rows = parse_snapshot(&rebuilt).unwrap().0;
        assert_eq!(
            rows.iter().map(|(k, _)| k.as_slice()).collect::<Vec<_>>(),
            vec![b"k2"],
            "k1 blieb geloescht, k2 mit Version aus Log-Index"
        );
        assert_eq!(a.get(b"k2").unwrap().map(|v| v.version), Some(2));
        // Nach dem Nachbau laufen Apply + erneuter Build weiter wie ueblich.
        apply_batch(&mut a, 2, &[(4, put(b"k3", b"drei"))]).await;
        let next = a.build_snapshot().await.unwrap();
        assert_eq!(next.meta.last_log_id.as_ref(), Some(&log_id(2, 4)));
        assert_eq!(
            parse_snapshot(&next.snapshot.into_inner()).unwrap().0.len(),
            2
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_isolation_meta_rows() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();
        let mut b = MetaStateMachine::open(store.clone(), GroupId(2)).unwrap();
        apply_batch(&mut a, 1, &[(1, put(b"k", b"in-a"))]).await;
        apply_batch(
            &mut b,
            1,
            &[(1, put(b"anderer", b"in-b")), (2, put(b"zweite", b"marke"))],
        )
        .await;

        assert_eq!(
            a.get(b"k").unwrap().map(|v| v.value),
            Some(b"in-a".to_vec())
        );
        assert_eq!(
            b.get(b"k").unwrap(),
            None,
            "Gruppe 2 sieht Gruppe-1-Zeile nicht"
        );
        assert_eq!(a.get(b"anderer").unwrap(), None);
        assert_eq!(a.list(b"", None, 10).unwrap().len(), 1);
        assert_eq!(b.list(b"k", None, 10).unwrap().len(), 0);

        // Auch Snapshots bleiben gruppendicht.
        let snap = a.build_snapshot().await.unwrap().snapshot.into_inner();
        assert!(snap.windows(4).any(|w| w == b"in-a"));
        let snap_b = b.build_snapshot().await.unwrap().snapshot.into_inner();
        assert!(!snap_b.windows(4).any(|w| w == b"in-a"));

        // Marker-Zeilen (SM_STATE_TABLE) bleiben getrennt: B stehen zwei
        // Eintraege zu, A einer — gleiche Praefix-Laenge, unterschiedlicher Inhalt.
        assert_eq!(
            b.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 2)),
            "Marker der Gruppe 2 = deren eigener letzter Eintrag"
        );
        assert_eq!(
            a.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 1)),
            "Marker der Gruppe 1 von Gruppe-2-Anwendung unberuehrt"
        );
    }

    /// Task 13: das Quiesce-Gate parkt Batches, deren erster Eintrag über dem
    /// Watermark liegt, am Apply-Kopf — OHNE inneres Mutex oder Writer-Tx zu
    /// halten (Reads, Stats und Snapshot-Bau laufen weiter) — und lässt sie nach
    /// Release in Order durch (kein Verlust, kein Duplikat: der Worker speist
    /// sequenziell, die geparkten Entries leben im Aufruf selbst). Ein straddle-
    ///nder Batch (Start <= Watermark) läuft ganz durch: der applied-Zeiger darf
    /// über den Watermark hinausschiessen — die rechte Gruppe wird aus dem
    /// Snapshot am STA BILEN applied-Punkt geimpft, nicht aus der Watermark-Zahl.
    #[tokio::test(flavor = "multi_thread")]
    async fn quiesce_gate_parks_batches_and_drains_in_order() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(7)).unwrap();
        let gate = sm.gate();

        // Gate zu (Watermark 0): der Batch [1,2] parkt am Kopf.
        gate.quiesce(0);
        let mut parked = sm.clone();
        let h = tokio::spawn(async move {
            apply_batch(
                &mut parked,
                1,
                &[(1, put(b"a", b"1")), (2, put(b"b", b"2"))],
            )
            .await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(sm.applied_state().await.unwrap().0, None, "batch parkt");
        assert_eq!(sm.get(b"a").unwrap(), None, "kein halber Apply");
        assert!(!h.is_finished(), "apply bleibt geparkt");
        // Reads und Snapshot-Bau funktionieren waehrend des Parks (kein Lock).
        assert_eq!(sm.list(b"", None, 10).unwrap().len(), 0);
        let mut snapper = sm.clone();
        snapper
            .build_snapshot()
            .await
            .expect("snapshot-bau haengt nicht am gate");

        // Release: der geparkte Batch laeuft in Order durch.
        gate.resume();
        tokio::time::timeout(std::time::Duration::from_secs(5), h)
            .await
            .expect("release weckt den Worker")
            .expect("apply-task ohne Panic");
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 2)),
            "drain in order"
        );
        assert_eq!(sm.get(b"a").unwrap().map(|v| v.version), Some(1));
        assert_eq!(sm.get(b"b").unwrap().map(|v| v.version), Some(2));

        // Straddle: Gate bei Watermark 3 — der Batch [3,4] startet <= 3 und
        // laeuft komplett (applied schoesst auf 4 ueber den Watermark hinaus).
        gate.quiesce(3);
        apply_batch(&mut sm, 1, &[(3, put(b"c", b"3")), (4, put(b"d", b"4"))]).await;
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 4)),
            "overshoot ist erlaubt und dokumentiert"
        );

        // Naechster Batch [5] startet > 3 -> parkt erneut; Release drained.
        let mut parked2 = sm.clone();
        let h2 = tokio::spawn(async move {
            apply_batch(&mut parked2, 1, &[(5, put(b"e", b"5"))]).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(sm.get(b"e").unwrap(), None, "ueber dem watermark parkt");
        gate.resume();
        tokio::time::timeout(std::time::Duration::from_secs(5), h2)
            .await
            .expect("release")
            .expect("kein Panic");
        assert_eq!(sm.get(b"e").unwrap().map(|v| v.version), Some(5));

        // Kein Verlust, kein Duplikat: genau a..e je einmal, Version = Log-Index.
        let got: Vec<(Vec<u8>, u64)> = sm
            .list(b"", None, 100)
            .unwrap()
            .into_iter()
            .map(|e| (e.key, e.version))
            .collect();
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), 1),
                (b"b".to_vec(), 2),
                (b"c".to_vec(), 3),
                (b"d".to_vec(), 4),
                (b"e".to_vec(), 5),
            ]
        );
    }

    /// Task 14 (Haertung 5b): die Gate-TTL entlaesst ein vergessenes Gate.
    /// Ein geparkter Batch laeuft nach Fristablauf automatisch ab (warn),
    /// ohne dass jemand `resume` ruft — writes fliessen wieder. Bewusst kurz
    /// getaktet (ttl_ms-Seam), damit der Test nicht auf der 10-s-Standardfrist
    /// sitzt. Sicherheit begruendet die Gate-Doku: der Commit-Witness-Check
    /// (split.rs) faengt die wiedereroeffnete Differenz beim naechsten Mal ab.
    #[tokio::test(flavor = "multi_thread")]
    async fn gate_ttl_entlaesst_parkenden_batch_auto() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(8)).unwrap();
        let gate = sm.gate();
        gate.quiesce_ttl(0, std::time::Duration::from_millis(400));
        let mut parked = sm.clone();
        let h = tokio::spawn(async move {
            apply_batch(&mut parked, 1, &[(1, put(b"a", b"1"))]).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(gate.is_gated(), "vor der Frist noch zu");
        assert_eq!(sm.get(b"a").unwrap(), None, "batch parkt noch");
        // Auto-Release: der Worker entlaesst sich selbst nach TTL.
        tokio::time::timeout(std::time::Duration::from_secs(5), h)
            .await
            .expect("TTL entlaesst den Worker ohne resume")
            .expect("kein Panic");
        assert_eq!(sm.get(b"a").unwrap().map(|v| v.version), Some(1));
        assert!(!gate.is_gated(), "Gate ist nach Auto-Release offen");
        // Nach dem Release: weiterer Write laeuft sofort durch (writes fliessen).
        apply_batch(&mut sm, 1, &[(2, put(b"b", b"2"))]).await;
        assert_eq!(sm.get(b"b").unwrap().map(|v| v.version), Some(2));
    }

    /// Task 13: der Split-Filter auf dem Mutter-Snapshot — Zeilen >= split_key
    /// bleiben, der Trailler (last_applied, writes_total) ueberlebt unveraendert;
    /// defekter Input wird streng abgelehnt (T7-Regel). Der Install des gefilterten
    /// Bildes ersetzt die Zielzeilen atomar: ein abgelehnter Install laesst den
    /// Zustand unangetastet.
    #[tokio::test(flavor = "multi_thread")]
    async fn split_filter_keeps_right_range_and_rejects_garbage() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut mother = MetaStateMachine::open(store.clone(), GroupId(40)).unwrap();
        apply_batch(
            &mut mother,
            3,
            &[
                (10, put(b"k\x00a", b"1")),
                (11, put(b"k\x00b", b"2")),
                (12, put(b"k\x00m", b"3")),
                (13, put(b"k\x00z", b"4")),
            ],
        )
        .await;
        let built = mother.build_snapshot().await.unwrap();
        let snap = built.snapshot.clone().into_inner();

        let kept = MetaStateMachine::filter_snapshot(&snap, b"k\x00m").unwrap();
        let (rows, trailer_applied, writes) = parse_snapshot(&kept).unwrap();
        assert_eq!(
            rows.iter().map(|(k, _)| k.as_slice()).collect::<Vec<_>>(),
            vec![&b"k\x00m"[..], b"k\x00z"],
            "nur Zeilen >= split_key"
        );
        assert_eq!(
            (trailer_applied, writes),
            (13, 4),
            "trailler bleibt beim filtern stehen"
        );

        // Grenzen: Schluessel unter allen Zeilen = volle Kopie, ueber allen = leer.
        let all = MetaStateMachine::filter_snapshot(&snap, b"").unwrap();
        assert_eq!(parse_snapshot(&all).unwrap().0.len(), 4);
        let none = MetaStateMachine::filter_snapshot(&snap, b"k\xff").unwrap();
        assert!(parse_snapshot(&none).unwrap().0.is_empty());

        // Defekter Input -> InvalidData, nie ein halbes Bild.
        let mut broken = snap.clone();
        broken.pop();
        let err = MetaStateMachine::filter_snapshot(&broken, b"k\x00m").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Install des gefilterten Bildes in die rechte Gruppe; der abgelehnte
        // defekte Install laesst den Zielzustand unberuehrt (T7-Muster).
        let mut right = MetaStateMachine::open(store.clone(), GroupId(41)).unwrap();
        right
            .install_snapshot(&built.meta, SnapshotBytes::new(kept.clone()))
            .await
            .unwrap();
        let keys: Vec<Vec<u8>> = right
            .list(b"", None, 10)
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(keys, vec![b"k\x00m".to_vec(), b"k\x00z".to_vec()]);
        assert_eq!(
            right.applied_state().await.unwrap().0,
            built.meta.last_log_id,
            "applied-Zeiger aus der Snapshot-Metazeile"
        );
        let err = right
            .install_snapshot(&built.meta, SnapshotBytes::new(broken))
            .await
            .expect_err("defekter Snapshot muss ablehnen");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let keys_after: Vec<Vec<u8>> = right
            .list(b"", None, 10)
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(keys_after, keys, "abgelehnter Install aendert nichts");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_prefix_cursor_and_limit() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(5)).unwrap();
        apply_batch(
            &mut a,
            1,
            &[
                (1, put(b"b\x00a", b"1")),
                (2, put(b"b\x00b", b"2")),
                (3, put(b"b\x00c", b"3")),
                (4, put(b"c\x00a", b"4")),
            ],
        )
        .await;
        let all = a.list(b"", None, 10).unwrap();
        assert_eq!(
            all.iter().map(|e| e.key.as_slice()).collect::<Vec<_>>(),
            vec![&b"b\x00a"[..], b"b\x00b", b"b\x00c", b"c\x00a"]
        );
        let pref = a.list(b"b\x00", None, 10).unwrap();
        assert_eq!(pref.len(), 3);
        let cur = a.list(b"b\x00", Some(b"b\x00b"), 10).unwrap();
        assert_eq!(
            cur.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
            vec![b"b\x00c"]
        );
        let lim = a.list(b"", Some(b"b\x00a"), 1).unwrap();
        assert_eq!(
            lim.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
            vec![b"b\x00b"]
        );
        // Cursor lexikalisch UNTERHALB des Praefix: Scan beginnt am Praefix-Kopf.
        let below = a.list(b"c\x00", Some(b"b\x00b"), 10).unwrap();
        assert_eq!(
            below.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
            vec![b"c\x00a"],
            "Cursor unterhalb des Praefix wird ignoriert (Praefixkopf gewinnt)"
        );
        assert!(a.list(b"", None, 0).unwrap().is_empty(), "limit 0 = leer");
    }

    /// Task 16: Median-Split-Key (Zweipass, exakt). Ungerade (5 keys -> Mitte
    /// = Index 2) und gerade (Index n/2 = OBERE Mitte) Anzahl, beide Kinder
    /// nicht-leer; degeneriert (0/1 Schluessel) -> None; Range-Grenze
    /// schliesst Residuen ausserhalb `[start, end)` aus dem Median aus.
    #[tokio::test(flavor = "multi_thread")]
    async fn median_key_wahlt_mitte_und_verwirft_degeneriert() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(60)).unwrap();
        // Leere Gruppe: kein Split-Key moeglich.
        assert_eq!(sm.median_key(b"", None).unwrap(), None);
        // Ein Schluessel: degeneriert (ein Kind waere leer).
        apply_batch(&mut sm, 1, &[(1, put(b"k1", b"v"))]).await;
        assert_eq!(sm.median_key(b"", None).unwrap(), None);
        // 5 keys (ungerade): Mitte = Index 2 -> "k3". Beide Seiten belegt.
        apply_batch(
            &mut sm,
            1,
            &[
                (2, put(b"k2", b"v")),
                (3, put(b"k3", b"v")),
                (4, put(b"k4", b"v")),
                (5, put(b"k5", b"v")),
            ],
        )
        .await;
        assert_eq!(
            sm.median_key(b"", None).unwrap().as_deref(),
            Some(&b"k3"[..])
        );
        // 4 keys im Bereich (Range [k1, k5) laesst k5 weg -> n=4): Index 2 = "k3".
        assert_eq!(
            sm.median_key(b"", Some(b"k5")).unwrap().as_deref(),
            Some(&b"k3"[..]),
            "gerade Zahl im gefilterten Bereich"
        );
        // Range-Grenze: Residuen >= end zaehlen nicht mit — [k4, ∞) sieht nur
        // {k4, k5} -> Median "k5" (links k4, rechts k5: beide nicht-leer).
        assert_eq!(
            sm.median_key(b"k4", None).unwrap().as_deref(),
            Some(&b"k5"[..])
        );
        // Geloeschte Schluessel sind raus: alle fuenf loeschen bis auf zwei ->
        // Median der verbleibenden {a, d} = "d".
        let mut sm2 = MetaStateMachine::open(store.clone(), GroupId(61)).unwrap();
        apply_batch(
            &mut sm2,
            1,
            &[
                (1, put(b"a", b"v")),
                (2, put(b"b", b"v")),
                (3, put(b"c", b"v")),
                (4, put(b"d", b"v")),
                (5, del(b"b")),
                (6, del(b"c")),
            ],
        )
        .await;
        assert_eq!(
            sm2.median_key(b"", None).unwrap().as_deref(),
            Some(&b"d"[..])
        );
        // Nachbargruppe sieht die Zeilen nicht (Gruppen-Praefix-Isolation).
        let nachbar = MetaStateMachine::open(store.clone(), GroupId(62)).unwrap();
        assert_eq!(nachbar.median_key(b"", None).unwrap(), None);
    }

    /// Task 16 Review I1: der Zaehler-Median ist EXAKT, auch jenseits eines
    /// frueheren 10k-Fensters. 12_001 Schluessel -> true Median Index 6000 =
    /// "k06000"; ein first-10k-Sampling haette "k05000" (Mitte des Fensters)
    /// geliefert und das linke Kind auf ~40% der Zeilen verhungern lassen
    /// (linearer Split-Walk statt log2). Range-Vorschnitt verschiebt den
    /// Median entsprechend mit (Count ueber den GEFILTERTEN Bereich).
    #[tokio::test(flavor = "multi_thread")]
    async fn median_key_balanciert_grosse_und_schiefe_bereiche() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(63)).unwrap();
        let batch: Vec<(u64, MetaCmd)> = (0..12_001u64)
            .map(|i| (i + 1, put(format!("k{i:05}").as_bytes(), b"v")))
            .collect();
        apply_batch(&mut sm, 1, &batch).await;
        assert_eq!(
            sm.median_key(b"", None).unwrap().as_deref(),
            Some(&b"k06000"[..]),
            "true count-median ueber 12001 keys (nicht Fenstermitte k05000)"
        );
        // Schiefer Bereich: nur [k10000, ∞) sieht 2001 keys -> Median "k11000".
        assert_eq!(
            sm.median_key(b"k10000", None).unwrap().as_deref(),
            Some(&b"k11000"[..]),
            "median folgt dem gefilterten Bereich, nicht der Gesamtzahl"
        );
        // Und der Report-Fall: ein KB-schwerer Ausreisser am oberen Rand
        // verschiebt den Zaehler-Median nur um eine Position (n=12002 ->
        // obere Mitte Index 6001), NICHT um die halbe Datenmenge.
        apply_batch(
            &mut sm,
            1,
            &[(12_002, put(b"z\x00outlier", &vec![9u8; 4096]))],
        )
        .await;
        assert_eq!(
            sm.median_key(b"", None).unwrap().as_deref(),
            Some(&b"k06001"[..]),
            "obere Mitte bei gerader Zahl, Ausreisser zaehlt als ein key"
        );
    }
}
