//! MetaService: der Gruppen-Lebenszyklus der Meta-Shards auf einem Node.
//!
//! Nach jedem Sync mit der committeten `ShardMap` (Watcher des Node-Runtimes,
//! 2-s-Polling) laeuft genau eine `Raft`-Gruppe pro Shard, in dem dieser Node
//! in `replicas` steht — gestartet, gehalten oder sauber beendet, idempotent.
//! Log und State-Machine teilen sich die eine `meta.redb` des Nodes
//! (`LogStore`/`MetaStateMachine` gruppieren praefixiert; Isolation in T7
//! bewiesen). Die Raft-Routes landen unter dem Gruppen-Key `meta-<u64>` im
//! geteilten `RaftHttpState`, das der Node auf dem RPC-Listener mountet.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nodaric_config::{ShardMap, ShardWire};
use nodaric_raftbase::log_store::STATE_TABLE;
use nodaric_raftbase::{
    authenticated_client, GroupId, HttpFactory, LogStore, NodeId, NodeInfo, RaftHttpState,
    RaftInstance,
};
use nodaric_store::{group_bounds, Store, LOG_TABLE, SM_TABLE};
use openraft::{LinearizerOption, ReadPolicy};
use redb::ReadableTable;
use serde::{Deserialize, Serialize};

use crate::sm::{
    read_counters, MetaRaft, MetaStateMachine, MetaTypeConfig, SnapshotData, SM_STATE_TABLE,
};

#[derive(Debug, thiserror::Error)]
pub enum MetaError {
    #[error("Speicherfehler: {0}")]
    Storage(String),
    #[error("Raft-Fehler: {0}")]
    Raft(String),
}

fn storage_err<E: std::fmt::Display>(e: E) -> MetaError {
    MetaError::Storage(e.to_string())
}

fn raft_err<E: std::fmt::Display>(e: E) -> MetaError {
    MetaError::Raft(e.to_string())
}

/// Gruppen-Key einer Meta-Shard-Gruppe auf dem HTTP-Transport.
pub fn meta_group_key(id: GroupId) -> String {
    format!("meta-{}", id.0)
}

/// Stats-Eintrag einer lokal replizierten Gruppe (`GET /v1/meta/stats`, T12):
/// die SM-Zaehler von Platte plus die lokale Fuehrungssicht. Gelesen ohne
/// Konsens — jeder Replikant antwortet; der Poller filtert ueber `is_leader`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStats {
    pub group: GroupId,
    pub size_bytes: u64,
    pub writes_total: u64,
    pub is_leader: bool,
}

/// Antwort-Koerper der Stats-Route.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsResp {
    pub stats: Vec<GroupStats>,
}

/// Ein laufender Gruppen-Handle plus sein SM-Klon: der Klon teilt Mutex,
/// Gate und Store mit der Instanz und erlaubt SM-nahe Operationen (Quiesce,
/// Snapshot-Bau), AUCH wenn der Apply-Worker geparkt ist — der Kanal ueber
/// `Raft::with_state_machine` wuerde hinter dem parkenden Batch haengen
/// (Task 13).
#[derive(Clone)]
pub struct GroupHandle {
    pub raft: Arc<MetaRaft>,
    pub sm: MetaStateMachine,
}

/// Haelt alle Meta-Raft-Gruppen dieses Nodes samt ihrer HTTP-Registrierungen.
pub struct MetaService {
    node: NodeId,
    self_addr: SocketAddr,
    store: Arc<Store>,
    /// Ein Client-Pool fuer alle Gruppen (openraft-multi-Muster); traegt das
    /// G1-Secret als Header.
    client: reqwest::Client,
    /// Gemeinsame (Gruppe->Handle)-Map; der Node mountet davon EINEN
    /// `raft_router` auf dem RPC-Listener.
    http: RaftHttpState,
    groups: tokio::sync::Mutex<BTreeMap<GroupId, GroupHandle>>,
    /// Zuletzt gesyncte Map — Grundlage fuer `route` (Reads/Redirects in T9).
    map: RwLock<ShardMap>,
    /// Von Task 13 vorgemerkte Gruppen (rechte Split-Genesis): laeufen
    /// bereits, bevor die Map sie aufnimmt (Commit ist Task 14). Der Watcher
    /// darf sie beim sync_from nicht als stale beenden. Residuen nach Crash
    /// zwischen Prepare und Commit sammelt Task 15 als Orphan ein (Spec §5).
    split_pending: tokio::sync::Mutex<std::collections::BTreeSet<GroupId>>,
    /// Test-Seam (Task 14 e2e): gefrorene Map-Sync — `sync_from` ueberspringt
    /// alles, der Node behaelt seine (dann veraltete) Sicht wie ein Knoten mit
    /// haengendem Watcher. Nur fuer die Stale-Client-Simulation der Fencing-
    /// Tests; im Normalbetrieb nie gesetzt.
    map_frozen: AtomicBool,
    /// Task 15 (Orphan-GC): Erstsicht jedes lokal gehosteten Gruppen-
    /// praefixes, das NICHT in der committeten Map steht. Der GC-Pass sammelt
    /// eine solche Waise erst, nachdem sie laenger als die Karenzzeit
    /// (`grace`) beobachtet wurde — ein uebersehener Treiber-Commit in der
    /// Map-Propagationslaufzeit soll nicht nach 2 s weggepurged werden.
    orphan_since: tokio::sync::Mutex<BTreeMap<GroupId, Duration>>,
    /// Task 15 (Learner-GC, Review I1): Erstsicht jedes Learners `(Gruppe,
    /// Knoten)`, der bei einem GC-Pass als "dient keinem Zweck" auffiel. Ein
    /// Learner wird erst nach Karenz-Reife entfernt — so trifft der 10-s-Takt
    /// NIEMALS einen mitten im Catch-up-Fenster (<20 s) laufenden
    /// Replace-Learner, denn 60 s Karenz > 20 s Catch-up-Frist.
    learner_since: tokio::sync::Mutex<BTreeMap<(GroupId, NodeId), Duration>>,
    /// monotone Uhr-Referenz (T0) fuer die GC-Karenz: `clock()` liefert die
    /// seit Bau verstrichene Zeitspanne; der GC-Pass traegt sie als `now` ein.
    clock_origin: std::time::Instant,
}

/// Konfiguration der Meta-Shard-Gruppen: dieselbe offene Heartbeat-/Wahl-Taktung
/// wie `raft_config()` (Spec §4), zusaetzlich UNBOUNDED State-Machine-Buffering.
/// Begruendung (Task 13): das Quiesce-Gate parkt den Apply-Worker. Mit dem
/// default-maessig begrenzten SM-Kommandokanal (1024) wuerde der RaftCore bei
/// anhaltender Schreiblast nach ~1024 aufgestauten Apply-Kommandos im
/// `send_sm_command` haengen — und damit keine Heartbeats mehr fuehren, die
/// Fuehrung verlieren und genau im Quiesce-Fenster Reads UND Abort verletzten.
/// Der unbounded Buffer entkoppelt den (geparkten) Worker vom Core: Heartbeats
/// und Replikation laufen waehrend des Quiesce weiter, die Apply-Kommandos
/// stauen sich im RAM und laufen beim Release in Order ab. Nur die Meta-
/// Gruppen sind betroffen — die Config-Gruppe bleibt bei `raft_config()`.
fn meta_raft_config() -> Arc<openraft::Config> {
    Arc::new(
        openraft::Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            max_in_snapshot_log_to_keep: 0,
            enable_unbounded_state_machine_buffer: Some(true),
            // Die relaxte applied-Barriere (oben) wirkt nur, wenn der Core sie
            // zulaesst — ohne dieses Flag degradiert openraft sie auf die
            // Standard-Barriere (applied >= committed), die im Quiesce-Fenster
            // haenge (committed ueberholt den geparkten applied-Punkt).
            enable_relaxed_read: Some(true),
            ..Default::default()
        }
        .validate()
        .expect("openraft-Konfiguration gueltig"),
    )
}

impl MetaService {
    pub fn new(
        node_id: NodeId,
        self_addr: SocketAddr,
        store: Arc<Store>,
        secret: [u8; 32],
    ) -> Self {
        Self {
            node: node_id,
            self_addr,
            store,
            client: authenticated_client(secret),
            http: RaftHttpState::new(secret),
            groups: tokio::sync::Mutex::new(BTreeMap::new()),
            map: RwLock::new(ShardMap::default()),
            split_pending: tokio::sync::Mutex::new(std::collections::BTreeSet::new()),
            map_frozen: AtomicBool::new(false),
            orphan_since: tokio::sync::Mutex::new(BTreeMap::new()),
            learner_since: tokio::sync::Mutex::new(BTreeMap::new()),
            clock_origin: std::time::Instant::now(),
        }
    }

    /// Zugriff auf die geteilte Route-Registry (der Node haengt davon den
    /// `raft_router` an seine App; config- und meta-Gruppen teilen sie).
    pub fn http_state(&self) -> RaftHttpState {
        self.http.clone()
    }

    /// Owner-Shard eines Keys laut zuletzt committeter Map. Der Node hostet die
    /// Gruppe moeglicherweise nicht — `group`/`groups` zeigen, was lokal laeuft
    /// (T9 leitet sonst an den Leader weiter).
    pub fn route(&self, key: &[u8]) -> Option<GroupId> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shard_for(key)
            .map(|s| s.id)
    }

    /// Alle Shards der committeten Map, deren Range den kodierten Bereich
    /// `[start, end)` ueberschneidet (leeres Shard-Ende = +∞) — Grundlage des
    /// Listen-Merges ueber Shard-Grenzen (Task 10).
    pub fn shards_intersecting(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Vec<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shards_intersecting(start, end)
            .into_iter()
            .cloned()
            .collect()
    }

    /// Lokal laufende Gruppen-Handles (T9: client_write, reads, stats).
    pub async fn group(&self, id: GroupId) -> Option<Arc<MetaRaft>> {
        self.groups.lock().await.get(&id).map(|h| h.raft.clone())
    }

    /// Linearisierbare Einzel-Zeilen-Lesung (ReadIndex) fuer einen
    /// Objektschluessel (Task 13 — Read-Forwarding der S3-Schicht): Shard,
    /// lokale Gruppe und Fuehrung werden geprueft; ein Follower oder eine
    /// tote Gruppe ist `Err` (der Aufrufer forwardt an den Leader).
    pub async fn linearizable_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let gid = self
            .route(key)
            .ok_or_else(|| "kein shard fuer den schluessel".to_string())?;
        let handle = self
            .pinned_handle(gid)
            .await
            .ok_or_else(|| format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))?;
        handle
            .raft
            .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
            .await
            .map_err(|e| format!("linearisierbare lesung: {e}"))?;
        handle
            .sm
            .get(key)
            .map(|v| v.map(|m| m.value))
            .map_err(|e| format!("state-machine: {e}"))
    }

    /// Adresse des Leaders der Gruppe, die den Schluessel beherbergt
    /// (Task 13 — Forward-Ziel der Reads; dieselbe Quelle wie der
    /// Merge-Scan: lokale Fuehrungssicht + committete Membership).
    /// `None` = kein Shard/keine lokale Gruppe/kein Leader/keine Adresse.
    pub async fn group_leader_addr(&self, key: &[u8]) -> Option<String> {
        let gid = self.route(key)?;
        let raft = self.group(gid).await?;
        let lid = raft.current_leader().await?;
        self.member_addr(lid)
    }

    /// Handle fuer ein Fencing-Ziel (Task 14): map-bekannte Gruppen wie
    /// `group`; eine Gruppe, die die Map NICHT nennt, nur mit
    /// Split-Vormerkung (Genesis der rechten Gruppe vor ihrem Map-Commit —
    /// ein pinnender Anrufer mit FRISCHERER Map darf bedient werden, ein
    /// erfundener Pin findet kein Handle).
    pub async fn pinned_group(&self, id: GroupId) -> Option<Arc<MetaRaft>> {
        if !self.pinnable(id).await {
            return None;
        }
        self.group(id).await
    }

    /// Handle plus SM-Klon mit denselben Regeln wie `pinned_group`.
    pub async fn pinned_handle(&self, id: GroupId) -> Option<GroupHandle> {
        if !self.pinnable(id).await {
            return None;
        }
        self.handle(id).await
    }

    async fn pinnable(&self, id: GroupId) -> bool {
        self.shard(id).is_some() || self.split_pending.lock().await.contains(&id)
    }

    /// Raft-Handle plus SM-Klon einer lokal laufenden Gruppe (Task 13:
    /// Quiesce/Snapshot ohne den Apply-Kanal).
    pub async fn handle(&self, id: GroupId) -> Option<GroupHandle> {
        self.groups.lock().await.get(&id).cloned()
    }

    /// Shard-Eintrag der zuletzt committeten Map (T9: Replikat-Liste fuer den
    /// all-applied-Ack).
    pub fn shard(&self, id: GroupId) -> Option<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shards
            .get(&id)
            .cloned()
    }

    /// Shard-Eintrag, den die committete Map fuer einen KEY nennt (Task 14
    /// Fencing: Gegenstuück zu `shard(gid)` im `check_ownership`).
    pub fn shard_for(&self, key: &[u8]) -> Option<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shard_for(key)
            .cloned()
    }

    /// Test-Seam (Task 14 e2e): `true` gefriert die Map-Sync — der Node
    /// routet mit seiner alten Sicht weiter, wie ein Knoten mit haengendem
    /// Watcher. Nur fuer die Stale-Client-Simulation des Fencings.
    pub fn set_map_frozen(&self, frozen: bool) {
        self.map_frozen.store(frozen, Ordering::SeqCst);
    }

    /// Task 14 (Commit-Wiederholung): Instanz der Gruppe beenden UND ihre
    /// redb-Spuren (Log, SM-Zeilen, Log-Zustand, Marker) loeschen — die
    /// Gruppe wird dadurch wieder PRISTINE, sodass der Genesis-Install des
    /// naechsten Prepare nicht mehr gegen eine eigene (noop-)Log-Historie
    /// anlaeuft (T13-Befund: ein Install <= lokal committet wird ignoriert).
    /// Gruppe OHNE Eintrag in der COMMITTETEN Config-Map bestimmt
    /// (Route-Guard 409 gegen die Config-Rolle, T14-Review C1); die
    /// Route stoppt vor dem Purge zusaetzlich die lokale Instanz.
    pub async fn purge_group(&self, gid: GroupId) -> Result<(), MetaError> {
        let _groups = self.groups.lock().await;
        let (start, end) = group_bounds(gid.0);
        let range: (Bound<&[u8]>, Bound<&[u8]>) = (
            Bound::Included(&start[..]),
            end.as_ref()
                .map_or(Bound::Unbounded, |e| Bound::Excluded(&e[..])),
        );
        let tx = self.store.writer().map_err(storage_err)?;
        for def in [LOG_TABLE, SM_TABLE] {
            let mut table = tx.open_table(def).map_err(storage_err)?;
            let keys: Vec<Vec<u8>> = table
                .range::<&[u8]>(range)
                .map_err(storage_err)?
                .map(|r| r.map(|(k, _)| k.value().to_vec()))
                .collect::<Result<_, _>>()
                .map_err(storage_err)?;
            for k in keys {
                table.remove(&k[..]).map_err(storage_err)?;
            }
        }
        // Die Meta-Zeilen sind exakt das reine Gruppen-Praefix (state_key /
        // marker-Schluessel aus raftbase/sm.rs).
        for def in [STATE_TABLE, SM_STATE_TABLE] {
            let mut table = tx.open_table(def).map_err(storage_err)?;
            table.remove(&start[..]).map_err(storage_err)?;
        }
        tx.commit().map_err(storage_err)?;
        Ok(())
    }

    /// RPC-Adresse eines Config-Mitglieds aus der synchronisierten Map
    /// (dieselbe Quelle wie `ConfigRole::nodes()`, Watcher-Sicht <= 2 s).
    /// Unbekannt -> None; der Aufrufer (T9) behandelt das als nicht erreichbar.
    pub fn member_addr(&self, id: NodeId) -> Option<String> {
        self.map
            .read()
            .expect("MetaService map lock")
            .members
            .values()
            .find(|m| m.node_id == id.to_string())
            .map(|m| m.addr.clone())
    }

    /// Der authenticated Client (G1-Header) — fuer T9s Applied-Abfragen auf
    /// `/raft/{group}/applied` bei allen Replikaten.
    pub fn raft_client(&self) -> &reqwest::Client {
        &self.client
    }

    /// Die geteilte Store-Referenz (Log + SM) dieses Nodes. Fuer den Orphan-GC
    /// (Task 15), der lokal vorhandene Gruppenpraefixe gegen die committete Map
    /// prueft und Waisen-Reihen physisch tilgt.
    pub(crate) fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// Diese Node-Kennung (Replikats-Zugehoerigkeit fuer den GC).
    pub(crate) fn node(&self) -> NodeId {
        self.node
    }

    /// Die Taktuhr seit Dienststart — der GC-Pass traegt sie als `now` ein.
    pub(crate) fn clock(&self) -> Duration {
        self.clock_origin.elapsed()
    }

    /// Produktions-Einstieg des GC-Passes (Node-Runtime, periodisch): liest die
    /// AUTHORITATIVE committete Map (`ConfigRole::local_shard_map`) und huelt
    /// dieselbe Rolle als Re-Read vor jeder Tilgung (Minor 8). `now` = interne
    /// Taktuhr, `grace` = Standard-Karenz.
    pub async fn gc_tick(&self, config: &nodaric_config::ConfigRole) -> crate::group_gc::GcReport {
        let committed = config.local_shard_map().await;
        let now = self.clock();
        self.gc_pass(
            &committed,
            crate::group_gc::ORPHAN_GRACE,
            now,
            |gid| async move { config.local_shard_map().await.shards.contains_key(&gid) },
        )
        .await
    }

    /// Test-Seam (Task 15 e2e): die Split-Vormerkung einer Gruppe LOESEN, ohne
    /// ihre laufende Instanz zu stoppen — stellt den Crash-Punkt dar (Treiber
    /// tot, `split_pending` RAM-only verloren, rechte Instanz + Registry-Handle
    /// + Marker bleiben). Nur fuer GC-Tests.
    #[cfg(test)]
    pub(crate) async fn forget_split_pending(&self, gid: GroupId) {
        self.split_pending.lock().await.remove(&gid);
    }

    /// Orphan-Karenz-Buchhaltung: merkt die Erstsicht von `gid` und meldet
    /// `true`, sobald die Gruppe laenger als `grace` als Waise (lokal vorhanden,
    /// nicht in der Map) beobachtet wird. Idempotent; `now` ist die
    /// Taktuhr des Aufrufers (Test kann die Karenz erzwingen, ohne zu sleepen).
    pub(crate) async fn orphan_matured(
        &self,
        gid: GroupId,
        grace: Duration,
        now: Duration,
    ) -> bool {
        let mut seen = self.orphan_since.lock().await;
        let age = match seen.get(&gid) {
            Some(first) => {
                let d = now.saturating_sub(*first);
                if d >= grace {
                    seen.remove(&gid);
                    return true;
                }
                d
            }
            None => {
                seen.insert(gid, now);
                Duration::ZERO
            }
        };
        let _ = age;
        false
    }

    /// Buchhaltung zuruecksetzen, wenn eine Gruppe wieder legitim in der Map
    /// steht (kein endloser Waisen-Zaehler).
    pub(crate) async fn orphan_forget(&self, gid: GroupId) {
        self.orphan_since.lock().await.remove(&gid);
    }

    /// Karenz-Reife eines Learners: meldet `true`, erst NACHDEM der Knoten
    /// ueber mehr als `grace` hinweg (>=2 Paelaenge) als uberfluessiger Learner
    /// von `gid` beobachtet wurde (I1). Erstsicht zaehlt nur, entfernt nicht.
    pub(crate) async fn learner_matured(
        &self,
        gid: GroupId,
        node: NodeId,
        grace: Duration,
        now: Duration,
    ) -> bool {
        let mut seen = self.learner_since.lock().await;
        let key = (gid, node);
        match seen.get(&key) {
            Some(first) => {
                if now.saturating_sub(*first) >= grace {
                    seen.remove(&key);
                    true
                } else {
                    false
                }
            }
            None => {
                seen.insert(key, now);
                false
            }
        }
    }

    /// Karenz-Tabelle einer Gruppe auf die JETZT vorhandenen Learner verengen:
    /// Knoten, die befoerdert/entfernt wurden, verlieren ihre Erstsicht.
    pub(crate) async fn learner_prune(&self, gid: GroupId, alive: &BTreeSet<NodeId>) {
        self.learner_since
            .lock()
            .await
            .retain(|(g, n), _| *g != gid || alive.contains(n));
    }

    pub async fn groups(&self) -> BTreeMap<GroupId, GroupHandle> {
        self.groups.lock().await.clone()
    }

    /// Ist die Gruppe aktuell split-vorgemerkt (Prepare laeuft, Commit steht
    /// aus)? Der Orphan-GC (Task 15) nutzt das als Schutz gegen ein rennendes
    /// Rennen mit dem Treiber.
    pub(crate) async fn in_split_pending(&self, gid: GroupId) -> bool {
        self.split_pending.lock().await.contains(&gid)
    }

    /// Irgendeine Gruppe vorgemerkt? Globaler Freigabe-Guard fuer die
    /// Learner-Nachlass-GC (kein Learner-Fummeln, waehrend ein Treiber
    /// unterwegs ist — Ein-Flug-Annahme, Ledger-Regel B).
    pub(crate) async fn any_split_pending(&self) -> bool {
        !self.split_pending.lock().await.is_empty()
    }

    /// Task 15 (Residue-GC, Mutter-Pfad): loescht die Meta-Zeilen EINER
    /// lebenden Gruppe, deren Schluessel AUHALB ihrer committeten Map-Range
    /// `[start, end)` liegen — das Rechts-Key-Residuum nach einem Split (SM hat
    /// keinen Drop-Mechanismus, T13). Höchstens `limit` Loeschungen pro Aufruf
    /// (gebundene Pass-Laenge). `purge_group` (ganze Gruppe) bleibt fuer die
    /// Orphan-Seite; das hier ist die Teil-Range-Variante.
    ///
    /// Sicherheitsargument (Regel A, Ledger T14): es werden AUSSCHLIESSLICH
    /// Meta-Zeilen geloescht. In Plan 2 ist eine Meta-Zeile selbstgetragener
    /// Metadatensatz (kein Objekt-Layer); eine in BEIDEN Kindern geackte
    /// Schreibung, die hier auf der NICHT-Inhaberseite (der Mutter) verschwindet,
    /// wird weiterhin vom Inhaber (dem rechten Kind) bedient — Reads routen nach
    /// der Map. Object-Layer-GC ist ein Plan-3-Thema und haengt an der
    /// LIVE-MAP-Owner-Shard, nie an einem pro-Gruppen-Scan.
    pub(crate) async fn purge_out_of_range(
        &self,
        gid: GroupId,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> Result<u64, MetaError> {
        let (gstart, gend) = group_bounds(gid.0);
        let range: (Bound<&[u8]>, Bound<&[u8]>) = (
            Bound::Included(&gstart[..]),
            gend.as_ref()
                .map_or(Bound::Unbounded, |e| Bound::Excluded(&e[..])),
        );
        let open_end = end.is_empty();
        let tx = self.store.writer().map_err(storage_err)?;
        let mut doomed: Vec<Vec<u8>> = Vec::new();
        {
            let table = tx.open_table(SM_TABLE).map_err(storage_err)?;
            for r in table.range::<&[u8]>(range).map_err(storage_err)? {
                let (k, _) = r.map_err(storage_err)?;
                let inner = &k.value()[8.min(k.value().len())..];
                let out = inner < start || (!open_end && inner >= end);
                if out {
                    doomed.push(k.value().to_vec());
                    if doomed.len() >= limit {
                        break;
                    }
                }
            }
        }
        {
            let mut table = tx.open_table(SM_TABLE).map_err(storage_err)?;
            for k in &doomed {
                table.remove(&k[..]).map_err(storage_err)?;
            }
        }
        tx.commit().map_err(storage_err)?;
        Ok(doomed.len() as u64)
    }

    /// Lokale Gruppen-Stats (Task 12): Zaehler aus den Marker-Zeilen (Platte,
    /// kein raft-Queue-Kontakt — die Stats-Route haengt nie hinter einem
    /// langen Apply-Batch), `is_leader` aus der lokalen Raft-Metrik.
    /// `filter` = nur diese Gruppe. Speicherfehler an einer Gruppe uebergehen
    /// wir mit Warnung — die Route soll partial antworten koennen.
    pub async fn stats(&self, filter: Option<GroupId>) -> Vec<GroupStats> {
        let mut out = Vec::new();
        for (gid, handle) in self.groups().await {
            if filter.is_some_and(|f| f != gid) {
                continue;
            }
            let Ok(counters) = read_counters(&self.store, gid) else {
                tracing::warn!("meta-stats: Marker-Zeile {gid:?} unlesbar");
                continue;
            };
            out.push(GroupStats {
                group: gid,
                size_bytes: counters.size_bytes,
                writes_total: counters.writes_total,
                is_leader: handle.raft.current_leader().await == Some(self.node),
            });
        }
        out
    }

    /// Startet/stopt Gruppen passend zur Map; idempotent (Watcher-Aufruf alle
    /// 2 s). Rueckgabe = erstem Fehler; bereits gestartete Gruppen bleiben
    /// stehen und der naechste Takt versucht den Rest.
    pub async fn sync_from(&self, map: &ShardMap) -> Result<(), MetaError> {
        if self.map_frozen.load(Ordering::SeqCst) {
            tracing::debug!("meta-sync: Map-Sync gefroren (test-seam) — takt uebersprungen");
            return Ok(());
        }
        *self.map.write().expect("MetaService map lock") = map.clone();
        let desired: BTreeMap<GroupId, &ShardWire> = map
            .shards
            .values()
            .filter(|s| s.replicas.contains(&self.node))
            .map(|s| (s.id, s))
            .collect();
        // Lock-Reihenfolge überall: split_pending vor groups.
        let mut pending = self.split_pending.lock().await;
        let mut groups = self.groups.lock().await;
        let stale: Vec<GroupId> = groups
            .keys()
            .filter(|g| !desired.contains_key(g) && !pending.contains(g))
            .cloned()
            .collect();
        for id in stale {
            if let Some(handle) = groups.remove(&id) {
                // Task 15: der Handle wird jetzt auch aus der Registry genommen
                // (vorher: toter Route-Leak, der in Task 8 geparkt war). Damit
                // meldet `/raft/{g}/applied` 404, sobald die Gruppe nicht mehr
                // dient. Orphan-LOG-Zeilen-Freigabe bleibt beim GC (purge_group).
                handle.sm.gate().resume();
                let _ = handle.raft.shutdown().await;
                self.http.unregister(&meta_group_key(id));
                tracing::info!("meta-Gruppe {id:?} beendet (nicht mehr repliziert)");
            }
        }
        // Vormerken, deren Map-Eintrag inzwischen committet ist (T14), fallen
        // zurueck — die Map fuehrt die Gruppe nun legitim.
        pending.retain(|g| !desired.contains_key(g));
        let mut first_err = Ok(());
        for (id, shard) in desired {
            if groups.contains_key(&id) {
                continue;
            }
            match self.start_group(shard, map).await {
                Ok(handle) => {
                    groups.insert(id, handle);
                }
                Err(e) => {
                    tracing::warn!("meta-Gruppe {id:?} Start fehlgeschlagen: {e}");
                    if first_err.is_ok() {
                        first_err = Err(e);
                    }
                }
            }
        }
        first_err
    }

    /// Baut die RAft-Instanz einer Gruppe (Log + SM + Factory), registriert
    /// ihre Routes und liefert den Handle mit SM-Klon. Kein Bootstrap — das
    /// uebernehmen `start_group` (Map) bzw. der Split-Genesis-Install.
    async fn build_group(&self, gid: GroupId) -> Result<GroupHandle, MetaError> {
        let key = meta_group_key(gid);
        let log_store = LogStore::<MetaTypeConfig>::new(self.store.clone(), gid);
        let sm = MetaStateMachine::open(self.store.clone(), gid).map_err(storage_err)?;
        let factory =
            HttpFactory::<MetaTypeConfig, SnapshotData>::new(key.clone(), self.client.clone());
        let raft = Arc::new(
            MetaRaft::new(
                self.node,
                meta_raft_config(),
                factory,
                log_store,
                sm.clone(),
            )
            .await
            .map_err(raft_err)?,
        );
        self.http
            .register(key, Arc::new(RaftInstance::new(raft.clone())));
        Ok(GroupHandle { raft, sm })
    }

    async fn start_group(
        &self,
        shard: &ShardWire,
        map: &ShardMap,
    ) -> Result<GroupHandle, MetaError> {
        let handle = self.build_group(shard.id).await?;
        // Bootstrap-Regel aus Spec §4 (auf Shards uebertragen): nur die
        // niedrigste Replica-ID stiftet, und nur wenn die Gruppe uninitialisiert
        // ist — Doppelbootstrap ist damit ausgeschlossen.
        if shard.replicas.iter().min() == Some(&self.node)
            && !handle.raft.is_initialized().await.map_err(raft_err)?
        {
            let members: BTreeMap<NodeId, NodeInfo> = shard
                .replicas
                .iter()
                .map(|r| (*r, self.node_info(map, *r)))
                .collect();
            handle.raft.initialize(members).await.map_err(raft_err)?;
        }
        Ok(handle)
    }

    /// Task 13 (Split Teil A, Route `split-start`): Instanz der rechten
    /// Gruppe OHNE `initialize` starten — die Genesis kommt aus dem
    /// Snapshot-Install (seine Metazeile traegt Mitgliedschaft und
    /// applied-Punkt). Idempotent: eine laufende Instanz bleibt stehen.
    /// Rueckgabe `true` = neu gestartet, `false` = bereits vorhanden.
    pub async fn start_group_local(&self, gid: GroupId) -> Result<bool, MetaError> {
        let mut pending = self.split_pending.lock().await;
        let mut groups = self.groups.lock().await;
        if groups.contains_key(&gid) {
            return Ok(false);
        }
        let handle = self.build_group(gid).await?;
        groups.insert(gid, handle);
        // Vormerken: die rechte Gruppe laeuft vor ihrem Map-Commit — der
        // Watcher (sync_from) darf sie nicht als stale beenden (Spec §5: die
        // Orphan-Freigabe obliegt Task 15, nicht dem 2-s-Takt).
        pending.insert(gid);
        Ok(true)
    }

    /// Task 13: lokale Instanz einer Gruppe sauber beenden (Abort-Raeumen).
    /// Rueckgabe `true` = Instanz existierte. Der Registry-Handle wird mit
    /// entfernt (Task 15 — der in Task 8 geparkte Tote-Handle-Leak ist damit an
    /// jeder Halt-Stelle geschlossen). Log/Zeilen bleiben in der `meta.redb`
    /// zurueck — deren physische Freigabe ist Aufgabe des Orphan-GC
    /// (`purge_group`), der die Waise nach Karenz tilgt.
    pub async fn stop_group(&self, gid: GroupId) -> bool {
        let mut pending = self.split_pending.lock().await;
        pending.remove(&gid);
        if let Some(handle) = self.groups.lock().await.remove(&gid) {
            handle.sm.gate().resume();
            let _ = handle.raft.shutdown().await;
            // Task 15: Route aus der Registry nehmen — der in Task 8 geparkte
            // Leak (toter Handle nach shutdown) ist damit an jeder Halt-Stelle
            // geschlossen, nicht erst beim physischen Purge.
            self.http.unregister(&meta_group_key(gid));
            true
        } else {
            false
        }
    }

    /// RPC-Adresse eines Mitglieds: aus dem committeten Mitglieder-Register
    /// (PeerWire.addr ist die RPC-Adresse, ein Listener fuer alles); eigener
    /// Node und Unbekannte fallen auf die eigene Binde-Adresse zurueck.
    fn node_info(&self, map: &ShardMap, id: NodeId) -> NodeInfo {
        map.members
            .values()
            .find(|m| m.node_id == id.to_string())
            .map(|m| NodeInfo {
                addr: m.addr.clone(),
            })
            .unwrap_or_else(|| NodeInfo {
                addr: self.self_addr.to_string(),
            })
    }

    /// Alle Gruppen sauber beenden (Node-Shutdown). Gate ZUERST oeffnen:
    /// ein geparkter Apply-Worker wuerde `raft.shutdown` andernfalls
    /// ausbremsen (er laeuft erst nach dem Release weiter). Die Referenzen
    /// selbst (Registry, Store) fallen erst mit dem Drop des Dienstes.
    pub async fn shutdown(&self) {
        let drained: BTreeMap<GroupId, GroupHandle> =
            std::mem::take(&mut *self.groups.lock().await);
        for handle in drained.values() {
            handle.sm.gate().resume();
        }
        for (id, handle) in drained {
            if let Err(e) = handle.raft.shutdown().await {
                tracing::debug!("meta-Gruppe {id:?} shutdown: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sm::MetaCmd;
    use nodaric_raftbase::group_id_for_range;
    use openraft::async_runtime::WatchReceiver;

    fn nid(n: u8) -> NodeId {
        NodeId([n; 16])
    }

    fn shard(replicas: [NodeId; 3]) -> ShardWire {
        ShardWire {
            id: group_id_for_range(b""),
            start: vec![],
            end: vec![],
            replicas,
            epoch: 1,
        }
    }

    fn map_with(shard: Option<ShardWire>) -> ShardMap {
        let mut map = ShardMap::default();
        if let Some(s) = shard {
            map.shards.insert(s.id, s);
        }
        map
    }

    #[tokio::test]
    async fn sync_from_startet_haelzt_und_stoppt_gruppen() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);

        // Fremde Replikate: die Map kennt den Shard, aber ein Start einer
        // eigenen Gruppe erfolgt nicht.
        let foreign = map_with(Some(shard([nid(8), nid(9), nid(10)])));
        svc.sync_from(&foreign).await.unwrap();
        assert_eq!(
            svc.route(b"key"),
            Some(foreign.shards.keys().next().copied().unwrap())
        );
        assert!(svc.groups().await.is_empty(), "ohne Rolle keine Gruppe");

        // Eigene Gruppe: startet, bootstrapped (niedrigste ID hier = me,
        // dreifach gesetzt -> Einwaehler-Mehrheit), laeuft nach erneutem Sync weiter.
        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let groups = svc.groups().await;
        assert_eq!(groups.len(), 1);
        let handle = groups.values().next().unwrap().clone();
        assert!(
            handle.raft.is_initialized().await.unwrap(),
            "niedrigste Replica-ID bootstrapped"
        );
        svc.sync_from(&mine).await.unwrap();
        assert_eq!(svc.groups().await.len(), 1, "idempotent");

        // Shard faellt aus der Map: Gruppe sauber beendet, route leer.
        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(svc.groups().await.is_empty());
        assert_eq!(svc.route(b"key"), None);

        svc.shutdown().await;
    }

    /// Task 12: `stats` liest die Zaehler aus den Marker-Zeilen der lokal
    /// laufenden Gruppen (kein Konsens needed) und meldet `is_leader` nach der
    /// lokalen Raft-Metrik. Fremde Filter-IDs Antwort leer.
    #[tokio::test]
    async fn stats_liest_marker_und_zeigt_eigene_fuehrung() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        assert!(svc.stats(None).await.is_empty(), "ohne Gruppen: leer");

        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let gid = mine.shards.values().next().unwrap().id;

        // Einzel-Knoten-Stifter: Fuehrung nach der (kurzen) Wahl.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let got = loop {
            let s = svc.stats(Some(gid)).await;
            if s.iter().any(|g| g.is_leader) || std::time::Instant::now() >= deadline {
                break s;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert_eq!(got.len(), 1, "genau die gefilterte Gruppe");
        let g = &got[0];
        assert_eq!(g.group, gid);
        assert!(g.is_leader, "Gründer meldet eigene Führung: {g:?}");
        assert_eq!(
            (g.size_bytes, g.writes_total),
            (0, 0),
            "noch keine Daten-Anwendung: Nullen aus der Marker-Zeile"
        );
        assert!(svc.stats(Some(GroupId(4242))).await.is_empty());
        svc.shutdown().await;
    }

    /// Task 13: die Split-Vormerkung schuetzt die rechte Genesis-Gruppe vor
    /// dem 2-s-Watcher (sie ist noch NICHT in der Map — Commit ist Task 14);
    /// `stop_group` hebt die Vormerkung auf, danach greift der stale-Sweep
    /// wieder. Ein committeter Map-Eintrag loesst die Vormerkung selbst.
    #[tokio::test]
    async fn split_vormerkung_ueberlebt_den_watcher() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        let gid = GroupId(999);
        assert!(svc.start_group_local(gid).await.unwrap(), "neu gestartet");
        assert!(!svc.start_group_local(gid).await.unwrap(), "idempotent");

        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(
            svc.groups().await.contains_key(&gid),
            "vorgemerkt ueberlebt den Takt ohne Map-Eintrag"
        );

        svc.stop_group(gid).await;
        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(
            !svc.groups().await.contains_key(&gid),
            "drop hebt die Vormerkung auf"
        );
        svc.shutdown().await;
    }

    /// Task 13 (Pflicht-Verifikation, nicht raten): die Learner-Plumbing auf
    /// einer echten, fuehrenden Meta-Gruppe. openraft 0.10.2 bestaetigt:
    /// `add_learner(id, node, blocking=false)` nimmt einen Knoten als Learner
    /// (in `nodes`, ohne Voter-Config) auf und antwortet nach Commit des
    /// Mitgliedschaftseintrags — ohne dass der Learner erreichbar ist. Das
    /// Rueckziehen geschieht ueber `change_membership(RemoveNodes(..), retain)`
    /// (kein `remove_learner`-API in 0.10.2; Learner = Knoten ausserhalb der
    /// Voter-Konfigurationen, also genugt Entfernen aus `nodes`). Nach beiden
    /// Schritten bleibt die Gruppe schreibbar (leader survives).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn learner_add_und_remove_wirkt_auf_fuehrender_gruppe() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let gid = mine.shards.values().next().unwrap().id;
        let raft = svc.group(gid).await.unwrap();

        // Auf Fuehrung warten (Einwaehler; Founder-Kampagne nach initialize).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while raft.current_leader().await != Some(me) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(raft.current_leader().await, Some(me), "Einwaehler fuehrt");

        let learner = NodeId([0xab; 16]);
        raft.add_learner(
            learner,
            NodeInfo {
                addr: "127.0.0.1:9998".into(),
            },
            false,
        )
        .await
        .expect("add_learner nicht-blockierend committet");

        // Der Learner lebt in der effektiven Mitgliedschaft, aber NICHT als
        // Voter (Learner = ohne ReceiveLogs nicht in einer Voter-Config).
        let metrics = raft.metrics().borrow_watched().clone();
        let mem = metrics.membership_config.membership();
        assert!(
            mem.get_node(&learner).is_some(),
            "learner-knoten aufgenommen"
        );
        assert!(
            !mem.voter_ids().any(|v| v == learner),
            "learner ist kein voter"
        );

        // Rueckziehen: `change_membership(RemoveNodes(learner), retain=true)`
        // haelt die Voter, entfernt den Learner aus `nodes`.
        let mut victims = std::collections::BTreeSet::new();
        victims.insert(learner);
        raft.change_membership(openraft::impls::ChangeMembers::RemoveNodes(victims), true)
            .await
            .expect("remove-learner committet");
        let metrics = raft.metrics().borrow_watched().clone();
        let mem = metrics.membership_config.membership();
        assert!(
            mem.get_node(&learner).is_none(),
            "learner-aufnahme rueckgaengig"
        );
        assert!(
            mem.voter_ids().any(|v| v == me),
            "eigener voter unberuehrt (retain=true)"
        );

        // Schreibbar nach beiden Mitgliedschaftswechseln.
        raft.client_write(MetaCmd::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        })
        .await
        .expect("leader ueberlebt learner-add/-remove");

        svc.shutdown().await;
    }

    /// Task 14: `purge_group` loescht die komplette redb-Spur einer Gruppe
    /// (Log-Zeilen, SM-Zeilen, Log-Zustand, Marker) — Nachbargruppen bleiben
    /// unangetastet. Grundlage des split-reset: die rechte Genesis-Gruppe
    /// wird wieder PRISTINE, damit der erneute Install nach Re-Prepare nicht
    /// gegen eine eigene noop-Historie anlaeuft.
    #[tokio::test]
    async fn purge_group_loescht_nur_eigene_spuren() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let (gid, nachbar) = (GroupId(500), GroupId(501));
        {
            let tx = store.writer().unwrap();
            {
                let mut log = tx.open_table(LOG_TABLE).unwrap();
                log.insert(&nodaric_store::log_key(gid.0, 3)[..], b"e".as_slice())
                    .unwrap();
                log.insert(&nodaric_store::log_key(nachbar.0, 3)[..], b"n".as_slice())
                    .unwrap();
            }
            {
                let mut sm = tx.open_table(SM_TABLE).unwrap();
                sm.insert(&nodaric_store::group_key(gid.0, b"k")[..], b"v".as_slice())
                    .unwrap();
                sm.insert(
                    &nodaric_store::group_key(nachbar.0, b"k")[..],
                    b"n".as_slice(),
                )
                .unwrap();
            }
            {
                let mut st = tx.open_table(STATE_TABLE).unwrap();
                st.insert(&gid.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
                st.insert(&nachbar.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
            }
            {
                let mut mk = tx.open_table(SM_STATE_TABLE).unwrap();
                mk.insert(&gid.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
                mk.insert(&nachbar.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
            }
            tx.commit().unwrap();
        }
        svc.purge_group(gid).await.unwrap();

        let rx = store.reader().unwrap();
        for def in [LOG_TABLE, SM_TABLE] {
            let t = rx.open_table(def).unwrap();
            let (s, e) = group_bounds(gid.0);
            let e = e.unwrap();
            assert_eq!(
                t.range::<&[u8]>(&s[..]..&e[..]).unwrap().count(),
                0,
                "purged: datentabelle leer"
            );
        }
        for def in [STATE_TABLE, SM_STATE_TABLE] {
            let t = rx.open_table(def).unwrap();
            assert!(
                t.get(&gid.0.to_be_bytes()[..]).unwrap().is_none(),
                "purged: meta-zeile weg"
            );
        }
        // Nachbar bleibt vollstaendig.
        let log = rx.open_table(LOG_TABLE).unwrap();
        assert!(log
            .get(&nodaric_store::log_key(nachbar.0, 3)[..])
            .unwrap()
            .is_some());
        let sm = rx.open_table(SM_TABLE).unwrap();
        assert!(sm
            .get(&nodaric_store::group_key(nachbar.0, b"k")[..])
            .unwrap()
            .is_some());
    }

    /// Task 14 (e2e-Seam): gefrorener Sync haert die Map-Sicht zurueck —
    /// `route` bleibt auf dem alten Stand, Gruppen starten nicht; nach
    /// Auftauen holt der naechste Takt alles nach.
    #[tokio::test]
    async fn map_frozen_haelt_sync_zurueck() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        let mine = map_with(Some(shard([me, nid(2), nid(3)])));
        svc.set_map_frozen(true);
        svc.sync_from(&mine).await.unwrap();
        assert_eq!(svc.route(b"key"), None, "gefroren: map unveraendert");
        assert!(svc.groups().await.is_empty(), "gefroren: keine gruppe");
        svc.set_map_frozen(false);
        svc.sync_from(&mine).await.unwrap();
        assert!(svc.route(b"key").is_some(), "aufgetaut: sync wirkt wieder");
        svc.shutdown().await;
    }
}
