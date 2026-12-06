//! Task 7 — Waisen-GC der Datenbene (Koordinator auf dem Config-Leader).
//!
//! Der Controller-Ruling aus Task 5 (fehlgeschlagene Puts lassen ihre
//! Fragmente liegen — Abandon) und Task 6 (`delete_object` laesst ALLE
//! Chunks eines freed Objekts als Waisen) delegiert die Wiedergewinnung
//! hierher: ein Sweep sammelt Chunks ein, die KEIN lebendes Register und
//! keine Upload-Session referenziert, nachdem sie laenger als die Grace
//! [`ORPHAN_GRACE`] unbeachtet standen. Ohne diesen Pass leckt der
//! content-addressed Store fuer immer (kein Refcount, kein Loescher).
//!
//! **Referenz-Modell (exakt):**
//!
//! 1. Register-Scan ueber ALLE Shard-Gruppen der committeten Map
//!    (`MetaStateMachine::list` — lokal, wenn dieser Knoten die Gruppe
//!    fuehrt; sonst die G1-Leader-Route `/raft/{g}/list` mit Seiten a
//!    `SCAN_PAGE`). Der Scan ist eine Linearisierbarkeits-Lesung am
//!    bestaetigten Leader (local: eigener applied-Stand; remote:
//!    `ensure_linearizable` der Route) — ein frischer Register-Commit ist
//!    nie unsichtbar.
//! 2. Referenzierte Storage-Hashes (Hex-Form der T2-Routen):
//!    - `manifest_hash` jedes lebenden Registers,
//!    - `prev` jedes geladenen Manifests (V2-Referenz auf das
//!      Vorgaenger-Manifest; V1 ist immer `None`),
//!    - alle Entry-Hashes jedes geladenen Manifests (Fragmente). Der
//!      Manifest-Chunk selbst wird ueber sein `manifest_hash` erwischt
//!      (sein Storage-Key); sein Platzierungs-Key (`manifest_chunk_key`,
//!      T5) ist KEIN Storage-Key und landet nicht in der Referenzmenge —
//!      der Chunk liegt unter dem Content-Hash.
//! 3. Zeilen unter `UPLOADS_PREFIX` (`!uploads/`, Task 12): geparste
//!    Session-Zeilen referenzieren ihre Part-Hashes (In-Flight-Schutz —
//!    ein laufender Upload verliert keine Parts). Reife Zeilen (Alter >=
//!    [`UPLOAD_SWEEP_AGE`]) werden eingesammelt: die Zeile wird geloescht;
//!    bei open/aborted zusaetzlich die Part-Chunks ueber ihre Owner (T2-
//!    Route) — aber nur wenn kein lebendes Register sie referenziert
//!    (content-addressed: ein geteiltes Fragment gehoert dem Objekt). Die
//!    fruehere Blocker-Regel ("jede Session-Zeile friert den Loesch-Teil
//!    ein, weil das Format steht") ist damit beendet: die Expiry
//!    garantiert, dass der GC nie dauerhaft einfriert (Task-7-Review-
//!    Bedingung). Ein nicht parsebarer `!`-Fremdstempel zaehlt als
//!    `unparsed_rows` (referenziert nichts — nur unser Codec schreibt
//!    dort; fail-closed waere ein Dauerblocker).
//! 4. Zeilen, die kein Register parsen (etwa die MetaRecord-Form der
//!    oeffentlichen `/v1/meta`-API) referenzieren keine Chunks und
//!    zaehlen nur als `unparsed_rows` (Sichtbarkeit).
//!    shortcut: Ein kuenftiges Zeilenformat, das Chunks referenziert, muss
//!    hier explizit abgedeckt werden, sonst zaehlt es als Referenzlos.
//!
//! **Grace (In-Flight-Schutz):** Ein unreferenzierter Chunk faellt nur,
//! wenn sein Datei-Alter (Mtime ueber `GET /v1/data/inventory/stats`,
//! T2-Schwester-Route) >= `grace` ist. Zusaetzlich traegt das DELETE
//! `?max_age_ms=`: die Grace wird AM ORT der Loeschung auf dem Daten-
//! Knoten erneut geprueft — schliesst das TOCTOU-Fenster, in dem ein
//! zwischen Inventory-Scan und DELETE neu geschriebener Chunk (Re-Put
//! desselben Inhalts) sonst ein lebendes Objekt zerstoeren koennte.
//! Default [`ORPHAN_GRACE`] = 3600 s; Test-Seam = der `grace`-Parameter
//! von [`SweepDeps`] (Muster T14 `ttl_ms` / T15 `grace`). Die Session-
//! Expiry hat die eigene Frist [`UPLOAD_SWEEP_AGE`] (Default 86400 s,
//! Test-Seam `SweepDeps::upload_sweep_age`).
//!
//! **Fail-Closed-Regel:** Kann der Pass den Referenzsatz NICHT vollstaendig
//! aufbauen (eine Gruppe ohne erreichbaren Leader, ein Manifest bei keinem
//! Daten-Knoten), endet er mit NULL Loeschungen — ein unvollstaendiger
//! Referenzsatz darf nie loeschen. Unerreichbare Daten-Knoten werden
//! einzeln uebersprungen (ihr Inventory ist dann nicht lesbar).
//!
//! **tmp-Dateien (T1-M1):** Ein SIGKILL mitten im Put hinterlaesst
//! `<hex>.chunk.<pid>.<seq>.tmp`, die das Inventory nie sieht. Sie werden
//! NICHT hier geerntet, sondern bei `ChunkStore::open` (nodaric-data, T1-
//! Review-Fix): der Koordinator ist remote und erreicht lokale tmp-Dateien
//! nicht — `open` laeuft bei jedem Neustart und erntet den ueberlebenden
//! Muell toter Prozesse.
//!
//! **Koordination:** der Sweep laeuft auf dem Config-Leader (Node-Runtime,
//! Planner-Takt — Leader-Guard wie der Planner; ein Referenz-Scan pro
//! Takt). Double-Sweeps (Fuehrungswechsel mitten im Pass) sind harmlos:
//! DELETE ist idempotent und die Grace waechzt nach.

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodaric_config::{ConfigRole, ShardMap, ShardWire};
use nodaric_raftbase::NodeId;
use serde::Deserialize;

use crate::meta_group_key;
use crate::object::{parse_manifest, parse_register, Manifest, UPLOADS_PREFIX};
use crate::service::MetaService;
use crate::sm::MetaCmd;
use crate::uploads::{parse_session, SessionPhase, SessionRow};

/// Standard-Grace: ein unreferenzierter Chunk faellt erst nach einer
/// Stunde — deutlich ueber jedem In-Flight-Put (Fragment-Stream +
/// Register-Commit + all-applied-Ack, Sekunden), weit unter menschlicher
/// Reaktionszeit. Test-Seam: [`SweepDeps::grace`]. Reihenfolge (Task 18):
/// `[data].orphan_grace_s` (Config) > diese Konstante > Test-Seam.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(3600);

/// Standard-Alter einer Upload-Session bis zur Einsammlung (Task 12):
/// 86400 s = 24 h — deutlich ueber jedem realistischen Multipart-Upload,
/// damit eine laufende Session nie eingesammelt wird. Reife open/aborted-
/// Sessions verlieren Zeile + unreferenzerte Part-Chunks; completed-
/// Residuen nur ihre Zeile. Test-Seam: [`SweepDeps::upload_sweep_age`]
/// (e2e-Seam `Duration::ZERO`: jede Session ist reif). Reihenfolge
/// (Task 18): `[data].upload_sweep_age_s` > diese Konstante > Test-Seam.
pub const UPLOAD_SWEEP_AGE: Duration = Duration::from_secs(86400);

/// Seitengroesse des Register-Scans — dieselbe Kappe wie die G1-List-Route
/// (`LIST_MAX_KEYS_CAP`, api.rs): Seiten mit Cursor `start_after`, bis eine
/// kurze Seite kommt.
const SCAN_PAGE: usize = 1000;

/// Einzel-Request-Frist je HTTP-Aufruf (Inventory, Manifest-GET, DELETE,
/// Leader-List): ein haengender Knoten darf den Sweep nicht aufhalten —
/// uebersprungen/mit Null-Loeschungen geht der Pass weiter (fail-closed).
const HTTP_TIMEOUT: Duration = Duration::from_secs(2);

/// Abhaengigkeiten eines Sweeps (Muster `WriteDeps`, Task 5): die
/// committete Config-Rolle (Map + Mitglieder-adressen), der MetaService
/// (Register-Scan ueber die Gruppen-Handles), die Grace und das
/// Session-Alter — der Test kann beide auf `Duration::ZERO` setzen (e2e-
/// Seam wie T14s `ttl_ms`).
pub struct SweepDeps<'a> {
    pub role: &'a ConfigRole,
    pub meta: &'a MetaService,
    pub grace: Duration,
    /// Frist bis zur Session-Expiry (Task 12; [`UPLOAD_SWEEP_AGE`]).
    pub upload_sweep_age: Duration,
}

/// Ergebnis eines Sweep-Passes — fuer Protokoll und Tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Tatsaechlich geloeschte Chunks (Summe ueber alle Daten-Knoten; ein
    /// Chunk auf r Knoten zaehlt r-fach).
    pub deleted: usize,
    /// Summe der Groessen der geloeschten Chunks (aus dem Stats-Scan).
    pub bytes_freed: u64,
    /// Inventory-Eintraege, die die Referenzmenge nennt und bleiben.
    pub kept_referenced: usize,
    /// Unreferenzierte, aber juengere als die Grace-Chunks (In-Flight-
    /// Schutz — der naechste Takt holt sie, wenn sie reif sind).
    pub kept_fresh: usize,
    /// Geparste Register-Zeilen ueber alle Gruppen.
    pub registers_scanned: usize,
    /// Zeilen unter `!uploads/` (Task 12): gezaehlt — lebende Sessions
    /// referenzieren ihre Part-Hashes, reife werden eingesammelt (die
    /// fruehere Blocker-Regel ist beendet).
    pub session_rows: usize,
    /// Reife Session-Zeilen (open/aborted/completed) dieses Passes: Zeile
    /// geloescht, bei open/aborted zusaetzlich die unreferenzerten
    /// Part-Chunks.
    pub sessions_expired: usize,
    /// Part-Chunks reifer Sessions, getilgt ueber ihre Owner ( nur wenn
    /// kein lebendes Register sie referenziert).
    pub session_chunks_deleted: usize,
    /// Zeilen, die kein Register parsen (MetaRecord-Form etc.).
    pub unparsed_rows: usize,
}

/// Ein Inventory-Stat-Eintrag der T2-Schwester-Route
/// (`GET /v1/data/inventory/stats`): Hash als 64-stelliges Hex, Groesse
/// und Mtime in Millisekunden seit der Epoch.
#[derive(Debug, Deserialize)]
struct ChunkStatWire {
    hash: String,
    size: u64,
    mtime_ms: u64,
}

/// Eine Zeile der G1-Leader-List-Route (`/raft/{g}/list`, api.rs) —
/// Key/Value als UTF-8-Strings (Put-Contract; Register-Keys sind es).
#[derive(Debug, Deserialize)]
struct RawHitWire {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct LeaderListResp {
    entries: Vec<RawHitWire>,
}

/// Ein Sweep-Pass auf dem Config-Leader — siehe Modul-Doku: Referenz-Scan
/// (fail-closed), dann pro Daten-Knoten Inventory -> unreferenzerte, reife
/// Chunks loeschen (Grace am Ort via `?max_age_ms=`).
pub async fn orphan_sweep(deps: &SweepDeps<'_>) -> SweepReport {
    let map = deps.role.local_shard_map().await;
    let data_addrs = data_node_addrs(&map);
    let mut rep = SweepReport::default();
    let now_ms = epoch_now_ms();

    // Phase 1: Referenz-Scan ueber ALLE Shard-Gruppen der committeten Map.
    let mut referenced: HashSet<String> = HashSet::new();
    // Reife Session-Zeilen (Task 12): (Zeilen-Key, Zeile) — open/aborted
    // verlieren Zeile + unreferenzerte Part-Chunks; completed nur die Zeile.
    let mut expired: Vec<(Vec<u8>, SessionRow)> = Vec::new();
    let mut completed_expired: Vec<Vec<u8>> = Vec::new();
    for shard in map.shards.values() {
        let rows = match scan_group_rows(deps.meta, shard).await {
            Ok(rows) => rows,
            Err(e) => {
                // Fail-Closed: ein unvollstaendiger Referenzsatz darf nie
                // loeschen — der Pass endet mit Null-Loeschungen.
                tracing::warn!(
                    "chunk-gc: Register-Scan von Gruppe {:?} fehlgeschlagen — Pass abgebrochen: {e}",
                    shard.id
                );
                return rep;
            }
        };
        for (key, value) in rows {
            if key.starts_with(UPLOADS_PREFIX) {
                // Task 12: Session-Zeilen referenzieren ihre Part-Hashes
                // (In-Flight-Schutz); reife Zeilen kommen in die Expiry-
                // Liste. Ein nicht parsebarer Fremdstempel referenziert
                // nichts (shortcut: nur unser Codec schreibt unter
                // `!uploads/` — fail-closed zaehlte ihn als Blocker und
                // war ein Dauerblocker).
                rep.session_rows += 1;
                match parse_session(&value) {
                    Ok(row) => {
                        if session_expired(row.created_at_ms, now_ms, deps.upload_sweep_age) {
                            // Reif: die Zeile faellt raus — ihre Parts
                            // zaehlen AB hier nicht mehr als Referenzen
                            // (sonstueberlebte sie der Ziel-Loescher unten
                            // sich selbst). completed-Residuen verlieren nur
                            // die Zeile (die Parts referenziert das Objekt).
                            if row.phase == SessionPhase::Completed {
                                completed_expired.push(key.clone());
                            } else {
                                expired.push((key.clone(), row));
                            }
                        } else {
                            // Lebende Session: ihre Parts sind Referenzen
                            // (In-Flight-Schutz — ein laufender Upload
                            // verliert keine Parts).
                            for part in &row.parts {
                                if part.len > 0 {
                                    referenced.insert(hex32(&part.hash));
                                }
                            }
                        }
                    }
                    Err(_) => rep.unparsed_rows += 1,
                }
                continue;
            }
            match parse_register(&value) {
                Ok(register) => {
                    rep.registers_scanned += 1;
                    // Der Manifest-Chunk selbst: Storage-Key = manifest_hash.
                    referenced.insert(hex32(&register.manifest_hash));
                    match fetch_manifest(
                        deps.meta.raft_client(),
                        &data_addrs,
                        &register.manifest_hash,
                    )
                    .await
                    {
                        Ok(manifest) => {
                            if let Some(prev) = manifest.prev {
                                referenced.insert(hex32(&prev));
                            }
                            for entry in &manifest.entries {
                                referenced.insert(hex32(&entry.hash));
                            }
                        }
                        Err(e) => {
                            // Wie oben: kein vollstaendiger Referenzsatz ->
                            // kein Loeschen (die Fragmente dieses Registers
                            // waeren sonst schutzlos).
                            tracing::warn!("chunk-gc: {e} — Pass abgebrochen (fail-closed)");
                            return rep;
                        }
                    }
                }
                // Nicht-Register-Zeile (MetaRecord-Form der oeffentlichen
                // API referenziert keine Chunks) — nur zaehlen.
                Err(_) => rep.unparsed_rows += 1,
            }
        }
    }

    // Phase 1b: Session-Expiry (Task 12) — reife Zeilen + ihre
    // unreferenzerten Part-Chunks. Zuerst die Chunks (idempotentes DELETE
    // ueber die festgehaltenen Owner), dann die Zeile: ein Absturz dazwischen
    // wiederholt den naechsten Takt; ueberlebende Chunks holt die
    // Waisen-GC (Phase 2) nach der Grace ein. Ein Part-Chunk, den ein
    // lebendes Register referenziert (content-addressed, Ledger H1), bleibt
    // stehen — er gehoert dem Objekt. Die Chunk-Loeschung traegt die Grace
    // (`?max_age_ms=` — wie Phase 2): ein zwischen Scan und DELETE neu
    // geschriebener Chunk (Re-Put desselben Inhalts, TOCTOU s. Modul-Doku)
    // ueberlebt; als zu frisch abgelehnte Parts holt die Waisen-GC in einem
    // spaeteren Takt ein (die Zeile ist dann schon weg).
    for (row_key, row) in &expired {
        for part in &row.parts {
            if part.len == 0 {
                continue; // Leerer Part: kein Chunk.
            }
            let hex = hex32(&part.hash);
            if referenced.contains(&hex) {
                continue;
            }
            for owner in &part.owners {
                let Some(addr) = member_addr(&map, *owner) else {
                    continue;
                };
                match delete_chunk(deps.meta.raft_client(), addr, &hex, deps.grace).await {
                    Ok(true) => {
                        rep.session_chunks_deleted += 1;
                        rep.bytes_freed += part.len;
                    }
                    // Die Grace am Ort hat abgelehnt: zu frisch (Re-Put?) —
                    // bleibt stehen, die Waisen-GC holt ihn spaeter ein.
                    Ok(false) => tracing::debug!(
                        "chunk-gc: Session-Part-Chunk {hex} an {addr}: zu frisch fuer die Grace — bleibt stehen"
                    ),
                    Err(e) => {
                        tracing::warn!("chunk-gc: Session-Part-Chunk {hex} an {addr}: {e}")
                    }
                }
            }
        }
        match delete_sm_row(deps.meta, row_key).await {
            Ok(()) => rep.sessions_expired += 1,
            Err(e) => tracing::warn!(
                "chunk-gc: Session-Zeile {}: {e} (naechster Takt)",
                String::from_utf8_lossy(row_key)
            ),
        }
    }
    // Completed-Residuen (Zeilen-Loeschung nach dem Register-Commit war
    // fehlgeschlagen): nur die Zeile — die Parts referenziert das Objekt.
    for row_key in &completed_expired {
        match delete_sm_row(deps.meta, row_key).await {
            Ok(()) => rep.sessions_expired += 1,
            Err(e) => tracing::warn!(
                "chunk-gc: completed Session-Zeile {}: {e} (naechster Takt)",
                String::from_utf8_lossy(row_key)
            ),
        }
    }

    // Phase 2: pro Daten-Knoten Inventory -> unreferenzerte, reife Chunks.
    for addr in &data_addrs {
        let stats = match fetch_inventory_stats(deps.meta.raft_client(), addr).await {
            Ok(stats) => stats,
            Err(e) => {
                // Unerreichbarer Knoten: uebersprungen (sein Inventory ist
                // nicht lesbar); die uebrigen werden weiterhin gefahren.
                tracing::warn!(
                    "chunk-gc: Inventory von {addr} nicht erreichbar — Knoten uebersprungen: {e}"
                );
                continue;
            }
        };
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &stats, deps.grace, now_ms);
        rep.kept_referenced += kept_ref;
        rep.kept_fresh += kept_fresh;
        for (hash, size) in doomed {
            match delete_chunk(deps.meta.raft_client(), addr, &hash, deps.grace).await {
                Ok(true) => {
                    rep.deleted += 1;
                    rep.bytes_freed += size;
                }
                // Die Grace am Ort hat abgelehnt: zwischen Inventory-Scan
                // und DELETE wurde der Chunk neu geschrieben (Re-Put) —
                // er ist lebend und bleibt stehen.
                Ok(false) => tracing::debug!(
                    "chunk-gc: {hash} an {addr}: zu frisch fuer die Grace (neue Schreibung?) — bleibt stehen"
                ),
                Err(e) => tracing::warn!("chunk-gc: DELETE {hash} an {addr}: {e}"),
            }
        }
    }
    rep
}

/// Reine Entscheidung (Unit-Test-Fundament, Muster `Planner::plan_split`):
/// aus einem Inventory-Scan eines Daten-Knotens + Referenzmenge + Grace ->
/// welche Chunks darf dieser Pass loeschen. Referenz gewinnt immer; ein
/// Chunk juenger als die Grace bleibt (In-Flight-Schutz); der Rest ist reif.
fn plan_deletions(
    referenced: &HashSet<String>,
    stats: &[ChunkStatWire],
    grace: Duration,
    now_ms: u64,
) -> (Vec<(String, u64)>, usize, usize) {
    let grace_ms = grace.as_millis().min(u64::MAX as u128) as u64;
    let mut doomed = Vec::new();
    let mut kept_referenced = 0usize;
    let mut kept_fresh = 0usize;
    for stat in stats {
        if referenced.contains(&stat.hash) {
            kept_referenced += 1;
            continue;
        }
        if now_ms.saturating_sub(stat.mtime_ms) < grace_ms {
            kept_fresh += 1;
            continue;
        }
        doomed.push((stat.hash.clone(), stat.size));
    }
    (doomed, kept_referenced, kept_fresh)
}

/// Alle Zeilen (Key, Value) einer Shard-Gruppe — lokal, wenn dieser Knoten
/// die Gruppe fuehrt (linearisierbare Direktlesung des eigenen applied-
/// Stands), sonst ueber die G1-Leader-Route `/raft/{g}/list` (Seiten a
/// `SCAN_PAGE`, Cursor `start_after`; ein 503-Follower oder eine tote
/// Adresse -> naechste Replika-Adresse). Alle fehlschlagen -> `Err`: der
/// Pass bricht fail-closed ab, ein unvollstaendiger Referenzsatz loescht
/// nie. pub (Task 14): der Rebuild-Koordinator wiederverwendet denselben
/// Register-Scan ueber alle Shard-Gruppen (seine Politik ist fail-open —
/// Erkennung ist nicht-destruktiv, s. rebuild.rs).
pub async fn scan_group_rows(
    meta: &MetaService,
    shard: &ShardWire,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    // Lokaler Pfad: nur als bestaetigter Leader — ein Follower lasse seinen
    // applied-Stand hinter dem Leader zurueck (ein frischer Register-Commit
    // duerfte nie unsichtbar sein).
    if let Some(handle) = meta.handle(shard.id).await {
        if handle.raft.current_leader().await == Some(meta.node()) {
            let mut out = Vec::new();
            let mut after: Option<Vec<u8>> = None;
            loop {
                let hits = handle
                    .sm
                    .list(b"", after.as_deref(), SCAN_PAGE)
                    .map_err(|e| format!("sm.list: {e}"))?;
                if hits.is_empty() {
                    return Ok(out);
                }
                let len = hits.len();
                after = Some(hits[len - 1].key.clone());
                out.extend(hits.into_iter().map(|h| (h.key, h.value)));
                if len < SCAN_PAGE {
                    return Ok(out);
                }
            }
        }
    }

    // Remote-Pfad: Leader-Erkundung ueber die Replika-Adressen (Muster
    // `fetch_leader_stats`, Runtime) — die G1-Route bestaetigt die Fuehrung
    // selbst (`ensure_linearizable`; ein Follow antwortet 503).
    let client = meta.raft_client();
    let gkey = meta_group_key(shard.id);
    let mut addrs: Vec<String> = Vec::new();
    for replica in shard.replicas {
        if let Some(a) = meta.member_addr(replica) {
            if !a.is_empty() && !addrs.contains(&a) {
                addrs.push(a);
            }
        }
    }
    for addr in &addrs {
        let mut after: Option<String> = None;
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut complete = true;
        loop {
            let mut query: Vec<(&str, String)> = vec![("limit", SCAN_PAGE.to_string())];
            if let Some(a) = &after {
                query.push(("start_after", a.clone()));
            }
            let res = client
                .get(format!("http://{addr}/raft/{gkey}/list"))
                .query(&query)
                .timeout(HTTP_TIMEOUT)
                .send()
                .await;
            let Ok(res) = res else {
                complete = false;
                break;
            };
            if !res.status().is_success() {
                // 503 (Follow/kein Leader), 404 (nicht lokal repliziert), ...
                complete = false;
                break;
            }
            let body: LeaderListResp = match res.json().await {
                Ok(b) => b,
                Err(_) => {
                    complete = false;
                    break;
                }
            };
            let len = body.entries.len();
            if len == 0 {
                break; // kurze Seite: Scan fertig.
            }
            after = Some(body.entries[len - 1].key.clone());
            rows.extend(
                body.entries
                    .into_iter()
                    .map(|e| (e.key.into_bytes(), e.value.into_bytes())),
            );
            if len < SCAN_PAGE {
                break;
            }
        }
        if complete {
            return Ok(rows);
        }
    }
    Err(format!(
        "Gruppe {:?}: kein erreichbarer Leader ueber {:?}",
        shard.id, addrs
    ))
}

/// Laedt den Manifest-Chunk zu `manifest_hash` vom ersten Daten-Knoten, der
/// ihn liefert — BLAKE3-verifiziert gegen den deklarierten Hash
/// (Integritaets-Vertrag design.md:81: ein Chunk, der nicht zum Hash passt,
/// liefert nie; eine beschaedigte Kopie auf Knoten A wuerde sonst wie ein
/// korrektes Manifest zaehlen). Streng geparst; kein Knoten -> `Err` (der
/// Pass bricht fail-closed ab). pub (Task 14): der Rebuild-Koordinator
/// liest Manifeste content-addressed ueber dieselbe Route — bewusst NICHT
/// ueber die Platzierung (manifest_chunk_key): bei Mitgliedschafts-Drift
/// zwischen Write und Read koennte die Platzierung streuen (Ledger H4) und
/// das Manifest "unsichtbar" werden — ein ueberlebender Traeger liefert es
/// immer.
pub async fn fetch_manifest(
    client: &reqwest::Client,
    addrs: &[String],
    manifest_hash: &[u8; 32],
) -> Result<Manifest, String> {
    let hex = hex32(manifest_hash);
    for addr in addrs {
        let Ok(res) = client
            .get(format!("http://{addr}/v1/data/chunk/{hex}"))
            .timeout(HTTP_TIMEOUT)
            .send()
            .await
        else {
            continue;
        };
        if !res.status().is_success() {
            continue;
        }
        let Ok(bytes) = res.bytes().await else {
            continue;
        };
        if *blake3::hash(&bytes).as_bytes() != *manifest_hash {
            continue;
        }
        return parse_manifest(&bytes).map_err(|e| format!("manifest {hex}: {e}"));
    }
    Err(format!("manifest {hex} bei keinem Daten-Knoten"))
}

/// Inventory-Scan eines Daten-Knotens (T2-Schwester-Route, G1 via
/// raft_client): `[{hash, size, mtime_ms}]`.
async fn fetch_inventory_stats(
    client: &reqwest::Client,
    addr: &str,
) -> Result<Vec<ChunkStatWire>, String> {
    let res = client
        .get(format!("http://{addr}/v1/data/inventory/stats"))
        .timeout(HTTP_TIMEOUT)
        .send()
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    if !res.status().is_success() {
        return Err(format!("{addr}: HTTP {}", res.status()));
    }
    res.json()
        .await
        .map_err(|e| format!("{addr}: antwort unlesbar: {e}"))
}

/// Task-7-Loeschung mit Grace am Ort: `DELETE /v1/data/chunk/{hash}?
/// max_age_ms=<grace>` — der Daten-Knoten prueft das Mtime-Fenster BEIM
/// Loeschen (TOCTOU-Schliessung, s. Modul-Doku). Rueckgabe `true` =
/// wirklich geloescht; `false` = zu frisch abgelehnt (oder fehlte).
async fn delete_chunk(
    client: &reqwest::Client,
    addr: &str,
    hash: &str,
    grace: Duration,
) -> Result<bool, String> {
    let grace_ms = grace.as_millis().min(u64::MAX as u128) as u64;
    let res = client
        .delete(format!("http://{addr}/v1/data/chunk/{hash}"))
        .query(&[("max_age_ms", grace_ms.to_string())])
        .timeout(HTTP_TIMEOUT)
        .send()
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    if !res.status().is_success() {
        return Err(format!("{addr}: HTTP {}", res.status()));
    }
    let body: serde_json::Value = res
        .json()
        .await
        .map_err(|e| format!("{addr}: antwort unlesbar: {e}"))?;
    Ok(body["deleted"].as_bool().unwrap_or(false))
}

/// Adressen aller Daten-Knoten aus der committeten Mitglieder-Liste
/// (dedupliziert, leere Adressen fallen weg). Chunks liegen nur auf
/// Knoten mit `data_weight > 0`, aber auch ein gewichts-0-Knoten kann
/// Alt-Bestand halten — der Sweep faehrt ALLE Mitglieder ein (ein
/// unerreichbarer wird einzeln uebersprungen). pub (Task 14): der
/// Rebuild-Koordinator fuellt dieselbe Liste fuer `fetch_manifest`.
pub fn data_node_addrs(map: &ShardMap) -> Vec<String> {
    let mut addrs: Vec<String> = Vec::new();
    for peer in map.members.values() {
        if !peer.addr.is_empty() && !addrs.contains(&peer.addr) {
            addrs.push(peer.addr.clone());
        }
    }
    addrs
}

/// Adresse eines Owners aus der committeten Mitglieder-Liste — die
/// Session-Part-Chunks liegen bei ihren festgehaltenen Ownern (E13); der
/// Map-Key ist die 32-stellige Hex-Node-ID.
fn member_addr(map: &ShardMap, id: NodeId) -> Option<&str> {
    let hex: String = id.0.iter().map(|b| format!("{b:02x}")).collect();
    map.members
        .get(&hex)
        .map(|p| p.addr.as_str())
        .filter(|a| !a.is_empty())
}

/// Idempotenter Zeilen-Loesch-Commit fuer den Session-Sweep (Task 12):
/// Route -> gepinnte Gruppe -> `client_write` mit Frist. Kein all-applied-
/// Ack: der naechste Takt scannt linearisierbar (ReadIndex) — ein
/// committeter Loescher ist nie wieder sichtbar; Apply-Lag verzoegert
/// nur den Retry um einen Takt.
async fn delete_sm_row(meta: &MetaService, key: &[u8]) -> Result<(), String> {
    let gid = meta
        .route(key)
        .ok_or_else(|| "kein shard fuer die zeile (map leer?)".to_string())?;
    let raft = meta
        .pinned_group(gid)
        .await
        .ok_or_else(|| format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))?;
    tokio::time::timeout(
        Duration::from_secs(2),
        raft.client_write(MetaCmd::Delete { key: key.to_vec() }),
    )
    .await
    .map_err(|_| "write ack timeout".to_string())?
    .map_err(|e| format!("client_write: {e}"))?;
    Ok(())
}

/// Reine Entscheidung (Unit-Test-Fundament, Muster `plan_deletions`): eine
/// Session-Zeile ist reif, wenn ihr Alter (now - created_at_ms) die
/// Expiry-Frist erreicht. Frist 0: JEDE Zeile ist reif (e2e-Seam); eine Uhr
/// vor der Epoch saettigt das Alter auf 0 -> reif (loesende Richtung, wie
/// `epoch_now_ms`).
fn session_expired(created_at_ms: u64, now_ms: u64, age: Duration) -> bool {
    let age_ms = age.as_millis().min(u64::MAX as u128) as u64;
    now_ms.saturating_sub(created_at_ms) >= age_ms
}

/// 64-stelliges Kleinbuchstaben-Hex — die Form der T2-Routen (Referenz-
/// menge und Inventory-Hashes vergleichen sich direkt als Strings).
fn hex32(hash: &[u8; 32]) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

/// Jetzt als Millisekunden seit der Epoch; eine Uhr vor der Epoch zaehlt
/// als u64::MAX (dann ist JEDE Datei "genug alt" — fuer die Grace die
/// loesende, nie die schonende Richtung).
fn epoch_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(hex: &str, size: u64, mtime_ms: u64) -> ChunkStatWire {
        ChunkStatWire {
            hash: hex.to_string(),
            size,
            mtime_ms,
        }
    }

    /// Brief Step 1: ein referenzierter Chunk ueberlebt immer — auch wenn
    /// er ural ist (das Referenz-Argument schlaegt die Grace).
    #[test]
    fn referenced_survives() {
        let hex = "ab".repeat(32);
        let referenced = HashSet::from([hex.clone()]);
        let stats = [stat(&hex, 10, 0)]; // Mtime 0 = "uraeltester" Fall.
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &stats, Duration::from_secs(3600), u64::MAX);
        assert!(doomed.is_empty(), "referiert bleibt immer");
        assert_eq!(kept_ref, 1);
        assert_eq!(kept_fresh, 0);
    }

    /// Brief Step 1: ein unreferenzierter Chunk faellt, sobald sein Alter
    /// die Grace erreicht (3600 s genau = reif; 3599 s = noch nicht).
    #[test]
    fn unreferenced_after_grace_deleted() {
        let hex = "cd".repeat(32);
        let referenced = HashSet::new();
        let grace = Duration::from_secs(3600);
        // Alter genau 3600 s -> reif.
        let stats = [stat(&hex, 7, 1_000)];
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &stats, grace, 1_000 + 3_600_000);
        assert_eq!(doomed, vec![(hex.clone(), 7)], "reif nach Grace");
        assert_eq!((kept_ref, kept_fresh), (0, 0));
        // Alter 3599 s -> noch nicht reif.
        let (doomed, _, kept_fresh) = plan_deletions(&referenced, &stats, grace, 1_000 + 3_599_000);
        assert!(doomed.is_empty(), "3599 s < 3600 s Grace");
        assert_eq!(kept_fresh, 1);
    }

    /// Brief Step 1: ein frischer Chunk (In-Flight-Schutz) bleibt stehen —
    /// unreferenziert, aber juenger als die Grace.
    #[test]
    fn fresh_chunk_kept() {
        let hex = "ef".repeat(32);
        let referenced = HashSet::new();
        let stats = [stat(&hex, 3, 5_000)];
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &stats, Duration::from_secs(3600), 6_000);
        assert!(doomed.is_empty(), "1 s alt < 3600 s Grace");
        assert_eq!(kept_fresh, 1);
        assert_eq!(kept_ref, 0);
        // Zukuenftiges Mtime (Clock-Skew): Alter saettigt auf 0 -> bleibt.
        let (doomed, _, kept_fresh) =
            plan_deletions(&referenced, &stats, Duration::from_secs(3600), 1_000);
        assert!(doomed.is_empty());
        assert_eq!(kept_fresh, 1);
    }

    /// Grace-Seam: `Duration::ZERO` (e2e-Test-Seam) laesst JEDEN
    /// unreferenzerten Chunk fallen — frische wie alte.
    #[test]
    fn grace_null_seam_laesst_alles_fallen() {
        let referenced = HashSet::from(["aa".repeat(32)]);
        let stats = [
            stat(&"aa".repeat(32), 1, u64::MAX), // "zukunft" + referenziert.
            stat(&"bb".repeat(32), 2, u64::MAX), // frische waise.
            stat(&"cc".repeat(32), 3, 0),        // alte waise.
        ];
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &stats, Duration::ZERO, u64::MAX);
        assert_eq!(kept_ref, 1, "referiert bleibt auch bei Grace 0");
        assert_eq!(kept_fresh, 0, "Grace 0: nichts bleibt frisch");
        let doomed_hashes: Vec<String> = doomed.iter().map(|(h, _)| h.clone()).collect();
        assert_eq!(doomed_hashes, vec!["bb".repeat(32), "cc".repeat(32)]);
    }

    /// Task 12: Session-Expiry — reif, wenn das Alter die Frist erreicht
    /// (86400 s genau = reif, 86399 s = nicht); Frist 0 (e2e-Seam) laesst
    /// JEDE Zeile fallen; ein in der Zukunft liegendes created_at (Clock-
    /// Skew) saettigt das Alter auf 0 -> NICHT reif (schonende Richtung —
    /// eine junge Session darf nie frueh fallen).
    #[test]
    fn session_expiry_reife_grenzen() {
        let age = Duration::from_secs(86400);
        assert!(
            !session_expired(1_000, 1_000 + 86_399_000, age),
            "1 s zufrueh"
        );
        assert!(
            session_expired(1_000, 1_000 + 86_400_000, age),
            "genau reif"
        );
        assert!(session_expired(1_000, 1_000_000, Duration::ZERO), "Seam 0");
        assert!(
            !session_expired(u64::MAX, 0, age),
            "Clock-Skew (created in der Zukunft): Alter 0 -> bleibt"
        );
    }
}
