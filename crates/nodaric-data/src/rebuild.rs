//! Task 14 — Rebuild-Erkennung + persistierte Job-Queue (Koordinator auf
//! dem Config-Leader; Design D, design-plan3 §D).
//!
//! Der Koordinator scannt im Planner-Takt die Register aller lebenden
//! Objekte, laedt ihre Manifeste und prueft je Fragment-Eintrag die Owner:
//! ein Owner, der NICHT in der committeten Mitgliedschaft steht ("fehlender
//! Owner") oder der Dead-Check (Plan-1-Dead-Node-Cache) als tot meldet
//! ("toter Owner"), losesst ein Rebuild-Job aus:
//!
//! ```text
//! Job = { chunk, missing_owner, sources (Adressen der uebrigen Owner),
//!         target (Ring-Vorschlag, disjunkt zu Quellen + fehlendem Owner),
//!         state = queued, bytes_total }
//! ```
//!
//! Der Worker (Task 15) zieht die Jobs aus der Queue; dieser Task besitzt
//! nur die Erzeugung + Persistenz + Re-Admission.
//!
//! **Scan-Modell (Wiederverwendung, kein zweiter Scan-Pfad):** der
//! Register-Scan ueber alle Shard-Gruppen ist die Maschinery aus
//! [`nodaric_meta::gc_chunks::scan_group_rows`] (lokal als bestaetigter
//! Leader, sonst die G1-Leader-Route); das Manifest wird content-addressed
//! ueber [`nodaric_meta::gc_chunks::fetch_manifest`] geladen (erster
//! Daten-Knoten mit BLAKE3-Korrektheit, streng geparst).
//!
//! **Manifest-unerreichbar = warn + Objekt uebersprungen (KEIN Job):** das
//! Manifest laeuft content-addressed (Storage-Key = manifest_hash) und
//! NICHT ueber seine Platzierung — bei Mitgliedschafts-Drift zwischen Write
//! und Read koennte die Platzierung streuen (Ledger H4, Task 5) und ein
//! platzierungs-basierter Blick bliebe blind gegenueber ueberlebenden
//! Traegern. Ohne Manifest gibt es keine Entries und damit keine Quellen —
//! ein Job ist nicht bildebbar. Truly stranded Manifeste (alle r Owner tot)
//! sind eine Datenverlust-Klasse ausserhalb der Rebuild-Erkennung (kein
//! Replikat mehr als Quelle) — ledger-Notiz im Report.
//!
//! **Mitgliedschaft ist die Autoritaet:** Mitglieder und Adressen kommen
//! aus der committeten Config-Map (`local_shard_map()`); der Dead-Check ist
//! eine injizierte Naht (Runtime: Plan-1-SharedView, `PeerState::Dead`;
//! Tests: explizite Menge). `Suspect` (einzelner Ping-Fehlschlag) ist zu
//! aggressiv fuer einen Rebuild — nur der bestaetigt Tote zaehlt. Eine
//! geaenderte Owner-Adresse (Rejoin) ist damit automatisch-frisch: Quellen
//! tragen die AKTUELLE Adresse aus der Map.
//!
//! **Ziel-Regel (Brief):** `target` = Ergebnis von `place()` (Ring-Ordnung
//! ab dem Startpunkt des Chunk-Keys) abzueglich Quellen, fehlender Owner
//! und bereits vergebener Ziele (bestehende Queue-Jobs + dieses Passes). Ist kein
//! Knoten frei (z. B. r=3 auf drei Knoten, ein tot), gibt es KEINEN Job —
//! die Replikation ist erst mit weiteren Knoten wiederherstellbar (warn).
//! Der Platzierungs-Key des Ziels ist der Content-Hash: content-gleiche
//! Fragmente zielen deterministisch auf denselben Ersatz-Knoten.
//!
//! **Persistenz:** die Queue liegt als JSON unter
//! `data_dir/rebuild-queue.json`; einziger Writer = der Koordinator-Task
//! (atomares Schreiben: tmp + fsync + rename + Verzeichnis-fsync). Ein
//! Neustart laedt die Datei: queued UND running werden re-admittiert —
//! running-Jobs wird der Worker idempotent erneut ausfuehrt (Task 15).
//! Beschaedigte/unbekannte Datei-Version: warn + leer — die Jobs sind aus
//! dem Cluster-Zustand re-ableitbar (die Datei traegt Idempotenz +
//! State-Historie, nicht die einzige Wahrheit).
//!
//! **Fehlerpolitik: warn, nie panic.** Erkennung ist nicht-destruktiv —
//! eine unerreichbare Gruppe verschiebt ihre Jobs nur um einen Takt
//! (fail-open, anders als der Loesch-Sweep, der fail-closed endet); der
//! naechste Takt retryt. Die Erkennung ist idempotent: Dedupe ueber
//! (chunk, missing_owner) gegen die bestehende Queue (beliebiger State —
//! failed-Retries sind Worker-Politik, Task 15).
//!
//! **Ledger-Notizen:**
//! - Upload-Session-Zeilen (`!uploads/`) werden NICHT gescannt: laufende
//!   Parts gehoeren der Upload-Expiry + Waisen-GC (Task 12/7); abge-
//!   schlossene Parts sind via Register/Manifest abgedeckt.
//! - Content-geteilte Fragmente mehrerer Objekte mit demselben toten Owner
//!   dedupen auf einen Job (Brief-Regel); der Worker (Task 15) muss beim
//!   Abarbeiten ALLE Manifeste updaten, die den Chunk referenzieren — im
//!   Report vermerkt.
//! - `failed`-Jobs blockieren die erneute Einreihung (Dedupe beliebiger
//!   State); ein Retry-Policy (failed -> queued) waere Worker-Politik.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use nodaric_config::{ConfigRole, PeerWire, ShardMap};
use nodaric_meta::gc_chunks::{data_node_addrs, fetch_manifest, scan_group_rows};
use nodaric_meta::{parse_register, Manifest, MetaService, NodeId, ObjectRegister, UPLOADS_PREFIX};

use crate::placement;
use crate::write::{RingInfo, RingMember};
use serde::{Deserialize, Serialize};

/// Schema-Version der Queue-Datei (Migrationsschutz fuer Task 15/16):
/// unbekannte Version -> warn + leer (Jobs sind re-ableitbar).
const QUEUE_VERSION: u32 = 1;

// ---------------------------------------------------------------------------
// Job + Lebenszyklus
// ---------------------------------------------------------------------------

/// Lebenszyklus eines Rebuild-Jobs (Brief Task 14/15): queued -> running
/// (Task 15 beansprucht) -> done|failed. Dieser Task owns nur das
/// Einreihen + Persistenz + Re-Admission; die Uebergange setzt der Worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    /// Neu eingereiht (Erkennung oder Re-Admission nach Neustart).
    Queued,
    /// Der Worker (Task 15) hat den Job uebernommen.
    Running,
    /// Abgeschlossen (Manifest V2 committet — Task 15).
    Done,
    /// Fehlgeschlagen (Retry-Politik = Task 15).
    Failed,
}

/// Ein Rebuild-Job (Brief-Vertrag). Wire-Form im Queue-File: `chunk` und
/// `object_key` als Kleinbuchstaben-Hex (menschlich lesbar + stabil);
/// `missing_owner`/`target` als 32-stelliges Hex (serde von `NodeId`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildJob {
    /// Eindeutige Job-ID (vergeben von der Queue; monoton ueber Neustarts).
    pub id: u64,
    /// Storage-Key des Fragments (BLAKE3 des Inhalts).
    #[serde(with = "chunk_hex")]
    pub chunk: [u8; 32],
    /// SM-Zeilen-Key des Objekts (`bucket\0key`) — Traceability fuer
    /// Telemetrie/UI (Task 16).
    #[serde(with = "key_hex")]
    pub object_key: Vec<u8>,
    /// Owner, der fehlt: nicht committet oder tot.
    pub missing_owner: NodeId,
    /// RPC-Adressen der uebrigen (gesunden) Owner — Quellen fuer den
    /// Worker (Task 15), in Manifest-Reihenfolge.
    pub sources: Vec<String>,
    /// Ring-Vorschlag fuer den Ersatz-Replik-Knoten (disjunkt zu Quellen +
    /// fehlendem Owner + bereits vergebenen Zielen).
    pub target: NodeId,
    /// Lebenszyklus-State.
    pub state: JobState,
    /// Fragment-Groesse in Bytes (ETA-Basis fuer Task 15/16).
    pub bytes_total: u64,
}

/// Wire-Codec `chunk`: 32 Bytes <-> 64-stelliges Hex (Dekodierung mit der
/// Haus-Nibble-Disziplin — keine Vorzeichen-Formen wie `+1`).
mod chunk_hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(hash: &[u8; 32], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&crate::hash_hex(hash))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u8; 32], D::Error> {
        let s = String::deserialize(d)?;
        crate::hash_from_hex(&s).ok_or_else(|| Error::custom("chunk: 64 Hex-Zeichen erwartet"))
    }
}

/// Wire-Codec `object_key`: Bytes <-> Hex (gleiche Disziplin).
mod key_hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&hex_of(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        decode(&s).ok_or_else(|| Error::custom("object_key: ungueltiges Hex"))
    }

    fn hex_of(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn decode(s: &str) -> Option<Vec<u8>> {
        let b = s.as_bytes();
        if !b.len().is_multiple_of(2) {
            return None;
        }
        let mut out = Vec::with_capacity(b.len() / 2);
        for pair in b.chunks(2) {
            out.push(crate::nibble(pair[0])? * 16 + crate::nibble(pair[1])?);
        }
        Some(out)
    }
}

// ---------------------------------------------------------------------------
// Persistierte Queue
// ---------------------------------------------------------------------------

/// Queue-Datei-Schema (versioniert fuer Task 15/16).
#[derive(Serialize, Deserialize)]
struct QueueFile {
    version: u32,
    next_id: u64,
    jobs: Vec<RebuildJob>,
}

/// Persistierte Job-Queue (JSON unter `data_dir/rebuild-queue.json`).
///
/// Einziger Writer = der Koordinator-Task: [`detect_and_enqueue`] reiht
/// ein, Task 15 wechselt State ueber [`RebuildQueue::set_state`] (sofort
/// atomar persistiert). Ein Neustart laedt die Datei (Re-Admission: queued
/// UND running ueberleben); fuehrungswechsel: der neue Leader leitet die
/// Jobs aus SEINEM data_dir neu ab (die Erkennung ist re-ableitbar, das
/// Dedupe haelt doppelte Einreihungen fern).
pub struct RebuildQueue {
    path: PathBuf,
    jobs: Vec<RebuildJob>,
    next_id: u64,
}

impl RebuildQueue {
    /// Laedt die Queue-Datei. Fehlt sie, startet die Queue leer (erster
    /// Boot); eine beschaedigte Datei oder unbekannte Version sind kein
    /// Crash: warn + leer — die Jobs werden im naechsten Takt aus dem
    /// Cluster-Zustand neu abgeleitet.
    pub fn load(path: impl AsRef<Path>) -> Self {
        let path = path.as_ref().to_path_buf();
        let empty = || Self {
            path: path.clone(),
            jobs: Vec::new(),
            next_id: 1,
        };
        let Ok(bytes) = std::fs::read(&path) else {
            return empty();
        };
        let Ok(file) = serde_json::from_slice::<QueueFile>(&bytes) else {
            tracing::warn!(
                "rebuild-queue: {} unlesbar — startet leer (Jobs sind re-ableitbar)",
                path.display()
            );
            return empty();
        };
        if file.version != QUEUE_VERSION {
            tracing::warn!(
                "rebuild-queue: unbekannte Version {} — startet leer",
                file.version
            );
            return empty();
        }
        // next_id: der persistierte Wert oderhoeht um alle Job-IDs (schuetzt
        // gegen hand-Editierungen); nie 0.
        let next_id = file
            .next_id
            .max(
                file.jobs
                    .iter()
                    .map(|j| j.id.saturating_add(1))
                    .max()
                    .unwrap_or(0),
            )
            .max(1);
        Self {
            path,
            jobs: file.jobs,
            next_id,
        }
    }

    /// Snapshot aller Jobs (Naht fuer Task 15/16): geklont, damit der
    /// Koordinator-Task waehrend des Scans unbeirrt weiterarbeiten kann.
    pub fn jobs(&self) -> Vec<RebuildJob> {
        self.jobs.clone()
    }

    /// Ein Job per ID (Naht fuer Task 15).
    pub fn get(&self, id: u64) -> Option<RebuildJob> {
        self.jobs.iter().find(|j| j.id == id).cloned()
    }

    /// Naechste zu vergebende Job-ID.
    pub fn next_id(&self) -> u64 {
        self.next_id
    }

    /// Dedupe-Pruefung (Brief-Regel): existiert bereits ein Job fuer
    /// (chunk, missing_owner)? BELIEBIGER State blockiert (queued/running/
    /// done/failed) — ein failed-Retry ist Worker-Politik (Task 15).
    pub fn has_job(&self, chunk: &[u8; 32], missing_owner: NodeId) -> bool {
        self.jobs
            .iter()
            .any(|j| j.chunk == *chunk && j.missing_owner == missing_owner)
    }

    /// Reiht einen Job ein. Die ID vergibt die Queue (Monotonie ueber
    /// Neustarts); ein vom Aufrufer gesetzte `id` wird ueberschrieben.
    pub fn push(&mut self, mut job: RebuildJob) {
        job.id = self.next_id;
        self.next_id += 1;
        self.jobs.push(job);
    }

    /// Lebenszyklus-Uebergang (Naht fuer Task 15): State aendern + sofort
    /// atomar persistieren. KEIN Uebergang-Schutz — die Semantik
    /// (queued -> running -> done|failed, failed-Retries) gehoert dem
    /// Worker (Task 15); diese Naht ist die Persistenz. Rueckgabe:
    /// `false` = unbekannte ID.
    pub fn set_state(&mut self, id: u64, state: JobState) -> io::Result<bool> {
        let Some(job) = self.jobs.iter_mut().find(|j| j.id == id) else {
            return Ok(false);
        };
        job.state = state;
        self.save()?;
        Ok(true)
    }

    /// Atomares Schreiben (tmp + fsync + rename + Verzeichnis-fsync —
    /// Haus-Muster `ChunkStore`/identity): die Queue-Datei ist nie halb
    /// beschaedigt, auch nicht bei SIGKILL mitten im Save.
    pub fn save(&self) -> io::Result<()> {
        let file = QueueFile {
            version: QUEUE_VERSION,
            next_id: self.next_id,
            jobs: self.jobs.clone(),
        };
        let json = serde_json::to_vec_pretty(&file).map_err(|e| io::Error::other(e.to_string()))?;
        let tmp = self.path.with_extension("json.tmp");
        let mut tmp_file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        tmp_file.write_all(&json)?;
        tmp_file.sync_all()?;
        drop(tmp_file);
        std::fs::rename(&tmp, &self.path)?;
        if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    /// Ziele bestehender Jobs fuer einen Chunk — Belegung fuer die
    /// Ziel-Vergabe (zwei fehlende Owner desselben Chunks sollen nicht
    /// dasselbe Ziel bekommen).
    fn targets_for_chunk(&self, chunk: &[u8; 32]) -> Vec<NodeId> {
        self.jobs
            .iter()
            .filter(|j| j.chunk == *chunk)
            .map(|j| j.target)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Erkennungs-Pass
// ---------------------------------------------------------------------------

/// Abhaengigkeiten eines Erkennungs-Passes (Muster `SweepDeps`, Task 7).
pub struct RebuildDeps<'a> {
    /// Committete Config-Rolle: Map (Mitglieder + Shards) — die Autoritaet
    /// fuer Mitgliedschaft und Adressen.
    pub role: &'a ConfigRole,
    /// MetaService: Register-Scan ueber die Gruppen-Handles + raft_client.
    pub meta: &'a MetaService,
    /// [cluster]-id fuer die Ring-Tokens (`keyspace_token`).
    pub cluster_id: &'a str,
    /// Dead-Check-Naht (Plan-1-Dead-Node-Cache): `true` = Mitglied tot
    /// (Hex-Key wie in der committeten Map). Runtime: SharedView-State
    /// (`PeerState::Dead`); Unit-Tests: explizite Menge. `Sync`: der
    /// Koordinator-Task ist eine tokio-Spawn-Future (Send ueber Await).
    pub dead: &'a (dyn Fn(&str) -> bool + Sync + 'a),
    /// Die persistierte Queue (einziger Writer = der Koordinator-Task).
    pub queue: &'a mut RebuildQueue,
}

/// Ein Erkennungs-Pass auf dem Config-Leader: Register ueber alle
/// Shard-Gruppen scannen, Manifeste content-addressed laden, fehlende/tote
/// Owner als Jobs einreihen (Dedupe ueber die persistierte Queue) und die
/// Queue atomar sichern. Rueckgabe: Anzahl NEU eingereiher Jobs.
///
/// Fehlerpolitik: warn, nie panic — eine unerreichbare Gruppe verschiebt
/// ihre Jobs nur um einen Takt; ein unerreichbares Manifest ueberspringt
/// das Objekt (Modul-Doku).
pub async fn detect_and_enqueue(deps: &mut RebuildDeps<'_>) -> usize {
    let map = deps.role.local_shard_map().await;
    let ring = ring_from_map(&map, deps.cluster_id);
    let data_addrs = data_node_addrs(&map);

    let mut registers: Vec<(Vec<u8>, ObjectRegister)> = Vec::new();
    let mut manifests: HashMap<[u8; 32], Manifest> = HashMap::new();
    for shard in map.shards.values() {
        // Register-Scan: Wiederverwendung der gc_chunks-Maschinery (Task 7).
        // Fail-open: Erkennung ist nicht-destruktiv — eine unerreichbare
        // Gruppe verschiebt ihre Jobs nur um einen Takt (warn).
        let rows = match scan_group_rows(deps.meta, shard).await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(
                    "rebuild: Register-Scan Gruppe {:?}: {e} — Gruppe uebersprungen (naechster Takt)",
                    shard.id
                );
                continue;
            }
        };
        for (key, value) in rows {
            if key.starts_with(UPLOADS_PREFIX) {
                // Session-Zeilen: laufende Parts — Upload-Expiry + Waisen-GC
                // (Task 12/7), nicht der Objekt-Rebuild (Modul-Doku).
                continue;
            }
            let Ok(register) = parse_register(&value) else {
                // Fremde Zeilen-Formen (MetaRecord der oeffentlichen API
                // etc.) referenzieren keine Manifeste.
                continue;
            };
            // Manifest content-addressed laden (dedupliziert je
            // manifest_hash — identische Inhalte teilen das Manifest).
            let mh = register.manifest_hash;
            if let std::collections::hash_map::Entry::Vacant(slot) = manifests.entry(mh) {
                match fetch_manifest(deps.meta.raft_client(), &data_addrs, slot.key()).await {
                    Ok(m) => {
                        slot.insert(m);
                    }
                    Err(e) => {
                        // Ohne Manifest keine Entries, damit keine Quellen —
                        // ein Job ist nicht bildebbar (Modul-Doku: warn +
                        // Objekt uebersprungen).
                        tracing::warn!(
                            "rebuild: {e} — Objekt uebersprungen (Manifest unerreichbar)"
                        );
                    }
                }
            }
            registers.push((key, register));
        }
    }

    let (drafts, no_target) = plan_rebuild_jobs(
        &registers,
        &manifests,
        &map.members,
        &ring,
        deps.dead,
        deps.queue,
    );
    if no_target > 0 {
        tracing::warn!(
            "rebuild: {no_target} Eintraege ohne disjunktes Ziel — die Replikation ist erst mit weiteren Knoten (Daten-Gewicht) wiederherstellbar"
        );
    }
    let mut enqueued = 0usize;
    for draft in drafts {
        deps.queue.push(RebuildJob {
            id: 0, // Die Queue vergibt die ID.
            chunk: draft.chunk,
            object_key: draft.object_key,
            missing_owner: draft.missing_owner,
            sources: draft.sources,
            target: draft.target,
            state: JobState::Queued,
            bytes_total: draft.bytes_total,
        });
        enqueued += 1;
    }
    if enqueued > 0 {
        if let Err(e) = deps.queue.save() {
            tracing::warn!(
                "rebuild-queue: Save fehlgeschlagen: {e} — Jobs bleiben in-memory (naechster Takt retryt)"
            );
        }
    }
    enqueued
}

/// RingInfo aus der committeten Map (kanonische Runtime-Quelle, Task-5-
/// Doku: `local_shard_map()`; cluster_id aus der [cluster]-Config).
fn ring_from_map(map: &ShardMap, cluster_id: &str) -> RingInfo {
    let members: Vec<RingMember> = map
        .members
        .values()
        .filter_map(|w| match w.node_id.parse::<NodeId>() {
            Ok(node_id) => Some(RingMember {
                node_id,
                public_key: w.public_key.clone(),
                addr: w.addr.clone(),
                data_weight: w.data_weight,
            }),
            Err(e) => {
                tracing::warn!(
                    "rebuild: Mitglied {} unparsebar: {e} — ausser Acht gelassen",
                    w.node_id
                );
                None
            }
        })
        .collect();
    RingInfo {
        cluster_id: cluster_id.to_string(),
        members,
    }
}

/// Ein aus dem Scan abgeleiteteter, noch nicht eingereihte Job.
struct JobDraft {
    object_key: Vec<u8>,
    chunk: [u8; 32],
    missing_owner: NodeId,
    sources: Vec<String>,
    target: NodeId,
    bytes_total: u64,
}

/// Ein Owner fehlt, wenn er NICHT in der committeten Mitgliedschaft steht
/// ("fehlender Owner") oder der Dead-Check ihn als tot meldet ("toter
/// Owner"). Der Hex-Key ist die Map-Schluessel-Form.
fn owner_missing(
    owner: &NodeId,
    committed: &BTreeMap<String, PeerWire>,
    dead: &dyn Fn(&str) -> bool,
) -> bool {
    let hex = owner.to_string();
    !committed.contains_key(&hex) || dead(&hex)
}

/// Ring-Ordnung aller Platzierungskandidaten ab dem Startpunkt des
/// Chunk-Keys: `place()` mit maximal moeglichem r (absteigend bis die erste
/// gueltige Order kommt — place lehnt r > Ringgroesse ab; die Order ist
/// laenge-konsistent: place(k, ring, r) ist ein Praefix der groesseren
/// Orders).
fn ring_order(chunk: &[u8; 32], ring: &RingInfo) -> Vec<NodeId> {
    let candidates = ring.candidates();
    for r in (1..=candidates.len()).rev() {
        if let Ok(order) = placement::place(chunk, &candidates, r) {
            return order.into_iter().map(|id| NodeId(id.0)).collect();
        }
    }
    Vec::new()
}

/// Reine Entscheidung (Unit-Test-Fundament, Muster `plan_deletions`):
/// aus Registern + geladenen Manifesten + committeter Mitgliedschaft +
/// Ring + Dead-Check + bestehender Queue -> welche Jobs dieser Pass
/// einreihen darf, und wie viele Eintraege kein disjunktes Ziel haben.
fn plan_rebuild_jobs(
    registers: &[(Vec<u8>, ObjectRegister)],
    manifests: &HashMap<[u8; 32], Manifest>,
    committed: &BTreeMap<String, PeerWire>,
    ring: &RingInfo,
    dead: &dyn Fn(&str) -> bool,
    queue: &RebuildQueue,
) -> (Vec<JobDraft>, usize) {
    let mut drafts = Vec::new();
    let mut no_target = 0usize;
    // Pro Chunk in diesem Pass bereits vergebene Ziele (mehrere fehlende
    // Owner desselben Chunks sollen nicht dasselbe Ziel bekommen).
    let mut assigned: HashMap<[u8; 32], Vec<NodeId>> = HashMap::new();
    // Dedupe INNERHALB des Passes: identische Eintraege (wiederholte
    // 16-MiB-Fragmente — bei restic/art-aehnlichen Daten normal) oder
    // Register, die ein und dasselbe Manifest teilen, duerfen nicht zwei
    // Jobs mit gleichem (chunk, missing_owner) ergeben.
    let mut drafted: HashSet<([u8; 32], NodeId)> = HashSet::new();
    for (object_key, register) in registers {
        // Ein unerreichbares Manifest fehlt in der Map — das Objekt wurde
        // io-seitig uebersprungen (warn); hier gibt es keine Entries.
        let Some(manifest) = manifests.get(&register.manifest_hash) else {
            continue;
        };
        for entry in &manifest.entries {
            let missing: Vec<NodeId> = entry
                .owners
                .iter()
                .filter(|o| owner_missing(o, committed, dead))
                .copied()
                .collect();
            if missing.is_empty() {
                continue;
            }
            // Quellen = die uebrigen Owner (committet + nicht tot) mit
            // ihrer AKTUELLEN Adresse aus der committeten Map.
            let sources: Vec<String> = entry
                .owners
                .iter()
                .filter(|o| !owner_missing(o, committed, dead))
                .filter_map(|o| ring.addr_of(*o).map(str::to_string))
                .collect();
            for &mo in &missing {
                if queue.has_job(&entry.hash, mo) || drafted.contains(&(entry.hash, mo)) {
                    continue; // Dedupe (Brief-Regel): Queue oder dieser Pass.
                }
                // Belegt: alle fehlenden Owner (kein Ziel auf einen toten/
                // entfernten Knoten) + Quellen + Ziele bestehender Jobs +
                // Vergaben in diesem Pass.
                let mut blocked: HashSet<NodeId> = missing.iter().copied().collect();
                blocked.extend(
                    entry
                        .owners
                        .iter()
                        .filter(|o| !owner_missing(o, committed, dead)),
                );
                blocked.extend(queue.targets_for_chunk(&entry.hash));
                if let Some(ts) = assigned.get(&entry.hash) {
                    blocked.extend(ts.iter().copied());
                }
                let target = ring_order(&entry.hash, ring)
                    .into_iter()
                    .find(|id| !blocked.contains(id));
                match target {
                    Some(t) => {
                        drafted.insert((entry.hash, mo));
                        assigned.entry(entry.hash).or_default().push(t);
                        drafts.push(JobDraft {
                            object_key: object_key.clone(),
                            chunk: entry.hash,
                            missing_owner: mo,
                            sources: sources.clone(),
                            target: t,
                            bytes_total: entry.len,
                        });
                    }
                    None => no_target += 1,
                }
            }
        }
    }
    (drafts, no_target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_meta::{manifest_bytes, ManifestEntry};

    fn node(b: u8) -> NodeId {
        NodeId([b; 16])
    }

    fn peer(b: u8) -> PeerWire {
        PeerWire {
            node_id: node(b).to_string(),
            public_key: format!("key-{b}"),
            addr: format!("127.0.0.1:900{b}"),
            metadata_weight: 1,
            data_weight: 1,
            generation: 1,
        }
    }

    fn committed(ids: &[u8]) -> BTreeMap<String, PeerWire> {
        ids.iter()
            .map(|b| (node(*b).to_string(), peer(*b)))
            .collect()
    }

    fn ring_of(ids: &[u8]) -> RingInfo {
        RingInfo {
            cluster_id: "test".into(),
            members: ids
                .iter()
                .map(|b| RingMember {
                    node_id: node(*b),
                    public_key: format!("key-{b}"),
                    addr: format!("127.0.0.1:900{b}"),
                    data_weight: 1,
                })
                .collect(),
        }
    }

    /// Ein Register + Manifest mit einem Fragment (1024 Bytes, Hash
    /// [0xAA;32]) ueber `owners`.
    fn entry_with(owners: Vec<NodeId>) -> (ObjectRegister, Manifest) {
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 1024,
                hash: [0xAA; 32],
                owners,
            }],
        };
        let mh = *blake3::hash(&manifest_bytes(&m)).as_bytes();
        let r = ObjectRegister {
            size: 1024,
            etag: "d41d8cd98f00b204e9800998ecf8427e".into(),
            manifest_hash: mh,
            mtime_ms: 1,
            content_type: None,
        };
        (r, m)
    }

    /// Brief Step 1: ein toter Owner -> Job mit disjunktem Ziel; Quellen =
    /// die uebrigen Owner (aktuelle Adressen). Queue-Ebene: eingereihte
    /// Jobs blockieren gleiche (chunk, missing_owner) — zweiter Pass = 0
    /// Drafts (Idempotenz).
    #[test]
    fn detect_flags_dead_owner() {
        let (register, manifest) = entry_with(vec![node(1), node(2), node(3)]);
        let mh = register.manifest_hash;
        let registers = [(nodaric_meta::object_key("b", "p"), register)];
        let manifests = HashMap::from([(mh, manifest)]);
        let committed = committed(&[1, 2, 3, 4]);
        let ring = ring_of(&[1, 2, 3, 4]);
        let dead = |hex: &str| hex == node(1).to_string();
        let queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");

        let (drafts, no_target) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert_eq!(no_target, 0);
        assert_eq!(drafts.len(), 1, "ein fehlender Owner -> ein Job");
        let d = &drafts[0];
        assert_eq!(d.chunk, [0xAA; 32], "chunk = Fragment-Hash");
        assert_eq!(d.missing_owner, node(1));
        assert_eq!(
            d.sources,
            vec!["127.0.0.1:9002".to_string(), "127.0.0.1:9003".into()],
            "Quellen = uebrige Owner in Manifest-Reihenfolge"
        );
        assert_eq!(
            d.target,
            node(4),
            "Ziel = vierter Knoten (disjunkt zu Quellen + totem Owner)"
        );
        assert_eq!(d.bytes_total, 1024);
        assert_eq!(d.object_key, nodaric_meta::object_key("b", "p"));

        // Idempotenz: der eingereihte Job blockiert den gleichen
        // (chunk, missing_owner) — zweiter Pass liefert keine Drafts.
        let mut q2 = RebuildQueue::load("/nonexistent/rebuild-queue.json");
        q2.push(RebuildJob {
            id: 0,
            chunk: d.chunk,
            object_key: d.object_key.clone(),
            missing_owner: d.missing_owner,
            sources: d.sources.clone(),
            target: d.target,
            state: JobState::Queued,
            bytes_total: d.bytes_total,
        });
        let (drafts2, _) = plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &q2);
        assert!(drafts2.is_empty(), "Dedupe: Job existiert bereits");
    }

    /// Zwei fehlende Owner (tot + nicht committet) bei nur einem freien
    /// Knoten: ein Job, der zweite ohne Ziel (no_target) — kein Ziel darf
    /// auf einen fehlenden Owner fallen.
    #[test]
    fn zwei_fehlende_owner_ein_ziel() {
        let (register, manifest) = entry_with(vec![node(1), node(2), node(3)]);
        let mh = register.manifest_hash;
        let registers = [(nodaric_meta::object_key("b", "p"), register)];
        let manifests = HashMap::from([(mh, manifest)]);
        let committed = committed(&[1, 3, 4]); // n2 entfernt (nicht committet)
        let ring = ring_of(&[1, 3, 4]);
        let dead = |hex: &str| hex == node(1).to_string();
        let queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");

        let (drafts, no_target) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert_eq!(drafts.len(), 1, "ein Job fuer den ersten fehlenden Owner");
        assert_eq!(drafts[0].missing_owner, node(1));
        assert_eq!(drafts[0].sources, vec!["127.0.0.1:9003".to_string()]);
        assert_eq!(drafts[0].target, node(4));
        assert_eq!(no_target, 1, "zweiter fehlender Owner ohne freies Ziel");
    }

    /// Brief Step 1: ein gesunder Cluster (alle Owner committet + lebend)
    /// -> keine Jobs.
    #[test]
    fn healthy_cluster_no_jobs() {
        let (register, manifest) = entry_with(vec![node(1), node(2), node(3)]);
        let mh = register.manifest_hash;
        let registers = [(nodaric_meta::object_key("b", "p"), register)];
        let manifests = HashMap::from([(mh, manifest)]);
        let committed = committed(&[1, 2, 3]);
        let ring = ring_of(&[1, 2, 3]);
        let dead = |_hex: &str| false;
        let queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");

        let (drafts, no_target) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert!(drafts.is_empty(), "gesunde Owner -> kein Job");
        assert_eq!(no_target, 0);
    }

    /// Dedupe INNERHALB des Passes: zwei gleiche Eintraege (wiederholte
    /// Fragmente — bei restic-aehnlichen Daten normal) und zwei Register,
    /// die ein und dasselbe Manifest teilen, duerfen nicht zwei Jobs mit
    /// gleichem (chunk, missing_owner) ergeben.
    #[test]
    fn dedupe_innerhalb_des_passes() {
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 1024,
                    hash: [0xAA; 32],
                    owners: vec![node(1), node(2), node(3)],
                },
                ManifestEntry {
                    offset: 1024,
                    len: 1024,
                    hash: [0xAA; 32],
                    owners: vec![node(1), node(2), node(3)],
                },
            ],
        };
        let mh = *blake3::hash(&manifest_bytes(&m)).as_bytes();
        let register = ObjectRegister {
            size: 2048,
            etag: "d41d8cd98f00b204e9800998ecf8427e".into(),
            manifest_hash: mh,
            mtime_ms: 1,
            content_type: None,
        };
        // Zwei Register, die dasselbe Manifest teilen (identischer Inhalt,
        // identisches Owner-Set).
        let registers = [
            (nodaric_meta::object_key("b", "p"), register.clone()),
            (nodaric_meta::object_key("b", "q"), register),
        ];
        let manifests = HashMap::from([(mh, m)]);
        let committed = committed(&[1, 2, 3, 4]);
        let ring = ring_of(&[1, 2, 3, 4]);
        let dead = |hex: &str| hex == node(1).to_string();
        let queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");

        let (drafts, no_target) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert_eq!(
            drafts.len(),
            1,
            "zwei gleiche Eintraege + zwei Register -> ein Job"
        );
        assert_eq!(no_target, 0);
        assert_eq!(drafts[0].chunk, [0xAA; 32]);
        assert_eq!(drafts[0].missing_owner, node(1));
        assert_eq!(drafts[0].target, node(4));
    }

    /// Brief Step 1: queued UND running ueberleben den Neustart
    /// (Re-Admission); IDs laufen monoton weiter; beschaedigte Datei ->
    /// leer statt panic (Jobs sind re-ableitbar).
    #[test]
    fn queue_persisted_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rebuild-queue.json");
        let mut q = RebuildQueue::load(&path);
        assert!(q.jobs().is_empty(), "fehlende Datei = leere Queue");
        q.push(RebuildJob {
            id: 0,
            chunk: [1; 32],
            object_key: b"b\0p".to_vec(),
            missing_owner: node(1),
            sources: vec!["127.0.0.1:9002".into()],
            target: node(4),
            state: JobState::Queued,
            bytes_total: 10,
        });
        q.push(RebuildJob {
            id: 0,
            chunk: [2; 32],
            object_key: b"b\0q".to_vec(),
            missing_owner: node(2),
            sources: Vec::new(),
            target: node(3),
            state: JobState::Running,
            bytes_total: 20,
        });
        assert_eq!(q.get(1).expect("job 1").state, JobState::Queued);
        assert!(q.set_state(1, JobState::Done).unwrap(), "Uebergang bekannt");
        assert!(!q.set_state(99, JobState::Done).unwrap(), "unbekannte ID");
        q.save().unwrap();

        // Neustart: beide Jobs wieder da, queued UND running re-admittiert.
        let mut q2 = RebuildQueue::load(&path);
        let jobs = q2.jobs();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].state, JobState::Done);
        assert_eq!(
            jobs[1].state,
            JobState::Running,
            "running wird re-admittiert"
        );
        assert_eq!(jobs[1].chunk, [2; 32]);
        assert_eq!(jobs[1].object_key, b"b\0q".to_vec(), "Hex-Roundtrip");
        assert_eq!(jobs[1].missing_owner, node(2));
        assert!(q2.has_job(&[2; 32], node(2)), "Dedupe-Merkmal ueberlebt");
        // IDs laufen monotom weiter (kein Konflikt mit alten IDs).
        q2.push(RebuildJob {
            id: 0,
            chunk: [3; 32],
            object_key: b"b\0r".to_vec(),
            missing_owner: node(3),
            sources: Vec::new(),
            target: node(4),
            state: JobState::Queued,
            bytes_total: 30,
        });
        let jobs3 = q2.jobs();
        let last = jobs3.last().expect("dritter Job");
        assert!(last.id > 2, "next_id uebersteht den Neustart: {}", last.id);
        q2.save().unwrap();

        // Beschaedigte Datei: leer statt panic (warn-Pfad).
        std::fs::write(&path, b"{kept kaputt").unwrap();
        let q3 = RebuildQueue::load(&path);
        assert!(q3.jobs().is_empty(), "beschaedigte Datei = leere Queue");
    }
}
