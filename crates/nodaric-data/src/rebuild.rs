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
//!
//! ---
//!
//! # Task 15 — Worker + Owner-Wechsel (Manifest V2)
//!
//! **Worker-Form (Entscheidung, im Report dokumentiert):** Der Worker ist
//! koordinator-dispatcht — er laeuft im selben Task wie die Erkennung auf
//! dem Config-Leader ([`run_rebuild_pass`], ein Takt = Erkennung + Worker-
//! Pass). Gruende: (1) die Queue hat einen Einzigen Writer (Task 14) — ein
//! Worker auf den Ziel-Knoten brauchte Claim-/Dispatch-Routen + Polling
//! (neue Maschinery, zweiter Writer); (2) die Re-Admission schliesst den
//! Kreis nur koordinator-seitig ("running-Jobs wird der Worker idempotent
//! erneut ausfuehrt" — der Neustart laedt die Queue, der Worker-Pass
//! setzt running-Jobs fort); (3) Haus-Muster: alle Hintergrund-Koordinatoren
//! laufen auf dem Config-Leader. Der Chunk landet dabei ueber die
//! Daten-Route des Ziel-Knotens (`POST /v1/data/chunk/{hash}` —
//! `ChunkStore::put` + fsync + Ack): der Ziel-Knoten writes den Chunk in
//! seinen Store, der Koordinator initiiert. Die Bestätigung dreht damit
//! die Richtung: der Worker bestaetert am Ziel
//! (`POST .../chunk/{hash}/complete`, Read-Back), statt dass das Ziel dem
//! Koordinator meldet.
//!
//! **Ablauf pro Job** ([`run_rebuild_pass`]): Retry-Pass (failed -> queued
//! nach Backoff) -> Claim (queued -> running, insgesamt höchstens
//! [`REBUILD_MAX_PARALLEL`] in-flight; verwaiste running-Jobs aus der
//! Re-Admission werden fortgesetzt) -> [`execute_job`]:
//!
//! 1. **Scan (fail-closed):** ALLE Register aller Shard-Gruppen scannen
//!    (Maschinery [`scan_group_rows`]), jedes Manifest content-addressed
//!    laden (wie Task 14) — betroffen ist jedes Manifest, das den Chunk
//!    mit dem fehlenden Owner als Entry-Owner listet. Die Obligation aus
//!    Task 14 (content-geteilte Chunks: ALLE referenzierenden Manifeste
//!    updaten) ist damit erfuellt: der Scan findet jedes Manifest, egal
//!    welches Objekt es traegt. Unerreichbare Gruppe/Manifest -> Err: ein
//!    Teilerfolg duerfte nie `done` setzen, weil das Dedupe (beliebiger
//!    State) die Re-Einreihung blockiert — ein halb migrierter Job liesse
//!    Objekte still unterrepliziert zurueck.
//! 2. **Ziel revalidieren:** `job.target` muss zu Ausfuehrungszeit noch
//!    committet + lebend + disjunkt zu den gesunden Ownern sein (Mit-
//!    gliedschaft kann sich zwischen Einreihung und Ausfuehrung geaendert
//!    haben); sonst Neuberechnung ueber die Ring-Ordnung (Task-14-Muster).
//! 3. **Kopie:** gestreamtes GET vom ersten gesunden Source, gedeckelt auf
//!    [`REBUILD_MAX_MIB_PER_S`] (Pacing ueber den Lesestrom), BLAKE3-
//!    verifiziert; dann POST an das Ziel (fsync-Ack, [`replicate_to_owners`]
//!    mit einem Owner) + Ziel-Bestaetigung (`.../complete`, Read-Back).
//! 4. **Migration:** pro betroffenem Manifest ein Nachfolger
//!    (`version = alt + 1`, `prev = Some(alt-Hash)`, Entry-Owner des Chunks
//!    per Mengen-Ersatz `missing -> target` — deterministische Bytes,
//!    idempotente Wiederholung), repliziert auf dem gesunden Teil seiner
//!    Platzierung (Leser rechnen dieselbe Platzierung nach; tote Owner
//!    toleriert der Fetch), dann EIN Register-Commit pro Zeile
//!    (`commit_register`, T9-Muster; Follower -> einmaliger Forward an die
//!    G1-Register-Route des Leaders). Vor jedem Commit ein linearisierbarer
//!    Re-Check (Zeile weg oder `manifest_hash` geaendert -> Zeile
//!    uebersprungen): kein Wiederbeleben geloeschter Objekte, kein
//!    Ueberschreiben frischerer Manifeste, Serialisierung paralleler
//!    Migrationen derselben Zeile.
//! 5. **Ergebnis:** `done` (Buchhaltung: `bytes_done`, `finished_ms`) oder
//!    `failed` (`last_error`, `last_attempt_ms` — Retry-Policy).
//!
//! **Retry-Policy (Worker, da `failed` die Einreihung blockiert):**
//! [`REBUILD_MAX_ATTEMPTS`] Versuche; nach einem Fehlschlag wird der Job
//! fruehestens nach exponentiellem Backoff
//! ([`REBUILD_RETRY_BACKOFF`] * 2^(Versuche-1), saettigend) wieder
//! eingereiht; Erschoepfung -> bleibt `failed` + warn (Operator-Sicht,
//! Task-16-Telemetrie).
//!
//! **Scheduling/Prioritaet:** Writes > Reads > Rebuild heisst: der Rebuild-
//! Scheduler issued nie mehr als [`REBUILD_MAX_PARALLEL`] Jobs (Erzwingung
//! ueber die Parallel-Grenze — in-flight = claimed + resumed ist durch
//! [`plan_claims`] gedeckelt); die Vordergrund-Pipelines (put/get) laufen ueber
//! eigene Pfade und werden vom Rebuild nie gebremst.
//!
//! **Stale-Chunks bei Rueckkehr (Ledger-Klasse 4):** kein Sonderpfad. Ein
//! rueckkehrender Knoten haelt Kopien von Chunks, die er frueher besass —
//! nach der Migration listet kein lebendes Manifest ihn mehr als Owner des
//! migrierten Chunks; seine Kopie bleibt aber REFERENZIERT (der Chunk ist
//! content-addressed und im Nachfolger-Manifest gelistet — die GC zaehlt
//! Hashes, keine Ownership). Sie ist redundant, aber harmlos (Reads nutzen
//! die Manifest-Owner) und wird von der Task-7-GC nicht gefordert — eine
//! Ownership-bewusste GC waere ein spaeterer Task. Was die GC bei Rueckkehr
//! deckt: Chunks geloeschter/ueberschriebener Objekte (bestehendes
//! Waisen-Modell). Begruendung im Report.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nodaric_config::{ConfigRole, PeerWire, ShardMap};
use nodaric_meta::gc_chunks::{data_node_addrs, fetch_manifest, scan_group_rows};
use nodaric_meta::{
    manifest_bytes, parse_register, register_bytes, Manifest, ManifestEntry, MetaCmd, MetaService,
    NodeId, ObjectRegister, UPLOADS_PREFIX,
};
use tokio::sync::Mutex;

use crate::placement;
use crate::write::{
    commit_register_quorum, manifest_chunk_key, replicate_to_owners, RingInfo, RingMember,
    WriteError, FRAGMENT_SIZE,
};
use serde::{Deserialize, Serialize};

/// Schema-Version der Queue-Datei (Migrationsschutz fuer Task 15/16):
/// unbekannte Version -> warn + leer (Jobs sind re-ableitbar). Task 15
/// braucht keinen Sprung: die neuen Felder sind additiv mit serde-Defaults
/// (alte Dateien laden weiter).
const QUEUE_VERSION: u32 = 1;

// ---------------------------------------------------------------------------
// Task 15: Worker-Konstanten (Ledger-Ruling 2: Consts + Test-Seams). Task 18
// hat sie in die TOML-[data]-Sektion gezogen: Reihenfolge Config > Konstante
// > Test-Seam (die Node-Runtime uebersetzt `[data]`, fehlt ein Feld, gilt
// hier die Konstante; Tests fuellen die Deps-Strukturen direkt).
// ---------------------------------------------------------------------------

/// Maximal gleichzeitige Rebuild-Jobs (Scheduling-Kappe). Prioritaetsregel
/// Writes > Reads > Rebuild: der Scheduler issued nie mehr als diese Zahl —
/// erzwingen ueber die Parallel-Grenze (in-flight = claimed + resumed ist
/// durch [`plan_claims`] gedeckelt); die Vordergrund-Pipelines laufen ueber
/// eigene Pfade und werden nie gebremst. `[data]`-Feld: `rebuild_max_parallel`.
pub const REBUILD_MAX_PARALLEL: usize = 2;

/// Rebuild-Bandbreiten-Budget in MiB/s: der Kopie-Strom wird auf diese Rate
/// gedeckelt (Pacing ueber den GET-Stream). `0` = kein Pacing (Test-Seam
/// fuer schnelle Kopien — die `[data]`-Validierung lehnt 0 ab).
/// `[data]`-Feld: `rebuild_max_mib_per_s`.
pub const REBUILD_MAX_MIB_PER_S: u64 = 200;

/// Maximale Versuche pro Job. Danach bleibt der Job `failed` + warn
/// (Operator-Sicht; Task-16-Telemetrie zeigt ihn). Retry-Policy liegt beim
/// Worker, weil das Dedupe (beliebiger State) die Re-Einreihung blockiert.
pub const REBUILD_MAX_ATTEMPTS: u32 = 3;

/// Basis fuer den Retry-Backoff (exponentiell: Basis * 2^(Versuche-1),
/// saettigend). Ein failed-Job wird fruehestens nach Ablauf des Backoffs
/// wieder eingereiht.
pub const REBUILD_RETRY_BACKOFF: Duration = Duration::from_secs(10);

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
    // --- Task 15: Worker-Buchhaltung (additiv mit serde-Defaults: alte
    // Queue-Dateien (Version 1, ohne diese Felder) laden weiter — die
    // Version schuetzt nur vor BREAKING changes, additive Felder mit
    // Default sind waertskompabilitaet).
    /// Versuche bisher (Claim-Zaehler; Retry-Policy — bei jedem neuen Claim
    /// hochgezaehlt, fortgesetzte running-Jobs zaehlen nicht erneut).
    #[serde(default)]
    pub attempts: u32,
    /// Fehlermeldung des letzten Fehlschlags (Operator-Sicht + Task 16).
    #[serde(default)]
    pub last_error: Option<String>,
    /// Zeitstempel des letzten Fehlschlags (ms seit Epoch) — Backoff-Basis.
    #[serde(default)]
    pub last_attempt_ms: Option<u64>,
    /// Bytes, die der Worker bisher kopiert hat (Fortschritt — live
    /// aktualisiert, mindestens sekoentlich persistiert; Task 16).
    #[serde(default)]
    pub bytes_done: u64,
    /// Startzeit des aktuellen Laufs (ETA-Basis, Task 16).
    #[serde(default)]
    pub started_ms: Option<u64>,
    /// Abschlusszeit (done-Jobs; Rate-Berechnung, Task 16).
    #[serde(default)]
    pub finished_ms: Option<u64>,
    /// Quellen, die der Worker zur Laufzeit observationiert hat (Task 16,
    /// Ledger M1): gesunde Source-Adressen zum Job-Start (aus den betroffenen
    /// Manifesten, aktuelle Mitgliedschaft) — fresher als die Erkennungs-
    /// Zeit. Additiv (serde-Default): alte Queue-Dateien laden ohne das Feld;
    /// `None` = der Job lief noch nicht (Telemetrie faellt auf `sources`
    /// zurueck).
    #[serde(default)]
    pub observed_sources: Option<Vec<String>>,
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
    /// Save-when-dirty (Ledger T14-M1): ein Save ist fehlgeschlagen oder es
    /// gibt ungespeicherte Mutationen — der naechste Pass persistiert noch
    /// einmal, auch wenn das Dedupe keine neuen Jobs liefert (sonst bliebe
    /// eine fehlgeschlagene Save bis zum Neustart unbemerkt, obwohl der Warn
    /// "naechster Takt retryt" verspricht). Laufzeit-Flag, nicht persistiert.
    dirty: std::cell::Cell<bool>,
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
            dirty: std::cell::Cell::new(false),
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
            dirty: std::cell::Cell::new(false),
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
        self.dirty.set(true);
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
        self.dirty.set(true);
        self.save()?;
        Ok(true)
    }

    /// Job mutieren (Worker-Naht, Task 15): State + Buchhaltungsfelder in
    /// einem Griff. KEIN automatisches Persistieren — der Aufrufer sichert
    /// (Batch-Persistenz: ein Save je Phase, nicht je Feld). Rueckgabe:
    /// `None` = unbekannte ID.
    pub fn job_mut(&mut self, id: u64) -> Option<&mut RebuildJob> {
        self.dirty.set(true);
        self.jobs.iter_mut().find(|j| j.id == id)
    }

    /// Atomares Schreiben (tmp + fsync + rename + Verzeichnis-fsync —
    /// Haus-Muster `ChunkStore`/identity): die Queue-Datei ist nie halb
    /// beschaedigt, auch nicht bei SIGKILL mitten im Save. Ein erfolgreicher
    /// Save loescht das dirty-Flag (Save-when-dirty, Ledger T14-M1); bei
    /// Fehler bleibt es gesetzt — der naechste Pass persistiert erneut.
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
        self.dirty.set(false);
        Ok(())
    }

    /// True, wenn ungespeicherte Mutationen existieren oder der letzte Save
    /// fehlschlug (Save-when-dirty, Ledger T14-M1): der Erkennungs-Pass
    /// persistiert in diesem Fall erneut, auch ohne neue Jobs.
    pub fn is_dirty(&self) -> bool {
        self.dirty.get()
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
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
        });
        enqueued += 1;
    }
    // Save-when-dirty (Ledger T14-M1): auch ohne neue Jobs persistieren —
    // ein fehlgeschlagener Save des letzten Passes wird hier retryt, auch
    // wenn das Dedupe inzwischen enqueued = 0 meldet.
    if enqueued > 0 || deps.queue.is_dirty() {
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

// ---------------------------------------------------------------------------
// Task 15: Worker + Owner-Wechsel (Manifest V2)
// ---------------------------------------------------------------------------

/// Frist je Kopie-Request (GET-Stream inkl. Body — reqwest deckt die
/// Laufzeit des kompletten Responses ab): ein haengender Source darf den
/// Pass nicht aufhalten (naechster Source, dann Retry-Policy).
const REBUILD_COPY_TIMEOUT: Duration = Duration::from_secs(60);

/// Abhaengigkeiten eines Worker-Passes (Muster `RebuildDeps`, Task 14).
/// `queue` ist geteilt (`Arc<Mutex<..>>`): der Worker aktualisiert
/// `bytes_done` waehrend der Kopie (Live-Telemetrie, Task 16) und
/// persistiert mindestens sekoentlich — das Single-Writer-Invariant von
/// Task 14 bleibt (alle Writes laufen ueber das Lock; nur der
/// Koordinator-Task orchestriert die Paesse).
pub struct RebuildWorkerDeps<'a> {
    /// Committete Config-Rolle: Map (Mitglieder + Shards) — Autoritaet fuer
    /// Mitgliedschaft + Adressen (wie Task 14).
    pub role: &'a ConfigRole,
    /// MetaService: Register-Scan, Register-Commits, raft_client (G1).
    pub meta: &'a MetaService,
    /// [cluster]-id fuer die Ring-Tokens.
    pub cluster_id: &'a str,
    /// Dead-Check-Naht (wie Task 14): nur `PeerState::Dead` zaehlt.
    pub dead: &'a (dyn Fn(&str) -> bool + Sync + 'a),
    /// Die persistierte Queue (geteilt mit der Erkennungsphase desselben
    /// Tasks).
    pub queue: Arc<Mutex<RebuildQueue>>,
    /// Scheduling-Kappe (Seam: [`REBUILD_MAX_PARALLEL`]).
    pub max_parallel: usize,
    /// Bandbreiten-Budget in MiB/s (Seam: [`REBUILD_MAX_MIB_PER_S`];
    /// 0 = kein Pacing).
    pub cap_mib_per_s: u64,
    /// Maximale Versuche (Seam: [`REBUILD_MAX_ATTEMPTS`]).
    pub max_attempts: u32,
    /// Backoff-Basis (Seam: [`REBUILD_RETRY_BACKOFF`]).
    pub retry_backoff: Duration,
}

/// Ergebnis eines Worker-Passes (Telemetrie-Grundlage, Task 16).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RebuildPassReport {
    /// failed -> queued (Retry nach abgelaufenem Backoff).
    pub requeued: usize,
    /// queued -> running (neue Claims).
    pub claimed: usize,
    /// verwaiste running-Jobs fortgesetzt (Re-Admission nach Crash).
    pub resumed: usize,
    /// done (Kopie + Migration committet).
    pub done: usize,
    /// failed (Fehler erfasst; Retry-Policy oder Erschoepfung).
    pub failed: usize,
}

/// Jetzt als ms seit der Epoch (Uhr vor der Epoch saettigt auf u64::MAX —
/// wie `gc_chunks::epoch_now_ms`).
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

/// Kleinbuchstaben-Hex beliebiger Laenge (Wire-Form der G1-Register-Route:
/// key_hex/value_hex).
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Gegenstueck zu [`hex_encode`] (Haus-Nibble-Disziplin, wie `key_hex`).
fn hex_decode(s: &str) -> Option<Vec<u8>> {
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

/// Backoff fuer einen Versuchs-Zaehler (exponentiell, saettigend):
/// Versuche=1 -> Basis, 2 -> 2*Basis, und so weiter.
fn retry_backoff_for(attempts: u32, base: Duration) -> Duration {
    let exp = attempts.saturating_sub(1).min(20);
    base.saturating_mul(2u32.pow(exp))
}

/// Re-Einreihe-Entscheidung (rein — Unit-Test-Fundament): ein failed-Job
/// ist retryfaehig, wenn der Versuchs-Zaehler unter dem Maximum ist und der
/// Backoff (exponentiell ab Basis) seit dem letzten Fehlschlag abgelaufen.
/// Erschoepfte Jobs bleiben `failed` (warn — Operator-Sicht, Task 16).
fn plan_retries(
    jobs: &[RebuildJob],
    now_ms: u64,
    max_attempts: u32,
    backoff_base: Duration,
) -> Vec<u64> {
    jobs.iter()
        .filter(|j| j.state == JobState::Failed)
        .filter(|j| j.attempts < max_attempts)
        .filter(|j| {
            let last = j.last_attempt_ms.unwrap_or(0);
            let backoff_ms = retry_backoff_for(j.attempts.max(1), backoff_base)
                .as_millis()
                .min(u64::MAX as u128) as u64;
            now_ms.saturating_sub(last) >= backoff_ms
        })
        .map(|j| j.id)
        .collect()
}

/// Claim-Entscheidung (rein): queued-Jobs in ID-Reihenfolge bis
/// max_parallel; verwaiste running-Jobs (Re-Admission nach Crash — Task
/// 14: "running-Jobs wird der Worker idempotent erneut ausfuehrt") werden
/// fortgesetzt. Am Pass-Anfang gibt es keine in-flight-Jobs (einziger
/// Koordinator-Task, sequentielle Paesse) — alle running-Jobs sind verwaist.
/// In-flight gesamt (claims + resumes) <= max_parallel: die
/// Scheduling-Kappe (Prioritaetsregel Writes > Reads > Rebuild).
fn plan_claims(jobs: &[RebuildJob], max_parallel: usize) -> (Vec<u64>, Vec<u64>) {
    let resumes: Vec<u64> = jobs
        .iter()
        .filter(|j| j.state == JobState::Running)
        .map(|j| j.id)
        .take(max_parallel)
        .collect();
    let mut claims = Vec::new();
    for j in jobs.iter().filter(|j| j.state == JobState::Queued) {
        if resumes.len() + claims.len() >= max_parallel {
            break;
        }
        claims.push(j.id);
    }
    (claims, resumes)
}

/// Nachfolger-Manifest einer Owner-Migration: jeder Entry des Chunks, der
/// `missing` als Owner listet, ersetzt `missing` durch `target` (Mengen-
/// Semantik, an Ort — deterministische Bytes: eine Wiederholung ergibt
/// dasselbe Manifest). `version` = Vorgaenger + 1, `prev` = Hash der
/// Vorgaenger-Bytes (V1 -> V2; eine zweite Migration auf demselben
/// Manifest -> V3, Kette via prev). `None` = kein Entry braucht Migration
/// (bereits migriert oder `missing` nie gelistet — idempotente Wiederholung).
fn build_v2_manifest(
    old: &Manifest,
    old_hash: &[u8; 32],
    chunk: &[u8; 32],
    missing: NodeId,
    target: NodeId,
) -> Option<Manifest> {
    let mut entries = Vec::with_capacity(old.entries.len());
    let mut touched = false;
    for e in &old.entries {
        if e.hash == *chunk && e.owners.contains(&missing) {
            let mut owners: Vec<NodeId> = Vec::with_capacity(e.owners.len());
            for o in &e.owners {
                let n = if *o == missing { target } else { *o };
                if !owners.contains(&n) {
                    owners.push(n);
                }
            }
            entries.push(ManifestEntry {
                offset: e.offset,
                len: e.len,
                hash: e.hash,
                owners,
            });
            touched = true;
        } else {
            entries.push(e.clone());
        }
    }
    if !touched {
        return None;
    }
    Some(Manifest {
        version: old.version.saturating_add(1),
        prev: Some(*old_hash),
        entries,
    })
}

/// Gebuchte Rate je Job: Bytes je verstrichener Zeit in MiB/s (Task-16-
/// Telemetrie). elapsed=0 -> 0 (Divisionsschutz).
pub fn rate_mib_per_s(bytes: u64, elapsed_ms: u64) -> u64 {
    if elapsed_ms == 0 {
        return 0;
    }
    let rate = (bytes as u128) * 1000 / ((elapsed_ms as u128) * 1024 * 1024);
    rate.min(u64::MAX as u128) as u64
}

/// ETA in Sekunden: Rest-Bytes / Rate (Task 16). Rate=0 -> 0 (unbekannt).
pub fn eta_seconds(remaining_bytes: u64, rate_mib_per_s: u64) -> u64 {
    if rate_mib_per_s == 0 {
        return 0;
    }
    let secs = (remaining_bytes as u128) / ((rate_mib_per_s as u128) * 1024 * 1024);
    secs.min(u64::MAX as u128) as u64
}

// ---------------------------------------------------------------------------
// Task 16: Telemetrie (GET /api/v1/rebuild)
// ---------------------------------------------------------------------------

/// Historie-Kappe: die letzten N done/failed-Jobs meldet der Report (Brief).
pub const REBUILD_HISTORY_LIMIT: usize = 20;

/// Fortschritts-Prozent (Task 16, Ledger M4): bytes_done/bytes_total, auf
/// [0, 100] geklemmt. bytes_done kann bei Source-Fallback ruecklaeufig
/// werden (konvergiert — hier nicht "gerettet"); die Prozent folgen dem
/// IST-Stand, sind aber nie negativ und nie > 100. bytes_total=0 -> 0.
pub fn percent_done(bytes_done: u64, bytes_total: u64) -> u64 {
    if bytes_total == 0 {
        return 0;
    }
    ((bytes_done as u128 * 100) / (bytes_total as u128)).min(100) as u64
}

/// Abschlusszeit eines beendeten Jobs (done: finished_ms; failed:
/// last_attempt_ms; 0 = nicht gebucht).
fn completion_ms(job: &RebuildJob) -> u64 {
    match job.state {
        JobState::Done => job.finished_ms.unwrap_or(0),
        JobState::Failed => job.last_attempt_ms.unwrap_or(0),
        _ => 0,
    }
}

/// Verstrichene Zeit fuer die Rate-Buchung je State (Task 16): running =
/// jetzt - Start; done/failed = Abschluss - Start (nicht "jetzt" — die Rate
/// beendeter Jobs ist ihre Endrate); queued = None (nicht gestartet).
fn elapsed_ms(job: &RebuildJob, now_ms: u64) -> Option<u64> {
    let started = job.started_ms?;
    let end = match job.state {
        JobState::Running => now_ms,
        JobState::Done | JobState::Failed => completion_ms(job),
        JobState::Queued => return None,
    };
    Some(end.saturating_sub(started))
}

/// Ein Job in Telemetrie-Form (Task 16 — Feldvertrag fuer Task-17s types.ts).
#[derive(Debug, Clone, Serialize)]
pub struct JobReport {
    pub id: u64,
    /// Source-Adressen: worker-beobachtet zur Laufzeit (`sources_observed =
    /// true`, Ledger M1), sonst Erkennungs-Zeit (queued, noch nicht laufen).
    pub from: Vec<String>,
    /// Ziel-Knoten (32-stelliges Hex).
    pub to: String,
    /// Fragment-Hash (64-stelliges Hex).
    pub chunk_hex: String,
    /// SM-Zeilen-Key des Objekts (`bucket\0key`) als Hex.
    pub object: String,
    pub bytes_total: u64,
    pub bytes_done: u64,
    /// Gebuchte Rate in MiB/s: running = bytes_done/verstrichen; done/failed
    /// = Endrate; queued = 0 (nicht gestartet).
    pub mb_per_s: u64,
    /// Fortschritt in Prozent, geklemmt auf [0, 100] (Ledger M4).
    pub pct: u64,
    /// ETA in Sekunden (Rest-Bytes/Rate; 0 = unbekannt oder fertig).
    pub eta_s: u64,
    pub state: JobState,
    pub attempts: u32,
    /// true = `from` stammt aus der worker-seitigen Laufzeit-Beobachtung.
    pub sources_observed: bool,
}

/// Ein Historie-Eintrag (Task 16): Job-Form (geflatten) + End-State + Dauer
/// (Brief) + Abschlusszeit.
#[derive(Debug, Clone, Serialize)]
pub struct HistoryEntry {
    #[serde(flatten)]
    pub job: JobReport,
    /// Dauer in Sekunden (done: finished-started; failed: last_attempt-
    /// started; 0 = nicht buchbar).
    pub duration_s: u64,
    /// Abschlusszeit in ms seit Epoch (done: finished_ms; failed:
    /// last_attempt_ms).
    pub finished_ms: u64,
}

/// Telemetrie-Report (Task 16): `coordinator` = Adresse des Config-Leaders
/// (None ohne [raft]); `jobs` = aktive Jobs (queued/running); `history` =
/// die letzten [`REBUILD_HISTORY_LIMIT`] done/failed-Jobs (neueste zuerst).
#[derive(Debug, Clone, Serialize)]
pub struct RebuildReport {
    pub coordinator: Option<String>,
    pub jobs: Vec<JobReport>,
    pub history: Vec<HistoryEntry>,
}

/// Baut den Telemetrie-Report (Task 16, pur — Unit-Test-Fundament): aktive
/// Jobs (queued/running) nach `jobs`, die letzten [`REBUILD_HISTORY_LIMIT`]
/// done/failed-Jobs (neueste zuerst) nach `history`. Ein failed-Job im
/// Retry-Backoff erscheint daher doppelt — einmal in der Historie (als
/// failed) und, sobald der Retry faellt, erneut in `jobs` (als queued): die
/// ehrliche Sicht, Fehler und Erfolg beide sichtbar.
pub fn build_report(
    jobs: &[RebuildJob],
    coordinator: Option<String>,
    now_ms: u64,
) -> RebuildReport {
    let active: Vec<JobReport> = jobs
        .iter()
        .filter(|j| matches!(j.state, JobState::Queued | JobState::Running))
        .map(|j| job_report(j, now_ms))
        .collect();
    let mut finished: Vec<&RebuildJob> = jobs
        .iter()
        .filter(|j| matches!(j.state, JobState::Done | JobState::Failed))
        .collect();
    finished.sort_by_key(|j| completion_ms(j));
    let history: Vec<HistoryEntry> = finished
        .iter()
        .rev()
        .take(REBUILD_HISTORY_LIMIT)
        .map(|j| HistoryEntry {
            duration_s: elapsed_ms(j, now_ms).unwrap_or(0) / 1000,
            finished_ms: completion_ms(j),
            job: job_report(j, now_ms),
        })
        .collect();
    RebuildReport {
        coordinator,
        jobs: active,
        history,
    }
}

/// Ein Job in Telemetrie-Form: Rate/ETA/Pct aus der Buchhaltung
/// ([`rate_mib_per_s`]/[`eta_seconds`]/[`percent_done`]); `from` =
/// Laufzeit-Beobachtung oder Erkennungs-Zeit-Fallback (Ledger M1).
fn job_report(job: &RebuildJob, now_ms: u64) -> JobReport {
    let mb_per_s = rate_mib_per_s(job.bytes_done, elapsed_ms(job, now_ms).unwrap_or(0));
    JobReport {
        id: job.id,
        from: job
            .observed_sources
            .clone()
            .unwrap_or_else(|| job.sources.clone()),
        to: job.target.to_string(),
        chunk_hex: crate::hash_hex(&job.chunk),
        object: hex_encode(&job.object_key),
        bytes_total: job.bytes_total,
        bytes_done: job.bytes_done,
        mb_per_s,
        pct: percent_done(job.bytes_done, job.bytes_total),
        eta_s: eta_seconds(job.bytes_total.saturating_sub(job.bytes_done), mb_per_s),
        state: job.state,
        attempts: job.attempts,
        sources_observed: job.observed_sources.is_some(),
    }
}

/// Ein von der Migration betroffenes Manifest + die Register-Zeilen, die es
/// zeigen (dedupliziert je manifest_hash — mehrere Register koennen
/// dasselbe Manifest teilen).
struct AffectedManifest {
    old_hash: [u8; 32],
    manifest: Manifest,
    registers: Vec<(Vec<u8>, ObjectRegister)>,
}

/// Scannt ALLE Register aller Shard-Gruppen (Maschinery `scan_group_rows`,
/// wie Task 14/7) und findet jedes Manifest, das den Chunk mit `missing`
/// als Owner listet — Obligation Task 14: ALLE referenzierenden Manifeste
/// ( egal welches Objekt sie tragen), nicht nur das des Jobs. Fail-closed:
/// eine unerreichbare Gruppe oder ein unerreichbares Manifest -> Err — ein
/// Teilerfolg duerfte nie `done` setzen, weil das Dedupe (beliebiger State)
/// die Re-Einreihung blockiert; ein halb migrierter Job liesse Objekte
/// still unterrepliziert zurueck.
async fn scan_affected_manifests(
    meta: &MetaService,
    map: &ShardMap,
    data_addrs: &[String],
    chunk: &[u8; 32],
    missing: NodeId,
) -> Result<Vec<AffectedManifest>, String> {
    // Alle Register-Zeilen + ihre Manifeste sammeln (Manifest je Hash einmal
    // geladen — identische Inhalte teilen das Manifest), dann Gruppierung.
    let mut triples: Vec<(Vec<u8>, ObjectRegister, Manifest)> = Vec::new();
    let mut manifests: HashMap<[u8; 32], Manifest> = HashMap::new();
    for shard in map.shards.values() {
        let rows = scan_group_rows(meta, shard)
            .await
            .map_err(|e| format!("register-scan Gruppe {:?}: {e}", shard.id))?;
        for (key, value) in rows {
            if key.starts_with(UPLOADS_PREFIX) {
                continue; // Session-Zeilen: kein Objekt-Manifest (Task 12/7).
            }
            let Ok(register) = parse_register(&value) else {
                continue; // Fremde Zeilen-Formen referenzieren keine Manifeste.
            };
            let mh = register.manifest_hash;
            let manifest = match manifests.entry(mh) {
                std::collections::hash_map::Entry::Occupied(o) => o.get().clone(),
                std::collections::hash_map::Entry::Vacant(slot) => {
                    match fetch_manifest(meta.raft_client(), data_addrs, slot.key()).await {
                        Ok(m) => {
                            slot.insert(m.clone());
                            m
                        }
                        Err(e) => return Err(format!("{e} — Migration fail-closed")),
                    }
                }
            };
            triples.push((key, register, manifest));
        }
    }
    Ok(group_affected(&triples, chunk, missing))
}

/// Rein (Unit-Test-Fundament): gruppiert die betroffenen (Zeilen-Key,
/// Register, Manifest)-Tripel je `manifest_hash`. Betroffen ist ein Tripel,
/// wenn sein Manifest einen Entry mit `hash == chunk` hat, der `missing` als
/// Owner listet — die Obligation aus Task 14: ALLE Manifeste, die den Chunk
/// referenzieren (egal welches Objekt sie tragen), nicht nur das des Jobs.
/// Mehrere Register duerfen EIN Manifest teilen (ein AffectedManifest mit
/// mehreren Zeilen); verschiedene Manifeste ergeben getrennte Eintraege.
fn group_affected(
    triples: &[(Vec<u8>, ObjectRegister, Manifest)],
    chunk: &[u8; 32],
    missing: NodeId,
) -> Vec<AffectedManifest> {
    let mut by_hash: HashMap<[u8; 32], AffectedManifest> = HashMap::new();
    for (key, register, manifest) in triples {
        if !manifest
            .entries
            .iter()
            .any(|e| e.hash == *chunk && e.owners.contains(&missing))
        {
            continue;
        }
        by_hash
            .entry(register.manifest_hash)
            .or_insert_with(|| AffectedManifest {
                old_hash: register.manifest_hash,
                manifest: manifest.clone(),
                registers: Vec::new(),
            })
            .registers
            .push((key.clone(), register.clone()));
    }
    by_hash.into_values().collect()
}

/// Gesunde Owner des Chunks aus den betroffenen Manifesten (aktuelle
/// Adressen aus der committeten Map; dedupliziert, Manifest-Reihenfolge).
/// Liefert (Owner-IDs, Adressen) — die IDs bilden das blockierte Zielset
/// (Revalidierung), die Adressen sind die Kopie-Quellen.
fn healthy_sources(
    deps: &RebuildWorkerDeps<'_>,
    ring: &RingInfo,
    map: &ShardMap,
    affected: &[AffectedManifest],
    chunk: &[u8; 32],
) -> (HashSet<NodeId>, Vec<String>) {
    let mut ids: Vec<NodeId> = Vec::new();
    for aff in affected {
        for e in &aff.manifest.entries {
            if e.hash == *chunk {
                for o in &e.owners {
                    if !ids.contains(o) {
                        ids.push(*o);
                    }
                }
            }
        }
    }
    // Gesunde Owner in Manifest-Reihenfolge (deterministische Quellen-Ordnung
    // fuer fetch_chunk_paced — der HashSet dient nur der Blockade-Pruefung).
    let healthy_ids: Vec<NodeId> = ids
        .iter()
        .copied()
        .filter(|o| map.members.contains_key(&o.to_string()) && !(deps.dead)(&o.to_string()))
        .collect();
    let healthy: HashSet<NodeId> = healthy_ids.iter().copied().collect();
    let addrs: Vec<String> = healthy_ids
        .iter()
        .filter_map(|o| ring.addr_of(*o).map(str::to_string))
        .collect();
    (healthy, addrs)
}

/// Revalidiert das Ziel zur Ausfuehrungszeit (Brief: Mitgliedschaft kann
/// sich zwischen Einreihung und Ausfuehrung geaendert haben): committet +
/// lebend + Adresse im Ring + disjunkt zu fehlendem Owner, gesunden Ownern
/// und anderen Queue-Zielen. Sonst Neuberechnung ueber die Ring-Ordnung
/// (Task-14-Muster). Kein freies Ziel -> Err (Retry; ein naechster Takt
/// kann einen freien Knoten haben).
fn revalidate_target(
    deps: &RebuildWorkerDeps<'_>,
    job: &RebuildJob,
    ring: &RingInfo,
    map: &ShardMap,
    healthy: &HashSet<NodeId>,
    queue_targets: &[NodeId],
) -> Result<NodeId, String> {
    // `queue_targets` sind die Ziele DER ANDEREN Jobs fuer den Chunk (das
    // eigene Ziel ist herausgefiltert — es ist der Kandidat, nicht die
    // Blockade).
    let blocked = |id: NodeId| -> bool {
        id == job.missing_owner || healthy.contains(&id) || queue_targets.contains(&id)
    };
    let hex = job.target.to_string();
    if map.members.contains_key(&hex)
        && !(deps.dead)(&hex)
        && ring.addr_of(job.target).is_some()
        && !blocked(job.target)
    {
        return Ok(job.target);
    }
    // Neuberechnung: das eigene (ungueltige) Ziel wird ebenfalls
    // ausgeschlossen — es soll nicht erneut gewaehlt werden.
    ring_order(&job.chunk, ring)
        .into_iter()
        .find(|id| !blocked(*id) && *id != job.target)
        .ok_or_else(|| {
            format!(
                "chunk {}: kein disjunktes Ziel (Mitgliedschaft geaendert?)",
                crate::hash_hex(&job.chunk)
            )
        })
}

/// Kopie vom ersten gesunden Source: GET gestreamt, gedeckelt auf das
/// Bandbreiten-Budget (`cap_mib_per_s`; 0 = kein Pacing), BLAKE3-verifiziert
/// gegen den Chunk-Hash, Fortschritts-Callback je Leseschnitt
/// (`bytes_done`, Task 16). Speichergrenze: Fragmente sind <= 16 MiB
/// (FRAGMENT_SIZE); ein groesserer Strom ist Korruption/Protokoll-Drift.
async fn fetch_chunk_paced<F, Fut>(
    client: &reqwest::Client,
    sources: &[String],
    hash: &[u8; 32],
    cap_mib_per_s: u64,
    mut progress: F,
) -> Result<Vec<u8>, String>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    use futures::StreamExt;
    let hex = crate::hash_hex(hash);
    let mut errors = Vec::new();
    for addr in sources {
        let res = match client
            .get(format!("http://{addr}/v1/data/chunk/{hex}"))
            .timeout(REBUILD_COPY_TIMEOUT)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                errors.push(format!("{addr}: {e}"));
                continue;
            }
        };
        if !res.status().is_success() {
            errors.push(format!("{addr}: HTTP {}", res.status()));
            continue;
        }
        let mut stream = res.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();
        let mut hasher = blake3::Hasher::new();
        let cap_bps = cap_mib_per_s.saturating_mul(1024 * 1024);
        let started = Instant::now();
        let mut ok = false;
        loop {
            match stream.next().await {
                Some(Ok(chunk)) => {
                    buf.extend_from_slice(&chunk);
                    if buf.len() > FRAGMENT_SIZE {
                        errors.push(format!(
                            "{addr}: Chunk groesser als die Fragment-Groesse — verworfen"
                        ));
                        break;
                    }
                    hasher.update(&chunk);
                    progress(buf.len() as u64).await;
                    if cap_bps > 0 {
                        // Pacing: seit Start mindestens bytes/Rate vergangen.
                        let want_ns = (buf.len() as u128) * 1_000_000_000 / (cap_bps as u128);
                        let want = Duration::from_nanos(want_ns.min(u64::MAX as u128) as u64);
                        let elapsed = started.elapsed();
                        if elapsed < want {
                            tokio::time::sleep(want - elapsed).await;
                        }
                    }
                }
                Some(Err(e)) => {
                    errors.push(format!("{addr}: stream: {e}"));
                    break;
                }
                None => {
                    if *hasher.finalize().as_bytes() == *hash {
                        ok = true;
                        break;
                    }
                    errors.push(format!("{addr}: BLAKE3-Abweichung beim Chunk {hex}"));
                    break;
                }
            }
        }
        if ok {
            return Ok(buf);
        }
    }
    Err(format!(
        "chunk {hex} bei keinem Source erreichbar: {}",
        errors.join("; ")
    ))
}

/// Ziel-Bestaetigung (Brief): der Worker bestaetert am Ziel-Knoten, dass er
/// den Chunk haelt (Read-Back ueber die G1-Route
/// `POST /v1/data/chunk/{hash}/complete`). Die Ownership-Migration zeigt
/// Leser nie auf einen Knoten ohne Chunk.
async fn confirm_complete(
    client: &reqwest::Client,
    addr: &str,
    hash: &[u8; 32],
    size: u64,
) -> Result<(), String> {
    let res = client
        .post(format!(
            "http://{addr}/v1/data/chunk/{}/complete",
            crate::hash_hex(hash)
        ))
        .timeout(Duration::from_secs(10))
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
    if body["size"].as_u64() != Some(size) {
        return Err(format!("{addr}: size-echo weicht ab"));
    }
    Ok(())
}

/// Einmaliger Forward einer Register-Zeile an die G1-Register-Route des
/// Leaders (`POST /v1/object/register`) — Haus-Muster Task 11/13 (ein
/// Versuch, kein Retry-Loop; die Retry-Policy besitzt die Wiederholung).
async fn forward_register_put(
    client: &reqwest::Client,
    addr: &str,
    key: &[u8],
    value: &[u8],
) -> Result<(), String> {
    let res = client
        .post(format!("http://{addr}/v1/object/register"))
        .json(&serde_json::json!({
            "key_hex": hex_encode(key),
            "value_hex": hex_encode(value),
        }))
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    if res.status().is_success() {
        Ok(())
    } else {
        Err(format!("{addr}: HTTP {}", res.status()))
    }
}

/// Linearisierbarer Re-Check einer Register-Zeile am Leaders: `Ok(None)` =
/// Zeile weg; `Ok(Some(hash))` = aktuelle `manifest_hash`; `Err` = Re-Check
/// misslungen. G1-Route (`GET /v1/object/register?key_hex=`) via raft_client
/// (traegt den G1-Header).
async fn current_register_hash(
    deps: &RebuildWorkerDeps<'_>,
    key: &[u8],
) -> Result<Option<[u8; 32]>, String> {
    let addr = deps
        .meta
        .group_leader_addr(key)
        .await
        .ok_or_else(|| "re-check: kein Leader fuer die Register-Gruppe".to_string())?;
    let res = deps
        .meta
        .raft_client()
        .get(format!("http://{addr}/v1/object/register"))
        .query(&[("key_hex", hex_encode(key))])
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| format!("re-check {addr}: {e}"))?;
    if !res.status().is_success() {
        return Err(format!("re-check {addr}: HTTP {}", res.status()));
    }
    let body: serde_json::Value = res
        .json()
        .await
        .map_err(|e| format!("re-check {addr}: antwort unlesbar: {e}"))?;
    if !body["found"].as_bool().unwrap_or(false) {
        return Ok(None);
    }
    let vh = body["value_hex"]
        .as_str()
        .ok_or_else(|| "re-check: value_hex fehlt".to_string())?;
    let bytes = hex_decode(vh).ok_or_else(|| "re-check: value_hex ungueltig".to_string())?;
    let reg = parse_register(&bytes).map_err(|e| format!("re-check: register unlesbar: {e}"))?;
    Ok(Some(reg.manifest_hash))
}

/// Commit einer migrierten Register-Zeile: linearisierbarer Re-Check am
/// Leaders (Zeile weg -> ueberspringen: kein Wiederbeleben geloeschter
/// Objekte; `manifest_hash` geaendert -> ueberspringen: frischeres Manifest
/// oder parallele Migration — der V2-Nachfolger ist fuer diese Zeile
/// veraltet; das serialisiert parallele Migrationen derselben Zeile), dann
/// `commit_register_quorum` (OHNE all-applied-Ack — ein totes Replikat darf
/// einen committeten Commit nicht scheitern lassen); Follower -> einmaliger
/// Forward an die G1-Register-Route des Leaders. Ein 503 des Forwards kann
/// ein False Negative sein (client_write hat im Quorum committet, der
/// all-applied-Ack der Route lief aber gegen das tote Replikat): im
/// Fehlerfall wird die Zeile nachgeprueft — zeigt sie auf den Nachfolger,
/// ist der Commit durch. Rest-TOCTOU (Re-Check -> Commit, ~ms): ein
/// Delete/Rewrite in diesem Fenster korrigiert der naechste Pass (Re-Check)
/// oder der Operator.
async fn commit_migrated_register(
    deps: &RebuildWorkerDeps<'_>,
    key: &[u8],
    register: &ObjectRegister,
    old_hash: &[u8; 32],
    new_hash: &[u8; 32],
) -> Result<(), String> {
    // Re-Check am Leaders (fail-closed: ohne Leader-Antwort kein Commit).
    match current_register_hash(deps, key).await {
        Ok(None) => return Ok(()), // Zeile geloescht — nicht wiederbeleben.
        Ok(Some(h)) if h != *old_hash => return Ok(()), // Zeile ueberschrieben/migriert.
        Ok(Some(_)) => {}          // Zeile zeigt noch auf das alte Manifest — Nachfolger committen.
        Err(e) => return Err(e),
    }
    // Commit (lokal, ohne all-applied-Ack; Follower -> Forward an den Leader).
    let new_register = ObjectRegister {
        manifest_hash: *new_hash,
        ..register.clone()
    };
    let value = register_bytes(&new_register);
    match commit_register_quorum(
        deps.meta,
        MetaCmd::Put {
            key: key.to_vec(),
            value: value.clone(),
        },
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(WriteError::Follower { leader, .. }) => {
            let faddr = match leader {
                Some(id) => deps.meta.member_addr(id),
                None => deps.meta.group_leader_addr(key).await,
            }
            .ok_or_else(|| "follower: kein Leader vorhanden".to_string())?;
            match forward_register_put(deps.meta.raft_client(), &faddr, key, &value).await {
                Ok(()) => Ok(()),
                Err(fe) => {
                    // False Negative abfangen: Zeile nachpruefen — zeigt sie
                    // auf den Nachfolger, hat der Forward committet.
                    match current_register_hash(deps, key).await {
                        Ok(Some(h)) if h == *new_hash => Ok(()),
                        _ => Err(fe),
                    }
                }
            }
        }
        Err(e) => Err(e.to_string()),
    }
}

/// Migriert EIN betroffenes Manifest: Nachfolger bauen (V2+, Mengen-Ersatz
/// missing -> target), auf dem gesunden Teil seiner Platzierung replizieren
/// (Leser rechnen dieselbe Platzierung nach — tote Owner toleriert der
/// Fetch; waehlt die Platzierung nur tote Owner, ist das Manifest vorueber
/// unfindbar -> Err), dann pro referenzierender Register-Zeile Re-Check +
/// Commit.
async fn migrate_manifest(
    deps: &RebuildWorkerDeps<'_>,
    ring: &RingInfo,
    aff: &AffectedManifest,
    chunk: &[u8; 32],
    missing: NodeId,
    target: NodeId,
) -> Result<(), String> {
    let Some(v2) = build_v2_manifest(&aff.manifest, &aff.old_hash, chunk, missing, target) else {
        return Ok(()); // Nicht mehr betroffen (parallel migriert) — No-op.
    };
    let content = manifest_bytes(&v2);
    let new_hash = *blake3::hash(&content).as_bytes();
    // r aus der Owner-Zahl des migrierten Entries: die Platzierung beim
    // Write nutzte denselben Faktor fuer Fragment und Manifest (Task 5).
    let r = aff
        .manifest
        .entries
        .iter()
        .find(|e| e.hash == *chunk)
        .map(|e| e.owners.len().max(1))
        .unwrap_or(1);
    let mkey = manifest_chunk_key(&new_hash);
    let order = placement::place(&mkey, &ring.candidates(), r)
        .map_err(|e| format!("manifest-platzierung: {e}"))?;
    let mowners: Vec<NodeId> = order
        .into_iter()
        .map(|o| NodeId(o.0))
        .filter(|o| !(deps.dead)(&o.to_string()))
        .collect();
    if mowners.is_empty() {
        return Err(format!(
            "manifest-chunk {}: kein gesunder Platzierungs-Owner",
            crate::hash_hex(&new_hash)
        ));
    }
    if mowners.len() < r {
        tracing::warn!(
            "rebuild: manifest-chunk {} nur {}-fach repliziert (Platzierung waehlt tote Owner) — unterrepliziert, aber lesbar",
            crate::hash_hex(&new_hash),
            mowners.len()
        );
    }
    replicate_to_owners(deps.meta.raft_client(), ring, &new_hash, &content, &mowners)
        .await
        .map_err(|e| format!("manifest-replikation: {e}"))?;
    for (key, register) in &aff.registers {
        commit_migrated_register(deps, key, register, &aff.old_hash, &new_hash).await?;
    }
    Ok(())
}

/// Ein beanspruchter Job (Brief-Ablauf): Scan -> Ziel revalidieren -> Kopie
/// (paced GET + POST + Ziel-Bestaetigung) -> Migration. `Ok` = done; `Err` =
/// failed (Retry-Policy). Idempotent: eine Wiederholung nach Crash
/// konvergiert (Chunk-Put idempotent, Migration Mengen-Semantik + Re-Check
/// vor jedem Commit).
async fn execute_job<F, Fut>(
    deps: &RebuildWorkerDeps<'_>,
    job: &RebuildJob,
    ring: &RingInfo,
    map: &ShardMap,
    progress: F,
) -> Result<(), String>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let data_addrs = data_node_addrs(map);
    // (1) Scan: ALLE Manifeste, die den Chunk mit fehlendem Owner listen
    // (Obligation Task 14 — fail-closed).
    let affected =
        scan_affected_manifests(deps.meta, map, &data_addrs, &job.chunk, job.missing_owner).await?;
    if affected.is_empty() {
        // Schon migriert (Re-Admission) oder Objekt geloescht — No-op.
        return Ok(());
    }
    // (2) Gesunde Owner + Ziel revalidieren (Mitgliedschaft koennte sich
    // geaendert haben) + Queue-Ziele fuer die Neuberechnung.
    let (healthy, sources) = healthy_sources(deps, ring, map, &affected, &job.chunk);
    if sources.is_empty() {
        return Err(format!(
            "chunk {}: kein gesunder Source (stranded? Wiederherstellung aus Backup — ledger-Notiz Task 14)",
            crate::hash_hex(&job.chunk)
        ));
    }
    // Task 16 (Ledger M1): die zur Laufzeit observationierten Quellen in die
    // Queue buchen — die Telemetrie (`from`) zeigt den worker-seitigen Stand
    // statt der Erkennungs-Zeit. Kein Save hier: der naechste Fortschritts-
    // Save (mindestens sekoentlich) bzw. der Ergebnis-Save sichert das Feld.
    {
        let mut q = deps.queue.lock().await;
        if let Some(j) = q.job_mut(job.id) {
            j.observed_sources = Some(sources.clone());
        }
    }
    let queue_targets: Vec<NodeId> = {
        let q = deps.queue.lock().await;
        q.targets_for_chunk(&job.chunk)
            .into_iter()
            .filter(|t| *t != job.target)
            .collect()
    };
    let target = revalidate_target(deps, job, ring, map, &healthy, &queue_targets)?;
    // (3) Kopie: paced GET vom ersten gesunden Source -> POST ans Ziel
    // (fsync-Ack) -> Ziel-Bestaetigung (Read-Back).
    let bytes = fetch_chunk_paced(
        deps.meta.raft_client(),
        &sources,
        &job.chunk,
        deps.cap_mib_per_s,
        progress,
    )
    .await?;
    if bytes.len() as u64 != job.bytes_total {
        return Err(format!(
            "chunk {}: Laenge {} != bytes_total {}",
            crate::hash_hex(&job.chunk),
            bytes.len(),
            job.bytes_total
        ));
    }
    let target_addr = ring
        .addr_of(target)
        .ok_or_else(|| format!("knoten {target}: keine adresse im ring"))?
        .to_string();
    replicate_to_owners(deps.meta.raft_client(), ring, &job.chunk, &bytes, &[target])
        .await
        .map_err(|e| format!("ziel-write {target_addr}: {e}"))?;
    confirm_complete(
        deps.meta.raft_client(),
        &target_addr,
        &job.chunk,
        bytes.len() as u64,
    )
    .await?;
    // (4) Migration: pro betroffenem Manifest (V2 + Register-Commits).
    for aff in &affected {
        migrate_manifest(deps, ring, aff, &job.chunk, job.missing_owner, target).await?;
    }
    Ok(())
}

/// Ein Worker-Pass auf dem Config-Leader (Muster [`detect_and_enqueue`]):
/// Retry-Pass -> Claim/Fortsetzung -> Ausfuehrung (parallel bis
/// max_parallel — Scheduling-Kappe) -> Ergebnis. Fehler sind warn, nie
/// panic; jeder Job ist idempotent (Wiederholung konvergiert).
pub async fn run_rebuild_pass(deps: &RebuildWorkerDeps<'_>) -> RebuildPassReport {
    let map = deps.role.local_shard_map().await;
    let ring = ring_from_map(&map, deps.cluster_id);
    let mut report = RebuildPassReport::default();

    // (A) Retry-Policy: failed-Jobs mit abgelaufenem Backoff -> queued.
    let requeue = {
        let q = deps.queue.lock().await;
        plan_retries(&q.jobs(), now_ms(), deps.max_attempts, deps.retry_backoff)
    };
    report.requeued = requeue.len();
    for id in requeue {
        let mut q = deps.queue.lock().await;
        if let Some(job) = q.job_mut(id) {
            job.state = JobState::Queued;
        }
        if let Err(e) = q.save() {
            tracing::warn!("rebuild-queue: Save fehlgeschlagen: {e} — naechster Takt retryt");
        }
    }

    // (B) Claim/Fortsetzung: queued -> running (attempts + started_ms),
    //     verwaiste running-Jobs werden fortgesetzt (Re-Admission).
    //     In-flight gesamt <= max_parallel (Scheduling-Kappe).
    let (claims, resumes) = {
        let q = deps.queue.lock().await;
        plan_claims(&q.jobs(), deps.max_parallel)
    };
    for &id in claims.iter().chain(resumes.iter()) {
        let mut q = deps.queue.lock().await;
        if let Some(job) = q.job_mut(id) {
            if job.state == JobState::Queued {
                job.state = JobState::Running;
                job.attempts = job.attempts.saturating_add(1);
                job.started_ms = Some(now_ms());
                job.bytes_done = 0;
                job.last_error = None;
            }
            // resumed: State bleibt running, attempts unveraendert
            // (derselbe Versuch faehrt fort).
        }
        if let Err(e) = q.save() {
            tracing::warn!("rebuild-queue: Save fehlgeschlagen: {e} — naechster Takt retryt");
        }
    }
    report.claimed = claims.len();
    report.resumed = resumes.len();
    if claims.is_empty() && resumes.is_empty() {
        return report;
    }

    // (C) Ausfuehrung: parallel bis max_parallel (join_all ueber den
    //     geclamten Batch — in-flight = claimed + resumed <= max_parallel).
    let specs: Vec<RebuildJob> = {
        let q = deps.queue.lock().await;
        claims
            .iter()
            .chain(resumes.iter())
            .filter_map(|id| q.get(*id))
            .collect()
    };
    let outcomes = futures::future::join_all(specs.into_iter().map(|job| {
        let queue_for_progress = deps.queue.clone();
        let ring = &ring;
        let map = &map;
        async move {
            let job_id = job.id;
            let mut last_persist_ms = 0u64;
            let progress = move |done: u64| {
                let now = now_ms();
                let persist = now.saturating_sub(last_persist_ms) >= 1000;
                if persist {
                    last_persist_ms = now;
                }
                let queue = queue_for_progress.clone();
                async move {
                    let mut q = queue.lock().await;
                    if let Some(j) = q.job_mut(job_id) {
                        j.bytes_done = done;
                    }
                    if persist {
                        if let Err(e) = q.save() {
                            tracing::debug!("rebuild-queue: Fortschritt-Save: {e}");
                        }
                    }
                }
            };
            let result = execute_job(deps, &job, ring, map, progress).await;
            (job_id, result)
        }
    }))
    .await;

    // (D) Ergebnis: done/failed + Buchhaltung (finished_ms / last_error).
    for (id, result) in outcomes {
        let ok = result.is_ok();
        let mut q = deps.queue.lock().await;
        if let Some(job) = q.job_mut(id) {
            match result {
                Ok(()) => {
                    job.state = JobState::Done;
                    job.bytes_done = job.bytes_total;
                    job.finished_ms = Some(now_ms());
                }
                Err(e) => {
                    tracing::warn!("rebuild: Job {id} fehlgeschlagen: {e}");
                    job.state = JobState::Failed;
                    job.last_error = Some(e);
                    job.last_attempt_ms = Some(now_ms());
                }
            }
        }
        if let Err(e) = q.save() {
            tracing::warn!("rebuild-queue: Save fehlgeschlagen: {e} — naechster Takt retryt");
        }
        if ok {
            report.done += 1;
        } else {
            report.failed += 1;
        }
    }
    report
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
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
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
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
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
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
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
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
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

    /// Ledger T14-M1 (Save-when-dirty): ein fehlgeschlagener Save laesst das
    /// dirty-Flag stehen — der naechste Pass persistiert erneut, auch ohne
    /// neue Jobs (Dedupe). Erst ein erfolgreicher Save loescht das Flag.
    #[test]
    fn dirty_flag_merkt_fehlgeschlagene_saves() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rebuild-queue.json");
        // Save-Blocker: der tmp-Pfad ist ein Verzeichnis -> open scheitert.
        let blocker = path.with_extension("json.tmp");
        std::fs::create_dir(&blocker).unwrap();

        let mut q = RebuildQueue::load(&path);
        assert!(!q.is_dirty(), "frisch geladene Queue ist sauber");
        q.push(job(1, JobState::Queued));
        assert!(q.is_dirty(), "push macht die Queue dirty");
        assert!(q.save().is_err(), "Save hinter dem Blocker scheitert");
        assert!(q.is_dirty(), "fehlgeschlagener Save bleibt dirty");

        // Blocker weg: der naechste Versuch (wie im Erkennungs-Pass bei
        // dirty) gelingt und loescht das Flag.
        std::fs::remove_dir(&blocker).unwrap();
        q.save().unwrap();
        assert!(!q.is_dirty(), "erfolgreicher Save laedt ab");
        // Mutationen markieren ebenfalls dirty (bis zum naechsten Save).
        let _ = q.job_mut(1);
        assert!(q.is_dirty(), "job_mut markiert dirty");
    }

    // --- Task 15: Worker-Politik (pure) -------------------------------------

    fn job(id: u64, state: JobState) -> RebuildJob {
        RebuildJob {
            id,
            chunk: [id as u8; 32],
            object_key: b"b\0p".to_vec(),
            missing_owner: node(1),
            sources: vec!["127.0.0.1:9002".into()],
            target: node(4),
            state,
            bytes_total: 100,
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
        }
    }

    /// Brief Step 3: die Scheduling-Kappe — ein Pass issued nie mehr als
    /// max_parallel Jobs; verwaiste running-Jobs (Re-Admission) werden
    /// fortgesetzt; in-flight gesamt (claims + resumes) <= Kappe.
    #[test]
    fn plan_claims_kappe_und_fortsetzung() {
        let jobs = vec![
            job(1, JobState::Queued),
            job(2, JobState::Queued),
            job(3, JobState::Queued),
            job(4, JobState::Running), // verwaist (Crash) — wird fortgesetzt.
            job(5, JobState::Done),
            job(6, JobState::Failed),
        ];
        // Kappe 2: 1 resume + 1 claim (in-flight <= 2), der dritte queued
        // bleibt.
        let (claims, resumes) = plan_claims(&jobs, 2);
        assert_eq!(resumes, vec![4], "verwaister running-Job wird fortgesetzt");
        assert_eq!(claims, vec![1], "queued bis Kappe gefüllt (1+1 <= 2)");
        // Kappe 0: nichts.
        let (claims, resumes) = plan_claims(&jobs, 0);
        assert!(claims.is_empty() && resumes.is_empty());
        // Ohne running: nur queued bis Kappe.
        let jobs2 = vec![
            job(1, JobState::Queued),
            job(2, JobState::Queued),
            job(3, JobState::Queued),
        ];
        let (claims, resumes) = plan_claims(&jobs2, 2);
        assert_eq!(claims, vec![1, 2], "ID-Reihenfolge bis Kappe");
        assert!(resumes.is_empty());
        // Done/Failed werden nie geclampt.
        let jobs3 = vec![job(1, JobState::Done), job(2, JobState::Failed)];
        let (claims, resumes) = plan_claims(&jobs3, 5);
        assert!(claims.is_empty() && resumes.is_empty());
    }

    /// Retry-Policy: failed -> queued erst nach abgelaufenem (exponentiellem)
    /// Backoff und nur bis max_attempts; Erschöpfung bleibt failed.
    #[test]
    fn plan_retries_backoff_und_erschoepfung() {
        let base = Duration::from_secs(10);
        let mut f = job(1, JobState::Failed);
        f.attempts = 1;
        f.last_attempt_ms = Some(1_000);
        // Backoff (10 s) noch nicht abgelaufen (1_000 + 9_999 < 11_000).
        assert!(plan_retries(&[f.clone()], 10_999, 3, base).is_empty());
        // Abgelaufen (genau 10 s): retryfaehig.
        assert_eq!(plan_retries(&[f.clone()], 11_000, 3, base), vec![1]);
        // Versuche = Maximum: Erschoepfung — bleibt failed.
        let mut g = job(2, JobState::Failed);
        g.attempts = 3;
        g.last_attempt_ms = Some(0);
        assert!(plan_retries(&[g], u64::MAX, 3, base).is_empty());
        // Versuche 2: Backoff verdoppelt (20 s).
        let mut h = job(3, JobState::Failed);
        h.attempts = 2;
        h.last_attempt_ms = Some(0);
        assert!(plan_retries(&[h.clone()], 19_999, 3, base).is_empty());
        assert_eq!(plan_retries(&[h], 20_000, 3, base), vec![3]);
        // Seam 0: sofort retryfaehig (e2e-Testnaht).
        assert_eq!(plan_retries(&[f], u64::MAX, 3, Duration::ZERO), vec![1]);
    }

    /// Backoff-Wachstum (exponentiell, saettigend — kein Ueberlauf-Panic).
    #[test]
    fn retry_backoff_wachstum() {
        let base = Duration::from_secs(10);
        assert_eq!(retry_backoff_for(1, base), base);
        assert_eq!(retry_backoff_for(2, base), Duration::from_secs(20));
        assert_eq!(retry_backoff_for(3, base), Duration::from_secs(40));
        // Groesser Zaehler: saettigt (kein Panic).
        let _ = retry_backoff_for(u32::MAX, base);
    }

    /// Manifest-Nachfolger: Mengen-Ersatz missing -> target (an Ort),
    /// version/prev-Kette, Determinismus (Wiederholung = gleiche Bytes),
    /// Unbetroffenheit = None (idempotente Wiederholung).
    #[test]
    fn build_v2_manifest_ersatz_kette_determinismus() {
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
                    len: 2048,
                    hash: [0xAA; 32], // gleicher Chunk — beide Entries wandern.
                    owners: vec![node(1), node(2)],
                },
                ManifestEntry {
                    offset: 3072,
                    len: 10,
                    hash: [0xBB; 32], // anderer Chunk — unberuehrt.
                    owners: vec![node(1), node(9)],
                },
            ],
        };
        let old_hash = *blake3::hash(&manifest_bytes(&m)).as_bytes();
        let v2 = build_v2_manifest(&m, &old_hash, &[0xAA; 32], node(1), node(4))
            .expect("betroffen: node(1) listete den Chunk");
        assert_eq!(v2.version, 2, "version = Vorgaenger + 1");
        assert_eq!(v2.prev, Some(old_hash), "prev = Hash der Vorgaenger-Bytes");
        assert_eq!(
            v2.entries[0].owners,
            vec![node(4), node(2), node(3)],
            "an Ort ersetzt"
        );
        assert_eq!(
            v2.entries[1].owners,
            vec![node(4), node(2)],
            "zweiter Entry desselben Chunks"
        );
        assert_eq!(
            v2.entries[2].owners,
            vec![node(1), node(9)],
            "fremder Chunk unberuehrt"
        );
        // Determinismus: gleicher Input -> gleiche Bytes (idempotente Wiederholung).
        let v2b = build_v2_manifest(&m, &old_hash, &[0xAA; 32], node(1), node(4)).unwrap();
        assert_eq!(manifest_bytes(&v2), manifest_bytes(&v2b));
        // Idempotenz der Mengen-Semantik: target war schon Owner -> kein
        // Doppel-Eintrag (Mengen-Semantik).
        let m2 = Manifest {
            version: 2,
            prev: Some(old_hash),
            entries: vec![ManifestEntry {
                offset: 0,
                len: 1024,
                hash: [0xAA; 32],
                owners: vec![node(4), node(2), node(3)],
            }],
        };
        assert!(
            build_v2_manifest(&m2, &old_hash, &[0xAA; 32], node(1), node(4)).is_none(),
            "missing nicht mehr Owner -> None (bereits migriert)"
        );
        // Kette: zweite Migration auf dem V2 -> version 3, prev = V2-Hash.
        let v2_hash = *blake3::hash(&manifest_bytes(&v2)).as_bytes();
        let v3 = build_v2_manifest(&v2, &v2_hash, &[0xAA; 32], node(2), node(5)).unwrap();
        assert_eq!(v3.version, 3);
        assert_eq!(v3.prev, Some(v2_hash));
    }

    /// Buchhaltungs-Helfer fuer Task 16: Rate (Bytes/Zeit in MiB/s) + ETA —
    /// inkl. Divisionsschutz.
    #[test]
    fn rate_und_eta_berechnung() {
        // 10 MiB in 5 s = 2 MiB/s.
        assert_eq!(rate_mib_per_s(10 * 1024 * 1024, 5_000), 2);
        // elapsed=0 -> 0 (Divisionsschutz); rate=0 -> ETA 0 (unbekannt).
        assert_eq!(rate_mib_per_s(100, 0), 0);
        assert_eq!(eta_seconds(100, 0), 0);
        // 20 MiB Rest bei 2 MiB/s = 10 s.
        assert_eq!(eta_seconds(20 * 1024 * 1024, 2), 10);
        // Saettigung statt Ueberlauf.
        let _ = rate_mib_per_s(u64::MAX, 1);
        let _ = eta_seconds(u64::MAX, 1);
    }

    /// Hex-Codec der G1-Register-Route (Roundtrip + Ablehnung).
    #[test]
    fn hex_codec_roundtrip() {
        let bytes = vec![0x00, 0xAB, 0xFF, 0x7f];
        let encoded = hex_encode(&bytes);
        assert_eq!(encoded, "00abff7f");
        assert_eq!(hex_decode(&encoded), Some(bytes));
        assert_eq!(hex_decode("abc"), None, "ungerade Laenge");
        assert_eq!(hex_decode("zz"), None, "ungueltige Nibbles");
    }

    /// Abwaertskompatibilitaet der Queue-Datei: ein Job im alten Format
    /// (ohne die Task-15-Felder) laedt — die neuen Felder bekommen ihre
    /// Defaults (additive Schema-Erweiterung ohne Versions-Sprung).
    #[test]
    fn queue_altformat_ladet_mit_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rebuild-queue.json");
        // Altes Format: nur die Task-14-Felder (chunk = 64 Hex, NodeId = 32
        // Hex — Laengen sicher gebaut).
        let chunk_hex = "aa".to_string() + &"0".repeat(62);
        let node_hex = |b: u8| format!("{b:02x}") + &"0".repeat(30);
        std::fs::write(
            &path,
            format!(
                r#"{{"version":1,"next_id":2,"jobs":[{{"id":1,"chunk":"{chunk_hex}","object_key":"620070","missing_owner":"{}","sources":["127.0.0.1:9002"],"target":"{}","state":"queued","bytes_total":10}}]}}"#,
                node_hex(1),
                node_hex(4)
            ),
        )
        .unwrap();
        let q = RebuildQueue::load(&path);
        let jobs = q.jobs();
        assert_eq!(jobs.len(), 1, "Altformat laedt (additive Felder)");
        assert_eq!(jobs[0].attempts, 0);
        assert_eq!(jobs[0].bytes_done, 0);
        assert!(jobs[0].last_error.is_none());
        assert!(jobs[0].started_ms.is_none());
        // Neu geschriebene Datei traegt die neuen Felder.
        q.save().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            text.contains("\"attempts\""),
            "neues Feld beim Save geschrieben"
        );
    }

    /// Obligation Task 14 (ALLE Manifeste): `group_affected` sammelt JEDES
    /// Manifest, das den Chunk mit `missing` als Owner listet — ueber
    /// mehrere VERSCHIEDENE Manifeste und mehrere Register, die EIN Manifest
    /// teilen. Nicht betroffene Manifeste (chunk fehlt / `missing` nicht
    /// Owner) fallen raus; jeder Treffer laesst sich unabhaengig migrieren
    /// (build_v2 ersetzt missing -> target).
    #[test]
    fn group_affected_sammelt_alle_manifeste() {
        let chunk = [0xAA; 32];
        let missing = node(1);
        let target = node(4);

        // M1 (Objekt A): Entry(chunk, [n1, n2]) — betroffen.
        let m1 = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 100,
                hash: chunk,
                owners: vec![node(1), node(2)],
            }],
        };
        // M2 (Objekt B, anderer Inhalt): Entry(chunk, [n1, n3]) — betroffen
        // (verschiedenes Manifest, gleicher Chunk + missing); zweiter Entry
        // (anderer Chunk) bleibt unangetastet.
        let m2 = Manifest {
            version: 1,
            prev: None,
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 50,
                    hash: [0xBB; 32],
                    owners: vec![node(2), node(3)],
                },
                ManifestEntry {
                    offset: 50,
                    len: 100,
                    hash: chunk,
                    owners: vec![node(1), node(3)],
                },
            ],
        };
        // M3 (Objekt C): anderer Chunk — nicht betroffen.
        let m3 = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 10,
                hash: [0xCC; 32],
                owners: vec![node(1), node(2)],
            }],
        };
        // M4 (Objekt D): chunk, aber `missing` (n1) NICHT Owner — nicht betroffen.
        let m4 = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 100,
                hash: chunk,
                owners: vec![node(2), node(3)],
            }],
        };

        let hash_of = |m: &Manifest| *blake3::hash(&manifest_bytes(m)).as_bytes();
        let reg = |mh: [u8; 32]| ObjectRegister {
            size: 100,
            etag: "x".into(),
            manifest_hash: mh,
            mtime_ms: 1,
            content_type: None,
        };

        // Register: A1->M1, A2->M1 (teilen M1), B1->M2, C1->M3, D1->M4.
        let triples = vec![
            (
                nodaric_meta::object_key("b", "a1"),
                reg(hash_of(&m1)),
                m1.clone(),
            ),
            (
                nodaric_meta::object_key("b", "a2"),
                reg(hash_of(&m1)),
                m1.clone(),
            ),
            (
                nodaric_meta::object_key("b", "b1"),
                reg(hash_of(&m2)),
                m2.clone(),
            ),
            (
                nodaric_meta::object_key("b", "c1"),
                reg(hash_of(&m3)),
                m3.clone(),
            ),
            (
                nodaric_meta::object_key("b", "d1"),
                reg(hash_of(&m4)),
                m4.clone(),
            ),
        ];

        let affected = group_affected(&triples, &chunk, missing);
        assert_eq!(affected.len(), 2, "zwei betroffene Manifeste (M1, M2)");
        let m1_group = affected
            .iter()
            .find(|a| a.old_hash == hash_of(&m1))
            .expect("M1 betroffen");
        assert_eq!(
            m1_group.registers.len(),
            2,
            "M1 von zwei Registern geteilt (A1, A2) — ein Nachfolger, zwei Commits"
        );
        let m2_group = affected
            .iter()
            .find(|a| a.old_hash == hash_of(&m2))
            .expect("M2 betroffen");
        assert_eq!(m2_group.registers.len(), 1, "M2 von einem Register (B1)");
        assert!(
            affected.iter().all(|a| a.old_hash != hash_of(&m3)),
            "M3 (anderer Chunk) nicht betroffen"
        );
        assert!(
            affected.iter().all(|a| a.old_hash != hash_of(&m4)),
            "M4 (missing nicht Owner) nicht betroffen"
        );

        // Jeder Treffer laesst sich unabhaengig migrieren: Nachfolger V2,
        // prev = alt, chunk-Owner ohne `missing`.
        for aff in &affected {
            let v2 = build_v2_manifest(&aff.manifest, &aff.old_hash, &chunk, missing, target)
                .expect("betroffen -> Nachfolger");
            assert_eq!(v2.version, 2);
            assert_eq!(v2.prev, Some(aff.old_hash));
            assert!(
                !v2.entries
                    .iter()
                    .any(|e| e.hash == chunk && e.owners.contains(&missing)),
                "missing nach Migration kein Owner mehr"
            );
        }
    }

    // --- Task 16: Telemetrie (GET /api/v1/rebuild) --------------------------

    /// Brief Step 1: Report-Form — stabile Feldnamen fuer Task-17s types.ts.
    /// Wurzel: coordinator/jobs/history; jobs[] = queued+running (aktiv);
    /// history = done/failed mit End-State + Dauer. Werte: Rate/ETA/Pct aus
    /// Buchhaltung; `from` = worker-beobachtete Quellen (M1) mit Flag,
    /// queued-Fallback auf Erkennungs-Zeit.
    #[test]
    fn telemetrie_report_form() {
        use serde_json::json;
        let now = 6_000_000u64;

        // Running: 5 MiB in 5 s = 1 MiB/s, 50 % von 10 MiB, ETA 5 s.
        let mut running = job(1, JobState::Running);
        running.bytes_total = 10 * 1024 * 1024;
        running.bytes_done = 5 * 1024 * 1024;
        running.started_ms = Some(5_995_000); // jetzt - 5 s.
        running.attempts = 2;
        running.observed_sources = Some(vec!["127.0.0.1:9002".into()]);

        // Queued: nicht gestartet — Fallback auf Erkennungs-Quellen.
        let queued = job(2, JobState::Queued);

        // Done: 2 MiB in 1 s = 2 MiB/s Endrate, Dauer 1 s.
        let mut done = job(3, JobState::Done);
        done.bytes_total = 2 * 1024 * 1024;
        done.bytes_done = 2 * 1024 * 1024;
        done.started_ms = Some(2_999_000); // jetzt - 1 s (finished 3_000_000).
        done.finished_ms = Some(3_000_000);

        let jobs = vec![running, queued, done];
        let report = build_report(&jobs, Some("127.0.0.1:9004".into()), now);
        assert_eq!(report.coordinator.as_deref(), Some("127.0.0.1:9004"));
        assert_eq!(report.jobs.len(), 2, "queued + running sind aktiv");
        assert_eq!(report.history.len(), 1, "done lauft in die Historie");

        let v = serde_json::to_value(&report).unwrap();
        assert!(v["coordinator"].is_string());
        assert!(v["jobs"].is_array() && v["history"].is_array());

        // Job-Feldnamen (Vertrag fuer Task 17).
        let jr = &v["jobs"][0];
        for field in [
            "id",
            "from",
            "to",
            "chunk_hex",
            "object",
            "bytes_total",
            "bytes_done",
            "mb_per_s",
            "pct",
            "eta_s",
            "state",
            "attempts",
            "sources_observed",
        ] {
            assert!(jr.get(field).is_some(), "Job-Feld {field} fehlt");
        }
        assert_eq!(jr["id"], json!(1));
        assert_eq!(jr["state"], json!("running"));
        assert_eq!(jr["mb_per_s"], json!(1), "5 MiB / 5 s");
        assert_eq!(jr["pct"], json!(50));
        assert_eq!(jr["eta_s"], json!(5), "5 MiB Rest bei 1 MiB/s");
        assert_eq!(jr["bytes_total"], json!(10 * 1024 * 1024));
        assert_eq!(jr["bytes_done"], json!(5 * 1024 * 1024));
        assert_eq!(jr["attempts"], json!(2));
        assert_eq!(jr["from"], json!(["127.0.0.1:9002"]), "beobachtete Quellen");
        assert_eq!(jr["sources_observed"], json!(true), "M1-Flag");
        assert_eq!(jr["chunk_hex"], json!(crate::hash_hex(&[1u8; 32])));
        assert_eq!(jr["to"], json!(node(4).to_string()), "Ziel als Hex");
        assert_eq!(
            jr["object"],
            json!(hex_encode(b"b\0p")),
            "SM-Zeilen-Key als Hex"
        );

        // Queued: kein Lauf -> keine beobachteten Quellen.
        let jq = &v["jobs"][1];
        assert_eq!(jq["state"], json!("queued"));
        assert_eq!(jq["sources_observed"], json!(false));
        assert_eq!(
            jq["from"],
            json!(["127.0.0.1:9002"]),
            "Erkennungs-Zeit-Fallback"
        );
        assert_eq!(jq["mb_per_s"], json!(0), "nicht gestartet");
        assert_eq!(jq["pct"], json!(0));
        assert_eq!(jq["eta_s"], json!(0));

        // Historie-Eintrag: Job-Form (geflatten) + End-State + Dauer.
        let h = &v["history"][0];
        for field in [
            "id",
            "from",
            "to",
            "chunk_hex",
            "object",
            "bytes_total",
            "bytes_done",
            "mb_per_s",
            "pct",
            "eta_s",
            "state",
            "attempts",
            "sources_observed",
            "duration_s",
            "finished_ms",
        ] {
            assert!(h.get(field).is_some(), "Historie-Feld {field} fehlt");
        }
        assert_eq!(h["id"], json!(3));
        assert_eq!(h["state"], json!("done"), "End-State");
        assert_eq!(h["duration_s"], json!(1), "3_000_000 - 2_999_000 ms");
        assert_eq!(h["finished_ms"], json!(3_000_000));
        assert_eq!(h["mb_per_s"], json!(2), "Endrate: 2 MiB / 1 s");
        assert_eq!(h["pct"], json!(100));
        assert_eq!(h["eta_s"], json!(0), "fertig");
    }

    /// Brief Step 1 (Ledger M4): bytes_done kann bei Source-Fallback
    /// ruecklaeufig werden (konvergiert — nicht "gerettet"). Die Prozent
    /// folgen dem IST-Stand, sind aber nie negativ und nie > 100.
    #[test]
    fn percent_klemmung_und_ruecklauf() {
        assert_eq!(percent_done(0, 100), 0);
        assert_eq!(percent_done(50, 100), 50);
        assert_eq!(percent_done(100, 100), 100);
        assert_eq!(percent_done(150, 100), 100, "ueber Total geklemmt");
        assert_eq!(
            percent_done(5, 0),
            0,
            "Total 0: kein Divisionsschutz noetig"
        );
        // Ruecklauf im Report: pct folgt dem aktuellen Stand (nie negativ).
        let mut j = job(1, JobState::Running);
        j.bytes_total = 100;
        j.started_ms = Some(0);
        j.bytes_done = 80;
        let r1 = build_report(&[j.clone()], None, 1_000);
        assert_eq!(r1.jobs[0].pct, 80);
        j.bytes_done = 30; // Source-Fallback: Regress.
        let r2 = build_report(&[j], None, 1_000);
        assert_eq!(
            r2.jobs[0].pct, 30,
            "Regress: geklemmter IST-Stand, nie negativ"
        );
    }

    /// Brief Step 1: Historie-Kappe — die letzten [`REBUILD_HISTORY_LIMIT`]
    /// done/failed-Jobs nach Abschlusszeit (neueste zuerst); running/queued
    /// gehoren nicht in die Historie. failed zaehlt mit (Abschluss =
    /// last_attempt_ms).
    #[test]
    fn historie_kappe_zwanzig() {
        let mut jobs = Vec::new();
        for id in 1..=25u64 {
            let mut j = job(id, JobState::Done);
            j.started_ms = Some(0);
            j.finished_ms = Some(1_000 * id); // Abschlusszeit waechst mit id.
            j.bytes_total = 1;
            j.bytes_done = 1;
            jobs.push(j);
        }
        for id in 26..=28u64 {
            jobs.push(job(id, JobState::Running));
        }
        let report = build_report(&jobs, None, 100_000);
        assert_eq!(REBUILD_HISTORY_LIMIT, 20);
        assert_eq!(report.history.len(), REBUILD_HISTORY_LIMIT);
        assert_eq!(report.jobs.len(), 3, "running bleiben aktiv");
        // Neueste zuerst: id 25..=6 (die 20 letzten von 25).
        assert_eq!(report.history.first().unwrap().job.id, 25);
        assert_eq!(report.history.last().unwrap().job.id, 6);
        let ids: Vec<u64> = report.history.iter().map(|h| h.job.id).collect();
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        sorted.reverse();
        assert_eq!(ids, sorted, "absteigend nach Abschlusszeit");

        // failed zaehlt in die Historie (Abschluss = last_attempt_ms).
        let mut f = job(29, JobState::Failed);
        f.started_ms = Some(50_000);
        f.last_attempt_ms = Some(51_000);
        let report2 = build_report(&[jobs.clone(), vec![f]].concat(), None, 100_000);
        assert_eq!(
            report2.history.first().unwrap().job.id,
            29,
            "neuester Abschluss zuerst"
        );
        assert_eq!(
            report2.history.first().unwrap().duration_s,
            1,
            "51_000 - 50_000 ms"
        );
    }
}
