//! Task 14 — rebuild detection + persisted job queue (coordinator on the
//! config leader; design D, design-plan3 §D).
//!
//! The coordinator scans the registers of all living objects on the
//! planner tick, loads their manifests, and checks the owners per fragment
//! entry: an owner that is NOT in the committed membership ("missing
//! owner") or that the dead check (Plan-1 dead-node cache) reports as dead
//! ("dead owner") triggers a rebuild job:
//!
//! ```text
//! Job = { chunk, missing_owner, sources (addresses of the remaining owners),
//!         target (ring suggestion, disjoint from sources + missing owner),
//!         state = queued, bytes_total }
//! ```
//!
//! The worker (Task 15) pulls the jobs from the queue; this task owns only
//! creation + persistence + re-admission.
//!
//! **Scan model (reuse, no second scan path):** the register scan over all
//! shard groups is the machinery from [`nodaric_meta::gc_chunks::scan_group_rows`]
//! (locally as confirmed leader, else the G1 leader route); the manifest is
//! loaded content-addressed via [`nodaric_meta::gc_chunks::fetch_manifest`]
//! (first data node with BLAKE3 correctness, strictly parsed).
//!
//! **Manifest unreachable = warn + object skipped (NO job):** the manifest
//! runs content-addressed (storage key = manifest_hash) and NOT via its
//! placement — on membership drift between write and read the placement can
//! diverge (ledger H4, Task 5) and a placement-based view would stay blind
//! against surviving carriers. Without a manifest there are no entries and
//! thus no sources — a job is not buildable. Truly stranded manifests (all
//! r owners dead) are a data-loss class outside the rebuild detection (no
//! replica left as a source) — ledger note in the report.
//!
//! **Membership is the authority:** members and addresses come from the
//! committed config map (`local_shard_map()`); the dead check is an
//! injected seam (runtime: Plan-1 SharedView, `PeerState::Dead`; tests:
//! explicit set). `Suspect` (a single ping failure) is too aggressive for a
//! rebuild — only the confirmed dead counts. A changed owner address
//! (rejoin) is thus automatically fresh: sources carry the CURRENT address
//! from the map.
//!
//! **Target rule (brief):** `target` = result of `place()` (ring order from
//! the start point of the chunk key) minus sources, missing owner, and
//! already assigned targets (existing queue jobs + this pass). If no node
//! is free (e.g. r=3 on three nodes, one dead), there is NO job — the
//! replication is only recoverable with more nodes (warn). The placement
//! key of the target is the content hash: content-identical fragments
//! target deterministically the same replacement node.
//!
//! **Persistence:** the queue sits as JSON under
//! `data_dir/rebuild-queue.json`; single writer = the coordinator task
//! (atomic write: tmp + fsync + rename + directory fsync). A restart loads
//! the file: queued AND running are re-admitted — the worker re-executes
//! running jobs idempotently (Task 15). Corrupted/unknown file version:
//! warn + empty — the jobs are re-derivable from the cluster state (the
//! file carries idempotence + state history, not the only truth).
//!
//! **Error policy: warn, never panic.** Detection is non-destructive — an
//! unreachable group only shifts its jobs by one tick (fail-open, unlike
//! the delete sweep, which ends fail-closed); the next tick retries. The
//! detection is idempotent: dedupe over (chunk, missing_owner) against the
//! existing queue (any state — failed retries are worker policy, Task 15).
//!
//! **Ledger notes:**
//! - Upload session rows (`!uploads/`) are NOT scanned: running parts
//!   belong to upload expiry + orphan GC (Task 12/7); completed parts are
//!   covered via register/manifest.
//! - Content-shared fragments of several objects with the same dead owner
//!   dedupe to one job (brief rule); the worker (Task 15) must update ALL
//!   manifests that reference the chunk while processing — noted in the
//!   report.
//! - `failed` jobs block re-enqueue (dedupe over any state); a retry policy
//!   (failed -> queued) would be worker policy.
//!
//! ---
//!
//! # Task 15 — Worker + owner switch (manifest V2)
//!
//! **Worker form (decision, documented in the report):** the worker is
//! coordinator-dispatched — it runs in the same task as the detection on
//! the config leader ([`run_rebuild_pass`], one tick = detection + worker
//! pass). Reasons: (1) the queue has a single writer (Task 14) — a worker
//! on the target node would need claim/dispatch routes + polling (new
//! machinery, second writer); (2) the re-admission closes the circle only
//! coordinator-side ("running jobs are re-executed idempotently by the
//! worker" — the restart loads the queue, the worker pass resumes running
//! jobs); (3) house pattern: all background coordinators run on the config
//! leader. The chunk lands via the data route of the target node
//! (`POST /v1/data/chunk/{hash}` — `ChunkStore::put` + fsync + ack): the
//! target node writes the chunk into its store, the coordinator initiates.
//! The confirmation thus turns direction: the worker confirms at the target
//! (`POST .../chunk/{hash}/complete`, read-back), instead of the target
//! reporting to the coordinator.
//!
//! **Flow per job** ([`run_rebuild_pass`]): retry pass (failed -> queued
//! after backoff) -> claim (queued -> running, at most [`REBUILD_MAX_PARALLEL`]
//! in-flight total; orphaned running jobs from the re-admission are
//! resumed) -> [`execute_job`]:
//!
//! 1. **Scan (fail-closed):** scan ALL registers of all shard groups
//!    (machinery [`scan_group_rows`]), load every manifest content-addressed
//!    (like Task 14) — affected is every manifest that lists the chunk with
//!    the missing owner as entry owner. The obligation from Task 14
//!    (content-shared chunks: update ALL referencing manifests) is thus
//!    fulfilled: the scan finds every manifest, whatever object it carries.
//!    Unreachable group/manifest -> Err: a partial success must never set
//!    `done`, because the dedupe (any state) blocks re-enqueue — a half
//!    migrated job would leave objects silently under-replicated.
//! 2. **Revalidate target:** `job.target` must still be committed + alive +
//!    disjoint from the healthy owners at execution time (membership can
//!    have changed between enqueue and execution); otherwise recompute via
//!    the ring order (Task-14 pattern).
//! 3. **Copy:** streamed GET from the first healthy source, capped at
//!    [`REBUILD_MAX_MIB_PER_S`] (pacing over the read stream), BLAKE3-
//!    verified; then POST to the target (fsync ack, [`replicate_to_owners`]
//!    with one owner) + target confirmation (`.../complete`, read-back).
//! 4. **Migration:** per affected manifest a successor (`version = old + 1`,
//!    `prev = Some(old hash)`, entry owner of the chunk via set replacement
//!    `missing -> target` — deterministic bytes, idempotent repetition),
//!    replicated on the healthy part of its placement (readers recompute
//!    the same placement; the fetch tolerates dead owners), then ONE
//!    register commit per row (`commit_register`, T9 pattern; follower ->
//!    one-time forward to the G1 register route of the leader). Before
//!    every commit a linearizable re-check (row gone or `manifest_hash`
//!    changed -> row skipped): no resurrection of deleted objects, no
//!    overwriting of fresher manifests, serialization of parallel
//!    migrations of the same row.
//! 5. **Result:** `done` (accounting: `bytes_done`, `finished_ms`) or
//!    `failed` (`last_error`, `last_attempt_ms` — retry policy).
//!
//! **Retry policy (worker, since `failed` blocks enqueue):**
//! [`REBUILD_MAX_ATTEMPTS`] attempts; after a failure the job is re-enqueued
//! at the earliest after exponential backoff
//! ([`REBUILD_RETRY_BACKOFF`] * 2^(attempts-1), saturating); exhaustion ->
//! stays `failed` + warn (operator view, Task-16 telemetry).
//!
//! **Scheduling/priority:** Writes > Reads > Rebuild means: the rebuild
//! scheduler never issues more than [`REBUILD_MAX_PARALLEL`] jobs
//! (enforced via the parallel bound — in-flight = claimed + resumed is
//! capped by [`plan_claims`]); the foreground pipelines (put/get) run via
//! own paths and are never slowed down by the rebuild.
//!
//! **Stale chunks on return (ledger class 4):** no special path. A
//! returning node holds copies of chunks it owned before — after the
//! migration no living manifest lists it as owner of the migrated chunk
//! anymore; its copy stays REFERENCED (the chunk is content-addressed and
//! listed in the successor manifest — the GC counts hashes, no ownership).
//! It is redundant but harmless (reads use the manifest owners) and is not
//! demanded by the Task-7 GC — an ownership-aware GC would be a later
//! task. What the GC covers on return: chunks of deleted/overwritten
//! objects (existing orphan model). Reasoning in the report.

//! ---
//!
//! # Task 5 (ec-hybrid): shard-level EC rebuild
//!
//! An EC manifest entry (`entry.ec`) stores the fragment as k+m shards,
//! each a chunk under its own BLAKE3 — the rebuild unit is the SHARD, not
//! the fragment: a dead/missing shard owner produces a job whose chunk is
//! the shard's own storage key, whose sources are the surviving shard
//! owners, target by the same place()-minus rule. The worker
//! (`execute_ec_job`) reconstructs the lost shard by decode (XOR of the
//! surviving shards — [`crate::ec::reconstruct_shard`]) instead of copying,
//! writes it to the target + confirms, and migrates the manifests through
//! the SAME V2 path (`build_v2_manifest` moves the shard owner missing ->
//! target in the descriptor + the owners list, E13 aligned).
//!
//! **The m=1 cliff:** on 3 nodes with one shard owner dead there is NO
//! disjoint target (the 2 live nodes are both sources) — the existing
//! "no job, warn" rule holds, and the degraded stripe is reported as
//! [`DegradedEcNoTarget`] in [`DetectOutcome::degraded_ec_no_target`] (the
//! alarm input for the status surface; design-ec-hybrid.md §Rebuild +
//! alarm). The stripe stays degraded until the dead node rejoins (its copy
//! is the recorded owner's) or a new node joins.
//!
//! The RF path is untouched: entries without `ec` keep the fragment-level
//! detection + copy; the EC branch is additive.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nodaric_config::{ConfigRole, PeerWire, ShardMap};
use nodaric_meta::gc_chunks::{data_node_addrs, fetch_manifest, scan_group_rows};
use nodaric_meta::object::{EcDescriptor, ShardRef};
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

/// Schema version of the queue file (migration protection for Task 15/16):
/// unknown version -> warn + empty (jobs are re-derivable). Task 15 needs
/// no bump: the new fields are additive with serde defaults (old files keep
/// loading).
const QUEUE_VERSION: u32 = 1;

// ---------------------------------------------------------------------------
// Task 15: worker constants (ledger ruling 2: consts + test seams). Task 18
// moved them into the TOML [data] section: order config > constant > test
// seam (the node runtime translates `[data]`, if a field is missing the
// constant here applies; tests fill the deps structures directly).
// ---------------------------------------------------------------------------

/// Maximum concurrent rebuild jobs (scheduling cap). Priority rule
/// Writes > Reads > Rebuild: the scheduler never issues more than this
/// number — enforced via the parallel bound (in-flight = claimed + resumed
/// is capped by [`plan_claims`]); the foreground pipelines run via own paths
/// and are never slowed down. `[data]` field: `rebuild_max_parallel`.
pub const REBUILD_MAX_PARALLEL: usize = 2;

/// Rebuild bandwidth budget in MiB/s: the copy stream is capped at this
/// rate (pacing over the GET stream). `0` = no pacing (test seam for fast
/// copies — the `[data]` validation rejects 0). `[data]` field:
/// `rebuild_max_mib_per_s`.
pub const REBUILD_MAX_MIB_PER_S: u64 = 200;

/// Maximum attempts per job. After that the job stays `failed` + warn
/// (operator view; Task-16 telemetry shows it). The retry policy sits with
/// the worker, because the dedupe (any state) blocks re-enqueue.
pub const REBUILD_MAX_ATTEMPTS: u32 = 3;

/// Base for the retry backoff (exponential: base * 2^(attempts-1),
/// saturating). A failed job is re-enqueued at the earliest after the
/// backoff has elapsed.
pub const REBUILD_RETRY_BACKOFF: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Job + lifecycle
// ---------------------------------------------------------------------------

/// Lifecycle of a rebuild job (brief Task 14/15): queued -> running (Task
/// 15 claims) -> done|failed. This task owns only enqueue + persistence +
/// re-admission; the worker sets the transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    /// Newly enqueued (detection or re-admission after restart).
    Queued,
    /// The worker (Task 15) has taken the job over.
    Running,
    /// Completed (manifest V2 committed — Task 15).
    Done,
    /// Failed (retry policy = Task 15).
    Failed,
}

/// A rebuild job (brief contract). Wire form in the queue file: `chunk` and
/// `object_key` as lowercase hex (human-readable + stable);
/// `missing_owner`/`target` as 32-digit hex (serde of `NodeId`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildJob {
    /// Unique job id (assigned by the queue; monotonic across restarts).
    pub id: u64,
    /// Storage key of the fragment (BLAKE3 of the content).
    #[serde(with = "chunk_hex")]
    pub chunk: [u8; 32],
    /// SM row key of the object (`bucket\0key`) — traceability for
    /// telemetry/UI (Task 16).
    #[serde(with = "key_hex")]
    pub object_key: Vec<u8>,
    /// Owner that is missing: not committed or dead.
    pub missing_owner: NodeId,
    /// RPC addresses of the remaining (healthy) owners — sources for the
    /// worker (Task 15), in manifest order.
    pub sources: Vec<String>,
    /// Ring suggestion for the replacement replica node (disjoint from
    /// sources + missing owner + already assigned targets).
    pub target: NodeId,
    /// Lifecycle state.
    pub state: JobState,
    /// Fragment size in bytes (ETA basis for Task 15/16).
    pub bytes_total: u64,
    // --- Task 15: worker accounting (additive with serde defaults: old
    // queue files (version 1, without these fields) keep loading — the
    // version only protects against BREAKING changes, additive fields with
    // default are backward compatible).
    /// Attempts so far (claim counter; retry policy — incremented on every
    /// new claim, resumed running jobs do not count again).
    #[serde(default)]
    pub attempts: u32,
    /// Error message of the last failure (operator view + Task 16).
    #[serde(default)]
    pub last_error: Option<String>,
    /// Timestamp of the last failure (ms since epoch) — backoff basis.
    #[serde(default)]
    pub last_attempt_ms: Option<u64>,
    /// Bytes the worker has copied so far (progress — updated live,
    /// persisted at least once per second; Task 16).
    #[serde(default)]
    pub bytes_done: u64,
    /// Start time of the current run (ETA basis, Task 16).
    #[serde(default)]
    pub started_ms: Option<u64>,
    /// Completion time (done jobs; rate calculation, Task 16).
    #[serde(default)]
    pub finished_ms: Option<u64>,
    /// Sources the worker observed at runtime (Task 16, ledger M1): healthy
    /// source addresses at job start (from the affected manifests, current
    /// membership) — fresher than the detection time. Additive (serde
    /// default): old queue files load without the field; `None` = the job
    /// has not run yet (telemetry falls back to `sources`).
    #[serde(default)]
    pub observed_sources: Option<Vec<String>>,
}

/// Wire codec `chunk`: 32 bytes <-> 64-digit hex (decoding with the house
/// nibble discipline — no sign forms like `+1`).
mod chunk_hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(hash: &[u8; 32], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&crate::hash_hex(hash))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u8; 32], D::Error> {
        let s = String::deserialize(d)?;
        crate::hash_from_hex(&s).ok_or_else(|| Error::custom("chunk: expected 64 hex characters"))
    }
}

/// Wire codec `object_key`: bytes <-> hex (same discipline).
mod key_hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&hex_of(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        decode(&s).ok_or_else(|| Error::custom("object_key: invalid hex"))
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
// Persisted queue
// ---------------------------------------------------------------------------

/// Queue file schema (versioned for Task 15/16).
#[derive(Serialize, Deserialize)]
struct QueueFile {
    version: u32,
    next_id: u64,
    jobs: Vec<RebuildJob>,
}

/// Persisted job queue (JSON under `data_dir/rebuild-queue.json`).
///
/// Single writer = the coordinator task: [`detect_and_enqueue`] enqueues,
/// Task 15 changes state via [`RebuildQueue::set_state`] (persisted
/// atomically right away). A restart loads the file (re-admission: queued
/// AND running survive); leadership change: the new leader re-derives the
/// jobs from ITS data_dir (the detection is re-derivable, the dedupe keeps
/// double enqueues away).
pub struct RebuildQueue {
    path: PathBuf,
    jobs: Vec<RebuildJob>,
    next_id: u64,
    /// Save-when-dirty (ledger T14-M1): a save has failed or there are
    /// unsaved mutations — the next pass persists once more, even if the
    /// dedupe delivers no new jobs (otherwise a failed save would stay
    /// unnoticed until the restart, although the warn "next tick retries"
    /// promises). Runtime flag, not persisted.
    dirty: std::cell::Cell<bool>,
    /// Latest degraded EC stripes without a rebuild target (m=1 cliff,
    /// Task 6 alarm). RUNTIME ONLY — not part of [`QueueFile`]: the list
    /// is re-derived by every detection pass ([`detect_and_enqueue_full`]
    /// parks it here), so a restart shows it again after the first tick.
    /// Rendezvous for the HTTP handler: it reads the queue under the same
    /// lock as the jobs — no second scan.
    degraded_ec_no_target: Vec<DegradedEcNoTarget>,
}

impl RebuildQueue {
    /// Loads the queue file. If missing, the queue starts empty (first
    /// boot); a corrupted file or unknown version is no crash: warn +
    /// empty — the jobs are re-derived from the cluster state on the next
    /// tick.
    pub fn load(path: impl AsRef<Path>) -> Self {
        let path = path.as_ref().to_path_buf();
        let empty = || Self {
            path: path.clone(),
            jobs: Vec::new(),
            next_id: 1,
            dirty: std::cell::Cell::new(false),
            degraded_ec_no_target: Vec::new(),
        };
        let Ok(bytes) = std::fs::read(&path) else {
            return empty();
        };
        let Ok(file) = serde_json::from_slice::<QueueFile>(&bytes) else {
            tracing::warn!(
                "rebuild-queue: {} unreadable — starting empty (jobs are re-derivable)",
                path.display()
            );
            return empty();
        };
        if file.version != QUEUE_VERSION {
            tracing::warn!(
                "rebuild-queue: unknown version {} — starting empty",
                file.version
            );
            return empty();
        }
        // next_id: the persisted value or raised above all job ids (protects
        // against hand edits); never 0.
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
            degraded_ec_no_target: Vec::new(),
        }
    }

    /// Snapshot of all jobs (seam for Task 15/16): cloned, so the
    /// coordinator task can keep working undisturbed during the scan.
    pub fn jobs(&self) -> Vec<RebuildJob> {
        self.jobs.clone()
    }

    /// Snapshot of the latest degraded EC stripes without a rebuild target
    /// (m=1 cliff, Task 6 alarm). Written by [`detect_and_enqueue_full`]
    /// (same pass, same writer); read by the HTTP handler under the same
    /// lock as [`jobs`](Self::jobs) — no second scan.
    pub fn degraded_ec_no_target(&self) -> Vec<DegradedEcNoTarget> {
        self.degraded_ec_no_target.clone()
    }

    /// One job by id (seam for Task 15).
    pub fn get(&self, id: u64) -> Option<RebuildJob> {
        self.jobs.iter().find(|j| j.id == id).cloned()
    }

    /// Next job id to assign.
    pub fn next_id(&self) -> u64 {
        self.next_id
    }

    /// Dedupe check (brief rule): does a job for (chunk, missing_owner)
    /// already exist? ANY state blocks (queued/running/done/failed) — a
    /// failed retry is worker policy (Task 15).
    pub fn has_job(&self, chunk: &[u8; 32], missing_owner: NodeId) -> bool {
        self.jobs
            .iter()
            .any(|j| j.chunk == *chunk && j.missing_owner == missing_owner)
    }

    /// Enqueues a job. The id is assigned by the queue (monotonicity across
    /// restarts); an `id` set by the caller is overwritten.
    pub fn push(&mut self, mut job: RebuildJob) {
        job.id = self.next_id;
        self.next_id += 1;
        self.jobs.push(job);
        self.dirty.set(true);
    }

    /// Lifecycle transition (seam for Task 15): change state + persist
    /// atomically right away. NO transition guard — the semantics (queued ->
    /// running -> done|failed, failed retries) belong to the worker (Task
    /// 15); this seam is the persistence. Return: `false` = unknown id.
    pub fn set_state(&mut self, id: u64, state: JobState) -> io::Result<bool> {
        let Some(job) = self.jobs.iter_mut().find(|j| j.id == id) else {
            return Ok(false);
        };
        job.state = state;
        self.dirty.set(true);
        self.save()?;
        Ok(true)
    }

    /// Mutate a job (worker seam, Task 15): state + accounting fields in
    /// one grab. NO automatic persisting — the caller secures (batch
    /// persistence: one save per phase, not per field). Return: `None` =
    /// unknown id.
    pub fn job_mut(&mut self, id: u64) -> Option<&mut RebuildJob> {
        self.dirty.set(true);
        self.jobs.iter_mut().find(|j| j.id == id)
    }

    /// Atomic write (tmp + fsync + rename + directory fsync — house pattern
    /// `ChunkStore`/identity): the queue file is never half corrupted, not
    /// even on SIGKILL mid-save. A successful save clears the dirty flag
    /// (save-when-dirty, ledger T14-M1); on error it stays set — the next
    /// pass persists again.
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

    /// True when unsaved mutations exist or the last save failed
    /// (save-when-dirty, ledger T14-M1): the detection pass persists again
    /// in that case, even without new jobs.
    pub fn is_dirty(&self) -> bool {
        self.dirty.get()
    }

    /// Targets of existing jobs for a chunk — occupancy for target
    /// assignment (two missing owners of the same chunk should not get the
    /// same target).
    fn targets_for_chunk(&self, chunk: &[u8; 32]) -> Vec<NodeId> {
        self.jobs
            .iter()
            .filter(|j| j.chunk == *chunk)
            .map(|j| j.target)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Detection pass
// ---------------------------------------------------------------------------

/// Dependencies of a detection pass (pattern `SweepDeps`, Task 7).
pub struct RebuildDeps<'a> {
    /// Committed config role: map (members + shards) — the authority for
    /// membership and addresses.
    pub role: &'a ConfigRole,
    /// MetaService: register scan via the group handles + raft_client.
    pub meta: &'a MetaService,
    /// [cluster] id for the ring tokens (`keyspace_token`).
    pub cluster_id: &'a str,
    /// Dead-check seam (Plan-1 dead-node cache): `true` = member dead
    /// (hex key like in the committed map). Runtime: SharedView state
    /// (`PeerState::Dead`); unit tests: explicit set. `Sync`: the
    /// coordinator task is a tokio spawn future (Send across await).
    pub dead: &'a (dyn Fn(&str) -> bool + Sync + 'a),
    /// The persisted queue (single writer = the coordinator task).
    pub queue: &'a mut RebuildQueue,
}

/// One detection pass on the config leader: scan the registers over all
/// shard groups, load manifests content-addressed, enqueue missing/dead
/// owners as jobs (dedupe via the persisted queue), and secure the queue
/// atomically. Return: [`DetectOutcome`] — the number of NEWLY enqueued
/// jobs + the degraded EC stripes without a rebuild target (the m=1 cliff,
/// Task 6 alarm input).
///
/// Error policy: warn, never panic — an unreachable group only shifts its
/// jobs by one tick; an unreachable manifest skips the object (module
/// doc).
pub async fn detect_and_enqueue_full(deps: &mut RebuildDeps<'_>) -> DetectOutcome {
    let map = deps.role.local_shard_map().await;
    let ring = ring_from_map(&map, deps.cluster_id);
    let data_addrs = data_node_addrs(&map);

    let mut registers: Vec<(Vec<u8>, ObjectRegister)> = Vec::new();
    let mut manifests: HashMap<[u8; 32], Manifest> = HashMap::new();
    for shard in map.shards.values() {
        // Register scan: reuse of the gc_chunks machinery (Task 7).
        // Fail-open: detection is non-destructive — an unreachable group
        // only shifts its jobs by one tick (warn).
        let rows = match scan_group_rows(deps.meta, shard).await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(
                    "rebuild: register scan group {:?}: {e} — group skipped (next tick)",
                    shard.id
                );
                continue;
            }
        };
        for (key, value) in rows {
            if key.starts_with(UPLOADS_PREFIX) {
                // Session rows: running parts — upload expiry + orphan GC
                // (Task 12/7), not the object rebuild (module doc).
                continue;
            }
            let Ok(register) = parse_register(&value) else {
                // Foreign row forms (MetaRecord of the public API etc.)
                // reference no manifests.
                continue;
            };
            // Load manifest content-addressed (deduplicated per
            // manifest_hash — identical contents share the manifest).
            let mh = register.manifest_hash;
            if let std::collections::hash_map::Entry::Vacant(slot) = manifests.entry(mh) {
                match fetch_manifest(deps.meta.raft_client(), &data_addrs, slot.key()).await {
                    Ok(m) => {
                        slot.insert(m);
                    }
                    Err(e) => {
                        // Without manifest no entries, thus no sources —
                        // a job is not buildable (module doc: warn + object
                        // skipped).
                        tracing::warn!("rebuild: {e} — object skipped (manifest unreachable)");
                    }
                }
            }
            registers.push((key, register));
        }
    }

    let (drafts, no_target, degraded) = plan_rebuild_jobs(
        &registers,
        &manifests,
        &map.members,
        &ring,
        deps.dead,
        deps.queue,
    );
    // Task 6 (alarm): park the CURRENT degraded list in the queue's alarm
    // slot — the HTTP handler reads it under the same lock as the jobs
    // (no second scan). Runtime only: re-derived by this pass, every tick.
    deps.queue.degraded_ec_no_target = degraded.clone();
    if no_target > 0 {
        tracing::warn!(
            "rebuild: {no_target} entries without a disjoint target — replication is only recoverable with more nodes (data weight)"
        );
    }
    if !degraded.is_empty() {
        // Task 5 (ec-hybrid): the m=1 cliff — a degraded EC stripe with no
        // rebuild target. The typed list rides in DetectOutcome (Task 6
        // alarm); the warn is the operator-visible log form.
        let detail: Vec<String> = degraded
            .iter()
            .map(|d| {
                format!(
                    "object {} shard {} owner {}",
                    hex_encode(&d.object_key),
                    crate::hash_hex(&d.shard),
                    d.missing_owner
                )
            })
            .collect();
        tracing::warn!(
            "rebuild: {} EC stripe shard(s) degraded with no rebuild target (m=1 cliff — a second node failure would lose data): {}",
            degraded.len(),
            detail.join("; ")
        );
    }
    let mut enqueued = 0usize;
    for draft in drafts {
        deps.queue.push(RebuildJob {
            id: 0, // The queue assigns the id.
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
    // Save-when-dirty (ledger T14-M1): persist even without new jobs —
    // a failed save of the last pass is retried here, even if the dedupe
    // meanwhile reports enqueued = 0.
    if enqueued > 0 || deps.queue.is_dirty() {
        if let Err(e) = deps.queue.save() {
            tracing::warn!(
                "rebuild-queue: save failed: {e} — jobs stay in memory (next tick retries)"
            );
        }
    }
    DetectOutcome {
        enqueued,
        degraded_ec_no_target: degraded,
    }
}

/// One detection pass on the config leader — the enqueue count (the full
/// outcome, incl. the degraded-EC-no-target list for the Task 6 alarm, is
/// [`detect_and_enqueue_full`]).
pub async fn detect_and_enqueue(deps: &mut RebuildDeps<'_>) -> usize {
    detect_and_enqueue_full(deps).await.enqueued
}

/// RingInfo from the committed map (canonical runtime source, Task-5 doc:
/// `local_shard_map()`; cluster_id from the [cluster] config).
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
                tracing::warn!("rebuild: member {} unparseable: {e} — ignored", w.node_id);
                None
            }
        })
        .collect();
    RingInfo {
        cluster_id: cluster_id.to_string(),
        members,
    }
}

/// A job derived from the scan, not yet enqueued.
struct JobDraft {
    object_key: Vec<u8>,
    chunk: [u8; 32],
    missing_owner: NodeId,
    sources: Vec<String>,
    target: NodeId,
    bytes_total: u64,
}

/// One EC stripe shard whose owner is dead/missing and for which NO
/// disjoint rebuild target exists — the m=1 cliff (design-ec-hybrid.md
/// §Rebuild + alarm): the stripe is degraded (reads survive on the
/// surviving shards) and stays degraded until the dead node rejoins or a
/// new node joins. Alarm input for Task 6 (the status surface renders it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DegradedEcNoTarget {
    /// SM row key of the object (`bucket\0key`).
    #[serde(with = "key_hex")]
    pub object_key: Vec<u8>,
    /// Storage key of the lost shard (BLAKE3 of the shard bytes).
    #[serde(with = "chunk_hex")]
    pub shard: [u8; 32],
    /// The dead/missing shard owner (32-digit hex).
    pub missing_owner: NodeId,
}

/// Result of a detection pass ([`detect_and_enqueue_full`]).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DetectOutcome {
    /// Jobs newly enqueued.
    pub enqueued: usize,
    /// EC stripes degraded with no rebuild target (the m=1 cliff — the
    /// Task 6 alarm reads this; deduped per (shard, missing owner)).
    pub degraded_ec_no_target: Vec<DegradedEcNoTarget>,
}

/// An owner is missing if it is NOT in the committed membership ("missing
/// owner") or the dead check reports it as dead ("dead owner"). The hex key
/// is the map key form.
fn owner_missing(
    owner: &NodeId,
    committed: &BTreeMap<String, PeerWire>,
    dead: &dyn Fn(&str) -> bool,
) -> bool {
    let hex = owner.to_string();
    !committed.contains_key(&hex) || dead(&hex)
}

/// Ring order of all placement candidates from the start point of the
/// chunk key: `place()` with maximal possible r (descending until the first
/// valid order comes — place rejects r > ring size; the order is
/// length-consistent: place(k, ring, r) is a prefix of the larger orders).
fn ring_order(chunk: &[u8; 32], ring: &RingInfo) -> Vec<NodeId> {
    let candidates = ring.candidates();
    for r in (1..=candidates.len()).rev() {
        if let Ok(order) = placement::place(chunk, &candidates, r) {
            return order.into_iter().map(|id| NodeId(id.0)).collect();
        }
    }
    Vec::new()
}

/// Pure decision (unit-test foundation, pattern `plan_deletions`): from
/// registers + loaded manifests + committed membership + ring + dead check +
/// existing queue -> which jobs this pass may enqueue, how many entries
/// have no disjoint target, and the degraded EC stripes without a target
/// (the m=1 cliff — Task 6 alarm input).
///
/// Two entry forms (Task 5, ec-hybrid): a replicated entry (`ec` = None)
/// detects dead/missing FRAGMENT owners (the RF path, Task 14); an EC entry
/// detects dead/missing SHARD owners — the shard is the unit: the job's
/// chunk is the shard's own storage key, its sources are the surviving
/// shard owners.
fn plan_rebuild_jobs(
    registers: &[(Vec<u8>, ObjectRegister)],
    manifests: &HashMap<[u8; 32], Manifest>,
    committed: &BTreeMap<String, PeerWire>,
    ring: &RingInfo,
    dead: &dyn Fn(&str) -> bool,
    queue: &RebuildQueue,
) -> (Vec<JobDraft>, usize, Vec<DegradedEcNoTarget>) {
    let mut drafts = Vec::new();
    let mut no_target = 0usize;
    // Task 5: the m=1 cliff entries (degraded EC stripe, no target),
    // deduped per (shard, missing owner) — registers sharing one manifest
    // must not report the same stripe twice.
    let mut degraded = Vec::new();
    let mut degraded_seen: HashSet<([u8; 32], NodeId)> = HashSet::new();
    // Targets already assigned per chunk in this pass (several missing
    // owners of the same chunk should not get the same target).
    let mut assigned: HashMap<[u8; 32], Vec<NodeId>> = HashMap::new();
    // Dedupe WITHIN the pass: identical entries (repeated 16-MiB
    // fragments — normal for restic/art-like data) or registers sharing one
    // and the same manifest must not yield two jobs with the same
    // (chunk, missing_owner).
    let mut drafted: HashSet<([u8; 32], NodeId)> = HashSet::new();
    for (object_key, register) in registers {
        // An unreachable manifest is missing from the map — the object was
        // skipped io-side (warn); here there are no entries.
        let Some(manifest) = manifests.get(&register.manifest_hash) else {
            continue;
        };
        for entry in &manifest.entries {
            match &entry.ec {
                None => {
                    // Replicated fragment — the RF path (Task 14).
                    let missing: Vec<NodeId> = entry
                        .owners
                        .iter()
                        .filter(|o| owner_missing(o, committed, dead))
                        .copied()
                        .collect();
                    if missing.is_empty() {
                        continue;
                    }
                    // Sources = the remaining owners (committed + not dead) with
                    // their CURRENT address from the committed map.
                    let sources: Vec<String> = entry
                        .owners
                        .iter()
                        .filter(|o| !owner_missing(o, committed, dead))
                        .filter_map(|o| ring.addr_of(*o).map(str::to_string))
                        .collect();
                    for &mo in &missing {
                        if queue.has_job(&entry.hash, mo)
                            || drafted.contains(&(entry.hash, mo))
                        {
                            continue; // Dedupe (brief rule): queue or this pass.
                        }
                        // Blocked: all missing owners (no target on a dead/removed
                        // node) + sources + targets of existing jobs + assignments
                        // in this pass.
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
                Some(ec) => {
                    // Task 5 (ec-hybrid): shard-level detection — a dead/
                    // missing SHARD owner (not the fragment) produces the
                    // job; the job's chunk is the shard's own storage key.
                    let lost: Vec<&ShardRef> = ec
                        .shards
                        .iter()
                        .filter(|s| owner_missing(&s.owner, committed, dead))
                        .collect();
                    if lost.is_empty() {
                        continue;
                    }
                    // Sources = the SURVIVING shard owners with their CURRENT
                    // address from the committed map (shard order).
                    let sources: Vec<String> = ec
                        .shards
                        .iter()
                        .filter(|s| !owner_missing(&s.owner, committed, dead))
                        .filter_map(|s| ring.addr_of(s.owner).map(str::to_string))
                        .collect();
                    // The job moves the (k+m-1) surviving shard fetches:
                    // bytes_total = the fetched bytes (telemetry basis —
                    // the RF fragment size is the copy volume there).
                    let shard_len = (entry.len as usize).div_ceil(ec.k.max(1) as usize);
                    let bytes_total = (shard_len * ec.shards.len().saturating_sub(1)) as u64;
                    for shard in &lost {
                        if queue.has_job(&shard.hash, shard.owner)
                            || drafted.contains(&(shard.hash, shard.owner))
                        {
                            continue; // Dedupe (brief rule): queue or this pass.
                        }
                        // Blocked: every shard owner (the missing ones take
                        // no target, the survivors hold shards) + targets of
                        // existing jobs + assignments in this pass.
                        let mut blocked: HashSet<NodeId> =
                            ec.shards.iter().map(|s| s.owner).collect();
                        blocked.extend(queue.targets_for_chunk(&shard.hash));
                        if let Some(ts) = assigned.get(&shard.hash) {
                            blocked.extend(ts.iter().copied());
                        }
                        let target = ring_order(&shard.hash, ring)
                            .into_iter()
                            .find(|id| !blocked.contains(id));
                        match target {
                            Some(t) => {
                                drafted.insert((shard.hash, shard.owner));
                                assigned.entry(shard.hash).or_default().push(t);
                                drafts.push(JobDraft {
                                    object_key: object_key.clone(),
                                    chunk: shard.hash,
                                    missing_owner: shard.owner,
                                    sources: sources.clone(),
                                    target: t,
                                    bytes_total,
                                });
                            }
                            None => {
                                no_target += 1;
                                // The m=1 cliff (Task 5): a degraded EC
                                // stripe with no rebuild target — reported
                                // for the Task 6 alarm (deduped per shard).
                                if degraded_seen.insert((shard.hash, shard.owner)) {
                                    degraded.push(DegradedEcNoTarget {
                                        object_key: object_key.clone(),
                                        shard: shard.hash,
                                        missing_owner: shard.owner,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    (drafts, no_target, degraded)
}

// ---------------------------------------------------------------------------
// Task 15: worker + owner switch (manifest V2)
// ---------------------------------------------------------------------------

/// Deadline per copy request (GET stream incl. body — reqwest covers the
/// runtime of the complete response): a hanging source must not hold up the
/// pass (next source, then retry policy).
const REBUILD_COPY_TIMEOUT: Duration = Duration::from_secs(60);

/// Dependencies of a worker pass (pattern `RebuildDeps`, Task 14).
/// `queue` is shared (`Arc<Mutex<..>>`): the worker updates `bytes_done`
/// during the copy (live telemetry, Task 16) and persists at least once per
/// second — the single-writer invariant of Task 14 stays (all writes run
/// through the lock; only the coordinator task orchestrates the passes).
pub struct RebuildWorkerDeps<'a> {
    /// Committed config role: map (members + shards) — authority for
    /// membership + addresses (like Task 14).
    pub role: &'a ConfigRole,
    /// MetaService: register scan, register commits, raft_client (G1).
    pub meta: &'a MetaService,
    /// [cluster] id for the ring tokens.
    pub cluster_id: &'a str,
    /// Dead-check seam (like Task 14): only `PeerState::Dead` counts.
    pub dead: &'a (dyn Fn(&str) -> bool + Sync + 'a),
    /// The persisted queue (shared with the detection phase of the same
    /// task).
    pub queue: Arc<Mutex<RebuildQueue>>,
    /// Scheduling cap (seam: [`REBUILD_MAX_PARALLEL`]).
    pub max_parallel: usize,
    /// Bandwidth budget in MiB/s (seam: [`REBUILD_MAX_MIB_PER_S`];
    /// 0 = no pacing).
    pub cap_mib_per_s: u64,
    /// Maximum attempts (seam: [`REBUILD_MAX_ATTEMPTS`]).
    pub max_attempts: u32,
    /// Backoff base (seam: [`REBUILD_RETRY_BACKOFF`]).
    pub retry_backoff: Duration,
}

/// Result of a worker pass (telemetry basis, Task 16).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RebuildPassReport {
    /// failed -> queued (retry after elapsed backoff).
    pub requeued: usize,
    /// queued -> running (new claims).
    pub claimed: usize,
    /// orphaned running jobs resumed (re-admission after crash).
    pub resumed: usize,
    /// done (copy + migration committed).
    pub done: usize,
    /// failed (error recorded; retry policy or exhaustion).
    pub failed: usize,
}

/// Now as ms since the epoch (a clock before the epoch saturates to
/// u64::MAX — like `gc_chunks::epoch_now_ms`).
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

/// Lowercase hex of any length (wire form of the G1 register route:
/// key_hex/value_hex).
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Counterpart to [`hex_encode`] (house nibble discipline, like `key_hex`).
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

/// Backoff for an attempt counter (exponential, saturating): attempts=1 ->
/// base, 2 -> 2*base, and so on.
fn retry_backoff_for(attempts: u32, base: Duration) -> Duration {
    let exp = attempts.saturating_sub(1).min(20);
    base.saturating_mul(2u32.pow(exp))
}

/// Re-enqueue decision (pure — unit-test foundation): a failed job is
/// retryable when the attempt counter is below the maximum and the backoff
/// (exponential from the base) has elapsed since the last failure.
/// Exhausted jobs stay `failed` (warn — operator view, Task 16).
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

/// Claim decision (pure): queued jobs in id order up to max_parallel;
/// orphaned running jobs (re-admission after crash — Task 14: "running jobs
/// are re-executed idempotently by the worker") are resumed. At the start of
/// a pass there are no in-flight jobs (single coordinator task, sequential
/// passes) — all running jobs are orphaned. Total in-flight (claims +
/// resumes) <= max_parallel: the scheduling cap (priority rule Writes >
/// Reads > Rebuild).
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

/// Successor manifest of an owner migration: every entry of the chunk that
/// lists `missing` as owner replaces `missing` with `target` (set
/// semantics, in place — deterministic bytes: a repetition yields the same
/// manifest). `version` = predecessor + 1, `prev` = hash of the
/// predecessor bytes (V1 -> V2; a second migration on the same manifest ->
/// V3, chain via prev). `None` = no entry needs migration (already migrated
/// or `missing` never listed — idempotent repetition).
///
/// Two entry forms (Task 5, ec-hybrid): a replicated entry replaces the
/// owner in the owners list; an EC entry replaces the owner of the shard
/// whose storage key is `chunk` — the descriptor AND the owners list stay
/// aligned (owners[i] is the owner of shard i, E13), the shard hash and
/// the other shards stay untouched.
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
        if let Some(ec) = &e.ec {
            // EC entry (Task 5): the shard with this hash migrates owner
            // missing -> target (descriptor + owners aligned).
            if let Some(pos) = ec
                .shards
                .iter()
                .position(|s| s.hash == *chunk && s.owner == missing)
            {
                let mut ec2 = ec.clone();
                ec2.shards[pos].owner = target;
                let mut owners = e.owners.clone();
                if pos < owners.len() {
                    owners[pos] = target;
                }
                entries.push(ManifestEntry {
                    offset: e.offset,
                    len: e.len,
                    hash: e.hash,
                    owners,
                    ec: Some(ec2),
                });
                touched = true;
            } else {
                entries.push(e.clone());
            }
        } else if e.hash == *chunk && e.owners.contains(&missing) {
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
                ec: None,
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

/// Booked rate per job: bytes per elapsed time in MiB/s (Task-16
/// telemetry). elapsed=0 -> 0 (division guard).
pub fn rate_mib_per_s(bytes: u64, elapsed_ms: u64) -> u64 {
    if elapsed_ms == 0 {
        return 0;
    }
    let rate = (bytes as u128) * 1000 / ((elapsed_ms as u128) * 1024 * 1024);
    rate.min(u64::MAX as u128) as u64
}

/// ETA in seconds: remaining bytes / rate (Task 16). rate=0 -> 0
/// (unknown).
pub fn eta_seconds(remaining_bytes: u64, rate_mib_per_s: u64) -> u64 {
    if rate_mib_per_s == 0 {
        return 0;
    }
    let secs = (remaining_bytes as u128) / ((rate_mib_per_s as u128) * 1024 * 1024);
    secs.min(u64::MAX as u128) as u64
}

// ---------------------------------------------------------------------------
// Task 16: telemetry (GET /api/v1/rebuild)
// ---------------------------------------------------------------------------

/// History cap: the report delivers the last N done/failed jobs (brief).
pub const REBUILD_HISTORY_LIMIT: usize = 20;

/// Progress percent (Task 16, ledger M4): bytes_done/bytes_total, clamped
/// to [0, 100]. bytes_done can run backwards on source fallback (it
/// converges — not "rescued" here); the percent follow the ACTUAL state,
/// but are never negative and never > 100. bytes_total=0 -> 0.
pub fn percent_done(bytes_done: u64, bytes_total: u64) -> u64 {
    if bytes_total == 0 {
        return 0;
    }
    ((bytes_done as u128 * 100) / (bytes_total as u128)).min(100) as u64
}

/// Completion time of a finished job (done: finished_ms; failed:
/// last_attempt_ms; 0 = not booked).
fn completion_ms(job: &RebuildJob) -> u64 {
    match job.state {
        JobState::Done => job.finished_ms.unwrap_or(0),
        JobState::Failed => job.last_attempt_ms.unwrap_or(0),
        _ => 0,
    }
}

/// Elapsed time for the rate booking per state (Task 16): running = now -
/// start; done/failed = completion - start (not "now" — the rate of
/// finished jobs is their end rate); queued = None (not started).
fn elapsed_ms(job: &RebuildJob, now_ms: u64) -> Option<u64> {
    let started = job.started_ms?;
    let end = match job.state {
        JobState::Running => now_ms,
        JobState::Done | JobState::Failed => completion_ms(job),
        JobState::Queued => return None,
    };
    Some(end.saturating_sub(started))
}

/// A job in telemetry form (Task 16 — field contract for Task-17 types.ts).
#[derive(Debug, Clone, Serialize)]
pub struct JobReport {
    pub id: u64,
    /// Source addresses: worker-observed at runtime (`sources_observed =
    /// true`, ledger M1), else detection time (queued, not running yet).
    pub from: Vec<String>,
    /// Target node (32-digit hex).
    pub to: String,
    /// Fragment hash (64-digit hex).
    pub chunk_hex: String,
    /// SM row key of the object (`bucket\0key`) as hex.
    pub object: String,
    pub bytes_total: u64,
    pub bytes_done: u64,
    /// Booked rate in MiB/s: running = bytes_done/elapsed; done/failed =
    /// end rate; queued = 0 (not started).
    pub mb_per_s: u64,
    /// Progress in percent, clamped to [0, 100] (ledger M4).
    pub pct: u64,
    /// ETA in seconds (remaining bytes/rate; 0 = unknown or finished).
    pub eta_s: u64,
    pub state: JobState,
    pub attempts: u32,
    /// true = `from` comes from the worker-side runtime observation.
    pub sources_observed: bool,
}

/// A history entry (Task 16): job form (flattened) + end state + duration
/// (brief) + completion time.
#[derive(Debug, Clone, Serialize)]
pub struct HistoryEntry {
    #[serde(flatten)]
    pub job: JobReport,
    /// Duration in seconds (done: finished-started; failed: last_attempt-
    /// started; 0 = not bookable).
    pub duration_s: u64,
    /// Completion time in ms since epoch (done: finished_ms; failed:
    /// last_attempt_ms).
    pub finished_ms: u64,
}

/// Telemetry report (Task 16): `coordinator` = address of the config
/// leader (None without [raft]); `jobs` = active jobs (queued/running);
/// `history` = the last [`REBUILD_HISTORY_LIMIT`] done/failed jobs (newest
/// first); `degraded_ec_no_target` = EC stripes degraded with no rebuild
/// target (m=1 cliff — the Task 6 alarm; empty when none).
#[derive(Debug, Clone, Serialize)]
pub struct RebuildReport {
    pub coordinator: Option<String>,
    pub jobs: Vec<JobReport>,
    pub history: Vec<HistoryEntry>,
    /// EC stripes whose shard owner is dead/missing and for which NO
    /// disjoint rebuild target exists (Task 5 signal, Task 6 alarm): the
    /// stripe stays degraded until the dead node rejoins or a new node
    /// joins — one more node failure would lose data.
    pub degraded_ec_no_target: Vec<DegradedEcNoTarget>,
}

/// Builds the telemetry report (Task 16, pure — unit-test foundation):
/// active jobs (queued/running) into `jobs`, the last
/// [`REBUILD_HISTORY_LIMIT`] done/failed jobs (newest first) into
/// `history`, and the degraded-EC-no-target list (Task 6 alarm — from the
/// queue's alarm slot, [`RebuildQueue::degraded_ec_no_target`]) into
/// `degraded_ec_no_target`. A failed job in retry backoff therefore appears
/// twice — once in the history (as failed) and, once the retry fires, again
/// in `jobs` (as queued): the honest view, errors and success both visible.
pub fn build_report(
    jobs: &[RebuildJob],
    coordinator: Option<String>,
    now_ms: u64,
    degraded_ec_no_target: Vec<DegradedEcNoTarget>,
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
        degraded_ec_no_target,
    }
}

/// A job in telemetry form: rate/ETA/pct from the accounting
/// ([`rate_mib_per_s`]/[`eta_seconds`]/[`percent_done`]); `from` =
/// runtime observation or detection-time fallback (ledger M1).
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

/// A manifest affected by the migration + the register rows that show it
/// (deduplicated per manifest_hash — several registers can share the same
/// manifest).
struct AffectedManifest {
    old_hash: [u8; 32],
    manifest: Manifest,
    registers: Vec<(Vec<u8>, ObjectRegister)>,
}

/// Scans ALL registers of all shard groups (machinery `scan_group_rows`,
/// like Task 14/7) and finds every manifest that lists the chunk with
/// `missing` as owner — obligation Task 14: ALL referencing manifests
/// (whatever object they carry), not just the job's. Fail-closed: an
/// unreachable group or an unreachable manifest -> Err — a partial success
/// must never set `done`, because the dedupe (any state) blocks
/// re-enqueue; a half migrated job would leave objects silently
/// under-replicated.
async fn scan_affected_manifests(
    meta: &MetaService,
    map: &ShardMap,
    data_addrs: &[String],
    chunk: &[u8; 32],
    missing: NodeId,
) -> Result<Vec<AffectedManifest>, String> {
    // Collect all register rows + their manifests (manifest loaded once per
    // hash — identical contents share the manifest), then group.
    let mut triples: Vec<(Vec<u8>, ObjectRegister, Manifest)> = Vec::new();
    let mut manifests: HashMap<[u8; 32], Manifest> = HashMap::new();
    for shard in map.shards.values() {
        let rows = scan_group_rows(meta, shard)
            .await
            .map_err(|e| format!("register scan group {:?}: {e}", shard.id))?;
        for (key, value) in rows {
            if key.starts_with(UPLOADS_PREFIX) {
                continue; // Session rows: no object manifest (Task 12/7).
            }
            let Ok(register) = parse_register(&value) else {
                continue; // Foreign row forms reference no manifests.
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
                        Err(e) => return Err(format!("{e} — migration fail-closed")),
                    }
                }
            };
            triples.push((key, register, manifest));
        }
    }
    Ok(group_affected(&triples, chunk, missing))
}

/// Pure (unit-test foundation): groups the affected (row key, register,
/// manifest) triples per `manifest_hash`. A triple is affected if its
/// manifest has an entry that lists the chunk under the missing owner —
/// replicated: `hash == chunk` with `missing` in the owners (Task 14
/// obligation: ALL manifests that reference the chunk, whatever object they
/// carry); EC (Task 5): the entry's `ec.shards` lists the shard's storage
/// key under `missing` (the shard is the unit, not the fragment). Several
/// registers may share ONE manifest (one AffectedManifest with several
/// rows); different manifests yield separate entries.
fn group_affected(
    triples: &[(Vec<u8>, ObjectRegister, Manifest)],
    chunk: &[u8; 32],
    missing: NodeId,
) -> Vec<AffectedManifest> {
    let mut by_hash: HashMap<[u8; 32], AffectedManifest> = HashMap::new();
    for (key, register, manifest) in triples {
        let hits = manifest.entries.iter().any(|e| {
            (e.hash == *chunk && e.owners.contains(&missing))
                || e.ec.as_ref().is_some_and(|ec| {
                    ec.shards
                        .iter()
                        .any(|s| s.hash == *chunk && s.owner == missing)
                })
        });
        if !hits {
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

/// Healthy owners of the chunk from the affected manifests (current
/// addresses from the committed map; deduplicated, manifest order).
/// Returns (owner ids, addresses) — the ids form the blocked target set
/// (revalidation), the addresses are the copy sources.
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
    // Healthy owners in manifest order (deterministic source order for
    // fetch_chunk_paced — the HashSet only serves the blocking check).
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

/// Revalidates the target at execution time (brief: membership can have
/// changed between enqueue and execution): committed + alive + address in
/// the ring + disjoint from missing owner, healthy owners, and other queue
/// targets. Otherwise recompute via the ring order (Task-14 pattern). No
/// free target -> Err (retry; a next tick may have a free node).
fn revalidate_target(
    deps: &RebuildWorkerDeps<'_>,
    job: &RebuildJob,
    ring: &RingInfo,
    map: &ShardMap,
    healthy: &HashSet<NodeId>,
    queue_targets: &[NodeId],
) -> Result<NodeId, String> {
    // `queue_targets` are the targets OF THE OTHER jobs for the chunk (the
    // own target is filtered out — it is the candidate, not the blocking).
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
    // Recompute: the own (invalid) target is also excluded — it should not
    // be chosen again.
    ring_order(&job.chunk, ring)
        .into_iter()
        .find(|id| !blocked(*id) && *id != job.target)
        .ok_or_else(|| {
            format!(
                "chunk {}: no disjoint target (membership changed?)",
                crate::hash_hex(&job.chunk)
            )
        })
}

/// Copy from the first healthy source: GET streamed, capped at the
/// bandwidth budget (`cap_mib_per_s`; 0 = no pacing), BLAKE3-verified
/// against the chunk hash, progress callback per read slice (`bytes_done`,
/// Task 16). Memory bound: fragments are <= 16 MiB (FRAGMENT_SIZE); a
/// larger stream is corruption/protocol drift.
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
                            "{addr}: chunk larger than the fragment size — discarded"
                        ));
                        break;
                    }
                    hasher.update(&chunk);
                    progress(buf.len() as u64).await;
                    if cap_bps > 0 {
                        // Pacing: at least bytes/rate elapsed since start.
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
                    errors.push(format!("{addr}: BLAKE3 mismatch on chunk {hex}"));
                    break;
                }
            }
        }
        if ok {
            return Ok(buf);
        }
    }
    Err(format!(
        "chunk {hex} unreachable on every source: {}",
        errors.join("; ")
    ))
}

/// Target confirmation (brief): the worker confirms at the target node that
/// it holds the chunk (read-back via the G1 route
/// `POST /v1/data/chunk/{hash}/complete`). The ownership migration never
/// points readers at a node without the chunk.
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
        .map_err(|e| format!("{addr}: unreadable answer: {e}"))?;
    if body["size"].as_u64() != Some(size) {
        return Err(format!("{addr}: size echo deviates"));
    }
    Ok(())
}

/// One-time forward of a register row to the G1 register route of the
/// leader (`POST /v1/object/register`) — house pattern Task 11/13 (one
/// attempt, no retry loop; the retry policy owns the repetition).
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

/// Linearizable re-check of a register row at the leader: `Ok(None)` = row
/// gone; `Ok(Some(hash))` = current `manifest_hash`; `Err` = re-check
/// failed. G1 route (`GET /v1/object/register?key_hex=`) via raft_client
/// (carries the G1 header).
async fn current_register_hash(
    deps: &RebuildWorkerDeps<'_>,
    key: &[u8],
) -> Result<Option<[u8; 32]>, String> {
    let addr = deps
        .meta
        .group_leader_addr(key)
        .await
        .ok_or_else(|| "re-check: no leader for the register group".to_string())?;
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
        .map_err(|e| format!("re-check {addr}: unreadable answer: {e}"))?;
    if !body["found"].as_bool().unwrap_or(false) {
        return Ok(None);
    }
    let vh = body["value_hex"]
        .as_str()
        .ok_or_else(|| "re-check: value_hex missing".to_string())?;
    let bytes = hex_decode(vh).ok_or_else(|| "re-check: value_hex invalid".to_string())?;
    let reg = parse_register(&bytes).map_err(|e| format!("re-check: register unreadable: {e}"))?;
    Ok(Some(reg.manifest_hash))
}

/// Commit of a migrated register row: linearizable re-check at the leader
/// (row gone -> skip: no resurrection of deleted objects; `manifest_hash`
/// changed -> skip: fresher manifest or parallel migration — the V2
/// successor is outdated for this row; that serializes parallel migrations
/// of the same row), then `commit_register_quorum` (WITHOUT all-applied ack
/// — a dead replica must not fail a committed commit); follower ->
/// one-time forward to the G1 register route of the leader. A 503 of the
/// forward can be a false negative (client_write committed in the quorum,
/// but the route's all-applied ack ran against the dead replica): on error
/// the row is re-checked — if it points at the successor, the commit went
/// through. Remaining TOCTOU (re-check -> commit, ~ms): a delete/rewrite in
/// this window is corrected by the next pass (re-check) or the operator.
async fn commit_migrated_register(
    deps: &RebuildWorkerDeps<'_>,
    key: &[u8],
    register: &ObjectRegister,
    old_hash: &[u8; 32],
    new_hash: &[u8; 32],
) -> Result<(), String> {
    // Re-check at the leader (fail-closed: no commit without leader answer).
    match current_register_hash(deps, key).await {
        Ok(None) => return Ok(()), // Row deleted — do not resurrect.
        Ok(Some(h)) if h != *old_hash => return Ok(()), // Row overwritten/migrated.
        Ok(Some(_)) => {}          // Row still points at the old manifest — commit successor.
        Err(e) => return Err(e),
    }
    // Commit (local, without all-applied ack; follower -> forward to the leader).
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
            .ok_or_else(|| "follower: no leader available".to_string())?;
            match forward_register_put(deps.meta.raft_client(), &faddr, key, &value).await {
                Ok(()) => Ok(()),
                Err(fe) => {
                    // Catch false negative: re-check the row — if it points
                    // at the successor, the forward committed.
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

/// Migrates ONE affected manifest: build successor (V2+, set replacement
/// missing -> target), replicate on the healthy part of its placement
/// (readers recompute the same placement — the fetch tolerates dead owners;
/// if the placement chooses only dead owners, the manifest is temporarily
/// unfindable -> Err), then per referencing register row re-check + commit.
async fn migrate_manifest(
    deps: &RebuildWorkerDeps<'_>,
    ring: &RingInfo,
    aff: &AffectedManifest,
    chunk: &[u8; 32],
    missing: NodeId,
    target: NodeId,
) -> Result<(), String> {
    let Some(v2) = build_v2_manifest(&aff.manifest, &aff.old_hash, chunk, missing, target) else {
        return Ok(()); // No longer affected (migrated in parallel) — no-op.
    };
    let content = manifest_bytes(&v2);
    let new_hash = *blake3::hash(&content).as_bytes();
    // r from the owner count of the migrated entry: the placement at write
    // used the same factor for fragment and manifest (Task 5). EC jobs:
    // `chunk` is the SHARD's own storage key — the entry hash (the fragment
    // BLAKE3) never matches it, so match the entry whose `ec.shards` lists
    // the shard under the missing owner (C1: otherwise the lookup falls
    // through to r=1 and the successor manifest lands on ONE node).
    let r = aff
        .manifest
        .entries
        .iter()
        .find(|e| {
            e.hash == *chunk
                || e.ec.as_ref().is_some_and(|ec| {
                    ec.shards
                        .iter()
                        .any(|s| s.hash == *chunk && s.owner == missing)
                })
        })
        .map(|e| e.owners.len().max(1))
        .unwrap_or(1);
    let mkey = manifest_chunk_key(&new_hash);
    let order = placement::place(&mkey, &ring.candidates(), r)
        .map_err(|e| format!("manifest placement: {e}"))?;
    let mut mowners: Vec<NodeId> = order
        .into_iter()
        .map(|o| NodeId(o.0))
        .filter(|o| !(deps.dead)(&o.to_string()))
        .collect();
    if mowners.is_empty() {
        // The placement picked only dead owners — deterministic (same
        // hash + membership), so a retry picks the same dead nodes and
        // can never recover. Reachable when the dead set covers the whole
        // placement (e.g. several nodes down at once). The manifest must
        // land on a node a reader can fetch it from (content-addressed
        // over all data nodes): fall back to healthy committed candidates
        // before giving up. The `Err` below then only fires when there is
        // genuinely no healthy carrier left.
        mowners = ring_order(&new_hash, &ring)
            .into_iter()
            .filter(|o| !(deps.dead)(&o.to_string()))
            .take(r.max(1))
            .collect();
    }
    if mowners.is_empty() {
        return Err(format!(
            "manifest chunk {}: no healthy placement owner",
            crate::hash_hex(&new_hash)
        ));
    }
    if mowners.len() < r {
        tracing::warn!(
            "rebuild: manifest chunk {} replicated only {}-fold (placement picks dead owners) — under-replicated, but readable",
            crate::hash_hex(&new_hash),
            mowners.len()
        );
    }
    replicate_to_owners(deps.meta.raft_client(), ring, &new_hash, &content, &mowners)
        .await
        .map_err(|e| format!("manifest replication: {e}"))?;
    for (key, register) in &aff.registers {
        commit_migrated_register(deps, key, register, &aff.old_hash, &new_hash).await?;
    }
    Ok(())
}

/// The EC descriptor + lost-shard position of a job (Task 5): the first
/// affected entry whose `ec.shards` lists the job's chunk under the missing
/// owner. `None` = a replicated (RF) job — the copy path.
fn find_ec_shard<'a>(
    affected: &'a [AffectedManifest],
    chunk: &[u8; 32],
    missing: NodeId,
) -> Option<(&'a EcDescriptor, usize)> {
    for aff in affected {
        for e in &aff.manifest.entries {
            let Some(ec) = e.ec.as_ref() else {
                continue;
            };
            if let Some(i) = ec
                .shards
                .iter()
                .position(|s| s.hash == *chunk && s.owner == missing)
            {
                return Some((ec, i));
            }
        }
    }
    None
}

/// One EC shard job (Task 5, ec-hybrid): revalidate the target (the
/// surviving shard owners block it, like the RF healthy sources), fetch
/// EVERY surviving shard from its recorded owner (BLAKE3-verified, paced),
/// rebuild the lost shard as the XOR of the survivors
/// ([`crate::ec::reconstruct_shard`]) instead of copying, write it to the
/// target + confirm, then migrate the manifests — the SAME V2 path
/// (`build_v2_manifest` moves the shard owner missing -> target). A
/// surviving shard that cannot be fetched fails the job (m=1: every
/// survivor is needed — retry policy / next tick).
async fn execute_ec_job<F, Fut>(
    deps: &RebuildWorkerDeps<'_>,
    job: &RebuildJob,
    ring: &RingInfo,
    map: &ShardMap,
    affected: &[AffectedManifest],
    ec: &EcDescriptor,
    lost_index: usize,
    progress: F,
) -> Result<(), String>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    // (1) Revalidate the target: healthy = the SURVIVING shard owners
    // (committed + alive) — the RF `healthy_sources` equivalent.
    let healthy: HashSet<NodeId> = ec
        .shards
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != lost_index)
        .map(|(_, s)| s.owner)
        .filter(|o| map.members.contains_key(&o.to_string()) && !(deps.dead)(&o.to_string()))
        .collect();
    let queue_targets: Vec<NodeId> = {
        let q = deps.queue.lock().await;
        q.targets_for_chunk(&job.chunk)
            .into_iter()
            .filter(|t| *t != job.target)
            .collect()
    };
    let target = revalidate_target(deps, job, ring, map, &healthy, &queue_targets)?;
    // (2) Book the runtime sources (surviving shard owners, current
    // addresses) — telemetry `from` (ledger M1, like the RF path).
    let sources: Vec<String> = ec
        .shards
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != lost_index)
        .filter_map(|(_, s)| ring.addr_of(s.owner).map(str::to_string))
        .collect();
    {
        let mut q = deps.queue.lock().await;
        if let Some(j) = q.job_mut(job.id) {
            j.observed_sources = Some(sources.clone());
        }
    }
    // (3) Fetch every surviving shard from its recorded owner (one source
    // each — the shard's owner; BLAKE3-verified by the fetch), progress
    // cumulative over the fetches.
    let mut arr: Vec<Option<Vec<u8>>> = vec![None; ec.shards.len()];
    let mut total = 0u64;
    let mut prog = progress;
    for (i, s) in ec.shards.iter().enumerate() {
        if i == lost_index {
            continue; // The lost shard: reconstructed, never fetched.
        }
        let addr = ring
            .addr_of(s.owner)
            .ok_or_else(|| {
                format!(
                    "shard {} owner {}: no address in the ring",
                    crate::hash_hex(&s.hash),
                    s.owner
                )
            })?
            .to_string();
        let base = total;
        let prog = &mut prog;
        let bytes = fetch_chunk_paced(
            deps.meta.raft_client(),
            std::slice::from_ref(&addr),
            &s.hash,
            deps.cap_mib_per_s,
            move |n: u64| {
                let t = base + n;
                (*prog)(t)
            },
        )
        .await
        .map_err(|e| format!("surviving shard {}: {e}", crate::hash_hex(&s.hash)))?;
        total += bytes.len() as u64;
        arr[i] = Some(bytes);
    }
    // (4) Reconstruct the lost shard = XOR of the survivors (frag_len is
    // unused by the codec — the shard length follows from the survivors).
    let shard = crate::ec::reconstruct_shard(&arr, ec.k.max(1) as usize, lost_index, 0)
        .map_err(|e| {
            format!(
                "EC reconstruct (k={} m={}, shard {}): {e:?}",
                ec.k,
                ec.m,
                crate::hash_hex(&job.chunk)
            )
        })?;
    // (5) Write to the target (fsync ack) + confirm (read-back).
    let target_addr = ring
        .addr_of(target)
        .ok_or_else(|| format!("node {target}: no address in the ring"))?
        .to_string();
    replicate_to_owners(deps.meta.raft_client(), ring, &job.chunk, &shard, &[target])
        .await
        .map_err(|e| format!("target write {target_addr}: {e}"))?;
    confirm_complete(
        deps.meta.raft_client(),
        &target_addr,
        &job.chunk,
        shard.len() as u64,
    )
    .await?;
    // (6) Migration: the same V2 path — the shard owner moves missing ->
    // target in every affected manifest (descriptor + owners aligned).
    for aff in affected {
        migrate_manifest(deps, ring, aff, &job.chunk, job.missing_owner, target).await?;
    }
    Ok(())
}

/// A claimed job (brief flow): scan -> revalidate target -> copy (paced GET
/// + POST + target confirmation) -> migration. `Ok` = done; `Err` = failed
/// (retry policy). Idempotent: a repetition after crash converges (chunk
/// put idempotent, migration set semantics + re-check before every
/// commit).
///
/// An EC shard job (Task 5) takes the reconstruct branch instead of the
/// copy.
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
    // (1) Scan: ALL manifests that list the chunk with the missing owner
    // (obligation Task 14 — fail-closed).
    let affected =
        scan_affected_manifests(deps.meta, map, &data_addrs, &job.chunk, job.missing_owner).await?;
    if affected.is_empty() {
        // Already migrated (re-admission) or object deleted — no-op.
        return Ok(());
    }
    // Task 5 (ec-hybrid): an EC shard job — the chunk is a shard of an
    // affected entry: reconstruct by decode instead of copy.
    if let Some((ec, lost_index)) = find_ec_shard(&affected, &job.chunk, job.missing_owner) {
        return execute_ec_job(deps, job, ring, map, &affected, ec, lost_index, progress).await;
    }
    // (2) Healthy owners + revalidate target (membership could have
    // changed) + queue targets for the recomputation.
    let (healthy, sources) = healthy_sources(deps, ring, map, &affected, &job.chunk);
    if sources.is_empty() {
        return Err(format!(
            "chunk {}: no healthy source (stranded? restore from backup — ledger note Task 14)",
            crate::hash_hex(&job.chunk)
        ));
    }
    // Task 16 (ledger M1): book the sources observed at runtime into the
    // queue — the telemetry (`from`) shows the worker-side state instead of
    // the detection time. No save here: the next progress save (at least
    // once per second) or the result save secures the field.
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
    // (3) Copy: paced GET from the first healthy source -> POST to the
    // target (fsync ack) -> target confirmation (read-back).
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
            "chunk {}: length {} != bytes_total {}",
            crate::hash_hex(&job.chunk),
            bytes.len(),
            job.bytes_total
        ));
    }
    let target_addr = ring
        .addr_of(target)
        .ok_or_else(|| format!("node {target}: no address in the ring"))?
        .to_string();
    replicate_to_owners(deps.meta.raft_client(), ring, &job.chunk, &bytes, &[target])
        .await
        .map_err(|e| format!("target write {target_addr}: {e}"))?;
    confirm_complete(
        deps.meta.raft_client(),
        &target_addr,
        &job.chunk,
        bytes.len() as u64,
    )
    .await?;
    // (4) Migration: per affected manifest (V2 + register commits).
    for aff in &affected {
        migrate_manifest(deps, ring, aff, &job.chunk, job.missing_owner, target).await?;
    }
    Ok(())
}

/// One worker pass on the config leader (pattern [`detect_and_enqueue`]):
/// retry pass -> claim/resume -> execution (parallel up to max_parallel —
/// scheduling cap) -> result. Errors are warn, never panic; every job is
/// idempotent (repetition converges).
pub async fn run_rebuild_pass(deps: &RebuildWorkerDeps<'_>) -> RebuildPassReport {
    let map = deps.role.local_shard_map().await;
    let ring = ring_from_map(&map, deps.cluster_id);
    let mut report = RebuildPassReport::default();

    // (A) Retry policy: failed jobs with elapsed backoff -> queued.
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
            tracing::warn!("rebuild-queue: save failed: {e} — next tick retries");
        }
    }

    // (B) Claim/resume: queued -> running (attempts + started_ms),
    //     orphaned running jobs are resumed (re-admission).
    //     Total in-flight <= max_parallel (scheduling cap).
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
            // resumed: state stays running, attempts unchanged (the same
            // attempt continues).
        }
        if let Err(e) = q.save() {
            tracing::warn!("rebuild-queue: save failed: {e} — next tick retries");
        }
    }
    report.claimed = claims.len();
    report.resumed = resumes.len();
    if claims.is_empty() && resumes.is_empty() {
        return report;
    }

    // (C) Execution: parallel up to max_parallel (join_all over the
    //     claimed batch — in-flight = claimed + resumed <= max_parallel).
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
                            tracing::debug!("rebuild-queue: progress save: {e}");
                        }
                    }
                }
            };
            let result = execute_job(deps, &job, ring, map, progress).await;
            (job_id, result)
        }
    }))
    .await;

    // (D) Result: done/failed + accounting (finished_ms / last_error).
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
                    tracing::warn!("rebuild: job {id} failed: {e}");
                    job.state = JobState::Failed;
                    job.last_error = Some(e);
                    job.last_attempt_ms = Some(now_ms());
                }
            }
        }
        if let Err(e) = q.save() {
            tracing::warn!("rebuild-queue: save failed: {e} — next tick retries");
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

    /// A register + manifest with one fragment (1024 bytes, hash
    /// [0xAA;32]) over `owners`.
    fn entry_with(owners: Vec<NodeId>) -> (ObjectRegister, Manifest) {
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 1024,
                hash: [0xAA; 32],
                owners,
                ec: None,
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

    /// Brief step 1: a dead owner -> job with disjoint target; sources =
    /// the remaining owners (current addresses). Queue level: enqueued
    /// jobs block the same (chunk, missing_owner) — second pass = 0 drafts
    /// (idempotence).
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

        let (drafts, no_target, _) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert_eq!(no_target, 0);
        assert_eq!(drafts.len(), 1, "one missing owner -> one job");
        let d = &drafts[0];
        assert_eq!(d.chunk, [0xAA; 32], "chunk = fragment hash");
        assert_eq!(d.missing_owner, node(1));
        assert_eq!(
            d.sources,
            vec!["127.0.0.1:9002".to_string(), "127.0.0.1:9003".into()],
            "sources = remaining owners in manifest order"
        );
        assert_eq!(
            d.target,
            node(4),
            "target = fourth node (disjoint from sources + dead owner)"
        );
        assert_eq!(d.bytes_total, 1024);
        assert_eq!(d.object_key, nodaric_meta::object_key("b", "p"));

        // Idempotence: the enqueued job blocks the same (chunk,
        // missing_owner) — second pass delivers no drafts.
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
        let (drafts2, _, _) = plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &q2);
        assert!(drafts2.is_empty(), "dedupe: job already exists");
    }

    /// Two missing owners (dead + not committed) with only one free node:
    /// one job, the second without target (no_target) — no target may fall
    /// on a missing owner.
    #[test]
    fn two_missing_owners_one_target() {
        let (register, manifest) = entry_with(vec![node(1), node(2), node(3)]);
        let mh = register.manifest_hash;
        let registers = [(nodaric_meta::object_key("b", "p"), register)];
        let manifests = HashMap::from([(mh, manifest)]);
        let committed = committed(&[1, 3, 4]); // n2 removed (not committed)
        let ring = ring_of(&[1, 3, 4]);
        let dead = |hex: &str| hex == node(1).to_string();
        let queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");

        let (drafts, no_target, _) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert_eq!(drafts.len(), 1, "one job for the first missing owner");
        assert_eq!(drafts[0].missing_owner, node(1));
        assert_eq!(drafts[0].sources, vec!["127.0.0.1:9003".to_string()]);
        assert_eq!(drafts[0].target, node(4));
        assert_eq!(no_target, 1, "second missing owner without a free target");
    }

    /// Brief step 1: a healthy cluster (all owners committed + alive)
    /// -> no jobs.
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

        let (drafts, no_target, _) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert!(drafts.is_empty(), "healthy owners -> no job");
        assert_eq!(no_target, 0);
    }

    /// Dedupe WITHIN the pass: two equal entries (repeated fragments —
    /// normal for restic-like data) and two registers sharing one and the
    /// same manifest must not yield two jobs with the same (chunk,
    /// missing_owner).
    #[test]
    fn dedupe_within_one_pass() {
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 1024,
                    hash: [0xAA; 32],
                    owners: vec![node(1), node(2), node(3)],
                    ec: None,
                },
                ManifestEntry {
                    offset: 1024,
                    len: 1024,
                    hash: [0xAA; 32],
                    owners: vec![node(1), node(2), node(3)],
                    ec: None,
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
        // Two registers sharing the same manifest (identical content,
        // identical owner set).
        let registers = [
            (nodaric_meta::object_key("b", "p"), register.clone()),
            (nodaric_meta::object_key("b", "q"), register),
        ];
        let manifests = HashMap::from([(mh, m)]);
        let committed = committed(&[1, 2, 3, 4]);
        let ring = ring_of(&[1, 2, 3, 4]);
        let dead = |hex: &str| hex == node(1).to_string();
        let queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");

        let (drafts, no_target, _) =
            plan_rebuild_jobs(&registers, &manifests, &committed, &ring, &dead, &queue);
        assert_eq!(
            drafts.len(),
            1,
            "two equal entries + two registers -> one job"
        );
        assert_eq!(no_target, 0);
        assert_eq!(drafts[0].chunk, [0xAA; 32]);
        assert_eq!(drafts[0].missing_owner, node(1));
        assert_eq!(drafts[0].target, node(4));
    }

    /// Brief step 1: queued AND running survive the restart (re-admission);
    /// ids run on monotonically; corrupted file -> empty instead of panic
    /// (jobs are re-derivable).
    #[test]
    fn queue_persisted_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rebuild-queue.json");
        let mut q = RebuildQueue::load(&path);
        assert!(q.jobs().is_empty(), "missing file = empty queue");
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
        assert!(q.set_state(1, JobState::Done).unwrap(), "transition known");
        assert!(!q.set_state(99, JobState::Done).unwrap(), "unknown id");
        q.save().unwrap();

        // Restart: both jobs back, queued AND running re-admitted.
        let mut q2 = RebuildQueue::load(&path);
        let jobs = q2.jobs();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].state, JobState::Done);
        assert_eq!(jobs[1].state, JobState::Running, "running is re-admitted");
        assert_eq!(jobs[1].chunk, [2; 32]);
        assert_eq!(jobs[1].object_key, b"b\0q".to_vec(), "hex roundtrip");
        assert_eq!(jobs[1].missing_owner, node(2));
        assert!(q2.has_job(&[2; 32], node(2)), "dedupe feature survives");
        // Ids run on monotonically (no conflict with old ids).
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
        let last = jobs3.last().expect("third job");
        assert!(last.id > 2, "next_id survives the restart: {}", last.id);
        q2.save().unwrap();

        // Corrupted file: empty instead of panic (warn path).
        std::fs::write(&path, b"{kept broken").unwrap();
        let q3 = RebuildQueue::load(&path);
        assert!(q3.jobs().is_empty(), "corrupted file = empty queue");
    }

    /// Ledger T14-M1 (save-when-dirty): a failed save leaves the dirty flag
    /// standing — the next pass persists again, even without new jobs
    /// (dedupe). Only a successful save clears the flag.
    #[test]
    fn dirty_flag_tracks_failed_saves() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rebuild-queue.json");
        // Save blocker: the tmp path is a directory -> open fails.
        let blocker = path.with_extension("json.tmp");
        std::fs::create_dir(&blocker).unwrap();

        let mut q = RebuildQueue::load(&path);
        assert!(!q.is_dirty(), "freshly loaded queue is clean");
        q.push(job(1, JobState::Queued));
        assert!(q.is_dirty(), "push makes the queue dirty");
        assert!(q.save().is_err(), "save behind the blocker fails");
        assert!(q.is_dirty(), "failed save stays dirty");

        // Blocker gone: the next attempt (like in the detection pass when
        // dirty) succeeds and clears the flag.
        std::fs::remove_dir(&blocker).unwrap();
        q.save().unwrap();
        assert!(!q.is_dirty(), "successful save clears it");
        // Mutations also mark dirty (until the next save).
        let _ = q.job_mut(1);
        assert!(q.is_dirty(), "job_mut marks dirty");
    }

    // --- Task 15: worker policy (pure) --------------------------------------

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

    /// Brief step 3: the scheduling cap — a pass never issues more than
    /// max_parallel jobs; orphaned running jobs (re-admission) are resumed;
    /// total in-flight (claims + resumes) <= cap.
    #[test]
    fn plan_claims_cap_and_resume() {
        let jobs = vec![
            job(1, JobState::Queued),
            job(2, JobState::Queued),
            job(3, JobState::Queued),
            job(4, JobState::Running), // orphaned (crash) — will be resumed.
            job(5, JobState::Done),
            job(6, JobState::Failed),
        ];
        // Cap 2: 1 resume + 1 claim (in-flight <= 2), the third queued
        // stays.
        let (claims, resumes) = plan_claims(&jobs, 2);
        assert_eq!(resumes, vec![4], "orphaned running job is resumed");
        assert_eq!(claims, vec![1], "queued up to the cap (1+1 <= 2)");
        // Cap 0: nothing.
        let (claims, resumes) = plan_claims(&jobs, 0);
        assert!(claims.is_empty() && resumes.is_empty());
        // Without running: only queued up to the cap.
        let jobs2 = vec![
            job(1, JobState::Queued),
            job(2, JobState::Queued),
            job(3, JobState::Queued),
        ];
        let (claims, resumes) = plan_claims(&jobs2, 2);
        assert_eq!(claims, vec![1, 2], "id order up to the cap");
        assert!(resumes.is_empty());
        // Done/failed are never claimed.
        let jobs3 = vec![job(1, JobState::Done), job(2, JobState::Failed)];
        let (claims, resumes) = plan_claims(&jobs3, 5);
        assert!(claims.is_empty() && resumes.is_empty());
    }

    /// Retry policy: failed -> queued only after elapsed (exponential)
    /// backoff and only up to max_attempts; exhaustion stays failed.
    #[test]
    fn plan_retries_backoff_and_exhaustion() {
        let base = Duration::from_secs(10);
        let mut f = job(1, JobState::Failed);
        f.attempts = 1;
        f.last_attempt_ms = Some(1_000);
        // Backoff (10 s) not elapsed yet (1_000 + 9_999 < 11_000).
        assert!(plan_retries(&[f.clone()], 10_999, 3, base).is_empty());
        // Elapsed (exactly 10 s): retryable.
        assert_eq!(plan_retries(&[f.clone()], 11_000, 3, base), vec![1]);
        // Attempts = maximum: exhaustion — stays failed.
        let mut g = job(2, JobState::Failed);
        g.attempts = 3;
        g.last_attempt_ms = Some(0);
        assert!(plan_retries(&[g], u64::MAX, 3, base).is_empty());
        // Attempts 2: backoff doubled (20 s).
        let mut h = job(3, JobState::Failed);
        h.attempts = 2;
        h.last_attempt_ms = Some(0);
        assert!(plan_retries(&[h.clone()], 19_999, 3, base).is_empty());
        assert_eq!(plan_retries(&[h], 20_000, 3, base), vec![3]);
        // Seam 0: immediately retryable (e2e test seam).
        assert_eq!(plan_retries(&[f], u64::MAX, 3, Duration::ZERO), vec![1]);
    }

    /// Backoff growth (exponential, saturating — no overflow panic).
    #[test]
    fn retry_backoff_growth() {
        let base = Duration::from_secs(10);
        assert_eq!(retry_backoff_for(1, base), base);
        assert_eq!(retry_backoff_for(2, base), Duration::from_secs(20));
        assert_eq!(retry_backoff_for(3, base), Duration::from_secs(40));
        // Larger counter: saturates (no panic).
        let _ = retry_backoff_for(u32::MAX, base);
    }

    /// Manifest successor: set replacement missing -> target (in place),
    /// version/prev chain, determinism (repetition = same bytes),
    /// not affected = None (idempotent repetition).
    #[test]
    fn build_v2_manifest_replacement_chain_determinism() {
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 1024,
                    hash: [0xAA; 32],
                    owners: vec![node(1), node(2), node(3)],
                    ec: None,
                },
                ManifestEntry {
                    offset: 1024,
                    len: 2048,
                    hash: [0xAA; 32], // same chunk — both entries move.
                    owners: vec![node(1), node(2)],
                    ec: None,
                },
                ManifestEntry {
                    offset: 3072,
                    len: 10,
                    hash: [0xBB; 32], // other chunk — untouched.
                    owners: vec![node(1), node(9)],
                    ec: None,
                },
            ],
        };
        let old_hash = *blake3::hash(&manifest_bytes(&m)).as_bytes();
        let v2 = build_v2_manifest(&m, &old_hash, &[0xAA; 32], node(1), node(4))
            .expect("affected: node(1) listed the chunk");
        assert_eq!(v2.version, 2, "version = predecessor + 1");
        assert_eq!(
            v2.prev,
            Some(old_hash),
            "prev = hash of the predecessor bytes"
        );
        assert_eq!(
            v2.entries[0].owners,
            vec![node(4), node(2), node(3)],
            "replaced in place"
        );
        assert_eq!(
            v2.entries[1].owners,
            vec![node(4), node(2)],
            "second entry of the same chunk"
        );
        assert_eq!(
            v2.entries[2].owners,
            vec![node(1), node(9)],
            "foreign chunk untouched"
        );
        // Determinism: same input -> same bytes (idempotent repetition).
        let v2b = build_v2_manifest(&m, &old_hash, &[0xAA; 32], node(1), node(4)).unwrap();
        assert_eq!(manifest_bytes(&v2), manifest_bytes(&v2b));
        // Idempotence of the set semantics: target was already an owner ->
        // no duplicate entry (set semantics).
        let m2 = Manifest {
            version: 2,
            prev: Some(old_hash),
            entries: vec![ManifestEntry {
                offset: 0,
                len: 1024,
                hash: [0xAA; 32],
                owners: vec![node(4), node(2), node(3)],
                ec: None,
            }],
        };
        assert!(
            build_v2_manifest(&m2, &old_hash, &[0xAA; 32], node(1), node(4)).is_none(),
            "missing no longer owner -> None (already migrated)"
        );
        // Chain: second migration on the V2 -> version 3, prev = V2 hash.
        let v2_hash = *blake3::hash(&manifest_bytes(&v2)).as_bytes();
        let v3 = build_v2_manifest(&v2, &v2_hash, &[0xAA; 32], node(2), node(5)).unwrap();
        assert_eq!(v3.version, 3);
        assert_eq!(v3.prev, Some(v2_hash));
    }

    /// Accounting helpers for Task 16: rate (bytes/time in MiB/s) + ETA —
    /// incl. division guard.
    #[test]
    fn rate_and_eta_calculation() {
        // 10 MiB in 5 s = 2 MiB/s.
        assert_eq!(rate_mib_per_s(10 * 1024 * 1024, 5_000), 2);
        // elapsed=0 -> 0 (division guard); rate=0 -> ETA 0 (unknown).
        assert_eq!(rate_mib_per_s(100, 0), 0);
        assert_eq!(eta_seconds(100, 0), 0);
        // 20 MiB remaining at 2 MiB/s = 10 s.
        assert_eq!(eta_seconds(20 * 1024 * 1024, 2), 10);
        // Saturation instead of overflow.
        let _ = rate_mib_per_s(u64::MAX, 1);
        let _ = eta_seconds(u64::MAX, 1);
    }

    /// Hex codec of the G1 register route (roundtrip + rejection).
    #[test]
    fn hex_codec_roundtrip() {
        let bytes = vec![0x00, 0xAB, 0xFF, 0x7f];
        let encoded = hex_encode(&bytes);
        assert_eq!(encoded, "00abff7f");
        assert_eq!(hex_decode(&encoded), Some(bytes));
        assert_eq!(hex_decode("abc"), None, "odd length");
        assert_eq!(hex_decode("zz"), None, "invalid nibbles");
    }

    /// Backward compatibility of the queue file: a job in the old format
    /// (without the Task-15 fields) loads — the new fields get their
    /// defaults (additive schema extension without version bump).
    #[test]
    fn queue_old_format_loads_with_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rebuild-queue.json");
        // Old format: only the Task-14 fields (chunk = 64 hex, NodeId = 32
        // hex — lengths safely built).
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
        assert_eq!(jobs.len(), 1, "old format loads (additive fields)");
        assert_eq!(jobs[0].attempts, 0);
        assert_eq!(jobs[0].bytes_done, 0);
        assert!(jobs[0].last_error.is_none());
        assert!(jobs[0].started_ms.is_none());
        // The rewritten file carries the new fields.
        q.save().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("\"attempts\""), "new field written on save");
    }

    /// Obligation Task 14 (ALL manifests): `group_affected` collects EVERY
    /// manifest that lists the chunk with `missing` as owner — across
    /// several DIFFERENT manifests and several registers sharing ONE
    /// manifest. Unaffected manifests (chunk missing / `missing` not owner)
    /// drop out; every hit can be migrated independently (build_v2 replaces
    /// missing -> target).
    #[test]
    fn group_affected_collects_all_manifests() {
        let chunk = [0xAA; 32];
        let missing = node(1);
        let target = node(4);

        // M1 (object A): entry(chunk, [n1, n2]) — affected.
        let m1 = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 100,
                hash: chunk,
                owners: vec![node(1), node(2)],
                ec: None,
            }],
        };
        // M2 (object B, other content): entry(chunk, [n1, n3]) — affected
        // (different manifest, same chunk + missing); second entry (other
        // chunk) stays untouched.
        let m2 = Manifest {
            version: 1,
            prev: None,
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 50,
                    hash: [0xBB; 32],
                    owners: vec![node(2), node(3)],
                    ec: None,
                },
                ManifestEntry {
                    offset: 50,
                    len: 100,
                    hash: chunk,
                    owners: vec![node(1), node(3)],
                    ec: None,
                },
            ],
        };
        // M3 (object C): other chunk — not affected.
        let m3 = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 10,
                hash: [0xCC; 32],
                owners: vec![node(1), node(2)],
                ec: None,
            }],
        };
        // M4 (object D): chunk, but `missing` (n1) NOT owner — not affected.
        let m4 = Manifest {
            version: 1,
            prev: None,
            entries: vec![ManifestEntry {
                offset: 0,
                len: 100,
                hash: chunk,
                owners: vec![node(2), node(3)],
                ec: None,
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

        // Registers: A1->M1, A2->M1 (share M1), B1->M2, C1->M3, D1->M4.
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
        assert_eq!(affected.len(), 2, "two affected manifests (M1, M2)");
        let m1_group = affected
            .iter()
            .find(|a| a.old_hash == hash_of(&m1))
            .expect("M1 affected");
        assert_eq!(
            m1_group.registers.len(),
            2,
            "M1 shared by two registers (A1, A2) — one successor, two commits"
        );
        let m2_group = affected
            .iter()
            .find(|a| a.old_hash == hash_of(&m2))
            .expect("M2 affected");
        assert_eq!(m2_group.registers.len(), 1, "M2 from one register (B1)");
        assert!(
            affected.iter().all(|a| a.old_hash != hash_of(&m3)),
            "M3 (other chunk) not affected"
        );
        assert!(
            affected.iter().all(|a| a.old_hash != hash_of(&m4)),
            "M4 (missing not owner) not affected"
        );

        // Every hit can be migrated independently: successor V2, prev =
        // old, chunk owners without `missing`.
        for aff in &affected {
            let v2 = build_v2_manifest(&aff.manifest, &aff.old_hash, &chunk, missing, target)
                .expect("affected -> successor");
            assert_eq!(v2.version, 2);
            assert_eq!(v2.prev, Some(aff.old_hash));
            assert!(
                !v2.entries
                    .iter()
                    .any(|e| e.hash == chunk && e.owners.contains(&missing)),
                "missing is no longer an owner after migration"
            );
        }
    }

    // --- Task 16: telemetry (GET /api/v1/rebuild) --------------------------

    /// Brief step 1: report form — stable field names for Task-17 types.ts.
    /// Root: coordinator/jobs/history; jobs[] = queued+running (active);
    /// history = done/failed with end state + duration. Values: rate/ETA/pct
    /// from accounting; `from` = worker-observed sources (M1) with flag,
    /// queued fallback to detection time.
    #[test]
    fn telemetry_report_form() {
        use serde_json::json;
        let now = 6_000_000u64;

        // Running: 5 MiB in 5 s = 1 MiB/s, 50 % of 10 MiB, ETA 5 s.
        let mut running = job(1, JobState::Running);
        running.bytes_total = 10 * 1024 * 1024;
        running.bytes_done = 5 * 1024 * 1024;
        running.started_ms = Some(5_995_000); // now - 5 s.
        running.attempts = 2;
        running.observed_sources = Some(vec!["127.0.0.1:9002".into()]);

        // Queued: not started — fallback to detection sources.
        let queued = job(2, JobState::Queued);

        // Done: 2 MiB in 1 s = 2 MiB/s end rate, duration 1 s.
        let mut done = job(3, JobState::Done);
        done.bytes_total = 2 * 1024 * 1024;
        done.bytes_done = 2 * 1024 * 1024;
        done.started_ms = Some(2_999_000); // now - 1 s (finished 3_000_000).
        done.finished_ms = Some(3_000_000);

        let jobs = vec![running, queued, done];
        let report = build_report(&jobs, Some("127.0.0.1:9004".into()), now, Vec::new());
        assert_eq!(report.coordinator.as_deref(), Some("127.0.0.1:9004"));
        assert_eq!(report.jobs.len(), 2, "queued + running are active");
        assert_eq!(report.history.len(), 1, "done enters the history");

        let v = serde_json::to_value(&report).unwrap();
        assert!(v["coordinator"].is_string());
        assert!(v["jobs"].is_array() && v["history"].is_array());
        // Task 6 alarm field (wire contract for ui/src/types.ts).
        assert!(v["degraded_ec_no_target"].is_array());

        // Job field names (contract for Task 17).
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
            assert!(jr.get(field).is_some(), "job field {field} missing");
        }
        assert_eq!(jr["id"], json!(1));
        assert_eq!(jr["state"], json!("running"));
        assert_eq!(jr["mb_per_s"], json!(1), "5 MiB / 5 s");
        assert_eq!(jr["pct"], json!(50));
        assert_eq!(jr["eta_s"], json!(5), "5 MiB remaining at 1 MiB/s");
        assert_eq!(jr["bytes_total"], json!(10 * 1024 * 1024));
        assert_eq!(jr["bytes_done"], json!(5 * 1024 * 1024));
        assert_eq!(jr["attempts"], json!(2));
        assert_eq!(jr["from"], json!(["127.0.0.1:9002"]), "observed sources");
        assert_eq!(jr["sources_observed"], json!(true), "M1 flag");
        assert_eq!(jr["chunk_hex"], json!(crate::hash_hex(&[1u8; 32])));
        assert_eq!(jr["to"], json!(node(4).to_string()), "target as hex");
        assert_eq!(
            jr["object"],
            json!(hex_encode(b"b\0p")),
            "SM row key as hex"
        );

        // Queued: no run -> no observed sources.
        let jq = &v["jobs"][1];
        assert_eq!(jq["state"], json!("queued"));
        assert_eq!(jq["sources_observed"], json!(false));
        assert_eq!(
            jq["from"],
            json!(["127.0.0.1:9002"]),
            "detection-time fallback"
        );
        assert_eq!(jq["mb_per_s"], json!(0), "not started");
        assert_eq!(jq["pct"], json!(0));
        assert_eq!(jq["eta_s"], json!(0));

        // History entry: job form (flattened) + end state + duration.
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
            assert!(h.get(field).is_some(), "history field {field} missing");
        }
        assert_eq!(h["id"], json!(3));
        assert_eq!(h["state"], json!("done"), "end state");
        assert_eq!(h["duration_s"], json!(1), "3_000_000 - 2_999_000 ms");
        assert_eq!(h["finished_ms"], json!(3_000_000));
        assert_eq!(h["mb_per_s"], json!(2), "end rate: 2 MiB / 1 s");
        assert_eq!(h["pct"], json!(100));
        assert_eq!(h["eta_s"], json!(0), "finished");
    }

    /// Brief step 1 (ledger M4): bytes_done can run backwards on source
    /// fallback (it converges — not "rescued"). The percent follow the
    /// ACTUAL state, but are never negative and never > 100.
    #[test]
    fn percent_clamp_and_regression() {
        assert_eq!(percent_done(0, 100), 0);
        assert_eq!(percent_done(50, 100), 50);
        assert_eq!(percent_done(100, 100), 100);
        assert_eq!(percent_done(150, 100), 100, "clamped above total");
        assert_eq!(percent_done(5, 0), 0, "total 0: no division guard needed");
        // Regression in the report: pct follows the current state (never
        // negative).
        let mut j = job(1, JobState::Running);
        j.bytes_total = 100;
        j.started_ms = Some(0);
        j.bytes_done = 80;
        let r1 = build_report(&[j.clone()], None, 1_000, Vec::new());
        assert_eq!(r1.jobs[0].pct, 80);
        j.bytes_done = 30; // source fallback: regression.
        let r2 = build_report(&[j], None, 1_000, Vec::new());
        assert_eq!(
            r2.jobs[0].pct, 30,
            "regression: clamped actual state, never negative"
        );
    }

    /// Brief step 1: history cap — the last [`REBUILD_HISTORY_LIMIT`]
    /// done/failed jobs by completion time (newest first); running/queued
    /// do not belong in the history. failed counts too (completion =
    /// last_attempt_ms).
    #[test]
    fn history_cap_twenty() {
        let mut jobs = Vec::new();
        for id in 1..=25u64 {
            let mut j = job(id, JobState::Done);
            j.started_ms = Some(0);
            j.finished_ms = Some(1_000 * id); // completion time grows with id.
            j.bytes_total = 1;
            j.bytes_done = 1;
            jobs.push(j);
        }
        for id in 26..=28u64 {
            jobs.push(job(id, JobState::Running));
        }
        let report = build_report(&jobs, None, 100_000, Vec::new());
        assert_eq!(REBUILD_HISTORY_LIMIT, 20);
        assert_eq!(report.history.len(), REBUILD_HISTORY_LIMIT);
        assert_eq!(report.jobs.len(), 3, "running stay active");
        // Newest first: id 25..=6 (the last 20 of 25).
        assert_eq!(report.history.first().unwrap().job.id, 25);
        assert_eq!(report.history.last().unwrap().job.id, 6);
        let ids: Vec<u64> = report.history.iter().map(|h| h.job.id).collect();
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        sorted.reverse();
        assert_eq!(ids, sorted, "descending by completion time");

        // failed counts in the history (completion = last_attempt_ms).
        let mut f = job(29, JobState::Failed);
        f.started_ms = Some(50_000);
        f.last_attempt_ms = Some(51_000);
        let report2 = build_report(&[jobs.clone(), vec![f]].concat(), None, 100_000, Vec::new());
        assert_eq!(
            report2.history.first().unwrap().job.id,
            29,
            "most recent completion first"
        );
        assert_eq!(
            report2.history.first().unwrap().duration_s,
            1,
            "51_000 - 50_000 ms"
        );
    }

    // -----------------------------------------------------------------------
    // Task 5 (ec-hybrid): shard-level EC rebuild.
    //
    // Harness: the pattern of write.rs (mock data nodes + single-node meta
    // service) plus a real single-node config role (committed membership +
    // register shard), so the detection and worker passes run against a
    // real map. Node ids [1;16] .. [N;16] in list order; node 1 also hosts
    // the meta group (the register plane).
    // -----------------------------------------------------------------------

    use nodaric_config::{BucketProtection, ConfigCmd, NodeInfo, ShardWire};
    use nodaric_meta::GroupId;
    use crate::write::{get_object, put_object, WriteDeps};

    /// Mock data node: records POSTed chunks, delivers them via GET,
    /// confirms the worker's `/complete` with the stored size, answers the
    /// applied report of the meta ack, and serves the G1 register route
    /// (the migration re-check) from the meta service (the slot is filled
    /// once the meta exists — shared with every node).
    struct MockNode {
        addr: String,
        chunks: Arc<std::sync::Mutex<HashMap<String, Vec<u8>>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl MockNode {
        async fn start(
            applied_node_hex: &str,
            meta: Arc<tokio::sync::Mutex<Option<Arc<MetaService>>>>,
        ) -> Self {
            let applied_node_hex = applied_node_hex.to_string();
            let chunks: Arc<std::sync::Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
            let rec = chunks.clone();
            let rec_get = chunks.clone();
            let rec_done = chunks.clone();
            let rec_meta = meta.clone();
            let app = axum::Router::new()
                .route(
                    "/v1/data/chunk/{hex}",
                    axum::routing::post(
                        move |axum::extract::Path(hex): axum::extract::Path<String>,
                              body: axum::body::Bytes| {
                            let rec = rec.clone();
                            async move {
                                let size = body.len();
                                rec.lock().unwrap().insert(hex, body.to_vec());
                                axum::Json(serde_json::json!({ "size": size }))
                            }
                        },
                    )
                    .get(move |axum::extract::Path(hex): axum::extract::Path<String>| {
                        let rec = rec_get.clone();
                        async move {
                            match rec.lock().unwrap().get(&hex) {
                                Some(bytes) => (axum::http::StatusCode::OK, bytes.clone()),
                                None => (axum::http::StatusCode::NOT_FOUND, Vec::new()),
                            }
                        }
                    }),
                )
                .route(
                    // The worker confirmation (read-back): the stored size.
                    "/v1/data/chunk/{hex}/complete",
                    axum::routing::post(move |axum::extract::Path(hex): axum::extract::Path<String>| {
                        let rec = rec_done.clone();
                        async move {
                            match rec.lock().unwrap().get(&hex) {
                                Some(bytes) => (
                                    axum::http::StatusCode::OK,
                                    axum::Json(serde_json::json!({ "size": bytes.len() })),
                                ),
                                None => (
                                    axum::http::StatusCode::NOT_FOUND,
                                    axum::Json(serde_json::json!({ "error": "absent" })),
                                ),
                            }
                        }
                    }),
                )
                .route(
                    "/raft/{group}/applied",
                    axum::routing::get(move || {
                        let hex = applied_node_hex.clone();
                        async move {
                            axum::Json(serde_json::json!({
                                "node": hex,
                                "applied_index": u64::MAX,
                            }))
                        }
                    }),
                )
                .route(
                    // The G1 register route (the migration re-check):
                    // found + value_hex from the meta service.
                    "/v1/object/register",
                    axum::routing::get(move |axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>| {
                        let rec_meta = rec_meta.clone();
                        async move {
                            let Some(meta) = rec_meta.lock().await.clone() else {
                                return (
                                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                                    axum::Json(serde_json::json!({ "error": "meta not ready" })),
                                );
                            };
                            let Some(kh) = params.get("key_hex") else {
                                return (
                                    axum::http::StatusCode::BAD_REQUEST,
                                    axum::Json(serde_json::json!({ "error": "key_hex missing" })),
                                );
                            };
                            let Some(key) = hex_decode(kh) else {
                                return (
                                    axum::http::StatusCode::BAD_REQUEST,
                                    axum::Json(serde_json::json!({ "error": "key_hex invalid" })),
                                );
                            };
                            match meta.linearizable_get(&key).await {
                                Ok(Some(value)) => (
                                    axum::http::StatusCode::OK,
                                    axum::Json(serde_json::json!({
                                        "found": true,
                                        "value_hex": hex_encode(&value),
                                    })),
                                ),
                                Ok(None) => (
                                    axum::http::StatusCode::OK,
                                    axum::Json(serde_json::json!({ "found": false })),
                                ),
                                Err(e) => (
                                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                                    axum::Json(serde_json::json!({ "error": e })),
                                ),
                            }
                        }
                    }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            Self {
                addr,
                chunks,
                server,
            }
        }

        /// Does this node carry the chunk under the given hash?
        fn has(&self, hash: &[u8; 32]) -> bool {
            self.chunks
                .lock()
                .unwrap()
                .contains_key(&crate::hash_hex(hash))
        }

        /// The stored chunk bytes (test assertions).
        fn get_chunk(&self, hash: &[u8; 32]) -> Option<Vec<u8>> {
            self.chunks
                .lock()
                .unwrap()
                .get(&crate::hash_hex(hash))
                .cloned()
        }

        /// Stop the listener — the node is unreachable like a dead node
        /// (connection refused on the data routes).
        fn stop(&self) {
            self.server.abort();
        }
    }

    /// Single-node meta service with one whole-keyspace shard — the
    /// service.rs test pattern (replicas [me, me, me]: the node elects
    /// itself and commits the register locally). Node 1 hosts it.
    struct TestMeta {
        _dir: tempfile::TempDir,
        meta: Arc<MetaService>,
    }

    impl TestMeta {
        async fn start(applied_addr: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap());
            let me = NodeId([1; 16]);
            let meta = Arc::new(MetaService::new(
                me,
                applied_addr.parse().unwrap(),
                store,
                [7u8; 32],
            ));
            let gid = GroupId(4242);
            let mut map = ShardMap::default();
            map.shards.insert(
                gid,
                ShardWire {
                    id: gid,
                    start: vec![],
                    end: vec![],
                    replicas: [me; 3],
                    epoch: 1,
                },
            );
            map.members.insert(
                me.to_string(),
                PeerWire {
                    node_id: me.to_string(),
                    public_key: "a2V5".into(),
                    addr: applied_addr.into(),
                    metadata_weight: 0,
                    data_weight: 5,
                    generation: 1,
                },
            );
            meta.sync_from(&map).await.unwrap();
            // Single-node founder: leadership after the short election.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let is_leader = loop {
                let leader = match meta.pinned_group(gid).await {
                    Some(g) => g.current_leader().await,
                    None => None,
                };
                if leader == Some(me) || std::time::Instant::now() >= deadline {
                    break leader == Some(me);
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            };
            assert!(is_leader, "single-node meta group elected no leader");
            Self { _dir: dir, meta }
        }
    }

    /// Real single-node config role: bootstrap (self leader), every mock
    /// node Joins as a committed member (its address = the ring), and the
    /// register shard (whole keyspace, replicas = the meta node) is added —
    /// the committed map the detection and worker passes read.
    async fn start_config(nodes: &[&MockNode], dir: &std::path::Path) -> ConfigRole {
        let me = NodeId([1; 16]);
        let members: BTreeMap<NodeId, NodeInfo> =
            std::iter::once((me, NodeInfo { addr: nodes[0].addr.clone() })).collect();
        let role = ConfigRole::start(
            me,
            "127.0.0.1:0".parse().unwrap(),
            members,
            &dir.join("cfg"),
            [3u8; 32],
        )
        .await
        .unwrap();
        role.maybe_bootstrap(true).await.unwrap();
        role.wait_leader(Duration::from_secs(10)).await.unwrap();
        for (i, n) in nodes.iter().enumerate() {
            let id = NodeId([(i + 1) as u8; 16]);
            role.execute(ConfigCmd::Join(PeerWire {
                node_id: id.to_string(),
                public_key: format!("pubkey-{i}"),
                addr: n.addr.clone(),
                metadata_weight: 1,
                data_weight: 5,
                generation: 1,
            }))
            .await
            .unwrap();
        }
        role.execute(ConfigCmd::AddShard {
            shard: ShardWire {
                id: GroupId(4242),
                start: vec![],
                end: vec![],
                replicas: [me; 3],
                epoch: 1,
            },
        })
        .await
        .unwrap();
        role
    }

    /// The full harness: N mock data nodes + single-node meta + real
    /// single-node config role + write deps. The dead-check seam is the
    /// detection authority (an explicit set, like the unit tests).
    struct EcHarness {
        _dir: tempfile::TempDir,
        nodes: Vec<MockNode>,
        meta: TestMeta,
        role: ConfigRole,
        ring: RingInfo,
        write_deps: WriteDeps,
        dead: Arc<std::sync::Mutex<HashSet<String>>>,
    }

    impl EcHarness {
        async fn new(n_nodes: usize) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let meta_slot: Arc<tokio::sync::Mutex<Option<Arc<MetaService>>>> = Default::default();
            let mut nodes = Vec::new();
            for i in 0..n_nodes {
                nodes.push(MockNode::start(&node_hex((i + 1) as u8), meta_slot.clone()).await);
            }
            let refs: Vec<&MockNode> = nodes.iter().collect();
            let meta = TestMeta::start(&refs[0].addr).await;
            *meta_slot.lock().await = Some(meta.meta.clone());
            let role = start_config(&refs, dir.path()).await;
            let ring = ring_from_map(&role.local_shard_map().await, "test");
            let write_deps = WriteDeps {
                meta: meta.meta.clone(),
                data: Arc::new(crate::ChunkStore::open(&dir.path().join("chunks")).unwrap()),
                ring: ring.clone(),
            };
            Self {
                _dir: dir,
                nodes,
                meta,
                role,
                ring,
                write_deps,
                dead: Arc::default(),
            }
        }

        /// Mark a node dead (the detection authority) and optionally stop
        /// its listener (the read path sees connection refused).
        fn kill(&self, owner: NodeId, stop: bool) {
            self.dead.lock().unwrap().insert(owner.to_string());
            if stop {
                let addr = self.ring.addr_of(owner).expect("addr").to_string();
                self.nodes
                    .iter()
                    .find(|n| n.addr == addr)
                    .expect("node in the ring")
                    .stop();
            }
        }

        /// A dead node rejoins (the seam clears).
        fn revive(&self, owner: NodeId) {
            self.dead.lock().unwrap().remove(&owner.to_string());
        }

        /// The node carrying the owner's ring address.
        fn node_of(&self, owner: NodeId) -> &MockNode {
            let addr = self.ring.addr_of(owner).expect("addr").to_string();
            self.nodes
                .iter()
                .find(|n| n.addr == addr)
                .expect("node in the ring")
        }
    }

    /// Task 5 brief: EC object, a shard owner (A) is down -> the detection
    /// queues a job for the LOST SHARD (chunk = the shard's own storage
    /// key); A rejoins -> the queued job still runs: the shard is
    /// reconstructed (XOR of the survivors) onto the disjoint target, the
    /// manifest moves to V2 (the shard owner A -> target), the object reads
    /// OK.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ec_rebuild_to_returned_node() {
        let h = EcHarness::new(4).await;
        let content: &[u8] = b"hello world!"; // 12 bytes -> 3 shards of 6
        put_object(
            &h.write_deps,
            "ecb",
            "k",
            content,
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        // The V1 manifest (read-back, all owners alive).
        let v1 = get_object(&h.write_deps, "ecb", "k", None)
            .await
            .expect("read before the failure")
            .manifest;
        let v1_hash = *blake3::hash(&manifest_bytes(&v1)).as_bytes();
        let ec = v1.entries[0].ec.as_ref().expect("EC descriptor");
        assert_eq!(ec.shards.len(), 3);
        let lost = &ec.shards[0]; // a DATA shard
        let a = lost.owner;

        // A is down (the dead seam — the detection authority).
        h.kill(a, false);

        let dead = |hex: &str| h.dead.lock().unwrap().contains(hex);
        let mut queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");
        let outcome = detect_and_enqueue_full(&mut RebuildDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: &mut queue,
        })
        .await;
        assert_eq!(outcome.enqueued, 1, "one lost shard -> one job");
        assert!(
            outcome.degraded_ec_no_target.is_empty(),
            "4 nodes: a disjoint target exists"
        );
        let job = queue.jobs().remove(0);
        assert_eq!(job.chunk, lost.hash, "chunk = the shard's storage key");
        assert_eq!(job.missing_owner, a);
        assert_ne!(job.target, a, "target != the missing owner (place-minus)");
        let survivors: Vec<String> = ec.shards[1..]
            .iter()
            .map(|s| h.ring.addr_of(s.owner).unwrap().to_string())
            .collect();
        assert_eq!(job.sources, survivors, "sources = surviving shard owners");
        assert_eq!(
            job.bytes_total,
            (content.len().div_ceil(2) * 2) as u64,
            "the 2 surviving shard fetches"
        );

        // A rejoins — the queued job still runs (it was enqueued while A
        // was dead; the worker revalidates the target, not the job).
        h.revive(a);
        let queue = Arc::new(tokio::sync::Mutex::new(queue));
        let report = run_rebuild_pass(&RebuildWorkerDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: queue.clone(),
            max_parallel: 2,
            cap_mib_per_s: 0,
            max_attempts: 3,
            retry_backoff: Duration::from_secs(10),
        })
        .await;
        assert_eq!(report.done, 1, "the job completed");

        // The target holds the reconstructed shard = XOR of the survivors.
        let expected = crate::ec::encode(content, 2);
        let target_node = h.node_of(job.target);
        assert!(target_node.has(&lost.hash));
        assert_eq!(target_node.get_chunk(&lost.hash).unwrap(), expected[0]);
        let xor: Vec<u8> = expected[1]
            .iter()
            .zip(&expected[2])
            .map(|(x, y)| x ^ y)
            .collect();
        assert_eq!(expected[0], xor, "premise: d0 = d1 XOR d2");

        // Manifest V2: the shard owner moved A -> target (descriptor +
        // owners aligned), prev = V1; the object reads OK.
        let obj = get_object(&h.write_deps, "ecb", "k", None)
            .await
            .expect("read after the rebuild");
        assert_eq!(obj.bytes, content);
        let v2 = &obj.manifest;
        assert_eq!(v2.version, 2);
        assert_eq!(v2.prev, Some(v1_hash));
        let ec2 = v2.entries[0].ec.as_ref().expect("EC descriptor survives");
        assert_eq!(ec2.shards[0].owner, job.target);
        assert_eq!(ec2.shards[0].hash, lost.hash);
        assert_eq!(ec2.shards[1..], ec.shards[1..], "survivors untouched");
        assert_eq!(v2.entries[0].owners[0], job.target);
        assert_eq!(v2.entries[0].owners[1..], v1.entries[0].owners[1..]);
    }

    /// Task 5 brief (Review Focus #4): the LOST shard is the PARITY shard
    /// — the worker reconstructs it as the XOR of the k data shards and
    /// writes it to the target. The lost owner is stopped (listener +
    /// seam), so a copy attempt from it could not succeed either.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ec_rebuild_reconstructs_parity() {
        let h = EcHarness::new(4).await;
        // A key whose PARITY shard owner is NOT the meta host (node 1):
        // the lost owner is stopped, the register plane stays up. The
        // placement is deterministic (the same ring/key logic as put).
        let fkey = |k: &str| {
            [nodaric_meta::object_key("ecb", k), 0u64.to_be_bytes().to_vec()].concat()
        };
        let candidates = h.ring.candidates();
        let mut key = None;
        for i in 0..20u32 {
            let k = format!("parity-{i}");
            let owners: Vec<NodeId> = placement::place(&fkey(&k), &candidates, 3)
                .expect("4 nodes are enough for k+m=3")
                .into_iter()
                .map(|o| NodeId(o.0))
                .collect();
            if owners[2] != NodeId([1; 16]) {
                key = Some(k);
                break;
            }
        }
        let key = key.expect("after 20 keys the parity owner is not the meta host");
        let content: &[u8] = b"parity test!!"; // 13 bytes -> shards of 7
        put_object(
            &h.write_deps,
            "ecb",
            &key,
            content,
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        let manifest = get_object(&h.write_deps, "ecb", &key, None)
            .await
            .expect("read")
            .manifest;
        let ec = manifest.entries[0].ec.as_ref().expect("EC descriptor");
        let parity = &ec.shards[2]; // the PARITY shard (index k)
        let x = parity.owner;
        assert_ne!(x, NodeId([1; 16]), "premise: not the meta host");

        // X is down (seam + listener stopped).
        h.kill(x, true);

        let dead = |hex: &str| h.dead.lock().unwrap().contains(hex);
        let mut queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");
        let outcome = detect_and_enqueue_full(&mut RebuildDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: &mut queue,
        })
        .await;
        assert_eq!(outcome.enqueued, 1);
        let job = queue.jobs().remove(0);
        assert_eq!(job.chunk, parity.hash);
        assert_eq!(job.missing_owner, x);

        let queue = Arc::new(tokio::sync::Mutex::new(queue));
        let report = run_rebuild_pass(&RebuildWorkerDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: queue.clone(),
            max_parallel: 2,
            cap_mib_per_s: 0,
            max_attempts: 3,
            retry_backoff: Duration::from_secs(10),
        })
        .await;
        assert_eq!(report.done, 1);

        // The target holds the reconstructed parity = XOR of the data shards.
        let shards = crate::ec::encode(content, 2);
        let target_node = h.node_of(job.target);
        assert_eq!(target_node.get_chunk(&parity.hash).unwrap(), shards[2]);
        let xor: Vec<u8> = shards[0]
            .iter()
            .zip(&shards[1])
            .map(|(a, b)| a ^ b)
            .collect();
        assert_eq!(shards[2], xor, "premise: parity = d0 XOR d1");

        // V2 + read OK (the read fetches the shards from the new owners).
        let obj = get_object(&h.write_deps, "ecb", &key, None)
            .await
            .expect("read after the rebuild");
        assert_eq!(obj.bytes, content);
        let ec2 = obj.manifest.entries[0].ec.as_ref().expect("EC descriptor");
        assert_eq!(ec2.shards[2].owner, job.target);
        assert_eq!(ec2.shards[2].hash, parity.hash);
        assert_eq!(ec2.shards[..2], ec.shards[..2]);
    }

    /// Task 5 brief (the m=1 cliff): 3 nodes, one shard owner down — the
    /// 2 live nodes are both sources, NO disjoint target exists: no job,
    /// the degraded stripe is reported (Task 6 alarm input), and the
    /// object still reads (the lost shard is XOR-recovered).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ec_rebuild_no_target_warns() {
        let h = EcHarness::new(3).await;
        let content: &[u8] = b"cliff test!!";
        put_object(
            &h.write_deps,
            "ecb",
            "k",
            content,
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        let manifest = get_object(&h.write_deps, "ecb", "k", None)
            .await
            .expect("read")
            .manifest;
        let ec = manifest.entries[0].ec.as_ref().expect("EC descriptor");
        let lost_owner = ec.shards[0].owner;

        // The owner is down (seam + listener — the read path must recover).
        h.kill(lost_owner, true);

        let dead = |hex: &str| h.dead.lock().unwrap().contains(hex);
        let mut queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");
        let outcome = detect_and_enqueue_full(&mut RebuildDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: &mut queue,
        })
        .await;
        assert_eq!(outcome.enqueued, 0, "no job — no disjoint target");
        assert!(queue.jobs().is_empty(), "the queue stays empty");
        assert_eq!(
            outcome.degraded_ec_no_target.len(),
            1,
            "the m=1 cliff is reported"
        );
        let d = &outcome.degraded_ec_no_target[0];
        assert_eq!(d.shard, ec.shards[0].hash);
        assert_eq!(d.missing_owner, lost_owner);
        assert_eq!(d.object_key, nodaric_meta::object_key("ecb", "k"));

        // No job -> the worker pass is a no-op.
        let queue = Arc::new(tokio::sync::Mutex::new(queue));
        let report = run_rebuild_pass(&RebuildWorkerDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: queue.clone(),
            max_parallel: 2,
            cap_mib_per_s: 0,
            max_attempts: 3,
            retry_backoff: Duration::from_secs(10),
        })
        .await;
        assert_eq!(
            (report.claimed, report.done, report.failed),
            (0, 0, 0)
        );

        // The object still reads: the lost shard is XOR-recovered from the
        // two survivors (degraded read, Task 4).
        let obj = get_object(&h.write_deps, "ecb", "k", None)
            .await
            .expect("degraded read");
        assert_eq!(obj.bytes, content);
        assert_eq!(obj.manifest.version, 1, "no migration without a job");
    }

    /// Task 6 (m=1 cliff alarm): an EC stripe degraded with NO rebuild
    /// target must reach the operator surface. The SAME detection pass
    /// that enqueues parks the degraded list in the queue's alarm slot
    /// (the rendezvous for the HTTP handler — no second scan), and
    /// `build_report` carries it into the `RebuildReport`. A healthy pass
    /// keeps the alarm empty (no false alarm).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn report_flags_degraded_no_target() {
        let h = EcHarness::new(3).await;
        let content: &[u8] = b"cliff alarm!!";
        put_object(
            &h.write_deps,
            "ecb",
            "k",
            content,
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        let manifest = get_object(&h.write_deps, "ecb", "k", None)
            .await
            .expect("read")
            .manifest;
        let ec = manifest.entries[0].ec.as_ref().expect("EC descriptor");
        let lost = &ec.shards[0];
        h.kill(lost.owner, false);

        let dead = |hex: &str| h.dead.lock().unwrap().contains(hex);
        let mut queue = RebuildQueue::load("/nonexistent/rebuild-queue.json");
        let outcome = detect_and_enqueue_full(&mut RebuildDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: &mut queue,
        })
        .await;
        assert_eq!(outcome.enqueued, 0, "premise: m=1 cliff — no disjoint target");

        // The detection pass parks the degraded stripe in the queue's
        // alarm slot (what the handler reads under the same lock).
        assert_eq!(queue.degraded_ec_no_target().len(), 1, "alarm slot filled");

        // The report path carries it into the RebuildReport (Task 6 alarm).
        let report = build_report(&queue.jobs(), None, now_ms(), queue.degraded_ec_no_target());
        assert_eq!(report.degraded_ec_no_target.len(), 1, "the report flags the cliff");
        let d = &report.degraded_ec_no_target[0];
        assert_eq!(d.shard, lost.hash);
        assert_eq!(d.missing_owner, lost.owner);
        assert_eq!(d.object_key, nodaric_meta::object_key("ecb", "k"));

        // Healthy pass: no degraded stripe -> the alarm stays empty.
        h.revive(lost.owner);
        let mut queue2 = RebuildQueue::load("/nonexistent/rebuild-queue.json");
        detect_and_enqueue_full(&mut RebuildDeps {
            role: &h.role,
            meta: &h.meta.meta,
            cluster_id: "test",
            dead: &dead,
            queue: &mut queue2,
        })
        .await;
        let report2 = build_report(&queue2.jobs(), None, now_ms(), queue2.degraded_ec_no_target());
        assert!(report2.degraded_ec_no_target.is_empty(), "no false alarm");
    }

    fn node_hex(n: u8) -> String {
        NodeId([n; 16]).to_string()
    }
}
