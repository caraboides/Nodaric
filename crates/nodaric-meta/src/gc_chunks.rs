//! Task 7 — orphan GC of the data layer (coordinator on the config
//! leader).
//!
//! The controller ruling from Task 5 (failed puts leave their fragments
//! in place — abandon) and Task 6 (`delete_object` leaves ALL chunks of
//! a freed object as orphans) delegate the recovery here: one sweep
//! collects chunks that NO living register and no upload session
//! references, after they stood unattended longer than the grace
//! [`ORPHAN_GRACE`]. Without this pass the content-addressed store leaks
//! forever (no refcount, no deleter).
//!
//! **Reference model (exact):**
//!
//! 1. Register scan over ALL shard groups of the committed map
//!    (`MetaStateMachine::list` — local if this node leads the group;
//!    otherwise the G1 leader route `/raft/{g}/list` with pages of
//!    `SCAN_PAGE`). The scan is a linearizability read at the confirmed
//!    leader (local: own applied state; remote: `ensure_linearizable`
//!    of the route) — a fresh register commit is never invisible.
//! 2. Referenced storage hashes (hex form of the T2 routes):
//!    - `manifest_hash` of every living register,
//!    - `prev` of every loaded manifest (V2 reference to the
//!      predecessor manifest; V1 is always `None`),
//!    - all entry hashes of every loaded manifest (fragments) — and
//!      for an EC entry every `ec.shards[].hash` (Task 10: the k+m
//!      shards are the stored chunks, the entry hash is the fragment
//!      BLAKE3, not a chunk), with the shard owners into the owner map.
//!      The manifest chunk itself is caught via its `manifest_hash`
//!      (its storage key); its placement key (`manifest_chunk_key`,
//!      T5) is NOT a storage key and does not land in the reference set
//!      — the chunk lies under the content hash.
//! 3. Rows under `UPLOADS_PREFIX` (`!uploads/`, Task 12): parsed
//!    session rows reference their part hashes (in-flight protection —
//!    a running upload loses no parts). Ripe rows (age >=
//!    [`UPLOAD_SWEEP_AGE`]) are collected: the row is deleted;
//!    for open/aborted additionally the part chunks via their owners
//!    (T2 route) — but only if no living register references them
//!    (content-addressed: a shared fragment belongs to the object). The
//!    earlier blocker rule ("every session row freezes the delete part,
//!    because the format stands") ends here: the expiry
//!    guarantees that the GC never freezes for good (Task-7-review
//!    condition). An unparseable `!` foreign stamp counts as
//!    `unparsed_rows` (references nothing — only our codec writes
//!    there; fail-closed would be a permanent blocker).
//! 4. Rows that no register parses (like the MetaRecord form of the
//!    public `/v1/meta` API) reference no chunks and
//!    only count as `unparsed_rows` (visibility).
//!    shortcut: A future row format that references chunks must be
//!    covered here explicitly, otherwise it counts as referenceless.
//!
//! **Ownership reclamation (Task 4, Plan 5 — class 4):** hash-based
//! keeping leaves copies of referenced chunks on nodes the referencing
//! entry does NOT list — after member replace or
//! node removal the old node keeps its copies (until a rebuild migrates
//! the owner sets), and they are never collected again. The sweep
//! reclaims these non-owner copies now, but only under the safety rule
//! (controller pre-approval (a)-(d), refined in the task at
//! (c) — [`OwnershipModel::can_reclaim`]):
//!
//! 1. (a) The chunk is referenced by a living register/manifest
//!    — the reference scan stays first (Ledger H1); unreferenced
//!    chunks keep running via the orphan path.
//! 2. (b) The swept node is NOT an owner: its address is not in
//!    the owner address set of the hash (union over all manifest
//!    entries + part owners of living upload sessions that list it).
//! 3. (c) at least one owner is a committed member — REFINED to
//!    a verified carrier: a committed owner names the hash in the
//!    inventory OF THIS pass. A successful inventory is the proof —
//!    the node was reachable at the decision and carried the chunk.
//!    This proves the copy is not the last reachable one; no
//!    proxy argument (committed != carries — an owner can have lost
//!    its copy, then the non-owner copy stays as the last
//!    physical copy).
//! 4. (d) Grace stays mandatory: file age >= grace IN THE PASS +
//!    `max_age_ms` at the place of deletion (TOCTOU protection like
//!    Plan 3).
//!
//! Ownerless references block the reclamation — for DIFFERENT
//! reasons (Task-4-M1): `register.manifest_hash` is loaded by the READ
//! PATH content-addressed over ALL data nodes
//! (`fetch_manifest_for_read`), every copy is a living carrier, never
//! the last one; `manifest.prev` by contrast is NEVER loaded by the
//! read path (it loads only the current manifest) — the parking of
//! `prev` is a deliberate conservative decision (V2 chain invariant: a
//! V2 commit must not destroy the predecessor manifest), no read-path
//! fact. Chunks without owner relation (like session-only references)
//! also stay (fail-closed).
//!
//! **Rebuild change (in-flight):** the target node of a running
//! rebuild carries a fresh copy (mtime = now) — the grace holds
//! it until the job is done or the tick has cleaned. An old owner
//! stays in the owner set until the V2 commit (its copy is an owner
//! copy -> stays); after the commit it is no owner and its copy falls
//! after grace — this is the class-4 proof. An interim deletion of the
//! target copy before the commit would survive (worker confirms at the
//! target + migrates only after; a deleted copy makes the confirmation
//! fail -> job retries from the sources), but is never needed: the
//! grace covers the window.
//!
//! **Grace (in-flight protection):** an unreferenced chunk falls only
//! if its file age (mtime via `GET /v1/data/inventory/stats`,
//! T2 sister route) >= `grace`. Additionally the DELETE
//! carries `?max_age_ms=`: the grace is re-checked AT THE PLACE of the
//! deletion on the data node — closes the TOCTOU window in which a
//! chunk newly written between inventory scan and DELETE (re-put
//! of the same content) could otherwise destroy a living object.
//! Default [`ORPHAN_GRACE`] = 3600 s; test seam = the `grace` parameter
//! of [`SweepDeps`] (pattern T14 `ttl_ms` / T15 `grace`). The session
//! expiry has its own deadline [`UPLOAD_SWEEP_AGE`] (default 86400 s,
//! test seam `SweepDeps::upload_sweep_age`).
//!
//! **Fail-closed rule:** if the pass cannot build the reference set
//! COMPLETELY (one group without reachable leader, one manifest at no
//! data node), it ends with NULL deletions — an incomplete reference
//! set must never delete. Unreachable data nodes are
//! skipped individually (their inventory is then unreadable). Since
//! Task 5 an abort is no longer just a warning: the sweep loop counts
//! it per cause class ([`GcHealth`]) and shows the state in the
//! `gc_health` field of `/v1/status` — a permanent freezer (manifest
//! lost at all carriers) becomes operator-visible instead of silent
//! warn loops (Plan-3-T7-M1; no alerting).
//!
//! **tmp files (T1-M1):** a SIGKILL mid-Put leaves
//! `<hex>.chunk.<pid>.<seq>.tmp`, which the inventory never sees. They
//! are NOT harvested here, but at `ChunkStore::open` (nodaric-data, T1
//! review fix): the coordinator is remote and does not reach local
//! tmp files — `open` runs at every restart and harvests the surviving
//! junk of dead processes.
//!
//! **Coordination:** the sweep runs on the config leader (node runtime,
//! planner tick — leader guard like the planner; one reference scan
//! per tick). Double sweeps (leadership change mid-pass) are harmless:
//! DELETE is idempotent and the grace grows after.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodaric_config::{ConfigRole, ShardMap, ShardWire};
use nodaric_raftbase::NodeId;
use serde::{Deserialize, Serialize};

use crate::meta_group_key;
use crate::object::{parse_manifest, parse_register, Manifest, ManifestEntry, UPLOADS_PREFIX};
use crate::service::MetaService;
use crate::sm::MetaCmd;
use crate::uploads::{parse_session, SessionPhase, SessionRow};

/// Standard grace: an unreferenced chunk falls only after one
/// hour — clearly above every in-flight put (fragment stream +
/// register commit + all-applied ack, seconds), far below human
/// reaction time. Test seam: [`SweepDeps::grace`]. Order (Task 18):
/// `[data].orphan_grace_s` (config) > this constant > test seam.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(3600);

/// Standard age of an upload session until collection (Task 12):
/// 86400 s = 24 h — clearly above every realistic multipart upload,
/// so a running session is never collected. Ripe open/aborted
/// sessions lose row + unreferenced part chunks; completed
/// residues only their row. Test seam: [`SweepDeps::upload_sweep_age`]
/// (e2e seam `Duration::ZERO`: every session is ripe). Order
/// (Task 18): `[data].upload_sweep_age_s` > this constant > test seam.
pub const UPLOAD_SWEEP_AGE: Duration = Duration::from_secs(86400);

/// Page size of the register scan — same cap as the G1 list route
/// (`LIST_MAX_KEYS_CAP`, api.rs): pages with cursor `start_after`, until
/// a short page comes.
const SCAN_PAGE: usize = 1000;

/// Single-request deadline per HTTP call (inventory, manifest GET,
/// DELETE, leader list): a hanging node must not hold up the sweep —
/// skipped/with null deletions the pass continues (fail-closed).
const HTTP_TIMEOUT: Duration = Duration::from_secs(2);

/// Dependencies of a sweep (pattern `WriteDeps`, Task 5): the
/// committed config role (map + member addresses), the MetaService
/// (register scan over the group handles), the grace and the
/// session age — the test can set both to `Duration::ZERO` (e2e
/// seam like T14's `ttl_ms`).
pub struct SweepDeps<'a> {
    pub role: &'a ConfigRole,
    pub meta: &'a MetaService,
    pub grace: Duration,
    /// Deadline until session expiry (Task 12; [`UPLOAD_SWEEP_AGE`]).
    pub upload_sweep_age: Duration,
    /// Session-lock eviction (Plan 5, Task 6): called per collected
    /// session row, AFTER the successful row deletion —
    /// the node thereby removes its node-local lock-map entry of the
    /// session. `None` = no hook (tests; the node runtime passes the
    /// eviction). The hook runs in the sweep task — no await, no
    /// blocking; `Send + Sync` because of the spawn requirement of
    /// `tokio::spawn`.
    pub on_session_reaped: Option<SessionReapedHook<'a>>,
}

/// Hook type for [`SweepDeps::on_session_reaped`] (Plan 5, Task 6):
/// sync function over the session row key.
pub type SessionReapedHook<'a> = &'a (dyn Fn(&[u8]) + Send + Sync);

/// Abort cause of a sweep pass (fail-closed) — escalation surface
/// (Task 5, Plan 5). The cause class separates the FREEZER (the
/// manifest of a register is lost at ALL data nodes — permanent,
/// operator action needed) from the transient register-scan failure
/// (e.g. leadership change). The health counter ([`GcHealth`]) counts
/// per class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GcAbortCause {
    /// Register scan of a shard group failed (no reachable
    /// leader via the replica addresses).
    RegisterScan,
    /// Manifest of a register missing at ALL data nodes — or
    /// unreadable (parse error). Both freeze the pass fail-closed;
    /// the classic freezer is the lost carrier state.
    ManifestMissing,
}

/// Abort details of a sweep pass: cause class + error string
/// (English, passed through unchanged from the warn log).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcAbort {
    /// Cause class for the health counter.
    pub cause: GcAbortCause,
    /// Error string of the abort (like in the warn log of the pass).
    pub error: String,
}

/// frozen threshold (Task 5): if one cause class has aborted
/// [`GC_FROZEN_AFTER`] times in a row since the last successful pass,
/// the sweep is "frozen". At the sweep tick (10 s, `CHUNK_GC_INTERVAL`
/// in the runtime) that is ~30 s of permanent failure — a single
/// transient outlier (leadership change) does not escalate, a permanent
/// freezer reaches frozen in ~30 s.
pub const GC_FROZEN_AFTER: u64 = 3;

/// Result of one sweep pass — for logging and tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepReport {
    /// Actually deleted chunks (sum over all data nodes; one
    /// chunk on r nodes counts r-fold). Covers the orphan path AND the
    /// ownership reclamation ([`SweepReport::ownership_reclaimed`]).
    pub deleted: usize,
    /// Referenced non-owner copies that the ownership reclamation
    /// (Task 4, class 4) collected under the safety rule + grace —
    /// part of `deleted` (real deletions), shown for
    /// operations visibility and tests.
    pub ownership_reclaimed: usize,
    /// Sum of the sizes of the deleted chunks (from the stats scan).
    pub bytes_freed: u64,
    /// Inventory entries the reference set names and that stay.
    pub kept_referenced: usize,
    /// Unreferenced but younger than the grace chunks (in-flight
    /// protection — the next tick fetches them when they are ripe).
    pub kept_fresh: usize,
    /// Parsed register rows over all groups.
    pub registers_scanned: usize,
    /// Rows under `!uploads/` (Task 12): counted — living sessions
    /// reference their part hashes, ripe ones are collected (the
    /// earlier blocker rule is ended).
    pub session_rows: usize,
    /// Ripe session rows (open/aborted/completed) of this pass: row
    /// deleted, for open/aborted additionally the unreferenced
    /// part chunks.
    pub sessions_expired: usize,
    /// Part chunks of ripe sessions, deleted via their owners (only if
    /// no living register references them).
    pub session_chunks_deleted: usize,
    /// Rows that no register parses (MetaRecord form etc.).
    pub unparsed_rows: usize,
    /// Abort reason of this pass (Task 5): null = the pass completed
    /// without abort. On abort all counters of this report are the
    /// partial state until the abort (fail-closed: null deletions).
    pub aborted: Option<GcAbort>,
}

/// Health state of the orphan sweep (Task 5, Plan 5) — RAM-only, per-
/// node view: the sweep runs ONLY on the config leader (leader guard,
/// `spawn_chunk_gc`), the counters are thus a view kept only locally
/// on the leader, which resets at node restart or leadership change
/// (not persisted — same pattern as `meta_stats` in the status). The
/// status endpoint (`gc_health` field) reads a snapshot.
#[derive(Debug, Clone, Default)]
pub struct GcHealth {
    /// Number of consecutive abort passes per cause class since
    /// the last pass completed without abort. A successful
    /// pass resets ALL counters; a pass of ANOTHER cause does NOT
    /// reset the counter of another class (otherwise a cause
    /// change could keep a permanently freezing freezer under the
    /// threshold).
    pub consecutive_failures: BTreeMap<GcAbortCause, u64>,
    /// Error string of the last abort (English, unchanged). Stays
    /// even after recovery (history) — the measure for the
    /// state is `state` (derived via [`GcHealth::is_frozen`]) +
    /// `consecutive_failures`.
    pub last_error: Option<String>,
    /// Timestamp (epoch ms) of the last pass completed without
    /// abort; null = none since process start.
    pub last_success_ms: Option<u64>,
}

impl GcHealth {
    /// Fold one sweep-pass result into the state (caller: the
    /// sweep loop after every tick): aborted pass -> counter of
    /// the cause class up + error string kept; completed pass
    /// (no abort) -> all counters reset + success timestamp.
    pub fn record_pass(&mut self, rep: &SweepReport, now_ms: u64) {
        match &rep.aborted {
            Some(abort) => {
                *self.consecutive_failures.entry(abort.cause).or_default() += 1;
                self.last_error = Some(abort.error.clone());
            }
            None => {
                self.consecutive_failures.clear();
                self.last_success_ms = Some(now_ms);
            }
        }
    }

    /// frozen when one cause class reached the threshold
    /// [`GC_FROZEN_AFTER`]. Derived instead of stored: the
    /// counters are the single source of truth.
    pub fn is_frozen(&self) -> bool {
        self.consecutive_failures
            .values()
            .any(|n| *n >= GC_FROZEN_AFTER)
    }
}

/// One inventory stat entry of the T2 sister route
/// (`GET /v1/data/inventory/stats`): hash as 64-digit hex, size
/// and mtime in milliseconds since the epoch.
#[derive(Debug, Deserialize)]
struct ChunkStatWire {
    hash: String,
    size: u64,
    mtime_ms: u64,
}

/// One row of the G1 leader list route (`/raft/{g}/list`, api.rs) —
/// key/value as UTF-8 strings (put contract; register keys are them).
#[derive(Debug, Deserialize)]
struct RawHitWire {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct LeaderListResp {
    entries: Vec<RawHitWire>,
}

/// Ownership/carrier model of a pass (Task 4): derived from the
/// reference scan (phase 1: owner sets of the manifest entries +
/// living session parts; ownerless references) and the inventory scan
/// (phase 2: carrier map) — the basis of the
/// [`OwnershipModel::can_reclaim`] decision for referenced non-owner
/// copies (class 4).
#[derive(Debug, Default)]
struct OwnershipModel {
    /// Hash (hex) -> addresses of the committed owners (union over
    /// all manifest entries + EC shard owners (Task 10) + part owners
    /// of living upload sessions that list the hash). Present = the
    /// hash has owner relation; EMPTY set = owners exist but none is
    /// committed (lock, rule (c)).
    owner_addrs: HashMap<String, HashSet<String>>,
    /// Hashes without owner relation (`register.manifest_hash`,
    /// `manifest.prev`): locked, but for different reasons
    /// (Task-4-M1) — `manifest_hash` is loaded by the READ PATH
    /// content-addressed over ALL data nodes (`fetch_manifest_for_read`;
    /// every copy a living carrier), `prev` is NEVER loaded by the
    /// read path (only the current manifest); the `prev`
    /// parking is a deliberate conservative decision (V2 chain
    /// invariant), no read-path fact. Never reclaimable.
    ownerless: HashSet<String>,
    /// Hash (hex) -> addresses of all nodes whose inventory names the
    /// hash in THIS pass (only referenced hashes). A successful
    /// inventory is the proof: the node was reachable at the decision
    /// and carried the chunk (verified carrier instead of
    /// owner proxy).
    carriers: HashMap<String, HashSet<String>>,
}

impl OwnershipModel {
    /// May the copy on `node_addr` fall (Task 4)? Safety rule
    /// (controller pre-approval (a)-(d), refined in the task at (c)):
    /// (a) the caller asks only for referenced hashes — the reference
    /// scan stays first (Ledger H1), no check is needed here;
    /// ownerless references lock (`manifest_hash`: the read path
    /// probes all nodes; `prev`: deliberate conservative parking —
    /// V2 chain invariant, no read-path fact);
    /// (b) `node_addr` is no owner (its address is not in the
    /// committed owner set of the hash);
    /// (c) at least one owner is a committed member — verified:
    /// a committed owner names the hash in the inventory OF THIS
    /// pass (carrier map). This proves the copy is not the last
    /// reachable one (the carrier was reachable at the decision);
    /// (d) grace is checked by the caller (file age + `?max_age_ms=`
    /// at the place).
    /// Fail-closed: no owner relation, no committed owner or no
    /// verified carrier -> `false` (the copy stays).
    fn can_reclaim(&self, hash_hex: &str, node_addr: &str) -> bool {
        if self.ownerless.contains(hash_hex) {
            return false;
        }
        let Some(committed) = self.owner_addrs.get(hash_hex) else {
            return false; // no owner relation (e.g. session-only) — stay.
        };
        if committed.is_empty() {
            return false; // (c): owners named, none committed.
        }
        if committed.contains(node_addr) {
            return false; // (b): owner copy — reference scan has priority.
        }
        // (c') verified carrier: a committed owner carries in the pass.
        self.carriers
            .get(hash_hex)
            .is_some_and(|cs| cs.iter().any(|addr| committed.contains(addr)))
    }
}

/// Reference marking of ONE manifest entry (Task 10, pure decision —
/// unit-test foundation like [`plan_deletions`]): the entry hash and
/// its owner addresses, and — for an EC entry — EVERY shard hash with
/// its shard owner. The k+m shards of an EC entry are the stored
/// chunks; `entry.hash` is the fragment BLAKE3, not a chunk — without
/// the shard marking they look unreferenced and fall after the grace
/// (live EC objects corrupt). One path with the sweep's phase-1 scan
/// (no second reference model); fail-closed stays upstream (an
/// incomplete manifest set aborts the pass before any deletion).
fn mark_entry_refs(
    entry: &ManifestEntry,
    map: &ShardMap,
    referenced: &mut HashSet<String>,
    owner_addrs: &mut HashMap<String, HashSet<String>>,
) {
    let hex = hex32(&entry.hash);
    referenced.insert(hex.clone());
    // Task 4: owner addresses per hash (union over all manifests that
    // list the hash); a non-committed owner yields no address
    // (member_addr -> None).
    let owners = owner_addrs.entry(hex).or_default();
    for o in &entry.owners {
        if let Some(addr) = member_addr(map, *o) {
            owners.insert(addr.to_string());
        }
    }
    // Task 10 (data-loss critical): every shard hash is a reference,
    // every shard owner feeds the ownership model exactly like an
    // entry owner — a referenced shard is protected on its owner node;
    // a non-owner copy stays reclaimable under the safety rule.
    if let Some(ec) = &entry.ec {
        for shard in &ec.shards {
            let shex = hex32(&shard.hash);
            referenced.insert(shex.clone());
            let sowners = owner_addrs.entry(shex).or_default();
            if let Some(addr) = member_addr(map, shard.owner) {
                sowners.insert(addr.to_string());
            }
        }
    }
}

/// One sweep pass on the config leader — see module docs: reference
/// scan (fail-closed), then per data node inventory -> unreferenced,
/// ripe chunks deleted (grace at the place via `?max_age_ms=`).
pub async fn orphan_sweep(deps: &SweepDeps<'_>) -> SweepReport {
    let map = deps.role.local_shard_map().await;
    let data_addrs = data_node_addrs(&map);
    let mut rep = SweepReport::default();
    let now_ms = epoch_now_ms();

    // Phase 1: reference scan over ALL shard groups of the committed
    // map.
    let mut referenced: HashSet<String> = HashSet::new();
    // Task 4 (class 4): ownership model — owner addresses per hash
    // (union over manifest entries + part owners of living sessions)
    // and ownerless references (manifest_hash/prev). The carrier map
    // follows in phase 2 (only the inventory scan proves who carries).
    let mut owner_addrs: HashMap<String, HashSet<String>> = HashMap::new();
    let mut ownerless: HashSet<String> = HashSet::new();
    // Ripe session rows (Task 12): (row key, row) — open/aborted
    // lose row + unreferenced part chunks; completed only the row.
    let mut expired: Vec<(Vec<u8>, SessionRow)> = Vec::new();
    let mut completed_expired: Vec<Vec<u8>> = Vec::new();
    for shard in map.shards.values() {
        let rows = match scan_group_rows(deps.meta, shard).await {
            Ok(rows) => rows,
            Err(e) => {
                // Fail-closed: an incomplete reference set must never
                // delete — the pass ends with null deletions.
                let error = format!(
                    "register scan of group {:?} failed — pass aborted: {e}",
                    shard.id
                );
                tracing::warn!("chunk-gc: {error}");
                // Task 5: transient cause class for the health
                // counter (group without reachable leader).
                rep.aborted = Some(GcAbort {
                    cause: GcAbortCause::RegisterScan,
                    error,
                });
                return rep;
            }
        };
        for (key, value) in rows {
            if key.starts_with(UPLOADS_PREFIX) {
                // Task 12: session rows reference their part hashes
                // (in-flight protection); ripe rows come into the
                // expiry list. An unparseable foreign stamp references
                // nothing (shortcut: only our codec writes under
                // `!uploads/` — fail-closed counted it as a blocker and
                // was a permanent blocker).
                rep.session_rows += 1;
                match parse_session(&value) {
                    Ok(row) => {
                        if session_expired(row.created_at_ms, now_ms, deps.upload_sweep_age) {
                            // Ripe: the row falls out — its parts
                            // count NO LONGER as references from here
                            // (otherwise the target deleter below would
                            // survive itself). Completed residues lose
                            // only the row (the parts: the object
                            // references them).
                            if row.phase == SessionPhase::Completed {
                                completed_expired.push(key.clone());
                            } else {
                                expired.push((key.clone(), row));
                            }
                        } else {
                            // Living session: its parts are references
                            // (in-flight protection — a running upload
                            // loses no parts). Task 4: the part owners
                            // count too (union into the ownership
                            // model) — a copy on a part owner is an
                            // owner copy; non-owner copies follow the
                            // same safety rule as entries.
                            for part in &row.parts {
                                if part.len > 0 {
                                    let hex = hex32(&part.hash);
                                    referenced.insert(hex.clone());
                                    let owners = owner_addrs.entry(hex).or_default();
                                    for o in &part.owners {
                                        if let Some(addr) = member_addr(&map, *o) {
                                            owners.insert(addr.to_string());
                                        }
                                    }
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
                    // The manifest chunk itself: storage key =
                    // manifest_hash. Task 4: ownerless (the read path
                    // probes all nodes — every copy is a living
                    // carrier).
                    let mh = hex32(&register.manifest_hash);
                    referenced.insert(mh.clone());
                    ownerless.insert(mh);
                    match fetch_manifest(
                        deps.meta.raft_client(),
                        &data_addrs,
                        &register.manifest_hash,
                    )
                    .await
                    {
                        Ok(manifest) => {
                            if let Some(prev) = manifest.prev {
                                let ph = hex32(&prev);
                                referenced.insert(ph.clone());
                                ownerless.insert(ph);
                            }
                            for entry in &manifest.entries {
                                mark_entry_refs(entry, &map, &mut referenced, &mut owner_addrs);
                            }
                        }
                        Err(e) => {
                            // Like above: no complete reference set ->
                            // no deletion (the fragments of this
                            // register would otherwise be unprotected).
                            let error = format!("{e} — pass aborted (fail-closed)");
                            tracing::warn!("chunk-gc: {error}");
                            // Task 5: FREEZER class — the manifest is
                            // missing at ALL data nodes (or is
                            // unreadable): permanent, operator action
                            // needed (runbook watch entry «Chunk-GC
                            // frozen»).
                            rep.aborted = Some(GcAbort {
                                cause: GcAbortCause::ManifestMissing,
                                error,
                            });
                            return rep;
                        }
                    }
                }
                // Non-register row (MetaRecord form of the public API
                // references no chunks) — only count.
                Err(_) => rep.unparsed_rows += 1,
            }
        }
    }

    // Phase 1b: session expiry (Task 12) — ripe rows + their
    // unreferenced part chunks. First the chunks (idempotent DELETE
    // via the held owners), then the row: a crash in between
    // repeats at the next tick; surviving chunks are fetched by the
    // orphan GC (phase 2) after the grace. A part chunk that a living
    // register references (content-addressed, Ledger H1) stays —
    // it belongs to the object. The chunk deletion carries the grace
    // (`?max_age_ms=` — like phase 2): a chunk newly written between
    // scan and DELETE (re-put of the same content, TOCTOU see module
    // docs) survives; parts rejected as too fresh are fetched by the
    // orphan GC at a later tick (the row is then already gone).
    for (row_key, row) in &expired {
        for part in &row.parts {
            if part.len == 0 {
                continue; // Empty part: no chunk.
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
                    // The grace at the place rejected: too fresh
                    // (re-put?) — stays, the orphan GC fetches it
                    // later.
                    Ok(false) => tracing::debug!(
                        "chunk-gc: session part chunk {hex} at {addr}: too fresh for the grace — stays"
                    ),
                    Err(e) => {
                        tracing::warn!("chunk-gc: session part chunk {hex} at {addr}: {e}")
                    }
                }
            }
        }
        match delete_sm_row(deps.meta, row_key).await {
            Ok(()) => {
                rep.sessions_expired += 1;
                // Task 6 (Plan 5): evict the node-local lock entry of
                // the session too (holder protection sits in the
                // eviction itself).
                if let Some(hook) = deps.on_session_reaped {
                    hook(row_key);
                }
            }
            Err(e) => tracing::warn!(
                "chunk-gc: session row {}: {e} (next tick)",
                String::from_utf8_lossy(row_key)
            ),
        }
    }
    // Completed residues (row deletion after the register commit
    // failed): only the row — the parts: the object references them.
    for row_key in &completed_expired {
        match delete_sm_row(deps.meta, row_key).await {
            Ok(()) => {
                rep.sessions_expired += 1;
                if let Some(hook) = deps.on_session_reaped {
                    hook(row_key);
                }
            }
            Err(e) => tracing::warn!(
                "chunk-gc: completed session row {}: {e} (next tick)",
                String::from_utf8_lossy(row_key)
            ),
        }
    }

    // Phase 2, step 1: collect inventories + carrier map (Task 4:
    // the ownership reclamation needs the knowledge who carries the
    // referenced chunk in THIS pass — verified carriers instead of
    // owner proxy). A successful inventory proves: the node was
    // reachable and carried the chunk.
    let mut scanned: Vec<(String, Vec<ChunkStatWire>)> = Vec::new();
    let mut carriers: HashMap<String, HashSet<String>> = HashMap::new();
    for addr in &data_addrs {
        let stats = match fetch_inventory_stats(deps.meta.raft_client(), addr).await {
            Ok(stats) => stats,
            Err(e) => {
                // Unreachable node: skipped (its inventory is
                // unreadable); the rest keeps running.
                // For the ownership rule it is NOT a carrier (it did
                // not report its inventory) — fail-closed direction.
                tracing::warn!("chunk-gc: inventory of {addr} unreachable — node skipped: {e}");
                continue;
            }
        };
        // Carrier map only for referenced hashes (the reclamation
        // affects only them; the orphan path needs no carriers).
        for stat in &stats {
            if referenced.contains(&stat.hash) {
                carriers
                    .entry(stat.hash.clone())
                    .or_default()
                    .insert(addr.clone());
            }
        }
        scanned.push((addr.clone(), stats));
    }
    let ownership = OwnershipModel {
        owner_addrs,
        ownerless,
        carriers,
    };

    // Phase 2, step 2: per node inventory -> unreferenced, ripe
    // chunks (orphan path) + ownership reclamation of referenced
    // non-owner copies (Task 4). Grace at the place via
    // `?max_age_ms=`.
    for (addr, stats) in &scanned {
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &ownership, addr, stats, deps.grace, now_ms);
        rep.kept_referenced += kept_ref;
        rep.kept_fresh += kept_fresh;
        for (hash, size) in doomed {
            match delete_chunk(deps.meta.raft_client(), addr, &hash, deps.grace).await {
                Ok(true) => {
                    rep.deleted += 1;
                    rep.bytes_freed += size;
                    if referenced.contains(&hash) {
                        // Referenced + doomed = ownership reclamation
                        // (the orphan path deletes only unreferenced).
                        rep.ownership_reclaimed += 1;
                    }
                }
                // The grace at the place rejected: between inventory
                // scan and DELETE the chunk was newly written
                // (re-put) — it is alive and stays.
                Ok(false) => tracing::debug!(
                    "chunk-gc: {hash} at {addr}: too fresh for the grace (new write?) — stays"
                ),
                Err(e) => tracing::warn!("chunk-gc: DELETE {hash} at {addr}: {e}"),
            }
        }
    }
    rep
}

/// Pure decision (unit-test foundation, pattern `Planner::plan_split`):
/// from one inventory scan of a data node + reference set +
/// ownership model + grace -> which chunks this pass may delete.
///
/// Two paths:
/// - Orphan path (unchanged since Task 7): an UNREFERENCED chunk
///   falls once its age reaches the grace; younger stays (in-flight
///   protection).
/// - Ownership reclamation (Task 4): a REFERENCED chunk falls on
///   a non-owner node if [`OwnershipModel::can_reclaim`] fulfills the
///   safety rule and the age reaches the grace. The reference scan
///   stays first (Ledger H1): referenced + no rule fulfilled ->
///   stays.
fn plan_deletions(
    referenced: &HashSet<String>,
    ownership: &OwnershipModel,
    node_addr: &str,
    stats: &[ChunkStatWire],
    grace: Duration,
    now_ms: u64,
) -> (Vec<(String, u64)>, usize, usize) {
    let grace_ms = grace.as_millis().min(u64::MAX as u128) as u64;
    let mut doomed = Vec::new();
    let mut kept_referenced = 0usize;
    let mut kept_fresh = 0usize;
    for stat in stats {
        let ripe = now_ms.saturating_sub(stat.mtime_ms) >= grace_ms;
        if !referenced.contains(&stat.hash) {
            if ripe {
                doomed.push((stat.hash.clone(), stat.size));
            } else {
                kept_fresh += 1;
            }
            continue;
        }
        if ripe && ownership.can_reclaim(&stat.hash, node_addr) {
            doomed.push((stat.hash.clone(), stat.size));
        } else {
            kept_referenced += 1;
        }
    }
    (doomed, kept_referenced, kept_fresh)
}

/// All rows (key, value) of a shard group — local if this node
/// leads the group (linearizable direct read of the own applied
/// state), otherwise via the G1 leader route `/raft/{g}/list` (pages
/// of `SCAN_PAGE`, cursor `start_after`; a 503 follower or a dead
/// address -> next replica address). All fail -> `Err`: the pass
/// aborts fail-closed, an incomplete reference set never deletes.
/// pub (Task 14): the rebuild coordinator reuses the same register
/// scan over all shard groups (its policy is fail-open — detection is
/// non-destructive, see rebuild.rs).
pub async fn scan_group_rows(
    meta: &MetaService,
    shard: &ShardWire,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    // Local path: only as confirmed leader — a follower would leave
    // its applied state behind the leader (a fresh register commit
    // must never be invisible).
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

    // Remote path: leader discovery via the replica addresses (pattern
    // `fetch_leader_stats`, runtime) — the G1 route confirms the
    // leadership itself (`ensure_linearizable`; a follower answers
    // 503).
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
                // 503 (follower/no leader), 404 (not locally
                // replicated), ...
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
                break; // short page: scan done.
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
        "group {:?}: no reachable leader via {:?}",
        shard.id, addrs
    ))
}

/// Loads the manifest chunk for `manifest_hash` from the first data
/// node that delivers it — BLAKE3-verified against the declared hash
/// (integrity contract design.md:81: a chunk that does not match the
/// hash never delivers; a corrupt copy on node A would otherwise count
/// like a correct manifest). Parsed strictly; no node -> `Err` (the
/// pass aborts fail-closed). pub (Task 14): the rebuild coordinator
/// reads manifests content-addressed via the same route — deliberately
/// NOT via the placement (manifest_chunk_key): on membership drift
/// between write and read the placement could scatter (Ledger H4) and
/// the manifest become "invisible" — a surviving carrier always
/// delivers it.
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
    Err(format!("manifest {hex} at no data node"))
}

/// Inventory scan of a data node (T2 sister route, G1 via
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
        .map_err(|e| format!("{addr}: response unreadable: {e}"))
}

/// Task-7 deletion with grace at the place: `DELETE /v1/data/chunk/
/// {hash}?max_age_ms=<grace>` — the data node checks the mtime window
/// AT DELETION (TOCTOU closure, see module docs). Return `true` =
/// really deleted; `false` = rejected as too fresh (or missing).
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
        .map_err(|e| format!("{addr}: response unreadable: {e}"))?;
    Ok(body["deleted"].as_bool().unwrap_or(false))
}

/// Addresses of all data nodes from the committed member list
/// (deduplicated, empty addresses dropped). Chunks lie only on
/// nodes with `data_weight > 0`, but even a weight-0 node can hold
/// old stock — the sweep visits ALL members (an unreachable one is
/// skipped individually). pub (Task 14): the rebuild coordinator fills
/// the same list for `fetch_manifest`.
pub fn data_node_addrs(map: &ShardMap) -> Vec<String> {
    let mut addrs: Vec<String> = Vec::new();
    for peer in map.members.values() {
        if !peer.addr.is_empty() && !addrs.contains(&peer.addr) {
            addrs.push(peer.addr.clone());
        }
    }
    addrs
}

/// Address of an owner from the committed member list — the
/// session part chunks lie at their held owners (E13); the
/// map key is the 32-digit hex node ID.
fn member_addr(map: &ShardMap, id: NodeId) -> Option<&str> {
    let hex: String = id.0.iter().map(|b| format!("{b:02x}")).collect();
    map.members
        .get(&hex)
        .map(|p| p.addr.as_str())
        .filter(|a| !a.is_empty())
}

/// Idempotent row-delete commit for the session sweep (Task 12):
/// route -> pinned group -> `client_write` with deadline. No
/// all-applied ack: the next tick scans linearizable (ReadIndex) —
/// a committed deleter is never visible again; apply lag only delays
/// the retry by one tick.
async fn delete_sm_row(meta: &MetaService, key: &[u8]) -> Result<(), String> {
    let gid = meta
        .route(key)
        .ok_or_else(|| "no shard for the row (map empty?)".to_string())?;
    let raft = meta
        .pinned_group(gid)
        .await
        .ok_or_else(|| format!("meta group {gid:?} is not locally replicated"))?;
    tokio::time::timeout(
        Duration::from_secs(2),
        raft.client_write(MetaCmd::Delete { key: key.to_vec() }),
    )
    .await
    .map_err(|_| "write ack timeout".to_string())?
    .map_err(|e| format!("client_write: {e}"))?;
    Ok(())
}

/// Pure decision (unit-test foundation, pattern `plan_deletions`): a
/// session row is ripe when its age (now - created_at_ms) reaches the
/// expiry deadline. Deadline 0: EVERY row is ripe (e2e seam); a clock
/// before the epoch saturates the age to 0 -> ripe (deleting direction,
/// like `epoch_now_ms`).
fn session_expired(created_at_ms: u64, now_ms: u64, age: Duration) -> bool {
    let age_ms = age.as_millis().min(u64::MAX as u128) as u64;
    now_ms.saturating_sub(created_at_ms) >= age_ms
}

/// 64-digit lowercase hex — the form of the T2 routes (reference
/// set and inventory hashes compare directly as strings).
fn hex32(hash: &[u8; 32]) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

/// Now as milliseconds since the epoch; a clock before the epoch
/// counts as u64::MAX (then EVERY file is "old enough" — for the grace
/// the deleting, never the sparing direction).
fn epoch_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::{EcDescriptor, ShardRef};
    use nodaric_config::PeerWire;

    fn stat(hex: &str, size: u64, mtime_ms: u64) -> ChunkStatWire {
        ChunkStatWire {
            hash: hex.to_string(),
            size,
            mtime_ms,
        }
    }

    /// Brief Step 1: a referenced chunk always survives — even if
    /// it is ancient (the reference argument beats the grace).
    #[test]
    fn referenced_survives() {
        let hex = "ab".repeat(32);
        let referenced = HashSet::from([hex.clone()]);
        let stats = [stat(&hex, 10, 0)]; // Mtime 0 = "oldest" case.
        let (doomed, kept_ref, kept_fresh) = plan_deletions(
            &referenced,
            &OwnershipModel::default(),
            "n:1",
            &stats,
            Duration::from_secs(3600),
            u64::MAX,
        );
        assert!(doomed.is_empty(), "referenced always stays");
        assert_eq!(kept_ref, 1);
        assert_eq!(kept_fresh, 0);
    }

    /// Brief Step 1: an unreferenced chunk falls once its age
    /// reaches the grace (3600 s exactly = ripe; 3599 s = not yet).
    #[test]
    fn unreferenced_after_grace_deleted() {
        let hex = "cd".repeat(32);
        let referenced = HashSet::new();
        let grace = Duration::from_secs(3600);
        // Age exactly 3600 s -> ripe.
        let stats = [stat(&hex, 7, 1_000)];
        let (doomed, kept_ref, kept_fresh) = plan_deletions(
            &referenced,
            &OwnershipModel::default(),
            "n:1",
            &stats,
            grace,
            1_000 + 3_600_000,
        );
        assert_eq!(doomed, vec![(hex.clone(), 7)], "ripe after grace");
        assert_eq!((kept_ref, kept_fresh), (0, 0));
        // Age 3599 s -> not yet ripe.
        let (doomed, _, kept_fresh) = plan_deletions(
            &referenced,
            &OwnershipModel::default(),
            "n:1",
            &stats,
            grace,
            1_000 + 3_599_000,
        );
        assert!(doomed.is_empty(), "3599 s < 3600 s grace");
        assert_eq!(kept_fresh, 1);
    }

    /// Brief Step 1: a fresh chunk (in-flight protection) stays —
    /// unreferenced, but younger than the grace.
    #[test]
    fn fresh_chunk_kept() {
        let hex = "ef".repeat(32);
        let referenced = HashSet::new();
        let stats = [stat(&hex, 3, 5_000)];
        let (doomed, kept_ref, kept_fresh) = plan_deletions(
            &referenced,
            &OwnershipModel::default(),
            "n:1",
            &stats,
            Duration::from_secs(3600),
            6_000,
        );
        assert!(doomed.is_empty(), "1 s old < 3600 s grace");
        assert_eq!(kept_fresh, 1);
        assert_eq!(kept_ref, 0);
        // Future mtime (clock skew): age saturates to 0 -> stays.
        let (doomed, _, kept_fresh) = plan_deletions(
            &referenced,
            &OwnershipModel::default(),
            "n:1",
            &stats,
            Duration::from_secs(3600),
            1_000,
        );
        assert!(doomed.is_empty());
        assert_eq!(kept_fresh, 1);
    }

    /// Grace seam: `Duration::ZERO` (e2e test seam) makes EVERY
    /// unreferenced chunk fall — fresh like old.
    #[test]
    fn grace_null_seam_drops_everything() {
        let referenced = HashSet::from(["aa".repeat(32)]);
        let stats = [
            stat(&"aa".repeat(32), 1, u64::MAX), // "future" + referenced.
            stat(&"bb".repeat(32), 2, u64::MAX), // fresh orphan.
            stat(&"cc".repeat(32), 3, 0),        // old orphan.
        ];
        let (doomed, kept_ref, kept_fresh) = plan_deletions(
            &referenced,
            &OwnershipModel::default(),
            "n:1",
            &stats,
            Duration::ZERO,
            u64::MAX,
        );
        assert_eq!(kept_ref, 1, "referenced stays even at grace 0");
        assert_eq!(kept_fresh, 0, "grace 0: nothing stays fresh");
        let doomed_hashes: Vec<String> = doomed.iter().map(|(h, _)| h.clone()).collect();
        assert_eq!(doomed_hashes, vec!["bb".repeat(32), "cc".repeat(32)]);
    }

    // -------------------------------------------------------------------------
    // Task 4 (Plan 5, class 4): ownership reclamation of referenced
    // copies.
    // -------------------------------------------------------------------------

    fn model_with(
        owners: &[(&str, &[&str])],
        ownerless: &[&str],
        carriers: &[(&str, &[&str])],
    ) -> OwnershipModel {
        let mut owner_addrs: HashMap<String, HashSet<String>> = HashMap::new();
        for (hex, addrs) in owners {
            owner_addrs.insert(
                (*hex).to_string(),
                addrs.iter().map(|a| a.to_string()).collect(),
            );
        }
        let mut carriers_map: HashMap<String, HashSet<String>> = HashMap::new();
        for (hex, addrs) in carriers {
            carriers_map.insert(
                (*hex).to_string(),
                addrs.iter().map(|a| a.to_string()).collect(),
            );
        }
        OwnershipModel {
            owner_addrs,
            ownerless: ownerless.iter().map(|h| h.to_string()).collect(),
            carriers: carriers_map,
        }
    }

    /// Class 4: a non-owner copy on a node the referencing entry
    /// does not list falls after grace — under the safety rule
    /// (verified carrier: a committed owner carried the chunk in the
    /// same pass).
    #[test]
    fn non_owner_copy_drops_after_grace() {
        let hex = "11".repeat(32);
        let referenced = HashSet::from([hex.clone()]);
        let stats = [stat(&hex, 7, 0)]; // Mtime 0 = ancient.
        let grace = Duration::from_secs(3600);
        let model = model_with(&[(&hex, &["b:1"])], &[], &[(&hex, &["b:1", "n:1"])]);
        // On n:1 (non-owner, carrier b:1 verified): falls.
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &model, "n:1", &stats, grace, u64::MAX);
        assert_eq!(doomed, vec![(hex.clone(), 7)], "non-owner copy falls");
        assert_eq!((kept_ref, kept_fresh), (0, 0));
        // On b:1 (owner copy): always stays (reference scan has
        // priority).
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "b:1", &stats, grace, u64::MAX);
        assert!(doomed.is_empty(), "owner copy always stays");
        assert_eq!(kept_ref, 1);
        // Fresh non-owner copy: grace stays mandatory (rule (d)).
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &model, "n:1", &stats, grace, 1_000);
        assert!(doomed.is_empty(), "fresh copy: grace protects");
        assert_eq!((kept_ref, kept_fresh), (1, 0));
    }

    /// SAFETY test (mandatory): the owner set of a chunk lives only
    /// on dead/non-committed nodes — NO delete proposal (the last
    /// reachable copy is protected). Forms:
    /// (1) no owner is committed (empty owner address set);
    /// (2) committed owners named, but none carries in the pass (no
    ///     verified carrier — the swept node holds the last
    ///     physical copy);
    /// (3) ownerless reference: the manifest chunk is probed by the
    ///     read path over all nodes (every copy a living carrier);
    ///     `prev` stays a deliberate conservative parking (V2 chain
    ///     invariant) — neither form may fall;
    /// (4) no owner relation at all: fail-closed stay.
    #[test]
    fn safety_without_verified_carrier_no_delete() {
        let hex = "22".repeat(32);
        let referenced = HashSet::from([hex.clone()]);
        let stats = [stat(&hex, 3, 0)];
        let grace = Duration::from_secs(3600);
        // (1) Owner set only on dead/non-committed nodes.
        let model = model_with(&[(&hex, &[] as &[&str])], &[], &[(&hex, &["n:1"])]);
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "n:1", &stats, grace, u64::MAX);
        assert!(doomed.is_empty(), "no committed owner -> stays");
        assert_eq!(kept_ref, 1);
        // (2) Owner committed, but no carrier in the pass (they do
        //     not carry).
        let model = model_with(&[(&hex, &["b:1"])], &[], &[(&hex, &["n:1"])]);
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "n:1", &stats, grace, u64::MAX);
        assert!(doomed.is_empty(), "no verified carrier -> stays");
        assert_eq!(kept_ref, 1);
        // (3) Ownerless reference always stays (reference scan
        //     priority).
        let model = model_with(&[], &[&hex], &[(&hex, &["n:1"])]);
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "n:1", &stats, grace, u64::MAX);
        assert!(doomed.is_empty(), "ownerless reference always stays");
        assert_eq!(kept_ref, 1);
        // (4) No owner relation at all (e.g. session-only): stay.
        let model = model_with(&[], &[], &[(&hex, &["n:1"])]);
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "n:1", &stats, grace, u64::MAX);
        assert!(doomed.is_empty(), "no owner relation -> stays");
        assert_eq!(kept_ref, 1);
    }

    /// Rebuild interaction: migration V2 pending — the old owner
    /// stands UNTIL the commit in the owner set (its copy is an owner
    /// copy -> stays); the fresh target copy of the worker the grace
    /// holds. After the commit (owner set without old owner, target
    /// as owner) the old-owner copy falls after grace — the class-4
    /// proof.
    #[test]
    fn rebuild_migration_v2_protects_until_commit() {
        let hex = "33".repeat(32);
        let referenced = HashSet::from([hex.clone()]);
        let stats_old = [stat(&hex, 9, 0)]; // old-owner copy: ancient.
        let stats_fresh = [stat(&hex, 9, u64::MAX - 1_000)]; // worker copy: fresh.
        let grace = Duration::from_secs(3600);
        // Before the commit: owner = {a, b, c} (committed); target d
        // has the fresh copy (worker writes, migration still running).
        let carriers = ["a:1", "b:1", "c:1", "d:1"];
        let model = model_with(&[(&hex, &["a:1", "b:1", "c:1"])], &[], &[(&hex, &carriers)]);
        // Old owner a: owner copy until the commit -> stays.
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "a:1", &stats_old, grace, u64::MAX);
        assert!(doomed.is_empty(), "owner until the commit");
        assert_eq!(kept_ref, 1);
        // Target d: non-owner, but fresh -> grace stays mandatory.
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "d:1", &stats_fresh, grace, u64::MAX);
        assert!(doomed.is_empty(), "fresh target copy: grace");
        assert_eq!(kept_ref, 1);
        // After the commit: owner = {b, c, d} (a out, d in).
        let model_v2 = model_with(&[(&hex, &["b:1", "c:1", "d:1"])], &[], &[(&hex, &carriers)]);
        // Old owner a: no owner anymore, verified carrier (b carries)
        // -> falls after grace (class 4 collected).
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model_v2, "a:1", &stats_old, grace, u64::MAX);
        assert_eq!(
            doomed,
            vec![(hex.clone(), 9)],
            "old-owner copy falls after commit"
        );
        assert_eq!(kept_ref, 0);
        // Target d: now owner -> stays.
        let (doomed, _, _) =
            plan_deletions(&referenced, &model_v2, "d:1", &stats_fresh, grace, u64::MAX);
        assert!(doomed.is_empty(), "new owner stays");
    }

    /// Task 4: living upload session parts count with their part
    /// owners (union in phase 1) — a copy on a part owner is an
    /// owner copy ("a running upload loses no parts"); a
    /// non-owner copy falls only with verified carrier, like for
    /// manifest entries.
    #[test]
    fn session_part_owner_protects_in_flight_copies() {
        let hex = "44".repeat(32);
        let referenced = HashSet::from([hex.clone()]);
        let stats = [stat(&hex, 5, 0)];
        let grace = Duration::from_secs(3600);
        let model = model_with(&[(&hex, &["x:1"])], &[], &[(&hex, &["x:1", "y:1"])]);
        // Part owner x: stays.
        let (doomed, kept_ref, _) =
            plan_deletions(&referenced, &model, "x:1", &stats, grace, u64::MAX);
        assert!(doomed.is_empty(), "part-owner copy stays");
        assert_eq!(kept_ref, 1);
        // Non-owner y: falls (carrier x verified).
        let (doomed, _, _) = plan_deletions(&referenced, &model, "y:1", &stats, grace, u64::MAX);
        assert_eq!(doomed, vec![(hex, 5)]);
    }

    /// Task 12: session expiry — ripe when the age reaches the
    /// deadline (86400 s exactly = ripe, 86399 s = not); deadline 0
    /// (e2e seam) makes EVERY row fall; a created_at in the future
    /// (clock skew) saturates the age to 0 -> NOT ripe (sparing
    /// direction — a young session must never fall early).
    #[test]
    fn session_expiry_ripeness_limits() {
        let age = Duration::from_secs(86400);
        assert!(
            !session_expired(1_000, 1_000 + 86_399_000, age),
            "1 s too early"
        );
        assert!(
            session_expired(1_000, 1_000 + 86_400_000, age),
            "exactly ripe"
        );
        assert!(session_expired(1_000, 1_000_000, Duration::ZERO), "seam 0");
        assert!(
            !session_expired(u64::MAX, 0, age),
            "clock skew (created in the future): age 0 -> stays"
        );
    }
    // -------------------------------------------------------------------------
    // Task 5 (Plan 5): GC-freezer escalation — health state of the
    // sweep.
    // -------------------------------------------------------------------------

    /// Abort report like `orphan_sweep` returns on a fail-closed
    /// abort (null deletions + abort reason).
    fn aborted_report(cause: GcAbortCause, error: &str) -> SweepReport {
        SweepReport {
            aborted: Some(GcAbort {
                cause,
                error: error.to_string(),
            }),
            ..Default::default()
        }
    }

    /// Task 5: N consecutive abort passes count up per cause
    /// class; a pass of another cause does NOT reset the counter of
    /// the other (only a successful pass resets everything) —
    /// otherwise a cause change would let a permanently freezing
    /// freezer run under the threshold.
    #[test]
    fn gc_health_counts_aborts_per_cause() {
        let mut h = GcHealth::default();
        let err_a = "manifest aa at no data node";
        h.record_pass(&aborted_report(GcAbortCause::ManifestMissing, err_a), 1_000);
        h.record_pass(&aborted_report(GcAbortCause::ManifestMissing, err_a), 2_000);
        assert_eq!(
            h.consecutive_failures.get(&GcAbortCause::ManifestMissing),
            Some(&2),
            "two freezer aborts count"
        );
        assert_eq!(h.last_error.as_deref(), Some(err_a));
        // Other cause: counts separately, the state of the first
        // stays.
        let err_b = "group 7: no reachable leader";
        h.record_pass(&aborted_report(GcAbortCause::RegisterScan, err_b), 3_000);
        assert_eq!(
            h.consecutive_failures.get(&GcAbortCause::RegisterScan),
            Some(&1)
        );
        assert_eq!(
            h.consecutive_failures.get(&GcAbortCause::ManifestMissing),
            Some(&2),
            "cause change does not reset the other counter"
        );
        assert_eq!(
            h.last_error.as_deref(),
            Some(err_b),
            "last_error = the last abort"
        );
        // A completed pass (no abort) resets ALL counters and
        // sets the success timestamp; last_error stays as history.
        h.record_pass(&SweepReport::default(), 4_000);
        assert!(
            h.consecutive_failures.is_empty(),
            "success resets all counters"
        );
        assert_eq!(h.last_success_ms, Some(4_000));
        assert_eq!(h.last_error.as_deref(), Some(err_b));
    }

    /// Task 5: frozen threshold — below it the state stays healthy
    /// (a transient outlier, e.g. leadership change, does not
    /// escalate), from the threshold on frozen; a successful pass
    /// levers frozen out again.
    #[test]
    fn gc_health_frozen_threshold() {
        let mut h = GcHealth::default();
        for i in 0..GC_FROZEN_AFTER - 1 {
            h.record_pass(&aborted_report(GcAbortCause::ManifestMissing, "x"), i);
            assert!(!h.is_frozen(), "{i} abort(s): still healthy");
        }
        h.record_pass(
            &aborted_report(GcAbortCause::ManifestMissing, "x"),
            GC_FROZEN_AFTER,
        );
        assert!(
            h.is_frozen(),
            "{GC_FROZEN_AFTER} consecutive aborts: frozen"
        );
        // Recovery: a successful pass resets -> no longer frozen.
        h.record_pass(&SweepReport::default(), GC_FROZEN_AFTER + 1);
        assert!(!h.is_frozen());
    }

    // -------------------------------------------------------------------------
    // Task 10 (ec-hybrid plan): GC-EC integration — the reference scan
    // protects the shard chunks of EC entries. entry.hash of an EC entry
    // is the fragment BLAKE3, NOT a stored chunk (the k+m shards are,
    // each under its own hash) — without the marking the shards look
    // unreferenced and fall after the grace (live EC objects corrupt).
    // -------------------------------------------------------------------------

    /// One committed member of the test map (address resolves via
    /// `member_addr` like in the sweep).
    fn peer(node_id_hex: &str, addr: &str) -> PeerWire {
        PeerWire {
            node_id: node_id_hex.to_string(),
            public_key: String::new(),
            addr: addr.to_string(),
            metadata_weight: 1,
            data_weight: 1,
            generation: 1,
        }
    }

    /// Test map: three committed members (node IDs 01/02/03 -> a:1,
    /// b:1, c:1).
    fn test_map() -> ShardMap {
        let mut members = BTreeMap::new();
        members.insert("01".repeat(16), peer(&"01".repeat(16), "a:1"));
        members.insert("02".repeat(16), peer(&"02".repeat(16), "b:1"));
        members.insert("03".repeat(16), peer(&"03".repeat(16), "c:1"));
        ShardMap {
            members,
            ..Default::default()
        }
    }

    /// EC(2,1) entry: fragment hash aa.. (NOT a stored chunk), shards
    /// b1/b2/b3 owned by nodes 01/02/03 (a:1/b:1/c:1).
    fn ec_entry() -> ManifestEntry {
        ManifestEntry {
            offset: 0,
            len: 3,
            hash: [0xaa; 32],
            owners: vec![NodeId([1; 16]), NodeId([2; 16]), NodeId([3; 16])],
            ec: Some(EcDescriptor {
                k: 2,
                m: 1,
                shards: vec![
                    ShardRef {
                        hash: [0xb1; 32],
                        owner: NodeId([1; 16]),
                    },
                    ShardRef {
                        hash: [0xb2; 32],
                        owner: NodeId([2; 16]),
                    },
                    ShardRef {
                        hash: [0xb3; 32],
                        owner: NodeId([3; 16]),
                    },
                ],
            }),
        }
    }

    /// Task 10 (data-loss critical): the reference scan marks EVERY
    /// shard hash of an EC entry (not just the first) — the shards are
    /// the stored chunks. On each owner node the shard survives even
    /// when ancient (the reference argument beats the grace); the shard
    /// owners feed the ownership model like entry owners: a non-owner
    /// copy falls under the safety rule (verified carrier), an owner
    /// copy never. A plain entry marks exactly as before.
    #[test]
    fn gc_keeps_ec_shard_chunks() {
        let entry = ec_entry();
        let map = test_map();
        let mut referenced = HashSet::new();
        let mut owner_addrs = HashMap::new();
        mark_entry_refs(&entry, &map, &mut referenced, &mut owner_addrs);

        // Every shard hash is marked + the fragment hash stays marked
        // (mirrors the existing entry handling).
        let frag = hex32(&[0xaa; 32]);
        let shards = [
            hex32(&[0xb1; 32]),
            hex32(&[0xb2; 32]),
            hex32(&[0xb3; 32]),
        ];
        for h in [&frag, &shards[0], &shards[1], &shards[2]] {
            assert!(referenced.contains(h), "reference scan marks {h}");
        }

        // Carrier map: a/b/c carry their shard in this pass.
        let mut carriers: HashMap<String, HashSet<String>> = HashMap::new();
        for (i, h) in shards.iter().enumerate() {
            let addr = ["a:1", "b:1", "c:1"][i];
            carriers.insert(h.clone(), HashSet::from([addr.to_string()]));
        }
        let ownership = OwnershipModel {
            owner_addrs,
            ownerless: HashSet::new(),
            carriers,
        };
        let grace = Duration::from_secs(3600);

        // On each shard's owner node: referenced + ancient -> stays.
        // (The bug: without the shard marking these are unreferenced
        // orphans and fall after the grace.)
        for (node, h) in [("a:1", &shards[0]), ("b:1", &shards[1]), ("c:1", &shards[2])] {
            let stats = [stat(h, 3, 0)];
            let (doomed, kept_ref, kept_fresh) =
                plan_deletions(&referenced, &ownership, node, &stats, grace, u64::MAX);
            assert!(doomed.is_empty(), "shard {h} on its owner stays");
            assert_eq!((kept_ref, kept_fresh), (1, 0));
        }

        // Shard owners feed can_reclaim: a non-owner copy on d:1
        // (verified carrier a:1) falls after grace — like entry owners.
        let stats = [stat(&shards[0], 3, 0)];
        let (doomed, _, _) =
            plan_deletions(&referenced, &ownership, "d:1", &stats, grace, u64::MAX);
        assert_eq!(
            doomed,
            vec![(shards[0].clone(), 3)],
            "non-owner shard copy reclaims"
        );

        // A plain (non-EC) entry marks exactly as before: entry hash +
        // owners, no shard path.
        let plain = ManifestEntry {
            offset: 0,
            len: 3,
            hash: [0xcc; 32],
            owners: vec![NodeId([1; 16])],
            ec: None,
        };
        let mut referenced2 = HashSet::new();
        let mut owner_addrs2 = HashMap::new();
        mark_entry_refs(&plain, &map, &mut referenced2, &mut owner_addrs2);
        let plain_hex = hex32(&[0xcc; 32]);
        assert!(referenced2.contains(&plain_hex));
        assert_eq!(
            owner_addrs2.get(&plain_hex),
            Some(&HashSet::from(["a:1".to_string()]))
        );
    }

    /// Task 10 flip side (carried from Task 9): an ORPHANED EC shard —
    /// e.g. of an aborted multipart upload, the session row gone and NO
    /// living manifest references the shard — stays unreferenced and
    /// falls after the grace (orphan path). The fix marks only the
    /// shards of LIVING manifests: GC neither over-deletes (live
    /// shards) nor under-deletes (orphaned shards leak space).
    #[test]
    fn gc_collects_orphaned_ec_shard() {
        let entry = ec_entry();
        let map = test_map();
        let mut referenced = HashSet::new();
        let mut owner_addrs = HashMap::new();
        mark_entry_refs(&entry, &map, &mut referenced, &mut owner_addrs);
        let ownership = OwnershipModel {
            owner_addrs,
            ownerless: HashSet::new(),
            carriers: HashMap::new(),
        };

        // The orphan shard (aborted upload): no living reference —
        // the marking of the living entry does not reach it.
        let orphan = hex32(&[0xd4; 32]);
        assert!(
            !referenced.contains(&orphan),
            "orphaned shard stays unreferenced"
        );

        let grace = Duration::from_secs(3600);
        // Ripe orphan -> collected (orphan path, node-independent).
        let stats = [stat(&orphan, 3, 0)];
        let (doomed, kept_ref, kept_fresh) =
            plan_deletions(&referenced, &ownership, "z:1", &stats, grace, u64::MAX);
        assert_eq!(doomed, vec![(orphan.clone(), 3)], "ripe orphan falls");
        assert_eq!((kept_ref, kept_fresh), (0, 0));

        // Young orphan: the grace stays (in-flight protection).
        let (doomed, _, kept_fresh) =
            plan_deletions(&referenced, &ownership, "z:1", &stats, grace, 1_000);
        assert!(doomed.is_empty());
        assert_eq!(kept_fresh, 1);
    }
}
