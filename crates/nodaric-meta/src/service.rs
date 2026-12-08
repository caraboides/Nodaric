//! MetaService: the group lifecycle of the meta shards on one node.
//!
//! After every sync with the committed `ShardMap` (watcher of the node
//! runtime, 2-s polling) exactly one `Raft` group per shard runs, in which
//! this node stands in `replicas` — started, kept or cleanly stopped,
//! idempotent. Log and state machine share the one `meta.redb` of the
//! node (`LogStore`/`MetaStateMachine` group with prefix; isolation proven
//! in T7). The raft routes land under the group key `meta-<u64>` in the
//! shared `RaftHttpState`, which the node mounts on the RPC listener.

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
    #[error("storage error: {0}")]
    Storage(String),
    #[error("raft error: {0}")]
    Raft(String),
}

fn storage_err<E: std::fmt::Display>(e: E) -> MetaError {
    MetaError::Storage(e.to_string())
}

fn raft_err<E: std::fmt::Display>(e: E) -> MetaError {
    MetaError::Raft(e.to_string())
}

/// Group key of a meta shard group on the HTTP transport.
pub fn meta_group_key(id: GroupId) -> String {
    format!("meta-{}", id.0)
}

/// Stats entry of a locally replicated group (`GET /v1/meta/stats`, T12):
/// the SM counters from disk plus the local leadership view. Read without
/// consensus — every replica answers; the poller filters via `is_leader`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStats {
    pub group: GroupId,
    pub size_bytes: u64,
    pub writes_total: u64,
    pub is_leader: bool,
}

/// Response body of the stats route.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsResp {
    pub stats: Vec<GroupStats>,
}

/// One running group handle plus its SM clone: the clone shares mutex,
/// gate and store with the instance and allows SM-near operations
/// (Quiesce, snapshot build), EVEN IF the apply worker is parked — the
/// channel via `Raft::with_state_machine` would hang behind the parked
/// batch (Task 13).
#[derive(Clone)]
pub struct GroupHandle {
    pub raft: Arc<MetaRaft>,
    pub sm: MetaStateMachine,
}

/// Holds all meta raft groups of this node plus their HTTP
/// registrations.
pub struct MetaService {
    node: NodeId,
    self_addr: SocketAddr,
    store: Arc<Store>,
    /// One client pool for all groups (openraft-multi pattern); carries
    /// the G1 secret as header.
    client: reqwest::Client,
    /// Shared (group -> handle) map; the node mounts ONE
    /// `raft_router` from it on the RPC listener.
    http: RaftHttpState,
    groups: tokio::sync::Mutex<BTreeMap<GroupId, GroupHandle>>,
    /// Last synced map — basis for `route` (reads/redirects in T9).
    map: RwLock<ShardMap>,
    /// Groups pre-marked by Task 13 (right split genesis): already
    /// running before the map takes them up (commit is Task 14). The
    /// watcher must not end them as stale during sync_from. Residues
    /// after a crash between prepare and commit are collected as orphans
    /// by Task 15 (spec §5).
    split_pending: tokio::sync::Mutex<std::collections::BTreeSet<GroupId>>,
    /// Test seam (Task 14 e2e): frozen map sync — `sync_from` skips
    /// everything, the node keeps its (then stale) view like a node with
    /// a hanging watcher. Only for the stale-client simulation of the
    /// fencing tests; never set in normal operation.
    map_frozen: AtomicBool,
    /// Task 15 (orphan GC): first sight of every locally hosted group
    /// prefix that is NOT in the committed map. The GC pass collects
    /// such an orphan only after it was observed longer than the grace
    /// period (`grace`) — an unnoticed driver commit within the map
    /// propagation time should not be purged after 2 s.
    orphan_since: tokio::sync::Mutex<BTreeMap<GroupId, Duration>>,
    /// Task 15 (learner GC, review I1): first sight of every learner
    /// `(group, node)` that stood out as "serving no purpose" in a GC
    /// pass. A learner is removed only after grace ripeness — so the
    /// 10-s tick NEVER hits a replace learner running mid catch-up window
    /// (<20 s), because 60 s grace > 20 s catch-up deadline.
    learner_since: tokio::sync::Mutex<BTreeMap<(GroupId, NodeId), Duration>>,
    /// Monotone clock reference (T0) for the GC grace: `clock()` yields
    /// the time elapsed since build; the GC pass carries it as `now`.
    clock_origin: std::time::Instant,
}

/// Configuration of the meta shard groups: same open heartbeat/election
/// timing as `raft_config()` (spec §4), plus UNBOUNDED state machine
/// buffering. Rationale (Task 13): the quiesce gate parks the apply
/// worker. With the default-limited SM command channel (1024) the
/// RaftCore would hang in `send_sm_command` under sustained write load
/// after ~1024 stacked apply commands — and so stop sending heartbeats,
/// lose leadership and violate reads AND abort exactly in the quiesce
/// window. The unbounded buffer decouples the (parked) worker from the
/// core: heartbeats and replication run on during the quiesce, the apply
/// commands stack up in RAM and run in order on release. Only the meta
/// groups are affected — the config group stays at `raft_config()`.
fn meta_raft_config() -> Arc<openraft::Config> {
    Arc::new(
        openraft::Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            max_in_snapshot_log_to_keep: 0,
            enable_unbounded_state_machine_buffer: Some(true),
            // The relaxed applied barrier (above) only works if the core
            // allows it — without this flag openraft degrades it to the
            // standard barrier (applied >= committed), which would hang
            // in the quiesce window (committed overtakes the parked
            // applied point).
            enable_relaxed_read: Some(true),
            ..Default::default()
        }
        .validate()
        .expect("openraft config valid"),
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

    /// Access to the shared route registry (the node hangs the
    /// `raft_router` off it; config and meta groups share it).
    pub fn http_state(&self) -> RaftHttpState {
        self.http.clone()
    }

    /// Owner shard of a key per the last committed map. The node may
    /// not host the group — `group`/`groups` show what runs locally
    /// (T9 forwards to the leader otherwise).
    pub fn route(&self, key: &[u8]) -> Option<GroupId> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shard_for(key)
            .map(|s| s.id)
    }

    /// All shards of the committed map whose range intersects the
    /// encoded area `[start, end)` (empty shard end = +∞) — basis of the
    /// list merge over shard boundaries (Task 10).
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

    /// Locally running group handles (T9: client_write, reads, stats).
    pub async fn group(&self, id: GroupId) -> Option<Arc<MetaRaft>> {
        self.groups.lock().await.get(&id).map(|h| h.raft.clone())
    }

    /// Linearizable single-row read (ReadIndex) for one
    /// object key (Task 13 — read forwarding of the S3 layer): shard,
    /// local group and leadership are checked; a follower or a
    /// dead group is `Err` (the caller forwards to the leader).
    pub async fn linearizable_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let gid = self
            .route(key)
            .ok_or_else(|| "no shard for the key".to_string())?;
        let handle = self
            .pinned_handle(gid)
            .await
            .ok_or_else(|| format!("meta group {gid:?} is not locally replicated"))?;
        handle
            .raft
            .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
            .await
            .map_err(|e| format!("linearizable read: {e}"))?;
        handle
            .sm
            .get(key)
            .map(|v| v.map(|m| m.value))
            .map_err(|e| format!("state machine: {e}"))
    }

    /// Address of the leader of the group that hosts the key
    /// (Task 13 — forward target of the reads; same source as the
    /// merge scan: local leadership view + committed membership).
    /// `None` = no shard/no local group/no leader/no address.
    pub async fn group_leader_addr(&self, key: &[u8]) -> Option<String> {
        let gid = self.route(key)?;
        let raft = self.group(gid).await?;
        let lid = raft.current_leader().await?;
        self.member_addr(lid)
    }

    /// Handle for a fencing target (Task 14): map-known groups like
    /// `group`; a group the map does NOT name, only with
    /// split reservation (genesis of the right group before its map
    /// commit — a pinnin caller with a FRESHER map may be served, an
    /// invented pin finds no handle).
    pub async fn pinned_group(&self, id: GroupId) -> Option<Arc<MetaRaft>> {
        if !self.pinnable(id).await {
            return None;
        }
        self.group(id).await
    }

    /// Handle plus SM clone with the same rules as `pinned_group`.
    pub async fn pinned_handle(&self, id: GroupId) -> Option<GroupHandle> {
        if !self.pinnable(id).await {
            return None;
        }
        self.handle(id).await
    }

    async fn pinnable(&self, id: GroupId) -> bool {
        self.shard(id).is_some() || self.split_pending.lock().await.contains(&id)
    }

    /// Raft handle plus SM clone of a locally running group (Task 13:
    /// quiesce/snapshot without the apply channel).
    pub async fn handle(&self, id: GroupId) -> Option<GroupHandle> {
        self.groups.lock().await.get(&id).cloned()
    }

    /// Shard entry of the last committed map (T9: replica list for the
    /// all-applied ack).
    pub fn shard(&self, id: GroupId) -> Option<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shards
            .get(&id)
            .cloned()
    }

    /// Shard entry the committed map names for a KEY (Task 14
    /// fencing: counterpart to `shard(gid)` in `check_ownership`).
    pub fn shard_for(&self, key: &[u8]) -> Option<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shard_for(key)
            .cloned()
    }

    /// Test seam (Task 14 e2e): `true` freezes the map sync — the node
    /// keeps routing with its old view, like a node with a hanging
    /// watcher. Only for the stale-client simulation of the fencing.
    pub fn set_map_frozen(&self, frozen: bool) {
        self.map_frozen.store(frozen, Ordering::SeqCst);
    }

    /// Task 14 (commit retry): end the instance of the group AND delete
    /// its redb traces (log, SM rows, log state, marker) — the group
    /// becomes PRISTINE again, so the genesis install of the next
    /// prepare does not run against its own (noop) log history
    /// (T13 finding: an install <= locally committed is ignored).
    /// Group WITHOUT an entry in the COMMITTED config map is
    /// determined (route guard 409 against the config role, T14-review
    /// C1); the route additionally stops the local instance before the
    /// purge.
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
        // The meta rows are exactly the pure group prefix (state_key /
        // marker keys from raftbase/sm.rs).
        for def in [STATE_TABLE, SM_STATE_TABLE] {
            let mut table = tx.open_table(def).map_err(storage_err)?;
            table.remove(&start[..]).map_err(storage_err)?;
        }
        tx.commit().map_err(storage_err)?;
        Ok(())
    }

    /// RPC address of a config member from the synchronized map
    /// (same source as `ConfigRole::nodes()`, watcher view <= 2 s).
    /// Unknown -> None; the caller (T9) treats that as unreachable.
    pub fn member_addr(&self, id: NodeId) -> Option<String> {
        self.map
            .read()
            .expect("MetaService map lock")
            .members
            .values()
            .find(|m| m.node_id == id.to_string())
            .map(|m| m.addr.clone())
    }

    /// The authenticated client (G1 header) — for T9's applied queries
    /// on `/raft/{group}/applied` at all replicas.
    pub fn raft_client(&self) -> &reqwest::Client {
        &self.client
    }

    /// The shared store reference (log + SM) of this node. For the
    /// orphan GC (Task 15), which checks locally present group prefixes
    /// against the committed map and physically deletes orphan rows.
    pub(crate) fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// This node identity (replica membership for the GC).
    pub(crate) fn node(&self) -> NodeId {
        self.node
    }

    /// The tick clock since service start — the GC pass carries it as
    /// `now`.
    pub(crate) fn clock(&self) -> Duration {
        self.clock_origin.elapsed()
    }

    /// Production entry of the GC pass (node runtime, periodic): reads
    /// the AUTHORITATIVE committed map (`ConfigRole::local_shard_map`)
    /// and holds the same role as a re-read before every deletion
    /// (Minor 8). `now` = internal tick clock, `grace` = standard
    /// grace.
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

    /// Test seam (Task 15 e2e): CLEAR the split reservation of a group
    /// without stopping its running instance — represents the crash
    /// point (driver dead, `split_pending` RAM-only lost, right instance
    /// + registry handle + marker remain). Only for GC tests.
    #[cfg(test)]
    pub(crate) async fn forget_split_pending(&self, gid: GroupId) {
        self.split_pending.lock().await.remove(&gid);
    }

    /// Orphan grace accounting: notes the first sight of `gid` and
    /// reports `true` once the group was observed longer than `grace`
    /// as an orphan (locally present, not in the map). Idempotent;
    /// `now` is the tick clock of the caller (tests can force the grace
    /// without sleeping).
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

    /// Reset accounting when a group is legitimately in the map again
    /// (no endless orphan counter).
    pub(crate) async fn orphan_forget(&self, gid: GroupId) {
        self.orphan_since.lock().await.remove(&gid);
    }

    /// Grace ripeness of a learner: reports `true` only AFTER the node
    /// was observed longer than `grace` (>=2 passes) as a surplus learner
    /// of `gid` (I1). First sight counts, removal does not.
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

    /// Narrow the grace table of a group to the learners present NOW:
    /// nodes that were promoted/removed lose their first sight.
    pub(crate) async fn learner_prune(&self, gid: GroupId, alive: &BTreeSet<NodeId>) {
        self.learner_since
            .lock()
            .await
            .retain(|(g, n), _| *g != gid || alive.contains(n));
    }

    pub async fn groups(&self) -> BTreeMap<GroupId, GroupHandle> {
        self.groups.lock().await.clone()
    }

    /// Is the group currently split-reserved (prepare running, commit
    /// pending)? The orphan GC (Task 15) uses it as protection against
    /// a running race with the driver.
    pub(crate) async fn in_split_pending(&self, gid: GroupId) -> bool {
        self.split_pending.lock().await.contains(&gid)
    }

    /// Any group reserved? Global release guard for the
    /// learner-aftercare GC (no learner fiddling while a driver is
    /// on the way — one-flight assumption, ledger rule B).
    pub(crate) async fn any_split_pending(&self) -> bool {
        !self.split_pending.lock().await.is_empty()
    }

    /// Task 15 (residue GC, mother path): deletes the meta rows OF ONE
    /// living group whose keys lie OUTSIDE its committed map range
    /// `[start, end)` — the right-key residue after a split (SM has
    /// no drop mechanism, T13). At most `limit` deletions per call
    /// (bounded pass length). `purge_group` (whole group) stays for the
    /// orphan side; this is the partial-range variant.
    ///
    /// Safety argument (rule A, ledger T14): ONLY meta rows are
    /// deleted. In Plan 2 a meta row is a self-contained metadata record
    /// (no object layer); a write tilled in BOTH children that
    /// disappears here on the NON-owner side (the mother) is still
    /// served by the owner (the right child) — reads route per
    /// the map. Object-layer GC is a Plan-3 topic and hangs on the
    /// LIVE-map owner shard, never on a per-group scan.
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

    /// Local group stats (Task 12): counters from the marker rows (disk,
    /// no raft-queue contact — the stats route never hangs behind a
    /// long apply batch), `is_leader` from the local raft metric.
    /// `filter` = only this group. Storage errors at one group are
    /// skipped with a warning — the route should be able to answer
    /// partially.
    pub async fn stats(&self, filter: Option<GroupId>) -> Vec<GroupStats> {
        let mut out = Vec::new();
        for (gid, handle) in self.groups().await {
            if filter.is_some_and(|f| f != gid) {
                continue;
            }
            let Ok(counters) = read_counters(&self.store, gid) else {
                tracing::warn!("meta-stats: marker row {gid:?} unreadable");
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

    /// Starts/stops groups per the map; idempotent (watcher call every
    /// 2 s). Return = first error; already started groups stay and the
    /// next tick tries the rest.
    pub async fn sync_from(&self, map: &ShardMap) -> Result<(), MetaError> {
        if self.map_frozen.load(Ordering::SeqCst) {
            tracing::debug!("meta-sync: map sync frozen (test-seam) — tick skipped");
            return Ok(());
        }
        *self.map.write().expect("MetaService map lock") = map.clone();
        let desired: BTreeMap<GroupId, &ShardWire> = map
            .shards
            .values()
            .filter(|s| s.replicas.contains(&self.node))
            .map(|s| (s.id, s))
            .collect();
        // Lock order everywhere: split_pending before groups.
        let mut pending = self.split_pending.lock().await;
        let mut groups = self.groups.lock().await;
        let stale: Vec<GroupId> = groups
            .keys()
            .filter(|g| !desired.contains_key(g) && !pending.contains(g))
            .cloned()
            .collect();
        for id in stale {
            if let Some(handle) = groups.remove(&id) {
                // Task 15: the handle is now also taken from the
                // registry (before: dead route leak, parked in Task 8).
                // So `/raft/{g}/applied` reports 404 as soon as the
                // group no longer serves. Orphan LOG-row release stays
                // with the GC (purge_group).
                handle.sm.gate().resume();
                let _ = handle.raft.shutdown().await;
                self.http.unregister(&meta_group_key(id));
                tracing::info!("meta group {id:?} stopped (no longer replicated)");
            }
        }
        // Pre-markings whose map entry is meanwhile committed (T14)
        // fall back — the map now leads the group legitimately.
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
                    tracing::warn!("meta group {id:?} start failed: {e}");
                    if first_err.is_ok() {
                        first_err = Err(e);
                    }
                }
            }
        }
        first_err
    }

    /// Builds the raft instance of a group (log + SM + factory),
    /// registers its routes and returns the handle with SM clone. No
    /// bootstrap — that is taken over by `start_group` (map) or the
    /// split genesis install.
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
        // Bootstrap rule from spec §4 (transferred to shards): only the
        // lowest replica ID founds, and only if the group is
        // uninitialized — double bootstrap is thus excluded.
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

    /// Task 13 (split part A, route `split-start`): start the instance
    /// of the right group WITHOUT `initialize` — the genesis comes from
    /// the snapshot install (its meta row carries membership and
    /// applied point). Idempotent: a running instance stays.
    /// Return `true` = newly started, `false` = already present.
    pub async fn start_group_local(&self, gid: GroupId) -> Result<bool, MetaError> {
        let mut pending = self.split_pending.lock().await;
        let mut groups = self.groups.lock().await;
        if groups.contains_key(&gid) {
            return Ok(false);
        }
        let handle = self.build_group(gid).await?;
        groups.insert(gid, handle);
        // Pre-mark: the right group runs before its map commit — the
        // watcher (sync_from) must not end it as stale (spec §5: the
        // orphan release belongs to Task 15, not the 2-s tick).
        pending.insert(gid);
        Ok(true)
    }

    /// Task 13: cleanly stop the local instance of a group (abort
    /// cleanup). Return `true` = instance existed. The registry handle
    /// is removed with it (Task 15 — the dead-handle leak parked in
    /// Task 8 is thus closed at every stop site). Log/rows stay in
    /// `meta.redb` — their physical release is the job of the orphan GC
    /// (`purge_group`), which deletes the orphan after grace.
    pub async fn stop_group(&self, gid: GroupId) -> bool {
        let mut pending = self.split_pending.lock().await;
        pending.remove(&gid);
        if let Some(handle) = self.groups.lock().await.remove(&gid) {
            handle.sm.gate().resume();
            let _ = handle.raft.shutdown().await;
            // Task 15: take the route from the registry — the leak
            // parked in Task 8 (dead handle after shutdown) is thus
            // closed at every stop site, not only at the physical
            // purge.
            self.http.unregister(&meta_group_key(gid));
            true
        } else {
            false
        }
    }

    /// RPC address of a member: from the committed member register
    /// (PeerWire.addr is the RPC address, one listener for everything);
    /// own node and unknowns fall back to the own bind address.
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

    /// Stop all groups cleanly (node shutdown). Gate OPEN first:
    /// a parked apply worker would otherwise slow down `raft.shutdown`
    /// (it only runs on after the release). The references themselves
    /// (registry, store) fall only with the drop of the service.
    pub async fn shutdown(&self) {
        let drained: BTreeMap<GroupId, GroupHandle> =
            std::mem::take(&mut *self.groups.lock().await);
        for handle in drained.values() {
            handle.sm.gate().resume();
        }
        for (id, handle) in drained {
            if let Err(e) = handle.raft.shutdown().await {
                tracing::debug!("meta group {id:?} shutdown: {e}");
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
    async fn sync_from_starts_throttles_and_stops_groups() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);

        // Foreign replicas: the map knows the shard, but no own
        // group is started.
        let foreign = map_with(Some(shard([nid(8), nid(9), nid(10)])));
        svc.sync_from(&foreign).await.unwrap();
        assert_eq!(
            svc.route(b"key"),
            Some(foreign.shards.keys().next().copied().unwrap())
        );
        assert!(svc.groups().await.is_empty(), "no group without role");

        // Own group: starts, bootstrapped (lowest ID here = me,
        // set three times -> elected majority), keeps running after
        // another sync.
        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let groups = svc.groups().await;
        assert_eq!(groups.len(), 1);
        let handle = groups.values().next().unwrap().clone();
        assert!(
            handle.raft.is_initialized().await.unwrap(),
            "lowest replica ID bootstrapped"
        );
        svc.sync_from(&mine).await.unwrap();
        assert_eq!(svc.groups().await.len(), 1, "idempotent");

        // Shard leaves the map: group cleanly stopped, route empty.
        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(svc.groups().await.is_empty());
        assert_eq!(svc.route(b"key"), None);

        svc.shutdown().await;
    }

    /// Task 12: `stats` reads the counters from the marker rows of the
    /// locally running groups (no consensus needed) and reports
    /// `is_leader` per the local raft metric. Foreign filter IDs answer
    /// empty.
    #[tokio::test]
    async fn stats_reads_marker_and_shows_own_leadership() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        assert!(svc.stats(None).await.is_empty(), "no groups: empty");

        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let gid = mine.shards.values().next().unwrap().id;

        // Single-node founder: leadership after the (short) election.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let got = loop {
            let s = svc.stats(Some(gid)).await;
            if s.iter().any(|g| g.is_leader) || std::time::Instant::now() >= deadline {
                break s;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert_eq!(got.len(), 1, "exactly the filtered group");
        let g = &got[0];
        assert_eq!(g.group, gid);
        assert!(g.is_leader, "founder reports own leadership: {g:?}");
        assert_eq!(
            (g.size_bytes, g.writes_total),
            (0, 0),
            "no data applied yet: zeros from the marker row"
        );
        assert!(svc.stats(Some(GroupId(4242))).await.is_empty());
        svc.shutdown().await;
    }

    /// Task 13: the split reservation protects the right genesis group
    /// from the 2-s watcher (it is NOT yet in the map — commit is
    /// Task 14); `stop_group` lifts the reservation, after that the
    /// stale sweep works again. A committed map entry lifts the
    /// reservation itself.
    #[tokio::test]
    async fn split_reservation_survives_the_watcher() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        let gid = GroupId(999);
        assert!(svc.start_group_local(gid).await.unwrap(), "freshly started");
        assert!(!svc.start_group_local(gid).await.unwrap(), "idempotent");

        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(
            svc.groups().await.contains_key(&gid),
            "reservation survives the tick without map entry"
        );

        svc.stop_group(gid).await;
        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(
            !svc.groups().await.contains_key(&gid),
            "drop lifts the reservation"
        );
        svc.shutdown().await;
    }

    /// Task 13 (mandatory verification, not guessing): the learner
    /// plumbing on a real, leading meta group. openraft 0.10.2
    /// confirms: `add_learner(id, node, blocking=false)` takes a node
    /// in as learner (in `nodes`, without voter config) and answers
    /// after commit of the membership entry — without the learner being
    /// reachable. The pull-back happens via
    /// `change_membership(RemoveNodes(..), retain)`
    /// (no `remove_learner` API in 0.10.2; learner = node outside the
    /// voter configurations, so removing from `nodes` suffices). After
    /// both steps the group stays writable (leader survives).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn learner_add_and_remove_works_on_leading_group() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let gid = mine.shards.values().next().unwrap().id;
        let raft = svc.group(gid).await.unwrap();

        // Wait for leadership (elected; founder campaign after
        // initialize).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while raft.current_leader().await != Some(me) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(raft.current_leader().await, Some(me), "elected one leads");

        let learner = NodeId([0xab; 16]);
        raft.add_learner(
            learner,
            NodeInfo {
                addr: "127.0.0.1:9998".into(),
            },
            false,
        )
        .await
        .expect("add_learner commits non-blocking");

        // The learner lives in the effective membership, but NOT as
        // voter (learner = without ReceiveLogs not in a voter config).
        // The watched metrics lag the committed change: openraft sends
        // them from the runtime task, not from this call — under load
        // that can take a moment. Wait for the new membership to show
        // up (bounded), then assert (same pattern as the leader wait).
        let mut metrics = raft.metrics().borrow_watched().clone();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !metrics
            .membership_config
            .membership()
            .get_node(&learner)
            .is_some()
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            metrics = raft.metrics().borrow_watched().clone();
        }
        let mem = metrics.membership_config.membership();
        assert!(mem.get_node(&learner).is_some(), "learner node accepted");
        assert!(
            !mem.voter_ids().any(|v| v == learner),
            "learner is not a voter"
        );

        // Pull back: `change_membership(RemoveNodes(learner), retain=true)`
        // keeps the voters, removes the learner from `nodes`.
        let mut victims = std::collections::BTreeSet::new();
        victims.insert(learner);
        raft.change_membership(openraft::impls::ChangeMembers::RemoveNodes(victims), true)
            .await
            .expect("remove-learner commits");
        // Same watched-metrics lag as above: wait until the removal
        // shows in the membership, then assert.
        let mut metrics = raft.metrics().borrow_watched().clone();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while metrics
            .membership_config
            .membership()
            .get_node(&learner)
            .is_some()
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            metrics = raft.metrics().borrow_watched().clone();
        }
        let mem = metrics.membership_config.membership();
        assert!(mem.get_node(&learner).is_none(), "learner uptake reverted");
        assert!(
            mem.voter_ids().any(|v| v == me),
            "own voter untouched (retain=true)"
        );

        // Writable after both membership changes.
        raft.client_write(MetaCmd::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        })
        .await
        .expect("leader survives learner-add/-remove");

        svc.shutdown().await;
    }

    /// Task 14: `purge_group` deletes the complete redb trace of one
    /// group (log rows, SM rows, log state, marker) — neighbor groups
    /// stay untouched. Basis of the split-reset: the right genesis
    /// group becomes PRISTINE again, so the re-install after
    /// re-prepare does not run against its own noop history.
    #[tokio::test]
    async fn purge_group_deletes_only_own_traces() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let (gid, neighbor) = (GroupId(500), GroupId(501));
        {
            let tx = store.writer().unwrap();
            {
                let mut log = tx.open_table(LOG_TABLE).unwrap();
                log.insert(&nodaric_store::log_key(gid.0, 3)[..], b"e".as_slice())
                    .unwrap();
                log.insert(&nodaric_store::log_key(neighbor.0, 3)[..], b"n".as_slice())
                    .unwrap();
            }
            {
                let mut sm = tx.open_table(SM_TABLE).unwrap();
                sm.insert(&nodaric_store::group_key(gid.0, b"k")[..], b"v".as_slice())
                    .unwrap();
                sm.insert(
                    &nodaric_store::group_key(neighbor.0, b"k")[..],
                    b"n".as_slice(),
                )
                .unwrap();
            }
            {
                let mut st = tx.open_table(STATE_TABLE).unwrap();
                st.insert(&gid.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
                st.insert(&neighbor.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
            }
            {
                let mut mk = tx.open_table(SM_STATE_TABLE).unwrap();
                mk.insert(&gid.0.to_be_bytes()[..], b"{}".as_slice())
                    .unwrap();
                mk.insert(&neighbor.0.to_be_bytes()[..], b"{}".as_slice())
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
                "purged: data table empty"
            );
        }
        for def in [STATE_TABLE, SM_STATE_TABLE] {
            let t = rx.open_table(def).unwrap();
            assert!(
                t.get(&gid.0.to_be_bytes()[..]).unwrap().is_none(),
                "purged: meta row gone"
            );
        }
        // Neighbor stays complete.
        let log = rx.open_table(LOG_TABLE).unwrap();
        assert!(log
            .get(&nodaric_store::log_key(neighbor.0, 3)[..])
            .unwrap()
            .is_some());
        let sm = rx.open_table(SM_TABLE).unwrap();
        assert!(sm
            .get(&nodaric_store::group_key(neighbor.0, b"k")[..])
            .unwrap()
            .is_some());
    }

    /// Task 14 (e2e seam): frozen sync holds the map view back —
    /// `route` stays on the old state, groups do not start; after
    /// thawing the next tick catches everything up.
    #[tokio::test]
    async fn map_frozen_holds_sync_back() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        let mine = map_with(Some(shard([me, nid(2), nid(3)])));
        svc.set_map_frozen(true);
        svc.sync_from(&mine).await.unwrap();
        assert_eq!(svc.route(b"key"), None, "frozen: map unchanged");
        assert!(svc.groups().await.is_empty(), "frozen: no group");
        svc.set_map_frozen(false);
        svc.sync_from(&mine).await.unwrap();
        assert!(svc.route(b"key").is_some(), "thawed: sync works again");
        svc.shutdown().await;
    }
}
