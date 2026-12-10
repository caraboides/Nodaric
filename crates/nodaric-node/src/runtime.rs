//! Node runtime: listener, join, gossip loops, raft layer.
//!
//! Intervals from the XtreemOS report (D3.2.7): Cyclon shuffle 4.9 s,
//! T-Man 10 s (here: dead check), failure timeout 3 s. With a configured
//! `[raft]` section the consensus layer comes: one config group
//! (`ConfigRole`) and per meta shard one raft group (`MetaService`) on one
//! shared `meta.redb`, everything over the same RPC listener (G1 behind
//! Secret-Header).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodaric_config::planner::{Planner, ShardStats, SplitThresholds};
use nodaric_config::{
    config_group, raft_config, ConfigRaft, ConfigRole, PeerWire, SnapshotData as CfgSnapshot,
    StateMachineStore, TypeConfig as CfgType, HTTP_GROUP,
};
use nodaric_core::config::{DataSection, NodeConfig, RaftSection};
use nodaric_core::identity::NodeIdentity;
use nodaric_data::rebuild::{
    detect_and_enqueue, run_rebuild_pass, RebuildDeps, RebuildQueue, RebuildWorkerDeps,
    REBUILD_MAX_ATTEMPTS, REBUILD_MAX_MIB_PER_S, REBUILD_MAX_PARALLEL, REBUILD_RETRY_BACKOFF,
};
use nodaric_data::ChunkStore;
use nodaric_membership::failure::PeerState;
use nodaric_membership::view::{PeerEntry, ShuffleRequest, ShuffleResponse};
use nodaric_meta::gc_chunks::{orphan_sweep, SweepDeps, ORPHAN_GRACE, UPLOAD_SWEEP_AGE};
use nodaric_meta::{find_leader, meta_group_key, MetaService, SplitDriver, SplitPlan};
use nodaric_raftbase::{
    authenticated_client, GroupId, HttpFactory, LogStore, NodeId as RaftId, NodeInfo,
};
use nodaric_store::Store;
use rand::RngExt;
use tokio::task::JoinHandle;

use crate::composition::{SharedView, ViewStore};
use crate::http::{
    evict_session_lock, rpc_app, set_session_lock_ttl, ui_app, AppState, JoinResponse, RaftView,
};
use crate::ui::auth::{UiLoginRates, UiSessionStore};
use crate::ui::deletes::DeleteRegistry;

pub const CYCLON_INTERVAL: Duration = Duration::from_millis(4900);
pub const DEAD_CHECK_INTERVAL: Duration = Duration::from_secs(10);
pub const PING_INTERVAL: Duration = Duration::from_secs(1);
/// Watcher tick: config map -> MetaService (Plan-2 ruling: poll instead of push).
pub const SHARD_SYNC_INTERVAL: Duration = Duration::from_secs(2);
/// Planner tick (Spec §6): init-shard check on the config leader. No
/// test override needed — the e2e budgets (wait_until) are set for a 10 s tick
/// plus a 2 s watcher.
pub const PLANNER_INTERVAL: Duration = Duration::from_secs(10);
/// Group-GC tick (Task 15): orphan grace + mother residues + learner aftermath.
/// The pass itself is cheap (map compare + bounded deletes); the tick
/// must NOT undercut the 60 s grace in the GC pass (grace is time-based,
/// not tick-driven) — a coarse 10 s tick is enough to remove residues in time, but
/// without a hot loop.
pub const GC_INTERVAL: Duration = Duration::from_secs(10);
/// Chunk-GC tick (Task 7): planner tick — the orphan sweep is cheap at v1 scale
/// (register scan + manifest fetch + inventory per data node), and
/// the 3600 s grace dominates the detection latency by any amount. Runs
/// ONLY on the config leader (leader guard in the tick, like the planner): one
/// reference scan per tick, not one per node.
pub const CHUNK_GC_INTERVAL: Duration = PLANNER_INTERVAL;
/// Rebuild detection tick (Task 14): planner tick — the scan is cheap at
/// v1 scale (register scan over all groups + manifest fetch per
/// object), and detection is idempotent (dedupe over the persisted
/// queue). Runs ONLY on the config leader (leader guard in the tick, like the
/// planner/chunk-GC): one scan per tick, not one per node.
/// Test seam: the constant (pattern PLANNER_INTERVAL/CHUNK_GC_INTERVAL).
/// `[data]` field (Task 18): `rebuild_interval_s`.
pub const REBUILD_INTERVAL: Duration = PLANNER_INTERVAL;
/// Single-request deadline of the stats poll (Task 12): well under the 10 s-
/// tick — a dead shard leader blocks at most its replica-sweep
/// round, never the planner itself.
const STAT_POLL_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("network error: {0}")]
    Io(#[from] std::io::Error),
    #[error("seed set, but no join_token configured")]
    MissingJoinToken,
    #[error("join failed: {0}")]
    Join(String),
    #[error("raft configuration incomplete: {0}")]
    RaftConfig(String),
    #[error("raft layer: {0}")]
    Raft(String),
}

pub struct NodeHandle {
    pub node_id: nodaric_core::identity::NodeId,
    pub rpc_addr: SocketAddr,
    pub ui_addr: SocketAddr,
    /// Dedicated S3 port (Plan 3, Task 10): `None` if no `s3_listen`
    /// is configured. The S3 surface lives ON this port (SigV4 auth,
    /// no G1 secret).
    pub s3_addr: Option<SocketAddr>,
    tasks: Vec<JoinHandle<()>>,
    /// Only with `[raft]`: config role + MetaService on a shared store.
    raft: Option<Arc<RaftPlane>>,
}

impl NodeHandle {
    /// Shuts everything down cleanly: cancel gossip/server tasks, then stop the config group
    /// and all meta groups and release the store file.
    pub async fn shutdown(self) {
        for t in self.tasks {
            t.abort();
        }
        if let Some(plane) = self.raft {
            if let Err(e) = RaftPlane::shutdown(plane).await {
                tracing::warn!("raft layer shutdown: {e}");
            }
        }
    }

    /// Local role of the config group (None without `[raft]`). Seam for tests
    /// and later admin paths: T9-e2e commits a shard by hand with it;
    /// in normal operation the planner (T11) creates the init shard automatically.
    #[doc(hidden)]
    pub fn config_role(&self) -> Option<&ConfigRole> {
        self.raft.as_ref().map(|p| p.role.as_ref())
    }

    /// MetaService reference of this node. Test/admin seam (Task 14): the
    /// fencing e2e paths need access to `set_map_frozen` (stale-map
    /// simulation) and the group handles; normal operation runs over HTTP.
    #[doc(hidden)]
    pub fn meta(&self) -> Option<&MetaService> {
        self.raft.as_ref().map(|p| p.meta.as_ref())
    }

    /// Arc to the MetaService of this node (test seam, Task 5: the
    /// build object-pipeline e2e `WriteDeps{meta, data, ring}`; normal operation
    /// runs over HTTP).
    #[doc(hidden)]
    pub fn meta_arc(&self) -> Option<Arc<MetaService>> {
        self.raft.as_ref().map(|p| p.meta.clone())
    }

    /// Arc to the chunk store of this node (test seam, Task 5: `WriteDeps`
    /// of the pipeline e2e; in normal operation the data routes use the
    /// Store).
    #[doc(hidden)]
    pub fn chunks(&self) -> Option<Arc<ChunkStore>> {
        self.raft.as_ref().map(|p| p.view.chunks.clone())
    }
}

/// Start with a fresh (empty) log ring — for tests and callers that do
/// not need the UI log stream. Production (cli) uses
/// [`start_with_log_ring`] with the ring the capture layer feeds.
pub async fn start(config: NodeConfig) -> Result<NodeHandle, NodeError> {
    start_with_log_ring(config, Arc::new(crate::logring::LogRing::new())).await
}

/// Start with the log ring the tracing capture layer feeds (design
/// 2026-12-09, package C): the UI's Logs endpoint reads it.
pub async fn start_with_log_ring(
    config: NodeConfig,
    log_ring: Arc<crate::logring::LogRing>,
) -> Result<NodeHandle, NodeError> {
    let identity = NodeIdentity::load_or_create(&config.node.identity_path)?;
    let rpc_listener = tokio::net::TcpListener::bind(config.node.listen).await?;
    let ui_listener = tokio::net::TcpListener::bind(config.node.ui_listen).await?;
    // Dedicated S3 listener (Plan 3, Task 10): missing s3_listen = no
    // S3 surface. Fail-fast on bind like the other listeners.
    let s3_listener = match config.node.s3_listen {
        Some(addr) => Some(tokio::net::TcpListener::bind(addr).await?),
        None => None,
    };

    let rpc_addr = rpc_listener.local_addr()?;
    let ui_addr = ui_listener.local_addr()?;
    let s3_addr = s3_listener.as_ref().map(|l| l.local_addr()).transpose()?;
    // Advertise: ports that were actually bound.
    let advertise = {
        let mut a = config.node.advertise_addr;
        if a.port() == 0 {
            a.set_port(rpc_addr.port());
        }
        a
    };

    use base64::Engine;
    // Review-Fix #3: generation = boot time. Restart with new address/weight
    // overwrites the old entry instead of waiting for dead detection.
    let generation = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .max(1);
    let self_entry = PeerEntry {
        node_id: identity.node_id(),
        public_key: base64::engine::general_purpose::STANDARD
            .encode(identity.public_key().as_bytes()),
        addr: advertise,
        weights: config.weights,
        generation,
    };

    let view = Arc::new(SharedView::new(8, self_entry.clone()));
    // [raft] set -> bring up the consensus layer (fail-fast on inconsistent
    // configuration, before traffic is accepted).
    let plane = match config.raft.as_ref() {
        Some(section) => Some(Arc::new(
            RaftPlane::start(
                RaftId::from(identity.node_id()),
                advertise,
                &config,
                section,
            )
            .await?,
        )),
        None => None,
    };
    // Task 16: the rebuild queue is shared with the HTTP side — the
    // telemetry endpoint `/api/v1/rebuild` reads the live state on the coordinator;
    // the coordinator task stays the only writer
    // (single-writer invariant, Task 14). Only with `[raft]`: without
    // config group there is no coordinator.
    let rebuild_queue: Option<Arc<tokio::sync::Mutex<RebuildQueue>>> = plane.as_ref().map(|_| {
        Arc::new(tokio::sync::Mutex::new(RebuildQueue::load(
            config.node.data_dir.join("rebuild-queue.json"),
        )))
    });
    let state = Arc::new(AppState {
        config: config.clone(),
        self_entry: self_entry.clone(),
        view: view.clone(),
        started: Instant::now(),
        raft: plane.as_ref().map(|p| p.view.clone()),
        rebuild_queue: rebuild_queue.clone(),
        ui_sessions: UiSessionStore::default(),
        ui_login_rates: UiLoginRates::default(),
        ui_deletes: DeleteRegistry::default(),
        metrics: Arc::new(nodaric_s3::metrics::MetricsRegistry::new()),
        log_ring,
    });

    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(800))
        .build()
        .map_err(|e| NodeError::Join(e.to_string()))?;

    // join to seeds before the own service accepts traffic.
    if let Some(token) = &config.cluster.join_token {
        for seed in &config.cluster.seed {
            let url = format!("http://{seed}/v1/join");
            let mut last_err = String::from("no attempt");
            for _ in 0..6 {
                match client
                    .post(&url)
                    .json(&serde_json::json!({
                        "token": token,
                        "advertise_addr": self_entry.addr.to_string(),
                        "generation": self_entry.generation,
                    }))
                    .send()
                    .await
                {
                    Ok(res) if res.status().is_success() => {
                        let body: JoinResponse = res
                            .json()
                            .await
                            .map_err(|e| NodeError::Join(e.to_string()))?;
                        view.merge(body.members);
                        last_err.clear();
                        break;
                    }
                    Ok(res) => {
                        return Err(NodeError::Join(format!("seed {seed}: {}", res.status())))
                    }
                    Err(e) => {
                        last_err = e.to_string();
                        tokio::time::sleep(Duration::from_millis(400)).await;
                    }
                }
            }
            if !last_err.is_empty() {
                return Err(NodeError::Join(last_err));
            }
        }
    } else if !config.cluster.seed.is_empty() {
        return Err(NodeError::MissingJoinToken);
    }

    let rpc_app = rpc_app(state.clone()).into_make_service_with_connect_info::<SocketAddr>();
    let ui_app = ui_app(state.clone()).into_make_service_with_connect_info::<SocketAddr>();

    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(async move {
        axum::serve(rpc_listener, rpc_app).await.ok();
    }));
    tasks.push(tokio::spawn(async move {
        axum::serve(ui_listener, ui_app).await.ok();
    }));
    if let Some(listener) = s3_listener {
        // S3 surface (Plan 3, Task 10): the backend needs the
        // [raft] layer (user/bucket register + object register). Without
        // [raft] the router answers 503 on all routes (documented).
        let backend: Option<Arc<dyn nodaric_s3::S3Backend>> = plane.as_ref().map(|p| {
            let role = p.role.clone();
            let meta = p.meta.clone();
            let chunks = p.view.chunks.clone();
            let cluster_id = config.cluster.id.clone();
            let secret_hex = p.view.secret_hex.clone();
            Arc::new(crate::http::S3NodeBackend::new(
                role, meta, chunks, cluster_id, secret_hex,
            )) as Arc<dyn nodaric_s3::S3Backend>
        });
        let app = nodaric_s3::s3_router(backend, state.metrics.clone());
        tasks.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    tasks.push(spawn_shuffle(client.clone(), state.clone()));
    tasks.push(spawn_ping(client.clone(), state.clone()));
    // Rebuild detection (Task 14) needs the gossip view (dead-check
    // seam) — pull out before `state` moves into the dead check.
    let rebuild_view = state.view.clone();
    let rebuild_cluster_id = config.cluster.id.clone();
    tasks.push(spawn_dead_check(client, state));
    if let Some(p) = &plane {
        tasks.push(spawn_config_self_join(
            p.clone(),
            self_entry.clone(),
            config.cluster.join_token.clone(),
        ));
        tasks.push(spawn_config_join_server(p.clone()));
        tasks.push(spawn_shard_watcher(p.clone()));
        tasks.push(spawn_planner(p.clone()));
        tasks.push(spawn_group_gc(p.clone()));
        tasks.push(spawn_chunk_gc(p.clone(), config.data.clone()));
        tasks.push(spawn_rebuild(
            p.clone(),
            rebuild_view,
            rebuild_cluster_id,
            rebuild_queue.expect("[raft] plane -> queue present"),
            config.data.clone(),
        ));
    }

    Ok(NodeHandle {
        node_id: identity.node_id(),
        rpc_addr,
        ui_addr,
        s3_addr,
        tasks,
        raft: plane,
    })
}

fn spawn_shuffle(client: reqwest::Client, state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(CYCLON_INTERVAL);
        loop {
            tick.tick().await;
            let peers: Vec<PeerEntry> = state
                .view
                .snapshot()
                .into_iter()
                .filter(|p| p.node_id != state.self_entry.node_id)
                .collect();
            if peers.is_empty() {
                continue;
            }
            let target = &peers[rand::rng().random_range(0..peers.len())];
            // Review-Fix #4: sample per T-Man ring order (k/2 pred, k/2 succ),
            // so shuffles maintain the neighborhood and not only spread it.
            let mut sample = nodaric_membership::topology::tman_select(
                &state.self_entry.node_id,
                &state.view.snapshot(),
                8,
            );
            sample.retain(|p| p.node_id != target.node_id);
            let req = ShuffleRequest {
                sender: state.self_entry.clone(),
                sample,
            };
            match client
                .post(format!("http://{}/v1/gossip/shuffle", target.addr))
                .json(&req)
                .send()
                .await
            {
                Ok(res) if res.status() == reqwest::StatusCode::FORBIDDEN => {
                    // Awareness lost (e.g. after dead declaration): rejoin normally.
                    rejoin_with_seeds(&client, &state).await;
                }
                Ok(res) => {
                    if let Ok(body) = res.json::<ShuffleResponse>().await {
                        state.view.shuffle_in(target.clone(), body.sample);
                    }
                }
                Err(_) => {
                    state.view.record_failure(target);
                }
            }
        }
    })
}

/// Repeat the join at seeds; uses token and addresses from the configuration.
async fn rejoin_with_seeds(client: &reqwest::Client, state: &AppState) {
    let Some(token) = &state.config.cluster.join_token else {
        return;
    };
    for seed in &state.config.cluster.seed {
        let res = client
            .post(format!("http://{seed}/v1/join"))
            .json(&serde_json::json!({
                "token": token,
                "advertise_addr": state.self_entry.addr.to_string(),
                "generation": state.self_entry.generation,
            }))
            .send()
            .await;
        if let Ok(res) = res {
            if res.status().is_success() {
                if let Ok(body) = res.json::<crate::http::JoinResponse>().await {
                    state.view.merge(body.members);
                }
            }
        }
    }
}

fn spawn_ping(client: reqwest::Client, state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(PING_INTERVAL);
        loop {
            tick.tick().await;
            for peer in state.view.snapshot() {
                if peer.node_id == state.self_entry.node_id {
                    continue;
                }
                let ok = client
                    .get(format!("http://{}/v1/status", peer.addr))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if ok {
                    state.view.record_success(&peer.node_id);
                } else {
                    state.view.record_failure(&peer);
                }
            }
        }
    })
}

fn spawn_dead_check(client: reqwest::Client, state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(DEAD_CHECK_INTERVAL);
        loop {
            tick.tick().await;
            for entry in state.view.due_dead_nodes() {
                let ok = client
                    .get(format!("http://{}/v1/status", entry.addr))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if ok {
                    state.view.revive_dead_node(entry);
                }
            }
        }
    })
}

// ---------------------------------------------------------------------------
// raft layer ([raft] section)
// ---------------------------------------------------------------------------

/// The consensus layer of a node: config role + MetaService on ONE
/// `meta.redb` (group prefixes keep the tables separate, proven in T7),
/// plus the shared route registry and the HTTP read view.
struct RaftPlane {
    role: Arc<ConfigRole>,
    meta: Arc<MetaService>,
    view: Arc<RaftView>,
    store: Arc<Store>,
    /// Task 16: auto-split thresholds from `[raft]` (defaults 64 MiB / 500/s).
    split_th: SplitThresholds,
    /// Task 16: handle of the running split flight — SINGLE-FLIGHT (ledger T14
    /// rule B): while a flight runs, the planner tick skips all
    /// split decisions; the finished flight is harvested at the next tick
    /// (ok -> info, error -> warn, next tick retries with the
    /// natural backoff of one interval; the driver's abort paths
    /// already brought the cluster back to serving state, no
    /// planner-side cleanup. No second driver path: the flight
    /// calls only `SplitDriver::run` — the same prepare+commit-
    /// pipeline as POST /v1/config/split.
    split_task: tokio::sync::Mutex<Option<JoinHandle<Result<SplitPlan, String>>>>,
}

impl RaftPlane {
    async fn start(
        self_node: RaftId,
        self_addr: SocketAddr,
        config: &NodeConfig,
        section: &RaftSection,
    ) -> Result<Self, NodeError> {
        // Fail-fast without side effects: secret and members before any open.
        let secret = section
            .secret_bytes()
            .map_err(|e| NodeError::RaftConfig(e.to_string()))?;
        let mut members: BTreeMap<RaftId, NodeInfo> = BTreeMap::new();
        for (id, addr) in section
            .parsed_members()
            .map_err(|e| NodeError::RaftConfig(e.to_string()))?
        {
            let id: RaftId = id
                .parse()
                .map_err(|e| NodeError::RaftConfig(format!("[raft] NodeId \"{id}\": {e}")))?;
            members.insert(
                id,
                NodeInfo {
                    addr: addr.to_string(),
                },
            );
        }
        if members.len() < 3 {
            return Err(NodeError::RaftConfig(format!(
                "[raft] needs at least 3 members (consensus majority), set: {}",
                members.len()
            )));
        }
        if !members.contains_key(&self_node) {
            return Err(NodeError::RaftConfig(
                "[raft] own node is not in the members".into(),
            ));
        }

        let store_dir = section
            .store_dir
            .clone()
            .unwrap_or_else(|| config.node.data_dir.clone());
        std::fs::create_dir_all(&store_dir)?;
        let store = Arc::new(
            Store::open(&store_dir.join("meta.redb"))
                .map_err(|e| NodeError::Raft(e.to_string()))?,
        );
        // MetaService first: its RaftHttpState is the shared registry,
        // which the config group also enters (one router, one port).
        // Arc, so the `/v1/meta` API shares the same service (Task 9).
        let meta = Arc::new(MetaService::new(
            self_node,
            self_addr,
            store.clone(),
            secret,
        ));
        let http = meta.http_state();
        let sm = StateMachineStore::open(store.clone(), config_group())
            .map_err(|e| NodeError::Raft(e.to_string()))?;
        let log_store = LogStore::<CfgType>::new(store.clone(), config_group());
        let factory =
            HttpFactory::<CfgType, CfgSnapshot>::new(HTTP_GROUP, authenticated_client(secret));
        let raft = Arc::new(
            ConfigRaft::new(self_node, raft_config(), factory, log_store, sm.clone())
                .await
                .map_err(|e| NodeError::Raft(e.to_string()))?,
        );
        ConfigRole::register_http(&raft, &http);
        let role = ConfigRole::from_parts(
            self_node,
            raft,
            sm,
            store.clone(),
            members,
            self_addr,
            secret,
        );
        // Bring-up rule Spec §4: only the lowest ID founds, exactly once.
        role.maybe_bootstrap(true)
            .await
            .map_err(|e| NodeError::Raft(format!("bootstrap: {e}")))?;
        let role = Arc::new(role);
        // Chunk store of the data plane (Plan 3, Task 2): storage under
        // `data_dir/chunks/` (contract from nodaric-data). The data router
        // is mounted only in the [raft] branch and shares the raft secret —
        // one trust domain (ledger decision Task 2).
        let chunks = Arc::new(
            ChunkStore::open(&config.node.data_dir.join("chunks"))
                .map_err(|e| NodeError::Raft(format!("chunk store: {e}")))?,
        );
        let view = Arc::new(RaftView::new(
            http,
            meta.clone(),
            role.clone(),
            chunks,
            nodaric_raftbase::http::raft_secret_hex(&secret),
        ));
        Ok(Self {
            role,
            meta,
            view,
            store,
            split_th: SplitThresholds {
                size_bytes: section.split_size_bytes(),
                writes_per_s: section.split_writes_per_s(),
            },
            split_task: tokio::sync::Mutex::new(None),
        })
    }

    /// Order: stop the cores, then drop all references (also the
    /// registry handles), last wait for the freed store file —
    /// like in `ConfigRole::shutdown`, but across the shared registry
    /// (whose Arc<Raft> handles would otherwise live until the last drop).
    async fn shutdown(plane: Arc<Self>) -> Result<(), NodeError> {
        let weak = Arc::downgrade(&plane.store);
        // Task 16: abort a running split flight before the groups
        // die — the driver would otherwise run into shutdown handles.
        // A flight killed mid-prepare leaves opened gates
        // over the gate TTL (T14 backstop) and right genesis residues over
        // the orphan GC (T15); both are fitted cleanup paths, no planner-
        // catch-up needed.
        if let Some(h) = plane.split_task.lock().await.take() {
            h.abort();
        }
        if let Err(e) = plane.role.raft().shutdown().await {
            tracing::debug!("config-raft shutdown: {e}");
        }
        plane.meta.shutdown().await;
        drop(plane);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return Err(NodeError::Raft(
                    "store references not freed after shutdown".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

/// own entry as PeerWire — same fields as the gossip entry.
fn config_wire(entry: &PeerEntry) -> PeerWire {
    PeerWire {
        node_id: entry.node_id.to_string(),
        public_key: entry.public_key.clone(),
        addr: entry.addr.to_string(),
        metadata_weight: entry.weights.metadata,
        data_weight: entry.weights.data,
        generation: entry.generation,
    }
}

/// Order Spec §4: first the gossip join (in `start`), then the node
/// commits its own entry in the config group — at the leader. Leader is
/// this node itself -> direct `ConfigRole::join`; else POST to
/// `/v1/config/join` of the known leader (address from the committed
/// membership). No leader (yet) no majority -> repeat until deadline.
/// A double join is harmless as an idempotent insert.
fn spawn_config_self_join(
    plane: Arc<RaftPlane>,
    self_entry: PeerEntry,
    token: Option<String>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let wire = config_wire(&self_entry);
        // Bounded client: a hanging leader POST must not block the join loop
        // (deadline 1 s, anyway up to 60 s of repetition).
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("client build with fixed deadline");
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if plane.role.is_leader().await {
                if plane.role.join(wire.clone()).await.is_ok() {
                    tracing::info!(node = %wire.node_id, "config-join committed");
                    return;
                }
            } else if let (Some(leader), Some(token)) = (plane.role.leader_id().await, &token) {
                if let Some(info) = plane.role.nodes().await.get(&leader) {
                    let res = client
                        .post(format!("http://{}/v1/config/join", info.addr))
                        .json(&serde_json::json!({
                            "token": token,
                            "advertise_addr": wire.addr,
                            "generation": wire.generation,
                        }))
                        .send()
                        .await;
                    if matches!(&res, Ok(r) if r.status().is_success()) {
                        tracing::info!(node = %wire.node_id, leader = %leader, "config-join committed at the leader");
                        return;
                    }
                    tracing::debug!("config-join via Leader {leader}: {res:?}");
                }
            }
            tokio::time::sleep(Duration::from_millis(1000)).await;
        }
        tracing::warn!("config-join not committed after 60 s (no majority?)");
    })
}

/// Consumer of the `/v1/config/join` endpoint: commits the checked entry
/// on the local role (only succeeds as leader; else answer 503 — the
/// client retries against the leader address). Timeout, because `client_write`
/// would block without a majority.
fn spawn_config_join_server(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rx = plane.view.join_rx.lock().await;
        while let Some(req) = rx.recv().await {
            let ok = tokio::time::timeout(Duration::from_secs(5), plane.role.join(req.wire)).await;
            let _ = req.respond.send(matches!(ok, Ok(Ok(()))));
        }
    })
}

/// Planner (Task 11, Spec §6) plus Stats-Poll (Task 12) plus Auto-Split
/// (Task 16): every 10 s one tick against the config role — only the leader
/// polls and plans, all others are no-op (and empty the stats cache,
/// so that after a leadership transfer no stale numbers stand in the status).
/// Errors (leadership change, no majority) are only logged; the
/// next tick tries again. Shutdown: like the watcher —
/// `NodeHandle::shutdown` cancels the task (and cleans up the split flight,
/// see `RaftPlane::shutdown`).
fn spawn_planner(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(PLANNER_INTERVAL);
        // After a long tick (split pipeline up to ~15 s) do not catch up
        // immediately: delay = guaranteed one-interval backoff for the
        // next decision (also after a split flight with an error).
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let client = reqwest::Client::builder()
            .timeout(STAT_POLL_TIMEOUT)
            .build()
            .expect("reqwest client builds");
        let mut samples: BTreeMap<nodaric_raftbase::GroupId, PollSample> = BTreeMap::new();
        loop {
            tick.tick().await;
            if !plane.role.is_leader().await {
                samples.clear();
                plane.view.set_stats(&[]);
                continue;
            }
            let stats = poll_shard_stats(&plane, &client, &mut samples).await;
            plane.view.set_stats(&stats);
            if let Err(e) = Planner::tick(&plane.role, &stats).await {
                tracing::warn!("planner: {e}");
            }
            auto_split_tick(&plane, &stats).await;
        }
    })
}

/// Auto-split tick phase (Task 16): harvest the finished flight, then at
/// exceeded threshold start the flight. SINGLE-FLIGHT (ledger T14
/// rule B): a running flight skips ALL split decisions
/// (`plan_split` with `inflight`); the init decision is untouched — it
/// runs in `Planner::tick` before this phase and no-ops on a non-empty
/// map. One split per tick at most (plan_split); children over threshold
/// split again later — log2, intended (split-storm protection: the map must
/// first update over the watcher <= 2 s and a fresh stats tick
/// to confirm).
async fn auto_split_tick(plane: &RaftPlane, stats: &[ShardStats]) {
    let mut flight = plane.split_task.lock().await;
    if flight.as_ref().is_some_and(|h| h.is_finished()) {
        if let Some(h) = flight.take() {
            match h.await {
                Ok(Ok(plan)) => tracing::info!(
                    "planner: auto-split committed: {} + {} — split-key {:?} (median), stable applied {}",
                    plan.left.id.0,
                    plan.right.id.0,
                    String::from_utf8_lossy(&plan.left.end),
                    plan.stable_applied
                ),
                Ok(Err(e)) => {
                    tracing::warn!("planner: auto-split failed — next tick retries (backoff = one interval): {e}")
                }
                Err(e) => {
                    tracing::warn!("planner: auto-split task aborted (shutdown/leadership change?): {e}")
                }
            }
        }
    }
    let inflight = flight.is_some();
    let map = plane.role.local_shard_map().await;
    if let Some(gid) = Planner::plan_split(&map, stats, &plane.split_th, inflight) {
        let meta = plane.meta.clone();
        let role = plane.role.clone();
        *flight = Some(tokio::spawn(run_auto_split(meta, role, gid)));
    }
}

/// Running an auto-split flight (Task 16) on the config leader:
/// Finding the mother leader via stats sweep (reuses T13s
/// `find_leader` over the same `MetaService`; replica addresses from the
/// member register — no second discovery logic), then median split key
/// via G1 route `GET /raft/{group}/split-key` AT THE LEADER with a short deadline
/// (2 s) — an unreachable leader ends the flight, the cluster stays
/// unchanged servable.
///
/// Execution by `SplitDriver::run` — same one-shot pipeline
/// (prepare+commit) as POST /v1/config/split, in-process on the own
/// role (the driver takes over cross-node HTTP itself; no
/// parallel implementation). Right replicas = mother replicas (Spec §2:
/// no rebalancing in Plan 2). Error paths: the driver cleans up itself
/// (gate-TTL backstop, T14); the planner repeats at the next tick,
/// as long as the threshold stays exceeded — continuous
/// re-splitting is intended.
async fn run_auto_split(
    meta: Arc<MetaService>,
    role: Arc<ConfigRole>,
    gid: GroupId,
) -> Result<SplitPlan, String> {
    let map = role.local_shard_map().await;
    let shard = map
        .shards
        .get(&gid)
        .cloned()
        .ok_or_else(|| format!("shard {gid:?} missing from the committed map"))?;
    let addrs: Vec<String> = shard
        .replicas
        .iter()
        .filter_map(|r| meta.member_addr(*r))
        .filter(|a| !a.is_empty())
        .collect();
    let leader = find_leader(&meta, gid, &addrs)
        .await
        .map_err(|e| e.to_string())?;
    let res = meta
        .raft_client()
        .get(format!(
            "http://{leader}/raft/{}/split-key",
            meta_group_key(gid)
        ))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .map_err(|e| format!("split-key query at {leader}: {e}"))?;
    let code = res.status();
    if code == reqwest::StatusCode::CONFLICT {
        // Degenerate: fewer than two distinct keys in the range
        // (e.g. a single giant object) — a split would grant an empty
        // child and bring nothing. Reported as an error: the next tick
        // decides again, warn makes the situation visible.
        return Err(format!(
            "no split-key for {gid:?}: fewer than two keys in the range (409)"
        ));
    }
    if !code.is_success() {
        return Err(format!("split-key route at {leader}: HTTP {code}"));
    }
    let body: serde_json::Value = res
        .json()
        .await
        .map_err(|e| format!("split-key answer unreadable: {e}"))?;
    use base64::Engine as _;
    let Some(b64) = body["split_key_b64"].as_str() else {
        return Err("split-key answer without split_key_b64".into());
    };
    let split_key = base64::prelude::BASE64_STANDARD
        .decode(b64)
        .map_err(|e| format!("split_key_b64: {e}"))?;
    SplitDriver::run(&meta, &role, gid, split_key, shard.replicas, shard.replicas)
        .await
        .map_err(|e| e.to_string())
}

/// Last successful poll reading per group: timestamp and
/// cumulative counters for the rate, plus the last reported values for
/// the one-tick bridge (see `poll_shard_stats`).
#[derive(Clone)]
struct PollSample {
    at: Instant,
    misses: u32,
    writes_total: u64,
    size_bytes: u64,
    writes_1s: u64,
}

/// Rate from delta and elapsed time (testable e2e-independently):
/// counter regression (restart/install with a snapshot of an older state,
/// group recreated) => 0, no negative time-line rate; no elapsed
/// time => 0; saturating upward instead of panic.
fn writes_per_sec(prev_total: u64, cur_total: u64, elapsed: Duration) -> u64 {
    if elapsed.is_zero() {
        return 0;
    }
    let delta = cur_total.saturating_sub(prev_total);
    u64::try_from(u128::from(delta) * 1_000_000 / elapsed.as_micros()).unwrap_or(u64::MAX)
}

/// Polls the stats of all shards of the (leader-read) config map and turns
/// the cumulative counters into write rates per second. Failure policy (report):
/// no reachable leader -> skip with a warning; the last known
/// value bridges EXACTLY ONE tick, then the probe drops and the rate
/// restarts from two fresh readings.
async fn poll_shard_stats(
    plane: &RaftPlane,
    client: &reqwest::Client,
    samples: &mut BTreeMap<nodaric_raftbase::GroupId, PollSample>,
) -> Vec<ShardStats> {
    let map = plane.role.local_shard_map().await;
    // Shards that left the map (drop/split) take their probes with them.
    samples.retain(|g, _| map.shards.contains_key(g));
    let mut out = Vec::with_capacity(map.shards.len());
    for shard in map.shards.values() {
        let gid = shard.id;
        match fetch_leader_stats(client, plane, shard).await {
            Some(gs) => {
                let now = Instant::now();
                let rate = samples
                    .get(&gid)
                    .map(|p| {
                        writes_per_sec(p.writes_total, gs.writes_total, now.duration_since(p.at))
                    })
                    .unwrap_or(0);
                out.push(ShardStats {
                    group: gid,
                    size_bytes: gs.size_bytes,
                    writes_1s: rate,
                });
                samples.insert(
                    gid,
                    PollSample {
                        at: now,
                        misses: 0,
                        writes_total: gs.writes_total,
                        size_bytes: gs.size_bytes,
                        writes_1s: rate,
                    },
                );
            }
            None => {
                tracing::warn!("stats-poll: shard {gid:?} without reachable leader");
                match samples.get_mut(&gid) {
                    Some(p) if p.misses == 0 => {
                        // shortcut: The one-tick bridge can after a
                        // fresh split show the OLD (oversized) value of the mother
                        // for the left-child group (old id stays) ->
                        // an extra split of the left child possible;
                        // self-limiting (children get smaller), no
                        // Plan-2-Korrektur.
                        p.misses = 1;
                        out.push(ShardStats {
                            group: gid,
                            size_bytes: p.size_bytes,
                            writes_1s: p.writes_1s,
                        });
                    }
                    _ => {
                        samples.remove(&gid);
                    }
                }
            }
        }
    }
    out
}

/// Leading stats of a shard group: first via the local handle reading
/// (current_leader + committed membership address — same pattern as the
/// T9 forwards), unknown leadership or no local handle -> sweep of the
/// replica addresses until one `is_leader` reports. The counters are equal on all
/// replicas (identical entries), but the leader is still asked:
/// newest state and a clear leadership certificate for the planner.
async fn fetch_leader_stats(
    client: &reqwest::Client,
    plane: &RaftPlane,
    shard: &nodaric_config::ShardWire,
) -> Option<nodaric_meta::GroupStats> {
    let mut addrs: Vec<String> = Vec::new();
    if let Some(raft) = plane.meta.group(shard.id).await {
        if let Some(l) = raft.current_leader().await {
            if let Some(a) = plane.meta.member_addr(l) {
                if !a.is_empty() {
                    addrs.push(a);
                }
            }
        }
    }
    for r in shard.replicas {
        if let Some(a) = plane.meta.member_addr(r) {
            if !a.is_empty() && !addrs.contains(&a) {
                addrs.push(a);
            }
        }
    }
    for addr in addrs {
        let Ok(res) = client
            .get(format!("http://{addr}/v1/meta/stats"))
            .query(&[("group", shard.id.0.to_string())])
            .send()
            .await
            .map(|r| r.status().is_success().then_some(r))
        else {
            continue;
        };
        let Some(res) = res else { continue };
        match res.json::<nodaric_meta::StatsResp>().await {
            Ok(body) => {
                if let Some(gs) = body
                    .stats
                    .into_iter()
                    .find(|g| g.is_leader && g.group == shard.id)
                {
                    return Some(gs);
                }
            }
            Err(e) => tracing::debug!("stats answer from {addr}: {e}"),
        }
    }
    None
}

/// Watcher (ruling: no push in Plan 2): fetch the locally applied config map every 2 s,
/// give it to the MetaService for sync and update the status view.
fn spawn_shard_watcher(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(SHARD_SYNC_INTERVAL);
        loop {
            tick.tick().await;
            let map = plane.role.local_shard_map().await;
            let leader = plane
                .role
                .leader_id()
                .await
                .map(nodaric_core::identity::NodeId::from);
            plane.view.set(&map, leader);
            if let Err(e) = plane.meta.sync_from(&map).await {
                tracing::warn!("meta-sync: {e}");
            }
        }
    })
}

/// Group GC (Task 15, Spec §5 residues): every node cleans up locally — orphans
/// (present locally, but not in the AUTHORITATIVE committed map) after the
/// grace, mother residue rows and stuck split learners. Runs on
/// EVERY role (not only the leader): the orphan view is local per node. The
/// grace in the GC pass protects a running driver (one-flight assumption); the
/// config leader itself is not needed, only the committed map — every
/// node has it with apply lag of milliseconds.
fn spawn_group_gc(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(GC_INTERVAL);
        loop {
            tick.tick().await;
            let rep = plane.meta.gc_tick(&plane.role).await;
            if !rep.orphans.is_empty() || rep.residue_rows > 0 || !rep.learners.is_empty() {
                tracing::info!(
                    "group-gc: {} orphans, {} residue rows, {} learners",
                    rep.orphans.len(),
                    rep.residue_rows,
                    rep.learners.len()
                );
            }
        }
    })
}

/// Task-18 order (config > constant > test seam): a `[data]` field
/// or its runtime value. The constant is also the test-seam value —
/// tests fill the deps structures (SweepDeps/RebuildWorkerDeps) directly and
/// bypass config and constant.
fn data_secs(field: Option<u64>, fallback: Duration) -> Duration {
    field.map(Duration::from_secs).unwrap_or(fallback)
}

/// Chunk GC (Task 7): the orphan sweep of the data plane — ONLY on the config
/// leader (leader guard like the planner/auto-split: one reference scan per
/// tick). The sweep reads the registers over all shard groups, loads the
/// manifests of the live registers and removes per data node the
/// unreferenced, ripe chunks (grace at place via `?max_age_ms=`).
/// Errors (leadership change, unreachable nodes) are caught fail-closed
/// inside the sweep itself (zero deletions + warning); the next tick
/// tries again. Shutdown: like the watcher — `NodeHandle::shutdown`
/// cancels the task. Grace/sweep age come from `[data]` (Task 18);
/// if a field is missing, the runtime constant applies (also the test-seam value).
/// Task 5 (Plan 5): every pass is folded into the node's health state
/// (`record_gc`) — aborts count per cause class, a
/// successful pass resets; visible as `gc_health` in the status (only
/// here on the leader, RAM-only).
fn spawn_chunk_gc(plane: Arc<RaftPlane>, data: DataSection) -> JoinHandle<()> {
    let grace = data_secs(data.orphan_grace_s, ORPHAN_GRACE);
    let upload_sweep_age = data_secs(data.upload_sweep_age_s, UPLOAD_SWEEP_AGE);
    // Task 6 (Plan 5): idle TTL of the session lock map = 2× the session
    // sweep age — the sweeper collects the row after 1× and evicts
    // (hook below) the local entry; idle longer is orphaned.
    set_session_lock_ttl(upload_sweep_age * 2);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(CHUNK_GC_INTERVAL);
        loop {
            tick.tick().await;
            if !plane.role.is_leader().await {
                continue;
            }
            let rep = orphan_sweep(&SweepDeps {
                role: &plane.role,
                meta: &plane.meta,
                grace,
                upload_sweep_age,
                // Task 6 (Plan 5): collected session rows
                // also evict the node-local lock entry (holder protection internal).
                on_session_reaped: Some(&evict_session_lock),
            })
            .await;
            // Task 5 (Plan 5): fold the pass result into the health state —
            // aborts count per cause class (freezer escalation),
            // a successful pass resets. RAM-only; the status
            // endpoint shows the state as `gc_health` (only here, on the
            // leader, where the loop runs).
            plane.view.record_gc(&rep);
            if rep.deleted > 0 || rep.bytes_freed > 0 || rep.sessions_expired > 0 {
                tracing::info!(
                    "chunk-gc: {} orphan chunks deleted, {} bytes freed, {} sessions collected ({} referenced kept, {} fresh; of which {} ownership-reclaimed copies)",
                    rep.deleted,
                    rep.bytes_freed,
                    rep.sessions_expired,
                    rep.kept_referenced,
                    rep.kept_fresh,
                    rep.ownership_reclaimed
                );
            }
        }
    })
}

/// Rebuild detection (Task 14) + worker (Task 15): the coordinator scan of the
/// data plane — ONLY on the config leader (leader guard like planner/chunk-GC).
/// One tick = detection + worker pass (retry policy, claim, execution,
/// owner migration). The task owns the persisted queue (only
/// writer; restart loads `data_dir/rebuild-queue.json` — re-admission
/// of queued AND running, running jobs are run again idempotently by the worker
/// ). The queue is loaded in `start()` and shared with the HTTP endpoint
/// `/api/v1/rebuild` (Task 16). Dead-check seam: the Plan-1-
/// dead-node cache from the gossip view (SharedView) — only `PeerState::Dead`
/// counts (suspect is a single ping failure, too aggressive for a
/// rebuild); the committed membership stays the authority for
/// members/addresses. Leadership change: the new leader restarts the jobs from
/// its own data_dir (detection is re-derivable; the dedupe
/// keeps double enqueues away). Errors (leadership change, unreachable
/// node) catches detection and worker itself (warn, next tick
/// retries); shutdown: like the watcher — `NodeHandle::shutdown` cancels the
/// task. Tick/parallelism/bandwidth cap come from `[data]`
/// (Task 18); if a field is missing, the runtime constant applies (also
/// the test-seam value of the worker deps).
fn spawn_rebuild(
    plane: Arc<RaftPlane>,
    view: Arc<SharedView>,
    cluster_id: String,
    queue: Arc<tokio::sync::Mutex<RebuildQueue>>,
    data: DataSection,
) -> JoinHandle<()> {
    let interval = data_secs(data.rebuild_interval_s, REBUILD_INTERVAL);
    let max_parallel = data.rebuild_max_parallel.unwrap_or(REBUILD_MAX_PARALLEL);
    let cap_mib_per_s = data.rebuild_max_mib_per_s.unwrap_or(REBUILD_MAX_MIB_PER_S);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        // After a long tick do not catch up immediately (planner pattern).
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Shared queue (loaded in `start()`, Task 16): detection and
        // worker pass of the same task; the worker updates `bytes_done`
        // live (Task-16 telemetry) — all writes run over the lock
        // (Single-Writer-Invariant, Task 14).
        let dead = move |hex: &str| -> bool {
            hex.parse::<nodaric_core::identity::NodeId>()
                .map(|id| view.state_of(&id) == PeerState::Dead)
                .unwrap_or(false)
        };
        loop {
            tick.tick().await;
            if !plane.role.is_leader().await {
                continue;
            }
            // (1) Detection (Task 14).
            {
                let mut q = queue.lock().await;
                let n = detect_and_enqueue(&mut RebuildDeps {
                    role: &plane.role,
                    meta: &plane.meta,
                    cluster_id: &cluster_id,
                    dead: &dead,
                    queue: &mut q,
                })
                .await;
                if n > 0 {
                    tracing::info!("rebuild: {n} jobs enqueued");
                }
            }
            // (2) Worker pass (Task 15): retry + claim + copy + migration.
            let report = run_rebuild_pass(&RebuildWorkerDeps {
                role: &plane.role,
                meta: &plane.meta,
                cluster_id: &cluster_id,
                dead: &dead,
                queue: queue.clone(),
                max_parallel,
                cap_mib_per_s,
                max_attempts: REBUILD_MAX_ATTEMPTS,
                retry_backoff: REBUILD_RETRY_BACKOFF,
            })
            .await;
            if report.requeued + report.claimed + report.resumed + report.done + report.failed > 0 {
                tracing::info!(
                    "rebuild-worker: {} claimed, {} resumed, {} done, {} failed, {} requeued",
                    report.claimed,
                    report.resumed,
                    report.done,
                    report.failed,
                    report.requeued
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{
        data_secs, writes_per_sec, DataSection, REBUILD_INTERVAL, REBUILD_MAX_MIB_PER_S,
        REBUILD_MAX_PARALLEL,
    };
    use nodaric_meta::gc_chunks::{ORPHAN_GRACE, UPLOAD_SWEEP_AGE};
    use std::time::Duration;

    /// Task 12: rate from delta/elapsed time — including a counter-check on
    /// counter regression (restart/install with a newer snapshot) and
    /// saturation instead of panic.
    #[test]
    fn writes_per_sec_delta_reset_and_saturation() {
        assert_eq!(writes_per_sec(100, 150, Duration::from_secs(10)), 5);
        assert_eq!(writes_per_sec(50, 50, Duration::from_secs(10)), 0);
        assert_eq!(writes_per_sec(0, 5, Duration::from_millis(500)), 10);
        // Counter reset (restart/reinstall) -> 0, never negative.
        assert_eq!(writes_per_sec(150, 100, Duration::from_secs(10)), 0);
        // No elapsed time, no rate (division guard).
        assert_eq!(writes_per_sec(0, 5, Duration::ZERO), 0);
        assert_eq!(
            writes_per_sec(0, u64::MAX, Duration::from_micros(1)),
            u64::MAX
        );
    }

    /// Task 18: order proof Config > constant > test seam. Empty
    /// `[data]` fields fall back to the runtime constants (which are also
    /// the test-seam values of the deps structures); set fields
    /// win. The constants must therefore stay the documented defaults
    /// (runbook/spec) — pinned here so there is no silent drift.
    #[test]
    fn data_fields_fall_back_to_constants() {
        let empty = DataSection::default();
        assert_eq!(data_secs(empty.orphan_grace_s, ORPHAN_GRACE), ORPHAN_GRACE);
        assert_eq!(
            data_secs(empty.upload_sweep_age_s, UPLOAD_SWEEP_AGE),
            UPLOAD_SWEEP_AGE
        );
        assert_eq!(
            data_secs(empty.rebuild_interval_s, REBUILD_INTERVAL),
            REBUILD_INTERVAL
        );
        assert_eq!(
            empty.rebuild_max_parallel.unwrap_or(REBUILD_MAX_PARALLEL),
            REBUILD_MAX_PARALLEL
        );
        assert_eq!(
            empty.rebuild_max_mib_per_s.unwrap_or(REBUILD_MAX_MIB_PER_S),
            REBUILD_MAX_MIB_PER_S
        );
        // A set value wins against the constant.
        assert_eq!(data_secs(Some(60), ORPHAN_GRACE), Duration::from_secs(60));
        // constants == documented defaults (3600/86400/200/2/10 s).
        assert_eq!(ORPHAN_GRACE, Duration::from_secs(3600));
        assert_eq!(UPLOAD_SWEEP_AGE, Duration::from_secs(86400));
        assert_eq!(REBUILD_MAX_MIB_PER_S, 200);
        assert_eq!(REBUILD_MAX_PARALLEL, 2);
        assert_eq!(REBUILD_INTERVAL, Duration::from_secs(10));
    }
}
