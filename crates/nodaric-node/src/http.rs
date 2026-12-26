//! HTTP API of the node: join, shuffle, status.
//!
//! The sender address comes from `ConnectInfo`, never from the body — otherwise
//! foreign views could slip in any address.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::connect_info::ConnectInfo;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use base64::prelude::BASE64_STANDARD;
use base64::Engine as _;
// Task 9 (streaming contract): the download body is a fragment stream —
// `.map_err` + `.boxed()` map the pipeline stream onto the S3 seam type.
use futures::{StreamExt as _, TryStreamExt as _};
use nodaric_config::{PeerWire, ShardMap};
use nodaric_core::config::NodeConfig;
use nodaric_core::join::JoinToken;
use nodaric_data::multipart::{AbortOutcome, FollowerResult, PartRequest, UploadError};
use nodaric_data::rebuild::{build_report, now_ms, RebuildReport};
use nodaric_data::write::{DeleteError, ReadError, WriteError};
use nodaric_data::ChunkStore;
use nodaric_membership::failure::PeerState;
use nodaric_membership::view::{PeerEntry, ShuffleRequest, ShuffleResponse};
use nodaric_meta::{SplitDriver, SplitPlan};
use nodaric_raftbase::{raft_router, GroupId, NodeId as RaftNodeId, RaftHttpState};
use nodaric_s3::{
    buckets::BoxFuture,
    multipart::{CompleteOut, CompletePart, PartInfo, PartPut, PartsList},
    objects::{ByteRange, ListOutcome, ListParams, ListedObject, ObjectGet, ObjectMeta, ObjectPut},
    BucketEntry, S3Error, S3User,
};

use crate::composition::{SharedView, ViewStore};
use crate::ui::auth::{UiLoginRates, UiSessionStore};
use crate::ui::deletes::DeleteRegistry;

pub struct AppState {
    pub config: NodeConfig,
    pub self_entry: PeerEntry,
    pub view: Arc<SharedView>,
    pub started: Instant,
    /// Only set with `[raft]`: route registry for the `/raft/*` mount and the
    /// config map snapshot of the watcher (2 s).
    pub raft: Option<Arc<RaftView>>,
    /// Task 16: the rebuild queue (shared with the coordinator task — the
    /// `/api/v1/rebuild` endpoint reads the live state as a snapshot). Only set
    /// with `[raft]`: the queue lives on the config leader.
    pub rebuild_queue: Option<Arc<tokio::sync::Mutex<nodaric_data::rebuild::RebuildQueue>>>,
    /// RAM session store of the UI (Plan 4, Task 3): session id -> token id +
    /// expiry. Revocation kills sessions at once — the middleware re-reads the
    /// token status on every request against the local register view.
    pub ui_sessions: UiSessionStore,
    /// Per-IP counter for failed UI logins (Plan 4, Task 3):
    /// 10 failures per 60 s -> 60 s lockout (RAM, never token material).
    pub ui_login_rates: UiLoginRates,
    /// RAM registry of UI delete jobs (Plan 4, Task 6): recursive
    /// bucket/folder deletion as async jobs. Lost on a node restart
    /// (GET -> 404, honest); the delete commits themselves
    /// survive.
    pub ui_deletes: DeleteRegistry,
    /// Request metrics for the S3 surface (design 2026-12-09, package B):
    /// written by the metrics_record middleware (nodaric-s3), read by
    /// GET /v1/ui/metrics. RAM only — resets on restart.
    pub metrics: Arc<nodaric_s3::metrics::MetricsRegistry>,
    /// Node log ring (design 2026-12-09, package C): fed by the tracing
    /// capture layer (main.rs), read by GET /v1/ui/logs. RAM only —
    /// resets on restart.
    pub log_ring: Arc<crate::logring::LogRing>,
}

/// Read-only view of the raft plane on the HTTP side: the shared
/// (group->handle)-registry mounted by `raft_router`, the last committed
/// config view and the join-channel to the config group's leader. The watcher
/// updates the snapshot every 2 s.
pub struct RaftView {
    pub http: RaftHttpState,
    /// The group lifecycle service behind the `/v1/meta` API (Task 9).
    pub(crate) meta: Arc<nodaric_meta::MetaService>,
    /// The config role of this node (Arc, so the split seams of the config
    /// leader can commit `ConfigCmd::SplitShard`, Task 14).
    pub(crate) role: Arc<nodaric_config::ConfigRole>,
    pub(crate) state: std::sync::RwLock<ConfigView>,
    /// The endpoint sends the verified entry to the runtime consumer, which
    /// commits it on its own role (leader here -> OK, else 503).
    pub(crate) join_tx: tokio::sync::mpsc::UnboundedSender<ConfigJoin>,
    pub(crate) join_rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<ConfigJoin>>,
    /// Last stats poll of the planner loop (Task 12): only filled on the
    /// config leader, the source of the `meta_stats` status field there —
    /// the endpoint never fans out itself.
    pub(crate) meta_stats: std::sync::RwLock<Vec<nodaric_config::planner::ShardStats>>,
    /// Health state of the chunk GC (Task 5, Plan 5): RAM-only, per node —
    /// the sweep loop runs ONLY on the config leader (`spawn_chunk_gc`),
    /// the counter is kept there; followers keep the default
    /// (healthy). Restart/leadership change resets it (not
    /// persisted — same pattern as `meta_stats`).
    pub(crate) gc_health: std::sync::RwLock<nodaric_meta::gc_chunks::GcHealth>,
    /// Chunk store of the internal data routes (Plan 3, Task 2): mounted only
    /// in the `[raft]` branch — ledger decision: one trust domain, the data
    /// secret is deliberately not its own. pub(crate) since Task 5 (T2-Minor
    /// M1): tests reach it via the NodeHandle seam `chunks()`.
    pub(crate) chunks: Arc<ChunkStore>,
    /// Canonical secret hex (G1 header value) for the data router; the router
    /// keeps its own copy for comparison, the raft state keeps its own.
    pub(crate) secret_hex: String,
}

/// A verified config join from the HTTP endpoint.
pub(crate) struct ConfigJoin {
    pub wire: PeerWire,
    pub respond: tokio::sync::oneshot::Sender<bool>,
}

#[derive(Default)]
pub(crate) struct ConfigView {
    map: ShardMap,
    leader: Option<nodaric_core::identity::NodeId>,
}

impl RaftView {
    pub fn new(
        http: RaftHttpState,
        meta: Arc<nodaric_meta::MetaService>,
        role: Arc<nodaric_config::ConfigRole>,
        chunks: Arc<ChunkStore>,
        secret_hex: String,
    ) -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            http,
            meta,
            role,
            state: std::sync::RwLock::new(ConfigView::default()),
            join_tx: tx,
            join_rx: tokio::sync::Mutex::new(rx),
            meta_stats: std::sync::RwLock::new(Vec::new()),
            gc_health: std::sync::RwLock::new(nodaric_meta::gc_chunks::GcHealth::default()),
            chunks,
            secret_hex,
        }
    }

    /// carried out by the watcher of the runtime.
    pub(crate) fn set(&self, map: &ShardMap, leader: Option<nodaric_core::identity::NodeId>) {
        *self.state.write().expect("RaftView lock") = ConfigView {
            map: map.clone(),
            leader,
        };
    }

    /// Store the last stats poll of the planner loop (Task 12); the status
    /// endpoint reads only this cache, without its own HTTP fan-out.
    pub(crate) fn set_stats(&self, stats: &[nodaric_config::planner::ShardStats]) {
        *self.meta_stats.write().expect("RaftView stats lock") = stats.to_vec();
    }

    /// Fold one chunk-GC pass result into the health state (Task 5): the
    /// sweep loop (`spawn_chunk_gc`) is the only writer, the status endpoint
    /// the only reader (single-writer pattern like `meta_stats`). RAM-only —
    /// leadership change/restart resets it.
    pub(crate) fn record_gc(&self, rep: &nodaric_meta::gc_chunks::SweepReport) {
        let mut h = self.gc_health.write().expect("RaftView gc-health lock");
        h.record_pass(rep, now_ms());
    }
}

#[derive(Debug, Serialize)]
pub struct MemberInfo {
    pub node_id: String,
    pub addr: String,
    pub state: String,
    pub metadata_weight: u16,
    pub data_weight: u16,
}

#[derive(Debug, Serialize)]
pub struct StatusResponse {
    pub node_id: String,
    pub cluster_id: String,
    pub version: String,
    pub uptime_s: u64,
    pub writable: bool,
    /// Plan 3, Task 9: bucket register with factor — the Plan-1 placeholder
    /// field (null) is gone. Watcher view (<= 2 s old); empty without `[raft]`.
    pub buckets: Vec<BucketStatus>,
    pub objects: Option<u64>,
    pub members: Vec<MemberInfo>,
    /// Plan 2: shards per the committed config map (without `[raft]`: 0).
    pub shards: usize,
    /// Total number of committed config entries (members + shards + bucket) —
    /// watcher view, <= 2 s old (Ruling T8: version = map entry count).
    pub shard_map_version: u64,
    /// Leader of the config group (hex node id); null without `[raft]` or leader.
    pub config_leader: Option<String>,
    /// Task 12: last stats polls (size/write rate per shard) — only filled on
    /// the config leader, because only there the planner loop polls; else null.
    /// Cheap cache read, no fan-out in the endpoint.
    pub meta_stats: Option<Vec<MetaStatEntry>>,
    /// Chunk-GC health (Task 5, Plan 5): escalation surface of the orphan
    /// sweep — only filled on the config leader (the sweep loop runs there),
    /// else null (like `meta_stats`). RAM-only: leadership change/restart
    /// resets the counters. No
    /// secret material; error strings pass through unchanged.
    pub gc_health: Option<GcHealthStatus>,
    /// EC-hybrid plan, Task 11: physical chunk bytes on THIS node's disk
    /// (chunk files only — tmp files do not count), the "storage efficiency"
    /// figure of the "Erasure coding" card. `null` without `[raft]` (no
    /// local data plane), like the other raft-bound fields.
    pub chunk_bytes: Option<u64>,
}

/// Snapshot of the chunk-GC health state (Task 5, Plan 5). `state`:
/// "healthy" | "frozen" — frozen = one cause class has had at least
/// `GC_FROZEN_AFTER` consecutive aborts
/// (Runbook watch entry «Chunk-GC frozen»).
#[derive(Debug, Serialize)]
pub struct GcHealthStatus {
    pub state: &'static str,
    /// Consecutive aborted passes per cause class since the last successful
    /// pass (JSON keys snake_case: `register_scan`,
    /// `manifest_missing`).
    pub consecutive_failures: BTreeMap<nodaric_meta::gc_chunks::GcAbortCause, u64>,
    /// Error string of the last abort (English, unchanged); it stays
    /// after recovery too (history).
    pub last_error: Option<String>,
    /// Epoch ms of the last successful pass (null = none since
    /// start).
    pub last_success_ms: Option<u64>,
}

/// One status entry from the last stats poll (group as a number, like the
/// ShardMap IDs show to the outside).
#[derive(Debug, Serialize)]
pub struct MetaStatEntry {
    pub group_id: u64,
    pub size_bytes: u64,
    pub writes_1s: u64,
}

/// Bucket entry in the status (Plan 3, Task 9): name, replication factor,
/// owner and creation time — same shape as `GET /v1/config/buckets`.
#[derive(Debug, Serialize)]
pub struct BucketStatus {
    pub name: String,
    pub factor: u16,
    pub owner: String,
    pub created_at: u64,
    /// EC-hybrid plan, Task 11: data protection (externally tagged serde —
    /// `{"Erasure":{"k":2,"m":1}}` / `{"Replication":{"factor":3}}`), the
    /// same shape Task 7 put on the UI bucket list. The "Erasure coding"
    /// card derives read tolerance + storage efficiency from it.
    pub protection: nodaric_config::BucketProtection,
}

#[derive(Debug, Deserialize)]
pub struct JoinRequest {
    pub token: String,
    ///RPC port the joining node is reachable on. The IP comes from the
    ///connection, only the port from the body (Review-Fix #1).
    pub advertise_addr: SocketAddr,
    /// Boot generation of the joining node (Review-Fix #3).
    #[serde(default = "one")]
    pub generation: u64,
}

fn one() -> u64 {
    1
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JoinResponse {
    pub members: Vec<PeerEntry>,
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/v1/status", get(status))
        .route("/api/v1/status", get(status))
        .route("/api/v1/rebuild", get(rebuild))
        .route("/v1/join", post(join))
        .route("/v1/gossip/shuffle", post(shuffle))
        .with_state(state)
}

/// RPC listener app (one port for everything): gossip routes plus — only with
/// a configured `[raft]` layer — the raft routes of both group types behind
/// G1 (including the meta-leader read route `/raft/{group}/list`, Task 10),
/// the client-side meta API under `/v1/meta` (without G1: internal network
/// per spec; details in `nodaric_meta::api`) and the internal chunk routes
/// of the data plane (Plan 3, Task 2 — G1 like the raft routes, same trust
/// domain). The UI port stays with `router`.
pub fn rpc_app(state: Arc<AppState>) -> Router {
    let raft = state.raft.clone();
    match &raft {
        None => router(state),
        Some(view) => router(state.clone())
            .merge(raft_router(view.http.clone()))
            .merge(nodaric_data::http::data_router(
                view.chunks.clone(),
                view.secret_hex.clone(),
            ))
            .merge(nodaric_meta::api::leader_router(
                view.meta.clone(),
                view.role.clone(),
            ))
            // Internal register route (Task 11): the forward target of the
            // S3 layer for object writes on meta followers (G1).
            .merge(object_router(view.meta.clone(), view.http.clone()))
            .nest("/v1/meta", nodaric_meta::api::router(view.meta.clone()))
            .merge(
                Router::new()
                    .route("/v1/config/join", post(config_join))
                    .route("/v1/config/split-prepare", post(split_prepare))
                    .route("/v1/config/split-commit", post(split_commit))
                    .route("/v1/config/split", post(split_one_shot))
                    .route("/v1/config/replace-member", post(replace_member))
                    .route("/v1/config/gc", post(gc_once))
                    .route("/v1/config/s3-users", get(s3_user_list).post(s3_user_write))
                    .route("/v1/config/users", get(user_list).post(user_write))
                    .route(
                        "/v1/config/admin-tokens",
                        get(admin_token_list).post(admin_token_create),
                    )
                    .route(
                        "/v1/config/admin-tokens/{id}/revoke",
                        post(admin_token_revoke),
                    )
                    .route("/v1/config/buckets", get(bucket_list).post(bucket_create))
                    .route(
                        "/v1/config/buckets/{name}",
                        delete(bucket_delete).patch(bucket_patch),
                    )
                    .with_state(state),
            ),
    }
}

fn state_name(store: &SharedView, id: &nodaric_core::identity::NodeId) -> &'static str {
    match store.state_of(id) {
        PeerState::Alive => "alive",
        PeerState::Suspect => "suspect",
        PeerState::Dead => "dead",
    }
}

async fn status(State(state): State<Arc<AppState>>) -> Json<StatusResponse> {
    let members: Vec<MemberInfo> = state
        .view
        .snapshot()
        .into_iter()
        .map(|p| MemberInfo {
            node_id: p.node_id.to_string(),
            addr: p.addr.to_string(),
            state: state_name(&state.view, &p.node_id).to_string(),
            metadata_weight: p.weights.metadata,
            data_weight: p.weights.data,
        })
        .collect();
    let (shards, shard_map_version, config_leader, buckets, is_coordinator) = match &state.raft {
        None => (0, 0, None, Vec::new(), false),
        Some(view) => {
            let g = view.state.read().expect("RaftView lock");
            (
                g.map.shards.len(),
                (g.map.members.len() + g.map.shards.len() + g.map.buckets.len()) as u64,
                g.leader.map(|id| id.to_string()),
                g.map
                    .buckets
                    .iter()
                    .map(|(name, b)| BucketStatus {
                        name: name.clone(),
                        factor: b.factor,
                        owner: b.owner.clone(),
                        created_at: b.created_at,
                        protection: b.protection.clone(),
                    })
                    .collect(),
                // Task 5: gc_health is filled only by the config leader
                // (watcher view <= 2 s old — same source as config_leader).
                g.leader == Some(state.self_entry.node_id),
            )
        }
    };
    let meta_stats = state.raft.as_ref().and_then(|view| {
        let s = view.meta_stats.read().expect("RaftView stats lock");
        // null instead of an empty list before the first poll ran —
        // consistent with the null-like raft fields without [raft].
        (!s.is_empty()).then(|| {
            s.iter()
                .map(|x| MetaStatEntry {
                    group_id: x.group.0,
                    size_bytes: x.size_bytes,
                    writes_1s: x.writes_1s,
                })
                .collect()
        })
    });
    // Task 5: gc_health — snapshot of the sweep loop's health state; only on
    // the config leader (the loop runs there), else null.
    let gc_health = match &state.raft {
        Some(view) if is_coordinator => {
            let h = view.gc_health.read().expect("RaftView gc-health lock");
            Some(GcHealthStatus {
                state: if h.is_frozen() { "frozen" } else { "healthy" },
                consecutive_failures: h.consecutive_failures.clone(),
                last_error: h.last_error.clone(),
                last_success_ms: h.last_success_ms,
            })
        }
        _ => None,
    };
    // Task 11: physical chunk bytes on this node's disk — a local stat sweep
    // (same pattern as the data inventory), no fan-out. null without [raft]:
    // no local data plane.
    let chunk_bytes = state.raft.as_ref().and_then(|v| v.chunks.size_on_disk().ok());
    Json(StatusResponse {
        node_id: state.self_entry.node_id.to_string(),
        cluster_id: state.config.cluster.id.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_s: state.started.elapsed().as_secs(),
        writable: state.view.writable(),
        buckets,
        objects: None,
        members,
        shards,
        shard_map_version,
        config_leader,
        meta_stats,
        gc_health,
        chunk_bytes,
    })
}

/// Task 16: rebuild telemetry (read-only, public UI surface like
/// `/api/v1/status` — no extra auth). On the coordinator (config leader,
/// where the rebuild coordinator task lives): live snapshot of the shared
/// queue — active jobs + history. On other nodes: pointer pattern —
/// `coordinator` = address of the current config leader from the committed
/// membership (watcher view <= 2 s old), `jobs`/`history` empty. Without
/// `[raft]`: no coordinator — `coordinator: null`, empty.
async fn rebuild(State(state): State<Arc<AppState>>) -> Json<RebuildReport> {
    let Some(view) = &state.raft else {
        return Json(RebuildReport {
            coordinator: None,
            jobs: Vec::new(),
            history: Vec::new(),
            degraded_ec_no_target: Vec::new(),
        });
    };
    if view.role.is_leader().await {
        // Coordinator: live state of the queue (snapshot under the lock; the
        // coordinator task stays the only writer). Jobs + the m=1 cliff
        // alarm slot (Task 6) in ONE lock grab — the detection pass writes
        // both, no second scan.
        let (jobs, degraded) = match &state.rebuild_queue {
            Some(q) => {
                let q = q.lock().await;
                (q.jobs(), q.degraded_ec_no_target())
            }
            None => (Vec::new(), Vec::new()),
        };
        return Json(build_report(
            &jobs,
            Some(state.self_entry.addr.to_string()),
            now_ms(),
            degraded,
        ));
    }
    // Pointer: leader address from the committed membership (watcher view) —
    // same resolution as `config_leader` in the status.
    let g = view.state.read().expect("RaftView lock");
    let coordinator = g
        .leader
        .and_then(|id| g.map.members.get(&id.to_string()).map(|w| w.addr.clone()));
    Json(RebuildReport {
        coordinator,
        jobs: Vec::new(),
        history: Vec::new(),
        degraded_ec_no_target: Vec::new(),
    })
}

async fn join(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<JoinRequest>,
) -> impl IntoResponse {
    let key = match decode_cluster_key(&state.config.cluster.public_key) {
        Ok(k) => k,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "cluster_key"})),
            )
                .into_response()
        }
    };
    let claims = match JoinToken::verify(&req.token, &key, &state.config.cluster.id) {
        Ok(c) => c,
        Err(_) => {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({"error": "invalid_token"})),
            )
                .into_response()
        }
    };
    // Review-Fix #1: IP from the connection, port from the body — the join
    // client's ephemeral sender port would be a dead address.
    let entry = PeerEntry {
        node_id: claims.node_id,
        public_key: claims.public_key,
        addr: SocketAddr::new(addr.ip(), req.advertise_addr.port()),
        weights: claims.weights,
        generation: req.generation,
    };
    state.view.merge(vec![entry]);
    (
        StatusCode::OK,
        Json(
            serde_json::to_value(JoinResponse {
                members: state.view.snapshot(),
            })
            .unwrap(),
        ),
    )
        .into_response()
}

/// Request for `/v1/config/join`: token like the gossip join; the address of
/// the raft-RPC client comes from the connection, only the port from the
/// body (Review-Fix #1 applies here too).
#[derive(Debug, Deserialize)]
pub struct ConfigJoinRequest {
    pub token: String,
    pub advertise_addr: SocketAddr,
    #[serde(default = "one")]
    pub generation: u64,
}

/// Spec §4 (config commit first, then view merge): a joining `[raft]` node
/// commits its entry at the leader of the config group. The endpoint checks
/// the join token, hands the created PeerWire to the runtime consumer and
/// answers 200 only after commit+apply — no leader here -> 503 (the client
/// retries against the then-known leader address).
async fn config_join(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<ConfigJoinRequest>,
) -> impl IntoResponse {
    let Some(view) = &state.raft else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let key = match decode_cluster_key(&state.config.cluster.public_key) {
        Ok(k) => k,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let claims = match JoinToken::verify(&req.token, &key, &state.config.cluster.id) {
        Ok(c) => c,
        Err(_) => {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({"error": "invalid_token"})),
            )
                .into_response()
        }
    };
    let wire = PeerWire {
        node_id: claims.node_id.to_string(),
        public_key: claims.public_key,
        addr: SocketAddr::new(addr.ip(), req.advertise_addr.port()).to_string(),
        metadata_weight: claims.weights.metadata,
        data_weight: claims.weights.data,
        generation: req.generation,
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    if view.join_tx.send(ConfigJoin { wire, respond: tx }).is_err() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match rx.await {
        Ok(true) => StatusCode::OK.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Request for `/v1/config/split-prepare` (Task 13): group id of the mother,
/// split_key base64, optional right replicas (hex node ids; empty = like
/// mother).
#[derive(Debug, Deserialize)]
pub struct SplitPrepareRequest {
    pub group: u64,
    pub split_key_b64: String,
    #[serde(default)]
    pub replicas_r: Vec<String>,
}

/// Shared entry rule of the split seams (Task 13/14): G1 (raft secret
/// like the /raft routes — access form deliberately G1 instead of admin token:
/// the seam is internal (cluster member only) and is passed up on the
/// S3/admin level (Plan 3) — documented interim solution) and config leadership
/// (watcher view <= 2 s; leader change -> 503 like the join path). Return:
/// MetaService + ConfigRole of this node.
/// The two handles all split seams need (MetaService + role).
type SplitGuards = (
    Arc<nodaric_meta::MetaService>,
    Arc<nodaric_config::ConfigRole>,
);

fn split_guard(state: &AppState, headers: &HeaderMap) -> Result<SplitGuards, Response> {
    let Some(view) = &state.raft else {
        return Err(StatusCode::NOT_FOUND.into_response());
    };
    let given = headers
        .get(nodaric_raftbase::http::RAFT_AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !view.http.verify_secret(given) {
        return Err(StatusCode::UNAUTHORIZED.into_response());
    }
    let is_leader = {
        let g = view.state.read().expect("RaftView lock");
        g.leader == Some(state.self_entry.node_id)
    };
    if !is_leader {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "not config leader"})),
        )
            .into_response());
    }
    Ok((view.meta.clone(), view.role.clone()))
}

/// Parse the seam body (split-prepare and split one-shot): mother group,
/// split_key (base64), optional right replicas (hex node ids; empty = like
/// mother). Errors are 400 with a reason — the seam form is an admin interface
/// (called by the Task-16 CLI).
/// (mother group, split_key, left replicas, right replicas) from the seam body.
type SplitTarget = (GroupId, Vec<u8>, [RaftNodeId; 3], [RaftNodeId; 3]);

fn parse_split_request(
    meta: &nodaric_meta::MetaService,
    req: &SplitPrepareRequest,
) -> Result<SplitTarget, Response> {
    let split_key = match BASE64_STANDARD.decode(&req.split_key_b64) {
        Ok(k) => k,
        Err(e) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": format!("split_key_b64: {e}")})),
            )
                .into_response())
        }
    };
    let old = GroupId(req.group);
    let Some(shard) = meta.shard(old) else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": format!("shard {} missing from the map", old.0)})),
        )
            .into_response());
    };
    let replicas_r: Option<[RaftNodeId; 3]> = if req.replicas_r.len() == 3 {
        match req
            .replicas_r
            .iter()
            .map(|s| s.parse::<RaftNodeId>())
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(v) => Some([v[0], v[1], v[2]]),
            Err(e) => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({"error": format!("replicas_r: {e}")})),
                )
                    .into_response())
            }
        }
    } else if req.replicas_r.is_empty() {
        None
    } else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "replicas_r needs exactly 3 node ids (hex)"})),
        )
            .into_response());
    };
    let replicas_r = replicas_r.unwrap_or(shard.replicas);
    Ok((old, split_key, shard.replicas, replicas_r))
}

/// Test/admin seam for split PART A (Task 13): drives the `SplitDriver`
/// against the live groups and returns the finished plan as JSON —
/// WITHOUT committing it (commit + unquiesce is `split-commit`). Every
/// failure (timeout, unreachable replica) goes into abort inside the driver
/// and comes back as 500 with a reason; the mother serves again afterwards
/// Schreibungen.
async fn split_prepare(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<SplitPrepareRequest>,
) -> impl IntoResponse {
    let (meta, _role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let (old, split_key, replicas_l, replicas_r) = match parse_split_request(&meta, &req) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let plan: SplitPlan =
        match SplitDriver::start(&meta, old, split_key, replicas_l, replicas_r).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!("split-prepare aborted: {e}");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": e.to_string()})),
                )
                    .into_response();
            }
        };
    (StatusCode::OK, Json(serde_json::json!(plan))).into_response()
}

/// Body of `/v1/config/split-commit`: the plan (brought from `split-prepare`).
/// The driver derives witness parameters and re-prepare from it.
#[derive(Debug, Deserialize)]
pub struct SplitCommitRequest {
    pub plan: SplitPlan,
}

/// Seam for split PART B (Task 14): commits a prepared plan —
/// witness check against `stable_applied`, bounded re-prepare (max.
/// COMMIT_ATTEMPTS), Config-Commit, Fresh-Map-Wait, Unquiesce, Learner-
/// clean up. 200 = the finally effective plan (after re-prepare with fresh
/// `stable_applied`); 500 = aborted, mother opened (on divergence the map
/// is split — reason in the error field).
async fn split_commit(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<SplitCommitRequest>,
) -> impl IntoResponse {
    let (meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match SplitDriver::commit(&meta, &role, &req.plan).await {
        Ok(plan) => (StatusCode::OK, Json(serde_json::json!(plan))).into_response(),
        Err(e) => {
            tracing::warn!("split-commit failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    }
}

/// One-shot seam (Task 14): prepare + commit in one call — the flow the
/// planner loop and the debug CLI (Task 16) use. Body like
/// `split-prepare`; 200 carries the effective plan.
async fn split_one_shot(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<SplitPrepareRequest>,
) -> impl IntoResponse {
    let (meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let (old, split_key, replicas_l, replicas_r) = match parse_split_request(&meta, &req) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match SplitDriver::run(&meta, &role, old, split_key, replicas_l, replicas_r).await {
        Ok(plan) => (StatusCode::OK, Json(serde_json::json!(plan))).into_response(),
        Err(e) => {
            tracing::warn!("split one-shot failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    }
}

/// Body of `/v1/config/replace-member`: shard group, old and new
/// node id (hex). The new node must already be a config member (its
/// address is in the register), otherwise the driver reports `Precondition`.
#[derive(Debug, Deserialize)]
pub struct ReplaceMemberRequest {
    pub group: u64,
    pub old: RaftNodeId,
    pub new: RaftNodeId,
}

/// Seam for member replace (Task 15): swaps a (defective) replica of a
/// shard for a new node — learner → catch-up → change_membership →
/// only THEN `UpdateShardReplicas` in the map. G1 + config leadership like the
/// split seams. 200 = the effective new replica set; 503 = catch-up did not
/// come through (old replica stays, nothing changed); 500 =
/// precondition/config error.
async fn replace_member(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ReplaceMemberRequest>,
) -> impl IntoResponse {
    let (meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match nodaric_meta::replace::ReplaceDriver::run(
        &meta,
        &role,
        GroupId(req.group),
        req.old,
        req.new,
    )
    .await
    {
        Ok(replicas) => {
            let ids: Vec<String> = replicas.iter().map(|n| n.to_string()).collect();
            (StatusCode::OK, Json(serde_json::json!({ "replicas": ids }))).into_response()
        }
        Err(e) => {
            // Catch-up timeout → 503 (retryable, nothing changed); rest 500.
            let busy = matches!(e, nodaric_meta::replace::ReplaceError::Busy(_));
            tracing::warn!("replace-member failed: {e}");
            (
                if busy {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                },
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    }
}

/// Seam for a GC pass NOW (Task 15): runs a group GC on THIS node against
/// the AUTHORITATIVE committed map (`ConfigRole::local_shard_map,
/// apply lag ms — never the watcher copy): orphans (present locally, foreign
/// to the map, after grace), mother residues and stuck split learners. G1 like
/// the /raft surface, but NO config leadership needed — the orphan view is
/// local per node. The returned report counts the removed traces.
async fn gc_once(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let Some(view) = &state.raft else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let given = headers
        .get(nodaric_raftbase::http::RAFT_AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !view.http.verify_secret(given) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // gc_tick reads the AUTHORITATIVE map itself and re-reads it before
    // every deletion (Minor 8) — the role reference is enough here.
    let rep = view.meta.gc_tick(&view.role).await;
    let orphans: Vec<u64> = rep.orphans.iter().map(|g| g.0).collect();
    let learners: Vec<String> = rep
        .learners
        .iter()
        .map(|(g, n)| format!("{}:{n}", g.0))
        .collect();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "orphans": orphans,
            "residue_rows": rep.residue_rows,
            "learners": learners,
        })),
    )
        .into_response()
}

/// Body of `/v1/config/s3-users` (Plan 3, Task 8; user management Task 4):
/// create (`removed=false`, `access_key` empty = server creates one;
/// `owner`/`label` optional), revoke (`revoked=true`, `access_key`
/// required) or delete (`removed=true`, `access_key` required).
#[derive(Debug, Deserialize)]
pub struct S3UserRequest {
    #[serde(default)]
    pub access_key: String,
    #[serde(default)]
    pub removed: bool,
    /// `true` = revoke the secret (status -> Revoked); needs `access_key`.
    #[serde(default)]
    pub revoked: bool,
    /// The user (account) that owns this secret (user management). Empty
    /// = ownerless: the route lands it under the reserved account
    /// "default" (Ruling 3 — the acceptance scripts stay green).
    #[serde(default)]
    pub owner: String,
    /// Free-form note set at creation (e.g. the client name).
    #[serde(default)]
    pub label: String,
}

/// S3 user management behind G1 + config leadership (same gate as
/// the split seams — documented interim solution: internal, passed up on the
/// S3/admin level). POST creates or deletes; the secret is ALWAYS created
/// server-side and delivered exactly once in the response
/// (never accepted from the client, never logged). GET lists access keys with
/// Masking (ledger rule: no secret in status).
async fn s3_user_write(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<S3UserRequest>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let (cmd, success) = if req.removed {
        if req.access_key.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "access_key missing"})),
            )
                .into_response();
        }
        (
            nodaric_config::ConfigCmd::S3User {
                access_key: req.access_key.clone(),
                secret: String::new(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: true,
                revoked: false,
            },
            serde_json::json!({"access_key": req.access_key, "removed": true}),
        )
    } else if req.revoked {
        // Revoke (user management Task 4): only the access key matters
        // (like the AdminToken revoke — the record fields stay untouched).
        if req.access_key.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "access_key missing"})),
            )
                .into_response();
        }
        (
            nodaric_config::ConfigCmd::S3User {
                access_key: req.access_key.clone(),
                secret: String::new(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: true,
            },
            serde_json::json!({"access_key": req.access_key, "revoked": true}),
        )
    } else {
        // Charset at the route (Plan 5, Task 9): '/' in the access key is a
        // fail-closed footgun (breaks the credential scope of SigV4
        // verification) — 400 BEFORE the command. The config apply checks
        // the same rule again (defense in depth).
        if !req.access_key.is_empty() && !nodaric_s3::valid_access_key(&req.access_key) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "access_key must contain only a-z A-Z 0-9 (alphanumeric)"
                })),
            )
                .into_response();
        }
        let user = nodaric_s3::generate_user();
        let access_key = if req.access_key.is_empty() {
            user.access_key
        } else {
            req.access_key
        };
        // Ruling 3: an ownerless create lands under the reserved implicit
        // account "default" — it is NOT a registry user, it just exists so
        // the ownerless path (and the acceptance scripts) keeps working.
        let owner = if req.owner.is_empty() {
            "default".to_string()
        } else {
            req.owner.clone()
        };
        (
            nodaric_config::ConfigCmd::S3User {
                access_key: access_key.clone(),
                secret: user.secret.clone(),
                owner,
                label: req.label,
                // The route stamps the creation time (the command carries
                // it; the apply stores it).
                created_ms: now_ms(),
                removed: false,
                revoked: false,
            },
            serde_json::json!({"access_key": access_key, "secret": user.secret}),
        )
    };
    match role.execute(cmd).await {
        Ok(resp) if resp.ok => (StatusCode::OK, Json(success)).into_response(),
        // Apply rejection (duplicate/missing/already revoked) is not a
        // consensus error: the code maps to 409/404/400.
        Ok(resp) => config_rejection(&resp),
        Err(e) => config_err_response("s3-user write", &e),
    }
}

/// List of S3 users: access key + constantly masked secret + the
/// user-management fields (owner/status/created_ms/label). NEVER the
/// plaintext secret (ledger rule: no secret in status).
async fn s3_user_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let users = role.local_s3_users().await;
    let list: Vec<serde_json::Value> = users
        .values()
        .map(|u| {
            let status = match u.status {
                nodaric_s3::SecretStatus::Active => "active",
                nodaric_s3::SecretStatus::Revoked => "revoked",
            };
            serde_json::json!({
                "access_key": u.access_key,
                "secret_masked": nodaric_s3::masked_secret(),
                "owner": u.owner,
                "status": status,
                "created_ms": u.created_ms,
                "label": u.label,
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::json!({"users": list}))).into_response()
}

/// Body of `/v1/config/users` (user management Task 4): create
/// (`removed=false`) or delete (`removed=true`). Same gate as the s3-user
/// route (G1 + config leadership).
#[derive(Debug, Deserialize)]
pub struct UserRequest {
    pub name: String,
    #[serde(default)]
    pub removed: bool,
}

/// Char rule for user names (carry Task-2): like an access key, plus `-`
/// — non-empty, ASCII alphanumeric + `-`. Checked at the route BEFORE the
/// command, so a name like "has secrets" can never hit the reason
/// matching of the apply (the `has secrets` reason would be a substring
/// collision and answer the wrong code). pub(crate) since user-management
/// Task 6: the UI user routes (ui/users.rs) check the same rule.
pub(crate) fn valid_user_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// User management behind G1 + config leadership (same gate as the
/// s3-user route). POST creates or deletes; the name is validated at the
/// route (see [`valid_user_name`]). Rejections map like the s3-user
/// write: duplicate -> 409 `already_exists`, delete blocked by secrets
/// -> 409 `has_secrets`, unknown user -> 404 `not_found`, rest -> 400.
/// GET lists the users (name + created_ms).
async fn user_write(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<UserRequest>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !valid_user_name(&req.name) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID,
                "error": "name must be non-empty and contain only a-z A-Z 0-9 and - (alphanumeric + dash)",
            })),
        )
            .into_response();
    }
    let (cmd, success) = if req.removed {
        (
            nodaric_config::ConfigCmd::User {
                name: req.name.clone(),
                created_ms: 0,
                removed: true,
            },
            serde_json::json!({"name": req.name, "removed": true}),
        )
    } else {
        let created_ms = now_ms();
        (
            nodaric_config::ConfigCmd::User {
                name: req.name.clone(),
                created_ms,
                removed: false,
            },
            serde_json::json!({"name": req.name, "created_ms": created_ms}),
        )
    };
    match role.execute(cmd).await {
        Ok(resp) if resp.ok => (StatusCode::OK, Json(success)).into_response(),
        Ok(resp) => config_rejection(&resp),
        Err(e) => config_err_response("user write", &e),
    }
}

/// List of users: name + creation time (user management Task 4). The
/// secrets of a user live in the s3-user list (owner = name).
async fn user_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let users = role.local_users().await;
    let list: Vec<serde_json::Value> = users
        .iter()
        .map(|(name, meta)| {
            serde_json::json!({
                "name": name,
                "created_ms": meta.created_ms,
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::json!({"users": list}))).into_response()
}

/// Body of `POST /v1/config/admin-tokens` (Plan 4, Task 2): the
/// 64-character lowercase-hex plaintext from the CLI. The server creates the id,
/// the plaintext is never persisted — only the keyed BLAKE3 hash
/// (`nodaric_config::admin_token_hash`).
#[derive(Debug, Deserialize)]
pub struct AdminTokenCreateRequest {
    pub token: String,
}

/// Create admin token (Plan 4, Task 2) behind G1 + config leadership
/// (same gate as the S3-user route): the id is 8 random bytes as
/// lowercase hex (16 chars), only the hash is committed. 200 = {id, token}
/// ONCE (the plaintext exists nowhere else — ledger rule); 400 on
/// wrong token form (trust boundary: the contract says 64 lowercase hex);
/// rejections/consensus errors mapped like the S3-user write.
async fn admin_token_create(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<AdminTokenCreateRequest>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if req.token.len() != 64
        || !req
            .token
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID,
                "error": "token must be 64 characters of lowercase hex",
            })),
        )
            .into_response();
    }
    let id = random_hex(8);
    let token_hash = nodaric_config::admin_token_hash(&id, &req.token);
    let created_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    match role
        .execute(nodaric_config::ConfigCmd::AdminToken {
            id: id.clone(),
            token_hash,
            created_at_ms,
            revoked: false,
        })
        .await
    {
        Ok(resp) if resp.ok => (
            StatusCode::OK,
            Json(serde_json::json!({"id": id, "token": req.token})),
        )
            .into_response(),
        // Apply rejection is not a consensus error: 400 with a reason (like S3-user).
        Ok(resp) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": resp.reason.unwrap_or_else(|| "rejected".into())
            })),
        )
            .into_response(),
        Err(e) => config_err_response("admin-token create", &e),
    }
}

/// List of admin tokens (Plan 4, Task 2): id + fingerprint (first 8 hex of the
/// hash) + creation time + revoke flag — from the locally applied
/// config view (authoritative, like the S3-user list). Never the plaintext, never
/// the full hash (anti-target rule).
async fn admin_token_list(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let tokens = role.local_admin_tokens().await;
    let list: Vec<serde_json::Value> = tokens
        .iter()
        .map(|(id, rec)| {
            serde_json::json!({
                "id": id,
                "fingerprint": rec.token_hash.chars().take(8).collect::<String>(),
                "created_at_ms": rec.created_at_ms,
                "revoked": rec.revoked,
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::json!({"tokens": list}))).into_response()
}

/// Admin-Token revocieren (Plan 4, Task 2): 204 = revoked; 404 `not_found` —
/// unknown id AND already revoked: the apply rejects both with the same code,
/// so the route commits blindly (Task-1 contract, no precheck needed).
/// Revoked kills the UI sessions of this id at once (Task 3).
async fn admin_token_revoke(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match role
        .execute(nodaric_config::ConfigCmd::AdminToken {
            id,
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        })
        .await
    {
        Ok(resp) if resp.ok => StatusCode::NO_CONTENT.into_response(),
        Ok(resp) => {
            let code = resp
                .code
                .as_deref()
                .unwrap_or(nodaric_config::code::INVALID);
            let status = if code == nodaric_config::code::NOT_FOUND {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_REQUEST
            };
            (
                status,
                Json(serde_json::json!({"code": code, "error": resp.reason})),
            )
                .into_response()
        }
        Err(e) => config_err_response("admin-token revoke", &e),
    }
}

/// Map an apply rejection to HTTP for the user-management surfaces
/// (`/v1/config/s3-users`, `/v1/config/users`): the code is the contract,
/// the reason string is the human text. duplicate/has_secrets -> 409,
/// missing -> 404, the rest (invalid, old data without a code) -> 400.
/// Internal details never leak.
fn config_rejection(resp: &nodaric_config::ConfigResponse) -> Response {
    let code = resp
        .code
        .as_deref()
        .unwrap_or(nodaric_config::code::INVALID);
    let status = match code {
        nodaric_config::code::ALREADY_EXISTS | nodaric_config::code::HAS_SECRETS => {
            StatusCode::CONFLICT
        }
        nodaric_config::code::NOT_FOUND => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    (
        status,
        Json(serde_json::json!(
            {"code": code, "error": resp.reason.as_deref().unwrap_or("rejected")}
        )),
    )
        .into_response()
}

/// Request for `POST /v1/config/buckets` (Plan 3, Task 9; Task 7): bucket
/// name; factor optional — WITHOUT factor the bucket is EC-by-default
/// (`Erasure { k: 2, m: 1 }`, Task 7 scope note (a)), with factor the SM
/// validates it against the committed member register (>= 3, <= data
/// members — T14 lesson: not the watcher copy). Owner defaults to "admin":
/// the admin surface has no user context, the S3 level (Task 10) passes the
/// real owner up.
#[derive(Debug, Deserialize)]
pub(crate) struct BucketCreateRequest {
    pub name: String,
    #[serde(default)]
    pub factor: Option<u16>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// Map a bucket-apply rejection to HTTP: the code is the contract,
/// the reason string is the human text (Plan 3, Task 9; ledger T6->T9:
/// missing -> 404, duplicate -> 409). Internal details never leak.
fn bucket_rejection(resp: &nodaric_config::ConfigResponse) -> Response {
    let code = resp
        .code
        .as_deref()
        .unwrap_or(nodaric_config::code::INVALID);
    let status = match code {
        nodaric_config::code::ALREADY_EXISTS => StatusCode::CONFLICT,
        nodaric_config::code::NOT_FOUND => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    (
        status,
        Json(serde_json::json!({"code": code, "error": resp.reason})),
    )
        .into_response()
}

/// Map ConfigError to 503/500 (like the S3-user write: no leader /
/// redirect is retryable, the rest a server problem).
fn config_err_response(verb: &str, e: &nodaric_config::ConfigError) -> Response {
    tracing::warn!("{verb} failed: {e}");
    let unavailable = matches!(
        e,
        nodaric_config::ConfigError::NoLeader | nodaric_config::ConfigError::ForwardToLeader(_)
    );
    (
        if unavailable {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        },
        Json(serde_json::json!({"error": e.to_string()})),
    )
        .into_response()
}

/// Task 7 scope note (b): validation of a protection change at the HTTP
/// edge, mirroring the SM's factor validation (`check_factor`): erasure
/// needs k >= 1 and m >= 1 (an `Erasure { k: 0 }` would panic inside
/// `ec::encode`) and the cluster needs >= k+m members with data weight;
/// replication mirrors the factor rules (>= 3, <= data members). The data
/// member count comes from the committed member register — the local view
/// here (<= 2 s lag like every route read in this file; the SM stays the
/// last Instanz). `Err(reason)` = reject with 400 `invalid`.
pub(crate) fn check_protection(
    protection: &nodaric_config::BucketProtection,
    data_members: usize,
) -> Result<(), String> {
    use nodaric_config::BucketProtection;
    match protection {
        BucketProtection::Erasure { k, m } => {
            if *k < 1 {
                return Err("erasure needs at least 1 data shard (k >= 1)".into());
            }
            if *m < 1 {
                return Err("erasure needs at least 1 parity shard (m >= 1)".into());
            }
            let need = (*k as usize) + (*m as usize);
            if need > data_members {
                return Err(format!(
                    "erasure {k}+{m} needs at least {need} data members, the cluster has {data_members}"
                ));
            }
            Ok(())
        }
        BucketProtection::Replication { factor } => {
            if *factor < nodaric_config::DEFAULT_BUCKET_FACTOR {
                return Err(format!(
                    "factor must be at least {}",
                    nodaric_config::DEFAULT_BUCKET_FACTOR
                ));
            }
            if (*factor as usize) > data_members {
                return Err(format!(
                    "factor {factor} is greater than the {data_members} data members"
                ));
            }
            Ok(())
        }
    }
}

/// Members with data weight > 0 — same source and filter as the SM's
/// `data_members` (committed member register, local view).
pub(crate) async fn data_member_count(role: &nodaric_config::ConfigRole) -> usize {
    role.local_shard_map()
        .await
        .members
        .values()
        .filter(|p| p.data_weight > 0)
        .count()
}

/// Create bucket (Plan 3, Task 9) behind G1 + config leadership (same
/// gate like the split seams): 201 = created; 409 `already_exists`; 400
/// `invalid_factor` / `invalid`. The factor is validated in the SM against the
/// committed member register (>= 3, <= data weight minus
/// glieder). Task 7 scope note (a): WITHOUT factor the bucket is EC-by-
/// default (`AddBucket` -> `Erasure { k: 2, m: 1 }`, guarded against the
/// data member count); an explicit factor stays the replication opt-in.
async fn bucket_create(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<BucketCreateRequest>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if req.name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID,
                "error": "name missing",
            })),
        )
            .into_response();
    }
    let owner = req.owner.unwrap_or_else(|| "admin".to_string());
    let created_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // Task 7: the EC default needs >= k+m data members BEFORE the commit
    // (scope note (b)) — the guard runs at the edge, the SM stays the last
    // Instanz for the factor rules.
    let (cmd, protection) = match req.factor {
        Some(factor) => (
            nodaric_config::ConfigCmd::AddBucketWithFactor {
                name: req.name.clone(),
                owner: owner.clone(),
                created_at,
                factor,
            },
            nodaric_config::BucketProtection::Replication { factor },
        ),
        None => {
            let protection = nodaric_config::BucketProtection::default();
            let data_members = data_member_count(&role).await;
            if let Err(reason) = check_protection(&protection, data_members) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "code": nodaric_config::code::INVALID,
                        "error": reason,
                    })),
                )
                    .into_response();
            }
            (
                nodaric_config::ConfigCmd::AddBucket {
                    name: req.name.clone(),
                    owner: owner.clone(),
                    created_at,
                },
                protection,
            )
        }
    };
    match role.execute(cmd).await {
        Ok(resp) if resp.ok => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "name": req.name,
                "factor": req.factor.unwrap_or(nodaric_config::DEFAULT_BUCKET_FACTOR),
                "owner": owner,
                "created_at": created_at,
                "protection": protection,
            })),
        )
            .into_response(),
        Ok(resp) => bucket_rejection(&resp),
        Err(e) => config_err_response("bucket create", &e),
    }
}

/// Delete bucket (Plan 3, Task 9): 204 = deleted; 404 `not_found`. The
/// empty-bucket rule (409 on a non-empty bucket) is deliberately NOT here:
/// the config SM knows no objects — the mapping landed in Task 10 on the
/// S3 level (ledger split, Ruling Task 9).
async fn bucket_delete(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match role
        .execute(nodaric_config::ConfigCmd::RemoveBucket { name: name.clone() })
        .await
    {
        Ok(resp) if resp.ok => StatusCode::NO_CONTENT.into_response(),
        Ok(resp) => bucket_rejection(&resp),
        Err(e) => config_err_response("bucket delete", &e),
    }
}

/// Request for `PATCH /v1/config/buckets/{name}` (Plan 4, Task 4; Task 7):
/// factor, owner and/or protection change; all fields optional, at least
/// one. Factor and protection are the same axis — if both are given, the
/// protection wins (it commits last).
#[derive(Debug, Deserialize)]
pub(crate) struct BucketPatchRequest {
    #[serde(default)]
    pub factor: Option<u16>,
    #[serde(default)]
    pub owner: Option<String>,
    /// Task 7: switch the data protection (`SetBucketProtection`); the
    /// value is guarded at the edge ([`check_protection`]).
    #[serde(default)]
    pub protection: Option<nodaric_config::BucketProtection>,
}

/// Patch bucket factor/owner/protection (Plan 4, Task 4; Task 7): the UI
/// bucket routes have no own consensus path on followers — this endpoint is
/// their forward target (same `split_guard` order as create/delete: G1 +
/// leadership). The fields are committed one AFTER the other (factor first,
/// protection last — if both were given, the protection wins); if a later
/// part fails, the earlier stay applied (partial apply — the client sees the
/// code of the rejected part). An empty owner and an invalid protection are
/// caught EARLY so the most common partial applies never happen; the SM
/// stays the last Instanz (`invalid_owner`, the guard).
async fn bucket_patch(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(req): Json<BucketPatchRequest>,
) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if req.factor.is_none() && req.owner.is_none() && req.protection.is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID,
                "error": "neither factor, owner nor protection given",
            })),
        )
            .into_response();
    }
    if req.owner.as_deref() == Some("") {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID_OWNER,
                "error": "owner must not be empty",
            })),
        )
            .into_response();
    }
    // Task 7 scope note (b): the protection guard runs EARLY (like the
    // empty-owner catch) — an invalid protection must not half-apply with
    // the other fields.
    if let Some(protection) = &req.protection {
        let data_members = data_member_count(&role).await;
        if let Err(reason) = check_protection(protection, data_members) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "code": nodaric_config::code::INVALID,
                    "error": reason,
                })),
            )
                .into_response();
        }
    }
    if let Some(factor) = req.factor {
        match role
            .execute(nodaric_config::ConfigCmd::SetBucketFactor {
                name: name.clone(),
                factor,
            })
            .await
        {
            Ok(resp) if resp.ok => {}
            Ok(resp) => return bucket_rejection(&resp),
            Err(e) => return config_err_response("bucket patch factor", &e),
        }
    }
    if let Some(owner) = req.owner {
        match role
            .execute(nodaric_config::ConfigCmd::SetBucketOwner {
                name: name.clone(),
                owner,
            })
            .await
        {
            Ok(resp) if resp.ok => {}
            Ok(resp) => return bucket_rejection(&resp),
            Err(e) => return config_err_response("bucket patch owner", &e),
        }
    }
    if let Some(protection) = req.protection {
        match role
            .execute(nodaric_config::ConfigCmd::SetBucketProtection {
                name: name.clone(),
                protection,
            })
            .await
        {
            Ok(resp) if resp.ok => {}
            Ok(resp) => return bucket_rejection(&resp),
            Err(e) => return config_err_response("bucket patch protection", &e),
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Bucket list (Plan 3, Task 9; Task 7): name, factor, owner, created_at
/// and the data protection — from the locally applied config view
/// (authoritative, like the S3-user list).
async fn bucket_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let map = role.local_shard_map().await;
    let list: Vec<serde_json::Value> = map
        .buckets
        .iter()
        .map(|(name, b)| {
            serde_json::json!({
                "name": name,
                "factor": b.factor,
                "owner": b.owner,
                "created_at": b.created_at,
                "protection": b.protection,
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::json!({"buckets": list}))).into_response()
}

// ---------------------------------------------------------------------------
// S3 surface (Plan 3, Task 10): node-side backend
// ---------------------------------------------------------------------------

/// Backend of the S3 handlers: config role (client_write for the bucket
/// commands — same path as the G1-admin route) + MetaService (empty-check
/// of DeleteBucket, ledger H-a; object register + merge engine) +
/// chunk store/ring (Task-5/6 pipelines, Task 11). The layer rule
/// forces this here: nodaric-s3 does not know Config/Meta/Data (cycle via
/// `S3User`), the node is the adapter (pattern like the
/// `RaftInstance`-Trait in raftbase).
///
/// When the node writes on a FOLLOWER, the write goes exactly once via
/// HTTP to the G1-admin route of the leader (house pattern for client-facing
/// writes — the meta API also forwards exactly once; the G1 route
/// itself does not forward, so no hop loop). For object
/// writes the register commit (the data fragments are already replicated
/// — content-addressed); the S3 client does not need to know the leader:
/// "S3 gateway on every node".
#[derive(Clone)]
pub(crate) struct S3NodeBackend {
    role: Arc<nodaric_config::ConfigRole>,
    meta: Arc<nodaric_meta::MetaService>,
    /// Chunk store of this node (WriteDeps field `data` — reserved for
    /// T12/T14, as in the pipeline docs).
    chunks: Arc<ChunkStore>,
    /// `[cluster]` id — cluster_id of the data ring (ledger M1: the ring
    /// is built from the committed membership, data_e2e `ring_of`).
    cluster_id: String,
    /// Canonical secret hex (G1 header) for the forwarding client.
    secret_hex: String,
}

impl S3NodeBackend {
    pub(crate) fn new(
        role: Arc<nodaric_config::ConfigRole>,
        meta: Arc<nodaric_meta::MetaService>,
        chunks: Arc<ChunkStore>,
        cluster_id: String,
        secret_hex: String,
    ) -> Self {
        Self {
            role,
            meta,
            chunks,
            cluster_id,
            secret_hex,
        }
    }
}

/// Context of an object operation: bucket FACTOR (ledger H2 — from the
/// committed config map) + data ring from the SAME map
/// (membership -> RingMember, data_e2e `ring_of` pattern: public_key
/// LITERALLY from PeerWire, Base64). `None` = bucket not in the
/// register (NoSuchBucket semantics). Free function (not method):
/// the trait methods box their futures over clones.
async fn object_ctx_for(
    role: &Arc<nodaric_config::ConfigRole>,
    cluster_id: &str,
    bucket: &str,
) -> Option<ObjectCtx> {
    let map = role.local_shard_map().await;
    let bucket_info = map.buckets.get(bucket)?;
    let protection = bucket_info.protection.clone();
    let members: Vec<nodaric_data::write::RingMember> = map
        .members
        .values()
        .filter_map(|w| {
            Some(nodaric_data::write::RingMember {
                node_id: w.node_id.parse().ok()?,
                public_key: w.public_key.clone(),
                addr: w.addr.clone(),
                data_weight: w.data_weight,
            })
        })
        .collect();
    Some(ObjectCtx {
        protection,
        ring: nodaric_data::write::RingInfo {
            cluster_id: cluster_id.to_string(),
            members,
        },
    })
}

/// Context of an object operation (see `object_ctx_for`).
struct ObjectCtx {
    /// Bucket data protection (ec-hybrid plan, Task 3): the write paths
    /// branch on it (EC shards vs. replicated fragments) — single-PUT and
    /// multipart alike (Task 9 migrated the multipart path off the factor;
    /// the factor lives on in the bucket register / UI only).
    protection: nodaric_config::BucketProtection,
    ring: nodaric_data::write::RingInfo,
}

/// WriteDeps for the Task-5/6 pipelines from the context + the
/// backend references (the chunk store is the `data` field — the pipeline
/// talks to the owners via HTTP, the field is reserved for T12/T14).
fn write_deps(
    meta: &Arc<nodaric_meta::MetaService>,
    chunks: &Arc<ChunkStore>,
    ctx: &ObjectCtx,
) -> nodaric_data::write::WriteDeps {
    nodaric_data::write::WriteDeps {
        meta: meta.clone(),
        data: chunks.clone(),
        ring: ctx.ring.clone(),
    }
}

/// AsyncRead adapter over an axum body (Task 11: the put handler
/// streams the client body unbroken into the Task-5 pipeline —
/// no buffering beyond fragment size, the 16-MiB rule stays
/// in the pipeline). One buffer piece per stream chuck; the pipeline
/// reads with its own 16-MiB buffer.
struct AxumBodyReader {
    stream: Option<futures::stream::BoxStream<'static, Result<axum::body::Bytes, axum::Error>>>,
    buf: Vec<u8>,
    eof: bool,
}

impl AxumBodyReader {
    fn new(body: axum::body::Body) -> Self {
        use futures::StreamExt;
        Self {
            stream: Some(body.into_data_stream().boxed()),
            buf: Vec::new(),
            eof: false,
        }
    }
}

impl futures::AsyncRead for AxumBodyReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = &mut *self;
        loop {
            if !this.buf.is_empty() {
                let n = std::cmp::min(buf.len(), this.buf.len());
                buf[..n].copy_from_slice(&this.buf[..n]);
                this.buf.drain(..n);
                return std::task::Poll::Ready(std::io::Result::Ok(n));
            }
            if this.eof {
                return std::task::Poll::Ready(std::io::Result::Ok(0));
            }
            use futures::stream::StreamExt;
            let mut pinned = std::pin::Pin::new(this.stream.as_mut().expect("stream set to eof"));
            match pinned.poll_next_unpin(cx) {
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    this.buf.extend_from_slice(&chunk);
                }
                std::task::Poll::Ready(Some(Err(_))) => {
                    this.eof = true;
                    this.buf.clear();
                    return std::task::Poll::Ready(std::io::Result::Err(std::io::Error::other(
                        "body-stream",
                    )));
                }
                std::task::Poll::Ready(None) => {
                    this.eof = true;
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

/// Lowercase hex (register rows travel as hex over the
/// forward body — compact and unambiguous).
fn hex_bytes(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok())
        .collect()
}

/// Random bytes as lowercase hex — same OS random path as `generate_user`
/// (nodaric-s3): getrandom 0.4. 8 bytes = admin token id (16 chars, route),
/// 32 bytes = admin token plaintext (64 chars, CLI side).
pub(crate) fn random_hex(len: usize) -> String {
    let mut buf = vec![0u8; len];
    getrandom::fill(&mut buf).expect("no random generator available");
    hex_bytes(&buf)
}

/// Leader address from the committed membership (same source as the
/// redirects of the node runtime); unknown/empty -> None. pub(crate) since
/// Plan 4 Task 4: the UI bucket routes (ui/buckets.rs) forward with the
/// same pattern to the G1-admin route of the leader.
pub(crate) async fn leader_addr(
    role: &Arc<nodaric_config::ConfigRole>,
    id: nodaric_raftbase::NodeId,
) -> Option<String> {
    role.nodes()
        .await
        .get(&id)
        .map(|n| n.addr.clone())
        .filter(|a| !a.is_empty())
}

/// One-shot forwarding attempt of a bucket write to the G1-admin
/// route of the leader. The response codes of the admin route (201/204, 409, 404,
/// 400, 503) are mapped to S3 codes — same order as
/// `config_rejection_to_s3`. One attempt, no retry loop: a dead leader
/// is a retryable 503 case for the S3 client.
async fn forward_bucket_write(
    secret_hex: &str,
    addr: &str,
    method: reqwest::Method,
    path: String,
    body: Option<serde_json::Value>,
) -> Result<(), S3Error> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .map_err(|_| S3Error::InternalError)?;
    let mut req = client
        .request(method, format!("http://{addr}{path}"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex);
    if let Some(body) = body {
        req = req.json(&body);
    }
    let res = req.send().await.map_err(|_| S3Error::ServiceUnavailable)?;
    let status = res.status();
    if status.is_success() {
        return Ok(());
    }
    match status.as_u16() {
        409 => Err(S3Error::BucketAlreadyExists),
        404 => Err(S3Error::NoSuchBucket),
        400 => Err(S3Error::InvalidRequest),
        503 => Err(S3Error::ServiceUnavailable),
        _ => Err(S3Error::InternalError),
    }
}

/// Seconds since the epoch (like the G1 bucket create). pub(crate) since
/// Plan 4 Task 4: the UI bucket routes write the same register unit.
pub(crate) fn now_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Config-apply rejection -> S3 code (ledger H-c; table in the
/// task-10-report): duplicate -> BucketAlreadyExists, missing -> NoSuchBucket,
/// the rest (invalid_factor/invalid) -> InvalidRequest.
fn config_rejection_to_s3(resp: &nodaric_config::ConfigResponse) -> S3Error {
    match resp.code.as_deref() {
        Some(nodaric_config::code::ALREADY_EXISTS) => S3Error::BucketAlreadyExists,
        Some(nodaric_config::code::NOT_FOUND) => S3Error::NoSuchBucket,
        _ => S3Error::InvalidRequest,
    }
}

/// Consensus error -> S3 code: no leader / redirect is retryable (503),
/// the rest a server problem (500) — same order as
/// `config_err_response` on the G1 surface.
fn config_error_to_s3(e: &nodaric_config::ConfigError) -> S3Error {
    match e {
        nodaric_config::ConfigError::NoLeader | nodaric_config::ConfigError::ForwardToLeader(_) => {
            S3Error::ServiceUnavailable
        }
        _ => S3Error::InternalError,
    }
}

impl nodaric_s3::S3Backend for S3NodeBackend {
    fn s3_users(&self) -> BoxFuture<'static, BTreeMap<String, S3User>> {
        let role = self.role.clone();
        Box::pin(async move { role.local_s3_users().await })
    }

    fn create_bucket(
        &self,
        name: String,
        owner: String,
    ) -> BoxFuture<'static, Result<(), S3Error>> {
        let role = self.role.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            // Task 7 scope note (a): S3 CreateBucket has no protection
            // parameter — the default is EC(2,1) (`AddBucket`), NOT
            // replication. The EC default needs >= k+m data members
            // (scope note (b)): the guard runs here (fail = InvalidRequest,
            // the S3 contract for a bad parameter); the forward path lets
            // the leader's G1 route apply the same default + guard.
            // Owner = access key of the user (ledger H-b).
            let protection = nodaric_config::BucketProtection::default();
            let data_members = data_member_count(&role).await;
            if check_protection(&protection, data_members).is_err() {
                return Err(S3Error::InvalidRequest);
            }
            let cmd = nodaric_config::ConfigCmd::AddBucket {
                name: name.clone(),
                owner: owner.clone(),
                created_at: now_epoch_secs(),
            };
            match role.execute(cmd).await {
                Ok(resp) if resp.ok => Ok(()),
                Ok(resp) => Err(config_rejection_to_s3(&resp)),
                // Follower: exactly one forward to the G1-admin route of the
                // leader (owner built like locally — same semantics; no
                // factor: the leader's create route applies the EC default).
                Err(nodaric_config::ConfigError::ForwardToLeader(Some(id))) => {
                    match leader_addr(&role, id).await {
                        Some(addr) => {
                            forward_bucket_write(
                                &secret_hex,
                                &addr,
                                reqwest::Method::POST,
                                "/v1/config/buckets".to_string(),
                                Some(serde_json::json!({
                                    "name": name,
                                    "owner": owner,
                                })),
                            )
                            .await
                        }
                        None => Err(S3Error::ServiceUnavailable),
                    }
                }
                Err(e) => Err(config_error_to_s3(&e)),
            }
        })
    }

    fn delete_bucket(&self, name: String) -> BoxFuture<'static, Result<(), S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            // Ledger H-a: empty check BEFORE RemoveBucket. Object-register-key
            // prefix `bucket\0` (encoding like object_key/MetaKey). After
            // an auto-split the bucket range can span SEVERAL meta shards
            // — a single shard_for(prefix) shard misses
            // rows in the right shard (silent deletion of a full
            // bucket; Task 10 review finding). So scan over all
            // shards whose range intersects [prefix, upper); limit=1 per
            // shard is enough for the emptiness question. Empty result +
            // bucket in the map => no row anywhere => empty (documented
            // case); NoSuchBucket still comes from RemoveBucket.
            let prefix = nodaric_meta::object_key(&name, "");
            // Exclusive upper bound: last byte is NUL (valid_bucket_name
            // at the edge excludes empty/NUL-containing names), +1 => 0x01,
            // no overflow. (shortcut: prefix_upper of the meta API covers
            // 0xFF chains, but is private — for a \0 prefix this line is enough;
            // no pub needed.)
            let mut upper = prefix.clone();
            *upper.last_mut().expect("prefix ends on NUL") += 1;
            for shard in meta.shards_intersecting(&prefix, Some(&upper)) {
                // Shard not replicated locally: 503 — emptiness cannot be
                // proven (fail-closed, nothing deleted).
                let Some(handle) = meta.pinned_handle(shard.id).await else {
                    return Err(S3Error::ServiceUnavailable);
                };
                // Local read of the replicated SM: pinned_handle has NO
                // leader semantics; apply lag tolerated (the row arrives via
                // replication, the next check sees it).
                match handle.sm.list(&prefix, None, 1) {
                    Ok(rows) if !rows.is_empty() => return Err(S3Error::BucketNotEmpty),
                    Ok(_) => {}
                    Err(_) => return Err(S3Error::InternalError),
                }
            }
            match role
                .execute(nodaric_config::ConfigCmd::RemoveBucket { name: name.clone() })
                .await
            {
                Ok(resp) if resp.ok => Ok(()),
                Ok(resp) => Err(config_rejection_to_s3(&resp)),
                // Follower: empty check already ran HERE (object register is
                // replicated); the admin route is deliberately lenient (Remove-
                // bucket knows no objects) — exactly one forward.
                Err(nodaric_config::ConfigError::ForwardToLeader(Some(id))) => {
                    match leader_addr(&role, id).await {
                        Some(addr) => {
                            forward_bucket_write(
                                &secret_hex,
                                &addr,
                                reqwest::Method::DELETE,
                                // Review-minor: name as a percent-encoded
                                // path segment — / ? # % would redirect the forward
                                // (segment/fragment boundary). The
                                // G1 route (axum Path) decodes back.
                                format!(
                                    "/v1/config/buckets/{}",
                                    percent_encoding::utf8_percent_encode(
                                        &name,
                                        percent_encoding::NON_ALPHANUMERIC
                                    )
                                ),
                                None,
                            )
                            .await
                        }
                        None => Err(S3Error::ServiceUnavailable),
                    }
                }
                Err(e) => Err(config_error_to_s3(&e)),
            }
        })
    }

    fn bucket_exists(&self, name: String) -> BoxFuture<'static, bool> {
        let role = self.role.clone();
        Box::pin(async move { role.local_shard_map().await.contains_bucket(&name) })
    }

    fn list_buckets(&self) -> BoxFuture<'static, Vec<BucketEntry>> {
        let role = self.role.clone();
        Box::pin(async move {
            role.local_shard_map()
                .await
                .buckets
                .iter()
                .map(|(name, b)| BucketEntry {
                    name: name.clone(),
                    created_at: b.created_at,
                    owner: b.owner.clone(),
                })
                .collect()
        })
    }

    // -- Object operations (Plan 3, Task 11) — against the Task-5/6-
    // pipelines; the bucket protection from the config map goes into
    // the single-PUT pipeline (ec-hybrid plan, Task 3; ledger H2
    // lineage — the factor was the parameter before).

    fn put_object(
        &self,
        bucket: String,
        key: String,
        content_type: Option<String>,
        body: axum::body::Body,
    ) -> BoxFuture<'static, Result<ObjectPut, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            // Bucket register: protection + existence (ec-hybrid plan,
            // Task 3; ledger H2 lineage) — one map read.
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            let reader = AxumBodyReader::new(body);
            match nodaric_data::write::put_object(
                &deps,
                &bucket,
                &key,
                reader,
                content_type,
                ctx.protection.clone(),
            )
            .await
            {
                Ok(out) => Ok(ObjectPut {
                    etag: out.etag,
                    size: out.size,
                    mtime_ms: out.mtime_ms,
                    version: out.version,
                }),
                // Follower: the data fragments are already replicated
                // (content-addressed); only the register commit forwards
                // exactly once to the G1 route of the leader (house pattern,
                // task-10-report §6 — one attempt, no hop loop).
                Err(WriteError::Follower {
                    key: rkey,
                    value,
                    leader,
                }) => match forward_target(&role, leader).await {
                    Some(addr) => forward_register_put(&secret_hex, &addr, &rkey, &value).await,
                    None => Err(S3Error::ServiceUnavailable),
                },
                Err(e) => Err(put_error_to_s3(&e)),
            }
        })
    }

    fn get_object(
        &self,
        bucket: String,
        key: String,
        range: Option<ByteRange>,
    ) -> BoxFuture<'static, Result<ObjectGet, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            // S3 wire range -> pipeline type (layer rule: nodaric-s3
            // does not know nodaric-data — translation here).
            let pipeline_range = range.map(|r| match r {
                ByteRange::FromTo(a, b) => nodaric_data::write::ByteRange::FromTo(a, b),
                ByteRange::From(a) => nodaric_data::write::ByteRange::From(a),
                ByteRange::Suffix(n) => nodaric_data::write::ByteRange::Suffix(n),
            });
            // Register row: locally linearizable, or — on a meta-
            // Follower — forwards once (Task 13, Read-Forwarding).
            // Then manifest + fragments run LOCALLY (the data ring is
            // node-crossing; only the register read needs the
            // leader of the meta group).
            let rkey = nodaric_meta::object_key(&bucket, &key);
            let register = match nodaric_data::write::head_object(&deps, &bucket, &key).await {
                Ok(register) => Ok(register),
                Err(ReadError::Meta(_)) => {
                    match forward_register_read(&secret_hex, &meta, &rkey).await {
                        Ok(Some(value)) => {
                            nodaric_meta::parse_register(&value).map_err(|_| S3Error::InternalError)
                        }
                        Ok(None) => Err(S3Error::NoSuchKey),
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(read_error_to_s3(&e)),
            };
            let register = register?;
            match nodaric_data::write::get_object_stream(&deps, register, pipeline_range).await {
                Ok(data) => {
                    // Streaming contract (Task 9): the body goes through as
                    // fragment-sized chunks — the node never holds the whole
                    // object (memory bounded by FRAGMENT_SIZE). A mid-stream
                    // error truncates the response (the headers are already
                    // sent); the S3 code name is the error text (no internal
                    // details leak — same rule as the error XML).
                    let body = data
                        .chunks
                        .map_err(|e| std::io::Error::other(read_error_to_s3(&e).code()))
                        .boxed();
                    Ok(ObjectGet {
                        meta: ObjectMeta {
                            size: data.register.size,
                            etag: data.register.etag,
                            mtime_ms: data.register.mtime_ms,
                            content_type: data.register.content_type,
                        },
                        body,
                        range: data.range,
                    })
                }
                Err(e) => Err(read_error_to_s3(&e)),
            }
        })
    }

    fn head_object(
        &self,
        bucket: String,
        key: String,
    ) -> BoxFuture<'static, Result<ObjectMeta, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            // head_object needs no factor (no chunk fetch) — the
            // context provides bucket existence (NoSuchBucket semantics).
            // Read-forwarding like the GET (Task 13): a follower forwards
            // the row read to the meta-shard leader.
            let rkey = nodaric_meta::object_key(&bucket, &key);
            match nodaric_data::write::head_object(&deps, &bucket, &key).await {
                Ok(register) => Ok(ObjectMeta {
                    size: register.size,
                    etag: register.etag,
                    mtime_ms: register.mtime_ms,
                    content_type: register.content_type,
                }),
                Err(ReadError::Meta(_)) => {
                    match forward_register_read(&secret_hex, &meta, &rkey).await {
                        Ok(Some(value)) => {
                            let register = nodaric_meta::parse_register(&value)
                                .map_err(|_| S3Error::InternalError)?;
                            Ok(ObjectMeta {
                                size: register.size,
                                etag: register.etag,
                                mtime_ms: register.mtime_ms,
                                content_type: register.content_type,
                            })
                        }
                        Ok(None) => Err(S3Error::NoSuchKey),
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(read_error_to_s3(&e)),
            }
        })
    }

    fn delete_object(
        &self,
        bucket: String,
        key: String,
    ) -> BoxFuture<'static, Result<bool, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            match nodaric_data::write::delete_object(&deps, &bucket, &key).await {
                Ok(existed) => Ok(existed),
                // Follower: exactly one forward of the delete to the G1 route
                // of the leader (pre-read or commit — both report
                // follower in a structured way). The key field is the FULL
                // register key (`bucket\0key`) — not the S3 key.
                Err(DeleteError::Follower { key, leader }) => {
                    match forward_target(&role, leader).await {
                        Some(addr) => forward_register_delete(&secret_hex, &addr, &key).await,
                        None => Err(S3Error::ServiceUnavailable),
                    }
                }
                Err(e) => Err(delete_error_to_s3(&e)),
            }
        })
    }

    fn list_objects_v2(
        &self,
        bucket: String,
        params: ListParams,
    ) -> BoxFuture<'static, Result<ListOutcome, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        Box::pin(async move {
            // bucket existence (one map read; NoSuchBucket semantics).
            if !role.local_shard_map().await.buckets.contains_key(&bucket) {
                return Err(S3Error::NoSuchBucket);
            }
            // S3-Form -> Register-Keys: `bucket\0` + prefix (object_key —
            // same encoding as the pipeline).
            let prefix = nodaric_meta::object_key(&bucket, &params.prefix);
            // Exclusive upper bound: last byte +1 (shortcut like in the
            // delete_bucket empty check — the prefix is valid UTF-8
            // and ends at the NUL separator at the earliest, no 0xFF-
            // overflow possible; prefix_upper of the meta API covers
            // 0xFF chains, but is private).
            let mut upper = prefix.clone();
            *upper.last_mut().expect("object key not empty") += 1;
            // Cursor: continuation-token has priority over start-after
            // (S3 semantics); both in S3 form -> re-encoded.
            let start_after = params
                .continuation_token
                .or(params.start_after)
                .map(|s| nodaric_meta::object_key(&bucket, &s));
            // delimiter: clamped to '/' at the wire edge (parse_list_params).
            let delimiter = params
                .delimiter
                .as_deref()
                .and_then(|d| d.as_bytes().first().copied());
            let outcome = nodaric_meta::api::merged_prefix_scan(
                &meta,
                &prefix,
                Some(&upper),
                delimiter,
                start_after.as_deref(),
                params.max_keys,
                /*skip_register=*/ false,
            )
            .await
            .map_err(|_| S3Error::ServiceUnavailable)?;
            // Raw hit -> S3 form: cut off `bucket\0`, read record.
            let strip = bucket.len() + 1;
            let mut contents = Vec::new();
            let mut common_prefixes = Vec::new();
            for e in outcome.entries {
                match e {
                    nodaric_meta::api::RawLogical::Content(l) => {
                        let Some(key) = raw_to_s3_key(&l.key, strip) else {
                            continue;
                        };
                        // shortcut: rows that do not parse as an object register
                        // are not S3 objects — they can only exist via
                        // direct write to the meta API (test/admin)
                        // skipped quietly instead of failing the whole
                        // page.
                        let Ok(register) = nodaric_meta::parse_register(&l.value) else {
                            continue;
                        };
                        contents.push(ListedObject {
                            key,
                            size: register.size,
                            etag: register.etag,
                            mtime_ms: register.mtime_ms,
                        });
                    }
                    nodaric_meta::api::RawLogical::CommonPrefix(cp) => {
                        if let Some(p) = raw_to_s3_key(&cp, strip) {
                            common_prefixes.push(p);
                        }
                    }
                }
            }
            let next_token = outcome.next_raw.and_then(|r| raw_to_s3_key(&r, strip));
            Ok(ListOutcome {
                contents,
                common_prefixes,
                truncated: outcome.truncated,
                next_token,
            })
        })
    }

    // -- Multipart operations (Plan 3, Task 12) — against the Task-12-
    // pipeline (session row under `!uploads/...`, part chunks,
    // manifest assembly). The bucket FACTOR goes as `replication` into the
    // pipeline (ledger H2 — also for part placement). Follower:
    // the session row READ forwards once to the meta-shard leader
    // (Task 13 — read-forwarding, `read_session_or_forward`); the
    // row COMMITS forward like PUT/DELETE exactly once to the G1-
    // register route (the computed result sits in the follower error).

    fn create_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<(), S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            match nodaric_data::multipart::create_upload(&deps, &bucket, &key, &upload_id).await {
                Ok(()) => Ok(()),
                Err(UploadError::Follower {
                    key, value, leader, ..
                }) => match forward_target(&role, leader).await {
                    Some(addr) => forward_register_put(&secret_hex, &addr, &key, &value)
                        .await
                        .map(|_| ()),
                    None => Err(S3Error::ServiceUnavailable),
                },
                Err(e) => Err(upload_error_to_s3(&e)),
            }
        })
    }

    fn upload_part(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        part_number: u32,
        body: axum::body::Body,
    ) -> BoxFuture<'static, Result<PartPut, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            // Pre-check: session exists + open (early NoSuchUpload —
            // no chunk for a dead session; read-forwarding like the
            // GET, Task 13).
            let Some(row) =
                read_session_or_forward(&secret_hex, &meta, &deps, &bucket, &key, &upload_id)
                    .await?
            else {
                return Err(S3Error::NoSuchUpload);
            };
            if row.phase != nodaric_meta::SessionPhase::Open {
                return Err(S3Error::NoSuchUpload);
            }
            // body -> chunk + part meta (bucket protection; NO row commit
            // here — it sits atomically at the leader).
            let part = nodaric_data::multipart::stage_part(
                &deps,
                &bucket,
                &key,
                &upload_id,
                part_number,
                AxumBodyReader::new(body),
                ctx.protection.clone(),
            )
            .await
            .map_err(|e| upload_error_to_s3(&e))?;
            // Row update atomically at the leader (Task 13: parallel parts —
            // the loser read-modify-write lost updates).
            let skey = nodaric_meta::session_key(&bucket, &key, &upload_id);
            add_session_part_via_leader(&secret_hex, &meta, &skey, &part).await?;
            Ok(PartPut {
                etag: hex_bytes(&part.md5),
            })
        })
    }

    fn list_parts(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<PartsList, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            // list_parts needs no factor (no chunk fetch) — the
            // context provides bucket existence (NoSuchBucket semantics).
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            // Session row: local or forward (Task 13 — read-forwarding).
            let Some(row) =
                read_session_or_forward(&secret_hex, &meta, &deps, &bucket, &key, &upload_id)
                    .await?
            else {
                return Err(S3Error::NoSuchUpload);
            };
            match nodaric_data::multipart::list_parts_with_session(row) {
                Ok(row) => Ok(PartsList {
                    created_at_ms: row.created_at_ms,
                    parts: row
                        .parts
                        .iter()
                        .map(|p| PartInfo {
                            part_number: p.part_number,
                            size: p.size,
                            etag: hex_bytes(&p.md5),
                        })
                        .collect(),
                }),
                Err(e) => Err(upload_error_to_s3(&e)),
            }
        })
    }

    fn complete_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        parts: Vec<CompletePart>,
    ) -> BoxFuture<'static, Result<CompleteOut, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            let parts_req: Vec<PartRequest> = parts
                .into_iter()
                .map(|p| PartRequest {
                    part_number: p.part_number,
                    etag: p.etag,
                })
                .collect();
            // Session row: local or forward (Task 13 — read-forwarding).
            let row = read_session_or_forward(&secret_hex, &meta, &deps, &bucket, &key, &upload_id)
                .await?;
            // Task 6: the session key for the lock eviction at the end.
            let skey = nodaric_meta::session_key(&bucket, &key, &upload_id);
            match row {
                Some(r) if r.phase == nodaric_meta::SessionPhase::Open => {
                    match nodaric_data::multipart::complete_upload_with_session(
                        &deps, r, &bucket, &key, &upload_id, &parts_req, ctx.protection.clone(),
                    )
                    .await
                    {
                        Ok(out) => {
                            evict_session_lock(&skey);
                            Ok(CompleteOut {
                                etag: out.etag,
                                size: out.size,
                            })
                        }
                        Err(UploadError::Follower {
                            key: rkey,
                            value,
                            leader,
                            result,
                        }) => match forward_target(&role, leader).await {
                            Some(addr) => {
                                if value.is_empty() {
                                    // Only the row deleter hangs (register
                                    // stands): forward of the delete.
                                    forward_register_delete(&secret_hex, &addr, &rkey).await?;
                                } else {
                                    // forward the register row, then delete the
                                    // session row (both to the
                                    // leader — it knows the session row
                                    // no other way).
                                    forward_register_put(&secret_hex, &addr, &rkey, &value).await?;
                                    forward_register_delete(&secret_hex, &addr, &skey).await?;
                                }
                                evict_session_lock(&skey);
                                match result {
                                    FollowerResult::Complete(r) => Ok(CompleteOut {
                                        etag: r.etag,
                                        size: r.size,
                                    }),
                                    _ => Err(S3Error::InternalError),
                                }
                            }
                            None => Err(S3Error::ServiceUnavailable),
                        },
                        Err(e) => Err(upload_error_to_s3(&e)),
                    }
                }
                // Idempotency (Task 12): row gone or completed -> the
                // register is the truth (read-forwarding as always).
                // Task 6: both branches mean session end — eviction.
                Some(r) if r.phase == nodaric_meta::SessionPhase::Completed => {
                    evict_session_lock(&skey);
                    idempotent_complete_from_register(&secret_hex, &meta, &deps, &bucket, &key)
                        .await
                }
                // Aborted (or other phase): NoSuchUpload — Task-12 semantics.
                Some(_) => {
                    evict_session_lock(&skey);
                    Err(S3Error::NoSuchUpload)
                }
                None => {
                    evict_session_lock(&skey);
                    idempotent_complete_from_register(&secret_hex, &meta, &deps, &bucket, &key)
                        .await
                }
            }
        })
    }

    fn abort_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<bool, S3Error>> {
        let role = self.role.clone();
        let meta = self.meta.clone();
        let chunks = self.chunks.clone();
        let cluster_id = self.cluster_id.clone();
        let secret_hex = self.secret_hex.clone();
        Box::pin(async move {
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            // Task 6: the session key for the lock eviction at the end.
            let skey = nodaric_meta::session_key(&bucket, &key, &upload_id);
            // Session row: local or forward (Task 13 — read-forwarding).
            // Row gone = Gone (the S3 layer answers 404 NoSuchUpload).
            let Some(row) =
                read_session_or_forward(&secret_hex, &meta, &deps, &bucket, &key, &upload_id)
                    .await?
            else {
                evict_session_lock(&skey); // Row already gone — entry is orphaned
                return Ok(false);
            };
            match nodaric_data::multipart::abort_upload_with_session(
                &deps, row, &bucket, &key, &upload_id,
            )
            .await
            {
                Ok(AbortOutcome::Aborted) => {
                    evict_session_lock(&skey);
                    Ok(true)
                }
                Ok(AbortOutcome::Gone) => {
                    evict_session_lock(&skey);
                    Ok(false)
                }
                Err(UploadError::Follower {
                    key,
                    value: _,
                    leader,
                    result,
                }) => {
                    // The abort forward is always a row deleter (the
                    // part chunks stay as orphans — the
                    // orphan GC collects them with reference checks, ledger H1).
                    match forward_target(&role, leader).await {
                        Some(addr) => {
                            forward_register_delete(&secret_hex, &addr, &key).await?;
                            evict_session_lock(&skey);
                            match result {
                                FollowerResult::Aborted => Ok(true),
                                _ => Err(S3Error::InternalError),
                            }
                        }
                        None => Err(S3Error::ServiceUnavailable),
                    }
                }
                Err(e) => Err(upload_error_to_s3(&e)),
            }
        })
    }
}

/// Pipeline multipart error -> S3 code (table in the task-12 report):
/// Edge -> 400 codes, window/replicas/placement -> 503 (retryable),
/// Corruption/stream -> 500. `Follower` is caught in the branches
/// (forward) — defensively also 503.
fn upload_error_to_s3(e: &UploadError) -> S3Error {
    match e {
        UploadError::InvalidKey => S3Error::InvalidRequest,
        UploadError::Body(_) => S3Error::InternalError,
        UploadError::Placement(_)
        | UploadError::ReplicaUnavailable(_)
        | UploadError::Meta(_)
        | UploadError::Follower { .. } => S3Error::ServiceUnavailable,
        UploadError::NoSuchUpload => S3Error::NoSuchUpload,
        UploadError::EntityTooLarge => S3Error::EntityTooLarge,
        UploadError::EntityTooSmall => S3Error::EntityTooSmall,
        UploadError::InvalidPart(_) => S3Error::InvalidPart,
        UploadError::Corrupt(_) => S3Error::InternalError,
    }
}

/// Raw key -> S3 key form (strip the `bucket\0` prefix; UTF-8).
fn raw_to_s3_key(raw: &[u8], strip: usize) -> Option<String> {
    String::from_utf8(raw.get(strip..)?.to_vec()).ok()
}

/// Pipeline write error -> S3 code (table in the task-11 report):
/// Retryable (window, replicas, placement) -> 503, edge -> 400,
/// Corruption/stream -> 500. `Follower` is caught in the put branch
/// (forward) — defensively also 503.
fn put_error_to_s3(e: &WriteError) -> S3Error {
    match e {
        WriteError::InvalidKey => S3Error::InvalidRequest,
        WriteError::Body(_) => S3Error::InternalError,
        WriteError::Placement(_)
        | WriteError::ReplicaUnavailable(_)
        | WriteError::Meta(_)
        | WriteError::Follower { .. } => S3Error::ServiceUnavailable,
    }
}

/// pipeline read error -> S3 code: missing object -> NoSuchKey (404),
/// unfulfillable range -> InvalidRange (416), window/chunks -> 503
/// (retryable), corruption -> 500, edge -> 400.
fn read_error_to_s3(e: &ReadError) -> S3Error {
    match e {
        ReadError::InvalidKey => S3Error::InvalidRequest,
        ReadError::NotFound(_) => S3Error::NoSuchKey,
        ReadError::Meta(_) | ReadError::ChunkUnavailable(_) => S3Error::ServiceUnavailable,
        ReadError::Corrupt(_) => S3Error::InternalError,
        ReadError::InvalidRange => S3Error::InvalidRange,
    }
}

/// Pipeline delete error -> S3 code (Follower is caught in the delete branch
/// — Forward; 503).
fn delete_error_to_s3(e: &DeleteError) -> S3Error {
    match e {
        DeleteError::InvalidKey => S3Error::InvalidRequest,
        DeleteError::Meta(_) | DeleteError::Follower { .. } => S3Error::ServiceUnavailable,
    }
}

/// Leader address for a ForwardToLeader (same source as the
/// Bucket-Forwards); None = unknown -> retryable 503.
async fn forward_target(
    role: &Arc<nodaric_config::ConfigRole>,
    leader: Option<RaftNodeId>,
) -> Option<String> {
    leader_addr(role, leader?).await
}

/// One-shot forward of a register row to the G1 register route of the
/// leader (`POST /v1/object/register`): the response (200 + etag/size/
/// mtime_ms from the row) is mapped back — same order as
/// `forward_bucket_write`. One attempt, no retry loop: a dead leader
/// is a retryable 503 case for the S3 client.
async fn forward_register_put(
    secret_hex: &str,
    addr: &str,
    key: &[u8],
    value: &[u8],
) -> Result<ObjectPut, S3Error> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|_| S3Error::InternalError)?;
    let res = client
        .post(format!("http://{addr}/v1/object/register"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex)
        .json(&serde_json::json!({
            "key_hex": hex_bytes(key),
            "value_hex": hex_bytes(value),
        }))
        .send()
        .await
        .map_err(|_| S3Error::ServiceUnavailable)?;
    let status = res.status();
    if !status.is_success() {
        return Err(register_route_status(status));
    }
    let body: serde_json::Value = res.json().await.map_err(|_| S3Error::InternalError)?;
    Ok(ObjectPut {
        etag: body["etag"].as_str().unwrap_or_default().to_string(),
        size: body["size"].as_u64().unwrap_or(0),
        mtime_ms: body["mtime_ms"].as_u64().unwrap_or(0),
        // The G1 register route returns the commit-log index as
        // `version` (T9 convention).
        version: body["version"].as_u64().unwrap_or(0),
    })
}

/// One-shot forward of a delete to the G1 register route of the
/// Leaders (`DELETE /v1/object/register?key_hex=`); 200 + `existed`.
async fn forward_register_delete(
    secret_hex: &str,
    addr: &str,
    key: &[u8],
) -> Result<bool, S3Error> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|_| S3Error::InternalError)?;
    let res = client
        .delete(format!("http://{addr}/v1/object/register"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex)
        .query(&[("key_hex", hex_bytes(key))])
        .send()
        .await
        .map_err(|_| S3Error::ServiceUnavailable)?;
    let status = res.status();
    if !status.is_success() {
        return Err(register_route_status(status));
    }
    let body: serde_json::Value = res.json().await.map_err(|_| S3Error::InternalError)?;
    Ok(body["existed"].as_bool().unwrap_or(false))
}

/// One-shot forward of a linearizable register read to the G1 route
/// of the meta-shard leader (Task 13 — read-forwarding: GET/HEAD on a
/// meta follower). `Ok(None)` = row missing (NoSuchKey semantics); `Err` =
/// leader unknown/unreachable/error (retryable 503). One attempt,
/// no retry loop — same order as the write forwards.
async fn forward_register_read(
    secret_hex: &str,
    meta: &Arc<nodaric_meta::MetaService>,
    key: &[u8],
) -> Result<Option<Vec<u8>>, S3Error> {
    let addr = meta
        .group_leader_addr(key)
        .await
        .ok_or(S3Error::ServiceUnavailable)?;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|_| S3Error::InternalError)?;
    let res = client
        .get(format!("http://{addr}/v1/object/register"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex)
        .query(&[("key_hex", hex_bytes(key))])
        .send()
        .await
        .map_err(|_| S3Error::ServiceUnavailable)?;
    if !res.status().is_success() {
        return Err(register_route_status(res.status()));
    }
    let body: serde_json::Value = res.json().await.map_err(|_| S3Error::InternalError)?;
    if !body["found"].as_bool().unwrap_or(false) {
        return Ok(None);
    }
    let value_hex = body["value_hex"].as_str().ok_or(S3Error::InternalError)?;
    hex_decode(value_hex)
        .map(Some)
        .ok_or(S3Error::InternalError)
}

/// One-shot forward of the part row update to the G1 session-part route
/// of the meta-shard leader (Task 13 — atomic merge of parallel parts under
/// leader mutex). One attempt, no retry loop: 404 -> NoSuchUpload,
/// 503/transport -> retryable 503 (the client retries the part —
/// same PartNumber overwrites, idempotent).
async fn add_session_part_via_leader(
    secret_hex: &str,
    meta: &Arc<nodaric_meta::MetaService>,
    session_key: &[u8],
    part: &nodaric_meta::PartMeta,
) -> Result<(), S3Error> {
    let addr = meta
        .group_leader_addr(session_key)
        .await
        .ok_or(S3Error::ServiceUnavailable)?;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|_| S3Error::InternalError)?;
    let res = client
        .post(format!("http://{addr}/v1/object/session-part"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex)
        .json(&serde_json::json!({
            "session_key_hex": hex_bytes(session_key),
            "part": part,
        }))
        .send()
        .await
        .map_err(|_| S3Error::ServiceUnavailable)?;
    match res.status().as_u16() {
        200 => Ok(()),
        404 => Err(S3Error::NoSuchUpload),
        503 => Err(S3Error::ServiceUnavailable),
        _ => Err(S3Error::InternalError),
    }
}

/// Session row of a multipart operation: read locally; on a meta-
/// follower (ReadIndex failing) forward exactly once (Task 13 —
/// read-forwarding; the session row is a register row, same G1-
/// route as the object rows). `Ok(None)` = row missing.
async fn read_session_or_forward(
    secret_hex: &str,
    meta: &Arc<nodaric_meta::MetaService>,
    deps: &nodaric_data::write::WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<Option<nodaric_meta::SessionRow>, S3Error> {
    let skey = nodaric_meta::session_key(bucket, key, upload_id);
    match nodaric_data::multipart::read_session(deps, bucket, key, upload_id).await {
        Ok(row) => Ok(row),
        Err(UploadError::Meta(_)) => match forward_register_read(secret_hex, meta, &skey).await {
            Ok(Some(value)) => nodaric_meta::parse_session(&value)
                .map(Some)
                .map_err(|_| S3Error::InternalError),
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        },
        Err(e) => Err(upload_error_to_s3(&e)),
    }
}

/// Idempotent complete answer from the object register row (session row
/// gone or completed — the register is the truth, Task-12 semantics).
/// The register read forwards on a follower to the meta-shard leader
/// (Task 13 — Read-Forwarding).
async fn idempotent_complete_from_register(
    secret_hex: &str,
    meta: &Arc<nodaric_meta::MetaService>,
    deps: &nodaric_data::write::WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<CompleteOut, S3Error> {
    let rkey = nodaric_meta::object_key(bucket, key);
    match nodaric_data::write::head_object(deps, bucket, key).await {
        Ok(register) => Ok(CompleteOut {
            etag: register.etag,
            size: register.size,
        }),
        Err(ReadError::NotFound(_)) => Err(S3Error::NoSuchUpload),
        Err(ReadError::Meta(_)) => match forward_register_read(secret_hex, meta, &rkey).await {
            Ok(Some(value)) => {
                let register =
                    nodaric_meta::parse_register(&value).map_err(|_| S3Error::InternalError)?;
                Ok(CompleteOut {
                    etag: register.etag,
                    size: register.size,
                })
            }
            Ok(None) => Err(S3Error::NoSuchUpload),
            Err(e) => Err(e),
        },
        Err(_) => Err(S3Error::InternalError),
    }
}

/// Status of the G1 register route -> S3 code (same order as
/// `forward_bucket_write`).
fn register_route_status(status: reqwest::StatusCode) -> S3Error {
    match status.as_u16() {
        400 => S3Error::InvalidRequest,
        404 => S3Error::NoSuchKey,
        503 => S3Error::ServiceUnavailable,
        _ => S3Error::InternalError,
    }
}

// ---------------------------------------------------------------------------
// Internal register route (Plan 3, Task 11): the forward target of the
// S3 layer — when an object write hits a meta FOLLOWER, the backend
// forwards the register row (or the delete) exactly once here
// (house pattern, task-10-report §6: one attempt, the route itself does
// NOT forward). G1 (`x-nodar-raft`, same trust domain as the
// data routes — ledger decision Task 2).
// ---------------------------------------------------------------------------

/// Request body of `POST /v1/object/register` (register row as hex).
#[derive(Debug, Deserialize)]
struct RegisterPutRequest {
    key_hex: String,
    value_hex: String,
}

#[derive(Clone)]
struct ObjectRouteState {
    meta: Arc<nodaric_meta::MetaService>,
    http: RaftHttpState,
}

/// Mounts the internal register route.
fn object_router(meta: Arc<nodaric_meta::MetaService>, http: RaftHttpState) -> Router {
    Router::new()
        .route(
            "/v1/object/register",
            get(object_register_get)
                .post(object_register_put)
                .delete(object_register_delete),
        )
        .route("/v1/object/session-part", post(object_session_part_post))
        .with_state(ObjectRouteState { meta, http })
}

/// G1 prologue (pattern data_router / raftbase `dispatch`): 401 never reaches
/// the handler body.
fn object_g1_denied(state: &ObjectRouteState, headers: &HeaderMap) -> bool {
    let given = headers
        .get(nodaric_raftbase::http::RAFT_AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !state.http.verify_secret(given)
}

/// GET /v1/object/register?key_hex=: linearizable single-row read
/// (ReadIndex) — the forward target of READS on meta followers (Task 13,
/// read-forwarding of the S3 layer). 200 `{found, value_hex?}`; row missing ->
/// `found: false` (the forwarder maps to NoSuchKey). No leader/error ->
/// 503 (the route does not forward — the forwarder knows the leader).
async fn object_register_get(
    State(state): State<ObjectRouteState>,
    headers: HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    if object_g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // key_hex from the raw query (same form as the delete branch).
    let key_hex = q
        .as_deref()
        .and_then(|q| q.split('&').find_map(|pair| pair.strip_prefix("key_hex=")));
    let Some(key) = key_hex.and_then(hex_decode) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match state.meta.linearizable_get(&key).await {
        Ok(Some(value)) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "found": true,
                "value_hex": hex_bytes(&value),
            })),
        )
            .into_response(),
        Ok(None) => (StatusCode::OK, Json(serde_json::json!({ "found": false }))).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Request body of `POST /v1/object/session-part` (Task 13).
#[derive(Debug, Deserialize)]
struct SessionPartRequest {
    session_key_hex: String,
    part: nodaric_meta::PartMeta,
}

/// Lock map of the per-session mutexes (Task 13): key = session-row
/// key. Eviction (Plan 5, Task 6): entries are removed at session end
/// (complete/abort -> [`evict_session_lock`], Sweep -> Hook
/// (`SweepDeps::on_session_reaped`) and an idle TTL drops orphans
/// ([`sweep_idle_session_locks`]). An entry WITH an active holder is
/// never removed (holder counter under the map lock; `retire` flag: the
/// deletion hangs on the release of the last holder).
type SessionLockMap = std::collections::HashMap<Vec<u8>, SessionLockEntry>;

/// One map entry: mutex + holder counter + last access. All fields
/// are touched ONLY under the map lock ([`std::sync::Mutex`], no await while
/// holding) — the tokio mutex itself lives in an Arc and
/// survives map eviction while holders are active.
struct SessionLockEntry {
    mutex: Arc<tokio::sync::Mutex<()>>,
    /// Running part-add requests for the session (increment at
    /// [`session_part_lock`], decrement at [`SessionLock`]::drop).
    holders: usize,
    /// Last registration (idle-TTL basis).
    last_use: Instant,
    /// Eviction was requested while holders were active (session end):
    /// [`SessionLock`]::drop deletes the entry at the last release.
    retire: bool,
}

static LOCKS: std::sync::OnceLock<std::sync::Mutex<SessionLockMap>> = std::sync::OnceLock::new();

fn session_lock_map() -> &'static std::sync::Mutex<SessionLockMap> {
    LOCKS.get_or_init(|| std::sync::Mutex::new(SessionLockMap::new()))
}

/// Idle TTL in milliseconds (0 = default). Shared between the read-
/// [`session_lock_ttl`] and write-[`set_session_lock_ttl`] seam.
static SESSION_LOCK_TTL_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Idle TTL for orphaned entries (Plan 5, Task 6): an entry that was
/// not registered for longer than this deadline goes to the next
/// sweep. Default: 2× [`nodaric_meta::gc_chunks::UPLOAD_SWEEP_AGE`] — the sweeper collects the
/// session row after 1× deadline and evicts (hook) the local
/// entry; anything idle longer than 2× is definitely orphaned (row long
/// gone, a new part-add would be NoSuchUpload). Running holders re-register
/// on every request — a single part transfer never takes
/// nearly the TTL. Runtime seam: the chunk-GC loop sets the TTL to
/// double of the configured `upload_sweep_age`
/// ([`set_session_lock_ttl`]); test seam: same function.
fn session_lock_ttl() -> std::time::Duration {
    let ms = SESSION_LOCK_TTL_MS.load(std::sync::atomic::Ordering::Relaxed);
    if ms > 0 {
        std::time::Duration::from_millis(ms)
    } else {
        nodaric_meta::gc_chunks::UPLOAD_SWEEP_AGE * 2
    }
}

/// Seam for the idle TTL (Plan 5, Task 6): the chunk-GC loop sets the
/// double of the configured session sweep age; tests set a
/// small deadline. `Duration::ZERO` restores the default.
pub(crate) fn set_session_lock_ttl(ttl: std::time::Duration) {
    SESSION_LOCK_TTL_MS.store(ttl.as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
}

/// Per-session mutex for the atomic part-add (Task 13): a critical
/// section per session row on this node (leader) — read + merge +
/// commit serialized. The handle registers the entry (holder +
/// last access) and releases the holder on drop; if eviction was
/// requested meanwhile (session end), drop deletes the entry.
fn session_part_lock(key: &[u8]) -> SessionLock {
    let mut map = session_lock_map().lock().expect("session-lock map");
    sweep_idle_locked(&mut map);
    let entry = map.entry(key.to_vec()).or_insert_with(|| SessionLockEntry {
        mutex: Arc::new(tokio::sync::Mutex::new(())),
        holders: 0,
        last_use: Instant::now(),
        retire: false,
    });
    entry.holders += 1;
    entry.last_use = Instant::now();
    SessionLock {
        key: key.to_vec(),
        mutex: entry.mutex.clone(),
    }
}

/// Handle for the per-session mutex: drop decrements the holder counter;
/// `retire` (session end with active holder) deletes the entry at the
/// last release. The mutex itself (Arc) lives on while a holder
/// still holds it — eviction never destroys a running upload.
struct SessionLock {
    key: Vec<u8>,
    mutex: Arc<tokio::sync::Mutex<()>>,
}

impl SessionLock {
    async fn acquire(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.mutex.lock().await
    }
}

impl Drop for SessionLock {
    fn drop(&mut self) {
        let mut map = session_lock_map().lock().expect("session-lock map");
        if let Some(entry) = map.get_mut(&self.key) {
            entry.holders = entry.holders.saturating_sub(1);
            if entry.retire && entry.holders == 0 {
                map.remove(&self.key);
            }
        }
    }
}

/// Eviction at session end (Plan 5, Task 6): removes the node-local
/// lock entry of the session row. Running holders (part upload in
/// flight) are NEVER removed — the entry is only marked `retire`,
/// the deletion hangs on the drop of the last holder. Callers: the
/// complete/abort handlers (S3 layer) and the sweeper (via
/// `SweepDeps::on_session_reaped`). An unknown key is not an error (the
/// session may have run on another node).
pub(crate) fn evict_session_lock(key: &[u8]) {
    let mut map = session_lock_map().lock().expect("session-lock map");
    match map.get_mut(key) {
        Some(entry) if entry.holders == 0 => {
            map.remove(key);
        }
        Some(entry) => entry.retire = true,
        None => {}
    }
}

/// Idle-TTL sweep (Plan 5, Task 6): removes entries that were not
/// registered for longer than [`session_lock_ttl`] AND have no active holder
/// . Lazy — no background task: in production the sweep runs at
/// every [`session_part_lock`] (below); this free variant serves the
/// tests; entries are bounded by the session count, each only one
/// Arc.
#[cfg(test)]
fn sweep_idle_session_locks() {
    let mut map = session_lock_map().lock().expect("session-lock map");
    sweep_idle_locked(&mut map);
}

fn sweep_idle_locked(map: &mut SessionLockMap) {
    let ttl = session_lock_ttl();
    let now = Instant::now();
    map.retain(|_, entry| entry.holders > 0 || now.duration_since(entry.last_use) < ttl);
}

/// Probe for the eviction unit tests (Plan 5, Task 6): holder counter
/// of the entry — `None` = entry no longer in the map, `Some(n)` =
/// present with n active holders.
#[cfg(test)]
fn session_lock_holders(key: &[u8]) -> Option<usize> {
    let map = session_lock_map().lock().expect("session-lock map");
    map.get(key).map(|entry| entry.holders)
}

/// POST /v1/object/session-part (G1): adds a part atomically to the session
/// row — read + merge + commit under per-session mutex AT the leader
/// (Task 13: aws-cli uploads parts in parallel; a loser read-modify-write
/// per request lost updates). 200 `{ok}`; session missing/dead -> 404
/// `{nosuchupload}`; consensus error -> 503 (retryable — the client
/// retries the part, same PartNumber overwrites).
async fn object_session_part_post(
    State(state): State<ObjectRouteState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if object_g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let req: SessionPartRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let Some(skey) = hex_decode(&req.session_key_hex) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let lock = session_part_lock(&skey);
    let _guard = lock.acquire().await;
    let value = match state.meta.linearizable_get(&skey).await {
        Ok(Some(value)) => value,
        Ok(None) => {
            // Session end seen: the own handle carries the
            // eviction (Task 6) — drop deletes the entry after the
            // release below.
            evict_session_lock(&skey);
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "nosuchupload": true })),
            )
                .into_response();
        }
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let mut row = match nodaric_meta::parse_session(&value) {
        Ok(r) => r,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    if row.phase != nodaric_meta::SessionPhase::Open {
        evict_session_lock(&skey);
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "nosuchupload": true })),
        )
            .into_response();
    }
    nodaric_data::multipart::apply_part_to_session(&mut row, &req.part);
    match nodaric_data::write::commit_register(
        &state.meta,
        nodaric_meta::MetaCmd::Put {
            key: skey,
            value: nodaric_meta::session_bytes(&row),
        },
    )
    .await
    {
        Ok(_) => (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// POST /v1/object/register: commits the register row (the
/// forward target for follower writes). 200 + version/existed +
/// etag/size/mtime_ms (best effort from the row — the S3 layer needs
/// the ETag for the PUT answer). Follower (outdated leadership view)
/// or meta error -> 503 (the route does not forward).
async fn object_register_put(
    State(state): State<ObjectRouteState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if object_g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let req: RegisterPutRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let (Some(key), Some(value)) = (hex_decode(&req.key_hex), hex_decode(&req.value_hex)) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match nodaric_data::write::commit_register(
        &state.meta,
        nodaric_meta::MetaCmd::Put {
            key,
            value: value.clone(),
        },
    )
    .await
    {
        Ok(commit) => {
            let reg = nodaric_meta::parse_register(&value).ok();
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "version": commit.version,
                    "existed": commit.existed,
                    "etag": reg.as_ref().map(|r| r.etag.clone()),
                    "size": reg.as_ref().map(|r| r.size),
                    "mtime_ms": reg.as_ref().map(|r| r.mtime_ms),
                })),
            )
                .into_response()
        }
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// DELETE /v1/object/register?key_hex=: commits the delete
/// (idempotent — 200 + `existed`, never 404).
async fn object_register_delete(
    State(state): State<ObjectRouteState>,
    headers: HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    if object_g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // key_hex from the raw query (only our own forward format —
    // hex is percent-encoding-safe).
    let key_hex = q
        .as_deref()
        .and_then(|q| q.split('&').find_map(|pair| pair.strip_prefix("key_hex=")));
    let Some(key) = key_hex.and_then(hex_decode) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match nodaric_data::write::commit_register(&state.meta, nodaric_meta::MetaCmd::Delete { key })
        .await
    {
        Ok(commit) => (
            StatusCode::OK,
            Json(serde_json::json!({ "existed": commit.existed })),
        )
            .into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn shuffle(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<ShuffleRequest>,
) -> impl IntoResponse {
    // Review-Fix #2: shuffle is only open between known members.
    // First contact runs exclusively over /v1/join with token.
    let known = state
        .view
        .snapshot()
        .iter()
        .any(|p| p.node_id == req.sender.node_id && p.public_key == req.sender.public_key);
    if !known {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({"error": "not_a_member"})),
        )
            .into_response();
    }
    let mut sender = req.sender;
    sender.addr = SocketAddr::new(addr.ip(), sender.addr.port());
    state.view.shuffle_in(sender, req.sample);
    (
        StatusCode::OK,
        Json(
            serde_json::to_value(ShuffleResponse {
                sample: state.view.snapshot(),
            })
            .unwrap(),
        ),
    )
        .into_response()
}

/// UI port: API endpoints plus the /v1/ui/* surface (Plan 4, Task 3) plus
/// the built SPA; without build folder a 503 note.
pub fn ui_app(state: Arc<AppState>) -> Router {
    use tower_http::services::{ServeDir, ServeFile};
    let ui_dir = state.config.node.ui_dir.clone();
    let index = ui_dir.join("index.html");
    let api = router(state.clone()).merge(crate::ui::ui_router(state));
    if index.is_file() {
        api.fallback_service(ServeDir::new(ui_dir).fallback(ServeFile::new(index)))
    } else {
        api.fallback(|| async {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "UI not built: cd ui && npm run build",
            )
        })
    }
}

fn decode_cluster_key(b64: &str) -> Result<ed25519_dalek::VerifyingKey, ()> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|_| ())?;
    let arr: [u8; 32] = bytes.as_slice().try_into().map_err(|_| ())?;
    ed25519_dalek::VerifyingKey::from_bytes(&arr).map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::connect_info::MockConnectInfo;
    use axum::http::Request;
    use base64::Engine;
    use nodaric_core::config::{ClusterSection, NodeSection, Weights};
    use nodaric_core::identity::{ClusterKey, NodeIdentity};
    use tower::ServiceExt;

    fn test_state() -> Arc<AppState> {
        let identity = NodeIdentity::generate();
        let cluster = ClusterKey::generate();
        let config = NodeConfig {
            node: NodeSection {
                name: "a".into(),
                listen: "127.0.0.1:0".parse().unwrap(),
                ui_listen: "127.0.0.1:0".parse().unwrap(),
                s3_listen: None,
                advertise_addr: "127.0.0.1:9001".parse().unwrap(),
                data_dir: "/tmp/nodaric-test".into(),
                ui_dir: "ui/dist".into(),
                identity_path: "/tmp/nodaric-test/identity.key".into(),
            },
            cluster: ClusterSection {
                id: "test".into(),
                public_key: base64::engine::general_purpose::STANDARD
                    .encode(cluster.verifying_key().as_bytes()),
                seed: vec![],
                join_token: None,
            },
            weights: Weights {
                metadata: 5000,
                data: 5000,
            },
            raft: None,
            data: Default::default(),
        };
        let self_entry = entry_of(&identity, config.weights);
        let view = SharedView::new(8, self_entry.clone());
        Arc::new(AppState {
            config,
            self_entry,
            view: Arc::new(view),
            started: Instant::now(),
            raft: None,
            rebuild_queue: None,
            ui_sessions: UiSessionStore::default(),
            ui_login_rates: UiLoginRates::default(),
            ui_deletes: DeleteRegistry::default(),
            metrics: Arc::new(nodaric_s3::metrics::MetricsRegistry::new()),
            log_ring: Arc::new(crate::logring::LogRing::new()),
        })
    }

    fn entry_of(identity: &NodeIdentity, weights: nodaric_core::config::Weights) -> PeerEntry {
        PeerEntry {
            node_id: identity.node_id(),
            public_key: base64::engine::general_purpose::STANDARD
                .encode(identity.public_key().as_bytes()),
            addr: "127.0.0.1:9001".parse().unwrap(),
            weights,
            generation: 1,
        }
    }

    fn app(state: Arc<AppState>) -> Router {
        router(state).layer(MockConnectInfo(SocketAddr::from(([127, 0, 0, 1], 5555))))
    }

    /// Task 10: config code -> S3 code (ledger H-c) and consensus error ->
    /// S3 code: the mapping table of the task-10 report, unit-pinned.
    #[test]
    fn s3_code_mapping() {
        let rejection = |code: &str| nodaric_config::ConfigResponse {
            ok: false,
            reason: Some("x".into()),
            code: Some(code.into()),
        };
        assert!(matches!(
            config_rejection_to_s3(&rejection(nodaric_config::code::ALREADY_EXISTS)),
            S3Error::BucketAlreadyExists
        ));
        assert!(matches!(
            config_rejection_to_s3(&rejection(nodaric_config::code::NOT_FOUND)),
            S3Error::NoSuchBucket
        ));
        // invalid_factor/invalid/unknown -> InvalidRequest (400).
        for code in [
            nodaric_config::code::INVALID_FACTOR,
            nodaric_config::code::INVALID,
            "some_old_code",
        ] {
            assert!(matches!(
                config_rejection_to_s3(&rejection(code)),
                S3Error::InvalidRequest
            ));
        }
        // No code field (old data): InvalidRequest.
        let without = nodaric_config::ConfigResponse {
            ok: false,
            reason: None,
            code: None,
        };
        assert!(matches!(
            config_rejection_to_s3(&without),
            S3Error::InvalidRequest
        ));

        // Consensus error: leader change is retryable (503), rest 500.
        assert!(matches!(
            config_error_to_s3(&nodaric_config::ConfigError::NoLeader),
            S3Error::ServiceUnavailable
        ));
        assert!(matches!(
            config_error_to_s3(&nodaric_config::ConfigError::ForwardToLeader(None)),
            S3Error::ServiceUnavailable
        ));
        assert!(matches!(
            config_error_to_s3(&nodaric_config::ConfigError::Write("x".into())),
            S3Error::InternalError
        ));
    }

    #[tokio::test]
    async fn status_lists_self_and_members() {
        let state = test_state();
        let res = app(state)
            .oneshot(Request::get("/v1/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["members"].as_array().unwrap().len(), 1);
        assert_eq!(body["writable"], false);
        // Shape migration Task 9: `buckets` was the Plan-1 placeholder (null)
        // and is now the real list — empty without [raft].
        assert_eq!(body["buckets"], serde_json::json!([]));
        // without [raft]: null-like raft fields, Plan-1 behavior
        assert_eq!(body["shards"], 0);
        assert_eq!(body["shard_map_version"], 0);
        assert!(body["config_leader"].is_null());
        // Task 11: no local data plane without [raft] -> null physical bytes.
        assert!(body["chunk_bytes"].is_null());
    }

    #[tokio::test]
    async fn rpc_app_without_raft_mounts_no_raft_routes() {
        // G1 at mount: without [raft] the raft routes do not exist at all.
        let state = test_state();
        let res = rpc_app(state)
            .oneshot(
                Request::post("/raft/config/vote")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let res = rpc_app(test_state())
            .oneshot(Request::get("/v1/meta/get").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        // Data routes (Plan 3, Task 2) follow the same mount discipline:
        // without [raft] they do not exist at all.
        let res = rpc_app(test_state())
            .oneshot(
                Request::get("/v1/data/inventory")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        // CARRY Task-3-M1: the UI surface lives ON the UI port, not on
        // the RPC port — /v1/ui/login does not exist there at all.
        let res = rpc_app(test_state())
            .oneshot(
                Request::post("/v1/ui/login")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn join_with_invalid_token_is_forbidden() {
        let state = test_state();
        let res = app(state)
            .oneshot(
                Request::post("/v1/join")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"token":"garbage","advertise_addr":"127.0.0.1:9100"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn join_with_valid_token_adds_member() {
        let cluster = ClusterKey::generate();
        let self_identity = NodeIdentity::generate();
        let joiner = NodeIdentity::generate();
        let mut cfg = test_state().config.clone();
        cfg.cluster.public_key =
            base64::engine::general_purpose::STANDARD.encode(cluster.verifying_key().as_bytes());
        let claims = nodaric_core::join::JoinClaims {
            cluster_id: "test".into(),
            node_id: joiner.node_id(),
            public_key: base64::engine::general_purpose::STANDARD
                .encode(joiner.public_key().as_bytes()),
            weights: Weights {
                metadata: 3000,
                data: 7000,
            },
            exp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                + 60,
        };
        let token = JoinToken::issue(&cluster, &claims).unwrap();
        let self_entry = entry_of(&self_identity, cfg.weights);
        let view = Arc::new(SharedView::new(8, self_entry.clone()));
        let state = Arc::new(AppState {
            config: cfg,
            self_entry,
            view,
            started: Instant::now(),
            raft: None,
            rebuild_queue: None,
            ui_sessions: UiSessionStore::default(),
            ui_login_rates: UiLoginRates::default(),
            ui_deletes: DeleteRegistry::default(),
            metrics: Arc::new(nodaric_s3::metrics::MetricsRegistry::new()),
            log_ring: Arc::new(crate::logring::LogRing::new()),
        });
        let res = app(state.clone())
            .oneshot(
                Request::post("/v1/join")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::json!({ "token": token, "advertise_addr": "127.0.0.1:9100", "generation": 777 }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let snap = state.view.snapshot();
        assert_eq!(snap.len(), 2);
        // Review-Fix #1: port comes from advertise_addr (9100), not from the
        // connection ephemeral port (5555); generation from the request.
        let joined = snap
            .iter()
            .find(|p| p.node_id != state.self_entry.node_id)
            .unwrap();
        assert_eq!(joined.addr.port(), 9100);
        assert_eq!(joined.generation, 777);
    }

    #[tokio::test]
    async fn ui_falls_back_to_build_hint_when_missing() {
        let mut state = test_state();
        let dir = tempfile::tempdir().unwrap();
        Arc::get_mut(&mut state).unwrap().config.node.ui_dir = dir.path().to_path_buf();
        let res = ui_app(state)
            .oneshot(Request::get("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn ui_serves_index_when_built() {
        let mut state = test_state();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("index.html"), "<html>spa</html>").unwrap();
        Arc::get_mut(&mut state).unwrap().config.node.ui_dir = dir.path().to_path_buf();
        let res = ui_app(state)
            .oneshot(Request::get("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        assert!(std::str::from_utf8(&bytes).unwrap().contains("spa"));
    }

    #[tokio::test]
    async fn shuffle_merges_peer_views() {
        let state = test_state();
        let other_identity = NodeIdentity::generate();
        let other = entry_of(&other_identity, state.config.weights);
        // Awareness normally comes from join; here set directly.
        state.view.merge(vec![other.clone()]);
        let third_identity = NodeIdentity::generate();
        let third = entry_of(&third_identity, state.config.weights);
        let req = ShuffleRequest {
            sender: other.clone(),
            sample: vec![third.clone()],
        };
        let res = app(state.clone())
            .oneshot(
                Request::post("/v1/gossip/shuffle")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let snap = state.view.snapshot();
        assert_eq!(snap.len(), 3);
    }

    #[tokio::test]
    async fn shuffle_from_unknown_sender_is_forbidden() {
        let state = test_state();
        let stranger_identity = NodeIdentity::generate();
        let stranger = entry_of(&stranger_identity, state.config.weights);
        let req = ShuffleRequest {
            sender: stranger.clone(),
            sample: vec![stranger],
        };
        let res = app(state.clone())
            .oneshot(
                Request::post("/v1/gossip/shuffle")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        assert_eq!(state.view.snapshot().len(), 1);
    }

    // ------------------------------------------------------------------
    // Plan 5, Task 6: session-lock eviction of the per-session mutex map.
    // probe: `session_lock_holders` (None = entry gone, Some(n) =
    // present with n holders).
    // ------------------------------------------------------------------

    /// Session end without running upload: eviction removes the entry.
    #[test]
    fn evict_session_lock_removes_inactive_entry() {
        let key = b"task6-evict-inactive";
        let lock = session_part_lock(key);
        assert_eq!(
            session_lock_holders(key),
            Some(1),
            "entry after registration"
        );
        drop(lock); // no holder left — like after the last part
        assert_eq!(
            session_lock_holders(key),
            Some(0),
            "holder free, entry still there"
        );
        evict_session_lock(key);
        assert_eq!(session_lock_holders(key), None, "eviction at session end");
    }

    /// Running part upload: eviction NEVER removes the lock — the
    /// entry stays (retire) and goes only with the last holder.
    #[test]
    fn evict_session_lock_protects_active_holder() {
        let key = b"task6-evict-holder";
        let lock = session_part_lock(key);
        assert_eq!(session_lock_holders(key), Some(1));
        evict_session_lock(key); // holder active -> entry stays
        assert_eq!(session_lock_holders(key), Some(1), "Lock during upload");
        drop(lock); // last holder releases -> retire triggers deletion
        assert_eq!(session_lock_holders(key), None, "eviction after release");
    }

    /// Idle-TTL seam: an orphaned entry (session abandoned without
    /// complete/abort/sweep) goes after the TTL — an entry WITH an
    /// active holder survives (in-flight protection like eviction).
    /// One test (global seam): the two cases run sequentially.
    #[test]
    fn idle_ttl_sweep_removes_orphaned_entries() {
        set_session_lock_ttl(std::time::Duration::from_millis(60));
        let orphan = b"task6-ttl-orphan";
        let held = b"task6-ttl-holder";
        let lock = session_part_lock(held); // holder stays
        {
            let _ohne_holder = session_part_lock(orphan);
        } // block end: holder free, entry idle
        std::thread::sleep(std::time::Duration::from_millis(90));
        sweep_idle_session_locks();
        assert_eq!(
            session_lock_holders(orphan),
            None,
            "idle TTL collects the orphan"
        );
        assert_eq!(
            session_lock_holders(held),
            Some(1),
            "holder stays despite TTL"
        );
        drop(lock);
        set_session_lock_ttl(std::time::Duration::ZERO); // reset the seam
    }

    // ------------------------------------------------------------------
    // Task 4 (user management): the config routes on a REAL single-node
    // config role — the split_guard path (G1 + config leader) for real,
    // no dev cluster (pattern: the single-node role of the planner test).
    // ------------------------------------------------------------------

    const RAFT_SECRET: [u8; 32] = [9u8; 32];

    /// Single-node config role + RaftView with the leader gate set — the
    /// real `split_guard` path for the config route tests.
    async fn raft_state() -> (Arc<AppState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let identity = NodeIdentity::generate();
        let me: RaftNodeId = identity.node_id().into();
        let mut members = BTreeMap::new();
        members.insert(
            me,
            nodaric_raftbase::NodeInfo {
                addr: "127.0.0.1:0".into(),
            },
        );
        let role = Arc::new(
            nodaric_config::ConfigRole::start(
                me,
                "127.0.0.1:0".parse().unwrap(),
                members,
                dir.path(),
                RAFT_SECRET,
            )
            .await
            .unwrap(),
        );
        role.maybe_bootstrap(true).await.unwrap();
        role.wait_leader(std::time::Duration::from_secs(30))
            .await
            .unwrap();
        // The pieces RaftView needs (like the runtime): the meta service
        // over a second redb file, the chunk store, the G1 state with the
        // same secret.
        let store = Arc::new(nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap());
        let meta = Arc::new(nodaric_meta::MetaService::new(
            me,
            "127.0.0.1:0".parse().unwrap(),
            store,
            RAFT_SECRET,
        ));
        let chunks = Arc::new(ChunkStore::open(&dir.path().join("chunks")).unwrap());
        let http = RaftHttpState::new(RAFT_SECRET);
        let view = Arc::new(RaftView::new(
            http,
            meta,
            role,
            chunks,
            nodaric_raftbase::http::raft_secret_hex(&RAFT_SECRET),
        ));
        // The route gate: config leader = this node.
        view.set(&ShardMap::default(), Some(identity.node_id()));
        let mut state = test_state();
        let self_entry = entry_of(&identity, state.config.weights);
        let s = Arc::get_mut(&mut state).unwrap();
        s.self_entry = self_entry;
        s.raft = Some(view);
        (state, dir)
    }

    /// POST with the G1 header + JSON body (config route tests).
    fn g1_post(path: &str, body: serde_json::Value) -> Request<Body> {
        Request::post(path)
            .header("content-type", "application/json")
            .header(
                nodaric_raftbase::http::RAFT_AUTH_HEADER,
                nodaric_raftbase::http::raft_secret_hex(&RAFT_SECRET),
            )
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    /// GET with the G1 header.
    fn g1_get(path: &str) -> Request<Body> {
        Request::get(path)
            .header(
                nodaric_raftbase::http::RAFT_AUTH_HEADER,
                nodaric_raftbase::http::raft_secret_hex(&RAFT_SECRET),
            )
            .body(Body::empty())
            .unwrap()
    }

    /// PATCH with the G1 header + JSON body (config route tests).
    fn g1_patch(path: &str, body: serde_json::Value) -> Request<Body> {
        Request::patch(path)
            .header("content-type", "application/json")
            .header(
                nodaric_raftbase::http::RAFT_AUTH_HEADER,
                nodaric_raftbase::http::raft_secret_hex(&RAFT_SECRET),
            )
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    /// Seed `n` members with data weight into the committed member register
    /// (Task 7): the node runtime joins every node at startup, and the route
    /// guards for the EC default read the same register (`data_members`).
    /// The SM stores the wire as-is — distinct ids, data_weight 5000.
    async fn seed_data_members(state: &Arc<AppState>, n: usize) {
        let role = state.raft.as_ref().expect("raft view").role.clone();
        for i in 0..n {
            let wire = PeerWire {
                node_id: format!("{:064x}", i + 1),
                public_key: String::new(),
                addr: format!("127.0.0.1:91{:02}", i),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            };
            role.execute(nodaric_config::ConfigCmd::Join(wire))
                .await
                .expect("join commits");
        }
    }

    /// Task 7 scope note (a): a create WITHOUT factor is EC-by-default —
    /// the register entry carries `Erasure { k: 2, m: 1 }` (the S3/UI/S3
    /// creation path lands here; an explicit factor stays the replication
    /// opt-in). The EC default needs >= k+m = 3 data members (scope note
    /// (b)) — seeded like the runtime joins.
    #[tokio::test]
    async fn bucket_create_defaults_to_ec() {
        let (state, _dir) = raft_state().await;
        seed_data_members(&state, 3).await;
        let app = rpc_app(state);
        let res = app
            .clone()
            .oneshot(g1_post("/v1/config/buckets", serde_json::json!({"name": "media"})))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        let body = json_of(res).await;
        assert_eq!(body["protection"], serde_json::json!({"Erasure": {"k": 2, "m": 1}}));
        // The list carries the same protection (the UI badge reads it).
        let res = app.oneshot(g1_get("/v1/config/buckets")).await.unwrap();
        let body = json_of(res).await;
        let b = &body["buckets"][0];
        assert_eq!(b["name"], serde_json::json!("media"));
        assert_eq!(b["protection"], serde_json::json!({"Erasure": {"k": 2, "m": 1}}));
    }

    /// EC-hybrid plan, Task 11: the "Erasure coding" card reads its inputs
    /// from /v1/status — the physical chunk bytes of this node
    /// (`chunk_bytes`) and the per-bucket protection (`buckets[].protection`).
    /// The degraded-stripe count stays on /api/v1/rebuild (Task 5/6 signal —
    /// one source of truth, no second detection path).
    #[tokio::test]
    async fn status_carries_chunk_bytes_and_bucket_protection() {
        let (state, _dir) = raft_state().await;
        seed_data_members(&state, 3).await;
        // EC-default bucket through the real create route.
        let rpc = rpc_app(state.clone());
        let res = rpc
            .oneshot(g1_post("/v1/config/buckets", serde_json::json!({"name": "media"})))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        // Sync the watcher copy (production: the runtime watcher, <= 2 s —
        // here the one step it performs).
        let view = state.raft.as_ref().unwrap();
        view.set(&view.role.local_shard_map().await, Some(state.self_entry.node_id));
        // One known-size chunk -> the card's physical-bytes figure.
        let content = vec![0xA5u8; 1234];
        let hash = *blake3::hash(&content).as_bytes();
        view.chunks.put(&hash, content.as_slice()).await.unwrap();

        let res = app(state)
            .oneshot(Request::get("/v1/status").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert_eq!(body["chunk_bytes"], serde_json::json!(1234));
        assert_eq!(
            body["buckets"][0]["protection"],
            serde_json::json!({"Erasure": {"k": 2, "m": 1}})
        );
    }

    /// Task 7: switch an existing bucket to `Replication { factor: 3 }` via
    /// the PATCH route (`SetBucketProtection`) — the register entry updates
    /// and the factor field stays in sync (scope note (c)). The guards of
    /// scope note (b) reject: an `Erasure` that needs more data members than
    /// the cluster has, and `k = 0` (it would panic inside `ec::encode`).
    #[tokio::test]
    async fn bucket_set_replication_switches() {
        let (state, _dir) = raft_state().await;
        seed_data_members(&state, 3).await;
        let app = rpc_app(state);
        // EC-default create first (the switch target is an EC bucket).
        let res = app
            .clone()
            .oneshot(g1_post("/v1/config/buckets", serde_json::json!({"name": "media"})))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);

        // Switch to Replication{3} -> 204; the list reads the new protection
        // + the synced factor.
        let res = app
            .clone()
            .oneshot(g1_patch(
                "/v1/config/buckets/media",
                serde_json::json!({"protection": {"Replication": {"factor": 3}}}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let res = app
            .clone()
            .oneshot(g1_get("/v1/config/buckets"))
            .await
            .unwrap();
        let body = json_of(res).await;
        let b = &body["buckets"][0];
        assert_eq!(b["protection"], serde_json::json!({"Replication": {"factor": 3}}));
        assert_eq!(b["factor"], serde_json::json!(3), "factor stays in sync");

        // Guard: Erasure{3,2} needs 5 data members — the cluster has 3 ->
        // 400 invalid with a clear reason, the state stays Replication{3}.
        let res = app
            .clone()
            .oneshot(g1_patch(
                "/v1/config/buckets/media",
                serde_json::json!({"protection": {"Erasure": {"k": 3, "m": 2}}}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = json_of(res).await;
        assert_eq!(body["code"], serde_json::json!("invalid"));
        assert!(
            body["error"].as_str().unwrap().contains("data members"),
            "reason: {}",
            body["error"]
        );

        // Guard: k = 0 (panic inside ec::encode) -> 400.
        let res = app
            .clone()
            .oneshot(g1_patch(
                "/v1/config/buckets/media",
                serde_json::json!({"protection": {"Erasure": {"k": 0, "m": 1}}}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // Unknown bucket -> 404 not_found (the SM rejection, like factor).
        let res = app
            .oneshot(g1_patch(
                "/v1/config/buckets/ghost",
                serde_json::json!({"protection": {"Replication": {"factor": 3}}}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_of(res).await["code"], serde_json::json!("not_found"));
    }

    /// Response body as JSON (the tests assert the status themselves).
    async fn json_of(res: axum::response::Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    /// Task 4: create with owner+label -> 200 {access_key, secret} ONCE;
    /// list shows owner/status/created_ms/label + masked secret — never the
    /// secret; revoke -> 200, double revoke -> 404 not_found.
    #[tokio::test]
    async fn s3_user_create_owner_label_and_revoke() {
        let (state, _dir) = raft_state().await;
        let app = rpc_app(state);
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "laptop1", "owner": "alice", "label": "cli"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert_eq!(body["access_key"], serde_json::json!("laptop1"));
        let secret = body["secret"].as_str().unwrap().to_string();
        assert_eq!(secret.len(), 40);

        // List: the new fields + constant mask — never the plaintext.
        let res = app
            .clone()
            .oneshot(g1_get("/v1/config/s3-users"))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        let users = body["users"].as_array().unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0]["access_key"], serde_json::json!("laptop1"));
        assert_eq!(users[0]["owner"], serde_json::json!("alice"));
        assert_eq!(users[0]["status"], serde_json::json!("active"));
        assert_eq!(users[0]["label"], serde_json::json!("cli"));
        assert_eq!(users[0]["secret_masked"], serde_json::json!("********"));
        assert!(users[0]["created_ms"].as_u64().unwrap() > 0);
        assert!(!body.to_string().contains(&secret));

        // Revoke -> 200; the list now shows revoked.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "laptop1", "revoked": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let res = app
            .clone()
            .oneshot(g1_get("/v1/config/s3-users"))
            .await
            .unwrap();
        let body = json_of(res).await;
        assert_eq!(body["users"][0]["status"], serde_json::json!("revoked"));

        // Revoke again -> 404 not_found (missing AND already-revoked map
        // to the same code, like the admin-token revoke).
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "laptop1", "revoked": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_of(res).await["code"], serde_json::json!("not_found"));
    }

    /// Ruling 3: an ownerless create lands under the reserved implicit
    /// account "default" — the acceptance scripts stay green.
    #[tokio::test]
    async fn s3_user_ownerless_create_lands_under_default() {
        let (state, _dir) = raft_state().await;
        let app = rpc_app(state);
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "acceptance"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let res = app.oneshot(g1_get("/v1/config/s3-users")).await.unwrap();
        let body = json_of(res).await;
        assert_eq!(body["users"][0]["owner"], serde_json::json!("default"));
    }

    /// Code mapping: duplicate create -> 409 already_exists (the code is
    /// the contract now — was 400 before Task 4).
    #[tokio::test]
    async fn s3_user_duplicate_create_is_409() {
        let (state, _dir) = raft_state().await;
        let app = rpc_app(state);
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "dupkey"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let res = app
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "dupkey"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(
            json_of(res).await["code"],
            serde_json::json!("already_exists")
        );
    }

    /// Task 4: user create/list/delete with the code mapping — duplicate ->
    /// 409 already_exists; delete while ANY secret (revoked included) has
    /// the user as owner -> 409 has_secrets; after the secret delete ->
    /// success; unknown user -> 404; invalid name (space) -> 400 invalid
    /// BEFORE the reason matching (the "has secrets" collision edge).
    #[tokio::test]
    async fn user_routes_lifecycle() {
        let (state, _dir) = raft_state().await;
        let app = rpc_app(state);

        // Create the user.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "alice"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert_eq!(body["name"], serde_json::json!("alice"));
        assert!(body["created_ms"].as_u64().unwrap() > 0);

        // List: name + created_ms.
        let res = app
            .clone()
            .oneshot(g1_get("/v1/config/users"))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        let users = body["users"].as_array().unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0]["name"], serde_json::json!("alice"));
        assert!(users[0]["created_ms"].as_u64().unwrap() > 0);

        // A dash is a valid name char (like the user-name rule).
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "a-b"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // Duplicate -> 409 already_exists.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "alice"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(
            json_of(res).await["code"],
            serde_json::json!("already_exists")
        );

        // A secret owned by alice.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "alicekey", "owner": "alice"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // Delete while the secret exists -> 409 has_secrets.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "alice", "removed": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(json_of(res).await["code"], serde_json::json!("has_secrets"));

        // Revoke the secret — the block stays (revoked included).
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "alicekey", "revoked": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "alice", "removed": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(json_of(res).await["code"], serde_json::json!("has_secrets"));

        // Delete the secret -> then the user delete succeeds.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/s3-users",
                serde_json::json!({"access_key": "alicekey", "removed": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "alice", "removed": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // Unknown user -> 404 not_found.
        let res = app
            .clone()
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "ghost", "removed": true}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_of(res).await["code"], serde_json::json!("not_found"));

        // Invalid name -> 400 invalid BEFORE the reason matching: a name
        // like "has secrets" must NOT surface as has_secrets (the
        // reason-substring collision edge, carry Task-2).
        let res = app
            .oneshot(g1_post(
                "/v1/config/users",
                serde_json::json!({"name": "has secrets"}),
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(json_of(res).await["code"], serde_json::json!("invalid"));
    }

    // ------------------------------------------------------------------
    // Task 6 (user management): the UI routes /v1/ui/users — the same
    // session + CSRF gate as the UI bucket surface, on a REAL
    // single-node config role (setup like the config route tests above).
    // ------------------------------------------------------------------

    /// UI test app: the UI port routes + the connect-info the login
    /// rate limit needs.
    fn ui_test_app(state: Arc<AppState>) -> Router {
        ui_app(state).layer(MockConnectInfo(SocketAddr::from(([127, 0, 0, 1], 5555))))
    }

    /// Commit an admin token on the role (test setup — the plaintext
    /// exists only here, like the CLI create). Returns the plaintext.
    async fn ui_test_token(state: &Arc<AppState>) -> String {
        let token = random_hex(32);
        let id = random_hex(8);
        let token_hash = nodaric_config::admin_token_hash(&id, &token);
        state
            .raft
            .as_ref()
            .unwrap()
            .role
            .execute(nodaric_config::ConfigCmd::AdminToken {
                id,
                token_hash,
                created_at_ms: 0,
                revoked: false,
            })
            .await
            .unwrap();
        token
    }

    /// Login via /v1/ui/login; returns the session cookie value.
    async fn ui_login(app: &Router, token: &str) -> String {
        let res = app
            .clone()
            .oneshot(
                Request::post("/v1/ui/login")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::json!({"token": token}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let cookie = res
            .headers()
            .get(axum::http::header::SET_COOKIE)
            .expect("login sets the session cookie")
            .to_str()
            .unwrap()
            .to_string();
        cookie
            .split(';')
            .next()
            .unwrap()
            .strip_prefix("nodaric_ui_session=")
            .unwrap()
            .to_string()
    }

    /// POST to a UI route with session + CSRF header.
    fn ui_post(path: &str, body: serde_json::Value, session: &str) -> Request<Body> {
        Request::post(path)
            .header("content-type", "application/json")
            .header("cookie", format!("nodaric_ui_session={session}"))
            .header("x-nodar-ui", "1")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    /// GET to a UI route with the session (GET needs no CSRF header).
    fn ui_get(path: &str, session: &str) -> Request<Body> {
        Request::get(path)
            .header("cookie", format!("nodaric_ui_session={session}"))
            .body(Body::empty())
            .unwrap()
    }

    /// DELETE to a UI route with session + CSRF header.
    fn ui_delete(path: &str, session: &str) -> Request<Body> {
        Request::delete(path)
            .header("cookie", format!("nodaric_ui_session={session}"))
            .header("x-nodar-ui", "1")
            .body(Body::empty())
            .unwrap()
    }

    /// Gate: without a session 401 (read + write alike); with a session
    /// but without the CSRF header 400 `csrf_guard`; with both the GET
    /// serves the (empty) lists.
    #[tokio::test]
    async fn ui_users_gated_by_session_and_csrf() {
        let (state, _dir) = raft_state().await;
        let app = ui_test_app(state.clone());
        // No session: 401 — no enumeration, generic like the middleware.
        let res = app
            .clone()
            .oneshot(Request::get("/v1/ui/users").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let res = app
            .clone()
            .oneshot(ui_post(
                "/v1/ui/users",
                serde_json::json!({"name": "alice"}),
                "",
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        // Session + write WITHOUT the CSRF header: 400 csrf_guard.
        let token = ui_test_token(&state).await;
        let session = ui_login(&app, &token).await;
        let res = app
            .clone()
            .oneshot(
                Request::post("/v1/ui/users")
                    .header("content-type", "application/json")
                    .header("cookie", format!("nodaric_ui_session={session}"))
                    .body(Body::from(r#"{"name":"alice"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(json_of(res).await["code"], serde_json::json!("csrf_guard"));
        // Session + GET: 200 with the empty lists.
        let res = app.oneshot(ui_get("/v1/ui/users", &session)).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert_eq!(body["users"], serde_json::json!([]));
        assert_eq!(body["secrets"], serde_json::json!([]));
    }

    /// Lifecycle: create user (201) -> duplicate 409 / invalid name 400
    /// -> create secret (plaintext ONCE) -> list (masked, never the
    /// plaintext) -> user delete blocked with 409 has_secrets (revoked
    /// included) -> revoke (double revoke 404) -> secret delete -> user
    /// delete -> unknown entries 404.
    #[tokio::test]
    async fn ui_users_secret_lifecycle() {
        let (state, _dir) = raft_state().await;
        let app = ui_test_app(state.clone());
        let token = ui_test_token(&state).await;
        let session = ui_login(&app, &token).await;

        // Create the user.
        let res = app
            .clone()
            .oneshot(ui_post(
                "/v1/ui/users",
                serde_json::json!({"name": "alice"}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        let body = json_of(res).await;
        assert_eq!(body["name"], serde_json::json!("alice"));
        assert!(body["created_ms"].as_u64().unwrap() > 0);

        // Duplicate -> 409 already_exists.
        let res = app
            .clone()
            .oneshot(ui_post(
                "/v1/ui/users",
                serde_json::json!({"name": "alice"}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(
            json_of(res).await["code"],
            serde_json::json!("already_exists")
        );

        // Invalid name -> 400 invalid BEFORE the reason matching (the
        // "has secrets" collision edge, carry Task-2).
        let res = app
            .clone()
            .oneshot(ui_post(
                "/v1/ui/users",
                serde_json::json!({"name": "has secrets"}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(json_of(res).await["code"], serde_json::json!("invalid"));

        // Create the secret for alice: the plaintext ONCE.
        let res = app
            .clone()
            .oneshot(ui_post(
                "/v1/ui/users/secrets",
                serde_json::json!({"owner": "alice", "label": "ui-test"}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        let access_key = body["access_key"].as_str().unwrap().to_string();
        let secret = body["secret"].as_str().unwrap().to_string();
        assert_eq!(secret.len(), 40);

        // List: users + secrets with the constant mask — never the
        // plaintext (ledger rule: no secret in status).
        let res = app
            .clone()
            .oneshot(ui_get("/v1/ui/users", &session))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        let users = body["users"].as_array().unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0]["name"], serde_json::json!("alice"));
        assert!(users[0]["created_ms"].as_u64().unwrap() > 0);
        let secrets = body["secrets"].as_array().unwrap();
        assert_eq!(secrets.len(), 1);
        assert_eq!(secrets[0]["access_key"], serde_json::json!(access_key));
        assert_eq!(secrets[0]["owner"], serde_json::json!("alice"));
        assert_eq!(secrets[0]["status"], serde_json::json!("active"));
        assert_eq!(secrets[0]["label"], serde_json::json!("ui-test"));
        assert_eq!(secrets[0]["secret_masked"], serde_json::json!("********"));
        assert!(secrets[0]["created_ms"].as_u64().unwrap() > 0);
        assert!(!body.to_string().contains(&secret));

        // Delete the user while the secret exists -> 409 has_secrets.
        let res = app
            .clone()
            .oneshot(ui_delete("/v1/ui/users/alice", &session))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(json_of(res).await["code"], serde_json::json!("has_secrets"));

        // Revoke -> 204; the block stays (revoked included).
        let res = app
            .clone()
            .oneshot(ui_post(
                &format!("/v1/ui/users/secrets/{access_key}/revoke"),
                serde_json::json!({}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let res = app
            .clone()
            .oneshot(ui_delete("/v1/ui/users/alice", &session))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(json_of(res).await["code"], serde_json::json!("has_secrets"));

        // Revoke again -> 404 not_found (missing == already revoked,
        // like the config route).
        let res = app
            .clone()
            .oneshot(ui_post(
                &format!("/v1/ui/users/secrets/{access_key}/revoke"),
                serde_json::json!({}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_of(res).await["code"], serde_json::json!("not_found"));

        // Delete the secret -> then the user delete succeeds.
        let res = app
            .clone()
            .oneshot(ui_delete(
                &format!("/v1/ui/users/secrets/{access_key}"),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let res = app
            .clone()
            .oneshot(ui_delete("/v1/ui/users/alice", &session))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        // Unknown secret / user -> 404 not_found.
        let res = app
            .clone()
            .oneshot(ui_delete("/v1/ui/users/secrets/ghost", &session))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_of(res).await["code"], serde_json::json!("not_found"));
        let res = app
            .oneshot(ui_delete("/v1/ui/users/ghost", &session))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(json_of(res).await["code"], serde_json::json!("not_found"));
    }

    /// Ruling 3 via the UI: an ownerless secret create lands under the
    /// reserved implicit account "default" — and the list never shows
    /// the plaintext.
    #[tokio::test]
    async fn ui_users_ownerless_secret_lands_under_default() {
        let (state, _dir) = raft_state().await;
        let app = ui_test_app(state.clone());
        let token = ui_test_token(&state).await;
        let session = ui_login(&app, &token).await;
        let res = app
            .clone()
            .oneshot(ui_post(
                "/v1/ui/users/secrets",
                serde_json::json!({}),
                &session,
            ))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        let secret = body["secret"].as_str().unwrap().to_string();
        let res = app.oneshot(ui_get("/v1/ui/users", &session)).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert_eq!(body["secrets"][0]["owner"], serde_json::json!("default"));
        assert!(!body.to_string().contains(&secret));
    }

    /// GET /v1/ui/metrics (design 2026-12-09, package B): gated by the
    /// session; 200 + the registry snapshot shape; records show up.
    #[tokio::test]
    async fn ui_metrics_gated_and_reports_registry() {
        let (state, _dir) = raft_state().await;
        let app = ui_test_app(state.clone());

        // No session: 401 — generic like the middleware.
        let res = app
            .clone()
            .oneshot(Request::get("/v1/ui/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // Session: 200 + shape. Record first — the endpoint reads the
        // same registry the middleware writes.
        let token = ui_test_token(&state).await;
        let session = ui_login(&app, &token).await;
        state.metrics.record("media", nodaric_s3::metrics::OpClass::PutObject, 200);
        let res = app.oneshot(ui_get("/v1/ui/metrics", &session)).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert!(body["since_ms"].is_number(), "since_ms in the snapshot");
        assert_eq!(body["buckets"].as_array().unwrap().len(), 1);
        assert_eq!(body["buckets"][0]["bucket"], serde_json::json!("media"));
        assert_eq!(body["buckets"][0]["total"], serde_json::json!(1));
        assert_eq!(body["buckets"][0]["by_op"]["put_object"]["ok"], serde_json::json!(1));
    }

    /// GET /v1/ui/logs (design 2026-12-09, package C): gated by the
    /// session; filters + order + limit; the answer never carries login
    /// token material (security pin — the leak audit's contract on the
    /// wire).
    #[tokio::test]
    async fn ui_logs_gated_and_filters() {
        let (state, _dir) = raft_state().await;
        let app = ui_test_app(state.clone());

        // No session: 401 — generic like the middleware.
        let res = app
            .clone()
            .oneshot(Request::get("/v1/ui/logs").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        let token = ui_test_token(&state).await;
        let session = ui_login(&app, &token).await;

        // Fresh ring: 200 + empty entries.
        let res = app.clone().oneshot(ui_get("/v1/ui/logs", &session)).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = json_of(res).await;
        assert_eq!(body["entries"].as_array().unwrap().len(), 0);

        // Push entries (newest pushed last; the API returns newest first).
        use crate::logring::LogEntry;
        let mk = |level: &str, msg: &str| LogEntry {
            ts_ms: 1,
            level: level.to_string(),
            target: "test".to_string(),
            message: msg.to_string(),
            fields: String::new(),
        };
        state.log_ring.push(mk("INFO", "started"));
        state.log_ring.push(mk("WARN", "UI login: rate-limit lockout active (429)"));
        state.log_ring.push(mk("ERROR", "boom marker"));

        // Default: all, newest first.
        let res = app.clone().oneshot(ui_get("/v1/ui/logs", &session)).await.unwrap();
        let body = json_of(res).await;
        let entries = body["entries"].as_array().unwrap().clone();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["message"], serde_json::json!("boom marker"));
        assert_eq!(entries[2]["message"], serde_json::json!("started"));

        // level filter (case-insensitive).
        let res = app.clone().oneshot(ui_get("/v1/ui/logs?level=warn", &session)).await.unwrap();
        let body = json_of(res).await;
        let entries = body["entries"].as_array().unwrap().clone();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["level"], serde_json::json!("WARN"));

        // contains filter (case-insensitive).
        let res = app
            .clone()
            .oneshot(ui_get("/v1/ui/logs?contains=MARKER", &session))
            .await
            .unwrap();
        let body = json_of(res).await;
        assert_eq!(body["entries"].as_array().unwrap().len(), 1);

        // limit.
        let res = app.clone().oneshot(ui_get("/v1/ui/logs?limit=1", &session)).await.unwrap();
        let body = json_of(res).await;
        assert_eq!(body["entries"].as_array().unwrap().len(), 1);

        // Security pin: a failed login must not put the token into the
        // ring — the answer never carries it.
        let wrong = "f".repeat(64);
        let res = app
            .clone()
            .oneshot(
                Request::post("/v1/ui/login")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::json!({"token": wrong}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let res = app.oneshot(ui_get("/v1/ui/logs", &session)).await.unwrap();
        let body = json_of(res).await;
        assert!(
            !body.to_string().contains(&wrong),
            "the failed-login token never appears in the logs answer"
        );
    }
}
