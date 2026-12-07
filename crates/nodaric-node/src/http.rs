//! HTTP-API des Nodes: Join, Shuffle, Status.
//!
//! Die Absender-Adresse kommt aus `ConnectInfo`, nie aus dem Body — sonst kann
//! fremden Views jede beliebige Adresse untergeschoben werden.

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
    /// Task 16: die Rebuild-Queue (geteilt mit dem Koordinator-Task — der
    /// Endpunkt `/api/v1/rebuild` liest den Live-Stand als Snapshot). Nur mit
    /// `[raft]` gesetzt: die Queue lebt auf dem Config-Leader.
    pub rebuild_queue: Option<Arc<tokio::sync::Mutex<nodaric_data::rebuild::RebuildQueue>>>,
    /// RAM-Session-Store der UI (Plan 4, Task 3): Session-ID -> Token-id +
    /// Ablauf. Revocation tötet Sessions sofort — die Middleware liest den
    /// Token-Status bei jedem Request neu gegen die lokale Register-Sicht.
    pub ui_sessions: UiSessionStore,
    /// Pro-IP-Zaehler fuer fehlgeschlagene UI-Logins (Plan 4, Task 3):
    /// 10 Fehlschläge je 60 s -> 60 s Sperre (RAM, nie Token-Material).
    pub ui_login_rates: UiLoginRates,
    /// RAM-Registry der UI-Loesch-Jobs (Plan 4, Task 6): rekursive
    /// Bucket-/Ordner-Loeschung als asynchrone Jobs. Fluechtig bei einem
    /// Node-Neustart (GET -> 404, ehrlich); die Loesch-Commits selbst
    /// ueberleben.
    pub ui_deletes: DeleteRegistry,
}

/// Read-only view of the raft plane on the HTTP side: the shared
/// (group->handle)-registry mounted by `raft_router`, the last committet
/// config view and the join-channel to the config group's leader. The watcher
/// updates the snapshot every 2 s.
pub struct RaftView {
    pub http: RaftHttpState,
    /// Der Gruppen-Lebenszyklus-Dienst hinter der `/v1/meta`-API (Task 9).
    pub(crate) meta: Arc<nodaric_meta::MetaService>,
    /// Die Config-Rolle dieses Nodes (Arc, damit die Split-Seams des
    /// Config-Leaders `ConfigCmd::SplitShard` committen koennen, Task 14).
    pub(crate) role: Arc<nodaric_config::ConfigRole>,
    pub(crate) state: std::sync::RwLock<ConfigView>,
    /// Der Endpoint sendet den verifizierten Eintrag an den Runtime-Konsumenten,
    /// der ihn an der eigenen Rolle committet (Leader hier -> OK, sonst 503).
    pub(crate) join_tx: tokio::sync::mpsc::UnboundedSender<ConfigJoin>,
    pub(crate) join_rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<ConfigJoin>>,
    /// Letzter Stats-Poll des Planner-Loops (Task 12): nur auf dem
    /// Config-Leader gefüllt, dort die Quelle des `meta_stats`-Statusfelds —
    /// der Endpunkt fanning-out nie selbst.
    pub(crate) meta_stats: std::sync::RwLock<Vec<nodaric_config::planner::ShardStats>>,
    /// Health-Zustand des Chunk-GC (Task 5, Plan 5): RAM-only, pro Knoten —
    /// der Sweep-Loop laeuft NUR auf dem Config-Leader (`spawn_chunk_gc`),
    /// dort ist der Zaehler gefuehrt; Followern bleibt der Default
    /// (healthy). Neustart/Fuehrungswechsel setzt zurueck (nicht
    /// persistiert — gleiches Muster wie `meta_stats`).
    pub(crate) gc_health: std::sync::RwLock<nodaric_meta::gc_chunks::GcHealth>,
    /// Chunk-Store der internen Daten-Routen (Plan 3, Task 2): gemountet nur
    /// im `[raft]`-Zweig — Ledger-Entscheidung: eine Vertrauensdominanz, das
    /// Daten-Secret ist bewusst nicht eigen. pub(crate) seit Task 5 (T2-Minor
    /// M1): Tests greifen ueber den NodeHandle-Seam `chunks()` zu.
    pub(crate) chunks: Arc<ChunkStore>,
    /// Kanonisches Secret-Hex (G1-Header-Wert) für den Daten-Router; der
    /// Router hält eigene Kopie zum Vergleichen, der Raft-State seine.
    pub(crate) secret_hex: String,
}

/// Ein verifizierter Config-Join aus dem HTTP-Endpunkt.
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

    /// Letzten Stats-Poll des Planner-Loops ablegen (Task 12); der
    /// Status-Endpunkt liest nur diesen Cache, ohne eigenen HTTP-Fan-out.
    pub(crate) fn set_stats(&self, stats: &[nodaric_config::planner::ShardStats]) {
        *self.meta_stats.write().expect("RaftView stats lock") = stats.to_vec();
    }

    /// Ein Chunk-GC-Pass-Ergebnis in den Health-Zustand falten (Task 5):
    /// der Sweep-Loop (`spawn_chunk_gc`) ist der einzige Writer, der
    /// Status-Endpunkt der einzige Reader (Single-Writer-Muster wie
    /// `meta_stats`). RAM-only — Fuehrungswechsel/Neustart setzt zurueck.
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
    /// Plan 3, Task 9: Bucket-Register mit Faktor — das Plan-1-Placeholder-
    /// Feld (null) ist weg. Watcher-Sicht (<= 2 s alt); ohne `[raft]` leer.
    pub buckets: Vec<BucketStatus>,
    pub objects: Option<u64>,
    pub members: Vec<MemberInfo>,
    /// Plan 2: Shards laut committeter Config-Map (ohne `[raft]`: 0).
    pub shards: usize,
    /// Gesamtzahl committeter Config-Einträge (Mitglieder + Shards + Bucket) —
    /// Wachter-Sicht, <= 2 s alt (Ruling T8: Version = Map-Eintragszahl).
    pub shard_map_version: u64,
    /// Leader der Config-Gruppe (Hex-NodeId); null ohne `[raft]` oder Leader.
    pub config_leader: Option<String>,
    /// Task 12: letzte Stats-Polls (Groessen/Schreibrate je Shard) — nur auf dem
    /// Config-Leader gefuellt, weil nur dort der Planner-Loop pollt; sonst null.
    /// billiger Cache-Les, kein Fan-out im Endpunkt.
    pub meta_stats: Option<Vec<MetaStatEntry>>,
    /// Chunk-GC-Health (Task 5, Plan 5): Eskalations-Flaeche des
    /// Waisen-Sweeps — nur auf dem Config-Leader gefuellt (dort laeuft
    /// der Sweep-Loop), sonst null (wie `meta_stats`). RAM-only:
    /// Fuehrungswechsel/Neustart setzt die Zaehler zurueck. Kein
    /// Secret-Material; deutsche Fehlerstrings gehen unveraendert durch.
    pub gc_health: Option<GcHealthStatus>,
}

/// Snapshot des Chunk-GC-Health-Zustands (Task 5, Plan 5). `state`:
/// "healthy" | "frozen" — frozen = eine Ursachen-Klasse steht seit
/// mindestens `GC_FROZEN_AFTER` aufeinanderfolgenden Abbruechen
/// (Runbook-Watch-Eintrag «Chunk-GC frozen»).
#[derive(Debug, Serialize)]
pub struct GcHealthStatus {
    pub state: &'static str,
    /// Aufeinanderfolgende Abbruch-Passe je Ursachen-Klasse seit dem
    /// letzten erfolgreichen Pass (JSON-Keys snake_case: `register_scan`,
    /// `manifest_missing`).
    pub consecutive_failures: BTreeMap<nodaric_meta::gc_chunks::GcAbortCause, u64>,
    /// Fehlerstring des letzten Abbruchs (deutsch, unveraendert); bleibt
    /// auch nach Erholung stehen (Historie).
    pub last_error: Option<String>,
    /// Epoch-ms des letzten erfolgreichen Passes (null = seit Start
    /// keiner).
    pub last_success_ms: Option<u64>,
}

/// Ein Status-Eintrag aus dem letzten Stats-Poll (Gruppe als Zahl, wie die
/// ShardMap-IDs sonst auch nach aussen zeigen).
#[derive(Debug, Serialize)]
pub struct MetaStatEntry {
    pub group_id: u64,
    pub size_bytes: u64,
    pub writes_1s: u64,
}

/// Bucket-Eintrag im Status (Plan 3, Task 9): Name, Replikationsfaktor,
/// Owner und Erstellungszeit — dieselbe Form wie `GET /v1/config/buckets`.
#[derive(Debug, Serialize)]
pub struct BucketStatus {
    pub name: String,
    pub factor: u16,
    pub owner: String,
    pub created_at: u64,
}

#[derive(Debug, Deserialize)]
pub struct JoinRequest {
    pub token: String,
    ///RPC-Port, unter dem der beitretende Node erreichbar ist. Die IP wird aus
    ///der Verbindung genommen, nur der Port aus dem Body (Review-Fix #1).
    pub advertise_addr: SocketAddr,
    /// Boot-Generation des beitretenden Nodes (Review-Fix #3).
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

/// RPC-Listener-App (ein Port fuer alles): Gossip-Routen plus — nur mit
/// konfigurierter `[raft]`-Ebene — die Raft-Routes beider Gruppentypen hinter
/// G1 (inklusive der Meta-Leader-Les-Route `/raft/{group}/list`, Task 10),
/// die client-seitige Meta-API unter `/v1/meta` (ohne G1: internes
/// Netzwerk laut Spec; Details in `nodaric_meta::api`) und die internen
/// Chunk-Routen der Datenbene (Plan 3, Task 2 — G1 wie die Raft-Routes,
/// gleiche Vertrauensdominanz). UI-Port bleibt bei `router`.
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
            // Interne Register-Route (Task 11): das Forward-Ziel der S3-
            // Schicht fuer Objekt-Writes auf Meta-Followern (G1).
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
                    })
                    .collect(),
                // Task 5: gc_health fuellt nur der Config-Leader (Watcher-
                // Sicht <= 2 s alt — dieselbe Quelle wie config_leader).
                g.leader == Some(state.self_entry.node_id),
            )
        }
    };
    let meta_stats = state.raft.as_ref().and_then(|view| {
        let s = view.meta_stats.read().expect("RaftView stats lock");
        // null statt leerer Liste, bevor der erste Poll lief — konsistent mit
        // den null-artigen Raft-Feldern ohne [raft].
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
    // Task 5: gc_health — Snapshot des Health-Zustands des Sweep-Loops;
    // nur auf dem Config-Leader (dort laeuft der Loop), sonst null.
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
    })
}

/// Task 16: Rebuild-Telemetrie (read-only, oeffentliche UI-Flaeche wie
/// `/api/v1/status` — keine zusaetzliche Auth). Auf dem Koordinator
/// (Config-Leader, wo der Rebuild-Koordinator-Task lebt): Live-Snapshot der
/// geteilten Queue — aktive Jobs + Historie. Auf anderen Nodes: Pointer-
/// Muster — `coordinator` = Adresse des aktuellen Config-Leaders aus der
/// committeten Mitgliedschaft (Watcher-Sicht <= 2 s alt), `jobs`/`history`
/// leer. Ohne `[raft]`: kein Koordinator — `coordinator: null`, leer.
async fn rebuild(State(state): State<Arc<AppState>>) -> Json<RebuildReport> {
    let Some(view) = &state.raft else {
        return Json(RebuildReport {
            coordinator: None,
            jobs: Vec::new(),
            history: Vec::new(),
        });
    };
    if view.role.is_leader().await {
        // Koordinator: Live-Stand der Queue (Snapshot unter dem Lock; der
        // Koordinator-Task bleibt der einzige Writer).
        let jobs = match &state.rebuild_queue {
            Some(q) => q.lock().await.jobs(),
            None => Vec::new(),
        };
        return Json(build_report(
            &jobs,
            Some(state.self_entry.addr.to_string()),
            now_ms(),
        ));
    }
    // Pointer: Leader-Adresse aus der committeten Mitgliedschaft (Watcher-
    // Sicht) — dieselbe Aufloesung wie `config_leader` im Status.
    let g = view.state.read().expect("RaftView lock");
    let coordinator = g
        .leader
        .and_then(|id| g.map.members.get(&id.to_string()).map(|w| w.addr.clone()));
    Json(RebuildReport {
        coordinator,
        jobs: Vec::new(),
        history: Vec::new(),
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
    // Review-Fix #1: IP aus der Verbindung, Port aus dem Body — der flüchtige
    // Absender-Port des Join-Clients wäre eine tote Adresse.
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

/// Request für `/v1/config/join`: Token wie beim Gossip-Join; die Adresse des
/// Raft-RPC-Clients wird aus der Verbindung genommen, nur der Port aus dem
/// Body (Review-Fix #1 gilt hier ebenso).
#[derive(Debug, Deserialize)]
pub struct ConfigJoinRequest {
    pub token: String,
    pub advertise_addr: SocketAddr,
    #[serde(default = "one")]
    pub generation: u64,
}

/// Spec §4 (erst Config-Commit, dann View-Merge): ein beitretender `[raft]`-Node
/// committet seinen Eintrag am Leader der Config-Gruppe. Der Endpunkt prüft das
/// Join-Token, übergibt den erzeugten PeerWire an den Runtime-Konsumenten und
/// antwortet 200 erst nach Commit+Apply — kein Leader hier -> 503 (der Klient
/// wiederholt gegen die dann bekannte Leader-Adresse).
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

/// Request für `/v1/config/split-prepare` (Task 13): GroupId der Mutter,
/// split_key base64, optionale rechte Replikate (Hex-NodeIds; leer = wie
/// Mutter).
#[derive(Debug, Deserialize)]
pub struct SplitPrepareRequest {
    pub group: u64,
    pub split_key_b64: String,
    #[serde(default)]
    pub replicas_r: Vec<String>,
}

/// Gemeinsame Einlass-Pflicht der Split-Seams (Task 13/14): G1 (Raft-Secret
/// wie die /raft-Routes — Zugangsform bewusst G1 statt Admin-Token: der Seam
/// ist intern (Cluster-Mitglied nur) und wird auf S3/Admin-Ebene (Plan 3)
/// nach oben gereicht — dokumentierte Zwischenloesung) und Config-Leaderschaft
/// (Watcher-Sicht <= 2 s; Leader-Wechsel -> 503 wie beim Join-Pfad). Rueckgabe:
/// MetaService + ConfigRole dieses Knotens.
/// Die beiden Handles, die alle Split-Seams brauchen (MetaService + Rolle).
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

/// Parsen des Seam-Bodys (split-prepare und split one-shot): Mutter-Gruppe,
/// split_key (base64), optionale rechte Replikate (Hex-NodeIds; leer = wie
/// Mutter). Fehler sind 400 mit Grund — die Seam-Form ist Admin-Interface
/// (Task-16-CLI ruft sie).
/// (Mutter-Gruppe, split_key, linke Replikate, rechte Replikate) aus dem Seam-Body.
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
            Json(serde_json::json!({"error": format!("shard {} fehlt in der map", old.0)})),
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
            Json(serde_json::json!({"error": "replicas_r braucht genau 3 Node-Ids (hex)"})),
        )
            .into_response());
    };
    let replicas_r = replicas_r.unwrap_or(shard.replicas);
    Ok((old, split_key, shard.replicas, replicas_r))
}

/// Test-/Admin-Seam für Split TEIL A (Task 13): fährt den `SplitDriver`
/// gegen die laufenden Gruppen und liefert den fertigen Plan als JSON —
/// OHNE ihn zu committen (Commit + Unquiesce ist `split-commit`). Jeder
/// Fehlschlag (Timeout, unerreichbares Replika) läuft im Driver in den Abort
/// und kommt als 500 mit Grund zurück; die Mutter bedient danach wieder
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
                tracing::warn!("split-prepare abgebrochen: {e}");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": e.to_string()})),
                )
                    .into_response();
            }
        };
    (StatusCode::OK, Json(serde_json::json!(plan))).into_response()
}

/// Body von `/v1/config/split-commit`: der (aus `split-prepare` mitgebrachte)
/// Plan. Witness-Parameter und Re-Prepare leitet der Driver daraus ab.
#[derive(Debug, Deserialize)]
pub struct SplitCommitRequest {
    pub plan: SplitPlan,
}

/// Seam für Split TEIL B (Task 14): committet einen vorbereiteten Plan —
/// Witness-Check gegen `stable_applied`, bounded Re-Prepare (max.
/// COMMIT_ATTEMPTS), Config-Commit, Fresh-Map-Wait, Unquiesce, Learner-
/// Räumen. 200 = der schliesslich wirksame Plan (nach Re-Prepare mit frischem
/// `stable_applied`); 500 = abgebrochen, Mutter geoeffnet (bei Divergence ist
/// die Map gespalten — Grund im Fehlerfeld).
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
            tracing::warn!("split-commit fehlgeschlagen: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    }
}

/// One-Shot-Seam (Task 14): prepare + commit in einem Aufruf — der Ablauf,
/// den Planner-Loop und das Debug-CLI (Task 16) nutzen. Body wie bei
/// `split-prepare`; 200 traegt den wirksamen Plan.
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
            tracing::warn!("split one-shot fehlgeschlagen: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response()
        }
    }
}

/// Body von `/v1/config/replace-member`: Shard-Gruppe, alter und neuer
/// Node-Id (Hex). Der neue Node muss bereits Config-Mitglied sein (seine
/// Adresse steht im Register), sonst meldet der Treiber `Precondition`.
#[derive(Debug, Deserialize)]
pub struct ReplaceMemberRequest {
    pub group: u64,
    pub old: RaftNodeId,
    pub new: RaftNodeId,
}

/// Seam fuer Member-Replace (Task 15): tauscht ein (defektes) Replikat eines
/// Shards gegen einen neuen Knoten — Learner → Catch-up → change_membership →
/// erst DANN `UpdateShardReplicas` in der Map. G1 + Config-Leaderschaft wie die
/// Split-Seams. 200 = das wirksame neue Replikate-Set; 503 = Catch-up nicht
/// durchgekommen (altes Replikat bleibt stehen, nichts geaendert); 500 =
/// Vorbedingung/Konfig-Fehler.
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
            // Catch-up Timeout → 503 (wiederholbar, nichts geaendert); Rest 500.
            let busy = matches!(e, nodaric_meta::replace::ReplaceError::Busy(_));
            tracing::warn!("replace-member fehlgeschlagen: {e}");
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

/// Seam fuer einen GC-Pass JETZT (Task 15): faehrt auf DIESEM Knoten einen
/// Gruppen-GC gegen die AUTHORITATIVE committete Map (`ConfigRole::local_shard_map`,
/// Apply-Lag ms — nie die Watcher-Kopie): Waisen (lokal vorhanden, map-fremd,
/// nach Karenz), Mutter-Residuen und feststeckende Split-Learner. G1 wie die
/// /raft-Flaeche, aber KEINE Config-Leaderschaft noetig — die Waisen-Sicht ist
/// pro Node lokal. Rueckgabe der Report zaehlt die getilgten Spuren.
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
    // gc_tick liest die AUTHORITATIVE Map selbst und huelt sie als Re-Read vor
    // jeder Tilgung (Minor 8) — hier reicht die Rollen-Referenz.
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

/// Body von `/v1/config/s3-users` (Plan 3, Task 8): Anlage (`removed=false`,
/// `access_key` leer = Server erzeugt einen) oder Loeschung (`removed=true`,
/// `access_key` Pflicht).
#[derive(Debug, Deserialize)]
pub struct S3UserRequest {
    #[serde(default)]
    pub access_key: String,
    #[serde(default)]
    pub removed: bool,
}

/// S3-Benutzer-Verwaltung hinter G1 + Config-Leaderschaft (gleiches Gate wie
/// die Split-Seams — dokumentierte Zwischenloesung: intern, wird auf
/// S3/Admin-Ebene nach oben gereicht). POST legt an oder loescht; das Secret
/// wird IMMER serverseitig erzeugt und genau einmal in der Antwort geliefert
/// (nie vom Client angenommen, nie geloggt). GET listet Access Keys mit
/// Maskierung (Ledger-Regel: kein Secret in Status).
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
                Json(serde_json::json!({"error": "access_key fehlt"})),
            )
                .into_response();
        }
        (
            nodaric_config::ConfigCmd::S3User {
                access_key: req.access_key.clone(),
                secret: String::new(),
                removed: true,
            },
            serde_json::json!({"access_key": req.access_key, "removed": true}),
        )
    } else {
        // Charset an der Route (Plan 5, Task 9): '/' im Access-Key ist ein
        // Fail-Closed-Footgun (zerlegt den Credential-Scope der SigV4-
        // Verifizierung) — 400 VOR dem Kommando. Der Config-Apply prueft
        // dieselbe Regel noch einmal (Defense in Depth).
        if !req.access_key.is_empty() && !nodaric_s3::valid_access_key(&req.access_key) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "access_key nur mit a-z A-Z 0-9 (alphanumerisch)"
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
        (
            nodaric_config::ConfigCmd::S3User {
                access_key: access_key.clone(),
                secret: user.secret.clone(),
                removed: false,
            },
            serde_json::json!({"access_key": access_key, "secret": user.secret}),
        )
    };
    match role.execute(cmd).await {
        Ok(resp) if resp.ok => (StatusCode::OK, Json(success)).into_response(),
        // Apply-Ablehnung (Duplikat/fehlt) ist kein Konsensfehler: 400 mit Grund.
        Ok(resp) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": resp.reason.unwrap_or_else(|| "abgelehnt".into())
            })),
        )
            .into_response(),
        Err(e) => {
            tracing::warn!("s3-user write fehlgeschlagen: {e}");
            let unavailable = matches!(
                e,
                nodaric_config::ConfigError::NoLeader
                    | nodaric_config::ConfigError::ForwardToLeader(_)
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
    }
}

/// Liste der S3-Benutzer: Access Key + konstant maskiertes Secret.
async fn s3_user_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let (_meta, role) = match split_guard(&state, &headers) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let users = role.local_s3_users().await;
    let list: Vec<serde_json::Value> = users
        .keys()
        .map(|k| {
            serde_json::json!({
                "access_key": k,
                "secret_masked": nodaric_s3::masked_secret(),
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::json!({"users": list}))).into_response()
}

/// Body von `POST /v1/config/admin-tokens` (Plan 4, Task 2): der
/// 64-Zeichen-Klein-Hex-Klartext vom CLI. Die id erzeugt der Server, der
/// Klartext wird nie persistiert — nur der keyed BLAKE3-Hash
/// (`nodaric_config::admin_token_hash`).
#[derive(Debug, Deserialize)]
pub struct AdminTokenCreateRequest {
    pub token: String,
}

/// Admin-Token erzeugen (Plan 4, Task 2) hinter G1 + Config-Leaderschaft
/// (gleiches Gate wie die S3-User-Route): die id ist 8 Zufalls-Bytes als
/// Klein-Hex (16 Zeichen), committiert wird NUR der Hash. 200 = {id, token}
/// EINMALIG (der Klartext existiert sonst nirgends — Ledger-Regel); 400 bei
/// falscher Token-Form (Trust-Grenze: der Vertrag sagt 64 Klein-Hex);
/// Ablehnungen/Konsensfehler wie beim S3-User-Write gemappt.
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
                "error": "token muss 64 Zeichen Klein-Hex sein",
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
        // Apply-Ablehnung ist kein Konsensfehler: 400 mit Grund (wie S3-User).
        Ok(resp) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": resp.reason.unwrap_or_else(|| "abgelehnt".into())
            })),
        )
            .into_response(),
        Err(e) => config_err_response("admin-token create", &e),
    }
}

/// Liste der Admin-Tokens (Plan 4, Task 2): id + Fingerprint (erste 8 Hex des
/// Hashes) + Erstellungszeit + Revocierungs-Flag — aus der lokal angewandten
/// Config-Sicht (authoritative, wie beim S3-User-List). Nie der Klartext, nie
/// der volle Hash (Anti-Ziel-Regel).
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
/// unbekannte id UND bereits revoked lehnt die Apply mit demselben Code ab,
/// daher committet die Route blind (Task-1-Vertrag, kein Precheck noetig).
/// Revoked tötet die UI-Sessions dieser id sofort (Task 3).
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

/// Request fuer `POST /v1/config/buckets` (Plan 3, Task 9): Bucket-Name;
/// Faktor optional (Default 3; validiert in der SM gegen das committete
/// Mitgliederregister — T14-Lehre: nicht die Watcher-Kopie). Owner defaultet
/// auf "admin": die Admin-Flaeche hat keinen Benutzer-Kontext, die S3-Ebene
/// (Task 10) reicht den echten Owner nach.
#[derive(Debug, Deserialize)]
pub(crate) struct BucketCreateRequest {
    pub name: String,
    #[serde(default)]
    pub factor: Option<u16>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// Ablehnung einer Bucket-Apply auf HTTP mappen: der Code ist der Vertrag,
/// der Reason-String der Menschentext (Plan 3, Task 9; Ledger T6->T9:
/// fehlt -> 404, Duplikat -> 409). Interne Details leaken nie.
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

/// ConfigError auf 503/500 mappen (wie beim S3-User-Write: kein Leader /
/// Redirect ist wiederholbar, der Rest ein Server-Problem).
fn config_err_response(verb: &str, e: &nodaric_config::ConfigError) -> Response {
    tracing::warn!("{verb} fehlgeschlagen: {e}");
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

/// Bucket anlegen (Plan 3, Task 9) hinter G1 + Config-Leaderschaft (gleiches
/// Gate wie die Split-Seams): 201 = angelegt; 409 `already_exists`; 400
/// `invalid_factor` / `invalid`. Der Faktor wird in der SM gegen das
/// committete Mitgliederregister validiert (>= 3, <= Daten-Gewichts-Mit-
/// glieder).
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
                "error": "name fehlt",
            })),
        )
            .into_response();
    }
    let factor = req.factor.unwrap_or(nodaric_config::DEFAULT_BUCKET_FACTOR);
    let owner = req.owner.unwrap_or_else(|| "admin".to_string());
    let created_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    match role
        .execute(nodaric_config::ConfigCmd::AddBucketWithFactor {
            name: req.name.clone(),
            owner: owner.clone(),
            created_at,
            factor,
        })
        .await
    {
        Ok(resp) if resp.ok => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "name": req.name,
                "factor": factor,
                "owner": owner,
                "created_at": created_at,
            })),
        )
            .into_response(),
        Ok(resp) => bucket_rejection(&resp),
        Err(e) => config_err_response("bucket create", &e),
    }
}

/// Bucket loeschen (Plan 3, Task 9): 204 = geloescht; 404 `not_found`. Die
/// Leere-Bucket-Regel (409 bei nicht-leerem Bucket) liegt bewusst NICHT hier:
/// die Config-SM kennt keine Objekte — das Mapping landed Task 10 auf der
/// S3-Ebene (Ledger-Split, Ruling Task 9).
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

/// Request fuer `PATCH /v1/config/buckets/{name}` (Plan 4, Task 4): Faktor
/// und/oder Owner aendern; beide Felder optional, mindestens eins.
#[derive(Debug, Deserialize)]
pub(crate) struct BucketPatchRequest {
    #[serde(default)]
    pub factor: Option<u16>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// Bucket-Faktor/-Owner patchen (Plan 4, Task 4): die UI-Bucket-Routen haben
/// auf Followern keinen eigenen Konsenspfad — dieser Endpunkt ist deren
/// Forward-Ziel (gleiche `split_guard`-Ordnung wie create/delete: G1 +
/// Leaderschaft). Beide Felder werden NACHEINANDER committet (Faktor
/// zuerst); faellt der zweite Teil ab, bleibt der erste angewandt (Teil-
/// Anwendung — der Client sieht den Code des abgelehnten Teils). Ein leerer
/// Owner wird FRUEH abgefangen, damit die haeufigste Teil-Anwendung (Faktor
/// ja, Owner leer) gar nicht erst entsteht; die SM bleibt die letzte
/// Instanz (`invalid_owner`).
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
    if req.factor.is_none() && req.owner.is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID,
                "error": "weder factor noch owner angegeben",
            })),
        )
            .into_response();
    }
    if req.owner.as_deref() == Some("") {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "code": nodaric_config::code::INVALID_OWNER,
                "error": "owner darf nicht leer sein",
            })),
        )
            .into_response();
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
    StatusCode::NO_CONTENT.into_response()
}

/// Bucket-Liste (Plan 3, Task 9): Name, Faktor, Owner, created_at — aus der
/// lokal angewandten Config-Sicht (authoritative, wie beim S3-User-List).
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
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::json!({"buckets": list}))).into_response()
}

// ---------------------------------------------------------------------------
// S3-Oberflaeche (Plan 3, Task 10): knotenseitiges Backend
// ---------------------------------------------------------------------------

/// Backend der S3-Handler: Config-Rolle (client_write fuer die Bucket-
/// Kommandos — derselbe Pfad wie die G1-Admin-Route) + MetaService (Leere-
/// Check von DeleteBucket, Ledger H-a; Objekt-Register + Merge-Engine) +
/// Chunk-Store/Ring (Task-5/6-Pipelines, Task 11). Die Schicht-Regel
/// zwingt hierher: nodaric-s3 kennt Config/Meta/Data nicht (Zyklus ueber
/// `S3User`), der Knoten ist der Adapter (Muster wie das
/// `RaftInstance`-Trait in raftbase).
///
/// Schreibt der Knoten auf einem FOLLOWER, geht der Write genau einmal per
/// HTTP an die G1-Admin-Route des Leaders (Haus-Muster fuer client-facing
/// Writes — die Meta-API leitet ebenfalls genau einmal weiter; die G1-Route
/// selbst leitet nicht weiter, daher keine Hop-Schleife). fuer Objek-
/// Writes das Register-Commit (die Daten-Fragmente sind bereits repliziert
/// — content-addressed); der S3-Client braucht den Leader nicht zu kennen:
/// "S3-Gateway auf jedem Node".
#[derive(Clone)]
pub(crate) struct S3NodeBackend {
    role: Arc<nodaric_config::ConfigRole>,
    meta: Arc<nodaric_meta::MetaService>,
    /// Chunk-Store dieses Knotens (WriteDeps-Feld `data` — reserviert fuer
    /// T12/T14, wie in der Pipeline-Doku).
    chunks: Arc<ChunkStore>,
    /// `[cluster]`-id — cluster_id des Daten-Rings (Ledger M1: der Ring
    /// wird aus der committeten Mitgliedschaft gebaut, data_e2e `ring_of`).
    cluster_id: String,
    /// Kanonisches Secret-Hex (G1-Header) fuer den Weiterleitungs-Client.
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

/// Kontext einer Objekt-Operation: Bucket-FAKTOR (Ledger H2 — aus der
/// committeten Config-Map) + Daten-Ring aus DERSELBEN Map
/// (Mitgliedschaft -> RingMember, data_e2e `ring_of`-Muster: public_key
/// WORTVERSTAENDLICH aus PeerWire, Base64). `None` = Bucket nicht im
/// Register (NoSuchBucket-Semantik). Freie Funktion (nicht Methode):
/// die Trait-Methoden boxed ihre Futures ueber Klone.
async fn object_ctx_for(
    role: &Arc<nodaric_config::ConfigRole>,
    cluster_id: &str,
    bucket: &str,
) -> Option<ObjectCtx> {
    let map = role.local_shard_map().await;
    let factor = map.buckets.get(bucket)?.factor;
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
        factor: factor as usize,
        ring: nodaric_data::write::RingInfo {
            cluster_id: cluster_id.to_string(),
            members,
        },
    })
}

/// Kontext einer Objekt-Operation (siehe `object_ctx_for`).
struct ObjectCtx {
    factor: usize,
    ring: nodaric_data::write::RingInfo,
}

/// WriteDeps fuer die Task-5/6-Pipelines aus dem Kontext + den
/// Backend-Referenzen (der Chunk-Store ist das `data`-Feld — die Pipeline
/// spricht die Owner per HTTP, das Feld ist T12/T14-reserviert).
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

/// AsyncRead-Adapter ueber einen axum-Body (Task 11: der Put-Handler
/// streamt den Client-Koerper unangebrochen in die Task-5-Pipeline —
/// kein Puffern ueber Fragment-Groesse hinaus, die 16-MiB-Regel bleibt
/// in der Pipeline). Pro Stream-Chuck ein Stück Puffer; die Pipeline
/// liest mit ihrem eigenen 16-MiB-Buffer.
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
            let mut pinned =
                std::pin::Pin::new(this.stream.as_mut().expect("stream bis eof gesetzt"));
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

/// Kleinbuchstaben-Hex (Register-Zeilen reisen als Hex ueber den
/// Forward-Body — kompakt und eindeutig).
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

/// Zufallsbytes als Klein-Hex — derselbe OS-Zufallspfad wie `generate_user`
/// (nodaric-s3): getrandom 0.4. 8 Bytes = Admin-Token-id (16 Zeichen, Route),
/// 32 Bytes = Admin-Token-Klartext (64 Zeichen, CLI-Seite).
pub(crate) fn random_hex(len: usize) -> String {
    let mut buf = vec![0u8; len];
    getrandom::fill(&mut buf).expect("kein Zufallsgenerator verfügbar");
    hex_bytes(&buf)
}

/// Leader-Adresse aus der committeten Membership (gleiche Quelle wie die
/// Redirects der Node-Runtime); unbekannt/leer -> None. pub(crate) seit
/// Plan 4 Task 4: die UI-Bucket-Routen (ui/buckets.rs) forwarden nach dem
/// gleichen Muster an die G1-Admin-Route des Leaders.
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

/// Einmaliger Weiterleitungs-Versuch eines Bucket-Writes an die G1-Admin-
/// Route des Leaders. Die Antwort-Codes der Admin-Route (201/204, 409, 404,
/// 400, 503) werden auf S3-Codes gemappt — dieselbe Ordnung wie
/// `config_rejection_to_s3`. Ein Versuch, kein Retry-Loop: ein toter Leader
/// ist ein wiederholbarer 503-Fall fuer den S3-Client.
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

/// Sekunden seit der Epoch (wie beim G1-Bucket-Create). pub(crate) seit
/// Plan 4 Task 4: die UI-Bucket-Routen schreiben dieselbe Register-Einheit.
pub(crate) fn now_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Config-Apply-Ablehnung -> S3-Code (Ledger H-c; Tabelle im
/// task-10-report): Duplikat -> BucketAlreadyExists, fehlt -> NoSuchBucket,
/// der Rest (invalid_factor/invalid) -> InvalidRequest.
fn config_rejection_to_s3(resp: &nodaric_config::ConfigResponse) -> S3Error {
    match resp.code.as_deref() {
        Some(nodaric_config::code::ALREADY_EXISTS) => S3Error::BucketAlreadyExists,
        Some(nodaric_config::code::NOT_FOUND) => S3Error::NoSuchBucket,
        _ => S3Error::InvalidRequest,
    }
}

/// Konsensfehler -> S3-Code: kein Leader / Redirect ist wiederholbar (503),
/// der Rest ein Server-Problem (500) — gleiche Ordnung wie
/// `config_err_response` an der G1-Flaeche.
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
            // S3 sendet keinen Faktor: Default 3 (die Admin-Route setzt den
            // echten Faktor). Owner = Access-Key des Benutzers (Ledger H-b).
            let cmd = nodaric_config::ConfigCmd::AddBucketWithFactor {
                name: name.clone(),
                owner: owner.clone(),
                created_at: now_epoch_secs(),
                factor: nodaric_config::DEFAULT_BUCKET_FACTOR,
            };
            match role.execute(cmd).await {
                Ok(resp) if resp.ok => Ok(()),
                Ok(resp) => Err(config_rejection_to_s3(&resp)),
                // Follower: genau ein Forward an die G1-Admin-Route des
                // Leaders (owner/factor wie lokal gebaut — gleiche Semantik).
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
                                    "factor": nodaric_config::DEFAULT_BUCKET_FACTOR,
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
            // Ledger H-a: Leere-Check VOR RemoveBucket. Objektregister-Key-
            // Praefix `bucket\0` (Kodierung wie object_key/MetaKey). Nach
            // einem Auto-Split kann die Bucket-Range MEHRERE Meta-Shards
            // spannen — ein einzelner shard_for(prefix)-Shard uebersieht
            // Zeilen im rechten Shard (stilles Loeschen eines vollen
            // Buckets; Review-Befund Task 10). Darum Scan ueber alle
            // Shards, deren Range [prefix, upper) schneidet; limit=1 pro
            // Shard genuegt fuer die Leerheits-Frage. Leeres Ergebnis +
            // Bucket in der Map => nirgends eine Zeile => leer (dokumentierter
            // Fall); NoSuchBucket kommt weiter von RemoveBucket.
            let prefix = nodaric_meta::object_key(&name, "");
            // Exklusive Obergrenze: letztes Byte ist NUL (valid_bucket_name
            // an der Kante schliesst leere/NUL-haltige Namen aus), +1 => 0x01,
            // kein Ueberlauf. (shortcut: prefix_upper der Meta-API deckt
            // 0xFF-Ketten ab, ist aber privat — fuer einen \0-Praefix genuegt
            // diese Zeile; kein pub noetig.)
            let mut upper = prefix.clone();
            *upper.last_mut().expect("prefix endet auf NUL") += 1;
            for shard in meta.shards_intersecting(&prefix, Some(&upper)) {
                // Shard nicht lokal repliziert: 503 — Leerheit laesst sich
                // nicht belegen (fail-closed, nichts geloescht).
                let Some(handle) = meta.pinned_handle(shard.id).await else {
                    return Err(S3Error::ServiceUnavailable);
                };
                // Lokaler Read der replizierten SM: pinned_handle hat KEINE
                // Leader-Semantik; Apply-Lag toleriert (die Zeile trifft per
                // Replikation ein, der naechste Check sieht sie). Leader-
                // Lesart wie list_h waere fuer diese Ja/Nein-Frage
                // ueberdimensioniert.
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
                // Follower: Leer-Check lief bereits HIER (Objektregister ist
                // repliziert); die Admin-Route ist bewusst lenzend (Remove-
                // Bucket kennt keine Objekte) — genau ein Forward.
                Err(nodaric_config::ConfigError::ForwardToLeader(Some(id))) => {
                    match leader_addr(&role, id).await {
                        Some(addr) => {
                            forward_bucket_write(
                                &secret_hex,
                                &addr,
                                reqwest::Method::DELETE,
                                // Review-Minor: Name als percent-kodiertes
                                // Pfad-Segment — / ? # % wuerden den Forward
                                // umleiten (Segment-/Fragment-Grenze). Die
                                // G1-Route (axum Path) dekodiert zurueck.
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

    // -- Objekt-Operationen (Plan 3, Task 11) — gegen die Task-5/6-
    // Pipelines; der Bucket-FAKTOR aus der Config-Map geht als
    // `replication` in die Pipeline (Ledger H2).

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
            // Bucket-Register: Faktor + Existenz (Ledger H2) — ein Map-Read.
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
                ctx.factor,
            )
            .await
            {
                Ok(out) => Ok(ObjectPut {
                    etag: out.etag,
                    size: out.size,
                    mtime_ms: out.mtime_ms,
                    version: out.version,
                }),
                // Follower: die Daten-Fragmente sind bereits repliziert
                // (content-addressed); nur das Register-Commit forwardet
                // genau einmal an die G1-Route des Leaders (Haus-Muster,
                // task-10-report §6 — ein Versuch, keine Hop-Schleife).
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
            // S3-Wire-Range -> Pipeline-Typ (Schicht-Regel: nodaric-s3
            // kennt nodaric-data nicht — Uebersetzung hier).
            let pipeline_range = range.map(|r| match r {
                ByteRange::FromTo(a, b) => nodaric_data::write::ByteRange::FromTo(a, b),
                ByteRange::From(a) => nodaric_data::write::ByteRange::From(a),
                ByteRange::Suffix(n) => nodaric_data::write::ByteRange::Suffix(n),
            });
            // Register-Zeile: lokal linearisierbar, oder — auf einem Meta-
            // Follower — einmalig forwardet (Task 13, Read-Forwarding).
            // Danach laufen Manifest + Fragmente LOkal (der Daten-Ring ist
            // knotenuebergreifend; nur die Register-Lesung braucht den
            // Leader der Meta-Gruppe).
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
            match nodaric_data::write::get_object_with_register(&deps, register, pipeline_range)
                .await
            {
                Ok(data) => Ok(ObjectGet {
                    meta: ObjectMeta {
                        size: data.register.size,
                        etag: data.register.etag,
                        mtime_ms: data.register.mtime_ms,
                        content_type: data.register.content_type,
                    },
                    bytes: data.bytes,
                    range: data.range,
                }),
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
            // head_object braucht keinen Faktor (kein Chunk-Fetch) — der
            // Kontext liefert die Bucket-Existenz (NoSuchBucket-Semantik).
            // Read-Forwarding wie beim GET (Task 13): ein Follower forwardt
            // die Zeilen-Lesung an den Meta-Shard-Leader.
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
                // Follower: genau ein Forward des Deletes an die G1-Route
                // des Leaders (Vor-Lesen oder Commit — beide melden
                // Follower strukturiert). Das Key-Feld ist der VOLLE
                // Register-Key (`bucket\0key`) — nicht der S3-Key.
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
            // Bucket-Existenz (ein Map-Read; NoSuchBucket-Semantik).
            if !role.local_shard_map().await.buckets.contains_key(&bucket) {
                return Err(S3Error::NoSuchBucket);
            }
            // S3-Form -> Register-Keys: `bucket\0` + prefix (object_key —
            // gleiche Kodierung wie die Pipeline).
            let prefix = nodaric_meta::object_key(&bucket, &params.prefix);
            // Exklusive Obergrenze: letztes Byte +1 (shortcut wie im
            // delete_bucket-Leere-Check — der prefix ist gueltiges UTF-8
            // und endet fruehestens auf dem NUL-Separator, kein 0xFF-
            // Ueberlauf moeglich; prefix_upper der Meta-API deckt
            // 0xFF-Ketten ab, ist aber privat).
            let mut upper = prefix.clone();
            *upper.last_mut().expect("objektschluessel nicht leer") += 1;
            // Cursor: continuation-token hat Vorrang vor start-after
            // (S3-Semantik); beide in S3-Form -> zurueckkodiert.
            let start_after = params
                .continuation_token
                .or(params.start_after)
                .map(|s| nodaric_meta::object_key(&bucket, &s));
            // delimiter: an der Wire-Kante auf '/' geklemmt (parse_list_params).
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
            )
            .await
            .map_err(|_| S3Error::ServiceUnavailable)?;
            // Roh-Treffer -> S3-Form: `bucket\0` absneiden, Record lesen.
            let strip = bucket.len() + 1;
            let mut contents = Vec::new();
            let mut common_prefixes = Vec::new();
            for e in outcome.entries {
                match e {
                    nodaric_meta::api::RawLogical::Content(l) => {
                        let Some(key) = raw_to_s3_key(&l.key, strip) else {
                            continue;
                        };
                        // shortcut: Zeilen, die kein Objekt-Register
                        // parsen, sind keine S3-Objekte — sie koennen nur
                        // via Direkt-Schreib auf die Meta-API (Test/Admin)
                        // existieren; still uebersprungen statt die ganze
                        // Seite failen zu lassen.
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

    // -- Multipart-Operationen (Plan 3, Task 12) — gegen die Task-12-
    // Pipeline (Session-Zeile unter `!uploads/...`, Part-Chunks,
    // Manifest-Montage). Der Bucket-FAKTOR geht als `replication` in die
    // Pipeline (Ledger H2 — auch fuer die Part-Platzierung). Follower:
    // die Session-Zeilen-LESUNG forwardet einmal an den Meta-Shard-Leader
    // (Task 13 — Read-Forwarding, `read_session_or_forward`); die
    // Zeilen-COMMITS forwarden wie beim PUT/DELETE genau einmal an die G1-
    // Register-Route (das berechnete Resultat liegt im Follower-Fehler
    // bereit).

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
            // Vor-Check: Session existiert + offen (fruehes NoSuchUpload —
            // kein Chunk fuer eine tote Session; Read-Forwarding wie beim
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
            // Body -> Chunk + PartMeta (Replikation; KEIN Zeilen-Commit
            // hier — der sitzt atomar am Leader).
            let part = nodaric_data::multipart::stage_part(
                &deps,
                &bucket,
                &key,
                &upload_id,
                part_number,
                AxumBodyReader::new(body),
                ctx.factor,
            )
            .await
            .map_err(|e| upload_error_to_s3(&e))?;
            // Zeilen-Update atomar am Leader (Task 13: parallele Parts —
            // der loser Read-Modify-Write verlor Updates).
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
            // list_parts braucht keinen Faktor (kein Chunk-Fetch) — der
            // Kontext liefert die Bucket-Existenz (NoSuchBucket-Semantik).
            let Some(ctx) = object_ctx_for(&role, &cluster_id, &bucket).await else {
                return Err(S3Error::NoSuchBucket);
            };
            let deps = write_deps(&meta, &chunks, &ctx);
            // Session-Zeile: lokal oder Forward (Task 13 — Read-Forwarding).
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
            // Session-Zeile: lokal oder Forward (Task 13 — Read-Forwarding).
            let row = read_session_or_forward(&secret_hex, &meta, &deps, &bucket, &key, &upload_id)
                .await?;
            // Task 6: der Session-Key fuer die Lock-Eviction am Ende.
            let skey = nodaric_meta::session_key(&bucket, &key, &upload_id);
            match row {
                Some(r) if r.phase == nodaric_meta::SessionPhase::Open => {
                    match nodaric_data::multipart::complete_upload_with_session(
                        &deps, r, &bucket, &key, &upload_id, &parts_req, ctx.factor,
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
                                    // Nur der Zeilen-Loeser haengt (Register
                                    // steht): Forward des Deletes.
                                    forward_register_delete(&secret_hex, &addr, &rkey).await?;
                                } else {
                                    // Register-Zeile forwarden, danach die
                                    // Session-Zeile loeschen (beide an den
                                    // Leader — der kennt die Session-Zeile
                                    // nicht anders).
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
                // Idempotenz (Task 12): Zeile weg oder completed -> das
                // Register ist die Wahrheit (Read-Forwarding wie immer).
                // Task 6: beide Zweige bedeuten Session-Ende — Eviction.
                Some(r) if r.phase == nodaric_meta::SessionPhase::Completed => {
                    evict_session_lock(&skey);
                    idempotent_complete_from_register(&secret_hex, &meta, &deps, &bucket, &key)
                        .await
                }
                // Aborted (oder andere Phase): NoSuchUpload — Task-12-Semantik.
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
            // Task 6: der Session-Key fuer die Lock-Eviction am Ende.
            let skey = nodaric_meta::session_key(&bucket, &key, &upload_id);
            // Session-Zeile: lokal oder Forward (Task 13 — Read-Forwarding).
            // Zeile weg = Gone (die S3-Schicht antwortet 404 NoSuchUpload).
            let Some(row) =
                read_session_or_forward(&secret_hex, &meta, &deps, &bucket, &key, &upload_id)
                    .await?
            else {
                evict_session_lock(&skey); // Zeile schon weg — Eintrag ist verwaist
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
                    // Der Abort-Forward ist immer ein Zeilen-Loescher (die
                    // Part-Chunks bleiben als Waisen liegen — die
                    // Waisen-GC holt sie referenzgeprueft ein, Ledger H1).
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

/// Pipeline-Multipart-Fehler -> S3-Code (Tabelle im task-12-report):
/// Kante -> 400er-Codes, Fenster/Replikate/Platzierung -> 503 (wiederholbar),
/// Korruption/Stream -> 500. `Follower` wird in den Zweigen gefangen
/// (Forward) — defensiv ebenfalls 503.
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

/// Roh-Key -> S3-Key-Form (`bucket\0`-Praefix abschneiden; UTF-8).
fn raw_to_s3_key(raw: &[u8], strip: usize) -> Option<String> {
    String::from_utf8(raw.get(strip..)?.to_vec()).ok()
}

/// Pipeline-Schreibfehler -> S3-Code (Tabelle im task-11-report):
/// Wiederholbares (Fenster, Replikate, Platzierung) -> 503, Kante -> 400,
/// Korruption/Stream -> 500. `Follower` wird im put-Zweig gefangen
/// (Forward) — defensiv ebenfalls 503.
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

/// Pipeline-Lesefehler -> S3-Code: fehlendes Objekt -> NoSuchKey (404),
/// unerfuellbare Range -> InvalidRange (416), Fenster/Chunks -> 503
/// (wiederholbar), Korruption -> 500, Kante -> 400.
fn read_error_to_s3(e: &ReadError) -> S3Error {
    match e {
        ReadError::InvalidKey => S3Error::InvalidRequest,
        ReadError::NotFound(_) => S3Error::NoSuchKey,
        ReadError::Meta(_) | ReadError::ChunkUnavailable(_) => S3Error::ServiceUnavailable,
        ReadError::Corrupt(_) => S3Error::InternalError,
        ReadError::InvalidRange => S3Error::InvalidRange,
    }
}

/// Pipeline-Loeschefehler -> S3-Code (Follower wird im delete-Zweig
/// gefangen — Forward; defensiv 503).
fn delete_error_to_s3(e: &DeleteError) -> S3Error {
    match e {
        DeleteError::InvalidKey => S3Error::InvalidRequest,
        DeleteError::Meta(_) | DeleteError::Follower { .. } => S3Error::ServiceUnavailable,
    }
}

/// Leader-Adresse fuer ein ForwardToLeader (dieselbe Quelle wie die
/// Bucket-Forwards); None = unbekannt -> wiederholbarer 503.
async fn forward_target(
    role: &Arc<nodaric_config::ConfigRole>,
    leader: Option<RaftNodeId>,
) -> Option<String> {
    leader_addr(role, leader?).await
}

/// Einmaliger Forward einer Register-Zeile an die G1-Register-Route des
/// Leaders (`POST /v1/object/register`): die Antwort (200 + etag/size/
/// mtime_ms aus der Zeile) wird zurueckgemappt — gleiche Ordnung wie
/// `forward_bucket_write`. Ein Versuch, kein Retry-Loop: ein toter Leader
/// ist ein wiederholbarer 503-Fall fuer den S3-Client.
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
        // Die G1-Register-Route liefert den Commit-Log-Index als
        // `version` mit (T9-Konvention).
        version: body["version"].as_u64().unwrap_or(0),
    })
}

/// Einmaliger Forward eines Deletes an die G1-Register-Route des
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

/// Einmaliger Forward einer linearisierbaren Register-Lesung an die G1-Route
/// des Meta-Shard-Leaders (Task 13 — Read-Forwarding: GET/HEAD auf einem
/// Meta-Follower). `Ok(None)` = Zeile fehlt (NoSuchKey-Semantik); `Err` =
/// Leader unbekannt/unerreichbar/Fehler (wiederholbarer 503). Ein Versuch,
/// kein Retry-Loop — gleiche Ordnung wie die Write-Forwards.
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

/// Einmaliger Forward des Part-Zeilen-Updates an die G1-Session-Part-Route
/// des Meta-Shard-Leaders (Task 13 — atomarer Merge paralleler Parts unter
/// Leader-Mutex). Ein Versuch, kein Retry-Loop: 404 -> NoSuchUpload,
/// 503/Transport -> wiederholbarer 503 (der Client wiederholt den Part —
/// gleiche PartNumber ueberschreibt, idempotent).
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

/// Session-Zeile einer Multipart-Operation: lokal lesen; auf einem Meta-
/// Follower (ReadIndex-Scheitern) genau einmal forwarden (Task 13 —
/// Read-Forwarding; die Session-Zeile ist eine Register-Zeile, dieselbe G1-
/// Route wie die Objekt-Zeilen). `Ok(None)` = Zeile fehlt.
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

/// Idempotente Complete-Antwort aus der Objekt-Register-Zeile (Session-Zeile
/// weg oder completed — das Register ist die Wahrheit, Task-12-Semantik).
/// Die Register-Lesung forwardet auf einem Follower an den Meta-Shard-Leader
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

/// Status der G1-Register-Route -> S3-Code (gleiche Ordnung wie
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
// Interne Register-Route (Plan 3, Task 11): das Forward-Ziel der S3-
// Schicht — laeuft ein Objekt-Write auf einem Meta-FOLLOWER an, forwardet
// das Backend die Register-Zeile (oder den Delete) genau einmal hierher
// (Haus-Muster, task-10-report §6: ein Versuch, die Route leitet selbst
// NICHT weiter). G1 (`x-nodar-raft`, gleiche Vertrauensdominanz wie die
// Daten-Routen — Ledger-Entscheidung Task 2).
// ---------------------------------------------------------------------------

/// Request-Body von `POST /v1/object/register` (Register-Zeile als Hex).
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

/// Mountet die interne Register-Route.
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

/// G1-Prolog (Muster data_router / raftbase `dispatch`): 401 erreicht nie
/// den Handler-Koerper.
fn object_g1_denied(state: &ObjectRouteState, headers: &HeaderMap) -> bool {
    let given = headers
        .get(nodaric_raftbase::http::RAFT_AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !state.http.verify_secret(given)
}

/// GET /v1/object/register?key_hex=: linearisierbare Einzel-Zeilen-Lesung
/// (ReadIndex) — das Forward-Ziel der READS auf Meta-Followern (Task 13,
/// Read-Forwarding der S3-Schicht). 200 `{found, value_hex?}`; Zeile fehlt ->
/// `found: false` (der Forwarder mappt auf NoSuchKey). Kein Leader/Fehler ->
/// 503 (die Route leitet nicht weiter — der Forwarder kennt den Leader).
async fn object_register_get(
    State(state): State<ObjectRouteState>,
    headers: HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    if object_g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // key_hex aus dem rohen Query (gleiche Form wie der Delete-Zweig).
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

/// Request-Body von `POST /v1/object/session-part` (Task 13).
#[derive(Debug, Deserialize)]
struct SessionPartRequest {
    session_key_hex: String,
    part: nodaric_meta::PartMeta,
}

/// Lock-Map der Per-Session-Mutexe (Task 13): Schluessel = Session-Zeilen-
/// Key. Eviction (Plan 5, Task 6): Eintraege werden bei Session-Ende
/// entfernt (complete/abort -> [`evict_session_lock`], Sweep -> Hook
/// `SweepDeps::on_session_reaped`) und ein Idle-TTL faellt Verwaiste
/// ([`sweep_idle_session_locks`]). Ein Eintrag MIT aktivem Holder wird
/// nie entfernt (Holder-Zaehler unter dem Map-Lock; `retire`-Flag: die
/// Loeschung haengt am Release des letzten Holders).
type SessionLockMap = std::collections::HashMap<Vec<u8>, SessionLockEntry>;

/// Ein Map-Eintrag: Mutex + Holder-Zaehler + letzter Zugriff. Alle Felder
/// werden NUR unter dem Map-Lock ([`std::sync::Mutex`], kein Await wahrend
/// der halten) angefasst — der tokio-Mutex selbst lebt in einem Arc und
/// ueberlebt die Map-Eviction, solange Holder aktiv sind.
struct SessionLockEntry {
    mutex: Arc<tokio::sync::Mutex<()>>,
    /// Laufende Part-Add-Requests fuer die Session (Inkrement bei
    /// [`session_part_lock`], Dekrement bei [`SessionLock`]::drop).
    holders: usize,
    /// Letzte Registrierung (Idle-TTL-Basis).
    last_use: Instant,
    /// Eviction war beantragt, waehrend Holder aktiv waren (Session-Ende):
    /// [`SessionLock`]::drop loescht den Eintrag beim letzten Release.
    retire: bool,
}

static LOCKS: std::sync::OnceLock<std::sync::Mutex<SessionLockMap>> = std::sync::OnceLock::new();

fn session_lock_map() -> &'static std::sync::Mutex<SessionLockMap> {
    LOCKS.get_or_init(|| std::sync::Mutex::new(SessionLockMap::new()))
}

/// Idle-TTL in Millisekunden (0 = Default). Geteilt zwischen Lese-
/// [`session_lock_ttl`] und Schreib-[`set_session_lock_ttl`]-Seam.
static SESSION_LOCK_TTL_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Idle-TTL fuer verwaiste Eintraege (Plan 5, Task 6): ein Eintrag, der
/// laenger als diese Frist nicht registriert wurde, faellt dem naechsten
/// Sweep. Default: 2× [`nodaric_meta::gc_chunks::UPLOAD_SWEEP_AGE`] — der Sweeper holt die
/// Session-Zeile nach 1× Frist ein und evictiert (Hook) den lokalen
/// Eintrag; alles laenger idle als 2× ist definitiv verwaist (Zeile laengst
/// weg, ein neuer Part-Add waere NoSuchUpload). Laufende Holder registrieren
/// bei jedem Request neu — eine einzelne Part-Uebertragung dauert nie
/// annaehernd die TTL. Runtime-Seam: der Chunk-GC-Loop setzt die TTL auf
/// das Doppelte des konfigurierten `upload_sweep_age`
/// ([`set_session_lock_ttl`]); Test-Seam: dieselbe Funktion.
fn session_lock_ttl() -> std::time::Duration {
    let ms = SESSION_LOCK_TTL_MS.load(std::sync::atomic::Ordering::Relaxed);
    if ms > 0 {
        std::time::Duration::from_millis(ms)
    } else {
        nodaric_meta::gc_chunks::UPLOAD_SWEEP_AGE * 2
    }
}

/// Seam fuer die Idle-TTL (Plan 5, Task 6): der Chunk-GC-Loop setzt das
/// Doppelte des konfigurierten Session-Sweep-Alters; Tests setzen eine
/// kleine Frist. `Duration::ZERO` stellt den Default wieder her.
pub(crate) fn set_session_lock_ttl(ttl: std::time::Duration) {
    SESSION_LOCK_TTL_MS.store(ttl.as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
}

/// Per-Session-Mutex fuer den atomaren Part-Add (Task 13): ein Kritischer
/// Abschnitt pro Session-Zeile auf diesem Knoten (Leader) — Read + Merge +
/// Commit serialisiert. Der Handle registriert den Eintrag (Holder +
/// letzter Zugriff) und gibt bei Drop den Holder frei; war waehrenddessen
/// Eviction beantragt (Session-Ende), loescht der Drop den Eintrag.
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

/// Handle fuer den Per-Session-Mutex: Drop dekrementiert den Holder-Zaehler;
/// `retire` (Session-Ende bei aktivem Holder) loescht den Eintrag beim
/// letzten Release. Der Mutex selbst (Arc) lebt weiter, solange noch ein
/// Holder ihn fest haelt — Eviction zerstoert nie einen laufenden Upload.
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

/// Eviction bei Session-Ende (Plan 5, Task 6): entfernt den node-lokalen
/// Lock-Eintrag der Session-Zeile. Laufende Holder (Part-Upload in der
/// Luft) werden NIE entfernt — der Eintrag wird nur als `retire` markiert,
/// die Loeschung haengt am Drop des letzten Holders. Aufrufer: die
/// complete/abort-Handler (S3-Schicht) und der Sweeper (via
/// `SweepDeps::on_session_reaped`). Ein unknown Key ist kein Fehler (die
/// Session lief vielleicht auf einem anderen Knoten).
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

/// Idle-TTL-Sweep (Plan 5, Task 6): entfernt Eintraege, die laenger als
/// [`session_lock_ttl`] nicht registriert wurden UND keinen aktiven Holder
/// haben. Lazy — kein Background-Task: im Produkt laeuft der Sweep bei
/// jeder [`session_part_lock`] (unten); diese freie Variante dient den
/// Tests; Eintraege sind durch die Session-Zahl begrenzt, jedes nur ein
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

/// Sonde fuer die Unit-Tests der Eviction (Plan 5, Task 6): Holder-Zaehler
/// des Eintrags — `None` = Eintrag nicht mehr in der Map, `Some(n)` =
/// anwesend mit n aktiven Holdern.
#[cfg(test)]
fn session_lock_holders(key: &[u8]) -> Option<usize> {
    let map = session_lock_map().lock().expect("session-lock map");
    map.get(key).map(|entry| entry.holders)
}

/// POST /v1/object/session-part (G1): fuegt ein Part atomar zur Session-
/// Zeile hinzu — Read + Merge + Commit unter Per-Session-Mutex AM Leader
/// (Task 13: aws-cli laedt Parts parallel; ein loser Read-Modify-Write
/// pro Request verlor Updates). 200 `{ok}`; Session fehlt/tot -> 404
/// `{nosuchupload}`; Konsensfehler -> 503 (wiederholbar — der Client
/// wiederholt den Part, gleiche PartNumber ueberschreibt).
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
            // Session-Ende gesehen: der eigene Handle traegt die
            // Eviction (Task 6) — Drop loescht den Eintrag nach dem
            // Release unten.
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

/// POST /v1/object/register: committet die Register-Zeile (das
/// Forward-Ziel fuer Follower-Writes). 200 + version/existed +
/// etag/size/mtime_ms (best effort aus der Zeile — die S3-Schicht braucht
/// den ETag fuer die PUT-Antwort). Follower (veraltete Fuehrungs-Sicht)
/// oder Meta-Fehler -> 503 (die Route leitet nicht weiter).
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

/// DELETE /v1/object/register?key_hex=: committet das Loeschen
/// (idempotent — 200 + `existed`, nie 404).
async fn object_register_delete(
    State(state): State<ObjectRouteState>,
    headers: HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    if object_g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // key_hex aus dem rohen Query (nur unser eigenes Forward-Format —
    // Hex ist prozent-kodierungsfest).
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
    // Review-Fix #2: Shuffle ist nur zwischen bekannten Mitgliedern offen.
    // Der Erstkontakt läuft ausschliesslich über /v1/join mit Token.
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

/// UI-Port: API-Endpunkte plus die /v1/ui/*-Flaeche (Plan 4, Task 3) plus
/// ausgelieferte SPA; ohne Build-Ordner 503-Hinweis.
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
                "UI nicht gebaut: cd ui && npm run build",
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

    /// Task 10: Config-Code -> S3-Code (Ledger H-c) und Konsensfehler ->
    /// S3-Code: die Mapping-Tabelle des task-10-report, unit-gepinnt.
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
        // invalid_factor/invalid/unbekannt -> InvalidRequest (400).
        for code in [
            nodaric_config::code::INVALID_FACTOR,
            nodaric_config::code::INVALID,
            "irgendein_alter_code",
        ] {
            assert!(matches!(
                config_rejection_to_s3(&rejection(code)),
                S3Error::InvalidRequest
            ));
        }
        // Kein Code-Feld (Altdaten): InvalidRequest.
        let ohne = nodaric_config::ConfigResponse {
            ok: false,
            reason: None,
            code: None,
        };
        assert!(matches!(
            config_rejection_to_s3(&ohne),
            S3Error::InvalidRequest
        ));

        // Konsensfehler: Leader-Wechsel ist wiederholbar (503), Rest 500.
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
        // Shape-Migration Task 9: `buckets` war der Plan-1-Placeholder (null)
        // und ist jetzt die echte Liste — ohne [raft] leer.
        assert_eq!(body["buckets"], serde_json::json!([]));
        // ohne [raft]: null-artige Raft-Felder, Plan-1-Verhalten
        assert_eq!(body["shards"], 0);
        assert_eq!(body["shard_map_version"], 0);
        assert!(body["config_leader"].is_null());
    }

    #[tokio::test]
    async fn rpc_app_without_raft_mounts_no_raft_routes() {
        // G1 am Mount: ohne [raft] existieren die Raft-Routen gar nicht erst.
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
        // Daten-Routen (Plan 3, Task 2) folgen derselben Mount-Disziplin:
        // ohne [raft] existieren sie gar nicht erst.
        let res = rpc_app(test_state())
            .oneshot(
                Request::get("/v1/data/inventory")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        // CARRY Task-3-M1: die UI-Flaeche lebt AUF dem UI-Port, nicht auf
        // dem RPC-Port — /v1/ui/login existiert dort gar nicht.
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
        // Review-Fix #1: Port kommt aus advertise_addr (9100), nicht aus dem
        // Verbindungs-Ephemeral-Port (5555); Generation aus dem Request.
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
        // Bekanntheit entsteht regulär durch Join; hier direkt gesetzt.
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
    // Plan 5, Task 6: Session-Lock-Eviction der Per-Session-Mutex-Map.
    // Sonde: `session_lock_holders` (None = Eintrag weg, Some(n) =
    // anwesend mit n Holdern).
    // ------------------------------------------------------------------

    /// Session-Ende ohne laufenden Upload: Eviction entfernt den Eintrag.
    #[test]
    fn evict_session_lock_entfernt_inaktiven_eintrag() {
        let key = b"task6-evict-inaktiv";
        let lock = session_part_lock(key);
        assert_eq!(
            session_lock_holders(key),
            Some(1),
            "Eintrag nach Registrierung"
        );
        drop(lock); // kein Holder mehr — wie nach dem letzten Part
        assert_eq!(
            session_lock_holders(key),
            Some(0),
            "Holder frei, Eintrag noch da"
        );
        evict_session_lock(key);
        assert_eq!(session_lock_holders(key), None, "Eviction bei session-Ende");
    }

    /// Laufender Part-Upload: Eviction entfernt NIEMALS den Lock — der
    /// Eintrag bleibt (retire) und faellt erst mit dem letzten Holder.
    #[test]
    fn evict_session_lockschuetzt_aktiven_holder() {
        let key = b"task6-evict-holder";
        let lock = session_part_lock(key);
        assert_eq!(session_lock_holders(key), Some(1));
        evict_session_lock(key); // Holder aktiv -> Entry bleibt stehen
        assert_eq!(session_lock_holders(key), Some(1), "Lock waehrend Upload");
        drop(lock); // letzter Holder gibt frei -> retire loest Loeschung
        assert_eq!(session_lock_holders(key), None, "Eviction nach Release");
    }

    /// Idle-TTL-Seam: ein verwaister Eintrag (Session abandoned ohne
    /// complete/abort/sweep) faellt nach der TTL — ein Eintrag MIT
    /// aktivem Holder uebersteht (In-Flight-Schutz wie bei der Eviction).
    /// Ein Test (globale Seam): die beiden Faelle laufen sequenziell.
    #[test]
    fn idle_ttl_sweep_entfernt_verwaiste_eintraege() {
        set_session_lock_ttl(std::time::Duration::from_millis(60));
        let orphan = b"task6-ttl-verwaist";
        let held = b"task6-ttl-holder";
        let lock = session_part_lock(held); // Holder bleibt stehen
        {
            let _ohne_holder = session_part_lock(orphan);
        } // Block-Ende: Holder frei, Eintrag idle
        std::thread::sleep(std::time::Duration::from_millis(90));
        sweep_idle_session_locks();
        assert_eq!(
            session_lock_holders(orphan),
            None,
            "Idle-TTL holt den Waisen"
        );
        assert_eq!(
            session_lock_holders(held),
            Some(1),
            "Holder bleibt trotz TTL"
        );
        drop(lock);
        set_session_lock_ttl(std::time::Duration::ZERO); // Seam zuruecksetzen
    }
}
