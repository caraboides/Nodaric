//! HTTP-API des Nodes: Join, Shuffle, Status.
//!
//! Die Absender-Adresse kommt aus `ConnectInfo`, nie aus dem Body — sonst kann
//! fremden Views jede beliebige Adresse untergeschoben werden.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::connect_info::ConnectInfo;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use nodaric_core::config::NodeConfig;
use nodaric_core::join::JoinToken;
use nodaric_membership::failure::PeerState;
use nodaric_membership::view::{PeerEntry, ShuffleRequest, ShuffleResponse};

use crate::composition::{SharedView, ViewStore};

pub struct AppState {
    pub config: NodeConfig,
    pub self_entry: PeerEntry,
    pub view: Arc<SharedView>,
    pub started: Instant,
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
    /// folgen mit Metadaten-/Chunk-Plan; bewusst null statt 0
    pub buckets: Option<u64>,
    pub objects: Option<u64>,
    pub members: Vec<MemberInfo>,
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
        .route("/v1/join", post(join))
        .route("/v1/gossip/shuffle", post(shuffle))
        .with_state(state)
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
    Json(StatusResponse {
        node_id: state.self_entry.node_id.to_string(),
        cluster_id: state.config.cluster.id.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_s: state.started.elapsed().as_secs(),
        writable: state.view.writable(),
        buckets: None,
        objects: None,
        members,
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

async fn shuffle(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<ShuffleRequest>,
) -> impl IntoResponse {
    // Review-Fix #2: Shuffle ist nur zwischen bekannten Mitgliedern offen.
    // Der Erstkontakt läuft ausschließlich über /v1/join mit Token.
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

/// UI-Port: API-Endpunkte plus ausgelieferte SPA; ohne Build-Ordner 503-Hinweis.
pub fn ui_app(state: Arc<AppState>) -> Router {
    use tower_http::services::{ServeDir, ServeFile};
    let ui_dir = state.config.node.ui_dir.clone();
    let index = ui_dir.join("index.html");
    let api = router(state);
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
        };
        let self_entry = entry_of(&identity, config.weights);
        let view = SharedView::new(8, self_entry.clone());
        Arc::new(AppState {
            config,
            self_entry,
            view: Arc::new(view),
            started: Instant::now(),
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
        assert_eq!(body["buckets"], serde_json::Value::Null);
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
}
