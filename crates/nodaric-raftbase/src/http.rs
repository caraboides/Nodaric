//! Eingehende Raft-Routes: dyn-Brücke `RaftHttp` + axum-Router.
//!
//! Pfade: `/raft/{group_key}/vote|pre_vote|append|snapshot|transfer_leader`
//! mit `group_key` als String (`"config"`, `"meta-<u64>"`). Leib und Seele
//! sind JSON; das spiegelbildliche Gegenstück (outgoing) ist `crate::network`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::RwLock;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{header::CONTENT_TYPE, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, StreamAppendError, TransferLeaderRequest, VoteRequest,
};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{OptionalSend, Raft};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::network::{SnapshotEnvelope, WireConfig};

/// Boxierte Future für die object-sichere (`dyn`-taugliche) RaftHttp-Brücke.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Ergebnis eines Route-Handlers: JSON-Body oder (HTTP-Status, Fehlerbody).
pub type HttpOutcome = Result<Vec<u8>, (u16, Vec<u8>)>;

/// Dyn-taugliche Front für eine Raft-Instanz: eine Methode pro Route,
/// JSON-Body rein, JSON-Body raus. Implementiert von `RaftInstance` und —
/// für Tests — von beliebigen Stubs.
pub trait RaftHttp: Send + Sync {
    fn handle_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_pre_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_append(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_snapshot(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_transfer_leader(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
}

/// Dünner Wrapper, der ein generisches `openraft::Raft` auf das
/// dyn-taugliche `RaftHttp`-Interface hebt.
pub struct RaftInstance<C: WireConfig, SM: RaftStateMachine<C>>(Arc<Raft<C, SM>>);

impl<C: WireConfig, SM: RaftStateMachine<C>> RaftInstance<C, SM> {
    pub fn new(raft: Arc<Raft<C, SM>>) -> Self {
        Self(raft)
    }
}

impl<C, SM, SD> RaftHttp for RaftInstance<C, SM>
where
    C: WireConfig,
    SM: RaftStateMachine<C, SnapshotData = SD>,
    SD: From<Vec<u8>> + OptionalSend + 'static,
{
    fn handle_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            let rpc: VoteRequest<C> = parse_body(&body)?;
            let resp = raft.vote(rpc).await.map_err(raft_unavailable)?;
            to_json(&resp)
        })
    }

    fn handle_pre_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            let rpc: VoteRequest<C> = parse_body(&body)?;
            let resp = raft.pre_vote(rpc).await.map_err(raft_unavailable)?;
            to_json(&resp)
        })
    }

    fn handle_append(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            let rpc: AppendEntriesRequest<C> = parse_body(&body)?;
            let result: AppendResult<C> =
                raft.append_entries(rpc).await.map_err(raft_unavailable)?;
            // AppendResult ist nicht serde-fähig; dokumentiertes Draht-
            // alternativ ist StreamAppendResult (ohne Conflict-Hint — der
            // Leader findet die Bruchstelle dann per Binärsuche).
            to_json(&result.map_err(StreamAppendError::from))
        })
    }

    fn handle_snapshot(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            // Erst vollständig parsen + dekodieren, DANN install — ein
            // abgeschnittener Body erreicht den Zustand nie.
            let envelope: SnapshotEnvelope<C> = parse_body(&body)?;
            let data = envelope.decode_data().map_err(bad_request)?;
            let snapshot = Snapshot {
                meta: envelope.meta,
                snapshot: SD::from(data),
            };
            let resp = raft
                .install_full_snapshot(envelope.vote, snapshot)
                .await
                .map_err(raft_unavailable)?;
            to_json(&resp)
        })
    }

    fn handle_transfer_leader(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            let rpc: TransferLeaderRequest<C> = parse_body(&body)?;
            let resp = raft
                .handle_transfer_leader(rpc)
                .await
                .map_err(raft_unavailable)?;
            to_json(&resp)
        })
    }
}

fn parse_body<T: DeserializeOwned>(body: &[u8]) -> Result<T, (u16, Vec<u8>)> {
    serde_json::from_slice(body).map_err(bad_request)
}

fn bad_request(e: impl std::fmt::Display) -> (u16, Vec<u8>) {
    (StatusCode::BAD_REQUEST.as_u16(), e.to_string().into_bytes())
}

fn raft_unavailable(e: impl std::fmt::Display) -> (u16, Vec<u8>) {
    (
        StatusCode::SERVICE_UNAVAILABLE.as_u16(),
        e.to_string().into_bytes(),
    )
}

fn to_json<T: Serialize>(v: &T) -> HttpOutcome {
    serde_json::to_vec(v).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
            e.to_string().into_bytes(),
        )
    })
}

/// (Gruppe -> Handle)-Map; Task 5/8 registriert `"config"` und `"meta-<u64>"`.
#[derive(Clone, Default)]
pub struct RaftHttpState {
    groups: Arc<RwLock<BTreeMap<String, Arc<dyn RaftHttp>>>>,
}

impl RaftHttpState {
    pub fn register(&self, group_key: impl Into<String>, handle: Arc<dyn RaftHttp>) {
        self.groups
            .write()
            .expect("RaftHttpState-Lock")
            .insert(group_key.into(), handle);
    }

    fn get(&self, group_key: &str) -> Option<Arc<dyn RaftHttp>> {
        self.groups
            .read()
            .expect("RaftHttpState-Lock")
            .get(group_key)
            .cloned()
    }
}

/// Obergrenze für Raft-RPC-Bodies: Snapshots gehen als ein POST durchs
/// JSON-Envelope. shortcut: Snapshot > 256 MiB braucht Chunk-Streaming
/// (eigene Route mit Offset-Header), solange Snapshots in den RAM passen.
const MAX_BODY: usize = 256 * 1024 * 1024;

/// Mountet die Raft-Routes auf eine (Gruppe->Handle)-Map.
pub fn raft_router(state: RaftHttpState) -> Router {
    Router::new()
        .route("/raft/{group_key}/vote", post(vote_route))
        .route("/raft/{group_key}/pre_vote", post(pre_vote_route))
        .route("/raft/{group_key}/append", post(append_route))
        .route("/raft/{group_key}/snapshot", post(snapshot_route))
        .route("/raft/{group_key}/transfer_leader", post(transfer_route))
        .with_state(state)
        .layer(DefaultBodyLimit::max(MAX_BODY))
}

type Handler = fn(&dyn RaftHttp, Vec<u8>) -> BoxFuture<'_, HttpOutcome>;

async fn dispatch(
    State(state): State<RaftHttpState>,
    Path(group_key): Path<String>,
    body: Bytes,
    handler: Handler,
) -> Response {
    let Some(handle) = state.get(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    match handler(handle.as_ref(), body.to_vec()).await {
        Ok(json) => ([(CONTENT_TYPE, "application/json")], json).into_response(),
        Err((code, msg)) => {
            let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (status, msg).into_response()
        }
    }
}

async fn vote_route(s: State<RaftHttpState>, p: Path<String>, b: Bytes) -> Response {
    dispatch(s, p, b, |h, b| h.handle_vote(b)).await
}

async fn pre_vote_route(s: State<RaftHttpState>, p: Path<String>, b: Bytes) -> Response {
    dispatch(s, p, b, |h, b| h.handle_pre_vote(b)).await
}

async fn append_route(s: State<RaftHttpState>, p: Path<String>, b: Bytes) -> Response {
    dispatch(s, p, b, |h, b| h.handle_append(b)).await
}

async fn snapshot_route(s: State<RaftHttpState>, p: Path<String>, b: Bytes) -> Response {
    dispatch(s, p, b, |h, b| h.handle_snapshot(b)).await
}

async fn transfer_route(s: State<RaftHttpState>, p: Path<String>, b: Bytes) -> Response {
    dispatch(s, p, b, |h, b| h.handle_transfer_leader(b)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use base64::prelude::BASE64_STANDARD;
    use base64::Engine as _;
    use openraft::raft::{SnapshotResponse, VoteResponse};
    use openraft::Vote;

    use crate::types::{NodeId, NodeInfo};

    openraft::declare_raft_types!(
        TestConfig:
            NodeId = NodeId,
            Node = NodeInfo,
    );

    fn nid(n: u8) -> NodeId {
        let mut b = [0u8; 16];
        b[15] = n;
        NodeId(b)
    }

    /// Stub-Handle: antwortet auf vote/pre_vote mit festem JSON; snapshot
    /// zählt successful installs. append/transfer_leader => 501.
    struct Stub {
        canned_vote: Vec<u8>,
        installs: Arc<AtomicUsize>,
    }

    impl RaftHttp for Stub {
        fn handle_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
            let canned = self.canned_vote.clone();
            Box::pin(async move {
                let _rpc: VoteRequest<TestConfig> = parse_body(&body)?;
                Ok(canned)
            })
        }

        fn handle_pre_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
            self.handle_vote(body)
        }

        fn handle_append(&self, _body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
            Box::pin(async { Err((501, b"stub".to_vec())) })
        }

        fn handle_snapshot(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
            let installs = self.installs.clone();
            Box::pin(async move {
                let envelope: SnapshotEnvelope<TestConfig> = parse_body(&body)?;
                let _data = envelope.decode_data().map_err(bad_request)?;
                installs.fetch_add(1, Ordering::Relaxed);
                to_json(&SnapshotResponse::<TestConfig>::new(Vote::new(3, nid(1))))
            })
        }

        fn handle_transfer_leader(&self, _body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
            Box::pin(async { Err((501, b"stub".to_vec())) })
        }
    }

    async fn serve(stub: Stub) -> (String, Arc<AtomicUsize>) {
        let installs = stub.installs.clone();
        let state = RaftHttpState::default();
        state.register("config", Arc::new(stub));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, raft_router(state)).await.unwrap();
        });
        (base, installs)
    }

    #[tokio::test]
    async fn handler_vote_roundtrip() {
        let canned = to_json(&VoteResponse::<TestConfig>::new(
            Vote::new(2, nid(1)),
            None,
            true,
        ))
        .unwrap();
        let (base, _installs) = serve(Stub {
            canned_vote: canned,
            installs: Arc::new(AtomicUsize::new(0)),
        })
        .await;
        let client = reqwest::Client::new();

        // Echter VoteRequest als JSON -> 200 + als VoteResponse zurücklesbar.
        let rpc = VoteRequest::<TestConfig>::new(Vote::new(2, nid(1)), None);
        let resp = client
            .post(format!("{base}/raft/config/vote"))
            .json(&rpc)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let back: VoteResponse<TestConfig> = resp.json().await.unwrap();
        assert_eq!(back.vote, Vote::new(2, nid(1)));
        assert!(back.vote_granted);

        // Müll-Body -> 400 (der Stub parst wie der echte Handler).
        let resp = client
            .post(format!("{base}/raft/config/vote"))
            .body("kein json")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Unbekannte Gruppe -> 404.
        let resp = client
            .post(format!("{base}/raft/nope/vote"))
            .json(&rpc)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn snapshot_envelope_rejects_truncated() {
        let (base, installs) = serve(Stub {
            canned_vote: vec![],
            installs: Arc::new(AtomicUsize::new(0)),
        })
        .await;
        let client = reqwest::Client::new();

        let good = SnapshotEnvelope::<TestConfig> {
            vote: Vote::new(3, nid(1)),
            meta: Default::default(),
            data_base64: BASE64_STANDARD.encode(b"payload"),
        };
        // Kontrollfall: gültigesEnvelope -> 200, ein Install.
        let resp = client
            .post(format!("{base}/raft/config/snapshot"))
            .json(&good)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(installs.load(Ordering::Relaxed), 1);

        // Abgeschnittenes base64 -> 4xx, KEIN weiterer Install.
        let broken = serde_json::json!({
            "vote": good.vote,
            "meta": good.meta,
            "data_base64": "!!!kaputt!!",
        });
        let resp = client
            .post(format!("{base}/raft/config/snapshot"))
            .json(&broken)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_client_error(), "status {}", resp.status());
        assert_eq!(installs.load(Ordering::Relaxed), 1);

        // Komplett Müll-Body -> 4xx, weiterhin kein weiterer Install.
        let resp = client
            .post(format!("{base}/raft/config/snapshot"))
            .body(vec![0u8, 155, 255])
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_client_error(), "status {}", resp.status());
        assert_eq!(installs.load(Ordering::Relaxed), 1);
    }
}
