//! Incoming Raft routes: dyn bridge `RaftHttp` + axum router.
//!
//! Paths: `/raft/{group_key}/vote|pre_vote|append|snapshot|transfer_leader`
//! (POST) and `/raft/{group_key}/applied` (GET — local apply pointer for the
//! all-applied ack of the meta API, Task 9) with `group_key` as a string
//! (`"config"`, `"meta-<u64>"`). Body and soul are JSON; the mirrored
//! counterpart (outgoing) is `crate::network`.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Cursor;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::RwLock;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{header::CONTENT_TYPE, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use openraft::async_runtime::WatchReceiver;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, StreamAppendError, TransferLeaderRequest, VoteRequest,
};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::{OptionalSend, Raft};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::network::{SnapshotEnvelope, WireConfig};
use crate::types::NodeId;

/// Boxed future for the object-safe (`dyn`-capable) RaftHttp bridge.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Result of a route handler: JSON body or (HTTP status, error body).
pub type HttpOutcome = Result<Vec<u8>, (u16, Vec<u8>)>;

/// Dyn-capable front for a Raft instance: one method per route,
/// JSON body in, JSON body out. Implemented by `RaftInstance` and —
/// for tests — by arbitrary stubs.
pub trait RaftHttp: Send + Sync {
    fn handle_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_pre_vote(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_append(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_snapshot(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    fn handle_transfer_leader(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome>;
    /// Local apply pointer of this group (Task 9, all-applied ack of the
    /// meta API): ASKED is the SM pointer `last_applied` — expressly
    /// NOT `local_committed`/`cluster_committed` (commit: confirmed by the
    /// quorum, but possibly not fsynced-applied yet) and NOT the
    /// leader-side `replication` map (match index: what the follower has
    /// in the log, not what it applies). Only the apply pointer proves
    /// the persisted state the meta API guarantees.
    fn handle_applied(&self) -> BoxFuture<'_, HttpOutcome>;
}

/// Answer to `GET /raft/{group}/applied`: the local applied pointer of the
/// asked node for this group (0 = nothing applied yet).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AppliedReport {
    pub node: NodeId,
    pub applied_index: u64,
}

/// Thin wrapper that lifts a generic `openraft::Raft` onto the
/// dyn-capable `RaftHttp` interface.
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
            // AppendResult is not serde-capable; the documented wire
            // alternative is StreamAppendResult (without conflict hint —
            // the leader then finds the break point by binary search).
            to_json(&result.map_err(StreamAppendError::from))
        })
    }

    fn handle_snapshot(&self, body: Vec<u8>) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            // Parse + decode fully FIRST, THEN install — a truncated
            // body never reaches the state.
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

    fn handle_applied(&self) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            // The metrics pointer `last_applied` is set by the state
            // machine worker after every applied (for us: fsynced) batch —
            // it is the SM applied pointer, not commit or match (see the
            // trait doc on `handle_applied`).
            let m = raft.metrics().borrow_watched().clone();
            let applied = m.last_applied.map(|id| id.index()).unwrap_or(0);
            to_json(&AppliedReport {
                node: *raft.node_id(),
                applied_index: applied,
            })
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

/// Header carrying the cluster secret on all `/raft/*` routes (G1 from
/// Task 4): `X-Nodar-Raft: <hex, 64 characters>`. Missing or wrong -> 401
/// before anything reaches a Raft handler (a snapshot POST with
/// term=u64::MAX would otherwise keep voting forever).
pub const RAFT_AUTH_HEADER: &str = "x-nodar-raft";

/// Canonical header form of the secret (lowercase hex).
pub fn raft_secret_hex(secret: &[u8; 32]) -> String {
    secret.iter().map(|b| format!("{b:02x}")).collect()
}

/// Default snapshot data of a group: bytes with `From<Vec<u8>>` (needed by
/// the HTTP receiver, `RaftHttp::handle_snapshot`) and `Read` (needed by
/// the HTTP sender, `HttpNetwork::full_snapshot`). `Cursor<Vec<u8>>` only
/// fulfills `Read` — the small wrapper layer here is the counter-proof.
#[derive(Debug, Clone, Default)]
pub struct SnapshotBytes(Cursor<Vec<u8>>);

impl SnapshotBytes {
    pub fn new(data: Vec<u8>) -> Self {
        Self(Cursor::new(data))
    }
    pub fn into_inner(self) -> Vec<u8> {
        self.0.into_inner()
    }
}

impl From<Vec<u8>> for SnapshotBytes {
    fn from(v: Vec<u8>) -> Self {
        Self::new(v)
    }
}

impl std::io::Read for SnapshotBytes {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        std::io::Read::read(&mut self.0, buf)
    }
}

/// (group -> handle) map plus cluster secret; Task 5/8 registers `"config"`
/// and `"meta-<u64>"`. The secret is set at build time — there is no way
/// to build an unauthenticated Raft router.
#[derive(Clone)]
pub struct RaftHttpState {
    groups: Arc<RwLock<BTreeMap<String, Arc<dyn RaftHttp>>>>,
    secret_hex: String,
}

impl RaftHttpState {
    pub fn new(secret: [u8; 32]) -> Self {
        Self {
            groups: Arc::new(RwLock::new(BTreeMap::new())),
            secret_hex: raft_secret_hex(&secret),
        }
    }

    pub fn register(&self, group_key: impl Into<String>, handle: Arc<dyn RaftHttp>) {
        self.groups
            .write()
            .expect("RaftHttpState-Lock")
            .insert(group_key.into(), handle);
    }

    /// Removes the route of a group from the registry. Return `true` =
    /// there was a handle. This fixes the leak parked in Task 8: a ended
    /// Raft core left its (then dead) handle in the registry —
    /// `/raft/{group}/applied` still reported values of a group that no
    /// longer serves. After unregister the router answers 404.
    pub fn unregister(&self, group_key: &str) -> bool {
        self.groups
            .write()
            .expect("RaftHttpState-Lock")
            .remove(group_key)
            .is_some()
    }

    fn get(&self, group_key: &str) -> Option<Arc<dyn RaftHttp>> {
        self.groups
            .read()
            .expect("RaftHttpState-Lock")
            .get(group_key)
            .cloned()
    }

    /// Compare a brought `X-Nodar-Raft` value with the secret (constant
    /// time) — for meta routes outside the `raft_router` (e.g.
    /// `/raft/{group}/list`) that follow the G1 pattern of these routes.
    pub fn verify_secret(&self, given: &str) -> bool {
        constant_time_eq(given.as_bytes(), self.secret_hex.as_bytes())
    }
}

/// Upper bound for Raft RPC bodies: snapshots go as one POST through the
/// JSON envelope. shortcut: snapshot > 256 MiB needs chunk streaming
/// (own route with offset headers), as long as snapshots fit in RAM.
const MAX_BODY: usize = 256 * 1024 * 1024;

/// Mounts the Raft routes on a (group -> handle) map. All routes are
/// protected by the secret from `RaftHttpState` (G1): without a correct
/// `X-Nodar-Raft` header the router answers 401 before a Raft handle is
/// ever touched.
pub fn raft_router(state: RaftHttpState) -> Router {
    Router::new()
        .route("/raft/{group_key}/vote", post(vote_route))
        .route("/raft/{group_key}/pre_vote", post(pre_vote_route))
        .route("/raft/{group_key}/append", post(append_route))
        .route("/raft/{group_key}/snapshot", post(snapshot_route))
        .route("/raft/{group_key}/transfer_leader", post(transfer_route))
        .route("/raft/{group_key}/applied", get(applied_route))
        .with_state(state)
        .layer(DefaultBodyLimit::max(MAX_BODY))
}

type Handler = fn(&dyn RaftHttp, Vec<u8>) -> BoxFuture<'_, HttpOutcome>;

async fn dispatch(
    State(state): State<RaftHttpState>,
    Path(group_key): Path<String>,
    headers: axum::http::HeaderMap,
    body: Bytes,
    handler: Handler,
) -> Response {
    // G1: authenticity BEFORE any handler contact — a wrong/missing secret
    // never gets the chance to touch the Raft handle.
    let given = headers
        .get(RAFT_AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !constant_time_eq(given.as_bytes(), state.secret_hex.as_bytes()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(handle) = state.get(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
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

/// Compare without early exit on the first difference (lengths are fixed here).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn vote_route(
    s: State<RaftHttpState>,
    p: Path<String>,
    h: axum::http::HeaderMap,
    b: Bytes,
) -> Response {
    dispatch(s, p, h, b, |h, b| h.handle_vote(b)).await
}

async fn pre_vote_route(
    s: State<RaftHttpState>,
    p: Path<String>,
    h: axum::http::HeaderMap,
    b: Bytes,
) -> Response {
    dispatch(s, p, h, b, |h, b| h.handle_pre_vote(b)).await
}

async fn append_route(
    s: State<RaftHttpState>,
    p: Path<String>,
    h: axum::http::HeaderMap,
    b: Bytes,
) -> Response {
    dispatch(s, p, h, b, |h, b| h.handle_append(b)).await
}

async fn snapshot_route(
    s: State<RaftHttpState>,
    p: Path<String>,
    h: axum::http::HeaderMap,
    b: Bytes,
) -> Response {
    dispatch(s, p, h, b, |h, b| h.handle_snapshot(b)).await
}

async fn transfer_route(
    s: State<RaftHttpState>,
    p: Path<String>,
    h: axum::http::HeaderMap,
    b: Bytes,
) -> Response {
    dispatch(s, p, h, b, |h, b| h.handle_transfer_leader(b)).await
}

async fn applied_route(
    s: State<RaftHttpState>,
    p: Path<String>,
    h: axum::http::HeaderMap,
) -> Response {
    dispatch(s, p, h, Bytes::new(), |h, _| h.handle_applied()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use base64::prelude::BASE64_STANDARD;
    use base64::Engine as _;
    use futures::stream::TryStreamExt;
    use nodaric_store::Store;
    use openraft::entry::RaftEntry;
    use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
    use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
    use openraft::raft::{
        AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
    };
    use openraft::storage::{EntryResponder, RaftSnapshotBuilder};
    use openraft::type_config::alias::{
        LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
    };
    use openraft::{Config, ServerState, StoredMembership, Vote};

    use crate::log_store::LogStore;
    use crate::types::{GroupId, NodeInfo};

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

    const TEST_SECRET: [u8; 32] = [9u8; 32];

    fn authed(client: &reqwest::Client, url: String) -> reqwest::RequestBuilder {
        client
            .post(url)
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
    }

    /// Stub handle: answers vote/pre_vote with fixed JSON; snapshot counts
    /// successful installs; applied delivers a switchable value and counts
    /// handler contacts (G1 order). append/transfer_leader => 501.
    struct Stub {
        canned_vote: Vec<u8>,
        installs: Arc<AtomicUsize>,
        applied: Arc<AtomicU64>,
        applied_calls: Arc<AtomicUsize>,
    }

    impl Stub {
        fn new() -> Self {
            Self {
                canned_vote: vec![],
                installs: Arc::new(AtomicUsize::new(0)),
                applied: Arc::new(AtomicU64::new(0)),
                applied_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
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

        fn handle_applied(&self) -> BoxFuture<'_, HttpOutcome> {
            let v = self.applied.load(Ordering::Relaxed);
            self.applied_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                to_json(&AppliedReport {
                    node: nid(1),
                    applied_index: v,
                })
            })
        }
    }

    async fn serve(stub: Stub) -> (String, Arc<AtomicUsize>) {
        let installs = stub.installs.clone();
        let state = RaftHttpState::new(TEST_SECRET);
        state.register("config", Arc::new(stub));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, raft_router(state)).await.unwrap();
        });
        (base, installs)
    }

    #[tokio::test]
    async fn raft_router_requires_secret() {
        // G1: all /raft/* routes need the secret header; 401 never reaches
        // the Raft handler (body junk => 401 instead of 400 proves the order).
        let (base, _) = serve(Stub::new()).await;
        let client = reqwest::Client::new();

        let resp = client
            .post(format!("{base}/raft/config/vote"))
            .body("garbage")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "missing header");

        let resp = client
            .post(format!("{base}/raft/config/vote"))
            .header(RAFT_AUTH_HEADER, "00".repeat(32))
            .body("garbage")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "wrong secret");

        // Correct header: goes through the auth layer to the parser (400 instead of 401).
        let resp = authed(&client, format!("{base}/raft/config/vote"))
            .body("garbage")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "correct header");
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
            ..Stub::new()
        })
        .await;
        let client = reqwest::Client::new();

        // Real VoteRequest as JSON -> 200 + readable back as VoteResponse.
        let rpc = VoteRequest::<TestConfig>::new(Vote::new(2, nid(1)), None);
        let resp = authed(&client, format!("{base}/raft/config/vote"))
            .json(&rpc)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let back: VoteResponse<TestConfig> = resp.json().await.unwrap();
        assert_eq!(back.vote, Vote::new(2, nid(1)));
        assert!(back.vote_granted);

        // Junk body -> 400 (the stub parses like the real handler).
        let resp = authed(&client, format!("{base}/raft/config/vote"))
            .body("not json")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Unknown group -> 404.
        let resp = authed(&client, format!("{base}/raft/nope/vote"))
            .json(&rpc)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn snapshot_envelope_rejects_truncated() {
        let (base, installs) = serve(Stub::new()).await;
        let client = reqwest::Client::new();

        let good = SnapshotEnvelope::<TestConfig> {
            vote: Vote::new(3, nid(1)),
            meta: Default::default(),
            data_base64: BASE64_STANDARD.encode(b"payload"),
        };
        // Control case: valid envelope -> 200, one install.
        let resp = authed(&client, format!("{base}/raft/config/snapshot"))
            .json(&good)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(installs.load(Ordering::Relaxed), 1);

        // Truncated base64 -> 4xx, NO further install.
        let broken = serde_json::json!({
            "vote": good.vote,
            "meta": good.meta,
            "data_base64": "!!!broken!!",
        });
        let resp = authed(&client, format!("{base}/raft/config/snapshot"))
            .json(&broken)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_client_error(), "status {}", resp.status());
        assert_eq!(installs.load(Ordering::Relaxed), 1);

        // Complete junk body -> 4xx, still no further install.
        let resp = authed(&client, format!("{base}/raft/config/snapshot"))
            .body(vec![0u8, 155, 255])
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_client_error(), "status {}", resp.status());
        assert_eq!(installs.load(Ordering::Relaxed), 1);
    }

    /// applied route behind G1: without/wrong secret the router answers 401
    /// WITHOUT contacting the handler; with secret comes the local applied
    /// value (read fresh per request); unknown group -> 404.
    #[tokio::test]
    async fn applied_route_requires_secret_and_is_never_cached() {
        let stub = Stub::new();
        let applied = stub.applied.clone();
        let calls = stub.applied_calls.clone();
        let (base, _) = serve(stub).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/raft/config/applied");

        let res = client.get(&url).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let res = client
            .get(&url)
            .header(RAFT_AUTH_HEADER, "00".repeat(32))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "401 never reaches the handler"
        );

        applied.store(4, Ordering::Relaxed);
        let res = client
            .get(&url)
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let rep: AppliedReport = res.json().await.unwrap();
        assert_eq!(rep.applied_index, 4);
        assert_eq!(rep.node, nid(1));

        // Value rises with the apply progress — the next request sees it.
        applied.store(9, Ordering::Relaxed);
        let res = client
            .get(&url)
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
            .send()
            .await
            .unwrap();
        let rep: AppliedReport = res.json().await.unwrap();
        assert_eq!(rep.applied_index, 9);

        let res = client
            .get(format!("{base}/raft/nope/applied"))
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    /// Unregister removes a registered group from the registry again: the route
    /// then answers 404 (even with the correct secret), instead of keeping
    /// to serve the dead handle. Orphan GC (Task 15) uses it to take ended
    /// groups out of the shared router.
    #[tokio::test]
    async fn unregister_removes_route_from_registry() {
        let state = RaftHttpState::new(TEST_SECRET);
        state.register("meta-7", Arc::new(Stub::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let served = state.clone();
        tokio::spawn(async move {
            axum::serve(listener, raft_router(served)).await.unwrap();
        });
        let client = reqwest::Client::new();
        let url = format!("{base}/raft/meta-7/applied");
        let res = client
            .get(&url)
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "registered before");

        assert!(state.unregister("meta-7"), "handle existed");
        assert!(!state.unregister("meta-7"), "idempotent: second call empty");
        let res = client
            .get(&url)
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "route is gone");
    }

    // -----------------------------------------------------------------------
    // Real Raft instance (1-node group): the applied endpoint reports the
    // SM pointer and rises after apply — demarcation from commit/match:
    // commit (local_committed) and match (leader-side replication map)
    // run ahead of apply; only what the SM fsynced is reported.
    // -----------------------------------------------------------------------

    #[derive(Debug, Default)]
    struct SmInner {
        last_applied: Option<LogIdOf<TestConfig>>,
        last_membership: StoredMembershipOf<TestConfig>,
    }

    #[derive(Clone, Default)]
    struct MemSM(Arc<tokio::sync::Mutex<SmInner>>);

    impl RaftSnapshotBuilder<TestConfig> for MemSM {
        type SnapshotData = SnapshotBytes;

        async fn build_snapshot(
            &mut self,
        ) -> Result<SnapshotOf<TestConfig, SnapshotBytes>, std::io::Error> {
            let inner = self.0.lock().await;
            let meta = SnapshotMetaOf::<TestConfig> {
                last_log_id: inner.last_applied,
                last_membership: inner.last_membership.clone(),
            };
            Ok(SnapshotOf::<TestConfig, SnapshotBytes> {
                meta,
                snapshot: SnapshotBytes::new(Vec::new()),
            })
        }
    }

    impl RaftStateMachine<TestConfig> for MemSM {
        type SnapshotData = SnapshotBytes;
        type SnapshotBuilder = Self;

        async fn applied_state(
            &mut self,
        ) -> Result<(Option<LogIdOf<TestConfig>>, StoredMembershipOf<TestConfig>), std::io::Error>
        {
            let inner = self.0.lock().await;
            Ok((inner.last_applied, inner.last_membership.clone()))
        }

        async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), std::io::Error>
        where
            Strm: futures::Stream<Item = Result<EntryResponder<TestConfig>, std::io::Error>>
                + Unpin
                + OptionalSend,
        {
            let mut inner = self.0.lock().await;
            while let Some((entry, responder)) = entries.try_next().await? {
                let log_id = entry.log_id();
                inner.last_applied = Some(log_id);
                if let openraft::EntryPayload::Membership(m) = entry.payload {
                    inner.last_membership = StoredMembership::new(Some(log_id), m);
                }
                if let Some(r) = responder {
                    r.send(String::new());
                }
            }
            Ok(())
        }

        async fn install_snapshot(
            &mut self,
            meta: &SnapshotMetaOf<TestConfig>,
            _snapshot: SnapshotBytes,
        ) -> Result<(), std::io::Error> {
            let mut inner = self.0.lock().await;
            inner.last_applied = meta.last_log_id;
            inner.last_membership = meta.last_membership.clone();
            Ok(())
        }

        async fn get_current_snapshot(
            &mut self,
        ) -> Result<Option<SnapshotOf<TestConfig, SnapshotBytes>>, std::io::Error> {
            Ok(None)
        }

        async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
            self.clone()
        }
    }

    /// Network dummy: a 1-node group sends no RPCs; every call would be a
    /// test error and answers like an unreachable peer.
    struct DeadFactory;
    struct DeadNet;

    impl RaftNetworkFactory<TestConfig> for DeadFactory {
        type Network = DeadNet;

        async fn new_client(&mut self, _target: NodeId, _node: &NodeInfo) -> Self::Network {
            DeadNet
        }
    }

    impl RaftNetworkV2<TestConfig> for DeadNet {
        type SnapshotData = SnapshotBytes;

        async fn append_entries(
            &mut self,
            _rpc: AppendEntriesRequest<TestConfig>,
            _option: RPCOption,
        ) -> Result<AppendResult<TestConfig>, RPCError<TestConfig>> {
            Err(RPCError::Unreachable(Unreachable::from_string("dead")))
        }

        async fn vote(
            &mut self,
            _rpc: VoteRequest<TestConfig>,
            _option: RPCOption,
        ) -> Result<VoteResponse<TestConfig>, RPCError<TestConfig>> {
            Err(RPCError::Unreachable(Unreachable::from_string("dead")))
        }

        async fn full_snapshot(
            &mut self,
            _vote: VoteOf<TestConfig>,
            _snapshot: SnapshotOf<TestConfig, SnapshotBytes>,
            // The signature demands a concrete future type (no dyn) — here
            // the dummy lives, so no further restriction is needed.
            _cancel: impl std::future::Future<Output = ReplicationClosed> + OptionalSend + 'static,
            _option: RPCOption,
        ) -> Result<SnapshotResponse<TestConfig>, StreamingError<TestConfig>> {
            Err(StreamingError::Unreachable(Unreachable::from_string(
                "dead",
            )))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn applied_endpoint_advances_after_real_apply() {
        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("raft.redb")).unwrap());
        let log = LogStore::<TestConfig>::new(store.clone(), GroupId(3));
        let sm = MemSM::default();
        let raft = Arc::new(
            Raft::<TestConfig, MemSM>::new(
                nid(1),
                Arc::new(Config::default()),
                DeadFactory,
                log,
                sm.clone(),
            )
            .await
            .unwrap(),
        );
        let mut members = BTreeMap::new();
        members.insert(
            nid(1),
            NodeInfo {
                addr: "127.0.0.1:9".into(),
            },
        );
        raft.initialize(members).await.unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "the only voter becomes leader")
            .await
            .unwrap();

        // Mount the handle on the real router (G1 applies to applied too).
        let state = RaftHttpState::new(TEST_SECRET);
        state.register("meta-3", Arc::new(RaftInstance::new(raft.clone())));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, raft_router(state)).await.unwrap();
        });
        let client = reqwest::Client::new();
        let get_applied = || {
            client
                .get(format!("{base}/raft/meta-3/applied"))
                .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
                .send()
        };

        // After initialize the membership row is already applied (index >= 1);
        // what is measured is the PROGRESS, not the absolute position (log
        // layout is openraft-internal).
        let after_init = get_applied()
            .await
            .unwrap()
            .json::<AppliedReport>()
            .await
            .unwrap();
        assert!(
            after_init.applied_index >= 1,
            "membership entry is applied: {:?}",
            after_init
        );
        assert_eq!(after_init.node, nid(1));

        raft.write_blank().await.unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(Some(after_init.applied_index + 1), "blank entry applied")
            .await
            .unwrap();
        let rep = get_applied()
            .await
            .unwrap()
            .json::<AppliedReport>()
            .await
            .unwrap();
        assert_eq!(
            rep.applied_index,
            after_init.applied_index + 1,
            "endpoint follows the SM pointer"
        );
        assert_eq!(rep.node, nid(1));

        // Further apply -> new progress (read fresh per request).
        raft.write_blank().await.unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(Some(after_init.applied_index + 2), "second entry applied")
            .await
            .unwrap();
        let rep = get_applied()
            .await
            .unwrap()
            .json::<AppliedReport>()
            .await
            .unwrap();
        assert_eq!(rep.applied_index, after_init.applied_index + 2);

        // Formal demarcation: the reported value is the SM's applied pointer
        // (metrics.last_applied == inner.last_applied), not commit/match.
        let m = raft.metrics().borrow_watched().clone();
        assert_eq!(rep.applied_index, m.last_applied.unwrap().index());
        assert_eq!(
            sm.0.lock().await.last_applied.unwrap().index(),
            rep.applied_index,
            "endpoint reads exactly the SM pointer"
        );

        raft.shutdown().await.unwrap();
    }
}
