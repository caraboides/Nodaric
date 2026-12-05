//! Eingehende Raft-Routes: dyn-Brücke `RaftHttp` + axum-Router.
//!
//! Pfade: `/raft/{group_key}/vote|pre_vote|append|snapshot|transfer_leader`
//! (POST) und `/raft/{group_key}/applied` (GET — lokaler Apply-Zeiger für den
//! all-applied-Ack der Meta-API, Task 9) mit `group_key` als String
//! (`"config"`, `"meta-<u64>"`). Leib und Seele sind JSON; das
//! spiegelbildliche Gegenstück (outgoing) ist `crate::network`.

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
    /// Lokaler Apply-Zeiger dieser Gruppe (Task 9, all-applied-Ack der
    /// Meta-API): GEFRAGT wird der SM-Zeiger `last_applied` — ausdrücklich
    /// NICHT `local_committed`/`cluster_committed` (Commit: vom Quorum
    /// bestaetigt, aber moeglicherweise noch nicht fsynciert angewandt) und
    /// NICHT die leader-seitige `replication`-Map (Match-Index: was der
    /// Follower im Log hat, nicht was er anwendet). Nur der Apply-Zeiger
    /// beweist den persistierten Zustand, den die Meta-API garantiert.
    fn handle_applied(&self) -> BoxFuture<'_, HttpOutcome>;
}

/// Antwort auf `GET /raft/{group}/applied`: der lokale Applied-Zeiger des
/// angefragten Nodes fuer diese Gruppe (0 = noch nichts angewandt).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AppliedReport {
    pub node: NodeId,
    pub applied_index: u64,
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

    fn handle_applied(&self) -> BoxFuture<'_, HttpOutcome> {
        let raft = self.0.clone();
        Box::pin(async move {
            // Der Metrik-Zeiger `last_applied` wird vom State-Machine-Worker
            // nach jedem angewandten (bei uns: fsyncierten) Batch gesetzt — er
            // ist der SM-Applied-Pointer, nicht Commit oder Match (siehe
            // Trait-Doku zu `handle_applied`).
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

/// Header mit dem Cluster-Secret über allen `/raft/*`-Routes (G1 aus Task 4):
/// `X-Nodar-Raft: <hex, 64 Zeichen>`. Fehlt oder passt er nicht -> 401, bevor
/// irgendetwas einen Raft-Handler erreicht (Snapshot-POST mit term=u64::MAX
/// würde sonst dauerhaft nachvoten).
pub const RAFT_AUTH_HEADER: &str = "x-nodar-raft";

/// Kanonische Header-Darstellung des Secrets (Kleinbuchstaben-Hex).
pub fn raft_secret_hex(secret: &[u8; 32]) -> String {
    secret.iter().map(|b| format!("{b:02x}")).collect()
}

/// Standard-Snapshot-Daten einer Gruppe: Bytes mit `From<Vec<u8>>` ( braucht der
/// HTTP-Empfänger, `RaftHttp::handle_snapshot`) und `Read` (braucht der
/// HTTP-Sender, `HttpNetwork::full_snapshot`). `Cursor<Vec<u8>>` erfüllt nur
/// `Read` — die kleine Wrapper-Schicht hier ist der Gegenbeweis.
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

/// (Gruppe -> Handle)-Map plus Cluster-Secret; Task 5/8 registriert `"config"`
/// und `"meta-<u64>"`. Das Secret wird beim Bau gesetzt — es gibt keinen
/// Weg, einen unauthentifizierten Raft-Router zu bauen.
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

    /// Entfernt die Route einer Gruppe aus der Registry. Ruckgabe `true` = es
    /// gab einen Handle. Damit wird der in Task 8 geparkte Leak behoben: ein
    /// beendeter Raft-Core liess seinen (dann toten) Handle in der Registry
    /// stehen — `/raft/{group}/applied` meldete noch Werte einer Gruppe, die
    /// nicht mehr dient. Nach Unregister antwortet der Router 404.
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

    /// Vergleich eines mitgebrachten `X-Nodar-Raft`-Werts mit dem Secret
    /// (konstante Zeit) — fuer Meta-Routen ausserhalb des `raft_router` (z. B.
    /// `/raft/{group}/list`), die dem G1-Muster dieser Routes entsprechen.
    pub fn verify_secret(&self, given: &str) -> bool {
        constant_time_eq(given.as_bytes(), self.secret_hex.as_bytes())
    }
}

/// Obergrenze für Raft-RPC-Bodies: Snapshots gehen als ein POST durchs
/// JSON-Envelope. shortcut: Snapshot > 256 MiB braucht Chunk-Streaming
/// (eigene Route mit Offset-Header), solange Snapshots in den RAM passen.
const MAX_BODY: usize = 256 * 1024 * 1024;

/// Mountet die Raft-Routes auf eine (Gruppe->Handle)-Map. Alle Routen sind
/// durch das Secret aus `RaftHttpState` geschützt (G1): ohne korrekten
/// `X-Nodar-Raft`-Header antwortet der Router 401, bevor ein Raft-Handle
/// jemals angefasst wird.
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
    // G1: Authentizität VOR jedem Handler-Kontakt — falsches/fehlendes Secret
    // hat nie Gelegenheit, auf den Raft-Handle zu treffen.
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

/// Vergleich ohne Early-Exit auf die erste Abweichung (Längen sind hier fix).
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

    /// Stub-Handle: antwortet auf vote/pre_vote mit festem JSON; snapshot
    /// zählt erfolgreiche Installs; applied liefert einen schaltbaren Wert und
    /// zählt Handler-Kontakte (G1-Reihenfolge). append/transfer_leader => 501.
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
        // G1: alle /raft/*-Routes brauchen den Secret-Header; 401 erreicht nie den
        // Raft-Handler (Körper-Müll => 401 statt 400 belegt die Reihenfolge).
        let (base, _) = serve(Stub::new()).await;
        let client = reqwest::Client::new();

        let resp = client
            .post(format!("{base}/raft/config/vote"))
            .body("garbage")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "fehlender Header");

        let resp = client
            .post(format!("{base}/raft/config/vote"))
            .header(RAFT_AUTH_HEADER, "00".repeat(32))
            .body("garbage")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "falsches Secret");

        // Richtiger Header: geht durch die Auth-Schicht bis zum Parser (400 statt 401).
        let resp = authed(&client, format!("{base}/raft/config/vote"))
            .body("garbage")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "korrekter Header");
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

        // Echter VoteRequest als JSON -> 200 + als VoteResponse zurücklesbar.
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

        // Müll-Body -> 400 (der Stub parst wie der echte Handler).
        let resp = authed(&client, format!("{base}/raft/config/vote"))
            .body("kein json")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Unbekannte Gruppe -> 404.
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
        // Kontrollfall: gültigesEnvelope -> 200, ein Install.
        let resp = authed(&client, format!("{base}/raft/config/snapshot"))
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
        let resp = authed(&client, format!("{base}/raft/config/snapshot"))
            .json(&broken)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_client_error(), "status {}", resp.status());
        assert_eq!(installs.load(Ordering::Relaxed), 1);

        // Komplett Muell-Body -> 4xx, weiterhin kein weiterer Install.
        let resp = authed(&client, format!("{base}/raft/config/snapshot"))
            .body(vec![0u8, 155, 255])
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_client_error(), "status {}", resp.status());
        assert_eq!(installs.load(Ordering::Relaxed), 1);
    }

    /// applied-Route hinter G1: ohne/falsches Secret antwortet der Router 401,
    /// OHNE den Handler zu kontaktieren; mit Secret kommt der lokale
    /// Applied-Wert (pro Request frisch gelesen); unbekannte Gruppe -> 404.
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
            "401 erreicht nie den Handler"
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

        // Wert steigt mit dem Apply-Fortschritt — der naechste Request sieht ihn.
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

    /// Unregister hebt eine registrierte Gruppe wieder aus der Registry: die Route
    /// antwortet danach 404 (auch mit korrektem Secret), statt den toten
    /// Handle weiter zu dienen. Orphan-GC (Task 15) nutzt das, um beendete
    /// Gruppen aus dem geteilten Router zu nehmen.
    #[tokio::test]
    async fn unregister_entfernt_route_aus_registry() {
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
        assert_eq!(res.status(), StatusCode::OK, "vorher registriert");

        assert!(state.unregister("meta-7"), "Handle existierte");
        assert!(
            !state.unregister("meta-7"),
            "idempotent: zweiter Aufruf leer"
        );
        let res = client
            .get(&url)
            .header(RAFT_AUTH_HEADER, raft_secret_hex(&TEST_SECRET))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "Route ist weg");
    }

    // -----------------------------------------------------------------------
    // Echte Raft-Instanz (1-Knoten-Gruppe): der applied-Endpoint meldet den
    // SM-Zeiger und steigt nach Apply — Abgrenzung zu Commit/Match:
    // Commit (local_committed) und Match (leader-seitige replication-Map)
    // laufen dem Apply voraus; gemeldet wird nur, was die SM fsynciert hat.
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

    /// Netzwerk-Attrappe: eine 1-Knoten-Gruppe verschickt keine RPCs; jeder
    /// Aufruf waere ein Testfehler und antwortet wie ein nicht erreichbarer Peer.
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
            // Die Signatur verlangt einen konkreten Future-Typ (kein dyn) — hier
            // lebt die Attrappe, also keine weitere Einschraenkung noetig.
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
            .state(ServerState::Leader, "einziger Voter wird Leader")
            .await
            .unwrap();

        // Handle am echten Router mounten (G1 gilt auch fuer applied).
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

        // Nach initialize ist die Membership-Zeile schon angewandt (Index >= 1);
        // gemessen wird der FORTSCHRITT, nicht die absolute Lage (Log-Layout ist
        // openraft-intern).
        let after_init = get_applied()
            .await
            .unwrap()
            .json::<AppliedReport>()
            .await
            .unwrap();
        assert!(
            after_init.applied_index >= 1,
            "membership-eintrag ist angewandt: {:?}",
            after_init
        );
        assert_eq!(after_init.node, nid(1));

        raft.write_blank().await.unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(Some(after_init.applied_index + 1), "blankeintrag angewandt")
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
            "Endpoint folgt dem SM-Zeiger"
        );
        assert_eq!(rep.node, nid(1));

        // Weiterer Apply -> erneuter Fortschritt (pro Request frisch gelesen).
        raft.write_blank().await.unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(
                Some(after_init.applied_index + 2),
                "zweiter Eintrag angewandt",
            )
            .await
            .unwrap();
        let rep = get_applied()
            .await
            .unwrap()
            .json::<AppliedReport>()
            .await
            .unwrap();
        assert_eq!(rep.applied_index, after_init.applied_index + 2);

        // Formale Abgrenzung: der gemeldete Wert ist der Applied-Zeiger der SM
        // (metrics.last_applied == inner.last_applied), nicht Commit/Match.
        let m = raft.metrics().borrow_watched().clone();
        assert_eq!(rep.applied_index, m.last_applied.unwrap().index());
        assert_eq!(
            sm.0.lock().await.last_applied.unwrap().index(),
            rep.applied_index,
            "Endpoint liest genau den SM-Zeiger"
        );

        raft.shutdown().await.unwrap();
    }
}
