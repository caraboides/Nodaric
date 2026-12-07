//! Internal chunk HTTP routes of the data plane (Plan 3, Task 2):
//! POST/GET/DELETE of content-addressed chunks plus inventory scan, all
//! behind the cluster secret (G1 doctrine: the header is compared in
//! constant time before every store contact — pattern like the `dispatch`
//! prologue in `nodaric-raftbase::http` and `g1_denied` in
//! `nodaric-meta::api`).
//!
//! Trust domain (ledger decision Task 2): the data routes reuse the raft
//! secret — ONE trust domain for the internal cluster network, no second
//! data secret. The header name is the same as on the raft routes
//! (`x-nodar-raft`); the crate keeps the constant here deliberately on its
//! own (no dependency on nodaric-raftbase), the value must stay identical.
//!
//! Routes (contracts for Task 5/15):
//! - `POST /v1/data/chunk/{hash}`: body = raw chunk bytes, optional
//!   `?size=<u64>` (known reported size; deviation -> 400 BEFORE the
//!   store contact). Success: 200 + JSON `{"size": <actual size>}`.
//!   Hash deviation (store checks BLAKE3 incrementally) -> 400, nothing
//!   is stored.
//! - `GET /v1/data/chunk/{hash}`: 200 + raw bytes + header
//!   `X-Nodar-Chunk-Size`; missing chunk -> 404.
//! - `POST /v1/data/chunk/{hash}/complete` (Task 15 — target confirmation):
//!   read-back at the target node — the rebuild worker confirms after the
//!   chunk POST that the node holds the chunk. 200 + `{"size": n}` if it
//!   holds it; 404 if not. The ownership migration never points readers at
//!   a node without the chunk.
//! - `DELETE /v1/data/chunk/{hash}`: idempotent — ALWAYS 200 (never 404),
//!   JSON `{"existed": <was the chunk there>, "deleted": <is it gone now>}`.
//!   Optional `?max_age_ms=<u64>` (Task 7 GC): the grace is checked AT THE
//!   PLACE of the deletion — a chunk younger than `max_age_ms` stays
//!   (`deleted: false`), instead of deleting a chunk rewritten in the
//!   meantime (in-flight put).
//! - `GET /v1/data/inventory`: 200 + JSON array of the 64-digit
//!   lowercase-hex hashes, sorted ascending.
//! - `GET /v1/data/inventory/stats` (Task 7): like `inventory`, but as an
//!   object array `[{hash, size, mtime_ms}]` — the per-chunk stats the
//!   orphan GC needs for grace (file age) and accounting (size).
//!
//! Forward compatibility of the inventory (ledger note Task 1): the store
//! inventory delivers HASHES WITHOUT mtime/size; the route answers with a
//! pure hash array. Later per-chunk stats therefore ride alongside as a
//! sister route (`inventory/stats`, Task 7) — a top-level array cannot
//! carry additional fields without breaking consumers.
//!
//! Body limit: chunks are fragments up to 16 MiB; the router raises axum's
//! default (2 MiB) to 32 MiB (margin), otherwise a valid chunk POST would
//! be a 413.

use std::io;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Json;
use axum::Router;
use serde::Deserialize;

use crate::{hash_from_hex, hash_hex, ChunkStore};

/// Cluster secret header (G1) — value like `RAFT_AUTH_HEADER` in
/// nodaric-raftbase (one trust domain, ledger decision Task 2).
pub const AUTH_HEADER: &str = "x-nodar-raft";

/// Size header of the GET answer: byte count of the chunk content.
pub const CHUNK_SIZE_HEADER: &str = "x-nodar-chunk-size";

/// Body upper bound of the chunk routes: fragment size up to 16 MiB plus
/// margin (shortcut: sizes of upcoming spec changes — then adjust here).
const MAX_BODY: usize = 32 * 1024 * 1024;

/// Router state: the shared ChunkStore plus the canonical secret hex.
/// There is no way to build an unauthenticated data router — the secret
/// is set at build time (like `RaftHttpState` in raftbase).
#[derive(Clone)]
pub struct DataState {
    store: Arc<ChunkStore>,
    secret_hex: String,
}

/// Query form of `POST /v1/data/chunk/{hash}`: the optional declared
/// size; a non-numeric value is rejected by axum's query extractor with 400.
#[derive(Debug, Deserialize)]
pub struct ChunkQuery {
    #[serde(default)]
    size: Option<u64>,
}

/// Query form of `DELETE /v1/data/chunk/{hash}` (Task 7): the optional
/// grace in milliseconds — the store deletes only if the chunk is at least
/// that old. Without the parameter the unconditional T2 contract applies.
#[derive(Debug, Deserialize)]
pub struct DeleteQuery {
    #[serde(default)]
    max_age_ms: Option<u64>,
}

/// Mounts the internal data routes. `secret` is the canonical lowercase
/// hex of the cluster secret (like `raft_secret_hex`); all routes check
/// the `x-nodar-raft` header in constant time BEFORE every store contact
/// (401 otherwise).
pub fn data_router(store: Arc<ChunkStore>, secret: String) -> Router {
    let state = DataState {
        store,
        secret_hex: secret,
    };
    Router::new()
        .route(
            "/v1/data/chunk/{hash}",
            post(put_chunk).get(get_chunk).delete(delete_chunk),
        )
        .route("/v1/data/chunk/{hash}/complete", post(chunk_complete))
        .route("/v1/data/inventory", get(inventory))
        .route("/v1/data/inventory/stats", get(inventory_stats))
        .with_state(state)
        .layer(DefaultBodyLimit::max(MAX_BODY))
}

/// POST /v1/data/chunk/{hash}: stores the chunk. G1 first, then check
/// hash and declared size, then the store.
async fn put_chunk(
    State(state): State<DataState>,
    Path(hash): Path<String>,
    headers: HeaderMap,
    Query(q): Query<ChunkQuery>,
    body: Bytes,
) -> Response {
    if g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let hash = match parse_hash(&hash) {
        Ok(h) => h,
        Err(e) => return bad_request(e),
    };
    // Check the declared size against the real body length BEFORE the
    // store is touched (the chunk is only storable after the hash check
    // anyway — a lying client should not get a run).
    if let Some(declared) = q.size {
        if declared != body.len() as u64 {
            return bad_request(format!("size {declared} != real size {}", body.len()));
        }
    }
    // Raw bytes into the store: the BLAKE3 check happens incrementally
    // while writing (stream form like in the store test); deviation -> InvalidData.
    match state.store.put(&hash, &body[..]).await {
        Ok(size) => (StatusCode::OK, Json(serde_json::json!({ "size": size }))).into_response(),
        Err(e) if e.kind() == io::ErrorKind::InvalidData => bad_request(e),
        Err(e) => internal(e),
    }
}

/// GET /v1/data/chunk/{hash}: delivers the raw bytes plus size header.
async fn get_chunk(
    State(state): State<DataState>,
    Path(hash): Path<String>,
    headers: HeaderMap,
) -> Response {
    if g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let hash = match parse_hash(&hash) {
        Ok(h) => h,
        Err(e) => return bad_request(e),
    };
    match state.store.get(&hash) {
        Ok(Some(bytes)) => {
            let size = bytes.len();
            ([(CHUNK_SIZE_HEADER, size.to_string())], bytes).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => internal(e),
    }
}

/// POST /v1/data/chunk/{hash}/complete (Task 15 — target confirmation):
/// read-back at the target node. The rebuild worker confirms after the
/// chunk POST that this node holds the chunk (fsync ack of the POST plus
/// the existence check here), before the ownership migration points
/// readers at it. G1 like all T2 routes (401 before every store contact).
/// 200 + `{"size": n}` if the chunk is there; 404 if not.
async fn chunk_complete(
    State(state): State<DataState>,
    Path(hash): Path<String>,
    headers: HeaderMap,
) -> Response {
    if g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let hash = match parse_hash(&hash) {
        Ok(h) => h,
        Err(e) => return bad_request(e),
    };
    match state.store.get(&hash) {
        Ok(Some(bytes)) => (
            StatusCode::OK,
            Json(serde_json::json!({ "size": bytes.len() })),
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => internal(e),
    }
}

/// DELETE /v1/data/chunk/{hash}: idempotent — always 200, a missing chunk
/// is not an error (`existed`/`deleted` are in the JSON body). Optional
/// `?max_age_ms=` (Task 7): the grace is checked here AT THE PLACE of the
/// deletion — a younger chunk stays (`deleted: false`), so a chunk
/// rewritten between inventory scan and DELETE (in-flight put) is never
/// destroyed.
async fn delete_chunk(
    State(state): State<DataState>,
    Path(hash): Path<String>,
    headers: HeaderMap,
    Query(q): Query<DeleteQuery>,
) -> Response {
    if g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let hash = match parse_hash(&hash) {
        Ok(h) => h,
        Err(e) => return bad_request(e),
    };
    match state.store.remove_chunk(&hash, q.max_age_ms) {
        Ok((existed, deleted)) => (
            StatusCode::OK,
            Json(serde_json::json!({ "existed": existed, "deleted": deleted })),
        )
            .into_response(),
        Err(e) => internal(e),
    }
}

/// GET /v1/data/inventory: ascending sorted hashes as hex array.
async fn inventory(State(state): State<DataState>, headers: HeaderMap) -> Response {
    if g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.inventory() {
        Ok(hashes) => {
            let hexes: Vec<String> = hashes.iter().map(hash_hex).collect();
            (StatusCode::OK, Json(serde_json::json!(hexes))).into_response()
        }
        Err(e) => internal(e),
    }
}

/// GET /v1/data/inventory/stats (Task 7): per-chunk stats as object array
/// `[{hash, size, mtime_ms}]`, ascending by hash — the grace source of the
/// orphan GC (file age) plus size accounting.
async fn inventory_stats(State(state): State<DataState>, headers: HeaderMap) -> Response {
    if g1_denied(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.store.inventory_stats() {
        Ok(stats) => {
            let out: Vec<serde_json::Value> = stats
                .iter()
                .map(|s| {
                    serde_json::json!({
                        "hash": hash_hex(&s.hash),
                        "size": s.size,
                        "mtime_ms": s.mtime_ms,
                    })
                })
                .collect();
            (StatusCode::OK, Json(out)).into_response()
        }
        Err(e) => internal(e),
    }
}

/// G1 prologue (pattern raftbase `dispatch` / meta `g1_denied`): the
/// header is compared in constant time BEFORE every store contact; 401
/// never reaches the handler body.
fn g1_denied(state: &DataState, headers: &HeaderMap) -> bool {
    let given = headers
        .get(AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !constant_time_eq(given.as_bytes(), state.secret_hex.as_bytes())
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

/// 64-digit hex path segment -> hash; otherwise 400.
fn parse_hash(s: &str) -> Result<[u8; 32], String> {
    hash_from_hex(s).ok_or_else(|| "hash must be 64-digit hex".to_string())
}

fn bad_request(msg: impl std::fmt::Display) -> Response {
    (StatusCode::BAD_REQUEST, msg.to_string()).into_response()
}

fn internal(e: impl std::fmt::Display) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_SECRET: &str = "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a";
    const WRONG_SECRET: &str = "0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b";

    /// Real router on a real listener + real ChunkStore in a temp
    /// directory (pattern raftbase tests); returns the base URL.
    async fn serve(name: &str) -> (tempfile::TempDir, Arc<ChunkStore>, String) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ChunkStore::open(&dir.path().join(name)).unwrap());
        let router = data_router(store.clone(), TEST_SECRET.to_string());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (dir, store, base)
    }

    fn authed(client: &reqwest::Client, url: String) -> reqwest::RequestBuilder {
        client.get(url).header(AUTH_HEADER, TEST_SECRET)
    }

    fn hash_of(bytes: &[u8]) -> [u8; 32] {
        *blake3::hash(bytes).as_bytes()
    }

    fn hex(bytes: &[u8; 32]) -> String {
        hash_hex(bytes)
    }

    /// G1 on the data router: without/wrong secret 401 — and the store is
    /// never touched (junk body with valid format would be a 400 for hash
    /// deviation with the correct secret; 401 proves the order).
    #[tokio::test]
    async fn data_routes_require_secret() {
        let (_dir, store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        // POST with junk body: without header and with wrong secret -> 401
        // (not 400 — the handler/store was never reached).
        for secret in [None, Some(WRONG_SECRET)] {
            let mut req = client.post(format!("{base}/v1/data/chunk/{}", "ab".repeat(32)));
            if let Some(s) = secret {
                req = req.header(AUTH_HEADER, s);
            }
            let res = req.body("junk").send().await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }
        // Contact proof: no chunk was stored.
        assert!(store.inventory().unwrap().is_empty());

        // GET/DELETE/inventory without header -> 401.
        for url in [
            format!("{base}/v1/data/chunk/{}", "ab".repeat(32)),
            format!("{base}/v1/data/inventory"),
            format!("{base}/v1/data/inventory/stats"),
        ] {
            let res = client.get(&url).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{url}");
        }
        let res = client
            .delete(format!("{base}/v1/data/chunk/{}", "ab".repeat(32)))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // T2-M3 (ledger): INVALID hash segment + WITHOUT secret -> 401 —
        // the G1 comparison runs BEFORE the hash decoding (status order
        // proves it: with the correct secret the same segment would be a
        // 400).
        let res = client
            .post(format!("{base}/v1/data/chunk/not-a-hash"))
            .body("junk")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // Correct secret comes through to the handler: junk body under a
        // valid hash -> 400 (hash deviation from the store).
        let res = client
            .post(format!("{base}/v1/data/chunk/{}", "ab".repeat(32)))
            .header(AUTH_HEADER, TEST_SECRET)
            .body("junk")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(store.inventory().unwrap().is_empty(), "junk stored nothing");
    }

    /// POST -> GET identity, including a 17-MiB body (fragment limit
    /// 16 MiB, router limit 32 MiB); plus hash/size rejection.
    #[tokio::test]
    async fn put_chunk_http_roundtrip() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        // Small roundtrip.
        let content = b"nodaric chunk content".to_vec();
        let hash = hash_of(&content);
        let res = client
            .post(format!(
                "{}/v1/data/chunk/{}?size={}",
                base,
                hex(&hash),
                content.len()
            ))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(content.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["size"], content.len() as u64);

        let res = authed(&client, format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get(CHUNK_SIZE_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(content.len().to_string().as_str())
        );
        assert_eq!(res.bytes().await.unwrap(), content.as_slice());

        // 17 MiB: above the 2-MiB default, below the 32-MiB limit.
        let big: Vec<u8> = vec![7u8; 17 * 1024 * 1024];
        let big_hash = hash_of(&big);
        let res = client
            .post(format!(
                "{}/v1/data/chunk/{}?size={}",
                base,
                hex(&big_hash),
                big.len()
            ))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(big.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let res = authed(&client, format!("{base}/v1/data/chunk/{}", hex(&big_hash)))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let back = res.bytes().await.unwrap();
        assert_eq!(back.len(), big.len());
        assert_eq!(back, big.as_slice());

        // Hash deviation: 400, nothing is stored.
        let res = client
            .post(format!("{base}/v1/data/chunk/{}", hex(&big_hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(b"wrong content".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // Size rejection BEFORE the store: declared length wrong -> 400.
        let res = client
            .post(format!(
                "{}/v1/data/chunk/{}?size=999",
                base,
                hex(&hash_of(b"x"))
            ))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(b"x".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // Junky hash segment -> 400.
        let res = client
            .post(format!("{base}/v1/data/chunk/not-a-hash"))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(b"x".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// Task 15: `POST /v1/data/chunk/{hash}/complete` — target
    /// confirmation (read-back): G1 first (401 before every store
    /// contact), then 200 + size if the chunk is there, 404 if not;
    /// junk hash -> 400.
    #[tokio::test]
    async fn chunk_complete_route() {
        let (_dir, store, base) = serve("complete").await;
        let client = reqwest::Client::new();
        let url = format!("{base}/v1/data/chunk/{}/complete", "ab".repeat(32));

        // G1: without/wrong secret -> 401 (the store is never touched).
        for secret in [None, Some(WRONG_SECRET)] {
            let mut req = client.post(&url);
            if let Some(s) = secret {
                req = req.header(AUTH_HEADER, s);
            }
            let res = req.send().await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }

        // Chunk missing -> 404.
        let hash = hash_of(b"nodaric chunk content");
        let res = client
            .post(format!("{base}/v1/data/chunk/{}/complete", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        // Chunk there -> 200 + size echo.
        let content = b"nodaric chunk content".to_vec();
        client
            .post(format!(
                "{}/v1/data/chunk/{}?size={}",
                base,
                hex(&hash),
                content.len()
            ))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(content.clone())
            .send()
            .await
            .unwrap();
        let res = client
            .post(format!("{base}/v1/data/chunk/{}/complete", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["size"], content.len() as u64);
        assert_eq!(
            store.inventory().unwrap().len(),
            1,
            "complete stores nothing"
        );

        // Junky hash segment + correct secret -> 400.
        let res = client
            .post(format!("{base}/v1/data/chunk/not-a-hash/complete"))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// DELETE is idempotent: first true, then false — both times 200, never 404.
    #[tokio::test]
    async fn delete_chunk_idempotent() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        let content = b"gone with it".to_vec();
        let hash = hash_of(&content);
        client
            .post(format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(content)
            .send()
            .await
            .unwrap();

        let res = client
            .delete(format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], true);

        // Second delete: still 200, existed=false.
        let res = client
            .delete(format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], false);

        // Then 404 on GET.
        let res = authed(&client, format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    /// Inventory: empty -> [], then sorted hex list; delete shows up.
    #[tokio::test]
    async fn inventory_route() {
        let (_dir, store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        let res = authed(&client, format!("{base}/v1/data/inventory"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!([])
        );

        // Store deliberately unsorted.
        let mut hashes = Vec::new();
        for content in [b"zulu".to_vec(), b"alpha".to_vec(), b"zeta".to_vec()] {
            let hash = hash_of(&content);
            client
                .post(format!("{base}/v1/data/chunk/{}", hex(&hash)))
                .header(AUTH_HEADER, TEST_SECRET)
                .body(content)
                .send()
                .await
                .unwrap();
            hashes.push(hex(&hash));
        }
        hashes.sort();

        let res = authed(&client, format!("{base}/v1/data/inventory"))
            .send()
            .await
            .unwrap();
        let got = res.json::<serde_json::Value>().await.unwrap();
        assert_eq!(got, serde_json::json!(hashes));
        assert_eq!(got.as_array().unwrap().len(), 3);
        assert_eq!(store.inventory().unwrap().len(), 3);
    }

    /// Task 7: `inventory/stats` — empty inventory -> []; after puts
    /// delivers `[{hash, size, mtime_ms}]` ascending by hash; the hashes
    /// identical to the pure hash route.
    #[tokio::test]
    async fn inventory_stats_route() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        let res = authed(&client, format!("{base}/v1/data/inventory/stats"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!([])
        );

        // Store deliberately unsorted.
        let mut expected = Vec::new();
        for content in [b"zulu".to_vec(), b"alpha".to_vec(), b"zeta".to_vec()] {
            let hash = hash_of(&content);
            let res = client
                .post(format!(
                    "{}/v1/data/chunk/{}?size={}",
                    base,
                    hex(&hash),
                    content.len()
                ))
                .header(AUTH_HEADER, TEST_SECRET)
                .body(content.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            expected.push((hex(&hash), content.len() as u64));
        }
        expected.sort();

        let res = authed(&client, format!("{base}/v1/data/inventory/stats"))
            .send()
            .await
            .unwrap();
        let got = res.json::<serde_json::Value>().await.unwrap();
        let entries = got.as_array().expect("array");
        assert_eq!(entries.len(), 3);
        // Ascending by hash + identity with the hash route.
        let got_hashes: Vec<String> = entries
            .iter()
            .map(|e| e["hash"].as_str().expect("hash").to_string())
            .collect();
        assert_eq!(
            got_hashes,
            expected.iter().map(|(h, _)| h.clone()).collect::<Vec<_>>()
        );
        for (want_hash, want_size) in &expected {
            let e = entries
                .iter()
                .find(|e| e["hash"].as_str() == Some(want_hash.as_str()))
                .expect("entry for hash");
            assert_eq!(
                e["size"].as_u64().expect("size"),
                *want_size,
                "size per hash"
            );
            assert!(
                e["mtime_ms"].as_u64().expect("mtime_ms") > 1_700_000_000_000,
                "mtime_ms = milliseconds since the epoch"
            );
        }
    }

    /// Task 7: DELETE with `?max_age_ms=` — the grace at the place of the
    /// deletion. A fresh chunk stays (`deleted: false`), grace 0 deletes
    /// unconditionally; without the parameter the unchanged T2 contract
    /// applies.
    #[tokio::test]
    async fn delete_chunk_max_age_grace() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        let content = b"grace-at-delete".to_vec();
        let hash = hex(&hash_of(&content));

        // Store the chunk (it is thus brand new — exactly the grace case).
        let res = client
            .post(format!(
                "{base}/v1/data/chunk/{hash}?size={}",
                content.len()
            ))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(content.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // Huge grace: chunk is too fresh -> stays.
        let res = client
            .delete(format!("{base}/v1/data/chunk/{hash}?max_age_ms=3600000"))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], true);
        assert_eq!(body["deleted"], false, "fresh chunk: grace protection");
        let res = authed(&client, format!("{base}/v1/data/chunk/{hash}"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "chunk is still there");

        // Grace 0: gone unconditionally.
        let res = client
            .delete(format!("{base}/v1/data/chunk/{hash}?max_age_ms=0"))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], true);
        assert_eq!(body["deleted"], true);
        let res = authed(&client, format!("{base}/v1/data/chunk/{hash}"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        // Without parameter: unchanged contract — missing chunk ->
        // 200, existed=false, deleted=false (idempotent).
        let res = client
            .delete(format!("{base}/v1/data/chunk/{hash}"))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], false);
        assert_eq!(body["deleted"], false);
    }
}
