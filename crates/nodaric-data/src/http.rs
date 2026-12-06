//! Interne Chunk-HTTP-Routen der Datenbene (Plan 3, Task 2): POST/GET/DELETE
//! von Content-Addressed-Chunks plus Inventory-Scan, alle hinter dem
//! Cluster-Secret (G1-Doktrin: der Header wird vor jedem Store-Kontakt
//! konstant verglichen — Muster wie die `dispatch`-Prologue in
//! `nodaric-raftbase::http` und `g1_denied` in `nodaric-meta::api`).
//!
//! Vertrauensdominanz (Ledger-Entscheidung Task 2): die Daten-Routen
//! wiederverwenden das Raft-Secret — EINE Vertrauensdominanz fuer das interne
//! Cluster-Netz, kein zweites Daten-Secret. Der Header-Name ist derselbe wie
//! bei den Raft-Routen (`x-nodar-raft`); das Crate haelt die Konstante hier
//! bewusst eigenstaendig (keine Abhaengigkeit auf nodaric-raftbase), der Wert
//! muss identisch bleiben.
//!
//! Routen (Vertraege fuer Task 5/15):
//! - `POST /v1/data/chunk/{hash}`: Body = rohe Chunk-Bytes, optional
//!   `?size=<u64>` (bekannt gemeldete Groesse; Abweichung -> 400 VOR dem
//!   Store-Kontakt). Erfolg: 200 + JSON `{"size": <tatsaechliche Groesse>}`.
//!   Hash-Abweichung (Store prueft BLAKE3 inkrementell) -> 400, es wird
//!   nichts abgelegt.
//! - `GET /v1/data/chunk/{hash}`: 200 + rohe Bytes + Header
//!   `X-Nodar-Chunk-Size`; fehlt der Chunk -> 404.
//! - `POST /v1/data/chunk/{hash}/complete` (Task 15 — Ziel-Bestaetigung):
//!   Read-Back am Ziel-Knoten — der Rebuild-Worker bestaetert nach dem
//!   Chunk-POST, dass der Knoten den Chunk haelt. 200 + `{"size": n}` wenn
//!   er haelt; 404 wenn nicht. Die Ownership-Migration zeigt Leser nie auf
//!   einen Knoten ohne Chunk.
//! - `DELETE /v1/data/chunk/{hash}`: idempotent — IMMER 200 (nie 404),
//!   JSON `{"existed": <war der Chunk da>, "deleted": <ist er jetzt weg>}`.
//!   Optional `?max_age_ms=<u64>` (Task 7 GC): die Grace wird AM ORT der
//!   Loeschung geprueft — ein Chunk, der juenger als `max_age_ms` ist,
//!   bleibt stehen (`deleted: false`), statt einen zwischenzeitlich
//!   neu geschriebenen Chunk (In-Flight-Put) zerstoeren zu loeschen.
//! - `GET /v1/data/inventory`: 200 + JSON-Array der 64-stelligen
//!   Kleinbuchstaben-Hex-Hashes, aufsteigend sortiert.
//! - `GET /v1/data/inventory/stats` (Task 7): wie `inventory`, aber als
//!   Objekt-Array `[{hash, size, mtime_ms}]` — die Per-Chunk-Stats, die
//!   die Waisen-GC fuer Grace (Datei-Alter) und Buchhaltung (Groesse)
//!   braucht.
//!
//! Vorwaertskompatibilitaet Inventory (Ledger-Hinweis Task 1): das Store-
//! Inventory liefert HASHES OHNE Mtime/Size; die Route antwortet mit einem
//! reinen Hash-Array. spaetere Per-Chunk-Stats reiten daher als
//! Schwester-Route (`inventory/stats`, Task 7) daneben — ein Top-Level-
//! Array kann keine zusaetzlichen Felder tragen, ohne Konsumenten zu
//! brechen.
//!
//! Body-Limit: Chunks sind Fragmente bis 16 MiB; der Router hebt axum's
//! Default (2 MiB) auf 32 MiB (Margin), sonst waere ein gueltiger Chunk-POST
//! ein 413.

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

/// Cluster-Secret-Header (G1) — Wert wie `RAFT_AUTH_HEADER` in
/// nodaric-raftbase (eine Vertrauensdominanz, Ledger-Entscheidung Task 2).
pub const AUTH_HEADER: &str = "x-nodar-raft";

/// Groessen-Header der GET-Antwort: Byte-Zahl des Chunk-Inhalts.
pub const CHUNK_SIZE_HEADER: &str = "x-nodar-chunk-size";

/// Body-Obergrenze der Chunk-Routen: Fragment-Grösse bis 16 MiB plus Margin
/// (shortcut: Groesse der Spec-Aenderungen folgen — dann hier nachziehen).
const MAX_BODY: usize = 32 * 1024 * 1024;

/// Router-State: der geteilte ChunkStore plus das kanonische Secret-Hex.
/// Es gibt keinen Weg, einen unauthentifizierten Daten-Router zu bauen — das
/// Secret wird beim Bau gesetzt (wie `RaftHttpState` in raftbase).
#[derive(Clone)]
pub struct DataState {
    store: Arc<ChunkStore>,
    secret_hex: String,
}

/// Query-Form von `POST /v1/data/chunk/{hash}`: die optionale deklarierte
/// Groesse; ein nicht-zahliger Wert lehnt axum's Query-Extraktor mit 400 ab.
#[derive(Debug, Deserialize)]
pub struct ChunkQuery {
    #[serde(default)]
    size: Option<u64>,
}

/// Query-Form von `DELETE /v1/data/chunk/{hash}` (Task 7): die optionale
/// Grace in Millisekunden — der Store loescht nur, wenn der Chunk mindestens
/// so alt ist. Ohne Parameter gilt der bedingungslose T2-Vertrag.
#[derive(Debug, Deserialize)]
pub struct DeleteQuery {
    #[serde(default)]
    max_age_ms: Option<u64>,
}

/// Mountet die internen Daten-Routen. `secret` ist das kanonische
/// Kleinbuchstaben-Hex des Cluster-Secrets (wie `raft_secret_hex`); alle
/// Routen pruefen den `x-nodar-raft`-Header in konstanter Zeit VOR jedem
/// Store-Kontakt (401 sonst).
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

/// POST /v1/data/chunk/{hash}: legt den Chunk ab. G1 zuerst, dann Hash und
/// deklarierte Groesse pruefen, dann erst der Store.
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
    // Deklarierte Groesse gegen die reale Body-Laenge pruefen, BEVOR der
    // Store angefasst wird (der Chunk ist ohnehin erst nach dem Hash-Check
    // ablagefaehig — ein Luegen-Client soll keinen Durchlauf bekommen).
    if let Some(declared) = q.size {
        if declared != body.len() as u64 {
            return bad_request(format!("size {declared} != reale Groesse {}", body.len()));
        }
    }
    // Rohe Bytes in den Store: BLAKE3-Pruefung passiert inkrementell beim
    // Schreiben (Stream-Form wie beim Store-Test); Abweichung -> InvalidData.
    match state.store.put(&hash, &body[..]).await {
        Ok(size) => (StatusCode::OK, Json(serde_json::json!({ "size": size }))).into_response(),
        Err(e) if e.kind() == io::ErrorKind::InvalidData => bad_request(e),
        Err(e) => internal(e),
    }
}

/// GET /v1/data/chunk/{hash}: liefert die rohen Bytes plus Groessen-Header.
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

/// POST /v1/data/chunk/{hash}/complete (Task 15 — Ziel-Bestaetigung):
/// Read-Back am Ziel-Knoten. Der Rebuild-Worker bestaetert nach dem
/// Chunk-POST, dass dieser Knoten den Chunk haelt (fsync-Ack des POST plus
/// die Existenzpruefung hier), bevor die Ownership-Migration Leser auf ihn
/// zeigt. G1 wie alle T2-Routen (401 vor jedem Store-Kontakt). 200 +
/// `{"size": n}` wenn der Chunk da ist; 404 wenn nicht.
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

/// DELETE /v1/data/chunk/{hash}: idempotent — immer 200, ein fehlender Chunk
/// ist kein Fehler (`existed`/`deleted` stehen im JSON-Body). Optional
/// `?max_age_ms=` (Task 7): die Grace wird hier AM ORT der Loeschung
/// geprueft — ein juengerer Chunk bleibt stehen (`deleted: false`), damit
/// ein zwischen Inventory-Scan und DELETE neu geschriebener Chunk (In-
/// Flight-Put) nie zerstoert wird.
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

/// GET /v1/data/inventory: aufsteigend sortierte Hashes als Hex-Array.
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

/// GET /v1/data/inventory/stats (Task 7): Per-Chunk-Stats als Objekt-Array
/// `[{hash, size, mtime_ms}]`, aufsteigend nach Hash — die Grace-Quelle der
/// Waisen-GC (Datei-Alter) plus Groessen-Buchhaltung.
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

/// G1-Prologue (Muster raftbase `dispatch` / meta `g1_denied`): der Header
/// wird VOR jedem Store-Kontakt konstant verglichen; 401 erreicht nie den
/// Handler-Koerper.
fn g1_denied(state: &DataState, headers: &HeaderMap) -> bool {
    let given = headers
        .get(AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !constant_time_eq(given.as_bytes(), state.secret_hex.as_bytes())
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

/// 64-stelliges Hex-Pfadsegment -> Hash; sonst 400.
fn parse_hash(s: &str) -> Result<[u8; 32], String> {
    hash_from_hex(s).ok_or_else(|| "hash muss 64-stelliges Hex sein".to_string())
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

    /// Echter Router auf einem echten Listener + echter ChunkStore in einem
    /// Temp-Verzeichnis (Muster raftbase-Tests); gibt Base-URL zurueck.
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

    /// G1 am Daten-Router: ohne/falsches Secret 401 — und der Store wird nie
    /// angefasst (Muell-Body mit gueltigem Format wäre mit korrektem Secret
    /// ein 400 wegen Hash-Abweichung; 401 beweist die Reihenfolge).
    #[tokio::test]
    async fn data_routes_require_secret() {
        let (_dir, store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        // POST mit Muell-Body: ohne Header und mit falschem Secret -> 401
        // (nicht 400 — der Handler/Store wurde nie erreicht).
        for secret in [None, Some(WRONG_SECRET)] {
            let mut req = client.post(format!("{base}/v1/data/chunk/{}", "ab".repeat(32)));
            if let Some(s) = secret {
                req = req.header(AUTH_HEADER, s);
            }
            let res = req.body("muell").send().await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }
        // Kontaktbeweis: kein Chunk wurde abgelegt.
        assert!(store.inventory().unwrap().is_empty());

        // GET/DELETE/Inventory ohne Header -> 401.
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

        // T2-M3 (Ledger): UNGUELTIGES Hash-Segment + OHNE Secret -> 401 —
        // der G1-Vergleich laeuft VOR der Hash-Dekodierung (Status-Reihenfolge
        // beweist: mit korrektem Secret waere dasselbe Segment ein 400).
        let res = client
            .post(format!("{base}/v1/data/chunk/nicht-ein-hash"))
            .body("muell")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // Korrektes Secret kommt durch bis zum Handler: Muell-Body unter
        // gueltigem Hash -> 400 (Hash-Abweichung aus dem Store).
        let res = client
            .post(format!("{base}/v1/data/chunk/{}", "ab".repeat(32)))
            .header(AUTH_HEADER, TEST_SECRET)
            .body("muell")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(
            store.inventory().unwrap().is_empty(),
            "Muell legte nichts ab"
        );
    }

    /// POST -> GET Identitaet, inklusive eines 17-MiB-Koerpers (Fragment-
    /// Limit 16 MiB, Router-Limit 32 MiB); dazu Hash-/Size-Ablehnung.
    #[tokio::test]
    async fn put_chunk_http_roundtrip() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        // Kleiner Roundtrip.
        let content = b"nodaric chunk inhalt".to_vec();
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

        // 17 MiB: ueber dem 2-MiB-Default, unter dem 32-MiB-Limit.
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

        // Hash-Abweichung: 400, es wird nichts abgelegt.
        let res = client
            .post(format!("{base}/v1/data/chunk/{}", hex(&big_hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(b"falscher Inhalt".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        // Size-Ablehnung VOR dem Store: deklarierte Laenge falsch -> 400.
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

        // Muelliges Hash-Segment -> 400.
        let res = client
            .post(format!("{base}/v1/data/chunk/nicht-ein-hash"))
            .header(AUTH_HEADER, TEST_SECRET)
            .body(b"x".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// Task 15: `POST /v1/data/chunk/{hash}/complete` — Ziel-Bestaetigung
    /// (Read-Back): G1 zuerst (401 vor jedem Store-Kontakt), dann 200 +
    /// size wenn der Chunk da ist, 404 wenn nicht; Muell-Hash -> 400.
    #[tokio::test]
    async fn chunk_complete_route() {
        let (_dir, store, base) = serve("complete").await;
        let client = reqwest::Client::new();
        let url = format!("{base}/v1/data/chunk/{}/complete", "ab".repeat(32));

        // G1: ohne/falsches Secret -> 401 (der Store wird nie angefasst).
        for secret in [None, Some(WRONG_SECRET)] {
            let mut req = client.post(&url);
            if let Some(s) = secret {
                req = req.header(AUTH_HEADER, s);
            }
            let res = req.send().await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }

        // Chunk fehlt -> 404.
        let hash = hash_of(b"nodaric chunk inhalt");
        let res = client
            .post(format!("{base}/v1/data/chunk/{}/complete", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        // Chunk da -> 200 + size-Echo.
        let content = b"nodaric chunk inhalt".to_vec();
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
            "complete legt nichts ab"
        );

        // Muelliges Hash-Segment + korrektes Secret -> 400.
        let res = client
            .post(format!("{base}/v1/data/chunk/nicht-ein-hash/complete"))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    /// DELETE ist idempotent: erst true, dann false — beide male 200, nie 404.
    #[tokio::test]
    async fn delete_chunk_idempotent() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        let content = b"weg damit".to_vec();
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

        // Zweites Delete: immer noch 200, existed=false.
        let res = client
            .delete(format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], false);

        // Danach 404 beim GET.
        let res = authed(&client, format!("{base}/v1/data/chunk/{}", hex(&hash)))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    /// Inventory: leer -> [], dann sortierte Hex-Liste; Delete wirkt sich aus.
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

        // Absichtlich unsortiert ablegen.
        let mut hashes = Vec::new();
        for content in [b"zulu".to_vec(), b"alpha".to_vec(), b"miete".to_vec()] {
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

    /// Task 7: `inventory/stats` — leeres Inventory -> []; nachputs liefern
    /// `[{hash, size, mtime_ms}]` aufsteigend nach Hash; die Hashes
    /// deckungsgleich mit der reinen Hash-Route.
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

        // Absichtlich unsortiert ablegen.
        let mut expected = Vec::new();
        for content in [b"zulu".to_vec(), b"alpha".to_vec(), b"miete".to_vec()] {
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
        // Aufsteigend nach Hash + Deckungsgleichheit mit der Hash-Route.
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
                .expect("eintrag zum hash");
            assert_eq!(
                e["size"].as_u64().expect("size"),
                *want_size,
                "groesse je hash"
            );
            assert!(
                e["mtime_ms"].as_u64().expect("mtime_ms") > 1_700_000_000_000,
                "mtime_ms = Millisekunden seit der Epoch"
            );
        }
    }

    /// Task 7: DELETE mit `?max_age_ms=` — die Grace am Ort der Loeschung.
    /// Ein frischer Chunk bleibt stehen (`deleted: false`), Grace 0 loescht
    /// bedingungslos; ohne Parameter gilt der unveraenderte T2-Vertrag.
    #[tokio::test]
    async fn delete_chunk_max_age_grace() {
        let (_dir, _store, base) = serve("chunks").await;
        let client = reqwest::Client::new();

        let content = b"grace-am-ort".to_vec();
        let hash = hex(&hash_of(&content));

        // Chunk ablegen (er ist damit brandneu — genau der Grace-Fall).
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

        // Riesige Grace: Chunk ist zu frisch -> bleibt stehen.
        let res = client
            .delete(format!("{base}/v1/data/chunk/{hash}?max_age_ms=3600000"))
            .header(AUTH_HEADER, TEST_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], true);
        assert_eq!(body["deleted"], false, "frischer Chunk: Grace-Schutz");
        let res = authed(&client, format!("{base}/v1/data/chunk/{hash}"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "Chunk ist noch da");

        // Grace 0: bedingungslos weg.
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

        // Ohne Parameter: unveraendelter Vertrag — fehlender Chunk ->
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
