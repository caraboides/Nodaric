//! Plan 3, Task 2: the internal chunk routes on the REAL node router.
//!
//! Covered: G1 at mount (401 before any store contact — contact proof
//! via the order 401-vs-400 plus empty chunk directory, pattern
//! `meta_mount_requires_secret`) and the small end-to-end push-through
//! POST/GET/DELETE/inventory through the real `rpc_app`. Fixwave A2:
//! same G1 pinning for the object register family
//! (`/v1/object/register`, `/v1/object/session-part`).

mod support;

use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::start;
use support::{members_of, plan_node, raft_node_config, SECRET};

/// A deliberately wrong secret (same shape, different value).
const WRONG_SECRET: &str = "0808080808080808080808080808080808080808080808080808080808080808";

#[tokio::test]
async fn data_routes_require_secret() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "n1"),
        plan_node(dir.path(), "n2"),
        plan_node(dir.path(), "n3"),
    ];
    let members = members_of(&nodes);
    // Only one node boots (like meta_mount_requires_secret): the routes are
    // still mounted; the chunk store lives under <data_dir>/chunks.
    let a = start(raft_node_config(
        &nodes[0],
        dir.path(),
        &cluster,
        &members,
        vec![],
    ))
    .await
    .unwrap();
    let base = format!("http://{}", a.rpc_addr);
    let chunks_dir = dir.path().join("n1").join("chunks");
    let client = reqwest::Client::new();
    let junk_hash = "ab".repeat(32);

    // G1 order: a junk body under a valid hash segment would WITH
    // correct secret be a 400 (hash mismatch); without header / with wrong
    // secret it must be 401 — the handler (and thus the store) would never
    // reached.
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.post(format!("{base}/v1/data/chunk/{junk_hash}"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req.body("muell").send().await.unwrap();
        assert_eq!(res.status(), 401, "without/wrong secret: 401");
    }
    // Contact proof: no chunk stored, the directory stays empty.
    assert!(
        std::fs::read_dir(&chunks_dir).unwrap().next().is_none(),
        "401 never reached the store"
    );

    // Inventory and chunk GET also behind G1.
    let res = client
        .get(format!("{base}/v1/data/inventory"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let res = client
        .get(format!("{base}/v1/data/chunk/{junk_hash}"))
        .header("x-nodar-raft", WRONG_SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let res = client
        .delete(format!("{base}/v1/data/chunk/{junk_hash}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);

    // Correct secret comes through to the handler: junk body -> 400.
    let res = client
        .post(format!("{base}/v1/data/chunk/{junk_hash}"))
        .header("x-nodar-raft", SECRET)
        .body("muell")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "correct secret reaches the handler");
    assert!(std::fs::read_dir(&chunks_dir).unwrap().next().is_none());

    // End-to-end push-through through the real router: put -> inventory ->
    // get -> delete (idempotent).
    let content = b"nodaric chunk e2e".to_vec();
    let hash = *blake3::hash(&content).as_bytes();
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();

    let res = client
        .post(format!("{base}/v1/data/chunk/{hex}"))
        .header("x-nodar-raft", SECRET)
        .body(content.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["size"], content.len() as u64);

    let res = client
        .get(format!("{base}/v1/data/inventory"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let inv: serde_json::Value = res.json().await.unwrap();
    assert_eq!(inv, serde_json::json!([hex]));

    let res = client
        .get(format!("{base}/v1/data/chunk/{hex}"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.headers()
            .get("x-nodar-chunk-size")
            .and_then(|v| v.to_str().ok()),
        Some(content.len().to_string().as_str())
    );
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());

    // Body limit through the MERGED node router: a 3-MiB body lies
    // above axum's 2-MiB default; the data router raises the limit to 32 MiB
    // (pattern raft_router for snapshots). If the layer lost it at merge,
    // a 413 would come here.
    let big: Vec<u8> = vec![3u8; 3 * 1024 * 1024];
    let big_hash = *blake3::hash(&big).as_bytes();
    let big_hex: String = big_hash.iter().map(|b| format!("{b:02x}")).collect();
    let res = client
        .post(format!("{base}/v1/data/chunk/{big_hex}"))
        .header("x-nodar-raft", SECRET)
        .body(big.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "3-MiB body under the 32-MiB limit");
    let res = client
        .get(format!("{base}/v1/data/chunk/{big_hex}"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let back = res.bytes().await.unwrap();
    assert_eq!(back.len(), big.len());
    assert_eq!(back, big.as_slice());

    // DELETE idempotent: both times 200, then 404 on GET of the chunk.
    for existed in [true, false] {
        let res = client
            .delete(format!("{base}/v1/data/chunk/{hex}"))
            .header("x-nodar-raft", SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "idempotent: always 200");
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(body["existed"], existed);
    }
    let res = client
        .get(format!("{base}/v1/data/chunk/{hex}"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);

    a.shutdown().await;
}

/// Fixwave A2: the object register family sits behind the same G1 as the
/// data routes — pin against future regressions (the prologues are
/// korrekt, http.rs `object_g1_denied`): GET/POST/DELETE
/// `/v1/object/register` and POST `/v1/object/session-part`. Without/wrong
/// secret -> 401 and the handler is never reached; the correct secret
/// reaches it (junk body -> 400 — order proof, pattern above).
#[tokio::test]
async fn object_register_routes_require_secret() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "n1"),
        plan_node(dir.path(), "n2"),
        plan_node(dir.path(), "n3"),
    ];
    let members = members_of(&nodes);
    // Single-node boot like `data_routes_require_secret`: the routes are
    // still mounted (rpc_app mounts object_router with [raft]).
    let a = start(raft_node_config(
        &nodes[0],
        dir.path(),
        &cluster,
        &members,
        vec![],
    ))
    .await
    .unwrap();
    let base = format!("http://{}", a.rpc_addr);
    let client = reqwest::Client::new();

    // POST /v1/object/register: junk body. Without/wrong secret -> 401;
    // WITH correct secret the same body would be a 400 (hex decoding
    // fails) — 401 proves: the G1 prologue runs BEFORE the handler.
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.post(format!("{base}/v1/object/register"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req
            .body(r#"{"key_hex":"muell","value_hex":"muell"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 401, "POST register without/wrong secret");
    }

    // GET + DELETE /v1/object/register (without key_hex): also behind G1.
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.get(format!("{base}/v1/object/register"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        assert_eq!(req.send().await.unwrap().status(), 401, "GET register");
    }
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.delete(format!("{base}/v1/object/register"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        assert_eq!(req.send().await.unwrap().status(), 401, "DELETE register");
    }

    // POST /v1/object/session-part: junk body without/wrong secret -> 401.
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.post(format!("{base}/v1/object/session-part"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req.body("muell").send().await.unwrap();
        assert_eq!(res.status(), 401, "session-part without/wrong secret");
    }

    // Order proof (contact): with correct secret the handler is reached —
    // the same junk requests then become 400 (never 401).
    let res = client
        .post(format!("{base}/v1/object/register"))
        .header("x-nodar-raft", SECRET)
        .body(r#"{"key_hex":"muell","value_hex":"muell"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "POST register with correct secret");
    let res = client
        .get(format!("{base}/v1/object/register"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "GET register without key_hex");
    let res = client
        .delete(format!("{base}/v1/object/register"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "DELETE register without key_hex");
    let res = client
        .post(format!("{base}/v1/object/session-part"))
        .header("x-nodar-raft", SECRET)
        .body("muell")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "session-part with correct secret");

    a.shutdown().await;
}
