//! Plan 3, Task 2: die internen Chunk-Routen am ECHTEN Node-Router.
//!
//! Abgedeckt: G1 am Mount (401 vor jedem Store-Kontakt — Kontakt-Nachweis
//! ueber die Reihenfolge 401-vs-400 plus leeres Chunk-Verzeichnis, Muster
//! `meta_mount_requires_secret`) und der kleine End-to-End-Durchstoss
//! POST/GET/DELETE/Inventory durch den echten `rpc_app`. Fixwave A2:
//! dieselbe G1-Pinung fuer die Objekt-Register-Familie
//! (`/v1/object/register`, `/v1/object/session-part`).

mod support;

use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::start;
use support::{members_of, plan_node, raft_node_config, SECRET};

/// Ein falsch herum probiertes Secret (gleicher Aufbau, anderer Wert).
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
    // Nur ein Knoten bootet (wie meta_mount_requires_secret): die Routen sind
    // trotzdem gemountet; der Chunk-Store liegt unter <data_dir>/chunks.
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

    // G1-Reihenfolge: ein Muell-Body unter gueltigem Hash-Segment wäre MIT
    // korrektem Secret ein 400 (Hash-Abweichung); ohne Header / mit falschem
    // Secret muss es 401 sein — der Handler (und damit der Store) wurde nie
    // erreicht.
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.post(format!("{base}/v1/data/chunk/{junk_hash}"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req.body("muell").send().await.unwrap();
        assert_eq!(res.status(), 401, "ohne/falsches Secret: 401");
    }
    // Kontakt-Nachweis: kein Chunk abgelegt, das Verzeichnis bleibt leer.
    assert!(
        std::fs::read_dir(&chunks_dir).unwrap().next().is_none(),
        "401 hat den Store nie erreicht"
    );

    // Inventory und Chunk-GET ebenfalls hinter G1.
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

    // Korrektes Secret kommt durch bis zum Handler: Muell-Body -> 400.
    let res = client
        .post(format!("{base}/v1/data/chunk/{junk_hash}"))
        .header("x-nodar-raft", SECRET)
        .body("muell")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "korrektes Secret erreicht den Handler");
    assert!(std::fs::read_dir(&chunks_dir).unwrap().next().is_none());

    // End-to-End-Durchstoss durch den echten Router: put -> inventory ->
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

    // Body-Limit durch den GEMERGTEN Node-Router: ein 3-MiB-Koerper liegt
    // ueber axum's 2-MiB-Default; der Daten-Router hebt das Limit auf 32 MiB
    // (Muster raft_router fuer Snapshots). Wuerde die Schicht beim Merge
    // verloren, kaeme hier ein 413.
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
    assert_eq!(res.status(), 200, "3-MiB-Koerper unter dem 32-MiB-Limit");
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

    // DELETE idempotent: beide male 200, danach 404 beim GET des Chunks.
    for existed in [true, false] {
        let res = client
            .delete(format!("{base}/v1/data/chunk/{hex}"))
            .header("x-nodar-raft", SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "idempotent: immer 200");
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

/// Fixwave A2: die Objekt-Register-Familie liegt hinter demselben G1 wie die
/// Daten-Routen — Pin gegen kuenftige Regressionen (die Prologues sind
/// korrekt, http.rs `object_g1_denied`): GET/POST/DELETE
/// `/v1/object/register` und POST `/v1/object/session-part`. Ohne/falsches
/// Secret -> 401 und der Handler wird nie erreicht; das korrekte Secret
/// erreicht ihn (Muell-Body -> 400 — Reihenfolge-Beweis, Muster oben).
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
    // Einzelknoten-Boot wie `data_routes_require_secret`: die Routen sind
    // trotzdem gemountet (rpc_app mountet object_router bei [raft]).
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

    // POST /v1/object/register: Muell-Body. Ohne/falsches Secret -> 401;
    // MIT korrektem Secret waere derselbe Body ein 400 (Hex-Dekodierung
    // scheitert) — 401 beweist: der G1-Prolog laeuft VOR dem Handler.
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
        assert_eq!(res.status(), 401, "POST register ohne/falsches Secret");
    }

    // GET + DELETE /v1/object/register (ohne key_hex): ebenfalls hinter G1.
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

    // POST /v1/object/session-part: Muell-Body ohne/falsches Secret -> 401.
    for secret in [None, Some(WRONG_SECRET)] {
        let mut req = client.post(format!("{base}/v1/object/session-part"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req.body("muell").send().await.unwrap();
        assert_eq!(res.status(), 401, "session-part ohne/falsches Secret");
    }

    // Reihenfolge-Beweis (Kontakt): mit korrektem Secret erreicht der
    // Handler — dieselben Muell-Requests werden dann 400 (nie 401).
    let res = client
        .post(format!("{base}/v1/object/register"))
        .header("x-nodar-raft", SECRET)
        .body(r#"{"key_hex":"muell","value_hex":"muell"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "POST register mit korrektem Secret");
    let res = client
        .get(format!("{base}/v1/object/register"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "GET register ohne key_hex");
    let res = client
        .delete(format!("{base}/v1/object/register"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "DELETE register ohne key_hex");
    let res = client
        .post(format!("{base}/v1/object/session-part"))
        .header("x-nodar-raft", SECRET)
        .body("muell")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "session-part mit korrektem Secret");

    a.shutdown().await;
}
