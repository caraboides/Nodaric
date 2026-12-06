//! Plan 3, Task 9: die Bucket-Flaeche am ECHTEN Node-Router (`rpc_app`),
//! Muster wie meta_e2e/data_plane. Abgedeckt: G1 am Mount (401 vor dem
//! Handler), Leaderschaft (Follower -> 503), CRUD-Durchstoss mit den stabilen
//! Codes (201, 409 already_exists, 400 invalid_factor, 404 not_found, 204)
//! und die Status-Form `buckets: [{name, factor, owner, created_at}]`.

mod support;

use std::time::Duration;

use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

/// Drei [raft]-Nodes mit committeten Config-Mitgliedern (Muster meta_e2e
/// `boot_3`): alle haben data_weight 5000 -> Factor-Obergrenze 3.
async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "b1"),
        plan_node(dir.path(), "b2"),
        plan_node(dir.path(), "b3"),
    ];
    let members = members_of(&nodes);
    let a = start(raft_node_config(
        &nodes[0],
        dir.path(),
        &cluster,
        &members,
        vec![],
    ))
    .await
    .unwrap();
    let b = start(raft_node_config(
        &nodes[1],
        dir.path(),
        &cluster,
        &members,
        vec![a.rpc_addr],
    ))
    .await
    .unwrap();
    let c = start(raft_node_config(
        &nodes[2],
        dir.path(),
        &cluster,
        &members,
        vec![a.rpc_addr],
    ))
    .await
    .unwrap();
    let handles = vec![a, b, c];
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;
    (dir, handles)
}

async fn config_leader_idx(handles: &[NodeHandle]) -> usize {
    for (i, h) in handles.iter().enumerate() {
        let s = status(h).await;
        let me = h.node_id.to_string();
        if s["config_leader"] == json!(me) {
            return i;
        }
    }
    panic!("kein config-leader bekannt");
}

fn url(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

#[tokio::test]
async fn bucket_surface_through_real_router() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();

    // G1 am Mount: ohne/falsches Secret 401 — vor dem Handler, wie bei den
    // anderen /v1/config-Seams.
    for secret in [
        None,
        Some("0808080808080808080808080808080808080808080808080808080808080808"),
    ] {
        let mut req = client.post(url(leader, "/v1/config/buckets"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req.json(&json!({"name": "medien"})).send().await.unwrap();
        assert_eq!(res.status(), 401, "ohne/falsches Secret: 401");
    }

    // Leaderschaft: ein Follower kennt die Route, ist aber kein Leader -> 503.
    let follower = &handles[(l + 1) % 3];
    let res = client
        .post(url(follower, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": "medien"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 503, "Follower -> 503");

    // Anlegen -> 201 mit der vollen Form.
    let res = client
        .post(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": "medien", "factor": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 201);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["name"], json!("medien"));
    assert_eq!(body["factor"], json!(3));
    assert_eq!(
        body["owner"],
        json!("admin"),
        "Owner-Default der Admin-Flaeche"
    );
    assert!(body["created_at"].as_u64().unwrap() > 0);

    // Duplikat -> 409 + stabiler Code.
    let res = client
        .post(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": "medien"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("already_exists"));
    assert!(
        body["error"].as_str().is_some(),
        "Reason bleibt fuer Menschen"
    );

    // Faktor-Validierung durch die SM (committetes Mitgliederregister):
    // < 3 und > Daten-Gewichts-Mitglieder (3) -> 400 invalid_factor.
    for factor in [2u16, 4] {
        let res = client
            .post(url(leader, "/v1/config/buckets"))
            .header("x-nodar-raft", SECRET)
            .json(&json!({"name": format!("b{factor}"), "factor": factor}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400, "Faktor {factor} muss ablehnen");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["code"], json!("invalid_factor"));
    }

    // Leerer Name an der HTTP-Kante -> 400 (Input-Hygiene; die SM bleibt
    // parity zum alten AddBucket).
    let res = client
        .post(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": ""}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);

    // Liste -> 200 mit faktor+owner+created_at.
    let res = client
        .get(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    let buckets = body["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0]["name"], json!("medien"));
    assert_eq!(buckets[0]["factor"], json!(3));
    assert_eq!(buckets[0]["owner"], json!("admin"));
    assert!(buckets[0]["created_at"].as_u64().unwrap() > 0);

    // Status-Form (Watcher-Sicht, <= 2 s): das Plan-1-Placeholder-Feld ist
    // weg — jetzt die echte Liste.
    wait_until(Duration::from_secs(10), || async {
        let s = status(leader).await;
        s["buckets"]
            .as_array()
            .is_some_and(|b| b.iter().any(|x| x["name"] == json!("medien")))
    })
    .await;
    let s = status(leader).await;
    let medien = s["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["name"] == json!("medien"))
        .unwrap();
    assert_eq!(medien["factor"], json!(3));
    assert_eq!(medien["owner"], json!("admin"));

    // Loeschen eines fehlenden Buckets -> 404 + Code.
    let res = client
        .delete(url(leader, "/v1/config/buckets/fehlt"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // Vorhandenes Bucket loeschen -> 204; erneut -> 404.
    let res = client
        .delete(url(leader, "/v1/config/buckets/medien"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    let res = client
        .delete(url(leader, "/v1/config/buckets/medien"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);

    // Nach Loeschung ist die Liste wieder leer (Leader-Sicht, authoritative).
    let res = client
        .get(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["buckets"].as_array().unwrap().len(), 0);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
