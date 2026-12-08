//! Plan 3, Task 9: the bucket surface on the REAL node router (`rpc_app`),
//! pattern like meta_e2e/data_plane. Covered: G1 at mount (401 before the
//! handler), leadership (follower -> 503), CRUD push-through with the stable
//! Codes (201, 409 already_exists, 400 invalid_factor, 404 not_found, 204)
//! and the status shape `buckets: [{name, factor, owner, created_at}]`.

mod support;

use std::time::Duration;

use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

/// Three [raft] nodes with committed config members (pattern meta_e2e
/// `boot_3`): all have data_weight 5000 -> factor upper bound 3.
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
    panic!("no config leader known");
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

    // G1 at mount: without/wrong secret 401 — before the handler, like the
    // other /v1/config seams.
    for secret in [
        None,
        Some("0808080808080808080808080808080808080808080808080808080808080808"),
    ] {
        let mut req = client.post(url(leader, "/v1/config/buckets"));
        if let Some(s) = secret {
            req = req.header("x-nodar-raft", s);
        }
        let res = req.json(&json!({"name": "media"})).send().await.unwrap();
        assert_eq!(res.status(), 401, "without/wrong secret: 401");
    }

    // Leadership: a follower knows the route, but is not the leader -> 503.
    let follower = &handles[(l + 1) % 3];
    let res = client
        .post(url(follower, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": "media"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 503, "Follower -> 503");

    // Create -> 201 with the full shape.
    let res = client
        .post(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": "media", "factor": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 201);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["name"], json!("media"));
    assert_eq!(body["factor"], json!(3));
    assert_eq!(
        body["owner"],
        json!("admin"),
        "owner default of the admin surface"
    );
    assert!(body["created_at"].as_u64().unwrap() > 0);

    // Duplikat -> 409 + stabiler Code.
    let res = client
        .post(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": "media"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("already_exists"));
    assert!(body["error"].as_str().is_some(), "reason stays for humans");

    // Factor validation by the SM (committed member register):
    // < 3 and > data-weight members (3) -> 400 invalid_factor.
    for factor in [2u16, 4] {
        let res = client
            .post(url(leader, "/v1/config/buckets"))
            .header("x-nodar-raft", SECRET)
            .json(&json!({"name": format!("b{factor}"), "factor": factor}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400, "factor {factor} must reject");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["code"], json!("invalid_factor"));
    }

    // Empty name at the HTTP edge -> 400 (input hygiene; the SM stays
    // parity with the old AddBucket).
    let res = client
        .post(url(leader, "/v1/config/buckets"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": ""}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);

    // List -> 200 with factor+owner+created_at.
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
    assert_eq!(buckets[0]["name"], json!("media"));
    assert_eq!(buckets[0]["factor"], json!(3));
    assert_eq!(buckets[0]["owner"], json!("admin"));
    assert!(buckets[0]["created_at"].as_u64().unwrap() > 0);

    // Status shape (watcher view, <= 2 s): the Plan-1 placeholder field is
    // gone — now the real list.
    wait_until(Duration::from_secs(10), || async {
        let s = status(leader).await;
        s["buckets"]
            .as_array()
            .is_some_and(|b| b.iter().any(|x| x["name"] == json!("media")))
    })
    .await;
    let s = status(leader).await;
    let media = s["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["name"] == json!("media"))
        .unwrap();
    assert_eq!(media["factor"], json!(3));
    assert_eq!(media["owner"], json!("admin"));

    // Deleting a missing bucket -> 404 + code.
    let res = client
        .delete(url(leader, "/v1/config/buckets/missing"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // delete existing bucket -> 204; again -> 404.
    let res = client
        .delete(url(leader, "/v1/config/buckets/media"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    let res = client
        .delete(url(leader, "/v1/config/buckets/media"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);

    // After deletion the list is empty again (leader view, authoritative).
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
