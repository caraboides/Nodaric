//! Plan 4, Task 4: UI bucket routes e2e on the REAL [raft] node (pattern
//! ui_auth_e2e `boot_3` + s3_bucket_e2e `seed_init_shard`/`put_register`).
//! Covered: lifecycle (create -> list -> patch factor/owner -> delete empty,
//! incl. 409 `already_exists` and 404 `not_found`), the empty rule (409
//! `bucket_not_empty`), the dry_run counting (3 keys -> 3, changes NOTHING,
//! strict `?dry_run=true`), the forward-once pattern (follower -> leader;
//! leader-change window -> 503 `forward_failed`) and the CSRF header for
//! all write routes.
//!
//! The lifecycle test boots FOUR nodes (boot_4): the factor validation
//! pins `factor <= number of data members` (spec) — in a 3-node cluster
//! the factor would be fixed at 3 and a real factor change (3 -> 4) not
//! testable. `invalid_factor` (5 > 4) is also pinned there.

mod support;

use std::time::Duration;

use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

// ---------------------------------------------------------------------------
// Cluster-Helfer
// ---------------------------------------------------------------------------

/// Three [raft] nodes with committed config members + init shard
/// (Muster admin_token_e2e `boot_3` / s3_bucket_e2e `boot_3`).
async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "u1"),
        plan_node(dir.path(), "u2"),
        plan_node(dir.path(), "u3"),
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
    seed_init_shard(&handles).await;
    (dir, handles)
}

/// Four [raft] nodes (boot_3 + one more): the factor change 3 -> 4 in the
/// Lifecycle needs at least 4 data members (spec: factor <= count).
async fn boot_4() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "u1"),
        plan_node(dir.path(), "u2"),
        plan_node(dir.path(), "u3"),
        plan_node(dir.path(), "u4"),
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
    let d = start(raft_node_config(
        &nodes[3],
        dir.path(),
        &cluster,
        &members,
        vec![a.rpc_addr],
    ))
    .await
    .unwrap();
    let handles = vec![a, b, c, d];
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if config_version(h).await < 4 {
                return false;
            }
        }
        true
    })
    .await;
    seed_init_shard(&handles).await;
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

/// Seed the init shard over the full range by hand (pattern s3_bucket_e2e
/// `seed_init_shard`): after that every key routes there, without waiting for the
/// planner tick. Replica set = the first three nodes.
async fn seed_init_shard(handles: &[NodeHandle]) {
    let replicas = [
        RaftNodeId::from(&handles[0].node_id),
        RaftNodeId::from(&handles[1].node_id),
        RaftNodeId::from(&handles[2].node_id),
    ];
    let shard = ShardWire {
        id: group_id_for_range(b""),
        start: vec![],
        end: vec![],
        replicas,
        epoch: 1,
    };
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            let Some(role) = h.config_role() else {
                continue;
            };
            if !role.is_leader().await {
                continue;
            }
            match role
                .execute(ConfigCmd::AddShard {
                    shard: shard.clone(),
                })
                .await
            {
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("already exists") => {
                    return true
                }
                _ => return false,
            }
        }
        false
    })
    .await;
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
}

fn rpc(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

fn ui(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.ui_addr, path)
}

/// 64-character lowercase hex like the CLI creation (G1 contract of the token route).
fn test_token(fill: u8) -> String {
    format!("{fill:02x}").repeat(32)
}

/// Create a token via the G1 route; returns the id (16 lowercase hex).
async fn create_token(leader: &NodeHandle, token: &str) -> String {
    let res = reqwest::Client::new()
        .post(rpc(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    res.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string()
}

/// Wait for the local view of the node (apply-lag-free on the leader).
async fn wait_leader_token(h: &NodeHandle, id: &str) {
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = h.config_role() else {
            return false;
        };
        role.local_admin_tokens().await.contains_key(id)
    })
    .await;
}

/// Pull the `nodaric_ui_session` value from the Set-Cookie headers.
fn session_cookie_of(res: &reqwest::Response) -> String {
    res.headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find_map(|c| {
            c.split(';')
                .map(str::trim)
                .find(|p| p.starts_with("nodaric_ui_session="))
                .map(|p| p["nodaric_ui_session=".len()..].to_string())
        })
        .expect("Set-Cookie with nodaric_ui_session")
}

/// Login on a node until the token is applied there (followers have
/// apply lag; the session store is per node — the cookie must come from
/// the served node itself. Returns the session id.
async fn login_on(h: &NodeHandle, token: &str) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let res = reqwest::Client::new()
            .post(ui(h, "/v1/ui/login"))
            .json(&json!({"token": token}))
            .send()
            .await;
        if let Ok(r) = res {
            if r.status() == 200 {
                return session_cookie_of(&r);
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("login on {} not successful within 20 s", h.ui_addr);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Authenticated UI request: session cookie + (for writes) CSRF header.
fn ui_req(
    client: &reqwest::Client,
    h: &NodeHandle,
    method: reqwest::Method,
    path: &str,
    cookie: &str,
) -> reqwest::RequestBuilder {
    let write = !matches!(method, reqwest::Method::GET | reqwest::Method::HEAD);
    let mut b = client
        .request(method, ui(h, path))
        .header("cookie", format!("nodaric_ui_session={cookie}"));
    if write {
        b = b.header("x-nodar-ui", "1");
    }
    b
}

/// Write an object register row via the public meta API
/// (Muster s3_bucket_e2e `put_register`).
async fn put_register(h: &NodeHandle, bucket: &str, path: &str) {
    wait_until(Duration::from_secs(20), || async {
        let res = reqwest::Client::new()
            .post(format!("http://{}/v1/meta/put", h.rpc_addr))
            .json(&json!({"bucket": bucket, "path": path}))
            .send()
            .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;
}

async fn delete_register(h: &NodeHandle, bucket: &str, path: &str) {
    wait_until(Duration::from_secs(20), || async {
        let res = reqwest::Client::new()
            .delete(format!("http://{}/v1/meta/delete", h.rpc_addr))
            .query(&[("bucket", bucket), ("path", path)])
            .send()
            .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;
}

/// Waits until the init shard on the local view of `h` has exactly
/// `expected` register rows for the bucket (apply lag of the replicated meta SM —
/// the empty check reads locally, like the S3 DeleteBucket path).
async fn wait_register_count(h: &NodeHandle, bucket: &str, expected: usize) {
    wait_until(Duration::from_secs(20), || async {
        let Some(meta) = h.meta_arc() else {
            return false;
        };
        let prefix = nodaric_meta::object_key(bucket, "");
        let Some(handle) = meta.pinned_handle(group_id_for_range(b"")).await else {
            return false;
        };
        match handle.sm.list(&prefix, None, 100) {
            Ok(rows) => rows.len() == expected,
            Err(_) => false,
        }
    })
    .await;
}

/// Waits until the bucket is `present` on the local view of `h`.
async fn wait_bucket_visible(h: &NodeHandle, name: &str, present: bool) {
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = h.config_role() else {
            return false;
        };
        role.local_shard_map().await.buckets.contains_key(name) == present
    })
    .await;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: create -> list -> patch factor -> patch owner -> delete empty.
/// On a 4-node cluster, so the factor 3 -> 4 can CHANGE (spec:
/// factor <= number of data members). All UI actions run on
/// handles[0] (init shard replica) — whether directly or via forward, is left to the
/// Leader-Wurf ueberlassen.
#[tokio::test]
async fn bucket_lifecycle() {
    let (dir, handles) = boot_4().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;

    // Create -> 201 {name, factor, owner:"admin"} (UI-Admin-Kontext).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "life", "factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["name"], json!("life"));
    assert_eq!(body["factor"], json!(3));
    assert_eq!(body["owner"], json!("admin"));

    // Duplikat -> 409 already_exists.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "life"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("already_exists"));

    // List -> 200 array with name/factor/owner/created_at_ms.
    wait_bucket_visible(node, "life", true).await;
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let list: Value = res.json().await.unwrap();
    let arr = list.as_array().expect("list is an array");
    let entry = arr
        .iter()
        .find(|b| b["name"] == json!("life"))
        .expect("bucket in the list");
    assert_eq!(entry["factor"], json!(3));
    assert_eq!(entry["owner"], json!("admin"));
    assert!(
        entry["created_at_ms"].as_u64().unwrap() > 0,
        "created_at_ms must be set"
    );

    // Patch factor 3 -> 4 -> 204, list reads the new factor.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/life",
        &cookie,
    )
    .json(&json!({"factor": 4}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_shard_map()
            .await
            .buckets
            .get("life")
            .is_some_and(|b| b.factor == 4)
    })
    .await;
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == json!("life"))
        .unwrap();
    assert_eq!(entry["factor"], json!(4));

    // Patch factor 5 -> 400 invalid_factor (5 > 4 data members).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/life",
        &cookie,
    )
    .json(&json!({"factor": 5}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid_factor"));

    // Patch owner -> 204, list reads the new owner.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/life",
        &cookie,
    )
    .json(&json!({"owner": "pfad"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_shard_map()
            .await
            .buckets
            .get("life")
            .is_some_and(|b| b.owner == "pfad")
    })
    .await;
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == json!("life"))
        .unwrap();
    assert_eq!(entry["owner"], json!("pfad"));

    // Patch unbekanntes Bucket -> 404 not_found; leerer Body -> 400 invalid.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/ghost",
        &cookie,
    )
    .json(&json!({"factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/life",
        &cookie,
    )
    .json(&json!({}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid"));

    // Delete (empty) -> 204; afterwards not in the list anymore; unknown -> 404.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/life",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_bucket_visible(node, "life", false).await;

    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ghost",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: one register row -> DELETE -> 409 `bucket_not_empty`,
/// bucket stays; row gone -> DELETE -> 204 (empty rule, ledger H-a —
/// same mechanics as the S3 DeleteBucket path).
#[tokio::test]
async fn delete_non_empty_bucket_409() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(leader, &token).await;

    // Create bucket + one register row directly via the meta API.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "full-load"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    put_register(&handles[0], "full-load", "file.txt").await;
    wait_register_count(leader, "full-load", 1).await;

    // DELETE -> 409 bucket_not_empty; bucket is still there.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/full-load",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("bucket_not_empty"));

    let res = ui_req(
        &client,
        leader,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .any(|b| b["name"] == json!("full-load")),
        "bucket must still exist after 409"
    );

    // delete row -> DELETE -> 204.
    delete_register(&handles[0], "full-load", "file.txt").await;
    wait_register_count(leader, "full-load", 0).await;
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/full-load",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_bucket_visible(leader, "full-load", false).await;

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: 3 keys -> dry_run count 3; dry_run changes NOTHING (bucket
/// stays, counting reproducible, real DELETE stays 409); `?dry_run=`
/// is strict ("false" and without parameter = real delete path); dry_run on
/// unbekanntes Bucket -> 404.
#[tokio::test]
async fn dry_run_count_matches() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(leader, &token).await;

    let res = ui_req(
        &client,
        leader,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "counting"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    for key in ["a.txt", "b.txt", "c.txt"] {
        put_register(&handles[0], "counting", key).await;
    }
    wait_register_count(leader, "counting", 3).await;

    // dry_run -> 200 {count: 3}.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/counting?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["count"], json!(3));

    // dry_run changed NOTHING: bucket stays + counting comes again.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .any(|b| b["name"] == json!("counting")),
        "dry_run must not remove the bucket"
    );
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/counting?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["count"], json!(3));

    // Real DELETE (dry_run=false is NOT dry_run) -> 409 bucket_not_empty.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/counting?dry_run=false",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("bucket_not_empty"));

    // dry_run on unknown bucket -> 404 not_found.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ghost?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: action on a follower node -> works via the
/// one-time forward to the G1-admin route of the leader ("UI gateway on
/// every node"). Then the leader-change window: leader + one more
/// follower are dead, the remaining node has no majority — its forward
/// into the void is a retryable 503 `forward_failed`.
#[tokio::test]
async fn follower_forwards_bucket_write() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let follower_idx = (l + 1) % 3;
    let other_idx = (l + 2) % 3;
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    // Login on the FOLLOWER (own session store; wait for token propagation).
    let cookie = login_on(&handles[follower_idx], &token).await;

    // Create via the follower -> 201 (forwarded); owner = "admin".
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "via-follower", "factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["owner"], json!("admin"));
    wait_bucket_visible(leader, "via-follower", true).await;

    // Patch owner via the follower -> 204 (forwarded).
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::PATCH,
        "/v1/ui/buckets/via-follower",
        &cookie,
    )
    .json(&json!({"owner": "pfad-follower"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_shard_map()
            .await
            .buckets
            .get("via-follower")
            .is_some_and(|b| b.owner == "pfad-follower")
    })
    .await;

    // Delete via the follower -> 204 (empty check local, forward).
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::DELETE,
        "/v1/ui/buckets/via-follower",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_bucket_visible(leader, "via-follower", false).await;

    // Leader-change window: leader + other follower stop — the
    // remaining node (1/3) cannot elect a new leader; its
    // role.execute redirects to the dead/unknown leader -> forward
    // ins Leere -> 503 forward_failed (wiederholbar).
    let mut slots: Vec<Option<NodeHandle>> = handles.into_iter().map(Some).collect();
    let survivor = slots[follower_idx].take().expect("surviving node");
    let dead_leader = slots[l].take().expect("leader to stop");
    let dead_other = slots[other_idx].take().expect("second node to stop");
    dead_leader.shutdown().await;
    dead_other.shutdown().await;

    let res = ui_req(
        &client,
        &survivor,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "after-death", "factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(
        res.status(),
        503,
        "Leader-Wechsel-Fenster: 503 forward_failed"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("forward_failed"));
    // Nothing commits (no majority) — the bucket does not appear.
    wait_bucket_visible(&survivor, "after-death", false).await;

    survivor.shutdown().await;
    drop(dir);
}

/// Brief Step 1: all UI write routes require the header
/// `x-nodar-ui: 1` (middleware — the handler is never reached); GET is
/// exempt; without session auth applies BEFORE CSRF (401).
#[tokio::test]
async fn ui_header_for_all_write_routes() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(leader, &token).await;

    // POST without UI header -> 400 csrf_guard; the bucket does not exist
    // (handler never reached).
    let res = client
        .post(ui(leader, "/v1/ui/buckets"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .json(&json!({"name": "csrf"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    let res = client
        .patch(ui(leader, "/v1/ui/buckets/csrf"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .json(&json!({"owner": "x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    let res = client
        .delete(ui(leader, "/v1/ui/buckets/csrf"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    // GET without UI header -> 200 (exempt from the CSRF rule).
    let res = client
        .get(ui(leader, "/v1/ui/buckets"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    // Without session: auth BEFORE CSRF -> 401 (even with header).
    let res = client
        .post(ui(leader, "/v1/ui/buckets"))
        .header("x-nodar-ui", "1")
        .json(&json!({"name": "csrf"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    // With header + session the write path works.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "csrf"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
