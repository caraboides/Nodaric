//! Task 9 e2e: the meta API on a real 3-node cluster (in-process).
//!
//! Covered: put with all-applied ack and immediate point-read success on ALL
//! three nodes — the all-applied ack is additionally proven DIRECTLY, via the
//! G1 route `/raft/{group}/applied` on each of the three nodes (not only via
//! leader-guided GETs), delete (204 -> 404), idempotency of the same PUT, leader-
//! routing with exactly one forward (hop rule) and the 400 boundary for
//! NUL byte in bucket/path. These tests set the shard by hand (determin-
//! istic base); the automatic init shard via the planner is separate
//! bewiesen (Task 11, `planner_creates_init_shard_without_seed`).

mod support;

use std::time::Duration;

use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_meta::meta_group_key;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, status, wait_until};

/// Three [raft] nodes, config group with three committed members — without
/// shard seed. The planner (T11) creates the init shard itself; tests that do not
/// want to wait for it, seed by hand (cluster_with_shard).
async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "m1"),
        plan_node(dir.path(), "m2"),
        plan_node(dir.path(), "m3"),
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

    // Config group up: all three members committed (pattern from T8;
    // >= 3, because the planner can raise the version by its shard entry).
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;
    (dir, handles)
}

// ---------------------------------------------------------------------------
// Task 13 helpers: split prepare via the node-internal seam (G1), plus
// base checks on config map and meta group.
// ---------------------------------------------------------------------------

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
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

/// POST on the G1-required route (raft secret header like the /raft/* surface).
async fn g1_post(h: &NodeHandle, path: &str, body: &Value) -> (u16, Value) {
    let res = reqwest::Client::new()
        .post(url(h, path))
        .header("x-nodar-raft", support::SECRET)
        .json(body)
        .send()
        .await
        .expect("node answers");
    let code = res.status().as_u16();
    let text = res.text().await.unwrap_or_default();
    let json = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({"raw": text}));
    (code, json)
}

/// G1 GET on a /raft route (applied, list ...).
async fn g1_get(h: &NodeHandle, path: &str, query: &[(&str, String)]) -> (u16, Value) {
    let mut req = reqwest::Client::new()
        .get(url(h, path))
        .header("x-nodar-raft", support::SECRET);
    if !query.is_empty() {
        req = req.query(query);
    }
    let res = req.send().await.expect("node answers");
    let code = res.status().as_u16();
    let text = res.text().await.unwrap_or_default();
    let json = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({"raw": text}));
    (code, json)
}

/// Three [raft] nodes with one shard over the whole keyspace on all
/// three — ready for meta API. The shard is still set here by hand
/// (deterministic base for the T9/T10 tests); the automatic
/// path via the planner is proven separately in
/// `planner_creates_init_shard_without_seed`.
async fn cluster_with_shard() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let (dir, handles) = boot_3().await;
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
                // A duplicate add is rejected with "already exists" —
                // then the seed state is reached as well.
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("already exists") => {
                    return true
                }
                _ => return false,
            }
        }
        false
    })
    .await;

    //Watcher view: every node has the shard in the map (status field shards=1),
    //the meta groups start with the same tick.
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles)
}

fn url(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

/// Four [raft] nodes, config group with four committed members. Like
/// boot_3, but a fourth member — for the member replace (Task 15), where
/// a shard runs on three nodes and the fourth stands ready as replacement.
async fn boot_4() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "m1"),
        plan_node(dir.path(), "m2"),
        plan_node(dir.path(), "m3"),
        plan_node(dir.path(), "m4"),
    ];
    let members = members_of(&nodes);
    let mut handles = Vec::new();
    for n in nodes.iter() {
        let seed = handles.iter().map(|h: &NodeHandle| h.rpc_addr).collect();
        let h = start(raft_node_config(n, dir.path(), &cluster, &members, seed))
            .await
            .unwrap();
        handles.push(h);
    }
    wait_until(Duration::from_secs(40), || async {
        for h in handles.iter() {
            if config_version(h).await < 4 {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles)
}

/// Seeds a shard over the whole keyspace onto the FIRST three nodes of
/// `handles` (the fourth stays free as replacement). Like cluster_with_shard, but
/// with a given replica set.
async fn seed_shard_on(handles: &[NodeHandle], replicas: [RaftNodeId; 3]) {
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

/// Member replace (Task 15): a dead replica is swapped for a fourth node
/// — change_membership (RemoveNodes/ReplaceAllVoters tolerates the
/// dead node), then `UpdateShardReplicas`, and writes stay all-applied on
/// the NEW replica set. Proves the driver order (learner → catch-up
/// → membership → map commit) on a real cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replace_member_swaps_defective_replica() {
    let (_dir, mut handles) = boot_4().await;
    let ids: Vec<RaftNodeId> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id))
        .collect();
    // Shard on [n1,n2,n3]; n4 is replacement.
    seed_shard_on(&handles, [ids[0], ids[1], ids[2]]).await;
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);

    // Write data — all-applied on the old node set.
    let v = put_ok(&handles[0], "k", "before", "a").await;
    assert!(v["version"].is_number());

    // Node3 falls (finally): its handle disappears from the list, the
    // group has only 3/4 living nodes (majority = 3) — writable.
    let dead = handles.remove(2);
    dead.shutdown().await;
    // After the removal: handles = [n1, n2, n4]; replacement = handles[2] (n4).
    assert_eq!(handles.len(), 3);

    // The config leader must be re-elected after the kill — until then
    // no node (or still the dead one) calls itself leader. Poll instead of
    // single scan (config_leader_idx is not retry-capable, would lead to a
    // load flake under full kernel load).
    // Arc<AtomicUsize>, so the poll closure (AsyncFn) can set the found index
    // via interior mutability without mutating its capture.
    let leader = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
    let found = leader.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            let s = status(h).await;
            let me = h.node_id.to_string();
            if s["config_leader"] == json!(me) {
                found.store(i, std::sync::atomic::Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    let li = leader.load(std::sync::atomic::Ordering::SeqCst);

    // Replace n3 -> n4 via the admin route at the config leader.
    let (code, body) = g1_post(
        &handles[li],
        "/v1/config/replace-member",
        &json!({
            "group": gid.0,
            "old": ids[2].to_string(),
            "new": ids[3].to_string(),
        }),
    )
    .await;
    assert_eq!(code, 200, "replace succeeds: {body}");
    let got: Vec<String> = body["replicas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(
        got.contains(&ids[3].to_string()) && !got.contains(&ids[2].to_string()),
        "new set names n4, not n3: {got:?}"
    );

    // Let the map catch up: the replacement is now a replica.
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            let Some(role) = h.config_role() else {
                return false;
            };
            let map = role.local_shard_map().await;
            if !map.shards[&gid].replicas.contains(&ids[3]) {
                return false;
            }
        }
        true
    })
    .await;

    // PUT via the new set: all-applied up to n4.
    let pv = put_ok(&handles[li], "k", "after", "b").await;
    let version = pv["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &gkey).await >= version,
            "new replica continues: {}",
            h.rpc_addr
        );
    }
    // The replacement (n4) reports a progressing applied pointer.
    assert!(
        applied_at(&handles[2], &gkey).await >= version,
        "n4 catches up and serves"
    );

    // GET reads the post-put correctly.
    let g = get_raw(&handles[li], "k", "after").await;
    assert_eq!(g.status(), 200, "replace-read");
    let gv: Value = g.json().await.unwrap();
    assert_eq!(gv["etag"], json!("b"));

    // DELETE all-applied via the new set.
    let d = delete_raw(&handles[li], "k", "after", false).await;
    assert_eq!(d.status(), 204, "delete after replace");

    // Status shards intact (still one shard).
    assert_eq!(status(&handles[li]).await["shards"], json!(1));

    for h in handles {
        h.shutdown().await;
    }
}

async fn put_raw(h: &NodeHandle, body: &Value, hop: bool) -> reqwest::Response {
    let mut req = reqwest::Client::new()
        .post(url(h, "/v1/meta/put"))
        .json(body);
    if hop {
        req = req.header("x-nodar-meta-hop", "1");
    }
    req.send().await.expect("node answers")
}

async fn get_raw(h: &NodeHandle, bucket: &str, path: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(url(h, "/v1/meta/get"))
        .query(&[("bucket", bucket), ("path", path)])
        .send()
        .await
        .expect("node answers")
}

async fn delete_raw(h: &NodeHandle, bucket: &str, path: &str, hop: bool) -> reqwest::Response {
    let mut req = reqwest::Client::new()
        .delete(url(h, "/v1/meta/delete"))
        .query(&[("bucket", bucket), ("path", path)]);
    if hop {
        req = req.header("x-nodar-meta-hop", "1");
    }
    req.send().await.expect("node answers")
}

/// Direct look at the local applied pointer of the meta group on a node
/// (G1 route `/raft/{group}/applied`). Evidence for the all-applied ack:
/// if `wait_all_applied` polled e.g. only the leader, a follow pointer
/// would stay under the confirmed write index — the asserts here would then not
/// be guaranteed anymore, while the 200/204 ack itself would still look great.
async fn applied_at(h: &NodeHandle, group_key: &str) -> u64 {
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{}/applied", h.rpc_addr, group_key))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("applied-route answers");
    assert_eq!(res.status(), 200, "G1 with correct secret let through");
    let body: Value = res.json().await.unwrap();
    body["applied_index"]
        .as_u64()
        .expect("applied_index in the report")
}

/// PUT until 200 — the meta group only runs after a few watcher ticks
/// (bootstrap + election); the identical retry is idempotent (Review-Focus #1).
async fn put_ok(h: &NodeHandle, bucket: &str, path: &str, etag: &str) -> Value {
    let body = json!({
        "bucket": bucket,
        "path": path,
        "etag": etag,
        "size": 42,
        "meta_json": { "x-test": "value" }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let res = put_raw(h, &body, false).await;
        let status = res.status();
        if status == 200 {
            return res.json().await.unwrap();
        }
        if tokio::time::Instant::now() >= deadline {
            let text = res.text().await.unwrap_or_default();
            panic!("put {bucket}/{path}: no 200, last status {status} — {text}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Core promise: 200 on PUT means applied on ALL replicas — immediate
/// GETs on all three nodes see the same value; DELETE takes it everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_then_get_on_all_three_nodes() {
    let (_dir, handles) = cluster_with_shard().await;

    // NUL at the API boundary -> 400 (merging bucket prefixes).
    let res = put_raw(
        &handles[0],
        &json!({ "bucket": "a\u{0}b", "path": "p" }),
        false,
    )
    .await;
    assert_eq!(res.status(), 400, "NUL in bucket");
    let res = put_raw(
        &handles[0],
        &json!({ "bucket": "ok", "path": "p\u{0}q" }),
        false,
    )
    .await;
    assert_eq!(res.status(), 400, "NUL in path");

    // Strict query decoding (T10 pattern on GET/DELETE): defective
    // percent byte -> 400, not U+FFFD silent miss.
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=%ff&path=p",
            url(&handles[0], "/v1/meta/get")
        ))
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 400, "bucket=%ff in get");
    let res = reqwest::Client::new()
        .delete(format!(
            "{}?bucket=%ff&path=p",
            url(&handles[0], "/v1/meta/delete")
        ))
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 400, "bucket=%ff in delete");

    // PUT at node1 (any entry — leader routing is internal).
    let v = put_ok(&handles[0], "media", "fotos/2026.jpg", "\"e1\"").await;
    let version = v["version"].as_u64().expect("version in the response");
    assert!(version >= 1, "version = log-index: {version}");

    // Immediate point reads on all three nodes: same value (the ack has
    // proven applied >= version on all replicas; the GETs themselves
    // are linearized by the leader).
    for h in handles.iter() {
        let res = get_raw(h, "media", "fotos/2026.jpg").await;
        assert_eq!(res.status(), 200, "get at {}: all-applied ack", h.rpc_addr);
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["bucket"], "media");
        assert_eq!(body["path"], "fotos/2026.jpg");
        assert_eq!(body["version"], version);
        assert_eq!(body["etag"], "\"e1\"");
        assert_eq!(body["size"], 42);
        assert_eq!(body["meta_json"]["x-test"], "value");
    }

    // IMPORTANT (Review Important 1): the GETs above run via the leader and
    // do not prove the follow apply directly. So the group-local
    // applied pointer on ALL three nodes — immediately after 200, without re-polling:
    // a correct ack has proven it before the answer, and an ack
    // that (broken) only queried the leader, fails here.
    let gkey = meta_group_key(group_id_for_range(b""));
    for h in handles.iter() {
        let a = applied_at(h, &gkey).await;
        assert!(
            a >= version,
            "node {}: applied {a} must be >= put version {version} (all-applied ack)",
            h.rpc_addr
        );
    }

    // Idempotent retry (same key/value) -> again 200, same content.
    // version = log index, rises even on the identical retry (doc api.rs).
    let v2 = put_ok(&handles[0], "media", "fotos/2026.jpg", "\"e1\"").await;
    assert!(v2["version"].as_u64().unwrap() >= version);
    let body: Value = get_raw(&handles[1], "media", "fotos/2026.jpg")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"e1\"");

    // DELETE -> 204, then 404 on every node; second DELETE -> 404.
    let d = delete_raw(&handles[0], "media", "fotos/2026.jpg", false).await;
    assert_eq!(d.status(), 204);
    // The 204 carries the delete index in the header — also immediately on all
    // three applied (ack path like the PUT).
    let delete_index = d
        .headers()
        .get("x-nodar-meta-version")
        .expect("204 carries the delete index")
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(
        delete_index > v2["version"].as_u64().unwrap(),
        "delete index lies after the last put"
    );
    for h in handles.iter() {
        let a = applied_at(h, &gkey).await;
        assert!(
            a >= delete_index,
            "node {}: applied {a} must be >= delete index {delete_index}",
            h.rpc_addr
        );
    }
    for h in handles.iter() {
        let res = get_raw(h, "media", "fotos/2026.jpg").await;
        assert_eq!(res.status(), 404, "get after delete at {}", h.rpc_addr);
    }
    let d2 = delete_raw(&handles[0], "media", "fotos/2026.jpg", false).await;
    assert_eq!(d2.status(), 404, "delete of a missing key");
    assert!(
        d2.headers().get("x-nodar-meta-version").is_none(),
        "404 without delete index"
    );

    for h in handles {
        h.shutdown().await;
    }
}

/// Leader routing: a request at the follow is forwarded EXACTLY ONCE to the leader
/// (hop header). An already marked request must never forward again
/// — at the follow that means 503, at the leader normal service.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_on_follower_forwards_once() {
    let (_dir, handles) = cluster_with_shard().await;
    // Warmup: gets the meta groups safely into run (election + bootstrap).
    put_ok(&handles[0], "warmup", "k", "\"w\"").await;

    // Leader determination via the hop rule: PUT with hop header at the leader ->
    // 200 (serves itself), at the follow -> 503 (no second forward allowed).
    let mut leader: Option<usize> = None;
    let mut followers: Vec<usize> = Vec::new();
    for (i, h) in handles.iter().enumerate() {
        let res = put_raw(
            h,
            &json!({ "bucket": "hop", "path": format!("p{i}"), "etag": "\"h\"" }),
            true,
        )
        .await;
        match res.status().as_u16() {
            200 => {
                assert!(leader.is_none(), "exactly one leader serves hop-marked");
                leader = Some(i);
            }
            503 => followers.push(i),
            s => panic!("hop-put at node {i}: unexpected status {s}"),
        }
    }
    assert_eq!(followers.len(), 2, "two followers, one leader");

    // Regular PUT at the follow: local attempt fails with ForwardToLeader,
    // one-time forward to the leader -> 200 (ack runs there).
    let follow = &handles[followers[0]];
    let v = put_ok(follow, "fw", "x/y", "\"e2\"").await;
    assert!(v["version"].as_u64().unwrap() >= 1);

    // Read-your-writes at the same follow (Spec Review-Focus): GET forwards
    // also once and sees the value.
    let res = get_raw(follow, "fw", "x/y").await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["etag"], "\"e2\"");
    assert_eq!(body["version"], v["version"].as_u64().unwrap());

    // DELETE at the follow -> 204 (one forward).
    let d = delete_raw(follow, "fw", "x/y", false).await;
    assert_eq!(d.status(), 204);

    // Hop-marked request at a follow: 503, never a second forward.
    let d2 = delete_raw(follow, "fw", "egal", true).await;
    assert_eq!(d2.status(), 503, "hop limit at the follow");

    for h in handles {
        h.shutdown().await;
    }
}

/// GET /v1/meta/list — all parameters in one hand (query builder).
async fn list_raw(
    h: &NodeHandle,
    bucket: &str,
    prefix: &str,
    delimiter: &str,
    max_keys: usize,
    start: Option<&str>,
) -> reqwest::Response {
    let mut params: Vec<(&str, String)> = vec![
        ("bucket", bucket.to_string()),
        ("prefix", prefix.to_string()),
        ("delimiter", delimiter.to_string()),
        ("max_keys", max_keys.to_string()),
    ];
    if let Some(s) = start {
        params.push(("start_after", s.to_string()));
    }
    reqwest::Client::new()
        .get(url(h, "/v1/meta/list"))
        .query(&params)
        .send()
        .await
        .expect("node answers")
}

/// Logical path of a list entry (cp -> prefix, else key).
fn entry_path(e: &Value) -> String {
    match e["prefix"].as_str() {
        Some(p) => p.to_string(),
        None => e["key"].as_str().expect("key or prefix").to_string(),
    }
}

/// Cursor loop until end; checks on EVERY page the contract invariants:
/// entries <= max_keys, truncated exactly then with next_start_after (rule d).
async fn list_all(
    h: &NodeHandle,
    bucket: &str,
    prefix: &str,
    delimiter: &str,
    max_keys: usize,
) -> Vec<Value> {
    let mut start: Option<String> = None;
    let mut out: Vec<Value> = Vec::new();
    loop {
        let res = list_raw(h, bucket, prefix, delimiter, max_keys, start.as_deref()).await;
        assert_eq!(res.status(), 200, "list page (start {start:?})");
        let body: Value = res.json().await.unwrap();
        let entries = body["entries"].as_array().unwrap();
        assert!(entries.len() <= max_keys, "page over max_keys: {body}");
        assert_eq!(
            body["truncated"].as_bool().unwrap(),
            body["next_start_after"].is_string(),
            "truncated exactly when a cursor runs: {body}"
        );
        out.extend(entries.iter().cloned());
        assert!(out.len() <= 64, "endless protection of the test loop");
        if !body["truncated"].as_bool().unwrap() {
            assert!(body["next_start_after"].is_null());
            return out;
        }
        start = body["next_start_after"].as_str().map(str::to_string);
    }
}

/// Task 10 e2e (one shard): prefix listing with delimiter '/' — common
/// prefixes collapse sorted/deduplicated, max_keys counts contents +
/// cps together, the cursor loop over all page lengths delivers each
/// logical row exactly once; without delimiter the raw sorted list.
/// Plus the G1 leader route `/raft/{group}/list` (401 without secret, 200 with —
/// raw keys incl. `bucket\0`, only at the leader) and the 400 boundaries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_order_and_cursor() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "listbucket";
    for path in ["dir/x", "dir/y", "other/p", "top"] {
        put_ok(&handles[0], bucket, path, "\"e1\"").await;
    }

    // delimiter '/': dir/x + dir/y -> ONE cp "dir/", other/p -> cp "other/",
    // top stays content; sorted dir/ < other/ < top.
    let expected = vec!["dir/", "other/", "top"];
    for h in handles.iter() {
        let res = list_raw(h, bucket, "", "/", 10, None).await;
        assert_eq!(
            res.status(),
            200,
            "list servable on every node ({})",
            h.rpc_addr
        );
        let body: Value = res.json().await.unwrap();
        let got: Vec<String> = body["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(entry_path)
            .collect();
        assert_eq!(
            got, expected,
            "logical view identical at {}: handler reads leader-side itself",
            h.rpc_addr
        );
        assert_eq!(body["truncated"], json!(false));
        assert!(body["next_start_after"].is_null());
        // Contents entry carries the record fields (etag/size/version).
        let top = &body["entries"][2];
        assert_eq!(top["key"], "top");
        assert_eq!(top["etag"], "\"e1\"");
        assert_eq!(top["size"], 42);
        assert!(top["version"].as_u64().unwrap() >= 1);
    }

    // Page stacking max_keys=1..=4: union == all logical entries EXACTLY
    // once (at max_keys=1 the cut falls into the dir/ group).
    for mk in 1..=4usize {
        let got = list_all(&handles[0], bucket, "", "/", mk).await;
        let paths: Vec<String> = got.iter().map(entry_path).collect();
        assert_eq!(
            paths, expected,
            "cursor loop at max_keys={mk} must not duplicate or miss anything"
        );
    }

    // Without delimiter: raw keys sorted; loop covers everything.
    let expected_raw: Vec<String> = ["dir/x", "dir/y", "other/p", "top"]
        .into_iter()
        .map(str::to_string)
        .collect();
    for mk in 1..=5usize {
        let got = list_all(&handles[0], bucket, "", "", mk).await;
        let paths: Vec<String> = got.iter().map(entry_path).collect();
        assert_eq!(paths, expected_raw, "raw listing max_keys={mk}");
    }

    // 400 boundaries: forbidden delimiter, NUL in bucket/prefix; unknown
    // bucket -> empty page (no bucket register check, like at put/get).
    let res = list_raw(&handles[0], bucket, "", "?", 10, None).await;
    assert_eq!(res.status(), 400, "delimiter only '/' or empty");
    let res = list_raw(&handles[0], bucket, "a\u{0}b", "/", 10, None).await;
    assert_eq!(res.status(), 400, "NUL in prefix");
    let res = list_raw(&handles[0], "b\u{0}", "", "/", 10, None).await;
    assert_eq!(res.status(), 400, "NUL in bucket");
    let res = list_raw(&handles[0], "never-filled", "", "/", 10, None).await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["entries"], json!([]));
    assert_eq!(body["truncated"], json!(false));
    let res = reqwest::Client::new()
        .get(url(&handles[0], "/v1/meta/list"))
        .query(&[("prefix", "x")])
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "bucket required (query rejection)");
    // Rule 5: the cursor over HTTP is a STRING — defective UTF-8 bytes
    // (here percent-encoded 0xFF) fall to the query rejection with 400.
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=b&start_after=%ff",
            url(&handles[0], "/v1/meta/list")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "start_after must be valid UTF-8");
    // Review Important 1: same strict boundary for prefix AND bucket —
    // defective bytes must not create a silent miss (200, empty, truncated=false)
    // from U+FFFD replacement.
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=listbucket&prefix=a%ff",
            url(&handles[0], "/v1/meta/list")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "prefix must be valid UTF-8");
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=%ff&prefix=x",
            url(&handles[0], "/v1/meta/list")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "bucket must be valid UTF-8");

    // G1 leader route: without secret 401 (never handler contact), with secret 200
    // at the leader — raw, prefix-filtered sorted keys incl. `bucket\0`;
    // followers answer 503 (leader-local ReadIndex read, no retry).
    let gkey = meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!(
            "http://{}/raft/{}/list?prefix=&limit=10",
            handles[0].rpc_addr, gkey
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401, "G1 before every handler");

    let mut leader_hits = 0usize;
    for h in handles.iter() {
        let res = reqwest::Client::new()
            .get(format!("http://{}/raft/{}/list", h.rpc_addr, gkey))
            .header("x-nodar-raft", support::SECRET)
            .query(&[
                ("prefix", format!("{bucket}\u{0}")),
                ("limit", "10".to_string()),
            ])
            .send()
            .await
            .unwrap();
        match res.status().as_u16() {
            200 => {
                leader_hits += 1;
                let body: Value = res.json().await.unwrap();
                let got: Vec<&str> = body["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| e["key"].as_str().unwrap())
                    .collect();
                assert_eq!(
                    got,
                    vec![
                        "listbucket\0dir/x",
                        "listbucket\0dir/y",
                        "listbucket\0other/p",
                        "listbucket\0top"
                    ],
                    "raw scan: sorted, only prefix hits"
                );
            }
            503 => {}
            s => panic!("leader-list at {}: status {s}", h.rpc_addr),
        }
    }
    assert_eq!(leader_hits, 1, "exactly one leader delivers the raw page");

    // Limit boundary of the route: the check sits AFTER G1, BEFORE the
    // consensus read — on a follow the outcome 400/503 would not be
    // decidable, therefore only the 401 order is evidence here.
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{}/list", handles[0].rpc_addr, gkey))
        .header("x-nodar-raft", support::SECRET)
        .query(&[("prefix", ""), ("limit", "0")])
        .send()
        .await
        .unwrap();
    assert!(
        matches!(res.status().as_u16(), 400 | 503),
        "limit 0: 400 at the leader, 503 at the follow — never 200: {}",
        res.status()
    );

    for h in handles {
        h.shutdown().await;
    }
}

/// Task 12 core promise: SM counter -> GET /v1/meta/stats -> Config-Poll ->
/// Planner tick -> /v1/status. After 100 PUTs the config leader reports in its
/// status the group with writes_1s > 0 and size_bytes >= the exact
/// byte sum from known payloads (key `bucket++[0]++path` plus
/// MetaRecord JSON). Additionally the shape of the stats route and is_leader:
/// exactly one node reports true, the read sizes are equal on all three
/// (all-applied ack => identical markers on all replicas).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_flow_to_config_status() {
    let (_dir, handles) = boot_3().await;

    // T11 pattern: the planner creates the init shard without seed.
    wait_until(Duration::from_secs(25), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;

    let bucket = "statsbucket";
    let etag = "\"e\"";
    // Exact size base: the API stores MetaRecord{etag, size, meta_json} as
    // JSON; the length is independent of the field order.
    let value_len = serde_json::to_vec(&json!({
        "etag": etag, "size": Value::Null, "meta_json": Value::Null
    }))
    .unwrap()
    .len();
    let mut expected_size: u64 = 0;
    for i in 0..100 {
        let path = format!("k{i:03}");
        let res = put_raw(
            &handles[0],
            &json!({ "bucket": bucket, "path": path, "etag": etag }),
            false,
        )
        .await;
        assert_eq!(res.status(), 200, "put {i}");
        expected_size += (bucket.len() + 1 + path.len() + value_len) as u64;
    }

    // The config leader is identifiable via the status field (node_id ==
    // config_leader); only there the stats loop polls, only there appear
    // meta_stats.
    async fn config_leader(handles: &[NodeHandle]) -> Option<usize> {
        for (i, h) in handles.iter().enumerate() {
            let st = status(h).await;
            if st["config_leader"]
                .as_str()
                .is_some_and(|l| Some(l) == st["node_id"].as_str())
            {
                return Some(i);
            }
        }
        None
    }
    wait_until(Duration::from_secs(20), || async {
        config_leader(&handles).await.is_some()
    })
    .await;
    let li = config_leader(&handles).await.unwrap();

    // The poll tick is 10 s; to guarantee two consecutive readings
    // see a delta, the test trickles further writes while waiting
    // (Cell: shared loan, AsyncFn-capable).
    let gid0 = group_id_for_range(b"").0;
    let probe = std::cell::Cell::new(0usize);
    wait_until(Duration::from_secs(45), || async {
        probe.set(probe.get() + 1);
        let _ = put_raw(
            &handles[li],
            &json!({ "bucket": bucket, "path": format!("probe{}", probe.get() % 7) }),
            false,
        )
        .await;
        let st = status(&handles[li]).await;
        st["meta_stats"].as_array().is_some_and(|a| {
            a.iter().any(|e| {
                e["group_id"] == json!(gid0)
                    && e["writes_1s"].as_u64().unwrap_or(0) > 0
                    && e["size_bytes"].as_u64().unwrap_or(0) >= expected_size
            })
        })
    })
    .await;

    // From here on without further writes: the shape of the stats route and
    // is_leader on all three nodes. After the last all-applied ack lie
    // the markers identical on all replicas.
    let mut leader_hits = 0usize;
    let mut sizes: Vec<u64> = Vec::new();
    for h in handles.iter() {
        let res = reqwest::Client::new()
            .get(format!("http://{}/v1/meta/stats", h.rpc_addr))
            .query(&[("group", gid0.to_string())])
            .send()
            .await
            .expect("stats-Route answers");
        assert_eq!(res.status(), 200, "stats servable on every node");
        let body: Value = res.json().await.unwrap();
        let arr = body["stats"].as_array().expect("stats field (array)");
        assert_eq!(arr.len(), 1, "?group= filters to the one group");
        let e = &arr[0];
        assert_eq!(e["group"], json!(gid0));
        assert!(e["size_bytes"].as_u64().unwrap() >= expected_size);
        assert!(
            e["writes_total"].as_u64().unwrap() >= 100,
            "cumulative counter >= 100 applied puts: {e}"
        );
        if e["is_leader"].as_bool().unwrap() {
            leader_hits += 1;
        }
        sizes.push(e["size_bytes"].as_u64().unwrap());
    }
    assert_eq!(leader_hits, 1, "exactly one node reports is_leader=true");
    assert_eq!(sizes[0], sizes[1], "replicated counters equal");
    assert_eq!(sizes[1], sizes[2]);

    // 400 boundary of the filter: group must be a number.
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/meta/stats", handles[0].rpc_addr))
        .query(&[("group", "not-a-number")])
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "group filter numeric");

    for h in handles {
        h.shutdown().await;
    }
}

/// Task 11 core promise: three [raft] nodes without any manual step — the
/// planner (config leader, 10 s tick) commits the init shard, and the
/// 3-replica meta group REALLY forms over all three nodes:
/// PUT -> 200 with all-applied ack, GET on all three, and the G1 applied-
/// pointer (pattern from T9) lies on all three >= write index. Proves
/// at the same time the group formation per start_group bootstrap rule (lowest
/// replica id founds with the full member card, the others run without
/// initialize and are pulled in via replication).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planner_creates_init_shard_without_seed() {
    let (_dir, handles) = boot_3().await;

    // No seed, no config_role access: status shards==1 on all three.
    // Budget: 10 s tick + 2 s watcher, about 2x load buffer.
    wait_until(Duration::from_secs(25), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;

    // The formed group serves the linear write path: PUT at node0.
    let v = put_ok(&handles[0], "media", "plan/t11.bin", "\"p1\"").await;
    let version = v["version"].as_u64().expect("version in the response");
    for h in handles.iter() {
        let res = get_raw(h, "media", "plan/t11.bin").await;
        assert_eq!(
            res.status(),
            200,
            "get at {}: init shard serves",
            h.rpc_addr
        );
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["etag"], "\"p1\"");
        assert_eq!(body["version"], version);
    }
    // All-applied proven directly (not only via leader GETs): the local
    // applied pointer of the planner shard group on EVERY one of the three nodes.
    let gkey = meta_group_key(group_id_for_range(b""));
    for h in handles.iter() {
        let a = applied_at(h, &gkey).await;
        assert!(
            a >= version,
            "node {}: applied {a} must be >= put version {version} (3-replica group over all nodes)",
            h.rpc_addr
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 13 e2e: split protocol PART A (quiesce + learner + snapshot) via the
// node-internal seam POST /v1/config/split-prepare (G1 required, admin surface
// follows with S3). Part B (map commit + fencing) is Task 14.
// ---------------------------------------------------------------------------

/// Abort path: the right replica community contains a node without
/// address in the register (ghost) — the ship aborts AFTER the quiesce.
/// Promises: mother writes again afterwards (quiesce reversible), the
/// config map stays unchanged, the right group does not serve (not in
/// the map; its /raft route may exist as a corpse — T15 GC).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_prepare_and_abort() {
    let (_dir, handles) = cluster_with_shard().await;
    let _ = put_ok(&handles[0], "k", "a1", "old").await;
    let _ = put_ok(&handles[0], "k", "b1", "old").await;

    let li = config_leader_idx(&handles).await;
    let gid = group_id_for_range(b"");

    // A fourth member with a dead address (no listener on the port) —
    // it is NOT mother replica, so the quiesce happens via the
    // living laddrs; the ship aborts only at its split-start,
    // after the groups on A and B are already standing — the abort must therefore
    // take back started right groups (route split-drop).
    let dead = support::reserve_port();
    let ghost = RaftNodeId([0xfe; 16]);
    let join_res = handles[li]
        .config_role()
        .unwrap()
        .execute(ConfigCmd::Join(nodaric_config::PeerWire {
            node_id: ghost.to_string(),
            public_key: "k".into(),
            addr: dead.to_string(),
            metadata_weight: 1,
            data_weight: 0,
            generation: 1,
        }))
        .await;
    assert!(
        matches!(&join_res, Ok(r) if r.ok),
        "ghost-join: {join_res:?}"
    );

    let replicas_r: Vec<String> = vec![
        RaftNodeId::from(&handles[0].node_id).to_string(),
        RaftNodeId::from(&handles[1].node_id).to_string(),
        ghost.to_string(),
    ];
    let (code, body) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(b"k\x00m"),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(
        code, 500,
        "ship aborts after quiesce -> abort with reason: {body}"
    );
    assert!(
        body["error"].as_str().unwrap_or("").contains("install"),
        "reason names the failed stage: {body}"
    );

    // Mother writes again — the abort opened the gate.
    let v = put_ok(&handles[li], "k", "after-abort", "new").await;
    let version = v["version"].as_u64().expect("version in the ack");
    let gkey = meta_group_key(gid);
    for h in handles.iter() {
        assert!(
            applied_at(h, &gkey).await >= version,
            "node {}: writes flow again after abort up to all replicas",
            h.rpc_addr
        );
    }

    // Config map unchanged: one shard, range untouched, no right id.
    let map = handles[li].config_role().unwrap().local_shard_map().await;
    assert_eq!(map.shards.len(), 1, "no split COMMIT in part A");
    let mother = &map.shards[&gid];
    assert!(
        mother.end.is_empty() && mother.epoch == 1,
        "range unchanged"
    );
    assert!(!map.shards.contains_key(&group_id_for_range(b"k\x00m")));
    assert_eq!(status(&handles[li]).await["shards"], json!(1));

    for h in handles {
        h.shutdown().await;
    }
}

/// Success path: prepare delivers the plan and the mother stays QUIESCED
/// (T14 commits and opens). Reads keep running, PUTs hang <= ack-
/// deadline and 503 with idempotency note; the right group carries exactly
/// the rows >= split_key from the stable applied point.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_prepare_success_quiesced_writes_hang_then_read_works() {
    let (_dir, handles) = cluster_with_shard().await;
    for path in ["a1", "a2", "b1", "n1", "z9"] {
        let _ = put_ok(&handles[0], "k", path, "s").await;
    }
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(b"k\x00m");
    let rkey = meta_group_key(right_gid);
    let pre_applied = applied_at(&handles[0], &gkey).await;

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let t0 = std::time::Instant::now();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(b"k\x00m"),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(
        code,
        200,
        "prepare succeeds: {plan} — took {:?}",
        t0.elapsed()
    );
    assert!(
        t0.elapsed() < Duration::from_secs(10),
        "prepare is not a long run"
    );

    // Plan shapes (T6 halftime): left = mother id with end=split_key,
    // right = new id from the boundary, both epoch+1, right end open.
    assert_eq!(plan["left"]["id"], json!(gid.0));
    assert_eq!(plan["left"]["end"], json!([b'k', 0u8, b'm']));
    assert_eq!(plan["left"]["epoch"], json!(2));
    assert_eq!(plan["right"]["id"], json!(right_gid.0));
    assert_eq!(plan["right"]["start"], json!([b'k', 0u8, b'm']));
    assert_eq!(plan["right"]["end"], json!([]));
    assert_eq!(plan["right"]["epoch"], json!(2));
    let stable = plan["stable_applied"].as_u64().expect("stable witness");
    assert!(stable >= pre_applied, "stable point >= last ack write");

    // Reads keep going — also on the mother for right-key accesses
    // (as long as the map still names the mother as owner, she serves superset).
    let g = get_raw(&handles[li], "k", "a1").await;
    assert_eq!(g.status(), 200, "GET on quiesced mother");
    let g2 = get_raw(&handles[li], "k", "z9").await;
    assert_eq!(
        g2.status(),
        200,
        "right key stays readable here until the commit"
    );

    // PUT hangs <= ack deadline (2 s) and 503s with idempotency note.
    let t = std::time::Instant::now();
    let r = put_raw(
        &handles[li],
        &json!({"bucket": "k", "path": "late", "size": 1}),
        false,
    )
    .await;
    assert_eq!(r.status(), 503, "write hangs at the gate and 503s");
    assert!(
        t.elapsed() < Duration::from_secs(3),
        "stall stays <= ack deadline"
    );
    let text = r.text().await.unwrap_or_default();
    assert!(
        text.contains("retry"),
        "503 carries the idempotency note: {text}"
    );

    // The applied pointer of the mother stays (entry parks at the gate).
    let a1 = applied_at(&handles[li], &gkey).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        applied_at(&handles[li], &gkey).await,
        a1,
        "gate holds the pointer"
    );

    // Right group on all three nodes: applied >= stable point.
    for h in handles.iter() {
        wait_until(Duration::from_secs(10), || async {
            applied_at(h, &rkey).await >= stable
        })
        .await;
    }

    // Right rows == keys >= split_key: direct G1 list on the right
    // group (it deliberately does NOT yet stand in the config map — the public
    // /v1/meta/list would never touch it). Poll until the group elects.
    let mut entries: Option<Vec<String>> = None;
    let mut last = (0u16, String::new());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while entries.is_none() && tokio::time::Instant::now() < deadline {
        for h in handles.iter() {
            let (code, body) = g1_get(
                h,
                &format!("/raft/{rkey}/list"),
                &[
                    ("prefix", "k\u{0}".to_string()),
                    ("limit", "10".to_string()),
                ],
            )
            .await;
            last = (code, body.to_string());
            if code == 200 {
                let keys: Vec<String> = body["entries"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .map(|e| e["key"].as_str().unwrap_or("").to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                entries = Some(keys);
                break;
            }
        }
        if entries.is_none() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    assert_eq!(
        entries.unwrap_or_else(|| panic!("right group elects and lists — last answer: {:?}", last)),
        vec!["k\u{0}n1".to_string(), "k\u{0}z9".to_string()],
        "only keys >= split_key move into the right group"
    );

    // Map unchanged (Part B committed), mother keeps serving reads.
    assert_eq!(status(&handles[li]).await["shards"], json!(1));

    // Cleanup: open the gate again (T14 would commit; here only shutdown-
    // care), so the shutdown does not block the parked batches.
    let _ = g1_post(
        &handles[li],
        &format!("/raft/{gkey}/quiesce"),
        &json!({"gated": false}),
    )
    .await;
    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 14 e2e: Split-Commit (prepare->commit two-phase + One-Shot-Seam),
// fencing (570, refetch exactly once, exhaustion -> 503) and the
// route behavior after the map change.
// ---------------------------------------------------------------------------

/// Map witness of an address: does MetaService name this group per its
/// (watcher-synced) map still as owner of the key? `GET /raft/{g}/owns` (G1).
/// true = the node sees the OLD range — witness for stale simulations.
async fn owns_in_range(h: &NodeHandle, gkey: &str, key: &[u8]) -> bool {
    let (_code, body) = g1_get(h, &format!("/raft/{gkey}/owns"), &[("key_b64", b64(key))]).await;
    body["in_range"].as_bool().unwrap_or(true)
}

/// Leading index of the meta group via the hop rule (pattern from
/// `write_on_follower_forwards_once`): hop-marked PUT serves only
/// at the leader (200), followers answer 503.
async fn meta_leader_idx(handles: &[NodeHandle], bucket: &str) -> usize {
    let mut leader: Option<usize> = None;
    for (i, h) in handles.iter().enumerate() {
        let res = put_raw(
            h,
            &json!({ "bucket": bucket, "path": "probe/leader", "etag": "\"p\"" }),
            true,
        )
        .await;
        match res.status().as_u16() {
            200 => {
                assert!(leader.is_none(), "exactly one leader serves hop-marked");
                leader = Some(i);
            }
            503 => {}
            s => panic!("hop-put at node {i}: unexpected status {s}"),
        }
    }
    leader.expect("a leading node recognized")
}

/// Mother residues GC (Task 15, Deliverable 1b, ledger rule A): a real
/// split leaves right-key rows in the mother group (superset, no
/// SM drop). A GC pass via the seam deletes ONLY these meta rows; afterwards the
/// full cursor walk is unchanged green — every key exactly once,
/// every point read served (the owner, the right child, serves the right keys
/// continues). Proves: residue GC does not cut publicly visible data.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mother_residue_gc_holds_owner_walk_green() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "k";
    // Left and right of the future boundary "k\0m".
    for path in ["a", "z"] {
        put_ok(&handles[0], bucket, path, "\"s\"").await;
    }
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let li = config_leader_idx(&handles).await;
    let split_key = b"k\x00m".to_vec();

    // Prepare + one right-key write in the gate window → 503 (can be committed
    // ), drains after commit as RESIDUE into the mother.
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({"group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r}),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");
    let _ = put_raw(
        &handles[li],
        &json!({"bucket": bucket, "path": "z2", "etag": "\"late\""}),
        false,
    )
    .await;
    let (code, _) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit");

    // Wait until the fresh map narrows the mother on all nodes.
    wait_until(Duration::from_secs(30), || async {
        let mut all_fresh = true;
        for h in handles.iter() {
            if owns_in_range(h, &gkey, &split_key).await {
                all_fresh = false;
                break;
            }
        }
        all_fresh
    })
    .await;

    let ml = meta_leader_idx(&handles, bucket).await;
    let (rc, raw) = g1_get(&handles[ml], &format!("/raft/{gkey}/list"), &[]).await;
    if rc == 200 {
        // Residue can be present (late-write drained) — not enforceable.
        let _ = raw;
    }

    // GC pass on EVERY node against the committed map.
    for h in handles.iter() {
        let (code, body) = g1_post(h, "/v1/config/gc", &json!({})).await;
        assert_eq!(code, 200, "gc @{}: {body}", h.rpc_addr);
    }

    // After the GC: the full cursor walk is unchanged green — every
    // key exactly once (a, z from the genesis; z2 if committed).
    let all = list_all(&handles[ml], bucket, "", "", 100).await;
    let keys: Vec<String> = all
        .iter()
        .filter_map(|e| e["key"].as_str().map(str::to_string))
        .collect();
    assert!(keys.contains(&"a".to_string()), "left stays: {keys:?}");
    assert!(keys.contains(&"z".to_string()), "right serves: {keys:?}");
    // No double: every key exactly once.
    let mut uniq = keys.clone();
    uniq.sort();
    uniq.dedup();
    assert_eq!(
        uniq.len(),
        keys.len(),
        "exactly once over the children: {keys:?}"
    );

    // Point reads of both children servable.
    for path in ["a", "z"] {
        let g = get_raw(&handles[ml], bucket, path).await;
        assert_eq!(g.status(), 200, "read {path} after gc");
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// Core promise Task 14 (brief step 1 + Deliverables 2/4/7): three-node-
/// Cluster, seed keys over the future split boundary, two-phase split
/// (prepare -> commit) via the G1 seams. Proves:
///
/// * Routing after fresh map: left PUT advances the MOTHER (applied of the
///   mother rises, the right group stays exactly), right PUT
///   advances the right group on ALL three replicas, mother stays;
/// * Stale-node fencing: a node HELD in the map sync (seam
///   `set_map_frozen` — the only clean injection without production detour,
///   documented) pins the old mother in the forward; the fresh target answers
///   570, the caller refetches exactly once, the second 570 -> 503 — and the
///   key was executed nowhere. After thawing the same
///   key lands correctly in the right child;
/// * external 570 visibility: if a client pins the
///   mother directly at the mother leader for a right key, the public surface answers
///   `570 { "shard": <right>, "epoch": 2 }`; the contract-faithful retry (without
///   Pin) gets 200;
/// * gate-window 503 -> retry after commit lands right; the mother carries
///   the old RESIDUE (visible via G1 raw test with the old etag), the
///   public read delivers the new value — residues do not shadow;
/// * List (T10 retroactive, Deliverable 7): cursor loops over both
///   children deliver every key EXACTLY ONCE; the common-prefix group
///   "dir/" spans the split boundary and appears exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_routes_writes_correctly() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "b";
    let probe_bucket = "probe";
    let split_key: Vec<u8> = b"b\x00dir/az".to_vec();
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);

    // Seeds before the split: left a, dir/a; right dir/b, z. (dir/ group
    // later spans the boundary: dir/a left, dir/b right.)
    let mut last_v = 0u64;
    for path in ["a", "dir/a", "dir/b", "z"] {
        let v = put_ok(&handles[0], bucket, path, "\"s\"").await;
        last_v = v["version"].as_u64().unwrap();
    }

    let li = config_leader_idx(&handles).await;
    let ml = meta_leader_idx(&handles, probe_bucket).await;
    // Stale simulation: a NON-leading mother node holds its
    // meta map sync fixed; its writes must come as pinning forwards into the
    // 570 chain run.
    let stale = (ml + 1) % handles.len();
    let fresh = (stale + 1) % handles.len();
    handles[stale].meta().unwrap().set_map_frozen(true);

    // --- PART A via the seam ---
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(&split_key),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(code, 200, "prepare succeeds: {plan}");
    let stable = plan["stable_applied"].as_u64().unwrap();
    assert!(stable >= last_v, "stable point >= last acked write");

    // In the gate window: PUT hangs at the ack deadline -> 503 with idempotency-
    // note. The entry is still committed (the gate only parks the
    // apply) — after the release it drains as RESIDUE into the mother.
    let r = put_raw(
        &handles[li],
        &json!({"bucket": bucket, "path": "late", "etag": "\"old\""}),
        false,
    )
    .await;
    assert_eq!(r.status(), 503, "write hangs at the gate");
    assert!(r.text().await.unwrap_or_default().contains("retry"));

    // --- PART B via the seam ---
    let t0 = std::time::Instant::now();
    let (code, cplan) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit succeeds: {cplan} — {:?}", t0.elapsed());
    // Witness from PART A stays the lower bound; a (legitimate) re-prepare
    // under load moves the inoculation point up, never down.
    let cstable = cplan["stable_applied"].as_u64().unwrap();
    assert!(
        cstable >= stable,
        "commit witness monotonic: {cstable} >= {stable}"
    );
    assert!(
        t0.elapsed() < Duration::from_secs(30),
        "commit keeps the window tight: {:?}",
        t0.elapsed()
    );

    // Fresh map on all non-held nodes; the held one keeps
    // deliberately the old view (injection witness).
    wait_until(Duration::from_secs(30), || async {
        let mut fresh_all = true;
        for (i, h) in handles.iter().enumerate() {
            if i == stale {
                continue;
            }
            if owns_in_range(h, &gkey, &split_key).await {
                fresh_all = false;
                break;
            }
        }
        fresh_all
    })
    .await;
    assert!(
        owns_in_range(&handles[stale], &gkey, &split_key).await,
        "held node keeps the old map"
    );

    // --- applied proofs of the routing ---
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut base_r = Vec::new();
    for h in handles.iter() {
        base_r.push(applied_at(h, &rkey).await);
    }
    // Left key: the mother advances, the right group stays.
    let v = put_ok(&handles[fresh], bucket, "after1", "\"L\"").await;
    let vg = v["version"].as_u64().unwrap();
    for (i, h) in handles.iter().enumerate() {
        assert!(
            applied_at(h, &gkey).await >= vg,
            "node {}: left write advances the MOTHER up to {vg}",
            h.rpc_addr
        );
        assert_eq!(
            applied_at(h, &rkey).await,
            base_r[i],
            "node {}: left write leaves the right group exactly",
            h.rpc_addr
        );
    }
    // Right key: the right group advances on ALL three replicas
    // (log replication needs no fresh map sync), the mother not.
    let v = put_ok(&handles[fresh], bucket, "z-after", "\"R\"").await;
    let vr = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= vr,
            "node {}: right write advances the RIGHT group up to {vr}",
            h.rpc_addr
        );
        assert_eq!(
            applied_at(h, &gkey).await,
            vg,
            "node {}: right write does not touch the mother",
            h.rpc_addr
        );
    }

    // --- Residue: present in the mother, foreign to the public view ---
    // G1 raw test of the mother at the leader: right keys (dir/b, z and the
    // gate-503-"late" with OLD etag) still stand in the mother-redb.
    let (_c, raw) = g1_get(
        &handles[ml],
        &format!("/raft/{gkey}/list"),
        &[("prefix", format!("{bucket}\u{0}")), ("limit", "50".into())],
    )
    .await;
    let hits: Vec<(&str, &str)> = raw["entries"]
        .as_array()
        .expect("raw mother list")
        .iter()
        .map(|e| {
            (
                e["key"].as_str().unwrap_or(""),
                e["value"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert!(
        hits.iter().any(|(k, _)| *k == "b\0dir/b"),
        "residuum dir/b: {hits:?}"
    );
    assert!(
        hits.iter().any(|(k, _)| *k == "b\0z"),
        "residuum z: {hits:?}"
    );
    assert!(
        hits.iter()
            .any(|(k, v)| *k == "b\0late" && v.contains("old")),
        "gate-503-write drains as OLD-RESIDUE into the mother: {hits:?}"
    );
    // Retry of the 503 write AFTER the commit: lands in the RIGHT child (fresh
    // map); the public read sees only the new value — the
    // mother row shadows nothing.
    let v2 = put_ok(&handles[fresh], bucket, "late", "\"new\"").await;
    let v2n = v2["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= v2n,
            "node {}: retry-write advances the right group",
            h.rpc_addr
        );
    }
    for h in handles.iter() {
        let res = get_raw(h, bucket, "late").await;
        if h.rpc_addr == handles[stale].rpc_addr {
            // The held node is JUSTIFIEDLY fenced: its old map
            // pins the mother, the fresh targets answer 570 -> after
            // one refetch 503. The retry after thawing checks below.
            assert_eq!(
                res.status(),
                503,
                "stale node does not read right-range key from the mother"
            );
            continue;
        }
        assert_eq!(res.status(), 200);
        let body: Value = res.json().await.unwrap();
        assert_eq!(
            body["etag"], "\"new\"",
            "public read = right-new at {}",
            h.rpc_addr
        );
    }

    // --- external 570 visibility (public surface, pinned) ---
    let res = reqwest::Client::new()
        .post(url(&handles[ml], "/v1/meta/put"))
        .header("x-nodar-meta-group", gid.0.to_string())
        .json(&json!({"bucket": bucket, "path": "pinprobe", "etag": "\"P\""}))
        .send()
        .await
        .expect("node answers");
    let code = res.status().as_u16();
    let body: Value = res.json().await.unwrap_or_default();
    assert_eq!(code, 570, "570 not_shard_owner: {body}");
    assert_eq!(
        body["shard"],
        json!(right_gid.0),
        "target = the right child"
    );
    assert_eq!(
        body["epoch"],
        json!(2),
        "epoch of the target from the fresh map"
    );
    // 570 executes NOTHING: the key exists nowhere.
    assert_eq!(
        get_raw(&handles[fresh], bucket, "pinprobe").await.status(),
        404
    );
    // Contract-faithful client: refetch map, repeat once (without pin) -> 200.
    let v = put_ok(&handles[ml], bucket, "pinprobe", "\"P2\"").await;
    assert!(v["version"].as_u64().unwrap() >= 1);

    // --- Held node: pin-forward -> 570 -> refetch once -> 570 -> 503 ---
    let r = put_raw(
        &handles[stale],
        &json!({"bucket": bucket, "path": "r1", "etag": "\"V1\""}),
        false,
    )
    .await;
    let code = r.status();
    let text = r.text().await.unwrap_or_default();
    assert_eq!(code, 503, "570x2 exhausted the refetch: {text}");
    assert!(text.contains("fencing"), "reason names the fencing: {text}");
    assert!(
        text.contains("retry"),
        "idempotency note stays on the write-503: {text}"
    );
    assert_eq!(
        get_raw(&handles[fresh], bucket, "r1").await.status(),
        404,
        "the exhausted attempt led to no entry"
    );

    // --- Thawing: fetch map + right group, retry lands right ---
    handles[stale].meta().unwrap().set_map_frozen(false);
    wait_until(Duration::from_secs(30), || async {
        !owns_in_range(&handles[stale], &gkey, &split_key).await
            && handles[fresh].meta().unwrap().shard(right_gid).is_some()
            && handles[stale].meta().unwrap().shard(right_gid).is_some()
    })
    .await;
    let v = put_ok(&handles[stale], bucket, "r1", "\"V1\"").await;
    let vr1 = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= vr1,
            "node {}: thawed write advances the right group",
            h.rpc_addr
        );
        assert_eq!(
            applied_at(h, &gkey).await,
            vg,
            "mother stays at the left state {vg}"
        );
    }

    // --- Consistency over all nodes ---
    for path in [
        "a", "dir/a", "dir/b", "z", "after1", "z-after", "late", "r1", "pinprobe",
    ] {
        let want: Value = get_raw(&handles[fresh], bucket, path)
            .await
            .json()
            .await
            .unwrap();
        for h in handles.iter() {
            let res = get_raw(h, bucket, path).await;
            assert_eq!(res.status(), 200, "get {path} at {}", h.rpc_addr);
            let body: Value = res.json().await.unwrap();
            assert_eq!(body["etag"], want["etag"], "value consistent: {path}");
            assert_eq!(body["version"], want["version"]);
        }
    }

    // --- List over both children (T10 boundary, Deliverable 7) ---
    let all = list_all(&handles[fresh], bucket, "", "", 3).await;
    let paths: Vec<String> = all.iter().map(entry_path).collect();
    let mut expect_raw: Vec<String> = [
        "a", "after1", "dir/a", "dir/b", "late", "pinprobe", "r1", "z", "z-after",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    expect_raw.sort();
    assert_eq!(paths, expect_raw, "union over both children: exactly once");
    // Delimiter: the group "dir/" SPANS the split boundary (dir/a left,
    // dir/b right) — over every page size exactly ONE cp entry.
    for mk in 1..=3usize {
        let got = list_all(&handles[fresh], bucket, "", "/", mk).await;
        let cps: Vec<&str> = got
            .iter()
            .filter(|e| e["prefix"].is_string())
            .map(|e| e["prefix"].as_str().unwrap())
            .collect();
        assert_eq!(cps, vec!["dir/"], "cp 'dir/' exactly once at max_keys={mk}");
    }

    // --- One-shot seam (T16 CLI call): chained split of the right child ---
    let (code, p2) = g1_post(
        &handles[li],
        "/v1/config/split",
        &json!({
            "group": right_gid.0,
            "split_key_b64": b64(b"b\x00z"),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(code, 200, "one-shot split on right: {p2}");
    assert_eq!(p2["left"]["id"], json!(right_gid.0));
    assert_eq!(p2["right"]["id"], json!(group_id_for_range(b"b\x00z").0));
    assert_eq!(
        p2["left"]["epoch"],
        json!(3),
        "second split raises the epoch again"
    );
    wait_until(Duration::from_secs(30), || async {
        let mut all_three = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(3) {
                all_three = false;
                break;
            }
        }
        all_three
    })
    .await;
    // "z-after"/"z" (>= b\0z) now live in child no. 3, "late" stays in the
    // left — reads unchanged, the union stays exactly once.
    let body: Value = get_raw(&handles[fresh], bucket, "z-after")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"R\"");
    let body: Value = get_raw(&handles[fresh], bucket, "late")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"new\"");
    let all = list_all(&handles[fresh], bucket, "", "", 2).await;
    let paths: Vec<String> = all.iter().map(entry_path).collect();
    assert_eq!(paths, expect_raw, "union over three children: exactly once");

    for h in handles {
        h.shutdown().await;
    }
}

/// T13 mandatory gap (a) — CRASH IN THE GATE: the gate is RAM-only; a restart
/// (here simulated by manual unquiesce on all three nodes) opens it
/// and acks writes beyond `stable_applied`. The commit may then
/// NOT commit blindly: witness -> abort -> re-prepare -> commit. Proves:
/// the returned plan carries a higher inoculation point, and the write
/// acked in the re-opened window sits in the genesis of the
/// right group (public read after the split) — no data loss,
/// no blind flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_commit_reprepares_after_gate_reopen() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let split_key: Vec<u8> = b"g\x00m".to_vec();
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);
    for path in ["a1", "z9"] {
        put_ok(&handles[0], bucket, path, "\"s\"").await;
    }

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(&split_key),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");
    let stable = plan["stable_applied"].as_u64().unwrap();

    // Crash simulation: open the gate by hand on all nodes (after a
    // real restart it would be open anyway — it is not persisted).
    for h in handles.iter() {
        let (c, _b) = g1_post(
            h,
            &format!("/raft/{gkey}/quiesce"),
            &json!({ "gated": false }),
        )
        .await;
        assert_eq!(c, 200);
    }
    // ... and a RIGHT write is acked in the open window: it lies
    // above stable and is missing from the old right genesis.
    let v = put_ok(&handles[li], bucket, "n2", "\"mid\"").await;
    let sn = v["version"].as_u64().unwrap();
    assert!(
        sn > stable,
        "ack in the re-opened window above stable: {sn} > {stable}"
    );

    // Commit with the OUTDATED plan: witness fails -> abort (incl. reset of the
    // right group) -> re-prepare -> commit. 200 with fresh stable.
    let (code, p2) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "witness cycle commits last: {p2}");
    let stable2 = p2["stable_applied"].as_u64().unwrap();
    assert!(
        stable2 >= sn,
        "re-prepare inoculates the CURRENT state: {stable2} >= {sn}"
    );
    assert_ne!(stable2, stable, "plan was swapped (proof: re-prepare)");

    // After the split: the write acked in the window is in the genesis of the
    // right child — public read on all nodes delivers "mid".
    wait_until(Duration::from_secs(30), || async {
        let mut all_two = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                all_two = false;
                break;
            }
        }
        all_two
    })
    .await;
    for h in handles.iter() {
        let res = get_raw(h, bucket, "n2").await;
        assert_eq!(res.status(), 200, "n2 readable at {}", h.rpc_addr);
        let body: Value = res.json().await.unwrap();
        assert_eq!(
            body["etag"], "\"mid\"",
            "no data loss through crash-in-gate"
        );
    }
    // Writes keep flowing, both children are addressed correctly.
    let vl = put_ok(&handles[0], bucket, "a2", "\"L\"").await;
    put_ok(&handles[0], bucket, "zz", "\"R\"").await;
    let a2 = vl["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(applied_at(h, &gkey).await >= a2, "left advances the mother");
        assert!(
            applied_at(h, &rkey).await >= stable2,
            "right group serves from its inoculation point"
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// T13 mandatory gap (b) — STUCK GATE: the rollback POST can
/// fail (network/multi timeout), without TTL the mother would stay
/// blocked forever. Proves the backstop: a forgotten gate releases itself after
/// its deadline (here shortened via `ttl_ms`), writes flow again,
/// and the map stays unchanged (auto-release is no split).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_ttl_releases_abandoned_gate() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let last = put_ok(&handles[0], bucket, "a1", "\"s\"").await;
    let lv = last["version"].as_u64().unwrap();

    let li = config_leader_idx(&handles).await;
    let (code, _plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(b"g\x00m"),
            "replicas_r": handles
                .iter()
                .map(|h| RaftNodeId::from(&h.node_id).to_string())
                .collect::<Vec<_>>(),
        }),
    )
    .await;
    assert_eq!(code, 200, "prepare gated the mother");
    // No commit, no unquiesce — the driver is "crashed". Instead
    // the seam sets the deadline short by hand (ttl_ms; normal operation: 10 s).
    for h in handles.iter() {
        let (c, _b) = g1_post(
            h,
            &format!("/raft/{gkey}/quiesce"),
            &json!({ "gated": true, "ttl_ms": 700 }),
        )
        .await;
        assert_eq!(c, 200);
    }
    tokio::time::sleep(Duration::from_millis(1400)).await;

    // Auto-release: the mother writes again, without anyone having opened it
    // — and without any map change.
    let res = put_raw(
        &handles[0],
        &json!({ "bucket": bucket, "path": "after-ttl", "etag": "\"flow\"" }),
        false,
    )
    .await;
    let code = res.status();
    let text = res.text().await.unwrap_or_default();
    assert_eq!(code, 200, "gate TTL released, writes flow: {text}");
    let v = serde_json::from_str::<Value>(&text).unwrap();
    assert!(v["version"].as_u64().unwrap() > lv);
    for h in handles.iter() {
        assert_eq!(
            status(h).await["shards"],
            json!(1),
            "no map change through ttl"
        );
        assert!(owns_in_range(h, &gkey, b"g\x00m").await, "range unchanged");
    }
    let body: Value = get_raw(&handles[0], bucket, "after-ttl")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"flow\"");

    for h in handles {
        h.shutdown().await;
    }
}

/// T14 review C1 (regression): the reset/drop guard must read the COMMITTED
/// config map, not the <=2 s watcher copy. After a real commit
/// the right group stands in both maps — split-reset and split-drop on
/// their nodes must give 409 AND the rows must stay untouched
/// (data-destruction class: a guard against the poorer map let the
/// purge through).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_reset_refuses_map_live_group() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let split_key: Vec<u8> = b"g\x00m".to_vec();
    let gid = group_id_for_range(b"");
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);
    put_ok(&handles[0], bucket, "a1", "s").await;
    let _ = put_ok(&handles[0], bucket, "z9", "keep").await;

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({ "group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r }),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");
    let (code, _c) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit");
    wait_until(Duration::from_secs(30), || async {
        let mut all_two = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                all_two = false;
            }
        }
        all_two
    })
    .await;

    // Baseline: right group serves and carries its rows.
    let mut base_applied = Vec::new();
    for h in handles.iter() {
        base_applied.push(applied_at(h, &rkey).await);
    }
    let mut leader_hits = 0usize;
    for h in handles.iter() {
        let (c, body) = g1_get(
            h,
            &format!("/raft/{rkey}/list"),
            &[("prefix", format!("{bucket}\u{0}")), ("limit", "10".into())],
        )
        .await;
        if c == 200 {
            leader_hits += 1;
            let keys: Vec<&str> = body["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["key"].as_str().unwrap_or(""))
                .collect();
            assert_eq!(
                keys,
                vec!["g\0z9"],
                "right rows before the attempt: {keys:?}"
            );
        }
    }
    assert_eq!(leader_hits, 1, "exactly one right leader lists");

    // Reset/drop attempts on EVERY node: both verbs must give 409.
    for h in handles.iter() {
        let (c, body) = g1_post(h, &format!("/raft/{rkey}/split-reset"), &json!({})).await;
        assert_eq!(c, 409, "reset on map-active group: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap_or("")
                .contains("in the committed map"),
            "reason names the committed map: {body}"
        );
        let (c, _b) = g1_post(h, &format!("/raft/{rkey}/split-drop"), &json!({})).await;
        assert_eq!(c, 409, "drop on map-active group");
    }

    // Proof of integrity: applied unchanged, leader lists the same
    // row, new right write keeps serving (group neither stopped nor
    // purged), public read correct.
    for (i, h) in handles.iter().enumerate() {
        assert_eq!(
            applied_at(h, &rkey).await,
            base_applied[i],
            "node {}: applied unchanged after 409",
            h.rpc_addr
        );
    }
    let v = put_ok(&handles[0], bucket, "z10", "R").await;
    let vz = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= vz,
            "right group keeps serving"
        );
    }
    let g = get_raw(&handles[0], bucket, "z9").await;
    let body: Value = g.json().await.unwrap();
    assert_eq!(body["etag"], "keep");

    for h in handles {
        h.shutdown().await;
    }
}

/// T14 review C1 (driver level): a second prepare for the same
/// (old, split_key) AFTER the commit — the node sees with a held
/// watcher copy still the full mother range and would let compute_plan
/// happen — must break HARD at the ship pre-run at the 409 of the authority guard:
/// no split-start, no install, no purge on the
/// living right group; role-open back (rollback funnel) and
/// the mother writes again immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_prepare_after_commit_aborts_not_purges() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let split_key: Vec<u8> = b"g\x00m".to_vec();
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);
    put_ok(&handles[0], bucket, "a1", "s").await;
    let _ = put_ok(&handles[0], bucket, "z9", "keep").await;

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({ "group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r }),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");

    // Freeze the watcher copy of the driver node, THEN commit: li sees
    // the old (full) range forever — the second prepare therefore runs
    // deterministically with an outdated view against the fresh config map.
    handles[li].meta().unwrap().set_map_frozen(true);
    let (code, _c) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit (fresh-map timeout on li included)");
    assert!(
        owns_in_range(&handles[li], &gkey, &split_key).await,
        "li keeps the old range (injection works)"
    );

    // Baseline of the right group.
    let mut base_applied = Vec::new();
    for h in handles.iter() {
        base_applied.push(applied_at(h, &rkey).await);
    }

    // Second prepare, same (old, split_key): ship lead-in hits 409 ->
    // HARD abort (500), not warning + marching on.
    let (code, body) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({ "group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r }),
    )
    .await;
    assert_eq!(code, 500, "second prepare breaks hard: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or("")
            .contains("in the committed map"),
        "reason: right group is map-active: {body}"
    );

    // Integrity: right applied unchanged (no stop/purge/rewrite),
    // its row serves, map unchanged, and the mother writes IMMEDIATELY
    // again (abort ran through the rollback funnel — no waiting for the
    // Gate-TTL).
    for (i, h) in handles.iter().enumerate() {
        assert_eq!(
            applied_at(h, &rkey).await,
            base_applied[i],
            "node {}: right group survives unchanged",
            h.rpc_addr
        );
    }
    let mut right_served = false;
    for h in handles.iter() {
        let (c, body) = g1_get(
            h,
            &format!("/raft/{rkey}/list"),
            &[("prefix", format!("{bucket}\u{0}")), ("limit", "10".into())],
        )
        .await;
        if c == 200 {
            let keys: Vec<&str> = body["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["key"].as_str().unwrap_or(""))
                .collect();
            assert!(keys.contains(&"g\0z9"), "right row intact: {keys:?}");
            right_served = true;
        }
    }
    assert!(right_served, "right group keeps serving");
    let t = std::time::Instant::now();
    let v = put_ok(&handles[(li + 1) % handles.len()], bucket, "a2", "L").await;
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "mother writes immediately after abort (no TTL force): {:?}",
        t.elapsed()
    );
    let va = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &gkey).await >= va,
            "rollback opened all gates"
        );
    }
    wait_until(Duration::from_secs(20), || async {
        let mut all_two = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                all_two = false;
            }
        }
        all_two
    })
    .await;

    handles[li].meta().unwrap().set_map_frozen(false);
    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 16 e2e: auto-split via the planner threshold (meta_split_size_bytes).
// ---------------------------------------------------------------------------

/// Three [raft] nodes with their own auto-split size threshold; other
/// thresholds stay default (500 writes/s — never reached here).
async fn boot_3_split(size: u64) -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "a1"),
        plan_node(dir.path(), "a2"),
        plan_node(dir.path(), "a3"),
    ];
    let members = members_of(&nodes);
    let mut handles = Vec::new();
    for n in nodes.iter() {
        let mut cfg = raft_node_config(
            n,
            dir.path(),
            &cluster,
            &members,
            handles.iter().map(|h: &NodeHandle| h.rpc_addr).collect(),
        );
        cfg.raft.as_mut().unwrap().meta_split_size_bytes = Some(size);
        handles.push(start(cfg).await.unwrap());
    }
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if config_version(h).await < 3 {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles)
}

/// Minimal PUT without etag/size/meta_json: the row value is exactly
/// `{"etag":null,"size":null,"meta_json":null}` = 42 bytes — so the
/// group size (key.len + value.len over all rows) in the test is
/// exactly controllable. 36 keys (7 B key) = 36 x 49 = 1764 B.
async fn put_min(h: &NodeHandle, path: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let res = put_raw(h, &json!({ "bucket": "b", "path": path }), false).await;
        let status = res.status();
        if status == 200 {
            return res.json().await.unwrap();
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("put b/{path}: no 200, last status {status}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Core promise Task 16: three nodes with `meta_split_size_bytes = 1024`, one
/// shard exceeds the threshold — the planner (config leader, 10 s tick)
/// fetches the median key at the shard leader and runs the EXISTING
/// driver pipeline; the map shows exactly two children (with a full set:
/// rows 18/18, each ~880 B < threshold — stable, no re-split), writes go
/// continues, they land on both sides of the median at the right child, and the
/// cursor walk over the merge list shows every key exactly once.
/// The median itself is asserted as range membership (no fixed
/// index), so a mid-write flight under extreme CI load does not flake at the pin
/// — the 10 s anchor logic makes it unlikely anyway.
///
/// Timing anchor: the test waits for a FRESH stats reading with
/// size 0 (directly after a planner tick) and only then writes the 36
/// keys — they are through at the latest in the next 10 s, so no
/// split can start in the middle of the write window with a subset (that would move the
/// median asserts and raise one child over the threshold).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_split_threshold() {
    let (_dir, handles) = boot_3_split(1024).await;

    // (1) Init shard from the planner (T11 path), without any manual step.
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
    let li = config_leader_idx(&handles).await;
    let gid0 = group_id_for_range(b"");

    // (2) Anchor: fresh stats tick with size 0 (before any write).
    wait_until(Duration::from_secs(45), || async {
        status(&handles[li]).await["meta_stats"]
            .as_array()
            .is_some_and(|a| {
                a.iter()
                    .any(|e| e["group_id"] == json!(gid0.0) && e["size_bytes"] == json!(0))
            })
    })
    .await;

    // (3) 36 keys x 49 B = 1764 B > 1024 (and < 2 x 1024: after the
    // median split both children are UNDER the threshold -> shards==2 is
    // the stable end state, not a run-through item).
    for i in 0..36 {
        put_min(&handles[0], &format!("k{i:04}")).await;
    }

    // (4) The next tick (10 s) sees the exceedance, the flight
    // (median query + prepare + commit) runs ~2-8 s. Budget 90 s: covers
    // also absorbs a botched first flight with one-tick backoff.
    wait_until(Duration::from_secs(90), || async {
        status(&handles[li]).await["shards"] == json!(2)
    })
    .await;

    // (5) Map shape on the config leader: left = mother id with the median
    // as end, right = new id from the boundary, both epoch 2, range
    // gapless. The median pin is framed as range membership
    // (k0001..=k0035): a mid-write flight under extreme CI load would have
    // a different count median — the invariants (BOTH children occupied,
    // boundary within the written keys) stay deterministic.
    let map = handles[li].config_role().unwrap().local_shard_map().await;
    assert_eq!(map.shards.len(), 2);
    let left = &map.shards[&gid0];
    let right_ids: Vec<_> = map.shards.keys().copied().filter(|k| *k != gid0).collect();
    assert_eq!(right_ids.len(), 1);
    let right = &map.shards[&right_ids[0]];
    assert!(
        left.end.as_slice() > &b"b\x00k0000"[..] && left.end.as_slice() <= &b"b\x00k0035"[..],
        "split key lies within the written keys (median, not edge): {:?}",
        String::from_utf8_lossy(&left.end)
    );
    assert_eq!(right.start, left.end);
    assert!(left.start.is_empty() && right.end.is_empty());
    assert_eq!(right.id, group_id_for_range(&left.end));
    assert_eq!((left.epoch, right.epoch), (2, 2));

    // (6) Writes keep running and land on both sides of the median at the
    // RIGHT child: owns witness at BOTH children, all-applied ack
    // proven directly via the G1 applied route per child.
    let vlo = put_min(&handles[0], "a0").await["version"]
        .as_u64()
        .unwrap();
    let vhi = put_min(&handles[0], "zz").await["version"]
        .as_u64()
        .unwrap();
    put_min(&handles[0], "fin").await;
    let lkey = meta_group_key(gid0);
    let rkey = meta_group_key(right.id);
    assert!(
        owns_in_range(&handles[li], &lkey, b"b\x00a0").await,
        "left below median"
    );
    assert!(
        !owns_in_range(&handles[li], &rkey, b"b\x00a0").await,
        "right does not see a0"
    );
    assert!(
        owns_in_range(&handles[li], &rkey, b"b\x00zz").await,
        "right above median"
    );
    assert!(
        !owns_in_range(&handles[li], &lkey, b"b\x00zz").await,
        "left does not see zz"
    );
    for h in handles.iter() {
        assert!(
            applied_at(h, &lkey).await >= vlo,
            "all-applied links ({}): {}",
            h.rpc_addr,
            vlo
        );
        assert!(
            applied_at(h, &rkey).await >= vhi,
            "all-applied right ({}): {}",
            h.rpc_addr,
            vhi
        );
        for p in ["a0", "zz"] {
            let res = get_raw(h, "b", p).await;
            assert_eq!(
                res.status(),
                200,
                "get {p} at {}: split keyspace",
                h.rpc_addr
            );
        }
    }

    // (7) Cursor walk (max_keys 16, merge over both children): all 39
    // keys EXACTLY once and sorted — no duplicates at the boundary,
    // no losses.
    let seen: Vec<String> = list_all(&handles[0], "b", "", "", 16)
        .await
        .iter()
        .map(entry_path)
        .collect();
    let mut expected: Vec<String> = (0..36).map(|i| format!("k{i:04}")).collect();
    expected.extend(["a0".to_string(), "fin".to_string(), "zz".to_string()]);
    expected.sort();
    assert_eq!(seen.len(), expected.len(), "no duplicates/gaps in the walk");
    assert_eq!(
        seen, expected,
        "complete sorted keyspace over both children"
    );

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Plan 5 Task 3 (closes the Plan-3-S2 finding): keyspace separation between
// the public /v1/meta API and the object register. Register rows
// live under the SAME key form (`bucket\0path`, object_key = MetaKey::
// encode) in the SAME meta SM — a meta API client could otherwise overwrite a
// register row with a MetaRecord value: parse_register
// fails, the S3 GET 500s, and the chunk GC counts the row as
// unparsed -> their chunks become orphan candidates. The fence runs
// VALUE-level (strict parse_register check, api.rs `register_shaped`):
// a row that parses as ObjectRegister belongs to the data path — PUT/
// DELETE on it -> 400 `register_keyspace`, GET -> 404, LIST lets them
// be gone. NO key migration: old rows are register-shaped and immediately
// fenced. The data path itself (S3 put/get/delete -> commit_register/
// client_write) bypasses the public handlers completely.
// ---------------------------------------------------------------------------

/// Hex encoding for the G1 register route (key_hex/value_hex).
fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Write a register row via the OWN data path: G1 route
/// `/v1/object/register` (commit_register/client_write). The route
/// does NOT forward itself (one-attempt pattern) — so try every node;
/// exactly one is the leader of the meta group.
async fn register_put(handles: &[NodeHandle], key: &[u8], value: &[u8]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        for h in handles {
            let res = reqwest::Client::new()
                .post(url(h, "/v1/object/register"))
                .header("x-nodar-raft", support::SECRET)
                .json(&json!({ "key_hex": hex(key), "value_hex": hex(value) }))
                .send()
                .await
                .expect("node answers");
            if res.status().is_success() {
                return;
            }
            // 503 = follower (the route does not forward) — next
            // node, then retry.
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("register_put: no 200 over all nodes");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Check a register row via the G1 read route (linearizable; follower
/// -> 503, so also try every node).
async fn register_get(handles: &[NodeHandle], key: &[u8]) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        for h in handles {
            let res = reqwest::Client::new()
                .get(url(h, "/v1/object/register"))
                .header("x-nodar-raft", support::SECRET)
                .query(&[("key_hex", hex(key))])
                .send()
                .await
                .expect("node answers");
            if res.status().is_success() {
                return res.json().await.unwrap();
            }
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("register_get: no 200 over all nodes");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Core promise of the keyspace fence: a register row created via the data path
/// is invisible to the public meta API and
/// untouchable — PUT/DELETE on it 400 `register_keyspace`, GET 404, LIST
/// a PUT on it is fenced away, the row itself survives. The fence is VALUE-
/// based, not key-based: a MetaRecord under the SAME key form
/// (`bucket\0path`, different bucket/path combination) serves unchanged.
/// Also the fence applies over the forward path (follow -> leader):
/// the 400 body survives the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_keyspace_fence_from_meta_api() {
    let (_dir, handles) = cluster_with_shard().await;
    // Warmup: get the meta group into run (election + bootstrap).
    put_ok(&handles[0], "warmup", "k", "\"w\"").await;

    // A real register row via the data path (G1 route).
    let reg = nodaric_meta::ObjectRegister {
        size: 7,
        etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
        manifest_hash: [0xAB; 32],
        mtime_ms: 1_764_979_200_000,
        content_type: None,
    };
    let reg_value = nodaric_meta::register_bytes(&reg);
    let reg_key = nodaric_meta::object_key("fence", "obj.bin");
    register_put(&handles, &reg_key, &reg_value).await;

    // (1) PUT on the register row — the Plan-3-S2 attack itself
    // (overwrite with MetaRecord form) -> 400 `register_keyspace`.
    let res = put_raw(
        &handles[0],
        &json!({
            "bucket": "fence",
            "path": "obj.bin",
            "etag": "\"attacker\"",
            "size": 1,
        }),
        false,
    )
    .await;
    assert_eq!(res.status(), 400, "PUT on register row fenced");
    let body: Value = res.json().await.unwrap();
    assert_eq!(
        body["error"], "register_keyspace",
        "code in the 400 body: {body}"
    );

    // (2) GET on the register row -> 404 (fail-closed: the row is
    // served by the data path; for the meta API it does not exist —
    // not distinguishable from a missing meta row, no leak).
    let res = get_raw(&handles[0], "fence", "obj.bin").await;
    assert_eq!(res.status(), 404, "GET on register row fenced");

    // (3) DELETE on the register row -> 400 `register_keyspace`.
    let res = delete_raw(&handles[0], "fence", "obj.bin", false).await;
    assert_eq!(res.status(), 400, "DELETE on register row fenced");
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["error"], "register_keyspace");

    // (4) LIST does not let the register row appear.
    let res = list_raw(&handles[0], "fence", "", "", 10, None).await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert!(
        body["entries"].as_array().unwrap().is_empty(),
        "register row not listed: {body}"
    );

    // (5) The row survives (data path property): the G1 read route
    // shows the same value — none of the fences reached it.
    let got = register_get(&handles, &reg_key).await;
    assert_eq!(got["found"], json!(true));
    assert_eq!(
        got["value_hex"],
        json!(hex(&reg_value)),
        "register row unchanged"
    );

    // (6) Value-based, not key-based: same bucket, different path —
    // a MetaRecord under `bucket\0path` (same key form as a
    // register row) serves unchanged.
    let v = put_ok(&handles[0], "fence", "meta.txt", "\"m1\"").await;
    assert!(v["version"].as_u64().unwrap() >= 1);
    let res = get_raw(&handles[1], "fence", "meta.txt").await;
    assert_eq!(res.status(), 200, "MetaRecord keeps serving");
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["etag"], "\"m1\"");
    let res = delete_raw(&handles[0], "fence", "meta.txt", false).await;
    assert_eq!(res.status(), 204, "MetaRecord deletion still 204");

    // (7) Fence over the forward path: a follow request is forwarded to the
    // leader — THERE the same fence runs, and the
    // 400 body survives the relay. Find follow: hop-marked PUT
    // -> 503 at the follow (no second forward), 200 at the leader (pattern from
    // write_on_follower_forwards_once).
    let mut follow = None;
    for (i, h) in handles.iter().enumerate() {
        let res = put_raw(
            h,
            &json!({ "bucket": "hopfence", "path": format!("p{i}"), "etag": "\"h\"" }),
            true,
        )
        .await;
        if res.status().as_u16() == 503 {
            follow = Some(i);
            break;
        }
    }
    let fi = follow.expect("two followers, one leader");
    let res = put_raw(
        &handles[fi],
        &json!({
            "bucket": "fence",
            "path": "obj.bin",
            "etag": "\"attacker\"",
            "size": 1,
        }),
        false,
    )
    .await;
    assert_eq!(
        res.status(),
        400,
        "fence applies over the forward path (follow {fi})"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["error"], "register_keyspace");

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Plan 6 Task 8 (backlog): the LIST cursor must NEVER name a register row.
// Register rows dominate a truncated scan here: with max_keys=2 the scan
// ends on a register row (reg0), so the naive cursor would name it. The
// cursor must be the last LISTABLE key; the page walk then covers exactly
// the meta rows, each exactly once.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_cursor_never_names_register_row() {
    let (_dir, handles) = cluster_with_shard().await;
    // Warmup: get the meta group into run (election + bootstrap).
    put_ok(&handles[0], "warmup", "k", "\"w\"").await;

    let bucket = "cursorb";
    // Sorted order in the bucket: a-meta, reg0..reg4, z-meta1, z-meta2 —
    // the register rows sit BETWEEN the meta rows and dominate the first
    // page (max_keys=2 scans a-meta + reg0).
    for path in ["a-meta", "z-meta1", "z-meta2"] {
        put_ok(&handles[0], bucket, path, "\"m\"").await;
    }
    let reg = nodaric_meta::ObjectRegister {
        size: 7,
        etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
        manifest_hash: [0xAB; 32],
        mtime_ms: 1_764_979_200_000,
        content_type: None,
    };
    let reg_value = nodaric_meta::register_bytes(&reg);
    let reg_paths: Vec<String> = (0..5).map(|i| format!("reg{i}")).collect();
    for p in &reg_paths {
        register_put(&handles, &nodaric_meta::object_key(bucket, p), &reg_value).await;
    }

    // Page 1 (max_keys=2): truncated, and the cursor must not be a
    // register row's path.
    let res = list_raw(&handles[0], bucket, "", "", 2, None).await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(
        body["truncated"].as_bool().unwrap(),
        true,
        "listable keys wait behind the page: {body}"
    );
    let cursor = body["next_start_after"]
        .as_str()
        .expect("cursor with truncated=true");
    assert!(
        !reg_paths.contains(&cursor.to_string()),
        "cursor must never name a register row: {cursor}"
    );

    // Walk with the same page size: exactly the three meta rows, each
    // exactly once — no register row, no gap, no duplicate.
    let seen: Vec<String> = list_all(&handles[0], bucket, "", "", 2)
        .await
        .iter()
        .map(entry_path)
        .collect();
    assert_eq!(
        seen,
        vec![
            "a-meta".to_string(),
            "z-meta1".to_string(),
            "z-meta2".to_string()
        ],
        "walk covers exactly the listable keys"
    );

    for h in handles {
        h.shutdown().await;
    }
}
