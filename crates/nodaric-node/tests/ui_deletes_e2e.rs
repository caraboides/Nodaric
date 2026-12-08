//! Plan 4, Task 6: UI delete jobs e2e on the REAL [raft] node (pattern
//! ui_buckets_e2e/ui_objects_e2e `boot_3`). Covered: the full chain
//! (login -> create -> upload small + 20 MiB -> browse -> download md5 ->
//! delete file -> create folder -> delete folder recursively with
//! dry_run count == delete count -> job polling until done -> bucket recursively
//! delete -> bucket gone), cancel between batches (large prefix:
//! honest counts, rest stays), dry_run changes nothing and the
//! RAM volatility of the registry (node restart -> GET 404).
//!
//! The cancel test plants 2100 register rows: the auto-split thresholds
//! are overwritten in boot (support comment: tests overwrite
//! the fields as needed directly on the config struct), so the write rate
//! of planting does not trigger an auto-split.

mod support;

use std::sync::Arc;
use std::time::Duration;

use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, Planned, SECRET,
};

// ---------------------------------------------------------------------------
// Cluster helpers
// ---------------------------------------------------------------------------

/// Cluster harness: boot_3 like ui_buckets_e2e, but additionally keeps the
/// plant infos (identities + static member list) fixed — the
/// Node restart test needs it, to reboot the same node.
struct Boot {
    dir: tempfile::TempDir,
    handles: Vec<NodeHandle>,
    nodes: Vec<Planned>,
    members: Vec<String>,
    cluster: ClusterKey,
}

/// Three [raft] nodes with committed config members + init shard.
/// Auto-split thresholds raised (see module doc).
async fn boot_3() -> Boot {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = vec![
        plan_node(dir.path(), "d1"),
        plan_node(dir.path(), "d2"),
        plan_node(dir.path(), "d3"),
    ];
    let members = members_of(&nodes);
    let cfg = |p: &Planned, seed: Vec<std::net::SocketAddr>| {
        let mut cfg = raft_node_config(p, dir.path(), &cluster, &members, seed);
        cfg.raft
            .as_mut()
            .expect("[raft] is set")
            .meta_split_writes_per_s = Some(1_000_000);
        cfg
    };
    let a = start(cfg(&nodes[0], vec![])).await.unwrap();
    let b = start(cfg(&nodes[1], vec![a.rpc_addr])).await.unwrap();
    let c = start(cfg(&nodes[2], vec![a.rpc_addr])).await.unwrap();
    let handles = vec![a, b, c];
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;
    seed_init_shard(&handles).await;
    Boot {
        dir,
        handles,
        nodes,
        members,
        cluster,
    }
}

/// Node restart: stop handle (release store file), reboot with the same
/// identity + same static member set. The raft store
/// lies in the data_dir (meta.redb) and survives the restart; the UI registry
/// (RAM) is empty afterwards.
async fn restart_node(b: &mut Boot, idx: usize) {
    let old = b.handles.remove(idx);
    old.shutdown().await;
    let mut cfg = raft_node_config(&b.nodes[idx], b.dir.path(), &b.cluster, &b.members, vec![]);
    cfg.raft
        .as_mut()
        .expect("[raft] is set")
        .meta_split_writes_per_s = Some(1_000_000);
    let h = start(cfg).await.unwrap();
    b.handles.insert(idx, h);
}

/// Index of the config leader (bounded wait, pattern rebuild_e2e).
/// Source = the role's own leader state (`role.is_leader()`), the same
/// source the runtime redirect logic uses. NOT the status field
/// `config_leader`: that is the watcher view of the watched metrics and
/// can lag the real leader under load (observed: status named a node
/// that was not the leader — a job pinned there failed its config
/// write). A single read here was a timing assumption anyway.
async fn config_leader_idx(handles: &[NodeHandle]) -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let found = Arc::new(AtomicUsize::new(usize::MAX));
    let sink = found.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            let Some(role) = h.config_role() else {
                continue;
            };
            if role.is_leader().await {
                sink.store(i, Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    found.load(Ordering::SeqCst)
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
/// apply lag; after a restart the token is applied again from the persisted store
/// — the loop catches the window). Returns the
/// Session-ID.
async fn login_on(h: &NodeHandle, token: &str) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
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
            panic!("login on {} not successful within 30 s", h.ui_addr);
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

/// Write an object register row via the public meta API (pattern
/// s3_bucket_e2e `put_register`).
async fn put_register(h: &NodeHandle, bucket: &str, path: &str) {
    let res = put_register_resp(&reqwest::Client::new(), h.rpc_addr, bucket, path).await;
    assert_eq!(res.status(), 200, "meta/put {bucket}/{path} failed");
}

/// POST /v1/meta/put with bounded 503 retry (Task-5 pattern: ONLY the
/// retryable 503, max 3 attempts, the last answer goes through).
async fn put_register_resp(
    client: &reqwest::Client,
    addr: std::net::SocketAddr,
    bucket: &str,
    path: &str,
) -> reqwest::Response {
    for attempt in 0..3 {
        let res = client
            .post(format!("http://{addr}/v1/meta/put"))
            .json(&json!({"bucket": bucket, "path": path}))
            .send()
            .await
            .unwrap();
        if res.status() != reqwest::StatusCode::SERVICE_UNAVAILABLE || attempt == 2 {
            return res;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    unreachable!("put_register_resp: 3 attempts exhausted")
}

/// Plant `count` register rows under `prefix` — parallel in waves of
/// 150 (each PUT is a single commit of the meta API; the cancel test
/// needs > 1000 keys for a first full batch).
async fn plant_lines(h: &NodeHandle, bucket: &str, prefix: &str, count: usize) {
    let addr = h.rpc_addr;
    let client = reqwest::Client::new();
    for wave in 0..count.div_ceil(150) {
        let mut tasks = Vec::new();
        for i in wave * 150..((wave + 1) * 150).min(count) {
            let client = client.clone();
            let bucket = bucket.to_string();
            let path = format!("{prefix}{i:04}.txt");
            tasks.push(tokio::spawn(async move {
                let res = put_register_resp(&client, addr, &bucket, &path).await;
                assert_eq!(res.status(), 200, "meta/put {bucket}/{path} failed");
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    }
}

/// Waits until the init shard on the local view of `h` has exactly
/// `expected` register rows for the bucket (pattern ui_buckets_e2e; limit 4000
/// for the large cancel test).
async fn wait_register_count(h: &NodeHandle, bucket: &str, expected: usize) {
    wait_until(Duration::from_secs(30), || async {
        let Some(meta) = h.meta_arc() else {
            return false;
        };
        let prefix = nodaric_meta::object_key(bucket, "");
        let Some(handle) = meta.pinned_handle(group_id_for_range(b"")).await else {
            return false;
        };
        match handle.sm.list(&prefix, None, 4000) {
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

fn md5_hex(bytes: &[u8]) -> String {
    Md5::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Create a bucket via the UI route (201).
async fn create_bucket(client: &reqwest::Client, h: &NodeHandle, cookie: &str, name: &str) {
    let res = ui_req(client, h, reqwest::Method::POST, "/v1/ui/buckets", cookie)
        .json(&json!({"name": name}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 201, "bucket creation for {name} failed");
}

/// PUT with bounded retry on 503 (Task-5 pattern: only the retryable
/// 503, max 3 attempts, last answer goes through — asserts stay sharp).
async fn put_resp(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    path: &str,
    body: Vec<u8>,
    content_type: Option<&str>,
) -> reqwest::Response {
    for attempt in 0..3 {
        let mut req = ui_req(client, h, reqwest::Method::PUT, path, cookie).body(body.clone());
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        let res = req.send().await.expect("PUT-Request");
        let retryable = res.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE;
        if !retryable || attempt == 2 {
            return res;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    unreachable!("put_resp: 3 attempts exhausted")
}

/// Upload an object via the UI route (200); returns the response body.
async fn upload(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    path: &str,
    body: Vec<u8>,
) -> Value {
    let res = put_resp(client, h, cookie, path, body, None).await;
    assert_eq!(res.status(), 200, "upload {path} failed");
    res.json().await.unwrap()
}

/// DELETE via the UI route with bounded 503 retry (Task-5 pattern: only
/// the retryable 503, max 3 attempts, last answer goes through — the
/// asserts stay sharp; a single attempt under parallel load can
/// zeitweise scheitern, Repo-Praezedenz task-2/3/4/5).
async fn delete_resp(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    path: &str,
) -> reqwest::Response {
    for attempt in 0..3 {
        let res = ui_req(client, h, reqwest::Method::DELETE, path, cookie)
            .send()
            .await
            .expect("DELETE-Request");
        if res.status() != reqwest::StatusCode::SERVICE_UNAVAILABLE || attempt == 2 {
            return res;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    unreachable!("delete_resp: 3 attempts exhausted")
}

/// Wait for the list answer (apply lag of the merge engine; Task 5 pattern).
async fn wait_listing_result(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    path: &str,
) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let res = ui_req(client, h, reqwest::Method::GET, path, cookie)
            .send()
            .await;
        if let Ok(res) = res {
            if res.status() == 200 {
                if let Ok(v) = res.json::<Value>().await {
                    return v;
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("listing {path} not successful within 20 s");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Polls a dry_run counting until `expected` (apply-lag window like the
/// listing polling of Task 5); returns the count.
async fn wait_dry_run_count(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    method: reqwest::Method,
    path: &str,
    expected: u64,
) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let res = ui_req(client, h, method.clone(), path, cookie).send().await;
        if let Ok(res) = res {
            if res.status() == 200 {
                if let Ok(v) = res.json::<Value>().await {
                    if v["count"].as_u64() == Some(expected) {
                        return expected;
                    }
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("dry_run {path}: count {expected} not reached within 30 s");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Polls the job status (GET /v1/ui/deletes/{job_id}) until `stop` becomes true;
/// returns the last body. Deadline 240 s: one batch is <= 1000 keys,
/// and each key is a linearizable register commit (ReadIndex +
/// commit + all-applied ack) — in the test harness about 76 ms per key, so a
/// full batch is a good minute. Manual loop (pattern
/// wait_listing_result): the result must be readable outside the loop.
async fn wait_job(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    job_id: &str,
    stop: impl Fn(&Value) -> bool,
    label: &str,
) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(240);
    loop {
        let res = ui_req(
            client,
            h,
            reqwest::Method::GET,
            &format!("/v1/ui/deletes/{job_id}"),
            cookie,
        )
        .send()
        .await;
        if let Ok(res) = res {
            if res.status() == 200 {
                if let Ok(v) = res.json::<Value>().await {
                    if stop(&v) {
                        return v;
                    }
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("job {job_id}: {label} not reached within 240 s");
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

/// End-state predicate for wait_job.
fn terminal(v: &Value) -> bool {
    matches!(
        v["state"].as_str(),
        Some("done") | Some("failed") | Some("cancelled")
    )
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1 (full chain): login -> create -> upload small + 20 MiB ->
/// browse -> download md5 -> delete file -> create folder -> folder
/// recursive delete (dry_run count == delete count) -> job polling until done
/// -> bucket recursive delete -> bucket gone.
/// Multi-thread runtime (house pattern of the cluster tests, like the
/// production `#[tokio::main]`): the three in-process nodes need their
/// own workers — on one shared thread the raft heartbeats stall under
/// machine load, elections fire mid-run, and the one-shot config forward
/// of the delete job can land on a node that cannot commit (503).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_chain_login_to_bucket_gone() {
    let b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x21);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    // Run the whole chain on the config leader: bucket create/remove are
    // config writes — on the leader they commit locally, without the
    // one-shot forward to another node (under load that single attempt
    // could land on a node that cannot commit, and the delete job has
    // no auto-retry by contract). Every assertion below stays the same.
    let node = &b.handles[l];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;

    // 1. Create bucket.
    create_bucket(&client, node, &cookie, "full-chain").await;

    // 2. Upload small + 20 MiB.
    let small = b"The small test content.".to_vec();
    let small_body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects/small.txt",
        small.clone(),
    )
    .await;
    assert_eq!(small_body["etag"], json!(md5_hex(&small)));
    let size = 20 * 1024 * 1024;
    let large: Vec<u8> = (0..size as u64).map(|i| (i % 251) as u8).collect();
    let large_body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects/large.bin",
        large.clone(),
    )
    .await;
    assert_eq!(large_body["size"], json!(size));
    assert_eq!(large_body["etag"], json!(md5_hex(&large)));

    // 3. Browse: both keys in the listing.
    let listing: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects?delimiter=/",
    )
    .await;
    let keys: Vec<String> = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap().to_string())
        .collect();
    assert!(
        keys.contains(&"small.txt".to_string()),
        "small.txt in the listing"
    );
    assert!(
        keys.contains(&"large.bin".to_string()),
        "large.bin in the listing"
    );

    // 4. Download md5-identical (small + 20 MiB).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/full-chain/objects/small.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(md5_hex(&res.bytes().await.unwrap()), md5_hex(&small));
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/full-chain/objects/large.bin",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        md5_hex(&res.bytes().await.unwrap()),
        md5_hex(&large),
        "20-MiB download md5-identical"
    );

    // 5. Delete file.
    let res = delete_resp(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects/small.txt",
    )
    .await;
    assert_eq!(res.status(), 204);
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/full-chain/objects/small.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    // 6. Create folder (marker + one child).
    let marker = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects/backup?folder=1",
        b"ignored".to_vec(),
    )
    .await;
    assert_eq!(marker["size"], json!(0));
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects/backup/intern.txt",
        b"i".to_vec(),
    )
    .await;

    // 7. Delete folder recursively: dry_run count first (marker + child = 2).
    wait_dry_run_count(
        &client,
        node,
        &cookie,
        reqwest::Method::POST,
        "/v1/ui/buckets/full-chain/folders/backup/delete?dry_run=true",
        2,
    )
    .await;

    // start job -> 202 {job_id, total_keys}.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/full-chain/folders/backup/delete",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let job_start: Value = res.json().await.unwrap();
    let job_id = job_start["job_id"].as_str().unwrap().to_string();
    assert_eq!(job_start["total_keys"], json!(2));
    assert_eq!(job_id.len(), 16, "job_id is 16 lowercase hex");
    assert!(job_id
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));

    // Status JSON: field contract (kind/bucket/prefix/started_ms/error).
    let status_v: Value = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        &format!("/v1/ui/deletes/{job_id}"),
        &cookie,
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(status_v["id"], json!(job_id));
    assert_eq!(status_v["kind"], json!("folder"));
    assert_eq!(status_v["bucket"], json!("full-chain"));
    assert_eq!(
        status_v["prefix"],
        json!("backup/"),
        "prefix includes the marker itself"
    );
    assert!(status_v["started_ms"].as_u64().unwrap() > 0);
    assert!(status_v["error"].is_null());

    // 8. Job polling until done; dry_run count == delete count.
    let done = wait_job(&client, node, &cookie, &job_id, terminal, "folder job done").await;
    assert_eq!(done["state"], json!("done"));
    assert_eq!(done["deleted_keys"], json!(2));
    assert_eq!(done["total_keys"], json!(2));
    assert!(done["error"].is_null());

    // Folder is gone (marker + child).
    let listing: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/full-chain/objects?prefix=backup",
    )
    .await;
    assert_eq!(
        listing["entries"].as_array().unwrap().len(),
        0,
        "folder content is gone"
    );

    // 9. Bucket recursive delete -> job -> done -> bucket gone.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/full-chain?recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let job_start: Value = res.json().await.unwrap();
    let bucket_job = job_start["job_id"].as_str().unwrap().to_string();
    assert_eq!(job_start["total_keys"], json!(1), "only large.bin left");
    let done = wait_job(
        &client,
        node,
        &cookie,
        &bucket_job,
        terminal,
        "bucket job done",
    )
    .await;
    assert_eq!(done["state"], json!("done"));
    assert_eq!(done["kind"], json!("bucket_recursive"));
    assert_eq!(done["prefix"], json!(""));
    assert_eq!(done["deleted_keys"], json!(1));
    assert!(done["error"].is_null());
    wait_bucket_visible(node, "full-chain", false).await;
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
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .all(|x| x["name"] != json!("full-chain")),
        "bucket is gone"
    );

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}

/// Brief Step 1 (cancel): large prefix (2100 keys = 3 list pages
/// 1000/1000/100). Cancel as soon as the first batch (1000 keys) is reported
/// -> the flag is checked between batches: the second batch still runs
/// (it is large enough so the cancel lands safely in it), then ends
/// but NO LONGER with another batch: state cancelled,
/// deleted_keys honest (2000), the rest (100) stays in the register.
#[tokio::test]
async fn cancel_between_batches() {
    let b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x43);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node = &b.handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "large").await;

    // Large prefix: 2100 register rows under `masses/`.
    plant_lines(node, "large", "masses/", 2100).await;
    wait_register_count(node, "large", 2100).await;

    // Job over the whole folder.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/large/folders/masses/delete",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let body: Value = res.json().await.unwrap();
    let job_id = body["job_id"].as_str().unwrap().to_string();
    assert_eq!(body["total_keys"], json!(2100));

    // Cancel as soon as the first batch (1000 keys) is reported.
    let after_batch1 = wait_job(
        &client,
        node,
        &cookie,
        &job_id,
        |v| v["deleted_keys"].as_u64().unwrap_or(0) >= 1000 || terminal(v),
        "first batch",
    )
    .await;
    assert_eq!(
        after_batch1["state"],
        json!("running"),
        "job must still run when the first batch is reported"
    );
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        &format!("/v1/ui/deletes/{job_id}/cancel"),
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);

    // Checked between batches: cancelled with honest actual state.
    let fin = wait_job(&client, node, &cookie, &job_id, terminal, "end state").await;
    assert_eq!(
        fin["state"],
        json!("cancelled"),
        "flag works between batches"
    );
    let deleted = fin["deleted_keys"].as_u64().unwrap();
    assert!(
        deleted >= 1000,
        "actual state honest (at least the first batch): {deleted}"
    );
    assert!(deleted < 2100, "rest stays: {deleted} of 2100");
    assert!(fin["error"].is_null());

    // The rest really stays in the register; the bucket still exists.
    wait_register_count(node, "large", (2100 - deleted) as usize).await;
    wait_bucket_visible(node, "large", true).await;

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}

/// Brief Step 1: dry_run changes nothing — the counting is reproducible,
/// rows + bucket stay; `?dry_run=false` is NOT dry_run (real job);
/// unknown bucket -> 404; junk folder -> 400 `invalid`;
/// unknown job -> 404 (GET + cancel).
#[tokio::test]
async fn dry_run_changes_nothing() {
    let b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x65);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node = &b.handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "trocken").await;

    // Plant 3 rows under `backup/` (marker + 2 children).
    for path in ["backup/", "backup/a.txt", "backup/b.txt"] {
        put_register(node, "trocken", path).await;
    }
    wait_register_count(node, "trocken", 3).await;

    // dry_run (strict) counts marker + children — twice, reproducible.
    let c1 = wait_dry_run_count(
        &client,
        node,
        &cookie,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/backup/delete?dry_run=true",
        3,
    )
    .await;
    let c2 = wait_dry_run_count(
        &client,
        node,
        &cookie,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/backup/delete?dry_run=true",
        3,
    )
    .await;
    assert_eq!(c1, 3);
    assert_eq!(c2, 3);

    // Review-Focus-2 (final review C1): dry_run wins over recursive — both
    // parameters together: 200 {count}, NO job (no 202).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/trocken?dry_run=true&recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["count"], json!(3), "dry_run counts, no job start");

    // Final review C1: recursive DELETE on unknown bucket -> 404
    // (start_job checks existence before a job is created).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ghost?recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // Changes NOTHING: rows + bucket stay.
    wait_register_count(node, "trocken", 3).await;
    wait_bucket_visible(node, "trocken", true).await;

    // Strict parsing: ?dry_run=false is NOT dry_run -> real job (202).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/backup/delete?dry_run=false",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let body: Value = res.json().await.unwrap();
    assert!(body["job_id"].as_str().is_some());
    assert_eq!(body["total_keys"], json!(3));

    // unknown bucket -> 404 not_found.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/ghost/folders/x/delete?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // NUL in the folder -> 400 invalid (edge validation like Task 5).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/dry/folders/bad%00folder/delete?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid"));

    // unknown job -> 404 (GET + cancel).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/deletes/ffffffffffffffff",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/deletes/ffffffffffffffff/cancel",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}

/// Brief Step 1: the registry is RAM-volatile — after a node restart
/// the job is gone (GET 404, honest); the DATA survives (the bucket is
/// really gone — the job had committed it).
#[tokio::test]
async fn job_gone_after_node_restart_404() {
    let mut b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x87);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node_idx = 0;
    let client = reqwest::Client::new();
    let cookie = login_on(&b.handles[node_idx], &token).await;
    create_bucket(&client, &b.handles[node_idx], &cookie, "volatile").await;
    put_register(&b.handles[0], "volatile", "file.txt").await;
    wait_register_count(&b.handles[0], "volatile", 1).await;

    // Bucket-recursive job on handles[0] — the registry LIVES on the
    // serving node.
    let res = ui_req(
        &client,
        &b.handles[node_idx],
        reqwest::Method::DELETE,
        "/v1/ui/buckets/volatile?recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let job_id: Value = res.json().await.unwrap();
    let job_id = job_id["job_id"].as_str().unwrap().to_string();

    // Let the job run through (done) — afterwards it is in the registry.
    let done = wait_job(
        &client,
        &b.handles[node_idx],
        &cookie,
        &job_id,
        terminal,
        "job done",
    )
    .await;
    assert_eq!(done["deleted_keys"], json!(1));

    // Before the restart: status delivers the job (200).
    let res = ui_req(
        &client,
        &b.handles[node_idx],
        reqwest::Method::GET,
        &format!("/v1/ui/deletes/{job_id}"),
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // NODE RESTART: registry is RAM — the job is gone (404, honest).
    restart_node(&mut b, node_idx).await;
    let restarted = &b.handles[node_idx];
    let cookie2 = login_on(restarted, &token).await;
    let res = ui_req(
        &client,
        restarted,
        reqwest::Method::GET,
        &format!("/v1/ui/deletes/{job_id}"),
        &cookie2,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        res.status(),
        404,
        "registry is RAM-volatile — after restart 404"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // The deletion survives the restart: the bucket is gone (the job had
    // the RemoveBucket commit); only the registry forgot the job.
    let res = ui_req(
        &client,
        restarted,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie2,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .all(|x| x["name"] != json!("volatile")),
        "the deletion survives the restart"
    );

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}
