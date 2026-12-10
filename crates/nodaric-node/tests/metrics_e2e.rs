//! Metrics e2e (design 2026-12-09, package B, Task 9): real S3 traffic
//! shows up in GET /v1/ui/metrics. Pattern: s3_users_e2e (boot_3 +
//! self-contained SigV4 signer + config routes) and ui_buckets_e2e (UI
//! login). The counters are RAM-only and per node — the S3 requests run
//! on the meta leader's S3 port and the metrics endpoint reads that same
//! node's registry.
//!
//! Secrets never leak: the plaintext exists only in this test memory and
//! is never logged.

mod support;

use std::time::Duration;

use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use support::{
    config_version, members_of, now_amz_stamp, plan_node, raft_node_config, status, wait_until,
    SECRET,
};

// ---------------------------------------------------------------------------
// Self-contained SigV4 signer (same wire rules as s3_users_e2e — the
// anchoring stays on the implementation side).
// ---------------------------------------------------------------------------

const REGION: &str = "us-east-1";
/// Hash of the empty body — reads have an empty body.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn t_sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn t_hmac(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(BLOCK + msg.len());
    inner.extend(k.iter().map(|b| b ^ 0x36));
    inner.extend_from_slice(msg);
    let inner_hash = Sha256::digest(&inner);
    let mut outer = Vec::with_capacity(BLOCK + 32);
    outer.extend(k.iter().map(|b| b ^ 0x5c));
    outer.extend_from_slice(&inner_hash);
    Sha256::digest(&outer).into()
}

/// Signs `method path?query` against the user; `payload_sha256` is the
/// wire value of x-amz-content-sha256. The date is dynamic
/// (support::now_amz_stamp — inside the ±15-minute skew window).
fn sign(
    method: &str,
    path: &str,
    query: &str,
    host: &str,
    access_key: &str,
    secret: &str,
    payload_sha256: &str,
) -> (String, String) {
    let (date, amz_date) = now_amz_stamp();
    let mut pairs: Vec<(&str, &str)> = if query.is_empty() {
        vec![]
    } else {
        query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| p.split_once('=').unwrap_or((p, "")))
            .collect()
    };
    pairs.sort();
    let canonical_query = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!(
        "{method}\n{path}\n{canonical_query}\nhost:{host}\nx-amz-content-sha256:{payload_sha256}\nx-amz-date:{amz_date}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_sha256}"
    );
    let scope = format!("{date}/{REGION}/s3/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        t_sha256_hex(canonical.as_bytes())
    );
    let mut key = t_hmac(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    key = t_hmac(&key, REGION.as_bytes());
    key = t_hmac(&key, b"s3");
    key = t_hmac(&key, b"aws4_request");
    let sig_hex: String = t_hmac(&key, to_sign.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    (
        format!(
            "AWS4-HMAC-SHA256 Credential={access_key}/{date}/{REGION}/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig_hex}"
        ),
        amz_date,
    )
}

/// Signed request against the S3 port of a node (`query` raw without "?").
fn s3_req(
    client: &reqwest::Client,
    method: reqwest::Method,
    addr: std::net::SocketAddr,
    path: &str,
    query: &str,
    access_key: &str,
    secret: &str,
    body: Option<&[u8]>,
) -> reqwest::RequestBuilder {
    let host = addr.to_string();
    let url = if query.is_empty() {
        format!("http://{host}{path}")
    } else {
        format!("http://{host}{path}?{query}")
    };
    let payload = match body {
        Some(b) => t_sha256_hex(b),
        None => EMPTY_SHA256.to_string(),
    };
    let (auth, amz) = sign(method.as_str(), path, query, &host, access_key, secret, &payload);
    let mut req = client
        .request(method, url)
        .header("authorization", auth)
        .header("x-amz-date", amz)
        .header("x-amz-content-sha256", payload);
    if let Some(b) = body {
        req = req.body(b.to_vec());
    }
    req
}

// ---------------------------------------------------------------------------
// Cluster base: three [raft] nodes with S3 port + init shard (pattern
// s3_users_e2e::boot_3 — deterministic, not waiting for the planner tick).
// ---------------------------------------------------------------------------

async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "m1"),
        plan_node(dir.path(), "m2"),
        plan_node(dir.path(), "m3"),
    ];
    let members = members_of(&nodes);
    let mut cfg_a = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg_a.node.s3_listen = Some("127.0.0.1:0".parse().unwrap());
    let a = start(cfg_a).await.unwrap();
    let mut cfg_b = raft_node_config(&nodes[1], dir.path(), &cluster, &members, vec![a.rpc_addr]);
    cfg_b.node.s3_listen = Some("127.0.0.1:0".parse().unwrap());
    let b = start(cfg_b).await.unwrap();
    let mut cfg_c = raft_node_config(&nodes[2], dir.path(), &cluster, &members, vec![a.rpc_addr]);
    cfg_c.node.s3_listen = Some("127.0.0.1:0".parse().unwrap());
    let c = start(cfg_c).await.unwrap();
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

/// Seed the init shard over the full range by hand (pattern s3_users_e2e).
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

/// Index of the node whose local meta group leads the init shard — the
/// S3 requests run there (register writes commit there), and the metrics
/// endpoint reads THAT node's registry.
async fn meta_leader_idx(handles: &[NodeHandle]) -> usize {
    let gid = group_id_for_range(b"");
    let found = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
    let sink = found.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            let Some(meta) = h.meta_arc() else {
                continue;
            };
            let Some(g) = meta.group(gid).await else {
                continue;
            };
            if g.current_leader().await == Some(RaftNodeId::from(&h.node_id)) {
                sink.store(i, std::sync::atomic::Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    found.load(std::sync::atomic::Ordering::SeqCst)
}

// ---------------------------------------------------------------------------
// Config-route + UI helpers (patterns s3_users_e2e / ui_buckets_e2e).
// ---------------------------------------------------------------------------

/// Create a user via the config route; 200 on success.
async fn create_user(leader: &NodeHandle, name: &str) {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/users", leader.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": name}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "user {name} created");
}

/// Create a secret via the config route; returns (access_key, secret).
async fn create_secret(leader: &NodeHandle, owner: &str) -> (String, String) {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/s3-users", leader.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"access_key": "", "owner": owner, "label": "e2e secret"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "secret created for {owner}");
    let body: Value = res.json().await.unwrap();
    (
        body["access_key"].as_str().unwrap().to_string(),
        body["secret"].as_str().unwrap().to_string(),
    )
}

/// Wait until the secret is applied on the S3 path of `s3` (apply lag in
/// ms; without this the first signed request can be InvalidAccessKeyId).
async fn wait_secret_on_s3(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
) {
    wait_until(Duration::from_secs(30), || async {
        let res = s3_req(client, reqwest::Method::GET, s3, "/v1/s3/", "", ak, secret, None)
            .send()
            .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;
}

/// CreateBucket over S3 (PUT /v1/s3/{bucket}) — 200 or panic.
async fn create_bucket(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
) {
    let res = s3_req(
        client,
        reqwest::Method::PUT,
        s3,
        &format!("/v1/s3/{bucket}"),
        "",
        ak,
        secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "bucket {bucket} created");
}

/// PutObject over S3; returns the status.
async fn put_object(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    content: &[u8],
) -> u16 {
    let res = s3_req(
        client,
        reqwest::Method::PUT,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        "",
        ak,
        secret,
        Some(content),
    )
    .send()
    .await
    .unwrap();
    res.status().as_u16()
}

/// GetObject over S3.
async fn get_object(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
) -> reqwest::Response {
    s3_req(
        client,
        reqwest::Method::GET,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        "",
        ak,
        secret,
        None,
    )
    .send()
    .await
    .unwrap()
}

fn rpc(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

fn ui(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.ui_addr, path)
}

/// 64-character lowercase hex like the CLI creation.
fn test_token(fill: u8) -> String {
    format!("{fill:02x}").repeat(32)
}

/// Create an admin token via the G1 route; returns the id.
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

/// Wait for the local view of the node to hold the token.
async fn wait_leader_token(h: &NodeHandle, id: &str) {
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = h.config_role() else {
            return false;
        };
        role.local_admin_tokens().await.contains_key(id)
    })
    .await;
}

fn session_cookie_of(res: &reqwest::Response) -> String {
    res.headers()
        .get(reqwest::header::SET_COOKIE)
        .expect("login sets the session cookie")
        .to_str()
        .expect("cookie header is UTF-8")
        .to_string()
        .split(';')
        .next()
        .expect("at least one cookie pair")
        .strip_prefix("nodaric_ui_session=")
        .expect("session cookie name")
        .to_string()
}

/// Login via /v1/ui/login with retry (apply lag); returns the cookie.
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

// ---------------------------------------------------------------------------
// Test
// ---------------------------------------------------------------------------

/// Real S3 traffic shows up in GET /v1/ui/metrics: CreateBucket + PutObject
/// + GetObject over SigV4 on the meta leader's S3 port, then the metrics
/// endpoint on that same node reports the three operations.
#[tokio::test]
async fn s3_traffic_shows_up_in_metrics() {
    let (_dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];

    // S3 user + secret (the plaintext exists once here; never logged).
    create_user(leader, "metrics-user").await;
    let (ak, secret) = create_secret(leader, "metrics-user").await;

    let client = reqwest::Client::new();
    let s3_idx = meta_leader_idx(&handles).await;
    let s3_node = &handles[s3_idx];
    let s3 = s3_node.s3_addr.unwrap();
    wait_secret_on_s3(&client, s3, &ak, &secret).await;

    // Real S3 traffic on the S3 port of the node whose metrics we read.
    create_bucket(&client, s3, &ak, &secret, "metrics-e2e").await;
    let content = b"metrics e2e content".to_vec();
    let status = put_object(&client, s3, &ak, &secret, "metrics-e2e", "note.txt", &content).await;
    assert_eq!(status, 200, "PUT object with the active secret");
    let res = get_object(&client, s3, &ak, &secret, "metrics-e2e", "note.txt").await;
    assert_eq!(res.status(), 200, "GET object with the active secret");

    // UI session on the SAME node (the session store is per node).
    let token = test_token(0xcd);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let cookie = login_on(s3_node, &token).await;

    let res = reqwest::Client::new()
        .get(ui(s3_node, "/v1/ui/metrics"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert!(
        body["since_ms"].as_u64().unwrap() > 0,
        "since_ms is set: {body}"
    );
    let buckets = body["buckets"].as_array().expect("buckets array").clone();
    let m = buckets
        .iter()
        .find(|b| b["bucket"] == json!("metrics-e2e"))
        .expect("the bucket shows up in the metrics");
    assert_eq!(
        m["by_op"]["create_bucket"]["ok"].as_u64().unwrap(),
        1,
        "CreateBucket counted: {m}"
    );
    assert_eq!(
        m["by_op"]["put_object"]["ok"].as_u64().unwrap(),
        1,
        "PutObject counted: {m}"
    );
    assert_eq!(
        m["by_op"]["get_object"]["ok"].as_u64().unwrap(),
        1,
        "GetObject counted: {m}"
    );
    assert!(m["total"].as_u64().unwrap() >= 3, "total >= 3: {m}");
}