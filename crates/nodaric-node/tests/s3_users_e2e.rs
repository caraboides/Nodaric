//! Task 8: end-to-end proof of user management — an ACTIVE secret
//! authenticates against the real S3 API, a REVOKED secret is rejected
//! with AccessDenied (revocation works end-to-end through the real S3
//! path). Pattern: s3_object_e2e (boot_3 + self-contained SigV4 signer)
//! for the S3 side, the config/UI routes for the lifecycle.
//!
//! Covered:
//! - active_secret_authenticates_revoked_secret_denied: create user +
//!   secret (config routes) -> bucket + object PUT/GET with the active
//!   secret (200) -> revoke -> retry -> 403 AccessDenied (GET and PUT);
//!   user delete blocked while a secret exists (409 has_secrets, the
//!   revoked one included) -> delete secret + user (200).
//! - users_ui_write_forwards_from_follower: every user write through the
//!   UI routes of a FOLLOWER (create user, create secret, revoke, delete
//!   secret, delete user) — one-time forward to the leader; the
//!   forwarded secret authenticates over S3 while active and is denied
//!   after revoke (parity with ui_buckets_e2e::follower_forwards_bucket_write).
//!
//! Secrets never leak: the assertions run through S3 auth; the plaintext
//! exists only in the test memory and is never logged.

mod support;

use std::time::Duration;

use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use sha2::Sha256;
use support::{
    config_version, members_of, now_amz_stamp, plan_node, raft_node_config, status, wait_until,
    SECRET,
};

// ---------------------------------------------------------------------------
// Self-contained SigV4 signer (same wire rules as s3_object_e2e — the
// anchoring stays on the implementation side).
// ---------------------------------------------------------------------------

const REGION: &str = "us-east-1";
/// Hash of the empty body — reads/deletes have an empty body.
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
/// wire value of x-amz-content-sha256 (hex of the body or empty body).
/// The date is dynamic (support::now_amz_stamp — inside the ±15-minute
/// skew window).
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
/// `body`: optional body (the payload hash is then computed over the
/// content — the PUT signs the real body with it).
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
    let (auth, amz) = sign(
        method.as_str(),
        path,
        query,
        &host,
        access_key,
        secret,
        &payload,
    );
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

/// MD5 hex of a content (S3 single-part rule — expectation for ETag).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------------------
// Cluster base: three [raft] nodes with S3 port + init shard (pattern
// s3_object_e2e::boot_3 — deterministic, not waiting for the planner tick).
// ---------------------------------------------------------------------------

async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "s1"),
        plan_node(dir.path(), "s2"),
        plan_node(dir.path(), "s3"),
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

/// Seed the init shard over the full range by hand (pattern s3_object_e2e).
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
/// S3 requests run there (register writes commit there).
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
// Config-route helpers (the lifecycle lives behind /v1/config/*).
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

/// Create a secret for a user via the config route. The plaintext is
/// delivered exactly once in the response — the test keeps it in memory
/// and never logs it.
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

/// Revoke a secret via the config route; 200 on success.
async fn revoke_secret(leader: &NodeHandle, access_key: &str) {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/s3-users", leader.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"access_key": access_key, "revoked": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "secret revoked");
}

/// Delete a secret via the config route; 200 on success.
async fn delete_secret(leader: &NodeHandle, access_key: &str) {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/s3-users", leader.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"access_key": access_key, "removed": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "secret deleted");
}

/// Delete a user via the config route; returns (status, code) — the
/// caller asserts (200 ok, 409 has_secrets while a secret exists).
async fn delete_user(leader: &NodeHandle, name: &str) -> (u16, Option<String>) {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/users", leader.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"name": name, "removed": true}))
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    let code = res
        .json::<Value>()
        .await
        .ok()
        .and_then(|b| b["code"].as_str().map(String::from));
    (status, code)
}

// ---------------------------------------------------------------------------
// S3 helpers
// ---------------------------------------------------------------------------

/// Create a bucket via S3 (signed with the active secret).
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

/// PUT an object via S3; returns (status, ETag header).
async fn put_object(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    content: &[u8],
) -> (u16, Option<String>) {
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
    let status = res.status().as_u16();
    let etag = res
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    (status, etag)
}

/// GET an object via S3; returns the response.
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

/// Wait until the secret is applied on the S3 path of `s3` (the meta
/// leader can differ from the config leader — apply lag in ms; without
/// this the first signed request can be an InvalidAccessKeyId from the
/// local view read). Probe: ListBuckets (200 once the user is known).
async fn wait_secret_on_s3(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
) {
    wait_until(Duration::from_secs(30), || async {
        let res = s3_req(
            client,
            reqwest::Method::GET,
            s3,
            "/v1/s3/",
            "",
            ak,
            secret,
            None,
        )
        .send()
        .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Steps 1-2: the end-to-end revocation proof. Active secret:
/// bucket + object PUT/GET authenticate (200, identical bytes, ETag =
/// MD5). Revoke via the config route -> the S3 path rejects the secret:
/// retry GET and PUT -> 403 AccessDenied. User delete blocked while the
/// (revoked) secret exists -> 409 has_secrets; delete secret -> 200;
/// delete user -> 200.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_secret_authenticates_revoked_secret_denied() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];

    // User + secret (the plaintext exists once here; never logged).
    create_user(leader, "e2e-user").await;
    let (ak, secret) = create_secret(leader, "e2e-user").await;

    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    wait_secret_on_s3(&client, s3, &ak, &secret).await;

    // ACTIVE secret: bucket + object PUT/GET authenticate.
    create_bucket(&client, s3, &ak, &secret, "revoked-test").await;
    let content = b"e2e content for the revoke proof".to_vec();
    let (status, etag) = put_object(
        &client,
        s3,
        &ak,
        &secret,
        "revoked-test",
        "note.txt",
        &content,
    )
    .await;
    assert_eq!(status, 200, "PUT object with the active secret");
    assert_eq!(
        etag.expect("PUT provides ETag header").trim_matches('"'),
        md5_hex(&content),
        "ETag = MD5 of the content"
    );
    let res = get_object(&client, s3, &ak, &secret, "revoked-test", "note.txt").await;
    assert_eq!(res.status(), 200, "GET object with the active secret");
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());

    // REVOKE (config route) -> 200.
    revoke_secret(leader, &ak).await;

    // REVOKED secret: retry -> 403 AccessDenied (GET and PUT). The wait
    // covers the apply lag when the S3 node is not the config leader.
    wait_until(Duration::from_secs(30), || async {
        let res = get_object(&client, s3, &ak, &secret, "revoked-test", "note.txt").await;
        res.status().as_u16() == 403
    })
    .await;
    let res = get_object(&client, s3, &ak, &secret, "revoked-test", "note.txt").await;
    assert_eq!(res.status(), 403, "GET with the revoked secret");
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "error XML: {body}"
    );
    let (status, _) = put_object(
        &client,
        s3,
        &ak,
        &secret,
        "revoked-test",
        "again.txt",
        &content,
    )
    .await;
    assert_eq!(status, 403, "PUT with the revoked secret");

    // User delete blocked while a secret exists (the revoked one
    // included) -> 409 has_secrets.
    let (status, code) = delete_user(leader, "e2e-user").await;
    assert_eq!(status, 409, "user delete blocked by the secret");
    assert_eq!(code.as_deref(), Some("has_secrets"));

    // Cleanup: delete secret -> 200; then the user -> 200.
    delete_secret(leader, &ak).await;
    let (status, _) = delete_user(leader, "e2e-user").await;
    assert_eq!(status, 200, "user delete after the secret is gone");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

// ---------------------------------------------------------------------------
// Follower forward (parity with ui_buckets_e2e::follower_forwards_bucket_write):
// every user write through the UI routes of a follower node.
// ---------------------------------------------------------------------------

/// 64-character lowercase hex like the CLI creation (G1 contract of the token route).
fn test_token(fill: u8) -> String {
    format!("{fill:02x}").repeat(32)
}

/// Create an admin token via the G1 route; returns the id (16 lowercase hex).
async fn create_token(leader: &NodeHandle, token: &str) -> String {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/admin-tokens", leader.rpc_addr))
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

/// Wait for the local view of the leader (apply-lag-free on the leader).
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
            .post(format!("http://{}/v1/ui/login", h.ui_addr))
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
        .request(method, format!("http://{}{}", h.ui_addr, path))
        .header("cookie", format!("nodaric_ui_session={cookie}"));
    if write {
        b = b.header("x-nodar-ui", "1");
    }
    b
}

/// Parity test: every user write through the UI routes of a FOLLOWER —
/// create user (201), create secret (200, the leader generates the
/// plaintext), then the secret authenticates over S3 while active; revoke
/// via the follower (204) -> the S3 path rejects the secret (403
/// AccessDenied); delete secret + user via the follower (204). This closes
/// the users-forward gap the bucket surface already covers
/// (ui_buckets_e2e::follower_forwards_bucket_write).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn users_ui_write_forwards_from_follower() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let follower = &handles[(l + 1) % 3];

    // Admin token + login on the FOLLOWER (own session store).
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(follower, &token).await;

    // Create user via the follower -> 201 (forwarded).
    let res = ui_req(
        &client,
        follower,
        reqwest::Method::POST,
        "/v1/ui/users",
        &cookie,
    )
    .json(&json!({"name": "fwd-user"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201, "user create via follower (forward)");

    // Create secret via the follower -> 200 (forwarded; the leader
    // generates the plaintext and returns it in the body).
    let res = ui_req(
        &client,
        follower,
        reqwest::Method::POST,
        "/v1/ui/users/secrets",
        &cookie,
    )
    .json(&json!({"owner": "fwd-user", "label": "via-follower"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "secret create via follower (forward)");
    let body: Value = res.json().await.unwrap();
    let ak = body["access_key"].as_str().unwrap().to_string();
    let secret = body["secret"].as_str().unwrap().to_string();

    // The forwarded secret authenticates over S3 (active): bucket +
    // object PUT/GET.
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    wait_secret_on_s3(&client, s3, &ak, &secret).await;
    create_bucket(&client, s3, &ak, &secret, "fwd-bucket").await;
    let content = b"written with a forwarded secret".to_vec();
    let (status, _) =
        put_object(&client, s3, &ak, &secret, "fwd-bucket", "fwd.txt", &content).await;
    assert_eq!(status, 200, "PUT with the forwarded secret");
    let res = get_object(&client, s3, &ak, &secret, "fwd-bucket", "fwd.txt").await;
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());

    // Revoke via the follower -> 204 (forwarded); the S3 path then
    // rejects the secret -> 403 AccessDenied.
    let res = ui_req(
        &client,
        follower,
        reqwest::Method::POST,
        &format!("/v1/ui/users/secrets/{ak}/revoke"),
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204, "revoke via follower (forward)");
    wait_until(Duration::from_secs(30), || async {
        let res = get_object(&client, s3, &ak, &secret, "fwd-bucket", "fwd.txt").await;
        res.status().as_u16() == 403
    })
    .await;
    let res = get_object(&client, s3, &ak, &secret, "fwd-bucket", "fwd.txt").await;
    assert_eq!(res.status(), 403, "GET with the revoked secret");
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "error XML: {body}"
    );

    // Delete secret + user via the follower -> 204 (forwarded).
    let res = ui_req(
        &client,
        follower,
        reqwest::Method::DELETE,
        &format!("/v1/ui/users/secrets/{ak}"),
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204, "secret delete via follower (forward)");
    let res = ui_req(
        &client,
        follower,
        reqwest::Method::DELETE,
        "/v1/ui/users/fwd-user",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204, "user delete via follower (forward)");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
