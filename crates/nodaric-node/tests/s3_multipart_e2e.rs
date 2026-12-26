//! Plan 3, Task 12: multipart upload e2e on the REAL node router (pattern
//! s3_object_e2e): CreateMultipartUpload/UploadPart/CompleteMultipartUpload/
//! AbortMultipartUpload/ListParts via the dedicated [s3] port, signed
//! with SigV4. The test signer is deliberately SELF-CONTAINED (Task-10/11-
//! pattern); dynamic date (Plan 5, Task 9): the ±15-minute skew-
//! window rejects older fixed dates (20200101) — stamps from
//! `support::now_amz_stamp`.
//!
//! Covered (brief steps + ledger mandatory):
//! - multipart_full_flow: 2 Parts of 16 MiB -> complete -> GET identical
//!   bytes -> ETag ends on "-2" -> HEAD size 32 MiB.
//! - multipart_abort_removes_part_chunks: abort deletes ONLY the row
//!   (row-only, ledger H1 — the part chunks will lie as orphans
//!   behind); the orphan sweep (grace 0, test seam) collects them —
//!   inventory witness (part chunks gone) + session row gone + object 404.
//! - complete_idempotent_same_result: same complete call after success ->
//!   same result (register is the truth).
//! - listparts_sorted: parts 3/1/2 -> list sorted; unknown/completed ->
//!   404 NoSuchUpload.
//! - part_size_validation: non-last part < 5 MiB -> EntityTooSmall; last part
//!   < 5 MiB -> allowed; partNumber boundaries -> InvalidArgument.
//! - sweeper_collects_stale_sessions: test seam upload_sweep_age=0 — abandoned
//!   session is collected (chunks + row gone), a LIVE session
//!   no longer blocks the delete part (GC-freezer condition, Task-7 review).
//! - multipart_full_flow_on_follower (Task 13): the whole flow + abort on
//!   a meta follower (session row read forwards to the leader).

mod support;

use std::time::Duration;

// `Digest` is the same trait (re-export from `digest`) for MD5 and SHA256 —
// imported once, both types get their `digest` methods.
use md5::{Digest, Md5};
use nodaric_config::{BucketProtection, ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_data::write::commit_register;
use nodaric_meta::gc_chunks::{orphan_sweep, SweepDeps, UPLOAD_SWEEP_AGE};
use nodaric_meta::{session_bytes, session_key, MetaCmd, PartMeta, SessionPhase, SessionRow};
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use sha2::Sha256;
use support::{
    config_version, members_of, now_amz_stamp, plan_node, raft_node_config, status, wait_until,
    SECRET,
};

// ---------------------------------------------------------------------------
// Eigenstaendiger SigV4-Test-Signer (AWS4-HMAC-SHA256, Service s3) —
// same wire rules as s3_object_e2e (raw query pairs 1:1, sorted).
// ---------------------------------------------------------------------------

const REGION: &str = "us-east-1";
/// Hash of the empty body — reads/deletes/aborts have an empty body.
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
/// Provides Authorization + the x-amz-date stamp used (Plan 5, Task 9:
/// dynamic date — the skew window accepts only current time).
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
/// `body`: optional body (the payload hash is then computed over the content
/// — part puts sign the real stream with it).
// shortcut: 8 arguments — the signer mirrors the wire form 1:1; splitting
// would be less clear here (test code, no product contract).
#[allow(clippy::too_many_arguments)]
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

/// MD5 hex of a content (part ETag / single-part rule).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    let out: [u8; 16] = h.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

/// MD5 raw bytes of a content (multipart ETag rule: concat of the part MD5s).
fn md5_raw(bytes: &[u8]) -> [u8; 16] {
    let mut h = Md5::new();
    h.update(bytes);
    h.finalize().into()
}

/// BLAKE3 hex of a content (storage key of the part chunks — inventory witness).
fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes)
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

// ---------------------------------------------------------------------------
// Cluster base: three [raft] nodes with S3 port + init shard (pattern
// s3_object_e2e::boot_3 — deterministic, not waiting for the planner tick).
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

/// Seed the init shard over the full range by hand (pattern s3_bucket_e2e).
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

/// Index of the node whose local meta group leads the init shard — writes
/// and linearizable reads run there.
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

/// Create an S3 user via the G1-admin route (Task 8).
async fn create_s3_user(leader: &NodeHandle) -> (String, String) {
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/s3-users", leader.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"access_key": ""}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    (
        body["access_key"].as_str().unwrap().to_string(),
        body["secret"].as_str().unwrap().to_string(),
    )
}

/// create bucket via S3 (preparation).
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

/// Raw scan of the object group at the leader (T9/T10 pattern): all rows under
/// `prefix` — witness for register and session rows.
async fn scan_rows(h: &NodeHandle, prefix: &str) -> Vec<Value> {
    let gkey = nodaric_meta::meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .query(&[("prefix", prefix.to_string()), ("limit", "50".to_string())])
        .send()
        .await
        .expect("leader-list answers");
    assert_eq!(
        res.status(),
        200,
        "leader scan at the leader {}",
        h.rpc_addr
    );
    let body: Value = res.json().await.unwrap();
    body["entries"].as_array().cloned().unwrap_or_default()
}

/// Inventory of a node (Task-2 route, G1 header): sorted hex hashes.
async fn inventory_of(h: &NodeHandle) -> Vec<String> {
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/data/inventory", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 200, "inventory at {}", h.rpc_addr);
    res.json::<Value>()
        .await
        .unwrap()
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_str().expect("hex string").to_string())
        .collect()
}

/// Direct chunk POST at a node (G1 header) — stores a chunk WITHOUT
/// register (pattern data_e2e: orphan/session simulator).
async fn chunk_post(h: &NodeHandle, hex: &str, content: &[u8]) {
    let res = reqwest::Client::new()
        .post(format!(
            "http://{}/v1/data/chunk/{hex}?size={}",
            h.rpc_addr,
            content.len()
        ))
        .header("x-nodar-raft", SECRET)
        .body(content.to_vec())
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 200, "chunk {hex} at {}", h.rpc_addr);
}

// ---------------------------------------------------------------------------
// Multipart helpers (wire form)
// ---------------------------------------------------------------------------

/// POST ?uploads — CreateMultipartUpload; returns the uploadId from the XML.
async fn initiate(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
) -> (u16, String) {
    let res = s3_req(
        client,
        reqwest::Method::POST,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        "uploads",
        ak,
        secret,
        None,
    )
    .send()
    .await
    .unwrap();
    let status = res.status().as_u16();
    let body = res.text().await.unwrap();
    let upload_id = body
        .split("<UploadId>")
        .nth(1)
        .and_then(|s| s.split("</UploadId>").next())
        .unwrap_or_default()
        .to_string();
    (status, upload_id)
}

/// PUT ?partNumber=N&uploadId= — UploadPart; provides status + ETag header.
// shortcut: 9 arguments — mirrors the wire form 1:1 (test helper like the
// signer; splitting would be less clear here).
#[allow(clippy::too_many_arguments)]
async fn upload_part(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    content: &[u8],
) -> (u16, Option<String>) {
    let res = s3_req(
        client,
        reqwest::Method::PUT,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        &format!("partNumber={part_number}&uploadId={upload_id}"),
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

/// POST ?uploadId= with complete-multipart-upload XML — returns status + body.
// shortcut: 8 arguments — mirrors the wire form 1:1 (test helper like the
// signer; splitting would be less clear here).
#[allow(clippy::too_many_arguments)]
async fn complete(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[(u32, &str)],
) -> (u16, String) {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for (n, etag) in parts {
        xml.push_str(&format!(
            "<Part><PartNumber>{n}</PartNumber><ETag>\"{etag}\"</ETag></Part>"
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    let res = s3_req(
        client,
        reqwest::Method::POST,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        &format!("uploadId={upload_id}"),
        ak,
        secret,
        Some(xml.as_bytes()),
    )
    .send()
    .await
    .unwrap();
    let status = res.status().as_u16();
    let body = res.text().await.unwrap();
    (status, body)
}

/// GET ?uploadId= — ListParts; provides status + body.
async fn list_parts(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> (u16, String) {
    let res = s3_req(
        client,
        reqwest::Method::GET,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        &format!("uploadId={upload_id}"),
        ak,
        secret,
        None,
    )
    .send()
    .await
    .unwrap();
    let status = res.status().as_u16();
    let body = res.text().await.unwrap();
    (status, body)
}

/// DELETE ?uploadId= — AbortMultipartUpload; returns the status.
async fn abort(
    client: &reqwest::Client,
    s3: std::net::SocketAddr,
    ak: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> u16 {
    let res = s3_req(
        client,
        reqwest::Method::DELETE,
        s3,
        &format!("/v1/s3/{bucket}/{key}"),
        &format!("uploadId={upload_id}"),
        ak,
        secret,
        None,
    )
    .send()
    .await
    .unwrap();
    res.status().as_u16()
}

/// Deterministic content of the given size (pattern data_e2e/s3_object_e2e).
fn content_of(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 251) as u8).collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: 2 Parts à 16 MiB (gesamt 32 MiB) -> complete -> GET
/// identical bytes -> ETag ends on "-2" -> HEAD size 32 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_full_flow() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    // (1) Initiate -> 200 + UploadId.
    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "large.bin").await;
    assert_eq!(status, 200, "Initiate: {upload_id}");
    assert_eq!(upload_id.len(), 16, "UploadId = 16 Hex: {upload_id}");
    assert!(upload_id.bytes().all(|b| b.is_ascii_hexdigit()));

    // (2) Two parts à 16 MiB — ETag per part = MD5 of the part (quoted).
    let part1 = content_of(16 * 1024 * 1024);
    let part2 = content_of(16 * 1024 * 1024);
    let mut full = part1.clone();
    full.extend_from_slice(&part2);
    let (st1, etag1) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "large.bin",
        &upload_id,
        1,
        &part1,
    )
    .await;
    assert_eq!(st1, 200, "UploadPart 1");
    assert_eq!(
        etag1.as_deref(),
        Some(format!("\"{}\"", md5_hex(&part1)).as_str()),
        "Part-ETag = MD5 (gequotet)"
    );
    let (st2, etag2) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "large.bin",
        &upload_id,
        2,
        &part2,
    )
    .await;
    assert_eq!(st2, 200, "UploadPart 2");
    assert_eq!(
        etag2.as_deref(),
        Some(format!("\"{}\"", md5_hex(&part2)).as_str()),
        "Part-ETag 2"
    );

    // (3) Complete -> 200 + ETag = md5(concat of the part MD5s)-2 (S3 rule).
    let mut concat = Vec::new();
    concat.extend_from_slice(&md5_raw(&part1));
    concat.extend_from_slice(&md5_raw(&part2));
    let expected_etag = format!("{}-2", md5_hex(&concat));
    let (st, body) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "large.bin",
        &upload_id,
        &[
            (1, etag1.clone().unwrap().trim_matches('"')),
            (2, etag2.clone().unwrap().trim_matches('"')),
        ],
    )
    .await;
    assert_eq!(st, 200, "Complete: {body}");
    assert!(
        body.contains(&format!("<ETag>\"{expected_etag}\"</ETag>")),
        "Complete-ETag md5-N: {body}"
    );
    assert!(body.contains("<CompleteMultipartUploadResult>"), "{body}");

    // (4) GET: identical 32-MiB bytes.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/large.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let etag_header = res
        .headers()
        .get("etag")
        .map(|v| v.to_str().unwrap().to_string());
    let got = res.bytes().await.unwrap();
    assert_eq!(got.len(), 32 * 1024 * 1024, "32 MiB");
    assert_eq!(got.as_ref(), full.as_slice(), "bytes identical");
    assert_eq!(
        etag_header.as_deref(),
        Some(format!("\"{expected_etag}\"").as_str()),
        "GET-ETag = Multipart-ETag"
    );

    // (5) HEAD: size 32 MiB in the Content-Length header.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/multipart/large.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok()),
        Some((32 * 1024 * 1024).to_string().as_str()),
        "HEAD size = 32 MiB"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 2: abort deletes ONLY the session row (row-only, ledger
/// H1 — the content-addressed store shares chunks of identical content; the
/// only safe chunk deleter is the reference-checked orphan GC).
/// After the row deleter the part chunks are orphans: the orphan sweep
/// here (grace 0, test seam — pattern sweeper_collects_stale_sessions)
/// collects them, so the inventory witness "parts gone" stays (r=3
/// means every chunk lies everywhere). The session row is gone and the
/// Object does not exist.
///
/// Task 9 note: this scenario pins the RF path — the bucket default is
/// now EC(2,1) (ec-hybrid plan, Task 2), so the test patches the bucket
/// protection to Replication{3} before the part upload (the EC abort/GC
/// story is Task 10/12 scope).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_abort_removes_part_chunks() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let leader_idx = meta_leader_idx(&handles).await;
    let s3 = handles[leader_idx].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;
    // RF scenario (doc: "r=3 means every chunk lies everywhere") — the
    // bucket default is EC(2,1) (ec-hybrid plan): patch the protection
    // back to Replication{3} for this test.
    let r = handles[l]
        .config_role()
        .expect("config role")
        .execute(ConfigCmd::SetBucketProtection {
            name: "multipart".into(),
            protection: BucketProtection::Replication { factor: 3 },
        })
        .await
        .expect("SetBucketProtection");
    assert!(r.ok, "SetBucketProtection rejected: {:?}", r.reason);
    // Propagation: the S3 node reads the protection from its local map.
    wait_until(Duration::from_secs(30), || async {
        let Some(role) = handles[leader_idx].config_role() else {
            return false;
        };
        let map = role.local_shard_map().await;
        map.buckets
            .get("multipart")
            .map(|b| b.protection == BucketProtection::Replication { factor: 3 })
            .unwrap_or(false)
    })
    .await;

    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "abort.bin").await;
    assert_eq!(status, 200);

    // One part >= 5 MiB (so the abort does not hang on the complete schema).
    let part = content_of(5 * 1024 * 1024);
    let part_hex = blake3_hex(&part);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "abort.bin",
        &upload_id,
        1,
        &part,
    )
    .await;
    assert_eq!(st, 200);

    // Witnesses before the abort: part chunk on every node, session row there.
    for h in &handles {
        assert!(
            inventory_of(h).await.contains(&part_hex),
            "part chunk lies on {} before the abort",
            h.rpc_addr
        );
    }
    assert_eq!(
        scan_rows(&handles[leader_idx], "!uploads/multipart/")
            .await
            .len(),
        1,
        "session row exists"
    );

    // Abort -> 204.
    assert_eq!(
        abort(
            &client,
            s3,
            &ak,
            &secret,
            "multipart",
            "abort.bin",
            &upload_id
        )
        .await,
        204,
        "Abort"
    );

    // Orphan recovery (Task 7 GC): after the row deleter
    // the part chunks reference nothing anymore (row gone, no
    // object register) — the sweep with grace 0 (test seam, pattern
    // sweeper_collects_stale_sessions) collects them as orphans.
    // upload_sweep_age is irrelevant here (the row is already gone —
    // pure phase-2 orphan path).
    let meta = handles[leader_idx].meta_arc().expect("meta-service");
    let rep = orphan_sweep(&SweepDeps {
        role: handles[leader_idx].config_role().expect("config role"),
        meta: &meta,
        grace: Duration::ZERO,
        upload_sweep_age: UPLOAD_SWEEP_AGE,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep.deleted, 3, "part chunk on 3 owners collected as orphan");

    // File truth: part chunk gone everywhere.
    for h in &handles {
        assert!(
            !inventory_of(h).await.contains(&part_hex),
            "part chunk gone from {} after the abort",
            h.rpc_addr
        );
    }
    // Session row gone; object does not exist.
    assert!(
        scan_rows(&handles[leader_idx], "!uploads/multipart/")
            .await
            .is_empty(),
        "session row gone after the abort"
    );
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/abort.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404, "no object after the abort");

    // Abort again -> 404 NoSuchUpload (the session is gone).
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "abort.bin",
        &upload_id,
    )
    .await;
    assert_eq!(st, 404, "ListParts after abort: {body}");
    assert!(body.contains("<Code>NoSuchUpload</Code>"), "{body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Deliverable 3: same complete call after success -> same result
/// (register is the truth; idempotent-success instead of S3 error —
/// documented choice in the report).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_idempotent_same_result() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "single.bin").await;
    assert_eq!(status, 200);

    // A last part may be arbitrarily small (S3 rule).
    let part = content_of(1024 * 1024);
    let part_etag = md5_hex(&part);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "single.bin",
        &upload_id,
        1,
        &part,
    )
    .await;
    assert_eq!(st, 200);

    let expected_etag = format!("{}-1", md5_hex(&md5_raw(&part)));
    let parts = [(1u32, part_etag.as_str())];
    let (st1, body1) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "single.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st1, 200, "first Complete: {body1}");
    assert!(
        body1.contains(&format!("<ETag>\"{expected_etag}\"</ETag>")),
        "{body1}"
    );

    // Replay: same call -> same result (200, same ETag).
    let (st2, body2) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "single.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st2, 200, "Complete-Replay: {body2}");
    assert!(
        body2.contains(&format!("<ETag>\"{expected_etag}\"</ETag>")),
        "replay ETag like the first complete: {body2}"
    );

    // And the object is readable (the truth sits in the register).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/single.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), part.as_slice());

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Deliverable 3: ListParts sorted (upload order 3/1/2 -> list
/// 1/2/3); unknown uploadId -> 404 NoSuchUpload; after complete -> 404.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listparts_sorted() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "sorted.bin").await;
    assert_eq!(status, 200);

    // Deliberately out of order: 3, 1, 2 (each 5 MiB, so complete
    // later still meets the 5-MiB rule for the non-last ones).
    let part = content_of(5 * 1024 * 1024);
    let etags = [
        (3u32, md5_hex(&part)),
        (1, md5_hex(&part)),
        (2, md5_hex(&part)),
    ];
    for (n, _) in &etags {
        let (st, _) = upload_part(
            &client,
            s3,
            &ak,
            &secret,
            "multipart",
            "sorted.bin",
            &upload_id,
            *n,
            &part,
        )
        .await;
        assert_eq!(st, 200, "UploadPart {n}");
    }

    // List: part numbers ascending 1/2/3, each with size + ETag.
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "sorted.bin",
        &upload_id,
    )
    .await;
    assert_eq!(st, 200, "ListParts: {body}");
    let numbers: Vec<u32> = body
        .split("<PartNumber>")
        .skip(1)
        .filter_map(|s| s.split("</PartNumber>").next()?.parse().ok())
        .collect();
    assert_eq!(numbers, vec![1, 2, 3], "sorted: {body}");
    assert!(
        body.contains(&format!("<ETag>\"{}\"</ETag>", md5_hex(&part))),
        "{body}"
    );
    assert!(body.contains("<Size>5242880</Size>"), "{body}");
    assert!(body.contains("<ListPartsResult"), "{body}");

    // unknown UploadId -> 404 NoSuchUpload.
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "sorted.bin",
        "0000000000000000",
    )
    .await;
    assert_eq!(st, 404, "{body}");
    assert!(body.contains("<Code>NoSuchUpload</Code>"), "{body}");

    // After complete: 404 NoSuchUpload (the row is gone with the register).
    let same_etag = md5_hex(&part);
    let parts = [
        (1u32, same_etag.as_str()),
        (2, same_etag.as_str()),
        (3, same_etag.as_str()),
    ];
    let (st, _) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "sorted.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st, 200);
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "sorted.bin",
        &upload_id,
    )
    .await;
    assert_eq!(st, 404, "ListParts after complete: {body}");
    assert!(body.contains("<Code>NoSuchUpload</Code>"), "{body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Deliverable 5 (S3 rule): non-last part < 5 MiB -> 400
/// EntityTooSmall (checked at complete); last part < 5 MiB -> allowed;
/// partNumber outside 1..=10000 -> InvalidArgument.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn part_size_validation() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    // (1) Partial part (no. 1) under 5 MiB + last part -> complete fails.
    let (status, upload_id) =
        initiate(&client, s3, &ak, &secret, "multipart", "too-small.bin").await;
    assert_eq!(status, 200);
    let small = content_of(4 * 1024 * 1024);
    let last = content_of(1024 * 1024);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "too-small.bin",
        &upload_id,
        1,
        &small,
    )
    .await;
    assert_eq!(st, 200);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "too-small.bin",
        &upload_id,
        2,
        &last,
    )
    .await;
    assert_eq!(st, 200);
    let small_etag = md5_hex(&small);
    let last_etag = md5_hex(&last);
    let parts = [(1u32, small_etag.as_str()), (2, last_etag.as_str())];
    let (st, body) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "too-small.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st, 400, "EntityTooSmall: {body}");
    assert!(body.contains("<Code>EntityTooSmall</Code>"), "{body}");

    // (2) Single (last) part under 5 MiB -> allowed.
    let (status, upload_id2) = initiate(&client, s3, &ak, &secret, "multipart", "einzel.bin").await;
    assert_eq!(status, 200);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "einzel.bin",
        &upload_id2,
        1,
        &small,
    )
    .await;
    assert_eq!(st, 200);
    let (st, body) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "einzel.bin",
        &upload_id2,
        &[(1u32, small_etag.as_str())],
    )
    .await;
    assert_eq!(st, 200, "small last part is allowed: {body}");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/einzel.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), small.as_slice());

    // (3) partNumber boundaries: 0 and 10001 -> InvalidArgument (raw text for
    // the XML code — upload_part returns only status + ETag header). Small
    // body: the check is query-based; a large body would leave
    // the server's early-answer/body-write race (BrokenPipe) open in the
    // test — the check itself is independent of the body size.
    let tiny = content_of(1024);
    for bad in [0u32, 10001] {
        let res = s3_req(
            &client,
            reqwest::Method::PUT,
            s3,
            "/v1/s3/multipart/einzel.bin",
            &format!("partNumber={bad}&uploadId={upload_id2}"),
            &ak,
            &secret,
            Some(&tiny),
        )
        .send()
        .await
        .unwrap();
        assert_eq!(res.status(), 400, "partNumber {bad}");
        let body = res.text().await.unwrap();
        assert!(body.contains("<Code>InvalidArgument</Code>"), "{body}");
    }

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Deliverable 4 (Task-7 review condition / GC freezer): the sweeper
/// collects abandoned sessions (seam `upload_sweep_age = 0`: part chunks
/// + row gone, orphans next to it) — and a LIVE (unripe) session row
/// no longer blocks the delete part: a second sweep with default deadline
/// deletes the orphan despite the live row (under the old blocker rule the
/// delete part would have been frozen there) and protects the part chunk of the
/// live session (in-flight protection).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sweeper_collects_stale_sessions() {
    let (dir, handles) = boot_3().await;
    let li = meta_leader_idx(&handles).await;
    let meta = handles[li].meta_arc().expect("meta-service");

    // (1) Abandoned session: place part chunk directly on all nodes
    // (no upload via the S3 surface — the row is here per
    // Group commit planted, created_at = 0 -> ancient) + orphan A.
    let part = content_of(100 * 1024);
    let part_hex = blake3_hex(&part);
    for h in &handles {
        chunk_post(h, &part_hex, &part).await;
    }
    let owners: Vec<RaftNodeId> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id))
        .collect();
    let row = SessionRow {
        phase: SessionPhase::Open,
        created_at_ms: 0,
        parts: vec![PartMeta {
            part_number: 1,
            offset: 0,
            len: part.len() as u64,
            hash: *blake3::hash(&part).as_bytes(),
            md5: md5_raw(&part),
            size: part.len() as u64,
            owners,
            ec: None,
        }],
    };
    let stale_key = session_key("multipart", "orphan.bin", "aabbccddeeff0011");
    commit_register(
        &meta,
        MetaCmd::Put {
            key: stale_key.clone(),
            value: session_bytes(&row),
        },
    )
    .await
    .expect("session row planted");
    let orphan_a = b"orphan-a-without-session".to_vec();
    let orphan_a_hex = blake3_hex(&orphan_a);
    for h in &handles {
        chunk_post(h, &orphan_a_hex, &orphan_a).await;
    }

    // Sweep 1: upload_sweep_age = 0 (test seam) — every session is ripe.
    let rep = orphan_sweep(&SweepDeps {
        role: handles[li].config_role().expect("config role"),
        meta: &meta,
        grace: Duration::ZERO,
        upload_sweep_age: Duration::ZERO,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep.session_rows, 1, "one row scanned");
    assert_eq!(rep.sessions_expired, 1, "abandoned session collected");
    assert_eq!(
        rep.session_chunks_deleted, 3,
        "part chunk on 3 owners targeted deleted"
    );
    assert_eq!(rep.deleted, 3, "orphan-a on 3 nodes (phase 2 ran)");
    // File truth: part chunk + orphan gone everywhere.
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            !inv.contains(&part_hex),
            "part chunk gone from {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&orphan_a_hex),
            "orphan-a gone from {}",
            h.rpc_addr
        );
    }
    // Row truth: the session row is gone.
    assert!(
        scan_rows(&handles[li], "!uploads/").await.is_empty(),
        "session row gone"
    );

    // (2) GC freeze condition: a LIVE (unripe) row may not
    // Do not freeze the delete part. Fresh row + part chunk B + orphan B.
    let part_b = content_of(64 * 1024);
    let part_b_hex = blake3_hex(&part_b);
    for h in &handles {
        chunk_post(h, &part_b_hex, &part_b).await;
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let live_row = SessionRow {
        phase: SessionPhase::Open,
        created_at_ms: now_ms,
        parts: vec![PartMeta {
            part_number: 1,
            offset: 0,
            len: part_b.len() as u64,
            hash: *blake3::hash(&part_b).as_bytes(),
            md5: md5_raw(&part_b),
            size: part_b.len() as u64,
            owners: handles
                .iter()
                .map(|h| RaftNodeId::from(&h.node_id))
                .collect(),
            ec: None,
        }],
    };
    let live_key = session_key("multipart", "alive.bin", "ff00112233445566");
    commit_register(
        &meta,
        MetaCmd::Put {
            key: live_key,
            value: session_bytes(&live_row),
        },
    )
    .await
    .expect("live session row planted");
    let orphan_b = b"orphan-b-next-to-live-session".to_vec();
    let orphan_b_hex = blake3_hex(&orphan_b);
    for h in &handles {
        chunk_post(h, &orphan_b_hex, &orphan_b).await;
    }

    // Sweep 2: upload_sweep_age = default (86400 s) — the fresh row is
    // NOT ripe; the delete part must still run.
    let rep2 = orphan_sweep(&SweepDeps {
        role: handles[li].config_role().expect("config role"),
        meta: &meta,
        grace: Duration::ZERO,
        upload_sweep_age: UPLOAD_SWEEP_AGE,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep2.session_rows, 1, "live row counted");
    assert_eq!(rep2.sessions_expired, 0, "fresh row stays");
    assert_eq!(
        rep2.session_chunks_deleted, 0,
        "part chunk of the live session stays (in-flight)"
    );
    assert_eq!(
        rep2.deleted, 3,
        "orphan-b collected despite live row — phase 2 ran (GC not frozen)"
    );
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            inv.contains(&part_b_hex),
            "part chunk of the live session stays on {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&orphan_b_hex),
            "orphan-b gone from {}",
            h.rpc_addr
        );
    }
    assert_eq!(
        scan_rows(&handles[li], "!uploads/").await.len(),
        1,
        "live row stays"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Task 13 (read-forwarding): multipart full flow on a meta FOLLOWER —
/// the session row read forwards to the meta-shard leader (G1),
/// parts/commits follow the follower write pattern. Afterwards readable at the leader
/// ; abort also via the follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_full_flow_on_follower() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let leader_idx = meta_leader_idx(&handles).await;
    let leader_s3 = handles[leader_idx].s3_addr.unwrap();
    let follower_idx = [0, 1, 2].into_iter().find(|i| *i != leader_idx).unwrap();
    let follower_s3 = handles[follower_idx].s3_addr.unwrap();
    create_bucket(&client, leader_s3, &ak, &secret, "mp-follower").await;

    // Secure bucket view to the follower (config apply lag ms).
    wait_until(Duration::from_secs(10), || async {
        let res = s3_req(
            &client,
            reqwest::Method::GET,
            follower_s3,
            "/v1/s3/mp-follower",
            "list-type=2",
            &ak,
            &secret,
            None,
        )
        .send()
        .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;

    // Full flow via the follower: initiate + 2 parts + ListParts + complete.
    let (status, upload_id) =
        initiate(&client, follower_s3, &ak, &secret, "mp-follower", "f.bin").await;
    assert_eq!(status, 200, "initiate via follower");
    let part1 = content_of(16 * 1024 * 1024);
    let part2 = content_of(5 * 1024 * 1024);
    let mut full = part1.clone();
    full.extend_from_slice(&part2);
    let (st1, etag1) = upload_part(
        &client,
        follower_s3,
        &ak,
        &secret,
        "mp-follower",
        "f.bin",
        &upload_id,
        1,
        &part1,
    )
    .await;
    assert_eq!(st1, 200, "UploadPart 1 via follower");
    let (st2, etag2) = upload_part(
        &client,
        follower_s3,
        &ak,
        &secret,
        "mp-follower",
        "f.bin",
        &upload_id,
        2,
        &part2,
    )
    .await;
    assert_eq!(st2, 200, "UploadPart 2 via follower");
    let (lst, lbody) = list_parts(
        &client,
        follower_s3,
        &ak,
        &secret,
        "mp-follower",
        "f.bin",
        &upload_id,
    )
    .await;
    assert_eq!(lst, 200, "ListParts via follower: {lbody}");
    assert!(lbody.contains("<PartNumber>1</PartNumber>"), "{lbody}");
    assert!(lbody.contains("<PartNumber>2</PartNumber>"), "{lbody}");
    let etag1 = etag1.expect("ETag Part 1").trim_matches('"').to_string();
    let etag2 = etag2.expect("ETag Part 2").trim_matches('"').to_string();
    let (cst, cbody) = complete(
        &client,
        follower_s3,
        &ak,
        &secret,
        "mp-follower",
        "f.bin",
        &upload_id,
        &[(1, etag1.as_str()), (2, etag2.as_str())],
    )
    .await;
    assert_eq!(cst, 200, "complete via follower: {cbody}");

    // The object is fully readable at the leader.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        leader_s3,
        "/v1/s3/mp-follower/f.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap().as_ref(), full.as_slice());

    // Abort via the follower: 204, then ListParts -> 404 NoSuchUpload.
    let (status2, upload_id2) =
        initiate(&client, follower_s3, &ak, &secret, "mp-follower", "f2.bin").await;
    assert_eq!(status2, 200);
    assert_eq!(
        abort(
            &client,
            follower_s3,
            &ak,
            &secret,
            "mp-follower",
            "f2.bin",
            &upload_id2
        )
        .await,
        204,
        "abort via follower"
    );
    let (lst2, _) = list_parts(
        &client,
        follower_s3,
        &ak,
        &secret,
        "mp-follower",
        "f2.bin",
        &upload_id2,
    )
    .await;
    assert_eq!(lst2, 404, "session gone after abort");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Task 13: PARALLEL UploadParts into the same session — aws-cli/s3transfer
/// uploads parts simultaneously; the atomic leader-side merge
/// (`/v1/object/session-part` under per-session mutex) must not lose updates
/// lose. 4 parallel parts -> complete -> object fully readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_parts_do_not_lose_updates() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "parallel").await;

    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "parallel", "p.bin").await;
    assert_eq!(status, 200, "Initiate");

    // 4 parts (5/6/7/8 MiB — all >= 5-MiB rule for non-last parts),
    // send at the same time.
    let sizes_mib = [5usize, 6, 7, 8];
    let contents: Vec<Vec<u8>> = sizes_mib
        .iter()
        .map(|m| content_of(m * 1024 * 1024))
        .collect();
    let mut futs = Vec::new();
    for (i, content) in contents.iter().enumerate() {
        futs.push(upload_part(
            &client,
            s3,
            &ak,
            &secret,
            "parallel",
            "p.bin",
            &upload_id,
            (i + 1) as u32,
            content,
        ));
    }
    let results = futures::future::join_all(futs).await;

    let mut full = Vec::new();
    let mut declared: Vec<(u32, String)> = Vec::new();
    for (i, ((st, etag), content)) in results.into_iter().zip(contents.iter()).enumerate() {
        assert_eq!(st, 200, "parallel UploadPart {}", i + 1);
        declared.push((
            (i + 1) as u32,
            etag.expect("ETag-Header").trim_matches('"').to_string(),
        ));
        full.extend_from_slice(content);
    }
    let declared_refs: Vec<(u32, &str)> = declared.iter().map(|(n, e)| (*n, e.as_str())).collect();
    let (cst, cbody) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "parallel",
        "p.bin",
        &upload_id,
        &declared_refs,
    )
    .await;
    assert_eq!(cst, 200, "complete after parallel parts: {cbody}");

    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/parallel/p.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.bytes().await.unwrap().as_ref(),
        full.as_slice(),
        "no part lost"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
