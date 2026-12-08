//! Plan 3, Task 11: the S3 object surface e2e on the REAL node router
//! (pattern s3_bucket_e2e): Put/Get(+Range)/Head/Delete/Copy + ListObjectsV2
//! via the dedicated [s3] port, signed with SigV4 (no G1 secret on
//! this surface). The test signer is deliberately SELF-CONTAINED (like in
//! Task 10 — the anchoring stays on the implementation side);
//! dynamic date (Plan 5, Task 9): the ±15-minute skew window rejects
//! older fixed dates (20200101) — stamps from `support::now_amz_stamp`.
//!
//! Covered (brief steps 1-4 + follower forward):
//! - s3_object_roundtrip_signed: put -> head (Last-Modified != 0, ETag=MD5,
//!   Content-Length = object size) -> get identical bytes -> delete (204)
//!   -> get 404 NoSuchKey; delete again -> 204 (idempotent).
//! - range_get_across_chunk_boundary: 40-MiB object (3 fragments), range across
//!   over the chunk-1/2 boundary -> exact bytes + 206 + Content-Range;
//!   impossible range -> 416 InvalidRange.
//! - copy_object_works: same bucket (new version) + different
//!   bucket; source missing -> 404 NoSuchKey.
//! - list_objects_v2_prefix_delimiter_pagination: dir/ structure — cp group
//!   exactly once over pages, continuation loop collects all keys exactly
//!   once, max-keys respected, start-after.
//! - object_write_on_follower_forwards: PUT via a meta follower ->
//!   one-time forward to the G1 register route of the leader (house pattern,
//!   task-10-report §6); delete via the follower -> 204.
//! - Task 13 (client acceptance): root_mount_and_delete_objects (root mount +
//!   DeleteObjects batch), aws_chunked_put_decodes (framing decoding,
//!   also UploadPart), read_on_follower_forwards (GET/HEAD/Range via
//!   Meta-Follower), directory_marker_roundtrip (Key "dir/" = object).
//! - Task 9 (streaming download contract): multi_fragment_download_byte_identical
//!   (40-MiB download anchor — wire stays identical while the node streams).

mod support;

use std::time::Duration;

// `Digest` is the same trait (re-export from `digest`) for MD5 and SHA256 —
// imported once, both types get their `digest` methods.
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
// Eigenstaendiger SigV4-Test-Signer (AWS4-HMAC-SHA256, Service s3) —
// same wire rules as s3_bucket_e2e (raw query pairs 1:1, sorted).
// ---------------------------------------------------------------------------

const REGION: &str = "us-east-1";
/// Hash of the empty body — reads/deletes/copy have an empty body.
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
/// — put tests sign the real stream with it).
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

/// MD5 hex of a content (S3 single-part rule — expectation for ETag).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------------------
// Cluster base: three [raft] nodes with S3 port + init shard (pattern
// s3_bucket_e2e::boot_3 — deterministic, not waiting for the planner tick).
// ---------------------------------------------------------------------------

async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "o1"),
        plan_node(dir.path(), "o2"),
        plan_node(dir.path(), "o3"),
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

/// Index of the node whose local meta group leads the init shard — reads
/// (ReadIndex) and the register write run there; the follower-forward
/// test deliberately uses a different node.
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

/// Create a bucket via S3 (preparation of the object tests).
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

/// create object via S3 PUT; returns status + ETag header.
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: put -> head (LastModified != 0, ETag = MD5) -> get
/// identical bytes -> delete (204) -> get 404 NoSuchKey; delete again ->
/// 204 (S3-Idempotenz).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_object_roundtrip_signed() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "media").await;

    let content = b"nodaric object content 2026".to_vec();
    let (status, etag) =
        put_object(&client, s3, &ak, &secret, "media", "hello.txt", &content).await;
    assert_eq!(status, 200, "PUT object");
    let etag = etag.expect("PUT provides ETag header");
    let etag_unquoted = etag.trim_matches('"');
    assert_eq!(
        etag_unquoted,
        md5_hex(&content),
        "ETag = MD5 of the content (S3 single-part rule)"
    );

    // HEAD: metadata — Last-Modified != 0, ETag like the PUT, size in the
    // Content-Length header (s3fs attribute caching reads exactly these).
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/media/hello.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let last_modified = res
        .headers()
        .get("last-modified")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_else(|| panic!("HEAD provides Last-Modified: {res:?}"))
        .to_string();
    assert!(
        last_modified.ends_with("GMT") && !last_modified.starts_with("Thu, 01 Jan 1970"),
        "Last-Modified from mtime_ms (not epoch zero): {last_modified}"
    );
    assert_eq!(
        res.headers().get("etag").map(|v| v.to_str().unwrap()),
        Some(etag.as_str()),
        "HEAD-ETag = PUT-ETag"
    );
    assert_eq!(
        res.headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok()),
        Some(content.len().to_string().as_str()),
        "HEAD-Content-Length = object size"
    );

    // GET: identical bytes.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media/hello.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());

    // DELETE -> 204 (even if there is nothing to delete — see below).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/media/hello.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);

    // GET afterwards -> 404 + NoSuchKey-XML.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media/hello.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body = res.text().await.unwrap();
    assert!(body.contains("<Code>NoSuchKey</Code>"), "error XML: {body}");

    // DELETE again -> still 204 (idempotent, S3 semantics).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/media/hello.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 2: 40-MiB object (3 fragments: 16+16+8 MiB), range across
/// the chunk-1/2 boundary (at 16 MiB) -> exact bytes + 206 + Content-Range;
/// unsatisfiable range (start behind the end) -> 416 InvalidRange.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_get_across_chunk_boundary() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "large").await;

    // Deterministic 40-MiB content (pattern data_e2e).
    let size = 40 * 1024 * 1024usize;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let (status, _) = put_object(&client, s3, &ak, &secret, "large", "giant.bin", &content).await;
    assert_eq!(status, 200, "PUT 40-MiB object");

    // Range across the boundary between fragment 0 (0..16 MiB) and
    // fragment 1 (16..32 MiB): 17 bytes around the 16-MiB mark.
    let boundary = 16 * 1024 * 1024u64;
    let (start, end) = (boundary - 8, boundary + 8); // inklusiv
    let range = format!("bytes={start}-{end}");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/large/giant.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .header("range", range.clone())
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 206, "gueltige Range -> 206");
    assert_eq!(
        res.headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some(format!("bytes {start}-{end}/{size}").as_str()),
        "Content-Range of the 206 answer"
    );
    let bytes = res.bytes().await.unwrap();
    assert_eq!(bytes.len(), (end - start + 1) as usize);
    assert_eq!(
        bytes,
        content[start as usize..=end as usize],
        "Range over the chunk boundary: exact bytes"
    );

    // Open range bytes=<start>- : to the end.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/large/giant.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .header("range", format!("bytes={}-", size - 4))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 206);
    assert_eq!(res.bytes().await.unwrap(), &content[size - 4..]);

    // unsatisfiable (start == size) -> 416 + InvalidRange-XML.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/large/giant.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .header("range", format!("bytes={size}-"))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 416);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>InvalidRange</Code>"),
        "error XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Task 9 (streaming download contract): a multi-fragment object
/// (40 MiB = 3 fragments) downloads byte-identical over the wire — full
/// GET (200 + Content-Length = size, known length, no chunked
/// transfer-encoding) and range GET (206 + Content-Range + exact slice).
/// The md5 of the streamed body is the anchor (same rule as the
/// s3_clients suite).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_fragment_download_byte_identical() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "stream").await;

    let size = 40 * 1024 * 1024usize;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let (status, _) = put_object(&client, s3, &ak, &secret, "stream", "big.bin", &content).await;
    assert_eq!(status, 200, "PUT 40-MiB object");

    // Full GET: 200 + known length + identical bytes (md5 anchor).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/stream/big.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert!(
        res.headers().get("transfer-encoding").is_none(),
        "known length, no chunked transfer-encoding"
    );
    assert_eq!(
        res.headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok()),
        Some(size.to_string().as_str()),
        "Content-Length = object size"
    );
    let body = res.bytes().await.unwrap();
    assert_eq!(body.len(), size);
    assert_eq!(
        md5_hex(&body),
        md5_hex(&content),
        "streamed download byte-identical (md5 anchor)"
    );

    // Range GET across the fragment-0/1 boundary: 206 + exact slice.
    let boundary = 16 * 1024 * 1024u64;
    let (start, end) = (boundary - 8, boundary + 8);
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/stream/big.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .header("range", format!("bytes={start}-{end}"))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 206);
    assert_eq!(
        res.headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some(format!("bytes {start}-{end}/{size}").as_str())
    );
    let slice = res.bytes().await.unwrap();
    assert_eq!(slice.as_ref(), &content[start as usize..=end as usize]);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 3: CopyObject — same bucket (new version overwrites)
/// and different bucket; source missing -> 404 NoSuchKey.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_object_works() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "source").await;
    create_bucket(&client, s3, &ak, &secret, "target").await;

    let content = b"copy content over bucket boundaries".to_vec();
    let (status, etag) =
        put_object(&client, s3, &ak, &secret, "source", "file.txt", &content).await;
    assert_eq!(status, 200);

    // Copy within the same bucket (new version at a different key).
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/source/kopie.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("x-amz-copy-source", "source/file.txt")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "Copy same bucket");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/source/kopie.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());

    // Copy across bucket boundaries.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/target/transferred.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("x-amz-copy-source", "source/file.txt")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "Copy different bucket");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/target/transferred.txt",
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
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());
    // ETag of the copy object = MD5 of the content (put_object recomputes).
    assert_eq!(etag_header, Some(format!("\"{}\"", md5_hex(&content))));
    let _ = etag;

    // Source missing -> 404 NoSuchKey (copy source is read linearized).
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/target/missing.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("x-amz-copy-source", "source/does-not-exist.txt")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body = res.text().await.unwrap();
    assert!(body.contains("<Code>NoSuchKey</Code>"), "error XML: {body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 4: ListObjectsV2 with dir/ structure — continuation loop
/// (max-keys=2, delimiter=/) collects all keys exactly once, the cp group
/// "dir/" appears exactly once over all pages, each page sticks to
/// max-keys; prefix listing without delimiter delivers the suppressed keys;
/// start-after cuts at the front; max-keys > 1000 -> 400.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_objects_v2_prefix_delimiter_pagination() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "directories").await;

    // dir/ structure: 5 keys, 3 of them under "dir/".
    for key in [
        "root.txt",
        "dir/a.txt",
        "dir/b.txt",
        "dir/sub/c.txt",
        "other.txt",
    ] {
        let (status, _) = put_object(
            &client,
            s3,
            &ak,
            &secret,
            "directories",
            key,
            key.as_bytes(),
        )
        .await;
        assert_eq!(status, 200, "PUT {key}");
    }

    // Fetch one ListObjectsV2 page; returns (keys, cps, truncated, token,
    // raw body). The async-move block gets own credentials (clones).
    let list_page = |query: String| {
        let client = client.clone();
        let ak = ak.clone();
        let secret = secret.clone();
        async move {
            let res = s3_req(
                &client,
                reqwest::Method::GET,
                s3,
                "/v1/s3/directories",
                &query,
                &ak,
                &secret,
                None,
            )
            .send()
            .await
            .unwrap();
            assert_eq!(res.status(), 200, "ListObjectsV2 {query}");
            let body = res.text().await.unwrap();
            let keys: Vec<String> = body
                .split("<Contents>")
                .skip(1)
                .filter_map(|seg| seg.split("<Key>").nth(1)?.split("</Key>").next())
                .map(String::from)
                .collect();
            let cps: Vec<String> = body
                .split("<CommonPrefixes>")
                .skip(1)
                .filter_map(|seg| seg.split("<Prefix>").nth(1)?.split("</Prefix>").next())
                .map(String::from)
                .collect();
            let truncated = body.contains("<IsTruncated>true</IsTruncated>");
            let token = body
                .split("<NextContinuationToken>")
                .nth(1)
                .and_then(|seg| seg.split("</NextContinuationToken>").next())
                .map(String::from);
            (keys, cps, truncated, token, body)
        }
    };

    // Continuation-Loop: max-keys=2, delimiter=/.
    let mut all_keys: Vec<String> = Vec::new();
    let mut all_cps: Vec<String> = Vec::new();
    let mut token: Option<String> = None;
    let mut pages = 0;
    loop {
        let mut query = "list-type=2&delimiter=%2F&max-keys=2".to_string();
        if let Some(t) = &token {
            query.push_str(&format!("&continuation-token={}", percent_escape(t)));
        }
        let (keys, cps, truncated, next, body) = list_page(query).await;
        pages += 1;
        assert!(pages <= 10, "pagination does not run into the infinite");
        assert!(
            keys.len() + cps.len() <= 2,
            "max-keys respected (page: {body})"
        );
        all_keys.extend(keys);
        all_cps.extend(cps);
        if !truncated {
            assert!(next.is_none(), "without truncation no token: {body}");
            break;
        }
        token = Some(next.expect("truncated provides NextContinuationToken"));
    }

    // cp group exactly once over all pages; keys exactly once.
    assert_eq!(
        all_cps.iter().filter(|p| *p == "dir/").count(),
        1,
        "cp group dir/ exactly once: {all_cps:?}"
    );
    all_keys.sort();
    assert_eq!(
        all_keys,
        vec!["other.txt".to_string(), "root.txt".to_string()],
        "content keys exactly once (dir/* is under the cp group)"
    );

    // prefix listing without delimiter: the keys suppressed under dir/,
    // exactly once, no cp.
    let (keys, cps, truncated, _, _) =
        list_page("list-type=2&prefix=dir%2F&max-keys=10".to_string()).await;
    assert!(!truncated);
    assert!(cps.is_empty(), "without delimiter no cp: {cps:?}");
    let mut keys = keys;
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "dir/a.txt".to_string(),
            "dir/b.txt".to_string(),
            "dir/sub/c.txt".to_string()
        ]
    );

    // start-after: behind dir/b.txt only dir/sub/c.txt remains.
    let (keys, _, truncated, _, _) =
        list_page("list-type=2&prefix=dir%2F&start-after=dir%2Fb.txt&max-keys=10".to_string())
            .await;
    assert!(!truncated);
    assert_eq!(keys, vec!["dir/sub/c.txt".to_string()]);

    // max-keys over the upper bound -> 400 InvalidRequest.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/directories",
        "list-type=2&max-keys=1001",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>InvalidRequest</Code>"),
        "error XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Raw scan of the object group at the leader (T9/T10 pattern like data_e2e
/// `scan_rows`): all rows under `prefix` in the G1-header request.
async fn scan_rows(h: &NodeHandle, prefix: &str) -> Vec<Value> {
    let gkey = nodaric_meta::meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .query(&[("prefix", prefix.to_string()), ("limit", "10".to_string())])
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

/// Percent-escape for query values in the test (minimal form: only what the
/// wire form needs — letters/digits stay, everything else %XX).
fn percent_escape(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' || b == b'~' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Deliverable 3 (follower forward): PUT via the S3 port of a meta
/// FOLLOWER -> exactly one forward of the register row to the G1 route of the
/// leader -> 200 + ETag; the object is readable at the leader; DELETE via the
/// Follower -> 204.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_write_on_follower_forwards() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let leader_idx = meta_leader_idx(&handles).await;
    let leader_s3 = handles[leader_idx].s3_addr.unwrap();
    // A FOLLOWER of the meta group (not the config leader needed — the
    // object pipeline runs via the meta group).
    let follower_idx = [0, 1, 2].into_iter().find(|i| *i != leader_idx).unwrap();
    let follower_s3 = handles[follower_idx].s3_addr.unwrap();

    // Secure user propagation to the follower (apply lag ms).
    wait_until(Duration::from_secs(10), || async {
        let res = s3_req(
            &client,
            reqwest::Method::GET,
            follower_s3,
            "/v1/s3/",
            "",
            &ak,
            &secret,
            None,
        )
        .send()
        .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;

    create_bucket(&client, leader_s3, &ak, &secret, "via-follower").await;

    // Secure bucket view to the follower (config apply lag ms — without it
    // the PUT is a 404 NoSuchBucket from the local map read, not a
    // forward error; same rule as the user propagation above).
    wait_until(Duration::from_secs(10), || async {
        let res = s3_req(
            &client,
            reqwest::Method::GET,
            follower_s3,
            "/v1/s3/via-follower",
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

    // PUT via the follower -> 200 (forward of the register row).
    let content = b"follower-written object".to_vec();
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        follower_s3,
        "/v1/s3/via-follower/note.txt",
        "",
        &ak,
        &secret,
        Some(&content),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "PUT via follower (forward)");
    assert_eq!(
        res.headers().get("etag").map(|v| v.to_str().unwrap()),
        Some(format!("\"{}\"", md5_hex(&content)).as_str()),
        "forward answer carries the ETag"
    );

    // Readable at the leader (there it commits).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        leader_s3,
        "/v1/s3/via-follower/note.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), content.as_slice());

    // DELETE via the follower -> 204 (forward); afterwards gone at the leader
    // (witness scan of the object group at the leader: row present before the delete,
    // gone afterwards).
    assert_eq!(
        scan_rows(&handles[leader_idx], "via-follower\u{0}")
            .await
            .len(),
        1,
        "row exists before the delete"
    );
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        follower_s3,
        "/v1/s3/via-follower/note.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    assert!(
        scan_rows(&handles[leader_idx], "via-follower\u{0}")
            .await
            .is_empty(),
        "register row gone after the follower delete"
    );
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        leader_s3,
        "/v1/s3/via-follower/note.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

// ---------------------------------------------------------------------------
// Task 13: client-acceptance wire shapes — root mount/path style,
// DeleteObjects batch, aws-chunked decoding, read-forwarding on
// meta followers and directory marker.
// ---------------------------------------------------------------------------

/// Signed request with DECLARED payload hash + additional headers
/// (aws-chunked: x-amz-content-sha256 = STREAMING value, Content-Encoding-
/// header) — the signature stands over the declared value, exactly like in
/// botocore.
#[allow(clippy::too_many_arguments)]
fn s3_req_declared(
    client: &reqwest::Client,
    method: reqwest::Method,
    addr: std::net::SocketAddr,
    path: &str,
    query: &str,
    access_key: &str,
    secret: &str,
    declared_payload: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> reqwest::RequestBuilder {
    let host = addr.to_string();
    let url = if query.is_empty() {
        format!("http://{host}{path}")
    } else {
        format!("http://{host}{path}?{query}")
    };
    let (auth, amz) = sign(
        method.as_str(),
        path,
        query,
        &host,
        access_key,
        secret,
        declared_payload,
    );
    let mut req = client
        .request(method, url)
        .header("authorization", auth)
        .header("x-amz-date", amz)
        .header("x-amz-content-sha256", declared_payload);
    for (k, v) in extra_headers {
        req = req.header(*k, *v);
    }
    if let Some(b) = body {
        req = req.body(b.to_vec());
    }
    req
}

/// aws-chunked framing: chunks of size 4,7,7,... + null chunk
/// (pseudosignatures — the decoder does not verify them, the
/// request signature stands over the STREAMING value).
fn aws_chunk_framing(content: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = content;
    let mut size = 4usize;
    while !rest.is_empty() {
        let take = std::cmp::min(size, rest.len());
        out.extend_from_slice(
            format!("{take:x};chunk-signature={}\r\n", "a1".repeat(32)).as_bytes(),
        );
        out.extend_from_slice(&rest[..take]);
        out.extend_from_slice(b"\r\n");
        rest = &rest[take..];
        size = 7;
    }
    out.extend_from_slice(format!("0;chunk-signature={}\r\n", "b2".repeat(32)).as_bytes());
    out
}

/// Root mount (the wire form of real clients: GET / = ListBuckets,
/// path-style `/{bucket}/{key}`) + DeleteObjects batch on both mounts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_mount_and_delete_objects() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();

    // CreateBucket + ListBuckets on the root path.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/acc-bucket",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "PUT on the bucket path (root mount)");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(body.contains("<Name>acc-bucket</Name>"), "{body}");

    // Object on the root path: PUT/GET/DELETE.
    let content = b"root mount content".to_vec();
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/acc-bucket/file.txt",
        "",
        &ak,
        &secret,
        Some(&content),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/acc-bucket/file.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap().as_ref(), content.as_slice());
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/acc-bucket/file.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);

    // DeleteObjects batch (root mount): three keys, two go through.
    for k in ["a.txt", "dir/b.txt", "dir/c.txt"] {
        let (status, _) = put_object(&client, s3, &ak, &secret, "acc-bucket", k, b"x").await;
        assert_eq!(status, 200, "setup {k}");
    }
    let xml =
        b"<Delete><Object><Key>a.txt</Key></Object><Object><Key>dir/b.txt</Key></Object></Delete>";
    let res = s3_req(
        &client,
        reqwest::Method::POST,
        s3,
        "/acc-bucket",
        "delete",
        &ak,
        &secret,
        Some(xml),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(body.contains("<DeleteResult"), "{body}");
    assert!(body.contains("<Key>a.txt</Key>"), "{body}");
    assert!(body.contains("<Key>dir/b.txt</Key>"), "{body}");
    // Deleted keys gone, remaining one there.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/acc-bucket/a.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/acc-bucket/dir/c.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // Old mount (/v1/s3) for the last key + quiet variant.
    let res = s3_req(
        &client,
        reqwest::Method::POST,
        s3,
        "/v1/s3/acc-bucket",
        "delete",
        &ak,
        &secret,
        Some(b"<Delete><Quiet>true</Quiet><Object><Key>dir/c.txt</Key></Object></Delete>"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(
        !body.contains("<Deleted>"),
        "Quiet leaves the list empty: {body}"
    );
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/acc-bucket/dir/c.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    // Missing bucket -> 404 NoSuchBucket; junk XML -> 400 MalformedXML.
    let res = s3_req(
        &client,
        reqwest::Method::POST,
        s3,
        "/missing",
        "delete",
        &ak,
        &secret,
        Some(xml),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    assert!(res
        .text()
        .await
        .unwrap()
        .contains("<Code>NoSuchBucket</Code>"));
    let res = s3_req(
        &client,
        reqwest::Method::POST,
        s3,
        "/acc-bucket",
        "delete",
        &ak,
        &secret,
        Some(b"<Delete></Delete>"),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    assert!(res
        .text()
        .await
        .unwrap()
        .contains("<Code>MalformedXML</Code>"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// aws-chunked decoding: PUT with chunk framing + STREAMING-declared
/// payload hash lands as decoded bytes; the multipart flow takes
/// chunked UploadParts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aws_chunked_put_decodes() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "media").await;

    // Single PUT: content > chunk sizes 4/7 -> real multi-field framing.
    let content: Vec<u8> = (0..300u32).map(|i| (i % 251) as u8).collect();
    let framed = aws_chunk_framing(&content);
    let res = s3_req_declared(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/media/chunked.bin",
        "",
        &ak,
        &secret,
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        &[("content-encoding", "aws-chunked")],
        Some(&framed),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media/chunked.bin",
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
        content.as_slice(),
        "decoded bytes == origin (framing never as content)"
    );

    // Multipart flow with chunked UploadPart (aws-cli multipart send behavior).
    let res = s3_req_declared(
        &client,
        reqwest::Method::POST,
        s3,
        "/v1/s3/media/mp.bin",
        "uploads",
        &ak,
        &secret,
        EMPTY_SHA256,
        &[],
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let init = res.text().await.unwrap();
    let upload_id = init
        .split("<UploadId>")
        .nth(1)
        .and_then(|s| s.split("</UploadId>").next())
        .expect("Initiate provides UploadId")
        .to_string();
    let part_content: Vec<u8> = (0..100u32).map(|i| (i % 97) as u8).collect();
    let framed_part = aws_chunk_framing(&part_content);
    let query = format!("partNumber=1&uploadId={upload_id}");
    let res = s3_req_declared(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/media/mp.bin",
        &query,
        &ak,
        &secret,
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        &[("content-encoding", "aws-chunked")],
        Some(&framed_part),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let part_etag = res
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .expect("UploadPart provides ETag")
        .trim_matches('"')
        .to_string();
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"{part_etag}\"</ETag></Part></CompleteMultipartUpload>"
    );
    let res = s3_req(
        &client,
        reqwest::Method::POST,
        s3,
        "/v1/s3/media/mp.bin",
        &format!("uploadId={upload_id}"),
        &ak,
        &secret,
        Some(complete.as_bytes()),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media/mp.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap().as_ref(), part_content.as_slice());

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Read-forwarding (Task-11 decision): GET/HEAD/Range + ListBuckets on
/// a meta follower work — the register row read forwards
/// once to the meta-shard leader (G1), manifest/fragments stay local.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_on_follower_forwards() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let leader_idx = meta_leader_idx(&handles).await;
    let leader_s3 = handles[leader_idx].s3_addr.unwrap();
    let follower_idx = [0, 1, 2].into_iter().find(|i| *i != leader_idx).unwrap();
    let follower_s3 = handles[follower_idx].s3_addr.unwrap();
    create_bucket(&client, leader_s3, &ak, &secret, "media").await;
    let content: Vec<u8> = (0..40u32).map(|i| (i % 23) as u8 + b'A').collect();
    let (status, _) =
        put_object(&client, leader_s3, &ak, &secret, "media", "f.txt", &content).await;
    assert_eq!(status, 200);

    // Secure bucket view to the follower (config apply lag ms — otherwise
    // the first read is a 404 NoSuchBucket from the local map read).
    wait_until(Duration::from_secs(10), || async {
        let res = s3_req(
            &client,
            reqwest::Method::GET,
            follower_s3,
            "/v1/s3/media",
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

    // GET via the follower: 200 + identical bytes (needs the
    // forward — before Task 13 this was a retryable 503).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        follower_s3,
        "/v1/s3/media/f.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "GET via meta follower (read-forwarding)");
    assert_eq!(res.bytes().await.unwrap().as_ref(), content.as_slice());

    // HEAD via the follower: metadata headers.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        follower_s3,
        "/v1/s3/media/f.txt",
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
            .unwrap()
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap(),
        content.len() as u64
    );

    // Range-GET via the follower: 206 + exact slice.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        follower_s3,
        "/v1/s3/media/f.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("range", "bytes=10-19")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 206);
    assert_eq!(res.bytes().await.unwrap().as_ref(), &content[10..20]);

    // Missing key via the follower: 404 NoSuchKey (forwarded row
    // missing — no 503).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        follower_s3,
        "/v1/s3/media/missing.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    assert!(res.text().await.unwrap().contains("<Code>NoSuchKey</Code>"));

    // ListBuckets + ListObjectsV2 via the follower (local paths).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        follower_s3,
        "/v1/s3/",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        follower_s3,
        "/v1/s3/media",
        "list-type=2",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert!(res.text().await.unwrap().contains("<Key>f.txt</Key>"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Directory marker: key "dir/" (0 bytes) is a full object —
/// PUT/HEAD/GET work; LIST without delimiter shows it as key, with
/// delimiter the merge engine groups it as a common prefix (clients
/// see the directory — documented in the task-13 report).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_marker_roundtrip() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "media").await;

    // PUT "dir/" with empty body (s3fs-mkdir semantics).
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/media/dir/",
        "",
        &ak,
        &secret,
        Some(b""),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "PUT Directory-Marker");

    // HEAD: Content-Length 0.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/media/dir/",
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
            .unwrap()
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap(),
        0
    );

    // GET: empty content.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media/dir/",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert!(res.bytes().await.unwrap().is_empty());

    // LIST without delimiter: marker as contents key.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media",
        "list-type=2",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(body.contains("<Key>dir/</Key>"), "{body}");

    // LIST with delimiter: the marker becomes a prefix group (directory
    // view of the clients).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media",
        "delimiter=%2F&list-type=2",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(body.contains("<CommonPrefixes>"), "{body}");
    assert!(body.contains("<Prefix>dir/</Prefix>"), "{body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// ListObjects V1 (Task 13 — rclone/s3fs default for GET bucket):
/// marker pagination over pages, NextMarker only on truncation,
/// prefix/delimiter like V2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_objects_v1_marker_pagination() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "v1list").await;
    for k in ["a", "b", "c", "d", "e"] {
        let (status, _) = put_object(&client, s3, &ak, &secret, "v1list", k, b"x").await;
        assert_eq!(status, 200, "setup {k}");
    }

    /// Keys + truncation + NextMarker + body of a V1 page.
    async fn v1_page(
        client: &reqwest::Client,
        s3: std::net::SocketAddr,
        ak: &str,
        secret: &str,
        query: &str,
    ) -> (Vec<String>, bool, Option<String>, String) {
        let res = s3_req(
            client,
            reqwest::Method::GET,
            s3,
            "/v1/s3/v1list",
            query,
            ak,
            secret,
            None,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(res.status(), 200, "V1-List {query}");
        let body = res.text().await.unwrap();
        let keys: Vec<String> = body
            .split("<Key>")
            .skip(1)
            .map(|s| s.split("</Key>").next().unwrap_or_default().to_string())
            .collect();
        let truncated = body.contains("<IsTruncated>true</IsTruncated>");
        let next = body
            .split("<NextMarker>")
            .nth(1)
            .and_then(|s| s.split("</NextMarker>").next())
            .map(String::from);
        (keys, truncated, next, body)
    }

    // Page 1: max-keys=2, without marker.
    let (keys, trunc, next, body) = v1_page(&client, s3, &ak, &secret, "max-keys=2").await;
    assert_eq!(keys, vec!["a".to_string(), "b".to_string()], "{body}");
    assert!(trunc);
    assert_eq!(next.as_deref(), Some("b"), "{body}");
    assert!(body.contains("<Marker></Marker>"), "{body}");
    assert!(!body.contains("<KeyCount>"), "V1 knows no KeyCount");

    // page 2: marker = NextMarker (exclusive).
    let (keys, trunc, next, body) = v1_page(&client, s3, &ak, &secret, "marker=b&max-keys=2").await;
    assert_eq!(keys, vec!["c".to_string(), "d".to_string()], "{body}");
    assert!(trunc);
    assert_eq!(next.as_deref(), Some("d"), "{body}");

    // page 3: last key, no truncation, no NextMarker.
    let (keys, trunc, next, body) = v1_page(&client, s3, &ak, &secret, "marker=d&max-keys=2").await;
    assert_eq!(keys, vec!["e".to_string()], "{body}");
    assert!(!trunc);
    assert_eq!(next, None, "{body}");

    // prefix + delimiter: "dir/x" is closed under delimiter="/" as
    // CommonPrefix group "dir/" (a..e stay contents).
    let (status, _) = put_object(&client, s3, &ak, &secret, "v1list", "dir/x", b"x").await;
    assert_eq!(status, 200);
    let (keys, _trunc, _next, body) = v1_page(&client, s3, &ak, &secret, "delimiter=%2F").await;
    assert_eq!(
        keys,
        vec!["a", "b", "c", "d", "e"]
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>(),
        "{body}"
    );
    assert!(body.contains("<CommonPrefixes>"), "{body}");
    assert!(body.contains("<Prefix>dir/</Prefix>"), "{body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
