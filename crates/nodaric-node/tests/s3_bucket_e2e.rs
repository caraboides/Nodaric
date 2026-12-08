//! Plan 3, Task 10: the S3 bucket surface (bucket operations + XML-
//! error format) e2e on the REAL node router (pattern bucket_e2e/meta_e2e):
//! dedicated [s3] port, SigV4 auth (NO G1 secret — SigV4 is the auth
//! of this public surface), lifecycle, the empty rule (409 BucketNotEmpty
//! before RemoveBucket) and the rejection of unsigned/forged requests as
//! S3-XML.
//!
//! The test signer below is deliberately SELF-CONTAINED (does not use the
//! nodaric-s3 internals) — the anchoring stays like Task 8 on the
//! implementation side. Dynamic date (Plan 5, Task 9): the
//! ±15-minute skew window rejects older fixed dates (20200101); the
//! stamp comes now-oriented from `support::now_amz_stamp`.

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
// Eigenstaendiger SigV4-Test-Signer (AWS4-HMAC-SHA256, Service s3)
// ---------------------------------------------------------------------------

const REGION: &str = "us-east-1";
/// Hash of the empty body — all bucket operations here have an empty body.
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

/// Signs `method path?query` against the user; `host` is the header
/// value reqwest sends from the URL. Returns the Authorization value +
/// the used x-amz-date stamp (Plan 5, Task 9: dynamic date —
/// the skew window accepts only current time, a fixed date falls through).
fn sign(
    method: &str,
    path: &str,
    query: &str,
    host: &str,
    access_key: &str,
    secret: &str,
) -> (String, String) {
    let (date, amz_date) = now_amz_stamp();
    // Canonical query: raw wire pairs 1:1 (no re-encode), sorted —
    // Pair without '=' follows botocore: key with empty value ("a" -> "a=").
    // Same rule as the verification side (Task-8 wire fix).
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
    // Signierte Header in kanonischer Reihenfolge: host;x-amz-content-sha256;x-amz-date.
    let canonical = format!(
        "{method}\n{path}\n{canonical_query}\nhost:{host}\nx-amz-content-sha256:{EMPTY_SHA256}\nx-amz-date:{amz_date}\n\nhost;x-amz-content-sha256;x-amz-date\n{EMPTY_SHA256}"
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
) -> reqwest::RequestBuilder {
    let host = addr.to_string();
    let url = if query.is_empty() {
        format!("http://{host}{path}")
    } else {
        format!("http://{host}{path}?{query}")
    };
    let (auth, amz) = sign(method.as_str(), path, query, &host, access_key, secret);
    client
        .request(method, url)
        .header("authorization", auth)
        .header("x-amz-date", amz)
        .header("x-amz-content-sha256", EMPTY_SHA256)
}

// ---------------------------------------------------------------------------
// Cluster base: three [raft] nodes with S3 port + init shard (deterministic,
// like meta_e2e `cluster_with_shard` — do not wait for the planner tick)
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
    // Sequential like bucket_e2e: seed = rpc address of node-1.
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

/// Seed the init shard over the full range by hand (pattern meta_e2e
/// `cluster_with_shard`): after that every key routes there and the meta-
/// groups start with the watcher tick.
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

/// Create an S3 user via the G1-admin route (Task 8): returns
/// (access_key, secret) — the secret comes back exactly once.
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

/// Write an object register row via the public meta API
/// (key = `bucket\0path`, like the object pipeline Task 5/6). Repeats until
/// success — the meta group starts with the watcher tick (<= 2 s).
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

/// Base64 for the split seam (split_key_b64) — like meta_e2e `b64`.
fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

/// Is `key` in the range of the meta group `gkey`? (G1/raft route, like
/// meta_e2e `owns_in_range`.) Witness for the shard membership of a
/// register row after a split.
async fn owns_in_range(h: &NodeHandle, gkey: &str, key: &[u8]) -> bool {
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/owns", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .query(&[("key_b64", b64(key))])
        .send()
        .await
        .unwrap();
    let body: Value = res.json().await.unwrap();
    body["in_range"].as_bool().unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: create -> head -> list -> delete -> head 404; dup create ->
/// 409 with XML code BucketAlreadyExists.
#[tokio::test]
async fn s3_bucket_lifecycle() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let node = &handles[l];
    let s3 = node.s3_addr.unwrap();

    // CreateBucket (PUT /v1/s3/{bucket}) -> 200, leerer Body.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/media",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(body.is_empty(), "CreateBucket has no body");

    // Review-minor 3 (ledger H-b): owner readback via the G1 list — the
    // bucket must carry the authenticated access key as owner.
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/config/buckets", node.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let list: Value = res.json().await.unwrap();
    let entry = list["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == json!("media"))
        .expect("bucket in the G1 list");
    assert_eq!(
        entry["owner"],
        json!(ak),
        "Owner = authentifizierter Access-Key (H-b)"
    );

    // HeadBucket -> 200.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/media",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // GetBucketLocation (?location=, as botocore sends it) -> 200 +
    // us-east-1-Constraint.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/media",
        "location=",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<LocationConstraint") && body.contains("us-east-1"),
        "Location-XML: {body}"
    );

    // ListBuckets (GET /v1/s3/) -> 200 + XML with the name.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<ListAllMyBucketsResult") && body.contains("<Name>media</Name>"),
        "ListBuckets-XML: {body}"
    );

    // Duplikat -> 409 + XML-Code BucketAlreadyExists.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/media",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>BucketAlreadyExists</Code>"),
        "error XML: {body}"
    );
    assert!(body.contains("<RequestId>"), "error XML needs RequestId");

    // DeleteBucket (empty) -> 204.
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/media",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);

    // HeadBucket afterwards -> 404.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/media",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    // Deleting a missing bucket -> 404 NoSuchBucket.
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/missing",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>NoSuchBucket</Code>"),
        "error XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 2: object register row in the bucket -> S3 DELETE -> 409
/// BucketNotEmpty, bucket stays; row gone -> DELETE -> 204.
#[tokio::test]
async fn delete_nonempty_bucket_409() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let node = &handles[l];
    let s3 = node.s3_addr.unwrap();

    // Create bucket + one register row directly via the meta API.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/full",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    put_register(node, "full", "file.txt").await;

    // S3 DELETE -> 409 BucketNotEmpty (Leere-Regel, Ledger H-a).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/full",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>BucketNotEmpty</Code>"),
        "error XML: {body}"
    );

    // Bucket is still there.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/full",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // delete row -> DELETE succeeds (204).
    delete_register(node, "full", "file.txt").await;
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/full",
        "",
        &ak,
        &secret,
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

/// Review-FAIL case (Task 10): auto-split in the middle of the bucket range — the
/// register rows of a bucket can afterwards lie on SEVERAL meta shards
/// . The empty check must scan all intersecting shards, else
/// 204 on a full bucket (and the orphan GC deletes the data later
/// silently). Seam: one-shot split (G1) on the init shard; row via real
/// /v1/meta/put on the RIGHT shard — shard_for(prefix) sees only the
/// left, so the single-shard check would answer 204.
#[tokio::test]
async fn delete_nonempty_bucket_after_split_409() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let node = &handles[l];
    let s3 = node.s3_addr.unwrap();

    // Create bucket — register stays empty.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/scatter",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // Split in the middle of the bucket range: split key `scatter\0m` — own
    // register keys (`scatter\0newspaper.txt` >= split key) move right.
    let split_key = b"scatter\x00m".to_vec();
    let left_gkey = nodaric_meta::meta_group_key(nodaric_raftbase::group_id_for_range(b""));
    let right_gkey = nodaric_meta::meta_group_key(nodaric_raftbase::group_id_for_range(&split_key));
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let res = reqwest::Client::new()
        .post(format!("http://{}/v1/config/split", node.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .json(&json!({
            "group": nodaric_raftbase::group_id_for_range(b"").0,
            "split_key_b64": b64(&split_key),
            "replicas_r": replicas_r,
        }))
        .send()
        .await
        .unwrap();
    let split_status = res.status();
    let text = res.text().await.unwrap();
    assert_eq!(split_status.as_u16(), 200, "one-shot split: {text}");

    // Wait for a fresh map everywhere (watcher tick <= 2 s), so the put
    // lands on the right — otherwise the row plants into the left shard.
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                return false;
            }
        }
        true
    })
    .await;

    // Plant the row on the RIGHT shard (real /v1/meta/put) + witness,
    // that it lies outside the left range.
    put_register(node, "scatter", "newspaper.txt").await;
    let key = nodaric_meta::object_key("scatter", "newspaper.txt");
    assert!(
        owns_in_range(node, &right_gkey, &key).await,
        "row must lie in the right shard"
    );
    assert!(
        !owns_in_range(node, &left_gkey, &key).await,
        "left shard must not own the row anymore"
    );

    // S3 DELETE -> 409 BucketNotEmpty (cross-shard scan), bucket survives.
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/scatter",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>BucketNotEmpty</Code>"),
        "error XML: {body}"
    );
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/scatter",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "bucket survives the rejection");

    // Row gone -> DELETE 204: the scan does not block permanently.
    delete_register(node, "scatter", "newspaper.txt").await;
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/scatter",
        "",
        &ak,
        &secret,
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

/// A signed write on a FOLLOWER goes once via forward to the
/// G1-admin route of the config leader and works anyway — "S3 gateway
/// on every node" (house pattern for client-facing writes, like the meta API).
#[tokio::test]
async fn s3_write_on_follower_forwards_to_leader() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let follower = &handles[(l + 1) % 3];
    let s3 = follower.s3_addr.unwrap();

    // Secure user propagation to the follower (apply lag ms): a
    // signed READ on the follower only goes through when the middleware
    // finds the user in the local register.
    wait_until(Duration::from_secs(10), || async {
        let res = s3_req(
            &client,
            reqwest::Method::GET,
            s3,
            "/v1/s3/",
            "",
            &ak,
            &secret,
        )
        .send()
        .await;
        matches!(res, Ok(r) if r.status().is_success())
    })
    .await;

    // Create via the follower -> 200 (forwarded).
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/via-follower",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // The bucket is visible at the leader (there it commits).
    let leader_s3 = handles[l].s3_addr.unwrap();
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        leader_s3,
        "/v1/s3/via-follower",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // Delete via the follower -> 204 (empty check at the follower, forward).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/via-follower",
        "",
        &ak,
        &secret,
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

/// Auth rejections as S3-XML: unsigned -> 403 AccessDenied; wrong
/// Secret -> 403 SignatureDoesNotMatch; unbekannter Access-Key -> 403
/// InvalidAccessKeyId. A validly signed request reaches the handler
/// (200s path, see lifecycle test).
#[tokio::test]
async fn s3_auth_rejections() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[l].s3_addr.unwrap();

    // Unsigned request -> 403 AccessDenied-XML (before every handler).
    let res = client
        .put(format!("http://{}/v1/s3/no-auth", s3))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 403);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "error XML: {body}"
    );

    // Falsches Secret -> 403 SignatureDoesNotMatch.
    let wrong = "WRONG".repeat(10);
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/falsches-secret",
        "",
        &ak,
        &wrong,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 403);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>SignatureDoesNotMatch</Code>"),
        "error XML: {body}"
    );

    // Unbekannter Access-Key -> 403 InvalidAccessKeyId.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/fremder-key",
        "",
        "UNBEKANNT0000000000",
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 403);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>InvalidAccessKeyId</Code>"),
        "error XML: {body}"
    );

    // Validly signed reaches the handler: GET /v1/s3/ -> 200 XML.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Fixwave C1: GET /{bucket}?uploads = ListMultipartUploads (definierte
/// S3 operation) must not fall through to ListObjects V1 — explicit 501
/// + NotImplemented-XML (runbook promise). Before Fixwave C1 came 200 +
/// V1 list XML (wrong shape) back.
#[tokio::test]
async fn s3_bucket_uploads_501() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[l].s3_addr.unwrap();

    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/media",
        "uploads",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        res.status(),
        501,
        "?uploads must be 501, no V1 fall-through"
    );
    let body = res.text().await.unwrap();
    assert!(body.contains("<Code>NotImplemented</Code>"), "XML: {body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
