//! Plan 4, Task 5: UI object routes e2e on the REAL [raft] node (pattern
//! ui_buckets_e2e `boot_3` + s3_object_e2e for the object path). Covered:
//! Upload/download roundtrip (md5 identity, ETag/Size/Version contract),
//! 20-MiB-Upload (Fragmentierung intern, all-r-ACK — Review-Focus 5),
//! listing with delimiter (folders via common_prefixes) + pagination,
//! folder marker (`?folder=1`, strict), foreign bucket -> 404, the
//! CSRF header for upload/delete and the follower forward (write once
//! to the leader, leader-change window -> 503 `replica_unavailable`).

mod support;

use std::time::Duration;

use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

// ---------------------------------------------------------------------------
// Cluster helpers (mirrored after ui_buckets_e2e)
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

/// PUT with bounded retry on 503 — the UI contract names the
/// replication/consensus error retryable (`replica_unavailable`), and
/// under parallel load (repo precedence task-2/3/4 flakes) a
/// single attempt can temporarily fail. No endless retry: after 3 attempts
/// the error goes through (the asserts stay sharp); a NON-503 is
/// never repeated.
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
        let wiederholbar = res.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE;
        if !wiederholbar || attempt == 2 {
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: upload -> download md5-identical; PUT contract
/// {etag, size, version} (ETag = MD5 of the content); Content-Type from the
/// register (default octet-stream); DELETE 204 (idempotent); GET 404 afterwards;
/// NUL injection in key/bucket -> 400 `invalid`.
#[tokio::test]
async fn upload_download_roundtrip_md5() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0xcd);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "media").await;

    // Upload with Content-Type -> 200 {etag, size, version}.
    let content = b"Content of the UI upload.".to_vec();
    let res = put_resp(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/media/objects/hello.txt",
        content.clone(),
        Some("text/plain"),
    )
    .await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["etag"], json!(md5_hex(&content)));
    assert_eq!(body["size"], json!(content.len()));
    assert!(
        body["version"].as_u64().unwrap() >= 1,
        "version (register log index) must be set"
    );

    // Download identical + Content-Type from the register.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/media/objects/hello.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.headers().get("content-type").unwrap(),
        "text/plain",
        "Content-Type must come from the register"
    );
    assert_eq!(res.bytes().await.unwrap(), content);

    // Without Content-Type on upload: GET serves the S3 default.
    let binary = vec![0u8, 1, 2, 255];
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/media/objects/binary.bin",
        binary.clone(),
    )
    .await;
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/media/objects/binary.bin",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.headers().get("content-type").unwrap(),
        "application/octet-stream"
    );
    assert_eq!(res.bytes().await.unwrap(), binary);

    // Delete: 204, then 404; again 204 (S3 idempotency).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/media/objects/hello.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/media/objects/hello.txt",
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
        reqwest::Method::DELETE,
        "/v1/ui/buckets/media/objects/hello.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204, "DELETE is idempotent");

    // NUL injection: key and bucket with %00 -> 400 `invalid` (edge
    // validation like the S3 surface — the NUL would
    // Register-Kodierung `bucket\0key` verschmelzen lassen).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PUT,
        "/v1/ui/buckets/media/objects/bad%00key",
        &cookie,
    )
    .body(b"x".to_vec())
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid"));

    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/g%00host/objects/x",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1 (Review-Focus 5): 20-MiB upload — the pipeline fragments
/// internally (16-MiB rule: 20 MiB = 2 fragments), all-r-ACK on the put, and
/// the download is md5-identical. The proof that the UI put really uses the S3 put
/// path (no buffering beyond fragment size needed).
#[tokio::test]
async fn upload_20mib_fragmented_and_download_identical() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0xef);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "fragments").await;

    // Deterministic pattern (no randomness needed — it is about the
    // byte identity across the fragment boundary).
    let size = 20 * 1024 * 1024;
    let data: Vec<u8> = (0..size as u64).map(|i| (i % 251) as u8).collect();

    let body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/fragments/objects/large.bin",
        data.clone(),
    )
    .await;
    assert_eq!(body["size"], json!(size));
    assert_eq!(body["etag"], json!(md5_hex(&data)));

    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/fragments/objects/large.bin",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let down = res.bytes().await.unwrap();
    assert_eq!(
        md5_hex(&down),
        md5_hex(&data),
        "download must be md5-identical (all-r-ACK path)"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: listing with delimiter=/ — dir/a + dir/b -> common_prefixes
/// ["dir/"], top -> entries; keys WITHOUT `bucket\0` prefix (exact string-
/// Matches). Zusaetzlich: Pagination (max_keys + truncated + start_after).
#[tokio::test]
async fn listing_with_delimiter_shows_folder() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x12);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "structure").await;

    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/structure/objects/dir/a.txt",
        b"a".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/structure/objects/dir/b.txt",
        b"b".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/structure/objects/top.txt",
        b"t".to_vec(),
    )
    .await;

    // Delimiter listing: merge engine groups dir/a + dir/b into "dir/".
    let body: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/structure/objects?delimiter=/",
    )
    .await;
    let keys: Vec<String> = body["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        keys,
        vec!["top.txt".to_string()],
        "keys without bucket\\0 prefix"
    );
    assert_eq!(body["common_prefixes"], json!(["dir/"]));
    assert_eq!(body["truncated"], json!(false));
    assert!(body["next_start_after"].is_null());
    // field entry: size/last_modified_ms/etag per entry.
    let entry = &body["entries"][0];
    assert_eq!(entry["size"], json!(1));
    assert!(entry["last_modified_ms"].as_u64().unwrap() > 0);
    assert_eq!(entry["etag"], json!(md5_hex(b"t")));

    // Pagination without delimiter: max_keys=2 -> truncated + cursor;
    // start_after = Cursor -> Rest.
    create_bucket(&client, node, &cookie, "pages").await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/pages/objects/a.txt",
        b"1".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/pages/objects/b.txt",
        b"2".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/pages/objects/c.txt",
        b"3".to_vec(),
    )
    .await;
    let seite1: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/pages/objects?max_keys=2",
    )
    .await;
    let keys: Vec<String> = seite1["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(keys, vec!["a.txt".to_string(), "b.txt".to_string()]);
    assert_eq!(seite1["truncated"], json!(true));
    assert_eq!(seite1["next_start_after"], json!("b.txt"));
    let seite2: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/pages/objects?start_after=b.txt",
    )
    .await;
    let keys: Vec<String> = seite2["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(keys, vec!["c.txt".to_string()]);
    assert_eq!(seite2["truncated"], json!(false));

    // Junk list parameters -> 400 `invalid` (strict decoding like
    // the S3 ListObjectsV2 edge).
    for query in [
        "delimiter=|",
        "max_keys=1001",
        "prefix=%00",
        "max_keys=muell",
    ] {
        let res = ui_req(
            &client,
            node,
            reqwest::Method::GET,
            &format!("/v1/ui/buckets/pages/objects?{query}"),
            &cookie,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(res.status(), 400, "query {query} must be 400");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["code"], json!("invalid"));
    }

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: `?folder=1` (strikt) -> Key bekommt Trailing-Slash +
/// 0-byte marker content (s3fs-mkdir semantics, like directory_marker_roundtrip
/// on the S3 surface); body is ignored; marker appears in the listing;
/// `?folder=0`/`?folder=true` are NOT markers. Delete like an object.
#[tokio::test]
async fn folder_marker_create_and_delete() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x34);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "folder").await;

    // Marker with ignored body -> 200 {size: 0, etag: MD5 of the empty}.
    let body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/folder/objects/backup?folder=1",
        b"should be ignored".to_vec(),
    )
    .await;
    assert_eq!(body["size"], json!(0));
    assert_eq!(body["etag"], json!(md5_hex(b"")));
    assert!(body["version"].as_u64().unwrap() >= 1);

    // GET on the marker key -> 200, 0 bytes.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/folder/objects/backup/",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), Vec::<u8>::new());

    // Listing shows the marker as object key (size 0).
    let listing: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/folder/objects?prefix=backup",
    )
    .await;
    let marker = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["key"] == json!("backup/"))
        .expect("marker in the listing");
    assert_eq!(marker["size"], json!(0));

    // Key with trailing slash + ?folder=1: no double "//".
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/folder/objects/already/?folder=1",
        Vec::new(),
    )
    .await;
    let listing: Value = wait_listing_result(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/folder/objects?prefix=already",
    )
    .await;
    let keys: Vec<String> = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        keys,
        vec!["already/".to_string()],
        "no double trailing slash"
    );

    // Strict parsing: ?folder=0 and ?folder=true are normal uploads.
    let body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/folder/objects/real.txt?folder=true",
        b"content".to_vec(),
    )
    .await;
    assert_eq!(body["size"], json!(7));
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/folder/objects/real.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), b"content".to_vec());

    // Delete marker like an object: 204, then 404, again 204.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/folder/objects/backup/",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/folder/objects/backup/",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/folder/objects/backup/",
        &cookie,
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

/// Brief Step 1: foreign/unknown bucket -> 404 `not_found` on all
/// object routes (download is the core, put/delete/list pin the same
//  NoSuchBucket-Abbildung).
#[tokio::test]
async fn download_foreign_bucket_404() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x56);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;

    for (method, path) in [
        (reqwest::Method::GET, "/v1/ui/buckets/ghost/objects/x.txt"),
        (reqwest::Method::PUT, "/v1/ui/buckets/ghost/objects/x.txt"),
        (
            reqwest::Method::DELETE,
            "/v1/ui/buckets/ghost/objects/x.txt",
        ),
        (reqwest::Method::GET, "/v1/ui/buckets/ghost/objects"),
    ] {
        let mut req = ui_req(&client, node, method.clone(), path, &cookie);
        if method == reqwest::Method::PUT {
            req = req.body(b"x".to_vec());
        }
        let res = req.send().await.unwrap();
        assert_eq!(res.status(), 404, "{method} {path} must be 404");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["code"], json!("not_found"));
    }

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: PUT/DELETE require the header `x-nodar-ui: 1`
/// (middleware — the handler is never reached); GET is exempt; without
/// session auth applies BEFORE CSRF (401).
#[tokio::test]
async fn ui_header_for_upload_delete() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x78);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "csrf").await;

    // PUT without UI header -> 400 csrf_guard; the object does not exist.
    let res = client
        .put(ui(node, "/v1/ui/buckets/csrf/objects/no-header.txt"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .body(b"x".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    let res = client
        .delete(ui(node, "/v1/ui/buckets/csrf/objects/no-header.txt"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    // GET without UI header is exempt (after a real upload: 200).
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/csrf/objects/present.txt",
        b"y".to_vec(),
    )
    .await;
    let res = client
        .get(ui(node, "/v1/ui/buckets/csrf/objects/present.txt"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    // Without session: auth BEFORE CSRF -> 401 (even with header).
    let res = client
        .put(ui(node, "/v1/ui/buckets/csrf/objects/no-session.txt"))
        .header("x-nodar-ui", "1")
        .body(b"x".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    // With header + session the upload works.
    let res = put_resp(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/csrf/objects/with-header.txt",
        b"z".to_vec(),
        None,
    )
    .await;
    assert_eq!(res.status(), 200);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Handoff contract (Task 3/4): a UI write on a FOLLOWER works
/// via the one-time forward to the leader (register row); reads
/// forward similarly. Then the leader-change window: leader + one
/// more follower dead -> the remaining node does not replicate the fragments
/// all-r-ACK-faehig -> wiederholbarer 503 `replica_unavailable`.
#[tokio::test]
async fn ui_write_on_follower_forwards() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let follower_idx = (l + 1) % 3;
    let other_idx = (l + 2) % 3;
    let token = test_token(0x9a);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let client = reqwest::Client::new();
    // Login on the FOLLOWER (own session store; wait for token propagation).
    let cookie = login_on(&handles[follower_idx], &token).await;
    create_bucket(&client, &handles[follower_idx], &cookie, "via-follower").await;
    wait_bucket_visible(&handles[follower_idx], "via-follower", true).await;

    // Upload via the follower -> 200 (register commit forwards once).
    let content = b"Uploaded on the follower.".to_vec();
    let body = upload(
        &client,
        &handles[follower_idx],
        &cookie,
        "/v1/ui/buckets/via-follower/objects/follower.txt",
        content.clone(),
    )
    .await;
    assert_eq!(body["etag"], json!(md5_hex(&content)));

    // Download via the follower identical (read-forwarding).
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::GET,
        "/v1/ui/buckets/via-follower/objects/follower.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), content);

    // Delete via the follower -> 204; then 404.
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::DELETE,
        "/v1/ui/buckets/via-follower/objects/follower.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::GET,
        "/v1/ui/buckets/via-follower/objects/follower.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    // Leader-change window: leader + other follower stop — the
    // remaining node (1/3) has no majority and the fragment owners are
    // partly dead: the put cannot all-r-ACK -> 503
    // `replica_unavailable` (retryable, nothing commits).
    let mut slots: Vec<Option<NodeHandle>> = handles.into_iter().map(Some).collect();
    let survivor = slots[follower_idx].take().expect("ueberlebender Knoten");
    let dead_leader = slots[l].take().expect("leader to stop");
    let dead_other = slots[other_idx].take().expect("second node to stop");
    dead_leader.shutdown().await;
    dead_other.shutdown().await;

    let res = ui_req(
        &client,
        &survivor,
        reqwest::Method::PUT,
        "/v1/ui/buckets/via-follower/objects/after-death.bin",
        &cookie,
    )
    .body(vec![7u8; 1024])
    .send()
    .await
    .unwrap();
    assert_eq!(
        res.status(),
        503,
        "Leader-Wechsel-Fenster: 503 replica_unavailable"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("replica_unavailable"));

    survivor.shutdown().await;
    drop(dir);
}

/// Wait for the list answer (apply lag of the merge engine: the scan reads the
/// shard leaders — after a 200 PUT the row must be there; the
/// poll loop catches the lag-window case). Manual loop (not
/// `wait_until`): the result must be readable out of the loop.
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
