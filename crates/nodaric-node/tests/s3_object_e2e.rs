//! Plan 3, Task 11: die S3-Objekt-Oberflaeche e2e am ECHTEN Node-Router
//! (Muster s3_bucket_e2e): Put/Get(+Range)/Head/Delete/Copy + ListObjectsV2
//! durch den dedizierten [s3]-Port, signiert mit SigV4 (kein G1-Secret auf
//! dieser Flaeche). Der Test-Signer ist absichtlich EIGENSTAENDIG (wie bei
//! Task 10 — die Verankerung bleibt auf der Implementierungsseite); fixiertes
//! Datum 20200101, kein Replay-Fenster (Ledger H-d).
//!
//! Abgedeckt (Brief Steps 1-4 + Follower-Forward):
//! - s3_object_roundtrip_signed: put -> head (Last-Modified != 0, ETag=MD5,
//!   Content-Length = Objektgroesse) -> get identische Bytes -> delete (204)
//!   -> get 404 NoSuchKey; delete erneut -> 204 (idempotent).
//! - range_get_across_chunk_boundary: 40-MiB-Objekt (3 Fragmente), Range quer
//!   ueber die Chunk-1/2-Grenze -> exakte Bytes + 206 + Content-Range;
//!   unerfuellbare Range -> 416 InvalidRange.
//! - copy_object_works: gleiches Bucket (neue Version) + unterschiedliches
//!   Bucket;Quelle fehlt -> 404 NoSuchKey.
//! - list_objects_v2_prefix_delimiter_pagination: dir/-Struktur — cp-Gruppe
//!   exakt einmal ueber Seiten, Continuation-Loop sammelt alle Keys genau
//!   einmal, max-keys respektiert, start-after.
//! - object_write_on_follower_forwards:PUT ueber einen Meta-Follower ->
//!   einmaliger Forward an die G1-Register-Route des Leaders (Haus-Muster,
//!   task-10-report §6); Delete ueber den Follower -> 204.

mod support;

use std::time::Duration;

// `Digest` ist derselbe Trait (Re-Export aus `digest`) fuer MD5 und SHA256 —
// einmal importiert, beide Typen bekommen ihre `digest`-Methoden.
use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use sha2::Sha256;
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

// ---------------------------------------------------------------------------
// Eigenstaendiger SigV4-Test-Signer (AWS4-HMAC-SHA256, Service s3) —
// gleiche Wire-Regeln wie s3_bucket_e2e (rohe Query-Paare 1:1, sortiert).
// ---------------------------------------------------------------------------

const DATE: &str = "20200101";
const AMZ_DATE: &str = "20200101T000000Z";
const REGION: &str = "us-east-1";
/// Hash des leeren Koerpers — Reads/Deletes/Copy haben leeren Body.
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

/// Signiert `method path?query` gegen den Benutzer; `payload_sha256` ist der
/// Wire-Wert von x-amz-content-sha256 (Hex des Koerpers oder leeren Body).
fn sign(
    method: &str,
    path: &str,
    query: &str,
    host: &str,
    access_key: &str,
    secret: &str,
    payload_sha256: &str,
) -> String {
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
        "{method}\n{path}\n{canonical_query}\nhost:{host}\nx-amz-content-sha256:{payload_sha256}\nx-amz-date:{AMZ_DATE}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_sha256}"
    );
    let scope = format!("{DATE}/{REGION}/s3/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{AMZ_DATE}\n{scope}\n{}",
        t_sha256_hex(canonical.as_bytes())
    );
    let mut key = t_hmac(format!("AWS4{secret}").as_bytes(), DATE.as_bytes());
    key = t_hmac(&key, REGION.as_bytes());
    key = t_hmac(&key, b"s3");
    key = t_hmac(&key, b"aws4_request");
    let sig_hex: String = t_hmac(&key, to_sign.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{DATE}/{REGION}/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig_hex}"
    )
}

/// Signierter Request gegen den S3-Port eines Nodes (`query` roh ohne "?").
/// `body`: optionaler Koerper (der Payload-Hash wird dann ueber den Inhalt
/// berechnet — Put-Tests signieren damit den echten Stream).
// shortcut: 8 Argumente — der Signer spiegelt die Wire-Form 1:1; Aufteilen
// waere hier weniger uebersichtlich (Test-Code, kein Produkt-Vertrag).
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
    let auth = sign(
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
        .header("x-amz-date", AMZ_DATE)
        .header("x-amz-content-sha256", payload);
    if let Some(b) = body {
        req = req.body(b.to_vec());
    }
    req
}

/// MD5-Hex eines Inhalts (S3-Single-Part-Regel — Erwartung fuer ETag).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------------------
// Cluster-Basis: drei [raft]-Nodes mit S3-Port + Init-Shard (Muster
// s3_bucket_e2e::boot_3 — deterministisch, nicht auf den Planner-Takt).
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

/// Init-Shard ueber die volle Range von Hand seeden (Muster s3_bucket_e2e).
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
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("bereits") => {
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
    panic!("kein config-leader bekannt");
}

/// Index des Nodes, dessen lokale Meta-Gruppe den Init-Shard fuehrt — Reads
/// (ReadIndex) und der Registerschrieb laufen dort; der Follower-Forward-
/// Test nutzt einen anderen Knoten absichtlich.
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

/// S3-Benutzer ueber die G1-Admin-Route anlegen (Task 8).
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

/// Bucket via S3 anlegen (Vorbereitung der Objekt-Tests).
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
    assert_eq!(res.status(), 200, "Bucket {bucket} angelegt");
}

/// Objekt via S3 PUT anlegen; liefert Status + ETag-Header.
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
/// identische Bytes -> delete (204) -> get 404 NoSuchKey; delete erneut ->
/// 204 (S3-Idempotenz).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_object_roundtrip_signed() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "medien").await;

    let content = b"nodaric objekt inhalt 2026".to_vec();
    let (status, etag) =
        put_object(&client, s3, &ak, &secret, "medien", "hallo.txt", &content).await;
    assert_eq!(status, 200, "PUT Objekt");
    let etag = etag.expect("PUT liefert ETag-Header");
    let etag_unquoted = etag.trim_matches('"');
    assert_eq!(
        etag_unquoted,
        md5_hex(&content),
        "ETag = MD5 des Inhalts (S3-Single-Part-Regel)"
    );

    // HEAD: Metadata — Last-Modified != 0, ETag wie beim PUT, Groesse im
    // Content-Length-Header (s3fs-Attribut-Caching liest genau diese).
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/medien/hallo.txt",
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
        .unwrap_or_else(|| panic!("HEAD liefert Last-Modified: {res:?}"))
        .to_string();
    assert!(
        last_modified.ends_with("GMT") && !last_modified.starts_with("Thu, 01 Jan 1970"),
        "Last-Modified aus mtime_ms (nicht Epoch-Null): {last_modified}"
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
        "HEAD-Content-Length = Objektgroesse"
    );

    // GET: identische Bytes.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/medien/hallo.txt",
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

    // DELETE -> 204 (auch wenn es nichts zu loeschen gabe — s. unten).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/medien/hallo.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);

    // GET danach -> 404 + NoSuchKey-XML.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/medien/hallo.txt",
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
    assert!(
        body.contains("<Code>NoSuchKey</Code>"),
        "Fehler-XML: {body}"
    );

    // DELETE erneut -> weiterhin 204 (idempotent, S3-Semantik).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/medien/hallo.txt",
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

/// Brief Step 2: 40-MiB-Objekt (3 Fragmente: 16+16+8 MiB), Range quer ueber
/// die Chunk-1/2-Grenze (bei 16 MiB) -> exakte Bytes + 206 + Content-Range;
/// unerfuellbare Range (Start hinter dem Ende) -> 416 InvalidRange.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_get_across_chunk_boundary() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "gross").await;

    // Deterministischer 40-MiB-Inhalt (Muster data_e2e).
    let size = 40 * 1024 * 1024usize;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let (status, _) = put_object(&client, s3, &ak, &secret, "gross", "riesig.bin", &content).await;
    assert_eq!(status, 200, "PUT 40-MiB-Objekt");

    // Range quer ueber die Grenze zwischen Fragment 0 (0..16 MiB) und
    // Fragment 1 (16..32 MiB): 17 Bytes um die 16-MiB-Marke.
    let boundary = 16 * 1024 * 1024u64;
    let (start, end) = (boundary - 8, boundary + 8); // inklusiv
    let range = format!("bytes={start}-{end}");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/gross/riesig.bin",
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
        "Content-Range der 206-Antwort"
    );
    let bytes = res.bytes().await.unwrap();
    assert_eq!(bytes.len(), (end - start + 1) as usize);
    assert_eq!(
        bytes,
        content[start as usize..=end as usize],
        "Range ueber Chunk-Grenze hinweg: exakte Bytes"
    );

    // Offene Range bytes=<start>- : bis zum Ende.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/gross/riesig.bin",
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

    // Unerfuellbar (Start == Groesse) -> 416 + InvalidRange-XML.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/gross/riesig.bin",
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
        "Fehler-XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 3: CopyObject — gleiches Bucket (neue Version ueberschreibt)
/// und unterschiedliches Bucket; Quelle fehlt -> 404 NoSuchKey.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_object_works() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "quelle").await;
    create_bucket(&client, s3, &ak, &secret, "ziel").await;

    let content = b"kopier-inhalt ueber bucket-grenzen".to_vec();
    let (status, etag) =
        put_object(&client, s3, &ak, &secret, "quelle", "datei.txt", &content).await;
    assert_eq!(status, 200);

    // Copy innerhalb des gleichen Buckets (neue Version an einem anderen Key).
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/quelle/kopie.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("x-amz-copy-source", "quelle/datei.txt")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "Copy gleiches Bucket");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/quelle/kopie.txt",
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

    // Copy ueber Bucket-Grenzen.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/ziel/uebertragen.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("x-amz-copy-source", "quelle/datei.txt")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "Copy unterschiedliches Bucket");
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/ziel/uebertragen.txt",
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
    // ETag des Kopie-Objekts = MD5 des Inhalts (put_object rechnet neu).
    assert_eq!(etag_header, Some(format!("\"{}\"", md5_hex(&content))));
    let _ = etag;

    // Quelle fehlt -> 404 NoSuchKey (Copy-Quelle wird linearisiert gelesen).
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/ziel/fehlt.txt",
        "",
        &ak,
        &secret,
        None,
    )
    .header("x-amz-copy-source", "quelle/gibt-es-nicht.txt")
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>NoSuchKey</Code>"),
        "Fehler-XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 4: ListObjectsV2 mit dir/-Struktur — Continuation-Loop
/// (max-keys=2, delimiter=/) sammelt alle Keys genau einmal, die cp-Gruppe
/// "dir/" erscheint exakt einmal ueber alle Seiten, jede Seite haelt sich an
/// max-keys; prefix-Listing ohne Delimiter liefert die unterdrueckten Keys;
/// start-after schneidet vorne ab; max-keys > 1000 -> 400.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_objects_v2_prefix_delimiter_pagination() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "verzeichnisse").await;

    // dir/-Struktur: 5 Keys, 3 davon unter "dir/".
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
            "verzeichnisse",
            key,
            key.as_bytes(),
        )
        .await;
        assert_eq!(status, 200, "PUT {key}");
    }

    // Eine ListObjectsV2-Seite holen; liefert (keys, cps, truncated, token,
    // roher Body). Das async-move-Block bekommt eigene Kredenzen (Klone).
    let list_page = |query: String| {
        let client = client.clone();
        let ak = ak.clone();
        let secret = secret.clone();
        async move {
            let res = s3_req(
                &client,
                reqwest::Method::GET,
                s3,
                "/v1/s3/verzeichnisse",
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
        assert!(pages <= 10, "Pagination laeuft nicht ins Unermessliche");
        assert!(
            keys.len() + cps.len() <= 2,
            "max-keys respektiert (Seite: {body})"
        );
        all_keys.extend(keys);
        all_cps.extend(cps);
        if !truncated {
            assert!(next.is_none(), "ohne truncation kein Token: {body}");
            break;
        }
        token = Some(next.expect("truncated liefert NextContinuationToken"));
    }

    // cp-Gruppe exakt einmal ueber alle Seiten; Keys genau einmal.
    assert_eq!(
        all_cps.iter().filter(|p| *p == "dir/").count(),
        1,
        "cp-Gruppe dir/ exakt einmal: {all_cps:?}"
    );
    all_keys.sort();
    assert_eq!(
        all_keys,
        vec!["other.txt".to_string(), "root.txt".to_string()],
        "Inhalts-Keys genau einmal (dir/* ist unter der cp-Gruppe)"
    );

    // prefix-Listing ohne Delimiter: die unter dir/ untergedrueckten Keys,
    // genau einmal, keine cp.
    let (keys, cps, truncated, _, _) =
        list_page("list-type=2&prefix=dir%2F&max-keys=10".to_string()).await;
    assert!(!truncated);
    assert!(cps.is_empty(), "ohne delimiter keine cp: {cps:?}");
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

    // start-after: hinter dir/b.txt bleibt nur dir/sub/c.txt uebrig.
    let (keys, _, truncated, _, _) =
        list_page("list-type=2&prefix=dir%2F&start-after=dir%2Fb.txt&max-keys=10".to_string())
            .await;
    assert!(!truncated);
    assert_eq!(keys, vec!["dir/sub/c.txt".to_string()]);

    // max-keys ueber der Obergrenze -> 400 InvalidRequest.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/verzeichnisse",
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
        "Fehler-XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Roh-Scan der Objekt-Gruppe am Leader (T9/T10-Muster wie data_e2e
/// `scan_rows`): alle Zeilen unter `prefix` im G1-Header-Request.
async fn scan_rows(h: &NodeHandle, prefix: &str) -> Vec<Value> {
    let gkey = nodaric_meta::meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .query(&[("prefix", prefix.to_string()), ("limit", "10".to_string())])
        .send()
        .await
        .expect("leader-list antwortet");
    assert_eq!(res.status(), 200, "Leader-Scan am Leader {}", h.rpc_addr);
    let body: Value = res.json().await.unwrap();
    body["entries"].as_array().cloned().unwrap_or_default()
}

/// Percent-Escape fuer Query-Werte im Test (Minimalform: nur was die
/// Wire-Form braucht — Buchstaben/Zahlen bleiben, alles andere %XX).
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

/// Deliverable 3 (Follower-Forward): PUT ueber den S3-Port eines Meta-
/// FOLLOWERS -> genau ein Forward der Register-Zeile an die G1-Route des
/// Leaders -> 200 + ETag; das Objekt ist am Leader lesbar; DELETE ueber den
/// Follower -> 204.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_write_on_follower_forwards() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let leader_idx = meta_leader_idx(&handles).await;
    let leader_s3 = handles[leader_idx].s3_addr.unwrap();
    // Ein FOLLOWER der Meta-Gruppe (nicht der Config-Leader noetig — die
    // Objekt-Pipeline laeuft ueber die Meta-Gruppe).
    let follower_idx = [0, 1, 2].into_iter().find(|i| *i != leader_idx).unwrap();
    let follower_s3 = handles[follower_idx].s3_addr.unwrap();

    // Benutzer-Propagierung zum Follower absichern (Apply-Lag ms).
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

    // PUT ueber den Follower -> 200 (Forward der Register-Zeile).
    let content = b"follower-geschriebenes objekt".to_vec();
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        follower_s3,
        "/v1/s3/via-follower/notiz.txt",
        "",
        &ak,
        &secret,
        Some(&content),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "PUT ueber Follower (Forward)");
    assert_eq!(
        res.headers().get("etag").map(|v| v.to_str().unwrap()),
        Some(format!("\"{}\"", md5_hex(&content)).as_str()),
        "Forward-Antwort traegt den ETag"
    );

    // Lesbar am Leader (dort committet).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        leader_s3,
        "/v1/s3/via-follower/notiz.txt",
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

    // DELETE ueber den Follower -> 204 (Forward); danach am Leader weg
    // (Zeugen-Scan der Objekt-Gruppe am Leader: Zeile vor dem Delete da,
    // danach weg).
    assert_eq!(
        scan_rows(&handles[leader_idx], "via-follower\u{0}")
            .await
            .len(),
        1,
        "Zeile existiert vor dem Delete"
    );
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        follower_s3,
        "/v1/s3/via-follower/notiz.txt",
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
        "Register-Zeile nach dem Follower-Delete weg"
    );
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        leader_s3,
        "/v1/s3/via-follower/notiz.txt",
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
