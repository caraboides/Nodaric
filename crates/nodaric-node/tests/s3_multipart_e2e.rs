//! Plan 3, Task 12: Multipart-Upload e2e am ECHTEN Node-Router (Muster
//! s3_object_e2e): CreateMultipartUpload/UploadPart/CompleteMultipartUpload/
//! AbortMultipartUpload/ListParts durch den dedizierten [s3]-Port, signiert
//! mit SigV4. Der Test-Signer ist absichtlich EIGENSTAENDIG (Task-10/11-
//! Muster); dynamisches Datum (Plan 5, Task 9): das ±15-Minuten-Skew-
//! Fenster lehnt fruehere Fix-Daten (20200101) ab — Stempel aus
//! `support::now_amz_stamp`.
//!
//! Abgedeckt (Brief Steps + Ledger-PFlicht):
//! - multipart_full_flow: 2 Parts à 16 MiB -> complete -> GET identische
//!   Bytes -> ETag endet auf "-2" -> HEAD-Groesse 32 MiB.
//! - multipart_abort_removes_part_chunks: Abort loescht NUR die Zeile
//!   (Zeilen-Only, Ledger H1 — die Part-Chunks werden als Waisen liegen
//!   gelassen); der Waisen-Sweep (Grace 0, Test-Seam) holt sie ein —
//!   Inventory-Zeugen (Part-Chunks weg) + Session-Zeile weg + Objekt 404.
//! - complete_idempotent_same_result: gleicher Complete-Call nach Erfolg ->
//!   gleiches Resultat (Register ist die Wahrheit).
//! - listparts_sorted: Parts 3/1/2 -> Liste sortiert; unbekannt/completed ->
//!   404 NoSuchUpload.
//! - part_size_validation: Teil-Part < 5 MiB -> EntityTooSmall; letzter Part
//!   < 5 MiB -> erlaubt; partNumber-Grenzen -> InvalidArgument.
//! - sweeper_collects_stale_sessions: Test-Seam upload_sweep_age=0 — verlassene
//!   Session wird eingesammelt (Chunks + Zeile weg), eine LEBENDE Session
//!   blockiert den Loesch-Teil NICHT mehr (GC-Freezer-Bedingung, Task-7-Review).
//! - multipart_full_flow_on_follower (Task 13): der ganze Flow + Abort auf
//!   einem Meta-Follower (Session-Zeilen-Lesung forwardet an den Leader).

mod support;

use std::time::Duration;

// `Digest` ist derselbe Trait (Re-Export aus `digest`) fuer MD5 und SHA256 —
// einmal importiert, beide Typen bekommen ihre `digest`-Methoden.
use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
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
// gleiche Wire-Regeln wie s3_object_e2e (rohe Query-Paare 1:1, sortiert).
// ---------------------------------------------------------------------------

const REGION: &str = "us-east-1";
/// Hash des leeren Koerpers — Reads/Deletes/Aborts haben leeren Body.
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
/// Liefert Authorization + verwendeten x-amz-date-Stempel (Plan 5, Task 9:
/// dynamisches Datum — das Skew-Fenster akzeptiert nur aktuelle Zeit).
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

/// Signierter Request gegen den S3-Port eines Nodes (`query` roh ohne "?").
/// `body`: optionaler Koerper (der Payload-Hash wird dann ueber den Inhalt
/// berechnet — Part-Puts signieren damit den echten Stream).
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

/// MD5-Hex eines Inhalts (Part-ETag / Single-Part-Regel).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    let out: [u8; 16] = h.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

/// MD5-Rohbytes eines Inhalts (Multipart-ETag-Regel: Concat der Part-MD5s).
fn md5_raw(bytes: &[u8]) -> [u8; 16] {
    let mut h = Md5::new();
    h.update(bytes);
    h.finalize().into()
}

/// BLAKE3-Hex eines Inhalts (Storage-Key der Part-Chunks — Inventory-Zeugen).
fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes)
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

// ---------------------------------------------------------------------------
// Cluster-Basis: drei [raft]-Nodes mit S3-Port + Init-Shard (Muster
// s3_object_e2e::boot_3 — deterministisch, nicht auf den Planner-Takt).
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
    panic!("kein config-leader bekannt");
}

/// Index des Nodes, dessen lokale Meta-Gruppe den Init-Shard fuehrt — Writes
/// und linearisierbare Reads laufen dort.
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

/// Bucket via S3 anlegen (Vorbereitung).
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

/// Roh-Scan der Objekt-Gruppe am Leader (T9/T10-Muster): alle Zeilen unter
/// `prefix` — Zeuge fuer Register- und Session-Zeilen.
async fn scan_rows(h: &NodeHandle, prefix: &str) -> Vec<Value> {
    let gkey = nodaric_meta::meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .query(&[("prefix", prefix.to_string()), ("limit", "50".to_string())])
        .send()
        .await
        .expect("leader-list antwortet");
    assert_eq!(res.status(), 200, "Leader-Scan am Leader {}", h.rpc_addr);
    let body: Value = res.json().await.unwrap();
    body["entries"].as_array().cloned().unwrap_or_default()
}

/// Inventory eines Nodes (Task-2-Route, G1-Header): sortierte Hex-Hashes.
async fn inventory_of(h: &NodeHandle) -> Vec<String> {
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/data/inventory", h.rpc_addr))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .expect("node antwortet");
    assert_eq!(res.status(), 200, "inventory an {}", h.rpc_addr);
    res.json::<Value>()
        .await
        .unwrap()
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_str().expect("hex string").to_string())
        .collect()
}

/// Direkter Chunk-POST an einem Node (G1-Header) — legt einen Chunk OHNE
/// Register ab (Muster data_e2e: Waisen-/Session-Simulator).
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
        .expect("node antwortet");
    assert_eq!(res.status(), 200, "chunk {hex} an {}", h.rpc_addr);
}

// ---------------------------------------------------------------------------
// Multipart-Helfer (Wire-Form)
// ---------------------------------------------------------------------------

/// POST ?uploads — CreateMultipartUpload; liefert die UploadId aus dem XML.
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

/// PUT ?partNumber=N&uploadId= — UploadPart; liefert Status + ETag-Header.
// shortcut: 9 Argumente — Spiegelt die Wire-Form 1:1 (Test-Helfer wie der
// Signer; Aufteilen waere hier weniger uebersichtlich).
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

/// POST ?uploadId= mit Complete-Multipart-Upload-XML — liefert Status + Body.
// shortcut: 8 Argumente — Spiegelt die Wire-Form 1:1 (Test-Helfer wie der
// Signer; Aufteilen waere hier weniger uebersichtlich).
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

/// GET ?uploadId= — ListParts; liefert Status + Body.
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

/// DELETE ?uploadId= — AbortMultipartUpload; liefert den Status.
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

/// Deterministischer Inhalt der given Groesse (Muster data_e2e/s3_object_e2e).
fn content_of(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 251) as u8).collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: 2 Parts à 16 MiB (gesamt 32 MiB) -> complete -> GET
/// identische Bytes -> ETag endet auf "-2" -> HEAD-Groesse 32 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_full_flow() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    // (1) Initiate -> 200 + UploadId.
    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "gross.bin").await;
    assert_eq!(status, 200, "Initiate: {upload_id}");
    assert_eq!(upload_id.len(), 16, "UploadId = 16 Hex: {upload_id}");
    assert!(upload_id.bytes().all(|b| b.is_ascii_hexdigit()));

    // (2) Zwei Parts à 16 MiB — ETag je Part = MD5 des Parts (gequotet).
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
        "gross.bin",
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
        "gross.bin",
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

    // (3) Complete -> 200 + ETag = md5(concat der Part-MD5s)-2 (S3-Regel).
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
        "gross.bin",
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

    // (4) GET: identische 32-MiB-Bytes.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/gross.bin",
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
    assert_eq!(got.as_ref(), full.as_slice(), "Bytes identisch");
    assert_eq!(
        etag_header.as_deref(),
        Some(format!("\"{expected_etag}\"").as_str()),
        "GET-ETag = Multipart-ETag"
    );

    // (5) HEAD: Groesse 32 MiB im Content-Length-Header.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/multipart/gross.bin",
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
        "HEAD-Groesse = 32 MiB"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 2: Abort loescht NUR die Session-Zeile (Zeilen-Only, Ledger
/// H1 — der content-addressed Store teilt Chunks identischen Inhalts; der
/// einzige sichere Chunk-Loescher ist die referenzgepruefte Waisen-GC).
/// Nach dem Zeilen-Loescher sind die Part-Chunks Waisen: der Waisen-Sweep
/// hier (Grace 0, Test-Seam — Muster sweeper_collects_stale_sessions)
/// holt sie ein, damit das Inventory-Zeugnis "Parts weg" bleibt (r=3
/// heisst jeder Chunk liegt ueberall). Die Session-Zeile ist weg und das
/// Objekt existiert nicht.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_abort_removes_part_chunks() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let leader_idx = meta_leader_idx(&handles).await;
    let s3 = handles[leader_idx].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "abbrech.bin").await;
    assert_eq!(status, 200);

    // Ein Part >= 5 MiB (damit der Abort nicht am Complete-Schema haengt).
    let part = content_of(5 * 1024 * 1024);
    let part_hex = blake3_hex(&part);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "abbrech.bin",
        &upload_id,
        1,
        &part,
    )
    .await;
    assert_eq!(st, 200);

    // Zeugen vor dem Abort: Part-Chunk auf jedem Knoten, Session-Zeile da.
    for h in &handles {
        assert!(
            inventory_of(h).await.contains(&part_hex),
            "Part-Chunk liegt auf {} vor dem Abort",
            h.rpc_addr
        );
    }
    assert_eq!(
        scan_rows(&handles[leader_idx], "!uploads/multipart/")
            .await
            .len(),
        1,
        "Session-Zeile existiert"
    );

    // Abort -> 204.
    assert_eq!(
        abort(
            &client,
            s3,
            &ak,
            &secret,
            "multipart",
            "abbrech.bin",
            &upload_id
        )
        .await,
        204,
        "Abort"
    );

    // Waisen-Wiedergewinnung (Task 7 GC): nach dem Zeilen-Loescher
    // referenzieren die Part-Chunks nichts mehr (Zeile weg, kein
    // Objekt-Register) — der Sweep mit Grace 0 (Test-Seam, Muster
    // sweeper_collects_stale_sessions) holt sie als Waisen ein.
    // upload_sweep_age ist hier irrelevant (die Zeile ist schon weg —
    // reiner Phase-2-Waisen-Pfad).
    let meta = handles[leader_idx].meta_arc().expect("meta-service");
    let rep = orphan_sweep(&SweepDeps {
        role: handles[leader_idx].config_role().expect("config-Rolle"),
        meta: &meta,
        grace: Duration::ZERO,
        upload_sweep_age: UPLOAD_SWEEP_AGE,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(
        rep.deleted, 3,
        "part-chunk auf 3 ownern als Waise eingesammelt"
    );

    // Datei-Wahrheit: Part-Chunk ueberall weg.
    for h in &handles {
        assert!(
            !inventory_of(h).await.contains(&part_hex),
            "Part-Chunk weg von {} nach dem Abort",
            h.rpc_addr
        );
    }
    // Session-Zeile weg; Objekt existiert nicht.
    assert!(
        scan_rows(&handles[leader_idx], "!uploads/multipart/")
            .await
            .is_empty(),
        "Session-Zeile nach dem Abort weg"
    );
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/abbrech.bin",
        "",
        &ak,
        &secret,
        None,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404, "kein Objekt nach dem Abort");

    // Abort erneut -> 404 NoSuchUpload (die Session ist weg).
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "abbrech.bin",
        &upload_id,
    )
    .await;
    assert_eq!(st, 404, "ListParts nach Abort: {body}");
    assert!(body.contains("<Code>NoSuchUpload</Code>"), "{body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Deliverable 3: gleicher Complete-Call nach Erfolg -> gleiches Resultat
/// (Register ist die Wahrheit; idempotent-success statt S3-Fehler —
/// dokumentierte Wahl im Report).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_idempotent_same_result() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    let (status, upload_id) = initiate(&client, s3, &ak, &secret, "multipart", "einzig.bin").await;
    assert_eq!(status, 200);

    // Ein letzter Part darf beliebig klein sein (S3-Regel).
    let part = content_of(1024 * 1024);
    let part_etag = md5_hex(&part);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "einzig.bin",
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
        "einzig.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st1, 200, "erster Complete: {body1}");
    assert!(
        body1.contains(&format!("<ETag>\"{expected_etag}\"</ETag>")),
        "{body1}"
    );

    // Replay: gleicher Call -> gleiches Resultat (200, gleicher ETag).
    let (st2, body2) = complete(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "einzig.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st2, 200, "Complete-Replay: {body2}");
    assert!(
        body2.contains(&format!("<ETag>\"{expected_etag}\"</ETag>")),
        "Replay-ETag wie erster Complete: {body2}"
    );

    // Und das Objekt ist lesbar (die Wahrheit steht im Register).
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/multipart/einzig.bin",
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

/// Deliverable 3: ListParts sortiert (Upload-Reihenfolge 3/1/2 -> Liste
/// 1/2/3); unbekannte UploadId -> 404 NoSuchUpload; nach Complete -> 404.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listparts_sorted() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    let (status, upload_id) =
        initiate(&client, s3, &ak, &secret, "multipart", "sortiert.bin").await;
    assert_eq!(status, 200);

    // Bewusst ausser der Reihenfolge: 3, 1, 2 (je 5 MiB, damit Complete
    // spaeter an der 5-MiB-Regel fuer die Nicht-letzten besteht).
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
            "sortiert.bin",
            &upload_id,
            *n,
            &part,
        )
        .await;
        assert_eq!(st, 200, "UploadPart {n}");
    }

    // Liste: PartNummern aufsteigend 1/2/3, je mit Groesse + ETag.
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "sortiert.bin",
        &upload_id,
    )
    .await;
    assert_eq!(st, 200, "ListParts: {body}");
    let numbers: Vec<u32> = body
        .split("<PartNumber>")
        .skip(1)
        .filter_map(|s| s.split("</PartNumber>").next()?.parse().ok())
        .collect();
    assert_eq!(numbers, vec![1, 2, 3], "sortiert: {body}");
    assert!(
        body.contains(&format!("<ETag>\"{}\"</ETag>", md5_hex(&part))),
        "{body}"
    );
    assert!(body.contains("<Size>5242880</Size>"), "{body}");
    assert!(body.contains("<ListPartsResult"), "{body}");

    // Unbekannte UploadId -> 404 NoSuchUpload.
    let (st, body) = list_parts(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "sortiert.bin",
        "0000000000000000",
    )
    .await;
    assert_eq!(st, 404, "{body}");
    assert!(body.contains("<Code>NoSuchUpload</Code>"), "{body}");

    // Nach Complete: 404 NoSuchUpload (die Zeile ist mit dem Register weg).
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
        "sortiert.bin",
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
        "sortiert.bin",
        &upload_id,
    )
    .await;
    assert_eq!(st, 404, "ListParts nach Complete: {body}");
    assert!(body.contains("<Code>NoSuchUpload</Code>"), "{body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Deliverable 5 (S3-Regel): Nicht-letzter Part < 5 MiB -> 400
/// EntityTooSmall (am Complete geprueft); letzter Part < 5 MiB -> erlaubt;
/// partNumber ausserhalb 1..=10000 -> InvalidArgument.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn part_size_validation() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[meta_leader_idx(&handles).await].s3_addr.unwrap();
    create_bucket(&client, s3, &ak, &secret, "multipart").await;

    // (1) Teil-Part (Nr. 1) unter 5 MiB + letzter Part -> Complete scheitert.
    let (status, upload_id) =
        initiate(&client, s3, &ak, &secret, "multipart", "zu-klein.bin").await;
    assert_eq!(status, 200);
    let small = content_of(4 * 1024 * 1024);
    let last = content_of(1024 * 1024);
    let (st, _) = upload_part(
        &client,
        s3,
        &ak,
        &secret,
        "multipart",
        "zu-klein.bin",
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
        "zu-klein.bin",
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
        "zu-klein.bin",
        &upload_id,
        &parts,
    )
    .await;
    assert_eq!(st, 400, "EntityTooSmall: {body}");
    assert!(body.contains("<Code>EntityTooSmall</Code>"), "{body}");

    // (2) Einzelner (letzter) Part unter 5 MiB -> erlaubt.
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
    assert_eq!(st, 200, "letzter Part klein ist erlaubt: {body}");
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

    // (3) partNumber-Grenzen: 0 und 10001 -> InvalidArgument (Rohtext fuer
    // den XML-Code — upload_part liefert nur Status + ETag-Header). Kleiner
    // Koerper: die Pruefung ist query-basiert; ein grosser Koerper liesse
    // den Frueh-Antwort-/Body-Write-Wettlauf des Servers (BrokenPipe) im
    // Test offen — der Check selbst ist unabhaengig von der Koerpergroesse.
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

/// Deliverable 4 (Task-7-Review-Bedingung / GC-Freezer): der Sweeper
/// sammelt verlassene Sessions ein (Seam `upload_sweep_age = 0`: Part-Chunks
/// + Zeile weg, Waisen daneben) — und eine LEBENDE (unreife) Session-Zeile
/// blockiert den Loesch-Teil NICHT mehr: ein zweiter Sweep mit Default-Frist
/// tilgt die Waise trotz lebender Zeile (unter der alten Blocker-Regel ware
/// der Loesch-Teil dort eingefroren) und schuetzt den Part-Chunk der
/// lebenden Session (In-Flight-Schutz).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sweeper_collects_stale_sessions() {
    let (dir, handles) = boot_3().await;
    let li = meta_leader_idx(&handles).await;
    let meta = handles[li].meta_arc().expect("meta-service");

    // (1) Verlassene Session: Part-Chunk direkt auf allen Knoten ablegen
    // (kein Upload ueber die S3-Flaeche — die Zeile wird hier per
    // Gruppen-Commit gepflanzt, created_at = 0 -> uralt) + Waise A.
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
        }],
    };
    let stale_key = session_key("multipart", "verwaist.bin", "aabbccddeeff0011");
    commit_register(
        &meta,
        MetaCmd::Put {
            key: stale_key.clone(),
            value: session_bytes(&row),
        },
    )
    .await
    .expect("session-zeile gepflanzt");
    let orphan_a = b"waise-a-ohne-session".to_vec();
    let orphan_a_hex = blake3_hex(&orphan_a);
    for h in &handles {
        chunk_post(h, &orphan_a_hex, &orphan_a).await;
    }

    // Sweep 1: upload_sweep_age = 0 (Test-Seam) — jede Session ist reif.
    let rep = orphan_sweep(&SweepDeps {
        role: handles[li].config_role().expect("config-Rolle"),
        meta: &meta,
        grace: Duration::ZERO,
        upload_sweep_age: Duration::ZERO,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep.session_rows, 1, "eine zeile gescannt");
    assert_eq!(rep.sessions_expired, 1, "verlassene session eingesammelt");
    assert_eq!(
        rep.session_chunks_deleted, 3,
        "part-chunk auf 3 ownern gezielt geloescht"
    );
    assert_eq!(rep.deleted, 3, "waise-a auf 3 knoten (phase 2 lief)");
    // Datei-Wahrheit: Part-Chunk + Waise ueberall weg.
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            !inv.contains(&part_hex),
            "part-chunk weg von {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&orphan_a_hex),
            "waise-a weg von {}",
            h.rpc_addr
        );
    }
    // Zeilen-Wahrheit: die Session-Zeile ist weg.
    assert!(
        scan_rows(&handles[li], "!uploads/").await.is_empty(),
        "session-zeile weg"
    );

    // (2) GC-Freeze-Bedingung: eine LEBENDE (unreife) Zeile darf den
    // Loesch-Teil nicht einfrieren. Frische Zeile + Part-Chunk B + Waise B.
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
        }],
    };
    let live_key = session_key("multipart", "lebt.bin", "ff00112233445566");
    commit_register(
        &meta,
        MetaCmd::Put {
            key: live_key,
            value: session_bytes(&live_row),
        },
    )
    .await
    .expect("lebende session-zeile gepflanzt");
    let orphan_b = b"waise-b-neben-lebender-session".to_vec();
    let orphan_b_hex = blake3_hex(&orphan_b);
    for h in &handles {
        chunk_post(h, &orphan_b_hex, &orphan_b).await;
    }

    // Sweep 2: upload_sweep_age = Default (86400 s) — die frische Zeile ist
    // NICHT reif; der Loesch-Teil muss trotzdem laufen.
    let rep2 = orphan_sweep(&SweepDeps {
        role: handles[li].config_role().expect("config-Rolle"),
        meta: &meta,
        grace: Duration::ZERO,
        upload_sweep_age: UPLOAD_SWEEP_AGE,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep2.session_rows, 1, "lebende zeile gezaehlt");
    assert_eq!(rep2.sessions_expired, 0, "frische zeile bleibt stehen");
    assert_eq!(
        rep2.session_chunks_deleted, 0,
        "part-chunk der lebenden session bleibt (in-flight)"
    );
    assert_eq!(
        rep2.deleted, 3,
        "waise-b trotz lebender zeile eingesammelt — phase 2 lief (GC nicht eingefroren)"
    );
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            inv.contains(&part_b_hex),
            "part-chunk der lebenden session bleibt auf {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&orphan_b_hex),
            "waise-b weg von {}",
            h.rpc_addr
        );
    }
    assert_eq!(
        scan_rows(&handles[li], "!uploads/").await.len(),
        1,
        "lebende zeile bleibt stehen"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Task 13 (Read-Forwarding): Multipart-Voll_flow auf einem Meta-FOLLOWER —
/// die Session-Zeilen-Lesung forwardet an den Meta-Shard-Leader (G1),
/// Parts/Commits folgen dem Follower-Schreib-Muster. Danach am Leader
/// lesbar; Abort ebenfalls ueber den Follower.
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

    // Bucket-Sicht zum Follower absichern (Config-Apply-Lag ms).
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

    // Voll-Flow ueber den Follower: initiate + 2 Parts + ListParts + Complete.
    let (status, upload_id) =
        initiate(&client, follower_s3, &ak, &secret, "mp-follower", "f.bin").await;
    assert_eq!(status, 200, "Initiate ueber Follower");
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
    assert_eq!(st1, 200, "UploadPart 1 ueber Follower");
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
    assert_eq!(st2, 200, "UploadPart 2 ueber Follower");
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
    assert_eq!(lst, 200, "ListParts ueber Follower: {lbody}");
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
    assert_eq!(cst, 200, "Complete ueber Follower: {cbody}");

    // Das Objekt ist am Leader vollstaendig lesbar.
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

    // Abort ueber den Follower: 204, danach ListParts -> 404 NoSuchUpload.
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
        "Abort ueber Follower"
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
    assert_eq!(lst2, 404, "Session nach Abort weg");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Task 13: PARALLELE UploadParts in dieselbe Session — aws-cli/s3transfer
/// laedt Parts gleichzeitig hoch; der atomare Leader-seitige Merge
/// (`/v1/object/session-part` unter Per-Session-Mutex) darf keine Updates
/// verlieren. 4 parallele Parts -> Complete -> Objekt vollstaendig lesbar.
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

    // 4 Parts (5/6/7/8 MiB — alle >= 5-MiB-Regel fuer nicht-letzte Parts),
    // gleichzeitig losschicken.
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
        assert_eq!(st, 200, "paralleler UploadPart {}", i + 1);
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
    assert_eq!(cst, 200, "Complete nach parallelen Parts: {cbody}");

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
        "kein Part verloren gegangen"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
