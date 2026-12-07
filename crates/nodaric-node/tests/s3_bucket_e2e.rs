//! Plan 3, Task 10: die S3-Bucket-Oberflaeche (Bucket-Operationen + XML-
//! Fehlerformat) e2e am ECHTEN Node-Router (Muster bucket_e2e/meta_e2e):
//! dedizierter [s3]-Port, SigV4-Auth (KEIN G1-Secret — SigV4 ist die Auth
//! dieser Public-Flaeche), Lifecycle, die Leere-Regel (409 BucketNotEmpty
//! vor RemoveBucket) und die Ablehnung ungesignter/verfalschter Requests als
//! S3-XML.
//!
//! Der Test-Signer unten ist absichtlich EIGENSTAENDIG (nutzt nicht die
//! nodaric-s3-Internas) — die Verankerung bleibt wie bei Task 8 auf der
//! Implementierungsseite. Dynamisches Datum (Plan 5, Task 9): das
//! ±15-Minuten-Skew-Fenster lehnt fruehere Fix-Daten (20200101) ab; der
//! Stempel stammt jetzt-orientiert aus `support::now_amz_stamp`.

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
/// Hash des leeren Koerpers — alle Bucket-Operationen hier haben leeren Body.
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

/// Signiert `method path?query` gegen den Benutzer; `host` ist der Header-
/// Wert, den reqwest aus der URL sendet. Liefert den Authorization-Wert +
/// den verwendeten x-amz-date-Stempel (Plan 5, Task 9: dynamisches Datum —
/// das Skew-Fenster akzeptiert nur aktuelle Zeit, Fix-Datum faellt durch).
fn sign(
    method: &str,
    path: &str,
    query: &str,
    host: &str,
    access_key: &str,
    secret: &str,
) -> (String, String) {
    let (date, amz_date) = now_amz_stamp();
    // Kanonische Query: rohe Wire-Paare 1:1 (kein Re-Encode), sortiert —
    // Paar ohne '=' folgt botocore: Schluessel mit leerem Wert ("a" -> "a=").
    // Gleiche Regel wie die Verifikationsseite (Task-8-Wire-Fix).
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

/// Signierter Request gegen den S3-Port eines Nodes (`query` roh ohne "?").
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
// Cluster-Basis: drei [raft]-Nodes mit S3-Port + Init-Shard (deterministisch,
// wie meta_e2e `cluster_with_shard` — nicht auf den Planner-Takt warten)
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
    // Sequenziell wie bucket_e2e: Seed = rpc-Adresse von node-1.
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

/// Init-Shard ueber die volle Range von Hand seeden (Muster meta_e2e
/// `cluster_with_shard`): danach routet jeder Key dorthin und die Meta-
/// Gruppen starten mit dem Watcher-Takt.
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

/// S3-Benutzer ueber die G1-Admin-Route anlegen (Task 8): liefert
/// (access_key, secret) — das Secret kommt genau einmal zurueck.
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

/// Objekt-Register-Zeile ueber die oeffentliche Meta-API schreiben
/// (Key = `bucket\0pfad`, wie die Objekt-Pipeline Task 5/6). Wiederholt bis
/// Erfolg — die Meta-Gruppe startet mit dem Watcher-Takt (<= 2 s).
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

/// Base64 fuer den Split-Seam (split_key_b64) — wie meta_e2e `b64`.
fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

/// Liegt `key` in der Range der Meta-Gruppe `gkey`? (G1-/raft-Route, wie
/// meta_e2e `owns_in_range`.) Zeuge fuer die Shard-Zugehoerigkeit einer
/// Register-Zeile nach einem Split.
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
/// 409 mit XML-Code BucketAlreadyExists.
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
        "/v1/s3/medien",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body = res.text().await.unwrap();
    assert!(body.is_empty(), "CreateBucket hat keinen Body");

    // Review-Minor 3 (Ledger H-b): Owner-Readback ueber die G1-Liste — der
    // Bucket muss den authentifizierten Access-Key als Owner tragen.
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
        .find(|b| b["name"] == json!("medien"))
        .expect("Bucket in der G1-Liste");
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
        "/v1/s3/medien",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // GetBucketLocation (?location=, wie botocore sie sendet) -> 200 +
    // us-east-1-Constraint.
    let res = s3_req(
        &client,
        reqwest::Method::GET,
        s3,
        "/v1/s3/medien",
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

    // ListBuckets (GET /v1/s3/) -> 200 + XML mit dem Namen.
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
        body.contains("<ListAllMyBucketsResult") && body.contains("<Name>medien</Name>"),
        "ListBuckets-XML: {body}"
    );

    // Duplikat -> 409 + XML-Code BucketAlreadyExists.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/medien",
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
        "Fehler-XML: {body}"
    );
    assert!(body.contains("<RequestId>"), "Fehler-XML braucht RequestId");

    // DeleteBucket (leer) -> 204.
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/medien",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);

    // HeadBucket danach -> 404.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/medien",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    // Loeschen eines fehlenden Buckets -> 404 NoSuchBucket.
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/fehlt",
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
        "Fehler-XML: {body}"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 2: Objekt-Register-Zeile im Bucket -> S3 DELETE -> 409
/// BucketNotEmpty, Bucket bleibt; Zeile weg -> DELETE -> 204.
#[tokio::test]
async fn delete_nonempty_bucket_409() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let node = &handles[l];
    let s3 = node.s3_addr.unwrap();

    // Bucket anlegen + eine Register-Zeile direkt ueber die Meta-API.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/voll",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    put_register(node, "voll", "datei.txt").await;

    // S3 DELETE -> 409 BucketNotEmpty (Leere-Regel, Ledger H-a).
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/voll",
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
        "Fehler-XML: {body}"
    );

    // Bucket ist noch da.
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/voll",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // Zeile loeschen -> DELETE succeeds (204).
    delete_register(node, "voll", "datei.txt").await;
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/voll",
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

/// Review-FAIL-Fall (Task 10): Auto-Split mitten in der Bucket-Range — die
/// Register-Zeilen eines Buckets koennen danach auf MEHREREN Meta-Shards
/// liegen. Der Leere-Check muss alle schneidenden Shards scannen, sonst
/// 204 auf einem vollen Bucket (und der Orphan-GC loescht die Daten spaeter
/// still). Seam: One-Shot-Split (G1) auf dem Init-Shard; Zeile per echtem
/// /v1/meta/put auf dem RECHTEN Shard — shard_for(prefix) sieht nur den
/// linken, der Single-Shard-Check haeelte also 204.
#[tokio::test]
async fn delete_nonempty_bucket_after_split_409() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let node = &handles[l];
    let s3 = node.s3_addr.unwrap();

    // Bucket anlegen — Register bleibt leer.
    let res = s3_req(
        &client,
        reqwest::Method::PUT,
        s3,
        "/v1/s3/streuer",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // Split mitten in die Bucket-Range: Split-Key `streuer\0m` — eigene
    // Register-Keys (`streuer\0zeitung.txt` >= Split-Key) wandern rechts.
    let split_key = b"streuer\x00m".to_vec();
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

    // Frische Map ueberall abwarten (Watcher-Takt <= 2 s), damit der Put
    // rechts landet — sonst pflaenzt die Zeile in den linken Shard.
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                return false;
            }
        }
        true
    })
    .await;

    // Zeile auf dem RECHTEN Shard pflanzen (echter /v1/meta/put) + Zeuge,
    // dass sie ausserhalb der linken Range liegt.
    put_register(node, "streuer", "zeitung.txt").await;
    let key = nodaric_meta::object_key("streuer", "zeitung.txt");
    assert!(
        owns_in_range(node, &right_gkey, &key).await,
        "Zeile muss im rechten Shard liegen"
    );
    assert!(
        !owns_in_range(node, &left_gkey, &key).await,
        "linker Shard darf die Zeile nicht mehr besitzen"
    );

    // S3 DELETE -> 409 BucketNotEmpty (Cross-Shard-Scan), Bucket ueberlebt.
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/streuer",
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
        "Fehler-XML: {body}"
    );
    let res = s3_req(
        &client,
        reqwest::Method::HEAD,
        s3,
        "/v1/s3/streuer",
        "",
        &ak,
        &secret,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200, "Bucket ueberlebt die Ablehnung");

    // Zeile weg -> DELETE 204: der Scan blockiert nicht dauerhaft.
    delete_register(node, "streuer", "zeitung.txt").await;
    let res = s3_req(
        &client,
        reqwest::Method::DELETE,
        s3,
        "/v1/s3/streuer",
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

/// Ein signierter Write auf einem FOLLOWER geht einmalig per Forward an die
/// G1-Admin-Route des Config-Leaders und funktioniert trotzdem — "S3-Gateway
/// auf jedem Node" (Haus-Muster fuer client-facing Writes, wie die Meta-API).
#[tokio::test]
async fn s3_write_on_follower_forwards_to_leader() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let follower = &handles[(l + 1) % 3];
    let s3 = follower.s3_addr.unwrap();

    // Benutzer-Propagierung zum Follower absichern (Apply-Lag ms): ein
    // signierter READ auf dem Follower geht erst durch, wenn die Middleware
    // den Benutzer im lokalen Register findet.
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

    // Create ueber den Follower -> 200 (geforwardet).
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

    // Der Bucket ist am Leader sichtbar (dort committet).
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

    // Delete ueber den Follower -> 204 (Leer-Check am Follower, Forward).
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

/// Auth-Ablehnungen als S3-XML: unsigniert -> 403 AccessDenied; falsches
/// Secret -> 403 SignatureDoesNotMatch; unbekannter Access-Key -> 403
/// InvalidAccessKeyId. Ein gueltig signierter Request erreicht den Handler
/// (200er-Pfad, s. Lifecycle-Test).
#[tokio::test]
async fn s3_auth_rejections() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let (ak, secret) = create_s3_user(&handles[l]).await;
    let client = reqwest::Client::new();
    let s3 = handles[l].s3_addr.unwrap();

    // Unsignierter Request -> 403 AccessDenied-XML (vor jedem Handler).
    let res = client
        .put(format!("http://{}/v1/s3/ohne-auth", s3))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 403);
    let body = res.text().await.unwrap();
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "Fehler-XML: {body}"
    );

    // Falsches Secret -> 403 SignatureDoesNotMatch.
    let wrong = "FALSCH".repeat(10);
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
        "Fehler-XML: {body}"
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
        "Fehler-XML: {body}"
    );

    // Gueltig signiert erreicht den Handler: GET /v1/s3/ -> 200 XML.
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
/// S3-Operation) darf nicht zu ListObjects V1 durchfallen — explizites 501
/// + NotImplemented-XML (Runbook-Zusage). Vor Fixwave C1 kam 200 +
/// V1-List-XML (falsche Form) zurueck.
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
        "/medien",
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
        "?uploads muss 501 sein, kein V1-Fall-Through"
    );
    let body = res.text().await.unwrap();
    assert!(body.contains("<Code>NotImplemented</Code>"), "XML: {body}");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
