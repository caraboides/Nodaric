//! Plan 4, Task 5: UI-Objekt-Routen e2e am ECHTEN [raft]-Knoten (Muster
//! ui_buckets_e2e `boot_3` + s3_object_e2e fuer den Objekt-Pfad). Abgedeckt:
//! Upload/Download-Roundtrip (md5-Identitaet, ETag/Size/Version-Vertrag),
//! 20-MiB-Upload (Fragmentierung intern, all-r-ACK — Review-Focus 5),
//! Listing mit Delimiter (Ordner via common_prefixes) + Pagination,
//! Ordner-Marker (`?folder=1`, strikt), fremdes Bucket -> 404, der
//! CSRF-Header fuer Upload/Loeschung und das Follower-Forward (Write einmalig
//! an den Leader, Leader-Wechsel-Fenster -> 503 `replica_unavailable`).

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
// Cluster-Helfer (gespiegelt nach ui_buckets_e2e)
// ---------------------------------------------------------------------------

/// Drei [raft]-Nodes mit committeten Config-Mitgliedern + Init-Shard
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
    panic!("kein config-leader bekannt");
}

/// Init-Shard ueber die volle Range von Hand seeden (Muster s3_bucket_e2e
/// `seed_init_shard`): danach routet jeder Key dorthin, ohne auf den
/// Planner-Takt zu warten. Replikat-Set = die ersten drei Knoten.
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

/// 64-Zeichen-Klein-Hex wie die CLI-Erzeugung (G1-Vertrag der Token-Route).
fn test_token(fill: u8) -> String {
    format!("{fill:02x}").repeat(32)
}

/// Token ueber die G1-Route anlegen; liefert die id (16 Klein-Hex).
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

/// Auf den lokalen Blick des Knotens warten (Apply-Lag-frei auf dem Leader).
async fn wait_leader_token(h: &NodeHandle, id: &str) {
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = h.config_role() else {
            return false;
        };
        role.local_admin_tokens().await.contains_key(id)
    })
    .await;
}

/// Den `nodaric_ui_session`-Wert aus den Set-Cookie-Headern ziehen.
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
        .expect("Set-Cookie mit nodaric_ui_session")
}

/// Login auf einem Knoten, bis der Token dort angewandt ist (Followern haben
/// Apply-Lag; der Session-Store ist pro Knoten — der Cookie muss vom
/// bedienten Knoten selbst stammen). Liefert die Session-ID.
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
            panic!("Login auf {} nicht erfolgreich innerhalb 20 s", h.ui_addr);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Authentifizierte UI-Request: Session-Cookie + (fuer Writes) CSRF-Header.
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

/// Wartet, bis der Bucket auf dem lokalen Blick von `h` `vorhanden` ist.
async fn wait_bucket_visible(h: &NodeHandle, name: &str, vorhanden: bool) {
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = h.config_role() else {
            return false;
        };
        role.local_shard_map().await.buckets.contains_key(name) == vorhanden
    })
    .await;
}

fn md5_hex(bytes: &[u8]) -> String {
    Md5::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Bucket ueber die UI-Route anlegen (201).
async fn create_bucket(client: &reqwest::Client, h: &NodeHandle, cookie: &str, name: &str) {
    let res = ui_req(client, h, reqwest::Method::POST, "/v1/ui/buckets", cookie)
        .json(&json!({"name": name}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        201,
        "Bucket-Anlage fuer {name} fehlgeschlagen"
    );
}

/// PUT mit begrenztem Retry auf 503 — der UI-Vertrag nennt den
/// Replikations-/Konsens-Fehler wiederholbar (`replica_unavailable`), und
/// unter Parallellast (Repo-Praezedenz task-2/3/4-Flakes) kann ein
/// Einzelversuch zeitweise scheitern. Kein Endlos-Retry: nach 3 Versuchen
/// geht der Fehler durch (die Asserts bleiben scharf); ein NICHT-503 wird
/// nie wiederholt.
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
    unreachable!("put_resp: 3 Versuche ausgeschöpft")
}

/// Objekt ueber die UI-Route hochladen (200); liefert den Response-Body.
async fn upload(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    path: &str,
    body: Vec<u8>,
) -> Value {
    let res = put_resp(client, h, cookie, path, body, None).await;
    assert_eq!(res.status(), 200, "Upload {path} fehlgeschlagen");
    res.json().await.unwrap()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: Upload -> Download md5-identisch; PUT-Vertrag
/// {etag, size, version} (ETag = MD5 des Inhalts); Content-Type aus dem
/// Register (Default octet-stream); DELETE 204 (idempotent); GET 404 danach;
/// NUL-Injection im Key/Bucket -> 400 `invalid`.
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
    create_bucket(&client, node, &cookie, "medien").await;

    // Upload mit Content-Type -> 200 {etag, size, version}.
    let inhalt = b"Inhalt des UI-Uploads.".to_vec();
    let res = put_resp(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/medien/objects/hallo.txt",
        inhalt.clone(),
        Some("text/plain"),
    )
    .await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["etag"], json!(md5_hex(&inhalt)));
    assert_eq!(body["size"], json!(inhalt.len()));
    assert!(
        body["version"].as_u64().unwrap() >= 1,
        "version (Register-Log-Index) muss gesetzt sein"
    );

    // Download identisch + Content-Type aus dem Register.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/medien/objects/hallo.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        res.headers().get("content-type").unwrap(),
        "text/plain",
        "Content-Type muss aus dem Register kommen"
    );
    assert_eq!(res.bytes().await.unwrap(), inhalt);

    // Ohne Content-Type beim Upload: GET serviert den S3-Default.
    let binaer = vec![0u8, 1, 2, 255];
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/medien/objects/binaer.bin",
        binaer.clone(),
    )
    .await;
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/medien/objects/binaer.bin",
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
    assert_eq!(res.bytes().await.unwrap(), binaer);

    // Loeschen: 204, danach 404; erneut 204 (S3-Idempotenz).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/medien/objects/hallo.txt",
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
        "/v1/ui/buckets/medien/objects/hallo.txt",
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
        "/v1/ui/buckets/medien/objects/hallo.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204, "DELETE ist idempotent");

    // NUL-Injection: Key und Bucket mit %00 -> 400 `invalid` (Kanten-
    // Validierung wie die S3-Oberflaeche — das NUL wuerde die
    // Register-Kodierung `bucket\0key` verschmelzen lassen).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PUT,
        "/v1/ui/buckets/medien/objects/schlecht%00key",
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

/// Brief Step 1 (Review-Focus 5): 20-MiB-Upload — die Pipeline fragmentiert
/// intern (16-MiB-Regel: 20 MiB = 2 Fragmente), all-r-ACK auf dem Put, und
/// der Download ist md5-identisch. Der Beweis, dass der UI-Put den S3-Put-
/// Pfad wirklich nutzt (kein Puffern ueber Fragment-Groesse hinaus noetig).
#[tokio::test]
async fn upload_20mib_fragmentiert_und_download_identisch() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0xef);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "fragmente").await;

    // Deterministisches Muster (kein Zufall noetig — es geht um die
    // Byte-Identitaet ueber die Fragment-Grenze hinweg).
    let groesse = 20 * 1024 * 1024;
    let daten: Vec<u8> = (0..groesse as u64).map(|i| (i % 251) as u8).collect();

    let body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/fragmente/objects/gross.bin",
        daten.clone(),
    )
    .await;
    assert_eq!(body["size"], json!(groesse));
    assert_eq!(body["etag"], json!(md5_hex(&daten)));

    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/fragmente/objects/gross.bin",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let runter = res.bytes().await.unwrap();
    assert_eq!(
        md5_hex(&runter),
        md5_hex(&daten),
        "Download muss md5-identisch sein (all-r-ACK-Pfad)"
    );

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: Listing mit delimiter=/ — dir/a + dir/b -> common_prefixes
/// ["dir/"], top -> entries; Keys OHNE `bucket\0`-Praefix (exakte String-
/// Matches). Zusaetzlich: Pagination (max_keys + truncated + start_after).
#[tokio::test]
async fn listing_mit_delimiter_zeigt_ordner() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x12);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "struktur").await;

    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/struktur/objects/dir/a.txt",
        b"a".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/struktur/objects/dir/b.txt",
        b"b".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/struktur/objects/top.txt",
        b"t".to_vec(),
    )
    .await;

    // Delimiter-Listing: Merge-Engine gruppiert dir/a + dir/b zu "dir/".
    let body: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/struktur/objects?delimiter=/",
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
        "Keys ohne bucket\\0-Praefix"
    );
    assert_eq!(body["common_prefixes"], json!(["dir/"]));
    assert_eq!(body["truncated"], json!(false));
    assert!(body["next_start_after"].is_null());
    // Feldeinstieg: size/last_modified_ms/etag je Eintrag.
    let eintrag = &body["entries"][0];
    assert_eq!(eintrag["size"], json!(1));
    assert!(eintrag["last_modified_ms"].as_u64().unwrap() > 0);
    assert_eq!(eintrag["etag"], json!(md5_hex(b"t")));

    // Pagination ohne Delimiter: max_keys=2 -> trunciert + Cursor;
    // start_after = Cursor -> Rest.
    create_bucket(&client, node, &cookie, "seiten").await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/seiten/objects/a.txt",
        b"1".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/seiten/objects/b.txt",
        b"2".to_vec(),
    )
    .await;
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/seiten/objects/c.txt",
        b"3".to_vec(),
    )
    .await;
    let seite1: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/seiten/objects?max_keys=2",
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
    let seite2: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/seiten/objects?start_after=b.txt",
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

    // Muellige List-Parameter -> 400 `invalid` (strikte Dekodierung wie
    // die S3-ListObjectsV2-Kante).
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
            &format!("/v1/ui/buckets/seiten/objects?{query}"),
            &cookie,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(res.status(), 400, "Query {query} muss 400 sein");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["code"], json!("invalid"));
    }

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: `?folder=1` (strikt) -> Key bekommt Trailing-Slash +
/// 0-Byte-Marker-Inhalt (s3fs-mkdir-Semantik, wie directory_marker_roundtrip
/// auf der S3-Flaeche); Body wird ignoriert; Marker erscheint im Listing;
/// `?folder=0`/`?folder=true` sind KEINE Marker. Loeschen wie ein Objekt.
#[tokio::test]
async fn folder_marker_anlegen_und_loeschen() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x34);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "ordner").await;

    // Marker mit ignoriertem Body -> 200 {size: 0, etag: MD5 des Leeren}.
    let body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/ordner/objects/backup?folder=1",
        b"sollte ignoriert werden".to_vec(),
    )
    .await;
    assert_eq!(body["size"], json!(0));
    assert_eq!(body["etag"], json!(md5_hex(b"")));
    assert!(body["version"].as_u64().unwrap() >= 1);

    // GET auf den Marker-Key -> 200, 0 Bytes.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/ordner/objects/backup/",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), Vec::<u8>::new());

    // Listing zeigt den Marker als Objekt-Key (size 0).
    let listing: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/ordner/objects?prefix=backup",
    )
    .await;
    let marker = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["key"] == json!("backup/"))
        .expect("Marker im Listing");
    assert_eq!(marker["size"], json!(0));

    // Key mit Trailing-Slash + ?folder=1: kein doppeltes "//".
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/ordner/objects/schon/?folder=1",
        Vec::new(),
    )
    .await;
    let listing: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/ordner/objects?prefix=schon",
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
        vec!["schon/".to_string()],
        "kein doppeltes Trailing-Slash"
    );

    // Strikte Parsung: ?folder=0 und ?folder=true sind normale Uploads.
    let body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/ordner/objects/echt.txt?folder=true",
        b"inhalt".to_vec(),
    )
    .await;
    assert_eq!(body["size"], json!(6));
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/ordner/objects/echt.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap(), b"inhalt".to_vec());

    // Marker loeschen wie ein Objekt: 204, danach 404, erneut 204.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ordner/objects/backup/",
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
        "/v1/ui/buckets/ordner/objects/backup/",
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
        "/v1/ui/buckets/ordner/objects/backup/",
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

/// Brief Step 1: fremdes/unbekanntes Bucket -> 404 `not_found` auf allen
/// Objekt-Routen (download ist der Kern, put/delete/list pinen dieselbe
//  NoSuchBucket-Abbildung).
#[tokio::test]
async fn download_fremder_bucket_404() {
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
        assert_eq!(res.status(), 404, "{method} {path} muss 404 sein");
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["code"], json!("not_found"));
    }

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: PUT/DELETE verlangen den Header `x-nodar-ui: 1`
/// (Middleware — der Handler wird nie erreicht); GET ist befreit; ohne
/// Session gilt Auth VOR CSRF (401).
#[tokio::test]
async fn ui_header_fuer_upload_delete() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let token = test_token(0x78);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "csrf").await;

    // PUT ohne UI-Header -> 400 csrf_guard; das Objekt existiert nicht.
    let res = client
        .put(ui(node, "/v1/ui/buckets/csrf/objects/ohne-header.txt"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .body(b"x".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    let res = client
        .delete(ui(node, "/v1/ui/buckets/csrf/objects/ohne-header.txt"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    // GET ohne UI-Header ist befreit (nach einem echten Upload: 200).
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/csrf/objects/da.txt",
        b"y".to_vec(),
    )
    .await;
    let res = client
        .get(ui(node, "/v1/ui/buckets/csrf/objects/da.txt"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    // Ohne Session: Auth VOR CSRF -> 401 (auch mit Header).
    let res = client
        .put(ui(node, "/v1/ui/buckets/csrf/objects/keine-session.txt"))
        .header("x-nodar-ui", "1")
        .body(b"x".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    // Mit Header + Session wirkt der Upload.
    let res = put_resp(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/csrf/objects/mit-header.txt",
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

/// Handoff-Vertrag (Task 3/4): ein UI-Write auf einem FOLLOWER funktioniert
/// ueber den einmaligen Forward an den Leader (Register-Zeile); Reads
/// forwarden similarly. Danach das Leader-Wechsel-Fenster: Leader + ein
/// weiterer Follower tot -> der uebrige Knoten repliziert die Fragmente nicht
/// all-r-ACK-faehig -> wiederholbarer 503 `replica_unavailable`.
#[tokio::test]
async fn ui_write_auf_follower_forwards() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let follower_idx = (l + 1) % 3;
    let other_idx = (l + 2) % 3;
    let token = test_token(0x9a);
    let id = create_token(&handles[l], &token).await;
    wait_leader_token(&handles[l], &id).await;
    let client = reqwest::Client::new();
    // Login auf dem FOLLOWER (eigener Session-Store; Token-Propagierung abwarten).
    let cookie = login_on(&handles[follower_idx], &token).await;
    create_bucket(&client, &handles[follower_idx], &cookie, "via-follower").await;
    wait_bucket_visible(&handles[follower_idx], "via-follower", true).await;

    // Upload ueber den Follower -> 200 (Register-Commit forwardet einmal).
    let inhalt = b"Auf dem Follower hochgeladen.".to_vec();
    let body = upload(
        &client,
        &handles[follower_idx],
        &cookie,
        "/v1/ui/buckets/via-follower/objects/follower.txt",
        inhalt.clone(),
    )
    .await;
    assert_eq!(body["etag"], json!(md5_hex(&inhalt)));

    // Download ueber den Follower identisch (Read-Forwarding).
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
    assert_eq!(res.bytes().await.unwrap(), inhalt);

    // Loeschen ueber den Follower -> 204; danach 404.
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

    // Leader-Wechsel-Fenster: Leader + anderer Follower stoppen — der
    // uebrige Knoten (1/3) hat keine Majority und die Fragment-Owner sind
    // zum Teil tot: der Put kann nicht all-r-ACK werden -> 503
    // `replica_unavailable` (wiederholbar, nichts committet).
    let mut slots: Vec<Option<NodeHandle>> = handles.into_iter().map(Some).collect();
    let survivor = slots[follower_idx].take().expect("ueberlebender Knoten");
    let dead_leader = slots[l].take().expect("Leader zum Stoppen");
    let dead_other = slots[other_idx].take().expect("zweiter Knoten zum Stoppen");
    dead_leader.shutdown().await;
    dead_other.shutdown().await;

    let res = ui_req(
        &client,
        &survivor,
        reqwest::Method::PUT,
        "/v1/ui/buckets/via-follower/objects/nach-tod.bin",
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

/// List-Antwort abwarten (Apply-Lag der Merge-Engine: der Scan liest die
/// Shard-Leader — nach einem 200-PUT muss die Zeile dort sein; die
/// Poll-Schleife faengt den Lag-Fenster-Fall). Manueller Loop (nicht
/// `wait_until`): das Ergebnis muss aus der Schleife herauslesbar sein.
async fn wait_listingergebnis(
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
            panic!("Listing {path} nicht erfolgreich innerhalb 20 s");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
