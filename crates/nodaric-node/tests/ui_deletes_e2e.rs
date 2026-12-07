//! Plan 4, Task 6: UI-Loesch-Jobs e2e am ECHTEN [raft]-Knoten (Muster
//! ui_buckets_e2e/ui_objects_e2e `boot_3`). Abgedeckt: die Vollkette
//! (login -> create -> upload klein + 20 MiB -> browse -> download md5 ->
//! Datei löschen -> Ordner anlegen -> Ordner rekursiv löschen mit
//! dry_run-Count == delete-Count -> Job-Polling bis done -> Bucket rekursiv
//! löschen -> Bucket weg), cancel zwischen den Batches (grosser Prefix:
//! ehrliche Counts, Rest bleibt), dry_run aendert nichts und die
//! RAM-Fluechtigkeit der Registry (Node-Neustart -> GET 404).
//!
//! Der cancel-Test pflanzt 2100 Register-Zeilen: die Auto-Split-Schwellen
//! werden im boot ueberschrieben (Support-Kommentar: Tests ueberschreiben
//! die Felder bei Bedarf direkt am Config-Struct), damit die Schreibrate
//! des Pflanzens keinen Auto-Split ausloest.

mod support;

use std::time::Duration;

use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, Planned, SECRET,
};

// ---------------------------------------------------------------------------
// Cluster-Helfer
// ---------------------------------------------------------------------------

/// Cluster-Harness: boot_3 wie ui_buckets_e2e, haelt aber zusaetzlich die
/// Plant-Infos (Identitaeten + statische Member-Liste) fest — der
/// Node-Neustart-Test braucht sie, um denselben Knoten wiederzubooten.
struct Boot {
    dir: tempfile::TempDir,
    handles: Vec<NodeHandle>,
    nodes: Vec<Planned>,
    members: Vec<String>,
    cluster: ClusterKey,
}

/// Drei [raft]-Nodes mit committeten Config-Mitgliedern + Init-Shard.
/// Auto-Split-Schwellen hochgesetzt (siehe Modul-Doku).
async fn boot_3() -> Boot {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = vec![
        plan_node(dir.path(), "d1"),
        plan_node(dir.path(), "d2"),
        plan_node(dir.path(), "d3"),
    ];
    let members = members_of(&nodes);
    let cfg = |p: &Planned, seed: Vec<std::net::SocketAddr>| {
        let mut cfg = raft_node_config(p, dir.path(), &cluster, &members, seed);
        cfg.raft
            .as_mut()
            .expect("[raft] ist gesetzt")
            .meta_split_writes_per_s = Some(1_000_000);
        cfg
    };
    let a = start(cfg(&nodes[0], vec![])).await.unwrap();
    let b = start(cfg(&nodes[1], vec![a.rpc_addr])).await.unwrap();
    let c = start(cfg(&nodes[2], vec![a.rpc_addr])).await.unwrap();
    let handles = vec![a, b, c];
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;
    seed_init_shard(&handles).await;
    Boot {
        dir,
        handles,
        nodes,
        members,
        cluster,
    }
}

/// Knoten-Neustart: Handle stoppen (Store-Datei freigeben), mit derselben
/// Identitaet + demselben statischen Member-Set wiederbooten. Der Raft-Store
/// liegt im data_dir (meta.redb) und ueberlebt den Neustart; die UI-Registry
/// (RAM) ist danach leer.
async fn restart_node(b: &mut Boot, idx: usize) {
    let old = b.handles.remove(idx);
    old.shutdown().await;
    let mut cfg = raft_node_config(&b.nodes[idx], b.dir.path(), &b.cluster, &b.members, vec![]);
    cfg.raft
        .as_mut()
        .expect("[raft] ist gesetzt")
        .meta_split_writes_per_s = Some(1_000_000);
    let h = start(cfg).await.unwrap();
    b.handles.insert(idx, h);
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
/// Apply-Lag; nach einem Neustart wird der Token aus dem persistierten Store
/// erneut angewandt — die Schleife faengt das Fenster). Liefert die
/// Session-ID.
async fn login_on(h: &NodeHandle, token: &str) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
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
            panic!("Login auf {} nicht erfolgreich innerhalb 30 s", h.ui_addr);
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

/// Objekt-Register-Zeile ueber die oeffentliche Meta-API schreiben (Muster
/// s3_bucket_e2e `put_register`).
async fn put_register(h: &NodeHandle, bucket: &str, path: &str) {
    let res = put_register_resp(&reqwest::Client::new(), h.rpc_addr, bucket, path).await;
    assert_eq!(res.status(), 200, "meta/put {bucket}/{path} fehlgeschlagen");
}

/// POST /v1/meta/put mit begrenztem 503-Retry (Task-5-Muster: NUR der
/// wiederholbare 503, max 3 Versuche, die letzte Antwort geht durch).
async fn put_register_resp(
    client: &reqwest::Client,
    addr: std::net::SocketAddr,
    bucket: &str,
    path: &str,
) -> reqwest::Response {
    for attempt in 0..3 {
        let res = client
            .post(format!("http://{addr}/v1/meta/put"))
            .json(&json!({"bucket": bucket, "path": path}))
            .send()
            .await
            .unwrap();
        if res.status() != reqwest::StatusCode::SERVICE_UNAVAILABLE || attempt == 2 {
            return res;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    unreachable!("put_register_resp: 3 Versuche ausgeschöpft")
}

/// `count` Register-Zeilen unter `prefix` pflanzen — parallel in Wellen von
/// 150 (jeder PUT ist ein Einzel-Commit der Meta-API; der cancel-Test
/// braucht > 1000 Keys fuer einen ersten vollen Batch).
async fn plant_lines(h: &NodeHandle, bucket: &str, prefix: &str, count: usize) {
    let addr = h.rpc_addr;
    let client = reqwest::Client::new();
    for wave in 0..count.div_ceil(150) {
        let mut tasks = Vec::new();
        for i in wave * 150..((wave + 1) * 150).min(count) {
            let client = client.clone();
            let bucket = bucket.to_string();
            let path = format!("{prefix}{i:04}.txt");
            tasks.push(tokio::spawn(async move {
                let res = put_register_resp(&client, addr, &bucket, &path).await;
                assert_eq!(res.status(), 200, "meta/put {bucket}/{path} fehlgeschlagen");
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
    }
}

/// Wartet, bis der Init-Shard auf dem lokalen Blick von `h` fuer das Bucket
/// genau `erwartet` Register-Zeilen hat (Muster ui_buckets_e2e; Limit 4000
/// fuer den grossen cancel-Test).
async fn wait_register_count(h: &NodeHandle, bucket: &str, erwartet: usize) {
    wait_until(Duration::from_secs(30), || async {
        let Some(meta) = h.meta_arc() else {
            return false;
        };
        let prefix = nodaric_meta::object_key(bucket, "");
        let Some(handle) = meta.pinned_handle(group_id_for_range(b"")).await else {
            return false;
        };
        match handle.sm.list(&prefix, None, 4000) {
            Ok(rows) => rows.len() == erwartet,
            Err(_) => false,
        }
    })
    .await;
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

/// PUT mit begrenztem Retry auf 503 (Task-5-Muster: nur der wiederholbare
/// 503, max 3 Versuche, letzte Antwort geht durch — Asserts bleiben scharf).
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

/// DELETE ueber die UI-Route mit begrenztem 503-Retry (Task-5-Muster: nur
/// der wiederholbare 503, max 3 Versuche, letzte Antwort geht durch — die
/// Asserts bleiben scharf; ein Einzelversuch unter Parallellast kann
/// zeitweise scheitern, Repo-Praezedenz task-2/3/4/5).
async fn delete_resp(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    path: &str,
) -> reqwest::Response {
    for attempt in 0..3 {
        let res = ui_req(client, h, reqwest::Method::DELETE, path, cookie)
            .send()
            .await
            .expect("DELETE-Request");
        if res.status() != reqwest::StatusCode::SERVICE_UNAVAILABLE || attempt == 2 {
            return res;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    unreachable!("delete_resp: 3 Versuche ausgeschöpft")
}

/// List-Antwort abwarten (Apply-Lag der Merge-Engine; Muster Task 5).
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

/// Pollt eine dry_run-Zaehlung bis `erwartet` (Apply-Lag-Fenster wie das
/// Listing-Polling von Task 5); liefert den Count.
async fn wait_dry_run_count(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    method: reqwest::Method,
    path: &str,
    erwartet: u64,
) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let res = ui_req(client, h, method.clone(), path, cookie).send().await;
        if let Ok(res) = res {
            if res.status() == 200 {
                if let Ok(v) = res.json::<Value>().await {
                    if v["count"].as_u64() == Some(erwartet) {
                        return erwartet;
                    }
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("dry_run {path}: Count {erwartet} nicht innerhalb 30 s erreicht");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Pollt den Job-Status (GET /v1/ui/deletes/{job_id}) bis `stop` true wird;
/// liefert den letzten Koerper. Frist 240 s: ein Batch sind <= 1000 Keys,
/// und jeder Key ist ein linearisierbarer Register-Commit (ReadIndex +
/// Commit + all-applied-Ack) — im Test-Harness rund 76 ms je Key, ein
/// voller Batch also gut eine Minute. Manueller Loop (Muster
/// wait_listingergebnis): das Ergebnis muss aus der Schleife herauslesbar
/// sein.
async fn wait_job(
    client: &reqwest::Client,
    h: &NodeHandle,
    cookie: &str,
    job_id: &str,
    stop: impl Fn(&Value) -> bool,
    label: &str,
) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(240);
    loop {
        let res = ui_req(
            client,
            h,
            reqwest::Method::GET,
            &format!("/v1/ui/deletes/{job_id}"),
            cookie,
        )
        .send()
        .await;
        if let Ok(res) = res {
            if res.status() == 200 {
                if let Ok(v) = res.json::<Value>().await {
                    if stop(&v) {
                        return v;
                    }
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("Job {job_id}: {label} nicht innerhalb 240 s erreicht");
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

/// Endzustand-Pradikat fuer wait_job.
fn terminal(v: &Value) -> bool {
    matches!(
        v["state"].as_str(),
        Some("done") | Some("failed") | Some("cancelled")
    )
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1 (Vollkette): login -> create -> upload klein + 20 MiB ->
/// browse -> download md5 -> Datei löschen -> Ordner anlegen -> Ordner
/// rekursiv löschen (dry_run-Count == delete-Count) -> Job-Polling bis done
/// -> Bucket rekursiv löschen -> Bucket weg.
#[tokio::test]
async fn vollkette_login_bis_bucket_weg() {
    let b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x21);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node = &b.handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;

    // 1. Bucket anlegen.
    create_bucket(&client, node, &cookie, "vollkette").await;

    // 2. Upload klein + 20 MiB.
    let klein = b"Der kleine Testinhalt.".to_vec();
    let klein_body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects/klein.txt",
        klein.clone(),
    )
    .await;
    assert_eq!(klein_body["etag"], json!(md5_hex(&klein)));
    let groesse = 20 * 1024 * 1024;
    let gross: Vec<u8> = (0..groesse as u64).map(|i| (i % 251) as u8).collect();
    let gross_body = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects/gross.bin",
        gross.clone(),
    )
    .await;
    assert_eq!(gross_body["size"], json!(groesse));
    assert_eq!(gross_body["etag"], json!(md5_hex(&gross)));

    // 3. Browse: beide Keys im Listing.
    let listing: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects?delimiter=/",
    )
    .await;
    let keys: Vec<String> = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap().to_string())
        .collect();
    assert!(
        keys.contains(&"klein.txt".to_string()),
        "klein.txt im Listing"
    );
    assert!(
        keys.contains(&"gross.bin".to_string()),
        "gross.bin im Listing"
    );

    // 4. Download md5-identisch (klein + 20 MiB).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/vollkette/objects/klein.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(md5_hex(&res.bytes().await.unwrap()), md5_hex(&klein));
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/vollkette/objects/gross.bin",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        md5_hex(&res.bytes().await.unwrap()),
        md5_hex(&gross),
        "20-MiB-Download md5-identisch"
    );

    // 5. Datei löschen.
    let res = delete_resp(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects/klein.txt",
    )
    .await;
    assert_eq!(res.status(), 204);
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets/vollkette/objects/klein.txt",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);

    // 6. Ordner anlegen (Marker + ein Kind).
    let marker = upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects/backup?folder=1",
        b"ignoriert".to_vec(),
    )
    .await;
    assert_eq!(marker["size"], json!(0));
    upload(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects/backup/intern.txt",
        b"i".to_vec(),
    )
    .await;

    // 7. Ordner rekursiv löschen: dry_run-Count zuerst (Marker + Kind = 2).
    wait_dry_run_count(
        &client,
        node,
        &cookie,
        reqwest::Method::POST,
        "/v1/ui/buckets/vollkette/folders/backup/delete?dry_run=true",
        2,
    )
    .await;

    // Job starten -> 202 {job_id, total_keys}.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/vollkette/folders/backup/delete",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let job_start: Value = res.json().await.unwrap();
    let job_id = job_start["job_id"].as_str().unwrap().to_string();
    assert_eq!(job_start["total_keys"], json!(2));
    assert_eq!(job_id.len(), 16, "job_id ist 16 Klein-Hex");
    assert!(job_id
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));

    // Status-JSON: Feldvertrag (kind/bucket/prefix/started_ms/error).
    let status_v: Value = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        &format!("/v1/ui/deletes/{job_id}"),
        &cookie,
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(status_v["id"], json!(job_id));
    assert_eq!(status_v["kind"], json!("folder"));
    assert_eq!(status_v["bucket"], json!("vollkette"));
    assert_eq!(
        status_v["prefix"],
        json!("backup/"),
        "Prefix schliesst den Marker selbst ein"
    );
    assert!(status_v["started_ms"].as_u64().unwrap() > 0);
    assert!(status_v["error"].is_null());

    // 8. Job-Polling bis done; dry_run-Count == delete-Count.
    let done = wait_job(&client, node, &cookie, &job_id, terminal, "folder-Job done").await;
    assert_eq!(done["state"], json!("done"));
    assert_eq!(done["deleted_keys"], json!(2));
    assert_eq!(done["total_keys"], json!(2));
    assert!(done["error"].is_null());

    // Ordner ist weg (Marker + Kind).
    let listing: Value = wait_listingergebnis(
        &client,
        node,
        &cookie,
        "/v1/ui/buckets/vollkette/objects?prefix=backup",
    )
    .await;
    assert_eq!(
        listing["entries"].as_array().unwrap().len(),
        0,
        "Ordner-Inhalt ist weg"
    );

    // 9. Bucket rekursiv löschen -> Job -> done -> Bucket weg.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/vollkette?recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let job_start: Value = res.json().await.unwrap();
    let bucket_job = job_start["job_id"].as_str().unwrap().to_string();
    assert_eq!(job_start["total_keys"], json!(1), "nur gross.bin uebrig");
    let done = wait_job(
        &client,
        node,
        &cookie,
        &bucket_job,
        terminal,
        "bucket-Job done",
    )
    .await;
    assert_eq!(done["state"], json!("done"));
    assert_eq!(done["kind"], json!("bucket_recursive"));
    assert_eq!(done["prefix"], json!(""));
    assert_eq!(done["deleted_keys"], json!(1));
    assert!(done["error"].is_null());
    wait_bucket_visible(node, "vollkette", false).await;
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .all(|x| x["name"] != json!("vollkette")),
        "Bucket ist weg"
    );

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}

/// Brief Step 1 (cancel): grosser Prefix (2100 Keys = 3 List-Seiten
/// 1000/1000/100). Cancel, sobald der erste Batch (1000 Keys) gemeldet ist
/// -> das Flag wird zwischen den Batches geprueft: der zweite Batch laeuft
/// noch (der ist gross genug, damit der Cancel sicher in ihm landet), endet
/// dann aber NICHT mehr mit einem weiteren Batch: state cancelled,
/// deleted_keys ehrlich (2000), der Rest (100) bleibt im Register.
#[tokio::test]
async fn cancel_zwischen_batches() {
    let b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x43);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node = &b.handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "gross").await;

    // Grosser Prefix: 2100 Register-Zeilen unter `massen/`.
    plant_lines(node, "gross", "massen/", 2100).await;
    wait_register_count(node, "gross", 2100).await;

    // Job ueber den ganzen Ordner.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/gross/folders/massen/delete",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let body: Value = res.json().await.unwrap();
    let job_id = body["job_id"].as_str().unwrap().to_string();
    assert_eq!(body["total_keys"], json!(2100));

    // Cancel, sobald der erste Batch (1000 Keys) gemeldet ist.
    let after_batch1 = wait_job(
        &client,
        node,
        &cookie,
        &job_id,
        |v| v["deleted_keys"].as_u64().unwrap_or(0) >= 1000 || terminal(v),
        "erster Batch",
    )
    .await;
    assert_eq!(
        after_batch1["state"],
        json!("running"),
        "Job muss noch laufen, wenn der erste Batch gemeldet ist"
    );
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        &format!("/v1/ui/deletes/{job_id}/cancel"),
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);

    // Zwischen den Batches geprueft: cancelled mit ehrlichem Ist-Stand.
    let fin = wait_job(&client, node, &cookie, &job_id, terminal, "Endzustand").await;
    assert_eq!(
        fin["state"],
        json!("cancelled"),
        "Flag wirkt zwischen den Batches"
    );
    let deleted = fin["deleted_keys"].as_u64().unwrap();
    assert!(
        deleted >= 1000,
        "Ist-Stand ehrlich (mind. der erste Batch): {deleted}"
    );
    assert!(deleted < 2100, "Rest bleibt: {deleted} von 2100");
    assert!(fin["error"].is_null());

    // Der Rest bleibt wirklich im Register; das Bucket existiert weiter.
    wait_register_count(node, "gross", (2100 - deleted) as usize).await;
    wait_bucket_visible(node, "gross", true).await;

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}

/// Brief Step 1: dry_run aendert nichts — die Zaehlung ist reproduzierbar,
/// Zeilen + Bucket bleiben; `?dry_run=false` ist KEIN dry_run (echter Job);
/// unbekanntes Bucket -> 404; muellriger Ordner -> 400 `invalid`;
/// unbekannter Job -> 404 (GET + cancel).
#[tokio::test]
async fn dry_run_aendert_nichts() {
    let b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x65);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node = &b.handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;
    create_bucket(&client, node, &cookie, "trocken").await;

    // 3 Zeilen unter `backup/` (Marker + 2 Kinder) pflanzen.
    for path in ["backup/", "backup/a.txt", "backup/b.txt"] {
        put_register(node, "trocken", path).await;
    }
    wait_register_count(node, "trocken", 3).await;

    // dry_run (strikt) zaehlt Marker + Kinder — zweimal, reproduzierbar.
    let c1 = wait_dry_run_count(
        &client,
        node,
        &cookie,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/backup/delete?dry_run=true",
        3,
    )
    .await;
    let c2 = wait_dry_run_count(
        &client,
        node,
        &cookie,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/backup/delete?dry_run=true",
        3,
    )
    .await;
    assert_eq!(c1, 3);
    assert_eq!(c2, 3);

    // Review-Focus-2 (Final-Review C1): dry_run geht vor recursive — beide
    // Parameter zusammen: 200 {count}, KEIN Job (kein 202).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/trocken?dry_run=true&recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["count"], json!(3), "dry_run zaehlt, kein Job-Start");

    // Final-Review C1: rekursiver DELETE auf unbekanntes Bucket -> 404
    // (start_job prueft die Existenz, bevor ein Job entsteht).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ghost?recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // Aendert NICHTS: Zeilen + Bucket bleiben.
    wait_register_count(node, "trocken", 3).await;
    wait_bucket_visible(node, "trocken", true).await;

    // Strikte Parsung: ?dry_run=false ist KEIN dry_run -> echter Job (202).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/backup/delete?dry_run=false",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let body: Value = res.json().await.unwrap();
    assert!(body["job_id"].as_str().is_some());
    assert_eq!(body["total_keys"], json!(3));

    // Unbekanntes Bucket -> 404 not_found.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/ghost/folders/x/delete?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // NUL im Ordner -> 400 invalid (Kanten-Validierung wie Task 5).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets/trocken/folders/schlecht%00ordner/delete?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid"));

    // Unbekannter Job -> 404 (GET + cancel).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::GET,
        "/v1/ui/deletes/ffffffffffffffff",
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
        reqwest::Method::POST,
        "/v1/ui/deletes/ffffffffffffffff/cancel",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}

/// Brief Step 1: die Registry ist RAM-fluechtig — nach einem Node-Neustart
/// ist der Job weg (GET 404, ehrlich); die DATEN ueberleben (das Bucket ist
/// wirklich weg — der Job hatte es committet).
#[tokio::test]
async fn job_neu_nach_node_restart_404() {
    let mut b = boot_3().await;
    let l = config_leader_idx(&b.handles).await;
    let token = test_token(0x87);
    let id = create_token(&b.handles[l], &token).await;
    wait_leader_token(&b.handles[l], &id).await;
    let node_idx = 0;
    let client = reqwest::Client::new();
    let cookie = login_on(&b.handles[node_idx], &token).await;
    create_bucket(&client, &b.handles[node_idx], &cookie, "fluechtig").await;
    put_register(&b.handles[0], "fluechtig", "datei.txt").await;
    wait_register_count(&b.handles[0], "fluechtig", 1).await;

    // Bucket-rekursiv-Job auf handles[0] — die Registry LEBT auf dem
    // bedienenden Knoten.
    let res = ui_req(
        &client,
        &b.handles[node_idx],
        reqwest::Method::DELETE,
        "/v1/ui/buckets/fluechtig?recursive=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 202);
    let job_id: Value = res.json().await.unwrap();
    let job_id = job_id["job_id"].as_str().unwrap().to_string();

    // Job durchlaufen lassen (done) — danach ist er in der Registry.
    let done = wait_job(
        &client,
        &b.handles[node_idx],
        &cookie,
        &job_id,
        terminal,
        "Job done",
    )
    .await;
    assert_eq!(done["deleted_keys"], json!(1));

    // Vor dem Neustart: Status liefert den Job (200).
    let res = ui_req(
        &client,
        &b.handles[node_idx],
        reqwest::Method::GET,
        &format!("/v1/ui/deletes/{job_id}"),
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // NODE-NEUSTART: Registry ist RAM — der Job ist weg (404, ehrlich).
    restart_node(&mut b, node_idx).await;
    let restarted = &b.handles[node_idx];
    let cookie2 = login_on(restarted, &token).await;
    let res = ui_req(
        &client,
        restarted,
        reqwest::Method::GET,
        &format!("/v1/ui/deletes/{job_id}"),
        &cookie2,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        res.status(),
        404,
        "Registry ist RAM-fluechtig — nach Neustart 404"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // Die Loesung ueberlebt den Neustart: das Bucket ist weg (der Job hatte
    // den RemoveBucket-Commit); nur die Registry hat den Job vergessen.
    let res = ui_req(
        &client,
        restarted,
        reqwest::Method::GET,
        "/v1/ui/buckets",
        &cookie2,
    )
    .send()
    .await
    .unwrap();
    let list: Value = res.json().await.unwrap();
    assert!(
        list.as_array()
            .unwrap()
            .iter()
            .all(|x| x["name"] != json!("fluechtig")),
        "Die Loeschung ueberlebt den Neustart"
    );

    for h in b.handles {
        h.shutdown().await;
    }
    drop(b.dir);
}
