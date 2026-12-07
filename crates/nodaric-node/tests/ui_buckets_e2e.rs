//! Plan 4, Task 4: UI-Bucket-Routen e2e am ECHTEN [raft]-Knoten (Muster
//! ui_auth_e2e `boot_3` + s3_bucket_e2e `seed_init_shard`/`put_register`).
//! Abgedeckt: Lifecycle (create -> list -> patch factor/owner -> delete leer,
//! inkl. 409 `already_exists` und 404 `not_found`), die Leere-Regel (409
//! `bucket_not_empty`), die dry_run-Zaehlung (3 Keys -> 3, aendert NICHTS,
//! striktes `?dry_run=true`), das Forward-once-Muster (Follower -> Leader;
//! Leader-Wechsel-Fenster -> 503 `forward_failed`) und den CSRF-Header fuer
//! alle Schreib-Routen.
//!
//! Der Lifecycle-Test bootet VIER Knoten (boot_4): die Faktor-Validierung
//! pinnt `factor <= Anzahl Daten-Mitglieder` (Spec) — in einem 3er-Cluster
//! waere der Faktor fest bei 3 und ein echter Faktor-Wechsel (3 -> 4) nicht
//! testbar. `invalid_factor` (5 > 4) ist dort ebenfalls gepinnt.

mod support;

use std::time::Duration;

use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

// ---------------------------------------------------------------------------
// Cluster-Helfer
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

/// Vier [raft]-Nodes (boot_3 + ein weiterer): der Faktor-Wechsel 3 -> 4 im
/// Lifecycle braucht mindestens 4 Daten-Mitglieder (Spec: factor <= Anzahl).
async fn boot_4() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "u1"),
        plan_node(dir.path(), "u2"),
        plan_node(dir.path(), "u3"),
        plan_node(dir.path(), "u4"),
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
    let d = start(raft_node_config(
        &nodes[3],
        dir.path(),
        &cluster,
        &members,
        vec![a.rpc_addr],
    ))
    .await
    .unwrap();
    let handles = vec![a, b, c, d];
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if config_version(h).await < 4 {
                return false;
            }
        }
        true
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

/// Objekt-Register-Zeile ueber die oeffentliche Meta-API schreiben
/// (Muster s3_bucket_e2e `put_register`).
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

/// Wartet, bis der Init-Shard auf dem lokalen Blick von `h` fuer das Bucket
/// genau `erwartet` Register-Zeilen hat (Apply-Lag der replizierten Meta-SM —
/// der Leere-Check liest lokal, wie beim S3-DeleteBucket-Pfad).
async fn wait_register_count(h: &NodeHandle, bucket: &str, erwartet: usize) {
    wait_until(Duration::from_secs(20), || async {
        let Some(meta) = h.meta_arc() else {
            return false;
        };
        let prefix = nodaric_meta::object_key(bucket, "");
        let Some(handle) = meta.pinned_handle(group_id_for_range(b"")).await else {
            return false;
        };
        match handle.sm.list(&prefix, None, 100) {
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Brief Step 1: create -> list -> patch factor -> patch owner -> delete leer.
/// Auf einem 4er-Cluster, damit der Faktor 3 -> 4 WECHSELN kann (Spec:
/// factor <= Anzahl Daten-Mitglieder). Alle UI-Aktionen laufen auf
/// handles[0] (Init-Shard-Replikat) — ob direkt oder per Forward, bleibt dem
/// Leader-Wurf ueberlassen.
#[tokio::test]
async fn bucket_leben_zyklus() {
    let (dir, handles) = boot_4().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let node = &handles[0];
    let client = reqwest::Client::new();
    let cookie = login_on(node, &token).await;

    // Create -> 201 {name, factor, owner:"admin"} (UI-Admin-Kontext).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "leben", "factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["name"], json!("leben"));
    assert_eq!(body["factor"], json!(3));
    assert_eq!(body["owner"], json!("admin"));

    // Duplikat -> 409 already_exists.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "leben"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("already_exists"));

    // List -> 200 Array mit name/factor/owner/created_at_ms.
    wait_bucket_visible(node, "leben", true).await;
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
    assert_eq!(res.status(), 200);
    let list: Value = res.json().await.unwrap();
    let arr = list.as_array().expect("Liste ist ein Array");
    let entry = arr
        .iter()
        .find(|b| b["name"] == json!("leben"))
        .expect("Bucket in der Liste");
    assert_eq!(entry["factor"], json!(3));
    assert_eq!(entry["owner"], json!("admin"));
    assert!(
        entry["created_at_ms"].as_u64().unwrap() > 0,
        "created_at_ms muss gesetzt sein"
    );

    // Patch factor 3 -> 4 -> 204, List liest den neuen Faktor.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/leben",
        &cookie,
    )
    .json(&json!({"factor": 4}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_shard_map()
            .await
            .buckets
            .get("leben")
            .is_some_and(|b| b.factor == 4)
    })
    .await;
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
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == json!("leben"))
        .unwrap();
    assert_eq!(entry["factor"], json!(4));

    // Patch factor 5 -> 400 invalid_factor (5 > 4 Daten-Mitglieder).
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/leben",
        &cookie,
    )
    .json(&json!({"factor": 5}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid_factor"));

    // Patch owner -> 204, List liest den neuen Owner.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/leben",
        &cookie,
    )
    .json(&json!({"owner": "pfad"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_shard_map()
            .await
            .buckets
            .get("leben")
            .is_some_and(|b| b.owner == "pfad")
    })
    .await;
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
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == json!("leben"))
        .unwrap();
    assert_eq!(entry["owner"], json!("pfad"));

    // Patch unbekanntes Bucket -> 404 not_found; leerer Body -> 400 invalid.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/ghost",
        &cookie,
    )
    .json(&json!({"factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    let res = ui_req(
        &client,
        node,
        reqwest::Method::PATCH,
        "/v1/ui/buckets/leben",
        &cookie,
    )
    .json(&json!({}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("invalid"));

    // Delete (leer) -> 204; danach in der Liste nicht mehr; unbekannt -> 404.
    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/leben",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_bucket_visible(node, "leben", false).await;

    let res = ui_req(
        &client,
        node,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ghost",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: eine Register-Zeile -> DELETE -> 409 `bucket_not_empty`,
/// Bucket bleibt; Zeile weg -> DELETE -> 204 (Leere-Regel, Ledger H-a —
/// dieselbe Mechanik wie der S3-DeleteBucket-Pfad).
#[tokio::test]
async fn delete_nicht_leeres_bucket_409() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(leader, &token).await;

    // Bucket anlegen + eine Register-Zeile direkt ueber die Meta-API.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "volllast"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    put_register(&handles[0], "volllast", "datei.txt").await;
    wait_register_count(leader, "volllast", 1).await;

    // DELETE -> 409 bucket_not_empty; Bucket ist noch da.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/volllast",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("bucket_not_empty"));

    let res = ui_req(
        &client,
        leader,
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
            .any(|b| b["name"] == json!("volllast")),
        "Bucket muss nach 409 noch existieren"
    );

    // Zeile loeschen -> DELETE -> 204.
    delete_register(&handles[0], "volllast", "datei.txt").await;
    wait_register_count(leader, "volllast", 0).await;
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/volllast",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_bucket_visible(leader, "volllast", false).await;

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: 3 Keys -> dry_run count 3; dry_run aendert NICHTS (Bucket
/// bleibt, Zaehlung reproduzierbar, echtes DELETE bleibt 409); `?dry_run=`
/// ist strikt ("false" und ohne Parameter = echter Delete-Pfad); dry_run auf
/// unbekanntes Bucket -> 404.
#[tokio::test]
async fn dry_run_count_stimmt() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(leader, &token).await;

    let res = ui_req(
        &client,
        leader,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "zaehlung"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    for key in ["a.txt", "b.txt", "c.txt"] {
        put_register(&handles[0], "zaehlung", key).await;
    }
    wait_register_count(leader, "zaehlung", 3).await;

    // dry_run -> 200 {count: 3}.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/zaehlung?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["count"], json!(3));

    // dry_run hat NICHTS geaendert: Bucket bleibt + Zaehlung kommt wieder.
    let res = ui_req(
        &client,
        leader,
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
            .any(|b| b["name"] == json!("zaehlung")),
        "dry_run darf das Bucket nicht entfernen"
    );
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/zaehlung?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["count"], json!(3));

    // Echtes DELETE (dry_run=false ist KEIN dry_run) -> 409 bucket_not_empty.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/zaehlung?dry_run=false",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 409);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("bucket_not_empty"));

    // dry_run auf unbekanntes Bucket -> 404 not_found.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::DELETE,
        "/v1/ui/buckets/ghost?dry_run=true",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

/// Brief Step 1: Aktion an einem Follower-Knoten -> funktioniert ueber den
/// einmaligen Forward an die G1-Admin-Route des Leaders ("UI-Gateway auf
/// jedem Node"). Danach das Leader-Wechsel-Fenster: Leader + ein weiterer
/// Follower sind tot, der uebrige Knoten hat keine Majority — sein Forward
/// ins Leere ist ein wiederholbarer 503 `forward_failed`.
#[tokio::test]
async fn follower_forwardet_bucket_write() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let follower_idx = (l + 1) % 3;
    let other_idx = (l + 2) % 3;
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    // Login auf dem FOLLOWER (eigener Session-Store; Token-Propagierung abwarten).
    let cookie = login_on(&handles[follower_idx], &token).await;

    // Create ueber den Follower -> 201 (geforwardet); Owner = "admin".
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "via-follower", "factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["owner"], json!("admin"));
    wait_bucket_visible(leader, "via-follower", true).await;

    // Patch owner ueber den Follower -> 204 (geforwardet).
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::PATCH,
        "/v1/ui/buckets/via-follower",
        &cookie,
    )
    .json(&json!({"owner": "pfad-follower"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_shard_map()
            .await
            .buckets
            .get("via-follower")
            .is_some_and(|b| b.owner == "pfad-follower")
    })
    .await;

    // Delete ueber den Follower -> 204 (Leer-Check lokal, Forward).
    let res = ui_req(
        &client,
        &handles[follower_idx],
        reqwest::Method::DELETE,
        "/v1/ui/buckets/via-follower",
        &cookie,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 204);
    wait_bucket_visible(leader, "via-follower", false).await;

    // Leader-Wechsel-Fenster: Leader + anderer Follower stoppen — der
    // uebrige Knoten (1/3) kann keinen neuen Leader waehlen; sein
    // role.execute redirectet auf den toten/unbekannten Leader -> Forward
    // ins Leere -> 503 forward_failed (wiederholbar).
    let mut slots: Vec<Option<NodeHandle>> = handles.into_iter().map(Some).collect();
    let survivor = slots[follower_idx].take().expect("ueberlebender Knoten");
    let dead_leader = slots[l].take().expect("Leader zum Stoppen");
    let dead_other = slots[other_idx].take().expect("zweiter Knoten zum Stoppen");
    dead_leader.shutdown().await;
    dead_other.shutdown().await;

    let res = ui_req(
        &client,
        &survivor,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "nach-tod", "factor": 3}))
    .send()
    .await
    .unwrap();
    assert_eq!(
        res.status(),
        503,
        "Leader-Wechsel-Fenster: 503 forward_failed"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("forward_failed"));
    // Nichts committet (keine Majority) — der Bucket taucht nicht auf.
    wait_bucket_visible(&survivor, "nach-tod", false).await;

    survivor.shutdown().await;
    drop(dir);
}

/// Brief Step 1: alle UI-Schreib-Routen verlangen den Header
/// `x-nodar-ui: 1` (Middleware — der Handler wird nie erreicht); GET ist
/// befreit; ohne Session gilt Auth VOR CSRF (401).
#[tokio::test]
async fn ui_header_fuer_alle_schreibrouten() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id).await;
    let client = reqwest::Client::new();
    let cookie = login_on(leader, &token).await;

    // POST ohne UI-Header -> 400 csrf_guard; das Bucket existiert nicht
    // (Handler nie erreicht).
    let res = client
        .post(ui(leader, "/v1/ui/buckets"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .json(&json!({"name": "csrf"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    let res = client
        .patch(ui(leader, "/v1/ui/buckets/csrf"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .json(&json!({"owner": "x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    let res = client
        .delete(ui(leader, "/v1/ui/buckets/csrf"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    // GET ohne UI-Header -> 200 (von der CSRF-Regel befreit).
    let res = client
        .get(ui(leader, "/v1/ui/buckets"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);

    // Ohne Session: Auth VOR CSRF -> 401 (auch mit Header).
    let res = client
        .post(ui(leader, "/v1/ui/buckets"))
        .header("x-nodar-ui", "1")
        .json(&json!({"name": "csrf"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    // Mit Header + Session wirkt der Schreib-Pfad.
    let res = ui_req(
        &client,
        leader,
        reqwest::Method::POST,
        "/v1/ui/buckets",
        &cookie,
    )
    .json(&json!({"name": "csrf"}))
    .send()
    .await
    .unwrap();
    assert_eq!(res.status(), 201);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
