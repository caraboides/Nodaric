//! Plan 4, Task 3: UI-Auth am ECHTEN Node — `ui_app` auf `ui_addr`, Muster
//! wie admin_token_e2e (boot_3). Abgedeckt: Login gegen das G1-Register
//! (gueltig/ungueltig/revoked, Uppercase-Normalisierung laut Controller-
//! Ruling), der SOFORTIGE Tod bestehender Sessions bei Revocation
//! (Betreiber-Entscheid), der CSRF-Header fuer Schreib-Routen, die Cookie-
//! Flags, das Pro-IP-Rate-Limit und das 503 ohne `[raft]`.
//!
//! Der TTL-Seam-Test (`session_ttl_seam_laesst_ablaufen`) lebt als Unit in
//! `src/ui/auth.rs`: der Seam ist bewusst NICHT ueber HTTP injizierbar
//! (keine Prod-Config-Flaeche) — Plan-3-Muster (Tests fuellen den Wert
//! direkt).

mod support;

use std::time::Duration;

use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use serde_json::{json, Value};
use support::{
    base_config, config_version, members_of, plan_node, raft_node_config, status, wait_until,
    SECRET,
};

/// Drei [raft]-Nodes mit committeten Config-Mitgliedern (Muster
/// admin_token_e2e `boot_3`).
async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "t1"),
        plan_node(dir.path(), "t2"),
        plan_node(dir.path(), "t3"),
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
async fn wait_leader_token(h: &NodeHandle, id: &str, revoked: bool) {
    wait_until(Duration::from_secs(20), || async {
        let Some(role) = h.config_role() else {
            return false;
        };
        role.local_admin_tokens()
            .await
            .get(id)
            .is_some_and(|r| r.revoked == revoked)
    })
    .await;
}

/// Login erzwingen und die Session-Cookie-Werte zurueckgeben.
async fn login_cookie(client: &reqwest::Client, leader: &NodeHandle, token: &str) -> String {
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "login muss gelingen");
    session_cookie_of(&res)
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

#[tokio::test]
async fn login_gueltig_ungueltig_revoked() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;

    // Gueltiger Token -> 200 + Session-Cookie. Uppercase funktioniert
    // ebenfalls: die Route normalisiert VOR dem Hash (Controller-Ruling —
    // eine kanonische Form; die CLI erzeugt immer Klein-Hex).
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token.to_uppercase()}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert!(!session_cookie_of(&res).is_empty());

    // Falscher Token -> generisches 401 (keine Benutzer-Enumeration).
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": test_token(0xcd)}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    // Revoked -> Login sofort 401 (Revoke ueber die G1-Route).
    let res = client
        .post(rpc(leader, &format!("/v1/config/admin-tokens/{id}/revoke")))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    wait_leader_token(leader, &id, true).await;
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn revoke_tuetet_bestehende_session_sofort() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;

    // Zwei Sessions desselben Tokens (Logout von A tötet nur A).
    let a = login_cookie(&client, leader, &token).await;
    let b = login_cookie(&client, leader, &token).await;

    // Session A lebt: Logout -> 204.
    let res = client
        .post(ui(leader, "/v1/ui/logout"))
        .header("cookie", format!("nodaric_ui_session={a}"))
        .header("x-nodar-ui", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);

    // Revoke ueber die G1-Route.
    let res = client
        .post(rpc(leader, &format!("/v1/config/admin-tokens/{id}/revoke")))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    wait_leader_token(leader, &id, true).await;

    // Session B stirbt SOFORT (Betreiber-Entscheid): Request -> 401, nicht
    // erst nach TTL.
    let res = client
        .post(ui(leader, "/v1/ui/logout"))
        .header("cookie", format!("nodaric_ui_session={b}"))
        .header("x-nodar-ui", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn schreib_routen_verlangen_ui_header() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;
    let cookie = login_cookie(&client, leader, &token).await;

    // Schreib-Route ohne UI-Header -> 400 csrf_guard (Handler nie erreicht).
    let res = client
        .post(ui(leader, "/v1/ui/logout"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    // Mit Header -> 204 + Cookie Loeschung (Max-Age=0).
    let res = client
        .post(ui(leader, "/v1/ui/logout"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .header("x-nodar-ui", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    let cleared = res
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|c| c.contains("nodaric_ui_session=") && c.contains("Max-Age=0"));
    assert!(cleared, "logout muss das Cookie kappen");

    // Ohne Session -> 401 (Auth vor dem CSRF-Check).
    let res = client
        .post(ui(leader, "/v1/ui/logout"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn cookie_flags_setzt() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;

    let res = reqwest::Client::new()
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let set_cookie = res
        .headers()
        .get_all(reqwest::header::SET_COOKIE)
        .iter()
        .next()
        .and_then(|v| v.to_str().ok())
        .expect("Set-Cookie")
        .to_string();
    assert!(set_cookie.starts_with("nodaric_ui_session="));
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    assert!(set_cookie.contains("Path=/"));
    // Session-ID = 32 Zufalls-Bytes als Klein-Hex.
    let value = session_cookie_of(&res);
    assert_eq!(value.len(), 64);
    assert!(value
        .bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn rate_limit_nach_zehn_fehlschlaegen() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;

    // Zehn Fehlschlaege derselben IP -> je 401.
    for i in 1..=10u8 {
        let res = client
            .post(ui(leader, "/v1/ui/login"))
            .json(&json!({"token": test_token(i)}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 401, "Fehlschlag {i} -> 401");
    }
    // Elfter Request -> 429 (auch mit gueltigem Token waehrend der Sperre).
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": test_token(0x11)}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429, "11. Request -> 429");
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("rate_limited"));
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429, "Sperre gilt auch fuer gueltige Tokens");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn ohne_raft_kein_ui_write() {
    // Ein Knoten ohne [raft]-Ebene: kein Token-Register — jede /v1/ui/*-
    // Route (einschliesslich Login) antwortet 503.
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let handle = start(base_config("nur-ui", dir.path(), &cluster))
        .await
        .unwrap();
    let client = reqwest::Client::new();

    let res = client
        .post(ui(&handle, "/v1/ui/login"))
        .json(&json!({"token": test_token(0xab)}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 503);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unavailable"));

    let res = client
        .post(ui(&handle, "/v1/ui/logout"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 503);
    let res = client
        .get(ui(&handle, "/v1/ui/login"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 503);

    handle.shutdown().await;
    drop(dir);
}
