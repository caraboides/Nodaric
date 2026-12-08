//! Plan 4, Task 3: UI auth on the REAL node — `ui_app` on `ui_addr`, pattern
//! like admin_token_e2e (boot_3). Covered: login against the G1 register
//! (valid/invalid/revoked, uppercase normalization per controller-
//! ruling), the IMMEDIATE death of existing sessions on revocation
//! (operator decision), the CSRF header for write routes, the cookie
//! flags, the per-IP rate limit and the 503 without `[raft]`.
//!
//! The TTL seam test (`session_ttl_seam_expires`) lives as a unit in
//! `src/ui/auth.rs`: the seam is deliberately NOT injectable over HTTP
//! (no prod config surface) — Plan-3 pattern (tests fill the value
//! directly).

mod support;

use std::time::Duration;

use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use serde_json::{json, Value};
use support::{
    base_config, config_version, members_of, plan_node, raft_node_config, status, wait_until,
    SECRET,
};

/// Three [raft] nodes with committed config members (pattern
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
    panic!("no config leader known");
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

/// Force a login and return the session cookie values.
async fn login_cookie(client: &reqwest::Client, leader: &NodeHandle, token: &str) -> String {
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "login must succeed");
    session_cookie_of(&res)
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

#[tokio::test]
async fn login_valid_invalid_revoked() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;

    // Gueltiger Token -> 200 + Session-Cookie. Uppercase funktioniert
    // likewise: the route normalizes BEFORE hashing (controller ruling —
    // one canonical form; the CLI always creates lowercase hex).
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": token.to_uppercase()}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert!(!session_cookie_of(&res).is_empty());

    // wrong token -> generic 401 (no user enumeration).
    let res = client
        .post(ui(leader, "/v1/ui/login"))
        .json(&json!({"token": test_token(0xcd)}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("unauthorized"));

    // Revoked -> login immediately 401 (revoke via the G1 route).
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
async fn revoke_kills_existing_session_at_once() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;

    // Two sessions of the same token (logout of A kills only A).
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

    // Revoke via the G1 route.
    let res = client
        .post(rpc(leader, &format!("/v1/config/admin-tokens/{id}/revoke")))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    wait_leader_token(leader, &id, true).await;

    // session B dies AT ONCE (operator decision): request -> 401, not
    // only after TTL.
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
async fn write_routes_require_ui_header() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);
    let id = create_token(leader, &token).await;
    wait_leader_token(leader, &id, false).await;
    let cookie = login_cookie(&client, leader, &token).await;

    // Write route without UI header -> 400 csrf_guard (handler never reached).
    let res = client
        .post(ui(leader, "/v1/ui/logout"))
        .header("cookie", format!("nodaric_ui_session={cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("csrf_guard"));

    // With header -> 204 + cookie deletion (Max-Age=0).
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
    assert!(cleared, "logout must cut the cookie");

    // Without session -> 401 (auth before the CSRF check).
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
async fn cookie_flags_set() {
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
    // Session id = 32 random bytes as lowercase hex.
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
async fn rate_limit_after_ten_failures() {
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
    // Eleventh request -> 429 (also with a valid token during the lockout).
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
    assert_eq!(res.status(), 429, "lockout applies to valid tokens too");

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn without_raft_no_ui_write() {
    // A node without [raft] layer: no token register — every /v1/ui/*-
    // route (including login) answers 503.
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let handle = start(base_config("ui-only", dir.path(), &cluster))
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
