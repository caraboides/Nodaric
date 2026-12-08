//! Plan 4, Task 2: the admin token surface on the REAL node router (`rpc_app`),
//! pattern like bucket_e2e. Covered: G1 at mount (401 before the handler,
//! follower -> 503), the create/list/revoke cycle with the stable codes
//! (200, 204, 404 `not_found`) and the anti-target rule (list shows only
//! fingerprints — never plaintext, never the full hash). Also the
//! login contract for Task 3: the committed hash is exactly
//! `admin_token_hash(id, token)`.

mod support;

use std::time::Duration;

use nodaric_config::admin_token_hash;
use nodaric_core::identity::ClusterKey;
use nodaric_node::runtime::{start, NodeHandle};
use serde_json::{json, Value};
use support::{
    config_version, members_of, plan_node, raft_node_config, status, wait_until, SECRET,
};

/// Three [raft] nodes with committed config members (pattern bucket_e2e
/// `boot_3`).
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

fn url(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

/// 64-character lowercase hex like the CLI creation (body contract of the route).
fn test_token(fill: u8) -> String {
    format!("{fill:02x}").repeat(32)
}

#[tokio::test]
async fn admin_token_routes_require_secret() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();

    // G1 at mount: without/wrong secret 401 — before the handler, all three
    // Routes (pattern bucket_e2e).
    for secret in [
        None,
        Some("0808080808080808080808080808080808080808080808080808080808080808"),
    ] {
        let mut create = client.post(url(leader, "/v1/config/admin-tokens"));
        let mut list = client.get(url(leader, "/v1/config/admin-tokens"));
        let mut revoke = client.post(url(
            leader,
            "/v1/config/admin-tokens/abcd1234abcd1234/revoke",
        ));
        if let Some(s) = secret {
            create = create.header("x-nodar-raft", s);
            list = list.header("x-nodar-raft", s);
            revoke = revoke.header("x-nodar-raft", s);
        }
        assert_eq!(
            create
                .json(&json!({"token": test_token(0xab)}))
                .send()
                .await
                .unwrap()
                .status(),
            401,
            "create without/wrong secret: 401"
        );
        assert_eq!(
            list.send().await.unwrap().status(),
            401,
            "list without/wrong secret: 401"
        );
        assert_eq!(
            revoke.send().await.unwrap().status(),
            401,
            "revoke without/wrong secret: 401"
        );
    }

    // Leadership: a follower knows the route, but is not the leader -> 503.
    let follower = &handles[(l + 1) % 3];
    let follower_reqs = [
        client
            .post(url(follower, "/v1/config/admin-tokens"))
            .header("x-nodar-raft", SECRET)
            .json(&json!({"token": test_token(0xab)})),
        client
            .get(url(follower, "/v1/config/admin-tokens"))
            .header("x-nodar-raft", SECRET),
        client
            .post(url(
                follower,
                "/v1/config/admin-tokens/abcd1234abcd1234/revoke",
            ))
            .header("x-nodar-raft", SECRET),
    ];
    for req in follower_reqs {
        assert_eq!(req.send().await.unwrap().status(), 503, "Follower -> 503");
    }

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}

#[tokio::test]
async fn create_list_revoke_cycle() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();
    let token = test_token(0xab);

    // Create -> 200 with id + token (ONCE); the id is 16 lowercase hex.
    let res = client
        .post(url(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    let id = body["id"].as_str().unwrap().to_string();
    assert_eq!(body["token"].as_str(), Some(token.as_str()));
    assert_eq!(id.len(), 16, "id = 8 random bytes as hex");
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "id is lowercase hex"
    );

    // Token form at the edge: empty / too short / uppercase -> 400.
    for bad in ["", "too-short", &"AB".repeat(32)] {
        let res = client
            .post(url(leader, "/v1/config/admin-tokens"))
            .header("x-nodar-raft", SECRET)
            .json(&json!({"token": bad}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400, "token {bad:?} must reject");
    }

    // List -> fingerprint (first 8 hex of the hash), NEVER plaintext/full hash.
    let res = client
        .get(url(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let text = res.text().await.unwrap();
    assert!(!text.contains(&token), "list leaks the plaintext");
    let full_hash = admin_token_hash(&id, &token);
    assert!(!text.contains(&full_hash), "list leaks the full hash");
    let body: Value = serde_json::from_str(&text).unwrap();
    let tokens = body["tokens"].as_array().unwrap();
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0]["id"], json!(id));
    let fingerprint = tokens[0]["fingerprint"].as_str().unwrap();
    assert_eq!(fingerprint.len(), 8);
    assert_eq!(fingerprint, &full_hash[..8]);
    assert!(tokens[0]["created_at_ms"].as_u64().unwrap() > 0);
    assert_eq!(tokens[0]["revoked"], json!(false));

    // Second create -> new id (no overwrite of the register).
    let res = client
        .post(url(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"token": test_token(0xcd)}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let second = res.json::<Value>().await.unwrap();
    assert_ne!(second["id"].as_str(), Some(id.as_str()));

    // Revoke -> 204; the list shows revoked=true (record stays).
    let res = client
        .post(url(leader, &format!("/v1/config/admin-tokens/{id}/revoke")))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);
    let res = client
        .get(url(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    let tokens = body["tokens"].as_array().unwrap();
    assert_eq!(tokens.len(), 2, "revoke deletes nothing");
    let revoked = tokens
        .iter()
        .find(|t| t["id"] == json!(id))
        .expect("record stays for the list");
    assert_eq!(revoked["revoked"], json!(true));
    assert_eq!(revoked["fingerprint"].as_str(), Some(fingerprint));

    // Second revoke of the same id -> 404 not_found (the apply rejects —
    // the route commits blindly, Task-1 contract).
    let res = client
        .post(url(leader, &format!("/v1/config/admin-tokens/{id}/revoke")))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // Revoke of an unknown id -> also 404 not_found.
    let res = client
        .post(url(
            leader,
            "/v1/config/admin-tokens/0000000000000000/revoke",
        ))
        .header("x-nodar-raft", SECRET)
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

#[tokio::test]
async fn login_hash_verifies() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let token = test_token(0xcd);
    let res = reqwest::Client::new()
        .post(url(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .json(&json!({"token": token}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let id = res.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Login contract (Task 3): the committed hash is exactly the
    // `admin_token_hash(id, token)` derivation — the UI middleware compares
    // at login against the same function.
    wait_until(Duration::from_secs(10), || async {
        let Some(role) = handles[l].config_role() else {
            return false;
        };
        role.local_admin_tokens()
            .await
            .get(&id)
            .is_some_and(|r| r.token_hash == admin_token_hash(&id, &token))
    })
    .await;
    let role = handles[l].config_role().expect("config-Rolle");
    let records = role.local_admin_tokens().await;
    let record = records.get(&id).expect("token committed");
    assert_eq!(record.token_hash, admin_token_hash(&id, &token));
    assert!(!record.revoked);
    assert!(record.created_at_ms > 0);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
