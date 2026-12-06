//! Plan 4, Task 2: die Admin-Token-Flaeche am ECHTEN Node-Router (`rpc_app`),
//! Muster wie bucket_e2e. Abgedeckt: G1 am Mount (401 vor dem Handler,
//! Follower -> 503), der Create/List/Revoke-Zyklus mit den stabilen Codes
//! (200, 204, 404 `not_found`) und die Anti-Ziel-Regel (Liste zeigt nur
//! Fingerprints — nie Klartext, nie den vollen Hash). Ausserdem der
//! Login-Vertrag fuer Task 3: der committete Hash ist exakt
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

/// Drei [raft]-Nodes mit committeten Config-Mitgliedern (Muster bucket_e2e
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
    panic!("kein config-leader bekannt");
}

fn url(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

/// 64-Zeichen-Klein-Hex wie die CLI-Erzeugung (Body-Vertrag der Route).
fn test_token(fill: u8) -> String {
    format!("{fill:02x}").repeat(32)
}

#[tokio::test]
async fn admin_token_routes_require_secret() {
    let (dir, handles) = boot_3().await;
    let l = config_leader_idx(&handles).await;
    let leader = &handles[l];
    let client = reqwest::Client::new();

    // G1 am Mount: ohne/falsches Secret 401 — vor dem Handler, alle drei
    // Routen (Muster bucket_e2e).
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
            "create ohne/falsches Secret: 401"
        );
        assert_eq!(
            list.send().await.unwrap().status(),
            401,
            "list ohne/falsches Secret: 401"
        );
        assert_eq!(
            revoke.send().await.unwrap().status(),
            401,
            "revoke ohne/falsches Secret: 401"
        );
    }

    // Leaderschaft: ein Follower kennt die Route, ist aber kein Leader -> 503.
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

    // Create -> 200 mit id + token (EINMALIG); die id ist 16 Klein-Hex.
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
    assert_eq!(id.len(), 16, "id = 8 Zufalls-Bytes als Hex");
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "id ist Klein-Hex"
    );

    // Token-Form an der Kante: leer / zu kurz / Grossbuchstaben -> 400.
    for bad in ["", "zu-kurz", &"AB".repeat(32)] {
        let res = client
            .post(url(leader, "/v1/config/admin-tokens"))
            .header("x-nodar-raft", SECRET)
            .json(&json!({"token": bad}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 400, "Token {bad:?} muss ablehnen");
    }

    // Liste -> Fingerprint (erste 8 Hex des Hashes), NIE Klartext/voller Hash.
    let res = client
        .get(url(leader, "/v1/config/admin-tokens"))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let text = res.text().await.unwrap();
    assert!(!text.contains(&token), "Liste leakt den Klartext");
    let full_hash = admin_token_hash(&id, &token);
    assert!(!text.contains(&full_hash), "Liste leakt den vollen Hash");
    let body: Value = serde_json::from_str(&text).unwrap();
    let tokens = body["tokens"].as_array().unwrap();
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0]["id"], json!(id));
    let fingerprint = tokens[0]["fingerprint"].as_str().unwrap();
    assert_eq!(fingerprint.len(), 8);
    assert_eq!(fingerprint, &full_hash[..8]);
    assert_eq!(tokens[0]["created_at_ms"].as_u64().unwrap() > 0, true);
    assert_eq!(tokens[0]["revoked"], json!(false));

    // Zweites Create -> neue id (kein Ueberschreiben des Registers).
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

    // Revoke -> 204; die Liste zeigt revoked=true (Record bleibt stehen).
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
    assert_eq!(tokens.len(), 2, "Revoke loescht nichts");
    let revoked = tokens
        .iter()
        .find(|t| t["id"] == json!(id))
        .expect("Record bleibt fuer die Liste stehen");
    assert_eq!(revoked["revoked"], json!(true));
    assert_eq!(revoked["fingerprint"].as_str(), Some(fingerprint));

    // Zweiter Revoke derselben id -> 404 not_found (die Apply lehnt ab —
    // die Route committet blind, Task-1-Vertrag).
    let res = client
        .post(url(leader, &format!("/v1/config/admin-tokens/{id}/revoke")))
        .header("x-nodar-raft", SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["code"], json!("not_found"));

    // Revoke einer unbekannten id -> ebenfalls 404 not_found.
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

    // Login-Vertrag (Task 3): der committete Hash ist exakt die
    // `admin_token_hash(id, token)`-Ableitung — die UI-Middleware vergleicht
    // beim Login gegen dieselbe Funktion.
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
    let record = records.get(&id).expect("Token committet");
    assert_eq!(record.token_hash, admin_token_hash(&id, &token));
    assert!(!record.revoked);
    assert!(record.created_at_ms > 0);

    for h in handles {
        h.shutdown().await;
    }
    drop(dir);
}
