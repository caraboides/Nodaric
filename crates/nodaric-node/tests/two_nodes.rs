//! In-Process-E2E: zwei Nodes sehen sich über Gossip.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodaric_core::config::{ClusterSection, NodeConfig, NodeSection, Weights};
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_core::join::{JoinClaims, JoinToken};
use nodaric_node::runtime::{start, NodeHandle};

pub fn base_config(name: &str, dir: &std::path::Path, cluster: &ClusterKey) -> NodeConfig {
    use base64::Engine;
    NodeConfig {
        node: NodeSection {
            name: name.into(),
            listen: "127.0.0.1:0".parse().unwrap(),
            ui_listen: "127.0.0.1:0".parse().unwrap(),
            advertise_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.join(name),
            ui_dir: "ui/dist".into(),
            identity_path: dir.join(name).join("identity.key"),
        },
        cluster: ClusterSection {
            id: "test".into(),
            public_key: base64::engine::general_purpose::STANDARD
                .encode(cluster.verifying_key().as_bytes()),
            seed: vec![],
            join_token: None,
        },
        weights: Weights { metadata: 5000, data: 5000 },
    }
}

pub fn valid_token(cluster: &ClusterKey, identity: &NodeIdentity) -> String {
    use base64::Engine;
    let claims = JoinClaims {
        cluster_id: "test".into(),
        node_id: identity.node_id(),
        public_key: base64::engine::general_purpose::STANDARD
            .encode(identity.public_key().as_bytes()),
        weights: Weights { metadata: 5000, data: 5000 },
        exp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 3600,
    };
    JoinToken::issue(cluster, &claims).unwrap()
}

pub async fn member_count(handle: &NodeHandle) -> usize {
    let url = format!("http://{}/v1/status", handle.rpc_addr);
    reqwest::get(&url)
        .await
        .expect("status erreichbar")
        .json::<serde_json::Value>()
        .await
        .expect("status json")["members"]
        .as_array()
        .map(|a| a.len())
        .unwrap_or(0)
}

pub async fn wait_until(max: Duration, f: impl AsyncFn() -> bool) {
    let deadline = std::time::Instant::now() + max;
    while std::time::Instant::now() < deadline {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("Bedingung nicht erfüllt innerhalb {max:?}");
}

#[tokio::test]
async fn two_nodes_exchange_views() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();

    let mut cfg_a = base_config("a", dir.path(), &cluster);
    std::fs::create_dir_all(cfg_a.node.data_dir.clone()).unwrap();
    NodeIdentity::load_or_create(&cfg_a.node.identity_path).unwrap();
    let a = start(cfg_a).await.unwrap();

    let mut cfg_b = base_config("b", dir.path(), &cluster);
    std::fs::create_dir_all(cfg_b.node.data_dir.clone()).unwrap();
    let identity_b = NodeIdentity::load_or_create(&cfg_b.node.identity_path).unwrap();
    cfg_b.cluster.seed = vec![a.rpc_addr];
    cfg_b.cluster.join_token = Some(valid_token(&cluster, &identity_b));
    let b = start(cfg_b).await.unwrap();

    wait_until(Duration::from_secs(15), || async { member_count(&b).await == 2 }).await;
    wait_until(Duration::from_secs(15), || async { member_count(&a).await == 2 }).await;

    a.shutdown();
    b.shutdown();
}
