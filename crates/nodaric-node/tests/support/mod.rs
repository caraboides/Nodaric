//! Geteilte Helfer für In-Process-E2E-Tests.

#![allow(dead_code)]

pub mod process_cluster;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodaric_core::config::{ClusterSection, NodeConfig, NodeSection, Weights};
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_core::join::{JoinClaims, JoinToken};
use nodaric_node::runtime::NodeHandle;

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
        weights: Weights {
            metadata: 5000,
            data: 5000,
        },
        // Plan-1-Knoten: ohne [raft] laeuft der Node mitgliedschaftlich-only.
        raft: None,
    }
}

pub fn valid_token(cluster: &ClusterKey, identity: &NodeIdentity) -> String {
    use base64::Engine;
    let claims = JoinClaims {
        cluster_id: "test".into(),
        node_id: identity.node_id(),
        public_key: base64::engine::general_purpose::STANDARD
            .encode(identity.public_key().as_bytes()),
        weights: Weights {
            metadata: 5000,
            data: 5000,
        },
        exp: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600,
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
