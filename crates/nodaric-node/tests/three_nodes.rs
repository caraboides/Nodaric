//! In-process E2E: three nodes form a cluster; join only with a valid token.

mod support;

use std::time::Duration;

use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_node::runtime::{start, NodeError, NodeHandle};
use support::{base_config, member_count, valid_token, wait_until};

#[tokio::test]
async fn three_nodes_form_one_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();

    let cfg_a = base_config("a", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_a.node.data_dir).unwrap();
    NodeIdentity::load_or_create(&cfg_a.node.identity_path).unwrap();
    let a = start(cfg_a).await.unwrap();

    let mut joiners = vec![a.rpc_addr];
    let mut handles: Vec<NodeHandle> = vec![];
    for name in ["b", "c"] {
        let mut cfg = base_config(name, dir.path(), &cluster);
        std::fs::create_dir_all(&cfg.node.data_dir).unwrap();
        let identity = NodeIdentity::load_or_create(&cfg.node.identity_path).unwrap();
        cfg.cluster.seed = joiners.clone();
        cfg.cluster.join_token = Some(valid_token(&cluster, &identity));
        let h = start(cfg).await.unwrap();
        joiners.push(h.rpc_addr);
        handles.push(h);
    }

    // Everyone sees everyone: own join effect immediately, rest via shuffle.
    wait_until(Duration::from_secs(20), || async {
        member_count(&a).await == 3
    })
    .await;
    for h in &handles {
        wait_until(Duration::from_secs(20), || async {
            member_count(h).await == 3
        })
        .await;
    }

    let res = reqwest::get(format!("http://{}/v1/status", a.rpc_addr))
        .await
        .unwrap();
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["writable"], true);

    a.shutdown().await;
    for h in handles {
        h.shutdown().await;
    }
}

#[tokio::test]
async fn join_without_token_fails() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let cfg_a = base_config("a", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_a.node.data_dir).unwrap();
    NodeIdentity::load_or_create(&cfg_a.node.identity_path).unwrap();
    let a = start(cfg_a).await.unwrap();

    let mut cfg_b = base_config("b", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_b.node.data_dir).unwrap();
    NodeIdentity::load_or_create(&cfg_b.node.identity_path).unwrap();
    cfg_b.cluster.seed = vec![a.rpc_addr];
    // join_token: None
    let err = start(cfg_b).await.err();
    assert!(matches!(err, Some(NodeError::MissingJoinToken)));
    a.shutdown().await;
}

#[tokio::test]
async fn join_with_foreign_cluster_token_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let foreign = ClusterKey::generate();

    let cfg_a = base_config("a", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_a.node.data_dir).unwrap();
    NodeIdentity::load_or_create(&cfg_a.node.identity_path).unwrap();
    let a = start(cfg_a).await.unwrap();

    let mut cfg_b = base_config("b", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_b.node.data_dir).unwrap();
    let identity_b = NodeIdentity::load_or_create(&cfg_b.node.identity_path).unwrap();
    cfg_b.cluster.seed = vec![a.rpc_addr];
    cfg_b.cluster.join_token = Some(valid_token(&foreign, &identity_b));
    let err = start(cfg_b).await.err();
    // 403 instead of connection: join breaks with a join error.
    assert!(matches!(err, Some(NodeError::Join(_))));
    assert_eq!(member_count(&a).await, 1);
    a.shutdown().await;
}
