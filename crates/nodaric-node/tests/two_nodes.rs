//! In-process E2E: two nodes see each other over gossip.

mod support;

use std::time::Duration;

use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_node::runtime::start;
use support::{base_config, member_count, valid_token, wait_until};

#[tokio::test]
async fn two_nodes_exchange_views() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();

    let cfg_a = base_config("a", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_a.node.data_dir).unwrap();
    NodeIdentity::load_or_create(&cfg_a.node.identity_path).unwrap();
    let a = start(cfg_a).await.unwrap();

    let mut cfg_b = base_config("b", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_b.node.data_dir).unwrap();
    let identity_b = NodeIdentity::load_or_create(&cfg_b.node.identity_path).unwrap();
    cfg_b.cluster.seed = vec![a.rpc_addr];
    cfg_b.cluster.join_token = Some(valid_token(&cluster, &identity_b));
    let b = start(cfg_b).await.unwrap();

    wait_until(Duration::from_secs(15), || async {
        member_count(&b).await == 2
    })
    .await;
    wait_until(Duration::from_secs(15), || async {
        member_count(&a).await == 2
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
}
