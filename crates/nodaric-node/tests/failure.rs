//! In-process E2E: node failure, write lock with two nodes, rejoin.

mod support;

use std::time::Duration;

use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_node::runtime::{start, NodeHandle};
use support::{base_config, member_count, valid_token, wait_until};

async fn status(handle: &NodeHandle) -> serde_json::Value {
    reqwest::get(format!("http://{}/v1/status", handle.rpc_addr))
        .await
        .expect("reads work with two nodes too")
        .json()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_nodes_are_read_only_and_rejoin_restores_writes() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();

    let cfg_a = base_config("a", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_a.node.data_dir).unwrap();
    NodeIdentity::load_or_create(&cfg_a.node.identity_path).unwrap();
    let a = start(cfg_a).await.unwrap();

    let mut cfg_b = base_config("b", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_b.node.data_dir).unwrap();
    let id_b = NodeIdentity::load_or_create(&cfg_b.node.identity_path).unwrap();
    cfg_b.cluster.seed = vec![a.rpc_addr];
    cfg_b.cluster.join_token = Some(valid_token(&cluster, &id_b));
    let b = start(cfg_b).await.unwrap();

    let mut cfg_c = base_config("c", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_c.node.data_dir).unwrap();
    let id_c = NodeIdentity::load_or_create(&cfg_c.node.identity_path).unwrap();
    cfg_c.cluster.seed = vec![a.rpc_addr];
    cfg_c.cluster.join_token = Some(valid_token(&cluster, &id_c));
    let c = start(cfg_c).await.unwrap();

    // Convergence wait includes writable: the member count can reach 3
    // while a member is briefly Suspect (a ping missed under load) —
    // writable needs all members Alive, so counting alone is not enough.
    // Bounds are generous for a loaded machine (the bound is the wait
    // budget, not the property under test).
    wait_until(Duration::from_secs(60), || async {
        member_count(&a).await == 3
            && member_count(&c).await == 3
            && status(&a).await["writable"] == true
    })
    .await;
    assert_eq!(status(&a).await["writable"], true);

    // stop c hard: cancel tasks, close ports.
    let c_addr = c.rpc_addr;
    c.shutdown().await;

    wait_until(Duration::from_secs(60), || async {
        member_count(&a).await == 2
    })
    .await;
    let body = status(&a).await;
    assert_eq!(body["writable"], false, "two members lock write paths");
    wait_until(Duration::from_secs(60), || async {
        status(&b).await["writable"] == false && status(&a).await["writable"] == false
    })
    .await;
    // c is no longer reachable, a and b are (read access stays)
    assert!(reqwest::get(format!("http://{c_addr}/v1/status"))
        .await
        .is_err());

    // Rejoin: same data folder => same identity, fresh token.
    let mut cfg_c2 = base_config("c", dir.path(), &cluster);
    cfg_c2.cluster.seed = vec![a.rpc_addr];
    cfg_c2.cluster.join_token = Some(valid_token(&cluster, &id_c));
    let c2 = start(cfg_c2).await.unwrap();

    // Rejoin convergence: the rejoining node carries the SAME identity —
    // its old Dead track on a/b must lift (ping success clears it) and
    // the view must reach 3 Alive members on both sides. Generous bound
    // for a loaded machine.
    wait_until(Duration::from_secs(60), || async {
        status(&a).await["writable"] == true && member_count(&c2).await == 3
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
    c2.shutdown().await;
}
