//! In-Process-E2E: Node-Ausfall, Schreibsperre bei zwei Knoten, Rejoin.

mod support;

use std::time::Duration;

use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_node::runtime::{start, NodeHandle};
use support::{base_config, member_count, valid_token, wait_until};

async fn status(handle: &NodeHandle) -> serde_json::Value {
    reqwest::get(format!("http://{}/v1/status", handle.rpc_addr))
        .await
        .expect("lesen geht auch bei zwei Knoten")
        .json()
        .await
        .unwrap()
}

#[tokio::test]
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

    wait_until(Duration::from_secs(20), || async {
        member_count(&a).await == 3 && member_count(&c).await == 3
    })
    .await;
    assert_eq!(status(&a).await["writable"], true);

    // c hart beenden: Tasks abbrechen, Ports schliessen.
    let c_addr = c.rpc_addr;
    c.shutdown().await;

    wait_until(Duration::from_secs(25), || async {
        member_count(&a).await == 2
    })
    .await;
    let body = status(&a).await;
    assert_eq!(
        body["writable"], false,
        "zwei Mitglieder sperren Schreibpfade"
    );
    wait_until(Duration::from_secs(25), || async {
        status(&b).await["writable"] == false && status(&a).await["writable"] == false
    })
    .await;
    // c ist nicht mehr erreichbar, a und b schon (Lesezugriff bleibt)
    assert!(reqwest::get(format!("http://{c_addr}/v1/status"))
        .await
        .is_err());

    // Rejoin: gleicher Datenordner => gleiche Identität, frisches Token.
    let mut cfg_c2 = base_config("c", dir.path(), &cluster);
    cfg_c2.cluster.seed = vec![a.rpc_addr];
    cfg_c2.cluster.join_token = Some(valid_token(&cluster, &id_c));
    let c2 = start(cfg_c2).await.unwrap();

    wait_until(Duration::from_secs(30), || async {
        status(&a).await["writable"] == true && member_count(&c2).await == 3
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
    c2.shutdown().await;
}
