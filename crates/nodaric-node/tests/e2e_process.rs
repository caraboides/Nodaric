//! E2E with real node processes: form cluster, kill node, rejoin.
//! No Docker — `std::process::Command` against the built binary.

mod support;

use std::time::Duration;

use support::process_cluster::ProcessCluster;
use support::wait_until;

#[tokio::test]
async fn three_processes_form_cluster_and_survive_restart() {
    let mut cluster = ProcessCluster::start(3).await.unwrap();
    wait_until(Duration::from_secs(45), || async {
        cluster.count(0).await == 3
    })
    .await;
    assert_eq!(cluster.status(0).await["writable"], true);

    cluster.stop_node(2);
    wait_until(Duration::from_secs(45), || async {
        cluster.count(0).await == 2 && cluster.status(1).await["writable"] == false
    })
    .await;
    // Reads continue, writes are locked
    assert_eq!(
        cluster.status(0).await["members"].as_array().unwrap().len(),
        2
    );

    cluster.restart_node(2).await.unwrap();
    wait_until(Duration::from_secs(60), || async {
        cluster.status(0).await["writable"] == true
    })
    .await;

    cluster.shutdown();
}
