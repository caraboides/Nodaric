//! Task 8 e2e: the `[raft]` section in the node runtime.
//!
//! Covered: Plan-1 behavior without configuration (routes not even
//! mounted), bring-up of the config group with three in-process nodes (leader,
//! join commits visible, quorum on failure, rejoin after restart on
//! the same files) and G1 on the real node router (raft routes only behind
//! the secret).

mod support;

use std::time::Duration;

use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_node::runtime::{start, NodeError, NodeHandle};
use support::{
    base_config, config_version, member_count, members_of, plan_node, raft_node_config, status,
    valid_token, wait_until, SECRET,
};

/// A deliberately wrong secret ( same shape, different value ).
const WRONG_SECRET: &str = "0808080808080808080808080808080808080808080808080808080808080808";

/// Without `[raft]` everything stays at the Plan-1 state: gossip cluster forms,
/// status reports shards null, and the raft routes are NOT mounted at all
/// (G1 at mount — without secret there is no route, not even a 401 route).
#[tokio::test]
async fn config_absent_keeps_plan1_behavior() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();

    let mut joiners = Vec::new();
    let mut handles: Vec<NodeHandle> = Vec::new();
    for name in ["a", "b", "c"] {
        let mut cfg = base_config(name, dir.path(), &cluster);
        std::fs::create_dir_all(&cfg.node.data_dir).unwrap();
        let identity = NodeIdentity::load_or_create(&cfg.node.identity_path).unwrap();
        if !joiners.is_empty() {
            cfg.cluster.seed = joiners.clone();
            cfg.cluster.join_token = Some(valid_token(&cluster, &identity));
        }
        let h = start(cfg).await.unwrap();
        joiners.push(h.rpc_addr);
        handles.push(h);
    }
    wait_until(Duration::from_secs(20), || async {
        let mut ok = true;
        for h in handles.iter() {
            if member_count(h).await != 3 {
                ok = false;
            }
        }
        ok
    })
    .await;

    let st = status(&handles[0]).await;
    assert_eq!(st["writable"], true);
    assert_eq!(st["shards"], 0);
    assert_eq!(st["shard_map_version"], 0);
    assert!(st["config_leader"].is_null());

    let res = reqwest::Client::new()
        .post(format!("http://{}/raft/config/vote", handles[0].rpc_addr))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 404, "without [raft] no raft route");
    for h in handles {
        h.shutdown().await;
    }
}

/// Three in-process nodes with `[raft]` form the config group: leader election,
/// join via node HTTP with visible config commit, quorum service after failure
/// of node 3, and rejoin of node 3 on the same files without data loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_boots_raft_role_and_config_group() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "a"),
        plan_node(dir.path(), "b"),
        plan_node(dir.path(), "c"),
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

    // Every status shows the shards field; the three self-commits (join via
    // node HTTP, then config-role commit) are visible on all three — that
    // proves elected leader AND replicated commit. Version >= 3: from the
    // first planner tick (T11, 10 s) the committed init shard can raise the number
    // to 4 — the member commits are the proof target, not the exact sum.
    wait_until(Duration::from_secs(30), || async {
        config_version(&a).await >= 3
            && config_version(&b).await >= 3
            && config_version(&c).await >= 3
    })
    .await;
    let st = status(&a).await;
    assert!(st["shards"].is_number(), "shards field present");
    assert!(
        st["shards"].as_u64().unwrap() <= 1,
        "0 at boot, exactly 1 after planner tick (T11) — never more"
    );
    assert!(
        st["config_leader"].is_string(),
        "Leader bekannt: {}",
        st["config_leader"]
    );

    // Node c falls: a and b keep serving (quorum 2/3), map holds.
    c.shutdown().await;
    let mut cfg_d = base_config("d", dir.path(), &cluster);
    std::fs::create_dir_all(&cfg_d.node.data_dir).unwrap();
    let id_d = NodeIdentity::load_or_create(&cfg_d.node.identity_path).unwrap();
    cfg_d.cluster.seed = vec![a.rpc_addr];
    cfg_d.cluster.join_token = Some(valid_token(&cluster, &id_d));
    let d = start(cfg_d).await.unwrap(); // membership-only, nebenbei
    wait_until(Duration::from_secs(20), || async {
        member_count(&a).await >= 3 && member_count(&d).await >= 3
    })
    .await;
    let va = config_version(&a).await;
    assert!(
        (3..=4).contains(&va),
        "3 members + at most 1 planner shard (T11), no foreign entry"
    );
    assert!((3..=4).contains(&config_version(&b).await));

    // Restart of c on the same files: rejoin via gossip, config content
    // persistent (AC5 basis), and the group keeps writing.
    let c2 = start(raft_node_config(
        &nodes[2],
        dir.path(),
        &cluster,
        &members,
        vec![a.rpc_addr],
    ))
    .await
    .unwrap();
    wait_until(Duration::from_secs(30), || async {
        config_version(&c2).await >= 3 && member_count(&c2).await >= 3
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
    c2.shutdown().await;
    d.shutdown().await;
}

/// G1 on the real node router: without (or with wrong) secret header the
/// node answers 401 before a raft handler is ever touched — for
/// config AND meta group paths. The meta API (T9, without G1) serves without
/// serviceable group 503.
#[tokio::test]
async fn meta_mount_requires_secret() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "n1"),
        plan_node(dir.path(), "n2"),
        plan_node(dir.path(), "n3"),
    ];
    let members = members_of(&nodes);
    // Only one node boots; the peers stay away — routes are still there.
    let a = start(raft_node_config(
        &nodes[0],
        dir.path(),
        &cluster,
        &members,
        vec![],
    ))
    .await
    .unwrap();

    let client = reqwest::Client::new();
    // config group (registered) and a meta path (the group does not exist
    // yet): in both cases auth already fails without the header.
    for (url, ok_status) in [
        (format!("http://{}/raft/config/vote", a.rpc_addr), 400),
        (format!("http://{}/raft/meta-42/append", a.rpc_addr), 404),
    ] {
        let res = client.post(&url).body("{}").send().await.unwrap();
        assert_eq!(res.status(), 401, "without header: {url}");
        let res = client
            .post(&url)
            .header("x-nodar-raft", WRONG_SECRET)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 401, "falsches Secret: {url}");
        // Correct header secret: through G1 to the handler — junk body
        // becomes 400 (registered group) or 404 (unknown group).
        let res = client
            .post(&url)
            .header("x-nodar-raft", SECRET)
            .body("no json")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), ok_status, "korrektes Secret: {url}");
    }

    // Meta API: really wired (T9), but without a committed shard and without
    // config majority the single node answers 503 (no leader/group).
    let res = reqwest::get(format!("http://{}/v1/meta/get?bucket=b&path=p", a.rpc_addr))
        .await
        .unwrap();
    assert_eq!(
        res.status(),
        503,
        "without shard/leader: 503 instead of 404"
    );

    a.shutdown().await;
}

/// Fail-fast without panic: `[raft]` set, but inconsistent.
#[tokio::test]
async fn raft_config_inconsistent_fails_fast() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "n1"),
        plan_node(dir.path(), "n2"),
        plan_node(dir.path(), "n3"),
    ];
    let members = members_of(&nodes);

    // Too few members for a majority.
    let mut cfg = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg.raft.as_mut().unwrap().members = members[..2].to_vec();
    let err = start(cfg).await.err().expect("fail-fast");
    assert!(
        matches!(&err, NodeError::RaftConfig(m) if m.contains("3 members")),
        "{err}"
    );

    // Own node missing in the member list.
    let mut cfg = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg.raft.as_mut().unwrap().members[0] = format!("{}:{}", "aa".repeat(16), nodes[0].rpc);
    let err = start(cfg).await.err().expect("fail-fast");
    assert!(
        matches!(&err, NodeError::RaftConfig(m) if m.contains("not in the members")),
        "{err}"
    );

    // Secret has no 64 hex characters.
    let mut cfg = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg.raft.as_mut().unwrap().secret = "short".into();
    let err = start(cfg).await.err().expect("fail-fast");
    assert!(
        matches!(&err, NodeError::RaftConfig(m) if m.contains("secret")),
        "{err}"
    );
}
