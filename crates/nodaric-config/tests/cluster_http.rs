//! Task 5 / Gate G2: the config group over real HTTP paths.
//!
//! Three roles share no memory: each has its own redb file, its own
//! axum listener on loopback, and talks only through `HttpFactory` ->
//! `/raft/config/...`. Covered are the split-brain-sensitive wire paths:
//!
//! - `three_roles_form_group_and_survive_restart`: join visible on all
//!   three after commit; router kill + majority commit + catch-up; then
//!   full restart on the same files without a new bootstrap (AC5).
//! - `conflicting_log_is_truncated_on_catchup`: a real append conflict — the
//!   split-off old leader has one uncommitted, diverging entry; the
//!   new leader truncates it over HTTP (`truncate_after`) and the node resyncs.
//! - `lagging_follower_receives_snapshot_over_http`: lag behind the
//!   leader's purge mark -> `install_full_snapshot` over HTTP, peer applies.
//! - `non_leader_write_redirects_to_leader`: redirect error (`ForwardToLeader`)
//!   from the follower's view.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nodaric_config::{ConfigCmd, ConfigError, ConfigRole, PeerWire, ShardMap, ShardWire};
use nodaric_raftbase::{group_id_for_range, NodeId, NodeInfo};
use tempfile::TempDir;
use tokio::net::TcpListener;

/// Cluster secret for this test group (G1 header).
const SECRET: [u8; 32] = [3u8; 32];

fn nid(n: u8) -> NodeId {
    let mut b = [0u8; 16];
    b[15] = n;
    NodeId(b)
}

fn peer(tag: &str) -> PeerWire {
    PeerWire {
        node_id: tag.into(),
        public_key: "k".into(),
        addr: "127.0.0.1:9001".into(),
        metadata_weight: 5000,
        data_weight: 5000,
        generation: 1,
    }
}

struct Cluster {
    ids: [NodeId; 3],
    dirs: [TempDir; 3],
    addrs: [SocketAddr; 3],
    members: BTreeMap<NodeId, NodeInfo>,
    roles: Vec<Option<ConfigRole>>,
    /// Holds the port reservation while a role is dead (no expiry race
    /// on :0 between shutdown and rebind).
    keepers: Vec<Option<TcpListener>>,
}

impl Cluster {
    /// Three roles in ONE runtime, each with its own store directory and
    /// router; all three call the bootstrap rule (only the lowest id
    /// initializes).
    async fn start() -> Self {
        let ids = [nid(1), nid(2), nid(3)];
        let dirs = [
            TempDir::new().expect("tempdir"),
            TempDir::new().expect("tempdir"),
            TempDir::new().expect("tempdir"),
        ];
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
        let members: BTreeMap<NodeId, NodeInfo> = ids
            .iter()
            .zip(addrs.iter())
            .map(|(id, a)| {
                (
                    *id,
                    NodeInfo {
                        addr: a.to_string(),
                    },
                )
            })
            .collect();

        let mut roles = Vec::new();
        for i in 0..3 {
            let role = ConfigRole::start_with_listener(
                ids[i],
                listeners.remove(0),
                members.clone(),
                dirs[i].path(),
                SECRET,
            )
            .await
            .expect("role starts");
            // All three call the bring-up rule; exactly one bootstraps.
            let bootstrapped = role.maybe_bootstrap(true).await.expect("bootstrap rule");
            assert_eq!(bootstrapped, i == 0, "only the lowest id initializes");
            roles.push(Some(role));
        }
        Self {
            ids,
            dirs,
            addrs: addrs.try_into().unwrap(),
            members,
            roles,
            keepers: vec![None, None, None],
        }
    }

    fn role(&self, i: usize) -> &ConfigRole {
        self.roles[i].as_ref().expect("role alive")
    }

    async fn kill_router(&mut self, i: usize) {
        self.roles[i].as_mut().expect("role alive").kill_router();
    }

    async fn restart_router(&mut self, i: usize) {
        self.roles[i]
            .as_mut()
            .expect("role alive")
            .restart_router()
            .await
            .expect("router restarted");
    }

    /// Stop a role completely (raft core + router) and keep the port reserved.
    async fn kill(&mut self, i: usize) {
        let role = self.roles[i].take().expect("role alive");
        role.shutdown().await.expect("clean shutdown");
        self.keepers[i] = Some(
            TcpListener::bind(self.addrs[i])
                .await
                .expect("port reserved"),
        );
    }

    /// Fresh role on the same store file and address; the bootstrap rule
    /// must be a no-op here (already initialized).
    async fn revive(&mut self, i: usize) {
        self.keepers[i] = None;
        let listener = TcpListener::bind(self.addrs[i]).await.expect("rebind");
        let role = ConfigRole::start_with_listener(
            self.ids[i],
            listener,
            self.members.clone(),
            self.dirs[i].path(),
            SECRET,
        )
        .await
        .expect("role revives");
        let bootstrapped = role.maybe_bootstrap(true).await.expect("bootstrap rule");
        assert!(!bootstrapped, "group is already initialized");
        self.roles[i] = Some(role);
    }

    /// Index of the group leader (waits until some node is leader).
    async fn wait_leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            for (i, r) in self.roles.iter().enumerate() {
                if let Some(r) = r {
                    if r.is_leader().await && r.leader_id().await == Some(r.id()) {
                        return i;
                    }
                }
            }
            assert!(Instant::now() < deadline, "no leader in 15s");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// An index different from `l`.
    fn follower_of(&self, l: usize) -> usize {
        (0..3).find(|i| *i != l).expect("follower exists")
    }

    /// Waits until role `i` is leader WITH committed leadership
    /// (current_leader set) — only then does it accept client_write.
    async fn wait_self_leader(&self, i: usize, timeout: Duration) -> bool {
        let until = Instant::now() + timeout;
        while Instant::now() < until {
            let r = self.role(i);
            if r.is_leader().await && r.leader_id().await == Some(r.id()) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// Join with small retry for the short window between "state=Leader"
    /// and committed own leadership (ForwardToLeader(None)).
    async fn join_ok(&self, i: usize, p: PeerWire) {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            match self.role(i).join(p.clone()).await {
                Ok(()) => return,
                Err(ConfigError::ForwardToLeader(None)) if Instant::now() < until => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("join on role {i} failed: {e}"),
            }
        }
    }

    /// Waits until `tag` is present (or absent) in role `i`'s locally
    /// applied view.
    async fn wait_tag(&self, i: usize, tag: &str, present: bool) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let has = self
                .role(i)
                .local_shard_map()
                .await
                .members
                .contains_key(tag);
            if has == present {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "role {i}: tag {tag} present={present} never reached"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits until role `i`'s locally applied view satisfies the predicate
    /// (for shard/bucket entries after commits).
    async fn wait_map(&self, i: usize, msg: &str, pred: impl Fn(&ShardMap) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if pred(&self.role(i).local_shard_map().await) {
                return;
            }
            assert!(Instant::now() < deadline, "role {i}: {msg} never reached");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// All local shard maps equal (and not empty).
    async fn wait_equal(&self) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let mut maps = Vec::new();
            for r in self.roles.iter().flatten() {
                maps.push(r.local_shard_map().await);
            }
            assert_eq!(maps.len(), 3, "wait_equal needs three live roles");
            if !maps[0].members.is_empty() && maps[0] == maps[1] && maps[1] == maps[2] {
                return;
            }
            assert!(Instant::now() < deadline, "maps never become equal");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn three_roles_form_group_and_survive_restart() {
    let mut c = Cluster::start().await;
    let l = c.wait_leader().await;

    // (a) join() returns after the commit and is visible on all three.
    assert!(!c
        .role(l)
        .local_shard_map()
        .await
        .members
        .contains_key("dddd"));
    c.role(l).join(peer("dddd")).await.expect("join on leader");
    assert!(c
        .role(l)
        .local_shard_map()
        .await
        .members
        .contains_key("dddd"));
    for i in 0..3 {
        c.wait_tag(i, "dddd", true).await;
    }

    // Kill a follower's router, the majority keeps writing, the rejoin catches up.
    let f = c.follower_of(l);
    c.kill_router(f).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    c.role(l).join(peer("down")).await.expect("majority commit");
    c.restart_router(f).await;
    for i in 0..3 {
        c.wait_tag(i, "down", true).await;
    }

    // AC5: all roles gone, fresh objects on the same files — without a
    // bootstrap call, the shard map stays intact including all joins.
    for i in 0..3 {
        c.kill(i).await;
    }
    for i in 0..3 {
        c.revive(i).await;
    }
    let l2 = c.wait_leader().await;
    for i in 0..3 {
        c.wait_tag(i, "dddd", true).await;
        c.wait_tag(i, "down", true).await;
    }
    // And the group keeps writing.
    c.role(l2)
        .join(peer("after-restart"))
        .await
        .expect("join after restart");
    for i in 0..3 {
        c.wait_tag(i, "after-restart", true).await;
    }
    c.wait_equal().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conflicting_log_is_truncated_on_catchup() {
    // G2(b): a real append conflict over the HTTP path. A 3-node quorum can
    // only create diverging entries if the writer itself had a (uncommitted)
    // leader phase: old leader A is cut off, the remaining pair {X,Y} elects
    // X, X writes uncommitted — after the rejoin the majority (higher term)
    // must truncate X's ghost away.
    let mut c = Cluster::start().await;
    let a = c.wait_leader().await;
    c.role(a).join(peer("base")).await.expect("join base");
    c.wait_equal().await;

    // A is cut off; the remaining two elect themselves (normal pre-vote
    // election, does not need A's vote — majority 2/3).
    let b = c.follower_of(a);
    let cc = (0..3).find(|i| *i != a && *i != b).unwrap();
    c.kill(a).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    let x = loop {
        if c.wait_self_leader(b, Duration::from_millis(200)).await {
            break b;
        }
        if c.wait_self_leader(cc, Duration::from_millis(200)).await {
            break cc;
        }
        assert!(Instant::now() < deadline, "no new leader after killing A");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let y = if x == b { cc } else { b };
    // base2 commits on {X, Y} — A missed it.
    c.join_ok(x, peer("base2")).await;
    c.wait_tag(y, "base2", true).await;

    // Now X stands alone (Y is fully gone): X's writes stay uncommitted in
    // X's persisted log — a ghost entry.
    c.kill(y).await;
    let before = c.role(x).last_log_index().await.expect("log-index");
    tokio::spawn({
        let raft = c.role(x).raft().clone();
        async move {
            // Blocks (no majority) — the entry sits in the local log first.
            let _ = raft.client_write(ConfigCmd::Join(peer("ghost-777"))).await;
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.role(x).last_log_index().await == Some(before) {
        assert!(Instant::now() < deadline, "ghost does not land in X's log");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    c.kill(x).await;

    // {A, Y} form the majority again: Y has the longer (committed) log and
    // becomes leader; the new entry lands at the same index position that
    // X's ghost occupies — with a higher term.
    c.revive(a).await;
    c.revive(y).await;
    c.role(y).raft().trigger().elect(true).await.unwrap();
    let l2 = c.wait_leader().await;
    assert_ne!(l2, x, "X is dead and cannot be leader");
    c.join_ok(l2, peer("new-term")).await;

    // X is back: its log diverges -> the leader's append fails the
    // conflict check, truncates X's ghost via truncate_after over the real
    // HTTP path, and attaches its own chain.
    c.revive(x).await;
    for i in 0..3 {
        c.wait_tag(i, "new-term", true).await;
        c.wait_tag(i, "ghost-777", false).await;
    }
    c.wait_equal().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lagging_follower_receives_snapshot_over_http() {
    // G2(c): lag BEYOND the leader's purge mark — the leader can no longer
    // close the gap with appends; only install_full_snapshot over HTTP brings
    // the peer up to date.
    let mut c = Cluster::start().await;
    let l = c.wait_leader().await;
    c.role(l).join(peer("base")).await.expect("join base");
    c.wait_equal().await;

    let v = c.follower_of(l);
    c.kill_router(v).await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    // 12 joins the victim misses (each committed with 2/3).
    for k in 0..12 {
        c.role(l)
            .join(peer(&format!("bulk-{k}")))
            .await
            .expect("bulk-join");
    }
    // Build a snapshot on the leader and empty the log up to that point.
    let upto = c.role(l).last_log_index().await.expect("last index");
    c.role(l).raft().trigger().snapshot().await.unwrap();
    c.role(l).raft().trigger().purge_log(upto).await.unwrap();
    // Wait for the purge: only when the leader's log mark is above the
    // victim's lag is the snapshot path the only option.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if c.role(l)
            .purged_log_index()
            .await
            .is_some_and(|p| p >= upto)
        {
            break;
        }
        assert!(Instant::now() < deadline, "leader does not purge its log");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Rejoin: the peer applies the delivered snapshot (all 12 visible) and
    // keeps writing with the group.
    c.restart_router(v).await;
    c.wait_tag(v, "bulk-0", true).await;
    c.wait_tag(v, "bulk-11", true).await;
    c.wait_equal().await;
    c.role(l).join(peer("after")).await.expect("further commit");
    c.wait_tag(v, "after", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn non_leader_write_redirects_to_leader() {
    let c = Cluster::start().await;
    let l = c.wait_leader().await;
    let f = c.follower_of(l);

    // Follower view: does it know the leader?
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.role(f).leader_id().await != Some(c.ids[l]) {
        assert!(
            Instant::now() < deadline,
            "follower does not recognize the leader"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let err = c
        .role(f)
        .join(peer("x"))
        .await
        .expect_err("follower does not write");
    assert!(
        matches!(&err, ConfigError::ForwardToLeader(Some(id)) if *id == c.ids[l]),
        "expect ForwardToLeader({:?}), got {err:?}",
        c.ids[l]
    );
    let err = c
        .role(f)
        .shard_map()
        .await
        .expect_err("follower does not read linearizably");
    assert!(
        matches!(&err, ConfigError::ForwardToLeader(Some(id)) if *id == c.ids[l]),
        "shard_map: {err:?}"
    );
    // The leader itself: Ok.
    assert!(c.role(l).shard_map().await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn shard_and_bucket_writes_replicate_over_http() {
    // Task 6: the new commands and types survive the real wire (serde in
    // both directions) and are visible on all three roles after commit.
    let c = Cluster::start().await;
    let l = c.wait_leader().await;

    let whole = ShardWire {
        id: group_id_for_range(b""),
        start: vec![],
        end: vec![],
        replicas: [c.ids[0], c.ids[1], c.ids[2]],
        epoch: 1,
    };
    let resp = c
        .role(l)
        .execute(ConfigCmd::AddShard {
            shard: whole.clone(),
        })
        .await
        .expect("add shard on leader");
    assert!(resp.ok, "first AddShard: {resp:?}");

    // Overlapping range -> rejected flag, the map holds only the whole one.
    let resp = c
        .role(l)
        .execute(ConfigCmd::AddShard {
            shard: ShardWire {
                id: group_id_for_range(b"a"),
                start: b"a".to_vec(),
                end: b"z".to_vec(),
                replicas: whole.replicas,
                epoch: 1,
            },
        })
        .await
        .expect("overlap write");
    assert!(!resp.ok, "overlap must be rejected: {resp:?}");

    let resp = c
        .role(l)
        .execute(ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .await
        .expect("add bucket");
    assert!(resp.ok);
    let resp = c
        .role(l)
        .execute(ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "bob".into(),
            created_at: 9,
        })
        .await
        .expect("dup bucket");
    assert!(!resp.ok, "duplicate must be rejected: {resp:?}");

    for i in 0..3 {
        let id = whole.id;
        c.wait_map(i, "shard visible", |m| {
            m.shards.len() == 1 && m.shards.contains_key(&id)
        })
        .await;
        c.wait_map(i, "bucket visible", |m| m.contains_bucket("media"))
            .await;
    }
    // The local view on the follower also routes by range.
    let f = c.follower_of(l);
    let map = c.role(f).local_shard_map().await;
    assert_eq!(map.shard_for(b"any-key").unwrap().id, whole.id);
    assert_eq!(map.buckets["media"].owner, "alice");

    // Split by the leader: the mother narrows, the right child gets a new id.
    let resp = c
        .role(l)
        .execute(ConfigCmd::SplitShard {
            old: whole.id,
            split_key: b"m".to_vec(),
            right_replicas: [c.ids[2], c.ids[0], c.ids[1]],
        })
        .await
        .expect("split on leader");
    assert!(resp.ok, "Split: {resp:?}");
    let right_id = group_id_for_range(b"m");
    for i in 0..3 {
        c.wait_map(i, "split applied", |m| {
            m.shards.len() == 2
                && m.shard_for(b"az")
                    .is_some_and(|s| s.id == whole.id && s.epoch == 2)
                && m.shard_for(b"mz")
                    .is_some_and(|s| s.id == right_id && s.epoch == 2)
        })
        .await;
    }
}
