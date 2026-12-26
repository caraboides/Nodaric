//! ec-hybrid plan, Task 12: the FULL EC lifecycle on a real multi-node
//! harness — the operator's own scenario, end to end.
//!
//! The 5-step walk ([`ec_full_lifecycle`]):
//!
//! 1. 3 nodes, one EC(2,1) object via the single-PUT path -> the 3 shards
//!    spread over all 3 nodes (each node owns exactly one).
//! 2. Node A goes down -> the cluster DETECTS it: the degraded-EC-no-target
//!    signal appears on the coordinator's `/api/v1/rebuild` (the Task 5/6
//!    m=1 cliff — 3 nodes, both live nodes are sources, no disjoint
//!    target), the alarm is raised there, and the object still READS
//!    (the degraded read XOR-recovers the lost shard from the survivors;
//!    the manifest stays V1 — no job, no migration).
//! 3. A new node D joins (committed membership, data weight > 0) -> the
//!    background coordinator uses D as the disjoint rebuild target: the
//!    lost shard is RECONSTRUCTED (XOR of the survivors) onto D, the
//!    manifest migrates to V2 (shard owner A -> D), the object reads
//!    healthy again, and the alarm clears.
//! 4. The old node A returns (now 4 nodes) -> it integrates (the dead seam
//!    clears: the gossip view reports it alive again); the chunk GC
//!    reclaims A's now-redundant shard copy (a REFERENCED non-owner copy
//!    via `can_reclaim`) — A's disk space for that shard is freed
//!    (physical DELETE, the inventory no longer names it); the owners
//!    keep their copies (no over-deletion) and A does not disturb the
//!    cluster (the object reads, no new job).
//! 5. With 4 nodes the cluster accepts MORE data (another EC object,
//!    healthy read) and a disjoint rebuild target now ALWAYS exists: the
//!    production detection pass with one shard owner dead enqueues a job
//!    (target disjoint from the shard owners) instead of reporting the
//!    3-node m=1 cliff — the "no target" deadlock is gone. The committed
//!    data membership grew 3 -> 4 (usable capacity at the EC(2,1) ratio).
//!
//! **How the hard parts are solved in this harness** (report):
//!
//! - **Node down (step 2):** in-process shutdown of A (the SIGKILL
//!   equivalent of `rebuild_e2e`: the service is dead, the committed
//!   membership stays — removal is a later task). The background
//!   coordinator's dead-check seam is the gossip view (SharedView,
//!   `PeerState::Dead` after ~3-4 s of failed pings) — no test seam is
//!   injected; the REAL detection drives the signal, and the alarm is read
//!   from the operator surface (`/api/v1/rebuild` on the coordinator).
//! - **Node join (step 3):** the config-group raft membership is static
//!   (3 voters from the `[raft]` section) — a joining node boots with the
//!   enlarged member list, but its own config group cannot reach a majority
//!   (the running voters do not know it), so the runtime self-join cannot
//!   commit. The test therefore commits D's `ConfigCmd::Join` on the
//!   CURRENT config leader — the very command the runtime commits
//!   (`spawn_config_self_join` -> `role.join`), the established test
//!   pattern (http.rs `seed_data_members`, planner tests). D ends up in
//!   the committed membership with data weight 5000 > 0 (a placement and
//!   rebuild candidate) and serves its data routes (the `[raft]` plane
//!   mounts them; the chunk store is local).
//! - **GC reclaim (step 4):** `orphan_sweep` is called directly on the
//!   config leader with the documented test seam `grace = Duration::ZERO`
//!   (the module's grace parameter; the background tick keeps the 3600 s
//!   default — nothing is ripe there, so no interference). The sweep is
//!   the production path end to end: reference scan -> ownership model ->
//!   inventory -> `DELETE ?max_age_ms=` at A. Level reached: FULL
//!   PHYSICAL (the shard file is really deleted from A's store — the
//!   inventory no longer names it), not just the decision.
//!
//! Pattern: `rebuild_e2e.rs` (boot + manual shard seed via the config
//! leader; the helpers below are the same ones).

mod support;

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nodaric_config::{BucketProtection, ConfigCmd, PeerWire, ShardWire};
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_data::ec;
use nodaric_data::rebuild::{detect_and_enqueue_full, RebuildDeps, RebuildQueue};
use nodaric_data::write::{get_object, put_object, RingInfo, RingMember, WriteDeps};
use nodaric_meta::gc_chunks::{orphan_sweep, SweepDeps};
use nodaric_meta::object_key;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, wait_until};

// ---------------------------------------------------------------------------
// Cluster helpers (pattern rebuild_e2e.rs — the same harness).
// ---------------------------------------------------------------------------

/// Three [raft] nodes with one shard over the whole keyspace on all three
/// (the `cluster_with_shard` pattern), plus the planned node records (the
/// test restarts node 1 on its files and boots a fourth node on a planned
/// identity). `[data]` shaped for a fast detection tick.
async fn boot_ec_cluster(
    cluster: &ClusterKey,
    data: nodaric_core::config::DataSection,
) -> (
    tempfile::TempDir,
    Vec<NodeHandle>,
    [support::Planned; 3],
) {
    let dir = tempfile::tempdir().unwrap();
    let nodes = [
        plan_node(dir.path(), "d1"),
        plan_node(dir.path(), "d2"),
        plan_node(dir.path(), "d3"),
    ];
    let members = members_of(&nodes);
    let mut cfg_a = raft_node_config(&nodes[0], dir.path(), cluster, &members, vec![]);
    cfg_a.data = data.clone();
    let a = start(cfg_a).await.unwrap();
    let mut cfg_b = raft_node_config(&nodes[1], dir.path(), cluster, &members, vec![a.rpc_addr]);
    cfg_b.data = data.clone();
    let b = start(cfg_b).await.unwrap();
    let mut cfg_c = raft_node_config(&nodes[2], dir.path(), cluster, &members, vec![a.rpc_addr]);
    cfg_c.data = data;
    let c = start(cfg_c).await.unwrap();
    let handles = vec![a, b, c];

    // Config group up: all three members committed.
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;

    // Shard by hand (T9 pattern): whole keyspace, three replicas.
    let replicas = [
        RaftNodeId::from(&handles[0].node_id),
        RaftNodeId::from(&handles[1].node_id),
        RaftNodeId::from(&handles[2].node_id),
    ];
    let shard = ShardWire {
        id: group_id_for_range(b""),
        start: vec![],
        end: vec![],
        replicas,
        epoch: 1,
    };
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            let Some(role) = h.config_role() else {
                continue;
            };
            if !role.is_leader().await {
                continue;
            }
            match role
                .execute(ConfigCmd::AddShard {
                    shard: shard.clone(),
                })
                .await
            {
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("already exists") => {
                    return true
                }
                _ => return false,
            }
        }
        false
    })
    .await;

    // Watcher view: every node has the shard.
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles, nodes)
}

/// RingInfo from the committed config membership (the `rebuild_e2e`
/// helper): cluster_id = [cluster]-id ("test", like the support harness).
async fn ring_of(handles: &[NodeHandle]) -> RingInfo {
    let role = handles[0].config_role().expect("config role");
    let map = role.local_shard_map().await;
    let members: Vec<RingMember> = map
        .members
        .values()
        .map(|w| RingMember {
            node_id: w.node_id.parse::<RaftNodeId>().expect("node id as hex"),
            public_key: w.public_key.clone(),
            addr: w.addr.clone(),
            data_weight: w.data_weight,
        })
        .collect();
    RingInfo {
        cluster_id: "test".into(),
        members,
    }
}

/// WriteDeps of a node (test seams `meta_arc`/`chunks`).
fn deps_of(h: &NodeHandle, ring: RingInfo) -> WriteDeps {
    WriteDeps {
        meta: h.meta_arc().expect("meta-service"),
        data: h.chunks().expect("chunk-store"),
        ring,
    }
}

/// Index of the node whose local meta group leads the seeded shard.
async fn meta_leader_idx(handles: &[NodeHandle]) -> usize {
    let gid = group_id_for_range(b"");
    let found = Arc::new(AtomicUsize::new(usize::MAX));
    let sink = found.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            let Some(meta) = h.meta_arc() else {
                continue;
            };
            let Some(g) = meta.group(gid).await else {
                continue;
            };
            if g.current_leader().await == Some(RaftNodeId::from(&h.node_id)) {
                sink.store(i, Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    found.load(Ordering::SeqCst)
}

/// Index of the config leader among the passed nodes (bounded).
async fn config_leader_idx(handles: &[NodeHandle]) -> usize {
    let found = Arc::new(AtomicUsize::new(usize::MAX));
    let sink = found.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            let Some(role) = h.config_role() else {
                continue;
            };
            if role.is_leader().await {
                sink.store(i, Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    found.load(Ordering::SeqCst)
}

async fn status(h: &NodeHandle) -> Value {
    reqwest::get(format!("http://{}/v1/status", h.rpc_addr))
        .await
        .expect("node answers")
        .json()
        .await
        .unwrap()
}

/// Lowercase hex of any bytes (the wire form of the data routes / queue).
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Search the queue file over all data_dirs: only the config leader writes
/// it — the directory with `rebuild-queue.json` is the leader's.
fn find_queue_file(dir: &std::path::Path) -> Option<std::path::PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return None;
    };
    for entry in entries.flatten() {
        let candidate = entry.path().join("rebuild-queue.json");
        if candidate.exists() {
            return Some(candidate);
        }
    }
    None
}

/// Scan all data_dirs for a job (chunk, missing_owner).
fn find_job(dir: &std::path::Path, chunk_hex: &str, missing_hex: &str) -> Option<Value> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return None;
    };
    for entry in entries.flatten() {
        let candidate = entry.path().join("rebuild-queue.json");
        let Ok(bytes) = std::fs::read(&candidate) else {
            continue;
        };
        let Ok(file) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        if let Some(jobs) = file["jobs"].as_array() {
            if let Some(job) = jobs.iter().find(|j| {
                j["chunk"] == json!(chunk_hex) && j["missing_owner"] == json!(missing_hex)
            }) {
                return Some(job.clone());
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Task 12: the full EC lifecycle (the operator scenario).
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ec_full_lifecycle() {
    use base64::Engine as _;

    // A fast detection tick keeps the walk snappy (the `[data]` field,
    // Task 18; the default is the 10 s planner tick).
    let data = nodaric_core::config::DataSection {
        rebuild_interval_s: Some(2),
        ..Default::default()
    };
    let cluster = ClusterKey::generate();
    let (dir, mut handles, nodes) = boot_ec_cluster(&cluster, data.clone()).await;

    // Plan node D NOW (step 3 starts it): plan_node reserves and HOLDS its
    // RPC port — while A still holds its own port, the OS cannot hand D the
    // port A will release later. (Reserve it only after A's shutdown and the
    // allocator may give D A's old port — then the A-restart in step 4 cannot
    // rebind it.)
    let d4 = plan_node(dir.path(), "d4");

    let node_a = RaftNodeId::from(&handles[0].node_id);
    let node_b = RaftNodeId::from(&handles[1].node_id);
    let node_c = RaftNodeId::from(&handles[2].node_id);
    let all3 = [node_a, node_b, node_c];
    let key = "lifecycle";
    // 120 bytes -> one fragment -> 3 shards of 40 (EC(2,1)).
    let content: Vec<u8> = (0..120).map(|i| (i % 251) as u8).collect();

    // -------------------------------------------------------------------------
    // Step 1: 3 nodes, EC write (single PUT) -> shards spread over all 3.
    // -------------------------------------------------------------------------
    let ring3 = ring_of(&handles).await;
    assert_eq!(ring3.members.len(), 3, "three committed members");
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring3.clone());
    put_object(
        &deps,
        "ecb",
        key,
        content.as_slice(),
        None,
        BucketProtection::Erasure { k: 2, m: 1 },
    )
    .await
    .expect("EC put (single-PUT path)");

    let obj = get_object(&deps, "ecb", key, None)
        .await
        .expect("read-back");
    assert_eq!(obj.bytes, content, "read-back before the failure");
    let v1_hash = obj.register.manifest_hash;
    let ec1 = obj.manifest.entries[0].ec.as_ref().expect("EC descriptor");
    assert_eq!((ec1.k, ec1.m), (2, 1), "EC(2,1)");
    assert_eq!(ec1.shards.len(), 3, "k+m shards");
    let mut spread = HashSet::new();
    for s in &ec1.shards {
        assert!(all3.contains(&s.owner), "shard owner is a committed node");
        spread.insert(s.owner);
    }
    assert_eq!(spread.len(), 3, "step 1: the shards spread over all 3 nodes");
    // A owns exactly one shard — the one lost when A goes down.
    let lost_idx = ec1
        .shards
        .iter()
        .position(|s| s.owner == node_a)
        .expect("A owns exactly one shard");
    let lost_hash = ec1.shards[lost_idx].hash;
    let lost_hex = hex(&lost_hash);
    let a_hex = node_a.to_string();
    let expected_shards = ec::encode(&content, 2);
    let expected_lost = expected_shards[lost_idx].clone();
    let shard_len = expected_lost.len() as u64;

    // Release the step-1 WriteDeps BEFORE node A is shut down (step 2) and
    // restarted (step 4): `deps` holds an `Arc<MetaService>` — and with it
    // the `Arc<Store>` (redb) of whichever node was meta-leader. If that was
    // A, the lock outlives A's shutdown and the A-restart in step 4 cannot
    // reopen `meta.redb` ("Database already open"). Only A is restarted, so
    // only this reference must go; `deps2`/`ldeps` hold B/C/D (never
    // restarted) and are harmless.
    drop(deps);

    // -------------------------------------------------------------------------
    // Step 2: node A down -> DETECTED: the degraded-EC-no-target signal +
    // alarm; the object still reads (degraded).
    // -------------------------------------------------------------------------
    let ah = handles.remove(0);
    ah.shutdown().await; // SIGKILL equivalent: the service dies, the committed membership stays.

    // (a) The m=1 cliff signal reaches the operator surface: the
    // coordinator's /api/v1/rebuild carries the degraded stripe (Task 5/6).
    let alarm_urls: Vec<String> = handles
        .iter()
        .map(|h| format!("http://{}/api/v1/rebuild", h.ui_addr))
        .collect();
    let object_hex = hex(&object_key("ecb", key));
    wait_until(Duration::from_secs(90), || async {
        for url in &alarm_urls {
            let Ok(res) = reqwest::get(url).await else {
                continue; // unreachable during a leadership change
            };
            let Ok(body) = res.json::<Value>().await else {
                continue;
            };
            let Some(entries) = body["degraded_ec_no_target"].as_array() else {
                continue;
            };
            if entries.iter().any(|d| {
                d["shard"] == json!(lost_hex)
                    && d["missing_owner"] == json!(a_hex)
                    && d["object_key"] == json!(object_hex)
            }) {
                return true;
            }
        }
        false
    })
    .await;

    // (b) The object still reads: the degraded read XOR-recovers the lost
    // shard from the two survivors (A is unreachable — the only way the
    // read succeeds is the recovery). No job -> the manifest stays V1.
    let mi = meta_leader_idx(&handles).await;
    let ring_now = ring_of(&handles).await; // {A, B, C} — A committed, dead
    let deps2 = deps_of(&handles[mi], ring_now);
    let obj2 = get_object(&deps2, "ecb", key, None)
        .await
        .expect("degraded read with A down");
    assert_eq!(obj2.bytes, content, "step 2: the object reads (degraded)");
    assert_eq!(obj2.manifest.version, 1, "no migration without a job");

    // -------------------------------------------------------------------------
    // Step 3: node D joins (data weight > 0) -> the rebuild uses D as the
    // disjoint target; V2 (owner A -> D); healthy read; the alarm clears.
    // -------------------------------------------------------------------------
    let mut members4 = members_of(&nodes);
    members4.push(format!("{}:{}", d4.id_hex, d4.rpc));
    // D boots with the enlarged member list. Its own config group cannot
    // reach a majority (the running three do not know it) — the committed
    // membership entry is committed by the test on the current config
    // leader below (the runtime's join command).
    let mut cfg_d = raft_node_config(&d4, dir.path(), &cluster, &members4, vec![handles[0].rpc_addr]);
    cfg_d.data = data.clone();
    let d = start(cfg_d).await.expect("node D starts");
    let node_d = RaftNodeId::from(&d.node_id);
    handles.push(d);

    // Commit D into the committed membership (the command the runtime
    // commits — `spawn_config_self_join` -> `role.join` -> Join).
    let id_d =
        NodeIdentity::load_or_create(&dir.path().join("d4").join("identity.key")).unwrap();
    let wire_d = PeerWire {
        node_id: d4.id_hex.clone(),
        public_key: base64::engine::general_purpose::STANDARD
            .encode(id_d.public_key().as_bytes()),
        addr: d4.rpc.to_string(),
        metadata_weight: 5000,
        data_weight: 5000, // > 0: a placement + rebuild candidate
        generation: 1,
    };
    let li3 = config_leader_idx(&handles).await;
    let role3 = handles[li3].config_role().expect("config role");
    let resp = role3
        .execute(ConfigCmd::Join(wire_d))
        .await
        .expect("D join commits");
    assert!(resp.ok, "D join applied: {:?}", resp.reason);

    // The ring grew to 4 data members; D is a candidate.
    wait_until(Duration::from_secs(30), || async {
        ring_of(&handles).await.members.len() == 4
    })
    .await;
    let ring4 = ring_of(&handles).await;
    assert!(
        ring4.members.iter().any(|m| m.node_id == node_d && m.data_weight > 0),
        "step 3: D is committed with data weight > 0"
    );

    // The background coordinator enqueues the job for the lost shard with
    // D as the target and finishes it (tick <= 2 s + reconstruct + migrate).
    wait_until(Duration::from_secs(120), || async {
        find_job(dir.path(), &lost_hex, &a_hex)
            .map(|j| j["state"] == json!("done"))
            .unwrap_or(false)
    })
    .await;
    let job = find_job(dir.path(), &lost_hex, &a_hex).expect("Job");
    let target = job["target"]
        .as_str()
        .expect("target hex")
        .parse::<RaftNodeId>()
        .expect("target as hex");
    assert_eq!(target, node_d, "step 3: the rebuild uses D as the disjoint target");
    assert_eq!(job["missing_owner"], json!(a_hex));
    assert_eq!(job["chunk"], json!(lost_hex), "chunk = the lost shard's key");
    let survivors: Vec<String> = ec1
        .shards
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != lost_idx)
        .map(|(_, s)| ring4.addr_of(s.owner).expect("addr").to_string())
        .collect();
    let job_sources: Vec<String> = job["sources"]
        .as_array()
        .expect("sources")
        .iter()
        .map(|v| v.as_str().expect("addr").to_string())
        .collect();
    assert_eq!(job_sources, survivors, "sources = the surviving shard owners");
    assert_eq!(
        job["bytes_total"],
        json!(shard_len * 2),
        "the 2 surviving shard fetches"
    );

    // The lost shard is reconstructed onto D (= the XOR of the survivors,
    // the codec expectation) — D's inventory names it and D serves it.
    let dh = handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) == node_d)
        .expect("D handle");
    let inv = dh.chunks().expect("chunk-store").inventory().unwrap();
    assert!(inv.contains(&lost_hash), "D holds the reconstructed shard");
    let client = reqwest::Client::new();
    let res = client
        .get(format!("http://{}/v1/data/chunk/{lost_hex}", dh.rpc_addr))
        .header(nodaric_data::http::AUTH_HEADER, support::SECRET)
        .send()
        .await
        .expect("D answers");
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    let shard_bytes = res.bytes().await.unwrap();
    assert_eq!(
        shard_bytes,
        expected_lost.as_slice(),
        "the shard on D = XOR of the survivors (reconstructed, not copied)"
    );

    // Manifest V2: the shard owner moved A -> D (descriptor + owners
    // aligned), prev = V1; the object reads healthy again.
    let mi3 = meta_leader_idx(&handles).await;
    let ldeps = deps_of(&handles[mi3], ring4.clone());
    let obj3 = get_object(&ldeps, "ecb", key, None)
        .await
        .expect("healthy read after the rebuild");
    assert_eq!(obj3.bytes, content, "step 3: the object reads healthy");
    assert_eq!(obj3.manifest.version, 2, "Manifest V2");
    assert_eq!(obj3.manifest.prev, Some(v1_hash), "prev = V1 hash (chain)");
    let ec2 = obj3.manifest.entries[0].ec.as_ref().expect("EC descriptor survives");
    assert_eq!(ec2.shards[lost_idx].owner, node_d, "owner A -> D");
    assert_eq!(ec2.shards[lost_idx].hash, lost_hash);
    assert_eq!(obj3.manifest.entries[0].owners[lost_idx], node_d, "owners aligned (E13)");
    for (i, s) in ec1.shards.iter().enumerate() {
        if i != lost_idx {
            assert_eq!(ec2.shards[i].owner, s.owner, "survivors untouched");
        }
    }

    // C1 pin: the V2 SUCCESSOR manifest is replicated at the EC entry's
    // owner count (r=3 — k+m owners), NOT r=1: count the nodes carrying
    // the V2 manifest hash (the register's manifest_hash = BLAKE3 of the
    // successor bytes). Node A is committed but DEAD: the deterministic
    // placement may pick A, and the healthy filter then leaves 2 — the
    // physical maximum with one node down (the `mowners.len() < r` warn
    // covers that case); otherwise all three of B/C/D carry it. Either
    // way >= 2 — the r=1 bug placed exactly ONE copy (silent permanent
    // loss when that single carrier dies).
    let v2_manifest_hash = obj3.register.manifest_hash;
    let carriers = handles
        .iter()
        .filter(|h| {
            h.chunks()
                .expect("chunk-store")
                .inventory()
                .unwrap()
                .contains(&v2_manifest_hash)
        })
        .count();
    assert!(
        carriers >= 2,
        "step 3: the V2 successor manifest is replicated r=3 (the dead node may drop it to 2) — found {carriers} carriers"
    );

    // The alarm cleared: the healthy pass re-derives an empty degraded list.
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            let Some(role) = h.config_role() else {
                continue;
            };
            if !role.is_leader().await {
                continue;
            }
            let Ok(res) = reqwest::get(format!("http://{}/api/v1/rebuild", h.ui_addr)).await
            else {
                return false;
            };
            let Ok(body) = res.json::<Value>().await else {
                return false;
            };
            return body["degraded_ec_no_target"] == json!([]);
        }
        false
    })
    .await;

    // -------------------------------------------------------------------------
    // Step 4: node A returns (now 4 nodes) -> it integrates (dead seam
    // cleared); GC reclaims A's redundant shard copy (physical); A does not
    // disturb the cluster.
    // -------------------------------------------------------------------------
    let mut cfg_a2 = raft_node_config(
        &nodes[0],
        dir.path(),
        &cluster,
        &members_of(&nodes),
        vec![handles[0].rpc_addr], // seed: a living node
    );
    cfg_a2.data = data.clone();
    let a2 = start(cfg_a2).await.expect("node A restarts on its files");
    assert_eq!(
        RaftNodeId::from(&a2.node_id),
        node_a,
        "the same identity returns"
    );
    handles.push(a2);

    // (a) The dead seam clears: the gossip view (the coordinator's dead
    // check source) reports A alive again — the dead-node cache re-checks
    // every 10 s and revives on a successful ping.
    let b_url = format!("http://{}/v1/status", handles[0].rpc_addr);
    wait_until(Duration::from_secs(60), || async {
        let Ok(res) = reqwest::get(&b_url).await else {
            return false;
        };
        let Ok(st) = res.json::<Value>().await else {
            return false;
        };
        st["members"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|m| m["node_id"] == json!(a_hex) && m["state"] == json!("alive"))
    })
    .await;
    // (b) A integrates into the committed membership view (its config SM
    // caught up — the map holds the 4 members incl. D's join).
    wait_until(Duration::from_secs(30), || async {
        let Some(role) = handles[3].config_role() else {
            return false;
        };
        role.local_shard_map().await.members.len() == 4
    })
    .await;

    // (c) GC reclaims A's now-redundant shard copy: a REFERENCED
    // non-owner copy (the V2 manifest lists D as the shard owner; A still
    // carries the copy from the write). The sweep runs on the config
    // leader with the documented grace test seam (ZERO — the module's
    // `SweepDeps.grace`; the background tick keeps the 3600 s default and
    // deletes nothing, so no interference). Level: FULL PHYSICAL — the
    // DELETE goes through A's data route and the inventory proves it.
    let li4 = config_leader_idx(&handles).await;
    let meta4 = handles[li4].meta_arc().expect("meta-service");
    let rep = orphan_sweep(&SweepDeps {
        role: handles[li4].config_role().expect("config role"),
        meta: &meta4,
        grace: Duration::ZERO,
        upload_sweep_age: Duration::ZERO,
        on_session_reaped: None,
    })
    .await;
    assert!(rep.aborted.is_none(), "the sweep completed: {:?}", rep.aborted);
    assert_eq!(
        rep.ownership_reclaimed, 1,
        "step 4: A's referenced non-owner shard copy reclaimed"
    );
    assert_eq!(rep.deleted, 1, "exactly one physical deletion");
    assert!(
        rep.bytes_freed >= shard_len,
        "A's disk space for the shard is freed: {} >= {}",
        rep.bytes_freed,
        shard_len
    );
    let a2_inv = handles[3].chunks().expect("chunk-store").inventory().unwrap();
    assert!(
        !a2_inv.contains(&lost_hash),
        "A's store no longer holds the reclaimed shard"
    );
    // No over-deletion: every (committed) owner still carries its shard.
    for s in ec2.shards.iter() {
        let addr = ring4.addr_of(s.owner).expect("addr").to_string();
        let res = client
            .get(format!("http://{addr}/v1/data/chunk/{}", hex(&s.hash)))
            .header(nodaric_data::http::AUTH_HEADER, support::SECRET)
            .send()
            .await
            .expect("owner answers");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::OK,
            "owner {} still carries its shard",
            s.owner
        );
    }

    // (d) A does not disturb the cluster: the object reads healthy (V2
    // intact) and A's return queues nothing (the shard owners D, B, C are
    // all committed + alive — after a few detection ticks the queue still
    // holds exactly the one done job).
    let mi4 = meta_leader_idx(&handles).await;
    let obj4 = get_object(&deps_of(&handles[mi4], ring4.clone()), "ecb", key, None)
        .await
        .expect("read after A returns");
    assert_eq!(obj4.bytes, content);
    assert_eq!(obj4.manifest.version, 2, "the migration stands");
    tokio::time::sleep(Duration::from_secs(6)).await; // a few 2 s detection ticks
    if let Some(path) = find_queue_file(dir.path()) {
        let file: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let jobs = file["jobs"].as_array().expect("jobs");
        assert_eq!(jobs.len(), 1, "A's return queues no job");
    }

    // -------------------------------------------------------------------------
    // Step 5: with 4 nodes the cluster accepts MORE data and a disjoint
    // rebuild target ALWAYS exists — the 3-node "no target" deadlock is gone.
    // -------------------------------------------------------------------------
    let ring5 = ring_of(&handles).await;
    assert_eq!(
        ring5.members.len(),
        4,
        "step 5: the committed data membership grew 3 -> 4 (usable capacity at the EC(2,1) ratio)"
    );
    assert!(
        ring5.members.iter().all(|m| m.data_weight > 0),
        "all four are placement candidates"
    );

    // The cluster accepts more data: another EC object (single PUT),
    // healthy read, shards on 3 distinct nodes of the 4-member ring.
    let content2: Vec<u8> = (7..207).map(|i| (i % 199) as u8).collect();
    let mi5 = meta_leader_idx(&handles).await;
    let deps5 = deps_of(&handles[mi5], ring5.clone());
    put_object(
        &deps5,
        "ecb",
        "more-data",
        content2.as_slice(),
        None,
        BucketProtection::Erasure { k: 2, m: 1 },
    )
    .await
    .expect("EC put with 4 nodes");
    let obj5 = get_object(&deps5, "ecb", "more-data", None)
        .await
        .expect("read-back with 4 nodes");
    assert_eq!(obj5.bytes, content2, "step 5: the cluster accepts more data");
    let ec5 = obj5.manifest.entries[0].ec.as_ref().expect("EC descriptor");
    let mut spread5 = HashSet::new();
    for s in &ec5.shards {
        spread5.insert(s.owner);
    }
    assert_eq!(spread5.len(), 3, "the new object's shards sit on 3 distinct nodes");

    // The deadlock is gone — proved with the PRODUCTION detection: one
    // shard owner of the new object hypothetically dead, the 4-member
    // committed ring: a job is enqueued (the lost shard), the degraded
    // list stays EMPTY (a disjoint target exists — the 3-node case would
    // report the m=1 cliff instead). The test's queue is a fresh file —
    // the background coordinator (real dead check: nobody dead) is not
    // touched.
    let x = ec5.shards[0].owner;
    let x_hex = x.to_string();
    let mut q5 = RebuildQueue::load(dir.path().join("step5-queue.json"));
    let li5 = config_leader_idx(&handles).await;
    let meta5 = handles[li5].meta_arc().expect("meta-service");
    let outcome = detect_and_enqueue_full(&mut RebuildDeps {
        role: handles[li5].config_role().expect("config role"),
        meta: &meta5,
        cluster_id: "test",
        dead: &|hex: &str| hex == x_hex.as_str(),
        queue: &mut q5,
    })
    .await;
    assert!(
        outcome.degraded_ec_no_target.is_empty(),
        "4 nodes: a disjoint rebuild target exists (no m=1 cliff)"
    );
    assert!(
        outcome.enqueued >= 1,
        "the lost shard is queued for rebuild (no deadlock)"
    );
    let job5 = q5
        .jobs()
        .into_iter()
        .find(|j| j.chunk == ec5.shards[0].hash)
        .expect("job for the lost shard");
    assert_ne!(job5.target, x, "target != the dead owner");
    for s in &ec5.shards {
        assert_ne!(job5.target, s.owner, "target disjoint from the shard owners");
    }

    for h in handles {
        h.shutdown().await;
    }
}
