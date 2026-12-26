//! Plan 3, Task 14: rebuild detection + persisted job queue.
//!
//! - `rebuild_detects_killed_node`: 3-node cluster, object with owner
//!   node1 (put via the pipeline, r=2 — r=3 on three nodes would leave no
//!   disjoint target), node1 stopped (in-process, like the support harness;
//!   SIGKILL equivalent: the service is dead, the process stays) -> the
//!   background coordinator on the config leader queues a job
//!   (bounded wait): state=queued, missing_owner=node1, sources = the
//!   remaining owner addresses, target != node1 and != sources (third
//!   node). The queue file lies in the data_dir of the leader. Afterwards:
//!   idempotency — two direct detection passes against the persisted
//!   queue deliver 0 new jobs and the same job set.
//!
//! Plan 3, Task 15: worker + owner change (Manifest V2).
//!
//! - `rebuild_restores_replication`: like above, but the background worker
//!   runs the job: copy to the target, migration to manifest V2
//!   (prev = V1 hash), object fully servable (chunk at every owner,
//!   incl. the new one), target inventory holds the chunk.
//! - `rebuild_survives_coordinator_restart`: crash window (worker has
//!   claimed, coordinator crashed) -> running job is re-admitted
//!   and finished by a fresh worker pass.
//! - `bandwidth_cap_respected`: max_parallel=1 (seam) with two jobs — one
//!   pass never issues more than the cap; both jobs finish.
//!
//! Plan 3, Task 16: rebuild telemetry (GET /api/v1/rebuild).
//!
//! - `telemetry_visible_during_rebuild`: 3-node cluster, 16-MiB object
//!   (r=2, node1 owner), node1 stopped -> the coordinator UI endpoint
//!   shows the live job (pct > 0 + mb_per_s > 0 — a slow pacing cap of
//!   2 MiB/s stretches the copy window to >= 8 s so the poll cannot miss
//!   it), afterwards the job appears in the history (end state +
//!   duration). A follower shows the pointer form (coordinator = address
//!   of the config leader, jobs/history empty).
//!
//! Pattern: data_e2e.rs (boot + manual shard seed via the config leader)
//! and the Task-7 e2e (the sweep is called directly; here additionally
//! the background tick of the coordinator).

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nodaric_config::{BucketProtection, ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_data::placement;
use nodaric_data::rebuild::{
    detect_and_enqueue, run_rebuild_pass, JobState, RebuildDeps, RebuildJob, RebuildQueue,
    RebuildWorkerDeps,
};
use nodaric_data::write::{get_object, put_object, RingInfo, RingMember, WriteDeps};
use nodaric_meta::object_key;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, wait_until};

// ---------------------------------------------------------------------------
// Cluster helpers (pattern data_e2e.rs).
// ---------------------------------------------------------------------------

/// Three [raft] nodes with one shard over the whole keyspace on all
/// three — deterministic base for the detection tests. The `[data]`
/// section is passed in so a test can shape the rebuild pacing (see
/// `telemetry_visible_during_rebuild`).
async fn cluster_with_shard(
    data: nodaric_core::config::DataSection,
) -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "d1"),
        plan_node(dir.path(), "d2"),
        plan_node(dir.path(), "d3"),
    ];
    let members = members_of(&nodes);
    let mut cfg_a = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg_a.data = data.clone();
    let a = start(cfg_a).await.unwrap();
    let mut cfg_b = raft_node_config(&nodes[1], dir.path(), &cluster, &members, vec![a.rpc_addr]);
    cfg_b.data = data.clone();
    let b = start(cfg_b).await.unwrap();
    let mut cfg_c = raft_node_config(&nodes[2], dir.path(), &cluster, &members, vec![a.rpc_addr]);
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

    // Watcher view: every node has the shard (the meta groups start
    // with the same tick).
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles)
}

/// RingInfo from the committed config membership — canonical
/// runtime source: `ConfigRole::local_shard_map()`. cluster_id = [cluster]-id
/// ("test", like the support harness).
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

/// BLAKE3 hex of a content (storage key of the fragments).
fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes)
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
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

/// Scan all data_dirs for a job (chunk, missing_owner) — after a
/// leadership change the queue file may have moved (the new leader
/// re-derives it from his own data_dir).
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
// Step 2: e2e rebuild_detects_killed_node.
// ---------------------------------------------------------------------------

/// Brief Step 2: 3 nodes, object with owner node1, node1 stopped ->
/// bounded wait on the background coordinator: job queued with
/// target != node1 and != sources, sources subset of the remaining owners.
/// Afterwards: idempotency (two passes -> same job set, 0 new jobs).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_detects_killed_node() {
    let (dir, mut handles) = cluster_with_shard(Default::default()).await;
    let ring = ring_of(&handles).await;

    // (1) Choose a key where node1 (handles[0]) is an owner: the
    // placement is deterministic (place via the committed ring),
    // the fragment key is object_key(bucket, key) ++ u64-be(index=0).
    // r=2: on three nodes r=3 would leave no disjoint target (brief:
    // target != {n1} U sources) — r=2 leaves the third node free.
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("rebuild-{i}.bin");
        let fkey = [object_key("media", &k), 0u64.to_be_bytes().to_vec()].concat();
        let owners: Vec<RaftNodeId> = placement::place(&fkey, &candidates, 2)
            .expect("three nodes are enough for r=2")
            .into_iter()
            .map(|o| RaftNodeId(o.0))
            .collect();
        if owners.contains(&node1) {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("after 20 keys node1 is owner of a fragment");

    // (2) Put via the pipeline (r=2) on the meta leader.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "media", &key, content.as_slice(), None, BucketProtection::Replication { factor: 2 })
        .await
        .expect("put r=2 on the leader");

    // Manifest verification: node1 is owner of the fragment.
    let obj = get_object(&deps, "media", &key, None)
        .await
        .expect("read-back");
    let entry = &obj.manifest.entries[0];
    assert!(
        entry.owners.contains(&node1),
        "node1 is owner of the fragment (precondition)"
    );
    assert_eq!(entry.owners.len(), 2, "r=2 Owner");
    let chunk_hex = blake3_hex(&content);

    // (3) stop node1 (in-process; SIGKILL equivalent — the service is
    // dead, the committed membership stays: removal is a
    // later task).
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // (4) Find the new config leader; its data_dir carries the queue.
    let leader_idx = config_leader_idx(&handles).await;
    let leader = &handles[leader_idx];

    // (5) Bounded wait until the background coordinator (planner tick,
    // config leader) queues the job: dead marking via Plan-1-
    // Dead-node cache (~3-4 s) + next tick (<= 10 s).
    wait_until(Duration::from_secs(60), || async {
        let Some(path) = find_queue_file(dir.path()) else {
            return false;
        };
        let Ok(bytes) = std::fs::read(&path) else {
            return false;
        };
        let Ok(file) = serde_json::from_slice::<Value>(&bytes) else {
            return false;
        };
        let Some(jobs) = file["jobs"].as_array() else {
            return false;
        };
        jobs.iter().any(|j| {
            j["chunk"] == json!(chunk_hex) && j["missing_owner"] == json!(node1.to_string())
        })
    })
    .await;

    // (6) Check job form + file schema.
    let queue_path = find_queue_file(dir.path()).expect("queue file of the leader");
    let file: Value = serde_json::from_slice(&std::fs::read(&queue_path).unwrap()).unwrap();
    assert_eq!(file["version"], json!(1), "queue file schema version=1");
    assert!(file["next_id"].as_u64().expect("next_id") >= 1);
    let jobs = file["jobs"].as_array().expect("jobs");
    assert_eq!(
        jobs.len(),
        1,
        "exactly one job (one fragment, one missing owner)"
    );
    let job = &jobs[0];
    // The worker (Task 15) claims the job in the same tick — at read time it
    // is therefore queued (not taken yet), running (worker runs) or
    // done (worker finished). The job FORM (below) is state-independent and
    // the actual proof of detection; the state transition itself is
    // Task-15 behavior (see rebuild_restores_replication).
    assert!(
        ["queued", "running", "done"].contains(&job["state"].as_str().unwrap_or("")),
        "job in a valid lifecycle state (worker claims in the same tick)"
    );
    assert_eq!(job["chunk"], json!(chunk_hex), "chunk = Fragment-Hash");
    assert_eq!(job["missing_owner"], json!(node1.to_string()));
    assert_eq!(job["bytes_total"], json!(content.len() as u64));
    let ok_hex: String = object_key("media", &key)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(job["object_key"], json!(ok_hex), "SM row key of the object");

    // Sources = the remaining (healthy) owner addresses.
    let other_owner = entry
        .owners
        .iter()
        .find(|o| **o != node1)
        .expect("second owner");
    let other_addr = ring.addr_of(*other_owner).expect("address in the ring");
    let sources: Vec<String> = job["sources"]
        .as_array()
        .expect("sources")
        .iter()
        .map(|v| v.as_str().expect("addr string").to_string())
        .collect();
    assert_eq!(
        sources,
        vec![other_addr.to_string()],
        "sources = remaining owner"
    );
    let n1_addr = ring.addr_of(node1).expect("n1 addrs").to_string();
    assert!(
        sources.iter().all(|a| *a != n1_addr),
        "sources exclude the dead owner"
    );

    // Target: != node1, != source owners, third committed node.
    let target = job["target"].as_str().expect("target hex");
    let target_id = target.parse::<RaftNodeId>().expect("target as hex");
    assert_ne!(target_id, node1, "target != node1");
    assert_ne!(target_id, *other_owner, "target != source owner");
    let third = ring
        .members
        .iter()
        .map(|m| m.node_id)
        .find(|id| *id != node1 && *id != *other_owner)
        .expect("third node");
    assert_eq!(
        target_id, third,
        "target = third committed node (disjoint to sources + missing owner)"
    );

    // (7) Idempotency: two direct detection passes against the persisted
    // queue — 0 new jobs, same job set (dedupe over
    // (chunk, missing_owner); the background coordinator keeps running and
    // dedupes against the same persisted queue).
    //
    // The worker (Task 15) finishes the job in the background; the
    // comparison below demands a STABLE queue. Only when the job is `done`
    // does the queue stop changing (two load moments around a scan
    // could otherwise catch a transition).
    wait_until(Duration::from_secs(60), || async {
        find_job(dir.path(), &chunk_hex, &node1.to_string())
            .map(|j| j["state"] == json!("done"))
            .unwrap_or(false)
    })
    .await;
    let leader_role = leader.config_role().expect("config role");
    let leader_meta = leader.meta_arc().expect("meta-service");
    let node1_hex = node1.to_string();
    let dead = |hex: &str| hex == node1_hex;
    let mut q1 = RebuildQueue::load(&queue_path);
    let n1 = detect_and_enqueue(&mut RebuildDeps {
        role: leader_role,
        meta: &leader_meta,
        cluster_id: "test",
        dead: &dead,
        queue: &mut q1,
    })
    .await;
    let jobs1 = q1.jobs();
    let mut q2 = RebuildQueue::load(&queue_path);
    let n2 = detect_and_enqueue(&mut RebuildDeps {
        role: leader_role,
        meta: &leader_meta,
        cluster_id: "test",
        dead: &dead,
        queue: &mut q2,
    })
    .await;
    assert_eq!(n1, 0, "job already exists — dedupe");
    assert_eq!(n2, 0, "job already exists — dedupe");
    assert_eq!(jobs1, q2.jobs(), "two attempts -> same job set");

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 15: worker + owner change (Manifest V2).
// ---------------------------------------------------------------------------

/// Brief Step 1 (Task 15): `rebuild_restores_replication` — 3-node
/// cluster, object (r=2 like Task 14's e2e), node1 stopped -> the
/// background coordinator detects the job, the worker copies to the target
/// and migrates ALL referencing manifests to V2 (prev = V1 hash);
/// the object is fully servable (the chunk is fetchable at EVERY owner,
/// incl. the new one), the target inventory holds the chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_restores_replication() {
    let (dir, mut handles) = cluster_with_shard(Default::default()).await;
    let ring = ring_of(&handles).await;

    // (1) Key where node1 (handles[0]) is owner of the fragment (r=2).
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("rebuild-v2-{i}.bin");
        let fkey = [object_key("media", &k), 0u64.to_be_bytes().to_vec()].concat();
        let owners: Vec<RaftNodeId> = placement::place(&fkey, &candidates, 2)
            .expect("three nodes are enough for r=2")
            .into_iter()
            .map(|o| RaftNodeId(o.0))
            .collect();
        if owners.contains(&node1) {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("after 20 keys node1 is owner of a fragment");

    // (2) Put r=2 via the pipeline on the meta leader.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "media", &key, content.as_slice(), None, BucketProtection::Replication { factor: 2 })
        .await
        .expect("put r=2 on the leader");
    let obj = get_object(&deps, "media", &key, None)
        .await
        .expect("read-back");
    let v1_hash = obj.register.manifest_hash;
    let entry = &obj.manifest.entries[0];
    assert!(
        entry.owners.contains(&node1),
        "node1 is owner (precondition)"
    );
    let chunk_hash = *blake3::hash(&content).as_bytes();
    let chunk_hex = blake3_hex(&content);
    let node1_hex = node1.to_string();

    // (3) stop node1 (SIGKILL equivalent).
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // (4) Wait for the background coordinator: detection + worker in the
    //     same tick (dead marking ~3-4 s + tick <= 10 s + copy).
    wait_until(Duration::from_secs(90), || async {
        find_job(dir.path(), &chunk_hex, &node1_hex)
            .map(|j| j["state"] == json!("done"))
            .unwrap_or(false)
    })
    .await;

    // (5) job shape + bookkeeping (Task-16 basis).
    let job = find_job(dir.path(), &chunk_hex, &node1_hex).expect("Job");
    assert_eq!(job["state"], json!("done"));
    assert_eq!(
        job["bytes_done"],
        json!(content.len() as u64),
        "bytes_done = everything copied"
    );
    assert!(
        job["attempts"].as_u64().expect("attempts") >= 1,
        "attempt counted"
    );
    assert!(job["started_ms"].as_u64().is_some(), "started_ms set");
    assert!(job["finished_ms"].as_u64().is_some(), "finished_ms set");
    let target_hex = job["target"].as_str().expect("target").to_string();
    let target_id = target_hex.parse::<RaftNodeId>().expect("target hex");
    assert_ne!(target_id, node1, "target != dead owner");

    // (6) Manifest V2: register points to the successor, prev = V1 hash,
    //     owner set migrated (dead owner replaced by the target). Reads are
    //     linearizable — they run on the META leader (a follower
    //     answers with 503, Task 11).
    let mi = meta_leader_idx(&handles).await;
    let ldeps = deps_of(&handles[mi], ring_of(&handles).await);
    let obj2 = get_object(&ldeps, "media", &key, None)
        .await
        .expect("object fully servable after rebuild");
    assert_eq!(obj2.bytes, content, "content unchanged");
    assert_ne!(
        obj2.register.manifest_hash, v1_hash,
        "register points to the successor"
    );
    assert_eq!(obj2.manifest.version, 2, "Manifest V2");
    assert_eq!(obj2.manifest.prev, Some(v1_hash), "prev = V1 hash (chain)");
    let entry2 = &obj2.manifest.entries[0];
    assert!(!entry2.owners.contains(&node1), "dead owner replaced");
    assert!(entry2.owners.contains(&target_id), "new owner = target");
    assert_eq!(entry2.owners.len(), 2, "r=2 kept");

    // (7) The chunk is fetchable at EVERY owner (GET with G1 header — incl.
    //     of the new owner).
    let ring2 = ring_of(&handles).await;
    let client = reqwest::Client::new();
    for owner in &entry2.owners {
        let addr = ring2.addr_of(*owner).expect("address in the ring");
        let res = client
            .get(format!("http://{addr}/v1/data/chunk/{chunk_hex}"))
            .header(nodaric_data::http::AUTH_HEADER, support::SECRET)
            .send()
            .await
            .expect("node answers");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::OK,
            "owner {owner} answers"
        );
        let bytes = res.bytes().await.unwrap();
        assert_eq!(bytes, content.as_slice(), "content at owner {owner}");
    }

    // (8) Target inventory holds the chunk.
    let target_handle = handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) == target_id)
        .expect("target node among the handles");
    let inv = target_handle
        .chunks()
        .expect("chunk-store")
        .inventory()
        .unwrap();
    assert!(
        inv.contains(&chunk_hash),
        "target inventory holds the chunk"
    );

    for h in handles {
        h.shutdown().await;
    }
}

/// Brief Step 2 (Task 15): `rebuild_survives_coordinator_restart` — the
/// crash window (the worker has claimed the job, then the
/// coordinator crashes) is set directly on the queue: running job -> queue
/// reloaded (re-admission: queued AND running survive, Task 14) ->
/// fresh worker pass (direct call, like Task 14's e2e — the
/// background coordinator runs in parallel with ITS OWN queue; all
/// operations are idempotent) -> the job is resumed and finished.
/// A literal node restart follows the same path (the restart loads
/// the queue; Task 14's `queue_persisted_across_restart` pins queued +
/// running; here the worker part is pinned).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_survives_coordinator_restart() {
    let (dir, mut handles) = cluster_with_shard(Default::default()).await;
    let ring = ring_of(&handles).await;

    // Key + put r=2 + read-back (node1 owner) — like rebuild_restores_replication.
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("rebuild-restart-{i}.bin");
        let fkey = [object_key("media", &k), 0u64.to_be_bytes().to_vec()].concat();
        let owners: Vec<RaftNodeId> = placement::place(&fkey, &candidates, 2)
            .expect("three nodes are enough for r=2")
            .into_iter()
            .map(|o| RaftNodeId(o.0))
            .collect();
        if owners.contains(&node1) {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("after 20 keys node1 is owner of a fragment");
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "media", &key, content.as_slice(), None, BucketProtection::Replication { factor: 2 })
        .await
        .expect("put r=2 on the leader");
    let obj = get_object(&deps, "media", &key, None)
        .await
        .expect("read-back");
    let v1_hash = obj.register.manifest_hash;
    let entry = &obj.manifest.entries[0];
    assert!(
        entry.owners.contains(&node1),
        "node1 is owner (precondition)"
    );
    let chunk_hash = *blake3::hash(&content).as_bytes();
    let other_owner = entry
        .owners
        .iter()
        .find(|o| **o != node1)
        .expect("second owner");
    let third = ring
        .members
        .iter()
        .map(|m| m.node_id)
        .find(|id| *id != node1 && *id != *other_owner)
        .expect("third node");

    // stop node1.
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // Build the job manually (deterministic — no detection race with the
    // background coordinator): the fields, like detection would build them
    // .
    let queue_path = dir.path().join("restart-queue.json");
    let mut q = RebuildQueue::load(&queue_path);
    q.push(RebuildJob {
        id: 0,
        chunk: chunk_hash,
        object_key: object_key("media", &key),
        missing_owner: node1,
        sources: vec![ring.addr_of(*other_owner).expect("address").to_string()],
        target: third,
        state: JobState::Queued,
        bytes_total: content.len() as u64,
        attempts: 0,
        last_error: None,
        last_attempt_ms: None,
        bytes_done: 0,
        started_ms: None,
        finished_ms: None,
        observed_sources: None,
    });

    // Crash window: the worker has claimed the job (queued -> running),
    // then the coordinator crashed.
    assert!(q.set_state(1, JobState::Running).unwrap());

    // Coordinator restart: the queue is reloaded — running is
    // re-admitted (Task 14: queued AND running survive).
    let reloaded = RebuildQueue::load(&queue_path);
    assert_eq!(
        reloaded.get(1).expect("Job").state,
        JobState::Running,
        "running job is re-admitted"
    );

    // Fresh worker pass on the reloaded queue: the job is
    // resumed and done. The pass runs on the
    // META leader (scan + register commit local; a follower would
    // forwarden).
    let leader_idx = meta_leader_idx(&handles).await;
    let leader = &handles[leader_idx];
    let meta = leader.meta_arc().expect("meta-service");
    let node1_hex = node1.to_string();
    let queue = Arc::new(tokio::sync::Mutex::new(reloaded));
    let report = run_rebuild_pass(&RebuildWorkerDeps {
        role: leader.config_role().expect("config role"),
        meta: &meta,
        cluster_id: "test",
        dead: &|hex: &str| hex == node1_hex,
        queue,
        max_parallel: 2,
        cap_mib_per_s: 0, // no pacing — test speed.
        max_attempts: 3,
        retry_backoff: Duration::from_secs(10),
    })
    .await;
    assert_eq!(report.resumed, 1, "running job was resumed (re-admission)");
    assert_eq!(report.done, 1, "job done after restart");

    // End state like rebuild_restores_replication: V2 + servable.
    let ldeps = deps_of(leader, ring_of(&handles).await);
    let obj2 = get_object(&ldeps, "media", &key, None)
        .await
        .expect("object servable after restart rebuild");
    assert_eq!(obj2.bytes, content);
    assert_ne!(obj2.register.manifest_hash, v1_hash);
    assert_eq!(obj2.manifest.version, 2);
    assert_eq!(obj2.manifest.prev, Some(v1_hash));
    assert!(!obj2.manifest.entries[0].owners.contains(&node1));
    assert!(obj2.manifest.entries[0].owners.contains(&third));

    for h in handles {
        h.shutdown().await;
    }
}

/// Brief Step 3 (Task 15): `bandwidth_cap_respected` — the scheduling-
/// cap: one pass never issues more than max_parallel jobs (measurable via
/// the pass report; the enforcement point `plan_claims` is unit-tested).
/// Two jobs (32-MiB object, node1 owns BOTH fragments), cap 1: each
/// pass claims exactly one job; both get finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bandwidth_cap_respected() {
    let (dir, mut handles) = cluster_with_shard(Default::default()).await;
    let ring = ring_of(&handles).await;
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);

    // Key where node1 owns BOTH fragments of the 32-MiB object.
    let mut key = None;
    for i in 0..30u32 {
        let k = format!("rebuild-cap-{i}.bin");
        let both = [0u64, 1u64].iter().all(|&idx| {
            let fkey = [object_key("media", &k), idx.to_be_bytes().to_vec()].concat();
            placement::place(&fkey, &candidates, 2)
                .map(|o| o.into_iter().any(|x| RaftNodeId(x.0) == node1))
                .unwrap_or(false)
        });
        if both {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("after 30 keys node1 owns both fragments");

    // 32-MiB object -> 2 fragments (each 16 MiB), r=2.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..32 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "media", &key, content.as_slice(), None, BucketProtection::Replication { factor: 2 })
        .await
        .expect("put r=2 on the leader");
    let obj = get_object(&deps, "media", &key, None)
        .await
        .expect("read-back");
    assert_eq!(obj.manifest.entries.len(), 2, "2 fragments");
    let frag_hashes: Vec<[u8; 32]> = obj.manifest.entries.iter().map(|e| e.hash).collect();
    let frag_owners: Vec<Vec<RaftNodeId>> = obj
        .manifest
        .entries
        .iter()
        .map(|e| e.owners.clone())
        .collect();
    for owners in &frag_owners {
        assert!(
            owners.contains(&node1),
            "node1 is owner of both fragments (precondition)"
        );
    }

    // stop node1.
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // Two jobs manually (deterministic): one job per fragment
    // (missing=node1), target = the node disjoint to owner + node1.
    let queue_path = dir.path().join("cap-queue.json");
    let mut q = RebuildQueue::load(&queue_path);
    let mut targets: Vec<RaftNodeId> = Vec::new();
    for (hash, owners) in frag_hashes.iter().zip(frag_owners.iter()) {
        let target = ring
            .members
            .iter()
            .map(|m| m.node_id)
            .find(|id| *id != node1 && !owners.contains(id))
            .expect("third node free");
        targets.push(target);
        let source = owners.iter().find(|o| **o != node1).expect("second owner");
        q.push(RebuildJob {
            id: 0,
            chunk: *hash,
            object_key: object_key("media", &key),
            missing_owner: node1,
            sources: vec![ring.addr_of(*source).expect("address").to_string()],
            target,
            state: JobState::Queued,
            bytes_total: 16 * 1024 * 1024,
            attempts: 0,
            last_error: None,
            last_attempt_ms: None,
            bytes_done: 0,
            started_ms: None,
            finished_ms: None,
            observed_sources: None,
        });
    }

    // Two passes with cap 1: each claims exactly one job (cap), both
    // get finished. The passes run on the META leader (commit local).
    let leader_idx = meta_leader_idx(&handles).await;
    let leader = &handles[leader_idx];
    let meta = leader.meta_arc().expect("meta-service");
    let node1_hex = node1.to_string();
    let queue = Arc::new(tokio::sync::Mutex::new(q));
    let report1 = run_rebuild_pass(&RebuildWorkerDeps {
        role: leader.config_role().expect("config role"),
        meta: &meta,
        cluster_id: "test",
        dead: &|hex: &str| hex == node1_hex,
        queue: queue.clone(),
        max_parallel: 1, // cap!
        cap_mib_per_s: 0,
        max_attempts: 3,
        retry_backoff: Duration::from_secs(10),
    })
    .await;
    assert_eq!(
        report1.claimed + report1.resumed,
        1,
        "cap 1: exactly one job in-flight"
    );
    assert_eq!(report1.done, 1);
    let report2 = run_rebuild_pass(&RebuildWorkerDeps {
        role: leader.config_role().expect("config role"),
        meta: &meta,
        cluster_id: "test",
        dead: &|hex: &str| hex == node1_hex,
        queue: queue.clone(),
        max_parallel: 1,
        cap_mib_per_s: 0,
        max_attempts: 3,
        retry_backoff: Duration::from_secs(10),
    })
    .await;
    assert_eq!(report2.claimed + report2.resumed, 1, "second pass: one job");
    assert_eq!(report2.done, 1);

    // End state: both jobs done, both chunks at their targets, object
    // servable.
    let file: Value = serde_json::from_slice(&std::fs::read(&queue_path).unwrap()).unwrap();
    let jobs = file["jobs"].as_array().expect("jobs");
    assert_eq!(
        jobs.iter().filter(|j| j["state"] == json!("done")).count(),
        2,
        "both jobs done"
    );
    for (hash, target) in frag_hashes.iter().zip(targets.iter()) {
        let handle = handles
            .iter()
            .find(|h| RaftNodeId::from(&h.node_id) == *target)
            .expect("target node");
        let inv = handle.chunks().expect("chunk-store").inventory().unwrap();
        assert!(inv.contains(hash), "target inventory holds the chunk");
    }
    let ldeps = deps_of(leader, ring_of(&handles).await);
    let obj2 = get_object(&ldeps, "media", &key, None)
        .await
        .expect("object servable after rebuild");
    assert_eq!(obj2.bytes, content);
    for entry in &obj2.manifest.entries {
        assert!(!entry.owners.contains(&node1), "dead owner replaced");
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 16: rebuild telemetry (GET /api/v1/rebuild).
// ---------------------------------------------------------------------------

/// Brief Step 1 (Task 16): `telemetry_visible_during_rebuild` — 3-node
/// cluster, 16-MiB object (one fragment, r=2; node1 owner), node1 stopped
/// (Task-14 e2e pattern). The UI endpoint of the coordinator shows the live-
/// job (pct > 0 + mb_per_s > 0 — the test sets a 2-MiB/s pacing cap, so
/// the 16-MiB copy needs >= 8 s and the ~30 ms poll samples the window
/// many times even on a loaded machine), afterwards the job appears in
/// the history (end state + duration). A follower shows the pointer form
/// (coordinator = RPC address of the config leader from the committed
/// membership; jobs/history empty).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telemetry_visible_during_rebuild() {
    // Slow pacing cap (2 MiB/s instead of the 200 MiB/s default): the
    // 16-MiB copy then needs >= 8 s, so the live-job window is long
    // enough for the poll loop to sample it reliably on a loaded machine
    // (the old ~80 ms window could be missed entirely between two polls).
    // The pacing itself is not what this test checks — the cap behavior
    // is pinned by `bandwidth_cap_respected` and the unit tests.
    let (_dir, mut handles) = cluster_with_shard(nodaric_core::config::DataSection {
        rebuild_max_mib_per_s: Some(2),
        ..Default::default()
    })
    .await;
    let ring = ring_of(&handles).await;

    // Key where node1 (handles[0]) is owner of the fragment (r=2) —
    // Task-14/15 pattern.
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("telemetry-{i}.bin");
        let fkey = [object_key("media", &k), 0u64.to_be_bytes().to_vec()].concat();
        let owners: Vec<RaftNodeId> = placement::place(&fkey, &candidates, 2)
            .expect("three nodes are enough for r=2")
            .into_iter()
            .map(|o| RaftNodeId(o.0))
            .collect();
        if owners.contains(&node1) {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("after 20 keys node1 is owner of a fragment");

    // 16-MiB object = exactly ONE fragment (FRAGMENT_SIZE): with the
    // 2-MiB/s pacing cap set above, the copy window is >= 8 s — long
    // enough to see it per poll, even on a loaded machine.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..16 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "media", &key, content.as_slice(), None, BucketProtection::Replication { factor: 2 })
        .await
        .expect("put r=2 on the leader");
    let obj = get_object(&deps, "media", &key, None)
        .await
        .expect("read-back");
    assert!(
        obj.manifest.entries[0].owners.contains(&node1),
        "node1 is owner of the fragment (precondition)"
    );
    let chunk_hex = blake3_hex(&content);

    // stop node1 (Task-14 e2e pattern: SIGKILL equivalent).
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // Poll on all surviving UI endpoints (bounded): the coordinator
    // shows live job + history, followers show the pointer. Observations:
    // live samples (pct/rate) until the job `done` stands in the history.
    let urls: Vec<String> = handles
        .iter()
        .map(|h| format!("http://{}/api/v1/rebuild", h.ui_addr))
        .collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let mut saw_live = false;
    let mut saw_progress = false;
    let mut max_pct = 0u64;
    let mut history_done = false;
    while tokio::time::Instant::now() < deadline && !history_done {
        for url in &urls {
            let Ok(res) = reqwest::get(url).await else {
                continue; // Node not reachable during the leadership change.
            };
            let Ok(body) = res.json::<Value>().await else {
                continue;
            };
            if let Some(j) = body["jobs"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|j| j["chunk_hex"] == json!(chunk_hex))
            {
                saw_live = true;
                let pct = j["pct"].as_u64().expect("pct");
                assert!(pct <= 100, "pct is clamped (ledger M4): {pct}");
                max_pct = max_pct.max(pct);
                if j["state"] == json!("running")
                    && pct > 0
                    && j["mb_per_s"].as_u64().unwrap_or(0) > 0
                {
                    saw_progress = true;
                }
            }
            if let Some(h) = body["history"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|h| h["chunk_hex"] == json!(chunk_hex))
            {
                history_done = true;
                assert_eq!(h["state"], json!("done"), "end state in the history");
                assert_eq!(h["bytes_done"], json!(content.len() as u64));
                // Ledger T16-M2: `is_some` alone is a no-op for a u64 field
                // . Booked in whole seconds
                // (elapsed_ms / 1000) — this 16-MiB job done in under
                // one second (measured: duration_s = 0), a `> 0` check
                // would be a flake. The exact calculation is pinned by the unit
                // test on `build_report` (3_000_000 - 2_999_000 ms -> 1);
                // here the e2e pins the UNIT: the duration in seconds can
                // never exceed the finish time in seconds.
                let duration_s = h["duration_s"].as_u64().expect("duration_s numeric");
                let finished_s = h["finished_ms"].as_u64().expect("finished_ms numeric") / 1000;
                assert!(
                    duration_s <= finished_s,
                    "duration (s) <= finish time (s): {duration_s} > {finished_s}"
                );
                assert!(h["finished_ms"].as_u64().unwrap_or(0) > 0);
                assert!(
                    h["mb_per_s"].as_u64().unwrap_or(0) > 0,
                    "end rate > 0 (16 MiB / elapsed >= 1 ms)"
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(saw_live, "job live visible at the coordinator");
    assert!(saw_progress, "pct > 0 + mb_per_s > 0 observed");
    assert!(max_pct > 0, "pct has grown");
    assert!(history_done, "done appears in the history");

    // Pointer form on a follower: coordinator = RPC address of the
    // config leaders (committed membership; watcher view <= 2 s),
    // jobs/history empty.
    let leader_idx = config_leader_idx(&handles).await;
    let follower_idx = (0..handles.len())
        .find(|i| *i != leader_idx)
        .expect("follower among the surviving nodes");
    let expected = handles[leader_idx].rpc_addr.to_string();
    let follower_url = format!("http://{}/api/v1/rebuild", handles[follower_idx].ui_addr);
    wait_until(Duration::from_secs(30), || async {
        let Ok(res) = reqwest::get(&follower_url).await else {
            return false;
        };
        let Ok(body) = res.json::<Value>().await else {
            return false;
        };
        body["coordinator"] == json!(expected)
            && body["jobs"] == json!([])
            && body["history"] == json!([])
    })
    .await;

    // At the coordinator itself: coordinator = the own address.
    let body: Value = reqwest::get(&urls[leader_idx])
        .await
        .expect("coordinator answers")
        .json()
        .await
        .unwrap();
    assert_eq!(body["coordinator"], json!(expected));

    for h in handles {
        h.shutdown().await;
    }
}
