//! Plan 3, Task 5: the object write pipeline on a real 3-node-
//! cluster (in-process). Covered:
//!
//! - single-part put (100 KiB) -> read via manifest + chunk owners with
//!   identical bytes; register row exists in the meta SM (raw
//!   leader scan) with size/etag/manifest_hash; ETag = MD5 of the content.
//! - multi-chunk (40 MiB -> 3 fragments, r=3): owner sets per fragment
//!   disjoint, GET via every owner, manifest sorted by offset.
//! - 503 path: one data node stopped -> ReplicaUnavailable, NO
//!   register commit (object missing afterwards); the accepted fragment
//!   STAYS behind (abandon — orphan GC Task 7).
//!
//! Plan 3, Task 6: the delete pipeline (register-only, ledger H1):
//!
//! - put -> delete -> get 404; register row gone (raw leader scan);
//!   fragment + manifest chunks STAY until the orphan GC (Task 7)
//!   — the content-addressed store shares content without refcount, a
//!   blind chunk DELETE could damage foreign living objects.
//! - delete of a missing object -> Ok(false), no side effect.
//!
//! Plan 3, Task 7: the orphan sweep (coordinator at the config leader):
//!
//! - a chunk placed directly via route (NO register) is collected with
//!   Grace=0 collected;
//! - the chunks of a real object survive the sweep (register +
//!   manifest reference them);
//! - the chunks of a freed object (T6 delegation) are reclaimed;
//! - a second sweep is idempotent.
//!
//! Plan 5, Task 5: the GC freezer escalation — a permanently lost
//! manifest breaks every pass fail-closed (cause `manifest_missing`,
//! no deletion), and the leader status shows the counter as
//! `gc_health`.
//!
//! Pattern: T9/T10-e2e (boot + manual shard seed via config leader).

mod support;

use std::time::Duration;

use futures::StreamExt;
use md5::{Digest, Md5};
use nodaric_config::{BucketProtection, ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_data::write::{
    delete_object, get_object, get_object_stream, head_object, put_object, DeleteError, ReadError,
    RingInfo, RingMember, WriteDeps, WriteError, DEFAULT_REPLICATION, FRAGMENT_SIZE,
};
use nodaric_meta::gc_chunks::{orphan_sweep, GcAbortCause, SweepDeps, UPLOAD_SWEEP_AGE};
use nodaric_meta::{manifest_bytes, meta_group_key, parse_register};
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, status, wait_until};

// ---------------------------------------------------------------------------
// Cluster helpers (pattern meta_e2e: boot_3 + manual shard seed).
// ---------------------------------------------------------------------------

/// Three [raft] nodes with one shard over the whole keyspace on all
/// three — deterministic base for the pipeline tests.
async fn cluster_with_shard() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "d1"),
        plan_node(dir.path(), "d2"),
        plan_node(dir.path(), "d3"),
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
/// runtime source: `ConfigRole::local_shard_map()` (same map the
/// watcher syncs to the MetaService). cluster_id = [cluster]-id ("test").
async fn ring_of(handles: &[NodeHandle]) -> RingInfo {
    let role = handles[0].config_role().expect("config role");
    let map = role.local_shard_map().await;
    let members: Vec<RingMember> = map
        .members
        .values()
        .map(|w| RingMember {
            node_id: w.node_id.parse::<RaftNodeId>().expect("node id as hex"),
            // public_key LITERALLY from PeerWire: base64, not hex
            // (Ledger M1, Task-3 handover) — keyspace_token gets it
            // unchanged.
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

/// WriteDeps of a node (test seams `meta_arc`/`chunks`, Task 5).
fn deps_of(h: &NodeHandle, ring: RingInfo) -> WriteDeps {
    WriteDeps {
        meta: h.meta_arc().expect("meta-service"),
        data: h.chunks().expect("chunk-store"),
        ring,
    }
}

/// Index of the node whose local meta group leads the seeded shard —
/// put_object writes via the local group handle (T9 pattern), the
/// follower path (forwarding) is a follow-up task (report).
async fn meta_leader_idx(handles: &[NodeHandle]) -> usize {
    let gid = group_id_for_range(b"");
    let found = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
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
                sink.store(i, std::sync::atomic::Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    found.load(std::sync::atomic::Ordering::SeqCst)
}

/// Node of an owner (for the direct GETs).
fn handle_of(handles: &[NodeHandle], id: RaftNodeId) -> &NodeHandle {
    handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) == id)
        .expect("owner is a cluster node")
}

/// Direct chunk GET at a node (G1 header like the data routes).
async fn chunk_get(h: &NodeHandle, hex: &str) -> Vec<u8> {
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/data/chunk/{hex}", h.rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 200, "chunk {hex} at {}", h.rpc_addr);
    res.bytes().await.unwrap().to_vec()
}

/// Direct chunk POST at a node (G1 header) — stores a chunk WITHOUT
/// register (orphan simulator for Task 7: a chunk placed directly via route
/// has no register referencing it).
async fn chunk_post(h: &NodeHandle, hex: &str, content: &[u8]) {
    let res = reqwest::Client::new()
        .post(format!(
            "http://{}/v1/data/chunk/{hex}?size={}",
            h.rpc_addr,
            content.len()
        ))
        .header("x-nodar-raft", support::SECRET)
        .body(content.to_vec())
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 200, "chunk {hex} at {}", h.rpc_addr);
}

/// BLAKE3 hex of a content (storage key of the fragments).
fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes)
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Expected ETag: MD5 hex of the entire content (S3 single-part rule).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    let out: [u8; 16] = h.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------------------
// step 1: single-part object.
// ---------------------------------------------------------------------------

/// Brief Step 1: put_object 100 KiB -> GET via manifest/owners delivers
/// identical bytes; register row exists with size/etag/manifest_hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_object_small_and_get_over_owners() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    let put = put_object(
        &deps,
        "media",
        "dir/hello.txt",
        content.as_slice(),
        Some("text/plain".into()),
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put succeeds on the leader");
    assert_eq!(put.size, content.len() as u64);
    assert_eq!(put.etag, md5_hex(&content), "ETag = MD5 of the content");
    assert!(put.version >= 1, "version = log index: {}", put.version);

    // Read back: manifest -> fragments via the owners.
    let obj = get_object(&deps, "media", "dir/hello.txt", None)
        .await
        .expect("read-back");
    assert_eq!(obj.bytes, content, "identical bytes");
    assert_eq!(obj.register.size, content.len() as u64);
    assert_eq!(obj.register.etag, put.etag);
    assert_eq!(
        obj.register.manifest_hash,
        *blake3::hash(&manifest_bytes(&obj.manifest)).as_bytes(),
        "manifest_hash = BLAKE3 of the canonical manifest bytes"
    );
    assert_eq!(obj.manifest.version, 1);
    assert_eq!(obj.manifest.prev, None);
    assert_eq!(obj.manifest.entries.len(), 1);
    let e = &obj.manifest.entries[0];
    assert_eq!((e.offset, e.len), (0, content.len() as u64));
    assert_eq!(e.hash, *blake3::hash(&content).as_bytes());
    assert_eq!(e.owners.len(), DEFAULT_REPLICATION);
    // r=3 on 3 nodes: every owner holds the fragment.
    let mut distinct = std::collections::HashSet::new();
    for o in &e.owners {
        assert!(distinct.insert(*o), "owner set disjoint");
    }
    let hex = blake3_hex(&content);
    for owner in &e.owners {
        assert_eq!(
            chunk_get(handle_of(&handles, *owner), &hex).await,
            content,
            "GET via owner {} identical",
            owner
        );
    }

    // Register row lies TRULY in the meta SM (raw leader scan, T9/T10-
    // pattern) — not only visible via the read helper.
    let gkey = meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", handles[li].rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .query(&[
            ("prefix", "media\u{0}".to_string()),
            ("limit", "10".to_string()),
        ])
        .send()
        .await
        .expect("leader-list answers");
    assert_eq!(
        res.status(),
        200,
        "leader scan at the leader {}",
        handles[li].rpc_addr
    );
    let body: Value = res.json().await.unwrap();
    let hits = body["entries"].as_array().expect("entries");
    assert_eq!(hits.len(), 1, "exactly one row under the prefix");
    assert_eq!(hits[0]["key"], "media\u{0}dir/hello.txt");
    let register =
        parse_register(hits[0]["value"].as_str().unwrap().as_bytes()).expect("parse register row");
    assert_eq!(register, obj.register);
    assert_eq!(register.content_type.as_deref(), Some("text/plain"));
    assert!(register.mtime_ms > 0);

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// step 2: multi-chunk (40 MiB -> 3 fragments).
// ---------------------------------------------------------------------------

/// Brief Step 2: 40 MiB -> 3 fragments, each owner set disjoint, GET via
/// every owner, manifest list sorted by offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_object_multi_chunk_replicates_all_r() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    let size = 40 * 1024 * 1024;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let put = put_object(
        &deps,
        "media",
        "large.bin",
        content.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put 40 MiB");
    assert_eq!(put.size, size as u64);
    assert_eq!(put.etag, md5_hex(&content), "ETag over the whole stream");

    let obj = get_object(&deps, "media", "large.bin", None)
        .await
        .expect("read-back");
    assert_eq!(obj.bytes, content, "complete roundtrip");
    assert_eq!(obj.manifest.entries.len(), 3, "40 MiB -> 3 fragments");

    // Manifest sorted by offset; gapless over the total size;
    // Owner sets per fragment disjoint (place invariant len==r).
    let mut expect_offset = 0u64;
    for (i, e) in obj.manifest.entries.iter().enumerate() {
        assert_eq!(e.offset, expect_offset, "manifest sorted by offset");
        let want = if i < 2 {
            FRAGMENT_SIZE as u64
        } else {
            (size - 2 * FRAGMENT_SIZE) as u64
        };
        assert_eq!(e.len, want, "fragment {i} length");
        assert_eq!(e.owners.len(), DEFAULT_REPLICATION, "r owners per fragment");
        let mut seen = std::collections::HashSet::new();
        for o in &e.owners {
            assert!(seen.insert(*o), "owner set {i} disjoint");
        }
        expect_offset += e.len;
    }
    assert_eq!(expect_offset, size as u64);

    // GET via every owner of every fragment: identical bytes.
    for (i, e) in obj.manifest.entries.iter().enumerate() {
        let slice = &content[e.offset as usize..(e.offset + e.len) as usize];
        let hex = blake3_hex(slice);
        for owner in &e.owners {
            assert_eq!(
                chunk_get(handle_of(&handles, *owner), &hex).await,
                slice,
                "fragment {i} via owner {owner}"
            );
        }
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// Task 9 (streaming contract): the read pipeline yields fragment-sized
/// chunks — a 40-MiB object (3 fragments) streams as exactly 3 chunks,
/// each <= FRAGMENT_SIZE (the whole object is never concatenated inside
/// the pipeline); the concatenation stays byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_object_stream_is_fragment_bounded() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    let size = 40 * 1024 * 1024;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "media",
        "stream.bin",
        content.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put 40 MiB");

    let register = head_object(&deps, "media", "stream.bin")
        .await
        .expect("register row");
    let stream = get_object_stream(&deps, register, None)
        .await
        .expect("stream read");
    assert_eq!(stream.register.size, size as u64);
    assert_eq!(stream.range, None, "whole content");
    let mut chunks = stream.chunks;
    let mut all = Vec::new();
    let mut count = 0;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.expect("fragment fetch");
        assert!(
            chunk.len() <= FRAGMENT_SIZE,
            "chunk {count} bounded by the fragment size"
        );
        all.extend_from_slice(&chunk);
        count += 1;
    }
    assert_eq!(count, 3, "one chunk per fragment (3 fragments)");
    assert_eq!(all, content, "streaming download stays byte-identical");

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Step 3: 503 path — one data node dead.
// ---------------------------------------------------------------------------

/// Brief Step 3: one data node stopped -> ReplicaUnavailable, NO
/// register commit (object missing afterwards).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_object_503_when_replica_down() {
    let (_dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;

    // One data node falls out (every node is a data node). The
    // config membership stays (member removal is T15) —
    // the ring keeps naming the dead node, place() picks it.
    let dead = handles.remove(2);
    dead.shutdown().await;

    // Any living node: the data replication fails BEFORE the
    // meta commit — the leadership role is irrelevant here.
    let deps = deps_of(&handles[0], ring.clone());
    let content = b"503-test content".to_vec();
    let err = put_object(
        &deps,
        "media",
        "broken.bin",
        content.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect_err("dead data node -> error");
    assert!(
        matches!(err, WriteError::ReplicaUnavailable(_)),
        "expected ReplicaUnavailable, got: {err:?}"
    );

    // NO register commit: the object is missing afterwards (brief criterion). The
    // read runs at the leader of the remaining two nodes (follow boundary of the
    // library: a follow answers with ReadError::Meta — module doc).
    let li = meta_leader_idx(&handles).await;
    let read_deps = deps_of(&handles[li], ring.clone());
    let err = get_object(&read_deps, "media", "broken.bin", None)
        .await
        .expect_err("object missing after failed put");
    assert!(
        matches!(err, ReadError::NotFound(_)),
        "register row missing: {err:?}"
    );

    // Abandon semantics (controller ruling Task 5): the failed put
    // deleted no chunks. The remaining two owners have accepted the
    // fragment and keep it — the orphan GC (Task 7)
    // reclaims it only after the deadline (no DELETE in the error path, because the
    // store is content-addressed and a sibling object could reference the same chunk
    // .
    let hex = blake3_hex(&content);
    for h in &handles {
        assert_eq!(
            chunk_get(h, &hex).await,
            content,
            "stored fragment stays on {}",
            h.rpc_addr
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 6: delete pipeline (register-only; chunks delegated to Task 7 GC).
// ---------------------------------------------------------------------------

/// Raw scan of the object group at the leader (T9/T10 pattern like the put test):
/// all rows under `prefix` in the G1-header request.
async fn scan_rows(h: &NodeHandle, prefix: &str) -> Vec<Value> {
    let gkey = meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", h.rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .query(&[("prefix", prefix.to_string()), ("limit", "10".to_string())])
        .send()
        .await
        .expect("leader-list answers");
    assert_eq!(
        res.status(),
        200,
        "leader scan at the leader {}",
        h.rpc_addr
    );
    let body: Value = res.json().await.unwrap();
    body["entries"].as_array().cloned().unwrap_or_default()
}

/// Inventory of a node (Task-2 route, G1 header): sorted hex hashes.
async fn inventory_of(h: &NodeHandle) -> Vec<String> {
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/data/inventory", h.rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 200, "inventory at {}", h.rpc_addr);
    res.json::<Value>()
        .await
        .unwrap()
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_str().expect("hex string").to_string())
        .collect()
}

/// Brief Step 1, adapted to the delete rule (ledger H1): put -> delete ->
/// get 404. The rule is REGISTER-ONLY: the store is content-addressed,
/// fragment and manifest chunks are NOT blindly deleted here (a
/// sibling object can reference the same content); the orphan GC
/// (Task 7) reclaims them via reference scan + grace — hence the test name:
/// the register goes away, the chunks STAY for the GC. Therefore:
/// register row gone (raw leader scan), get_object -> NotFound, and
/// fragment + manifest chunk stay at the owners until the GC
/// (r=3 on three nodes: every chunk lies on every node). The
/// reclamation itself pins `orphan_chunk_gc_collects_unreferenced`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_object_removes_register_keeps_chunks_for_gc() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "media",
        "dir/delete-me.txt",
        content.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put on the leader");

    // State before the delete: for the delegation asserts (manifest hash).
    let before = get_object(&deps, "media", "dir/delete-me.txt", None)
        .await
        .expect("read before the delete");
    assert_eq!(before.bytes, content);

    // Delete: the object existed -> true.
    assert!(
        delete_object(&deps, "media", "dir/delete-me.txt")
            .await
            .expect("delete on the leader"),
        "existierte = true"
    );

    // read-after-delete: register gone = truth (get -> NotFound).
    let err = get_object(&deps, "media", "dir/delete-me.txt", None)
        .await
        .expect_err("object gone after delete");
    assert!(matches!(err, ReadError::NotFound(_)), "{err:?}");

    // Register row is TRULY no longer in the meta SM (raw leader scan).
    let rows = scan_rows(&handles[li], "media\u{0}").await;
    assert!(rows.is_empty(), "register row gone: {rows:?}");

    // Delegation rule (H1): fragment + manifest chunk stay until the
    // Task-7 GC — delete did not touch any chunk route.
    let frag_hex = blake3_hex(&content);
    let manifest_hex = blake3_hex(&manifest_bytes(&before.manifest));
    assert_eq!(
        manifest_hex,
        before
            .register
            .manifest_hash
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>(),
        "manifest_hash = BLAKE3 of the canonical bytes"
    );
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            inv.contains(&frag_hex),
            "fragment lies on {} until the GC",
            h.rpc_addr
        );
        assert!(
            inv.contains(&manifest_hex),
            "manifest lies on {} until the GC",
            h.rpc_addr
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// Brief Step 2: delete of a missing object -> Ok(false), no
/// side effect: no register row, get -> NotFound; the delete is
/// idempotent. NUL at the edge (T9 rule) is rejected before routing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_missing_returns_false() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // missing object: false, no error.
    assert!(
        !delete_object(&deps, "media", "does-not-exist.txt")
            .await
            .expect("delete of missing objects is not an error"),
        "existierte = false"
    );

    // No side effect: no row in the SM, get -> NotFound.
    assert!(scan_rows(&handles[li], "media\u{0}").await.is_empty());
    let err = get_object(&deps, "media", "does-not-exist.txt", None)
        .await
        .expect_err("object still missing");
    assert!(matches!(err, ReadError::NotFound(_)), "{err:?}");

    // idempotent: second delete also false, no commit in between.
    assert!(!delete_object(&deps, "media", "does-not-exist.txt")
        .await
        .expect("second delete"));
    assert!(scan_rows(&handles[li], "media\u{0}").await.is_empty());

    // NUL at the API edge (T9 rule): rejected before anything runs.
    let err = delete_object(&deps, "med\0ien", "x").await.unwrap_err();
    assert!(matches!(err, DeleteError::InvalidKey), "{err:?}");

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 7: orphan GC (coordinator at the config leader).
// ---------------------------------------------------------------------------

/// Brief Step 2: a chunk placed directly via route (NO register) is
/// collected with grace=0 (test seam); the chunks of a real object
/// survive the sweep (register + manifest reference them); the chunks
/// of a freed object (T6 delegation: register gone) are reclaimed;
/// the real object is still fully readable afterwards; a second
/// sweep is idempotent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_chunk_gc_collects_unreferenced() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // (1) Orphan: place directly via route on ALL nodes — no register.
    let orphan = b"orphan-chunk-without-register".to_vec();
    let orphan_hex = blake3_hex(&orphan);
    for h in &handles {
        chunk_post(h, &orphan_hex, &orphan).await;
    }

    // (2) Real object: stays intact (register + manifest reference).
    let real: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "media",
        "alive.txt",
        real.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put");
    let real_obj = get_object(&deps, "media", "alive.txt", None)
        .await
        .expect("read of the real object");
    let real_frag_hex = blake3_hex(&real);
    let real_manifest_hex = blake3_hex(&manifest_bytes(&real_obj.manifest));

    // (3) Freed object: put + delete -> its chunks become orphans (T6).
    let freed = b"freed-object-own-content".to_vec();
    put_object(
        &deps,
        "media",
        "freed.txt",
        freed.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put freed");
    let freed_obj = get_object(&deps, "media", "freed.txt", None)
        .await
        .expect("read freed before delete");
    let freed_frag_hex = blake3_hex(&freed);
    let freed_manifest_hex = blake3_hex(&manifest_bytes(&freed_obj.manifest));
    assert!(
        delete_object(&deps, "media", "freed.txt")
            .await
            .expect("delete freed"),
        "freed existierte"
    );

    // Before the sweep: everything is placed (r=3 on three nodes: every chunk
    // everywhere — also the orphan, which was placed directly on every node).
    for h in &handles {
        let inv = inventory_of(h).await;
        for hex in [
            &orphan_hex,
            &real_frag_hex,
            &real_manifest_hex,
            &freed_frag_hex,
            &freed_manifest_hex,
        ] {
            assert!(
                inv.contains(hex),
                "before the sweep {hex} lies on {}",
                h.rpc_addr
            );
        }
    }

    // (4) Sweep with grace=0 (test seam) — on the node with leadership
    // of the object group (the local scan path of the sweep).
    let sweep = || async {
        orphan_sweep(&SweepDeps {
            role: handles[li].config_role().expect("config role"),
            meta: &handles[li].meta_arc().expect("meta-service"),
            grace: Duration::ZERO,
            upload_sweep_age: UPLOAD_SWEEP_AGE,
            on_session_reaped: None,
        })
        .await
    };
    let rep = sweep().await;

    // Bookkeeping: 3 nodes x (orphan + freed fragment + freed manifest)
    // deleted; 2 referenced chunks per node stay; one register scanned.
    assert_eq!(rep.deleted, 9, "3 nodes x 3 orphan chunks");
    assert!(rep.bytes_freed > 0, "bytes_freed from the stats");
    assert_eq!(rep.kept_referenced, 6, "2 referenced chunks x 3 nodes");
    assert_eq!(rep.kept_fresh, 0, "grace 0: nothing stays fresh");
    assert_eq!(
        rep.registers_scanned, 1,
        "only the real object has a register"
    );
    assert_eq!(rep.session_rows, 0, "no upload sessions");
    assert_eq!(rep.unparsed_rows, 0, "no foreign row shapes");

    // File truth: orphan + freed chunks gone everywhere; the real object
    // stays on every node.
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            !inv.contains(&orphan_hex),
            "orphan gone from {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&freed_frag_hex),
            "freed fragment gone from {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&freed_manifest_hex),
            "freed manifest gone from {}",
            h.rpc_addr
        );
        assert!(
            inv.contains(&real_frag_hex),
            "real fragment stays on {}",
            h.rpc_addr
        );
        assert!(
            inv.contains(&real_manifest_hex),
            "real manifest stays on {}",
            h.rpc_addr
        );
    }

    // (5) The real object is still fully readable.
    let after = get_object(&deps, "media", "alive.txt", None)
        .await
        .expect("read after the sweep");
    assert_eq!(after.bytes, real, "identical bytes after the sweep");

    // (6) Second sweep: idempotent — nothing left over is an orphan.
    let rep2 = sweep().await;
    assert_eq!(rep2.deleted, 0, "idempotent: nothing left over to collect");
    assert_eq!(rep2.kept_referenced, 6);
    assert_eq!(rep2.registers_scanned, 1);

    for h in handles {
        h.shutdown().await;
    }
}

/// Plan 5, Task 4 (class 4): ownership reclamation in the sweep. A copy
/// of a REFERENCED fragment on a node the entry does not
/// list (simulated: placed directly via route — like the residues of a
/// replaced/removed node, which still runs as a committed member
/// ), is collected under the safety rule: the
/// owner carries the copy in the same pass (verified carrier), the
/// owner copy stays, the owner-less manifest (read PATH probes all
/// nodes) also survives, the object stays fully readable.
/// Safety counter piece (owner set only dead -> no deletion) is the
/// gc_chunks unit test `safety_without_verified_carrier_no_delete`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership_gc_reclaims_non_owner_copy() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // (1) Object with r=1: the fragment entry lists exactly ONE owner —
    //     all other nodes are non-owner candidates.
    let content: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "media", "class4.txt", content.as_slice(), None, BucketProtection::Replication { factor: 1 })
        .await
        .expect("put r=1");
    let obj = get_object(&deps, "media", "class4.txt", None)
        .await
        .expect("read before the sweep");
    let frag_hex = blake3_hex(&content);
    let manifest_hex = blake3_hex(&manifest_bytes(&obj.manifest));
    let frag_owner_id = obj.manifest.entries[0].owners[0];
    let frag_owner = handle_of(&handles, frag_owner_id);
    // The simulated "removed/replaced" node: committed member,
    // but no owner of the entry.
    let stale = handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) != frag_owner_id)
        .expect("second cluster node");

    // (2) Residues on `stale`: fragment AND manifest copy directly via
    //     route (the entry does not list `stale`).
    chunk_post(stale, &frag_hex, &content).await;
    chunk_post(stale, &manifest_hex, &manifest_bytes(&obj.manifest)).await;
    assert!(inventory_of(stale).await.contains(&frag_hex));

    // (3) Sweep with grace=0 (test seam like the Task-7 e2e).
    let sweep = || async {
        orphan_sweep(&SweepDeps {
            role: handles[li].config_role().expect("config role"),
            meta: &handles[li].meta_arc().expect("meta-service"),
            grace: Duration::ZERO,
            upload_sweep_age: UPLOAD_SWEEP_AGE,
            on_session_reaped: None,
        })
        .await
    };
    let rep = sweep().await;

    // Bookkeeping: exactly ONE ownership reclamation (fragment copy on
    // stale); the orphan path finds nothing in this fresh cluster.
    assert_eq!(
        rep.ownership_reclaimed, 1,
        "non-owner fragment copy collected"
    );
    assert_eq!(rep.deleted, 1, "no orphans in this cluster");

    // File truth: the fragment copy is gone from `stale`; the owner
    // carries it on; the owner-less manifest survives on `stale`.
    let inv_stale = inventory_of(stale).await;
    assert!(
        !inv_stale.contains(&frag_hex),
        "non-owner copy collected from {}",
        stale.rpc_addr
    );
    assert!(
        inv_stale.contains(&manifest_hex),
        "owner-less manifest survives on {} (read PATH probes all nodes)",
        stale.rpc_addr
    );
    assert!(
        inventory_of(frag_owner).await.contains(&frag_hex),
        "owner copy stays on {}",
        frag_owner.rpc_addr
    );

    // The object stays fully readable (byte-identical).
    let after = get_object(&deps, "media", "class4.txt", None)
        .await
        .expect("read after the sweep");
    assert_eq!(after.bytes, content, "identical bytes after the sweep");

    // (4) Idempotent: a second sweep finds nothing more.
    let rep2 = sweep().await;
    assert_eq!(rep2.ownership_reclaimed, 0, "idempotent");
    assert_eq!(rep2.deleted, 0, "idempotent");

    for h in handles {
        h.shutdown().await;
    }
}

/// Direct chunk DELETE at a node (G1 header; `?max_age_ms=0` =
/// without grace) — freezer simulator for Task 5: deletes the manifest of a
/// live register from one carrier.
async fn chunk_delete(h: &NodeHandle, hex: &str) {
    let res = reqwest::Client::new()
        .delete(format!(
            "http://{}/v1/data/chunk/{hex}?max_age_ms=0",
            h.rpc_addr
        ))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("node answers");
    assert_eq!(res.status(), 200, "chunk {hex} at {}", h.rpc_addr);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["deleted"], json!(true), "chunk {hex} deleted");
}

/// Plan 5, Task 5: GC freezer escalation. A register whose manifest
/// is missing at ALL data nodes (freezer), breaks every pass fail-closed
/// — zero deletions, cause class `manifest_missing`. The sweep-
/// loop of the config leader folds the aborts into the health state,
/// which `GET /v1/status` shows as `gc_health` (operator view for
/// the earlier silent warn loop, Plan-3-T7-M1; no alerting).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn freezer_escalation_in_status_field() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // Config leader: the sweep loop (and thus gc_health) lives there
    // (pattern meta_leader_idx: AsyncFn-Sink).
    let found = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
    let sink = found.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            if status(h).await["config_leader"] == json!(h.node_id.to_string()) {
                sink.store(i, std::sync::atomic::Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    let leader_idx = found.load(std::sync::atomic::Ordering::SeqCst);
    assert_ne!(leader_idx, usize::MAX, "config leader found");
    let leader = &handles[leader_idx];

    // (1) Status shape in the healthy state: the field exists, state
    //     healthy and the loop has already finished one pass successfully.
    wait_until(Duration::from_secs(15), || async {
        let s = status(leader).await;
        s["gc_health"]["state"] == json!("healthy") && s["gc_health"]["last_success_ms"].is_u64()
    })
    .await;

    // (2) Freezer: object with r=3, then delete the manifest chunk on ALL
    //     nodes — the register stays (fail-closed case).
    let content: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "media",
        "freezer.txt",
        content.as_slice(),
        None,
        BucketProtection::Replication {
            factor: DEFAULT_REPLICATION as u16,
        },
    )
    .await
    .expect("put");
    let obj = get_object(&deps, "media", "freezer.txt", None)
        .await
        .expect("read");
    let manifest_hex = blake3_hex(&manifest_bytes(&obj.manifest));
    for h in &handles {
        chunk_delete(h, &manifest_hex).await;
    }

    // (3) Manual sweep: the pass breaks with the cause class
    //     manifest_missing — NO deletion (fail-closed), the
    //     error names the hash.
    let rep = orphan_sweep(&SweepDeps {
        role: handles[li].config_role().expect("config role"),
        meta: &handles[li].meta_arc().expect("meta-service"),
        grace: Duration::ZERO,
        upload_sweep_age: UPLOAD_SWEEP_AGE,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep.deleted, 0, "fail-closed: no abort with deletions");
    let abort = rep.aborted.expect("pass aborted (freezer)");
    assert_eq!(abort.cause, GcAbortCause::ManifestMissing);
    assert!(
        abort.error.contains(&manifest_hex),
        "error names the hash: {}",
        abort.error
    );

    // (4) Loop wiring: the next sweep tick of the leader breaks
    //     the same way and folds it into gc_health — the counter becomes
    //     visible in the status. (The frozen threshold itself is the
    //     gc_chunks-Unit-Test `gc_health_frozen_schwelle`.)
    wait_until(Duration::from_secs(35), || async {
        let s = status(leader).await;
        s["gc_health"]["consecutive_failures"]["manifest_missing"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    })
    .await;

    for h in handles {
        h.shutdown().await;
    }
}
