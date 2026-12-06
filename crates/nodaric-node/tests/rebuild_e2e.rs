//! Plan 3, Task 14: Rebuild-Erkennung + persistierte Job-Queue.
//!
//! - `rebuild_detects_killed_node`: 3-Knoten-Cluster, Objekt mit Owner
//!   node1 (Put ueber die Pipeline, r=2 — r=3 auf drei Knoten liesse kein
//!   disjunktes Ziel), node1 gestoppt (in-process, wie das Support-Harness;
//!   SIGKILL-Aequivalent: der Dienst ist tot, der Prozess bleibt) -> der
//!   Hintergrund-Koordinator auf dem Config-Leader reiht einen Job ein
//!   (bounded Wait): state=queued, missing_owner=node1, sources = die
//!   uebrigen Owner-Adressen, target != node1 und != Sources (dritter
//!   Knoten). Die Queue-Datei liegt im data_dir des Leiters. Danach:
//!   Idempotenz — zwei direkte Erkennungspaesse gegen die persistierte
//!   Queue liefern 0 neue Jobs und denselben Job-Satz.
//!
//! Muster: data_e2e.rs (boot + manueller Shard-Seed ueber den Config-Leader)
//! und der Task-7-e2e (der Sweep wird direkt aufgerufen; hier zusaetzlich
//! der Hintergrund-Takt des Koordinators).

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_data::placement;
use nodaric_data::rebuild::{detect_and_enqueue, RebuildDeps, RebuildQueue};
use nodaric_data::write::{get_object, put_object, RingInfo, RingMember, WriteDeps};
use nodaric_meta::object_key;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, wait_until};

// ---------------------------------------------------------------------------
// Cluster-Helfer (Muster data_e2e.rs).
// ---------------------------------------------------------------------------

/// Drei [raft]-Nodes mit einem Shard ueber den ganzen Keyspace auf allen
/// dreien — deterministische Basis fuer die Erkennungs-Tests.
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

    // Config-Gruppe oben: alle drei Mitglieder committet.
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;

    // Shard von Hand (T9-Muster): ganzer Keyspace, drei Replikate.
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
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("bereits") => {
                    return true
                }
                _ => return false,
            }
        }
        false
    })
    .await;

    // Watcher-Sicht: jeder Node hat den Shard (die Meta-Gruppen starten
    // mit demselben Takt).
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

/// RingInfo aus der committeten Config-Mitgliedschaft — kanonische
/// Runtime-Quelle: `ConfigRole::local_shard_map()`. cluster_id = [cluster]-id
/// ("test", wie das Support-Harness).
async fn ring_of(handles: &[NodeHandle]) -> RingInfo {
    let role = handles[0].config_role().expect("config-Rolle");
    let map = role.local_shard_map().await;
    let members: Vec<RingMember> = map
        .members
        .values()
        .map(|w| RingMember {
            node_id: w.node_id.parse::<RaftNodeId>().expect("node-id als Hex"),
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

/// WriteDeps eines Nodes (Test-Seams `meta_arc`/`chunks`).
fn deps_of(h: &NodeHandle, ring: RingInfo) -> WriteDeps {
    WriteDeps {
        meta: h.meta_arc().expect("meta-service"),
        data: h.chunks().expect("chunk-store"),
        ring,
    }
}

/// Index des Nodes, dessen lokale Meta-Gruppe den gesiteten Shard fuehrt.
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

/// Index des Config-Leaders unter den uebergebenen Nodes (bounded).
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
        .expect("node antwortet")
        .json()
        .await
        .unwrap()
}

/// BLAKE3-Hex eines Inhalts (Storage-Key der Fragmente).
fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes)
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Queue-Datei ueber alle data_dirs suchen: nur der Config-Leader schreibt
/// sie — das Verzeichnis mit `rebuild-queue.json` ist des Leiters.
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

// ---------------------------------------------------------------------------
// Step 2: e2e rebuild_detects_killed_node.
// ---------------------------------------------------------------------------

/// Brief Step 2: 3-Knoten, Objekt mit Owner node1, node1 gestoppt ->
/// bounded-Wait auf den Hintergrund-Koordinator: Job queued mit
/// target != node1 und != Sources, sources subset der uebrigen Owner.
/// Danach: Idempotenz (zwei Paesse -> gleicher Job-Satz, 0 neue Jobs).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_detects_killed_node() {
    let (dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;

    // (1) Key waehlen, bei dem node1 (handles[0]) ein Owner ist: die
    // Platzierung ist deterministisch (place ueber den committeten Ring),
    // der Fragment-Key ist object_key(bucket, key) ++ u64-be(index=0).
    // r=2: auf drei Knoten liesse r=3 kein disjunktes Ziel (Brief:
    // target != {n1} U Sources) — r=2 laesst den dritten Knoten frei.
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("rebuild-{i}.bin");
        let fkey = [object_key("medien", &k), 0u64.to_be_bytes().to_vec()].concat();
        let owners: Vec<RaftNodeId> = placement::place(&fkey, &candidates, 2)
            .expect("drei Knoten reichen fuer r=2")
            .into_iter()
            .map(|o| RaftNodeId(o.0))
            .collect();
        if owners.contains(&node1) {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("nach 20 Keys ist node1 Owner eines Fragments");

    // (2) Put ueber die Pipeline (r=2) auf dem Meta-Leader.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "medien", &key, content.as_slice(), None, 2)
        .await
        .expect("put r=2 auf dem Leader");

    // Manifest-Verifikation: node1 ist Owner des Fragments.
    let obj = get_object(&deps, "medien", &key, None, 2)
        .await
        .expect("read-back");
    let entry = &obj.manifest.entries[0];
    assert!(
        entry.owners.contains(&node1),
        "node1 ist Owner des Fragments (Vorbedingung)"
    );
    assert_eq!(entry.owners.len(), 2, "r=2 Owner");
    let chunk_hex = blake3_hex(&content);

    // (3) node1 stoppen (in-process; SIGKILL-Aequivalent — der Dienst ist
    // tot, die committete Mitgliedschaft bleibt stehen: Entfernen ist ein
    // spaeterer Task).
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // (4) Neuen Config-Leader finden; dessen data_dir traegt die Queue.
    let leader_idx = config_leader_idx(&handles).await;
    let leader = &handles[leader_idx];

    // (5) Bounded warten, bis der Hintergrund-Koordinator (Planner-Takt,
    // Config-Leader) den Job einreiht: Dead-Markierung via Plan-1-
    // Dead-Node-Cache (~3-4 s) + naechster Takt (<= 10 s).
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

    // (6) Job-Form + Dateischema pruefen.
    let queue_path = find_queue_file(dir.path()).expect("Queue-Datei des Leiters");
    let file: Value = serde_json::from_slice(&std::fs::read(&queue_path).unwrap()).unwrap();
    assert_eq!(file["version"], json!(1), "Queue-Datei-Schema version=1");
    assert!(file["next_id"].as_u64().expect("next_id") >= 1);
    let jobs = file["jobs"].as_array().expect("jobs");
    assert_eq!(
        jobs.len(),
        1,
        "genau ein Job (ein Fragment, ein fehlender Owner)"
    );
    let job = &jobs[0];
    assert_eq!(job["state"], json!("queued"), "neu eingereiht");
    assert_eq!(job["chunk"], json!(chunk_hex), "chunk = Fragment-Hash");
    assert_eq!(job["missing_owner"], json!(node1.to_string()));
    assert_eq!(job["bytes_total"], json!(content.len() as u64));
    let ok_hex: String = object_key("medien", &key)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        job["object_key"],
        json!(ok_hex),
        "SM-Zeilen-Key des Objekts"
    );

    // Quellen = die uebrigen (gesunden) Owner-Adressen.
    let other_owner = entry
        .owners
        .iter()
        .find(|o| **o != node1)
        .expect("zweiter Owner");
    let other_addr = ring.addr_of(*other_owner).expect("adresse im Ring");
    let sources: Vec<String> = job["sources"]
        .as_array()
        .expect("sources")
        .iter()
        .map(|v| v.as_str().expect("addr string").to_string())
        .collect();
    assert_eq!(
        sources,
        vec![other_addr.to_string()],
        "sources = uebriger Owner"
    );
    let n1_addr = ring.addr_of(node1).expect("n1-Addrs").to_string();
    assert!(
        sources.iter().all(|a| *a != n1_addr),
        "sources exclude den toten Owner"
    );

    // Ziel: != node1, != Quellen-Owner, dritter committeter Knoten.
    let target = job["target"].as_str().expect("target hex");
    let target_id = target.parse::<RaftNodeId>().expect("target als Hex");
    assert_ne!(target_id, node1, "target != node1");
    assert_ne!(target_id, *other_owner, "target != Quellen-Owner");
    let third = ring
        .members
        .iter()
        .map(|m| m.node_id)
        .find(|id| *id != node1 && *id != *other_owner)
        .expect("dritter Knoten");
    assert_eq!(
        target_id, third,
        "target = dritter committeter Knoten (disjunkt zu Quellen + fehlendem Owner)"
    );

    // (7) Idempotenz: zwei direkte Erkennungspaesse gegen die persistierte
    // Queue — 0 neue Jobs, gleicher Job-Satz (Dedupe ueber
    // (chunk, missing_owner); der Hintergrund-Koordinator laeuft weiter und
    // dedupiert gegen dieselbe persistierte Queue).
    let leader_role = leader.config_role().expect("config-Rolle");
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
    assert_eq!(n1, 0, "Job existiert bereits — Dedupe");
    assert_eq!(n2, 0, "Job existiert bereits — Dedupe");
    assert_eq!(jobs1, q2.jobs(), "zwei Paesse -> gleicher Job-Satz");

    for h in handles {
        h.shutdown().await;
    }
}
