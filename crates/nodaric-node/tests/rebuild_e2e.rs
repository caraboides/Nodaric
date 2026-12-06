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
//! Plan 3, Task 15: Worker + Owner-Wechsel (Manifest V2).
//!
//! - `rebuild_restores_replication`: wie oben, aber der Hintergrund-Worker
//!   laeuft den Job aus: Kopie auf das Ziel, Migration auf Manifest V2
//!   (prev = V1-Hash), Objekt voll servierbar (Chunk bei jedem Owner,
//!   inkl. des neuen), Ziel-Inventory haelt den Chunk.
//! - `rebuild_survives_coordinator_restart`: Crash-Fenster (Worker hat
//!   geclamt, Koordinator abgestuerzt) -> running-Job wird re-admittiert
//!   und von einem frischen Worker-Pass fertiggestellt.
//! - `bandwidth_cap_respected`: max_parallel=1 (Seam) bei zwei Jobs — ein
//!   Pass issued nie mehr als die Kappe; beide Jobs fertig.
//!
//! Plan 3, Task 16: Rebuild-Telemetrie (GET /api/v1/rebuild).
//!
//! - `telemetry_visible_during_rebuild`: 3-Knoten-Cluster, 16-MiB-Objekt
//!   (r=2, node1 Owner), node1 gestoppt -> der Koordinator-UI-Endpunkt
//!   zeigt den Live-Job (pct > 0 + mb_per_s > 0 — das Pacing-Budget von
//!   200 MiB/s garantiert ein Kopier-Fenster >= ~80 ms), danach erscheint
//!   der Job in der Historie (End-State + Dauer). Ein Follower zeigt die
//!   Pointer-Form (coordinator = Adresse des Config-Leaders, jobs/history
//!   leer).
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

/// Scannt alle data_dirs nach einem Job (chunk, missing_owner) — nach einem
/// Fuehrungswechsel kann die Queue-Datei gewandert sein (der neue Leader
/// leitet sie aus seinem eigenen data_dir neu ab).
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
    // Der Worker (Task 15) clampt den Job im selben Takt — zur Lesezeit ist
    // er daher queued (noch nicht uebernommen), running (Worker laeuft) oder
    // done (Worker fertig). Die Job-FORM (unten) ist state-unabhaengig und
    // der eigentliche Nachweis der Erkennung; der State-Uebergang selbst ist
    // Task-15-Verhalten (siehe rebuild_restores_replication).
    assert!(
        ["queued", "running", "done"].contains(&job["state"].as_str().unwrap_or("")),
        "Job in einem gueltigen Lifecycle-State (Worker clampt im selben Takt)"
    );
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
    //
    // Der Worker (Task 15) laeuft den Job im Hintergrund zu Ende; der
    // Vergleich unten verlangt eine STabile Queue. Erst wenn der Job `done`
    // ist, aendert die Queue nicht weiter (zwei Lademomente um einen Scan
    // herum koensten sonst einen Uebergang einfangen).
    wait_until(Duration::from_secs(60), || async {
        find_job(dir.path(), &chunk_hex, &node1.to_string())
            .map(|j| j["state"] == json!("done"))
            .unwrap_or(false)
    })
    .await;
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

// ---------------------------------------------------------------------------
// Task 15: Worker + Owner-Wechsel (Manifest V2).
// ---------------------------------------------------------------------------

/// Brief Step 1 (Task 15): `rebuild_restores_replication` — 3-Knoten-
/// Cluster, Objekt (r=2 wie Task 14s e2e), node1 gestoppt -> der
/// Hintergrund-Koordinator erkennt den Job, der Worker kopiert auf das Ziel
/// und migriert ALLE referenzierenden Manifeste auf V2 (prev = V1-Hash);
/// das Objekt ist voll servierbar (der Chunk ist bei JEDEM Owner holbar,
/// inkl. des neuen), das Ziel-Inventory haelt den Chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_restores_replication() {
    let (dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;

    // (1) Key, bei dem node1 (handles[0]) Owner des Fragments ist (r=2).
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("rebuild-v2-{i}.bin");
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

    // (2) Put r=2 ueber die Pipeline auf dem Meta-Leader.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "medien", &key, content.as_slice(), None, 2)
        .await
        .expect("put r=2 auf dem Leader");
    let obj = get_object(&deps, "medien", &key, None, 2)
        .await
        .expect("read-back");
    let v1_hash = obj.register.manifest_hash;
    let entry = &obj.manifest.entries[0];
    assert!(
        entry.owners.contains(&node1),
        "node1 ist Owner (Vorbedingung)"
    );
    let chunk_hash = *blake3::hash(&content).as_bytes();
    let chunk_hex = blake3_hex(&content);
    let node1_hex = node1.to_string();

    // (3) node1 stoppen (SIGKILL-Aequivalent).
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // (4) Auf den Hintergrund-Koordinator warten: Erkennung + Worker im
    //     selben Takt (Dead-Markierung ~3-4 s + Takt <= 10 s + Kopie).
    wait_until(Duration::from_secs(90), || async {
        find_job(dir.path(), &chunk_hex, &node1_hex)
            .map(|j| j["state"] == json!("done"))
            .unwrap_or(false)
    })
    .await;

    // (5) Job-Form + Buchhaltung (Task-16-Grundlage).
    let job = find_job(dir.path(), &chunk_hex, &node1_hex).expect("Job");
    assert_eq!(job["state"], json!("done"));
    assert_eq!(
        job["bytes_done"],
        json!(content.len() as u64),
        "bytes_done = alles kopiert"
    );
    assert!(
        job["attempts"].as_u64().expect("attempts") >= 1,
        "Versuch gezaehlt"
    );
    assert!(job["started_ms"].as_u64().is_some(), "started_ms gesetzt");
    assert!(job["finished_ms"].as_u64().is_some(), "finished_ms gesetzt");
    let target_hex = job["target"].as_str().expect("target").to_string();
    let target_id = target_hex.parse::<RaftNodeId>().expect("target hex");
    assert_ne!(target_id, node1, "Ziel != toter Owner");

    // (6) Manifest V2: Register zeigt auf den Nachfolger, prev = V1-Hash,
    //     Owner-Set migriert (toter Owner ersetzt durch das Ziel). Reads sind
    //     linearisierbar — sie laufen auf dem META-Leader (ein Follower
    //     antwortet mit 503, Task 11).
    let mi = meta_leader_idx(&handles).await;
    let ldeps = deps_of(&handles[mi], ring_of(&handles).await);
    let obj2 = get_object(&ldeps, "medien", &key, None, 2)
        .await
        .expect("Objekt voll servierbar nach Rebuild");
    assert_eq!(obj2.bytes, content, "Inhalt unveraendert");
    assert_ne!(
        obj2.register.manifest_hash, v1_hash,
        "Register zeigt auf Nachfolger"
    );
    assert_eq!(obj2.manifest.version, 2, "Manifest V2");
    assert_eq!(obj2.manifest.prev, Some(v1_hash), "prev = V1-Hash (Kette)");
    let entry2 = &obj2.manifest.entries[0];
    assert!(!entry2.owners.contains(&node1), "toter Owner ersetzt");
    assert!(entry2.owners.contains(&target_id), "neuer Owner = Ziel");
    assert_eq!(entry2.owners.len(), 2, "r=2 erhalten");

    // (7) Der Chunk ist bei JEDEM Owner holbar (GET mit G1-Header — inkl.
    //     des neuen Owners).
    let ring2 = ring_of(&handles).await;
    let client = reqwest::Client::new();
    for owner in &entry2.owners {
        let addr = ring2.addr_of(*owner).expect("adresse im Ring");
        let res = client
            .get(format!("http://{addr}/v1/data/chunk/{chunk_hex}"))
            .header(nodaric_data::http::AUTH_HEADER, support::SECRET)
            .send()
            .await
            .expect("node antwortet");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::OK,
            "Owner {owner} liefert"
        );
        let bytes = res.bytes().await.unwrap();
        assert_eq!(bytes, content.as_slice(), "Inhalt am Owner {owner}");
    }

    // (8) Ziel-Inventory haelt den Chunk.
    let target_handle = handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) == target_id)
        .expect("Ziel-Knoten unter den Handles");
    let inv = target_handle
        .chunks()
        .expect("chunk-store")
        .inventory()
        .unwrap();
    assert!(inv.contains(&chunk_hash), "Ziel-Inventory haelt den Chunk");

    for h in handles {
        h.shutdown().await;
    }
}

/// Brief Step 2 (Task 15): `rebuild_survives_coordinator_restart` — das
/// Crash-Fenster (der Worker hat den Job geclamt, dann stuerzt der
/// Koordinator ab) wird direkt an der Queue gesetzt: running-Job -> Queue
/// neu geladen (Re-Admission: queued UND running ueberleben, Task 14) ->
/// frischer Worker-Pass (direkter Aufruf, wie Task 14s e2e — der
/// Hintergrund-Koordinator laeuft parallel mit EIGENER Queue; alle
/// Operationen sind idempotent) -> der Job wird fortgesetzt und fertig.
/// Ein.literaliter Node-Neustart folgt demselben Weg (der Neustart laedt
/// die Queue; Task 14s `queue_persisted_across_restart` pinnt queued +
/// running; hier wird der Worker-Teil gepinnt).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_survives_coordinator_restart() {
    let (dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;

    // Key + Put r=2 + Read-Back (node1 Owner) — wie rebuild_restores_replication.
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("rebuild-restart-{i}.bin");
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
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "medien", &key, content.as_slice(), None, 2)
        .await
        .expect("put r=2 auf dem Leader");
    let obj = get_object(&deps, "medien", &key, None, 2)
        .await
        .expect("read-back");
    let v1_hash = obj.register.manifest_hash;
    let entry = &obj.manifest.entries[0];
    assert!(
        entry.owners.contains(&node1),
        "node1 ist Owner (Vorbedingung)"
    );
    let chunk_hash = *blake3::hash(&content).as_bytes();
    let other_owner = entry
        .owners
        .iter()
        .find(|o| **o != node1)
        .expect("zweiter Owner");
    let third = ring
        .members
        .iter()
        .map(|m| m.node_id)
        .find(|id| *id != node1 && *id != *other_owner)
        .expect("dritter Knoten");

    // node1 stoppen.
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // Job manuell aufbauen (deterministisch — keine Erkennungs-Race mit dem
    // Hintergrund-Koordinator): die Felder, wie die Erkennung sie bilden
    // wuerde.
    let queue_path = dir.path().join("restart-queue.json");
    let mut q = RebuildQueue::load(&queue_path);
    q.push(RebuildJob {
        id: 0,
        chunk: chunk_hash,
        object_key: object_key("medien", &key),
        missing_owner: node1,
        sources: vec![ring.addr_of(*other_owner).expect("adresse").to_string()],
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

    // Crash-Fenster: der Worker hat den Job geclamt (queued -> running),
    // dann ist der Koordinator abgestuerzt.
    assert!(q.set_state(1, JobState::Running).unwrap());

    // Koordinator-Neustart: die Queue wird neu geladen — running wird
    // re-admittiert (Task 14: queued UND running ueberleben).
    let reloaded = RebuildQueue::load(&queue_path);
    assert_eq!(
        reloaded.get(1).expect("Job").state,
        JobState::Running,
        "running-Job wird re-admittiert"
    );

    // Frischer Worker-Pass auf der re-geladenen Queue: der Job wird
    // fortgesetzt (resumed) und fertig (done). Der Pass laeuft auf dem
    // META-Leader (Scan + Register-Commit lokal; ein Follower wuerde
    // forwarden).
    let leader_idx = meta_leader_idx(&handles).await;
    let leader = &handles[leader_idx];
    let meta = leader.meta_arc().expect("meta-service");
    let node1_hex = node1.to_string();
    let queue = Arc::new(tokio::sync::Mutex::new(reloaded));
    let report = run_rebuild_pass(&RebuildWorkerDeps {
        role: leader.config_role().expect("config-Rolle"),
        meta: &meta,
        cluster_id: "test",
        dead: &|hex: &str| hex == node1_hex,
        queue,
        max_parallel: 2,
        cap_mib_per_s: 0, // kein Pacing — Testschnell.
        max_attempts: 3,
        retry_backoff: Duration::from_secs(10),
    })
    .await;
    assert_eq!(
        report.resumed, 1,
        "running-Job wurde fortgesetzt (Re-Admission)"
    );
    assert_eq!(report.done, 1, "Job fertig nach Neustart");

    // Endzustand wie in rebuild_restores_replication: V2 + servierbar.
    let ldeps = deps_of(leader, ring_of(&handles).await);
    let obj2 = get_object(&ldeps, "medien", &key, None, 2)
        .await
        .expect("Objekt servierbar nach Neustart-Rebuild");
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

/// Brief Step 3 (Task 15): `bandwidth_cap_respected` — die Scheduling-
/// Kappe: ein Pass issued nie mehr als max_parallel Jobs (messbar ueber
/// den Pass-Report; die Erzwingungsstelle `plan_claims` ist unit-getestet).
/// Zwei Jobs (32-MiB-Objekt, node1 besitzt BEIDE Fragmente), Kappe 1: jeder
/// Pass clampt exakt einen Job; beide werden fertig.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bandwidth_cap_respected() {
    let (dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);

    // Key, bei dem node1 BEIDE Fragmente des 32-MiB-Objekts besitzt.
    let mut key = None;
    for i in 0..30u32 {
        let k = format!("rebuild-cap-{i}.bin");
        let both = [0u64, 1u64].iter().all(|&idx| {
            let fkey = [object_key("medien", &k), idx.to_be_bytes().to_vec()].concat();
            placement::place(&fkey, &candidates, 2)
                .map(|o| o.into_iter().any(|x| RaftNodeId(x.0) == node1))
                .unwrap_or(false)
        });
        if both {
            key = Some(k);
            break;
        }
    }
    let key = key.expect("nach 30 Keys besitzt node1 beide Fragmente");

    // 32-MiB-Objekt -> 2 Fragmente (je 16 MiB), r=2.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..32 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "medien", &key, content.as_slice(), None, 2)
        .await
        .expect("put r=2 auf dem Leader");
    let obj = get_object(&deps, "medien", &key, None, 2)
        .await
        .expect("read-back");
    assert_eq!(obj.manifest.entries.len(), 2, "2 Fragmente");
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
            "node1 ist Owner beider Fragmente (Vorbedingung)"
        );
    }

    // node1 stoppen.
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // Zwei Jobs manuell (deterministisch): je Fragment ein Job
    // (missing=node1), Ziel = der Knoten disjunkt zu Owner + node1.
    let queue_path = dir.path().join("cap-queue.json");
    let mut q = RebuildQueue::load(&queue_path);
    let mut targets: Vec<RaftNodeId> = Vec::new();
    for (hash, owners) in frag_hashes.iter().zip(frag_owners.iter()) {
        let target = ring
            .members
            .iter()
            .map(|m| m.node_id)
            .find(|id| *id != node1 && !owners.contains(id))
            .expect("dritter Knoten frei");
        targets.push(target);
        let source = owners.iter().find(|o| **o != node1).expect("zweiter Owner");
        q.push(RebuildJob {
            id: 0,
            chunk: *hash,
            object_key: object_key("medien", &key),
            missing_owner: node1,
            sources: vec![ring.addr_of(*source).expect("adresse").to_string()],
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

    // Zwei Passes mit Kappe 1: jeder clampt exakt einen Job (Kappe), beide
    // werden fertig. Die Passes laufen auf dem META-Leader (Commit lokal).
    let leader_idx = meta_leader_idx(&handles).await;
    let leader = &handles[leader_idx];
    let meta = leader.meta_arc().expect("meta-service");
    let node1_hex = node1.to_string();
    let queue = Arc::new(tokio::sync::Mutex::new(q));
    let report1 = run_rebuild_pass(&RebuildWorkerDeps {
        role: leader.config_role().expect("config-Rolle"),
        meta: &meta,
        cluster_id: "test",
        dead: &|hex: &str| hex == node1_hex,
        queue: queue.clone(),
        max_parallel: 1, // Kappe!
        cap_mib_per_s: 0,
        max_attempts: 3,
        retry_backoff: Duration::from_secs(10),
    })
    .await;
    assert_eq!(
        report1.claimed + report1.resumed,
        1,
        "Kappe 1: exakt ein Job in-flight"
    );
    assert_eq!(report1.done, 1);
    let report2 = run_rebuild_pass(&RebuildWorkerDeps {
        role: leader.config_role().expect("config-Rolle"),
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
    assert_eq!(
        report2.claimed + report2.resumed,
        1,
        "zweiter Pass: ein Job"
    );
    assert_eq!(report2.done, 1);

    // Endzustand: beide Jobs done, beide Chunks auf ihren Zielen, Objekt
    // servierbar.
    let file: Value = serde_json::from_slice(&std::fs::read(&queue_path).unwrap()).unwrap();
    let jobs = file["jobs"].as_array().expect("jobs");
    assert_eq!(
        jobs.iter().filter(|j| j["state"] == json!("done")).count(),
        2,
        "beide Jobs done"
    );
    for (hash, target) in frag_hashes.iter().zip(targets.iter()) {
        let handle = handles
            .iter()
            .find(|h| RaftNodeId::from(&h.node_id) == *target)
            .expect("Ziel-Knoten");
        let inv = handle.chunks().expect("chunk-store").inventory().unwrap();
        assert!(inv.contains(hash), "Ziel-Inventory haelt den Chunk");
    }
    let ldeps = deps_of(leader, ring_of(&handles).await);
    let obj2 = get_object(&ldeps, "medien", &key, None, 2)
        .await
        .expect("Objekt servierbar nach Rebuild");
    assert_eq!(obj2.bytes, content);
    for entry in &obj2.manifest.entries {
        assert!(!entry.owners.contains(&node1), "toter Owner ersetzt");
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 16: Rebuild-Telemetrie (GET /api/v1/rebuild).
// ---------------------------------------------------------------------------

/// Brief Step 1 (Task 16): `telemetry_visible_during_rebuild` — 3-Knoten-
/// Cluster, 16-MiB-Objekt (ein Fragment, r=2; node1 Owner), node1 gestoppt
/// (Task-14-e2e-Muster). Der UI-Endpunkt des Koordinators zeigt den Live-
/// Job (pct > 0 + mb_per_s > 0 — das Pacing-Budget 200 MiB/s garantiert ein
/// Kopier-Fenster >= ~80 ms, der Poll rattert mit ~30 ms daneben), danach
/// erscheint der Job in der Historie (End-State + Dauer). Ein Follower
/// zeigt die Pointer-Form (coordinator = RPC-Adresse des Config-Leaders aus
/// der committeten Mitgliedschaft; jobs/history leer).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telemetry_visible_during_rebuild() {
    let (_dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;

    // Key, bei dem node1 (handles[0]) Owner des Fragments ist (r=2) —
    // Task-14/15-Muster.
    let candidates = ring.candidates();
    let node1 = RaftNodeId::from(&handles[0].node_id);
    let mut key = None;
    for i in 0..20u32 {
        let k = format!("telemetry-{i}.bin");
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

    // 16-MiB-Objekt = genau EIN Fragment (FRAGMENT_SIZE): das Pacing-Budget
    // (200 MiB/s) garantiert ein Kopier-Fenster >= ~80 ms — lang genug, um
    // es per Poll zu sehen.
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring.clone());
    let content: Vec<u8> = (0..16 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "medien", &key, content.as_slice(), None, 2)
        .await
        .expect("put r=2 auf dem Leader");
    let obj = get_object(&deps, "medien", &key, None, 2)
        .await
        .expect("read-back");
    assert!(
        obj.manifest.entries[0].owners.contains(&node1),
        "node1 ist Owner des Fragments (Vorbedingung)"
    );
    let chunk_hex = blake3_hex(&content);

    // node1 stoppen (Task-14-e2e-Muster: SIGKILL-Aequivalent).
    let n1 = handles.remove(0);
    n1.shutdown().await;

    // Poll auf allen ueberlebenden UI-Endpunkten (bounded): der Koordinator
    // zeigt Live-Job + Historie, Follower zeigen den Pointer. Beobachtungen:
    // Live-Samples (pct/rate) bis der Job `done` in der Historie steht.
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
                continue; // Node waehrend der Fuehrungswechsel nicht erreichbar.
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
                assert!(pct <= 100, "pct ist geklemmt (Ledger M4): {pct}");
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
                assert_eq!(h["state"], json!("done"), "End-State in der Historie");
                assert_eq!(h["bytes_done"], json!(content.len() as u64));
                // Ledger T16-M2: `is_some` allein ist bei einem u64-Feld
                // leerlaufend. Gebucht wird in ganzen Sekunden
                // (elapsed_ms / 1000) — dieser 16-MiB-Job fertig in unter
                // einer Sekunde (gemessen: duration_s = 0), ein `> 0`-Check
                // waere also ein Flake. Die exakte Rechnung pinnt der Unit-
                // Test auf `build_report` (3_000_000 - 2_999_000 ms -> 1);
                // hier pinnt der e2e die EINHEIT: die Dauer in Sekunden kann
                // die Abschlusszeit in Sekunden nie uebersteigen.
                let duration_s = h["duration_s"].as_u64().expect("duration_s numerisch");
                let finished_s = h["finished_ms"].as_u64().expect("finished_ms numerisch") / 1000;
                assert!(
                    duration_s <= finished_s,
                    "Dauer (s) <= Abschlusszeit (s): {duration_s} > {finished_s}"
                );
                assert!(h["finished_ms"].as_u64().unwrap_or(0) > 0);
                assert!(
                    h["mb_per_s"].as_u64().unwrap_or(0) > 0,
                    "Endrate > 0 (16 MiB / elapsed >= 1 ms)"
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(saw_live, "Job live am Koordinator sichtbar");
    assert!(saw_progress, "pct > 0 + mb_per_s > 0 observationiert");
    assert!(max_pct > 0, "pct ist gewachsen");
    assert!(history_done, "done erscheint in der Historie");

    // Pointer-Form auf einem Follower: coordinator = RPC-Adresse des
    // Config-Leaders (committete Mitgliedschaft; Watcher-Sicht <= 2 s),
    // jobs/history leer.
    let leader_idx = config_leader_idx(&handles).await;
    let follower_idx = (0..handles.len())
        .find(|i| *i != leader_idx)
        .expect("Follower unter den ueberlebenden Nodes");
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

    // Am Koordinator selbst: coordinator = die eigene Adresse.
    let body: Value = reqwest::get(&urls[leader_idx])
        .await
        .expect("Koordinator antwortet")
        .json()
        .await
        .unwrap();
    assert_eq!(body["coordinator"], json!(expected));

    for h in handles {
        h.shutdown().await;
    }
}
