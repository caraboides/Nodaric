//! Plan 3, Task 5: die Objekt-Schreib-Pipeline auf einem echten 3-Node-
//! Cluster (in-process). Abgedeckt:
//!
//! - einteiliges Put (100 KiB) -> Lesung ueber Manifest + Chunk-Owners mit
//!   identischen Bytes; Register-Zeile existiert in der Meta-SM (raw
//!   Leader-Scan) mit size/etag/manifest_hash; ETag = MD5 des Inhalts.
//! - Multi-Chunk (40 MiB -> 3 Fragmente, r=3): Owner-Sets je Fragment
//!   disjunkt, GET ueber jeden Owner, Manifest sortiert nach offset.
//! - 503-Pfad: ein Daten-Knoten gestoppt -> ReplicaUnavailable, KEIN
//!   Register-Commit (Objekt fehlt danach); das akzeptierte Fragment
//!   BLEIBT liegen (Abandon — Waisen-GC Task 7).
//!
//! Plan 3, Task 6: die Loesch-Pipeline (Register-only, Ledger H1):
//!
//! - put -> delete -> get 404; Register-Zeile weg (raw Leader-Scan);
//!   Fragment- + Manifest-Chunks BLEIBEN bis zur Waisen-GC (Task 7) liegen
//!   — der content-addressed Store teilt Inhalte ohne Refcount, ein
//!   blindes Chunk-DELETE koennte fremde lebende Objekte schaedigen.
//! - delete eines fehlenden Objekts -> Ok(false), keine Nebenwirkung.
//!
//! Plan 3, Task 7: der Waisen-Sweep (Koordinator am Config-Leader):
//!
//! - ein direkt per Route abgelegter Chunk (KEIN Register) wird mit
//!   Grace=0 eingesammelt;
//! - die Chunks eines echten Objekts ueberleben den Sweep (Register +
//!   Manifest referenzieren sie);
//! - die Chunks eines freed Objekts (T6-Delegation) werden zurueckgefordert;
//! - ein zweiter Sweep ist idempotent.
//!
//! Plan 5, Task 5: die GC-Freezer-Eskalation — ein dauerhaft verlorenes
//! Manifest bricht jeden Pass fail-closed ab (Ursache `manifest_missing`,
//! keine Loeschung), und der Leader-Status zeigt den Zaehler als
//! `gc_health`.
//!
//! Muster: T9/T10-e2e (boot + manueller Shard-Seed via Config-Leader).

mod support;

use std::time::Duration;

use md5::{Digest, Md5};
use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_data::write::{
    delete_object, get_object, put_object, DeleteError, ReadError, RingInfo, RingMember, WriteDeps,
    WriteError, DEFAULT_REPLICATION, FRAGMENT_SIZE,
};
use nodaric_meta::gc_chunks::{orphan_sweep, GcAbortCause, SweepDeps, UPLOAD_SWEEP_AGE};
use nodaric_meta::{manifest_bytes, meta_group_key, parse_register};
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, status, wait_until};

// ---------------------------------------------------------------------------
// Cluster-Helfer (Muster meta_e2e: boot_3 + manueller Shard-Seed).
// ---------------------------------------------------------------------------

/// Drei [raft]-Nodes mit einem Shard ueber den ganzen Keyspace auf allen
/// dreien — deterministische Basis fuer die Pipeline-Tests.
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
/// Runtime-Quelle: `ConfigRole::local_shard_map()` (dieselbe Map, die der
/// Watcher zum MetaService syncnt). cluster_id = [cluster]-id ("test").
async fn ring_of(handles: &[NodeHandle]) -> RingInfo {
    let role = handles[0].config_role().expect("config-Rolle");
    let map = role.local_shard_map().await;
    let members: Vec<RingMember> = map
        .members
        .values()
        .map(|w| RingMember {
            node_id: w.node_id.parse::<RaftNodeId>().expect("node-id als Hex"),
            // public_key WORTVERSTAENDLICH aus PeerWire: Base64, nicht Hex
            // (Ledger M1, Task-3-Uebergabe) — keyspace_token bekommt ihn
            // unveraendert.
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

/// WriteDeps eines Nodes (Test-Seams `meta_arc`/`chunks`, Task 5).
fn deps_of(h: &NodeHandle, ring: RingInfo) -> WriteDeps {
    WriteDeps {
        meta: h.meta_arc().expect("meta-service"),
        data: h.chunks().expect("chunk-store"),
        ring,
    }
}

/// Index des Nodes, dessen lokale Meta-Gruppe den gesiteten Shard fuehrt —
/// put_object schreibt ueber den lokalen Gruppen-Handle (T9-Muster), der
/// Follower-Pfad (Forwarding) ist ein Folge-Task (Report).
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

/// Node eines Owners (für die Direkt-GETs).
fn handle_of(handles: &[NodeHandle], id: RaftNodeId) -> &NodeHandle {
    handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) == id)
        .expect("Owner ist ein Cluster-Knoten")
}

/// Direkter Chunk-GET an einem Node (G1-Header wie die Daten-Routen).
async fn chunk_get(h: &NodeHandle, hex: &str) -> Vec<u8> {
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/data/chunk/{hex}", h.rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("node antwortet");
    assert_eq!(res.status(), 200, "chunk {hex} an {}", h.rpc_addr);
    res.bytes().await.unwrap().to_vec()
}

/// Direkter Chunk-POST an einem Node (G1-Header) — legt einen Chunk OHNE
/// Register ab (Waisen-Simulator fuer Task 7: ein direkt per Route
/// abgelegter Chunk hat kein Register, das ihn referenziert).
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
        .expect("node antwortet");
    assert_eq!(res.status(), 200, "chunk {hex} an {}", h.rpc_addr);
}

/// BLAKE3-Hex eines Inhalts (Storage-Key der Fragmente).
fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes)
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Erwarteter ETag: MD5-Hex des gesamten Inhalts (S3-Single-Part-Regel).
fn md5_hex(bytes: &[u8]) -> String {
    let mut h = Md5::new();
    h.update(bytes);
    let out: [u8; 16] = h.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------------------
// Step 1: einteiliges Objekt.
// ---------------------------------------------------------------------------

/// Brief Step 1: put_object 100 KiB -> GET ueber Manifest/Owners liefert
/// identische Bytes; Register-Zeile existiert mit size/etag/manifest_hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_object_small_and_get_over_owners() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    let put = put_object(
        &deps,
        "medien",
        "dir/hallo.txt",
        content.as_slice(),
        Some("text/plain".into()),
        DEFAULT_REPLICATION,
    )
    .await
    .expect("put gelingen auf dem Leader");
    assert_eq!(put.size, content.len() as u64);
    assert_eq!(put.etag, md5_hex(&content), "ETag = MD5 des Inhalts");
    assert!(put.version >= 1, "version = Log-Index: {}", put.version);

    // Lesung zurueck: Manifest -> Fragmente ueber die Owner.
    let obj = get_object(&deps, "medien", "dir/hallo.txt", None, DEFAULT_REPLICATION)
        .await
        .expect("read-back");
    assert_eq!(obj.bytes, content, "identische Bytes");
    assert_eq!(obj.register.size, content.len() as u64);
    assert_eq!(obj.register.etag, put.etag);
    assert_eq!(
        obj.register.manifest_hash,
        *blake3::hash(&manifest_bytes(&obj.manifest)).as_bytes(),
        "manifest_hash = BLAKE3 der kanonischen Manifest-Bytes"
    );
    assert_eq!(obj.manifest.version, 1);
    assert_eq!(obj.manifest.prev, None);
    assert_eq!(obj.manifest.entries.len(), 1);
    let e = &obj.manifest.entries[0];
    assert_eq!((e.offset, e.len), (0, content.len() as u64));
    assert_eq!(e.hash, *blake3::hash(&content).as_bytes());
    assert_eq!(e.owners.len(), DEFAULT_REPLICATION);
    // r=3 auf 3 Knoten: jeder Owner haelt das Fragment.
    let mut distinct = std::collections::HashSet::new();
    for o in &e.owners {
        assert!(distinct.insert(*o), "Owner-Set disjunkt");
    }
    let hex = blake3_hex(&content);
    for owner in &e.owners {
        assert_eq!(
            chunk_get(handle_of(&handles, *owner), &hex).await,
            content,
            "GET ueber Owner {} identisch",
            owner
        );
    }

    // Register-Zeile liegt WAHR in der Meta-SM (raw Leader-Scan, T9/T10-
    // Muster) — nicht nur ueber den Lesehelfer sichtbar.
    let gkey = meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", handles[li].rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .query(&[
            ("prefix", "medien\u{0}".to_string()),
            ("limit", "10".to_string()),
        ])
        .send()
        .await
        .expect("leader-list antwortet");
    assert_eq!(
        res.status(),
        200,
        "Leader-Scan am Leader {}",
        handles[li].rpc_addr
    );
    let body: Value = res.json().await.unwrap();
    let hits = body["entries"].as_array().expect("entries");
    assert_eq!(hits.len(), 1, "genau eine Zeile unter dem Praefix");
    assert_eq!(hits[0]["key"], "medien\u{0}dir/hallo.txt");
    let register = parse_register(hits[0]["value"].as_str().unwrap().as_bytes())
        .expect("Register-Zeile parsen");
    assert_eq!(register, obj.register);
    assert_eq!(register.content_type.as_deref(), Some("text/plain"));
    assert!(register.mtime_ms > 0);

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Step 2: Multi-Chunk (40 MiB -> 3 Fragmente).
// ---------------------------------------------------------------------------

/// Brief Step 2: 40 MiB -> 3 Fragmente, je Owner-Set disjunkt, GET ueber
/// jeden Owner, Manifest-Liste sortiert nach offset.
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
        "medien",
        "gross.bin",
        content.as_slice(),
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect("put 40 MiB");
    assert_eq!(put.size, size as u64);
    assert_eq!(put.etag, md5_hex(&content), "ETag ueber den ganzen Strom");

    let obj = get_object(&deps, "medien", "gross.bin", None, DEFAULT_REPLICATION)
        .await
        .expect("read-back");
    assert_eq!(obj.bytes, content, "vollstaendiger Roundtrip");
    assert_eq!(obj.manifest.entries.len(), 3, "40 MiB -> 3 Fragmente");

    // Manifest sortiert nach offset; lückenlos ueber die Gesamtgrösse;
    // Owner-Sets je Fragment disjunkt (place-Invariante len==r).
    let mut expect_offset = 0u64;
    for (i, e) in obj.manifest.entries.iter().enumerate() {
        assert_eq!(e.offset, expect_offset, "Manifest sortiert nach offset");
        let want = if i < 2 {
            FRAGMENT_SIZE as u64
        } else {
            (size - 2 * FRAGMENT_SIZE) as u64
        };
        assert_eq!(e.len, want, "Fragment {i} laenge");
        assert_eq!(e.owners.len(), DEFAULT_REPLICATION, "r Owner je Fragment");
        let mut seen = std::collections::HashSet::new();
        for o in &e.owners {
            assert!(seen.insert(*o), "Owner-Set {i} disjunkt");
        }
        expect_offset += e.len;
    }
    assert_eq!(expect_offset, size as u64);

    // GET ueber jeden Owner jedes Fragments: identische Bytes.
    for (i, e) in obj.manifest.entries.iter().enumerate() {
        let slice = &content[e.offset as usize..(e.offset + e.len) as usize];
        let hex = blake3_hex(slice);
        for owner in &e.owners {
            assert_eq!(
                chunk_get(handle_of(&handles, *owner), &hex).await,
                slice,
                "Fragment {i} ueber Owner {owner}"
            );
        }
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Step 3: 503-Pfad — ein Daten-Knoten tot.
// ---------------------------------------------------------------------------

/// Brief Step 3: ein Daten-Knoten gestoppt -> ReplicaUnavailable, KEIN
/// Register-Commit (Objekt fehlt danach).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_object_503_when_replica_down() {
    let (_dir, mut handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;

    // Ein Daten-Knoten fällt aus (jeder Knoten ist Daten-Knoten). Die
    // Config-Mitgliedschaft bleibt stehen (Mitglieder-Entfernung ist T15) —
    // der Ring nennt den toten Knoten weiter, place() waehlt ihn.
    let dead = handles.remove(2);
    dead.shutdown().await;

    // Beliebiger lebender Knoten: die Daten-Replikation scheitert VOR dem
    // Meta-Commit — die Fuehrungsrolle ist hier egal.
    let deps = deps_of(&handles[0], ring.clone());
    let content = b"503-Test Inhalt".to_vec();
    let err = put_object(
        &deps,
        "medien",
        "kaputt.bin",
        content.as_slice(),
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect_err("toter Daten-Knoten -> Fehler");
    assert!(
        matches!(err, WriteError::ReplicaUnavailable(_)),
        "erwartet ReplicaUnavailable, bekommen: {err:?}"
    );

    // KEIN Register-Commit: das Objekt fehlt danach (Brief-Kriterium). Die
    // Lesung laeuft am Leader der uebrigen beiden Knoten (Follow-Grenze der
    // Library: ein Follow antwortet mit ReadError::Meta — Modul-Doku).
    let li = meta_leader_idx(&handles).await;
    let read_deps = deps_of(&handles[li], ring.clone());
    let err = get_object(
        &read_deps,
        "medien",
        "kaputt.bin",
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect_err("objekt fehlt nach fehlgeschlagenem put");
    assert!(
        matches!(err, ReadError::NotFound(_)),
        "Register-Zeile fehlt: {err:?}"
    );

    // Abandon-Semantik (Controller-Ruling Task 5): der fehlgeschlagene Put
    // hat keine Chunks geloescht. Die uebrigen beiden Owner haben das
    // Fragment akzeptiert und halten es weiter — die Waisen-GC (Task 7)
    // fordert es erst nach der Frist an (kein DELETE im Fehlerpfad, weil der
    // Store content-addressed ist und ein Schwest-Objekt denselben Chunk
    // referenzieren koennte).
    let hex = blake3_hex(&content);
    for h in &handles {
        assert_eq!(
            chunk_get(h, &hex).await,
            content,
            "abgelagertes Fragment bleibt auf {}",
            h.rpc_addr
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 6: Loesch-Pipeline (Register-only; Chunks delegiert an Task 7 GC).
// ---------------------------------------------------------------------------

/// Roh-Scan der Objekt-Gruppe am Leader (T9/T10-Muster wie im put-Test):
/// alle Zeilen unter `prefix` im G1-Header-Request.
async fn scan_rows(h: &NodeHandle, prefix: &str) -> Vec<Value> {
    let gkey = meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{gkey}/list", h.rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .query(&[("prefix", prefix.to_string()), ("limit", "10".to_string())])
        .send()
        .await
        .expect("leader-list antwortet");
    assert_eq!(res.status(), 200, "Leader-Scan am Leader {}", h.rpc_addr);
    let body: Value = res.json().await.unwrap();
    body["entries"].as_array().cloned().unwrap_or_default()
}

/// Inventory eines Nodes (Task-2-Route, G1-Header): sortierte Hex-Hashes.
async fn inventory_of(h: &NodeHandle) -> Vec<String> {
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/data/inventory", h.rpc_addr))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("node antwortet");
    assert_eq!(res.status(), 200, "inventory an {}", h.rpc_addr);
    res.json::<Value>()
        .await
        .unwrap()
        .as_array()
        .expect("array")
        .iter()
        .map(|v| v.as_str().expect("hex string").to_string())
        .collect()
}

/// Brief Step 1, angepasst an die Loesch-Regel (Ledger H1): put -> delete ->
/// get 404. Die Regel ist REGISTER-ONLY: der Store ist content-addressed,
/// Fragment- und Manifest-Chunks werden hier NICHT blind geloescht (ein
/// Schwest-Objekt kann denselben Inhalt referenzieren); die Waisen-GC
/// (Task 7) holt sie per Referenz-Scan + Grace ab — daher der Testname:
/// das Register geht weg, die Chunks BLEIBEN fuer den GC. Deshalb:
/// Register-Zeile weg (raw Leader-Scan), get_object -> NotFound, und
/// Fragment- + Manifest-Chunk liegen auf den Ownern bis zur GC weiter
/// (r=3 auf drei Knoten: jeder Chunk liegt auf jedem Knoten). Die
/// Rueckgewinnung selbst pinnt `orphan_chunk_gc_collects_unreferenced`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_object_removes_register_keeps_chunks_for_gc() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    let content: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "medien",
        "dir/loesche-mich.txt",
        content.as_slice(),
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect("put auf dem Leader");

    // Stand vor dem Delete: fuer die Delegations-Asserts (Manifest-Hash).
    let before = get_object(
        &deps,
        "medien",
        "dir/loesche-mich.txt",
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect("read vor dem delete");
    assert_eq!(before.bytes, content);

    // Delete: das Objekt existierte -> true.
    assert!(
        delete_object(&deps, "medien", "dir/loesche-mich.txt")
            .await
            .expect("delete auf dem Leader"),
        "existierte = true"
    );

    // Read-after-delete: Register weg = Wahrheit (get -> NotFound).
    let err = get_object(
        &deps,
        "medien",
        "dir/loesche-mich.txt",
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect_err("objekt nach delete weg");
    assert!(matches!(err, ReadError::NotFound(_)), "{err:?}");

    // Register-Zeile liegt WAHR in der Meta-SM nicht mehr (raw Leader-Scan).
    let rows = scan_rows(&handles[li], "medien\u{0}").await;
    assert!(rows.is_empty(), "register-zeile weg: {rows:?}");

    // Delegations-Regel (H1): Fragment- + Manifest-Chunk bleiben bis zur
    // Task-7-GC liegen — delete hat keine Chunk-Route angeruehrt.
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
        "manifest_hash = BLAKE3 der kanonischen Bytes"
    );
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(
            inv.contains(&frag_hex),
            "fragment liegt auf {} bis zur GC",
            h.rpc_addr
        );
        assert!(
            inv.contains(&manifest_hex),
            "manifest liegt auf {} bis zur GC",
            h.rpc_addr
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// Brief Step 2: delete eines fehlenden Objekts -> Ok(false), keine
/// Nebenwirkung: keine Register-Zeile, get -> NotFound; der delete ist
/// idempotent. NUL an der Kante (T9-Regel) wird vor dem Routing abgelehnt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_missing_returns_false() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // Fehlendes Objekt: false, kein Fehler.
    assert!(
        !delete_object(&deps, "medien", "gibt-es-nicht.txt")
            .await
            .expect("delete fehlender objekte ist kein fehler"),
        "existierte = false"
    );

    // Keine Nebenwirkung: keine Zeile in der SM, get -> NotFound.
    assert!(scan_rows(&handles[li], "medien\u{0}").await.is_empty());
    let err = get_object(
        &deps,
        "medien",
        "gibt-es-nicht.txt",
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect_err("objekt fehlt weiter");
    assert!(matches!(err, ReadError::NotFound(_)), "{err:?}");

    // Idempotent: zweiter delete ebenfalls false, kein Commit dazwischen.
    assert!(!delete_object(&deps, "medien", "gibt-es-nicht.txt")
        .await
        .expect("zweiter delete"));
    assert!(scan_rows(&handles[li], "medien\u{0}").await.is_empty());

    // NUL an der API-Kante (T9-Regel): abgelehnt, bevor irgendetwas laeuft.
    let err = delete_object(&deps, "med\0ien", "x").await.unwrap_err();
    assert!(matches!(err, DeleteError::InvalidKey), "{err:?}");

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 7: Waisen-GC (Koordinator am Config-Leader).
// ---------------------------------------------------------------------------

/// Brief Step 2: ein direkt per Route abgelegter Chunk (KEIN Register) wird
/// mit Grace=0 (Test-Seam) eingesammelt; die Chunks eines echten Objekts
/// ueberleben den Sweep (Register + Manifest referenzieren sie); die Chunks
/// eines freed Objekts (T6-Delegation: Register weg) werden zurueckgefordert;
/// das echte Objekt ist danach weiterhin vollstaendig lesbar; ein zweiter
/// Sweep ist idempotent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphan_chunk_gc_collects_unreferenced() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // (1) Waise: direkt per Route auf ALLEN Knoten ablegen — kein Register.
    let orphan = b"waisen-chunk-ohne-register".to_vec();
    let orphan_hex = blake3_hex(&orphan);
    for h in &handles {
        chunk_post(h, &orphan_hex, &orphan).await;
    }

    // (2) Echtes Objekt: bleibt heil (Register + Manifest referenzieren).
    let real: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "medien",
        "lebt.txt",
        real.as_slice(),
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect("put");
    let real_obj = get_object(&deps, "medien", "lebt.txt", None, DEFAULT_REPLICATION)
        .await
        .expect("read des echten objekts");
    let real_frag_hex = blake3_hex(&real);
    let real_manifest_hex = blake3_hex(&manifest_bytes(&real_obj.manifest));

    // (3) Freed Objekt: put + delete -> seine Chunks werden Waisen (T6).
    let freed = b"freied-object-eigener-inhalt".to_vec();
    put_object(
        &deps,
        "medien",
        "freed.txt",
        freed.as_slice(),
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect("put freed");
    let freed_obj = get_object(&deps, "medien", "freed.txt", None, DEFAULT_REPLICATION)
        .await
        .expect("read freed vor delete");
    let freed_frag_hex = blake3_hex(&freed);
    let freed_manifest_hex = blake3_hex(&manifest_bytes(&freed_obj.manifest));
    assert!(
        delete_object(&deps, "medien", "freed.txt")
            .await
            .expect("delete freed"),
        "freed existierte"
    );

    // Vor dem Sweep: alles liegt an (r=3 auf drei Knoten: jeder Chunk
    // ueberall — auch der Waise, der direkt auf jeden Knoten gelegt wurde).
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
                "vor dem Sweep liegt {hex} auf {}",
                h.rpc_addr
            );
        }
    }

    // (4) Sweep mit Grace=0 (Test-Seam) — auf dem Knoten mit der Fuehrung
    // der Objekt-Gruppe (der lokale Scan-Pfad des Sweeps).
    let sweep = || async {
        orphan_sweep(&SweepDeps {
            role: handles[li].config_role().expect("config-Rolle"),
            meta: &handles[li].meta_arc().expect("meta-service"),
            grace: Duration::ZERO,
            upload_sweep_age: UPLOAD_SWEEP_AGE,
            on_session_reaped: None,
        })
        .await
    };
    let rep = sweep().await;

    // Buchhaltung: 3 Knoten x (waise + freed-Fragment + freed-Manifest)
    // getilgt; 2 referierte Chunks je Knoten bleiben; ein Register gescannt.
    assert_eq!(rep.deleted, 9, "3 Knoten x 3 Waisen-Chunks");
    assert!(rep.bytes_freed > 0, "bytes_freed aus den Stats");
    assert_eq!(rep.kept_referenced, 6, "2 referierte Chunks x 3 Knoten");
    assert_eq!(rep.kept_fresh, 0, "Grace 0: nichts bleibt frisch");
    assert_eq!(
        rep.registers_scanned, 1,
        "nur das echte Objekt hat ein Register"
    );
    assert_eq!(rep.session_rows, 0, "keine Upload-Sessions");
    assert_eq!(rep.unparsed_rows, 0, "keine fremden Zeilen-Formen");

    // Datei-Wahrheit: Waise + freed-Chunks ueberall weg; das echte Objekt
    // bleibt auf jedem Knoten.
    for h in &handles {
        let inv = inventory_of(h).await;
        assert!(!inv.contains(&orphan_hex), "waise weg von {}", h.rpc_addr);
        assert!(
            !inv.contains(&freed_frag_hex),
            "freed-Fragment weg von {}",
            h.rpc_addr
        );
        assert!(
            !inv.contains(&freed_manifest_hex),
            "freed-Manifest weg von {}",
            h.rpc_addr
        );
        assert!(
            inv.contains(&real_frag_hex),
            "echtes Fragment bleibt auf {}",
            h.rpc_addr
        );
        assert!(
            inv.contains(&real_manifest_hex),
            "echtes Manifest bleibt auf {}",
            h.rpc_addr
        );
    }

    // (5) Das echte Objekt ist weiterhin vollstaendig lesbar.
    let after = get_object(&deps, "medien", "lebt.txt", None, DEFAULT_REPLICATION)
        .await
        .expect("read nach dem Sweep");
    assert_eq!(after.bytes, real, "identische Bytes nach dem Sweep");

    // (6) Zweiter Sweep: idempotent — nichts Uebriges ist Waise.
    let rep2 = sweep().await;
    assert_eq!(rep2.deleted, 0, "idempotent: nichts Uebriges zu holen");
    assert_eq!(rep2.kept_referenced, 6);
    assert_eq!(rep2.registers_scanned, 1);

    for h in handles {
        h.shutdown().await;
    }
}

/// Plan 5, Task 4 (Klasse 4): Ownership-Verwertung im Sweep. Eine Kopie
/// eines REFERENZIerten Fragments auf einem Knoten, den der Eintrag nicht
/// listet (simuliert: direkt per Route abgelegt — wie die Residuen eines
/// ersetzten/entfernten Knotens, der weiter als committetes Mitglied
/// gefahren wird), wird unter der Sicherheitsregel eingesammelt: der
/// Owner traegt die Kopie im selben Pass (verifizierter Traeger), die
/// Owner-Kopie bleibt, das owner-lose Manifest (LesePFAD probeiert alle
/// Knoten) ueberlebt ebenfalls, das Objekt bleibt vollstaendig lesbar.
/// Safety-Gegenstueck (Owner-Set nur tot -> kein Loeschen) ist der
/// gc_chunks-Unit-Test `safety_ohne_verifizierten_traeger_kein_loeschen`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership_gc_reclaims_non_owner_copy() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // (1) Objekt mit r=1: der Fragment-Eintrag listet genau EINEN Owner —
    //     alle anderen Knoten sind Nicht-Owner-Kandidaten.
    let content: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(&deps, "medien", "klasse4.txt", content.as_slice(), None, 1)
        .await
        .expect("put r=1");
    let obj = get_object(&deps, "medien", "klasse4.txt", None, 1)
        .await
        .expect("read vor dem Sweep");
    let frag_hex = blake3_hex(&content);
    let manifest_hex = blake3_hex(&manifest_bytes(&obj.manifest));
    let frag_owner_id = obj.manifest.entries[0].owners[0];
    let frag_owner = handle_of(&handles, frag_owner_id);
    // Der simulierte "entfernte/ersetzte" Knoten: committetes Mitglied,
    // aber kein Owner des Eintrags.
    let stale = handles
        .iter()
        .find(|h| RaftNodeId::from(&h.node_id) != frag_owner_id)
        .expect("zweiter Cluster-Knoten");

    // (2) Residuen auf `stale`: Fragment- UND Manifest-Kopie direkt per
    //     Route ablegen (der Eintrag listet `stale` nicht).
    chunk_post(stale, &frag_hex, &content).await;
    chunk_post(stale, &manifest_hex, &manifest_bytes(&obj.manifest)).await;
    assert!(inventory_of(stale).await.contains(&frag_hex));

    // (3) Sweep mit Grace=0 (Test-Seam wie der Task-7-e2e).
    let sweep = || async {
        orphan_sweep(&SweepDeps {
            role: handles[li].config_role().expect("config-Rolle"),
            meta: &handles[li].meta_arc().expect("meta-service"),
            grace: Duration::ZERO,
            upload_sweep_age: UPLOAD_SWEEP_AGE,
            on_session_reaped: None,
        })
        .await
    };
    let rep = sweep().await;

    // Buchhaltung: genau EINE Ownership-Verwertung (Fragment-Kopie auf
    // stale); der Waisen-Pfad findet in diesem frischen Cluster nichts.
    assert_eq!(
        rep.ownership_reclaimed, 1,
        "Nicht-Owner-Fragment-Kopie eingesammelt"
    );
    assert_eq!(rep.deleted, 1, "keine Waisen in diesem Cluster");

    // Datei-Wahrheit: die Fragment-Kopie ist von `stale` weg; der Owner
    // traegt sie weiter; das owner-lose Manifest ueberlebt auf `stale`.
    let inv_stale = inventory_of(stale).await;
    assert!(
        !inv_stale.contains(&frag_hex),
        "Nicht-Owner-Kopie eingesammelt von {}",
        stale.rpc_addr
    );
    assert!(
        inv_stale.contains(&manifest_hex),
        "ownerloses Manifest ueberlebt auf {} (LesePFAD probeiert alle Knoten)",
        stale.rpc_addr
    );
    assert!(
        inventory_of(frag_owner).await.contains(&frag_hex),
        "Owner-Kopie bleibt auf {}",
        frag_owner.rpc_addr
    );

    // Das Objekt bleibt vollstaendig lesbar (Byte-identisch).
    let after = get_object(&deps, "medien", "klasse4.txt", None, 1)
        .await
        .expect("read nach dem Sweep");
    assert_eq!(after.bytes, content, "identische Bytes nach dem Sweep");

    // (4) Idempotent: ein zweiter Sweep findet nichts mehr.
    let rep2 = sweep().await;
    assert_eq!(rep2.ownership_reclaimed, 0, "idempotent");
    assert_eq!(rep2.deleted, 0, "idempotent");

    for h in handles {
        h.shutdown().await;
    }
}

/// Direkter Chunk-DELETE an einem Knoten (G1-Header; `?max_age_ms=0` =
/// ohne Grace) — Freezer-Simulator fuer Task 5: tilgt das Manifest eines
/// lebenden Registers von einem Carrier.
async fn chunk_delete(h: &NodeHandle, hex: &str) {
    let res = reqwest::Client::new()
        .delete(format!(
            "http://{}/v1/data/chunk/{hex}?max_age_ms=0",
            h.rpc_addr
        ))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("node antwortet");
    assert_eq!(res.status(), 200, "chunk {hex} an {}", h.rpc_addr);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["deleted"], json!(true), "chunk {hex} geloescht");
}

/// Plan 5, Task 5: GC-Freezer-Eskalation. Ein Register, dessen Manifest
/// bei ALLEN Daten-Knoten fehlt (Freezer), bricht jeden Pass fail-closed
/// ab — Null-Loeschungen, Ursachen-Klasse `manifest_missing`. Der Sweep-
/// Loop des Config-Leaders faltet die Abbrueche in den Health-Zustand,
/// den `GET /v1/status` als `gc_health` zeigt (Operator-Sichtstelle fuer
/// den frueheren stillen Warn-Loop, Plan-3-T7-M1; kein Alerting).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn freezer_escalation_im_statusfeld() {
    let (_dir, handles) = cluster_with_shard().await;
    let ring = ring_of(&handles).await;
    let li = meta_leader_idx(&handles).await;
    let deps = deps_of(&handles[li], ring);

    // Config-Leader: der Sweep-Loop (und damit gc_health) lebt dort
    // (Muster meta_leader_idx: AsyncFn-Sink).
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
    assert_ne!(leader_idx, usize::MAX, "Config-Leader gefunden");
    let leader = &handles[leader_idx];

    // (1) Status-Form im gesunden Zustand: das Feld existiert, state
    //     healthy und der Loop hat schon einen Pass erfolgreich beendet.
    wait_until(Duration::from_secs(15), || async {
        let s = status(leader).await;
        s["gc_health"]["state"] == json!("healthy") && s["gc_health"]["last_success_ms"].is_u64()
    })
    .await;

    // (2) Freezer: Objekt mit r=3, dann das Manifest-Chunk auf ALLEN
    //     Knoten tilgen — das Register bleibt stehen (Fail-Closed-Fall).
    let content: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    put_object(
        &deps,
        "medien",
        "freezer.txt",
        content.as_slice(),
        None,
        DEFAULT_REPLICATION,
    )
    .await
    .expect("put");
    let obj = get_object(&deps, "medien", "freezer.txt", None, DEFAULT_REPLICATION)
        .await
        .expect("read");
    let manifest_hex = blake3_hex(&manifest_bytes(&obj.manifest));
    for h in &handles {
        chunk_delete(h, &manifest_hex).await;
    }

    // (3) Manueller Sweep: der Pass bricht mit der Ursachen-Klasse
    //     manifest_missing ab — KEINE Loeschung (fail-closed), der
    //     Fehler nennt den Hash.
    let rep = orphan_sweep(&SweepDeps {
        role: handles[li].config_role().expect("config-Rolle"),
        meta: &handles[li].meta_arc().expect("meta-service"),
        grace: Duration::ZERO,
        upload_sweep_age: UPLOAD_SWEEP_AGE,
        on_session_reaped: None,
    })
    .await;
    assert_eq!(rep.deleted, 0, "fail-closed: kein Abbruch mit Loeschungen");
    let abort = rep.aborted.expect("Pass abgebrochen (Freezer)");
    assert_eq!(abort.cause, GcAbortCause::ManifestMissing);
    assert!(
        abort.error.contains(&manifest_hex),
        "Fehler nennt den Hash: {}",
        abort.error
    );

    // (4) Loop-Verdrahtung: der naechste Sweep-Takt des Leaders bricht
    //     genauso ab und faltet ihn in gc_health — der Zaehler wird im
    //     Status sichtbar. (Die frozen-Schwelle selbst ist der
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
