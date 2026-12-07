//! Task 9 e2e: die Meta-API auf einem echten 3-Node-Cluster (in-process).
//!
//! Abgedeckt: put mit all-applied-Ack und sofortigem Punkt-Leseerfolg an ALLEN
//! drei Nodes — der all-applied-Ack wird zusaetzlich DIREKT bewiesen, ueber die
//! G1-Route `/raft/{group}/applied` an jedem der drei Nodes (nicht nur ueber
//! Leader-geleitete GETs), Loeschen (204 -> 404), Idempotenz des gleichen PUTs, Leader-
//! Routing mit genau einem Forward (Hop-Regel) und die 400-Grenze fuer
//! NUL-Byte in Bucket/Pfad. Diese Tests setten den Shard von Hand (determin-
//! istische Basis); der automatische Init-Shard ueber den Planner ist separat
//! bewiesen (Task 11, `planner_legt_init_shard_ohne_seed`).

mod support;

use std::time::Duration;

use nodaric_config::{ConfigCmd, ShardWire};
use nodaric_core::identity::ClusterKey;
use nodaric_meta::meta_group_key;
use nodaric_node::runtime::{start, NodeHandle};
use nodaric_raftbase::{group_id_for_range, NodeId as RaftNodeId};
use serde_json::{json, Value};
use support::{config_version, members_of, plan_node, raft_node_config, status, wait_until};

/// Drei [raft]-Nodes, Config-Gruppe mit drei committeten Mitgliedern — ohne
/// Shard-Seed. Der Planner (T11) legt den Init-Shard selbst an; Tests, die ihn
/// nicht abwarten wollen, seeden von Hand (cluster_with_shard).
async fn boot_3() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "m1"),
        plan_node(dir.path(), "m2"),
        plan_node(dir.path(), "m3"),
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

    // Config-Gruppe oben: alle drei Mitglieder committet (Muster aus T8;
    // >= 3, weil der Planner die Version um seinen Shard-Eintrag heben kann).
    wait_until(Duration::from_secs(30), || async {
        config_version(&handles[0]).await >= 3
            && config_version(&handles[1]).await >= 3
            && config_version(&handles[2]).await >= 3
    })
    .await;
    (dir, handles)
}

// ---------------------------------------------------------------------------
// Task 13-Helfer: Split-Prepare ueber die node-interne Seam (G1), dazu
// Basis-Checks an Config-Map und Meta-Gruppe.
// ---------------------------------------------------------------------------

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

async fn config_leader_idx(handles: &[NodeHandle]) -> usize {
    for (i, h) in handles.iter().enumerate() {
        let s = status(h).await;
        let me = h.node_id.to_string();
        if s["config_leader"] == json!(me) {
            return i;
        }
    }
    panic!("kein config-leader bekannt");
}

/// POST auf der G1-Pflicht-Route (Raft-Secret-Header wie die /raft/*-Flaeche).
async fn g1_post(h: &NodeHandle, path: &str, body: &Value) -> (u16, Value) {
    let res = reqwest::Client::new()
        .post(url(h, path))
        .header("x-nodar-raft", support::SECRET)
        .json(body)
        .send()
        .await
        .expect("node antwortet");
    let code = res.status().as_u16();
    let text = res.text().await.unwrap_or_default();
    let json = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({"raw": text}));
    (code, json)
}

/// G1-GET auf einer /raft-Route (applied, list ...).
async fn g1_get(h: &NodeHandle, path: &str, query: &[(&str, String)]) -> (u16, Value) {
    let mut req = reqwest::Client::new()
        .get(url(h, path))
        .header("x-nodar-raft", support::SECRET);
    if !query.is_empty() {
        req = req.query(query);
    }
    let res = req.send().await.expect("node antwortet");
    let code = res.status().as_u16();
    let text = res.text().await.unwrap_or_default();
    let json = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({"raw": text}));
    (code, json)
}

/// Drei [raft]-Nodes mit einem Shard ueber den ganzen Keyspace auf allen
/// dreien — bereit fuer Meta-API. Der Shard wird hier weiterhin von Hand
/// gesettet (deterministische Basis fuer die T9/T10-Tests); der automatische
/// Weg ueber den Planner ist separat bewiesen in
/// `planner_legt_init_shard_ohne_seed`.
async fn cluster_with_shard() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let (dir, handles) = boot_3().await;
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
                // A duplicate add is rejected with "already exists" —
                // then the seed state is reached as well.
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("already exists") => {
                    return true
                }
                _ => return false,
            }
        }
        false
    })
    .await;

    //Watcher-Sicht: jeder Node hat den Shard in der Map (status-Feld shards=1),
    //die Meta-Gruppen starten mit demselben Takt.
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

fn url(h: &NodeHandle, path: &str) -> String {
    format!("http://{}{}", h.rpc_addr, path)
}

/// Vier [raft]-Nodes, Config-Gruppe mit vier committeten Mitgliedern. Wie
/// boot_3, aber ein viertes Mitglied — fuer den Member-Replace (Task 15), wo
/// ein Shard auf drei Knoten laeuft und der vierte als Ersatz bereitsteht.
async fn boot_4() -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "m1"),
        plan_node(dir.path(), "m2"),
        plan_node(dir.path(), "m3"),
        plan_node(dir.path(), "m4"),
    ];
    let members = members_of(&nodes);
    let mut handles = Vec::new();
    for n in nodes.iter() {
        let seed = handles.iter().map(|h: &NodeHandle| h.rpc_addr).collect();
        let h = start(raft_node_config(n, dir.path(), &cluster, &members, seed))
            .await
            .unwrap();
        handles.push(h);
    }
    wait_until(Duration::from_secs(40), || async {
        for h in handles.iter() {
            if config_version(h).await < 4 {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles)
}

/// Seedet einen Shard ueber den ganzen Keyspace auf die ERSTEN drei Knoten der
/// `handles` (der vierte bleibt als Ersatz frei). Wie cluster_with_shard, aber
/// mit vorgegebener Replikats-Menge.
async fn seed_shard_on(handles: &[NodeHandle], replicas: [RaftNodeId; 3]) {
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
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
}

/// Member-Replace (Task 15): ein totes Replikat wird gegen einen vierten Knoten
/// getauscht — change_membership (RemoveNodes/ReplaceAllVoters toleriert den
/// toten Knoten), dann `UpdateShardReplicas`, und Writes bleiben all-applied auf
/// dem NEUEN Replikate-Set. Beweist die Treiber-Reihenfolge (Learner → Catch-up
/// → Membership → Map-Commit) an einem echten Cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replace_member_tauscht_defektes_replikat() {
    let (_dir, mut handles) = boot_4().await;
    let ids: Vec<RaftNodeId> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id))
        .collect();
    // Shard auf [n1,n2,n3]; n4 ist Ersatz.
    seed_shard_on(&handles, [ids[0], ids[1], ids[2]]).await;
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);

    // Daten schreiben — all-applied auf dem Altknoten-Set.
    let v = put_ok(&handles[0], "k", "vor", "a").await;
    assert!(v["version"].is_number());

    // Node3 faellt (endgueltig): sein Handle verschwindet aus der Liste, die
    // Gruppe hat nur noch 3/4 lebende Knoten (Mehrheit = 3) — schreibfaehig.
    let dead = handles.remove(2);
    dead.shutdown().await;
    // Nach dem Entfernen: handles = [n1, n2, n4]; Ersatz = handles[2] (n4).
    assert_eq!(handles.len(), 3);

    // Der Config-Leader muss nach dem Kill neu gewaehlt werden — bis dahin
    // nennt kein Node (oder noch der Tote) sich als Leader. Pollen statt
    // Einzelscan (config_leader_idx ist nicht retry-faehig, fuehrt sonst zum
    // Load-Flake unter Volllast des Kernels).
    // Arc<AtomicUsize>, damit die Poll-Closure (AsyncFn) die gefundene Index
    // ueber Innenveraenderlichkeit setzen kann, ohne ihre Erfassung zu mutieren.
    let leader = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
    let found = leader.clone();
    wait_until(Duration::from_secs(30), || async {
        for (i, h) in handles.iter().enumerate() {
            let s = status(h).await;
            let me = h.node_id.to_string();
            if s["config_leader"] == json!(me) {
                found.store(i, std::sync::atomic::Ordering::SeqCst);
                return true;
            }
        }
        false
    })
    .await;
    let li = leader.load(std::sync::atomic::Ordering::SeqCst);

    // Replace n3 -> n4 ueber die Admin-Route am Config-Leader.
    let (code, body) = g1_post(
        &handles[li],
        "/v1/config/replace-member",
        &json!({
            "group": gid.0,
            "old": ids[2].to_string(),
            "new": ids[3].to_string(),
        }),
    )
    .await;
    assert_eq!(code, 200, "replace gelingt: {body}");
    let got: Vec<String> = body["replicas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(
        got.contains(&ids[3].to_string()) && !got.contains(&ids[2].to_string()),
        "neues set nennt n4, nicht n3: {got:?}"
    );

    // Map nachziehen lassen: der Ersatz ist jetzt Replikat.
    wait_until(Duration::from_secs(20), || async {
        for h in handles.iter() {
            let Some(role) = h.config_role() else {
                return false;
            };
            let map = role.local_shard_map().await;
            if !map.shards[&gid].replicas.contains(&ids[3]) {
                return false;
            }
        }
        true
    })
    .await;

    // PUT ueber das neue Set: all-applied bis an n4.
    let pv = put_ok(&handles[li], "k", "nach", "b").await;
    let version = pv["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &gkey).await >= version,
            "neues replikat setzt fort: {}",
            h.rpc_addr
        );
    }
    // Der Ersatz (n4) meldet einen fortschreitenden Applied-Zeiger.
    assert!(
        applied_at(&handles[2], &gkey).await >= version,
        "n4 zieht nach und dient"
    );

    // GET liest den Nach-Put korrekt.
    let g = get_raw(&handles[li], "k", "nach").await;
    assert_eq!(g.status(), 200, "replace-lesung");
    let gv: Value = g.json().await.unwrap();
    assert_eq!(gv["etag"], json!("b"));

    // DELETE all-applied ueber das neue Set.
    let d = delete_raw(&handles[li], "k", "nach", false).await;
    assert_eq!(d.status(), 204, "delete nach replace");

    // Status shards intakt (weiterhin ein Shard).
    assert_eq!(status(&handles[li]).await["shards"], json!(1));

    for h in handles {
        h.shutdown().await;
    }
}

async fn put_raw(h: &NodeHandle, body: &Value, hop: bool) -> reqwest::Response {
    let mut req = reqwest::Client::new()
        .post(url(h, "/v1/meta/put"))
        .json(body);
    if hop {
        req = req.header("x-nodar-meta-hop", "1");
    }
    req.send().await.expect("node antwortet")
}

async fn get_raw(h: &NodeHandle, bucket: &str, path: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(url(h, "/v1/meta/get"))
        .query(&[("bucket", bucket), ("path", path)])
        .send()
        .await
        .expect("node antwortet")
}

async fn delete_raw(h: &NodeHandle, bucket: &str, path: &str, hop: bool) -> reqwest::Response {
    let mut req = reqwest::Client::new()
        .delete(url(h, "/v1/meta/delete"))
        .query(&[("bucket", bucket), ("path", path)]);
    if hop {
        req = req.header("x-nodar-meta-hop", "1");
    }
    req.send().await.expect("node antwortet")
}

/// Direkter Blick auf den lokalen Applied-Zeiger der Meta-Gruppe an einem Node
/// (G1-Route `/raft/{group}/applied`). Beweismittel fuer den all-applied-Ack:
/// pollte `wait_all_applied` z. B. nur den Leader, bliebe ein Follow-Zeiger
/// unter der bestaetigten Schreib-Index — die Asserts hier sind dann nicht
/// mehr garantiert, waehrend der 200/204-Ack selbst noch gross aussaehe.
async fn applied_at(h: &NodeHandle, group_key: &str) -> u64 {
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{}/applied", h.rpc_addr, group_key))
        .header("x-nodar-raft", support::SECRET)
        .send()
        .await
        .expect("applied-route antwortet");
    assert_eq!(res.status(), 200, "G1 mit korrektem Secret durchgelassen");
    let body: Value = res.json().await.unwrap();
    body["applied_index"]
        .as_u64()
        .expect("applied_index im report")
}

/// PUT bis 200 — die Meta-Gruppe laeuft erst nach ein paar Watcher-Takten
/// (Bootstrap + Wahl); der identische Retry ist idempotent (Review-Focus #1).
async fn put_ok(h: &NodeHandle, bucket: &str, path: &str, etag: &str) -> Value {
    let body = json!({
        "bucket": bucket,
        "path": path,
        "etag": etag,
        "size": 42,
        "meta_json": { "x-test": "wert" }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let res = put_raw(h, &body, false).await;
        let status = res.status();
        if status == 200 {
            return res.json().await.unwrap();
        }
        if tokio::time::Instant::now() >= deadline {
            let text = res.text().await.unwrap_or_default();
            panic!("put {bucket}/{path}: kein 200, letzter status {status} — {text}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Kernzusage: 200 auf PUT bedeutet angewandt auf ALLEN Replikaten — sofortige
/// GETs an allen drei Nodes sehen denselben Wert; DELETE nimmt ihn überall.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn put_then_get_on_all_three_nodes() {
    let (_dir, handles) = cluster_with_shard().await;

    // NUL an der API-Grenze -> 400 (verschmelzende Bucket-Praefixe).
    let res = put_raw(
        &handles[0],
        &json!({ "bucket": "a\u{0}b", "path": "p" }),
        false,
    )
    .await;
    assert_eq!(res.status(), 400, "NUL im bucket");
    let res = put_raw(
        &handles[0],
        &json!({ "bucket": "ok", "path": "p\u{0}q" }),
        false,
    )
    .await;
    assert_eq!(res.status(), 400, "NUL im pfad");

    // Strenge Query-Dekodierung (T10-Muster auf GET/DELETE): defektes
    // Prozent-Byte -> 400, nicht U+FFFD-Silent-Miss.
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=%ff&path=p",
            url(&handles[0], "/v1/meta/get")
        ))
        .send()
        .await
        .expect("node antwortet");
    assert_eq!(res.status(), 400, "bucket=%ff im get");
    let res = reqwest::Client::new()
        .delete(format!(
            "{}?bucket=%ff&path=p",
            url(&handles[0], "/v1/meta/delete")
        ))
        .send()
        .await
        .expect("node antwortet");
    assert_eq!(res.status(), 400, "bucket=%ff im delete");

    // PUT an node1 (beliebiger Einstieg — Leader-Routing ist intern).
    let v = put_ok(&handles[0], "medien", "fotos/2026.jpg", "\"e1\"").await;
    let version = v["version"].as_u64().expect("version im response");
    assert!(version >= 1, "version = log-index: {version}");

    // Sofortige Punkt-Lesungen an allen drei Nodes: derselbe Wert (der Ack hat
    // applied >= version auf allen Replikaten bewiesen; die GETs selbst
    // linearisiert der Leader).
    for h in handles.iter() {
        let res = get_raw(h, "medien", "fotos/2026.jpg").await;
        assert_eq!(res.status(), 200, "get an {}: all-applied-Ack", h.rpc_addr);
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["bucket"], "medien");
        assert_eq!(body["path"], "fotos/2026.jpg");
        assert_eq!(body["version"], version);
        assert_eq!(body["etag"], "\"e1\"");
        assert_eq!(body["size"], 42);
        assert_eq!(body["meta_json"]["x-test"], "wert");
    }

    // WICHTIG (Review Important 1): die GETs oben laufen ueber den Leader und
    // beweisen den Follow-Apply nicht direkt. Also der group-lokale
    // Applied-Zeiger an ALLEN drei Nodes — sofort nach 200, ohne Nachpollen:
    // ein korrekter Ack hat ihn schon vor der Antwort bewiesen, und ein Ack,
    // der (kaputt) nur den Leader abgefragt haette, faellt hier.
    let gkey = meta_group_key(group_id_for_range(b""));
    for h in handles.iter() {
        let a = applied_at(h, &gkey).await;
        assert!(
            a >= version,
            "node {}: applied {a} muss >= put-version {version} sein (all-applied-Ack)",
            h.rpc_addr
        );
    }

    // Idempotenter Retry (gleicher Key/Wert) -> wieder 200, gleicher Inhalt.
    // version = Log-Index, steigt auch beim identischen Retry (Doku api.rs).
    let v2 = put_ok(&handles[0], "medien", "fotos/2026.jpg", "\"e1\"").await;
    assert!(v2["version"].as_u64().unwrap() >= version);
    let body: Value = get_raw(&handles[1], "medien", "fotos/2026.jpg")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"e1\"");

    // DELETE -> 204, danach 404 an jedem Node; zweites DELETE -> 404.
    let d = delete_raw(&handles[0], "medien", "fotos/2026.jpg", false).await;
    assert_eq!(d.status(), 204);
    // Der 204 traegt den Loesch-Index im Header — ebenfalls sofort auf allen
    // dreien angewandt (Ack-Pfad wie beim PUT).
    let delete_index = d
        .headers()
        .get("x-nodar-meta-version")
        .expect("204 fuehrt den Loesch-Index")
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(
        delete_index > v2["version"].as_u64().unwrap(),
        "loesch-index liegt nach dem letzten put"
    );
    for h in handles.iter() {
        let a = applied_at(h, &gkey).await;
        assert!(
            a >= delete_index,
            "node {}: applied {a} muss >= delete-index {delete_index} sein",
            h.rpc_addr
        );
    }
    for h in handles.iter() {
        let res = get_raw(h, "medien", "fotos/2026.jpg").await;
        assert_eq!(res.status(), 404, "get nach delete an {}", h.rpc_addr);
    }
    let d2 = delete_raw(&handles[0], "medien", "fotos/2026.jpg", false).await;
    assert_eq!(d2.status(), 404, "delete eines fehlenden schluessels");
    assert!(
        d2.headers().get("x-nodar-meta-version").is_none(),
        "404 ohne Loesch-Index"
    );

    for h in handles {
        h.shutdown().await;
    }
}

/// Leader-Routing: ein Request am Follow wird GENAU EINMAL zum Leader
/// weitergeleitet (Hop-Header). Ein bereits markierter Request darf nie erneut
/// weiterleiten — am Follow bedeutet das 503, am Leader normale Bedienung.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_auf_follow_wird_einmal_geforwardet() {
    let (_dir, handles) = cluster_with_shard().await;
    // Warmup: bringt die Meta-Gruppen sicher in den Lauf (Wahl + Bootstrap).
    put_ok(&handles[0], "warmup", "k", "\"w\"").await;

    // Leader-Bestimmung ueber die Hop-Regel: PUT mit Hop-Header am Leader ->
    // 200 (dient selbst), am Follow -> 503 (kein zweiter Forward erlaubt).
    let mut leader: Option<usize> = None;
    let mut followers: Vec<usize> = Vec::new();
    for (i, h) in handles.iter().enumerate() {
        let res = put_raw(
            h,
            &json!({ "bucket": "hop", "path": format!("p{i}"), "etag": "\"h\"" }),
            true,
        )
        .await;
        match res.status().as_u16() {
            200 => {
                assert!(leader.is_none(), "genau ein leader dient hop-markiert");
                leader = Some(i);
            }
            503 => followers.push(i),
            s => panic!("hop-put an node {i}: unerwarteter status {s}"),
        }
    }
    assert_eq!(followers.len(), 2, "zwei followers, ein leader");

    // Regulärer PUT am Follow: lokaler Versuch scheitert mit ForwardToLeader,
    // einmaliger Forward an den Leader -> 200 (Ack laeuft dort).
    let follow = &handles[followers[0]];
    let v = put_ok(follow, "fw", "x/y", "\"e2\"").await;
    assert!(v["version"].as_u64().unwrap() >= 1);

    // Read-your-writes am selben Follow (Spec Review-Focus): GET forwardet
    // ebenfalls einmal und sieht den Wert.
    let res = get_raw(follow, "fw", "x/y").await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["etag"], "\"e2\"");
    assert_eq!(body["version"], v["version"].as_u64().unwrap());

    // DELETE am Follow -> 204 (ein Forward).
    let d = delete_raw(follow, "fw", "x/y", false).await;
    assert_eq!(d.status(), 204);

    // Hop-markierter Request an einem Follow: 503, nie ein zweiter Forward.
    let d2 = delete_raw(follow, "fw", "egal", true).await;
    assert_eq!(d2.status(), 503, "hop-limit am follow");

    for h in handles {
        h.shutdown().await;
    }
}

/// GET /v1/meta/list — alle Parameter in einer Hand (Query-Builder).
async fn list_raw(
    h: &NodeHandle,
    bucket: &str,
    prefix: &str,
    delimiter: &str,
    max_keys: usize,
    start: Option<&str>,
) -> reqwest::Response {
    let mut params: Vec<(&str, String)> = vec![
        ("bucket", bucket.to_string()),
        ("prefix", prefix.to_string()),
        ("delimiter", delimiter.to_string()),
        ("max_keys", max_keys.to_string()),
    ];
    if let Some(s) = start {
        params.push(("start_after", s.to_string()));
    }
    reqwest::Client::new()
        .get(url(h, "/v1/meta/list"))
        .query(&params)
        .send()
        .await
        .expect("node antwortet")
}

/// Logischer Pfad eines List-Eintrags (cp -> prefix, sonst key).
fn entry_path(e: &Value) -> String {
    match e["prefix"].as_str() {
        Some(p) => p.to_string(),
        None => e["key"].as_str().expect("key oder prefix").to_string(),
    }
}

/// Cursor-Schleife bis Ende; prueft auf JEDER Seite die Vertrag-Invarianten:
/// entries <= max_keys, truncated genau dann mit next_start_after (Regel d).
async fn list_all(
    h: &NodeHandle,
    bucket: &str,
    prefix: &str,
    delimiter: &str,
    max_keys: usize,
) -> Vec<Value> {
    let mut start: Option<String> = None;
    let mut out: Vec<Value> = Vec::new();
    loop {
        let res = list_raw(h, bucket, prefix, delimiter, max_keys, start.as_deref()).await;
        assert_eq!(res.status(), 200, "list-seite (start {start:?})");
        let body: Value = res.json().await.unwrap();
        let entries = body["entries"].as_array().unwrap();
        assert!(entries.len() <= max_keys, "seite ueber max_keys: {body}");
        assert_eq!(
            body["truncated"].as_bool().unwrap(),
            body["next_start_after"].is_string(),
            "truncated genau dann, wenn ein cursor laeuft: {body}"
        );
        out.extend(entries.iter().cloned());
        assert!(out.len() <= 64, "endlosschutz der test-schleife");
        if !body["truncated"].as_bool().unwrap() {
            assert!(body["next_start_after"].is_null());
            return out;
        }
        start = body["next_start_after"].as_str().map(str::to_string);
    }
}

/// Task 10 e2e (ein Shard): Praefix-Listing mit delimiter '/' — Common
/// Prefixes kollabieren sortiert/dedupliziert, max_keys zaehlt Contents +
/// cps gemeinsam, die Cursor-Schleife ueber alle Seitenlaengen liefert jede
/// logische Zeile genau einmal; ohne delimiter die rohe sortierte Liste.
/// Dazu die G1-Leader-Route `/raft/{group}/list` (401 ohne Secret, 200 mit —
/// raw keys inkl. `bucket\0`, nur am Leader) und die 400-Grenzen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_order_and_cursor() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "listbucket";
    for path in ["dir/x", "dir/y", "other/p", "top"] {
        put_ok(&handles[0], bucket, path, "\"e1\"").await;
    }

    // delimiter '/': dir/x + dir/y -> EIN cp "dir/", other/p -> cp "other/",
    // top bleibt Inhalt; sortiert dir/ < other/ < top.
    let expected = vec!["dir/", "other/", "top"];
    for h in handles.iter() {
        let res = list_raw(h, bucket, "", "/", 10, None).await;
        assert_eq!(
            res.status(),
            200,
            "list an jedem Node bedienbar ({})",
            h.rpc_addr
        );
        let body: Value = res.json().await.unwrap();
        let got: Vec<String> = body["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(entry_path)
            .collect();
        assert_eq!(
            got, expected,
            "logische Sicht identisch an {}: handler liest leader-seitig selbst",
            h.rpc_addr
        );
        assert_eq!(body["truncated"], json!(false));
        assert!(body["next_start_after"].is_null());
        // Contents-Eintrag traegt die Record-Felder (etag/size/version).
        let top = &body["entries"][2];
        assert_eq!(top["key"], "top");
        assert_eq!(top["etag"], "\"e1\"");
        assert_eq!(top["size"], 42);
        assert!(top["version"].as_u64().unwrap() >= 1);
    }

    // Seitenhaeufelung max_keys=1..=4: Union == alle logischen Eintraege EXAKT
    // einmal (bei max_keys=1 faellt der Schnitt in die dir/-Gruppe).
    for mk in 1..=4usize {
        let got = list_all(&handles[0], bucket, "", "/", mk).await;
        let paths: Vec<String> = got.iter().map(entry_path).collect();
        assert_eq!(
            paths, expected,
            "cursor-loop bei max_keys={mk} darf nichts duplieren oder fehlen lassen"
        );
    }

    // Ohne delimiter: rohe Schluessel sortiert; Loop deckt alles ab.
    let expected_raw: Vec<String> = ["dir/x", "dir/y", "other/p", "top"]
        .into_iter()
        .map(str::to_string)
        .collect();
    for mk in 1..=5usize {
        let got = list_all(&handles[0], bucket, "", "", mk).await;
        let paths: Vec<String> = got.iter().map(entry_path).collect();
        assert_eq!(paths, expected_raw, "roh-listing max_keys={mk}");
    }

    // 400-Grenzen: verbotener delimiter, NUL in bucket/prefix; unbekannter
    // bucket -> leere Seite (kein Bucket-Register-Check, wie bei put/get).
    let res = list_raw(&handles[0], bucket, "", "?", 10, None).await;
    assert_eq!(res.status(), 400, "delimiter nur '/' oder leer");
    let res = list_raw(&handles[0], bucket, "a\u{0}b", "/", 10, None).await;
    assert_eq!(res.status(), 400, "NUL im prefix");
    let res = list_raw(&handles[0], "b\u{0}", "", "/", 10, None).await;
    assert_eq!(res.status(), 400, "NUL im bucket");
    let res = list_raw(&handles[0], "niemals-gefuellt", "", "/", 10, None).await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["entries"], json!([]));
    assert_eq!(body["truncated"], json!(false));
    let res = reqwest::Client::new()
        .get(url(&handles[0], "/v1/meta/list"))
        .query(&[("prefix", "x")])
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "bucket-Pflicht (Query-Rejection)");
    // Regel 5: der Cursor ueber HTTP ist ein STRING — defekte UTF-8-Bytes
    // (hier percent-kodiertes 0xFF) faellt die Query-Ablehnung mit 400.
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=b&start_after=%ff",
            url(&handles[0], "/v1/meta/list")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "start_after muss gueltiges UTF-8 sein");
    // Review Important 1: dieselbe strenge Grenze fuer prefix UND bucket —
    // defekte Bytes duerfen keinen Silent-Miss (200, leer, truncated=false)
    // aus U+FFFD-Ersatz erzeugen.
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=listbucket&prefix=a%ff",
            url(&handles[0], "/v1/meta/list")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "prefix muss gueltiges UTF-8 sein");
    let res = reqwest::Client::new()
        .get(format!(
            "{}?bucket=%ff&prefix=x",
            url(&handles[0], "/v1/meta/list")
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "bucket muss gueltiges UTF-8 sein");

    // G1-Leader-Route: ohne Secret 401 (nie Handlerkontakt), mit Secret 200
    // am Leader — rohe, praefix-gefiltert sortierte Keys inkl. `bucket\0`;
    // Followers antworten 503 (leader-lokale ReadIndex-Lesung, kein Retry).
    let gkey = meta_group_key(group_id_for_range(b""));
    let res = reqwest::Client::new()
        .get(format!(
            "http://{}/raft/{}/list?prefix=&limit=10",
            handles[0].rpc_addr, gkey
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401, "G1 vor jedem Handler");

    let mut leader_hits = 0usize;
    for h in handles.iter() {
        let res = reqwest::Client::new()
            .get(format!("http://{}/raft/{}/list", h.rpc_addr, gkey))
            .header("x-nodar-raft", support::SECRET)
            .query(&[
                ("prefix", format!("{bucket}\u{0}")),
                ("limit", "10".to_string()),
            ])
            .send()
            .await
            .unwrap();
        match res.status().as_u16() {
            200 => {
                leader_hits += 1;
                let body: Value = res.json().await.unwrap();
                let got: Vec<&str> = body["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| e["key"].as_str().unwrap())
                    .collect();
                assert_eq!(
                    got,
                    vec![
                        "listbucket\0dir/x",
                        "listbucket\0dir/y",
                        "listbucket\0other/p",
                        "listbucket\0top"
                    ],
                    "roher scan: sortiert, nur praefix-treffer"
                );
            }
            503 => {}
            s => panic!("leader-list an {}: status {s}", h.rpc_addr),
        }
    }
    assert_eq!(leader_hits, 1, "genau ein leader liefert die rohe seite");

    // Limit-Grenze der Route: die Pruefung sitzt NACH G1, VOR der
    // Konsenslesung — auf einem Follow waere der Ausgang 400/503 nicht
    // entscheidbar, deshalb nur die 401-Reihenfolge ist hier Beweismittel.
    let res = reqwest::Client::new()
        .get(format!("http://{}/raft/{}/list", handles[0].rpc_addr, gkey))
        .header("x-nodar-raft", support::SECRET)
        .query(&[("prefix", ""), ("limit", "0")])
        .send()
        .await
        .unwrap();
    assert!(
        matches!(res.status().as_u16(), 400 | 503),
        "limit 0: 400 am Leader, 503 am Follow — nie 200: {}",
        res.status()
    );

    for h in handles {
        h.shutdown().await;
    }
}

/// Task 12 Kernzusage: SM-Zaehler -> GET /v1/meta/stats -> Config-Poll ->
/// Planner-Tick -> /v1/status. Nach 100 PUTs meldet der Config-Leader in seinem
/// Status die Gruppe mit writes_1s > 0 und size_bytes >= der exakten
/// Byte-Summe aus bekannten Payloads (Schluessel `bucket++[0]++path` plus
/// MetaRecord-JSON). Zusaetzlich die Form der Stats-Route und is_leader:
/// genau ein Node meldet true, die gelesenen Groessen sind auf allen drei
/// gleich (all-applied-Ack => identische Marker auf allen Replikaten).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_flow_to_config_status() {
    let (_dir, handles) = boot_3().await;

    // T11-Muster: der Planner legt den Init-Shard ohne Seed an.
    wait_until(Duration::from_secs(25), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;

    let bucket = "statsbucket";
    let etag = "\"e\"";
    // Exakte Groessen-Basis: der API legt MetaRecord{etag, size, meta_json} als
    // JSON ab; die Laenge ist unabhaengig von der Feldreihenfolge.
    let value_len = serde_json::to_vec(&json!({
        "etag": etag, "size": Value::Null, "meta_json": Value::Null
    }))
    .unwrap()
    .len();
    let mut expected_size: u64 = 0;
    for i in 0..100 {
        let path = format!("k{i:03}");
        let res = put_raw(
            &handles[0],
            &json!({ "bucket": bucket, "path": path, "etag": etag }),
            false,
        )
        .await;
        assert_eq!(res.status(), 200, "put {i}");
        expected_size += (bucket.len() + 1 + path.len() + value_len) as u64;
    }

    // Der Config-Leader ist uebers Status-Feld identifizierbar (node_id ==
    // config_leader); nur dort pollt der Stats-Loop, nur dort erscheinen
    // meta_stats.
    async fn config_leader(handles: &[NodeHandle]) -> Option<usize> {
        for (i, h) in handles.iter().enumerate() {
            let st = status(h).await;
            if st["config_leader"]
                .as_str()
                .is_some_and(|l| Some(l) == st["node_id"].as_str())
            {
                return Some(i);
            }
        }
        None
    }
    wait_until(Duration::from_secs(20), || async {
        config_leader(&handles).await.is_some()
    })
    .await;
    let li = config_leader(&handles).await.unwrap();

    // Der Poll-Takt ist 10 s; damit zwei aufeinanderfolgende Tastschriften
    // garantiert einen Delta sehen, rieselt der Test waehrend des Wartens
    // Weitereschreibungen nach (Cell: geteilte Leihgabe, AsyncFn-tauglich).
    let gid0 = group_id_for_range(b"").0;
    let probe = std::cell::Cell::new(0usize);
    wait_until(Duration::from_secs(45), || async {
        probe.set(probe.get() + 1);
        let _ = put_raw(
            &handles[li],
            &json!({ "bucket": bucket, "path": format!("probe{}", probe.get() % 7) }),
            false,
        )
        .await;
        let st = status(&handles[li]).await;
        st["meta_stats"].as_array().is_some_and(|a| {
            a.iter().any(|e| {
                e["group_id"] == json!(gid0)
                    && e["writes_1s"].as_u64().unwrap_or(0) > 0
                    && e["size_bytes"].as_u64().unwrap_or(0) >= expected_size
            })
        })
    })
    .await;

    // Ab hier ohne weitere Schreibungen: die Form der Stats-Route und
    // is_leader an allen drei Nodes. Nach dem letzten all-applied-Ack liegen
    // die Marker identisch auf allen Replikaten.
    let mut leader_hits = 0usize;
    let mut sizes: Vec<u64> = Vec::new();
    for h in handles.iter() {
        let res = reqwest::Client::new()
            .get(format!("http://{}/v1/meta/stats", h.rpc_addr))
            .query(&[("group", gid0.to_string())])
            .send()
            .await
            .expect("stats-Route antwortet");
        assert_eq!(res.status(), 200, "stats an jedem Node bedienbar");
        let body: Value = res.json().await.unwrap();
        let arr = body["stats"].as_array().expect("stats-Feld (Array)");
        assert_eq!(arr.len(), 1, "?group= filtert auf die eine Gruppe");
        let e = &arr[0];
        assert_eq!(e["group"], json!(gid0));
        assert!(e["size_bytes"].as_u64().unwrap() >= expected_size);
        assert!(
            e["writes_total"].as_u64().unwrap() >= 100,
            "kumulative Zaehler >= 100 applied puts: {e}"
        );
        if e["is_leader"].as_bool().unwrap() {
            leader_hits += 1;
        }
        sizes.push(e["size_bytes"].as_u64().unwrap());
    }
    assert_eq!(leader_hits, 1, "genau ein Node meldet is_leader=true");
    assert_eq!(sizes[0], sizes[1], "replizierte Zaehler gleich");
    assert_eq!(sizes[1], sizes[2]);

    // 400-Grenze des Filters: group muss eine Zahl sein.
    let res = reqwest::Client::new()
        .get(format!("http://{}/v1/meta/stats", handles[0].rpc_addr))
        .query(&[("group", "keine-zahl")])
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400, "group-Filter numerisch");

    for h in handles {
        h.shutdown().await;
    }
}

/// Task 11 Kernzusage: drei [raft]-Nodes ohne jeden manuellen Schritt — der
/// Planner (Config-Leader, 10-s-Takt) committet den Init-Shard, und die
/// 3-Replika-Meta-Gruppe bildet sich darauf WIRKLICH ueber alle drei Nodes:
/// PUT -> 200 mit all-applied-Ack, GET an allen drei, und der G1-Applied-
/// Zeiger (Muster aus T9) liegt auf allen drei >= Schreib-Index. Beweist
/// zugleich die Gruppenbildung per start_group-Bootstrap-Regel (niedrigste
/// Replica-ID stiftet mit voller Member-Karte, die anderen laufen ohne
/// initialize und werden per Replikation hereingezogen).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planner_legt_init_shard_ohne_seed() {
    let (_dir, handles) = boot_3().await;

    // Kein Seed, kein config_role-Zugriff: status shards==1 auf allen dreien.
    // Budget: 10-s-Takt + 2-s-Watcher, rund 2x Last-Puffer.
    wait_until(Duration::from_secs(25), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;

    // Die geformte Gruppe dient den linearen Schreibpfad: PUT an node0.
    let v = put_ok(&handles[0], "medien", "plan/t11.bin", "\"p1\"").await;
    let version = v["version"].as_u64().expect("version im response");
    for h in handles.iter() {
        let res = get_raw(h, "medien", "plan/t11.bin").await;
        assert_eq!(res.status(), 200, "get an {}: Init-Shard dient", h.rpc_addr);
        let body: Value = res.json().await.unwrap();
        assert_eq!(body["etag"], "\"p1\"");
        assert_eq!(body["version"], version);
    }
    // All-applied direkt bewiesen (nicht nur ueber Leader-GETs): der lokale
    // Applied-Zeiger der Planner-Shard-Gruppe an JEDEM der drei Nodes.
    let gkey = meta_group_key(group_id_for_range(b""));
    for h in handles.iter() {
        let a = applied_at(h, &gkey).await;
        assert!(
            a >= version,
            "node {}: applied {a} muss >= put-version {version} sein (3-Replika-Gruppe ueber alle Nodes)",
            h.rpc_addr
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 13 e2e: Split-Protokoll TEIL A (Quiesce + Learner + Snapshot) ueber die
// node-interne Seam POST /v1/config/split-prepare (G1-Pflicht, Admin-Flaeche
// folgt mit S3). Teil B (Map-Commit + Fencing) ist Task 14.
// ---------------------------------------------------------------------------

/// Abort-Pfad: die rechte Replika-Gemeinschaft enthaelt einen Knoten ohne
/// Adresse im Register (ghost) — der Ship bracht NACH dem Quiesce ab.
/// Zugusagen: Mutter schreibt danach wieder (Quiesce rueckgaengig), die
/// Config-Map bleibt unveraendert, die rechte Gruppe dient nicht (nicht in
/// der Map; ihre /raft-Route darf als Leichnam existieren — T15-GC).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_prepare_and_abort() {
    let (_dir, handles) = cluster_with_shard().await;
    let _ = put_ok(&handles[0], "k", "a1", "alt").await;
    let _ = put_ok(&handles[0], "k", "b1", "alt").await;

    let li = config_leader_idx(&handles).await;
    let gid = group_id_for_range(b"");

    // Ein viertes Mitglied mit toter Adresse (kein Listener auf dem Port) —
    // es ist NICHT Mutter-Replika, also passiert das Quiesce ueber die
    // lebenden laddrs; der Ship bricht erst bei seinem split-start ab,
    // nachdem die Gruppen auf A und B bereits stehen — der Abort muss also
    // gestartete rechte Gruppen zuruecknehmen (Route split-drop).
    let dead = support::reserve_port();
    let ghost = RaftNodeId([0xfe; 16]);
    let join_res = handles[li]
        .config_role()
        .unwrap()
        .execute(ConfigCmd::Join(nodaric_config::PeerWire {
            node_id: ghost.to_string(),
            public_key: "k".into(),
            addr: dead.to_string(),
            metadata_weight: 1,
            data_weight: 0,
            generation: 1,
        }))
        .await;
    assert!(
        matches!(&join_res, Ok(r) if r.ok),
        "ghost-join: {join_res:?}"
    );

    let replicas_r: Vec<String> = vec![
        RaftNodeId::from(&handles[0].node_id).to_string(),
        RaftNodeId::from(&handles[1].node_id).to_string(),
        ghost.to_string(),
    ];
    let (code, body) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(b"k\x00m"),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(
        code, 500,
        "ship bricht nach quiesce ab -> abort mit grund: {body}"
    );
    assert!(
        body["error"].as_str().unwrap_or("").contains("install"),
        "grund nennt die fehlgeschlagene stufe: {body}"
    );

    // Mutter schreibt wieder — der Abort hat das Gate geoeffnet.
    let v = put_ok(&handles[li], "k", "nachabort", "neu").await;
    let version = v["version"].as_u64().expect("version im ack");
    let gkey = meta_group_key(gid);
    for h in handles.iter() {
        assert!(
            applied_at(h, &gkey).await >= version,
            "node {}: writes fliessen nach abort wieder bis an alle replikate",
            h.rpc_addr
        );
    }

    // Config-Map unveraendert: ein Shard, Range unangetastet, keine rechte ID.
    let map = handles[li].config_role().unwrap().local_shard_map().await;
    assert_eq!(map.shards.len(), 1, "kein Split-COMMIT in teil A");
    let mother = &map.shards[&gid];
    assert!(
        mother.end.is_empty() && mother.epoch == 1,
        "range unveraendert"
    );
    assert!(!map.shards.contains_key(&group_id_for_range(b"k\x00m")));
    assert_eq!(status(&handles[li]).await["shards"], json!(1));

    for h in handles {
        h.shutdown().await;
    }
}

/// Erfolgs-Pfad: prepare liefert den Plan und die Mutter bleibt QUIESCED
/// (T14 committet und oeffnet). Reads laufen weiter, PUTs haengen <= Ack-
/// Frist und 503en mit Idempotenzhinweis; die rechte Gruppe traegt exakt
/// die Zeilen >= split_key ab dem stabilen applied-Punkt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_prepare_success_quiesced_writes_hang_then_read_works() {
    let (_dir, handles) = cluster_with_shard().await;
    for path in ["a1", "a2", "b1", "n1", "z9"] {
        let _ = put_ok(&handles[0], "k", path, "s").await;
    }
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(b"k\x00m");
    let rkey = meta_group_key(right_gid);
    let pre_applied = applied_at(&handles[0], &gkey).await;

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let t0 = std::time::Instant::now();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(b"k\x00m"),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(
        code,
        200,
        "prepare gelingt: {plan} — took {:?}",
        t0.elapsed()
    );
    assert!(
        t0.elapsed() < Duration::from_secs(10),
        "prepare ist kein Dauerlauf"
    );

    // Plan-Formen (T6-Halbzeit): links = Mutter-ID mit end=split_key,
    // rechts = neue ID aus der Grenze, beide epoch+1, rechtes Ende offen.
    assert_eq!(plan["left"]["id"], json!(gid.0));
    assert_eq!(plan["left"]["end"], json!([b'k', 0u8, b'm']));
    assert_eq!(plan["left"]["epoch"], json!(2));
    assert_eq!(plan["right"]["id"], json!(right_gid.0));
    assert_eq!(plan["right"]["start"], json!([b'k', 0u8, b'm']));
    assert_eq!(plan["right"]["end"], json!([]));
    assert_eq!(plan["right"]["epoch"], json!(2));
    let stable = plan["stable_applied"].as_u64().expect("stabil-zeugnis");
    assert!(stable >= pre_applied, "impfpunkt >= letzter ack-write");

    // Reads gehen weiter — auch auf der Mutter fuer Rechte-Key-Zugriffe
    // (solange die Map die Mutter noch als Owner nennt, dient sie Superset).
    let g = get_raw(&handles[li], "k", "a1").await;
    assert_eq!(g.status(), 200, "GET auf quiesceder Mutter");
    let g2 = get_raw(&handles[li], "k", "z9").await;
    assert_eq!(
        g2.status(),
        200,
        "rechter key bleibt bis zum commit hier lesbar"
    );

    // PUT haengt <= Ack-Frist (2 s) und 503t mit Idempotenzhinweis.
    let t = std::time::Instant::now();
    let r = put_raw(
        &handles[li],
        &json!({"bucket": "k", "path": "late", "size": 1}),
        false,
    )
    .await;
    assert_eq!(r.status(), 503, "write haengt am gate und 503t");
    assert!(
        t.elapsed() < Duration::from_secs(3),
        "stall bleibt <= ack-frist"
    );
    let text = r.text().await.unwrap_or_default();
    assert!(
        text.contains("retry"),
        "503 traegt den idempotenz-hinweis: {text}"
    );

    // Der applied-Zeiger der Mutter bleibt stehen (Eintrag parkt am Gate).
    let a1 = applied_at(&handles[li], &gkey).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        applied_at(&handles[li], &gkey).await,
        a1,
        "gate haelt den zeiger"
    );

    // Rechte Gruppe auf allen drei Nodes: applied >= stabiler Punkt.
    for h in handles.iter() {
        wait_until(Duration::from_secs(10), || async {
            applied_at(h, &rkey).await >= stable
        })
        .await;
    }

    // Rechte Zeilen == keys >= split_key: direkter G1-List auf der rechten
    // Gruppe (sie steht bewusst NOCH NICHT in der Config-Map — die oeffentliche
    // /v1/meta/list wuerde sie nie anfassen). Pollen bis die Gruppe waehlt.
    let mut entries: Option<Vec<String>> = None;
    let mut last = (0u16, String::new());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while entries.is_none() && tokio::time::Instant::now() < deadline {
        for h in handles.iter() {
            let (code, body) = g1_get(
                h,
                &format!("/raft/{rkey}/list"),
                &[
                    ("prefix", "k\u{0}".to_string()),
                    ("limit", "10".to_string()),
                ],
            )
            .await;
            last = (code, body.to_string());
            if code == 200 {
                let keys: Vec<String> = body["entries"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .map(|e| e["key"].as_str().unwrap_or("").to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                entries = Some(keys);
                break;
            }
        }
        if entries.is_none() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    assert_eq!(
        entries.unwrap_or_else(|| panic!(
            "rechte gruppe waehlt und listet — letzte antwort: {:?}",
            last
        )),
        vec!["k\u{0}n1".to_string(), "k\u{0}z9".to_string()],
        "nur keys >= split_key wandern in die rechte gruppe"
    );

    // Map unveraendert (Teil B committet), Mutter dient Reads weiter.
    assert_eq!(status(&handles[li]).await["shards"], json!(1));

    // Cleanup: Gate wieder oeffnen (T14 wirde committen; hier nur Shutdown-
    // Pflege), damit der Shutdown die geparkten Batches nicht blockiert.
    let _ = g1_post(
        &handles[li],
        &format!("/raft/{gkey}/quiesce"),
        &json!({"gated": false}),
    )
    .await;
    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 14 e2e: Split-Commit (prepare->commit Zwei-Phasen + One-Shot-Seam),
// Fencing (570, Refetch genau einmal, Erschoepfung -> 503) und das
// Routen-Verhalten nach der Map-Aenderung.
// ---------------------------------------------------------------------------

/// Map-Zeugnis einer Adresse: nennt MetaService diese Gruppe laut seiner
/// (watcher-synced) Map noch als Inhaber des Keys? `GET /raft/{g}/owns` (G1).
/// true = der Knoten sieht die ALTE Range — Zeuge fuer Stale-Simulationen.
async fn owns_in_range(h: &NodeHandle, gkey: &str, key: &[u8]) -> bool {
    let (_code, body) = g1_get(h, &format!("/raft/{gkey}/owns"), &[("key_b64", b64(key))]).await;
    body["in_range"].as_bool().unwrap_or(true)
}

/// Fuehrender Index der Meta-Gruppe ueber die Hop-Regel (Muster aus
/// `write_auf_follow_wird_einmal_geforwardet`): hop-markierter PUT dient nur
/// am Leader (200), Followers antworten 503.
async fn meta_leader_idx(handles: &[NodeHandle], bucket: &str) -> usize {
    let mut leader: Option<usize> = None;
    for (i, h) in handles.iter().enumerate() {
        let res = put_raw(
            h,
            &json!({ "bucket": bucket, "path": "probe/leader", "etag": "\"p\"" }),
            true,
        )
        .await;
        match res.status().as_u16() {
            200 => {
                assert!(leader.is_none(), "genau ein leader dient hop-markiert");
                leader = Some(i);
            }
            503 => {}
            s => panic!("hop-put an node {i}: unerwarteter status {s}"),
        }
    }
    leader.expect("ein fuehrender knoten erkannt")
}

/// Mutter-Residuen-GC (Task 15, Deliverable 1b, Ledger-Regel A): ein echter
/// Split hinterlaesst Rechts-Key-Zeilen in der Mutter-Gruppe (Superset, kein
/// SM-Drop). Ein GC-Pass ueber die Seam tilgt NUR diese Meta-Zeilen; danach ist
/// der volle Cursor-Walk unveraendert groen — jeder Schluessel genau einmal,
/// jeder Point-Read bedient (der Inhaber, das rechte Kind, dient die Rechts-Keys
/// weiter). Beweist: Residue-GC beschneidet keine oeffentlich sichtbare Daten.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mother_residue_gc_haelt_owner_walk_groen() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "k";
    // Links und rechts der kinftigen Kante "k\0m".
    for path in ["a", "z"] {
        put_ok(&handles[0], bucket, path, "\"s\"").await;
    }
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let li = config_leader_idx(&handles).await;
    let split_key = b"k\x00m".to_vec();

    // Prepare + ein Rechts-Key-Write im Gate-Fenster → 503 (kann committet
    // sein), drainet nach Commit als RESIDUUM in die Mutter.
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({"group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r}),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");
    let _ = put_raw(
        &handles[li],
        &json!({"bucket": bucket, "path": "z2", "etag": "\"late\""}),
        false,
    )
    .await;
    let (code, _) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit");

    // Warten bis die frische Map auf allen Knoten die Mutter verengt.
    wait_until(Duration::from_secs(30), || async {
        let mut all_fresh = true;
        for h in handles.iter() {
            if owns_in_range(h, &gkey, &split_key).await {
                all_fresh = false;
                break;
            }
        }
        all_fresh
    })
    .await;

    let ml = meta_leader_idx(&handles, bucket).await;
    let (rc, raw) = g1_get(&handles[ml], &format!("/raft/{gkey}/list"), &[]).await;
    if rc == 200 {
        // Residuum kann vorhanden sein (late-write drainete) — nicht erzwingbar.
        let _ = raw;
    }

    // GC-Pass auf JEDEM Knoten gegen die committete Map.
    for h in handles.iter() {
        let (code, body) = g1_post(h, "/v1/config/gc", &json!({})).await;
        assert_eq!(code, 200, "gc @{}: {body}", h.rpc_addr);
    }

    // Nach dem GC: der volle Cursor-Walk ist unveraendert groen — jeder
    // Schluessel genau einmal (a, z von der Genesis; z2 falls committet).
    let all = list_all(&handles[ml], bucket, "", "", 100).await;
    let keys: Vec<String> = all
        .iter()
        .filter_map(|e| e["key"].as_str().map(str::to_string))
        .collect();
    assert!(keys.contains(&"a".to_string()), "links bleibt: {keys:?}");
    assert!(keys.contains(&"z".to_string()), "rechts dient: {keys:?}");
    // Kein Double: jeder Key genau einmal.
    let mut uniq = keys.clone();
    uniq.sort();
    uniq.dedup();
    assert_eq!(
        uniq.len(),
        keys.len(),
        "genau einmal ueber die Kinder: {keys:?}"
    );

    // Point-Reads beider Kinder bedienbar.
    for path in ["a", "z"] {
        let g = get_raw(&handles[ml], bucket, path).await;
        assert_eq!(g.status(), 200, "read {path} nach gc");
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// Kernzusage Task 14 (Brief Schritt 1 + Deliverables 2/4/7): Drei-Node-
/// Cluster, Seedschluessel ueber die kunftige Split-Kante, Zwei-Phasen-Split
/// (prepare -> commit) ueber die G1-Seams. Beweist:
///
/// * Routing nach frischer Map: linker PUT wendet die MUTTER (applied der
///   Mutter steigt, die rechte Gruppe bleibt exakt stehen), rechter PUT
///   wendet die rechte Gruppe auf ALLEN drei Replikaten, Mutter bleibt;
/// * Stale-Node-Fencing: ein in der Map-Sync ANGEHALTENER Node (Seam
///   `set_map_frozen` — die einzige saubere Injektion ohne Produktions-Umweg,
///   dokumentiert) pinnt im Forward die alte Mutter; das frische Ziel antwortet
///   570, der Anrufer refetcht genau einmal, die zweite 570 -> 503 — und der
///   Schluessel wurde nirgends ausgefuehrt. Nach dem Auftauen landet derselbe
///   Schluessel korrekt im rechten Kind;
/// * externe 570-Sichtbarkeit: pinnt ein Client am Mutter-Leader direkt die
///   Mutter fuer einen Rechts-Key, antwortet die oeffentliche Flaeche
///   `570 { "shard": <rechts>, "epoch": 2 }`; der kontrakttreue Retry (ohne
///   Pin) bekommt 200;
/// * Gate-Fenster-503 -> Retry nach Commit landet rechts; die Mutter traegt
///   das alte RESIDUUM (G1-Rohtest mit dem alten etag sichtbar), die
///   oeffentliche Lesung liefert den neuen Wert — Residuen beschatten nicht;
/// * List (T10-nachtraeglich, Deliverable 7): Cursor-Schleifen ueber beide
///   Kinder liefern jeden Schluessel GENAU EINMAL; die Common-Prefix-Gruppe
///   "dir/" spannt die Split-Kante und erscheint genau einmal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_routes_writes_correctly() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "b";
    let probe_bucket = "probe";
    let split_key: Vec<u8> = b"b\x00dir/az".to_vec();
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);

    // Seeds vor dem Split: links a, dir/a; rechts dir/b, z. (dir/-Gruppe
    // spannt spaeter die Kante: dir/a links, dir/b rechts.)
    let mut last_v = 0u64;
    for path in ["a", "dir/a", "dir/b", "z"] {
        let v = put_ok(&handles[0], bucket, path, "\"s\"").await;
        last_v = v["version"].as_u64().unwrap();
    }

    let li = config_leader_idx(&handles).await;
    let ml = meta_leader_idx(&handles, probe_bucket).await;
    // Stale-Simulation: ein NICHT-fuehrender Mutter-Knoten haelt seinen
    // Meta-Map-Sync fest; seine Writes muessen als pinnende Forwards in die
    // 570-Kette laufen.
    let stale = (ml + 1) % handles.len();
    let fresh = (stale + 1) % handles.len();
    handles[stale].meta().unwrap().set_map_frozen(true);

    // --- TEIL A ueber die Seam ---
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(&split_key),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(code, 200, "prepare gelingt: {plan}");
    let stable = plan["stable_applied"].as_u64().unwrap();
    assert!(stable >= last_v, "impfpunkt >= letzter ackter write");

    // Im Gate-Fenster: PUT haengt an der Ack-Frist -> 503 mit Idempotenz-
    // hinweis. Der Eintrag wird dennoch committet (das Gate parkt nur den
    // Apply) — nach dem Release drainet er als RESIDUUM in die Mutter.
    let r = put_raw(
        &handles[li],
        &json!({"bucket": bucket, "path": "late", "etag": "\"old\""}),
        false,
    )
    .await;
    assert_eq!(r.status(), 503, "write haengt am gate");
    assert!(r.text().await.unwrap_or_default().contains("retry"));

    // --- TEIL B ueber die Seam ---
    let t0 = std::time::Instant::now();
    let (code, cplan) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit gelingt: {cplan} — {:?}", t0.elapsed());
    // Zeuge aus TEIL A bleibt untere Schranke; ein (legitimer) Re-Prepare
    // unter Last verschiebt den Impfpunkt nach oben, nie nach unten.
    let cstable = cplan["stable_applied"].as_u64().unwrap();
    assert!(
        cstable >= stable,
        "commit-zeuge monoton: {cstable} >= {stable}"
    );
    assert!(
        t0.elapsed() < Duration::from_secs(30),
        "commit haelt das fenster eng: {:?}",
        t0.elapsed()
    );

    // Frische Map auf allen nicht-angehaltenen Knoten; der angehaltene haelt
    // bewusst die alte Sicht (Injektions-Zeuge).
    wait_until(Duration::from_secs(30), || async {
        let mut fresh_all = true;
        for (i, h) in handles.iter().enumerate() {
            if i == stale {
                continue;
            }
            if owns_in_range(h, &gkey, &split_key).await {
                fresh_all = false;
                break;
            }
        }
        fresh_all
    })
    .await;
    assert!(
        owns_in_range(&handles[stale], &gkey, &split_key).await,
        "angehaltener node haelt die alte map"
    );

    // --- applied-Beweise des Routings ---
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut base_r = Vec::new();
    for h in handles.iter() {
        base_r.push(applied_at(h, &rkey).await);
    }
    // Linker Schluessel: die Mutter rueckt, die rechte Gruppe bleibt stehen.
    let v = put_ok(&handles[fresh], bucket, "after1", "\"L\"").await;
    let vg = v["version"].as_u64().unwrap();
    for (i, h) in handles.iter().enumerate() {
        assert!(
            applied_at(h, &gkey).await >= vg,
            "node {}: linker write wendet die MUTTER bis {vg}",
            h.rpc_addr
        );
        assert_eq!(
            applied_at(h, &rkey).await,
            base_r[i],
            "node {}: linker write laesst die rechte gruppe exakt stehen",
            h.rpc_addr
        );
    }
    // Rechter Schluessel: die rechte Gruppe rueckt auf ALLEN drei Replikaten
    // (Log-Replikation braucht keinen frischen Map-Sync), die Mutter nicht.
    let v = put_ok(&handles[fresh], bucket, "zafter", "\"R\"").await;
    let vr = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= vr,
            "node {}: rechter write wendet die RECHTE gruppe bis {vr}",
            h.rpc_addr
        );
        assert_eq!(
            applied_at(h, &gkey).await,
            vg,
            "node {}: rechter write ruehrt nicht an der mutter",
            h.rpc_addr
        );
    }

    // --- Residuum: in der Mutter vorhanden, der oeffentlichen Sicht fremd ---
    // G1-Rohtest der Mutter am Leader: Rechts-Keys (dir/b, z und das
    // gate-503-"late" mit ALT etag) stehen weiter in der Mutter-redb.
    let (_c, raw) = g1_get(
        &handles[ml],
        &format!("/raft/{gkey}/list"),
        &[("prefix", format!("{bucket}\u{0}")), ("limit", "50".into())],
    )
    .await;
    let hits: Vec<(&str, &str)> = raw["entries"]
        .as_array()
        .expect("rohe mutter-liste")
        .iter()
        .map(|e| {
            (
                e["key"].as_str().unwrap_or(""),
                e["value"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert!(
        hits.iter().any(|(k, _)| *k == "b\0dir/b"),
        "residuum dir/b: {hits:?}"
    );
    assert!(
        hits.iter().any(|(k, _)| *k == "b\0z"),
        "residuum z: {hits:?}"
    );
    assert!(
        hits.iter()
            .any(|(k, v)| *k == "b\0late" && v.contains("old")),
        "gate-503-write drainet als ALTRESIDUUM in die mutter: {hits:?}"
    );
    // Retry des 503-Writes NACH dem Commit: landet im RECHTEN Kind (frische
    // Map); die oeffentliche Lesung sieht nur den neuen Wert — die
    // Mutter-Zeile beschattet nichts.
    let v2 = put_ok(&handles[fresh], bucket, "late", "\"new\"").await;
    let v2n = v2["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= v2n,
            "node {}: retry-write wendet die rechte gruppe",
            h.rpc_addr
        );
    }
    for h in handles.iter() {
        let res = get_raw(h, bucket, "late").await;
        if h.rpc_addr == handles[stale].rpc_addr {
            // Der angehaltene Knoten ist GERECHTFERTIGG fenced: seine alte Map
            // pinnt die Mutter, die frischen Ziele antworten 570 -> nach dem
            // einen Refetch 503. Der Retry nach dem Auftauen prueft unten.
            assert_eq!(
                res.status(),
                503,
                "stale node liest rechts-range key nicht von der mutter"
            );
            continue;
        }
        assert_eq!(res.status(), 200);
        let body: Value = res.json().await.unwrap();
        assert_eq!(
            body["etag"], "\"new\"",
            "oeffentliche lesung = rechts-neu an {}",
            h.rpc_addr
        );
    }

    // --- Externe 570-Sichtbarkeit (oeffentliche Flaeche, gepinnt) ---
    let res = reqwest::Client::new()
        .post(url(&handles[ml], "/v1/meta/put"))
        .header("x-nodar-meta-group", gid.0.to_string())
        .json(&json!({"bucket": bucket, "path": "pinprobe", "etag": "\"P\""}))
        .send()
        .await
        .expect("node antwortet");
    let code = res.status().as_u16();
    let body: Value = res.json().await.unwrap_or_default();
    assert_eq!(code, 570, "570 not_shard_owner: {body}");
    assert_eq!(body["shard"], json!(right_gid.0), "ziel = das rechte kind");
    assert_eq!(
        body["epoch"],
        json!(2),
        "epoch des ziels aus der frischen map"
    );
    // 570 fuehrt NICHTS aus: der Key existiert nirgends.
    assert_eq!(
        get_raw(&handles[fresh], bucket, "pinprobe").await.status(),
        404
    );
    // Kontrakttreuer Client: Map refetchen, einmal wiederholen (ohne pin) -> 200.
    let v = put_ok(&handles[ml], bucket, "pinprobe", "\"P2\"").await;
    assert!(v["version"].as_u64().unwrap() >= 1);

    // --- Angehaltener Node: pinn-forward -> 570 -> einmal refetch -> 570 -> 503 ---
    let r = put_raw(
        &handles[stale],
        &json!({"bucket": bucket, "path": "r1", "etag": "\"V1\""}),
        false,
    )
    .await;
    let code = r.status();
    let text = r.text().await.unwrap_or_default();
    assert_eq!(code, 503, "570x2 erschoepft den refetch: {text}");
    assert!(text.contains("fencing"), "grund nennt das fencing: {text}");
    assert!(
        text.contains("retry"),
        "idempotenz-hinweis bleibt am write-503: {text}"
    );
    assert_eq!(
        get_raw(&handles[fresh], bucket, "r1").await.status(),
        404,
        "der erschöpfte versuch fuehrte zu keinem eintrag"
    );

    // --- Auftauen: Map + rechte Gruppe holen nach, Retry landet rechts ---
    handles[stale].meta().unwrap().set_map_frozen(false);
    wait_until(Duration::from_secs(30), || async {
        !owns_in_range(&handles[stale], &gkey, &split_key).await
            && handles[fresh].meta().unwrap().shard(right_gid).is_some()
            && handles[stale].meta().unwrap().shard(right_gid).is_some()
    })
    .await;
    let v = put_ok(&handles[stale], bucket, "r1", "\"V1\"").await;
    let vr1 = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= vr1,
            "node {}: aufgetauter write wendet die rechte gruppe",
            h.rpc_addr
        );
        assert_eq!(
            applied_at(h, &gkey).await,
            vg,
            "mutter bleibt auf dem links-stand {vg}"
        );
    }

    // --- Konsistenz ueber alle Nodes ---
    for path in [
        "a", "dir/a", "dir/b", "z", "after1", "zafter", "late", "r1", "pinprobe",
    ] {
        let want: Value = get_raw(&handles[fresh], bucket, path)
            .await
            .json()
            .await
            .unwrap();
        for h in handles.iter() {
            let res = get_raw(h, bucket, path).await;
            assert_eq!(res.status(), 200, "get {path} an {}", h.rpc_addr);
            let body: Value = res.json().await.unwrap();
            assert_eq!(body["etag"], want["etag"], "wert konsistent: {path}");
            assert_eq!(body["version"], want["version"]);
        }
    }

    // --- List ueber beide Kinder (T10-Boundary, Deliverable 7) ---
    let all = list_all(&handles[fresh], bucket, "", "", 3).await;
    let paths: Vec<String> = all.iter().map(entry_path).collect();
    let mut expect_raw: Vec<String> = [
        "a", "after1", "dir/a", "dir/b", "late", "pinprobe", "r1", "z", "zafter",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    expect_raw.sort();
    assert_eq!(paths, expect_raw, "union ueber beide kinder: exakt einmal");
    // Delimiter: die Gruppe "dir/" SPANNT die Split-Kante (dir/a links,
    // dir/b rechts) — ueber jede Seitengroesse hinweg genau EIN cp-Eintrag.
    for mk in 1..=3usize {
        let got = list_all(&handles[fresh], bucket, "", "/", mk).await;
        let cps: Vec<&str> = got
            .iter()
            .filter(|e| e["prefix"].is_string())
            .map(|e| e["prefix"].as_str().unwrap())
            .collect();
        assert_eq!(
            cps,
            vec!["dir/"],
            "cp 'dir/' genau einmal bei max_keys={mk}"
        );
    }

    // --- One-Shot-Seam (T16-CLI-Ruf): verketteter Split des rechten Kinds ---
    let (code, p2) = g1_post(
        &handles[li],
        "/v1/config/split",
        &json!({
            "group": right_gid.0,
            "split_key_b64": b64(b"b\x00z"),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(code, 200, "one-shot split auf rechts: {p2}");
    assert_eq!(p2["left"]["id"], json!(right_gid.0));
    assert_eq!(p2["right"]["id"], json!(group_id_for_range(b"b\x00z").0));
    assert_eq!(
        p2["left"]["epoch"],
        json!(3),
        "zweiter split hebt die epoch erneut"
    );
    wait_until(Duration::from_secs(30), || async {
        let mut drei = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(3) {
                drei = false;
                break;
            }
        }
        drei
    })
    .await;
    // "zafter"/"z" (>= b\0z) wohnen jetzt in Kind Nr. 3, "late" bleibt im
    // linken — Lesungen unveraendert, die Union bleibt exakt einmal.
    let body: Value = get_raw(&handles[fresh], bucket, "zafter")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"R\"");
    let body: Value = get_raw(&handles[fresh], bucket, "late")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"new\"");
    let all = list_all(&handles[fresh], bucket, "", "", 2).await;
    let paths: Vec<String> = all.iter().map(entry_path).collect();
    assert_eq!(paths, expect_raw, "union ueber drei kinder: exakt einmal");

    for h in handles {
        h.shutdown().await;
    }
}

/// T13-Pflichtluecke (a) — CRASH IM GATE: das Gate ist RAM-only; ein Restart
/// (hier simuliert durch manuelles Unquiesce auf allen drei Knoten) oeffnet es
/// und ackt Schreibungen ueber `stable_applied` hinaus. Der Commit darf dann
/// NICHT blind committen: Witness -> Abort -> Re-Prepare -> Commit. Beweist:
/// der returnierte Plan traegt einen hoeheren Impfpunkt, und die im
/// Wiedereroeffnet-Fenster geackte Schreibung steckt in der Genesis der
/// rechten Gruppe (oeffentliche Lesung nach dem Split) — kein Datenverlust,
/// kein Blindflug.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_commit_reprepares_after_gate_reopen() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let split_key: Vec<u8> = b"g\x00m".to_vec();
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);
    for path in ["a1", "z9"] {
        put_ok(&handles[0], bucket, path, "\"s\"").await;
    }

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(&split_key),
            "replicas_r": replicas_r,
        }),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");
    let stable = plan["stable_applied"].as_u64().unwrap();

    // Crash-Simulation: Gate auf allen Knoten von Hand oeffnen (nach einem
    // echten Restart waere es ohnehin offen — es ist nicht persistiert).
    for h in handles.iter() {
        let (c, _b) = g1_post(
            h,
            &format!("/raft/{gkey}/quiesce"),
            &json!({ "gated": false }),
        )
        .await;
        assert_eq!(c, 200);
    }
    // ... und eine RECHTE Schreibung wird im offenen Fenster geackt: sie liegt
    // ueber stable und fehlt der alten rechten Genesis.
    let v = put_ok(&handles[li], bucket, "n2", "\"mid\"").await;
    let sn = v["version"].as_u64().unwrap();
    assert!(
        sn > stable,
        "ack im wiedereroeffneten fenster ueber stable: {sn} > {stable}"
    );

    // Commit mit dem VERALTETEN Plan: Witness fails -> Abort (inkl. reset der
    // rechten Gruppe) -> Re-Prepare -> Commit. 200 mit frischem stable.
    let (code, p2) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "witness-zyklus committet zuletzt: {p2}");
    let stable2 = p2["stable_applied"].as_u64().unwrap();
    assert!(
        stable2 >= sn,
        "re-prepare impft den AKTUELLEN stand: {stable2} >= {sn}"
    );
    assert_ne!(
        stable2, stable,
        "plan wurde ausgetauscht (beweis: re-prepare)"
    );

    // Nach dem Split: die im Fenster geackte Schreibung ist in der Genesis des
    // rechten Kinds — oeffentliche Lesung an allen Nodes liefert "mid".
    wait_until(Duration::from_secs(30), || async {
        let mut zwei = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                zwei = false;
                break;
            }
        }
        zwei
    })
    .await;
    for h in handles.iter() {
        let res = get_raw(h, bucket, "n2").await;
        assert_eq!(res.status(), 200, "n2 lesbar an {}", h.rpc_addr);
        let body: Value = res.json().await.unwrap();
        assert_eq!(
            body["etag"], "\"mid\"",
            "kein datenverlust durch crash-in-gate"
        );
    }
    // Writes fliessen weiter, beide Kinder werden korrekt adressiert.
    let vl = put_ok(&handles[0], bucket, "a2", "\"L\"").await;
    put_ok(&handles[0], bucket, "zz", "\"R\"").await;
    let a2 = vl["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(applied_at(h, &gkey).await >= a2, "links wendet die mutter");
        assert!(
            applied_at(h, &rkey).await >= stable2,
            "rechte gruppe dient ab ihrem impfpunkt"
        );
    }

    for h in handles {
        h.shutdown().await;
    }
}

/// T13-Pflichtluecke (b) — FESTGEKAEMTES GATE: der Rollback-POST kann
/// scheitern (Netz/Multi-Timeout), ohne TTL bliebe die Mutter fuer immer
/// blockiert. Beweist den Backstop: ein vergessenes Gate entlaesst sich nach
/// seiner Frist selbst (hier via `ttl_ms` verkuerzt), Writes fliessen wieder,
/// und die Map bleibt unveraendert (Auto-Release ist kein Split).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gate_ttl_releases_abandoned_gate() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let last = put_ok(&handles[0], bucket, "a1", "\"s\"").await;
    let lv = last["version"].as_u64().unwrap();

    let li = config_leader_idx(&handles).await;
    let (code, _plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({
            "group": gid.0,
            "split_key_b64": b64(b"g\x00m"),
            "replicas_r": handles
                .iter()
                .map(|h| RaftNodeId::from(&h.node_id).to_string())
                .collect::<Vec<_>>(),
        }),
    )
    .await;
    assert_eq!(code, 200, "prepare gated die mutter");
    // Kein Commit, kein Unquiesce — der Treiber ist "abgestuerzt". Stattdessen
    // setzt die Seam die Frist von Hand kurz (ttl_ms; Normalbetrieb: 10 s).
    for h in handles.iter() {
        let (c, _b) = g1_post(
            h,
            &format!("/raft/{gkey}/quiesce"),
            &json!({ "gated": true, "ttl_ms": 700 }),
        )
        .await;
        assert_eq!(c, 200);
    }
    tokio::time::sleep(Duration::from_millis(1400)).await;

    // Auto-Release: die Mutter schreibt wieder, ohne dass jemand sie geoeffnet
    // haette — und ohne jede Map-Aenderung.
    let res = put_raw(
        &handles[0],
        &json!({ "bucket": bucket, "path": "after-ttl", "etag": "\"flow\"" }),
        false,
    )
    .await;
    let code = res.status();
    let text = res.text().await.unwrap_or_default();
    assert_eq!(code, 200, "gate TTL entlaesst, writes fliessen: {text}");
    let v = serde_json::from_str::<Value>(&text).unwrap();
    assert!(v["version"].as_u64().unwrap() > lv);
    for h in handles.iter() {
        assert_eq!(
            status(h).await["shards"],
            json!(1),
            "keine map-aenderung durch ttl"
        );
        assert!(
            owns_in_range(h, &gkey, b"g\x00m").await,
            "range unveraendert"
        );
    }
    let body: Value = get_raw(&handles[0], bucket, "after-ttl")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(body["etag"], "\"flow\"");

    for h in handles {
        h.shutdown().await;
    }
}

/// T14-Review C1 (Regression): der Reset-/Drop-Guard muss die COMMITTETE
/// Config-Map lesen, nicht die <=2-s-Watcher-Kopie. Nach einem echten Commit
/// steht die rechte Gruppe in beiden Karten — split-reset und split-drop auf
/// ihren Knoten muessen 409 geben UND die Zeilen muessen unangetastet bleiben
/// (Datenzerstoerungs-Klasse: ein Guard gegen die aermere Karte liess den
/// Purge durch).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_reset_refuses_map_live_group() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let split_key: Vec<u8> = b"g\x00m".to_vec();
    let gid = group_id_for_range(b"");
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);
    put_ok(&handles[0], bucket, "a1", "s").await;
    let _ = put_ok(&handles[0], bucket, "z9", "keep").await;

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({ "group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r }),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");
    let (code, _c) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit");
    wait_until(Duration::from_secs(30), || async {
        let mut zwei = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                zwei = false;
            }
        }
        zwei
    })
    .await;

    // Baseline: rechte Gruppe dient und traegt ihre Zeilen.
    let mut base_applied = Vec::new();
    for h in handles.iter() {
        base_applied.push(applied_at(h, &rkey).await);
    }
    let mut leader_hits = 0usize;
    for h in handles.iter() {
        let (c, body) = g1_get(
            h,
            &format!("/raft/{rkey}/list"),
            &[("prefix", format!("{bucket}\u{0}")), ("limit", "10".into())],
        )
        .await;
        if c == 200 {
            leader_hits += 1;
            let keys: Vec<&str> = body["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["key"].as_str().unwrap_or(""))
                .collect();
            assert_eq!(
                keys,
                vec!["g\0z9"],
                "rechte zeilen vor dem versuch: {keys:?}"
            );
        }
    }
    assert_eq!(leader_hits, 1, "genau ein right-leader listet");

    // Reset/Drop-Versuche auf JEDEM Knoten: beide Verben muessen 409 geben.
    for h in handles.iter() {
        let (c, body) = g1_post(h, &format!("/raft/{rkey}/split-reset"), &json!({})).await;
        assert_eq!(c, 409, "reset auf map-aktive gruppe: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap_or("")
                .contains("in the committed map"),
            "grund nennt die committete map: {body}"
        );
        let (c, _b) = g1_post(h, &format!("/raft/{rkey}/split-drop"), &json!({})).await;
        assert_eq!(c, 409, "drop auf map-aktive gruppe");
    }

    // Bewei der Unversehrtheit: applied unveraendert, Leader listet dieselbe
    // Zeile, neuer Rechts-Write dient weiter (Gruppe weder gestoppt noch
    // gepurged), Oeffentliche Lesung korrekt.
    for (i, h) in handles.iter().enumerate() {
        assert_eq!(
            applied_at(h, &rkey).await,
            base_applied[i],
            "node {}: applied unveraendert nach 409",
            h.rpc_addr
        );
    }
    let v = put_ok(&handles[0], bucket, "z10", "R").await;
    let vz = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &rkey).await >= vz,
            "rechte gruppe dient weiter"
        );
    }
    let g = get_raw(&handles[0], bucket, "z9").await;
    let body: Value = g.json().await.unwrap();
    assert_eq!(body["etag"], "keep");

    for h in handles {
        h.shutdown().await;
    }
}

/// T14-Review C1 (Treiber-Ebene): ein zweiter Prepare fuer dieselbe
/// (old, split_key) NACH dem Commit — der Knoten sieht mit angehaltener
/// Watcher-Kopie noch die volle Mutter-Range und liesse compute_plan
/// passieren — muss am Ship-Vorlauf am 409 des Autoritets-Guards HART
/// abbrechen: kein split-start, kein Install, keine Purge auf der
/// lebenden rechten Gruppe; Rolle-oefnend zurueck (Rollback-Trichter) und
/// die Mutter schreibt sofort wieder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_prepare_after_commit_aborts_not_purges() {
    let (_dir, handles) = cluster_with_shard().await;
    let bucket = "g";
    let split_key: Vec<u8> = b"g\x00m".to_vec();
    let gid = group_id_for_range(b"");
    let gkey = meta_group_key(gid);
    let right_gid = group_id_for_range(&split_key);
    let rkey = meta_group_key(right_gid);
    put_ok(&handles[0], bucket, "a1", "s").await;
    let _ = put_ok(&handles[0], bucket, "z9", "keep").await;

    let li = config_leader_idx(&handles).await;
    let replicas_r: Vec<String> = handles
        .iter()
        .map(|h| RaftNodeId::from(&h.node_id).to_string())
        .collect();
    let (code, plan) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({ "group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r }),
    )
    .await;
    assert_eq!(code, 200, "prepare: {plan}");

    // Watcher-Kopie des Treiber-Knotens einfrieren, DANN committen: li sieht
    // die alte (volle) Range fuer alle Zeit — der zweite Prepare laeuft also
    // deterministisch mit veralteter Sicht gegen die frische Config-Map.
    handles[li].meta().unwrap().set_map_frozen(true);
    let (code, _c) = g1_post(
        &handles[li],
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    assert_eq!(code, 200, "commit (fresh-map-timeout auf li inbegriffen)");
    assert!(
        owns_in_range(&handles[li], &gkey, &split_key).await,
        "li haelt die alte range (Injektion wirkt)"
    );

    // Baseline der rechten Gruppe.
    let mut base_applied = Vec::new();
    for h in handles.iter() {
        base_applied.push(applied_at(h, &rkey).await);
    }

    // Zweiter Prepare, gleiche (old, split_key): Ship-Vorlauf trifft 409 ->
    // HARTER Abbruch (500), nicht Warnung + Weitermarsch.
    let (code, body) = g1_post(
        &handles[li],
        "/v1/config/split-prepare",
        &json!({ "group": gid.0, "split_key_b64": b64(&split_key), "replicas_r": replicas_r }),
    )
    .await;
    assert_eq!(code, 500, "zweiter prepare bricht hart ab: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or("")
            .contains("in the committed map"),
        "grund: rechte gruppe ist map-aktiv: {body}"
    );

    // Unversehrtheit: rechte applied unveraendert (kein stop/purge/rewrite),
    // ihre Zeile dient, Map unveraendert, und die Mutter schreibt SOFORT
    // wieder (Abort durchlief den Rollback-Trichter — kein Warten auf die
    // Gate-TTL).
    for (i, h) in handles.iter().enumerate() {
        assert_eq!(
            applied_at(h, &rkey).await,
            base_applied[i],
            "node {}: rechte gruppe ueberlebt unveraendert",
            h.rpc_addr
        );
    }
    let mut right_served = false;
    for h in handles.iter() {
        let (c, body) = g1_get(
            h,
            &format!("/raft/{rkey}/list"),
            &[("prefix", format!("{bucket}\u{0}")), ("limit", "10".into())],
        )
        .await;
        if c == 200 {
            let keys: Vec<&str> = body["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["key"].as_str().unwrap_or(""))
                .collect();
            assert!(keys.contains(&"g\0z9"), "rechte zeile intact: {keys:?}");
            right_served = true;
        }
    }
    assert!(right_served, "rechte gruppe dient weiter");
    let t = std::time::Instant::now();
    let v = put_ok(&handles[(li + 1) % handles.len()], bucket, "a2", "L").await;
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "mutter schreibt sofort nach abort (kein TTL-zwang): {:?}",
        t.elapsed()
    );
    let va = v["version"].as_u64().unwrap();
    for h in handles.iter() {
        assert!(
            applied_at(h, &gkey).await >= va,
            "rollback hat alle gates geoeffnet"
        );
    }
    wait_until(Duration::from_secs(20), || async {
        let mut zwei = true;
        for h in handles.iter() {
            if status(h).await["shards"] != json!(2) {
                zwei = false;
            }
        }
        zwei
    })
    .await;

    handles[li].meta().unwrap().set_map_frozen(false);
    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Task 16 e2e: Auto-Split ueber die Planner-Schwelle (meta_split_size_bytes).
// ---------------------------------------------------------------------------

/// Drei [raft]-Nodes mit eigener Auto-Split-Groessenschwelle; uebrige
/// Schwellen bleiben Default (500 Writes/s — hier nie erreicht).
async fn boot_3_split(size: u64) -> (tempfile::TempDir, Vec<NodeHandle>) {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ClusterKey::generate();
    let nodes = [
        plan_node(dir.path(), "a1"),
        plan_node(dir.path(), "a2"),
        plan_node(dir.path(), "a3"),
    ];
    let members = members_of(&nodes);
    let mut handles = Vec::new();
    for n in nodes.iter() {
        let mut cfg = raft_node_config(
            n,
            dir.path(),
            &cluster,
            &members,
            handles.iter().map(|h: &NodeHandle| h.rpc_addr).collect(),
        );
        cfg.raft.as_mut().unwrap().meta_split_size_bytes = Some(size);
        handles.push(start(cfg).await.unwrap());
    }
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if config_version(h).await < 3 {
                return false;
            }
        }
        true
    })
    .await;
    (dir, handles)
}

/// Minimal-PUT ohne etag/size/meta_json: der Zeilenwert ist exakt
/// `{"etag":null,"size":null,"meta_json":null}` = 42 Bytes — damit ist die
/// Gruppengroesse (key.len + value.len ueber alle Zeilen) im Test hart
/// kontrollierbar. 36 Schluessel (7 B key) = 36 x 49 = 1764 B.
async fn put_min(h: &NodeHandle, path: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let res = put_raw(h, &json!({ "bucket": "b", "path": path }), false).await;
        let status = res.status();
        if status == 200 {
            return res.json().await.unwrap();
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("put b/{path}: kein 200, letzter status {status}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Kernzusage Task 16: drei Nodes mit `meta_split_size_bytes = 1024`, ein
/// Shard ueberschreitet die Schwelle — der Planner (Config-Leader, 10-s-Takt)
/// holt den Median-Key beim Shard-Leader und fahret die BESTEHENDE
/// Treiber-Pipeline; die Map zeigt genau zwei Kinder (bei vollem Satz:
/// Zeilen 18/18, je ~880 B < Schwelle — stabil, kein Nachsplit), Writes gehen
/// weiter, sie landen beidseits des Medians beim richtigen Kind, und der
/// Cursor-Walk ueber die Merge-Liste zeigt jeden Schluessel genau einmal.
/// Der Median selbst ist als Range-Zugehoerigkeit assertiert (kein fester
/// Index), damit ein Mid-Write-Flug unter extremer CI-Last nicht am Pin
/// flakt — die 10-s-Ankerlogik macht ihn ohnehin unwahrscheinlich.
///
/// Timing-Anker: der Test wartet auf einen FRISCHEN Stats-Tastbefund mit
/// size 0 (direkt nach einem Planner-Takt) und schreibt erst dann die 36
/// Schluessel — sie spaetestens in den naechsten 10 s durch sind, kann kein
/// Split mitten im Schreibfenster mit Teilmenge starten (das wuerde die
/// Median-Asserts verschieben und ein Kind ueber die Schwelle heben).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_split_schwelle() {
    let (_dir, handles) = boot_3_split(1024).await;

    // (1) Init-Shard vom Planner (T11-Pfad), ohne jeden manuellen Schritt.
    wait_until(Duration::from_secs(30), || async {
        for h in handles.iter() {
            if status(h).await["shards"] != json!(1) {
                return false;
            }
        }
        true
    })
    .await;
    let li = config_leader_idx(&handles).await;
    let gid0 = group_id_for_range(b"");

    // (2) Anker: frischer Stats-Takt mit size 0 (vor jedwedem Write).
    wait_until(Duration::from_secs(45), || async {
        status(&handles[li]).await["meta_stats"]
            .as_array()
            .is_some_and(|a| {
                a.iter()
                    .any(|e| e["group_id"] == json!(gid0.0) && e["size_bytes"] == json!(0))
            })
    })
    .await;

    // (3) 36 Schluessel x 49 B = 1764 B > 1024 (und < 2 x 1024: nach dem
    // Median-Split liegen beide Kinder UNTER der Schwelle -> shards==2 ist
    // der stabile Endstand, nicht ein Durchlaufposten).
    for i in 0..36 {
        put_min(&handles[0], &format!("k{i:04}")).await;
    }

    // (4) Der naechste Takt (10 s) sieht die Ueberschreitung, der Flug
    // (Median-Query + prepare + commit) laeuft ~2-8 s. Budget 90 s: deckt
    // auch einen verpatzten Erstflug mit Ein-Takt-Backoff ab.
    wait_until(Duration::from_secs(90), || async {
        status(&handles[li]).await["shards"] == json!(2)
    })
    .await;

    // (5) Map-Form auf dem Config-Leader: links = Mutter-ID mit dem Median
    // als Ende, rechts = neue ID aus der Grenze, beide epoch 2, Range
    // lückenlos. Der Median-Pin ist als Range-Zugehoerigkeit gefasst
    // (k0001..=k0035): ein Mid-Write-Flug unter extremer CI-Last haette
    // einen anderen count-median — die Invarianten (BEIDE Kinder belegt,
    // Grenze innerhalb der geschriebenen Keys) bleiben deterministisch.
    let map = handles[li].config_role().unwrap().local_shard_map().await;
    assert_eq!(map.shards.len(), 2);
    let left = &map.shards[&gid0];
    let right_ids: Vec<_> = map.shards.keys().copied().filter(|k| *k != gid0).collect();
    assert_eq!(right_ids.len(), 1);
    let right = &map.shards[&right_ids[0]];
    assert!(
        left.end.as_slice() > &b"b\x00k0000"[..] && left.end.as_slice() <= &b"b\x00k0035"[..],
        "split-key liegt innerhalb der geschriebenen keys (median, nicht rand): {:?}",
        String::from_utf8_lossy(&left.end)
    );
    assert_eq!(right.start, left.end);
    assert!(left.start.is_empty() && right.end.is_empty());
    assert_eq!(right.id, group_id_for_range(&left.end));
    assert_eq!((left.epoch, right.epoch), (2, 2));

    // (6) Writes laufen weiter und landen beidseits des Medians beim
    // RICHTigen Kind: owns-Zeugnis an BEIDEN Kindern, all-applied-Ack
    // direkt ueber die G1-Applied-Route je Kind bewiesen.
    let vlo = put_min(&handles[0], "a0").await["version"]
        .as_u64()
        .unwrap();
    let vhi = put_min(&handles[0], "zz").await["version"]
        .as_u64()
        .unwrap();
    put_min(&handles[0], "fin").await;
    let lkey = meta_group_key(gid0);
    let rkey = meta_group_key(right.id);
    assert!(
        owns_in_range(&handles[li], &lkey, b"b\x00a0").await,
        "links unter median"
    );
    assert!(
        !owns_in_range(&handles[li], &rkey, b"b\x00a0").await,
        "rechts sieht a0 nicht"
    );
    assert!(
        owns_in_range(&handles[li], &rkey, b"b\x00zz").await,
        "rechts ueber median"
    );
    assert!(
        !owns_in_range(&handles[li], &lkey, b"b\x00zz").await,
        "links sieht zz nicht"
    );
    for h in handles.iter() {
        assert!(
            applied_at(h, &lkey).await >= vlo,
            "all-applied links ({}): {}",
            h.rpc_addr,
            vlo
        );
        assert!(
            applied_at(h, &rkey).await >= vhi,
            "all-applied rechts ({}): {}",
            h.rpc_addr,
            vhi
        );
        for p in ["a0", "zz"] {
            let res = get_raw(h, "b", p).await;
            assert_eq!(
                res.status(),
                200,
                "get {p} an {}: geteilter keyspace",
                h.rpc_addr
            );
        }
    }

    // (7) Cursor-Walk (max_keys 16, Merge ueber beide Kinder): alle 39
    // Schluessel EXAKT einmal und sortiert — keine Duplikate an der Grenze,
    // keine Verluste.
    let seen: Vec<String> = list_all(&handles[0], "b", "", "", 16)
        .await
        .iter()
        .map(entry_path)
        .collect();
    let mut expected: Vec<String> = (0..36).map(|i| format!("k{i:04}")).collect();
    expected.extend(["a0".to_string(), "fin".to_string(), "zz".to_string()]);
    expected.sort();
    assert_eq!(
        seen.len(),
        expected.len(),
        "keine duplikate/fehlstellen im walk"
    );
    assert_eq!(
        seen, expected,
        "vollstandiger sortierter keyspace ueber beide kinder"
    );

    for h in handles {
        h.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Plan 5 Task 3 (schliesst den Plan-3-S2-Fund): Keyspace-Trennung zwischen
// der oeffentlichen /v1/meta-API und dem Objekt-Register. Register-Zeilen
// leben unter DERSELBEN Key-Form (`bucket\0path`, object_key = MetaKey::
// encode) in DERSELBEN Meta-SM — ein Meta-API-Client kann sonst eine
// Register-Zeile mit einem MetaRecord-wert ueberschreiben: parse_register
// scheitert, der S3-GET 500t, und der Chunk-GC zaehlt die Zeile als
// unparsed -> ihre Chunks werden Waisen-Kandidaten. Die Sperre laeuft
// VALUE-level (strenge parse_register-Pruefung, api.rs `register_shaped`):
// eine Zeile, die als ObjectRegister parst, gehoert dem Datenpfad — PUT/
// DELETE darauf -> 400 `register_keyspace`, GET -> 404, LIST laesst sie
// weg. KEINE Key-Migration: Alt-Zeilen sind Register-foermig und sofort
// gefenced. Der Datenpfad selbst (S3 put/get/delete -> commit_register/
// client_write) umgeht die oeffentlichen Handler komplett.
// ---------------------------------------------------------------------------

/// Hex-Kodierung fuer die G1-Register-Route (key_hex/value_hex).
fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Register-Zeile ueber den EIGENEN Datenpfad schreiben: G1-Route
/// `/v1/object/register` (commit_register/client_write). Die Route
/// forwardt selbst NICHT (Ein-Versuch-Muster) — also jeden Knoten
/// versuchen; genau einer ist der Leader der Meta-Gruppe.
async fn register_put(handles: &[NodeHandle], key: &[u8], value: &[u8]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        for h in handles {
            let res = reqwest::Client::new()
                .post(url(h, "/v1/object/register"))
                .header("x-nodar-raft", support::SECRET)
                .json(&json!({ "key_hex": hex(key), "value_hex": hex(value) }))
                .send()
                .await
                .expect("node antwortet");
            if res.status().is_success() {
                return;
            }
            // 503 = Follower (die Route leitet nicht weiter) — naechster
            // Knoten, dann Retry.
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("register_put: kein 200 ueber alle Knoten");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Register-Zeile ueber die G1-Leseroute pruefen (linearisierbar; Follower
/// -> 503, also ebenfalls jeden Knoten versuchen).
async fn register_get(handles: &[NodeHandle], key: &[u8]) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        for h in handles {
            let res = reqwest::Client::new()
                .get(url(h, "/v1/object/register"))
                .header("x-nodar-raft", support::SECRET)
                .query(&[("key_hex", hex(key))])
                .send()
                .await
                .expect("node antwortet");
            if res.status().is_success() {
                return res.json().await.unwrap();
            }
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("register_get: kein 200 ueber alle Knoten");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Kernzusage der Keyspace-Sperre: eine ueber den Datenpfad angelegte
/// Register-Zeile ist fuer die oeffentliche Meta-API unsichtbar und
/// unantastbar — PUT/DELETE darauf 400 `register_keyspace`, GET 404, LIST
/// laesst sie weg, die Zeile selbst ueberlebt. Die Sperre ist WERT-
/// basierend, nicht key-basiert: ein MetaRecord unter DERSELBEN Key-Form
/// (`bucket\0path`, anderes Bucket/Pfad-Kombinat) dient unveraendert.
/// Ausserdem gilt die Sperre ueber den Forward-Pfad (Follow -> Leader):
/// der 400-Koerper uebersteht den Relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_keyspace_fence_von_meta_api() {
    let (_dir, handles) = cluster_with_shard().await;
    // Warmup: Meta-Gruppe in den Lauf bringen (Wahl + Bootstrap).
    put_ok(&handles[0], "warmup", "k", "\"w\"").await;

    // Eine echte Register-Zeile ueber den Datenpfad (G1-Route).
    let reg = nodaric_meta::ObjectRegister {
        size: 7,
        etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
        manifest_hash: [0xAB; 32],
        mtime_ms: 1_764_979_200_000,
        content_type: None,
    };
    let reg_value = nodaric_meta::register_bytes(&reg);
    let reg_key = nodaric_meta::object_key("fence", "obj.bin");
    register_put(&handles, &reg_key, &reg_value).await;

    // (1) PUT auf die Register-Zeile — der Plan-3-S2-Angriff selbst
    // (Ueberschreiben mit MetaRecord-Form) -> 400 `register_keyspace`.
    let res = put_raw(
        &handles[0],
        &json!({
            "bucket": "fence",
            "path": "obj.bin",
            "etag": "\"angreifer\"",
            "size": 1,
        }),
        false,
    )
    .await;
    assert_eq!(res.status(), 400, "PUT auf Register-Zeile gefenced");
    let body: Value = res.json().await.unwrap();
    assert_eq!(
        body["error"], "register_keyspace",
        "Code im 400-Koerper: {body}"
    );

    // (2) GET auf die Register-Zeile -> 404 (fail-closed: die Zeile wird
    // vom Datenpfad bedient; fuer die Meta-API existiert sie nicht —
    // nicht unterscheidbar von einer fehlenden Meta-Zeile, kein Leak).
    let res = get_raw(&handles[0], "fence", "obj.bin").await;
    assert_eq!(res.status(), 404, "GET auf Register-Zeile gefenced");

    // (3) DELETE auf die Register-Zeile -> 400 `register_keyspace`.
    let res = delete_raw(&handles[0], "fence", "obj.bin", false).await;
    assert_eq!(res.status(), 400, "DELETE auf Register-Zeile gefenced");
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["error"], "register_keyspace");

    // (4) LIST laesst die Register-Zeile nicht erscheinen.
    let res = list_raw(&handles[0], "fence", "", "", 10, None).await;
    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert!(
        body["entries"].as_array().unwrap().is_empty(),
        "Register-Zeile nicht gelistet: {body}"
    );

    // (5) Die Zeile ueberlebt (Datenpfad-Eigentum): die G1-Leseroute
    // zeigt denselben Wert — keine der fences hat sie erreicht.
    let got = register_get(&handles, &reg_key).await;
    assert_eq!(got["found"], json!(true));
    assert_eq!(
        got["value_hex"],
        json!(hex(&reg_value)),
        "Register-Zeile unveraendert"
    );

    // (6) Wert-basiert, nicht key-basiert: gleiches Bucket, anderer Pfad —
    // ein MetaRecord unter `bucket\0path` (dieselbe Key-Form wie eine
    // Register-Zeile) dient unveraendert.
    let v = put_ok(&handles[0], "fence", "meta.txt", "\"m1\"").await;
    assert!(v["version"].as_u64().unwrap() >= 1);
    let res = get_raw(&handles[1], "fence", "meta.txt").await;
    assert_eq!(res.status(), 200, "MetaRecord dient weiter");
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["etag"], "\"m1\"");
    let res = delete_raw(&handles[0], "fence", "meta.txt", false).await;
    assert_eq!(res.status(), 204, "MetaRecord-Loeschung weiterhin 204");

    // (7) Sperre ueber den Forward-Pfad: ein Follow-Request wird zum
    // Leader weitergeleitet — DORT laeuft dieselbe Sperre, und der
    // 400-Koerper uebersteht den Relay. Follow finden: hop-markierter PUT
    // -> 503 am Follow (kein zweiter Forward), 200 am Leader (Muster aus
    // write_auf_follow_wird_einmal_geforwardet).
    let mut follow = None;
    for (i, h) in handles.iter().enumerate() {
        let res = put_raw(
            h,
            &json!({ "bucket": "hopfence", "path": format!("p{i}"), "etag": "\"h\"" }),
            true,
        )
        .await;
        if res.status().as_u16() == 503 {
            follow = Some(i);
            break;
        }
    }
    let fi = follow.expect("zwei followers, ein leader");
    let res = put_raw(
        &handles[fi],
        &json!({
            "bucket": "fence",
            "path": "obj.bin",
            "etag": "\"angreifer\"",
            "size": 1,
        }),
        false,
    )
    .await;
    assert_eq!(
        res.status(),
        400,
        "Fence gilt ueber den Forward-Pfad (Follow {fi})"
    );
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["error"], "register_keyspace");

    for h in handles {
        h.shutdown().await;
    }
}
