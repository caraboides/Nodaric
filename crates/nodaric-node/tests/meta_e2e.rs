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
                // Ein Doppel-Add wird mit "existiert bereits" abgewiesen —
                // dann ist der Seed-Zustand ebenfalls erreicht.
                Ok(r) if r.ok || r.reason.as_deref().unwrap_or("").contains("bereits") => {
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
/// unter der bestaetigten Schreib-Index — die Asserts hier fallen dann,
/// waehrend der 200/204-Ack selbst noch groen aussaehe.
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
