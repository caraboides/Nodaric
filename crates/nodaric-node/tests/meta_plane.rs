//! Task 8 e2e: die `[raft]`-Sektion im Node-Runtime.
//!
//! Abgedeckt: Plan-1-Verhalten ohne Konfiguration (Routes gar nicht erst
//! gemountet), Bring-up der Config-Gruppe mit drei In-Process-Nodes (Leader,
//! Join-Commits sichtbar, Quorum bei Ausfall, Rejoin nach Restart auf
//! denselben Dateien) und G1 am echten Node-Router (Raft-Routes nur hinter
//! dem Secret).

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use nodaric_core::config::{NodeConfig, RaftSection};
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_node::runtime::{start, NodeError, NodeHandle};
use support::{base_config, member_count, valid_token, wait_until};

/// Cluster-Raft-Secret (G1-Header) aller Tests hier.
const SECRET: &str = "0707070707070707070707070707070707070707070707070707070707070707";
/// Ein falsch herum probiertes Secret ( gleicher Aufbau, anderer Wert ).
const WRONG_SECRET: &str = "0808080808080808080808080808080808080808080808080808080808080808";

/// Port reservieren (binden, lesen, fallen lassen) — Muster wie im
/// Prozess-Helfer, damit die statischen [raft]-Member-Adressen feststehen.
fn reserve_port() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a
}

struct Planned {
    name: &'static str,
    id_hex: String,
    rpc: SocketAddr,
}

/// Identitaet vorab erzeugen (Identity-Datei im spaeteren data_dir) und RPC-Port
/// reservieren, damit die Node-IDs der drei Mitglieder bekannt sind, bevor der
/// erste Node mit statischer Member-Liste bootet.
fn plan_node(dir: &Path, name: &'static str) -> Planned {
    let data = dir.join(name);
    std::fs::create_dir_all(&data).unwrap();
    let identity = NodeIdentity::load_or_create(&data.join("identity.key")).unwrap();
    Planned {
        name,
        id_hex: identity.node_id().to_string(),
        rpc: reserve_port(),
    }
}

fn members_of(nodes: &[Planned]) -> Vec<String> {
    nodes
        .iter()
        .map(|n| format!("{}:{}", n.id_hex, n.rpc))
        .collect()
}

fn raft_node_config(
    p: &Planned,
    dir: &Path,
    cluster: &ClusterKey,
    members: &[String],
    seed: Vec<SocketAddr>,
) -> NodeConfig {
    let mut cfg = base_config(p.name, dir, cluster);
    cfg.node.listen = p.rpc;
    // UI-Port braucht keine Reservierung (nichts advertiset ihn) — weniger
    // Bind-Rennen mit parallel laufenden Test-Binaries.
    cfg.node.ui_listen = "127.0.0.1:0".parse().unwrap();
    cfg.node.advertise_addr = p.rpc;
    cfg.raft = Some(RaftSection {
        secret: SECRET.into(),
        store_dir: None,
        members: members.to_vec(),
    });
    // [raft]-Nodes brauchen ein Token: der Config-Join laeuft ueber den Leader
    // (Spec §4); ohne Seed ist der erste Node selbst moeglicher Leader.
    let identity = NodeIdentity::load_or_create(&cfg.node.identity_path).unwrap();
    cfg.cluster.join_token = Some(valid_token(cluster, &identity));
    cfg.cluster.seed = seed;
    cfg
}

async fn status(h: &NodeHandle) -> serde_json::Value {
    reqwest::get(format!("http://{}/v1/status", h.rpc_addr))
        .await
        .expect("node antwortet")
        .json()
        .await
        .unwrap()
}

/// Gesamtzahl der Eintraege in der committeten Config-Map (Sicht des Nodes).
async fn config_version(h: &NodeHandle) -> u64 {
    status(h).await["shard_map_version"]
        .as_u64()
        .unwrap_or(u64::MAX)
}

/// Ohne `[raft]` bleibt alles beim Plan-1-Zustand: Gossip-Cluster bildet sich,
/// Status meldet Shards null, und die Raft-Routes sind GAR nicht gemountet
/// (G1 am Mount — ohne Secret gibt es keine Route, auch keine 401-Route).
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
    assert_eq!(res.status(), 404, "ohne [raft] keine Raft-Route");
    for h in handles {
        h.shutdown().await;
    }
}

/// Drei In-Process-Nodes mit `[raft]` bilden die Config-Gruppe: Leader-Wahl,
/// Join iber Node-HTTP mit sichtbarem Config-Commit, Quorum-Dienst nach Ausfall
/// von Node 3, und Rejoin von Node 3 auf denselben Dateien ohne Datenverlust.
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

    // Jeder Status zeigt das shards-Feld; die drei Selbst-Commits (Join ueber
    // Node-HTTP, danach Config-Roll commit) sind auf allen drei sichtbar — das
    // beweist gewaehlten Leader AND replikierten Commit.
    wait_until(Duration::from_secs(30), || async {
        config_version(&a).await == 3
            && config_version(&b).await == 3
            && config_version(&c).await == 3
    })
    .await;
    let st = status(&a).await;
    assert!(st["shards"].is_number(), "shards-Feld vorhanden");
    assert_eq!(st["shards"], 0, "Shards legt erst der Planner (Task 11) an");
    assert!(
        st["config_leader"].is_string(),
        "Leader bekannt: {}",
        st["config_leader"]
    );

    // Node c faellt: a und b dienen weiter (Quorum 2/3), Map haelt.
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
    assert_eq!(
        config_version(&a).await,
        3,
        "Config-Map unveraendert intakt"
    );
    assert_eq!(config_version(&b).await, 3);

    // Restart von c auf denselben Dateien: Rejoin ueber Gossip, Config-Inhalt
    // persistent (AC5-Grundlage), und die Gruppe schreibt weiter.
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
        config_version(&c2).await == 3 && member_count(&c2).await >= 3
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
    c2.shutdown().await;
    d.shutdown().await;
}

/// G1 am echten Node-Router: ohne (oder mit falschem) Secret-Header antwortet
/// der Knoten 401, bevor ein Raft-Handler jemals angefasst wird — fuer
/// Config- UND Meta-Gruppenpfade. Der Meta-API-Platzhalter dienet 503.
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
    // Nur ein Knoten bootet; die Peers bleiben weg — Routes sind trotzdem da.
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
    // config-Gruppe (registriert) und ein meta-Pfad (Gruppe existiert noch
    // nicht): in beiden Faellen scheitert ohne Header schon die Auth.
    for (url, ok_status) in [
        (format!("http://{}/raft/config/vote", a.rpc_addr), 400),
        (format!("http://{}/raft/meta-42/append", a.rpc_addr), 404),
    ] {
        let res = client.post(&url).body("{}").send().await.unwrap();
        assert_eq!(res.status(), 401, "ohne Header: {url}");
        let res = client
            .post(&url)
            .header("x-nodar-raft", WRONG_SECRET)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 401, "falsches Secret: {url}");
        // Korrektes Header-Secret: durch G1 durch bis zum Handler — Muell-Body
        // wird zu 400 (registrierte Gruppe) bzw. 404 (unbekannte Gruppe).
        let res = client
            .post(&url)
            .header("x-nodar-raft", SECRET)
            .body("kein json")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), ok_status, "korrektes Secret: {url}");
    }

    // Meta-API: Platzhalter-Router (echte Handler kommen in Task 9).
    let res = reqwest::get(format!("http://{}/v1/meta/get?bucket=b&path=p", a.rpc_addr))
        .await
        .unwrap();
    assert_eq!(res.status(), 503, "meta-API bis T9 nicht bereit");

    a.shutdown().await;
}

/// Fail-fast ohne Panic: `[raft]` gesetzt, aber inkonsistent.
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

    // Zu wenige Mitglieder fuer eine Mehrheit.
    let mut cfg = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg.raft.as_mut().unwrap().members = members[..2].to_vec();
    let err = start(cfg).await.err().expect("fail-fast");
    assert!(
        matches!(&err, NodeError::RaftConfig(m) if m.contains("3 Mitglieder")),
        "{err}"
    );

    // Eigener Node fehlt in der Member-Liste.
    let mut cfg = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg.raft.as_mut().unwrap().members[0] = format!("{}:{}", "aa".repeat(16), nodes[0].rpc);
    let err = start(cfg).await.err().expect("fail-fast");
    assert!(
        matches!(&err, NodeError::RaftConfig(m) if m.contains("nicht in den Mitgliedern")),
        "{err}"
    );

    // Secret hat keine 64 Hex-Zeichen.
    let mut cfg = raft_node_config(&nodes[0], dir.path(), &cluster, &members, vec![]);
    cfg.raft.as_mut().unwrap().secret = "kurz".into();
    let err = start(cfg).await.err().expect("fail-fast");
    assert!(
        matches!(&err, NodeError::RaftConfig(m) if m.contains("secret")),
        "{err}"
    );
}
