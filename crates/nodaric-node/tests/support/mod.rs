//! Geteilte Helfer für In-Process-E2E-Tests.

#![allow(dead_code)]

pub mod process_cluster;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodaric_core::config::{ClusterSection, NodeConfig, NodeSection, Weights};
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_core::join::{JoinClaims, JoinToken};
use nodaric_node::runtime::NodeHandle;

pub fn base_config(name: &str, dir: &std::path::Path, cluster: &ClusterKey) -> NodeConfig {
    use base64::Engine;
    NodeConfig {
        node: NodeSection {
            name: name.into(),
            listen: "127.0.0.1:0".parse().unwrap(),
            ui_listen: "127.0.0.1:0".parse().unwrap(),
            // Plan 3, Task 10: S3-Port nur, wo der Test ihn setzt (s3_listen
            // wird von den s3-e2e direkt am Config-Struct ueberschrieben).
            s3_listen: None,
            advertise_addr: "127.0.0.1:0".parse().unwrap(),
            data_dir: dir.join(name),
            ui_dir: "ui/dist".into(),
            identity_path: dir.join(name).join("identity.key"),
        },
        cluster: ClusterSection {
            id: "test".into(),
            public_key: base64::engine::general_purpose::STANDARD
                .encode(cluster.verifying_key().as_bytes()),
            seed: vec![],
            join_token: None,
        },
        weights: Weights {
            metadata: 5000,
            data: 5000,
        },
        // Plan-1-Knoten: ohne [raft] laeuft der Node mitgliedschaftlich-only.
        raft: None,
        data: Default::default(),
    }
}

/// Aktuelle Zeit als SigV4-Paar (Scope-Datum, x-amz-date-Stempel) in der
/// Form `YYYYMMDD` + `YYYYMMDDTHHMMSSZ` (UTC).
///
/// Plan 5, Task 9: SigV4 hat ein ±15-Minuten-Skew-Fenster — fruehere Fix-
/// Datumsvektoren (20200101) wurden mit RequestTimeTooSkewed abgelehnt.
/// Die Signatur-Logik selbst bleibt unveraendert; nur das Datum wird
/// dynamisch (jetzt-orientiert) berechnet. Ein Stempel pro Request (nicht
/// pro Test-Start), damit auch lange Suiten im ±15-Minuten-Fenster bleiben.
pub fn now_amz_stamp() -> (String, String) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Systemuhr vor Epoch?")
        .as_secs();
    let days = (secs / 86_400) as i64;
    let rest = secs % 86_400;
    // Civil-from-days (Howard Hinnant): Epoch-Tage -> (Jahr, Monat, Tag).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    let date = format!("{y:04}{m:02}{d:02}");
    let amz = format!(
        "{date}T{:02}{:02}{:02}Z",
        rest / 3600,
        (rest % 3600) / 60,
        rest % 60
    );
    (date, amz)
}

pub fn valid_token(cluster: &ClusterKey, identity: &NodeIdentity) -> String {
    use base64::Engine;
    let claims = JoinClaims {
        cluster_id: "test".into(),
        node_id: identity.node_id(),
        public_key: base64::engine::general_purpose::STANDARD
            .encode(identity.public_key().as_bytes()),
        weights: Weights {
            metadata: 5000,
            data: 5000,
        },
        exp: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600,
    };
    JoinToken::issue(cluster, &claims).unwrap()
}

pub async fn member_count(handle: &NodeHandle) -> usize {
    let url = format!("http://{}/v1/status", handle.rpc_addr);
    reqwest::get(&url)
        .await
        .expect("status erreichbar")
        .json::<serde_json::Value>()
        .await
        .expect("status json")["members"]
        .as_array()
        .map(|a| a.len())
        .unwrap_or(0)
}

pub async fn wait_until(max: Duration, f: impl AsyncFn() -> bool) {
    let deadline = std::time::Instant::now() + max;
    while std::time::Instant::now() < deadline {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("Bedingung nicht erfüllt innerhalb {max:?}");
}

// ---------------------------------------------------------------------------
// [raft]-Cluster-Helfer (T8/T9-e2e): statische Member-Liste, feste RPC-Ports
// ---------------------------------------------------------------------------

use nodaric_core::config::RaftSection;

/// Cluster-Raft-Secret (G1-Header) der In-Process-Tests.
pub const SECRET: &str = "0707070707070707070707070707070707070707070707070707070707070707";

/// Port reservieren (binden, lesen, fallen lassen) — fuer Adressen, die ohne
/// Listener unreachable bleiben muessen (z. B. das tote Ghost-Mitglied in
/// `meta_e2e::split_prepare_and_abort`, das explizit KEINEN Listener haben
/// darf). Nodes, die starten, nutzen `plan_node`: dessen Listener bleibt bis
/// kurz vor dem Start gehalten (Task 2 / Ledger E, bind-read-drop TOCTOU).
pub fn reserve_port() -> std::net::SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a
}

pub struct Planned {
    pub name: &'static str,
    pub id_hex: String,
    pub rpc: std::net::SocketAddr,
    /// Reservierter RPC-Listener, gehalten bis `raft_node_config` ihn direkt
    /// vor dem Node-Start fallen laesst (Task 2 / Ledger E). Das fruehere
    /// bind-read-drop liess einen Port zwischen Reservierung und Node-Bind
    /// stehlen (paralleles Test-Binary oder Ephemeral-Allokator) -> AddrInUse.
    /// Solange der Listener haelt, kann kein anderer Binder den Port bekommen;
    /// das Restfenster misst nur noch den Weg bis zum Bind im Node.
    held: std::sync::Mutex<Option<std::net::TcpListener>>,
}

/// Identitaet vorab erzeugen (Identity-Datei im spaeteren data_dir) und RPC-Port
/// reservieren, damit die Node-IDs der drei Mitglieder bekannt sind, bevor der
/// erste Node mit statischer Member-Liste bootet. Der Listener des Ports wird
/// hier GEBUNDEN UND GHALTEN (nicht fallen gelassen) — `raft_node_config` gibt
/// ihn wieder frei, der letzte Helfer-Schritt vor `start()`.
pub fn plan_node(dir: &std::path::Path, name: &'static str) -> Planned {
    let data = dir.join(name);
    std::fs::create_dir_all(&data).unwrap();
    let identity = NodeIdentity::load_or_create(&data.join("identity.key")).unwrap();
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let rpc = l.local_addr().unwrap();
    Planned {
        name,
        id_hex: identity.node_id().to_string(),
        rpc,
        held: std::sync::Mutex::new(Some(l)),
    }
}

pub fn members_of(nodes: &[Planned]) -> Vec<String> {
    nodes
        .iter()
        .map(|n| format!("{}:{}", n.id_hex, n.rpc))
        .collect()
}

pub fn raft_node_config(
    p: &Planned,
    dir: &std::path::Path,
    cluster: &ClusterKey,
    members: &[String],
    seed: Vec<std::net::SocketAddr>,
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
        // Task 16: Auto-Split-Defaults (64 MiB / 500/s); Tests ueberschreiben
        // die Felder bei Bedarf direkt am zurueckgegebenen Config-Struct.
        meta_split_size_bytes: None,
        meta_split_writes_per_s: None,
    });
    // [raft]-Nodes brauchen ein Token: der Config-Join laeuft ueber den Leader
    // (Spec §4); ohne Seed ist der erste Node selbst moeglicher Leader.
    let identity = NodeIdentity::load_or_create(&cfg.node.identity_path).unwrap();
    cfg.cluster.join_token = Some(valid_token(cluster, &identity));
    cfg.cluster.seed = seed;
    // Port hier freigeben: dieser Aufruf ist der letzte Helfer-Schritt vor dem
    // Node-Start — ab jetzt gehoert der Port dem Kernel-Bind in `start()`.
    // Mehrfach-Aufrufe fuer denselben Planned sind harmlos (take -> None).
    p.held.lock().unwrap().take();
    cfg
}

pub async fn status(h: &NodeHandle) -> serde_json::Value {
    reqwest::get(format!("http://{}/v1/status", h.rpc_addr))
        .await
        .expect("node antwortet")
        .json()
        .await
        .unwrap()
}

/// Gesamtzahl der Eintraege in der committeten Config-Map (Sicht des Nodes).
pub async fn config_version(h: &NodeHandle) -> u64 {
    status(h).await["shard_map_version"]
        .as_u64()
        .unwrap_or(u64::MAX)
}
