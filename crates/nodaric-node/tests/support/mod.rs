//! Shared helpers for in-process E2E tests.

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
            // Plan 3, Task 10: S3 port only where the test sets it (s3_listen
            // is overwritten directly on the config struct by the s3 e2e).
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
        // Plan-1 node: without [raft] the node runs membership-only.
        raft: None,
        data: Default::default(),
    }
}

/// Current time as SigV4 pair (scope date, x-amz-date stamp) in the
/// Form `YYYYMMDD` + `YYYYMMDDTHHMMSSZ` (UTC).
///
/// Plan 5, Task 9: SigV4 has a ±15-minute skew window — older fixed
/// date vectors (20200101) were rejected with RequestTimeTooSkewed.
/// The signature logic itself stays unchanged; only the date is
/// computed dynamically (now-oriented). One stamp per request (not
/// per test start), so even long suites stay inside the ±15-minute window.
pub fn now_amz_stamp() -> (String, String) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch?")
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
    panic!("condition not met within {max:?}");
}

// ---------------------------------------------------------------------------
// [raft]-Cluster-Helfer (T8/T9-e2e): statische Member-Liste, feste RPC-Ports
// ---------------------------------------------------------------------------

use nodaric_core::config::RaftSection;

/// Cluster raft secret (G1 header) of the in-process tests.
pub const SECRET: &str = "0707070707070707070707070707070707070707070707070707070707070707";

/// Reserve a port (bind, read, drop) — for addresses that must stay
/// listener-unreachable (e.g. the dead ghost member in
/// `meta_e2e::split_prepare_and_abort`, which explicitly must NOT have a
/// listener). Nodes that start use `plan_node`: its listener stays held until
/// just before start (Task 2 / ledger E, bind-read-drop TOCTOU).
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
    /// Reserved RPC listener, held until `raft_node_config` drops it directly
    /// before node start (Task 2 / ledger E). The earlier
    /// bind-read-drop let a port be stolen between reservation and node bind
    /// (parallel test binary or ephemeral allocator) -> AddrInUse.
    /// As long as the listener holds, no other binder can get the port;
    /// the remaining window only measures the way to the bind in the node.
    held: std::sync::Mutex<Option<std::net::TcpListener>>,
}

/// Create identity in advance (identity file in the later data_dir) and RPC port
/// reserve, so the node ids of the three members are known before the
/// first node with a static member list boots. The listener of the port is
/// bound AND HELD here (not dropped) — `raft_node_config` releases
/// it again, the last helper step before `start()`.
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
    // UI port needs no reservation (nothing advertises it) — fewer
    // bind races with parallel test binaries.
    cfg.node.ui_listen = "127.0.0.1:0".parse().unwrap();
    cfg.node.advertise_addr = p.rpc;
    cfg.raft = Some(RaftSection {
        secret: SECRET.into(),
        store_dir: None,
        members: members.to_vec(),
        // Task 16: Auto-Split-Defaults (64 MiB / 500/s); Tests ueberschreiben
        // the fields as needed directly on the returned config struct.
        meta_split_size_bytes: None,
        meta_split_writes_per_s: None,
    });
    // [raft] nodes need a token: the config join runs over the leader
    // (Spec §4); without a seed the first node itself is possible leader.
    let identity = NodeIdentity::load_or_create(&cfg.node.identity_path).unwrap();
    cfg.cluster.join_token = Some(valid_token(cluster, &identity));
    cfg.cluster.seed = seed;
    // Release the port here: this call is the last helper step before the
    // node start — from now on the port belongs to the kernel bind in `start()`.
    // Multiple calls for the same plan are harmless (take -> None).
    p.held.lock().unwrap().take();
    cfg
}

pub async fn status(h: &NodeHandle) -> serde_json::Value {
    reqwest::get(format!("http://{}/v1/status", h.rpc_addr))
        .await
        .expect("node answers")
        .json()
        .await
        .unwrap()
}

/// Total count of entries in the committed config map (view of the node).
pub async fn config_version(h: &NodeHandle) -> u64 {
    status(h).await["shard_map_version"]
        .as_u64()
        .unwrap_or(u64::MAX)
}
