//! Startet echte nodaric-node-Prozesse über das CLI-Binary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_core::join::{JoinClaims, JoinToken};
use tempfile::TempDir;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub struct NodeProc {
    rpc: SocketAddr,
    dir: PathBuf,
    child: Option<Child>,
}

pub struct ProcessCluster {
    _root: TempDir,
    cluster: ClusterKey,
    nodes: Vec<NodeProc>,
}

/// Freien Port reservieren (binden, lesen, fallen lassen).
fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

impl ProcessCluster {
    pub async fn start(n: usize) -> Result<Self, BoxError> {
        let root = TempDir::new()?;
        let cluster = ClusterKey::generate();
        let mut nodes: Vec<NodeProc> = Vec::new();
        for i in 0..n {
            let dir = root.path().join(format!("node-{i}"));
            std::fs::create_dir_all(&dir)?;
            NodeIdentity::load_or_create(&dir.join("identity.key"))?;
            let rpc: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
            let mut proc = NodeProc {
                rpc,
                dir,
                child: None,
            };
            proc.write_config(&cluster, i > 0)?;
            proc.spawn()?;
            nodes.push(proc);
            if i + 1 < n {
                wait_online(rpc).await;
            }
        }
        Ok(Self {
            _root: root,
            cluster,
            nodes,
        })
    }

    pub async fn status(&self, i: usize) -> serde_json::Value {
        reqwest::get(format!("http://{}/v1/status", self.nodes[i].rpc))
            .await
            .expect("node antwortet")
            .json()
            .await
            .unwrap()
    }

    pub async fn count(&self, i: usize) -> usize {
        self.status(i).await["members"]
            .as_array()
            .map(|m| m.len())
            .unwrap_or(0)
    }

    pub fn stop_node(&mut self, i: usize) {
        if let Some(mut child) = self.nodes[i].child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Gleicher Datenordner => gleiche Identität; nur ein frisches Token.
    pub async fn restart_node(&mut self, i: usize) -> Result<(), BoxError> {
        self.nodes[i].write_config(&self.cluster, true)?;
        self.nodes[i].spawn()
    }

    pub fn shutdown(&mut self) {
        for i in 0..self.nodes.len() {
            self.stop_node(i);
        }
    }
}

/// Warten, bis ein Prozess antwortet (Ports sind vorab reserviert).
async fn wait_online(addr: SocketAddr) {
    let url = format!("http://{addr}/v1/status");
    for _ in 0..100 {
        if reqwest::get(&url).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("node {addr} nicht erreichbar");
}

impl NodeProc {
    fn write_config(&self, cluster: &ClusterKey, join: bool) -> Result<(), BoxError> {
        let identity = NodeIdentity::load_or_create(&self.dir.join("identity.key"))?;
        let public_key =
            base64::engine::general_purpose::STANDARD.encode(cluster.verifying_key().as_bytes());
        let (seed, token) = if join {
            let claims = JoinClaims {
                cluster_id: "e2e".into(),
                node_id: identity.node_id(),
                public_key: base64::engine::general_purpose::STANDARD
                    .encode(identity.public_key().as_bytes()),
                weights: nodaric_core::config::Weights {
                    metadata: 5000,
                    data: 5000,
                },
                exp: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 3600,
            };
            let seed = self.seed_addr();
            (
                format!("seed = [\"{seed}\"]"),
                format!("join_token = \"{}\"", JoinToken::issue(cluster, &claims)?),
            )
        } else {
            ("seed = []".into(), String::new())
        };
        std::fs::write(
            self.dir.join("node.toml"),
            format!(
                r#"[node]
name = "{name}"
listen = "{rpc}"
ui_listen = "{ui}"
advertise_addr = "{rpc}"
data_dir = "{dir}"
ui_dir = "{dir}/ui"
identity_path = "{dir}/identity.key"

[cluster]
id = "e2e"
public_key = "{public_key}"
{seed}
{token}

[weights]
metadata = 5000
data = 5000
"#,
                name = self.dir.file_name().unwrap().to_string_lossy(),
                rpc = self.rpc,
                ui = format!("127.0.0.1:{}", free_port()),
                dir = self.dir.display(),
            ),
        )?;
        Ok(())
    }

    /// Seed: die in node-0's Config hinterlegte Listen-Adresse.
    fn seed_addr(&self) -> SocketAddr {
        // Config von node-0 liegt eine Ebene höher im selben TempDir.
        let zero_toml = self.dir.parent().unwrap().join("node-0").join("node.toml");
        let text = std::fs::read_to_string(zero_toml).unwrap_or_default();
        text.lines()
            .find_map(|l| l.strip_prefix("listen = \"").map(|r| r.trim_matches('"')))
            .and_then(|s| s.parse().ok())
            .expect("seed-Adresse aus node-0 config")
    }

    fn spawn(&mut self) -> Result<(), BoxError> {
        let child = Command::new(env!("CARGO_BIN_EXE_nodaric-node"))
            .args(["node", "--config"])
            .arg(self.dir.join("node.toml"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        self.child = Some(child);
        Ok(())
    }
}

impl Drop for ProcessCluster {
    fn drop(&mut self) {
        self.shutdown();
    }
}
