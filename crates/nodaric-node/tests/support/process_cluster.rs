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

/// Freien Port reservieren: der Listener wird vom Aufrufer bis kurz vor dem
/// Spawn des Kind-Prozesses GHALTEN und dann fallen gelassen (Task 2 /
/// Ledger E). Das fruehere bind-read-drop liess den Port zwischen
/// Reservierung und Kind-Bind stehlen (paralleles Test-Binary oder
/// Ephemeral-Allokator) -> AddrInUse. Gleiches Muster wie CrashCluster.
fn reserve_port() -> (std::net::TcpListener, SocketAddr) {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let a = l.local_addr().unwrap();
    (l, a)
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
            let (held, rpc) = reserve_port();
            let mut proc = NodeProc {
                rpc,
                dir,
                child: None,
            };
            proc.write_config(&cluster, i > 0)?;
            drop(held); // Port gerade vor dem Spawn freigeben (CrashCluster-Muster)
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
ui_listen = "127.0.0.1:0"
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

// ---------------------------------------------------------------------------
// Task 18: [raft]-Prozess-Cluster — echte Binaries, SIGKILL + Restart auf
// denselben Dateien.
//
// Port-Politik (Ledger E, Port-Race): die Nodes bekommen einen FESTEN
// Portblock (Standard 19801..), NICHT den Ephemeral-Allokator — unterhalb
// des Linux-Range (32768+) und verschoben gegen die dev-cluster-Ports
// (9101–9103), damit kein Kollisionspartner vom OS-Allokator oder vom
// Handbetrieb da ist. Vor dem Start wird jeder Port kurz gebunden (Beleg),
// die Listener direkt vor dem jeweiligen Spawn fallen gelassen; die
// Node-Logs liegen dauerhaft unter /tmp/opencode/nodaric-crash/<tag>/,
// damit ein later assert-Fall die Boot-Spur nicht mit dem TempDir schluckt.
// ---------------------------------------------------------------------------

pub struct RaftProc {
    pub rpc: SocketAddr,
    pub id_hex: String,
    dir: PathBuf,
    child: Option<Child>,
}

pub struct CrashCluster {
    _root: TempDir,
    nodes: Vec<RaftProc>,
    log_dir: PathBuf,
}

/// Log-Verzeichnis ausserhalb des TempDir: Post-mortem nach Panic.
fn crash_logs(tag: &str) -> PathBuf {
    let p =
        PathBuf::from("/tmp/opencode/nodaric-crash").join(format!("{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&p).expect("log-dir anlegbar");
    p
}

impl CrashCluster {
    /// n Nodes mit [raft]-Sektion; Node-Ids werden VOR dem ersten Boot
    /// erzeugt (statiche members-Liste braucht alle). `base` = erste RPC-
    /// Portnummer (rpc_i = base + i). Ist der Block belegt (zwei Testbinary-
    /// Instanzen, Spuerprozess), springt er um 30 auf den naechsten freien
    /// Block — hoechstens dreimal, damit ein echter Konflikt nicht endlos
    /// wartet.
    pub async fn start(tag: &str, n: usize, base: u16) -> Result<Self, BoxError> {
        let mut last: Option<BoxError> = None;
        for shift in 0..3u16 {
            match Self::start_at(tag, n, base + shift * 30).await {
                Err(e) if e.to_string().contains("Address already in use") => {
                    last = Some(e);
                }
                other => return other,
            }
        }
        Err(last.expect("mindestens ein belegung-Fehler"))
    }

    async fn start_at(tag: &str, n: usize, base: u16) -> Result<Self, BoxError> {
        let root = TempDir::new()?;
        let cluster = ClusterKey::generate();
        let log_dir = crash_logs(tag);
        let mut procs: Vec<RaftProc> = Vec::new();
        let mut held = Vec::new();
        for i in 0..n {
            let dir = root.path().join(format!("node-{i}"));
            std::fs::create_dir_all(&dir)?;
            let identity = NodeIdentity::load_or_create(&dir.join("identity.key"))?;
            let rpc: SocketAddr = format!("127.0.0.1:{}", base + i as u16).parse().unwrap();
            let l = std::net::TcpListener::bind(rpc)?; // Block-Beleg
            held.push(l);
            procs.push(RaftProc {
                rpc,
                id_hex: identity.node_id().to_string(),
                dir,
                child: None,
            });
        }
        let members: Vec<String> = procs
            .iter()
            .map(|p| format!("{}:{}", p.id_hex, p.rpc))
            .collect();
        let members_toml = members
            .iter()
            .map(|m| format!("\"{m}\""))
            .collect::<Vec<_>>()
            .join(", ");
        for (i, p) in procs.iter().enumerate() {
            let seed = if i == 0 {
                "seed = []".to_string()
            } else {
                format!("seed = [\"{}\"]", procs[0].rpc)
            };
            let identity = NodeIdentity::load_or_create(&p.dir.join("identity.key"))?;
            let public_key = base64::engine::general_purpose::STANDARD
                .encode(cluster.verifying_key().as_bytes());
            let claims = JoinClaims {
                cluster_id: "crash".into(),
                node_id: identity.node_id(),
                public_key: base64::engine::general_purpose::STANDARD
                    .encode(identity.public_key().as_bytes()),
                weights: nodaric_core::config::Weights {
                    metadata: 5000,
                    data: 5000,
                },
                exp: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 3600,
            };
            std::fs::write(
                p.dir.join("node.toml"),
                format!(
                    r#"[node]
name = "node-{i}"
listen = "{rpc}"
ui_listen = "127.0.0.1:0"
advertise_addr = "{rpc}"
data_dir = "{dir}"
ui_dir = "{dir}/ui"
identity_path = "{dir}/identity.key"

[cluster]
id = "crash"
public_key = "{public_key}"
{seed}
join_token = "{token}"

[weights]
metadata = 5000
data = 5000

[raft]
secret = "{secret}"
members = [{members_toml}]
"#,
                    rpc = p.rpc,
                    dir = p.dir.display(),
                    token = JoinToken::issue(&cluster, &claims)?,
                    secret = super::SECRET,
                ),
            )?;
        }
        let mut c = Self {
            _root: root,
            nodes: procs,
            log_dir,
        };
        for i in 0..n {
            drop(held.remove(0)); // Port just vor dem Spawn freigeben
            c.spawn(i)?;
            wait_online(c.nodes[i].rpc).await;
        }
        Ok(c)
    }

    fn spawn(&mut self, i: usize) -> Result<(), BoxError> {
        let p = &self.nodes[i];
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_dir.join(format!("node-{i}.log")))?;
        let err = log.try_clone()?;
        let child = Command::new(env!("CARGO_BIN_EXE_nodaric-node"))
            .args(["node", "--config"])
            .arg(p.dir.join("node.toml"))
            // Lastdisziplin in der vollen Workspace-Suite: Tokio liest diese
            // Variable; 2 Worker reichen fuer localhost-E2E und halten die
            // Ledger-Flake-Klasse "Hunger unter Volllast" klein (Ledger E).
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()?;
        self.nodes[i].child = Some(child);
        Ok(())
    }

    /// SIGKILL (kein SIGTERM — die Crash-Matrix testet harten Prozessabfall).
    pub fn kill(&mut self, i: usize) {
        if let Some(mut child) = self.nodes[i].child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Restart auf derselben Config und denselben Dateien; wartet bis der
    /// HTTP-Listener wieder antwortet.
    pub async fn restart(&mut self, i: usize) -> Result<(), BoxError> {
        self.spawn(i)?;
        wait_online(self.nodes[i].rpc).await;
        Ok(())
    }

    /// Node nach SIGKILL neu starten, OHNE auf seinen Listener zu warten —
    /// fuer Kills mitten im Restart-Zyklus.
    pub fn restart_now(&mut self, i: usize) -> Result<(), BoxError> {
        self.spawn(i)
    }

    pub async fn status(&self, i: usize) -> serde_json::Value {
        reqwest::Client::new()
            .get(format!("http://{}/v1/status", self.nodes[i].rpc))
            .send()
            .await
            .expect("node antwortet")
            .json()
            .await
            .unwrap()
    }

    pub fn rpc(&self, i: usize) -> SocketAddr {
        self.nodes[i].rpc
    }

    pub fn id_hex(&self, i: usize) -> &str {
        &self.nodes[i].id_hex
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn shutdown(&mut self) {
        for i in 0..self.nodes.len() {
            self.kill(i);
        }
    }
}

impl Drop for CrashCluster {
    fn drop(&mut self) {
        self.shutdown();
    }
}
