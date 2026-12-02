//! Konfiguration eines Nodes (TOML).

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("Gewichte müssen 10000 ergeben: metadata={metadata}, data={data}")]
    InvalidWeights { metadata: u16, data: u16 },
    #[error("Ungültige Konfiguration: {0}")]
    Parse(String),
}

/// Anteil der Kapazität, den ein Node für Metadaten bzw. Daten bereitstellt.
/// Werte in Basispunkten, Summe muss 10000 sein.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Weights {
    pub metadata: u16,
    pub data: u16,
}

impl Weights {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.metadata as u32 + self.data as u32 != 10_000 {
            return Err(ConfigError::InvalidWeights {
                metadata: self.metadata,
                data: self.data,
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeSection {
    pub name: String,
    pub listen: SocketAddr,
    pub ui_listen: SocketAddr,
    /// Adresse, unter der andere Nodes diesen Node erreichen. Der effektive
    /// Peer-Port wird nach dem Binden gesetzt (Port 0 erlaubt).
    pub advertise_addr: SocketAddr,
    pub data_dir: PathBuf,
    #[serde(default = "default_ui_dir")]
    pub ui_dir: PathBuf,
    pub identity_path: PathBuf,
}

fn default_ui_dir() -> PathBuf {
    PathBuf::from("ui/dist")
}

/// Optionale `[raft]`-Sektion: Konsens-Ebene (Config-Gruppe + Meta-Shards).
/// Fehlt die Sektion, läuft der Node mitgliedschaftlich-only (Plan-1-Verhalten).
#[derive(Debug, Clone, Deserialize)]
pub struct RaftSection {
    /// Cluster-Raft-Secret: 64 Hex-Zeichen (32 Bytes). Pflicht, sobald der Node
    /// an Raft-Gruppen teilnimmt (G1: alle `/raft/*`-Routes dahinter).
    pub secret: String,
    /// Store-Verzeichnis für `meta.redb`; Standard: `[node].data_dir`.
    #[serde(default)]
    pub store_dir: Option<PathBuf>,
    /// Statischer Seed der initialen Config-Mitglieder (Plan 2: die ersten drei
    /// Nodes), Format `"<32-Hex-NodeId>:<rpc-addr>"`. Der Bootstrapper ist die
    /// niedrigste Node-ID (Spec §4).
    #[serde(default)]
    pub members: Vec<String>,
}

impl RaftSection {
    /// Parst das 64-stellige Hex-Secret zu 32 Bytes.
    pub fn secret_bytes(&self) -> Result<[u8; 32], ConfigError> {
        let bad = || ConfigError::Parse("[raft] secret muss 64 Hex-Zeichen sein".to_string());
        if self.secret.len() != 64 || !self.secret.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(bad());
        }
        let mut out = [0u8; 32];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&self.secret[i * 2..i * 2 + 2], 16).map_err(|_| bad())?;
        }
        Ok(out)
    }

    /// Zerlegt die Mitglieder-Einträge in (NodeId-Hex, RPC-Adresse)-Paare.
    pub fn parsed_members(&self) -> Result<Vec<(String, SocketAddr)>, ConfigError> {
        self.members
            .iter()
            .map(|m| {
                // NodeId-Hex enthaelt keinen Doppelpunkt: die erste Trennung sitzt.
                let (id, addr) = m.split_once(':').ok_or_else(|| {
                    ConfigError::Parse(format!("[raft] member \"{m}\" braucht \"node-id:addr\""))
                })?;
                let addr: SocketAddr = addr.parse().map_err(|e| {
                    ConfigError::Parse(format!("[raft] member-Adresse \"{addr}\": {e}"))
                })?;
                Ok((id.to_string(), addr))
            })
            .collect()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ClusterSection {
    pub id: String,
    /// Base64-codierter Ed25519-Public-Key, der Join-Tokens signiert.
    pub public_key: String,
    #[serde(default)]
    pub seed: Vec<SocketAddr>,
    #[serde(default)]
    pub join_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeConfig {
    pub node: NodeSection,
    pub cluster: ClusterSection,
    pub weights: Weights,
    /// Fehlend = Node ohne Konsens-Ebene (Plan-1-Verhalten).
    #[serde(default)]
    pub raft: Option<RaftSection>,
}

impl NodeConfig {
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: NodeConfig =
            toml::from_str(input).map_err(|e| ConfigError::Parse(e.to_string()))?;
        cfg.weights.validate()?;
        if let Some(raft) = &cfg.raft {
            // Frueh gegen spaete Runtime-Abstuerze: Secret-Form hier pruefen.
            raft.secret_bytes()?;
        }
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::{ConfigError, NodeConfig, Weights};

    const BAD_WEIGHTS: &str = r#"
[node]
name = "a"
listen = "127.0.0.1:9001"
ui_listen = "127.0.0.1:8090"
advertise_addr = "127.0.0.1:0"
data_dir = "/tmp/nodaric"
ui_dir = "ui/dist"
identity_path = "/tmp/nodaric/identity.key"

[cluster]
id = "test"
public_key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
seed = []

[weights]
metadata = 3000
data = 6000
"#;

    const GOOD_WEIGHTS: &str = r#"
[node]
name = "a"
listen = "127.0.0.1:9001"
ui_listen = "127.0.0.1:8090"
advertise_addr = "127.0.0.1:0"
data_dir = "/tmp/nodaric"
identity_path = "/tmp/nodaric/identity.key"

[cluster]
id = "test"
public_key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
seed = ["127.0.0.1:9001"]

[weights]
metadata = 3000
data = 7000
"#;

    #[test]
    fn rejects_weights_that_do_not_sum_to_10000() {
        assert!(matches!(
            NodeConfig::from_toml_str(BAD_WEIGHTS),
            Err(ConfigError::InvalidWeights { .. })
        ));
    }

    #[test]
    fn accepts_valid_config_and_fills_defaults() {
        let cfg = NodeConfig::from_toml_str(GOOD_WEIGHTS).expect("gültige Konfiguration");
        assert_eq!(
            cfg.weights,
            Weights {
                metadata: 3000,
                data: 7000
            }
        );
        assert_eq!(cfg.node.ui_dir.as_path().to_str(), Some("ui/dist"));
        assert_eq!(cfg.cluster.seed.len(), 1);
        // Waehrendes [raft]: ohne Sektion laeuft der Node mitgliedschaftlich-only.
        assert!(cfg.raft.is_none());
    }

    const WITH_RAFT: &str = r#"
[node]
name = "a"
listen = "127.0.0.1:9001"
ui_listen = "127.0.0.1:8090"
advertise_addr = "127.0.0.1:9001"
data_dir = "/tmp/nodaric"
identity_path = "/tmp/nodaric/identity.key"

[cluster]
id = "test"
public_key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

[weights]
metadata = 5000
data = 5000

[raft]
secret = "0707070707070707070707070707070707070707070707070707070707070707"
members = [
  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:127.0.0.1:9001",
]
"#;

    #[test]
    fn raft_section_parsiert_secret_und_members() {
        let cfg = NodeConfig::from_toml_str(WITH_RAFT).expect("gueltige raft-Konfiguration");
        let raft = cfg.raft.expect("[raft] vorhanden");
        assert_eq!(raft.secret_bytes().unwrap(), [7u8; 32]);
        assert_eq!(raft.store_dir, None);
        // 32-Hex-ID + ":" + Adresse; die ID bleibt als String stehen.
        let members = raft.parsed_members().unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].0, "a".repeat(32));
        assert_eq!(members[0].1.to_string(), "127.0.0.1:9001");
    }

    #[test]
    fn raft_secret_muss_hex_sein() {
        let bad = WITH_RAFT.replace(&"07".repeat(32), "kurz");
        assert!(matches!(
            NodeConfig::from_toml_str(&bad),
            Err(ConfigError::Parse(_))
        ));
    }
}
