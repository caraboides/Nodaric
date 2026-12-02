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
}

impl NodeConfig {
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: NodeConfig =
            toml::from_str(input).map_err(|e| ConfigError::Parse(e.to_string()))?;
        cfg.weights.validate()?;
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
    }
}
