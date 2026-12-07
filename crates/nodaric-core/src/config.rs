//! Configuration of a node (TOML).

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("Weights must sum to 10000: metadata={metadata}, data={data}")]
    InvalidWeights { metadata: u16, data: u16 },
    #[error("Invalid configuration: {0}")]
    Parse(String),
}

/// Share of capacity a node provides for metadata and data.
/// Values in basis points, the sum must be 10000.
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
    /// Dedicated S3 listener (Plan 3, Task 10): `None` = no S3 port, the
    /// S3 surface does not exist at all. Auth is SigV4 (public surface,
    /// no G1 secret — Ledger rule G1: only `/v1/s3/**` uses SigV4). Old
    /// node.toml without the field stay readable (`serde(default)`).
    #[serde(default)]
    pub s3_listen: Option<SocketAddr>,
    /// Address under which other nodes reach this node. The effective
    /// peer port is set after binding (port 0 allowed).
    pub advertise_addr: SocketAddr,
    pub data_dir: PathBuf,
    #[serde(default = "default_ui_dir")]
    pub ui_dir: PathBuf,
    pub identity_path: PathBuf,
}

fn default_ui_dir() -> PathBuf {
    PathBuf::from("ui/dist")
}

/// Auto-split size threshold of the planner (Spec §6), used when `[raft]`
/// does not set one: a shard with `size_bytes` OVER this value is a
/// split candidate.
pub const DEFAULT_META_SPLIT_SIZE_BYTES: u64 = 64 * 1024 * 1024;
/// Auto-split write rate (Spec §6): `writes_1s` OVER this value triggers
/// the split. Counts applied Put+Delete commands per second.
pub const DEFAULT_META_SPLIT_WRITES_PER_S: u64 = 500;

/// Optional `[raft]` section: consensus layer (config group + meta shards).
/// If the section is missing, the node runs membership-only (Plan 1 behavior).
#[derive(Debug, Clone, Deserialize)]
pub struct RaftSection {
    /// Cluster raft secret: 64 hex characters (32 bytes). Required as soon
    /// as the node joins raft groups (G1: all `/raft/*` routes behind it).
    pub secret: String,
    /// Store directory for `meta.redb`; default: `[node].data_dir`.
    #[serde(default)]
    pub store_dir: Option<PathBuf>,
    /// Static seed of the initial config members (Plan 2: the first three
    /// nodes), format `"<32-hex node id>:<rpc-addr>"`. The bootstrapper is
    /// the lowest node ID (Spec §4).
    #[serde(default)]
    pub members: Vec<String>,
    /// Auto-split (Task 16, Spec §6): size threshold of a shard in bytes.
    /// Default 64 MiB; must be > 0 when set (0 would send the planner into
    /// a permanent split). Strict `>` — the default value itself does not trigger.
    #[serde(default)]
    pub meta_split_size_bytes: Option<u64>,
    /// Auto-split (Task 16, Spec §6): write-rate threshold in writes/s per
    /// shard. Default 500; must be > 0 when set. Same strict
    /// size rule.
    #[serde(default)]
    pub meta_split_writes_per_s: Option<u64>,
}

impl RaftSection {
    /// Parses the 64-character hex secret into 32 bytes.
    pub fn secret_bytes(&self) -> Result<[u8; 32], ConfigError> {
        let bad = || ConfigError::Parse("[raft] secret must be 64 hex characters".to_string());
        if self.secret.len() != 64 || !self.secret.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(bad());
        }
        let mut out = [0u8; 32];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&self.secret[i * 2..i * 2 + 2], 16).map_err(|_| bad())?;
        }
        Ok(out)
    }

    /// Splits the member entries into (node-id-hex, rpc-addr) pairs.
    pub fn parsed_members(&self) -> Result<Vec<(String, SocketAddr)>, ConfigError> {
        self.members
            .iter()
            .map(|m| {
                // The node-id hex contains no colon: the first separator is the right one.
                let (id, addr) = m.split_once(':').ok_or_else(|| {
                    ConfigError::Parse(format!("[raft] member \"{m}\" needs \"node-id:addr\""))
                })?;
                let addr: SocketAddr = addr.parse().map_err(|e| {
                    ConfigError::Parse(format!("[raft] member address \"{addr}\": {e}"))
                })?;
                Ok((id.to_string(), addr))
            })
            .collect()
    }

    /// Effective auto-split size threshold (Task 16): field or default.
    pub fn split_size_bytes(&self) -> u64 {
        self.meta_split_size_bytes
            .unwrap_or(DEFAULT_META_SPLIT_SIZE_BYTES)
    }

    /// Effective auto-split write rate (Task 16): field or default.
    pub fn split_writes_per_s(&self) -> u64 {
        self.meta_split_writes_per_s
            .unwrap_or(DEFAULT_META_SPLIT_WRITES_PER_S)
    }

    /// Task 16 validation: both thresholds (if set) strictly > 0.
    /// A threshold of 0 would keep the planner in a permanent trigger —
    /// better to fail fast early, like with the secret.
    fn validate_split_thresholds(&self) -> Result<(), ConfigError> {
        if self.meta_split_size_bytes == Some(0) {
            return Err(ConfigError::Parse(
                "[raft] meta_split_size_bytes must be > 0".to_string(),
            ));
        }
        if self.meta_split_writes_per_s == Some(0) {
            return Err(ConfigError::Parse(
                "[raft] meta_split_writes_per_s must be > 0".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ClusterSection {
    pub id: String,
    /// Base64-encoded Ed25519 public key that signs join tokens.
    pub public_key: String,
    #[serde(default)]
    pub seed: Vec<SocketAddr>,
    #[serde(default)]
    pub join_token: Option<String>,
}

/// Optional `[data]` section (Plan 3, Task 18): fine-tuning of the data
/// plane (GC grace, upload sweep, rebuild). All fields optional — a
/// missing field (or the whole section) falls back at runtime to the
/// matching constant (`ORPHAN_GRACE`/`UPLOAD_SWEEP_AGE` in
/// `nodaric-meta::gc_chunks`, `REBUILD_*` in `nodaric-data::rebuild`,
/// `REBUILD_INTERVAL` in the node runtime). Order: config value > constant
/// > test seam (tests set the dep structures directly and bypass both).
/// Old node.toml without `[data]` stay readable (`serde(default)` —
/// backward compatibility).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct DataSection {
    /// Grace period for orphaned chunks in seconds (default constant 3600).
    #[serde(default)]
    pub orphan_grace_s: Option<u64>,
    /// Deadline until session expiry of abandoned uploads in seconds
    /// (default constant 86400).
    #[serde(default)]
    pub upload_sweep_age_s: Option<u64>,
    /// Bandwidth cap of the rebuild in MiB/s (default constant 200).
    #[serde(default)]
    pub rebuild_max_mib_per_s: Option<u64>,
    /// Maximum number of parallel rebuild jobs (default constant 2).
    #[serde(default)]
    pub rebuild_max_parallel: Option<usize>,
    /// Tick of the rebuild detection in seconds (default constant =
    /// planner tick, 10).
    #[serde(default)]
    pub rebuild_interval_s: Option<u64>,
}

impl DataSection {
    /// Task 18 validation: all thresholds (if set) strictly > 0 —
    /// same strict rule as the `[raft]` split thresholds (T16): a
    /// 0 would be a permanent sweep or a permanent rebuild; better to
    /// fail fast at load time.
    fn validate(&self) -> Result<(), ConfigError> {
        for (field, value) in [
            ("orphan_grace_s", self.orphan_grace_s),
            ("upload_sweep_age_s", self.upload_sweep_age_s),
            ("rebuild_max_mib_per_s", self.rebuild_max_mib_per_s),
            ("rebuild_interval_s", self.rebuild_interval_s),
        ] {
            if value == Some(0) {
                return Err(ConfigError::Parse(format!("[data] {field} must be > 0")));
            }
        }
        if self.rebuild_max_parallel == Some(0) {
            return Err(ConfigError::Parse(
                "[data] rebuild_max_parallel must be > 0".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeConfig {
    pub node: NodeSection,
    pub cluster: ClusterSection,
    pub weights: Weights,
    /// Missing = node without consensus layer (Plan 1 behavior).
    #[serde(default)]
    pub raft: Option<RaftSection>,
    /// Missing/empty = all data-plane values via the runtime constants
    /// (Task 18; the section is fully optional).
    #[serde(default)]
    pub data: DataSection,
}

impl NodeConfig {
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: NodeConfig =
            toml::from_str(input).map_err(|e| ConfigError::Parse(e.to_string()))?;
        cfg.weights.validate()?;
        if let Some(raft) = &cfg.raft {
            // Early check against late runtime crashes: check the secret form here.
            raft.secret_bytes()?;
            raft.validate_split_thresholds()?;
        }
        cfg.data.validate()?;
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::{ConfigError, DataSection, NodeConfig, Weights};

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
        let cfg = NodeConfig::from_toml_str(GOOD_WEIGHTS).expect("valid configuration");
        assert_eq!(
            cfg.weights,
            Weights {
                metadata: 3000,
                data: 7000
            }
        );
        assert_eq!(cfg.node.ui_dir.as_path().to_str(), Some("ui/dist"));
        assert_eq!(cfg.cluster.seed.len(), 1);
        // No [raft] section: the node runs membership-only.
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
    fn raft_section_parses_secret_and_members() {
        let cfg = NodeConfig::from_toml_str(WITH_RAFT).expect("valid raft configuration");
        let raft = cfg.raft.expect("[raft] present");
        assert_eq!(raft.secret_bytes().unwrap(), [7u8; 32]);
        assert_eq!(raft.store_dir, None);
        // Task 16: split thresholds missing -> defaults (64 MiB / 500 writes/s).
        assert_eq!(raft.meta_split_size_bytes, None);
        assert_eq!(raft.split_size_bytes(), 64 * 1024 * 1024);
        assert_eq!(raft.split_writes_per_s(), 500);
        // 32-hex ID + ":" + address; the ID stays a string.
        let members = raft.parsed_members().unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].0, "a".repeat(32));
        assert_eq!(members[0].1.to_string(), "127.0.0.1:9001");
    }

    #[test]
    fn raft_split_thresholds_parse_and_validate() {
        let ok = WITH_RAFT.replace(
            "secret = \"",
            "meta_split_size_bytes = 1024\nmeta_split_writes_per_s = 7\nsecret = \"",
        );
        let cfg = NodeConfig::from_toml_str(&ok).expect("valid thresholds");
        let raft = cfg.raft.unwrap();
        assert_eq!(
            (raft.split_size_bytes(), raft.split_writes_per_s()),
            (1024, 7)
        );
        // 0 is not a sensible trigger (permanent split) -> parse error.
        let zero = WITH_RAFT.replace("secret = \"", "meta_split_size_bytes = 0\nsecret = \"");
        assert!(matches!(
            NodeConfig::from_toml_str(&zero),
            Err(ConfigError::Parse(_))
        ));
        let zero_rate =
            WITH_RAFT.replace("secret = \"", "meta_split_writes_per_s = 0\nsecret = \"");
        assert!(matches!(
            NodeConfig::from_toml_str(&zero_rate),
            Err(ConfigError::Parse(_))
        ));
    }

    #[test]
    fn raft_secret_must_be_hex() {
        let bad = WITH_RAFT.replace(&"07".repeat(32), "short");
        assert!(matches!(
            NodeConfig::from_toml_str(&bad),
            Err(ConfigError::Parse(_))
        ));
    }

    /// Plan 3, Task 10: `s3_listen` is optional — old node.toml without the
    /// field stay readable (None = no S3 port), a set field is read.
    #[test]
    fn s3_listen_is_optional() {
        // Without the field: None (backward compatibility — all TOML strings
        // above have no s3_listen and parse fine anyway).
        let cfg = NodeConfig::from_toml_str(WITH_RAFT).expect("without s3_listen");
        assert_eq!(cfg.node.s3_listen, None);
        // With the field: Some(address).
        let with_field = WITH_RAFT.replace(
            "ui_listen = \"127.0.0.1:8090\"",
            "ui_listen = \"127.0.0.1:8090\"\ns3_listen = \"127.0.0.1:9001\"",
        );
        let cfg = NodeConfig::from_toml_str(&with_field).expect("with s3_listen");
        assert_eq!(cfg.node.s3_listen, Some("127.0.0.1:9001".parse().unwrap()));
    }

    /// Plan 3, Task 18: `[data]` is optional (old node.toml without the
    /// section parse with all-None returns — the runtime then falls back
    /// to the constants), set fields are read, and every threshold must be
    /// strictly > 0 (pattern T16).
    #[test]
    fn data_section_defaults_and_validation() {
        // Without [data]: all fields None (backward compatible with the TOML
        // strings above, which have no [data] section).
        let cfg = NodeConfig::from_toml_str(WITH_RAFT).expect("without [data]");
        assert_eq!(cfg.data, DataSection::default());
        assert_eq!(cfg.data.orphan_grace_s, None);
        assert_eq!(cfg.data.rebuild_max_parallel, None);

        // With [data]: all fields read. The section is appended at the end
        // (its own table — a replace inside [raft] would move the fields
        // into the wrong table).
        let with_data = format!(
            "{WITH_RAFT}\n[data]\norphan_grace_s = 60\nupload_sweep_age_s = 120\n\
             rebuild_max_mib_per_s = 50\nrebuild_max_parallel = 4\nrebuild_interval_s = 5\n"
        );
        let cfg = NodeConfig::from_toml_str(&with_data).expect("with [data]");
        assert_eq!(cfg.data.orphan_grace_s, Some(60));
        assert_eq!(cfg.data.upload_sweep_age_s, Some(120));
        assert_eq!(cfg.data.rebuild_max_mib_per_s, Some(50));
        assert_eq!(cfg.data.rebuild_max_parallel, Some(4));
        assert_eq!(cfg.data.rebuild_interval_s, Some(5));

        // Every threshold strictly > 0: a 0 is a permanent sweep/rebuild
        // -> parse error (same strict rule as [raft] split, T16).
        for field in [
            "orphan_grace_s",
            "upload_sweep_age_s",
            "rebuild_max_mib_per_s",
            "rebuild_max_parallel",
            "rebuild_interval_s",
        ] {
            let zero = format!("{WITH_RAFT}\n[data]\n{field} = 0\n");
            assert!(
                matches!(NodeConfig::from_toml_str(&zero), Err(ConfigError::Parse(_))),
                "{field} = 0 must be rejected"
            );
        }
    }
}
