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
    /// Dedizierter S3-Listener (Plan 3, Task 10): `None` = kein S3-Port, die
    /// S3-Oberfläche existiert dann gar nicht. Auth ist SigV4 (Public-Fläche,
    /// kein G1-Secret — Ledger-Regel G1: nur `/v1/s3/**` nutzt SigV4). Alte
    /// node.toml ohne das Feld bleiben lesbar (`serde(default)`).
    #[serde(default)]
    pub s3_listen: Option<SocketAddr>,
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

/// Auto-Split-Groessenschwelle des Planners (Spec §6), falls `[raft]` sie
/// nicht setzt: ein Shard mit `size_bytes` UBER diesem Wert ist
/// Split-Kandidat.
pub const DEFAULT_META_SPLIT_SIZE_BYTES: u64 = 64 * 1024 * 1024;
/// Auto-Split-Schreibrate (Spec §6): `writes_1s` UBER diesem Wert loest den
/// Split aus. Zaeahlt werden angewandte Put+Delete-Kommandos pro Sekunde.
pub const DEFAULT_META_SPLIT_WRITES_PER_S: u64 = 500;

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
    /// Auto-Split (Task 16, Spec §6): Schwellgroesse eines Shards in Bytes.
    /// Default 64 MiB; Pflicht > 0 wenn gesetzt (0 wuerde den Planner in
    /// Dauersplit jagen). Strenges `>` — der Defaultwert selbst traegt nicht.
    #[serde(default)]
    pub meta_split_size_bytes: Option<u64>,
    /// Auto-Split (Task 16, Spec §6): Schreibrate-Schwelle in Writes/s pro
    /// Shard. Default 500; Pflicht > 0 wenn gesetzt. Gleiche strenge
    /// Groesser-Regel.
    #[serde(default)]
    pub meta_split_writes_per_s: Option<u64>,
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

    /// Effektive Auto-Split-Groessenschwelle (Task 16): Feld oder Default.
    pub fn split_size_bytes(&self) -> u64 {
        self.meta_split_size_bytes
            .unwrap_or(DEFAULT_META_SPLIT_SIZE_BYTES)
    }

    /// Effektive Auto-Split-Schreibrate (Task 16): Feld oder Default.
    pub fn split_writes_per_s(&self) -> u64 {
        self.meta_split_writes_per_s
            .unwrap_or(DEFAULT_META_SPLIT_WRITES_PER_S)
    }

    /// Task 16-Validierung: beide Schwellen (falls gesetzt) strikt > 0.
    /// Eine 0-Schwelle wuerde den Planner im Dauertrigger laufen lassen —
    /// lieber frueh fail-fast wie beim Secret.
    fn validate_split_thresholds(&self) -> Result<(), ConfigError> {
        if self.meta_split_size_bytes == Some(0) {
            return Err(ConfigError::Parse(
                "[raft] meta_split_size_bytes muss > 0 sein".to_string(),
            ));
        }
        if self.meta_split_writes_per_s == Some(0) {
            return Err(ConfigError::Parse(
                "[raft] meta_split_writes_per_s muss > 0 sein".to_string(),
            ));
        }
        Ok(())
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

/// Optionale `[data]`-Sektion (Plan 3, Task 18): Feinjustierung der Datenbene
/// (GC-Karenz, Upload-Sweep, Rebuild). Alle Felder optional — fehlt ein Feld
/// (oder die ganze Sektion), gilt im Runtime die entsprechende Konstante
/// (`ORPHAN_GRACE`/`UPLOAD_SWEEP_AGE` in `nodaric-meta::gc_chunks`,
/// `REBUILD_*` in `nodaric-data::rebuild`, `REBUILD_INTERVAL` in der Node-
/// Runtime). Reihenfolge: Config-Wert > Konstante > Test-Seam (Tests setzen
/// die Deps-Strukturen direkt und umgehen beide). Alte node.toml ohne
/// `[data]` bleiben lesbar (`serde(default)` — Ruewaertskompatilitaet).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
pub struct DataSection {
    /// Karenz fuer verwaiste Chunks in Sekunden (Default-Konstante 3600).
    #[serde(default)]
    pub orphan_grace_s: Option<u64>,
    /// Frist bis zur Session-Expiry verlassener Uploads in Sekunden
    /// (Default-Konstante 86400).
    #[serde(default)]
    pub upload_sweep_age_s: Option<u64>,
    /// Bandbreiten-Deckel des Rebuilds in MiB/s (Default-Konstante 200).
    #[serde(default)]
    pub rebuild_max_mib_per_s: Option<u64>,
    /// Maximal parallele Rebuild-Jobs (Default-Konstante 2).
    #[serde(default)]
    pub rebuild_max_parallel: Option<usize>,
    /// Takt der Rebuild-Erkennung in Sekunden (Default-Konstante =
    /// Planner-Takt, 10).
    #[serde(default)]
    pub rebuild_interval_s: Option<u64>,
}

impl DataSection {
    /// Task-18-Validierung: alle Schwellen (falls gesetzt) strikt > 0 —
    /// gleiche strenge Regel wie die `[raft]`-Split-Schwellen (T16): eine
    /// 0 waere ein Dauersweep bzw. ein Dauer-Rebuild; lieber frueh
    /// fail-fast beim Laden.
    fn validate(&self) -> Result<(), ConfigError> {
        for (field, value) in [
            ("orphan_grace_s", self.orphan_grace_s),
            ("upload_sweep_age_s", self.upload_sweep_age_s),
            ("rebuild_max_mib_per_s", self.rebuild_max_mib_per_s),
            ("rebuild_interval_s", self.rebuild_interval_s),
        ] {
            if value == Some(0) {
                return Err(ConfigError::Parse(format!("[data] {field} muss > 0 sein")));
            }
        }
        if self.rebuild_max_parallel == Some(0) {
            return Err(ConfigError::Parse(
                "[data] rebuild_max_parallel muss > 0 sein".to_string(),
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
    /// Fehlend = Node ohne Konsens-Ebene (Plan-1-Verhalten).
    #[serde(default)]
    pub raft: Option<RaftSection>,
    /// Fehlend/leer = alle Datenbene-Werte ueber die Runtime-Konstanten
    /// (Task 18; Sektion ist komplett optional).
    #[serde(default)]
    pub data: DataSection,
}

impl NodeConfig {
    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: NodeConfig =
            toml::from_str(input).map_err(|e| ConfigError::Parse(e.to_string()))?;
        cfg.weights.validate()?;
        if let Some(raft) = &cfg.raft {
            // Frueh gegen spaete Runtime-Abstuerze: Secret-Form hier pruefen.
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
        // Task 16: Split-Schwellen fehlen -> Defaults (64 MiB / 500 Writes/s).
        assert_eq!(raft.meta_split_size_bytes, None);
        assert_eq!(raft.split_size_bytes(), 64 * 1024 * 1024);
        assert_eq!(raft.split_writes_per_s(), 500);
        // 32-Hex-ID + ":" + Adresse; die ID bleibt als String stehen.
        let members = raft.parsed_members().unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].0, "a".repeat(32));
        assert_eq!(members[0].1.to_string(), "127.0.0.1:9001");
    }

    #[test]
    fn raft_split_schwellen_lesen_und_validieren() {
        let ok = WITH_RAFT.replace(
            "secret = \"",
            "meta_split_size_bytes = 1024\nmeta_split_writes_per_s = 7\nsecret = \"",
        );
        let cfg = NodeConfig::from_toml_str(&ok).expect("gueltige Schwellen");
        let raft = cfg.raft.unwrap();
        assert_eq!(
            (raft.split_size_bytes(), raft.split_writes_per_s()),
            (1024, 7)
        );
        // 0 ist kein sinnvoller Trigger (Dauersplit) -> Parse-Fehler.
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
    fn raft_secret_muss_hex_sein() {
        let bad = WITH_RAFT.replace(&"07".repeat(32), "kurz");
        assert!(matches!(
            NodeConfig::from_toml_str(&bad),
            Err(ConfigError::Parse(_))
        ));
    }

    /// Plan 3, Task 10: `s3_listen` ist optional — alte node.toml ohne das
    /// Feld bleiben lesbar (None = kein S3-Port), setzes Feld wird gelesen.
    #[test]
    fn s3_listen_ist_optional() {
        // Ohne Feld: None (Ruewaertskompatilitaet — alle obigen TOML-Strings
        // haben kein s3_listen und parsen damit ohnehin schon).
        let cfg = NodeConfig::from_toml_str(WITH_RAFT).expect("ohne s3_listen");
        assert_eq!(cfg.node.s3_listen, None);
        // Mit Feld:Some(Adresse).
        let mit = WITH_RAFT.replace(
            "ui_listen = \"127.0.0.1:8090\"",
            "ui_listen = \"127.0.0.1:8090\"\ns3_listen = \"127.0.0.1:9001\"",
        );
        let cfg = NodeConfig::from_toml_str(&mit).expect("mit s3_listen");
        assert_eq!(cfg.node.s3_listen, Some("127.0.0.1:9001".parse().unwrap()));
    }

    /// Plan 3, Task 18: `[data]` ist optional (alte node.toml ohne die
    /// Sektion parsen mit lauter None-Rueckgabe — der Runtime faellt dann auf
    /// die Konstanten zurueck), gesetzte Felder werden gelesen, und jede
    /// Schwelle muss strikt > 0 sein (Muster T16).
    #[test]
    fn data_section_defaults_and_validation() {
        // Ohne [data]: alle Felder None (Rueckwaertskompat mit den obigen
        // TOML-Strings, die keine [data]-Sektion haben).
        let cfg = NodeConfig::from_toml_str(WITH_RAFT).expect("ohne [data]");
        assert_eq!(cfg.data, DataSection::default());
        assert_eq!(cfg.data.orphan_grace_s, None);
        assert_eq!(cfg.data.rebuild_max_parallel, None);

        // Mit [data]: alle vier Felder gelesen. Die Sektion haengt ans Ende
        // (eigene Tabelle — ein Replace in [raft] verschriebe die Felder in
        // die falsche Tabelle).
        let mit = format!(
            "{WITH_RAFT}\n[data]\norphan_grace_s = 60\nupload_sweep_age_s = 120\n\
             rebuild_max_mib_per_s = 50\nrebuild_max_parallel = 4\nrebuild_interval_s = 5\n"
        );
        let cfg = NodeConfig::from_toml_str(&mit).expect("mit [data]");
        assert_eq!(cfg.data.orphan_grace_s, Some(60));
        assert_eq!(cfg.data.upload_sweep_age_s, Some(120));
        assert_eq!(cfg.data.rebuild_max_mib_per_s, Some(50));
        assert_eq!(cfg.data.rebuild_max_parallel, Some(4));
        assert_eq!(cfg.data.rebuild_interval_s, Some(5));

        // Jede Schwelle strikt > 0: eine 0 ist ein Dauersweep/Dauer-Rebuild
        // -> Parse-Fehler (gleiche strenge Regel wie [raft]-Split, T16).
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
                "{field} = 0 muss ablehnen"
            );
        }
    }
}
