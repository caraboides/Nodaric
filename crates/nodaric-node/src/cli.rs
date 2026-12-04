//! CLI: node starten, Join-Tokens ausstellen, Status anzeigen.

use std::path::PathBuf;

use base64::Engine;
use clap::{Parser, Subcommand};
use nodaric_core::config::NodeConfig;
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_core::join::{JoinClaims, JoinToken};

#[derive(Debug, Parser)]
#[command(name = "nodaric", about = "Nodaric P2P-Speichercluster")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Node mit Konfigurationsdatei starten
    Node {
        #[arg(long)]
        config: PathBuf,
    },
    /// Cluster-Schlüsselverwaltung
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },
    /// Join-Token für einen Node ausstellen
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Status eines laufenden Nodes anzeigen
    Status {
        #[arg(long)]
        addr: std::net::SocketAddr,
    },
    /// Defektes Replikat eines Meta-Shards gegen einen neuen Knoten tauschen
    /// (Member-Replace, Task 15). Setzt einen Config-Leader-Node voraus, der
    /// erreichbar ist (`--addr`), plus sein Raft-Secret (`--secret`) fuer die
    /// G1-Route. `--old` und `--new` sind Node-Ids (32 Hex); der neue Node muss
    /// bereits Clustermitglied sein.
    Replace {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Shard-Gruppen-ID (u64).
        #[arg(long)]
        group: u64,
        /// Zu ersetzender Node (Hex-NodeId).
        #[arg(long)]
        old: String,
        /// Neuer Replikat-Knoten (Hex-NodeId).
        #[arg(long)]
        new: String,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
    },
    /// Meta-Shard-Verwaltung (Task 16).
    Meta {
        #[command(subcommand)]
        action: MetaAction,
    },
}

#[derive(Debug, Subcommand)]
pub enum MetaAction {
    /// Median-Split-Key einer Shard-Gruppe abfragen (dieselbe G1-Route, die
    /// der Auto-Split-Planner benutzt). `--addr` muss den GRUPPEN-Leader
    /// treffen — ein Follower antwortet 503. Erfolg: JSON mit
    /// `split_key_b64`; 409 = unter zwei verschiedenen Schluesseln in der
    /// Range (ein Split waere ein leeres Kind).
    SplitKey {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Shard-Gruppen-ID (u64).
        #[arg(long)]
        group: u64,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der internen Route.
        #[arg(long)]
        secret: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ClusterAction {
    /// Neuen Cluster-Schlüssel erzeugen; Public Key (base64) auf stdout
    Keygen {
        /// Zieldatei für den 32-Byte-Seed (wird nicht überschrieben, wenn vorhanden)
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
pub enum TokenAction {
    Create {
        /// Datei mit dem 32-Byte-Seed des Cluster-Schlüssels
        #[arg(long)]
        cluster_key: PathBuf,
        /// Datei mit dem 32-Byte-Seed des beitreenden Nodes (wird erzeugt, falls fehlend)
        #[arg(long)]
        identity: PathBuf,
        /// Metadaten-Gewicht in Basispunkten
        #[arg(long, default_value_t = 5000)]
        metadata: u16,
        /// Daten-Gewicht in Basispunkten
        #[arg(long, default_value_t = 5000)]
        data: u16,
        /// Gültigkeit in Sekunden
        #[arg(long, default_value_t = 3600)]
        ttl: u64,
        /// Cluster-ID (muss zur Konfiguration der Nodes passen)
        #[arg(long, default_value = "default")]
        cluster_id: String,
    },
}

pub async fn run(command: Command) -> Result<(), Box<dyn std::error::Error>> {
    match command {
        Command::Node { config } => {
            let text = std::fs::read_to_string(&config)?;
            let cfg = NodeConfig::from_toml_str(&text)?;
            let handle = crate::runtime::start(cfg).await?;
            tracing::info!(node = %handle.node_id, rpc = %handle.rpc_addr, ui = %handle.ui_addr, "gestartet");
            tokio::signal::ctrl_c().await?;
            handle.shutdown().await;
            Ok(())
        }
        Command::Cluster {
            action: ClusterAction::Keygen { out },
        } => {
            // Seed-Datei im identischen Format wie identity.key; vorhanden -> erhalten.
            let identity = NodeIdentity::load_or_create(&out)?;
            let pk =
                base64::engine::general_purpose::STANDARD.encode(identity.public_key().as_bytes());
            println!("{pk}");
            Ok(())
        }
        Command::Token {
            action:
                TokenAction::Create {
                    cluster_key,
                    identity,
                    metadata,
                    data,
                    ttl,
                    cluster_id,
                },
        } => {
            let seed: [u8; 32] = std::fs::read(&cluster_key)?
                .as_slice()
                .try_into()
                .map_err(|_| "cluster_key Datei muss 32 Bytes sein")?;
            let key = ClusterKey::from_seed(seed);
            let node = NodeIdentity::load_or_create(&identity)?;
            let claims = JoinClaims {
                cluster_id,
                node_id: node.node_id(),
                public_key: base64::engine::general_purpose::STANDARD
                    .encode(node.public_key().as_bytes()),
                weights: nodaric_core::config::Weights { metadata, data },
                exp: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_secs()
                    + ttl,
            };
            println!("{}", JoinToken::issue(&key, &claims)?);
            Ok(())
        }
        Command::Replace {
            addr,
            group,
            old,
            new,
            secret,
        } => {
            let res = reqwest::Client::new()
                .post(format!("http://{addr}/v1/config/replace-member"))
                .header("x-nodar-raft", secret)
                .json(&serde_json::json!({ "group": group, "old": old, "new": new }))
                .send()
                .await?;
            let status = res.status();
            let body: serde_json::Value = res.json().await.unwrap_or(serde_json::Value::Null);
            if status.is_success() {
                let ids = body["replicas"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .map(|v| v.as_str().unwrap_or("?").to_string())
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_default();
                println!("replika-getauscht: gruppe {group} → [{ids}]");
                Ok(())
            } else {
                Err(format!(
                    "replace-member: HTTP {status} — {}",
                    body["error"].as_str().unwrap_or("?")
                )
                .into())
            }
        }
        Command::Meta {
            action:
                MetaAction::SplitKey {
                    addr,
                    group,
                    secret,
                },
        } => {
            let key = nodaric_meta::meta_group_key(nodaric_meta::GroupId(group));
            let res = reqwest::Client::new()
                .get(format!("http://{addr}/raft/{key}/split-key"))
                .header("x-nodar-raft", secret)
                .send()
                .await?;
            let status = res.status();
            let body: serde_json::Value = res.json().await.unwrap_or(serde_json::Value::Null);
            if status.is_success() {
                println!("{body}");
                Ok(())
            } else {
                Err(format!(
                    "split-key: HTTP {status} — {}",
                    body["error"].as_str().unwrap_or("?")
                )
                .into())
            }
        }
        Command::Status { addr } => {
            let res = reqwest::get(format!("http://{addr}/v1/status"))
                .await?
                .text()
                .await?;
            let body: serde_json::Value = serde_json::from_str(&res)?;
            println!(
                "Cluster {} · Node {} · writable={} · Mitglieder={}",
                body["cluster_id"],
                body["node_id"],
                body["writable"],
                body["members"].as_array().map(|m| m.len()).unwrap_or(0)
            );
            if let Some(members) = body["members"].as_array() {
                for m in members {
                    println!(
                        "  {} {} {} (metadaten {}bp, daten {}bp)",
                        m["node_id"].as_str().unwrap_or("?"),
                        m["addr"].as_str().unwrap_or("?"),
                        m["state"].as_str().unwrap_or("?"),
                        m["metadata_weight"],
                        m["data_weight"]
                    );
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn parses_node_subcommand() {
        let cli = Cli::try_parse_from(["nodaric", "node", "--config", "node.toml"]).unwrap();
        assert!(matches!(cli.command, Command::Node { .. }));
    }

    #[test]
    fn parses_replace_member_command() {
        let cli = Cli::try_parse_from([
            "nodaric",
            "replace",
            "--addr",
            "127.0.0.1:9001",
            "--group",
            "4242",
            "--old",
            &"ab".repeat(16),
            "--new",
            &"cd".repeat(16),
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        let Command::Replace {
            addr,
            group,
            old,
            new,
            secret,
        } = cli.command
        else {
            panic!("falscher subcommand");
        };
        assert_eq!(addr.port(), 9001);
        assert_eq!(group, 4242);
        assert_eq!(old, "ab".repeat(16));
        assert_eq!(new, "cd".repeat(16));
        assert_eq!(secret, "07".repeat(32));
        // Node-Ids parsebar in der Kanon-Form (32 Hex).
        assert!(old.parse::<nodaric_raftbase::NodeId>().is_ok());
    }

    #[test]
    fn parses_meta_split_key_command() {
        let cli = Cli::try_parse_from([
            "nodaric",
            "meta",
            "split-key",
            "--addr",
            "127.0.0.1:9001",
            "--group",
            "4242",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        let Command::Meta {
            action:
                MetaAction::SplitKey {
                    addr,
                    group,
                    secret,
                },
        } = cli.command
        else {
            panic!("falscher subcommand");
        };
        assert_eq!(addr.port(), 9001);
        assert_eq!(group, 4242);
        assert_eq!(secret, "07".repeat(32));
        // Secret ist Pflicht: die Route steckt hinter G1, ohne Header 401.
        assert!(Cli::try_parse_from([
            "nodaric",
            "meta",
            "split-key",
            "--addr",
            "127.0.0.1:9001",
            "--group",
            "4242",
        ])
        .is_err());
    }

    #[test]
    fn parses_token_create_with_defaults() {
        let cli = Cli::try_parse_from([
            "nodaric",
            "token",
            "create",
            "--cluster-key",
            "cluster.key",
            "--identity",
            "node/identity.key",
        ])
        .unwrap();
        let Command::Token {
            action:
                TokenAction::Create {
                    ttl,
                    metadata,
                    data,
                    ..
                },
        } = cli.command
        else {
            panic!("falscher Subcommand");
        };
        assert_eq!((ttl, metadata, data), (3600, 5000, 5000));
    }
}
