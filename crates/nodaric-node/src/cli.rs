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
    /// S3-Benutzerverwaltung (Plan 3, Task 8) ueber die G1-Route
    /// `/v1/config/s3-users` des Config-Leaders.
    S3User {
        #[command(subcommand)]
        action: S3UserAction,
    },
    /// Bucket-Verwaltung (Plan 3, Task 9) ueber die G1-Route
    /// `/v1/config/buckets` des Config-Leaders.
    Bucket {
        #[command(subcommand)]
        action: BucketAction,
    },
    /// Admin-Token-Verwaltung der UI (Plan 4, Task 2) ueber die G1-Route
    /// `/v1/config/admin-tokens` des Config-Leaders.
    AdminToken {
        #[command(subcommand)]
        action: AdminTokenAction,
    },
}

#[derive(Debug, Subcommand)]
pub enum BucketAction {
    /// Neuen Bucket anlegen. `--factor` ist der Replikationsfaktor (Default
    /// 3; Minimum 3, Maximum = Anzahl Mitglieder mit Daten-Gewicht — die
    /// Validierung laeuft in der Config-SM).
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
        /// Name des Buckets.
        #[arg(long)]
        name: String,
        /// Replikationsfaktor (Default 3).
        #[arg(long, default_value_t = 3)]
        factor: u16,
    },
    /// Bucket loeschen. Die Leere-Regel (409 bei nicht-leerem Bucket)
    /// erzwingt die S3-Ebene (Task 10) — diese Route ist die Config-Seite.
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
        /// Zu loeschender Bucket-Name.
        #[arg(long)]
        name: String,
    },
    /// Buckets mit Faktor, Owner und Erstellungszeit listen.
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum S3UserAction {
    /// Neuen S3-Benutzer anlegen; Access Key und Secret werden GENAU EINMAL
    /// auf stdout gedruckt (das Secret gibt es nirgends sonst — Liste zeigt
    /// nur Masken). `--access-key` leer = Server erzeugt einen (20 Zeichen).
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
        /// Gewuenschter Access Key; leer lassen fuer Auto-Generierung.
        #[arg(long, default_value = "")]
        access_key: String,
    },
    /// Access Keys mit maskierten Secrets listen (nie die vollen Secrets).
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
    },
    /// S3-Benutzer loeschen.
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
        /// Zu loeschender Access Key.
        #[arg(long)]
        access_key: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum AdminTokenAction {
    /// Neues Admin-Token erzeugen. Der 64-Zeichen-Klein-Hex-Klartext wird
    /// hier (CLI) erzeugt und GENAU EINMAL auf stdout gedruckt — serverseitig
    /// persistiert nur der keyed BLAKE3-Hash (die Liste zeigt Fingerprints).
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
    },
    /// Admin-Tokens mit Fingerprint, Erstellungszeit und Revocierungs-Status
    /// listen (nie der Klartext, nie der volle Hash).
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
    },
    /// Admin-Token revocieren — tötet die UI-Sessions dieser id sofort.
    Revoke {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft-Secret (Hex, 64 Zeichen) — G1-Header der Admin-Route.
        #[arg(long)]
        secret: String,
        /// Id des Tokens (16 Hex-Zeichen aus `create`).
        #[arg(long)]
        id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum MetaAction {
    /// Objekt-Metadaten schreiben (`POST /v1/meta/put`). Die Bytes kommen aus
    /// `--data-file`; etag = Hex-BLAKE3 des Inhalts, size = Bytezahl. Die
    /// `/v1/meta`-Flaeche ist oeffentlich (kein Secret) — sie haengt am
    /// RPC-Listener des Nodes.
    Put {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long)]
        path: String,
        #[arg(long)]
        data_file: PathBuf,
    },
    /// Metadaten eines Schluessels anzeigen (`GET /v1/meta/get`) — gibt die
    /// Node-Antwort als JSON zurueck (bucket, path, version, etag, size,
    /// meta_json).
    Get {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long)]
        path: String,
    },
    /// Loescht einen Schluessel (`DELETE /v1/meta/delete`). 404 (Schluessel
    /// fehlt) ist ein Fehler wie bei get — Roundtrip-Tests bleiben ehrlich.
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long)]
        path: String,
    },
    /// Schluessel eines Buckets listen (`GET /v1/meta/list`). Eine Seite pro
    /// Aufruf; bei `truncated` zeigt der CLI den naechsten Cursor — erneut
    /// aufrufen mit `--start-after <cursor>`.
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long, default_value = "")]
        prefix: String,
        /// Schalter: delimiter `/` — kollabiert Schluessel unter `praefix/`
        /// zu Common-Prefixes (einziger vom Server unterstuetzter Wert).
        #[arg(long)]
        delimiter: bool,
        #[arg(long)]
        max_keys: Option<usize>,
        #[arg(long)]
        start_after: Option<String>,
    },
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
    /// Node-Id (32 Hex) aus einer bestehenden Identitaetsdatei lesen — so,
    /// wie Plan 1 Identitaeten ableitet (SHA-256 über Public Key, 16 Bytes).
    /// Dev-Cluster braucht das fuer die [raft] members-Liste, bevor der Node
    /// startet (token create schreibt die Datei, liefert aber nur den Token).
    NodeId {
        #[arg(long)]
        identity: PathBuf,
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
        Command::Cluster { action } => match action {
            ClusterAction::Keygen { out } => {
                // Seed-Datei im identischen Format wie identity.key; vorhanden -> erhalten.
                let identity = NodeIdentity::load_or_create(&out)?;
                let pk = base64::engine::general_purpose::STANDARD
                    .encode(identity.public_key().as_bytes());
                println!("{pk}");
                Ok(())
            }
            ClusterAction::NodeId { identity } => {
                // Fail-fast bei Tippfehler statt stiller Neuanlage: doppelte
                // Identitaeten (gelesen vs. genutzt) sind die bose Variante.
                if !identity.exists() {
                    return Err(
                        format!("identity-Datei nicht gefunden: {}", identity.display()).into(),
                    );
                }
                let node = NodeIdentity::load_or_create(&identity)?;
                println!("{}", node.node_id());
                Ok(())
            }
        },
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
        Command::Meta { action } => match action {
            MetaAction::Put {
                addr,
                bucket,
                path,
                data_file,
            } => {
                let (etag, size) = data_file_etag(&data_file)?;
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/meta/put"))
                    .json(&serde_json::json!({
                        "bucket": bucket, "path": path, "etag": etag, "size": size
                    }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("meta put", status, &body).into());
                }
                println!(
                    "gelegt: {bucket}/{path} · version {} · etag {etag} · size {size} B",
                    body["version"]
                );
                Ok(())
            }
            MetaAction::Get { addr, bucket, path } => {
                let res = reqwest::Client::new()
                    .get(format!("http://{addr}/v1/meta/get"))
                    .query(&[("bucket", bucket.as_str()), ("path", path.as_str())])
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("meta get", status, &body).into());
                }
                // Meta-JSON wie vom Server (version/etag/size/meta_json).
                println!("{body}");
                Ok(())
            }
            MetaAction::Delete { addr, bucket, path } => {
                let res = reqwest::Client::new()
                    .delete(format!("http://{addr}/v1/meta/delete"))
                    .query(&[("bucket", bucket.as_str()), ("path", path.as_str())])
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("meta delete", status, &body).into());
                }
                println!("geloescht: {bucket}/{path}");
                Ok(())
            }
            MetaAction::List {
                addr,
                bucket,
                prefix,
                delimiter,
                max_keys,
                start_after,
            } => {
                let mut q: Vec<(&str, String)> = vec![("bucket", bucket.clone())];
                if !prefix.is_empty() {
                    q.push(("prefix", prefix.clone()));
                }
                if delimiter {
                    q.push(("delimiter", "/".into()));
                }
                if let Some(n) = max_keys {
                    q.push(("max_keys", n.to_string()));
                }
                if let Some(s) = &start_after {
                    q.push(("start_after", s.clone()));
                }
                let res = reqwest::Client::new()
                    .get(format!("http://{addr}/v1/meta/list"))
                    .query(&q)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("meta list", status, &body).into());
                }
                let entries = body["entries"].as_array().cloned().unwrap_or_default();
                println!("bucket {bucket} — {} eintraege", entries.len());
                for e in entries {
                    match e["key"].as_str() {
                        Some(key) => println!(
                            "  {key}  version {}  etag {}  size {}",
                            e["version"],
                            e["etag"].as_str().unwrap_or("-"),
                            e["size"].as_u64().unwrap_or(0)
                        ),
                        None => {
                            if let Some(p) = e["prefix"].as_str() {
                                println!("  {p}  (praefix)");
                            }
                        }
                    }
                }
                if body["truncated"].as_bool() == Some(true) {
                    // Kein Cursor-Loop im CLI (minimal): der Nutzer rerunt mit
                    // dem Zurueckgegebenen — single call + truncated-Anzeige.
                    println!(
                        "abgeschnitten — weiter mit: --start-after \"{}\"",
                        body["next_start_after"].as_str().unwrap_or("?")
                    );
                }
                Ok(())
            }
            MetaAction::SplitKey {
                addr,
                group,
                secret,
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
        },
        Command::S3User { action } => match action {
            S3UserAction::Create {
                addr,
                secret,
                access_key,
            } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/s3-users"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({
                        "access_key": access_key, "removed": false
                    }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("s3-user create", status, &body).into());
                }
                // Einzige Ausgabe des Secrets — danach nur noch die Maske.
                println!("access_key: {}", body["access_key"].as_str().unwrap_or("?"));
                println!("secret: {}", body["secret"].as_str().unwrap_or("?"));
                println!("(das Secret erscheint nur bei der Erzeugung)");
                Ok(())
            }
            S3UserAction::List { addr, secret } => {
                let res = reqwest::Client::new()
                    .get(format!("http://{addr}/v1/config/s3-users"))
                    .header("x-nodar-raft", secret)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("s3-user list", status, &body).into());
                }
                let users = body["users"].as_array().cloned().unwrap_or_default();
                println!("{} S3-Benutzer", users.len());
                for u in users {
                    println!(
                        "  {}  {}",
                        u["access_key"].as_str().unwrap_or("?"),
                        u["secret_masked"].as_str().unwrap_or("?")
                    );
                }
                Ok(())
            }
            S3UserAction::Delete {
                addr,
                secret,
                access_key,
            } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/s3-users"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({
                        "access_key": access_key, "removed": true
                    }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("s3-user delete", status, &body).into());
                }
                println!("geloescht: {access_key}");
                Ok(())
            }
        },
        Command::Bucket { action } => match action {
            BucketAction::Create {
                addr,
                secret,
                name,
                factor,
            } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/buckets"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({ "name": name, "factor": factor }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("bucket create", status, &body).into());
                }
                println!("angelegt: {name} · faktor {factor}");
                Ok(())
            }
            BucketAction::Delete { addr, secret, name } => {
                let res = reqwest::Client::new()
                    .delete(format!(
                        "http://{addr}/v1/config/buckets/{}",
                        // Name als percent-kodiertes Pfad-Segment (Review-
                        // Klasse wie der Forward-Fix in http.rs): / ? # %
                        // wuerden den Pfad umlenken; die G1-Route dekodiert.
                        percent_encoding::utf8_percent_encode(
                            &name,
                            percent_encoding::NON_ALPHANUMERIC
                        )
                    ))
                    .header("x-nodar-raft", secret)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("bucket delete", status, &body).into());
                }
                println!("geloescht: {name}");
                Ok(())
            }
            BucketAction::List { addr, secret } => {
                let res = reqwest::Client::new()
                    .get(format!("http://{addr}/v1/config/buckets"))
                    .header("x-nodar-raft", secret)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("bucket list", status, &body).into());
                }
                let buckets = body["buckets"].as_array().cloned().unwrap_or_default();
                println!("{} Buckets", buckets.len());
                for b in buckets {
                    println!(
                        "  {}  faktor {}  owner {}  erstellt {}",
                        b["name"].as_str().unwrap_or("?"),
                        b["factor"].as_u64().unwrap_or(0),
                        b["owner"].as_str().unwrap_or("?"),
                        b["created_at"].as_u64().unwrap_or(0)
                    );
                }
                Ok(())
            }
        },
        Command::AdminToken { action } => match action {
            AdminTokenAction::Create { addr, secret } => {
                // Der Klartext entsteht nur hier — der Server sieht ihn einmal
                // im Body und antwortet mit id + token (einzige Ausgabe).
                let token = crate::http::random_hex(32);
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/admin-tokens"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({ "token": token }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("admin-token create", status, &body).into());
                }
                println!("id: {}", body["id"].as_str().unwrap_or("?"));
                println!("token: {}", body["token"].as_str().unwrap_or("?"));
                println!("(das Token erscheint nur bei der Erzeugung)");
                Ok(())
            }
            AdminTokenAction::List { addr, secret } => {
                let res = reqwest::Client::new()
                    .get(format!("http://{addr}/v1/config/admin-tokens"))
                    .header("x-nodar-raft", secret)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("admin-token list", status, &body).into());
                }
                let tokens = body["tokens"].as_array().cloned().unwrap_or_default();
                println!("{} Admin-Tokens", tokens.len());
                for t in tokens {
                    println!(
                        "  {}  fingerprint {}  erstellt {}  revoked {}",
                        t["id"].as_str().unwrap_or("?"),
                        t["fingerprint"].as_str().unwrap_or("?"),
                        t["created_at_ms"].as_u64().unwrap_or(0),
                        t["revoked"].as_bool().unwrap_or(false)
                    );
                }
                Ok(())
            }
            AdminTokenAction::Revoke { addr, secret, id } => {
                let res = reqwest::Client::new()
                    .post(format!(
                        "http://{addr}/v1/config/admin-tokens/{}/revoke",
                        // Id als percent-kodiertes Pfad-Segment (Muster bucket
                        // delete): die id ist normalerweise reiner Hex, aber
                        // --id kommt vom Menschen.
                        percent_encoding::utf8_percent_encode(
                            &id,
                            percent_encoding::NON_ALPHANUMERIC
                        )
                    ))
                    .header("x-nodar-raft", secret)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("admin-token revoke", status, &body).into());
                }
                println!("revoked: {id}");
                Ok(())
            }
        },
        Command::Status { addr } => {
            let res = reqwest::get(format!("http://{addr}/v1/status"))
                .await?
                .text()
                .await?;
            let body: serde_json::Value = serde_json::from_str(&res)?;
            println!(
                "Cluster {} · Node {} · writable={} · Mitglieder={} · Shards={}",
                body["cluster_id"],
                body["node_id"],
                body["writable"],
                body["members"].as_array().map(|m| m.len()).unwrap_or(0),
                body["shards"]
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

/// Gemeinsames Antwortlesen fuer `/v1/meta`: Status + Body. Nicht-JSON-Bodies
/// (400/404/503 antworten am Server textuell) landen als String im Value —
/// sonst ginge die eigentliche Fehlermeldung verloren.
async fn meta_body(res: reqwest::Response) -> (reqwest::StatusCode, serde_json::Value) {
    let status = res.status();
    let text = res.text().await.unwrap_or_default();
    let body = serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text));
    (status, body)
}

/// Fehler-Stil wie `replace`/`split-key`: Verb + HTTP-Status + Meldung, Exit 1.
fn meta_err(verb: &str, status: reqwest::StatusCode, body: &serde_json::Value) -> String {
    let msg = body["error"]
        .as_str()
        .or_else(|| body.as_str())
        .unwrap_or("?");
    format!("{verb}: HTTP {status} — {msg}")
}

/// `meta put`-Pflichtmetadaten aus den Datei-Bytes: etag = Hex-BLAKE3
/// (dieselbe Abhaengigkeit wie fuer Gruppen-IDs), size = Bytezahl.
fn data_file_etag(path: &std::path::Path) -> Result<(String, u64), Box<dyn std::error::Error>> {
    let bytes = std::fs::read(path)?;
    Ok((
        blake3::hash(&bytes).to_hex().to_string(),
        bytes.len() as u64,
    ))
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
        assert_eq!(
            (ttl, metadata, data),
            (3600, 5000, 5000),
            "Default-Gewichte und -TTL"
        );
    }

    #[test]
    fn parses_meta_put_requires_data_file() {
        let cli = Cli::try_parse_from([
            "nodaric",
            "meta",
            "put",
            "--addr",
            "127.0.0.1:9101",
            "--bucket",
            "b",
            "--path",
            "dir/x.txt",
            "--data-file",
            "d.bin",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Meta {
                action: MetaAction::Put { .. }
            }
        ));
        // Datenquelle ist Pflicht: ohne Bytes kein ehrliches etag/size.
        assert!(Cli::try_parse_from([
            "nodaric",
            "meta",
            "put",
            "--addr",
            "127.0.0.1:9101",
            "--bucket",
            "b",
            "--path",
            "x",
        ])
        .is_err());
    }

    #[test]
    fn parses_meta_get_delete_list_commands() {
        let get = Cli::try_parse_from([
            "nodaric",
            "meta",
            "get",
            "--addr",
            "127.0.0.1:9101",
            "--bucket",
            "b",
            "--path",
            "x",
        ])
        .unwrap();
        assert!(matches!(
            get.command,
            Command::Meta {
                action: MetaAction::Get { .. }
            }
        ));
        let del = Cli::try_parse_from([
            "nodaric",
            "meta",
            "delete",
            "--addr",
            "127.0.0.1:9101",
            "--bucket",
            "b",
            "--path",
            "x",
        ])
        .unwrap();
        assert!(matches!(
            del.command,
            Command::Meta {
                action: MetaAction::Delete { .. }
            }
        ));
        // List: nur bucket Pflicht, Rest optional (cursor wird umgeschaltet).
        let list = Cli::try_parse_from([
            "nodaric",
            "meta",
            "list",
            "--addr",
            "127.0.0.1:9101",
            "--bucket",
            "b",
            "--prefix",
            "dir/",
            "--delimiter",
            "--max-keys",
            "10",
            "--start-after",
            "dir/y",
        ])
        .unwrap();
        let Command::Meta {
            action:
                MetaAction::List {
                    addr,
                    prefix,
                    delimiter,
                    max_keys,
                    start_after,
                    ..
                },
        } = list.command
        else {
            panic!("falscher subcommand");
        };
        assert_eq!(addr.port(), 9101);
        assert_eq!(prefix, "dir/");
        assert!(delimiter);
        assert_eq!(max_keys, Some(10));
        assert_eq!(start_after.as_deref(), Some("dir/y"));
    }

    #[test]
    fn parses_cluster_node_id_command() {
        let cli = Cli::try_parse_from([
            "nodaric",
            "cluster",
            "node-id",
            "--identity",
            "n/identity.key",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Cluster {
                action: ClusterAction::NodeId { .. }
            }
        ));
    }

    #[test]
    fn parses_s3_user_commands() {
        let cli = Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        let Command::S3User {
            action: S3UserAction::Create { access_key, .. },
        } = cli.command
        else {
            panic!("falscher subcommand");
        };
        assert_eq!(access_key, "", "Default: Server erzeugt den Access Key");
        // Expliziter Access Key.
        let cli = Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--access-key",
            "AKIEXAMPLEEXAMPLE1",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::S3User {
                action: S3UserAction::Create { .. }
            }
        ));
        // List: addr + secret Pflicht.
        let cli = Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "list",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::S3User {
                action: S3UserAction::List { .. }
            }
        ));
        assert!(
            Cli::try_parse_from(["nodaric", "s3-user", "list", "--addr", "127.0.0.1:9001"])
                .is_err()
        );
        // Delete: access_key Pflicht.
        let cli = Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "delete",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--access-key",
            "AKIEXAMPLEEXAMPLE1",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::S3User {
                action: S3UserAction::Delete { .. }
            }
        ));
        assert!(Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "delete",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .is_err());
    }

    #[test]
    fn parses_bucket_commands() {
        // Create: name Pflicht, factor optional (Default 3).
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "medien",
        ])
        .unwrap();
        let Command::Bucket {
            action: BucketAction::Create { name, factor, .. },
        } = cli.command
        else {
            panic!("falscher subcommand");
        };
        assert_eq!(name, "medien");
        assert_eq!(factor, 3, "Default-Faktor 3 (design.md:164)");
        // Expliziter Faktor.
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "medien",
            "--factor",
            "5",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Bucket {
                action: BucketAction::Create { factor: 5, .. }
            }
        ));
        // Ohne name laeuft create nicht.
        assert!(Cli::try_parse_from([
            "nodaric",
            "bucket",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .is_err());
        // Delete: name Pflicht.
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "delete",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "medien",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Bucket {
                action: BucketAction::Delete { .. }
            }
        ));
        assert!(Cli::try_parse_from([
            "nodaric",
            "bucket",
            "delete",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .is_err());
        // List: addr + secret Pflicht (G1).
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "list",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Bucket {
                action: BucketAction::List { .. }
            }
        ));
        assert!(
            Cli::try_parse_from(["nodaric", "bucket", "list", "--addr", "127.0.0.1:9001"]).is_err()
        );
    }

    #[test]
    fn parses_admin_token_commands() {
        // Create: addr + secret Pflicht (G1); der Klartext erzeugt die CLI.
        let cli = Cli::try_parse_from([
            "nodaric",
            "admin-token",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::AdminToken {
                action: AdminTokenAction::Create { .. }
            }
        ));
        assert!(Cli::try_parse_from([
            "nodaric",
            "admin-token",
            "create",
            "--addr",
            "127.0.0.1:9001",
        ])
        .is_err());
        // List: addr + secret Pflicht.
        let cli = Cli::try_parse_from([
            "nodaric",
            "admin-token",
            "list",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::AdminToken {
                action: AdminTokenAction::List { .. }
            }
        ));
        assert!(Cli::try_parse_from([
            "nodaric",
            "admin-token",
            "list",
            "--addr",
            "127.0.0.1:9001"
        ])
        .is_err());
        // Revoke: id Pflicht.
        let cli = Cli::try_parse_from([
            "nodaric",
            "admin-token",
            "revoke",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--id",
            "abcd1234abcd1234",
        ])
        .unwrap();
        let Command::AdminToken {
            action: AdminTokenAction::Revoke { id, .. },
        } = cli.command
        else {
            panic!("falscher subcommand");
        };
        assert_eq!(id, "abcd1234abcd1234");
        assert!(Cli::try_parse_from([
            "nodaric",
            "admin-token",
            "revoke",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .is_err());
    }

    #[test]
    fn data_file_etag_is_blake3_hex_and_size() {
        let dir = tempfile::tempdir().unwrap();
        // Offizieller BLAKE3-Vektor fuer leeren Input.
        let leer = dir.path().join("leer.bin");
        std::fs::write(&leer, b"").unwrap();
        let (etag, size) = data_file_etag(&leer).unwrap();
        assert_eq!(
            etag,
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
        assert_eq!(size, 0);
        let gefuellt = dir.path().join("daten.bin");
        std::fs::write(&gefuellt, b"root-inhalt-0123").unwrap();
        let (etag, size) = data_file_etag(&gefuellt).unwrap();
        assert_eq!(etag.len(), 64);
        assert!(etag.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(etag.chars().all(|c| !c.is_ascii_uppercase()), "hex klein");
        assert_eq!(size, 16);
    }
}
