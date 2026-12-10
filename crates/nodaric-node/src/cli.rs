//! CLI: start node, issue join tokens, show status.

use std::path::PathBuf;

use base64::Engine;
use clap::{Parser, Subcommand};
use nodaric_core::config::NodeConfig;
use nodaric_core::identity::{ClusterKey, NodeIdentity};
use nodaric_core::join::{JoinClaims, JoinToken};

#[derive(Debug, Parser)]
#[command(name = "nodaric", about = "Nodaric P2P storage cluster")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start the node with a configuration file
    Node {
        #[arg(long)]
        config: PathBuf,
    },
    /// Cluster key management
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },
    /// Issue a join token for a node
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Show the status of a running node
    Status {
        #[arg(long)]
        addr: std::net::SocketAddr,
    },
    /// Swap a defective replica of a meta shard for a new node
    /// (member replace, Task 15). Requires a config leader node that is
    /// reachable (`--addr`), plus its raft secret (`--secret`) for the
    /// G1 route. `--old` and `--new` are node ids (32 hex); the new node must
    /// already be a cluster member.
    Replace {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Shard group ID (u64).
        #[arg(long)]
        group: u64,
        /// Node to replace (hex node id).
        #[arg(long)]
        old: String,
        /// New replica node (hex node id).
        #[arg(long)]
        new: String,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
    },
    /// Meta shard management (Task 16).
    Meta {
        #[command(subcommand)]
        action: MetaAction,
    },
    /// S3 user management (Plan 3, Task 8) via the G1 route
    /// `/v1/config/s3-users` of the config leader.
    S3User {
        #[command(subcommand)]
        action: S3UserAction,
    },
    /// Bucket management (Plan 3, Task 9) via the G1 route
    /// `/v1/config/buckets` of the config leader.
    Bucket {
        #[command(subcommand)]
        action: BucketAction,
    },
    /// Admin token management of the UI (Plan 4, Task 2) via the G1 route
    /// `/v1/config/admin-tokens` of the config leader.
    AdminToken {
        #[command(subcommand)]
        action: AdminTokenAction,
    },
    /// User (account) management (user management Task 5) via the G1 route
    /// `/v1/config/users` of the config leader.
    User {
        #[command(subcommand)]
        action: UserAction,
    },
}

#[derive(Debug, Subcommand)]
pub enum BucketAction {
    /// Create a new bucket. `--factor` is the replication factor (default
    /// 3; minimum 3, maximum = number of members with data weight — the
    /// validation runs in the config SM).
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Name of the bucket.
        #[arg(long)]
        name: String,
        /// Replication factor (default 3).
        #[arg(long, default_value_t = 3)]
        factor: u16,
    },
    /// Delete a bucket. The empty rule (409 on a non-empty bucket)
    /// is enforced by the S3 level (Task 10) — this route is the config side.
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Bucket name to delete.
        #[arg(long)]
        name: String,
    },
    /// List buckets with factor, owner and creation time.
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum S3UserAction {
    /// Create a new S3 user; access key and secret are printed EXACTLY ONCE
    /// to stdout (the secret exists nowhere else — the list shows
    /// only masks). `--access-key` empty = server creates one (20 chars).
    /// `--owner` and `--label` are optional; without `--owner` the user
    /// lands under the reserved account "default" (the ownerless path
    /// keeps working).
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Desired access key; leave empty for auto-generation.
        #[arg(long, default_value = "")]
        access_key: String,
        /// Owner of the secret (a user from `user create`); empty = "default".
        #[arg(long, default_value = "")]
        owner: String,
        /// Free-form note set at creation (e.g. the client name).
        #[arg(long, default_value = "")]
        label: String,
    },
    /// List access keys with masked secrets (never the full secrets),
    /// owner, status and label.
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
    },
    /// Revoke an S3 user secret — the secret stops working at once
    /// (SigV4 rejects it). The record stays in the list (status "revoked").
    Revoke {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Access key to revoke.
        #[arg(long)]
        access_key: String,
    },
    /// Delete S3 user.
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Access key to delete.
        #[arg(long)]
        access_key: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum AdminTokenAction {
    /// Create a new admin token. The 64-character lowercase-hex plaintext is
    /// created here (CLI) and printed EXACTLY ONCE to stdout — server-side
    /// only the keyed BLAKE3 hash is persisted (the list shows fingerprints).
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
    },
    /// List admin tokens with fingerprint, creation time and revoke status
    /// (never the plaintext, never the full hash).
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
    },
    /// Revoke an admin token — kills the UI sessions of this id at once.
    Revoke {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Id of the token (16 hex chars from `create`).
        #[arg(long)]
        id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum UserAction {
    /// Create a user (account). A user holds no secret — S3 secrets come
    /// from `s3-user create --owner <name>`. Nothing secret is printed.
    Create {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Name of the user (a-z A-Z 0-9 and -).
        #[arg(long)]
        name: String,
    },
    /// List users with their creation time.
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
    },
    /// Delete a user. A user with S3 secrets cannot be deleted — the
    /// server answers 409 with the reason (revoke or delete the secrets
    /// first).
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Raft secret (hex, 64 chars) — G1 header of the admin route.
        #[arg(long)]
        secret: String,
        /// Name of the user to delete.
        #[arg(long)]
        name: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum MetaAction {
    /// Write object metadata (`POST /v1/meta/put`). The bytes come from
    /// `--data-file`; etag = hex BLAKE3 of the content, size = byte count. The
    /// `/v1/meta` surface is public (no secret) — it hangs on the
    /// RPC listener of the node.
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
    /// Show metadata of a key (`GET /v1/meta/get`) — returns the
    /// node answer as JSON (bucket, path, version, etag, size,
    /// meta_json).
    Get {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long)]
        path: String,
    },
    /// Delete a key (`DELETE /v1/meta/delete`). 404 (key
    /// missing) is an error like at get — roundtrip tests stay honest.
    Delete {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long)]
        path: String,
    },
    /// List keys of a bucket (`GET /v1/meta/list`). One page per
    /// call; on `truncated` the CLI shows the next cursor — call again
    /// with `--start-after <cursor>`.
    List {
        #[arg(long)]
        addr: std::net::SocketAddr,
        #[arg(long)]
        bucket: String,
        #[arg(long, default_value = "")]
        prefix: String,
        /// Switch: delimiter `/` — collapses keys under `prefix/`
        /// to common prefixes (only value supported by the server).
        #[arg(long)]
        delimiter: bool,
        #[arg(long)]
        max_keys: Option<usize>,
        #[arg(long)]
        start_after: Option<String>,
    },
    /// Query the median split key of a shard group (same G1 route the
    /// auto-split planner uses). `--addr` must hit the GROUP leader
    /// — a follower answers 503. Success: JSON with
    /// `split_key_b64`; 409 = fewer than two distinct keys in the
    /// range (a split would be an empty child).
    SplitKey {
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// Shard group ID (u64).
        #[arg(long)]
        group: u64,
        /// Raft secret (hex, 64 chars) — G1 header of the internal route.
        #[arg(long)]
        secret: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum ClusterAction {
    /// Create a new cluster key; public key (base64) on stdout
    Keygen {
        /// Target file for the 32-byte seed (not overwritten if present)
        #[arg(long)]
        out: PathBuf,
    },
    /// Read the node id (32 hex) from an existing identity file — like
    /// Plan 1 derives identities (SHA-256 over public key, 16 bytes).
    /// The dev cluster needs this for the [raft] members list, before the node
    /// starts (token create writes the file, but only delivers the token).
    NodeId {
        #[arg(long)]
        identity: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
pub enum TokenAction {
    Create {
        /// File with the 32-byte seed of the cluster key
        #[arg(long)]
        cluster_key: PathBuf,
        /// File with the 32-byte seed of the joining node (created if missing)
        #[arg(long)]
        identity: PathBuf,
        /// Metadata weight in basis points
        #[arg(long, default_value_t = 5000)]
        metadata: u16,
        /// Data weight in basis points
        #[arg(long, default_value_t = 5000)]
        data: u16,
        /// Validity in seconds
        #[arg(long, default_value_t = 3600)]
        ttl: u64,
        /// Cluster id (must match the node configuration)
        #[arg(long, default_value = "default")]
        cluster_id: String,
    },
}

pub async fn run(
    command: Command,
    log_ring: std::sync::Arc<crate::logring::LogRing>,
) -> Result<(), Box<dyn std::error::Error>> {
    match command {
        Command::Node { config } => {
            let text = std::fs::read_to_string(&config)?;
            let cfg = NodeConfig::from_toml_str(&text)?;
            let handle = crate::runtime::start_with_log_ring(cfg, log_ring).await?;
            tracing::info!(node = %handle.node_id, rpc = %handle.rpc_addr, ui = %handle.ui_addr, "started");
            tokio::signal::ctrl_c().await?;
            handle.shutdown().await;
            Ok(())
        }
        Command::Cluster { action } => match action {
            ClusterAction::Keygen { out } => {
                // Seed file in the identical format as identity.key; present -> kept.
                let identity = NodeIdentity::load_or_create(&out)?;
                let pk = base64::engine::general_purpose::STANDARD
                    .encode(identity.public_key().as_bytes());
                println!("{pk}");
                Ok(())
            }
            ClusterAction::NodeId { identity } => {
                // Fail-fast on a typo instead of silent recreation: duplicate
                // identities (read vs. used) are the bad variant.
                if !identity.exists() {
                    return Err(format!("identity file not found: {}", identity.display()).into());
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
                .map_err(|_| "cluster_key file must be 32 bytes")?;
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
                println!("replica swapped: group {group} → [{ids}]");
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
                    "stored: {bucket}/{path} · version {} · etag {etag} · size {size} B",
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
                // Meta JSON like from the server (version/etag/size/meta_json).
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
                println!("deleted: {bucket}/{path}");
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
                println!("bucket {bucket} — {} entries", entries.len());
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
                                println!("  {p}  (prefix)");
                            }
                        }
                    }
                }
                if body["truncated"].as_bool() == Some(true) {
                    // No cursor loop in the CLI (minimal): the user reruns with
                    // what is returned — single call + truncated display.
                    println!(
                        "truncated — continue with: --start-after \"{}\"",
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
                owner,
                label,
            } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/s3-users"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({
                        "access_key": access_key, "removed": false,
                        "owner": owner, "label": label
                    }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("s3-user create", status, &body).into());
                }
                // Only output of the secret — after that only the mask.
                println!("access_key: {}", body["access_key"].as_str().unwrap_or("?"));
                println!("secret: {}", body["secret"].as_str().unwrap_or("?"));
                println!("(the secret appears only at creation)");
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
                println!("{} S3 users", users.len());
                for u in users {
                    println!(
                        "  {}  {}  owner {}  status {}  label {}",
                        u["access_key"].as_str().unwrap_or("?"),
                        u["secret_masked"].as_str().unwrap_or("?"),
                        u["owner"].as_str().unwrap_or("?"),
                        u["status"].as_str().unwrap_or("?"),
                        u["label"].as_str().unwrap_or("?")
                    );
                }
                Ok(())
            }
            S3UserAction::Revoke {
                addr,
                secret,
                access_key,
            } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/s3-users"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({
                        "access_key": access_key, "revoked": true
                    }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("s3-user revoke", status, &body).into());
                }
                println!("revoked: {access_key}");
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
                println!("deleted: {access_key}");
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
                println!("created: {name} · factor {factor}");
                Ok(())
            }
            BucketAction::Delete { addr, secret, name } => {
                let res = reqwest::Client::new()
                    .delete(format!(
                        "http://{addr}/v1/config/buckets/{}",
                        // Name as a percent-encoded path segment (review
                        // class like the forward fix in http.rs): / ? # %
                        // would redirect the path; the G1 route decodes.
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
                println!("deleted: {name}");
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
                        "  {}  factor {}  owner {}  created {}",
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
                // The plaintext is created only here — the server sees it once
                // in the body and answers with id + token (only output).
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
                println!("(the token appears only at creation)");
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
                        "  {}  fingerprint {}  created {}  revoked {}",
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
                        // Id as a percent-encoded path segment (pattern bucket
                        // delete): the id is normally pure hex, but
                        // --id comes from a human.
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
        Command::User { action } => match action {
            UserAction::Create { addr, secret, name } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/users"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({ "name": name, "removed": false }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("user create", status, &body).into());
                }
                // A user holds no secret — nothing secret is printed.
                println!("created: {name}");
                Ok(())
            }
            UserAction::List { addr, secret } => {
                let res = reqwest::Client::new()
                    .get(format!("http://{addr}/v1/config/users"))
                    .header("x-nodar-raft", secret)
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    return Err(meta_err("user list", status, &body).into());
                }
                let users = body["users"].as_array().cloned().unwrap_or_default();
                println!("{} users", users.len());
                for u in users {
                    println!(
                        "  {}  created {}",
                        u["name"].as_str().unwrap_or("?"),
                        u["created_ms"].as_u64().unwrap_or(0)
                    );
                }
                Ok(())
            }
            UserAction::Delete { addr, secret, name } => {
                let res = reqwest::Client::new()
                    .post(format!("http://{addr}/v1/config/users"))
                    .header("x-nodar-raft", secret)
                    .json(&serde_json::json!({ "name": name, "removed": true }))
                    .send()
                    .await?;
                let (status, body) = meta_body(res).await;
                if !status.is_success() {
                    // A has_secrets rejection (409) lands here: meta_err
                    // shows the server reason (the `error` field).
                    return Err(meta_err("user delete", status, &body).into());
                }
                println!("deleted: {name}");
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
                "Cluster {} · Node {} · writable={} · members={} · shards={}",
                body["cluster_id"],
                body["node_id"],
                body["writable"],
                body["members"].as_array().map(|m| m.len()).unwrap_or(0),
                body["shards"]
            );
            if let Some(members) = body["members"].as_array() {
                for m in members {
                    println!(
                        "  {} {} {} (metadata {}bp, data {}bp)",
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

/// Shared answer reading for `/v1/meta`: status + body. Non-JSON bodies
/// (400/404/503 answer textually at the server) land as a string in the value —
/// otherwise the actual error message would be lost.
async fn meta_body(res: reqwest::Response) -> (reqwest::StatusCode, serde_json::Value) {
    let status = res.status();
    let text = res.text().await.unwrap_or_default();
    let body = serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text));
    (status, body)
}

/// Error style like `replace`/`split-key`: verb + HTTP status + message, exit 1.
fn meta_err(verb: &str, status: reqwest::StatusCode, body: &serde_json::Value) -> String {
    let msg = body["error"]
        .as_str()
        .or_else(|| body.as_str())
        .unwrap_or("?");
    format!("{verb}: HTTP {status} — {msg}")
}

/// `meta put` required metadata from the file bytes: etag = hex BLAKE3
/// (same dependency as for group ids), size = byte count.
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
        // Node ids parseable in the canonical form (32 hex).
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
        // Secret is required: the route sits behind G1, without header 401.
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
            "default weights and TTL"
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
        // Data source is required: without bytes no honest etag/size.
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
        // List: only bucket required, rest optional (cursor is switched).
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
        assert_eq!(access_key, "", "default: server creates the access key");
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
        // List: addr + secret required.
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
        // Delete: access_key required.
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
        // Create: name required, factor optional (default 3).
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "media",
        ])
        .unwrap();
        let Command::Bucket {
            action: BucketAction::Create { name, factor, .. },
        } = cli.command
        else {
            panic!("wrong subcommand");
        };
        assert_eq!(name, "media");
        assert_eq!(factor, 3, "Default factor 3 (design.md:164)");
        // Explicit factor.
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "media",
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
        // Without name create does not run.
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
        // Delete: name required.
        let cli = Cli::try_parse_from([
            "nodaric",
            "bucket",
            "delete",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "media",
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
        // List: addr + secret required (G1).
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
        // Create: addr + secret required (G1); the CLI creates the plaintext.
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
        // List: addr + secret required.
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
        // Revoke: id required.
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
    fn parses_user_and_s3_user_revoke_commands() {
        // s3-user revoke: access_key required.
        let cli = Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "revoke",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--access-key",
            "AKIEXAMPLEEXAMPLE1",
        ])
        .unwrap();
        let Command::S3User {
            action: S3UserAction::Revoke { access_key, .. },
        } = cli.command
        else {
            panic!("wrong subcommand");
        };
        assert_eq!(access_key, "AKIEXAMPLEEXAMPLE1");
        assert!(Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "revoke",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .is_err());
        // s3-user create: owner and label are optional — ownerless create
        // still works (the route puts it under the reserved account "default").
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
            action: S3UserAction::Create { owner, label, .. },
        } = cli.command
        else {
            panic!("wrong subcommand");
        };
        assert_eq!(owner, "", "ownerless create stays ownerless");
        assert_eq!(label, "", "no label by default");
        // With owner and label.
        let cli = Cli::try_parse_from([
            "nodaric",
            "s3-user",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--owner",
            "alice",
            "--label",
            "photo client",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::S3User {
                action: S3UserAction::Create { .. }
            }
        ));
        // user create: name required (no secret involved).
        let cli = Cli::try_parse_from([
            "nodaric",
            "user",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "alice",
        ])
        .unwrap();
        let Command::User {
            action: UserAction::Create { name, .. },
        } = cli.command
        else {
            panic!("wrong subcommand");
        };
        assert_eq!(name, "alice");
        assert!(Cli::try_parse_from([
            "nodaric",
            "user",
            "create",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .is_err());
        // user list: addr + secret required.
        let cli = Cli::try_parse_from([
            "nodaric",
            "user",
            "list",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::User {
                action: UserAction::List { .. }
            }
        ));
        assert!(
            Cli::try_parse_from(["nodaric", "user", "list", "--addr", "127.0.0.1:9001"]).is_err()
        );
        // user delete: name required.
        let cli = Cli::try_parse_from([
            "nodaric",
            "user",
            "delete",
            "--addr",
            "127.0.0.1:9001",
            "--secret",
            &"07".repeat(32),
            "--name",
            "alice",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::User {
                action: UserAction::Delete { .. }
            }
        ));
        assert!(Cli::try_parse_from([
            "nodaric",
            "user",
            "delete",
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
        // Official BLAKE3 vector for empty input.
        let empty = dir.path().join("empty.bin");
        std::fs::write(&empty, b"").unwrap();
        let (etag, size) = data_file_etag(&empty).unwrap();
        assert_eq!(
            etag,
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
        assert_eq!(size, 0);
        let filled = dir.path().join("data.bin");
        std::fs::write(&filled, b"root-content-0123").unwrap();
        let (etag, size) = data_file_etag(&filled).unwrap();
        assert_eq!(etag.len(), 64);
        assert!(etag.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(
            etag.chars().all(|c| !c.is_ascii_uppercase()),
            "hex lowercase"
        );
        assert_eq!(size, 17);
    }
}
