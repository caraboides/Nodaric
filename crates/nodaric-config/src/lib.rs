//! Config group: the authoritative view of cluster members and shard
//! boundaries. Its own openraft group (3 replicas), so join and shard cuts
//! only become visible after commit — not via gossip.
//!
//! Plan 2 moves the group onto the real stack: 16-byte `NodeId` and
//! `NodeInfo` from `nodaric-raftbase`, persistent `LogStore` (redb file
//! `<store_dir>/config.redb`), HTTP transport (`HttpFactory`, group key
//! `"config"`) and the bring-up rule from Spec §4: the first three nodes are
//! members, the bootstrapper (lowest node ID) calls `initialize()` exactly
//! once when the group is uninitialized.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::stream::TryStreamExt;
use nodaric_raftbase::{
    authenticated_client, group_id_for_range, raft_router, HttpFactory, LogStore, RaftHttpState,
    RaftInstance, SnapshotBytes,
};
use nodaric_s3::{S3User, SecretStatus};
use nodaric_store::{group_key, Store, SM_TABLE};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::errors::ClientWriteError;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{Config, OptionalSend, Raft, ServerState, StoredMembership};
use serde::{Deserialize, Serialize};

// Identities now come from raftbase (16 bytes, no longer u64).
pub use nodaric_raftbase::{GroupId, NodeId, NodeInfo};

pub mod planner;

openraft::declare_raft_types!(
    pub TypeConfig:
        NodeId = NodeId,
        Node = NodeInfo,
        D = ConfigCmd,
        R = ConfigResponse,
);

/// Stable group ID of the config group in the shared redb tables: same
/// BLAKE3 schema as the shard groups, the input here is the group name (the
/// config group is not a range shard).
pub fn config_group() -> GroupId {
    static GROUP: LazyLock<GroupId> = LazyLock::new(|| group_id_for_range(b"config"));
    *GROUP
}

/// Path of the config redb inside the store directory.
pub fn config_store_path(store_dir: &Path) -> std::path::PathBuf {
    store_dir.join("config.redb")
}

/// Group key of the config group on the HTTP transport.
pub const HTTP_GROUP: &str = "config";

/// A node that joins, committed over the group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerWire {
    /// 32 hex characters (nodaric_core::identity::NodeId)
    pub node_id: String,
    pub public_key: String,
    pub addr: String,
    pub metadata_weight: u16,
    pub data_weight: u16,
    pub generation: u64,
}

/// Range entry of the shard map (Spec §5): half-open `[start, end)`; an
/// empty `end` means unbounded (end of keyspace), so the initial
/// whole-keyspace shard `{start: [], end: []}` is representable. `id` is the
/// group of the range START boundary (`group_id_for_range`); `epoch` rises
/// with every split of this range (fencing, Spec §5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardWire {
    pub id: GroupId,
    pub start: Vec<u8>,
    /// Exclusive upper bound; empty = unbounded.
    pub end: Vec<u8>,
    pub replicas: [NodeId; 3],
    pub epoch: u64,
}

impl ShardWire {
    /// Does `key` fall in this range ([start, end), empty end = unbounded)?
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && (self.end.is_empty() || key < self.end.as_slice())
    }

    /// Do two half-open ranges overlap? Empty `end` counts as +∞; mere
    /// border touching ([a,m) and [m,z)) is no overlap.
    fn overlaps(&self, other: &ShardWire) -> bool {
        (other.end.is_empty() || self.start.as_slice() < other.end.as_slice())
            && (self.end.is_empty() || other.start.as_slice() < self.end.as_slice())
    }
}

/// Default replication factor per bucket (design.md:164/173: default 3,
/// minimum 3; r=2 is rejected by design.md:282).
pub const DEFAULT_BUCKET_FACTOR: u16 = 3;

fn default_bucket_factor() -> u16 {
    DEFAULT_BUCKET_FACTOR
}

/// Data protection of a bucket (ec-hybrid plan, Task 2): erasure coding
/// (default) or replication. Node-count validation lives in the node layer
/// (Task 7); the config plane only stores the choice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BucketProtection {
    /// Erasure coding: k data shards + m parity shards.
    Erasure { k: u8, m: u8 },
    /// Replication with the given factor.
    Replication { factor: u16 },
}

impl Default for BucketProtection {
    fn default() -> Self {
        BucketProtection::Erasure { k: 2, m: 1 }
    }
}

/// Entry in the bucket register (Spec §7). The empty rule for delete (S3:
/// 409 on a non-empty bucket) cannot be checked by THIS state machine —
/// emptiness lives in the META group (different keyspace area). Ruling
/// Task 9: the config side stays deliberately lenient (`RemoveBucket` knows
/// no objects); the 409 not_empty mapping sits in Task 10 on the S3 level
/// (DeleteBucket asks the object register of the meta shards).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketInfo {
    pub owner: String,
    pub created_at: u64,
    /// Replication factor per bucket (Plan 3, Task 9). `serde(default = 3)`:
    /// older persisted states, snapshots and marker rows without the field
    /// stay readable.
    #[serde(default = "default_bucket_factor")]
    pub factor: u16,
    /// Data protection per bucket (ec-hybrid plan, Task 2). `serde(default)`
    /// (EC(2,1)): older persisted states without the field stay readable.
    #[serde(default)]
    pub protection: BucketProtection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ConfigCmd {
    #[error("Join({node_id})", node_id = .0.node_id)]
    Join(PeerWire),
    #[error("Remove({node_id})")]
    Remove { node_id: String },
    #[error("AddShard({})", shard.id.0)]
    AddShard { shard: ShardWire },
    #[error("SplitShard({})", old.0)]
    SplitShard {
        old: GroupId,
        split_key: Vec<u8>,
        right_replicas: [NodeId; 3],
    },
    #[error("DropShard({})", id.0)]
    DropShard { id: GroupId },
    #[error("UpdateShardReplicas({})", group.0)]
    UpdateShardReplicas {
        group: GroupId,
        replicas: [NodeId; 3],
    },
    #[error("AddBucket({name})")]
    AddBucket {
        name: String,
        owner: String,
        created_at: u64,
    },
    /// Bucket with an explicit replication factor (Plan 3, Task 9).
    /// Deliberately its OWN variant instead of a field on the old
    /// `AddBucket`: the serde_json LogStore keeps replicating old log
    /// entries that do not know an extra field on the old variant — their
    /// deserialization would then fail. Apply of `AddBucket` defaults to 3.
    #[error("AddBucketWithFactor({name}, factor={factor})")]
    AddBucketWithFactor {
        name: String,
        owner: String,
        created_at: u64,
        factor: u16,
    },
    /// Change the replication factor of an existing bucket (Plan 3, Task 9):
    /// unknown bucket or invalid factor -> rejection.
    #[error("SetBucketFactor({name}, factor={factor})")]
    SetBucketFactor { name: String, factor: u16 },
    /// Change the data protection of an existing bucket (ec-hybrid plan,
    /// Task 2): unknown bucket -> rejection.
    #[error("SetBucketProtection({name})")]
    SetBucketProtection {
        name: String,
        protection: BucketProtection,
    },
    #[error("RemoveBucket({name})")]
    RemoveBucket { name: String },
    /// S3 user (Plan 3, Task 8; lifecycle extended by user management):
    /// `removed=false, revoked=false` creates the secret (duplicate ->
    /// rejection), `revoked=true` revokes an existing secret (missing or
    /// already revoked -> rejection, mirroring AdminToken), `removed=true`
    /// deletes it (missing -> rejection). `owner`/`label`/`created_ms` fill
    /// the record at create. The new fields are `serde(default)`: old log
    /// entries without them stay replayable (AddBucketWithFactor lesson —
    /// the serde_json LogStore replays old entries). The secret is a
    /// plaintext field of the config SM (trust domain like raft-secret);
    /// Display/Logs NEVER show the secret (Ledger rule). Charset rule
    /// (Plan 5, Task 9): created keys must be ASCII-alphanumeric
    /// (`a-z A-Z 0-9`) — a `/` would split the credential scope of the
    /// SigV4 verification and make the key never authenticatable. Deleting
    /// happens WITHOUT charset check: old keys (e.g. with `/`) stay
    /// deletable (rotation path: delete + create new).
    #[error("S3User({access_key}, removed={removed}, revoked={revoked})")]
    S3User {
        access_key: String,
        secret: String,
        /// The user (account) that owns this secret; empty = unassigned.
        #[serde(default)]
        owner: String,
        /// Free-form note set at creation (e.g. the client name).
        #[serde(default)]
        label: String,
        /// Creation time in milliseconds since the epoch; 0 = unset.
        #[serde(default)]
        created_ms: u64,
        removed: bool,
        /// `true` = revoke the secret (status -> Revoked); the other
        /// fields are ignored on revoke (like AdminToken).
        #[serde(default)]
        revoked: bool,
    },
    /// User register entry (user management): `removed=false` creates the
    /// user (duplicate -> rejection), `removed=true` deletes it — but a
    /// delete is REJECTED while ANY secret in `s3_users` still has this
    /// name as owner (revoked included; code `has_secrets`). Deleting an
    /// unknown user is a rejection (like RemoveBucket). Mirrors the
    /// AdminToken shape: the command carries `created_ms`.
    #[error("User({name}, removed={removed})")]
    User {
        name: String,
        created_ms: u64,
        removed: bool,
    },
    /// Admin token of the UI (Plan 4, Task 1): `revoked=false` creates the
    /// token or updates it (insert/update via the id), `revoked=true`
    /// revokes an existing token. Only the keyed BLAKE3 hash is persisted
    /// (see [`admin_token_hash`]); the plaintext exists only once in the
    /// CLI output. Display/Logs never show the hash material — only the id
    /// (anti-goal rule).
    #[error("AdminToken({id}, revoked={revoked})")]
    AdminToken {
        id: String,
        token_hash: String,
        created_at_ms: u64,
        revoked: bool,
    },
    /// Change the bucket owner (Plan 4, Task 4: UI PATCH owner). Unknown
    /// bucket -> `not_found`; empty owner -> `invalid_owner`.
    #[error("SetBucketOwner({name}, owner={owner})")]
    SetBucketOwner { name: String, owner: String },
}

/// Entry in the admin-token register (Plan 4, Task 1). The plaintext token
/// exists nowhere — only the keyed BLAKE3 hash is persisted (see
/// [`admin_token_hash`]). `revoked` kills UI sessions immediately: the
/// middleware checks the status on every request against this view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminTokenRecord {
    /// Keyed BLAKE3 hash of the token as hex (64 characters); never the plaintext.
    pub token_hash: String,
    pub created_at_ms: u64,
    pub revoked: bool,
}

/// One entry of the user register (user management): the name is the map
/// key, only the creation time lives here. The secrets of a user live in
/// `s3_users` with this name as their `owner`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserMeta {
    pub created_ms: u64,
}

/// Hash derivation for admin tokens (Plan 4, Task 1 — contract pin):
/// `blake3::keyed_hash` with the token id as key and the plaintext token as
/// input, output as hex (64 characters, lowercase). `keyed_hash` requires a
/// fixed key of 32 bytes: the id bytes are padded to 32 bytes with zeros
/// (real ids are 16-character hex from Task 2 — no truncation). The keying
/// makes every hash id-specific: the login compares per token_id, a hash
/// over one id cannot be checked against another id.
pub fn admin_token_hash(id: &str, token: &str) -> String {
    let mut key = [0u8; 32];
    let n = id.len().min(key.len());
    key[..n].copy_from_slice(&id.as_bytes()[..n]);
    blake3::keyed_hash(&key, token.as_bytes())
        .to_hex()
        .to_string()
}

/// Stable apply codes (Plan 3, Task 9) — machine contract for HTTP/CLI: the
/// reason string stays for humans, the code is the mapping. Rule: changes
/// only with docs here + ledger note.
pub mod code {
    /// Applied (create/change).
    pub const OK: &str = "ok";
    /// Deleted (RemoveBucket/DropShard/S3User delete).
    pub const REMOVED_OK: &str = "removed_ok";
    /// Already exists (duplicate bucket/shard/user). HTTP: 409.
    pub const ALREADY_EXISTS: &str = "already_exists";
    /// User delete blocked: at least one secret (revoked included) still
    /// has this user as owner. HTTP: 409.
    pub const HAS_SECRETS: &str = "has_secrets";
    /// Entry missing (delete/drop/update of an unknown entry).
    /// HTTP: 404 (Ledger T6->T9: DropShard/missing -> 404).
    pub const NOT_FOUND: &str = "not_found";
    /// Bucket factor < 3 or > number of data-weight members. HTTP: 400.
    pub const INVALID_FACTOR: &str = "invalid_factor";
    /// Bucket owner empty (SetBucketOwner). HTTP: 400.
    pub const INVALID_OWNER: &str = "invalid_owner";
    /// Shard range overlap (AddShard). HTTP: 400.
    pub const OVERLAP: &str = "overlap";
    /// Split collision on the right ID — alarm path (Ledger T6->T9).
    pub const COLLISION_ALARM: &str = "collision_alarm";
    /// Replica is not a member (member replace).
    pub const MISSING_MEMBER: &str = "missing_member";
    /// Replica set invalid (not three distinct nodes).
    pub const INVALID_REPLICAS: &str = "invalid_replicas";
    /// split_key does not lie strictly inside the mother range.
    pub const INVALID_SPLIT_KEY: &str = "invalid_split_key";
    /// General input error (e.g. S3User without access_key/secret).
    /// HTTP: 400.
    pub const INVALID: &str = "invalid";
}

/// Stable code for a SUCCESSFUL apply: delete commands carry `removed_ok`,
/// everything else `ok`.
pub fn success_code(cmd: &ConfigCmd) -> &'static str {
    match cmd {
        ConfigCmd::RemoveBucket { .. } | ConfigCmd::DropShard { .. } => code::REMOVED_OK,
        ConfigCmd::S3User { removed: true, .. } | ConfigCmd::User { removed: true, .. } => {
            code::REMOVED_OK
        }
        _ => code::OK,
    }
}

/// Maps an apply rejection to the stable code. The reason strings are built
/// in this crate (same file), so the matching is an internal contract —
/// every mapping is pinned in `code_field_stable`.
pub fn rejection_code(cmd: &ConfigCmd, reason: &str) -> &'static str {
    match cmd {
        ConfigCmd::AddShard { .. } => {
            if reason.contains("overlap") {
                code::OVERLAP
            } else {
                code::ALREADY_EXISTS
            }
        }
        ConfigCmd::SplitShard { .. } => {
            if reason.contains("already exists") {
                // Ledger T6->T9: right split ID collides -> alarm.
                code::COLLISION_ALARM
            } else if reason.contains("missing") {
                code::NOT_FOUND
            } else {
                code::INVALID_SPLIT_KEY
            }
        }
        ConfigCmd::DropShard { .. } => code::NOT_FOUND,
        ConfigCmd::UpdateShardReplicas { .. } => {
            if reason.contains("missing") {
                code::NOT_FOUND
            } else if reason.contains("member") {
                code::MISSING_MEMBER
            } else {
                code::INVALID_REPLICAS
            }
        }
        ConfigCmd::AddBucket { .. } | ConfigCmd::AddBucketWithFactor { .. } => {
            if reason.contains("already exists") {
                code::ALREADY_EXISTS
            } else if reason.contains("factor") {
                code::INVALID_FACTOR
            } else {
                code::INVALID
            }
        }
        ConfigCmd::SetBucketFactor { .. } => {
            if reason.contains("missing") {
                code::NOT_FOUND
            } else {
                code::INVALID_FACTOR
            }
        }
        ConfigCmd::SetBucketProtection { .. } => {
            if reason.contains("missing") {
                code::NOT_FOUND
            } else {
                code::INVALID
            }
        }
        ConfigCmd::AdminToken { .. } => {
            if reason.contains("missing") || reason.contains("already revoked") {
                // Unknown id AND already revoked: for the client there is
                // no revocable token under this id -> 404 (the revoke
                // contract only knows 204 and 404).
                code::NOT_FOUND
            } else {
                code::INVALID
            }
        }
        ConfigCmd::SetBucketOwner { .. } => {
            if reason.contains("missing") {
                code::NOT_FOUND
            } else {
                code::INVALID_OWNER
            }
        }
        ConfigCmd::RemoveBucket { .. } => code::NOT_FOUND,
        ConfigCmd::S3User { .. } => {
            if reason.contains("already exists") {
                code::ALREADY_EXISTS
            } else if reason.contains("missing") || reason.contains("already revoked") {
                // Unknown key AND already revoked: for the client there is
                // no revocable secret under this key -> 404 (mirrors
                // AdminToken).
                code::NOT_FOUND
            } else {
                code::INVALID
            }
        }
        ConfigCmd::User { .. } => {
            if reason.contains("has secrets") {
                code::HAS_SECRETS
            } else if reason.contains("already exists") {
                code::ALREADY_EXISTS
            } else if reason.contains("missing") {
                code::NOT_FOUND
            } else {
                code::INVALID
            }
        }
        // Join/Remove never reject — the path is defensive.
        ConfigCmd::Join(_) | ConfigCmd::Remove { .. } => code::OK,
    }
}

/// Answer to every client_write: `ok=false` on a rejected apply (e.g. range
/// overlap, bucket duplicate) with a reason — the entry was NOT changed, but
/// committed (the raft log keeps the command; rejection is a legitimate,
/// repeatable state, no consensus error).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigResponse {
    pub ok: bool,
    pub reason: Option<String>,
    /// Stable machine code (module [`code`], Plan 3 Task 9).
    /// `serde(default)`: older serialized answers without the field stay
    /// readable.
    #[serde(default)]
    pub code: Option<String>,
}

impl ConfigResponse {
    fn applied(code: &'static str) -> Self {
        Self {
            ok: true,
            reason: None,
            code: Some(code.to_string()),
        }
    }

    fn rejected(reason: String, code: &'static str) -> Self {
        Self {
            ok: false,
            reason: Some(reason),
            code: Some(code.to_string()),
        }
    }
}

impl fmt::Display for ConfigResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.ok {
            write!(f, "ok")
        } else {
            write!(f, "rejected: {}", self.reason.as_deref().unwrap_or("?"))
        }
    }
}

/// Authoritative members, shard and bucket view (read-only projection of
/// the SM state).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    pub members: BTreeMap<String, PeerWire>,
    /// Shard ID -> range entry. Sorted by GroupId (hash), NOT by keyspace —
    /// range lookups use linear over-scan (map size is small: splits, no
    /// per-key entries).
    #[serde(default)]
    pub shards: BTreeMap<GroupId, ShardWire>,
    #[serde(default)]
    pub buckets: BTreeMap<String, BucketInfo>,
}

impl ShardMap {
    /// Owner shard of a key: half-open [start, end), empty end = unbounded.
    pub fn shard_for(&self, key: &[u8]) -> Option<&ShardWire> {
        self.shards.values().find(|s| s.contains(key))
    }

    /// All shards whose range truly cuts the area [start, end) (empty `end`
    /// = +∞; mere touching like in `overlaps` counts as none) — prefix
    /// listing (Task 10) across the shard boundaries.
    pub fn shards_intersecting(&self, start: &[u8], end: Option<&[u8]>) -> Vec<&ShardWire> {
        self.shards
            .values()
            .filter(|s| {
                end.is_none_or(|e| s.start.as_slice() < e)
                    && (s.end.is_empty() || start < s.end.as_slice())
            })
            .collect()
    }

    pub fn contains_bucket(&self, name: &str) -> bool {
        self.buckets.contains_key(name)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("no leader reachable")]
    NoLeader,
    #[error("Write/read only on the leader — forward to {0:?}")]
    ForwardToLeader(Option<NodeId>),
    #[error("Write failed: {0}")]
    Write(String),
    #[error("Storage error: {0}")]
    Storage(String),
}

impl From<io::Error> for ConfigError {
    fn from(e: io::Error) -> Self {
        ConfigError::Storage(e.to_string())
    }
}

fn storage_err<E: fmt::Display>(e: E) -> ConfigError {
    ConfigError::Storage(e.to_string())
}

// ---------------------------------------------------------------------------
// State machine (persists the applied state in the redb file)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMachineData {
    pub members: BTreeMap<String, PeerWire>,
    #[serde(default)]
    pub shards: BTreeMap<GroupId, ShardWire>,
    #[serde(default)]
    pub buckets: BTreeMap<String, BucketInfo>,
    /// S3 users by access key (Plan 3, Task 8). `serde(default)`: older
    /// persisted/snapshot states without the field stay readable.
    #[serde(default)]
    pub s3_users: BTreeMap<String, S3User>,
    /// Admin tokens by token id (Plan 4, Task 1). `serde(default)`: older
    /// persisted/snapshot states without the field stay readable.
    #[serde(default)]
    pub admin_tokens: BTreeMap<String, AdminTokenRecord>,
    /// Users by name (user management). `serde(default)`: older
    /// persisted/snapshot states without the field stay readable.
    #[serde(default)]
    pub users: BTreeMap<String, UserMeta>,
}

impl StateMachineData {
    /// Members with data weight > 0 — upper bound for the bucket factor
    /// (design.md:173). Source of truth is the COMMITTED member register of
    /// this state machine (T14 lesson: not the <= 2 s old watcher copy).
    fn data_members(&self) -> usize {
        self.members.values().filter(|p| p.data_weight > 0).count()
    }

    /// Factor validation (Spec): >= 3 (r=2 offers no failover protection)
    /// and <= number of members with data_weight > 0.
    fn check_factor(&self, factor: u16) -> Result<(), String> {
        if factor < DEFAULT_BUCKET_FACTOR {
            return Err(format!("factor must be at least {DEFAULT_BUCKET_FACTOR}"));
        }
        let data_members = self.data_members();
        if (factor as usize) > data_members {
            return Err(format!(
                "factor {factor} is greater than the {data_members} data members"
            ));
        }
        Ok(())
    }

    /// Apply of a normal command; `Err(reason)` = deliberate rejection
    /// without state change (overlap protection, duplicate/unknown cases).
    pub fn apply(&mut self, cmd: &ConfigCmd) -> Result<(), String> {
        match cmd {
            ConfigCmd::Join(peer) => {
                self.members.insert(peer.node_id.clone(), peer.clone());
                Ok(())
            }
            ConfigCmd::Remove { node_id } => {
                self.members.remove(node_id);
                Ok(())
            }
            ConfigCmd::AddShard { shard } => {
                if self.shards.contains_key(&shard.id) {
                    return Err(format!("shard {} already exists", shard.id.0));
                }
                if let Some(hit) = self.shards.values().find(|s| s.overlaps(shard)) {
                    return Err(format!("range overlap with shard {}", hit.id.0));
                }
                self.shards.insert(shard.id, shard.clone());
                Ok(())
            }
            ConfigCmd::SplitShard {
                old,
                split_key,
                right_replicas,
            } => {
                let Some(prev) = self.shards.get(old) else {
                    return Err(format!("shard {} missing", old.0));
                };
                // split_key must lie strictly inside [start, end), otherwise
                // an empty/wrong left range is created.
                if prev.start.as_slice() >= split_key.as_slice()
                    || (!prev.end.is_empty() && split_key.as_slice() >= prev.end.as_slice())
                {
                    return Err(format!(
                        "split_key outside shard {} ({:?})",
                        old.0, split_key
                    ));
                }
                let (end, epoch) = (prev.end.clone(), prev.epoch + 1);
                // Right child: new ID from the split boundary (cannot collide
                // with the overlap protection of valid sequences; the check
                // is only the defense) — BEFORE the mother change, so a
                // rejected split changes nothing.
                let right_id = group_id_for_range(split_key);
                if self.shards.contains_key(&right_id) {
                    return Err(format!("shard {} already exists", right_id.0));
                }
                // Left child = mother: ID stays, range narrows, epoch +1.
                let left = self.shards.get_mut(old).expect("just looked up");
                left.end = split_key.clone();
                left.epoch = epoch;
                let right = ShardWire {
                    id: right_id,
                    start: split_key.clone(),
                    end,
                    replicas: *right_replicas,
                    epoch,
                };
                self.shards.insert(right.id, right);
                Ok(())
            }
            ConfigCmd::DropShard { id } => {
                // Consistent with RemoveBucket: missing entry -> ok=false.
                if self.shards.remove(id).is_none() {
                    return Err(format!("shard {} missing", id.0));
                }
                Ok(())
            }
            ConfigCmd::UpdateShardReplicas { group, replicas } => {
                // Member replace (Task 15): swaps the replicas of an existing
                // shard WITHOUT changing its range — the overlap rule stays
                // untouched, the ID and the end are the same. Epoch stays
                // as-is: replace is no split (no range change that would need
                // a fencing certificate); the new membership is already
                // committed via change_membership before this entry commits
                // (order: split.rs / replace-driver). Validation: the group
                // must exist, the three replicas must be pairwise distinct
                // and known in the member register (min-3 rule Spec §2, r=3
                // fixed).
                let Some(shard) = self.shards.get_mut(group) else {
                    return Err(format!("shard {} missing", group.0));
                };
                if replicas[0] == replicas[1]
                    || replicas[0] == replicas[2]
                    || replicas[1] == replicas[2]
                {
                    return Err("replicas need three different nodes".into());
                }
                for r in replicas {
                    if !self.members.contains_key(&r.to_string()) {
                        return Err(format!("replica {r} is not a member"));
                    }
                }
                shard.replicas = *replicas;
                Ok(())
            }
            ConfigCmd::AddBucket {
                name,
                owner,
                created_at,
            } => {
                // The old command stays unchanged (log replay): factor
                // defaults to 3.
                if self.buckets.contains_key(name) {
                    return Err(format!("bucket {name} already exists"));
                }
                self.buckets.insert(
                    name.clone(),
                    BucketInfo {
                        owner: owner.clone(),
                        created_at: *created_at,
                        factor: DEFAULT_BUCKET_FACTOR,
                        protection: BucketProtection::default(),
                    },
                );
                Ok(())
            }
            ConfigCmd::AddBucketWithFactor {
                name,
                owner,
                created_at,
                factor,
            } => {
                if self.buckets.contains_key(name) {
                    return Err(format!("bucket {name} already exists"));
                }
                self.check_factor(*factor)?;
                self.buckets.insert(
                    name.clone(),
                    BucketInfo {
                        owner: owner.clone(),
                        created_at: *created_at,
                        factor: *factor,
                        protection: BucketProtection::Replication { factor: *factor },
                    },
                );
                Ok(())
            }
            ConfigCmd::SetBucketFactor { name, factor } => {
                self.check_factor(*factor)?;
                let Some(bucket) = self.buckets.get_mut(name) else {
                    return Err(format!("bucket {name} missing"));
                };
                bucket.factor = *factor;
                // Task 7 scope note (c): factor and protection never
                // disagree — a factor change IS a replication change (the
                // node-layer alternative would need a second commit and
                // leaves a window where the two fields diverge).
                bucket.protection = BucketProtection::Replication { factor: *factor };
                Ok(())
            }
            ConfigCmd::SetBucketProtection { name, protection } => {
                let Some(bucket) = self.buckets.get_mut(name) else {
                    return Err(format!("bucket {name} missing"));
                };
                bucket.protection = protection.clone();
                // Task 7 scope note (c), reverse direction: switching to
                // Replication updates the factor field the multipart path
                // still reads — the two never disagree in either direction.
                // (The node layer guards the value; the SM stays lenient
                // like every apply path here.)
                if let BucketProtection::Replication { factor } = protection {
                    bucket.factor = *factor;
                }
                Ok(())
            }
            ConfigCmd::RemoveBucket { name } => {
                if self.buckets.remove(name).is_none() {
                    return Err(format!("bucket {name} missing"));
                }
                Ok(())
            }
            ConfigCmd::S3User {
                access_key,
                secret,
                owner,
                label,
                created_ms,
                removed,
                revoked,
            } => {
                if *removed {
                    // Consistent with RemoveBucket/DropShard: missing -> rejection.
                    if self.s3_users.remove(access_key).is_none() {
                        return Err(format!("s3-user {access_key} missing"));
                    }
                    Ok(())
                } else if *revoked {
                    // Revoke (user management): only existing, not-yet-revoked
                    // secrets — unknown key and double revoke are rejected
                    // (both map to not_found, mirroring AdminToken). The
                    // record fields stay untouched. (`removed` is checked
                    // first: a command with both flags deletes.)
                    let Some(user) = self.s3_users.get_mut(access_key) else {
                        return Err(format!("s3-user {access_key} missing"));
                    };
                    if user.status == SecretStatus::Revoked {
                        return Err(format!("s3-user {access_key} is already revoked"));
                    }
                    user.status = SecretStatus::Revoked;
                    Ok(())
                } else {
                    if access_key.is_empty() || secret.is_empty() {
                        return Err("s3-user needs access_key and secret".into());
                    }
                    // Charset (Plan 5, Task 9): defense in depth — the route
                    // (http.rs) checks the same thing first; here is the
                    // second line (every apply path, not just the route path).
                    if !nodaric_s3::valid_access_key(access_key) {
                        return Err(
                            "s3-user access_key only allows a-z A-Z 0-9 (alphanumeric)".into()
                        );
                    }
                    if self.s3_users.contains_key(access_key) {
                        return Err(format!("s3-user {access_key} already exists"));
                    }
                    self.s3_users.insert(
                        access_key.clone(),
                        S3User {
                            access_key: access_key.clone(),
                            secret: secret.clone(),
                            // The create command fills owner/label/created_ms
                            // (user management); a created secret is Active.
                            owner: owner.clone(),
                            status: SecretStatus::Active,
                            created_ms: *created_ms,
                            label: label.clone(),
                        },
                    );
                    Ok(())
                }
            }
            ConfigCmd::User {
                name,
                created_ms,
                removed,
            } => {
                if *removed {
                    // Empty name is checked BEFORE the guard/lookup — like
                    // SetBucketOwner (Final-Review C2): invalid, not
                    // not_found/has_secrets. (Unassigned secrets carry
                    // owner "" — an empty name must never reach the guard.)
                    if name.is_empty() {
                        return Err("user needs a name".into());
                    }
                    // Guard: ANY secret (revoked included) with this owner
                    // blocks the delete — the audit trail stays intact.
                    // The guard runs first: the block is unconditional.
                    if self.s3_users.values().any(|u| u.owner == *name) {
                        return Err(format!("user {name} has secrets"));
                    }
                    // Consistent with RemoveBucket/S3User delete: missing -> rejection.
                    if self.users.remove(name).is_none() {
                        return Err(format!("user {name} missing"));
                    }
                    Ok(())
                } else {
                    if name.is_empty() {
                        return Err("user needs a name".into());
                    }
                    if self.users.contains_key(name) {
                        return Err(format!("user {name} already exists"));
                    }
                    self.users.insert(
                        name.clone(),
                        UserMeta {
                            created_ms: *created_ms,
                        },
                    );
                    Ok(())
                }
            }
            ConfigCmd::AdminToken {
                id,
                token_hash,
                created_at_ms,
                revoked,
            } => {
                if *revoked {
                    // Revoke: only existing, not-yet-revoked tokens —
                    // unknown id and double revoke are rejected (both map to
                    // not_found). token_hash/created_at_ms stay untouched:
                    // the CLI does not know the plaintext (and thus the full
                    // hash) back.
                    let Some(record) = self.admin_tokens.get_mut(id) else {
                        return Err(format!("admin-token {id} missing"));
                    };
                    if record.revoked {
                        return Err(format!("admin-token {id} is already revoked"));
                    }
                    record.revoked = true;
                    Ok(())
                } else {
                    if id.is_empty() || token_hash.is_empty() {
                        return Err("admin-token needs id and token_hash".into());
                    }
                    // Insert/update: same id overwrites the record.
                    self.admin_tokens.insert(
                        id.clone(),
                        AdminTokenRecord {
                            token_hash: token_hash.clone(),
                            created_at_ms: *created_at_ms,
                            revoked: false,
                        },
                    );
                    Ok(())
                }
            }
            ConfigCmd::SetBucketOwner { name, owner } => {
                if owner.is_empty() {
                    return Err("bucket-owner must not be empty".into());
                }
                let Some(bucket) = self.buckets.get_mut(name) else {
                    return Err(format!("bucket {name} missing"));
                };
                bucket.owner = owner.clone();
                Ok(())
            }
        }
    }

    /// Read-only projection of the applied state.
    pub fn shard_map(&self) -> ShardMap {
        ShardMap {
            members: self.members.clone(),
            shards: self.shards.clone(),
            buckets: self.buckets.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct SmInner {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    state: StateMachineData,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

/// Persisted row of the applied state: one row in `SM_TABLE` (group prefix
/// ++ `"applied"`). The raft log entries live separately in the `LogStore`
/// (STATE/LOG table) — here only the applied view lives.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
struct SmPersist {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    state: StateMachineData,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

#[derive(Clone)]
pub struct StateMachineStore {
    inner: Arc<tokio::sync::Mutex<SmInner>>,
    store: Arc<Store>,
    group: GroupId,
}

pub type SnapshotData = SnapshotBytes;

impl StateMachineStore {
    /// Opens the SM over the shared database and reads the persisted applied
    /// state (missing row = fresh group).
    pub fn open(store: Arc<Store>, group: GroupId) -> Result<Self, io::Error> {
        let inner = load_persisted(&store, group)?;
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            store,
            group,
        })
    }

    fn row_key(&self) -> Vec<u8> {
        group_key(self.group.0, b"applied")
    }

    /// Writes the SM state in ONE transaction and commits (fsync before
    /// return) — callable only with the `inner` lock held.
    fn persist_locked(&self, inner: &SmInner) -> Result<(), io::Error> {
        let json = serde_json::to_vec(&SmPersist {
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            state: inner.state.clone(),
            snapshot: inner.snapshot.clone(),
        })
        .map_err(io_err)?;
        let tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
            table
                .insert(&self.row_key()[..], json.as_slice())
                .map_err(io_err)?;
        }
        tx.commit().map_err(io_err)
    }

    pub async fn shard_map(&self) -> ShardMap {
        self.inner.lock().await.state.shard_map()
    }

    /// Applied S3 user view (read path of the SigV4 verification, Task 10):
    /// access key -> user.
    pub async fn s3_users(&self) -> BTreeMap<String, S3User> {
        self.inner.lock().await.state.s3_users.clone()
    }

    /// Applied user-register view (read path of the UI user management):
    /// user name -> meta; the secrets of a user live in `s3_users` with
    /// this name as their `owner`.
    pub async fn users(&self) -> BTreeMap<String, UserMeta> {
        self.inner.lock().await.state.users.clone()
    }

    /// Applied admin-token view (read path of the UI auth, Plan 4): token id
    /// -> record (hash, timestamp, revoke status).
    pub async fn admin_tokens(&self) -> BTreeMap<String, AdminTokenRecord> {
        self.inner.lock().await.state.admin_tokens.clone()
    }
}

fn io_err<E: fmt::Display>(e: E) -> io::Error {
    io::Error::other(e.to_string())
}

fn load_persisted(store: &Store, group: GroupId) -> Result<SmInner, io::Error> {
    let rx = store.reader().map_err(io_err)?;
    let table = match rx.open_table(SM_TABLE) {
        Ok(t) => t,
        // Fresh file: no SM row yet.
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(SmInner::default()),
        Err(e) => return Err(io_err(e)),
    };
    let Some(bytes) = table
        .get(&group_key(group.0, b"applied")[..])
        .map_err(io_err)?
    else {
        return Ok(SmInner::default());
    };
    let persist: SmPersist = serde_json::from_slice(bytes.value()).map_err(io_err)?;
    Ok(SmInner {
        last_applied: persist.last_applied,
        last_membership: persist.last_membership,
        state: persist.state,
        snapshot: persist.snapshot,
    })
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, SnapshotData>, io::Error> {
        let mut inner = self.inner.lock().await;
        let data = serde_json::to_vec(&inner.state).map_err(io_err)?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: inner.last_applied,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some((meta.clone(), data.clone()));
        // Snapshot marker with fsync — purge expiry and rejoin must not build
        // on a state without the snapshot row.
        self.persist_locked(&inner)?;
        Ok(SnapshotOf::<TypeConfig, SnapshotData> {
            meta,
            snapshot: SnapshotBytes::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut responders = Vec::new();
        {
            let mut inner = self.inner.lock().await;
            while let Some((entry, responder)) = entries.try_next().await? {
                let log_id = entry.log_id();
                inner.last_applied = Some(log_id);
                let resp = match entry.payload {
                    openraft::EntryPayload::Normal(cmd) => match inner.state.apply(&cmd) {
                        Ok(()) => ConfigResponse::applied(success_code(&cmd)),
                        Err(reason) => {
                            tracing::warn!("ConfigCmd {cmd} rejected: {reason}");
                            let code = rejection_code(&cmd, &reason);
                            ConfigResponse::rejected(reason, code)
                        }
                    },
                    openraft::EntryPayload::Membership(mem) => {
                        inner.last_membership = StoredMembership::new(Some(log_id), mem);
                        ConfigResponse::applied(code::OK)
                    }
                    openraft::EntryPayload::Blank => ConfigResponse::applied(code::OK),
                };
                responders.push((responder, resp));
            }
            // fsync-before-reply: an OK to the client only stands on disk
            // once the applied state is committed.
            self.persist_locked(&inner)?;
        }
        for (responder, resp) in responders {
            if let Some(responder) = responder {
                responder.send(resp);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let state: StateMachineData = serde_json::from_slice(&data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut inner = self.inner.lock().await;
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.state = state;
        inner.snapshot = Some((meta.clone(), data));
        self.persist_locked(&inner)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, SnapshotData>>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(inner
            .snapshot
            .as_ref()
            .map(|(meta, data)| SnapshotOf::<TypeConfig, SnapshotData> {
                meta: meta.clone(),
                snapshot: SnapshotBytes::new(data.clone()),
            }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

// ---------------------------------------------------------------------------
// ConfigRole
// ---------------------------------------------------------------------------

pub type ConfigRaft = Raft<TypeConfig, StateMachineStore>;

/// Open heartbeat/election timing of all Nodaric groups (config +
/// meta-shards): fast enough for tests, uniform instead of duplicated per
/// crate.
pub fn raft_config() -> Arc<Config> {
    Arc::new(
        Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            max_in_snapshot_log_to_keep: 0,
            ..Default::default()
        }
        .validate()
        .expect("openraft configuration valid"),
    )
}

/// One role of the config group: own raft core + HTTP router on a real
/// listener, persistent log and SM in one redb file.
pub struct ConfigRole {
    id: NodeId,
    raft: Arc<ConfigRaft>,
    sm: StateMachineStore,
    store: Arc<Store>,
    members: BTreeMap<NodeId, NodeInfo>,
    addr: SocketAddr,
    secret: [u8; 32],
    server: Option<tokio::task::JoinHandle<()>>,
}

impl ConfigRole {
    /// Starts the role and binds the HTTP router to `bind`.
    pub async fn start(
        node: NodeId,
        bind: SocketAddr,
        members: BTreeMap<NodeId, NodeInfo>,
        store_dir: &Path,
        raft_secret: [u8; 32],
    ) -> Result<Self, ConfigError> {
        let listener = tokio::net::TcpListener::bind(bind)
            .await
            .map_err(storage_err)?;
        Self::start_with_listener(node, listener, members, store_dir, raft_secret).await
    }

    /// Like [`start`](Self::start), but with a pre-bound listener — so tests
    /// know the address before the membership map is built, and the port
    /// does not expire between bind and use.
    pub async fn start_with_listener(
        node: NodeId,
        listener: tokio::net::TcpListener,
        members: BTreeMap<NodeId, NodeInfo>,
        store_dir: &Path,
        raft_secret: [u8; 32],
    ) -> Result<Self, ConfigError> {
        std::fs::create_dir_all(store_dir).map_err(storage_err)?;
        let store = Arc::new(Store::open(&config_store_path(store_dir)).map_err(storage_err)?);
        let log_store = LogStore::<TypeConfig>::new(store.clone(), config_group());
        let sm = StateMachineStore::open(store.clone(), config_group()).map_err(storage_err)?;
        let factory = HttpFactory::<TypeConfig, SnapshotData>::new(
            HTTP_GROUP,
            authenticated_client(raft_secret),
        );
        let raft = Arc::new(
            ConfigRaft::new(node, raft_config(), factory, log_store, sm.clone())
                .await
                .map_err(|e| ConfigError::Write(e.to_string()))?,
        );
        let addr = listener.local_addr().map_err(storage_err)?;
        let server = Self::serve(listener, &raft, raft_secret);
        Ok(Self {
            id: node,
            raft,
            sm,
            store,
            members,
            addr,
            secret: raft_secret,
            server: Some(server),
        })
    }

    /// Role from finished parts (Task 8: the node brings the listener and
    /// `RaftHttpState` itself and connects the group via
    /// [`register_http`](Self::register_http)).
    pub fn from_parts(
        node: NodeId,
        raft: Arc<ConfigRaft>,
        sm: StateMachineStore,
        store: Arc<Store>,
        members: BTreeMap<NodeId, NodeInfo>,
        addr: SocketAddr,
        raft_secret: [u8; 32],
    ) -> Self {
        Self {
            id: node,
            raft,
            sm,
            store,
            members,
            addr,
            secret: raft_secret,
            server: None,
        }
    }

    /// Registers the config group under [`HTTP_GROUP`] in a (shared)
    /// `RaftHttpState`, e.g. the RPC listener of the node.
    pub fn register_http(raft: &Arc<ConfigRaft>, state: &RaftHttpState) {
        state.register(HTTP_GROUP, Arc::new(RaftInstance::new(raft.clone())));
    }

    fn serve(
        listener: tokio::net::TcpListener,
        raft: &Arc<ConfigRaft>,
        secret: [u8; 32],
    ) -> tokio::task::JoinHandle<()> {
        let state = RaftHttpState::new(secret);
        Self::register_http(raft, &state);
        tokio::spawn(async move {
            axum::serve(listener, raft_router(state)).await.ok();
        })
    }

    /// Bring-up rule from Spec §4: only the first three nodes are members
    /// (`leader_candidate`), and among them ONLY the lowest node ID
    /// initiates — and that exactly once, namely when `is_initialized()` is
    /// false. All others just run. Return: did this call found the group?
    pub async fn maybe_bootstrap(&self, leader_candidate: bool) -> Result<bool, ConfigError> {
        if !leader_candidate {
            return Ok(false);
        }
        if self.members.keys().next() != Some(&self.id) {
            return Ok(false);
        }
        if self
            .raft
            .is_initialized()
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?
        {
            return Ok(false);
        }
        self.raft
            .initialize(self.members.clone())
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        Ok(true)
    }

    /// Adds a member; returns only after commit + apply (with fsync).
    /// No leader here -> `ConfigError::ForwardToLeader`.
    pub async fn join(&self, entry: PeerWire) -> Result<(), ConfigError> {
        self.raft
            .client_write(ConfigCmd::Join(entry))
            .await
            .map_err(map_write_err)?;
        Ok(())
    }

    /// Commits any config command and returns the apply verdict (`ok` /
    /// `reason`) — the write path of the meta API (T9): a rejection
    /// (overlap, duplicate, missing) is `Ok(resp)` with `ok=false`, no
    /// consensus error. Consensus/redirect errors stay `ConfigError`.
    pub async fn execute(&self, cmd: ConfigCmd) -> Result<ConfigResponse, ConfigError> {
        let resp = self.raft.client_write(cmd).await.map_err(map_write_err)?;
        Ok(resp.data)
    }

    /// Convenient entry for the member replace (Task 15): persists the new
    /// replica set of a shard in the committed map. Called BY the driver
    /// only AFTER catch-up + change_membership — the map must never name a
    /// replica that has not caught up yet.
    pub async fn update_shard_replicas(
        &self,
        group: GroupId,
        replicas: [NodeId; 3],
    ) -> Result<ConfigResponse, ConfigError> {
        self.execute(ConfigCmd::UpdateShardReplicas { group, replicas })
            .await
    }

    /// Committed view — only on the leader (read-your-writes). On followers:
    /// `ForwardToLeader(leader_id)` for the redirect of the caller.
    pub async fn shard_map(&self) -> Result<ShardMap, ConfigError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if !matches!(metrics.state, ServerState::Leader) {
            return Err(ConfigError::ForwardToLeader(metrics.current_leader));
        }
        Ok(self.sm.shard_map().await)
    }

    /// Locally applied view of this role (linear read aid for tests,
    /// monitoring and read fallbacks of the node).
    pub async fn local_shard_map(&self) -> ShardMap {
        self.sm.shard_map().await
    }

    /// Locally applied S3 user view of this role (like `local_shard_map`;
    /// the G1 admin endpoint `/v1/config/s3-users` already runs on the
    /// config leader).
    pub async fn local_s3_users(&self) -> BTreeMap<String, S3User> {
        self.sm.s3_users().await
    }

    /// Locally applied admin-token view of this role (like `local_s3_users`;
    /// the UI middleware checks the revoke status on EVERY request — instant
    /// session death on revocation, operator decision Plan 4).
    pub async fn local_admin_tokens(&self) -> BTreeMap<String, AdminTokenRecord> {
        self.sm.admin_tokens().await
    }

    /// Locally applied user-register view of this role (user management;
    /// like `local_admin_tokens` — the read path of `/v1/config/users`).
    pub async fn local_users(&self) -> BTreeMap<String, UserMeta> {
        self.sm.users().await
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Current node addresses from the committed membership (automatically
    /// correct after restart); fallback: the start map.
    pub async fn nodes(&self) -> BTreeMap<NodeId, NodeInfo> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let nodes: BTreeMap<NodeId, NodeInfo> = metrics
            .committed_membership_config
            .membership()
            .nodes()
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        if nodes.is_empty() {
            self.members.clone()
        } else {
            nodes
        }
    }

    /// Leader per local metrics (for redirects of the node runtime).
    pub async fn leader_id(&self) -> Option<NodeId> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub async fn is_leader(&self) -> bool {
        matches!(
            self.raft.metrics().borrow_watched().state,
            ServerState::Leader
        )
    }

    /// Waits (max. `timeout`) for a recognizable leader.
    pub async fn wait_leader(&self, timeout: Duration) -> Result<NodeId, ConfigError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(id) = self.leader_id().await {
                return Ok(id);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::NoLeader);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Index of the last log entry of this role.
    pub async fn last_log_index(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().last_log_index
    }

    /// Index up to which the log of this role is purged.
    pub async fn purged_log_index(&self) -> Option<u64> {
        self.raft
            .metrics()
            .borrow_watched()
            .purged
            .as_ref()
            .map(|id| id.index())
    }

    pub fn raft(&self) -> &Arc<ConfigRaft> {
        &self.raft
    }

    pub fn state_machine(&self) -> &StateMachineStore {
        &self.sm
    }

    /// Take the router offline (test partitions): the raft core keeps
    /// running, but no incoming RPCs anymore.
    pub fn kill_router(&mut self) {
        if let Some(handle) = self.server.take() {
            handle.abort();
        }
    }

    /// Rebind the router on the same address (membership addresses stay
    /// valid).
    pub async fn restart_router(&mut self) -> Result<(), ConfigError> {
        let listener = tokio::net::TcpListener::bind(self.addr)
            .await
            .map_err(storage_err)?;
        self.server = Some(Self::serve(listener, &self.raft, self.secret));
        Ok(())
    }

    /// Shut the role down: router gone, raft core stopped, store released.
    pub async fn shutdown(self) -> Result<(), ConfigError> {
        if let Some(handle) = &self.server {
            handle.abort();
        }
        self.raft
            .shutdown()
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        // The redb file is locked as long as an Arc<Store> lives anywhere —
        // even late tasks of the core keep references briefly after
        // shutdown(). Without this wait, an immediate restart fails with
        // "Database already open".
        let weak = Arc::downgrade(&self.store);
        drop(self);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::Storage(
                    "Store references not freed after shutdown".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

fn map_write_err(
    e: openraft::errors::RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
) -> ConfigError {
    match e {
        openraft::errors::RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => {
            ConfigError::ForwardToLeader(fwd.leader_id)
        }
        openraft::errors::RaftError::APIError(other) => ConfigError::Write(other.to_string()),
        fatal => ConfigError::Write(fatal.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer() -> PeerWire {
        PeerWire {
            node_id: "dddd".into(),
            public_key: "k".into(),
            addr: "127.0.0.1:9001".into(),
            metadata_weight: 5000,
            data_weight: 5000,
            generation: 1,
        }
    }

    fn rep(n: u8) -> [NodeId; 3] {
        [NodeId([n; 16]), NodeId([n + 1; 16]), NodeId([n + 2; 16])]
    }

    fn shard(start: &[u8], end: &[u8], epoch: u64) -> ShardWire {
        ShardWire {
            id: group_id_for_range(start),
            start: start.to_vec(),
            end: end.to_vec(),
            replicas: rep(1),
            epoch,
        }
    }

    #[test]
    fn peer_wire_and_commands_serialize_stably() {
        let p = peer();
        let json = serde_json::to_string(&ConfigCmd::Join(p.clone())).unwrap();
        let back: ConfigCmd = serde_json::from_str(&json).unwrap();
        assert_eq!(back, ConfigCmd::Join(p));
        assert_eq!(
            ConfigCmd::Remove {
                node_id: "x".into()
            }
            .to_string(),
            "Remove(x)"
        );
        // New commands must roundtrip stably over the raft wire (serde).
        let cmds = [
            ConfigCmd::AddShard {
                shard: shard(b"a", b"m", 1),
            },
            ConfigCmd::SplitShard {
                old: GroupId(5),
                split_key: b"m".to_vec(),
                right_replicas: rep(4),
            },
            ConfigCmd::DropShard { id: GroupId(5) },
            ConfigCmd::UpdateShardReplicas {
                group: GroupId(5),
                replicas: rep(4),
            },
            ConfigCmd::AddBucket {
                name: "media".into(),
                owner: "alice".into(),
                created_at: 7,
            },
            ConfigCmd::RemoveBucket {
                name: "media".into(),
            },
        ];
        for cmd in cmds {
            let json = serde_json::to_string(&cmd).unwrap();
            assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
        }
    }

    #[test]
    fn add_shard_visible_after_commit() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .expect("AddShard left");
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"m", b"", 1),
        })
        .expect("AddShard right (open end)");
        let map = sm.shard_map();
        assert_eq!(map.shards.len(), 2);
        assert_eq!(map.shard_for(b"abc").unwrap().start, b"a");
        assert_eq!(map.shard_for(b"z").unwrap().start, b"m");
        // Members stay untouched by shard commands.
        assert_eq!(map.members, sm.members);
        // DropShard removes the entry again.
        sm.apply(&ConfigCmd::DropShard {
            id: group_id_for_range(b"a"),
        })
        .expect("DropShard");
        let map = sm.shard_map();
        assert_eq!(map.shards.len(), 1);
        assert_eq!(map.shard_for(b"abc"), None);
        // Unknown DropShard -> rejected (consistent with RemoveBucket).
        assert!(sm
            .apply(&ConfigCmd::DropShard { id: GroupId(999) })
            .is_err());
        assert_eq!(sm.shard_map().shards.len(), 1);
    }

    #[test]
    fn overlap_guard_add_shard_rejected() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .unwrap();
        // Overlapping range -> no-op with reason (no silent replace).
        let err = sm
            .apply(&ConfigCmd::AddShard {
                shard: shard(b"b", b"z", 1),
            })
            .expect_err("overlap must be rejected");
        assert!(err.contains("overlap"), "reason: {err}");
        assert_eq!(sm.shards.len(), 1);
        // Border touching is NOT overlap (half-open): [a,m) and [m,z).
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"m", b"z", 1),
        })
        .expect("border only touches");
        // Same end as the neighbor with open end: [m,z) vs. [z,∞) okay.
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"z", b"", 1),
        })
        .expect("open end adjoins");
    }

    #[test]
    fn add_shard_duplicate_id_rejected_without_overlap() {
        // The ID check fires even without range overlap (simulated BLAKE3
        // prefix collision: same GroupId, disjoint range).
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .unwrap();
        let err = sm
            .apply(&ConfigCmd::AddShard {
                shard: ShardWire {
                    id: group_id_for_range(b"a"),
                    start: b"z".to_vec(),
                    end: b"zz".to_vec(),
                    replicas: rep(1),
                    epoch: 1,
                },
            })
            .expect_err("duplicate shard ID must be rejected");
        assert!(err.contains("already exists"), "reason: {err}");
        assert_eq!(sm.shards.len(), 1);
    }

    #[test]
    fn split_collision_rejects_without_touching_mother() {
        // Apply contract: Err = no state change. A simulated collision on
        // the right ID (id == group_id_for_range(split_key)) must not leave
        // the mother narrowed/bumped.
        let mut sm = StateMachineData::default();
        let mother = shard(b"", b"", 1);
        sm.apply(&ConfigCmd::AddShard {
            shard: mother.clone(),
        })
        .unwrap();
        // Seed directly into the field: orphan with overlapping range and
        // the right ID.
        sm.shards
            .insert(group_id_for_range(b"m"), shard(b"m", b"n", 1));
        let err = sm
            .apply(&ConfigCmd::SplitShard {
                old: mother.id,
                split_key: b"m".to_vec(),
                right_replicas: rep(7),
            })
            .expect_err("right-ID collision must be rejected");
        assert!(err.contains("already exists"), "reason: {err}");
        let left = &sm.shards[&mother.id];
        assert_eq!(
            (left.start.as_slice(), left.end.as_slice()),
            (&b""[..], &b""[..]),
            "mother range unchanged"
        );
        assert_eq!(left.epoch, 1, "epoch not bumped");
        assert_eq!(sm.shards.len(), 2, "no right child inserted");
    }

    #[test]
    fn split_replaces_entry_and_bumps_epoch() {
        let mut sm = StateMachineData::default();
        let mother = shard(b"", b"", 3); // whole keyspace
        sm.apply(&ConfigCmd::AddShard {
            shard: mother.clone(),
        })
        .unwrap();
        sm.apply(&ConfigCmd::SplitShard {
            old: mother.id,
            split_key: b"m".to_vec(),
            right_replicas: rep(7),
        })
        .expect("Split");
        assert_eq!(sm.shards.len(), 2);
        // Left child = mother: keeps ID, narrows the range, epoch +1.
        let left = &sm.shards[&mother.id];
        assert_eq!(
            (left.start.as_slice(), left.end.as_slice()),
            (&b""[..], &b"m"[..])
        );
        assert_eq!(left.epoch, 4);
        // Right child: new ID from the split boundary, inherits the old end,
        // same bumped epoch, new replicas.
        let right_id = group_id_for_range(b"m");
        let right = &sm.shards[&right_id];
        assert_eq!(
            (right.start.as_slice(), right.end.as_slice()),
            (&b"m"[..], &b""[..])
        );
        assert_eq!(right.epoch, 4);
        assert_eq!(right.replicas, rep(7));
        // After the commit the map routes to both children.
        assert_eq!(sm.shard_map().shard_for(b"mz").unwrap().id, right_id);
        assert_eq!(sm.shard_map().shard_for(b"az").unwrap().id, mother.id);
        // Unknown old / key outside the range -> rejected, map unchanged.
        assert!(sm
            .apply(&ConfigCmd::SplitShard {
                old: GroupId(999),
                split_key: b"x".to_vec(),
                right_replicas: rep(7),
            })
            .is_err());
        assert!(sm
            .apply(&ConfigCmd::SplitShard {
                old: right_id,
                split_key: b"a".to_vec(), // below [m,∞)
                right_replicas: rep(7),
            })
            .is_err());
        assert!(sm
            .apply(&ConfigCmd::SplitShard {
                old: mother.id,
                split_key: b"m".to_vec(), // == end, not strictly inside
                right_replicas: rep(7),
            })
            .is_err());
        assert_eq!(sm.shards.len(), 2);
    }

    #[test]
    fn update_shard_replicas_validation_and_persistence() {
        // Group with three replicas + member register.
        let mut sm = StateMachineData::default();
        for n in 1..=4u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5,
                data_weight: 5,
                generation: 1,
            }))
            .unwrap();
        }
        let shard = shard(b"", b"", 7);
        sm.apply(&ConfigCmd::AddShard {
            shard: shard.clone(),
        })
        .unwrap();

        // Unknown group -> rejected, state unchanged.
        assert!(sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: GroupId(999),
                replicas: [NodeId([1; 16]), NodeId([2; 16]), NodeId([3; 16])],
            })
            .is_err());

        // Unknown member -> rejected.
        let err = sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: shard.id,
                replicas: [NodeId([1; 16]), NodeId([2; 16]), NodeId([9; 16])],
            })
            .expect_err("no member must be rejected");
        assert!(err.contains("member"), "reason: {err}");

        // Duplicate replica -> rejected.
        let err = sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: shard.id,
                replicas: [NodeId([1; 16]), NodeId([1; 16]), NodeId([2; 16])],
            })
            .expect_err("dup must be rejected");
        assert!(err.contains("different"), "reason: {err}");

        // Valid swap (3 -> 4): sets the replicas, leaves range + epoch.
        let new_replicas = [NodeId([2; 16]), NodeId([3; 16]), NodeId([4; 16])];
        sm.apply(&ConfigCmd::UpdateShardReplicas {
            group: shard.id,
            replicas: new_replicas,
        })
        .expect("valid update");
        let got = &sm.shards[&shard.id];
        assert_eq!(got.replicas, new_replicas);
        assert_eq!(got.epoch, 7, "epoch stays as-is (no split)");
        assert_eq!(
            (got.start.as_slice(), got.end.as_slice()),
            (&b""[..], &b""[..])
        );
        assert_eq!(sm.shards.len(), 1, "no new range created");

        // JSON roundtrip (persistence/snapshot form): StateMachineData
        // carries shards directly — update is thus automatically
        // snapshot-capable.
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.shards[&shard.id].replicas, new_replicas);
    }

    #[test]
    fn bucket_add_remove() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // Duplicate -> rejected with flag (idempotent no-op).
        let err = sm
            .apply(&ConfigCmd::AddBucket {
                name: "media".into(),
                owner: "bob".into(),
                created_at: 9,
            })
            .expect_err("duplicate rejected");
        assert!(err.contains("media"), "reason: {err}");
        let map = sm.shard_map();
        assert!(map.contains_bucket("media"));
        assert_eq!(map.buckets["media"].owner, "alice");
        assert_eq!(map.buckets["media"].created_at, 7);
        // Unknown remove -> rejected (T9 maps it to 404).
        assert!(sm
            .apply(&ConfigCmd::RemoveBucket {
                name: "missing".into()
            })
            .is_err());
        sm.apply(&ConfigCmd::RemoveBucket {
            name: "media".into(),
        })
        .unwrap();
        assert!(!sm.shard_map().contains_bucket("media"));
    }

    #[test]
    fn default_protection_is_erasure_2_1() {
        assert_eq!(
            BucketProtection::default(),
            BucketProtection::Erasure { k: 2, m: 1 }
        );
    }

    #[test]
    fn set_bucket_protection_applies() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // New buckets default to EC.
        assert_eq!(
            sm.shard_map().buckets["media"].protection,
            BucketProtection::Erasure { k: 2, m: 1 }
        );
        sm.apply(&ConfigCmd::SetBucketProtection {
            name: "media".into(),
            protection: BucketProtection::Replication { factor: 3 },
        })
        .unwrap();
        assert_eq!(
            sm.shard_map().buckets["media"].protection,
            BucketProtection::Replication { factor: 3 }
        );
        // Task 7 scope note (c), reverse direction: the factor field (which
        // the multipart path reads) follows the replication switch.
        assert_eq!(sm.shard_map().buckets["media"].factor, 3);
        // Unknown bucket -> rejected.
        assert!(sm
            .apply(&ConfigCmd::SetBucketProtection {
                name: "missing".into(),
                protection: BucketProtection::default(),
            })
            .is_err());
    }

    #[test]
    fn old_bucket_info_without_protection_parses() {
        let json = r#"{"owner":"alice","created_at":7,"factor":3}"#;
        let info: BucketInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.protection, BucketProtection::default());
        assert_eq!(info.factor, 3);
    }

    #[test]
    fn replication_variant_keeps_factor() {
        let p = BucketProtection::Replication { factor: 3 };
        let json = serde_json::to_string(&p).unwrap();
        let back: BucketProtection = serde_json::from_str(&json).unwrap();
        assert_eq!(back, p);
    }

    #[test]
    fn s3_user_roundtrip() {
        // Create (generated form 20/40), duplicate and empty are rejected.
        let mut sm = StateMachineData::default();
        let user = nodaric_s3::generate_user();
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: user.secret.clone(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: false,
        })
        .expect("create");
        let err = sm
            .apply(&ConfigCmd::S3User {
                access_key: user.access_key.clone(),
                secret: user.secret.clone(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: false,
            })
            .expect_err("duplicate rejected");
        assert!(err.contains("already exists"), "reason: {err}");
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: String::new(),
                secret: String::new(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: false,
            })
            .is_err());
        // Charset (Plan 5, Task 9): '/' is the fail-closed footgun
        // (credential-scope split), spaces also fall through; alphanumeric
        // lowercase counts (acceptance anchor).
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: "AKID/SLASH".into(),
                secret: "S".into(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: false,
            })
            .is_err());
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: "AK ID".into(),
                secret: "S".into(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: false,
            })
            .is_err());
        sm.apply(&ConfigCmd::S3User {
            access_key: "acceptance".into(),
            secret: "S".into(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: false,
        })
        .expect("alphanumeric (lowercase) counts");
        sm.apply(&ConfigCmd::S3User {
            access_key: "acceptance".into(),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: true,
            revoked: false,
        })
        .expect("delete");
        // Old keys (pre-existing, e.g. with '/') are NOT migrated, but stay
        // deletable — rotation path: delete + create new.
        sm.s3_users.insert(
            "ALT/KEY".into(),
            nodaric_s3::S3User {
                access_key: "ALT/KEY".into(),
                secret: "S".into(),
                owner: String::new(),
                status: nodaric_s3::SecretStatus::Active,
                created_ms: 0,
                label: String::new(),
            },
        );
        sm.apply(&ConfigCmd::S3User {
            access_key: "ALT/KEY".into(),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: true,
            revoked: false,
        })
        .expect("old key with '/' must stay deletable");
        // Persistence/snapshot form: StateMachineData carries s3_users directly.
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.s3_users[&user.access_key], user);
        // Older states without the field stay readable.
        let old: StateMachineData = serde_json::from_str(r#"{"members":{}}"#).unwrap();
        assert!(old.s3_users.is_empty());
        // Command roundtrips stably over the raft wire (serde/JSON).
        let cmd = ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: user.secret.clone(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: false,
        };
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
        // Display (lands in logs/tracing) NEVER names the secret.
        let shown = cmd.to_string();
        assert!(shown.contains(&user.access_key), "display: {shown}");
        assert!(!shown.contains(&user.secret), "secret in display: {shown}");
        // Delete: present -> gone; missing -> rejection (like RemoveBucket).
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: true,
            revoked: false,
        })
        .expect("delete");
        assert!(sm.s3_users.is_empty());
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: user.access_key.clone(),
                secret: String::new(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: true,
                revoked: false,
            })
            .is_err());
    }

    #[test]
    fn secret_lifecycle_and_user_delete_guard() {
        let mut sm = StateMachineData::default();
        // Create a secret under owner "laptop".
        sm.apply(&ConfigCmd::S3User {
            access_key: "AK".repeat(10),
            secret: "S".repeat(40),
            owner: "laptop".into(),
            label: "cli".into(),
            created_ms: 1,
            removed: false,
            revoked: false,
        })
        .expect("create");
        assert_eq!(sm.s3_users[&"AK".repeat(10)].status, SecretStatus::Active);
        // User create, then user delete is REJECTED while the secret exists.
        sm.apply(&ConfigCmd::User {
            name: "laptop".into(),
            created_ms: 1,
            removed: false,
        })
        .expect("user create");
        let err = sm
            .apply(&ConfigCmd::User {
                name: "laptop".into(),
                created_ms: 1,
                removed: true,
            })
            .expect_err("delete must be rejected");
        assert!(err.contains("has secrets"), "{err}");
        assert_eq!(
            rejection_code(
                &ConfigCmd::User {
                    name: "laptop".into(),
                    created_ms: 1,
                    removed: true,
                },
                &err
            ),
            code::HAS_SECRETS
        );
        // Revoke the secret -> status Revoked, still blocks delete (revoked included).
        sm.apply(&ConfigCmd::S3User {
            access_key: "AK".repeat(10),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: true,
        })
        .expect("revoke");
        assert_eq!(sm.s3_users[&"AK".repeat(10)].status, SecretStatus::Revoked);
        assert!(sm
            .apply(&ConfigCmd::User {
                name: "laptop".into(),
                created_ms: 1,
                removed: true,
            })
            .is_err());
        // Delete the secret -> now the user deletes.
        sm.apply(&ConfigCmd::S3User {
            access_key: "AK".repeat(10),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: true,
            revoked: false,
        })
        .expect("delete");
        sm.apply(&ConfigCmd::User {
            name: "laptop".into(),
            created_ms: 1,
            removed: true,
        })
        .expect("user delete");
        assert!(sm.users.is_empty());
        // Command roundtrips stably over the raft wire (serde/JSON).
        let cmd = ConfigCmd::User {
            name: "laptop".into(),
            created_ms: 1,
            removed: false,
        };
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
        // Old log entries (before the lifecycle fields) stay replayable:
        // missing fields default (owner/label empty, created_ms 0,
        // revoked false) — apply then behaves exactly as before.
        let old: ConfigCmd =
            serde_json::from_str(r#"{"S3User":{"access_key":"AK","secret":"S","removed":false}}"#)
                .unwrap();
        assert_eq!(
            old,
            ConfigCmd::S3User {
                access_key: "AK".into(),
                secret: "S".into(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: false,
            }
        );
    }

    #[test]
    fn shard_for_picks_correct_range() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .unwrap();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"t", b"", 1),
        })
        .unwrap();
        let map = sm.shard_map();
        // start inclusive, end exclusive.
        assert_eq!(map.shard_for(b"a").unwrap().start, b"a");
        assert_eq!(map.shard_for(b"m"), None); // end exclusive -> gap
        assert_eq!(map.shard_for(b"s"), None); // gap between the shards
        assert_eq!(map.shard_for(b"t").unwrap().start, b"t");
        // Open end (empty `end`) catches everything up to the keyspace end.
        assert_eq!(map.shard_for(&[0xff, 0xfe]).unwrap().start, b"t");
        // Below all shards -> None.
        assert_eq!(map.shard_for(b""), None);
    }

    #[test]
    fn shards_intersecting_finds_prefix_range() {
        // Task 10: a prefix listing covers the encoded area [start, end);
        // the shards found are all ranges with true overlap (empty shard
        // end = +∞; mere touching like in `overlaps` counts as none).
        let mut map = ShardMap::default();
        for s in [
            shard(b"a", b"m", 1),
            shard(b"m", b"t", 1),
            shard(b"t", b"", 1),
        ] {
            map.shards.insert(s.id, s);
        }
        // Compared sorted by range start — the map holds by GroupId (hash),
        // not by keyspace.
        let ids = |v: Vec<&ShardWire>| -> Vec<Vec<u8>> {
            let mut starts: Vec<Vec<u8>> = v.into_iter().map(|s| s.start.clone()).collect();
            starts.sort();
            starts
        };
        // Query [m, t): exactly the middle shard; the neighbors only touch.
        assert_eq!(
            ids(map.shards_intersecting(b"m", Some(b"t"))),
            vec![b"m".to_vec()]
        );
        // Query [a, z): all three — including the open [t,∞).
        assert_eq!(ids(map.shards_intersecting(b"a", Some(b"z"))).len(), 3);
        // Query [a, m): only the first (touching at m excludes the second).
        assert_eq!(
            ids(map.shards_intersecting(b"a", Some(b"m"))),
            vec![b"a".to_vec()]
        );
        // End None = +∞: meets every shard from m.
        assert_eq!(
            ids(map.shards_intersecting(b"m", None)),
            vec![b"m".to_vec(), b"t".to_vec()]
        );
        // Query below all shards -> none.
        assert!(map.shards_intersecting(b"0", Some(b"a")).is_empty());
    }

    #[test]
    fn state_machine_data_json_roundtrip() {
        // The persistence path (SmPersist/SmInner) and the snapshot serialize
        // exactly this struct — the round-trip holds across a restart too.
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::Join(peer())).unwrap();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 2),
        })
        .unwrap();
        sm.apply(&ConfigCmd::AddBucket {
            name: "b".into(),
            owner: "o".into(),
            created_at: 1,
        })
        .unwrap();
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back, sm);
        // Older persisted states without the new fields stay readable.
        let old: StateMachineData = serde_json::from_str(r#"{"members":{}}"#).unwrap();
        assert!(old.shards.is_empty() && old.buckets.is_empty());
    }

    #[test]
    fn config_group_id_and_path_stable() {
        assert_eq!(config_group(), group_id_for_range(b"config"));
        assert_eq!(
            config_store_path(Path::new("/data")),
            std::path::PathBuf::from("/data/config.redb")
        );
    }

    #[test]
    fn add_bucket_with_factor_persists() {
        // Plan 3, Task 9: new variant instead of a field on the old
        // AddBucket — the serde_json LogStore keeps old entries replayable.
        let mut sm = StateMachineData::default();
        // Five data members, so factor 5 passes validation.
        for n in 1..=5u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            }))
            .unwrap();
        }
        sm.apply(&ConfigCmd::AddBucketWithFactor {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
            factor: 5,
        })
        .expect("AddBucketWithFactor");
        assert_eq!(sm.shard_map().buckets["media"].factor, 5);
        // Snapshot/persistence form: StateMachineData is serialized directly
        // — the factor survives the roundtrip.
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.buckets["media"].factor, 5);
        // Old bucket row WITHOUT factor (older snapshots/marker rows):
        // readable with default 3.
        let legacy: StateMachineData = serde_json::from_str(
            r#"{"members":{},"buckets":{"alt":{"owner":"o","created_at":1}}}"#,
        )
        .unwrap();
        assert_eq!(legacy.buckets["alt"].factor, DEFAULT_BUCKET_FACTOR);
        // Command roundtrips stably over the raft wire.
        let cmd = ConfigCmd::AddBucketWithFactor {
            name: "b".into(),
            owner: "o".into(),
            created_at: 1,
            factor: 4,
        };
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
    }

    #[test]
    fn old_addbucket_defaults_factor3() {
        // The old AddBucket stays unchanged (log replay): apply fills the
        // default factor 3 (design.md:164).
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        assert_eq!(sm.shard_map().buckets["media"].factor, 3);
    }

    #[test]
    fn factor_validation() {
        // Source of truth is the committed SM member register (T14 lesson:
        // NOT the <= 2 s old watcher copy); count members with
        // data_weight > 0 (design.md:173).
        let mut sm = StateMachineData::default();
        // No members yet: already factor 3 exceeds the number.
        let err = sm
            .apply(&ConfigCmd::AddBucketWithFactor {
                name: "early".into(),
                owner: "o".into(),
                created_at: 1,
                factor: 3,
            })
            .expect_err("no data members -> reject");
        assert!(err.contains("factor"), "reason: {err}");
        // Three data members + one pure meta member (does not count).
        for (n, dw) in [(1u8, 5000u16), (2, 5000), (3, 5000), (4, 0)] {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: dw,
                generation: 1,
            }))
            .unwrap();
        }
        let add = |sm: &mut StateMachineData, name: &str, factor: u16| {
            sm.apply(&ConfigCmd::AddBucketWithFactor {
                name: name.into(),
                owner: "o".into(),
                created_at: 1,
                factor,
            })
        };
        // < 3 -> rejected (r=2 offers no failover protection, design.md:282).
        assert!(add(&mut sm, "small", 2).is_err());
        // > data members (3; the meta member does not count) -> rejected.
        let err = add(&mut sm, "large", 4).expect_err("factor 4 > 3 data members");
        assert!(err.contains("data members"), "reason: {err}");
        // Boundary: factor == data members is allowed.
        add(&mut sm, "edge", 3).expect("factor 3 == data members");
    }

    #[test]
    fn set_bucket_factor() {
        let mut sm = StateMachineData::default();
        for n in 1..=4u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            }))
            .unwrap();
        }
        sm.apply(&ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // Present -> factor set; owner/created_at stay.
        sm.apply(&ConfigCmd::SetBucketFactor {
            name: "media".into(),
            factor: 4,
        })
        .expect("SetBucketFactor");
        let b = &sm.shard_map().buckets["media"];
        assert_eq!((b.factor, b.owner.as_str(), b.created_at), (4, "alice", 7));
        // Task 7 scope note (c): the factor change carries the protection —
        // the two never disagree.
        assert_eq!(b.protection, BucketProtection::Replication { factor: 4 });
        // Unknown bucket -> rejected, state unchanged.
        assert!(sm
            .apply(&ConfigCmd::SetBucketFactor {
                name: "missing".into(),
                factor: 3,
            })
            .is_err());
        // Invalid factor (< 3) -> rejected.
        let err = sm
            .apply(&ConfigCmd::SetBucketFactor {
                name: "media".into(),
                factor: 2,
            })
            .expect_err("factor 2 must be rejected");
        assert!(err.contains("factor"), "reason: {err}");
        assert_eq!(sm.shard_map().buckets["media"].factor, 4, "unchanged");
        // JSON roundtrip (snapshot form).
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.buckets["media"].factor, 4);
    }

    #[test]
    fn code_field_stable() {
        // Machine contract (Plan 3, Task 9): every rejection lands in a
        // stable code; the reason string stays for humans. The apply loop
        // fills both — here the mapping is pinned, the loop is proven by the
        // HTTP e2e tests (code in the response body).
        let mut sm = StateMachineData::default();
        for n in 1..=3u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            }))
            .unwrap();
        }
        let reject = |sm: &mut StateMachineData, cmd: &ConfigCmd| -> String {
            match sm.apply(cmd) {
                Ok(()) => panic!("{} must be rejected", cmd),
                Err(reason) => rejection_code(cmd, &reason).to_string(),
            }
        };

        // Bucket/user cases.
        sm.apply(&ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddBucket {
                    name: "media".into(),
                    owner: "bob".into(),
                    created_at: 9,
                }
            ),
            "already_exists"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddBucketWithFactor {
                    name: "small".into(),
                    owner: "o".into(),
                    created_at: 1,
                    factor: 2,
                }
            ),
            "invalid_factor"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddBucketWithFactor {
                    name: "large".into(),
                    owner: "o".into(),
                    created_at: 1,
                    factor: 4,
                }
            ),
            "invalid_factor"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SetBucketFactor {
                    name: "missing".into(),
                    factor: 3,
                }
            ),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SetBucketFactor {
                    name: "media".into(),
                    factor: 2,
                }
            ),
            "invalid_factor"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::RemoveBucket {
                    name: "missing".into()
                }
            ),
            "not_found"
        );
        let user = nodaric_s3::generate_user();
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: user.secret.clone(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: false,
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: user.access_key.clone(),
                    secret: user.secret.clone(),
                    owner: String::new(),
                    label: String::new(),
                    created_ms: 0,
                    removed: false,
                    revoked: false,
                }
            ),
            "already_exists"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: String::new(),
                    secret: String::new(),
                    owner: String::new(),
                    label: String::new(),
                    created_ms: 0,
                    removed: false,
                    revoked: false,
                }
            ),
            "invalid"
        );
        // Charset rejection (Plan 5, Task 9) lands on invalid — the reason
        // names the allowed characters, not "missing"/"already".
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: "AKID/SLASH".into(),
                    secret: "S".into(),
                    owner: String::new(),
                    label: String::new(),
                    created_ms: 0,
                    removed: false,
                    revoked: false,
                }
            ),
            "invalid"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: "missing".into(),
                    secret: String::new(),
                    owner: String::new(),
                    label: String::new(),
                    created_ms: 0,
                    removed: true,
                    revoked: false,
                }
            ),
            "not_found"
        );
        // Secret revoke (user management): success sets the status; an
        // unknown key and a double revoke both land on not_found (mirror
        // AdminToken).
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: true,
        })
        .expect("revoke");
        assert_eq!(sm.s3_users[&user.access_key].status, SecretStatus::Revoked);
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: user.access_key.clone(),
                    secret: String::new(),
                    owner: String::new(),
                    label: String::new(),
                    created_ms: 0,
                    removed: false,
                    revoked: true,
                }
            ),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: "never-existed".into(),
                    secret: String::new(),
                    owner: String::new(),
                    label: String::new(),
                    created_ms: 0,
                    removed: false,
                    revoked: true,
                }
            ),
            "not_found"
        );
        // User register (user management): duplicate create ->
        // already_exists, empty name -> invalid, unknown delete ->
        // not_found, delete while a secret exists -> has_secrets.
        sm.apply(&ConfigCmd::User {
            name: "laptop".into(),
            created_ms: 1,
            removed: false,
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::User {
                    name: "laptop".into(),
                    created_ms: 1,
                    removed: false,
                }
            ),
            "already_exists"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::User {
                    name: String::new(),
                    created_ms: 0,
                    removed: false,
                }
            ),
            "invalid"
        );
        // Empty name on DELETE is invalid too (checked before the guard —
        // unassigned secrets carry owner "").
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::User {
                    name: String::new(),
                    created_ms: 0,
                    removed: true,
                }
            ),
            "invalid"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::User {
                    name: "ghost".into(),
                    created_ms: 0,
                    removed: true,
                }
            ),
            "not_found"
        );
        // A secret with owner "laptop" (create command fills owner) blocks
        // the user delete.
        sm.apply(&ConfigCmd::S3User {
            access_key: "AK".repeat(10),
            secret: "S".repeat(40),
            owner: "laptop".into(),
            label: String::new(),
            created_ms: 1,
            removed: false,
            revoked: false,
        })
        .expect("create with owner");
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::User {
                    name: "laptop".into(),
                    created_ms: 1,
                    removed: true,
                }
            ),
            "has_secrets"
        );

        // Shard cases (Ledger T6->T9: collision on the right split ID =
        // collision_alarm).
        let mother = shard(b"", b"", 1);
        sm.apply(&ConfigCmd::AddShard {
            shard: mother.clone(),
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddShard {
                    shard: ShardWire {
                        id: group_id_for_range(b"a"),
                        start: b"b".to_vec(),
                        end: b"z".to_vec(),
                        replicas: rep(1),
                        epoch: 1,
                    },
                }
            ),
            "overlap"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddShard {
                    shard: ShardWire {
                        id: mother.id,
                        start: b"z".to_vec(),
                        end: b"zz".to_vec(),
                        replicas: rep(1),
                        epoch: 1,
                    },
                }
            ),
            "already_exists"
        );
        // Simulated collision on the right ID (directly into the field, like
        // in the split_collision test).
        sm.shards
            .insert(group_id_for_range(b"m"), shard(b"m", b"n", 1));
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SplitShard {
                    old: mother.id,
                    split_key: b"m".to_vec(),
                    right_replicas: rep(7),
                }
            ),
            "collision_alarm"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SplitShard {
                    old: GroupId(999),
                    split_key: b"x".to_vec(),
                    right_replicas: rep(7),
                }
            ),
            "not_found"
        );
        // split_key outside the mother range: bounded mother needed.
        let bounded = shard(b"a", b"m", 1);
        sm.shards.insert(bounded.id, bounded.clone());
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SplitShard {
                    old: bounded.id,
                    split_key: b"z".to_vec(),
                    right_replicas: rep(7),
                }
            ),
            "invalid_split_key"
        );
        assert_eq!(
            reject(&mut sm, &ConfigCmd::DropShard { id: GroupId(999) }),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::UpdateShardReplicas {
                    group: GroupId(999),
                    replicas: rep(1),
                }
            ),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::UpdateShardReplicas {
                    group: bounded.id,
                    replicas: [NodeId([1; 16]), NodeId([2; 16]), NodeId([9; 16])],
                }
            ),
            "missing_member"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::UpdateShardReplicas {
                    group: bounded.id,
                    replicas: [NodeId([1; 16]), NodeId([1; 16]), NodeId([2; 16])],
                }
            ),
            "invalid_replicas"
        );

        // Success codes: delete commands carry removed_ok, the rest ok.
        sm.apply(&ConfigCmd::RemoveBucket {
            name: "media".into(),
        })
        .unwrap();
        assert_eq!(
            success_code(&ConfigCmd::RemoveBucket { name: "x".into() }),
            "removed_ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::DropShard { id: GroupId(1) }),
            "removed_ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::S3User {
                access_key: "k".into(),
                secret: String::new(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: true,
                revoked: false,
            }),
            "removed_ok"
        );
        // User delete -> removed_ok; secret revoke -> ok (nothing deleted).
        assert_eq!(
            success_code(&ConfigCmd::User {
                name: "x".into(),
                created_ms: 0,
                removed: true,
            }),
            "removed_ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::S3User {
                access_key: "k".into(),
                secret: String::new(),
                owner: String::new(),
                label: String::new(),
                created_ms: 0,
                removed: false,
                revoked: true,
            }),
            "ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::AddBucket {
                name: "x".into(),
                owner: "o".into(),
                created_at: 1,
            }),
            "ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::AddBucketWithFactor {
                name: "x".into(),
                owner: "o".into(),
                created_at: 1,
                factor: 3,
            }),
            "ok"
        );

        // ConfigResponse: code is serde-default — older serialized answers
        // without the field stay readable.
        let old: ConfigResponse = serde_json::from_str(r#"{"ok":false,"reason":"x"}"#).unwrap();
        assert_eq!(old.code, None);
        let resp = ConfigResponse {
            ok: false,
            reason: Some("x".into()),
            code: Some("not_found".into()),
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert_eq!(serde_json::from_str::<ConfigResponse>(&json).unwrap(), resp);
    }

    #[test]
    fn type_config_uses_16_byte_ids() {
        // Migration P1: C::NodeId is the raftbase NodeId (16 bytes, hex serde).
        let id = NodeId([0xab; 16]);
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"{}\"", "ab".repeat(16)));
        let back: NodeId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
    }

    #[test]
    fn admin_token_hash_is_keyed_blake3_hex() {
        // Exact contract derivation (plan pin): keyed_hash(id as key, token
        // as input), hex. keyed_hash requires 32 bytes: the id is padded
        // with zeros (real ids: 16-character hex, no truncation).
        let h = admin_token_hash("my-id", "my-token");
        let mut key = [0u8; 32];
        key[..b"my-id".len()].copy_from_slice(b"my-id");
        assert_eq!(
            h,
            blake3::keyed_hash(&key, b"my-token").to_hex().to_string()
        );
        assert_eq!(h.len(), 64, "64 hex characters");
        assert!(h
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        // Deterministic + id-specific (keying): same token, different id ->
        // different hash (the login checks per token_id).
        assert_eq!(h, admin_token_hash("my-id", "my-token"));
        assert_ne!(h, admin_token_hash("other-id", "my-token"));
        assert_ne!(h, admin_token_hash("my-id", "other-token"));
    }

    #[test]
    fn admin_token_create_and_revoke() {
        let mut sm = StateMachineData::default();
        // Create: record lands with hash + timestamp, revoked=false.
        let create = ConfigCmd::AdminToken {
            id: "abcd1234".into(),
            token_hash: admin_token_hash("abcd1234", "plaintext"),
            created_at_ms: 1234,
            revoked: false,
        };
        sm.apply(&create).expect("create");
        let rec = &sm.admin_tokens["abcd1234"];
        assert_eq!(rec.token_hash, admin_token_hash("abcd1234", "plaintext"));
        assert_eq!(rec.created_at_ms, 1234);
        assert!(!rec.revoked);
        // Insert/update: same id overwrites the record.
        sm.apply(&ConfigCmd::AdminToken {
            id: "abcd1234".into(),
            token_hash: "new-hash".into(),
            created_at_ms: 5678,
            revoked: false,
        })
        .expect("update");
        assert_eq!(sm.admin_tokens.len(), 1);
        assert_eq!(sm.admin_tokens["abcd1234"].token_hash, "new-hash");
        // Empty fields -> rejected (invalid).
        let empty = ConfigCmd::AdminToken {
            id: String::new(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: false,
        };
        let err = sm.apply(&empty).expect_err("empty fields must be rejected");
        assert_eq!(rejection_code(&empty, &err), "invalid");
        // Revoke of unknown id -> not_found.
        let missing = ConfigCmd::AdminToken {
            id: "missing".into(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        };
        let err = sm.apply(&missing).expect_err("unknown id must be rejected");
        assert!(err.contains("missing"), "reason: {err}");
        assert_eq!(rejection_code(&missing, &err), "not_found");
        // Revoke: flag set; register values stay (hash/time are ignored on
        // revoke — the CLI does not know the plaintext).
        let revoke = ConfigCmd::AdminToken {
            id: "abcd1234".into(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        };
        sm.apply(&revoke).expect("revoke");
        let rec = &sm.admin_tokens["abcd1234"];
        assert!(rec.revoked);
        assert_eq!(rec.token_hash, "new-hash");
        assert_eq!(rec.created_at_ms, 5678);
        // Second revoke -> rejected (not_found: no revocable token).
        let err = sm
            .apply(&revoke)
            .expect_err("double revoke must be rejected");
        assert_eq!(rejection_code(&revoke, &err), "not_found");
        // Success code: ok — revoke deletes nothing (record stays).
        assert_eq!(success_code(&revoke), "ok");
        // Display never names the hash (anti-goal: token/hash not in logs).
        let shown = create.to_string();
        assert!(shown.contains("abcd1234"), "display: {shown}");
        assert!(
            !shown.contains(&admin_token_hash("abcd1234", "plaintext")),
            "hash in display: {shown}"
        );
        // Command roundtrips stably over the raft wire (serde).
        let json = serde_json::to_string(&create).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), create);
    }

    #[test]
    fn admin_token_snapshot_roundtrip() {
        let mut sm = StateMachineData::default();
        for (id, tok, ts) in [("t1", "tok1", 100u64), ("t2", "tok2", 200)] {
            sm.apply(&ConfigCmd::AdminToken {
                id: id.into(),
                token_hash: admin_token_hash(id, tok),
                created_at_ms: ts,
                revoked: false,
            })
            .expect("create");
        }
        sm.apply(&ConfigCmd::AdminToken {
            id: "t1".into(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        })
        .expect("revoke");
        // Snapshot/persistence form: StateMachineData is serialized directly
        // (SmPersist and the snapshot builder use exactly this struct).
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back, sm);
        assert!(back.admin_tokens["t1"].revoked);
        assert!(!back.admin_tokens["t2"].revoked);
        assert_eq!(
            back.admin_tokens["t2"].token_hash,
            admin_token_hash("t2", "tok2")
        );
    }

    #[test]
    fn set_bucket_owner_changes_and_validates() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "media".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // Success: owner changes, created_at/factor stay.
        let cmd = ConfigCmd::SetBucketOwner {
            name: "media".into(),
            owner: "bob".into(),
        };
        sm.apply(&cmd).expect("SetBucketOwner");
        let b = &sm.shard_map().buckets["media"];
        assert_eq!(
            (b.owner.as_str(), b.created_at, b.factor),
            ("bob", 7, DEFAULT_BUCKET_FACTOR)
        );
        // Unknown bucket -> not_found.
        let missing_bucket = ConfigCmd::SetBucketOwner {
            name: "missing".into(),
            owner: "bob".into(),
        };
        let err = sm
            .apply(&missing_bucket)
            .expect_err("unknown bucket must be rejected");
        assert!(err.contains("missing"), "reason: {err}");
        assert_eq!(rejection_code(&missing_bucket, &err), "not_found");
        // Order (Final-Review C2): empty owner is checked BEFORE the lookup
        // — unknown bucket + empty owner is invalid_owner (not not_found).
        let empty_missing = ConfigCmd::SetBucketOwner {
            name: "missing".into(),
            owner: String::new(),
        };
        let err = sm
            .apply(&empty_missing)
            .expect_err("empty owner must be rejected");
        assert_eq!(rejection_code(&empty_missing, &err), "invalid_owner");
        // Empty owner -> invalid_owner; state unchanged.
        let empty = ConfigCmd::SetBucketOwner {
            name: "media".into(),
            owner: String::new(),
        };
        let err = sm.apply(&empty).expect_err("empty owner must be rejected");
        assert_eq!(rejection_code(&empty, &err), "invalid_owner");
        assert_eq!(sm.shard_map().buckets["media"].owner, "bob", "unchanged");
        // Success code ok + command roundtrips over the raft wire.
        assert_eq!(success_code(&cmd), "ok");
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
    }

    #[test]
    fn old_state_without_admin_tokens_loads() {
        // serde-default: older persisted/snapshot states without the
        // admin_tokens field stay readable (pattern: BucketInfo.factor).
        let old: StateMachineData = serde_json::from_str(r#"{"members":{}}"#).unwrap();
        assert!(old.admin_tokens.is_empty());
        // Transition state Plan 3 -> 4: buckets present, tokens not yet.
        let transition: StateMachineData = serde_json::from_str(
            r#"{"members":{},"buckets":{"b":{"owner":"o","created_at":1,"factor":3}}}"#,
        )
        .unwrap();
        assert!(transition.admin_tokens.is_empty());
        assert_eq!(transition.buckets["b"].owner, "o");
    }
}
