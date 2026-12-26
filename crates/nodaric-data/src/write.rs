//! Object write and read pipeline (Plan 3, Task 5): the heart of §A.
//!
//! Flow of `put_object` (design-plan3 §A, design.md:49 binding):
//!
//! 1. Stream the body into ≤ 16-MiB fragments; per fragment BLAKE3, over
//!    the ENTIRE stream in parallel MD5 (ETag — S3 single-part rule;
//!    multipart `md5-N` comes with Task 12).
//! 2. `place()` per fragment (ring start point = per-object key, see
//!    below).
//! 3. Fragment in parallel to the r data nodes via
//!    `POST /v1/data/chunk/{hash}` (T2 routes, G1 header) — **all r** must
//!    answer with 200 (the store fsyncs before the answer: fsync ack).
//!    Every error/timeout -> `WriteError::ReplicaUnavailable` (503
//!    semantics, no partial success); stored fragments stay (abandon,
//!    controller ruling): the orphan GC (Task 7) collects unreferenced
//!    chunks after the deadline — no DELETE in the error path, because the
//!    store is content-addressed.
//! 4. Build the manifest (entries in offset order, owner sets from the
//!    placement) and replicate the manifest chunk itself r-fold.
//! 5. ONE `client_write` (`MetaCmd::Put`) on the meta group of the object:
//!    register row (JSON via `object` codec) -> all-applied ack (T9
//!    pattern). Only this commit makes the object visible.
//!
//! G1/secret (ledger decision Task 2): the data routes reuse the raft
//! secret — ONE trust domain. The pipeline client is therefore
//! `MetaService::raft_client()`: the authenticated client already carries
//! the `x-nodar-raft` header on every request (network.rs: "Task 5/8 build
//! their clients with it"). There is deliberately no second data secret.
//!
//! Data protection (ec-hybrid plan, Task 3): `put_object` takes the
//! bucket protection as the parameter `protection` — `Replication{factor}`
//! is the classic path (the public S3 layer passes the `factor` from the
//! bucket register through, ledger H2 — closed with Task 11),
//! `Erasure{k,m}` stores each fragment as k+m EC shards (all-confirm:
//! every shard must fsync-ack, else 503). `DEFAULT_REPLICATION = 3` stays
//! the documented default (RF buckets, the EC manifest chunk, tests,
//! admin route). The read path (`get_object`) needs no factor: the
//! manifest fetch is content-addressed (all nodes), the fragment owners
//! are in the manifest (fixwave B1; Task 8 removed the unused param).
//! A cluster with fewer than r nodes without data weight rejects via
//! `PlacementError::NotEnoughDataNodes` (no under-replicated operation).
//!
//! Chunk keys (design.md:155: "built per object, not globally over the
//! content hash"): the placement key of a fragment is
//! `object_key(bucket, key) ++ u64-be(index)` — per object, fixed-width
//! suffix (injectivity over (object, index)). The storage key stays the
//! content hash (T1/T2). The manifest chunk is the exception: its
//! placement key is CONTENT-DERIVED (`manifest_chunk_key`, see doc below —
//! deviation from design.md:155 with reasoning).
//!
//! Follower behavior (Task 11): `put_object`/`delete_object` write via the
//! LOCAL group handle (T9 pattern). On followers `client_write` answers
//! with ForwardToLeader — structured as `WriteError::Follower`/
//! `DeleteError::Follower` (key/value are ready; ForwardToLeader means:
//! rejected BEFORE the append, nothing committed). The public S3 layer
//! forwards this row exactly once to the internal G1 register route
//! `/v1/object/register` of the leader (house pattern, task-10-report §6);
//! the library itself stays local. `get_object`/`head_object` read
//! linearizably (ReadIndex) — on a follower -> `ReadError::Meta`
//! (leader-routing of reads would be a proxy path; 503 is the retryable
//! answer here).
//!
//! Reading back: `get_object` is the minimal library variant for the T5-e2e
//! (register -> manifest -> fragments via the owners, BLAKE3 verification);
//! Task 11 formalizes the S3 surface (range, streaming, headers).
//! Task 9 (Plan-6 backlog — bounded memory): `get_object_stream` is the
//! streaming variant — fragment-sized chunks instead of the concatenated
//! whole object (memory bounded by `FRAGMENT_SIZE`);
//! `get_object_with_register` collects that stream for the whole-object
//! callers. Deliberately in `write.rs` (one object module until T11) — no
//! own `read.rs`.
//!
//! Deleting (Task 6): `delete_object` deletes ONLY the register row (one
//! linearizable `MetaCmd::Delete` + all-applied ack) — the chunk/manifest
//! deletion delegates to the orphan GC (Task 7), because the store is
//! content-addressed and a blind chunk DELETE could damage foreign living
//! objects (ledger H1; details on `delete_object`).

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use futures::{
    future::join_all,
    stream::{self, BoxStream},
    AsyncRead, AsyncReadExt, StreamExt,
};
use md5::{Digest, Md5};
use nodaric_config::BucketProtection;
use nodaric_meta::object::{EcDescriptor, ShardRef};
use nodaric_meta::{
    manifest_bytes, meta_group_key, object_key, parse_register, register_bytes, Manifest,
    ManifestEntry, MetaCmd, MetaService, NodeId, ObjectRegister,
};
use openraft::async_runtime::WatchReceiver;
use openraft::{LinearizerOption, ReadPolicy};

use crate::placement::{self, Candidate};
use crate::ChunkStore;

/// Fragment size: 16 MiB (design.md:49, binding).
pub const FRAGMENT_SIZE: usize = 16 * 1024 * 1024;

/// Documented default factor (design.md:164): 3. RF buckets take the
/// factor from the bucket register (ledger H2; the read path is
/// factor-free, Task 8); EC buckets keep the MANIFEST chunk at this
/// factor — cluster metadata default (design-ec-hybrid.md:104).
pub const DEFAULT_REPLICATION: usize = 3;

/// Single-request deadline against the data nodes (POST/GET): a hanging
/// node must not hold up the pipeline; connection refused (dead node)
/// comes through immediately.
const REPLICA_TIMEOUT: Duration = Duration::from_secs(10);

/// Deadline for `client_write` and the all-applied ack (T9 budget: 2 s
/// each).
const META_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const META_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Text of the error after ack abort: the entry CAN be committed — a retry
/// with the same key/value is idempotent (same promise as T9).
const RETRY_NOTE: &str = "write may be committed - retry same key/value is idempotent";

// ---------------------------------------------------------------------------
// Data ring (ledger ruling Task 5: RingInfo is defined HERE).
// ---------------------------------------------------------------------------

/// A member of the data ring — the committed config membership (`PeerWire`)
/// in placement form.
#[derive(Debug, Clone)]
pub struct RingMember {
    /// raftbase NodeId (byte-identical to `placement::NodeId`; conversion
    /// via tuple field, T3 handoff).
    pub node_id: NodeId,
    /// Public key LITERALLY from `PeerWire`: Base64, not hex (ledger M1,
    /// Task 3) — `keyspace_token` gets it unchanged.
    pub public_key: String,
    /// RPC address (the data routes run on the same listener).
    pub addr: String,
    /// Data weight from `PeerWire`; 0 means "never choose".
    pub data_weight: u16,
}

/// Data ring for the placement: cluster id plus members.
///
/// Construction SOURCE (documented in the report): the committed config
/// membership — the canonical runtime source is `ConfigRole::local_shard_map()`
/// (locally applied config SM; the same map the node watcher syncs to the
/// MetaService). `cluster_id` comes from the `[cluster]` config
/// (`NodeConfig::cluster::id` — the join token carries the same value).
#[derive(Debug, Clone)]
pub struct RingInfo {
    pub cluster_id: String,
    pub members: Vec<RingMember>,
}

impl RingInfo {
    /// Placement candidates (T3): token per member via `keyspace_token`;
    /// the public key passes through literally (Base64 — ledger M1).
    pub fn candidates(&self) -> Vec<Candidate> {
        self.members
            .iter()
            .map(|m| Candidate {
                id: placement::NodeId(m.node_id.0),
                token: placement::keyspace_token(&self.cluster_id, &m.public_key),
                data_weight: m.data_weight,
            })
            .collect()
    }

    /// RPC address of a member; `None` = unknown (internal inconsistency —
    /// owners come from the same candidate list).
    pub fn addr_of(&self, id: NodeId) -> Option<&str> {
        self.members
            .iter()
            .find(|m| m.node_id == id)
            .map(|m| m.addr.as_str())
    }
}

// ---------------------------------------------------------------------------
// Write pipeline
// ---------------------------------------------------------------------------

/// Dependencies of the write pipeline (ledger ruling Task 5).
///
/// `data`: the local chunk store — the pipeline talks to all owners via HTTP
/// (including this node), therefore it does not use the field in v1; it is
/// reserved for T12 (part verification against the chunk store) and
/// T14 (rebuild sources).
pub struct WriteDeps {
    pub meta: Arc<MetaService>,
    pub data: Arc<ChunkStore>,
    pub ring: RingInfo,
}

/// Result of a valid `put_object`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutResult {
    /// ETag = MD5 hex of the ENTIRE content (S3 single-part rule;
    /// multipart `md5-N` is Task 12).
    pub etag: String,
    /// Total size in bytes.
    pub size: u64,
    /// Raft log index of the register commit (T9 convention: version =
    /// log index; an identical retry raises it).
    pub version: u64,
    /// Creation time of the register entry in ms since the epoch —
    /// Last-Modified source for HEAD/GET/CopyObject answers (Task 11).
    pub mtime_ms: u64,
}

/// Byte range of a GET (S3 form: inclusive ends like the HTTP format).
/// The reader resolves it against the register size — unsatisfiable ->
/// `ReadError::InvalidRange` (S3 semantics 416).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `bytes=a-b` — both ends inclusive.
    FromTo(u64, u64),
    /// `bytes=a-` — up to the end.
    From(u64),
    /// `bytes=-n` — the last n bytes.
    Suffix(u64),
}

/// Errors of the write pipeline.
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// NUL in bucket or key (T9 rule: `object_key` is only injective
    /// without NUL bytes — the public API rejects such input with 400).
    #[error("bucket and key must not contain a NUL byte")]
    InvalidKey,

    /// Read error on the body stream.
    #[error("body-stream: {0}")]
    Body(#[source] std::io::Error),

    /// Placement not possible (too few nodes with data weight).
    #[error("placement: {0}")]
    Placement(#[source] placement::PlacementError),

    /// One of the r replicas (RF path) or one of the k+m shards (EC
    /// path) failed/timed out (503 semantics: no partial success; stored
    /// fragments/shards/manifest stay — abandon, orphan GC Task 7 — the
    /// register commit was NOT executed).
    #[error("replica unreachable: {0}")]
    ReplicaUnavailable(String),

    /// Meta plane: no shard, no local group, Raft error or ack abort. A
    /// failed write attempt CAN be committed (retry note in the message).
    #[error("meta: {0}")]
    Meta(String),

    /// Register commit on a FOLLOWER (ForwardToLeader — openraft rejects
    /// the entry BEFORE the append, so nothing is committed). The public
    /// HTTP layer (Task 11) forwards key/value exactly once to the G1
    /// register route of the leader; the library stays local.
    #[error("meta: follower (leader {leader:?}); register row ready to forward")]
    Follower {
        key: Vec<u8>,
        value: Vec<u8>,
        leader: Option<NodeId>,
    },
}

/// Result of a register commit (`commit_register`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegisterCommit {
    /// SM version of the commit (T9 convention like `PutResult::version`).
    pub version: u64,
    /// On delete: whether the row existed (put: irrelevant).
    pub existed: bool,
}

/// Placement key of the manifest chunk: BLAKE3("nodaric:manifest:" ||
/// manifest_hash).
///
/// CONTENT-DERIVED, not per object — documented deviation from
/// design.md:155 (brief Task 5 allows the choice): the register carries only
/// the `manifest_hash`, so a reader can recompute the placement and find
/// the manifest chunk again — a manifest cannot record its own owners
/// (chicken-and-egg; the T4 schema is strict). Same content -> same key ->
/// deterministic owners everywhere.
pub fn manifest_chunk_key(manifest_hash: &[u8; 32]) -> Vec<u8> {
    let mut h = blake3::Hasher::new();
    h.update(b"nodaric:manifest:");
    h.update(manifest_hash);
    h.finalize().as_bytes().to_vec()
}

/// Placement key of the fragment `index`: `object_key(bucket, key) ++
/// u64-be(index)` — per object (design.md:155), fixed-width suffix keeps
/// the encoding injective over (object, index). NOT the storage key (that
/// is the content hash, T1/T2).
fn fragment_chunk_key(bucket: &str, key: &str, index: u64) -> Vec<u8> {
    let mut out = object_key(bucket, key);
    out.extend_from_slice(&index.to_be_bytes());
    out
}

/// Streams `body` into ≤ 16-MiB fragments and stores them; delivers the
/// result of `put_object`. See the module doc for the flow.
/// `protection`: the bucket data protection (ec-hybrid plan, Task 3) —
/// `Replication { factor }`: fragment AND manifest placement use the
/// factor (the classic path, ledger H2); `Erasure { k, m }`: each
/// fragment becomes k+m EC shards, every shard on its own node under its
/// own BLAKE3 — ALL k+m must fsync-ack (all-confirm), else
/// `ReplicaUnavailable`; the manifest chunk stays replicated (factor 3 —
/// cluster metadata default, design-ec-hybrid.md:104). The owners are in
/// the manifest and are fetched directly when reading (the read path does
/// not need the protection, Task 8).
pub async fn put_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    mut body: impl AsyncRead + Unpin,
    content_type: Option<String>,
    protection: BucketProtection,
) -> Result<PutResult, WriteError> {
    // NUL rule at the API edge (T9): object_key is only injective without
    // NUL bytes. The S3 layer validates additionally; the library rejects.
    if bucket.contains('\0') || key.contains('\0') {
        return Err(WriteError::InvalidKey);
    }
    // G1: the authenticated meta client carries the raft secret (one
    // trust domain, ledger T2) — same domain for the data routes.
    let client = deps.meta.raft_client();
    let candidates = deps.ring.candidates();

    // (1) Stream into fragments: MD5 over the whole stream (ETag), BLAKE3
    // per fragment.
    let mut md5 = Md5::new();
    let mut entries: Vec<ManifestEntry> = Vec::new();
    let mut size = 0u64;
    let mut buf = vec![0u8; FRAGMENT_SIZE];
    let mut index = 0u64;
    loop {
        let mut fill = 0usize;
        while fill < FRAGMENT_SIZE {
            let n = body
                .read(&mut buf[fill..])
                .await
                .map_err(WriteError::Body)?;
            if n == 0 {
                break;
            }
            fill += n;
        }
        if fill == 0 {
            break; // Stream end (possibly immediately: empty object -> 0 fragments).
        }
        let frag = &buf[..fill];
        md5.update(frag);
        let mut hasher = blake3::Hasher::new();
        hasher.update(frag);
        let hash = *hasher.finalize().as_bytes();

        // (2)+(3) Placement and storage per fragment — the branch is the
        // bucket data protection (ec-hybrid plan, Task 3). Conversion
        // placement::NodeId -> raftbase NodeId via tuple field
        // (byte-identical, T3 handoff).
        let chunk_key = fragment_chunk_key(bucket, key, index);
        match &protection {
            BucketProtection::Replication { factor } => {
                let owners: Vec<NodeId> =
                    placement::place(&chunk_key, &candidates, *factor as usize)
                        .map_err(WriteError::Placement)?
                        .into_iter()
                        .map(|o| NodeId(o.0))
                        .collect();

                // In parallel to the r data nodes — all must fsync.
                if let Err(e) = replicate_to_owners(client, &deps.ring, &hash, frag, &owners).await
                {
                    // Controller ruling (Task 5): failed puts leave their
                    // fragments in place (abandon); the orphan GC (Task 7)
                    // collects unreferenced chunks after the deadline. No
                    // DELETE here: the store is content-addressed and a
                    // sibling object can reference the same chunk
                    // (identical fragments from restic/rsync are normal).
                    return Err(WriteError::ReplicaUnavailable(format!(
                        "fragment {index}: {e}"
                    )));
                }
                entries.push(ManifestEntry {
                    offset: size,
                    len: fill as u64,
                    hash,
                    owners,
                    ec: None,
                });
            }
            BucketProtection::Erasure { k, m } => {
                // The EC shard group: k+m disjoint nodes for the fragment
                // (same ring/key logic as RF, r -> n —
                // design-ec-hybrid.md:100).
                let n = (*k + *m) as usize;
                let owners: Vec<NodeId> = placement::place(&chunk_key, &candidates, n)
                    .map_err(WriteError::Placement)?
                    .into_iter()
                    .map(|o| NodeId(o.0))
                    .collect();

                // Encode: k data shards + m parity shards (m=1: XOR
                // single parity). Each shard is stored under its OWN
                // BLAKE3 on its own owner — ALL k+m must fsync-ack
                // (all-confirm, design-ec-hybrid.md:102); any failure ->
                // ReplicaUnavailable, no partial (the stored shards stay:
                // abandon — the orphan GC ruling above).
                let shards = crate::ec::encode(frag, *k as usize);
                let shard_hashes: Vec<[u8; 32]> =
                    shards.iter().map(|s| *blake3::hash(s).as_bytes()).collect();
                let results = join_all((0..shards.len()).map(|i| {
                    replicate_to_owners(
                        client,
                        &deps.ring,
                        &shard_hashes[i],
                        &shards[i],
                        std::slice::from_ref(&owners[i]),
                    )
                }))
                .await;
                let failed: Vec<String> = results.into_iter().filter_map(|r| r.err()).collect();
                if !failed.is_empty() {
                    return Err(WriteError::ReplicaUnavailable(format!(
                        "fragment {index}: {} of {} shards failed: {}",
                        failed.len(),
                        shard_hashes.len(),
                        failed.join("; ")
                    )));
                }
                let shard_refs: Vec<ShardRef> = shard_hashes
                    .iter()
                    .zip(&owners)
                    .map(|(hash, owner)| ShardRef {
                        hash: *hash,
                        owner: *owner,
                    })
                    .collect();
                entries.push(ManifestEntry {
                    offset: size,
                    len: fill as u64,
                    // The fragment BLAKE3 stays the entry hash (integrity
                    // after decode — design-ec-hybrid.md:126-128).
                    hash,
                    // E13: the shard owners are recorded at placement
                    // (in shard order), not recomputed at read time.
                    owners: owners.clone(),
                    ec: Some(EcDescriptor {
                        k: *k,
                        m: *m,
                        shards: shard_refs,
                    }),
                });
            }
        }
        size += fill as u64;
        index += 1;
    }

    // (4) Manifest (entries in offset order — the stream writes so) and
    // its replication. RF buckets: the bucket factor; EC buckets: the
    // manifest stays replicated — 3 = cluster metadata default
    // (design-ec-hybrid.md:104, design.md:183).
    let manifest = Manifest {
        version: 1,
        prev: None,
        entries,
    };
    let manifest_content = manifest_bytes(&manifest);
    let manifest_hash = *blake3::hash(&manifest_content).as_bytes();
    let mkey = manifest_chunk_key(&manifest_hash);
    let manifest_factor = match &protection {
        BucketProtection::Replication { factor } => *factor as usize,
        BucketProtection::Erasure { .. } => DEFAULT_REPLICATION,
    };
    let mowners: Vec<NodeId> = placement::place(&mkey, &candidates, manifest_factor)
        .map_err(WriteError::Placement)?
        .into_iter()
        .map(|o| NodeId(o.0))
        .collect();
    if let Err(e) = replicate_to_owners(
        client,
        &deps.ring,
        &manifest_hash,
        &manifest_content,
        &mowners,
    )
    .await
    {
        // Like the fragment path: abandon instead of DELETE — the orphan
        // GC (Task 7) also collects the manifest chunk if no register
        // references it.
        return Err(WriteError::ReplicaUnavailable(format!(
            "manifest-chunk: {e}"
        )));
    }

    // (5) ONE linearizable register commit (T9 pattern — shared with the
    // G1 register route; follower -> WriteError::Follower with row).
    let register = ObjectRegister {
        size,
        etag: md5_hex(md5),
        manifest_hash,
        mtime_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0),
        content_type,
    };
    let key_bytes = object_key(bucket, key);
    let cmd = MetaCmd::Put {
        key: key_bytes,
        value: register_bytes(&register),
    };
    let commit = commit_register(&deps.meta, cmd).await?;
    Ok(PutResult {
        etag: register.etag,
        size,
        version: commit.version,
        mtime_ms: register.mtime_ms,
    })
}

/// ONE register commit in the T9 pattern: route -> pinned group ->
/// `client_write` with deadline -> all-applied ack. Shared between
/// `put_object` (step 5), `delete_object` (step 2), and the internal G1
/// register route of the node (Task 11 — the forward target when an object
/// write ran on a meta FOLLOWER; the route itself does NOT forward
/// further, one-attempt pattern like task-10-report §6).
///
/// Errors: `WriteError::Meta` (incl. retry note — the commit CAN be
/// committed) or `WriteError::Follower` (ForwardToLeader: rejected BEFORE
/// the append, nothing committed; key/value are ready).
pub async fn commit_register(
    meta: &MetaService,
    cmd: MetaCmd,
) -> Result<RegisterCommit, WriteError> {
    // Exhaustive match: the data plane builds plain Put/Delete only;
    // conditional variants (Task 7) would pass through as built.
    let (key, value) = match &cmd {
        MetaCmd::Put { key, value } | MetaCmd::PutConditional { key, value, .. } => {
            (key.clone(), value.clone())
        }
        MetaCmd::Delete { key } | MetaCmd::DeleteConditional { key, .. } => {
            (key.clone(), Vec::new())
        }
    };
    // Retry note per command (write vs. delete semantics).
    let retry_note = if matches!(
        cmd,
        MetaCmd::Delete { .. } | MetaCmd::DeleteConditional { .. }
    ) {
        DELETE_RETRY_NOTE
    } else {
        RETRY_NOTE
    };
    let gid = meta
        .route(&key)
        .ok_or_else(|| WriteError::Meta("no shard for the object key (map empty?)".into()))?;
    let raft = meta
        .pinned_group(gid)
        .await
        .ok_or_else(|| WriteError::Meta(format!("meta group {gid:?} is not replicated locally")))?;
    let resp = match tokio::time::timeout(META_WRITE_TIMEOUT, raft.client_write(cmd)).await {
        Err(_) => return Err(WriteError::Meta(format!("write ack timeout: {retry_note}"))),
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            // Follow: structured — the public S3 layer (Task 11) forwards
            // key/value exactly once to the leader.
            return match e.forward_to_leader() {
                Some(fwd) => Err(WriteError::Follower {
                    key,
                    value,
                    leader: fwd.leader_id,
                }),
                None => Err(WriteError::Meta(format!(
                    "meta group {gid:?}: {e}; {retry_note}"
                ))),
            };
        }
    };
    // All-applied ack (T9): all replicas must report applied >= write
    // index. Addresses like in the T9 handler: committed map, else the
    // committed membership of the group itself.
    let target = resp.log_id.index();
    let addrs: Vec<String> = match meta.shard(gid) {
        Some(shard) => shard
            .replicas
            .iter()
            .map(|r| meta.member_addr(*r).unwrap_or_default())
            .collect(),
        None => raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .nodes()
            .map(|(_id, node)| node.addr.clone())
            .collect(),
    };
    if !nodaric_meta::api::wait_all_applied(
        meta.raft_client(),
        &meta_group_key(gid),
        &addrs,
        target,
        META_ACK_TIMEOUT,
    )
    .await
    {
        return Err(WriteError::Meta(format!(
            "all-applied ack timeout: {retry_note}"
        )));
    }
    Ok(RegisterCommit {
        version: resp.data.version,
        existed: resp.data.existed,
    })
}

/// Register commit WITHOUT all-applied ack (Task 15 — rebuild): identical
/// to [`commit_register`] up to `client_write`, but it does NOT wait for
/// the all-applied ack of all replicas. Reason: a rebuild commits exactly
/// while a replica is DEAD (the reason for the job) — an all-applied ack
/// would wait for the dead replica until timeout and report the (already
/// committed) commit as Err. A committed commit (quorum + leader applied)
/// is never hidden from linearizable reads (ReadIndex); apply lag on
/// followers only delays the next retry by one tick (precedence:
/// `gc_chunks::delete_sm_row`). Errors: like `commit_register`
/// (`WriteError::Meta` / `WriteError::Follower`).
pub async fn commit_register_quorum(
    meta: &MetaService,
    cmd: MetaCmd,
) -> Result<RegisterCommit, WriteError> {
    // Exhaustive match: the data plane builds plain Put/Delete only;
    // conditional variants (Task 7) would pass through as built.
    let (key, value) = match &cmd {
        MetaCmd::Put { key, value } | MetaCmd::PutConditional { key, value, .. } => {
            (key.clone(), value.clone())
        }
        MetaCmd::Delete { key } | MetaCmd::DeleteConditional { key, .. } => {
            (key.clone(), Vec::new())
        }
    };
    let retry_note = if matches!(
        cmd,
        MetaCmd::Delete { .. } | MetaCmd::DeleteConditional { .. }
    ) {
        DELETE_RETRY_NOTE
    } else {
        RETRY_NOTE
    };
    let gid = meta
        .route(&key)
        .ok_or_else(|| WriteError::Meta("no shard for the object key (map empty?)".into()))?;
    let raft = meta
        .pinned_group(gid)
        .await
        .ok_or_else(|| WriteError::Meta(format!("meta group {gid:?} is not replicated locally")))?;
    let resp = match tokio::time::timeout(META_WRITE_TIMEOUT, raft.client_write(cmd)).await {
        Err(_) => return Err(WriteError::Meta(format!("write ack timeout: {retry_note}"))),
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            return match e.forward_to_leader() {
                Some(fwd) => Err(WriteError::Follower {
                    key,
                    value,
                    leader: fwd.leader_id,
                }),
                None => Err(WriteError::Meta(format!(
                    "meta group {gid:?}: {e}; {retry_note}"
                ))),
            };
        }
    };
    Ok(RegisterCommit {
        version: resp.data.version,
        existed: resp.data.existed,
    })
}

// ---------------------------------------------------------------------------
// Read pipeline (Task 5 minimal, Task 11 formalized: head_object,
// range read, bucket factor).
// ---------------------------------------------------------------------------

/// Complete read of an object.
#[derive(Debug, Clone)]
pub struct ObjectData {
    /// Register row of the meta SM (the only truth, design.md:73).
    pub register: ObjectRegister,
    /// Manifest chunk (strictly parsed, hash verified).
    pub manifest: Manifest,
    /// Concatenated fragment bytes in offset order.
    pub bytes: Vec<u8>,
    /// Resolved ABSOLUTE range of `bytes` (inclusive ends); `None` =
    /// whole content (Task 11: the S3 layer needs it for Content-Range —
    /// the node does not know the object size).
    pub range: Option<(u64, u64)>,
}

/// Errors of the read pipeline.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// NUL in bucket or key (T9 rule).
    #[error("bucket and key must not contain a NUL byte")]
    InvalidKey,

    /// No register row (S3-404 semantics).
    #[error("object not found: {0}")]
    NotFound(String),

    /// Meta read failed (no shard, no local group, follower, Raft error).
    #[error("meta read: {0}")]
    Meta(String),

    /// Manifest chunk or fragment unreachable on every (reported) owner.
    #[error("chunk unreachable: {0}")]
    ChunkUnavailable(String),

    /// Bytes deviate from the schema/hash (corruption or foreign data).
    #[error("corrupt: {0}")]
    Corrupt(String),

    /// Unsatisfiable range (start past the object end, empty suffix) —
    /// S3 semantics 416 InvalidRange (Task 11).
    #[error("range not satisfiable")]
    InvalidRange,
}

/// Pure register read (HeadObject, Task 11): linearizable like the T9 GET
/// (ReadIndex confirms leadership via a quorum round trip at the leader),
/// but WITHOUT manifest/chunk fetch — HEAD needs only the register row
/// (s3fs attribute caching).
///
/// Follower behavior: the read runs at the local handle — a follower
/// answers with `ReadError::Meta` (503 semantics, retryable).
pub async fn head_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<ObjectRegister, ReadError> {
    if bucket.contains('\0') || key.contains('\0') {
        return Err(ReadError::InvalidKey);
    }
    let key_bytes = object_key(bucket, key);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| ReadError::Meta("no shard for the object key".into()))?;
    let handle =
        deps.meta.pinned_handle(gid).await.ok_or_else(|| {
            ReadError::Meta(format!("meta group {gid:?} is not replicated locally"))
        })?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| {
            ReadError::Meta(format!(
                "linearizable read: {e} (follower? leader-routing of the reads would be a proxy path)"
            ))
        })?;
    let value = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| ReadError::Meta(format!("state-machine: {e}")))?
        .ok_or_else(|| ReadError::NotFound(key.to_string()))?;
    parse_register(&value.value).map_err(|e| ReadError::Corrupt(format!("register row: {e}")))
}

/// Reads an object: register row (linearizable, T9 GET pattern —
/// `head_object`) -> manifest chunk (content-addressed from ALL data
/// nodes — see `fetch_manifest_for_read`) -> fragments via the owners
/// recorded in the manifest (BLAKE3-verified).
///
/// `range`: optional — only the fragments that intersect [start, end] are
/// fetched and sliced across chunk boundaries (Task 11); unsatisfiable ->
/// `ReadError::InvalidRange` (416). No replication factor: the manifest
/// fetch is content-addressed (all nodes, fixwave B1) and the fragment
/// owners are in the manifest — the read path does not need the bucket
/// factor (Task 8).
pub async fn get_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    range: Option<ByteRange>,
) -> Result<ObjectData, ReadError> {
    let register = head_object(deps, bucket, key).await?;
    get_object_with_register(deps, register, range).await
}

/// Result of a streaming read ([`get_object_stream`]): register row +
/// resolved range + the fragment chunks (each <= `FRAGMENT_SIZE`, in
/// offset order). The whole object is never concatenated — the caller
/// streams the chunks through (S3/UI download, Task 9) or collects them
/// ([`get_object_with_register`], the whole-object callers).
pub struct ObjectStream {
    /// Register row of the meta SM (the only truth, design.md:73).
    pub register: ObjectRegister,
    /// Manifest chunk (strictly parsed, hash verified).
    pub manifest: Manifest,
    /// Fragment chunks in offset order (each <= `FRAGMENT_SIZE` after
    /// range slicing).
    pub chunks: BoxStream<'static, Result<Bytes, ReadError>>,
    /// Resolved ABSOLUTE range of the content (inclusive ends); `None` =
    /// whole content (Task 11: the S3 layer needs it for Content-Range —
    /// the node does not know the object size).
    pub range: Option<(u64, u64)>,
}

/// State of the fragment stream (see [`get_object_stream`]): the manifest
/// walk position + the running byte total (the corrupt-manifest guard).
struct FragmentStream {
    deps: WriteDeps,
    manifest: Manifest,
    start: u64,
    end: u64,
    /// Expected total bytes of the resolved range (the guard).
    want: u64,
    /// Index of the next manifest entry.
    next: usize,
    /// Bytes yielded so far.
    yielded: u64,
    /// An error was yielded — the stream is terminal (no more chunks).
    failed: bool,
}

/// Like `get_object_with_register`, but with an already-read register row —
/// manifest fetch, range resolution, and fragment assembly run identically.
/// Task 13: read forwarding reads the row on a meta follower via the leader
/// (G1 route) and then assembles here locally (the data ring spans nodes —
/// only the register read needs the leader).
///
/// No replication factor (Task 8): the manifest fetch is content-addressed;
/// the hint (Task 7) recomputes the placement internally with r=1
/// (non-authoritative), the fallback probes all data nodes (drift
/// tolerance, see `fetch_manifest_for_read`).
///
/// Task 9 (Plan-6 backlog — bounded memory): the fragments stream out one
/// chunk per fragment (BLAKE3-verified via `fetch_chunk`, sliced across
/// chunk boundaries like the old assembly) — the whole object is NEVER
/// concatenated, so the memory stays bounded by `FRAGMENT_SIZE`. EC entries
/// (Task 4) resolve through `fetch_entry_fragment` instead: shard fetch +
/// `ec::decode` (degraded read recovers one lost shard), then the same
/// per-fragment slice. The eager part (manifest fetch + range resolution)
/// keeps the 404/416/503 errors synchronous — they surface before any
/// response byte. An error mid-stream (a fragment turns unreachable while
/// streaming) truncates the response — the inherent streaming trade-off
/// (real S3 behaves the same: a broken stream truncates the download).
pub async fn get_object_stream(
    deps: &WriteDeps,
    register: ObjectRegister,
    range: Option<ByteRange>,
) -> Result<ObjectStream, ReadError> {
    // Manifest chunk: HINT first (Task 7: placement recomputed against the
    // current ring, non-authoritative), then content-addressed fetch from
    // ALL data nodes (pattern Task 14 §2 / gc_chunks) — the fallback is
    // deliberately NOT only the recomputed placement: on membership drift
    // (or SetBucketFactor) the placement can diverge from the real carrier
    // (ledger H4) and the manifest would be unreachable via S3 GET/HEAD
    // even though a surviving node carries it.
    let manifest =
        fetch_manifest_for_read(deps.meta.raft_client(), &deps.ring, &register.manifest_hash)
            .await
            .map_err(ReadError::ChunkUnavailable)?;

    // Resolve the range against the register size (416 = unsatisfiable).
    let (start, end) = resolve_range(range, register.size)?;
    let want = if range.is_none() {
        register.size
    } else {
        end - start
    };

    let state = FragmentStream {
        deps: WriteDeps {
            meta: deps.meta.clone(),
            data: deps.data.clone(),
            ring: deps.ring.clone(),
        },
        manifest: manifest.clone(),
        start,
        end,
        want,
        next: 0,
        yielded: 0,
        failed: false,
    };
    // Fragments in manifest order (put contract: offset-upward); every
    // owner entry is recorded at placement (E13). Only fragments that
    // intersect the range are fetched (Task 11: range across chunk
    // boundaries — slice per hit).
    let chunks = stream::unfold(state, |mut s| async move {
        if s.failed {
            // An error was already yielded — the stream is terminal.
            return None;
        }
        while s.next < s.manifest.entries.len() {
            let entry = s.manifest.entries[s.next].clone();
            s.next += 1;
            let entry_end = entry.offset + entry.len;
            if entry.offset >= s.end || entry_end <= s.start {
                continue; // Fragment does not lie in the range — no fetch.
            }
            // Per entry: RF -> fetch_chunk (unchanged); EC -> shard fetch +
            // decode (Task 4). The returned error is already a ReadError
            // (ChunkUnavailable for the RF fetch, Corrupt/ChunkUnavailable
            // for the EC path).
            match fetch_entry_fragment(s.deps.meta.raft_client(), &s.deps.ring, &entry).await {
                Ok(frag) => {
                    if frag.len() as u64 != entry.len {
                        s.failed = true;
                        return Some((
                            Err(ReadError::Corrupt(format!(
                                "fragment at offset {}: length {} != manifest {}",
                                entry.offset,
                                frag.len(),
                                entry.len
                            ))),
                            s,
                        ));
                    }
                    let from = (s.start.max(entry.offset) - entry.offset) as usize;
                    let to = (s.end.min(entry_end) - entry.offset) as usize;
                    s.yielded += (to - from) as u64;
                    return Some((Ok(Bytes::from(frag[from..to].to_vec())), s));
                }
                Err(e) => {
                    s.failed = true;
                    return Some((Err(e), s));
                }
            }
        }
        // Total check (the old assembly had the same guard): a corrupt
        // manifest with gaps would deliver less than the resolved range.
        if s.yielded != s.want {
            return Some((
                Err(ReadError::Corrupt(format!(
                    "total size {} != expected {}",
                    s.yielded, s.want
                ))),
                s,
            ));
        }
        None
    });
    Ok(ObjectStream {
        register,
        manifest,
        chunks: Box::pin(chunks),
        // Absolute slice bound (inclusive) for the S3 layer; without a
        // range request: None (whole content, 200 answer).
        range: range.map(|_| (start, end.saturating_sub(1))),
    })
}

/// Like [`get_object_stream`], but collects the whole content into
/// `ObjectData.bytes` (the pipeline/test path wants the whole object —
/// the same total-size and per-fragment guards run through the stream).
///
/// No replication factor (Task 8): the manifest fetch is content-addressed;
/// the hint (Task 7) recomputes the placement internally with r=1
/// (non-authoritative), the fallback probes all data nodes (drift
/// tolerance, see `fetch_manifest_for_read`).
pub async fn get_object_with_register(
    deps: &WriteDeps,
    register: ObjectRegister,
    range: Option<ByteRange>,
) -> Result<ObjectData, ReadError> {
    let stream = get_object_stream(deps, register, range).await?;
    let mut bytes = Vec::new();
    let mut chunks = stream.chunks;
    while let Some(chunk) = chunks.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(ObjectData {
        register: stream.register,
        manifest: stream.manifest,
        bytes,
        range: stream.range,
    })
}

/// Range -> (start, end_exclusive) against the object size; unsatisfiable
/// position -> `ReadError::InvalidRange` (S3-416 semantics).
fn resolve_range(range: Option<ByteRange>, size: u64) -> Result<(u64, u64), ReadError> {
    match range {
        None => Ok((0, size)),
        Some(ByteRange::FromTo(a, b)) => {
            if a >= size || a > b {
                return Err(ReadError::InvalidRange);
            }
            Ok((a, b.min(size - 1) + 1))
        }
        Some(ByteRange::From(a)) => {
            if a >= size {
                return Err(ReadError::InvalidRange);
            }
            Ok((a, size))
        }
        Some(ByteRange::Suffix(n)) => {
            if n == 0 || size == 0 {
                return Err(ReadError::InvalidRange);
            }
            Ok((size.saturating_sub(n), size))
        }
    }
}

// ---------------------------------------------------------------------------
// Delete pipeline (Plan 3, Task 6).
// ---------------------------------------------------------------------------

/// Errors of the delete pipeline.
#[derive(Debug, thiserror::Error)]
pub enum DeleteError {
    /// NUL in bucket or key (T9 rule: `object_key` is only injective
    /// without NUL bytes — the public API rejects such input with 400).
    #[error("bucket and key must not contain a NUL byte")]
    InvalidKey,

    /// Meta plane: no shard, no local group, Raft error or ack abort. A
    /// failed delete attempt CAN be committed (retry note in the message;
    /// a retry is idempotent: the object stays gone).
    #[error("meta: {0}")]
    Meta(String),

    /// Delete operation on a FOLLOWER (pre-read or commit —
    /// ForwardToLeader). The public HTTP layer (Task 11) forwards the
    /// delete exactly once to the leader (G1 register route).
    #[error("meta: follower (leader {leader:?})")]
    Follower {
        key: Vec<u8>,
        leader: Option<NodeId>,
    },
}

/// Retry note after ack abort in deleting: the delete CAN be committed —
/// a retry then reports `false` (the object is gone), restores nothing
/// (analogue to `RETRY_NOTE` for the write path; `commit_register` chooses
/// per command).
const DELETE_RETRY_NOTE: &str = "delete may be committed - retry is idempotent";

/// Deletes an object: the register row is the truth (design.md:73) — ONE
/// linearizable `MetaCmd::Delete` commit + all-applied ack (T5/T9 pattern).
/// Returns `true` if the object existed (register row was present and the
/// delete committed), `false` if it was missing (no side effect, no commit).
///
/// **Delete rule (ledger H1): register-only.** The store is content-
/// addressed (storage key = content hash): identical fragments of different
/// objects share the same file. A chunk DELETE here could destroy data that
/// ANOTHER living register references — design.md:157 ("deletes exactly its
/// chunks") is untrue without a refcount. The only correct early rule ("only
/// delete chunks that no other living register references") is a reference
/// scan over all shard groups — exactly the orphan GC of Task 7 (reference
/// scan + grace as protection against in-flight writes). Fragment and
/// manifest chunks are therefore NOT deleted HERE; the GC collects them as
/// orphans after the deadline. The register path is the truth: after the
/// delete, Get/List are 404.
///
/// Follower behavior (Task 11): like `put_object` the commit runs via the
/// local group handle — a follower delivers `DeleteError::Follower`
/// (pre-read or commit); the public S3 layer forwards the delete exactly
/// once to the leader (G1 register route).
pub async fn delete_object(deps: &WriteDeps, bucket: &str, key: &str) -> Result<bool, DeleteError> {
    // NUL rule at the API edge (T9), like put/get.
    if bucket.contains('\0') || key.contains('\0') {
        return Err(DeleteError::InvalidKey);
    }
    let key_bytes = object_key(bucket, key);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| DeleteError::Meta("no shard for the object key (map empty?)".into()))?;

    // (1) Linearizable existence read (T9 GET pattern: ReadIndex confirms
    // leadership via a quorum round trip at the leader). The value itself
    // is not used — whether the row is there decides `true`/`false`.
    // Follower (Task 11): structured — the public layer forwards.
    let handle = deps.meta.pinned_handle(gid).await.ok_or_else(|| {
        DeleteError::Meta(format!("meta group {gid:?} is not replicated locally"))
    })?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| match e.forward_to_leader() {
            Some(fwd) => DeleteError::Follower {
                key: key_bytes.clone(),
                leader: fwd.leader_id,
            },
            None => DeleteError::Meta(format!(
                "linearizable read: {e} (follower? leader-routing of the delete would be a proxy path)"
            )),
        })?;
    let present = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| DeleteError::Meta(format!("state-machine: {e}")))?
        .is_some();
    if !present {
        // Missing: no side effect, no commit.
        return Ok(false);
    }

    // (2) Register row: ONE linearizable delete commit (T5 write pattern +
    // all-applied ack — shared with put_object and the G1 register route;
    // follower -> DeleteError::Follower).
    let cmd = MetaCmd::Delete { key: key_bytes };
    match commit_register(&deps.meta, cmd).await {
        Ok(_) => {}
        Err(WriteError::Follower { key, leader, .. }) => {
            return Err(DeleteError::Follower { key, leader });
        }
        Err(WriteError::Meta(m)) => return Err(DeleteError::Meta(m)),
        Err(e) => return Err(DeleteError::Meta(e.to_string())),
    }

    // (4) Fragment + manifest chunks: NO deletion here — delegation to the
    // orphan GC (Task 7), see function doc (ledger H1: content-addressed
    // store without refcount; the register is the truth, the chunks are
    // orphans until the GC).
    Ok(true)
}

// ---------------------------------------------------------------------------
// Internal HTTP helpers (G1 via raft_client; deadline per request).
// ---------------------------------------------------------------------------

/// POSTs `bytes` under `hash` in parallel to all owners; `Ok` only if ALL r
/// answer with 200 (the store fsyncs before the answer — fsync ack,
/// design.md:49).
pub(crate) async fn replicate_to_owners(
    client: &reqwest::Client,
    ring: &RingInfo,
    hash: &[u8; 32],
    bytes: &[u8],
    owners: &[NodeId],
) -> Result<(), String> {
    let hex = crate::hash_hex(hash);
    let suffix = format!("/v1/data/chunk/{hex}?size={}", bytes.len());
    let results = join_all(owners.iter().map(|owner| {
        let client = client.clone();
        let suffix = suffix.clone();
        async move {
            let outcome = async {
                let addr = ring
                    .addr_of(*owner)
                    .ok_or_else(|| format!("node {owner}: no address in the ring"))?;
                let res = client
                    .post(format!("http://{addr}{suffix}"))
                    .timeout(REPLICA_TIMEOUT)
                    .body(bytes.to_vec())
                    .send()
                    .await
                    .map_err(|e| format!("{addr}: {e}"))?;
                if !res.status().is_success() {
                    return Err(format!("{addr}: HTTP {}", res.status()));
                }
                let body: serde_json::Value = res
                    .json()
                    .await
                    .map_err(|e| format!("{addr}: unreadable answer: {e}"))?;
                // Size echo of the T2 route: deviation = protocol drift.
                if body["size"].as_u64() != Some(bytes.len() as u64) {
                    return Err(format!("{addr}: size echo deviates"));
                }
                Ok(())
            }
            .await;
            (*owner, outcome)
        }
    }))
    .await;
    let failed: Vec<String> = results
        .iter()
        .filter(|(_, r)| r.is_err())
        .map(|(o, r)| format!("{o}: {}", r.as_ref().unwrap_err()))
        .collect();
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failed.join("; "))
    }
}

/// GETs the chunk from the first owner that answers (reported owner
/// order); verifies BLAKE3 against `expected` (integrity contract,
/// design.md:81 — a chunk that does not match the hash is never delivered).
pub(crate) async fn fetch_chunk(
    client: &reqwest::Client,
    ring: &RingInfo,
    hash: &[u8; 32],
    expected: &[u8; 32],
    owners: &[NodeId],
) -> Result<Vec<u8>, String> {
    let hex = crate::hash_hex(hash);
    let mut errors = Vec::new();
    for owner in owners {
        let Some(addr) = ring.addr_of(*owner) else {
            errors.push(format!("{owner}: no address in the ring"));
            continue;
        };
        match client
            .get(format!("http://{addr}/v1/data/chunk/{hex}"))
            .timeout(REPLICA_TIMEOUT)
            .send()
            .await
        {
            Ok(res) if res.status().is_success() => {
                let bytes = res
                    .bytes()
                    .await
                    .map_err(|e| format!("{addr}: body: {e}"))?;
                if *blake3::hash(&bytes).as_bytes() != *expected {
                    return Err(format!("{addr}: BLAKE3 mismatch on chunk {hex}"));
                }
                return Ok(bytes.to_vec());
            }
            Ok(res) => errors.push(format!("{addr}: HTTP {}", res.status())),
            Err(e) => errors.push(format!("{addr}: {e}")),
        }
    }
    Err(format!(
        "chunk {hex} unreachable on every owner: {}",
        errors.join("; ")
    ))
}

/// GETs ONE EC shard from its recorded owner (Task 4). `Ok(None)`: the
/// owner cannot deliver (no address, connection failure, non-success,
/// broken body) — the shard counts as LOST for this read (the degraded
/// path recovers it, or the read fails with TooManyLost). `Ok(Some)`: the
/// shard, BLAKE3-verified against its recorded `hash` (the storage key —
/// the shard is stored under its own hash). `Err(ReadError::Corrupt)`:
/// the shard arrived but does not match its hash — corrupt bytes are
/// never delivered.
pub(crate) async fn fetch_ec_shard(
    client: &reqwest::Client,
    ring: &RingInfo,
    hash: &[u8; 32],
    owner: NodeId,
) -> Result<Option<Vec<u8>>, ReadError> {
    let Some(addr) = ring.addr_of(owner) else {
        return Ok(None);
    };
    let hex = crate::hash_hex(hash);
    let res = match client
        .get(format!("http://{addr}/v1/data/chunk/{hex}"))
        .timeout(REPLICA_TIMEOUT)
        .send()
        .await
    {
        Ok(res) if res.status().is_success() => res,
        // Owner unreachable (or answering with an error): the shard is
        // lost for this read — availability problem, not corruption.
        Ok(_) | Err(_) => return Ok(None),
    };
    let bytes = match res.bytes().await {
        Ok(b) => b,
        Err(_) => return Ok(None),
    };
    if *blake3::hash(&bytes).as_bytes() != *hash {
        return Err(ReadError::Corrupt(format!(
            "EC shard {hex} on owner {owner}: BLAKE3 mismatch"
        )));
    }
    Ok(Some(bytes.to_vec()))
}

/// Reassembles ONE manifest entry into the full fragment bytes (Task 4 —
/// the read-pipeline unit per entry). RF entry (`ec` = None):
/// `fetch_chunk` exactly as before. EC entry: fetch every shard from its
/// recorded owner (parallel; an unreachable owner -> lost shard, a
/// wrong-hash shard -> Corrupt), then `ec::decode` — all shards present:
/// the k data shards concatenated and trimmed to `entry.len`; one shard
/// lost: XOR-recovered from the survivors (the degraded read). The
/// reassembled fragment is verified against the entry hash (the fragment
/// BLAKE3 recorded at write — integrity after decode). Range slicing
/// happens AFTER this (the EC sub-layer is inside the fragment).
pub(crate) async fn fetch_entry_fragment(
    client: &reqwest::Client,
    ring: &RingInfo,
    entry: &ManifestEntry,
) -> Result<Vec<u8>, ReadError> {
    let Some(ec) = entry.ec.as_ref() else {
        return fetch_chunk(client, ring, &entry.hash, &entry.hash, &entry.owners)
            .await
            .map_err(ReadError::ChunkUnavailable);
    };
    let fetched = join_all(ec.shards.iter().map(|s| async move {
        fetch_ec_shard(client, ring, &s.hash, s.owner).await
    }))
    .await;
    let mut shards: Vec<Option<Vec<u8>>> = Vec::with_capacity(fetched.len());
    for f in fetched {
        shards.push(f?);
    }
    let frag = crate::ec::decode(&shards, ec.k as usize, entry.len as usize).map_err(|e| {
        let lost = shards.iter().filter(|s| s.is_none()).count();
        match e {
            crate::ec::EcError::TooManyLost => ReadError::ChunkUnavailable(format!(
                "EC fragment at offset {}: {lost} of {} shard owners unreachable",
                entry.offset,
                shards.len()
            )),
            crate::ec::EcError::BadShardCount => ReadError::Corrupt(format!(
                "EC fragment at offset {}: {} shards, manifest says k={} m={}",
                entry.offset,
                shards.len(),
                ec.k,
                ec.m
            )),
        }
    })?;
    if *blake3::hash(&frag).as_bytes() != entry.hash {
        return Err(ReadError::Corrupt(format!(
            "fragment at offset {}: BLAKE3 mismatch after EC decode",
            entry.offset
        )));
    }
    Ok(frag)
}

/// Manifest fetch for the READ path (fixwave B1, pattern Task 14 §2; Task
/// 7: hint prepended): FIRST a non-authoritative HINT — recompute the
/// placement (`manifest_chunk_key` -> `place()`, r=1) against the CURRENT
/// ring and probe those owners first. The hint is deliberately NOT
/// authoritative: on membership drift between write and read (or
/// SetBucketFactor) the placement can diverge from the real carrier (ledger
/// H4) — a hint failure therefore falls back unchanged into the full probe
/// run. Fallback (fixwave B1, unchanged): content-addressed from ALL data
/// nodes of the committed membership — same strategy as
/// [`nodaric_meta::gc_chunks::fetch_manifest`] (BLAKE3-verified, first
/// carrier delivers); a surviving carrier always delivers the manifest.
/// Weight-0 members stay in the list (like `gc_chunks::data_node_addrs`:
/// they can hold old stock). No carrier -> `Err` (the caller maps to
/// 503/retryable).
pub(crate) async fn fetch_manifest_for_read(
    client: &reqwest::Client,
    ring: &RingInfo,
    manifest_hash: &[u8; 32],
) -> Result<Manifest, String> {
    let mut addrs: Vec<String> = Vec::new();
    // Non-authoritative hint (Task 7): placement recomputed against the
    // current ring. Every error (e.g. no member with weight) means: no
    // hint — the read goes directly into the full probe run (fail-open: no
    // read fails because of the hint).
    if let Ok(hint) = placement::place(&manifest_chunk_key(manifest_hash), &ring.candidates(), 1) {
        for owner in hint {
            if let Some(addr) = ring.addr_of(NodeId(owner.0)) {
                if !addr.is_empty() && !addrs.contains(&addr.to_string()) {
                    addrs.push(addr.to_string());
                }
            }
        }
    }
    // Fallback unchanged (fixwave B1): ALL members in ring order, weight-0
    // included — the hint stands in front, replaces nothing.
    for m in &ring.members {
        if !m.addr.is_empty() && !addrs.contains(&m.addr) {
            addrs.push(m.addr.clone());
        }
    }
    nodaric_meta::gc_chunks::fetch_manifest(client, &addrs, manifest_hash).await
}

/// Hex of the streamed MD5 (ETag — lowercase hex, S3 form).
pub(crate) fn md5_hex(md5: Md5) -> String {
    let out: [u8; 16] = md5.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// resolve_range table (Task-11-Minor-3): the three single forms
    /// against the object size — clamping, 416 cases, and suffix
    /// semantics.
    #[test]
    fn resolve_range_table() {
        // Without range: whole content.
        assert_eq!(resolve_range(None, 100).unwrap(), (0, 100));
        // FromTo: both ends inclusive; end past the object is clamped.
        assert_eq!(
            resolve_range(Some(ByteRange::FromTo(10, 19)), 100).unwrap(),
            (10, 20)
        );
        assert_eq!(
            resolve_range(Some(ByteRange::FromTo(10, 500)), 100).unwrap(),
            (10, 100)
        );
        // FromTo: start past the object end or reversed -> 416.
        assert!(matches!(
            resolve_range(Some(ByteRange::FromTo(100, 110)), 100),
            Err(ReadError::InvalidRange)
        ));
        assert!(matches!(
            resolve_range(Some(ByteRange::FromTo(20, 10)), 100),
            Err(ReadError::InvalidRange)
        ));
        // From: up to the end; start == size -> 416 (empty slice).
        assert_eq!(
            resolve_range(Some(ByteRange::From(10)), 100).unwrap(),
            (10, 100)
        );
        assert!(matches!(
            resolve_range(Some(ByteRange::From(100)), 100),
            Err(ReadError::InvalidRange)
        ));
        // Suffix: the last n bytes; n > size covers the whole object.
        assert_eq!(
            resolve_range(Some(ByteRange::Suffix(10)), 100).unwrap(),
            (90, 100)
        );
        assert_eq!(
            resolve_range(Some(ByteRange::Suffix(500)), 100).unwrap(),
            (0, 100)
        );
        // Suffix(0) and empty object -> 416.
        assert!(matches!(
            resolve_range(Some(ByteRange::Suffix(0)), 100),
            Err(ReadError::InvalidRange)
        ));
        assert!(matches!(
            resolve_range(Some(ByteRange::Suffix(4)), 0),
            Err(ReadError::InvalidRange)
        ));
        // Empty object without range: empty slice.
        assert_eq!(resolve_range(None, 0).unwrap(), (0, 0));
    }

    /// Manifest chunk key: canonical (same hash -> same bytes),
    /// hash-sensitive, 32 bytes (BLAKE3 digest).
    #[test]
    fn manifest_chunk_key_canonical_and_stable() {
        let h1 = [0xAB; 32];
        let k1 = manifest_chunk_key(&h1);
        assert_eq!(k1, manifest_chunk_key(&h1));
        assert_ne!(k1, manifest_chunk_key(&[0xAC; 32]));
        assert_eq!(k1.len(), 32);
    }

    /// Fragment key: per object + index, fixed-width u64-be suffix —
    /// different (bucket, key, index) yield different keys.
    #[test]
    fn fragment_chunk_key_per_object_and_injective() {
        let k0 = fragment_chunk_key("b", "p", 0);
        let k1 = fragment_chunk_key("b", "p", 1);
        assert_ne!(k0, k1, "index changes the key");
        assert_ne!(
            fragment_chunk_key("b", "p", 0),
            fragment_chunk_key("b", "q", 0),
            "object changes the key"
        );
        assert!(k0.ends_with(&0u64.to_be_bytes()), "u64-be suffix");
        // Encoding = object_key + index (T4 codec).
        assert_eq!(
            k0,
            [object_key("b", "p"), 0u64.to_be_bytes().to_vec()].concat()
        );
    }

    /// RingInfo -> candidates: token via keyspace_token (public key
    /// literally, ledger M1), tuple-field conversion (T3 handoff),
    /// weight 0 is filtered by place().
    #[test]
    fn ring_info_builds_candidates() {
        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: "127.0.0.1:1".into(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: "127.0.0.1:2".into(),
                    data_weight: 0,
                },
            ],
        };
        let c = ring.candidates();
        assert_eq!(c.len(), 2);
        assert_eq!(c[0].token, placement::keyspace_token("test", "a2V5"));
        assert_eq!(c[1].id.0, [2; 16], "tuple-field conversion");
        assert_eq!(c[1].data_weight, 0);
        assert_eq!(ring.addr_of(NodeId([1; 16])), Some("127.0.0.1:1"));
        assert_eq!(ring.addr_of(NodeId([9; 16])), None);
        // One node without weight: r=2 not satisfiable.
        assert!(placement::place(b"x", &c, 2).is_err());
        assert_eq!(
            placement::place(b"x", &c, 1).unwrap(),
            vec![placement::NodeId([1; 16])]
        );
    }

    /// MD5 hex form (S3 single part: lowercase, no quote).
    #[test]
    fn md5_hex_form() {
        let mut h = Md5::new();
        h.update(b"");
        assert_eq!(md5_hex(h), "d41d8cd98f00b204e9800998ecf8427e");
    }

    /// Fixwave B1 (drift tolerance of the manifest fetch): the read path
    /// fetches the manifest content-addressed from ALL data nodes — not
    /// from the recomputed placement owners. The carrier is deliberately
    /// NOT a placement owner (weight 0 — place() filters it out; the drift
    /// class: still a carrier at write time, now no longer choosable) and
    /// stands LAST in the member list — the first two addresses are dead
    /// ports, so the probe must not abort early. The old placement-based
    /// path would have delivered ChunkUnavailable here; the new fetch finds
    /// the manifest on the carrier.
    #[tokio::test]
    async fn manifest_fetch_finds_non_owner_carrier() {
        // Valid manifest + its hash (= register.manifest_hash).
        let manifest = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&manifest);
        let hash = *blake3::hash(&bytes).as_bytes();

        // Mock node that carries the manifest (real listener, real route).
        let app = axum::Router::new().route(
            "/v1/data/chunk/{hex}",
            axum::routing::get(move || {
                let bytes = bytes.clone();
                async move { bytes }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let carrier_addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        // Ring: two weight-5 members (addresses 127.0.0.1:1/:2 = dead
        // ports — the probe run stays short) + the carrier with weight 0.
        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: "127.0.0.1:1".into(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: "127.0.0.1:2".into(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([3; 16]),
                    public_key: "ZHJpZnQ=".into(),
                    addr: carrier_addr,
                    data_weight: 0,
                },
            ],
        };
        // Premise: the recomputed placement (r=1) never points at the
        // carrier — otherwise the test would pin nothing (no drift case).
        let owners = placement::place(&manifest_chunk_key(&hash), &ring.candidates(), 1).unwrap();
        assert_ne!(owners[0].0, [3u8; 16], "carrier is not a placement owner");

        // The fetch probes all members (also weight 0) and finds the
        // manifest on the carrier — BLAKE3-verified, strictly parsed.
        let m = fetch_manifest_for_read(&reqwest::Client::new(), &ring, &hash)
            .await
            .unwrap();
        assert_eq!(m, manifest);
    }

    /// Task 7 (hint priority): the read path probes the hint owner
    /// FIRST — the placement recomputed against the CURRENT ring (r=1)
    /// goes ahead of the member list. Every member is a real listener that
    /// delivers the manifest and records its own address: the first hit
    /// ends the probe, so EXACTLY ONE request goes to the hint owner — and
    /// it is deliberately NOT the first member (premise), so the hint
    /// shifts the order. Happy path: O(1) GETs instead of O(members).
    #[tokio::test]
    async fn manifest_fetch_hint_owner_probed_first() {
        let manifest = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&manifest);
        let hash = *blake3::hash(&bytes).as_bytes();

        // Request recording over all listeners (order = request order:
        // the probe runs sequentially).
        let recorded: std::sync::Arc<std::sync::Mutex<Vec<String>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

        // Three LIVING members, each a real listener, delivering the
        // manifest and writing down its own address.
        let mut addrs: Vec<String> = Vec::new();
        let mut serves: Vec<(tokio::net::TcpListener, axum::Router)> = Vec::new();
        for _ in 0..3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let rec = recorded.clone();
            let bytes_h = bytes.clone();
            let addr_h = addr.clone();
            let app = axum::Router::new().route(
                "/v1/data/chunk/{hex}",
                axum::routing::get(move || {
                    let bytes = bytes_h.clone();
                    let rec = rec.clone();
                    async move {
                        rec.lock().unwrap().push(addr_h);
                        bytes
                    }
                }),
            );
            addrs.push(addr);
            serves.push((listener, app));
        }
        for (listener, app) in serves {
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
        }

        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: addrs[0].clone(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: addrs[1].clone(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([3; 16]),
                    public_key: "ZHJpZnQ=".into(),
                    addr: addrs[2].clone(),
                    data_weight: 5,
                },
            ],
        };
        // Premise: the hint owner (recomputed placement, r=1) is NOT the
        // first member — otherwise the test would pin no reordering.
        let hint = placement::place(&manifest_chunk_key(&hash), &ring.candidates(), 1).unwrap();
        let hint_owner = hint[0];
        assert_ne!(
            hint_owner.0, [1u8; 16],
            "premise: hint owner must not be the first member"
        );
        let hint_addr = ring.addr_of(NodeId(hint_owner.0)).unwrap().to_string();

        let m = fetch_manifest_for_read(&reqwest::Client::new(), &ring, &hash)
            .await
            .unwrap();
        assert_eq!(m, manifest);
        // EXACTLY ONE probe, at the hint owner (first hit ends the run) —
        // happy path O(1) instead of O(members).
        assert_eq!(
            *recorded.lock().unwrap(),
            vec![hint_addr],
            "the hint owner must be probed first"
        );
    }

    /// Task 7 (fail-open): no member with data weight -> the hint
    /// computation FAILS (placement) — the read then goes directly into
    /// the full all-node fallback and finds the carrier (weight 0) anyway.
    /// No read fails because of a missing hint.
    #[tokio::test]
    async fn manifest_fetch_hint_unavailable_full_probe() {
        let manifest = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&manifest);
        let hash = *blake3::hash(&bytes).as_bytes();

        // Carrier (real listener), weight 0 — behind a dead port.
        let app = axum::Router::new().route(
            "/v1/data/chunk/{hex}",
            axum::routing::get(move || {
                let bytes = bytes.clone();
                async move { bytes }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let carrier_addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: "127.0.0.1:1".into(),
                    data_weight: 0,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: carrier_addr,
                    data_weight: 0,
                },
            ],
        };
        // Premise: without candidates with weight the hint computation
        // runs into the error — the hint is missing, the full probe run
        // stays.
        assert!(
            placement::place(&manifest_chunk_key(&hash), &ring.candidates(), 1).is_err(),
            "premise: no candidates with weight -> hint computation must fail"
        );

        let m = fetch_manifest_for_read(&reqwest::Client::new(), &ring, &hash)
            .await
            .unwrap();
        assert_eq!(m, manifest);
    }

    // -----------------------------------------------------------------------
    // Task 3 (ec-hybrid): put_object — EC(2,1) write path + RF regression
    // guard.
    //
    // Harness: mock data nodes (real listeners that record the POSTed
    // chunks and answer the applied report of the meta ack) + a
    // single-node MetaService (nodaric-meta service.rs test pattern:
    // sync_from with a shard of own node — a real group, a real register
    // commit). The pipeline talks to the ring via HTTP, so the mock
    // listeners ARE the chunk store for these tests.
    // -----------------------------------------------------------------------

    use nodaric_config::{PeerWire, ShardMap, ShardWire};
    use nodaric_meta::{parse_manifest, GroupId};

    /// Hex form of a test NodeId (the applied report of the mock carries
    /// it — NodeId serde is a 32-digit hex string).
    fn node_hex(n: u8) -> String {
        NodeId([n; 16]).to_string()
    }

    /// Mock data node: records every POSTed chunk (storage hex -> bytes)
    /// and answers the all-applied ack of the meta commit.
    struct MockNode {
        addr: String,
        chunks: std::sync::Arc<
            std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>,
        >>,
    }

    impl MockNode {
        async fn start(applied_node_hex: &str) -> Self {
            let applied_node_hex = applied_node_hex.to_string();
            let chunks: std::sync::Arc<
                std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>,
            > = std::sync::Arc::default();
            let rec = chunks.clone();
            let rec_get = chunks.clone();
            let app = axum::Router::new()
                .route(
                    "/v1/data/chunk/{hex}",
                    axum::routing::post(
                        move |axum::extract::Path(hex): axum::extract::Path<String>,
                              body: axum::body::Bytes| {
                            let rec = rec.clone();
                            async move {
                                let size = body.len();
                                rec.lock().unwrap().insert(hex, body.to_vec());
                                axum::Json(serde_json::json!({ "size": size }))
                            }
                        },
                    )
                    // Task 4 (read tests): GET delivers the stored chunk
                    // (404 when absent) — the read path fetches via this
                    // route.
                    .get(move |axum::extract::Path(hex): axum::extract::Path<String>| {
                        let rec = rec_get.clone();
                        async move {
                            match rec.lock().unwrap().get(&hex) {
                                Some(bytes) => (axum::http::StatusCode::OK, bytes.clone()),
                                None => (axum::http::StatusCode::NOT_FOUND, Vec::new()),
                            }
                        }
                    }),
                )
                .route(
                    "/raft/{group}/applied",
                    axum::routing::get(move || {
                        let hex = applied_node_hex.clone();
                        async move {
                            axum::Json(serde_json::json!({
                                "node": hex,
                                "applied_index": u64::MAX,
                            }))
                        }
                    }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            Self { addr, chunks }
        }

        /// Does this node carry the chunk under the given hash?
        fn has(&self, hash: &[u8; 32]) -> bool {
            self.chunks
                .lock()
                .unwrap()
                .contains_key(&crate::hash_hex(hash))
        }
    }

    /// A bound-then-dropped port: connect fails immediately (dead node).
    async fn dead_addr() -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        drop(l);
        addr
    }

    /// Single-node meta service with one whole-keyspace shard — the
    /// service.rs test pattern (replicas [me, me, me]: the node elects
    /// itself and commits the register locally). The map member of `me`
    /// carries the mock address: the all-applied ack polls it.
    struct TestMeta {
        _dir: tempfile::TempDir,
        meta: std::sync::Arc<nodaric_meta::MetaService>,
    }

    impl TestMeta {
        async fn start(applied_addr: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store = std::sync::Arc::new(
                nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap(),
            );
            let me = NodeId([1; 16]);
            let meta = std::sync::Arc::new(nodaric_meta::MetaService::new(
                me,
                applied_addr.parse().unwrap(),
                store,
                [7u8; 32],
            ));
            let gid = GroupId(4242);
            let mut map = ShardMap::default();
            map.shards.insert(
                gid,
                ShardWire {
                    id: gid,
                    start: vec![],
                    end: vec![],
                    replicas: [me; 3],
                    epoch: 1,
                },
            );
            map.members.insert(
                me.to_string(),
                PeerWire {
                    node_id: me.to_string(),
                    public_key: "a2V5".into(),
                    addr: applied_addr.into(),
                    metadata_weight: 0,
                    data_weight: 5,
                    generation: 1,
                },
            );
            meta.sync_from(&map).await.unwrap();
            // Single-node founder: leadership after the short election.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let is_leader = loop {
                let leader = match meta.pinned_group(gid).await {
                    Some(g) => g.current_leader().await,
                    None => None,
                };
                if leader == Some(me) || std::time::Instant::now() >= deadline {
                    break leader == Some(me);
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            };
            assert!(is_leader, "single-node meta group elected no leader");
            Self { _dir: dir, meta }
        }
    }

    /// WriteDeps over the test meta + a ring of the given mock nodes
    /// (node ids [1;16], [2;16], ... in list order; the chunk store field
    /// stays unused by the pipeline — a temp dir keeps the constructor
    /// honest).
    fn deps_of(meta: &TestMeta, ring: &RingInfo) -> WriteDeps {
        WriteDeps {
            meta: meta.meta.clone(),
            data: std::sync::Arc::new(
                ChunkStore::open(&meta._dir.path().join("chunks")).unwrap(),
            ),
            ring: ring.clone(),
        }
    }

    /// RingInfo over the mock nodes (order = node ids 1, 2, 3, ...).
    fn ring_of(nodes: &[&MockNode]) -> RingInfo {
        RingInfo {
            cluster_id: "test".into(),
            members: nodes
                .iter()
                .enumerate()
                .map(|(i, n)| RingMember {
                    node_id: NodeId([(i + 1) as u8; 16]),
                    public_key: format!("pubkey-{i}"),
                    addr: n.addr.clone(),
                    data_weight: 5,
                })
                .collect(),
        }
    }

    /// The first stored chunk that parses as a manifest (the manifest
    /// chunk is the only manifest-shaped chunk of a put).
    fn stored_manifest(nodes: &[&MockNode]) -> Manifest {
        for n in nodes {
            for bytes in n.chunks.lock().unwrap().values() {
                if let Ok(m) = parse_manifest(bytes) {
                    return m;
                }
            }
        }
        panic!("no manifest chunk stored");
    }

    /// Task 3: EC(2,1) bucket — one fragment lands as 3 shards on 3
    /// distinct nodes (each shard under its own BLAKE3, on its recorded
    /// owner), the manifest entry carries the EC descriptor, the entry
    /// `hash` stays the BLAKE3 of the fragment, the raw fragment is never
    /// stored, and the manifest chunk stays replicated (factor 3).
    #[tokio::test]
    async fn ec_write_stores_three_shards() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let ring = ring_of(&[&n1, &n2, &n3]);
        let deps = deps_of(&meta, &ring);
        let content = b"hello world!"; // 12 bytes -> one fragment -> 3 shards of 6 bytes
        let res = put_object(
            &deps,
            "ecb",
            "k",
            content.as_slice(),
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");
        assert_eq!(res.size, 12);

        // Valid register: the commit ran and the row reads back.
        let reg = head_object(&deps, "ecb", "k").await.unwrap();
        assert_eq!(reg.size, 12);

        // The raw fragment is NEVER stored (EC stores shards only).
        let frag_hash = *blake3::hash(content).as_bytes();
        for n in nodes {
            assert!(!n.has(&frag_hash), "raw fragment must not be stored");
        }

        // The manifest entry carries the EC descriptor.
        let manifest = stored_manifest(&nodes);
        assert_eq!(manifest.entries.len(), 1);
        let e = &manifest.entries[0];
        assert_eq!(e.offset, 0);
        assert_eq!(e.len, 12);
        assert_eq!(e.hash, frag_hash, "fragment BLAKE3 stays the entry hash");
        let ec = e.ec.as_ref().expect("EC descriptor");
        assert_eq!((ec.k, ec.m), (2, 1));
        assert_eq!(ec.shards.len(), 3);

        // Placement (same ring/key logic as RF, r -> n = k+m): the shard
        // owners are the placed owners, in shard order.
        let placed = placement::place(&fragment_chunk_key("ecb", "k", 0), &ring.candidates(), 3)
            .unwrap();
        for (i, s) in ec.shards.iter().enumerate() {
            let shard = &crate::ec::encode(content, 2)[i];
            assert_eq!(
                s.hash,
                *blake3::hash(shard).as_bytes(),
                "shard {i}: own BLAKE3"
            );
            assert_eq!(s.owner, NodeId(placed[i].0), "shard {i}: placed owner");
            // The shard sits on exactly its recorded owner's node.
            let owner_addr = ring.addr_of(s.owner).unwrap().to_string();
            let carrier = nodes.iter().find(|n| n.addr == owner_addr).expect("ring member");
            assert!(carrier.has(&s.hash), "shard {i} stored on its owner");
        }
        // 3 distinct owners (place is disjoint) and the entry owners
        // record them (E13: fixed at placement).
        let distinct: std::collections::HashSet<NodeId> =
            ec.shards.iter().map(|s| s.owner).collect();
        assert_eq!(distinct.len(), 3, "disjoint shard owners");
        assert_eq!(
            e.owners,
            ec.shards.iter().map(|s| s.owner).collect::<Vec<_>>()
        );

        // The manifest chunk stays replicated: factor 3 (all nodes).
        let manifest_hash = *blake3::hash(&manifest_bytes(&manifest)).as_bytes();
        assert_eq!(
            nodes.iter().filter(|n| n.has(&manifest_hash)).count(),
            3,
            "manifest chunk replicated factor 3"
        );
        assert_eq!(reg.manifest_hash, manifest_hash);
    }

    /// Task 3 (Review Focus #2): empty body -> 0 fragments, no panic,
    /// valid register (manifest with 0 entries, commit applied).
    #[tokio::test]
    async fn ec_write_empty_object() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let deps = deps_of(&meta, &ring_of(&[&n1, &n2, &n3]));

        let empty: &[u8] = b"";
        let res = put_object(
            &deps,
            "ecb",
            "empty",
            empty,
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("empty EC put must not panic");
        assert_eq!(res.size, 0);

        // Valid register: the row reads back with size 0.
        let reg = head_object(&deps, "ecb", "empty").await.unwrap();
        assert_eq!(reg.size, 0);

        // No shard chunks anywhere; the only stored chunks are the
        // manifest copies (0 entries) — and they match the register.
        for n in nodes {
            let stored = n.chunks.lock().unwrap();
            assert!(!stored.is_empty(), "manifest chunk stored");
            for bytes in stored.values() {
                let m: Manifest = serde_json::from_slice(bytes).unwrap();
                assert!(m.entries.is_empty(), "0 fragments");
                assert_eq!(*blake3::hash(bytes).as_bytes(), reg.manifest_hash);
            }
        }
    }

    /// Task 3: all-confirm — one shard owner unreachable ->
    /// `ReplicaUnavailable` (503), NO register commit (object invisible),
    /// no manifest chunk. The accepted shards stay behind (abandon — the
    /// orphan GC collects them, same ruling as the RF path).
    #[tokio::test]
    async fn ec_write_all_confirm_failure_503() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let dead = dead_addr().await;
        let nodes = [&n1, &n2];
        let meta = TestMeta::start(&n1.addr).await;
        // k+m=3 owners, one of them a dead port: place() with 3 candidates
        // and n=3 always includes it (deterministic ring).
        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "pubkey-0".into(),
                    addr: n1.addr.clone(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "pubkey-1".into(),
                    addr: n2.addr.clone(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([3; 16]),
                    public_key: "pubkey-2".into(),
                    addr: dead,
                    data_weight: 5,
                },
            ],
        };
        let deps = deps_of(&meta, &ring);

        let err = put_object(
            &deps,
            "ecb",
            "k",
            b"all-confirm test content".as_slice(),
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect_err("one shard owner down -> 503");
        assert!(
            matches!(err, WriteError::ReplicaUnavailable(_)),
            "ReplicaUnavailable expected, got {err:?}"
        );

        // No partial: the register commit did NOT run — the object is
        // invisible (404 semantics).
        assert!(matches!(
            head_object(&deps, "ecb", "k").await,
            Err(ReadError::NotFound(_))
        ));
        // The manifest chunk was never placed (the write failed before
        // step 4): no manifest-shaped chunk on the live nodes.
        for n in nodes {
            assert!(
                !n.chunks
                    .lock()
                    .unwrap()
                    .values()
                    .any(|b| parse_manifest(b).is_ok()),
                "no manifest chunk after a failed EC write"
            );
        }
    }

    /// Task 3 (regression guard): `Replication { factor: 3 }` bucket —
    /// the existing behavior is unchanged: the fragment (BLAKE3 of the
    /// whole fragment) on the 3 placed owners, the manifest entry WITHOUT
    /// `.ec`, the manifest chunk replicated 3-fold, register committed.
    #[tokio::test]
    async fn rf_write_unchanged() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let deps = deps_of(&meta, &ring_of(&[&n1, &n2, &n3]));

        let content = b"hello world!";
        let res = put_object(
            &deps,
            "rfb",
            "k",
            content.as_slice(),
            None,
            BucketProtection::Replication { factor: 3 },
        )
        .await
        .expect("RF put");
        assert_eq!(res.size, 12);
        let reg = head_object(&deps, "rfb", "k").await.unwrap();
        assert_eq!(reg.size, 12);

        // The fragment chunk sits on all 3 placed owners.
        let frag_hash = *blake3::hash(content).as_bytes();
        let placed = placement::place(&fragment_chunk_key("rfb", "k", 0), &deps.ring.candidates(), 3)
            .unwrap();
        for o in &placed {
            let addr = deps.ring.addr_of(NodeId(o.0)).unwrap().to_string();
            let carrier = nodes.iter().find(|n| n.addr == addr).expect("ring member");
            assert!(carrier.has(&frag_hash), "fragment on owner {o:?}");
        }

        // The manifest entry: no EC descriptor, placed owners, fragment hash.
        let manifest = stored_manifest(&nodes);
        let e = &manifest.entries[0];
        assert_eq!(e.hash, frag_hash);
        assert_eq!(e.ec, None, "RF entry stays plain");
        assert_eq!(
            e.owners,
            placed.iter().map(|o| NodeId(o.0)).collect::<Vec<_>>()
        );

        // The manifest chunk stays replicated (factor = the bucket factor).
        let manifest_hash = *blake3::hash(&manifest_bytes(&manifest)).as_bytes();
        assert_eq!(
            nodes.iter().filter(|n| n.has(&manifest_hash)).count(),
            3,
            "manifest chunk replicated factor 3"
        );
        assert_eq!(reg.manifest_hash, manifest_hash);
    }

    // -----------------------------------------------------------------------
    // Task 4 (ec-hybrid): read path — get_object_stream reads EC(2,1)
    // objects: healthy (shards -> fragment), degraded (one shard owner down
    // -> XOR decode), range (slice after reassembly), integrity (corrupt
    // shard -> ReadError::Corrupt). RF regression: the existing read tests
    // stay green (fetch_chunk path untouched).
    // -----------------------------------------------------------------------

    /// Task 4: EC(2,1) object — get_object_stream reassembles the fragment
    /// from the k+m shards and returns the original bytes.
    #[tokio::test]
    async fn ec_read_roundtrip() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let meta = TestMeta::start(&n1.addr).await;
        let deps = deps_of(&meta, &ring_of(&[&n1, &n2, &n3]));
        let content = b"hello world!";
        put_object(
            &deps,
            "ecb",
            "k",
            content.as_slice(),
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        // Stream read: register -> manifest -> shard fetch -> fragment.
        let reg = head_object(&deps, "ecb", "k").await.unwrap();
        let stream = get_object_stream(&deps, reg, None).await.unwrap();
        let mut bytes = Vec::new();
        let mut chunks = stream.chunks;
        while let Some(chunk) = chunks.next().await {
            bytes.extend_from_slice(&chunk.expect("read chunk"));
        }
        assert_eq!(bytes, content.to_vec());
    }

    /// Task 4: degraded read — the owner of a DATA shard is unreachable
    /// (its ring address is a dead port: connection refused): the read
    /// still returns the original bytes (ec::decode XOR-recovers the lost
    /// shard from the survivors).
    #[tokio::test]
    async fn ec_read_degraded_one_owner_down() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let ring = ring_of(&[&n1, &n2, &n3]);
        let deps = deps_of(&meta, &ring);
        let content = b"hello world!";
        put_object(
            &deps,
            "ecb",
            "k",
            content.as_slice(),
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        // The owner of data shard 0 goes down: in the READ ring its address
        // is a dead port — the shard fetch cannot deliver (the manifest
        // chunk stays reachable: replicated factor 3 on the live nodes).
        let manifest = stored_manifest(&nodes);
        let dead_owner = manifest.entries[0].ec.as_ref().unwrap().shards[0].owner;
        let dead = dead_addr().await;
        let mut members = ring.members.clone();
        for m in &mut members {
            if m.node_id == dead_owner {
                m.addr = dead.clone();
            }
        }
        let read_deps = deps_of(
            &meta,
            &RingInfo {
                cluster_id: "test".into(),
                members,
            },
        );
        let data = get_object(&read_deps, "ecb", "k", None)
            .await
            .expect("degraded read with one shard owner down");
        assert_eq!(data.bytes, content.to_vec());
    }

    /// Task 4 (Review Focus #5): range GET — the EC sub-layer is INSIDE the
    /// fragment: the whole fragment is reassembled, then the existing
    /// per-fragment slice applies. A 30-byte fragment encodes to 15-byte
    /// shards; the range [10,24] spans the shard 0/1 boundary.
    #[tokio::test]
    async fn ec_read_range() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let meta = TestMeta::start(&n1.addr).await;
        let deps = deps_of(&meta, &ring_of(&[&n1, &n2, &n3]));
        let content: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUV"; // 30 bytes
        put_object(
            &deps,
            "ecb",
            "k",
            content,
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        let data = get_object(&deps, "ecb", "k", Some(ByteRange::FromTo(10, 24)))
            .await
            .expect("range read");
        assert_eq!(data.bytes, content[10..25].to_vec());
        assert_eq!(data.range, Some((10, 24)), "inclusive Content-Range ends");
    }

    /// Task 4: integrity — a shard's stored bytes are corrupted: the shard
    /// BLAKE3 check rejects it (ReadError::Corrupt). Corrupt bytes are
    /// never delivered, not even via decode.
    #[tokio::test]
    async fn ec_read_integrity() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let ring = ring_of(&[&n1, &n2, &n3]);
        let deps = deps_of(&meta, &ring);
        let content = b"hello world!";
        put_object(
            &deps,
            "ecb",
            "k",
            content.as_slice(),
            None,
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC put");

        // Corrupt the stored bytes of data shard 0 on its owner.
        let manifest = stored_manifest(&nodes);
        let s0 = &manifest.entries[0].ec.as_ref().unwrap().shards[0];
        let owner_addr = ring.addr_of(s0.owner).unwrap().to_string();
        let carrier = nodes
            .iter()
            .find(|n| n.addr == owner_addr)
            .expect("ring member");
        carrier
            .chunks
            .lock()
            .unwrap()
            .insert(crate::hash_hex(&s0.hash), b"corrupted!!".to_vec());

        let err = get_object(&deps, "ecb", "k", None)
            .await
            .expect_err("corrupt shard must fail the read");
        assert!(
            matches!(err, ReadError::Corrupt(_)),
            "ReadError::Corrupt expected, got {err:?}"
        );
    }
}
