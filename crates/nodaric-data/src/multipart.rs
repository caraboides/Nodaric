//! Multipart upload pipeline (Plan 3, Task 12): CreateMultipartUpload /
//! UploadPart / ListParts / CompleteMultipartUpload / AbortMultipartUpload.
//!
//! The session row (codec in `nodaric_meta::uploads`, key `!uploads/...`)
//! is the register of the running session until the object register commit
//! of Complete — after that the object register is the truth and the row
//! is gone (surviving residues are collected by the sweeper in `gc_chunks`).
//!
//! **UploadPart** reuses the fragment machinery from Task 5: a part is ONE
//! fragment <= 16 MiB (`PART_MAX_SIZE` == `FRAGMENT_SIZE`) — BLAKE3 +
//! MD5 (part ETag; the multipart rule needs both). Storage branches on the
//! bucket data protection (ec-hybrid plan, Task 9 — the `protection`
//! parameter, ledger H2 lineage): `Replication { factor }` places + r-fold
//! replicates the part chunk with fsync ack (unchanged); `Erasure { k, m }`
//! EC-encodes the part into k+m shards, every shard on its own node under
//! its own BLAKE3 (all-confirm), recorded on `PartMeta.ec` — the raw part
//! bytes are never stored. The part chunk stays a normal content chunk (T2
//! store); its placement key is per (object, session, part number).
//!
//! **CompleteMultipartUpload** does NOT stream anew: the session count
//! delivers part hashes/owners/MD5s — the manifest is built from the parts
//! (offset accumulated, sorted by part_number; EC parts carry their
//! descriptor onto the manifest entry, the entry `hash` stays the part
//! BLAKE3), the manifest chunk is replicated (RF factor; EC buckets: 3 —
//! cluster metadata default, design-ec-hybrid.md:104), ONE `client_write`
//! commits the register (ETag = `md5(concat of the part MD5s)-N` — S3 rule;
//! the part MD5s are over the PART bytes, not the shards). Every part is
//! fetched from the owners beforehand and BLAKE3-verified (the chosen
//! variant "check hash against chunk store" — a partial upload whose chunk
//! vanished in the meantime fails here instead of committing a silent
//! corrupt object; EC parts verify through the shard fetch + decode).
//!
//! **Part size rule (S3):** non-final parts must be >= 5 MiB
//! (`PART_MIN_SIZE`), the last may be arbitrarily small (even 0 bytes) —
//! checked at Complete (S3 semantics: `EntityTooSmall` comes from Complete,
//! not from UploadPart). A 0-byte part produces no chunk and carries no
//! manifest entry (it has no bytes) — but it counts for the ETag divisor N
//! (S3 counts all parts of the session).
//!
//! **Idempotence (documented choice):** Complete after success (row gone,
//! register there) returns the register result (idempotent-success instead
//! of an S3 error — friendlier for clients that lost the commit ACK). A
//! replay of an open session (row still there, e.g. because the row
//! deleter failed after the register commit) runs through again and commits
//! the register again — idempotent in the RESULT (same register
//! content/ETag), NOT in the bytes: `register_bytes` carries
//! `mtime_ms = now`, which deviates from the first commit on every replay.
//!
//! **Follower:** like `put_object` (Task 11) the library stays local —
//! linearizable reads (ReadIndex) work on the follower too; a commit on a
//! follower answers with `UploadError::Follower` (row + already computed
//! result are ready) and the public layer forwards the row(s) exactly once
//! to the G1 register route of the leader.
//!
//! **Abort:** deletes ONLY the session row — the part chunks are left as
//! orphans and collected by the orphan GC (Task 7) (reference scan + grace
//! + `max_age_ms`). Reason (ledger H1, like `delete_object` in `write`):
//! the store is content-addressed — identical content of different objects
//! shares the same chunk file, the only safe chunk deleter is the
//! reference-checked GC. After the row deleter the session no longer counts
//! as a reference (the scan sees only live rows), the parts fall as orphans
//! in phase 2. This also closes the race of the old path (chunk DELETE
//! BEFORE the row deleter: a concurrent Complete that read the row as open
//! would have committed a register on deleted chunks). The spec form ("frees
//! part chunks" and 24h sweeper) is thus fulfilled: the GC reclaim is the
//! release, the anti-goal only forbids PERMANENT residue.

use std::time::{SystemTime, UNIX_EPOCH};

use futures::{future::join_all, AsyncRead, AsyncReadExt};
use md5::{Digest, Md5};
use nodaric_config::BucketProtection;
use nodaric_meta::object::{EcDescriptor, ShardRef};
use nodaric_meta::{
    manifest_bytes, object_key, parse_session, register_bytes, session_bytes, session_key,
    Manifest, ManifestEntry, MetaCmd, NodeId, ObjectRegister, PartMeta, SessionPhase, SessionRow,
};
use openraft::{LinearizerOption, ReadPolicy};

use crate::placement;
use crate::write::{
    self, commit_register, fetch_chunk, manifest_chunk_key, md5_hex, replicate_to_owners,
    WriteDeps, WriteError, DEFAULT_REPLICATION, FRAGMENT_SIZE,
};

/// Part size upper bound: 16 MiB — a part is ONE fragment (the Task-5
/// pipeline streams in exactly this width; a larger part would be a
/// multi-fragment chunk and break the session schema).
pub const PART_MAX_SIZE: usize = FRAGMENT_SIZE;

/// Part size lower bound for NON-final parts (S3 rule): 5 MiB.
/// The last part may be arbitrarily small (even 0 bytes).
pub const PART_MIN_SIZE: u64 = 5 * 1024 * 1024;

/// Part number range (S3 spec): 1..=10000.
pub const PART_NUMBER_MIN: u32 = 1;
pub const PART_NUMBER_MAX: u32 = 10000;

/// A part specification from the Complete request (S3 wire: PartNumber +
/// ETag; the S3 layer parses the XML and strips the quotes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartRequest {
    pub part_number: u32,
    pub etag: String,
}

/// Result of a valid `complete_upload`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteResult {
    /// Multipart ETag: `md5(concat of the part MD5s)-N` (S3 rule).
    pub etag: String,
    /// Total size in bytes (sum of the part lengths).
    pub size: u64,
    /// Raft log index of the register commit (0 = idempotence path/forward).
    pub version: u64,
    /// Creation time of the register entry in ms since the epoch.
    pub mtime_ms: u64,
}

/// Result of an `abort_upload`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortOutcome {
    /// Row was open: row deleted (part chunks are left as orphans — the
    /// orphan GC collects them reference-checked, ledger H1).
    Aborted,
    /// Row was missing or was a completed/aborted residue: nothing to
    /// abort (S3 layer: 404 NoSuchUpload).
    Gone,
}

/// What a follower forward should deliver back (the library has already
/// computed the result before the commit ran).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FollowerResult {
    /// CreateMultipartUpload: row committed, nothing to answer but OK.
    Created,
    /// UploadPart: the part ETag (MD5 hex) of the session row.
    PartUploaded(String),
    /// CompleteMultipartUpload: the computed register result.
    Complete(CompleteResult),
    /// AbortMultipartUpload: the session was open (204).
    Aborted,
}

/// Errors of the multipart pipeline.
#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// NUL in bucket/key or junk in the uploadId (T9 rule + key form —
    /// the public edge rejects such input with 400).
    #[error("bucket, key and uploadId must not contain NUL/'/' junk")]
    InvalidKey,

    /// Read error on the body stream.
    #[error("body-stream: {0}")]
    Body(#[source] std::io::Error),

    /// Placement not possible (too few nodes with data weight).
    #[error("placement: {0}")]
    Placement(#[source] placement::PlacementError),

    /// One of the r replicas failed/timed out (503 semantics: no partial
    /// success; stored part chunks stay — abandon, orphan GC Task 7).
    #[error("replica unreachable: {0}")]
    ReplicaUnavailable(String),

    /// Meta plane: no shard, no local group, Raft error or ack abort. A
    /// failed attempt CAN be committed (retry note in the message; replays
    /// are idempotent).
    #[error("meta: {0}")]
    Meta(String),

    /// The session does not exist (or is completed/aborted — S3-404
    /// semantics NoSuchUpload).
    #[error("upload session does not exist (or is no longer open)")]
    NoSuchUpload,

    /// Part larger than `PART_MAX_SIZE` (16 MiB — a part = one fragment).
    #[error("part larger than {max} bytes", max = PART_MAX_SIZE)]
    EntityTooLarge,

    /// Non-final part below `PART_MIN_SIZE` (5 MiB — S3 rule, checked at
    /// Complete).
    #[error("non-final part below {min} bytes", min = PART_MIN_SIZE)]
    EntityTooSmall,

    /// Mismatching part specification in the Complete request (number/
    /// ETag/order/count deviate from the session).
    #[error("invalid part specification: {0}")]
    InvalidPart(String),

    /// Bytes deviate from the schema/hash (corruption or foreign data).
    #[error("corrupt: {0}")]
    Corrupt(String),

    /// Commit on a FOLLOWER (pre-read or commit — ForwardToLeader: rejected
    /// BEFORE the append, nothing committed). The public layer forwards the
    /// row(s) exactly once to the G1 register route of the leader; `result`
    /// carries the already computed result.
    #[error("meta: follower (leader {leader:?}); row ready to forward")]
    Follower {
        key: Vec<u8>,
        value: Vec<u8>,
        leader: Option<NodeId>,
        result: FollowerResult,
    },
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Now as milliseconds since the epoch (like in the write pipeline).
fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Edge validation: bucket/key NUL-free (T9 rule), uploadId not empty,
/// no NUL, no '/' (key segment separator — otherwise the session keys
/// blur).
fn validate(bucket: &str, key: &str, upload_id: &str) -> Result<(), UploadError> {
    if bucket.contains('\0') || key.contains('\0') {
        return Err(UploadError::InvalidKey);
    }
    if upload_id.is_empty() || upload_id.contains('\0') || upload_id.contains('/') {
        return Err(UploadError::InvalidKey);
    }
    Ok(())
}

/// Linearizable session read (T9 GET pattern like `head_object`: ReadIndex
/// confirms the leadership; the ReadIndex read works on a follower too).
/// `None` = row missing.
/// Read the session row linearizably (ReadIndex) — `None` = row missing.
///
/// pub since Task 13: the node side reads the row BEFORE the multipart
/// operations (UploadPart/Complete/Abort/ListParts) and forwards it on a
/// meta follower once to the leader (G1 register route — the session row
/// is a register row). A follower failure comes back as `UploadError::Meta`
/// (the library stays local — house rule).
pub async fn read_session(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<Option<SessionRow>, UploadError> {
    let key_bytes = session_key(bucket, key, upload_id);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| UploadError::Meta("no shard for the session key".into()))?;
    let handle = deps.meta.pinned_handle(gid).await.ok_or_else(|| {
        UploadError::Meta(format!("meta group {gid:?} is not replicated locally"))
    })?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| {
            UploadError::Meta(format!(
                "linearizable read: {e} (follower? leader-routing of the reads would be a proxy path)"
            ))
        })?;
    let value = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| UploadError::Meta(format!("state-machine: {e}")))?;
    match value {
        None => Ok(None),
        Some(v) => parse_session(&v.value)
            .map(Some)
            .map_err(|e| UploadError::Corrupt(format!("session row: {e}"))),
    }
}

/// Placement key of a part chunk: session key + `/part/` +
/// u64-be(part number) — per (object, session, part), like `fragment_chunk_key`
/// per (object, index). NOT the storage key (that is the content hash).
fn part_chunk_key(bucket: &str, key: &str, upload_id: &str, part_number: u32) -> Vec<u8> {
    let mut out = session_key(bucket, key, upload_id);
    out.extend_from_slice(b"/part/");
    out.extend_from_slice(&part_number.to_be_bytes());
    out
}

/// Recompute the offsets of the part set: sorted by part_number,
/// cumulatively upward. Called on every session update — the offset field
/// thus always carries the state of the current part set (parts can arrive
/// out of order; the final offset is already in the row).
fn recompute_offsets(parts: &mut [PartMeta]) {
    parts.sort_by_key(|p| p.part_number);
    let mut offset = 0u64;
    for p in parts.iter_mut() {
        p.offset = offset;
        offset += p.len;
    }
}

/// MD5 hex of a 16-byte digest line (part ETag / multipart rule).
fn md5_digest_hex(md5: &[u8; 16]) -> String {
    md5.iter().map(|b| format!("{b:02x}")).collect()
}

/// Idempotence path of Complete: the session row is gone (or completed)
/// — the register is the truth. If a register exists, the object is there
/// and the Complete result is its ETag/its size (documented choice:
/// idempotent-success). If the register is also missing: NoSuchUpload.
async fn idempotent_result(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<CompleteResult, UploadError> {
    match write::head_object(deps, bucket, key).await {
        Ok(register) => Ok(CompleteResult {
            etag: register.etag,
            size: register.size,
            version: 0,
            mtime_ms: register.mtime_ms,
        }),
        Err(write::ReadError::NotFound(_)) => Err(UploadError::NoSuchUpload),
        Err(e) => Err(UploadError::Meta(e.to_string())),
    }
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

/// CreateMultipartUpload: the open session row (no part, created_at =
/// now) via `client_write` — internal path, NOT the public meta route
/// (which blocks `!` prefixes; Task-4 review).
pub async fn create_upload(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<(), UploadError> {
    validate(bucket, key, upload_id)?;
    let row = SessionRow {
        phase: SessionPhase::Open,
        created_at_ms: now_epoch_ms(),
        parts: vec![],
    };
    let cmd = MetaCmd::Put {
        key: session_key(bucket, key, upload_id),
        value: session_bytes(&row),
    };
    match commit_register(&deps.meta, cmd).await {
        Ok(_) => Ok(()),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::Created,
        }),
        Err(e) => Err(UploadError::Meta(e.to_string())),
    }
}

/// UploadPart: a part <= 16 MiB as ONE fragment (BLAKE3 + MD5), stored per
/// the bucket data protection (RF: r-fold replication with fsync ack; EC:
/// k+m shards, all-confirm — see `stage_part`), then update the session row
/// (same part number overwrites — S3 semantics; offsets recomputed).
/// `protection`: the bucket data protection (ec-hybrid plan, Task 9 —
/// replaces the old `replication` FACTOR, ledger H2 lineage).
pub async fn upload_part(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    body: impl AsyncRead + Unpin,
    protection: BucketProtection,
) -> Result<PartMeta, UploadError> {
    validate(bucket, key, upload_id)?;
    if !(PART_NUMBER_MIN..=PART_NUMBER_MAX).contains(&part_number) {
        return Err(UploadError::InvalidPart(format!(
            "partNumber {part_number} outside {}..={}",
            PART_NUMBER_MIN, PART_NUMBER_MAX
        )));
    }
    let mut row = match read_session(deps, bucket, key, upload_id).await? {
        None => return Err(UploadError::NoSuchUpload),
        Some(r) => r,
    };
    if row.phase != SessionPhase::Open {
        return Err(UploadError::NoSuchUpload);
    }
    let part = stage_part(deps, bucket, key, upload_id, part_number, body, protection).await?;
    apply_part_to_session(&mut row, &part);
    let cmd = MetaCmd::Put {
        key: session_key(bucket, key, upload_id),
        value: session_bytes(&row),
    };
    match commit_register(&deps.meta, cmd).await {
        Ok(_) => Ok(part),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::PartUploaded(md5_digest_hex(&part.md5)),
        }),
        Err(e) => Err(UploadError::Meta(e.to_string())),
    }
}

/// Body staging of a part (Task 13): read the body (<= 16 MiB),
/// BLAKE3/MD5, then store per the bucket data protection — WITHOUT session
/// row commit.
///
/// Why separate: aws-cli uploads parts IN PARALLEL (s3transfer). The old
/// path (read the row -> chunk -> commit the whole row) was a loose
/// read-modify-write: two parallel parts read the same row, the last
/// commit won — updates were lost. The node therefore calls only the
/// staging here and commits the row afterwards atomically AT the leader
/// (`apply_part_to_session` under leader mutex, route
/// `/v1/object/session-part`).
///
/// `protection` (ec-hybrid plan, Task 9 — replaces the old `replication`
/// FACTOR, ledger H2 lineage): `Replication { factor }` — placement +
/// r-fold replication of the part chunk (unchanged); `Erasure { k, m }` —
/// the part is EC-encoded into k+m shards (same logic as `put_object`,
/// Task 3): every shard on its own node under its own BLAKE3, ALL k+m must
/// fsync-ack (all-confirm), else `ReplicaUnavailable` (no partial — the
/// stored shards stay: abandon, orphan GC ruling); the descriptor lands on
/// `PartMeta.ec`, the raw part bytes are never stored.
pub async fn stage_part(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    mut body: impl AsyncRead + Unpin,
    protection: BucketProtection,
) -> Result<PartMeta, UploadError> {
    validate(bucket, key, upload_id)?;
    if !(PART_NUMBER_MIN..=PART_NUMBER_MAX).contains(&part_number) {
        return Err(UploadError::InvalidPart(format!(
            "partNumber {part_number} outside {}..={}",
            PART_NUMBER_MIN, PART_NUMBER_MAX
        )));
    }
    // Read the body with an upper bound: > 16 MiB -> EntityTooLarge (one
    // part = one fragment; above that the session schema breaks).
    let mut buf = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        let n = body.read(&mut chunk).await.map_err(UploadError::Body)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > PART_MAX_SIZE {
            return Err(UploadError::EntityTooLarge);
        }
    }

    // BLAKE3 (chunk store) + MD5 (part ETag / multipart rule — over the
    // PART bytes, never the shards).
    let mut md5 = Md5::new();
    md5.update(&buf);
    let md5_bytes: [u8; 16] = md5.finalize().into();
    let mut hasher = blake3::Hasher::new();
    hasher.update(&buf);
    let hash = *hasher.finalize().as_bytes();

    // Placement + storage — the branch is the bucket data protection
    // (ec-hybrid plan, Task 9). Empty part: no chunk, no descriptor.
    let mut owners: Vec<NodeId> = Vec::new();
    let mut ec: Option<EcDescriptor> = None;
    if !buf.is_empty() {
        let pkey = part_chunk_key(bucket, key, upload_id, part_number);
        match &protection {
            BucketProtection::Replication { factor } => {
                // Placement + r-fold replication (unchanged, ledger H2).
                owners = placement::place(&pkey, &deps.ring.candidates(), *factor as usize)
                    .map_err(UploadError::Placement)?
                    .into_iter()
                    .map(|o| NodeId(o.0))
                    .collect();
                let client = deps.meta.raft_client();
                if let Err(e) =
                    replicate_to_owners(client, &deps.ring, &hash, &buf, &owners).await
                {
                    // Controller ruling (Task 5): abandon instead of DELETE — the
                    // orphan GC (Task 7) collects unreferenced part chunks.
                    return Err(UploadError::ReplicaUnavailable(format!(
                        "part {part_number}: {e}"
                    )));
                }
            }
            BucketProtection::Erasure { k, m } => {
                // The EC shard group: k+m disjoint nodes for the part
                // (same ring/key logic as RF, r -> n —
                // design-ec-hybrid.md:100).
                let n = (*k + *m) as usize;
                owners = placement::place(&pkey, &deps.ring.candidates(), n)
                    .map_err(UploadError::Placement)?
                    .into_iter()
                    .map(|o| NodeId(o.0))
                    .collect();

                // Encode: k data shards + m parity shards (m=1: XOR
                // single parity). Each shard is stored under its OWN
                // BLAKE3 on its own owner — ALL k+m must fsync-ack
                // (all-confirm, design-ec-hybrid.md:102); any failure ->
                // ReplicaUnavailable, no partial (the stored shards stay:
                // abandon — the orphan GC ruling above).
                let shards = crate::ec::encode(&buf, *k as usize);
                let shard_hashes: Vec<[u8; 32]> =
                    shards.iter().map(|s| *blake3::hash(s).as_bytes()).collect();
                let client = deps.meta.raft_client();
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
                    return Err(UploadError::ReplicaUnavailable(format!(
                        "part {part_number}: {} of {} shards failed: {}",
                        failed.len(),
                        shard_hashes.len(),
                        failed.join("; ")
                    )));
                }
                // E13: the shard owners are recorded at placement (in
                // shard order); the part BLAKE3 (`hash`) stays the ETag/
                // manifest basis — the raw part is NOT stored.
                ec = Some(EcDescriptor {
                    k: *k,
                    m: *m,
                    shards: shard_hashes
                        .iter()
                        .zip(&owners)
                        .map(|(hash, owner)| ShardRef {
                            hash: *hash,
                            owner: *owner,
                        })
                        .collect(),
                });
            }
        }
    }

    let len = buf.len() as u64;
    Ok(PartMeta {
        part_number,
        offset: 0,
        len,
        hash,
        md5: md5_bytes,
        size: len,
        owners,
        ec,
    })
}

/// Insert a part into the session row: same part number overwrites
/// (S3), otherwise append; recompute offsets. Shared between the pipeline
/// (`upload_part`) and the leader route `/v1/object/session-part`
/// (Task 13 — atomic merge of parallel parts).
pub fn apply_part_to_session(row: &mut SessionRow, part: &PartMeta) {
    match row
        .parts
        .iter_mut()
        .find(|p| p.part_number == part.part_number)
    {
        Some(slot) => *slot = part.clone(),
        None => row.parts.push(part.clone()),
    }
    recompute_offsets(&mut row.parts);
}

/// ListParts: the session row (only open — missing/aborted/completed ->
/// NoSuchUpload, S3 semantics). The parts are sorted (recompute_offsets
/// sorts on every update; here additionally a defensive sort for the
/// answer).
pub async fn list_parts(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<SessionRow, UploadError> {
    validate(bucket, key, upload_id)?;
    let row = match read_session(deps, bucket, key, upload_id).await? {
        None => return Err(UploadError::NoSuchUpload),
        Some(r) => r,
    };
    list_parts_with_session(row)
}

/// Like `list_parts`, but with an already-read session row (Task 13 —
/// read forwarding; synchronous, no further reads).
pub fn list_parts_with_session(row: SessionRow) -> Result<SessionRow, UploadError> {
    if row.phase != SessionPhase::Open {
        return Err(UploadError::NoSuchUpload);
    }
    let mut row = row;
    row.parts.sort_by_key(|p| p.part_number);
    Ok(row)
}

/// Check the Complete request against the session: not empty, part_number
/// strictly ascending, count + numbers + ETags exactly like the session
/// (ETag comparison case-insensitive against the stored part MD5).
fn validate_complete_request(row: &SessionRow, parts: &[PartRequest]) -> Result<(), UploadError> {
    if parts.is_empty() {
        return Err(UploadError::InvalidPart(
            "empty part list (at least one part)".into(),
        ));
    }
    for w in parts.windows(2) {
        if w[0].part_number >= w[1].part_number {
            return Err(UploadError::InvalidPart(
                "part numbers not strictly ascending".into(),
            ));
        }
    }
    if parts.len() != row.parts.len() {
        return Err(UploadError::InvalidPart(format!(
            "part count {} != session {}",
            parts.len(),
            row.parts.len()
        )));
    }
    for (req, meta) in parts.iter().zip(row.parts.iter()) {
        if req.part_number != meta.part_number {
            return Err(UploadError::InvalidPart(format!(
                "part {} missing from the session",
                req.part_number
            )));
        }
        if !req.etag.eq_ignore_ascii_case(&md5_digest_hex(&meta.md5)) {
            return Err(UploadError::InvalidPart(format!(
                "etag of part {} does not match the session",
                req.part_number
            )));
        }
    }
    Ok(())
}

/// Fetch the part bytes for the Complete verification. RF part: the part
/// chunk under the part BLAKE3 (unchanged). EC part (Task 9): the raw part
/// chunk does not exist — reassemble from the k+m shards via the read-path
/// entry fetch (Task 4: shard fetch + `ec::decode`, a lost shard is
/// XOR-recovered from the survivors), verified against the part BLAKE3
/// after decode. A BLAKE3 deviant is corruption (`Corrupt`, 500);
/// unreachability stays retryable (`ReplicaUnavailable`, 503).
async fn fetch_part_chunk(deps: &WriteDeps, part: &PartMeta) -> Result<Vec<u8>, UploadError> {
    if part.len == 0 {
        return Ok(Vec::new()); // Empty part: no chunk.
    }
    let client = deps.meta.raft_client();
    if let Some(ec) = part.ec.as_ref() {
        // EC part: the shards are the stored bytes — reassemble exactly
        // like the read path does (same descriptor, same owners).
        let entry = ManifestEntry {
            offset: part.offset,
            len: part.len,
            hash: part.hash,
            owners: part.owners.clone(),
            ec: Some(ec.clone()),
        };
        return match write::fetch_entry_fragment(client, &deps.ring, &entry).await {
            Ok(bytes) => Ok(bytes),
            Err(write::ReadError::Corrupt(e)) => {
                Err(UploadError::Corrupt(format!("part {}: {e}", part.part_number)))
            }
            Err(e) => Err(UploadError::ReplicaUnavailable(format!(
                "part {}: {e}",
                part.part_number
            ))),
        };
    }
    match fetch_chunk(client, &deps.ring, &part.hash, &part.hash, &part.owners).await {
        Ok(bytes) => Ok(bytes),
        Err(e) => {
            let detail = format!("part {}: {e}", part.part_number);
            if e.contains("BLAKE3") {
                Err(UploadError::Corrupt(detail))
            } else {
                Err(UploadError::ReplicaUnavailable(detail))
            }
        }
    }
}

/// CompleteMultipartUpload: read session -> check parts (count/numbers/
/// ETags + 5-MiB rule for non-final) -> verify every part (RF: chunk
/// fetch; EC: shard fetch + decode — Task 9) -> build the manifest from
/// the parts (EC parts carry their descriptor onto the entry) -> replicate
/// the manifest -> ONE register commit (ETag `md5(concat)-N`) -> delete
/// the session row.
/// `protection`: the bucket data protection (ec-hybrid plan, Task 9 —
/// manifest placement: RF factor / EC buckets: 3, design-ec-hybrid.md:104).
pub async fn complete_upload(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[PartRequest],
    protection: BucketProtection,
) -> Result<CompleteResult, UploadError> {
    validate(bucket, key, upload_id)?;
    let row = match read_session(deps, bucket, key, upload_id).await? {
        // Idempotence (documented): row gone or completed -> the register
        // is the truth.
        None => return idempotent_result(deps, bucket, key).await,
        Some(r) if r.phase == SessionPhase::Completed => {
            return idempotent_result(deps, bucket, key).await
        }
        Some(r) if r.phase == SessionPhase::Aborted => return Err(UploadError::NoSuchUpload),
        Some(r) => r,
    };
    complete_upload_with_session(deps, row, bucket, key, upload_id, parts, protection).await
}

/// Like `complete_upload`, but with an already-read session row (Task 13
/// — read forwarding). The row must be `Open`: vanished/completed maps the
/// wrapper to the idempotent register answer, aborted to NoSuchUpload.
pub async fn complete_upload_with_session(
    deps: &WriteDeps,
    mut row: SessionRow,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[PartRequest],
    protection: BucketProtection,
) -> Result<CompleteResult, UploadError> {
    if row.phase != SessionPhase::Open {
        return Err(UploadError::NoSuchUpload);
    }

    // (1) Check the request against the session + 5-MiB rule (S3: at
    // Complete). Defensive sort: our write paths sort on every update, but
    // the validation compares strictly ascending requests.
    row.parts.sort_by_key(|p| p.part_number);
    validate_complete_request(&row, parts)?;
    let non_final = row.parts.len().saturating_sub(1);
    for p in &row.parts[..non_final] {
        if p.len < PART_MIN_SIZE {
            return Err(UploadError::EntityTooSmall);
        }
    }

    // (2) Verify every part chunk (BLAKE3 against the session hash) —
    // chosen variant: check the hash against the chunk store (instead of
    // blindly trusting the session hash).
    for p in &row.parts {
        let frag = fetch_part_chunk(deps, p).await?;
        if frag.len() as u64 != p.len {
            return Err(UploadError::Corrupt(format!(
                "part {}: length {} != session {}",
                p.part_number,
                frag.len(),
                p.len
            )));
        }
    }

    // (3) Build the manifest from the parts (offset accumulated, sorted by
    // part_number — the row already carries the offsets). Empty parts have
    // no bytes: no manifest entry (a reader would otherwise fetch a
    // non-existent chunk). EC parts carry their descriptor onto the entry
    // (Task 9 — the entry `hash` stays the part BLAKE3, integrity after
    // decode).
    let entries: Vec<ManifestEntry> = row
        .parts
        .iter()
        .filter(|p| p.len > 0)
        .map(|p| ManifestEntry {
            offset: p.offset,
            len: p.len,
            hash: p.hash,
            owners: p.owners.clone(),
            ec: p.ec.clone(),
        })
        .collect();
    let manifest = Manifest {
        version: 1,
        prev: None,
        entries,
    };
    let manifest_content = manifest_bytes(&manifest);
    let manifest_hash = *blake3::hash(&manifest_content).as_bytes();
    let mkey = manifest_chunk_key(&manifest_hash);
    // Manifest placement: RF buckets use the bucket factor (unchanged);
    // EC buckets keep the manifest replicated — 3 = cluster metadata
    // default (design-ec-hybrid.md:104, same as put_object).
    let manifest_factor = match &protection {
        BucketProtection::Replication { factor } => *factor as usize,
        BucketProtection::Erasure { .. } => DEFAULT_REPLICATION,
    };
    let mowners: Vec<NodeId> = placement::place(&mkey, &deps.ring.candidates(), manifest_factor)
        .map_err(UploadError::Placement)?
        .into_iter()
        .map(|o| NodeId(o.0))
        .collect();
    let client = deps.meta.raft_client();
    replicate_to_owners(
        client,
        &deps.ring,
        &manifest_hash,
        &manifest_content,
        &mowners,
    )
    .await
    .map_err(|e| UploadError::ReplicaUnavailable(format!("manifest-chunk: {e}")))?;

    // (4) ETag = md5(concat of the part MD5 digests)-N (S3 rule; N = count
    // of the parts of the session, empty parts count too).
    let mut md5 = Md5::new();
    for p in &row.parts {
        md5.update(p.md5);
    }
    let etag = format!("{}-{}", md5_hex(md5), row.parts.len());
    let total_size: u64 = row.parts.iter().map(|p| p.len).sum();
    let register = ObjectRegister {
        size: total_size,
        etag: etag.clone(),
        manifest_hash,
        mtime_ms: now_epoch_ms(),
        content_type: None,
    };
    let mut result = CompleteResult {
        etag,
        size: total_size,
        version: 0,
        mtime_ms: register.mtime_ms,
    };

    // (5) ONE register commit (T9 pattern) — the object becomes visible
    // only here.
    let cmd = MetaCmd::Put {
        key: object_key(bucket, key),
        value: register_bytes(&register),
    };
    let commit = match commit_register(&deps.meta, cmd).await {
        Ok(c) => c,
        Err(WriteError::Follower { key, value, leader }) => {
            return Err(UploadError::Follower {
                key,
                value,
                leader,
                result: FollowerResult::Complete(result),
            })
        }
        Err(e) => return Err(UploadError::Meta(e.to_string())),
    };
    result.version = commit.version;

    // (6) Delete the session row — the register is the truth. If the
    // deleter fails (meta), the row stays open: a replay runs through again
    // and commits the register again — idempotent in the RESULT (same
    // content/ETag; mtime_ms deviates to the replay time — register_bytes
    // carries `mtime_ms = now`) — the residue path is the sweeper
    // (gc_chunks, completed residues).
    let del = MetaCmd::Delete {
        key: session_key(bucket, key, upload_id),
    };
    match commit_register(&deps.meta, del).await {
        Ok(_) => Ok(result),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::Complete(result),
        }),
        Err(e) => {
            // Register stands (truth); only the row deleter hangs — no
            // error for the client, the sweep clears the residue.
            tracing::warn!(
                "multipart: session row not deleted after register commit ({e}) — the sweep clears the residue"
            );
            Ok(result)
        }
    }
}

/// AbortMultipartUpload: open session -> delete ONLY the row. The part
/// chunks are NOT deleted here (ledger H1 — the store is content-addressed,
/// a chunk of identical content can be referenced by another living object;
/// the only safe chunk deleter is the reference-checked orphan GC, Task 7):
/// after the row deleter the session no longer counts as a reference, the
/// parts fall as orphans and the GC collects them after the grace.
/// Missing/completed/aborted row -> `Gone` (S3 layer: 404 NoSuchUpload —
/// documented choice instead of 409: the session is no longer abortable).
pub async fn abort_upload(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<AbortOutcome, UploadError> {
    validate(bucket, key, upload_id)?;
    let row = match read_session(deps, bucket, key, upload_id).await? {
        None => return Ok(AbortOutcome::Gone),
        Some(r) => r,
    };
    abort_upload_with_session(deps, row, bucket, key, upload_id).await
}

/// Like `abort_upload`, but with an already-read session row (Task 13 —
/// read forwarding); `None` (row gone) maps the wrapper to `Gone`.
pub async fn abort_upload_with_session(
    deps: &WriteDeps,
    row: SessionRow,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<AbortOutcome, UploadError> {
    if row.phase != SessionPhase::Open {
        // Residue (completed/aborted row survived): only the row goes —
        // the parts are referenced by the object (completed) or already gone.
        delete_row_best_effort(deps, bucket, key, upload_id).await;
        return Ok(AbortOutcome::Gone);
    }

    // Delete the row (the end of the session) — the only action. Follower
    // is PROPAGATED: on a follower the public layer must forward the row to
    // the leader — a mere best effort would let the session survive open
    // there (and it would come back to life).
    let del = MetaCmd::Delete {
        key: session_key(bucket, key, upload_id),
    };
    match commit_register(&deps.meta, del).await {
        Ok(_) => Ok(AbortOutcome::Aborted),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::Aborted,
        }),
        Err(e) => {
            // Rare (group not local): no error for the client — the
            // sweeper cleans up the row after the deadline.
            tracing::warn!(
                "multipart: session row not deleted ({e}) — the sweeper clears the residue"
            );
            Ok(AbortOutcome::Aborted)
        }
    }
}

/// Row deleter for abort/residues: follower -> structured (the public
/// layer forwards); meta errors only logged (the sweeper cleans up residues
/// after the deadline — an abort failure would be a 503 for the client,
/// although the session is content-wise dead).
async fn delete_row_best_effort(deps: &WriteDeps, bucket: &str, key: &str, upload_id: &str) {
    let cmd = MetaCmd::Delete {
        key: session_key(bucket, key, upload_id),
    };
    if let Err(e) = commit_register(&deps.meta, cmd).await {
        tracing::warn!("multipart: session row not deleted ({e}) — the sweeper clears the residue");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Part size constants (S3 rule + fragment width).
    #[test]
    fn part_size_limits() {
        assert_eq!(PART_MAX_SIZE, 16 * 1024 * 1024);
        assert_eq!(PART_MIN_SIZE, 5 * 1024 * 1024);
        assert_eq!((PART_NUMBER_MIN, PART_NUMBER_MAX), (1, 10000));
    }

    /// Offsets: sorted by part_number, cumulative — also when the parts
    /// lie out of order in the row (replay upload).
    #[test]
    fn recompute_offsets_sorted_cumulative() {
        let mut parts = vec![
            PartMeta {
                part_number: 3,
                offset: 999,
                len: 5,
                hash: [0; 32],
                md5: [0; 16],
                size: 5,
                owners: vec![],
                ec: None,
            },
            PartMeta {
                part_number: 1,
                offset: 999,
                len: 10,
                hash: [0; 32],
                md5: [0; 16],
                size: 10,
                owners: vec![],
                ec: None,
            },
            PartMeta {
                part_number: 2,
                offset: 999,
                len: 0,
                hash: [0; 32],
                md5: [0; 16],
                size: 0,
                owners: vec![],
                ec: None,
            },
        ];
        recompute_offsets(&mut parts);
        let order: Vec<u32> = parts.iter().map(|p| p.part_number).collect();
        assert_eq!(order, vec![1, 2, 3]);
        let offsets: Vec<u64> = parts.iter().map(|p| p.offset).collect();
        assert_eq!(offsets, vec![0, 10, 10], "empty part shifts nothing");
    }

    /// apply_part_to_session (Task 13): a new part is appended, the same
    /// part number overwrites (S3) — offsets stay cumulatively sorted.
    #[test]
    fn apply_part_to_session_append_and_overwrite() {
        let mut row = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 0,
            parts: vec![],
        };
        let p1 = PartMeta {
            part_number: 1,
            offset: 0,
            len: 10,
            hash: [1; 32],
            md5: [1; 16],
            size: 10,
            owners: vec![],
            ec: None,
        };
        let p2 = PartMeta {
            part_number: 2,
            offset: 0,
            len: 5,
            hash: [2; 32],
            md5: [2; 16],
            size: 5,
            owners: vec![],
            ec: None,
        };
        apply_part_to_session(&mut row, &p1);
        apply_part_to_session(&mut row, &p2);
        assert_eq!(row.parts.len(), 2);
        assert_eq!(row.parts[1].offset, 10, "cumulative offset");
        // Same number overwrites (position stays, content new).
        let p1b = PartMeta {
            part_number: 1,
            offset: 0,
            len: 7,
            hash: [3; 32],
            md5: [3; 16],
            size: 7,
            owners: vec![],
            ec: None,
        };
        apply_part_to_session(&mut row, &p1b);
        assert_eq!(row.parts.len(), 2, "overwrite, not append");
        assert_eq!(row.parts[0].md5, [3; 16]);
        let offsets: Vec<u64> = row.parts.iter().map(|p| p.offset).collect();
        assert_eq!(offsets, vec![0, 7], "offsets recomputed after overwrite");
    }

    /// Edge validation: NUL in bucket/key, empty uploadId, '/' or NUL in
    /// the uploadId -> InvalidKey; normal values pass.
    #[test]
    fn validate_rejects_nul_and_slash() {
        assert!(validate("b", "k", "0123456789abcdef").is_ok());
        assert!(matches!(
            validate("b\0", "k", "id"),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k\0", "id"),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k", ""),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k", "a/b"),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k", "a\0b"),
            Err(UploadError::InvalidKey)
        ));
    }

    /// Complete request validation: empty, not ascending, count/pattern/
    /// ETag deviation -> InvalidPart; exact match passes.
    #[test]
    fn validate_complete_request_checks_session() {
        let row = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 0,
            parts: vec![
                PartMeta {
                    part_number: 1,
                    offset: 0,
                    len: 5 * 1024 * 1024,
                    hash: [0; 32],
                    md5: [0xAB; 16],
                    size: 5 * 1024 * 1024,
                    owners: vec![],
                    ec: None,
                },
                PartMeta {
                    part_number: 2,
                    offset: 5 * 1024 * 1024,
                    len: 7,
                    hash: [0; 32],
                    md5: [0xCD; 16],
                    size: 7,
                    owners: vec![],
                    ec: None,
                },
            ],
        };
        let ok = |parts: Vec<PartRequest>| validate_complete_request(&row, &parts).is_ok();
        let bad = |parts: Vec<PartRequest>| validate_complete_request(&row, &parts).is_err();
        assert!(ok(vec![
            PartRequest {
                part_number: 1,
                etag: "ab".repeat(16)
            },
            PartRequest {
                part_number: 2,
                etag: "cd".repeat(16)
            },
        ]));
        // Case-insensitive (S3 ETags are lowercase; clients may use uppercase).
        assert!(ok(vec![
            PartRequest {
                part_number: 1,
                etag: "AB".repeat(16)
            },
            PartRequest {
                part_number: 2,
                etag: "CD".repeat(16)
            },
        ]));
        assert!(bad(vec![]), "empty list");
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 2,
                    etag: "cd".repeat(16)
                },
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
            ]),
            "not ascending"
        );
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
            ]),
            "duplicate number"
        );
        assert!(
            bad(vec![PartRequest {
                part_number: 1,
                etag: "ab".repeat(16)
            }]),
            "count"
        );
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 1,
                    etag: "ef".repeat(16)
                },
                PartRequest {
                    part_number: 2,
                    etag: "cd".repeat(16)
                },
            ]),
            "etag deviation"
        );
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
                PartRequest {
                    part_number: 3,
                    etag: "cd".repeat(16)
                },
            ]),
            "foreign number"
        );
    }

    // -----------------------------------------------------------------------
    // Task 9 (ec-hybrid): multipart EC — a part is one fragment: EC-encoded
    // at staging, EC manifest entries at complete, read-back through the
    // real read path (Review Focus #1). RF regression guard alongside.
    //
    // Harness: the write.rs Task 3/4 pattern — mock data nodes (real
    // listeners that record the POSTed chunks and answer the all-applied
    // ack of the meta commit) + a single-node MetaService (a real group,
    // a real register commit). The pipeline talks to the ring via HTTP, so
    // the mock listeners ARE the chunk store for these tests.
    // -----------------------------------------------------------------------

    use futures::StreamExt;
    use nodaric_config::{BucketProtection, PeerWire, ShardMap, ShardWire};
    use nodaric_meta::{parse_manifest, GroupId, MetaService};
    use crate::write::{get_object_stream, head_object, RingInfo, RingMember};
    use crate::ChunkStore;

    /// Hex form of a test NodeId (the applied report of the mock carries
    /// it — NodeId serde is a 32-digit hex string).
    fn node_hex(n: u8) -> String {
        NodeId([n; 16]).to_string()
    }

    /// Mock data node: records every POSTed chunk (storage hex -> bytes),
    /// answers the all-applied ack of the meta commit, and GETs deliver
    /// the stored chunks (the read path fetches via this route).
    struct MockNode {
        addr: String,
        chunks: std::sync::Arc<
            std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>,
        >,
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
                    // GET delivers the stored chunk (404 when absent) —
                    // the read path fetches via this route.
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

    /// Single-node meta service with one whole-keyspace shard — the
    /// write.rs test pattern (replicas [me, me, me]: the node elects
    /// itself and commits the register locally). The map member of `me`
    /// carries the mock address: the all-applied ack polls it.
    struct TestMeta {
        _dir: tempfile::TempDir,
        meta: std::sync::Arc<MetaService>,
    }

    impl TestMeta {
        async fn start(applied_addr: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let store = std::sync::Arc::new(
                nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap(),
            );
            let me = NodeId([1; 16]);
            let meta = std::sync::Arc::new(MetaService::new(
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
    /// chunk is the only manifest-shaped chunk of a multipart complete).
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

    /// Task 9: EC(2,1) bucket — upload_part stores the part as k+m shards
    /// (each shard under its OWN BLAKE3 on its recorded owner), the raw
    /// part bytes are NEVER stored, and PartMeta.ec (and the session row)
    /// carry the descriptor.
    #[tokio::test]
    async fn multipart_ec_part_stores_shards() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let ring = ring_of(&[&n1, &n2, &n3]);
        let deps = deps_of(&meta, &ring);
        let uid = "0123456789abcdef";
        create_upload(&deps, "ecb", "k", uid)
            .await
            .expect("create session");
        let content = b"hello world!"; // 12 bytes -> 3 shards of 6 bytes
        let part = upload_part(
            &deps,
            "ecb",
            "k",
            uid,
            1,
            content.as_slice(),
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC upload_part");

        // PartMeta.ec set: EC(2,1), three shards.
        let ec = part.ec.as_ref().expect("EC descriptor on the part");
        assert_eq!((ec.k, ec.m), (2, 1));
        assert_eq!(ec.shards.len(), 3);

        // The raw part is NEVER stored (EC stores shards only).
        let frag_hash = *blake3::hash(content).as_bytes();
        for n in nodes {
            assert!(!n.has(&frag_hash), "raw part must not be stored");
        }

        // Placement (same ring/key logic as RF, r -> n = k+m): the shard
        // owners are the placed owners, in shard order; every shard sits
        // under its own BLAKE3 on exactly its recorded owner.
        let placed =
            placement::place(&part_chunk_key("ecb", "k", uid, 1), &ring.candidates(), 3).unwrap();
        for (i, s) in ec.shards.iter().enumerate() {
            let shard = &crate::ec::encode(content, 2)[i];
            assert_eq!(
                s.hash,
                *blake3::hash(shard).as_bytes(),
                "shard {i}: own BLAKE3"
            );
            assert_eq!(s.owner, NodeId(placed[i].0), "shard {i}: placed owner");
            let owner = nodes
                .iter()
                .find(|n| n.addr == ring.addr_of(s.owner).unwrap())
                .expect("ring member");
            assert!(owner.has(&s.hash), "shard {i} stored on its owner");
        }

        // The session row carries the part with the descriptor.
        let row = read_session(&deps, "ecb", "k", uid)
            .await
            .unwrap()
            .expect("session row");
        assert_eq!(row.parts.len(), 1);
        assert_eq!(row.parts[0].ec, part.ec);
    }

    /// Task 9: EC(2,1) bucket — complete_upload builds the manifest
    /// entries from the parts' descriptors (each entry carries .ec, the
    /// entry hash stays the part BLAKE3), the register commits, and the
    /// session row is deleted. The ETag rule is unchanged (md5 of the
    /// part MD5s - N over the PART bytes).
    #[tokio::test]
    async fn multipart_ec_complete_builds_ec_manifest() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let deps = deps_of(&meta, &ring_of(&[&n1, &n2, &n3]));
        let uid = "0123456789abcdef";
        create_upload(&deps, "ecb", "k", uid)
            .await
            .expect("create session");
        let content = b"hello world!";
        let part = upload_part(
            &deps,
            "ecb",
            "k",
            uid,
            1,
            content.as_slice(),
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC upload_part");
        let part_shards = part.ec.clone().expect("EC descriptor").shards;

        let res = complete_upload(
            &deps,
            "ecb",
            "k",
            uid,
            &[PartRequest {
                part_number: 1,
                etag: md5_digest_hex(&part.md5),
            }],
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC complete");

        // Manifest: one EC entry — the descriptor rides onto the entry,
        // the entry hash stays the part BLAKE3.
        let manifest = stored_manifest(&nodes);
        assert_eq!(manifest.entries.len(), 1);
        let e = &manifest.entries[0];
        assert_eq!(e.offset, 0);
        assert_eq!(e.len, part.len);
        assert_eq!(e.hash, part.hash, "part BLAKE3 stays the entry hash");
        let ec = e.ec.as_ref().expect("EC descriptor on the entry");
        assert_eq!((ec.k, ec.m), (2, 1));
        assert_eq!(ec.shards, part_shards, "the part's descriptor rides on");

        // Register committed (the object is visible) + the ETag rule
        // unchanged (md5 of the concat of the part MD5 DIGESTS - N — the
        // part MD5s are over the PART bytes, not the shards).
        let reg = head_object(&deps, "ecb", "k").await.unwrap();
        assert_eq!(reg.size, 12);
        let mut em = Md5::new();
        em.update(part.md5);
        assert_eq!(reg.etag, format!("{}-1", md5_hex(em)));
        assert_eq!(res.etag, reg.etag);
        assert_eq!(res.size, 12);

        // The session row is gone (the register is the truth).
        assert!(read_session(&deps, "ecb", "k", uid)
            .await
            .unwrap()
            .is_none());
    }

    /// Task 9 / Review Focus #1: the end-to-end pin — a multipart-EC
    /// object reads back to the original bytes through the REAL read path
    /// (get_object_stream, Task 4: shard fetch + ec::decode).
    #[tokio::test]
    async fn multipart_ec_readback() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let meta = TestMeta::start(&n1.addr).await;
        let deps = deps_of(&meta, &ring_of(&[&n1, &n2, &n3]));
        let uid = "0123456789abcdef";
        create_upload(&deps, "ecb", "k", uid)
            .await
            .expect("create session");
        let content = b"hello world!";
        let part = upload_part(
            &deps,
            "ecb",
            "k",
            uid,
            1,
            content.as_slice(),
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC upload_part");
        complete_upload(
            &deps,
            "ecb",
            "k",
            uid,
            &[PartRequest {
                part_number: 1,
                etag: md5_digest_hex(&part.md5),
            }],
            BucketProtection::Erasure { k: 2, m: 1 },
        )
        .await
        .expect("EC complete");

        // The real read path: register -> manifest -> shard fetch -> decode.
        let reg = head_object(&deps, "ecb", "k").await.unwrap();
        let stream = get_object_stream(&deps, reg, None).await.unwrap();
        let mut bytes = Vec::new();
        let mut chunks = stream.chunks;
        while let Some(chunk) = chunks.next().await {
            bytes.extend_from_slice(&chunk.expect("read chunk"));
        }
        assert_eq!(bytes, content.to_vec());
    }

    /// Task 9 regression guard: Replication{3} bucket — the part lands as
    /// ONE chunk on the 3 placed owners (no EC descriptor), the manifest
    /// entry stays plain (ec: None), the register commits, and the object
    /// reads back unchanged (the existing RF behavior, end to end).
    #[tokio::test]
    async fn multipart_rf_unchanged() {
        let n1 = MockNode::start(&node_hex(1)).await;
        let n2 = MockNode::start(&node_hex(2)).await;
        let n3 = MockNode::start(&node_hex(3)).await;
        let nodes = [&n1, &n2, &n3];
        let meta = TestMeta::start(&n1.addr).await;
        let ring = ring_of(&[&n1, &n2, &n3]);
        let deps = deps_of(&meta, &ring);
        let uid = "0123456789abcdef";
        create_upload(&deps, "rfb", "k", uid)
            .await
            .expect("create session");
        let content = b"hello world!";
        let part = upload_part(
            &deps,
            "rfb",
            "k",
            uid,
            1,
            content.as_slice(),
            BucketProtection::Replication { factor: 3 },
        )
        .await
        .expect("RF upload_part");

        // No EC descriptor; the part chunk sits under the part BLAKE3 on
        // the 3 placed owners (r-fold, unchanged).
        assert!(part.ec.is_none());
        let placed =
            placement::place(&part_chunk_key("rfb", "k", uid, 1), &ring.candidates(), 3).unwrap();
        assert_eq!(
            part.owners,
            placed.iter().map(|o| NodeId(o.0)).collect::<Vec<_>>()
        );
        for o in &part.owners {
            let owner = nodes
                .iter()
                .find(|n| n.addr == ring.addr_of(*o).unwrap())
                .expect("ring member");
            assert!(owner.has(&part.hash), "part chunk on owner {o:?}");
        }

        // Complete: the manifest entry stays plain (ec: None), the
        // register commits, the session row is gone.
        complete_upload(
            &deps,
            "rfb",
            "k",
            uid,
            &[PartRequest {
                part_number: 1,
                etag: md5_digest_hex(&part.md5),
            }],
            BucketProtection::Replication { factor: 3 },
        )
        .await
        .expect("RF complete");
        let manifest = stored_manifest(&nodes);
        assert_eq!(manifest.entries.len(), 1);
        assert!(manifest.entries[0].ec.is_none(), "RF entry stays plain");
        assert_eq!(manifest.entries[0].hash, part.hash);

        // Read-back through the real read path (RF fetch_chunk).
        let reg = head_object(&deps, "rfb", "k").await.unwrap();
        let stream = get_object_stream(&deps, reg, None).await.unwrap();
        let mut bytes = Vec::new();
        let mut chunks = stream.chunks;
        while let Some(chunk) = chunks.next().await {
            bytes.extend_from_slice(&chunk.expect("read chunk"));
        }
        assert_eq!(bytes, content.to_vec());
    }
}
