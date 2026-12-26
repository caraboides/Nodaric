//! Upload session rows (Plan 3, Task 12): the multipart register lives as a
//! JSON row in the meta SM under `session_key(bucket, key, uploadId)` —
//! key form `!uploads/{bucket}/{key}/{uploadId}` (reserved
//! [`UPLOADS_PREFIX`](crate::object::UPLOADS_PREFIX), Task 4). The row is
//! the truth about a running/completed multipart upload until the register
//! commit of `CompleteMultipartUpload` — after that the object register is
//! the truth and the row is deleted.
//!
//! Codec contract like [`crate::object`]: canonical JSON bytes (serde_json;
//! field order = declaration order), strict parser (trailing bytes,
//! truncated objects and junk -> Err).
//!
//! **Key safety (Task-4-Review finding, rebuilt here):**
//! `!uploads/...` carries NO NUL byte by construction — bucket and key
//! are NUL-free at the S3 edges (valid_bucket_name/valid_object_key), the
//! uploadId is pure hex. The public meta API blocks leading `!`
//! (api.rs `is_reserved_prefix`, test `reserved_prefix_blocked`); the
//! public S3 Put writes `bucket\0key` (NUL-carrying) — an
//! overlap with `!uploads/...` is therefore structurally excluded.
//! Sessions are only writable via the internal path (group `client_write`
//! or the G1 register route).
//!
//! **Parse rule (injectivity):** bucket = first segment (without `/` —
//! axum route segment), uploadId = last segment (16 hex, without `/`), key =
//! the middle (may contain `/`). Two different (bucket, key, uploadId)
//! therefore yield different keys.
//!
//! **Field notes (brief schema + Task-12 contract):** `len` == `size` (one
//! part is ONE fragment <= 16 MiB — both fields stay faithful to the brief
//! schema). `md5` (16 bytes) is needed next to the BLAKE3 `hash` for the
//! multipart ETag rule `md5(concat of the part MD5s)-N`. `owners` are the
//! nodes held at placement (E13) — the sweeper (orphan
//! GC) deletes the part chunks via these owners; Abort deletes only the
//! row (Ledger H1 — the parts are collected as orphans).

use nodaric_raftbase::NodeId;
use serde::{Deserialize, Serialize};

use crate::object::{EcDescriptor, UPLOADS_PREFIX};

/// Phase of an upload session (S3: open -> completed | aborted).
///
/// Write-path reality (Task-12 fix): only `Open` is written —
/// Complete AND Abort delete the row directly (register is the truth
/// resp. orphan GC for the parts). `Aborted`/`Completed` are therefore
/// DEFENSIVE: the codec parses them (residue defense), but no own path
/// writes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionPhase {
    /// Running: parts are being uploaded. The only phase the
    /// write paths create (Create/UploadPart).
    Open,
    /// DEFENSIVE-ONLY: no write path creates this phase — Abort deletes
    /// the row directly (row-only deletion, Ledger H1; the parts go
    /// to the orphan GC). It is parsed anyway (a hand-set or
    /// future row must not break the readers).
    Aborted,
    /// DEFENSIVE-ONLY: no write path creates this phase — Complete
    /// deletes the row after the register commit (the register is the
    /// truth). It is parsed anyway (residue defense: surviving
    /// rows must stay readable, phase irrelevant).
    Completed,
}

/// One uploaded part — owners held at placement (E13),
/// BLAKE3 hash for the chunk store, MD5 for the multipart ETag rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartMeta {
    /// Part number (S3 range 1..=10000; assigned at upload).
    pub part_number: u32,
    /// Cumulative start offset in the object — recomputed on every upload
    /// update over all parts (sorted by part_number); the final
    /// offset is therefore always in step with the current part set.
    pub offset: u64,
    /// Fragment length in bytes — one part is one fragment (len == size).
    pub len: u64,
    /// BLAKE3 over the part bytes (storage key of the chunk-store chunk).
    pub hash: [u8; 32],
    /// MD5 over the part bytes (S3 part ETag; multipart rule:
    /// `md5(concat of the part MD5s)-N`).
    pub md5: [u8; 16],
    /// Part size in bytes (== len — brief schema; one part is one
    /// fragment, so no deviation is possible).
    pub size: u64,
    /// Owner nodes of the placement (same form as
    /// `ManifestEntry::owners`) — the sweeper (orphan GC) deletes the
    /// part chunks via these owners (T2 route); Abort deletes only the
    /// row (Ledger H1 — the parts are collected as orphans). EC parts:
    /// the k+m shard owners (in shard order).
    pub owners: Vec<NodeId>,
    /// EC descriptor (ec-hybrid plan, Task 9): `None` = a replicated part
    /// (V1 form); `Some` = the part is stored as k+m EC shards (every
    /// shard under its own BLAKE3 — `owners` above are the shard owners).
    /// Mirrors `ManifestEntry.ec`. `serde(default)`: in-flight sessions
    /// written before this field existed stay parseable.
    #[serde(default)]
    pub ec: Option<EcDescriptor>,
}

/// One upload session row (value of the meta SM under `session_key`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRow {
    /// Phase of the session.
    pub phase: SessionPhase,
    /// Creation time in ms since the epoch — age basis of the sweep
    /// (`upload_sweep_age`).
    pub created_at_ms: u64,
    /// Loaded parts (upload order; ListParts sorts by
    /// part_number).
    pub parts: Vec<PartMeta>,
}

/// SM key of an upload session: `!uploads/{bucket}/{key}/{uploadId}`.
/// NUL rules like `object_key`: bucket/key must not contain NUL, the
/// uploadId must not contain `/` or NUL — the public edges
/// (S3 handlers) check that before this function is reached; whoever writes
/// directly into the SM checks themselves.
pub fn session_key(bucket: &str, key: &str, upload_id: &str) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(UPLOADS_PREFIX.len() + bucket.len() + key.len() + upload_id.len() + 2);
    out.extend_from_slice(UPLOADS_PREFIX);
    out.extend_from_slice(bucket.as_bytes());
    out.push(b'/');
    out.extend_from_slice(key.as_bytes());
    out.push(b'/');
    out.extend_from_slice(upload_id.as_bytes());
    out
}

/// Canonical JSON bytes of a session row (value of the meta SM).
pub fn session_bytes(row: &SessionRow) -> Vec<u8> {
    serde_json::to_vec(row).expect("SessionRow is serializable")
}

/// Strict parser for `session_bytes` (same strictness as
/// `parse_register`/`parse_manifest`): junk, trailing bytes or truncated
/// bytes -> Err.
pub fn parse_session(bytes: &[u8]) -> Result<SessionRow, serde_json::Error> {
    serde_json::from_slice(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::ShardRef;

    fn node(b: u8) -> NodeId {
        NodeId([b; 16])
    }

    /// Task 9 (ec-hybrid): the EC descriptor of a part — the same shape
    /// the multipart staging writes (k+m shards, each with its own BLAKE3
    /// and owner).
    fn ec_descriptor() -> EcDescriptor {
        EcDescriptor {
            k: 2,
            m: 1,
            shards: vec![
                ShardRef {
                    hash: [0x11; 32],
                    owner: node(1),
                },
                ShardRef {
                    hash: [0x22; 32],
                    owner: node(2),
                },
                ShardRef {
                    hash: [0x33; 32],
                    owner: node(3),
                },
            ],
        }
    }

    /// Brief Step 1 (codec): roundtrip of all fields incl. binary hashes
    /// and owner sets; strictness like the T7 snapshot parser.
    #[test]
    fn session_row_roundtrip() {
        let empty = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 1_764_979_200_000,
            parts: vec![],
        };
        let bytes = session_bytes(&empty);
        assert_eq!(parse_session(&bytes).unwrap(), empty);

        // Full row: all phase forms, parts with len/size parity, the EC
        // descriptor on one part (Task 9) and none on the other (RF).
        let row = SessionRow {
            phase: SessionPhase::Completed,
            created_at_ms: 42,
            parts: vec![
                PartMeta {
                    part_number: 1,
                    offset: 0,
                    len: 16 * 1024 * 1024,
                    hash: [0x00; 32],
                    md5: [0xAB; 16],
                    size: 16 * 1024 * 1024,
                    owners: vec![node(1), node(2), node(3)],
                    ec: Some(ec_descriptor()),
                },
                PartMeta {
                    part_number: 2,
                    offset: 16 * 1024 * 1024,
                    len: 7,
                    hash: [0xFF; 32],
                    md5: [0x01; 16],
                    size: 7,
                    owners: vec![node(9)],
                    ec: None,
                },
            ],
        };
        let bytes = session_bytes(&row);
        assert_eq!(parse_session(&bytes).unwrap(), row);
        assert_eq!(session_bytes(&row), bytes, "deterministic");

        // Phase names on the wire: lowercase (S3 proximity, canon).
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["phase"], "completed");
        assert_eq!(json["parts"][0]["owners"][0].as_str().unwrap().len(), 32);
        // The EC descriptor rides on the wire (Task 9): k/m + the shards.
        assert_eq!(json["parts"][0]["ec"]["k"], 2);
        assert_eq!(json["parts"][0]["ec"]["m"], 1);
        assert_eq!(json["parts"][0]["ec"]["shards"].as_array().unwrap().len(), 3);
        assert!(json["parts"][1]["ec"].is_null(), "RF part: ec null");

        // Strictness: trailing bytes, truncated, non-object -> Err.
        let mut garbage = bytes.clone();
        garbage.extend_from_slice(b" {}");
        assert!(parse_session(&garbage).is_err());
        let truncated = bytes[..bytes.len() - 1].to_vec();
        assert!(parse_session(&truncated).is_err());
        assert!(parse_session(b"").is_err());
        assert!(parse_session(b"null").is_err());
    }

    /// Task 9 (ec-hybrid): the `ec` field is `serde(default)` — an
    /// in-flight session row written BEFORE the field existed (no `ec`
    /// key at all) still parses, with `ec: None`.
    #[test]
    fn part_meta_ec_default_for_old_rows() {
        let row = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 42,
            parts: vec![PartMeta {
                part_number: 1,
                offset: 0,
                len: 5,
                hash: [0xAA; 32],
                md5: [0xBB; 16],
                size: 5,
                owners: vec![node(1)],
                ec: None,
            }],
        };
        // Drop the `ec` key like a row serialized before Task 9.
        let mut json: serde_json::Value =
            serde_json::from_slice(&session_bytes(&row)).unwrap();
        json["parts"][0]
            .as_object_mut()
            .unwrap()
            .remove("ec");
        let old_bytes = serde_json::to_vec(&json).unwrap();
        let parsed = parse_session(&old_bytes).expect("old row without `ec`");
        assert!(parsed.parts[0].ec.is_none());
        assert_eq!(parsed.parts[0].hash, [0xAA; 32]);
    }

    /// Key form: `!uploads/{bucket}/{key}/{uploadId}`; NUL-free by
    /// construction (the edges check bucket/key/uploadId); parse rule
    /// (first segment bucket, last uploadId, middle key) is injective
    /// also for keys with `/`.
    #[test]
    fn session_key_form_and_injectivity() {
        assert_eq!(
            session_key("b", "dir/file.bin", "0123456789abcdef"),
            b"!uploads/b/dir/file.bin/0123456789abcdef".to_vec()
        );
        // No NUL byte anywhere — the structural safety against
        // merging with `bucket\0key` (Task-4-Review finding).
        let k = session_key("buck\0et", "k\0ey", "i\0d");
        // The edge rejects such input (400); built directly the
        // key contains NUL — the public surface never reaches it.
        assert!(k.contains(&0u8), "direct writes check themselves");
        // Injectivity under the edge rules (bucket without `/`, uploadId
        // without `/` — both validated at the edge): same bytes mean
        // same (bucket, key, uploadId) — first segment bucket, last
        // uploadId, middle key.
        assert_ne!(session_key("b", "a/b", "01"), session_key("b", "a", "02"));
        assert_ne!(session_key("b", "a", "01"), session_key("c", "a", "01"));
        assert_ne!(session_key("b", "a/", "01"), session_key("b", "a", "01"));
    }
}
