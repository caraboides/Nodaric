//! Object register and manifest schemas (Plan 3 §A): the object register
//! lives as a JSON row in the meta SM under `object_key(bucket, key)`; the
//! manifest is an immutable content chunk whose canonical bytes form the
//! `manifest_hash` of the register (the caller computes BLAKE3 via
//! `manifest_bytes`). Upload session rows (Task 12) carry the reserved
//! prefix `UPLOADS_PREFIX` — the public meta API blocks `!` prefixes
//! (api.rs, test `reserved_prefix_blocked`).
//!
//! Codec contract: canonical JSON bytes (serde_json; field order =
//! declaration order, so the same value always yields the same bytes).
//! Parser strict like the snapshot parser (T7): trailing bytes,
//! truncated objects and junk -> Err.

use nodaric_raftbase::NodeId;
use serde::{Deserialize, Serialize};

/// Reserved prefix of the upload session rows in the meta SM (Task 12):
/// key form `!uploads/{bucket}/{key}/{uploadId}`. The public meta API
/// rejects prefix/path with a leading `!` with 400 (api.rs).
pub const UPLOADS_PREFIX: &[u8] = b"!uploads/";

/// Object register row (value of the meta SM under `object_key(bucket, key)`):
/// the single truth about an object (Plan 3 §A). JSON canon:
/// `content_type` may be missing or null — both forms parse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRegister {
    /// Total size of the object in bytes.
    pub size: u64,
    /// S3 ETag (single part: MD5 of the content; multipart: `md5-N`).
    pub etag: String,
    /// BLAKE3 over the canonical manifest bytes (`manifest_bytes`).
    pub manifest_hash: [u8; 32],
    /// Creation/overwrite time in ms since the epoch.
    pub mtime_ms: u64,
    /// Optional content type (s3fs attribute caching); missing = unknown.
    #[serde(default)]
    pub content_type: Option<String>,
}

/// One shard of an EC fragment (ec-hybrid plan, Task 3): the shard's own
/// BLAKE3 (per-shard integrity) plus its recorded owner node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRef {
    /// BLAKE3 over the shard bytes (the shard is a chunk under this hash).
    pub hash: [u8; 32],
    /// Owner node of the shard (raftbase NodeId, serde = 32-digit hex;
    /// byte-identical to `nodaric_data::placement::NodeId`).
    pub owner: NodeId,
}

/// EC descriptor of a manifest entry (ec-hybrid plan, Task 3): the
/// fragment is stored as k data shards + m parity shards (XOR single
/// parity, m=1), every shard a chunk under its own BLAKE3. The entry's
/// `hash` stays the BLAKE3 of the whole fragment (integrity after
/// decode); `shards` is in order (data shards first, parity last).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EcDescriptor {
    /// Number of data shards.
    pub k: u8,
    /// Number of parity shards (1 = XOR single parity).
    pub m: u8,
    /// The k+m shards (each with its own BLAKE3 and owner).
    pub shards: Vec<ShardRef>,
}

/// One manifest entry: a fragment with fixed owners — held at placement
/// (E13), not computed from the ring at runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    /// Start offset of the fragment in the object.
    pub offset: u64,
    /// Length of the fragment in bytes.
    pub len: u64,
    /// BLAKE3 over the fragment bytes.
    pub hash: [u8; 32],
    /// Owner nodes (raftbase NodeId, serde = 32-digit hex); the 16
    /// bytes are byte-identical to `nodaric_data::placement::NodeId`.
    /// RF entries: the r replica owners. EC entries: the k+m shard
    /// owners (E13: recorded at placement, in shard order).
    pub owners: Vec<NodeId>,
    /// EC descriptor (ec-hybrid plan, Task 3): `None` = a plain
    /// replicated fragment (V1 form). `serde(default)` keeps older
    /// manifests parseable (Review Focus #6).
    #[serde(default)]
    pub ec: Option<EcDescriptor>,
}

/// Immutable manifest of an object. V1: `version = 1`, `prev = None`.
/// A V2 manifest (rebuild owner change) references its predecessor
/// via `prev` (hash of its bytes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Schema version (currently V1 = 1).
    pub version: u8,
    /// Hash of the predecessor manifest (V1 = None).
    #[serde(default)]
    pub prev: Option<[u8; 32]>,
    /// Fragments, sorted by `offset` (write-path contract, Task 5).
    pub entries: Vec<ManifestEntry>,
}

/// Canonical JSON bytes of a manifest. The BLAKE3 of these bytes is the
/// `manifest_hash` in the object register.
pub fn manifest_bytes(m: &Manifest) -> Vec<u8> {
    serde_json::to_vec(m).expect("manifest is serializable")
}

/// Strict counterpart to `manifest_bytes` (T7 pattern): junk, trailing
/// bytes or truncated bytes -> Err.
pub fn parse_manifest(bytes: &[u8]) -> Result<Manifest, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// Canonical JSON bytes of the object register (value row of the meta SM).
pub fn register_bytes(r: &ObjectRegister) -> Vec<u8> {
    serde_json::to_vec(r).expect("ObjectRegister is serializable")
}

/// Strict parser for `register_bytes` (same strictness as
/// `parse_manifest`). Also the discriminator of the keyspace lock in api.rs
/// (Plan 5 Task 3): whatever parses strict here belongs to the data path —
/// the public meta API does not read/write/delete/list such rows.
pub fn parse_register(bytes: &[u8]) -> Result<ObjectRegister, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// SM key of the object register: `bucket ++ [0x00] ++ key` — same
/// encoding as `MetaKey::encode` (api.rs). NUL rules as there: bucket and
/// key must not contain a NUL byte — the public API rejects such
/// input with 400 before this function is reached; whoever writes directly
/// into the SM checks themselves (two NUL-carrying pairs would otherwise
/// yield the same byte string and let buckets merge in the prefix space).
pub fn object_key(bucket: &str, key: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(bucket.len() + 1 + key.len());
    out.extend_from_slice(bucket.as_bytes());
    out.push(0u8);
    out.extend_from_slice(key.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(b: u8) -> NodeId {
        NodeId([b; 16])
    }

    /// Brief Step 1: roundtrip incl. empty entries and binary hashes;
    /// strictness like the T7 snapshot parser (trailing/junk/truncated -> Err).
    #[test]
    fn manifest_roundtrip() {
        // V1 form: version=1, prev=None, empty entries.
        let empty = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&empty);
        assert_eq!(parse_manifest(&bytes).unwrap(), empty);

        // All fields: prev reference, binary hashes (0x00/0xFF), owner sets.
        let m = Manifest {
            version: 1,
            prev: Some([0xAB; 32]),
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 16 * 1024 * 1024,
                    hash: [0x00; 32],
                    owners: vec![node(1), node(2), node(3)],
                    ec: None,
                },
                ManifestEntry {
                    offset: 16 * 1024 * 1024,
                    len: 7,
                    hash: [
                        0xFF, 0x00, 0x7F, 0x80, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
                        0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14,
                        0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0xFB, 0xFE,
                    ],
                    owners: vec![node(9)],
                    ec: None,
                },
            ],
        };
        let bytes = manifest_bytes(&m);
        assert_eq!(parse_manifest(&bytes).unwrap(), m, "full roundtrip");
        // Canonical: the same value always yields the same bytes.
        assert_eq!(manifest_bytes(&m), bytes, "serde_json is deterministic");

        // Strict like T7: trailing bytes after the value -> Err.
        let mut garbage = bytes.clone();
        garbage.extend_from_slice(b" {}");
        assert!(parse_manifest(&garbage).is_err(), "trailing bytes rejected");
        // Truncated -> Err.
        let truncated = bytes[..bytes.len() - 1].to_vec();
        assert!(parse_manifest(&truncated).is_err(), "truncated JSON");
        // Empty input and non-object -> Err.
        assert!(parse_manifest(b"").is_err());
        assert!(parse_manifest(b"null").is_err(), "null is not a manifest");
    }

    /// Brief Step 1: all fields, content_type None (serialized AND as
    /// missing field); strictness like `parse_manifest`.
    #[test]
    fn register_roundtrip() {
        let r = ObjectRegister {
            size: 42,
            etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            manifest_hash: [0xAB; 32],
            mtime_ms: 1_764_979_200_000,
            content_type: Some("application/octet-stream".to_string()),
        };
        let bytes = register_bytes(&r);
        assert_eq!(parse_register(&bytes).unwrap(), r);
        assert_eq!(register_bytes(&r), bytes, "deterministic");

        // content_type None: roundtrip; also valid as a missing field.
        let r2 = ObjectRegister {
            content_type: None,
            ..r.clone()
        };
        assert_eq!(parse_register(&register_bytes(&r2)).unwrap(), r2);
        let mut v = serde_json::to_value(&r2).unwrap();
        v.as_object_mut().unwrap().remove("content_type");
        let parsed: ObjectRegister = serde_json::from_value(v).unwrap();
        assert_eq!(parsed, r2, "missing content_type = None (serde(default))");

        // Strictness: trailing bytes and non-object -> Err.
        let mut garbage = register_bytes(&r);
        garbage.push(b'}');
        assert!(parse_register(&garbage).is_err(), "trailing bytes rejected");
        assert!(parse_register(b"[]").is_err(), "a list is not a register");
    }

    /// Brief Step 1 (pattern from T9 `meta_key_encode_and_nul_rejection`):
    /// encoding `bucket ++ [0] ++ key`; NUL rules like `MetaKey::encode`.
    #[test]
    fn object_key_nul_rules() {
        // Same encoding as MetaKey::encode.
        assert_eq!(object_key("b", "p"), b"b\0p".to_vec());
        assert_eq!(object_key("", ""), vec![0u8]);
        // Byte-faithful: upper/lower case and path slashes stay as they are.
        assert_eq!(
            object_key("Bucket", "a//b.txt"),
            b"Bucket\0a//b.txt".to_vec()
        );
        // Prefix uniqueness through the NUL separator.
        assert_ne!(object_key("b", "p"), object_key("bp", ""));
        // Inputs without NUL: identical to MetaKey::encode.
        assert_eq!(
            object_key("b", "p"),
            crate::api::MetaKey::encode("b", "p").unwrap()
        );
        // NUL rules like MetaKey::encode: the public API rejects NUL with
        // 400 (encode -> None); without this limit object_key would not be
        // unique — the same merge as in T9:
        assert_eq!(
            object_key("b\0", "p"),
            object_key("b", "\0p"),
            "NUL in bucket or key lets two pairs merge — hence 400 at the API"
        );
        assert_eq!(crate::api::MetaKey::encode("b\0", "p"), None);
        assert_eq!(crate::api::MetaKey::encode("b", "p\0q"), None);
    }

    /// Task 3 (ec-hybrid): an EC manifest entry roundtrips through the
    /// canonical bytes — `.ec` (k, m, shard hashes, shard owners) stays,
    /// and the entry `hash` remains the BLAKE3 of the fragment.
    #[test]
    fn ec_manifest_entry_roundtrips() {
        let entry = ManifestEntry {
            offset: 0,
            len: 12,
            hash: [0xAA; 32],
            owners: vec![node(1), node(2), node(3)],
            ec: Some(EcDescriptor {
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
            }),
        };
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![entry.clone()],
        };
        let bytes = manifest_bytes(&m);
        assert_eq!(parse_manifest(&bytes).unwrap(), m, "EC entry roundtrip");
        // The descriptor really sits in the canonical bytes.
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let ec = &v["entries"][0]["ec"];
        assert_eq!(ec["k"], 2);
        assert_eq!(ec["m"], 1);
        assert_eq!(ec["shards"].as_array().unwrap().len(), 3);
    }

    /// Task 3 (Review Focus #6): old/RF manifests still parse — an entry
    /// without `.ec` (V1 bytes: field missing or null) parses as a plain
    /// replicated fragment (`serde(default)` = None).
    #[test]
    fn rf_manifest_still_parses() {
        let entry = ManifestEntry {
            offset: 0,
            len: 5,
            hash: [0x77; 32],
            owners: vec![node(1), node(2), node(3)],
            ec: None,
        };
        let m = Manifest {
            version: 1,
            prev: None,
            entries: vec![entry.clone()],
        };
        let bytes = manifest_bytes(&m);
        assert_eq!(parse_manifest(&bytes).unwrap(), m, "null roundtrip");

        // Legacy V1 form: the field is entirely missing -> None.
        let mut v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        v["entries"][0]
            .as_object_mut()
            .unwrap()
            .remove("ec");
        let legacy = serde_json::to_vec(&v).unwrap();
        let parsed = parse_manifest(&legacy).unwrap();
        assert_eq!(parsed.entries, vec![entry], "missing .ec = None");
    }
}
