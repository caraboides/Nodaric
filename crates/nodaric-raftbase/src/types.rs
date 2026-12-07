//! Identity and group types of the metadata plane.
//!
//! Convention for openraft: `C::NodeId = NodeId`, `C::Node = NodeInfo`.

/// Node identifier: 16 bytes; the canonical text form is 32-digit
/// lowercase hex. Ordering and hashing use the bytes.
///
/// Identity always stays the 16-byte value (design.md: no u64 derivations
/// for identity).
/// Serde stays stable as a hex string, like `nodaric-core::identity::NodeId`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct NodeId(pub [u8; 16]);

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for NodeId {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.len() != 32 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("NodeId needs 32 hex characters".into());
        }
        let mut id = [0u8; 16];
        for (i, byte) in id.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|e| e.to_string())?;
        }
        Ok(Self(id))
    }
}

impl TryFrom<String> for NodeId {
    type Error = String;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

impl From<NodeId> for String {
    fn from(id: NodeId) -> String {
        id.to_string()
    }
}

// --- Conversion to the core identity (Ledger ruling Task 2/P1) ---
// Both NodeIds carry the same 16 bytes; the impls live here (and not in
// nodaric-config), because the orphan rule would not allow impls for
// foreign types.

impl From<nodaric_core::identity::NodeId> for NodeId {
    fn from(id: nodaric_core::identity::NodeId) -> Self {
        NodeId(*id.as_bytes())
    }
}

impl From<&nodaric_core::identity::NodeId> for NodeId {
    fn from(id: &nodaric_core::identity::NodeId) -> Self {
        NodeId(*id.as_bytes())
    }
}

impl From<NodeId> for nodaric_core::identity::NodeId {
    fn from(id: NodeId) -> Self {
        nodaric_core::identity::NodeId::from_bytes(id.0)
    }
}

impl From<&NodeId> for nodaric_core::identity::NodeId {
    fn from(id: &NodeId) -> Self {
        nodaric_core::identity::NodeId::from_bytes(id.0)
    }
}

/// Network information of a Raft node (`C::Node`), serde-capable.
/// `Default` only for tests: openraft's test suite requires `C::Node: Default`;
/// in production a NodeInfo should never be created "empty".
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(test, derive(Default))]
pub struct NodeInfo {
    /// Address the node is reachable at (e.g. "host:port").
    pub addr: String,
}

/// Identifier of a replica group. Groups ranges by hash; does not order them.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct GroupId(pub u64);

/// Group id of a range start: BLAKE3 over the start bytes,
/// first 8 bytes big-endian as u64.
///
/// Deterministic (same start -> same id), but a hash: no order over the
/// keyspace, boundaries are only distinguished.
pub fn group_id_for_range(start: &[u8]) -> GroupId {
    let digest = blake3::hash(start);
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest.as_bytes()[..8]);
    GroupId(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_id_roundtrip_hex() {
        let id = NodeId([
            0xde, 0xad, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb,
            0xcc, 0xff,
        ]);
        let text = id.to_string();
        assert_eq!(text, "dead00112233445566778899aabbccff");
        assert_eq!(text.len(), 32);
        assert_eq!(text.parse::<NodeId>().unwrap(), id);
        // Serde stable as a hex string (canonical over-the-wire form).
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"dead00112233445566778899aabbccff\"");
        let back: NodeId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
        assert!("xyz".parse::<NodeId>().is_err());
    }

    #[test]
    fn core_node_id_conversions_roundtrip() {
        // Bidirectional From impls: same 16 bytes, no semantic mixing.
        let core = nodaric_core::identity::NodeId::from_bytes([
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ]);
        let raft = NodeId::from(core);
        assert_eq!(raft.0, *core.as_bytes());
        let back = nodaric_core::identity::NodeId::from(raft);
        assert_eq!(back, core);
        assert_eq!(NodeId::from(&core), raft);
        assert_eq!(nodaric_core::identity::NodeId::from(&raft), core);
        // Hex text form identical (same bytes, same display logic).
        assert_eq!(raft.to_string(), core.to_string());
    }

    #[test]
    fn group_id_is_stable_and_range_order() {
        // Determinism: same range start -> same GroupId.
        assert_eq!(group_id_for_range(b"m-a"), group_id_for_range(b"m-a"));
        // Different range starts (A < B) -> different ids.
        assert_ne!(group_id_for_range(b"m-a"), group_id_for_range(b"m-b"));
        assert_ne!(group_id_for_range(b""), group_id_for_range(b"m-a"));
        // GroupId is a BLAKE3 hash, NOT sorted by keyspace: a
        // lexicographically smaller boundary can have the larger id.
        // Only determinism + distinguishability of boundaries is guaranteed.
        assert_eq!(
            group_id_for_range(b"m-a"),
            GroupId({
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&blake3::hash(b"m-a").as_bytes()[..8]);
                u64::from_be_bytes(bytes)
            })
        );
    }
}
