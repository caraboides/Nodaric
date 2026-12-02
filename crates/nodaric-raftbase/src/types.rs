//! Identitäts- und Gruppentypen der Meta-Daten-Ebene.
//!
//! Konvention für openraft: `C::NodeId = NodeId`, `C::Node = NodeInfo`.

/// Kennung eines Nodes: 16 Bytes, kanonische Textform ist 32-stelliges
/// Lowercase-Hex. Ordnung/Hashing erfolgen über die Bytes.
///
/// Identität bleibt immer der 16-Byte-Wert (design.md: keine u64-Ableitungen
/// für Identität); `openraft_node_id` liefert höchstens eine Anzeige-Kennung.
/// Serde stabil als Hex-String, analog zu `nodaric-core::identity::NodeId`.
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
            return Err("NodeId braucht 32 Hex-Zeichen".into());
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

// --- Konvertierung zur Core-Identität (Ledger-Ruling Task 2/P1) ---
// Beide NodeIds tragen dieselben 16 Bytes; die Implementierungen liegen hier
// (und nicht in nodaric-config), weil die Orphan-Rule Fremdtyp-Impls sonst
// nicht erlaubt.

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

/// Netzwerkinformation eines Raft-Knotens (`C::Node`), serde-fähig.
/// `Default` nur im Test: openrafts Test-Suite verlangt `C::Node: Default`;
/// produktiv soll ein NodeInfo nie "leer" erzeugt werden koennen.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(test, derive(Default))]
pub struct NodeInfo {
    /// Adresse, über die der Knoten erreichbar ist (z. B. "host:port").
    pub addr: String,
}

/// Kennung einer Replica-Gruppe. Gruppiert Ranges per Hash; ordnet sie nicht.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct GroupId(pub u64);

/// Gruppen-Kennung eines Range-Starts: BLAKE3 über die Start-Bytes,
/// erste 8 Bytes big-endian als u64.
///
/// Deterministisch (gleicher Start -> gleiche ID), aber ein Hash: keine
/// Ordnung zum Keyspace, Grenzen werden nur unterschieden.
pub fn group_id_for_range(start: &[u8]) -> GroupId {
    let digest = blake3::hash(start);
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest.as_bytes()[..8]);
    GroupId(u64::from_be_bytes(bytes))
}

/// u64-Kennung eines Nodes nur für Anzeige/Stats (Logs, Metriken).
///
/// Nicht für Identität oder Wire-Formate verwenden — dort zählt der
/// 16-Byte-Wert (design.md: keine u64-Ableitungen für Identität).
pub fn openraft_node_id(n: &NodeId) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&n.0[..8]);
    u64::from_be_bytes(bytes)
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
        // Serde stabil als Hex-String (over-the-wire kanonische Form).
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"dead00112233445566778899aabbccff\"");
        let back: NodeId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
        assert!("xyz".parse::<NodeId>().is_err());
    }

    #[test]
    fn core_node_id_conversions_roundtrip() {
        // Bidirektionale From-Impls: gleiche 16 Bytes, keine semantische Mischung.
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
        // Hex-Textform identisch (gleiche Bytes, gleiche Display-Logik).
        assert_eq!(raft.to_string(), core.to_string());
    }

    #[test]
    fn group_id_is_stable_and_range_order() {
        // Determinismus: gleicher Range-Start -> gleiche GroupId.
        assert_eq!(group_id_for_range(b"m-a"), group_id_for_range(b"m-a"));
        // Unterschiedliche Range-Starts (A < B) -> unterschiedliche IDs.
        assert_ne!(group_id_for_range(b"m-a"), group_id_for_range(b"m-b"));
        assert_ne!(group_id_for_range(b""), group_id_for_range(b"m-a"));
        // GroupId ist ein BLAKE3-Hash, NICHT nach Keyspace sortiert: eine
        // lexikografisch kleinere Grenze kann die groessere ID haben.
        // Gewaehrleistet ist nur Determinismus + Unterscheidbarkeit der Grenzen.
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
