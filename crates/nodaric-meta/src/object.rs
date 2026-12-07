//! Objekt-Register und Manifest-Schemata (Plan 3 §A): das Objekt-Register
//! liegt als JSON-Zeile in der Meta-SM unter `object_key(bucket, key)`; das
//! Manifest ist ein unveränderlicher Content-Chunk, dessen kanonische Bytes
//! den `manifest_hash` des Registers bilden (BLAKE3 rechnet der Caller ueber
//! `manifest_bytes`). Upload-Session-Zeilen (Task 12) tragen das reservierte
//! Präfix `UPLOADS_PREFIX` — die oeffentliche Meta-API sperrt `!`-Praefixe
//! (api.rs, Test `reserved_prefix_blocked`).
//!
//! Codec-Vertrag: kanonische JSON-Bytes (serde_json; Feldreihenfolge =
//! Deklarationsreihenfolge, damit derselbe Wert immer dieselben Bytes ergibt).
//! Parser streng wie der Snapshot-Parser (T7): angehaengte Bytes,
//! abgeschnittene Objekte und Muell -> Err.

use nodaric_raftbase::NodeId;
use serde::{Deserialize, Serialize};

/// Reserviertes Präfix der Upload-Session-Zeilen in der Meta-SM (Task 12):
/// Key-Form `!uploads/{bucket}/{key}/{uploadId}`. Die oeffentliche Meta-API
/// lehnt prefix/path mit fuehrendem `!` mit 400 ab (api.rs).
pub const UPLOADS_PREFIX: &[u8] = b"!uploads/";

/// Objekt-Register-Zeile (Wert der Meta-SM unter `object_key(bucket, key)`):
/// die einzige Wahrheit ueber ein Objekt (Plan 3 §A). JSON-Kanonik:
/// `content_type` darf fehlen oder null sein — beide Formen parsen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectRegister {
    /// Gesamtgroesse des Objekts in Bytes.
    pub size: u64,
    /// S3-ETag (einteilig: MD5 des Inhalts; Multipart: `md5-N`).
    pub etag: String,
    /// BLAKE3 ueber die kanonischen Manifest-Bytes (`manifest_bytes`).
    pub manifest_hash: [u8; 32],
    /// Erstellungs-/Überschreibzeit in ms seit der Epoch.
    pub mtime_ms: u64,
    /// Optionaler Content-Type (s3fs-Attribut-Caching); fehlt = unbekannt.
    #[serde(default)]
    pub content_type: Option<String>,
}

/// Ein Manifest-Eintrag: ein Fragment mit festen Besitzern — bei Platzierung
/// festgehalten (E13), nicht zur Laufzeit aus dem Ring berechnet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    /// Start-Offset des Fragments im Objekt.
    pub offset: u64,
    /// Laenge des Fragments in Bytes.
    pub len: u64,
    /// BLAKE3 ueber die Fragment-Bytes.
    pub hash: [u8; 32],
    /// Besitzer-Knoten (raftbase-NodeId, serde = 32-stelliges Hex); die 16
    /// Bytes sind byte-identisch zu `nodaric_data::placement::NodeId`.
    pub owners: Vec<NodeId>,
}

/// Unveränderliches Manifest eines Objekts. V1: `version = 1`, `prev = None`.
/// Ein V2-Manifest (Rebuild-Owner-Wechsel) referenziert seinen Vorgaenger
/// ueber `prev` (Hash seiner Bytes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Schemaversion (aktuell V1 = 1).
    pub version: u8,
    /// Hash des Vorgaenger-Manifests (V1 = None).
    #[serde(default)]
    pub prev: Option<[u8; 32]>,
    /// Fragmente, sortiert nach `offset` (Schreibpfad-Vertrag, Task 5).
    pub entries: Vec<ManifestEntry>,
}

/// Kanonische JSON-Bytes eines Manifests. Der BLAKE3 dieser Bytes ist das
/// `manifest_hash` im Objekt-Register.
pub fn manifest_bytes(m: &Manifest) -> Vec<u8> {
    serde_json::to_vec(m).expect("Manifest ist serialisierbar")
}

/// Strenger Gegenstueck zu `manifest_bytes` (T7-Muster): Muell, Anhang oder
/// abgeschnittene Bytes -> Err.
pub fn parse_manifest(bytes: &[u8]) -> Result<Manifest, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// Kanonische JSON-Bytes des Objekt-Registers (Wert-Zeile der Meta-SM).
pub fn register_bytes(r: &ObjectRegister) -> Vec<u8> {
    serde_json::to_vec(r).expect("ObjectRegister ist serialisierbar")
}

/// Strenger Parser fuer `register_bytes` (gleiche Strictness wie
/// `parse_manifest`). Auch Discriminator der Keyspace-Sperre in api.rs
/// (Plan 5 Task 3): was hier strict parst, gehoert dem Datenpfad — die
/// oeffentliche Meta-API liest/schreibt/loescht/listet solche Zeilen nicht.
pub fn parse_register(bytes: &[u8]) -> Result<ObjectRegister, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// SM-Schluessel des Objekt-Registers: `bucket ++ [0x00] ++ key` — gleiche
/// Kodierung wie `MetaKey::encode` (api.rs). NUL-Regeln wie dort: bucket und
/// key duerfen kein NUL-Byte enthalten — die oeffentliche API lehnt solche
/// Eingaben mit 400 ab, ehe diese Funktion erreicht wird; wer direkt in die
/// SM schreibt, prueft selbst (zwei NUL-tragende Paare ergaben sonst
/// denselben Bytestring und liessen Buckets im Praefix-Raum verschmelzen).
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

    /// Brief Step 1: Roundtrip inkl. leerer entries und binärer Hashes;
    /// Strictness wie der T7-Snapshot-Parser (Anhang/Muell/Abbruch -> Err).
    #[test]
    fn manifest_roundtrip() {
        // V1-Form: version=1, prev=None, leere entries.
        let empty = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&empty);
        assert_eq!(parse_manifest(&bytes).unwrap(), empty);

        // Alle Felder: prev-Referenz, binäre Hashes (0x00/0xFF), Owner-Sets.
        let m = Manifest {
            version: 1,
            prev: Some([0xAB; 32]),
            entries: vec![
                ManifestEntry {
                    offset: 0,
                    len: 16 * 1024 * 1024,
                    hash: [0x00; 32],
                    owners: vec![node(1), node(2), node(3)],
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
                },
            ],
        };
        let bytes = manifest_bytes(&m);
        assert_eq!(
            parse_manifest(&bytes).unwrap(),
            m,
            "vollstaendiger Roundtrip"
        );
        // Kanonisch: derselbe Wert ergibt immer dieselben Bytes.
        assert_eq!(manifest_bytes(&m), bytes, "serde_json ist deterministisch");

        // Streng wie T7: Anhang nach dem Wert -> Err.
        let mut garbage = bytes.clone();
        garbage.extend_from_slice(b" {}");
        assert!(parse_manifest(&garbage).is_err(), "Anhang wird abgelehnt");
        // Abgeschnitten -> Err.
        let truncated = bytes[..bytes.len() - 1].to_vec();
        assert!(parse_manifest(&truncated).is_err(), "abgeschnittenes JSON");
        // Leerer Input und kein-Objekt -> Err.
        assert!(parse_manifest(b"").is_err());
        assert!(parse_manifest(b"null").is_err(), "null ist kein Manifest");
    }

    /// Brief Step 1: alle Felder, content_type None (seriellisiert UND als
    /// fehlendes Feld); Strictness wie `parse_manifest`.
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
        assert_eq!(register_bytes(&r), bytes, "deterministisch");

        // content_type None: Roundtrip; als fehlendes Feld ebenfalls gueltig.
        let r2 = ObjectRegister {
            content_type: None,
            ..r.clone()
        };
        assert_eq!(parse_register(&register_bytes(&r2)).unwrap(), r2);
        let mut v = serde_json::to_value(&r2).unwrap();
        v.as_object_mut().unwrap().remove("content_type");
        let parsed: ObjectRegister = serde_json::from_value(v).unwrap();
        assert_eq!(parsed, r2, "fehlendes content_type = None (serde(default))");

        // Strictness: Anhang und kein-Objekt -> Err.
        let mut garbage = register_bytes(&r);
        garbage.push(b'}');
        assert!(parse_register(&garbage).is_err(), "Anhang wird abgelehnt");
        assert!(parse_register(b"[]").is_err(), "Liste ist kein Register");
    }

    /// Brief Step 1 (Muster aus T9 `meta_key_encode_und_nul_ablehnung`):
    /// Kodierung `bucket ++ [0] ++ key`; NUL-Regeln wie `MetaKey::encode`.
    #[test]
    fn object_key_nul_regeln() {
        // Gleiche Kodierung wie MetaKey::encode.
        assert_eq!(object_key("b", "p"), b"b\0p".to_vec());
        assert_eq!(object_key("", ""), vec![0u8]);
        // Byte-getreu: Gross/Kleinschreibung und Pfad-Slashes bleiben erhalten.
        assert_eq!(
            object_key("Bucket", "a//b.txt"),
            b"Bucket\0a//b.txt".to_vec()
        );
        // Praefix-Eindeutigkeit durch die NUL-Trennung.
        assert_ne!(object_key("b", "p"), object_key("bp", ""));
        // NUL-freie Eingaben: identisch zu MetaKey::encode.
        assert_eq!(
            object_key("b", "p"),
            crate::api::MetaKey::encode("b", "p").unwrap()
        );
        // NUL-Regeln wie MetaKey::encode: die oeffentliche API lehnt NUL mit
        // 400 ab (encode -> None); ohne diese Grenze wuerde object_key nicht
        // eindeutig sein — dieselbe Verschmelzung wie in T9:
        assert_eq!(
            object_key("b\0", "p"),
            object_key("b", "\0p"),
            "NUL in bucket oder key laesst zwei Paare verschmelzen — deshalb 400 an der API"
        );
        assert_eq!(crate::api::MetaKey::encode("b\0", "p"), None);
        assert_eq!(crate::api::MetaKey::encode("b", "p\0q"), None);
    }
}
