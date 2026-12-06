//! Upload-Session-Zeilen (Plan 3, Task 12): das Multipart-Register liegt als
//! JSON-Zeile in der Meta-SM unter `session_key(bucket, key, uploadId)` —
//! Key-Form `!uploads/{bucket}/{key}/{uploadId}` (reserviertes
//! [`UPLOADS_PREFIX`](crate::object::UPLOADS_PREFIX), Task 4). Die Zeile ist
//! die Wahrheit ueber einen laufenden/absolvierten Multipart-Upload bis zum
//! Register-Commit von `CompleteMultipartUpload` — danach ist das Objekt-
//! Register die Wahrheit und die Zeile wird geloescht.
//!
//! Codec-Vertrag wie [`crate::object`]: kanonische JSON-Bytes (serde_json;
//! Feldreihenfolge = Deklarationsreihenfolge), Parser streng (angehaengte
//! Bytes, abgeschnittene Objekte und Muell -> Err).
//!
//! **Key-Sicherheit (Befund Task-4-Review, hier nachgebaut):**
//! `!uploads/...` traegt per Konstruktion KEIN NUL-Byte — bucket und key
//! sind an den S3-Kanten NUL-frei (valid_bucket_name/valid_object_key), die
//! uploadId ist reines Hex. Die oeffentliche Meta-API sperrt fuehrende `!`
//! (api.rs `is_reserved_prefix`, Test `reserved_prefix_blocked`); der
//! oeffentliche S3-Put schreibt `bucket\0key` (NUL-haltig) — eine
//! Ueberschneidung mit `!uploads/...` ist damit strukturell ausgeschlossen.
//! Sessions sind nur ueber den internen Pfad (Gruppen-`client_write` bzw.
//! die G1-Register-Route) schreibbar.
//!
//! **Parse-Regel (Injektivitaet):** bucket = erstes Segment (ohne `/` —
//! axum-Routensegment), uploadId = letztes Segment (16 Hex, ohne `/`), key =
//! die Mitte (darf `/` enthalten). Zwei verschiedene (bucket, key, uploadId)
//! ergeben daher verschiedene Keys.
//!
//! **Feldnotizen (Brief-Schema + Task-12-Vertrag):** `len` == `size` (ein
//! Part ist EIN Fragment <= 16 MiB — beide Felder bleiben der Brief-Schema
//! treu). `md5` (16 Bytes) ist zusaetzlich zum BLAKE3-`hash` noetig fuer die
//! Multipart-ETag-Regel `md5(concat der Part-MD5s)-N`. `owners` sind die
//! bei der Platzierung festgehaltenen Knoten (E13) — der Sweeper (Waisen-
//! GC) loescht die Part-Chunks ueber diese Owner; Abort loescht nur die
//! Zeile (Ledger H1 — die Parts werden als Waisen eingesammelt).

use nodaric_raftbase::NodeId;
use serde::{Deserialize, Serialize};

use crate::object::UPLOADS_PREFIX;

/// Phase einer Upload-Session (S3: open -> completed | aborted).
///
/// Schreibpfad-Realitaet (Task-12-Fix): nur `Open` wird geschrieben —
/// Complete UND Abort loeschen die Zeile direkt (Register ist die Wahrheit
/// bzw. Waisen-GC fuer die Parts). `Aborted`/`Completed` sind daher
/// DEFENSIV: der Codec parst sie (Residuum-Abwehr), aber kein eigener Weg
/// schreibt sie.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionPhase {
    /// Laeuft: Parts werden hochgeladen. Die einzige Phase, die die
    /// Schreibpfade erzeugen (Create/UploadPart).
    Open,
    /// DEFENSIV-ONLY: kein Schreibpfad erzeugt diese Phase — Abort loescht
    /// die Zeile direkt (Zeilen-Only-Loeschung, Ledger H1; die Parts gehen
    /// an die Waisen-GC). Geparst wird sie trotzdem (eine von Hand gesetzte
    /// oder zukuendftige Zeile darf den Lesern nicht brechen).
    Aborted,
    /// DEFENSIV-ONLY: kein Schreibpfad erzeugt diese Phase — Complete
    /// loescht die Zeile nach dem Register-Commit (das Register ist die
    /// Wahrheit). Geparst wird sie trotzdem (Residuum-Abwehr: ueberlebende
    /// Zeilen muessen lesbar bleiben, Phase egal).
    Completed,
}

/// Ein geladener Part — bei der Platzierung festgehaltene Owner (E13),
/// BLAKE3-Hash fuer den Chunk-Store, MD5 fuer die Multipart-ETag-Regel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartMeta {
    /// Part-Nummer (S3-Bereich 1..=10000; beim Upload zugewiesen).
    pub part_number: u32,
    /// Kumulativer Start-Offset im Objekt — bei jedem Upload-Update ueber
    /// alle Parts neu berechnet (sortiert nach part_number); der endgueltige
    /// Offset steht so immer im Stand der aktuellen Part-Menge.
    pub offset: u64,
    /// Fragment-Laenge in Bytes — ein Part ist ein Fragment (len == size).
    pub len: u64,
    /// BLAKE3 ueber die Part-Bytes (Storage-Key des Chunk-Store-Chunks).
    pub hash: [u8; 32],
    /// MD5 ueber die Part-Bytes (S3-Part-ETag; Multipart-Regel:
    /// `md5(concat der Part-MD5s)-N`).
    pub md5: [u8; 16],
    /// Part-Groesse in Bytes (== len — Brief-Schema; ein Part ist ein
    /// Fragment, daher keine Abweichung moeglich).
    pub size: u64,
    /// Besitzer-Knoten der Platzierung (dieselbe Form wie
    /// `ManifestEntry::owners`) — der Sweeper (Waisen-GC) loescht die
    /// Part-Chunks ueber diese Owner (T2-Route); Abort loescht nur die
    /// Zeile (Ledger H1 — die Parts werden als Waisen eingesammelt).
    pub owners: Vec<NodeId>,
}

/// Eine Upload-Session-Zeile (Wert der Meta-SM unter `session_key`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRow {
    /// Phase der Session.
    pub phase: SessionPhase,
    /// Erstellungszeit in ms seit der Epoch — Altersgrundlage des Sweeps
    /// (`upload_sweep_age`).
    pub created_at_ms: u64,
    /// Geladene Parts (Upload-Reihenfolge; ListParts sortiert nach
    /// part_number).
    pub parts: Vec<PartMeta>,
}

/// SM-Schluessel einer Upload-Session: `!uploads/{bucket}/{key}/{uploadId}`.
/// NUL-Regeln wie `object_key`: bucket/key duerfen kein NUL enthalten, die
/// uploadId darf kein `/` oder NUL enthalten — die oeffentlichen Kanten
/// (S3-Handler) pruefen das, ehe diese Funktion erreicht wird; wer direkt in
/// die SM schreibt, prueft selbst.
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

/// Kanonische JSON-Bytes einer Session-Zeile (Wert der Meta-SM).
pub fn session_bytes(row: &SessionRow) -> Vec<u8> {
    serde_json::to_vec(row).expect("SessionRow ist serialisierbar")
}

/// Strenger Parser fuer `session_bytes` (gleiche Strictness wie
/// `parse_register`/`parse_manifest`): Muell, Anhang oder abgeschnittene
/// Bytes -> Err.
pub fn parse_session(bytes: &[u8]) -> Result<SessionRow, serde_json::Error> {
    serde_json::from_slice(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(b: u8) -> NodeId {
        NodeId([b; 16])
    }

    /// Brief Step 1 (Codec): Roundtrip aller Felder inkl. binärer Hashes und
    /// Owner-Sets; Strictness wie der T7-Snapshot-Parser.
    #[test]
    fn session_row_roundtrip() {
        let empty = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 1_764_979_200_000,
            parts: vec![],
        };
        let bytes = session_bytes(&empty);
        assert_eq!(parse_session(&bytes).unwrap(), empty);

        // Volle Zeile: alle Phasen-Formen, Parts mit len/size-Paritaet.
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
                },
                PartMeta {
                    part_number: 2,
                    offset: 16 * 1024 * 1024,
                    len: 7,
                    hash: [0xFF; 32],
                    md5: [0x01; 16],
                    size: 7,
                    owners: vec![node(9)],
                },
            ],
        };
        let bytes = session_bytes(&row);
        assert_eq!(parse_session(&bytes).unwrap(), row);
        assert_eq!(session_bytes(&row), bytes, "deterministisch");

        // Phasen-Namen auf der Wire: lowercase (S3-Naehe, Kanonik).
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["phase"], "completed");
        assert_eq!(json["parts"][0]["owners"][0].as_str().unwrap().len(), 32);

        // Strictness: Anhang, abgeschnitten, kein-Objekt -> Err.
        let mut garbage = bytes.clone();
        garbage.extend_from_slice(b" {}");
        assert!(parse_session(&garbage).is_err());
        let truncated = bytes[..bytes.len() - 1].to_vec();
        assert!(parse_session(&truncated).is_err());
        assert!(parse_session(b"").is_err());
        assert!(parse_session(b"null").is_err());
    }

    /// Key-Form: `!uploads/{bucket}/{key}/{uploadId}`; NUL-frei per
    /// Konstruktion (die Kanten pruefen bucket/key/uploadId); Parse-Regel
    /// (erstes Segment bucket, letztes uploadId, Mitte key) ist injektiv
    /// auch fuer keys mit `/`.
    #[test]
    fn session_key_form_und_injektivitaet() {
        assert_eq!(
            session_key("b", "dir/datei.bin", "0123456789abcdef"),
            b"!uploads/b/dir/datei.bin/0123456789abcdef".to_vec()
        );
        // Kein NUL-Byte anywhere — die strukturelle Sicherheit gegen
        // Verschmelzung mit `bucket\0key` (Task-4-Review-Befund).
        let k = session_key("buck\0et", "k\0ey", "i\0d");
        // Die Kante lehnt solche Eingaben ab (400); direkt gebaut enthaelt
        // der Key NUL — die oeffentliche Flaeche erreicht ihn nie.
        assert!(k.contains(&0u8), "direkte writes pruefen selbst");
        // Injektivitaet unter den Kanten-Regeln (bucket ohne `/`, uploadId
        // ohne `/` — beide an der Kante validiert): gleiche Bytes bedeuten
        // gleiches (bucket, key, uploadId) — erstes Segment bucket, letztes
        // uploadId, Mitte key.
        assert_ne!(session_key("b", "a/b", "01"), session_key("b", "a", "02"));
        assert_ne!(session_key("b", "a", "01"), session_key("c", "a", "01"));
        assert_ne!(session_key("b", "a/", "01"), session_key("b", "a", "01"));
    }
}
