//! Bucket-Operationen der S3-Oberflaeche (Plan 3, Task 10).
//!
//! Der [`S3Backend`]-Trait ist die Naht zwischen der S3-Handler-Welt und dem
//! Knoten: nodaric-s3 darf `nodaric-config`/`nodaric-meta` NICHT kennen
//! (Zyklus ueber `S3User` in nodaric-config), daher bekommt der Knoten
//! (nodaric-node) die Implementierung — Config-Rolle (client_write) +
//! MetaService (Leere-Check) — und reicht sie als `Arc<dyn S3Backend>` an
//! [`crate::routes::s3_router`]. Muster wie `RaftInstance` in raftbase
//! (BoxFuture-Trait, dort privat).
//!
//! Hier liegen zudem die Antwort-XMLs von ListBuckets und
//! GetBucketLocation (Form nach S3-Spec; task-10-report Abschnitt 3).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use crate::users::S3User;
use crate::xml::S3Error;

/// Geblockte Zukunft (wie `nodaric_raftbase::http::BoxFuture` — das Crate ist
/// hier kein Kandidat, der Typ ist drei Zeilen).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Ein Bucket fuer ListBuckets (Projektion des Config-`BucketInfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketEntry {
    pub name: String,
    /// Erstellungszeit in Sekunden seit der Epoch (wie in der Config-SM).
    pub created_at: u64,
    pub owner: String,
}

/// Die Backend-Seite der S3-Handler. Der Knoten implementiert sie gegen
/// `ConfigRole` + `MetaService`; Fehler kommen schon als [`S3Error`] zurück
/// (das Mapping Config-Code -> S3-Code sitzt im Knoten, dort sind die Codes).
pub trait S3Backend: Send + Sync + 'static {
    /// Lokale S3-Benutzer (SigV4-Suche, Task-8-Register).
    fn s3_users(&self) -> BoxFuture<'static, BTreeMap<String, S3User>>;

    /// CreateBucket: Config-`client_write` (`AddBucketWithFactor`, Faktor
    /// Default 3 — S3 sendet keinen Faktor, die Admin-Route setzt den echten).
    fn create_bucket(&self, name: String, owner: String)
        -> BoxFuture<'static, Result<(), S3Error>>;

    /// DeleteBucket: Leere-Check gegen das Objektregister (Prefix
    /// `bucket\0`, limit=1) VOR `RemoveBucket` (Ledger H-a).
    fn delete_bucket(&self, name: String) -> BoxFuture<'static, Result<(), S3Error>>;

    /// Existiert der Bucket? (HEAD, GetBucketLocation.)
    fn bucket_exists(&self, name: String) -> BoxFuture<'static, bool>;

    /// Alle Buckets (ListBuckets).
    fn list_buckets(&self) -> BoxFuture<'static, Vec<BucketEntry>>;

    // -- Objekt-Operationen (Plan 3, Task 11) — implementiert der Knoten
    // gegen die Task-5/6-Pipelines; Fehler kommen schon als [`S3Error`]
    // zurueck (Mapping Pipeline-Fehler -> S3-Code sitzt im Knoten).

    /// Objekt anlegen (PutObject): streamt `body` unangebrochen in die
    /// Pipeline (Fragmente <= 16 MiB, ETag = MD5). Der Replikationsfaktor
    /// kommt aus dem Bucket-Register (Ledger H2) — der Knoten liest ihn
    /// aus der committeten Config-Map. Auf einem Meta-Follower forwardet
    /// der Knoten die Register-Zeile genau einmal an den Leader (G1-
    /// Register-Route, task-10-report §6).
    fn put_object(
        &self,
        bucket: String,
        key: String,
        content_type: Option<String>,
        body: axum::body::Body,
    ) -> BoxFuture<'static, Result<crate::objects::ObjectPut, S3Error>>;

    /// Objekt lesen (GetObject): `range` wird vom Knoten gegen die
    /// Register-Groesse aufgelöst (unerfuellbar -> InvalidRange/416);
    /// `None` = ganzer Inhalt.
    fn get_object(
        &self,
        bucket: String,
        key: String,
        range: Option<crate::objects::ByteRange>,
    ) -> BoxFuture<'static, Result<crate::objects::ObjectGet, S3Error>>;

    /// Objekt-Metadata (HeadObject) — kein Chunk-Fetch (Register-Zeile
    /// reicht fuer s3fs-Attribut-Caching).
    fn head_object(
        &self,
        bucket: String,
        key: String,
    ) -> BoxFuture<'static, Result<crate::objects::ObjectMeta, S3Error>>;

    /// Objekt loeschen (DeleteObject): idempotent — `Ok(false)` = fehlte
    /// (keine Nebenwirkung); die S3-Schicht antwortet in jedem Fall 204.
    fn delete_object(
        &self,
        bucket: String,
        key: String,
    ) -> BoxFuture<'static, Result<bool, S3Error>>;

    /// ListObjectsV2: Cross-Shard-Merge ueber alle den Bucket-Präfix
    /// schneidenden Meta-Shards (`nodaric_meta::api::merged_prefix_scan`
    /// auf der Knotenseite); Roh-Keys werden auf S3-Form zurueckgemappt
    /// (`bucket\0key` -> `key`).
    fn list_objects_v2(
        &self,
        bucket: String,
        params: crate::objects::ListParams,
    ) -> BoxFuture<'static, Result<crate::objects::ListOutcome, S3Error>>;

    // -- Multipart-Operationen (Plan 3, Task 12) — implementiert der Knoten
    // gegen die Task-12-Pipeline (Session-Zeile unter `!uploads/...`,
    // Part-Chunks, Manifest-Montage, Register-Commit); Fehler kommen schon
    // als [`S3Error`] zurueck (Mapping Pipeline-Fehler -> S3-Code sitzt im
    // Knoten). Der Bucket-FAKTOR geht dort als `replication` in die
    // Pipeline (Ledger H2 — auch fuer die Part-Platzierung).

    /// CreateMultipartUpload: schreibt die offene Session-Zeile via
    /// internem Pfad (`client_write`/G1-Register-Route — die oeffentliche
    /// Meta-API sperrt `!`-Praefixe; Task-4-Review). `upload_id` wurde von
    /// der S3-Schicht erzeugt (16 Hex, OS-Zufall).
    fn create_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<(), S3Error>>;

    /// UploadPart: Part <= 16 MiB als EIN Fragment (r-fache Replikation mit
    /// fsync-Ack), Session-Zeile updaten (gleiche Nummer ueberschreibt).
    /// ETag = MD5 des Parts.
    fn upload_part(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        part_number: u32,
        body: axum::body::Body,
    ) -> BoxFuture<'static, Result<crate::multipart::PartPut, S3Error>>;

    /// ListParts: Session-Zeile (nur open — sonst NoSuchUpload); Parts
    /// sortiert nach part_number.
    fn list_parts(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<crate::multipart::PartsList, S3Error>>;

    /// CompleteMultipartUpload: Manifest aus den Parts bauen (kein
    /// Re-Streaming), Manifest-Chunk r-fach replizieren, EIN Register-Commit
    /// (ETag `md5-N`), Session-Zeile loeschen. `parts` wurde aus dem
    /// Complete-XML geparst (Quotes gestrippt).
    fn complete_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        parts: Vec<crate::multipart::CompletePart>,
    ) -> BoxFuture<'static, Result<crate::multipart::CompleteOut, S3Error>>;

    /// AbortMultipartUpload: Session-Zeile loeschen (einzige Aktion — die
    /// Part-Chunks werden als Waisen liegen gelassen und von der
    /// Waisen-GC eingesammelt, Ledger H1: content-addressed Store).
    /// `Ok(false)` = Zeile fehlte/tot (S3-Schicht: 404
    /// NoSuchUpload — dokumentierte Wahl statt 409).
    fn abort_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<bool, S3Error>>;
}

/// ListBuckets-XML (GET /v1/s3/): `caller` ist der Access-Key des
/// authentifizierten Benutzers (Owner-Feld der Antwort).
pub fn list_buckets_xml(buckets: &[BucketEntry], caller: &str) -> String {
    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str("<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n");
    out.push_str(&format!(
        "  <Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>\n",
        xml_escape(caller),
        xml_escape(caller)
    ));
    out.push_str("  <Buckets>\n");
    for b in buckets {
        out.push_str(&format!(
            "    <Bucket>\n      <Name>{}</Name>\n      <CreationDate>{}</CreationDate>\n    </Bucket>\n",
            xml_escape(&b.name),
            iso8601(b.created_at)
        ));
    }
    out.push_str("  </Buckets>\n</ListAllMyBucketsResult>\n");
    out
}

/// GetBucketLocation-XML: der Plan legt `us-east-1` als Constraint fest.
pub fn location_xml() -> String {
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">us-east-1</LocationConstraint>\n".to_string()
}

/// XML-Escape fuer Element-Text (`&`, `<`, `>`, `"`, `'`). Bucket-Namen sind
/// DNS-safe, aber die Kante kodiert nicht, WAS dort landet.
pub(crate) fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

/// Epoch-Millisekunden -> HTTP-Datum (RFC 7231: `EEE, dd MMM yyyy HH:mm:ss
/// GMT`) fuer `Last-Modified` (T10-Uebergabe (c): zweiter Helfer neben
/// `iso8601` — dieselbe Zivil-Datum-Urechnung, aber das HTTP-Wireformat).
/// Wochentag: 1970-01-01 war ein Donnerstag.
pub fn http_date(epoch_ms: u64) -> String {
    // Days[0] = Donnerstag (Epoche).
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let secs = (epoch_ms / 1000) as i64;
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (hour, minute, sec) = (rem / 3600, (rem / 60) % 60, rem % 60);
    let (year, month, day) = civil_from_days(days);
    let weekday = DAYS[days.rem_euclid(7) as usize];
    format!(
        "{weekday}, {day:02} {} {year:04} {hour:02}:{minute:02}:{sec:02} GMT",
        MONTHS[(month - 1) as usize]
    )
}

/// Epoch-Sekunden -> ISO8601 (`YYYY-MM-DDTHH:MM:SSZ`) fuer `<CreationDate>`
/// und `<LastModified>` der Objekt-Liste. Zivil-Datum aus Tagen
/// (Hinnant-Algorithmus) — kein chrono im Workspace.
pub fn iso8601(epoch_secs: u64) -> String {
    let secs = epoch_secs as i64;
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (hour, minute, sec) = (rem / 3600, (rem / 60) % 60, rem % 60);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{sec:02}Z")
}

/// Zivil-Datum aus der Tagezahl seit 1970-01-01 (negative Werte erlaubt).
fn civil_from_days(z: i64) -> (i64, u64, u64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
    let year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let month = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ISO8601-Urechnung gegen handgerechnete Fixpunkte (Epochen-Rechnung
    /// unabhaengig von der Impl): Epochen-Null, ein Schalttag und der
    /// aktuelle Plan-Tag.
    #[test]
    fn iso8601_fixpunkte() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00Z");
        // 2024-01-01 = 1704067200; +59 Tage = 29.02.2024 (Schaltjahr).
        assert_eq!(iso8601(1709164800), "2024-02-29T00:00:00Z");
        // 2026-01-01 = 1767225600; +338 Tage = 05.12.2026.
        assert_eq!(iso8601(1796428800), "2026-12-05T00:00:00Z");
        // Tageszeitanteile: 2024-01-01 + 12 h + 34 min + 5 s.
        assert_eq!(iso8601(1704112445), "2024-01-01T12:34:05Z");
    }

    /// ListBuckets-XML: Wurzel + Namespace + Owner (Anrufer) + je Bucket
    /// Name/CreationDate; Sonderzeichen werden escaped.
    #[test]
    fn list_buckets_xml_form() {
        let buckets = vec![BucketEntry {
            name: "medien".into(),
            created_at: 1796428800,
            owner: "AK".repeat(10),
        }];
        let xml = list_buckets_xml(&buckets, "ANRUERER0000000000");
        assert!(
            xml.contains(
                "<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            ),
            "{xml}"
        );
        assert!(xml.contains("<ID>ANRUERER0000000000</ID>"), "{xml}");
        assert!(xml.contains("<Name>medien</Name>"), "{xml}");
        assert!(
            xml.contains("<CreationDate>2026-12-05T00:00:00Z</CreationDate>"),
            "{xml}"
        );
        // Leere Liste: Wurzeln bleiben, Buckets-Container leer.
        let empty = list_buckets_xml(&[], "AK");
        assert!(empty.contains("<ListAllMyBucketsResult"), "{empty}");
        assert!(empty.contains("<Buckets>\n  </Buckets>"), "{empty}");
        // Escape: kein Bucket-Name entkommt als Roh-XML.
        let sneaky = vec![BucketEntry {
            name: "a<b>&c".into(),
            created_at: 0,
            owner: "o".into(),
        }];
        let xml = list_buckets_xml(&sneaky, "o");
        assert!(xml.contains("<Name>a&lt;b&gt;&amp;c</Name>"), "{xml}");
    }

    /// Location-XML: us-east-1-Constraint (Plan-Vorgabe).
    #[test]
    fn location_xml_form() {
        let xml = location_xml();
        assert!(xml.contains("<LocationConstraint"), "{xml}");
        assert!(xml.contains("us-east-1</LocationConstraint>"), "{xml}");
    }

    /// xml_escape deckt die fuenf XML-Sonderzeichen ab.
    #[test]
    fn escape_sonderzeichen() {
        assert_eq!(xml_escape("&<>\"'"), "&amp;&lt;&gt;&quot;&apos;");
        assert_eq!(xml_escape("plain"), "plain");
    }

    /// HTTP-Datum (RFC 7231) gegen handgerechnete Fixpunkte: Epochen-Null
    /// (Donnerstag), 2024-01-01 (Montag), 2026-12-05 (Samstag) + Tageszeit.
    #[test]
    fn http_date_fixpunkte() {
        assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(
            http_date(1_704_067_200_000),
            "Mon, 01 Jan 2024 00:00:00 GMT"
        );
        assert_eq!(
            http_date(1_796_428_800_000),
            "Sat, 05 Dec 2026 00:00:00 GMT"
        );
        // 2026-12-05 + 12 h + 34 min + 5 s.
        assert_eq!(
            http_date(1_796_474_045_000),
            "Sat, 05 Dec 2026 12:34:05 GMT"
        );
        // Millisekunden-Anteil wird abgeschnitten (Sekunden-Raster).
        assert_eq!(
            http_date(1_796_474_045_999),
            "Sat, 05 Dec 2026 12:34:05 GMT"
        );
    }
}
