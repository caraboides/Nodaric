//! Bucket operations of the S3 surface (Plan 3, Task 10).
//!
//! The [`S3Backend`] trait is the seam between the S3 handler world and the
//! node: nodaric-s3 must NOT know `nodaric-config`/`nodaric-meta`
//! (cycle via `S3User` in nodaric-config), so the node
//! (nodaric-node) provides the implementation — config role (client_write) +
//! MetaService (emptiness check) — and passes it as `Arc<dyn S3Backend>` to
//! [`crate::routes::s3_router`]. Pattern like `RaftInstance` in raftbase
//! (BoxFuture trait, there private).
//!
//! This file also holds the response XMLs of ListBuckets and
//! GetBucketLocation (form per S3 spec; task-10 report section 3).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use crate::users::S3User;
use crate::xml::S3Error;

/// Boxed future (like `nodaric_raftbase::http::BoxFuture` — that crate is
/// not a candidate here, the type is three lines).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One bucket for ListBuckets (projection of the config `BucketInfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketEntry {
    pub name: String,
    /// Creation time in seconds since the epoch (like in the config SM).
    pub created_at: u64,
    pub owner: String,
}

/// The backend side of the S3 handlers. The node implements it against
/// `ConfigRole` + `MetaService`; errors come back already as [`S3Error`]
/// (the mapping config code -> S3 code lives in the node, there the codes
/// are).
pub trait S3Backend: Send + Sync + 'static {
    /// Local S3 users (SigV4 lookup, Task-8 register).
    fn s3_users(&self) -> BoxFuture<'static, BTreeMap<String, S3User>>;

    /// CreateBucket: config `client_write` (`AddBucket` — the EC(2,1)
    /// default per the ec-hybrid plan, Task 7; S3 sends no protection
    /// parameter — replication stays the explicit opt-in via the admin
    /// route's factor).
    fn create_bucket(&self, name: String, owner: String)
        -> BoxFuture<'static, Result<(), S3Error>>;

    /// DeleteBucket: emptiness check against the object register (prefix
    /// `bucket\0`, limit=1) BEFORE `RemoveBucket` (Ledger H-a).
    fn delete_bucket(&self, name: String) -> BoxFuture<'static, Result<(), S3Error>>;

    /// Does the bucket exist? (HEAD, GetBucketLocation.)
    fn bucket_exists(&self, name: String) -> BoxFuture<'static, bool>;

    /// All buckets (ListBuckets).
    fn list_buckets(&self) -> BoxFuture<'static, Vec<BucketEntry>>;

    // -- Object operations (Plan 3, Task 11) — implemented by the node
    // against the Task-5/6 pipelines; errors come back already as [`S3Error`]
    // (mapping pipeline error -> S3 code lives in the node).

    /// Create object (PutObject): streams `body` unbroken into the
    /// pipeline (fragments <= 16 MiB, ETag = MD5). The replication factor
    /// comes from the bucket register (Ledger H2) — the node reads it
    /// from the committed config map. On a meta follower the
    /// node forwards the register row exactly once to the leader (G1
    /// register route, task-10 report §6).
    fn put_object(
        &self,
        bucket: String,
        key: String,
        content_type: Option<String>,
        body: axum::body::Body,
    ) -> BoxFuture<'static, Result<crate::objects::ObjectPut, S3Error>>;

    /// Read object (GetObject): STREAMING contract (Task 9) — the body
    /// comes back as fragment-sized chunks ([`crate::objects::ObjectBody`]);
    /// the node must NOT hold the whole object (memory bounded by the
    /// fragment size). `range` is resolved by the node against the
    /// register size (unsatisfiable -> InvalidRange/416);
    /// `None` = whole content.
    fn get_object(
        &self,
        bucket: String,
        key: String,
        range: Option<crate::objects::ByteRange>,
    ) -> BoxFuture<'static, Result<crate::objects::ObjectGet, S3Error>>;

    /// Object metadata (HeadObject) — no chunk fetch (register row
    /// suffices for s3fs attribute caching).
    fn head_object(
        &self,
        bucket: String,
        key: String,
    ) -> BoxFuture<'static, Result<crate::objects::ObjectMeta, S3Error>>;

    /// Delete object (DeleteObject): idempotent — `Ok(false)` = missing
    /// (no side effect); the S3 layer answers 204 in every case.
    fn delete_object(
        &self,
        bucket: String,
        key: String,
    ) -> BoxFuture<'static, Result<bool, S3Error>>;

    /// ListObjectsV2: cross-shard merge over all meta shards that the
    /// bucket prefix intersects (`nodaric_meta::api::merged_prefix_scan`
    /// on the node side); raw keys are mapped back to S3 form
    /// (`bucket\0key` -> `key`).
    fn list_objects_v2(
        &self,
        bucket: String,
        params: crate::objects::ListParams,
    ) -> BoxFuture<'static, Result<crate::objects::ListOutcome, S3Error>>;

    // -- Multipart operations (Plan 3, Task 12) — implemented by the node
    // against the Task-12 pipeline (session row under `!uploads/...`,
    // part chunks, manifest assembly, register commit); errors come back
    // already as [`S3Error`] (mapping pipeline error -> S3 code lives in the
    // node). The bucket FACTOR goes into the pipeline there as `replication`
    // (Ledger H2 — also for the part placement).

    /// CreateMultipartUpload: writes the open session row via
    /// internal path (`client_write`/G1 register route — the public
    /// meta API blocks `!` prefixes; Task-4 review). `upload_id` was
    /// generated by the S3 layer (16 hex, OS randomness).
    fn create_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<(), S3Error>>;

    /// UploadPart: part <= 16 MiB as ONE fragment (r-fold replication with
    /// fsync ack), update session row (same number overwrites).
    /// ETag = MD5 of the part.
    fn upload_part(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        part_number: u32,
        body: axum::body::Body,
    ) -> BoxFuture<'static, Result<crate::multipart::PartPut, S3Error>>;

    /// ListParts: session row (open only — otherwise NoSuchUpload); parts
    /// sorted by part_number.
    fn list_parts(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<crate::multipart::PartsList, S3Error>>;

    /// CompleteMultipartUpload: build manifest from the parts (no
    /// re-streaming), replicate manifest chunk r-fold, ONE register commit
    /// (ETag `md5-N`), delete session row. `parts` was parsed from the
    /// complete XML (quotes stripped).
    fn complete_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
        parts: Vec<crate::multipart::CompletePart>,
    ) -> BoxFuture<'static, Result<crate::multipart::CompleteOut, S3Error>>;

    /// AbortMultipartUpload: delete session row (single action — the
    /// part chunks are left as orphans and collected by the
    /// orphan GC, Ledger H1: content-addressed store).
    /// `Ok(false)` = row missing/dead (S3 layer: 404
    /// NoSuchUpload — documented choice instead of 409).
    fn abort_multipart_upload(
        &self,
        bucket: String,
        key: String,
        upload_id: String,
    ) -> BoxFuture<'static, Result<bool, S3Error>>;
}

/// ListBuckets XML (GET /v1/s3/): `caller` is the access key of the
/// authenticated user (owner field of the response).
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

/// GetBucketLocation XML: the plan fixes `us-east-1` as the constraint.
pub fn location_xml() -> String {
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">us-east-1</LocationConstraint>\n".to_string()
}

/// XML escape for element text (`&`, `<`, `>`, `"`, `'`). Bucket names are
/// DNS-safe, but the edge does not encode WHAT lands there.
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

/// Epoch milliseconds -> HTTP date (RFC 7231: `EEE, dd MMM yyyy HH:mm:ss
/// GMT`) for `Last-Modified` (T10 handover (c): second helper next to
/// `iso8601` — same civil date conversion, but the HTTP wire format).
/// Weekday: 1970-01-01 was a Thursday.
pub fn http_date(epoch_ms: u64) -> String {
    // Days[0] = Thursday (epoch).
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

/// Epoch seconds -> ISO8601 (`YYYY-MM-DDTHH:MM:SSZ`) for `<CreationDate>`
/// and `<LastModified>` of the object list. Civil date from days
/// (Hinnant algorithm) — no chrono in the workspace.
pub fn iso8601(epoch_secs: u64) -> String {
    let secs = epoch_secs as i64;
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (hour, minute, sec) = (rem / 3600, (rem / 60) % 60, rem % 60);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{sec:02}Z")
}

/// Civil date from the day count since 1970-01-01 (negative values allowed).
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

    /// ISO8601 conversion against hand-computed fixed points (epoch
    /// arithmetic independent of the impl): epoch zero, one leap day and
    /// the current plan day.
    #[test]
    fn iso8601_fixed_points() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00Z");
        // 2024-01-01 = 1704067200; +59 days = 2024-02-29 (leap year).
        assert_eq!(iso8601(1709164800), "2024-02-29T00:00:00Z");
        // 2026-01-01 = 1767225600; +338 days = 2026-12-05.
        assert_eq!(iso8601(1796428800), "2026-12-05T00:00:00Z");
        // Time-of-day parts: 2024-01-01 + 12 h + 34 min + 5 s.
        assert_eq!(iso8601(1704112445), "2024-01-01T12:34:05Z");
    }

    /// ListBuckets XML: root + namespace + owner (caller) + per bucket
    /// name/creation date; special chars are escaped.
    #[test]
    fn list_buckets_xml_form() {
        let buckets = vec![BucketEntry {
            name: "media".into(),
            created_at: 1796428800,
            owner: "AK".repeat(10),
        }];
        let xml = list_buckets_xml(&buckets, "CALLER0000000000");
        assert!(
            xml.contains(
                "<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
            ),
            "{xml}"
        );
        assert!(xml.contains("<ID>CALLER0000000000</ID>"), "{xml}");
        assert!(xml.contains("<Name>media</Name>"), "{xml}");
        assert!(
            xml.contains("<CreationDate>2026-12-05T00:00:00Z</CreationDate>"),
            "{xml}"
        );
        // Empty list: roots stay, buckets container empty.
        let empty = list_buckets_xml(&[], "AK");
        assert!(empty.contains("<ListAllMyBucketsResult"), "{empty}");
        assert!(empty.contains("<Buckets>\n  </Buckets>"), "{empty}");
        // Escape: no bucket name escapes as raw XML.
        let sneaky = vec![BucketEntry {
            name: "a<b>&c".into(),
            created_at: 0,
            owner: "o".into(),
        }];
        let xml = list_buckets_xml(&sneaky, "o");
        assert!(xml.contains("<Name>a&lt;b&gt;&amp;c</Name>"), "{xml}");
    }

    /// Location XML: us-east-1 constraint (plan requirement).
    #[test]
    fn location_xml_form() {
        let xml = location_xml();
        assert!(xml.contains("<LocationConstraint"), "{xml}");
        assert!(xml.contains("us-east-1</LocationConstraint>"), "{xml}");
    }

    /// xml_escape covers the five XML special characters.
    #[test]
    fn escape_special_chars() {
        assert_eq!(xml_escape("&<>\"'"), "&amp;&lt;&gt;&quot;&apos;");
        assert_eq!(xml_escape("plain"), "plain");
    }

    /// HTTP date (RFC 7231) against hand-computed fixed points: epoch zero
    /// (Thursday), 2024-01-01 (Monday), 2026-12-05 (Saturday) + time of day.
    #[test]
    fn http_date_fixed_points() {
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
        // Milliseconds part is cut off (second grid).
        assert_eq!(
            http_date(1_796_474_045_999),
            "Sat, 05 Dec 2026 12:34:05 GMT"
        );
    }
}
