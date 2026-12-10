//! Multipart operations of the S3 surface (Plan 3, Task 12):
//! CreateMultipartUpload (POST ?uploads), UploadPart (PUT
//! ?partNumber=N&uploadId=), ListParts (GET ?uploadId=),
//! CompleteMultipartUpload (POST ?uploadId= with XML body) and
//! AbortMultipartUpload (DELETE ?uploadId=) — cross-checked on the same
//! object routes as the Task-11 operations (same SigV4 middleware,
//! `Extension<AuthUser>`; the dispatch sits in the object handlers).
//!
//! Backend seam: the five methods of [`crate::buckets::S3Backend`]
//! are implemented by the node (nodaric-node) against the Task-12
//! pipeline (`nodaric_data::multipart`) — session row under `!uploads/...`
//! (meta SM, internal write path), part chunks over the T2 routes,
//! manifest assembly + register commit at complete. The bucket FACTOR
//! goes into the pipeline there as `replication`
//! (Ledger H2 — also for the part placement).
//!
//! Wire forms: UploadId = 16 hex (OS randomness, generated here); part
//! ETag = MD5 of the part (quoted); multipart ETag =
//! `md5(concat of the part MD5s)-N` (S3 rule — the node computes it,
//! here only rendered). The CompleteMultipartUpload XML is parsed
//! without an XML crate (string search, house pattern like SigV4 —
//! no XML crate in the workspace): malformed XML -> 400 MalformedXML.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Extension;

use crate::buckets::{iso8601, xml_escape, S3Backend};
use crate::objects::strict_param;
use crate::routes::{has_param, valid_bucket_name, valid_object_key, AuthUser, S3State};
use crate::xml::S3Error;

// ---------------------------------------------------------------------------
// Backend contract types (projections for the S3 layer — the node
// translates them from its pipeline types).
// ---------------------------------------------------------------------------

/// Result of UploadPart: the part ETag (MD5 hex of the part, without
/// quotes — the handler quotes them for the header).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartPut {
    pub etag: String,
}

/// One listed part (ListParts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartInfo {
    pub part_number: u32,
    pub size: u64,
    /// MD5 hex of the part (without quotes).
    pub etag: String,
}

/// Result of ListParts: the session parts (sorted by part_number)
/// plus the session timestamp (LastModified per part — the session row
/// carries no per-part timestamp; documented in the report).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartsList {
    /// Creation time of the session in ms since the epoch.
    pub created_at_ms: u64,
    pub parts: Vec<PartInfo>,
}

/// One part spec from the complete request (XML parsed, quotes
/// stripped).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletePart {
    pub part_number: u32,
    pub etag: String,
}

/// Result of CompleteMultipartUpload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteOut {
    /// Multipart ETag `md5-N` (without quotes).
    pub etag: String,
    pub size: u64,
}

// ---------------------------------------------------------------------------
// UploadId + validation
// ---------------------------------------------------------------------------

/// Random uploadId: 8 OS random bytes as 16 hex (same path as
/// `xml::request_id` — getrandom; the uploadId is an opaque token, the
/// schema only demands uniqueness + key fitness: no `/`, no
/// NUL, not empty).
pub fn random_upload_id() -> String {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("no random generator available");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// UploadId at the edge: not empty, max 64 chars, no `/`
/// (key segment separator of the session row) and no NUL.
fn valid_upload_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && !id.contains('/') && !id.contains('\0')
}

// ---------------------------------------------------------------------------
// Handlers (dispatch sits in objects.rs / routes.rs)
// ---------------------------------------------------------------------------

/// POST /v1/s3/{bucket}/{key} — `?uploads` (CreateMultipartUpload) or
/// `?uploadId=` (CompleteMultipartUpload); both/neither -> 400.
pub(crate) async fn object_post(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
    body: Body,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) || !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    let upload_id = match strict_param(q.as_deref(), "uploadId") {
        Ok(v) => v,
        Err(()) => return S3Error::InvalidRequest.to_response(),
    };
    if has_param(q.as_deref(), "uploads") {
        // ?uploads + uploadId would be ambiguous; ?uploads alone = initiate.
        if upload_id.is_some() {
            return S3Error::InvalidRequest.to_response();
        }
        return initiate(&backend, &bucket, &key).await;
    }
    let Some(upload_id) = upload_id else {
        // POST on an object path without multipart query: not an S3
        // operation.
        return S3Error::InvalidRequest.to_response();
    };
    if !valid_upload_id(&upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    // Complete: parse XML body (cap 4 MiB — 10000 parts at ~100 bytes
    // fit with headroom).
    let bytes = match axum::body::to_bytes(body, 4 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return S3Error::InternalError.to_response(),
    };
    let parts = match parse_complete_body(&bytes) {
        Ok(p) => p,
        Err(()) => return S3Error::MalformedXML.to_response(),
    };
    complete(&backend, &bucket, &key, &upload_id, parts).await
}

/// CreateMultipartUpload: generate UploadId here (16 hex), the node
/// writes the row. 200 + InitiateMultipartUploadResult XML.
async fn initiate(backend: &Arc<dyn S3Backend>, bucket: &str, key: &str) -> Response {
    let upload_id = random_upload_id();
    match backend
        .create_multipart_upload(bucket.to_string(), key.to_string(), upload_id.clone())
        .await
    {
        Ok(()) => xml_response(initiate_multipart_xml(bucket, key, &upload_id)),
        Err(e) => e.to_response(),
    }
}

/// UploadPart: 200 + ETag header (part MD5, quoted). UploadId/PartNumber
/// are checked here at the edge (InvalidArgument — the pipeline
/// validates additionally, but the S3 codes sit here).
pub(crate) async fn upload_part(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: &str,
    body: Body,
) -> Response {
    if !valid_upload_id(upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    let part_number: u32 = match part_number.trim().parse() {
        Ok(v) if (PART_NUMBER_MIN..=PART_NUMBER_MAX).contains(&v) => v,
        _ => return S3Error::InvalidArgument.to_response(),
    };
    match backend
        .upload_part(
            bucket.to_string(),
            key.to_string(),
            upload_id.to_string(),
            part_number,
            body,
        )
        .await
    {
        Ok(out) => (
            StatusCode::OK,
            [(header::ETAG, format!("\"{}\"", out.etag))],
        )
            .into_response(),
        Err(e) => e.to_response(),
    }
}

/// Part number range (S3 spec; mirrored from the pipeline — the
/// edge answers InvalidArgument, the pipeline InvalidPart).
const PART_NUMBER_MIN: u32 = 1;
const PART_NUMBER_MAX: u32 = 10000;

/// ListParts: 200 + ListPartsResult XML (parts sorted).
pub(crate) async fn list_parts(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Response {
    if !valid_upload_id(upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    match backend
        .list_parts(bucket.to_string(), key.to_string(), upload_id.to_string())
        .await
    {
        Ok(list) => xml_response(list_parts_xml(bucket, key, upload_id, &list)),
        Err(e) => e.to_response(),
    }
}

/// CompleteMultipartUpload: 200 + CompleteMultipartUploadResult XML.
async fn complete(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: Vec<CompletePart>,
) -> Response {
    match backend
        .complete_multipart_upload(
            bucket.to_string(),
            key.to_string(),
            upload_id.to_string(),
            parts,
        )
        .await
    {
        Ok(out) => xml_response(complete_multipart_xml(bucket, key, &out.etag)),
        Err(e) => e.to_response(),
    }
}

/// AbortMultipartUpload: 204 (aborted) or 404 NoSuchUpload (row
/// missing/dead — the session is no longer abortable; documented choice
/// instead of 409).
pub(crate) async fn abort(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Response {
    if !valid_upload_id(upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    match backend
        .abort_multipart_upload(bucket.to_string(), key.to_string(), upload_id.to_string())
        .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => S3Error::NoSuchUpload.to_response(),
        Err(e) => e.to_response(),
    }
}

// ---------------------------------------------------------------------------
// Response XML forms
// ---------------------------------------------------------------------------

/// InitiateMultipartUploadResult XML (S3 spec; deliberately minimal —
/// initiator/owner omitted: clients need UploadId/Bucket/Key, and
/// fewer fields are less escape surface; documented in the report).
pub fn initiate_multipart_xml(bucket: &str, key: &str, upload_id: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult>\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <UploadId>{}</UploadId>\n</InitiateMultipartUploadResult>\n",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(upload_id),
    )
}

/// ListPartsResult XML (S3 spec form; pagination fields sit on the
/// V1 values — all parts are delivered, IsTruncated false;
/// part-number marker/max-keys are not a Plan-3 topic). LastModified per
/// part = session timestamp (the row carries none per part).
pub fn list_parts_xml(bucket: &str, key: &str, upload_id: &str, list: &PartsList) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<ListPartsResult>\n");
    s.push_str(&format!("  <Bucket>{}</Bucket>\n", xml_escape(bucket)));
    s.push_str(&format!("  <Key>{}</Key>\n", xml_escape(key)));
    s.push_str(&format!(
        "  <UploadId>{}</UploadId>\n",
        xml_escape(upload_id)
    ));
    s.push_str("  <PartNumberMarker>0</PartNumberMarker>\n");
    let next = list.parts.last().map(|p| p.part_number).unwrap_or(0);
    s.push_str(&format!(
        "  <NextPartNumberMarker>{next}</NextPartNumberMarker>\n"
    ));
    s.push_str("  <IsTruncated>false</IsTruncated>\n");
    s.push_str("  <MaxParts>1000</MaxParts>\n");
    // PartsCount (Ceph s3-tests read the key; S3 spec form).
    s.push_str(&format!("  <PartsCount>{}</PartsCount>\n", list.parts.len()));
    s.push_str("  <StorageClass>STANDARD</StorageClass>\n");
    for p in &list.parts {
        s.push_str(&format!(
            "  <Part>\n    <PartNumber>{}</PartNumber>\n    <LastModified>{}</LastModified>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n  </Part>\n",
            p.part_number,
            iso8601(list.created_at_ms / 1000),
            xml_escape(&p.etag),
            p.size
        ));
    }
    s.push_str("</ListPartsResult>\n");
    s
}

/// CompleteMultipartUploadResult XML (S3 spec form; Location = path form
/// `/{bucket}/{key}` — the root mount is Task 13's decision).
pub fn complete_multipart_xml(bucket: &str, key: &str, etag: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult>\n  <Location>/{}/{}</Location>\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <ETag>\"{}\"</ETag>\n</CompleteMultipartUploadResult>\n",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(etag),
    )
}

/// XML response with application/xml.
fn xml_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// CompleteMultipartUpload XML parse (hand-rastered, no XML crate in the
// workspace — house pattern like SigV4)
// ---------------------------------------------------------------------------

/// One `<Tag>content</Tag>` value from a text block (first occurrence).
/// pub(crate) since Task 13 (DeleteObjects body parse in `objects`).
pub(crate) fn extract_tag<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let start = text.find(&open)? + open.len();
    let close = format!("</{tag}>");
    let end = text[start..].find(&close)?;
    Some(&text[start..start + end])
}

/// Content of a root element (Task 13): the opening tag may carry
/// attributes — botocore sends the S3 namespace on the root element
/// (`<Delete xmlns="...">`, `<CompleteMultipartUpload xmlns="...">`); the
/// closing tag has no attributes. The character after the tag name
/// must be '>' or whitespace — otherwise it is a different tag
/// (e.g. `<DeleteFoo>` or `<Deleted>`). `None` = root missing/malformed.
pub(crate) fn root_body<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}");
    let start = text.find(&open)? + open.len();
    let after = &text[start..];
    let rest = match after.chars().next() {
        Some('>') => &after[1..],
        Some(c) if c.is_whitespace() => &after[after.find('>')? + 1..],
        _ => return None,
    };
    let close = format!("</{tag}>");
    let end = rest.find(&close)?;
    Some(&rest[..end])
}

/// Parse CompleteMultipartUpload XML: root + at least one `<Part>`
/// with `<PartNumber>` (number) and `<ETag>` (quotes are stripped).
/// Junk/missing fields/empty list -> `Err(())` (400 MalformedXML). The
/// order/uniqueness of the numbers is checked by the pipeline against
/// the session (InvalidPart — there the session comparison is missing).
pub(crate) fn parse_complete_body(bytes: &[u8]) -> Result<Vec<CompletePart>, ()> {
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    // Root tolerates the xmlns attribute from botocore (Task 13 — root_body).
    let body = root_body(text, "CompleteMultipartUpload").ok_or(())?;
    let mut parts = Vec::new();
    let mut rest = body;
    while let Some(p_start) = rest.find("<Part>") {
        let after = &rest[p_start + "<Part>".len()..];
        let Some(p_end) = after.find("</Part>") else {
            return Err(());
        };
        let block = &after[..p_end];
        let number = extract_tag(block, "PartNumber")
            .map(str::trim)
            .and_then(|v| v.parse::<u32>().ok())
            .ok_or(())?;
        let etag = extract_tag(block, "ETag")
            .map(str::trim)
            .map(|v| v.trim_matches('"').to_string())
            .ok_or(())?;
        if etag.is_empty() {
            return Err(());
        }
        parts.push(CompletePart {
            part_number: number,
            etag,
        });
        rest = &after[p_end + "</Part>".len()..];
    }
    if parts.is_empty() {
        return Err(());
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// UploadId form: 16 lower hex, random (50 draws without collision —
    /// like request_id_random).
    #[test]
    fn upload_id_form_and_random() {
        let mut ids = std::collections::BTreeSet::new();
        for _ in 0..50 {
            let id = random_upload_id();
            assert_eq!(id.len(), 16);
            assert!(id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
            assert!(
                ids.insert(id),
                "UploadId collision after {} draws",
                ids.len()
            );
        }
    }

    /// UploadId edge limit: empty/`/`/NUL/too long -> invalid; hex passes.
    #[test]
    fn upload_id_limits() {
        assert!(valid_upload_id("0123456789abcdef"));
        assert!(!valid_upload_id(""));
        assert!(!valid_upload_id("a/b"));
        assert!(!valid_upload_id("a\0b"));
        assert!(!valid_upload_id(&"x".repeat(65)));
        assert!(valid_upload_id(&"x".repeat(64)));
    }

    /// Initiate XML: root + Bucket/Key/UploadId + escape.
    #[test]
    fn initiate_xml_form() {
        let xml = initiate_multipart_xml("b<c", "dir/&x.bin", "0123456789abcdef");
        assert!(xml.contains("<InitiateMultipartUploadResult>"), "{xml}");
        assert!(xml.contains("<Bucket>b&lt;c</Bucket>"), "{xml}");
        assert!(xml.contains("<Key>dir/&amp;x.bin</Key>"), "{xml}");
        assert!(
            xml.contains("<UploadId>0123456789abcdef</UploadId>"),
            "{xml}"
        );
    }

    /// ListParts XML: root + pagination fields + parts (number/
    /// LastModified/quoted ETag/size); empty list -> no part blocks.
    #[test]
    fn list_parts_xml_form() {
        let list = PartsList {
            created_at_ms: 1_796_428_800_000,
            parts: vec![
                PartInfo {
                    part_number: 1,
                    size: 42,
                    etag: "a".repeat(32),
                },
                PartInfo {
                    part_number: 3,
                    size: 7,
                    etag: "b".repeat(32),
                },
            ],
        };
        let xml = list_parts_xml("media", "x.bin", "0123456789abcdef", &list);
        assert!(xml.contains("<ListPartsResult>"), "{xml}");
        // PartsCount (Ceph s3-tests read the key; S3 spec form).
        assert!(xml.contains("<PartsCount>2</PartsCount>"), "{xml}");
        assert!(
            xml.contains("<NextPartNumberMarker>3</NextPartNumberMarker>"),
            "{xml}"
        );
        assert!(xml.contains("<IsTruncated>false</IsTruncated>"), "{xml}");
        assert!(xml.contains("<PartNumber>1</PartNumber>"), "{xml}");
        assert!(
            xml.contains(&format!("<ETag>\"{}\"</ETag>", "a".repeat(32))),
            "{xml}"
        );
        assert!(xml.contains("<Size>42</Size>"), "{xml}");
        assert!(
            xml.contains("<LastModified>2026-12-05T00:00:00Z</LastModified>"),
            "{xml}"
        );
        let empty = list_parts_xml(
            "b",
            "k",
            "id",
            &PartsList {
                created_at_ms: 0,
                parts: vec![],
            },
        );
        assert!(!empty.contains("<Part>"), "{empty}");
        assert!(
            empty.contains("<NextPartNumberMarker>0</NextPartNumberMarker>"),
            "{empty}"
        );
    }

    /// Complete XML: root + Location/Bucket/Key + quoted ETag.
    #[test]
    fn complete_xml_form() {
        let xml = complete_multipart_xml("media", "x.bin", "abc123-2");
        assert!(xml.contains("<CompleteMultipartUploadResult>"), "{xml}");
        assert!(xml.contains("<Location>/media/x.bin</Location>"), "{xml}");
        assert!(xml.contains("<ETag>\"abc123-2\"</ETag>"), "{xml}");
    }

    /// Complete body parse: valid parts (quotes off), junk forms ->
    /// Err (empty list, missing root, open part, junk number).
    #[test]
    fn complete_body_parse() {
        let ok = b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"aa\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>bb</ETag></Part></CompleteMultipartUpload>".to_vec();
        let parts = parse_complete_body(&ok).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(
            parts[0],
            CompletePart {
                part_number: 1,
                etag: "aa".into()
            }
        );
        assert_eq!(
            parts[1],
            CompletePart {
                part_number: 2,
                etag: "bb".into()
            }
        );

        // Whitespace/loose parse: numbers + ETags with spaces.
        let spaced = b"<CompleteMultipartUpload>\n  <Part>\n    <PartNumber> 7 </PartNumber>\n    <ETag> \"cc\" </ETag>\n  </Part>\n</CompleteMultipartUpload>".to_vec();
        let parts = parse_complete_body(&spaced).unwrap();
        assert_eq!(
            parts,
            vec![CompletePart {
                part_number: 7,
                etag: "cc".into()
            }]
        );

        // Missing/empty parts.
        assert!(
            parse_complete_body(b"<CompleteMultipartUpload></CompleteMultipartUpload>").is_err()
        );
        // Missing root.
        assert!(
            parse_complete_body(b"<Part><PartNumber>1</PartNumber><ETag>x</ETag></Part>").is_err()
        );
        // Open part block.
        assert!(parse_complete_body(
            b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></CompleteMultipartUpload>"
        )
        .is_err());
        // Junk number / missing ETag.
        assert!(parse_complete_body(b"<CompleteMultipartUpload><Part><PartNumber>x</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>").is_err());
        assert!(parse_complete_body(b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>").is_err());
        // Empty ETag.
        assert!(parse_complete_body(b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag></ETag></Part></CompleteMultipartUpload>").is_err());
        // Non-UTF8.
        assert!(parse_complete_body(&[0xff, 0xfe]).is_err());
    }

    /// Root tag with xmlns attribute (botocore send behavior, Task 13):
    /// parsed like the bare form; a foreign root tag does not pass.
    #[test]
    fn complete_body_with_namespace() {
        let ns = b"<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Part><PartNumber>1</PartNumber><ETag>\"aa\"</ETag></Part></CompleteMultipartUpload>".to_vec();
        let parts = parse_complete_body(&ns).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].part_number, 1);
        // A root that only starts like the right one does not count.
        assert!(parse_complete_body(
            b"<CompleteMultipartUploadResult><Part/></CompleteMultipartUploadResult>"
        )
        .is_err());
    }

    /// root_body: attributes on the root tag tolerated; closing tag
    /// without attributes; a root that only starts like the right one
    /// does not count.
    #[test]
    fn root_body_attribute_tolerant() {
        assert_eq!(root_body("<A x=\"1\">content</A>", "A"), Some("content"));
        assert_eq!(root_body("<A>content</A>", "A"), Some("content"));
        assert_eq!(root_body("<AB>content</AB>", "A"), None);
        assert_eq!(root_body("<A", "A"), None);
        assert_eq!(root_body("<A>no end", "A"), None);
    }
}
