//! Object operations of the S3 surface (Plan 3, Task 11): Put/Get(+Range)/
//! Head/Delete/Copy + ListObjectsV2 — cross-checked on the same routes as
//! the bucket operations (task-10 report §2: same SigV4 middleware,
//! `Extension<AuthUser>`, the body stays untouched for the pipeline —
//! the body reader sits IN the handler, not in the middleware). Task 13
//! hangs the DeleteObjects batch (`POST /{bucket}?delete`) and ListObjects
//! V1 (rclone/s3fs default) on it.
//!
//! Backend seam: the object methods of [`crate::buckets::S3Backend`] are
//! implemented by the node (nodaric-node) against the Task-5/6 pipelines
//! (write/read/delete) and against the shared cross-shard merge engine
//! `nodaric_meta::api::merged_prefix_scan` (ListObjectsV2). The node
//! passes the bucket FACTOR from the config state into the pipeline
//! (Ledger H2 — `put_object` parameter `replication`; the read path is
//! factor-free, Task 8).
//!
//! aws-chunked: decoded since Task 13 ([`crate::chunked`]) — chunk
//! framing and trailers are peeled off at the body stream, the pipeline
//! sees the pure object bytes. Checksum headers are ignored (integrity
//! comes from BLAKE3/manifest — Task-8 rule).
//!
//! HEAD carries the metadata as HTTP headers (ETag, Last-Modified,
//! Content-Length, Content-Type — S3 spec + s3fs attribute caching),
//! NOT as XML body: the Content-Length header must be the object size,
//! an XML body would falsify exactly this value (documented deviation
//! from the brief wording "metadata XML").

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Extension;
use percent_encoding::percent_decode;

use crate::buckets::{http_date, iso8601, xml_escape, S3Backend};
use crate::chunked;
use crate::multipart::extract_tag;
use crate::routes::{valid_bucket_name, valid_object_key, AuthUser, S3State};
use crate::xml::S3Error;

// ---------------------------------------------------------------------------
// Backend contract types (projections for the S3 layer — the node
// translates them from its pipeline types).
// ---------------------------------------------------------------------------

/// Object metadata (projection of the `ObjectRegister`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: String,
    /// Creation/overwrite time in ms since the epoch (Last-Modified).
    pub mtime_ms: u64,
    pub content_type: Option<String>,
}

/// Result of PutObject (also CopyObject target).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPut {
    pub etag: String,
    pub size: u64,
    pub mtime_ms: u64,
    /// Raft log index of the register commit (T9 convention — like
    /// `nodaric_data::write::PutResult::version`); the UI object route
    /// (Plan 4, Task 5) names it in the PUT contract
    /// `{etag, size, version}`.
    pub version: u64,
}

/// Object body as a stream (streaming contract — Plan-6 backlog item 2):
/// fragment-sized chunks in offset order; the node never holds the whole
/// object (memory bounded by the fragment size). An error mid-stream
/// truncates the response body — the headers (Content-Length) are already
/// sent; that is the inherent streaming trade-off (real S3 behaves the
/// same: a broken stream truncates the download).
pub type ObjectBody =
    futures::stream::BoxStream<'static, Result<axum::body::Bytes, std::io::Error>>;

/// Result of GetObject. `range` = the resolved ABSOLUTE slice bound
/// (inclusive), `None` = whole content — the node resolves the range
/// against the register size (416 semantics sit there). `body` streams
/// the content (see [`ObjectBody`]) — no whole-object allocation.
pub struct ObjectGet {
    pub meta: ObjectMeta,
    pub body: ObjectBody,
    pub range: Option<(u64, u64)>,
}

/// Byte range of a GET (S3 wire form; the node translates it into the
/// pipeline type `nodaric_data::write::ByteRange` — layer rule: this
/// crate does not know nodaric-data).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `bytes=a-b` — both ends inclusive.
    FromTo(u64, u64),
    /// `bytes=a-` — up to the end.
    From(u64),
    /// `bytes=-n` — the last n bytes.
    Suffix(u64),
}

/// Validated ListObjectsV2 parameters (strict decoding sits at the wire
/// edge — meta API rule 5: broken percent bytes are 400, no U+FFFD
/// silent miss).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListParams {
    pub prefix: String,
    /// Any delimiter string (Ceph s3-tests: 'a', '%', ' ', '.', '\n');
    /// NUL -> 400 (merge encoding).
    pub delimiter: Option<String>,
    /// 1..=1000 (0/missing = 1000; more -> 400 at the edge).
    pub max_keys: usize,
    /// Exclusive start in S3 key form; `continuation_token` has
    /// priority (S3 semantics).
    pub start_after: Option<String>,
    pub continuation_token: Option<String>,
}

/// One listed object (key already in S3 form — without `bucket\0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    pub etag: String,
    pub mtime_ms: u64,
}

/// One ListObjectsV2 page (raw keys mapped back: `bucket\0key` ->
/// `key`; cursor = last raw key, merge semantics T10).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOutcome {
    pub contents: Vec<ListedObject>,
    pub common_prefixes: Vec<String>,
    pub truncated: bool,
    pub next_token: Option<String>,
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// PUT /v1/s3/{bucket}/{key..} — PutObject (body stream unbroken into
/// the Task-5 pipeline) or CopyObject (`x-amz-copy-source` header).
/// Success: 200 + ETag header (S3 form: quoted).
pub(crate) async fn object_put(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
    headers: HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
    body: Body,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    // aws-chunked (Task 13): decode chunk framing + trailers, so the
    // pipeline (also the UploadPart branch) sees the pure object bytes.
    // The SigV4 verification stays sacred — it signs the declared
    // STREAMING value of x-amz-content-sha256 as the declared payload
    // hash. Two wire forms (Plan 5, Task 1): the header form
    // (`Content-Encoding: aws-chunked`, botocore) and the streaming
    // form without header (`x-amz-content-sha256: STREAMING-...`,
    // minio-go/restic).
    let body = if chunked::is_aws_chunked(&headers) || chunked::is_streaming_payload(&headers) {
        chunked::decode_aws_chunked(body)
    } else {
        body
    };
    // ?uploadId= -> UploadPart (Task 12; partNumber mandatory). Without
    // uploadId: normal PUT (foreign query pairs ignored — S3 rule).
    match strict_param(q.as_deref(), "uploadId") {
        Ok(Some(upload_id)) => {
            let part_number = match strict_param(q.as_deref(), "partNumber") {
                Ok(Some(n)) => n,
                Ok(None) => return S3Error::InvalidArgument.to_response(),
                Err(()) => return S3Error::InvalidRequest.to_response(),
            };
            return crate::multipart::upload_part(
                &backend,
                &bucket,
                &key,
                &upload_id,
                &part_number,
                body,
            )
            .await;
        }
        Ok(None) => {}
        Err(()) => return S3Error::InvalidRequest.to_response(),
    }
    // CopyObject: read source linearized -> target pipeline.
    if let Some(src) = headers
        .get("x-amz-copy-source")
        .and_then(|v| v.to_str().ok())
    {
        return copy_object(&backend, src, &bucket, &key).await;
    }
    // Content-Type: header value or nothing (GET/HEAD then serve
    // application/octet-stream — S3 default).
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    match backend.put_object(bucket, key, content_type, body).await {
        Ok(out) => (
            StatusCode::OK,
            [(header::ETAG, format!("\"{}\"", out.etag))],
        )
            .into_response(),
        Err(e) => e.to_response(),
    }
}

/// GET /v1/s3/{bucket}/{key..} — GetObject with range support. Valid
/// range -> 206 + Content-Range; unsatisfiable -> 416 InvalidRange;
/// without range -> 200. Unparseable or multi-range headers are
/// ignored (whole content — documented shortcut; S3 clients send only
/// the single-range form).
pub(crate) async fn object_get(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
    headers: HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    // ?uploadId= -> ListParts (Task 12); otherwise GetObject.
    match strict_param(q.as_deref(), "uploadId") {
        Ok(Some(upload_id)) => {
            return crate::multipart::list_parts(&backend, &bucket, &key, &upload_id).await;
        }
        Ok(None) => {}
        Err(()) => return S3Error::InvalidRequest.to_response(),
    }
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_range);
    match backend.get_object(bucket, key, range).await {
        Ok(obj) => {
            let status = if obj.range.is_some() {
                StatusCode::PARTIAL_CONTENT
            } else {
                StatusCode::OK
            };
            object_response(status, &obj.meta, obj.range, obj.body)
        }
        Err(e) => e.to_response(),
    }
}

/// HEAD /v1/s3/{bucket}/{key..} — metadata as headers (S3 spec; s3fs
/// attribute caching reads ETag/Last-Modified/Content-Length). No
/// XML body (module docs: the Content-Length must be the object
/// size). Missing object -> 404 (body blind for clients — Task-10
/// pattern).
pub(crate) async fn object_head(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    match backend.head_object(bucket, key).await {
        Ok(meta) => head_response(&meta),
        Err(e) => e.to_response(),
    }
}

/// DELETE /v1/s3/{bucket}/{key..} — S3 semantics: ALWAYS 204, even if
/// the object was missing (idempotent). Missing bucket stays 404
/// NoSuchBucket (S3 semantics — the bucket register decides).
pub(crate) async fn object_delete(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    // ?uploadId= -> AbortMultipartUpload (Task 12); otherwise
    // DeleteObject.
    match strict_param(q.as_deref(), "uploadId") {
        Ok(Some(upload_id)) => {
            return crate::multipart::abort(&backend, &bucket, &key, &upload_id).await;
        }
        Ok(None) => {}
        Err(()) => return S3Error::InvalidRequest.to_response(),
    }
    match backend.delete_object(bucket, key).await {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => e.to_response(),
    }
}

/// GET /v1/s3/{bucket}?list-type=2 — ListObjectsV2 (replaces the 501
/// branch in `bucket_get` on the same route). Parameters are strictly
/// decoded here at the wire edge (meta API rule 5), then the validated
/// contract goes to the backend (cross-shard merge + key back-mapping).
pub(crate) async fn list_objects_v2(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    raw_query: Option<&str>,
) -> Response {
    let params = match parse_list_params(raw_query) {
        Ok(p) => p,
        Err(()) => return S3Error::InvalidRequest.to_response(),
    };
    match backend
        .list_objects_v2(bucket.to_string(), params.clone())
        .await
    {
        Ok(outcome) => xml_response(list_objects_v2_xml(bucket, &params, &outcome)),
        Err(e) => e.to_response(),
    }
}

/// GET /{bucket} (without list-type) — ListObjects V1 (Task 13:
/// rclone/s3fs list with V1). Same merge engine as V2: `marker` is the
/// exclusive cursor (like `start-after`), `NextMarker` the cursor for
/// the next page. Parameters: prefix/delimiter/max-keys/marker — strict
/// decoding like V2.
pub(crate) async fn list_objects_v1(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    raw_query: Option<&str>,
) -> Response {
    let params = match parse_list_params_v1(raw_query) {
        Ok(p) => p,
        Err(()) => return S3Error::InvalidRequest.to_response(),
    };
    match backend
        .list_objects_v2(bucket.to_string(), params.clone())
        .await
    {
        Ok(outcome) => xml_response(list_objects_v1_xml(bucket, &params, &outcome)),
        Err(e) => e.to_response(),
    }
}

// ---------------------------------------------------------------------------
// CopyObject
// ---------------------------------------------------------------------------

/// CopyObject: `x-amz-copy-source` = `bucket/key` (encoded per
/// percent encoding — botocore encodes the header value;
/// `?versionId=` is discarded, versioning is not a Plan-3 topic). The
/// source is read linearized (get_object/ReadIndex) and written into
/// the target pipeline (new register row = new version; cross-bucket
/// allowed, copy in the same bucket overwrites the target key).
async fn copy_object(
    backend: &Arc<dyn S3Backend>,
    source: &str,
    bucket: &str,
    key: &str,
) -> Response {
    // ?versionId= is discarded at the RAW header (Task-11-Minor-1): a
    // key may contain an encoded '?' (%3F) — a split AFTER the decoding
    // would wrongly cut it off. Versioning is not a Plan-3 topic.
    let raw = source.split('?').next().unwrap_or_default();
    let decoded = match percent_decode(raw.as_bytes()).decode_utf8() {
        Ok(s) => s.into_owned(),
        Err(_) => return S3Error::InvalidRequest.to_response(),
    };
    let Some((src_bucket, src_key)) = decoded.split_once('/') else {
        return S3Error::InvalidRequest.to_response();
    };
    if !valid_bucket_name(src_bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if !valid_object_key(src_key) {
        return S3Error::InvalidRequest.to_response();
    }
    match backend
        .get_object(src_bucket.to_string(), src_key.to_string(), None)
        .await
    {
        Ok(src) => {
            // Content-Type of the source travels with (S3 copy
            // semantics).
            let content_type = src.meta.content_type;
            // The source body streams into the target pipeline (Task 9:
            // the copy no longer buffers the whole object either).
            match backend
                .put_object(
                    bucket.to_string(),
                    key.to_string(),
                    content_type,
                    Body::from_stream(src.body),
                )
                .await
            {
                Ok(out) => (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/xml")],
                    copy_result_xml(&out.etag, out.mtime_ms),
                )
                    .into_response(),
                Err(e) => e.to_response(),
            }
        }
        Err(e) => e.to_response(),
    }
}

/// CopyObjectResult XML (200 answer of PUT with x-amz-copy-source).
fn copy_result_xml(etag: &str, mtime_ms: u64) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult>\n  <ETag>\"{}\"</ETag>\n  <LastModified>{}</LastModified>\n</CopyObjectResult>\n",
        xml_escape(etag),
        iso8601(mtime_ms / 1000)
    )
}

// ---------------------------------------------------------------------------
// DeleteObjects (batch) — POST /{bucket}?delete (Task 13, rclone bulk
// delete)
// ---------------------------------------------------------------------------

/// Max. keys per batch (S3 spec; more is MalformedXML).
const DELETE_MAX_KEYS: usize = 1000;

/// POST /{bucket}?delete — DeleteObjects: every key goes through the
/// Task-6 pipeline (delete_object, idempotent). Answer: DeleteResult XML
/// with the Deleted list (or empty on `Quiet`). Missing bucket -> 404
/// NoSuchBucket (whole batch); a 503 in the backend -> 503
/// (retryable).
pub(crate) async fn delete_objects(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    body: Body,
) -> Response {
    // Cap like the complete XML (1000 keys fit with headroom far
    // under).
    let bytes = match axum::body::to_bytes(body, 4 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return S3Error::InternalError.to_response(),
    };
    let (keys, quiet) = match parse_delete_body(&bytes) {
        Ok(v) => v,
        Err(()) => return S3Error::MalformedXML.to_response(),
    };
    if keys.len() > DELETE_MAX_KEYS {
        return S3Error::MalformedXML.to_response();
    }
    let mut deleted = Vec::with_capacity(keys.len());
    for key in keys {
        match backend.delete_object(bucket.to_string(), key.clone()).await {
            Ok(_) => deleted.push(key),
            // Idempotency: missing keys are no error (204 semantics of
            // the single delete); only bucket level and consensus hit
            // through.
            Err(S3Error::NoSuchBucket) => return S3Error::NoSuchBucket.to_response(),
            Err(S3Error::ServiceUnavailable) => {
                return S3Error::ServiceUnavailable.to_response();
            }
            Err(_) => return S3Error::InternalError.to_response(),
        }
    }
    xml_response(delete_result_xml(&deleted, quiet))
}

/// Parse DeleteObjects XML (hand-rastered like the complete XML — no
/// XML crate in the workspace): root `<Delete>`, `<Quiet>` optional,
/// `<Object><Key>` repetitions (XML unescape). Junk/empty list ->
/// `Err(())` (400 MalformedXML).
pub(crate) fn parse_delete_body(bytes: &[u8]) -> Result<(Vec<String>, bool), ()> {
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    // Root tolerates the xmlns attribute from clients (Task 13 —
    // root_body; same form as the complete XML).
    let body = crate::multipart::root_body(text, "Delete").ok_or(())?;
    let quiet = extract_tag(body, "Quiet")
        .map(str::trim)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let mut keys = Vec::new();
    let mut rest = body;
    while let Some(o_start) = rest.find("<Object>") {
        let after = &rest[o_start + "<Object>".len()..];
        let Some(o_end) = after.find("</Object>") else {
            return Err(());
        };
        let block = &after[..o_end];
        let key = extract_tag(block, "Key").ok_or(())?;
        let key = xml_unescape(key);
        if key.is_empty() {
            return Err(());
        }
        keys.push(key);
        rest = &after[o_end + "</Object>".len()..];
    }
    if keys.is_empty() {
        return Err(());
    }
    Ok((keys, quiet))
}

/// XML entity unescape for key values (`&amp;` LAST — otherwise double
/// decoding). Numeric references are no client topic (keys are UTF-8
/// text, botocore/rclone encode only the five entities).
fn xml_unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(pos) = rest.find('&') {
        out.push_str(&rest[..pos]);
        let after = &rest[pos..];
        if let Some(r) = after.strip_prefix("&lt;") {
            out.push('<');
            rest = r;
        } else if let Some(r) = after.strip_prefix("&gt;") {
            out.push('>');
            rest = r;
        } else if let Some(r) = after.strip_prefix("&quot;") {
            out.push('"');
            rest = r;
        } else if let Some(r) = after.strip_prefix("&apos;") {
            out.push('\'');
            rest = r;
        } else if let Some(r) = after.strip_prefix("&amp;") {
            out.push('&');
            rest = r;
        } else {
            // Lone & stays as it is (keys are UTF-8 text, no numeric
            // references — documented in the docs).
            out.push('&');
            rest = &after[1..];
        }
    }
    out.push_str(rest);
    out
}

/// DeleteResult XML (S3 spec): `<Deleted><Key>` per deletion — on
/// `Quiet` the list stays empty (success is then implicit).
pub fn delete_result_xml(deleted: &[String], quiet: bool) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n");
    if !quiet {
        for k in deleted {
            s.push_str(&format!(
                "  <Deleted>\n    <Key>{}</Key>\n  </Deleted>\n",
                xml_escape(k)
            ));
        }
    }
    s.push_str("</DeleteResult>\n");
    s
}

// ---------------------------------------------------------------------------
// Response forms
// ---------------------------------------------------------------------------

/// GET answer: 200 (whole content) or 206 (range slice) + metadata
/// headers. The body STREAMS (fragment-sized chunks — Task 9 streaming
/// contract); Content-Length is the known length (whole = register size,
/// range = slice length) — explicit, because a stream body has no auto
/// length. The wire stays identical to the old whole-object body.
fn object_response(
    status: StatusCode,
    meta: &ObjectMeta,
    range: Option<(u64, u64)>,
    body: ObjectBody,
) -> Response {
    let mut res = Response::builder().status(status);
    let h = res.headers_mut().expect("ResponseBuilder without errors");
    insert(h, header::ETAG, &format!("\"{}\"", meta.etag));
    // Content-Type: register value or S3 default octet-stream.
    match meta.content_type.as_deref().and_then(header_value) {
        Some(v) => {
            h.insert(header::CONTENT_TYPE, v);
        }
        None => {
            h.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
        }
    }
    insert(h, header::LAST_MODIFIED, &http_date(meta.mtime_ms));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Some((start, end)) = range {
        insert(
            h,
            header::CONTENT_RANGE,
            &format!("bytes {start}-{end}/{}", meta.size),
        );
    }
    // Content-Length: known length (the old Body::from(Vec) set it
    // automatically; the stream body needs the explicit value).
    let len = match range {
        Some((start, end)) => end - start + 1,
        None => meta.size,
    };
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    res.body(Body::from_stream(body)).expect("Body from stream")
}

/// HEAD answer: same metadata headers, Content-Length = object size,
/// no body (module docs).
fn head_response(meta: &ObjectMeta) -> Response {
    let mut res = Response::builder().status(StatusCode::OK);
    let h = res.headers_mut().expect("ResponseBuilder without errors");
    insert(h, header::ETAG, &format!("\"{}\"", meta.etag));
    match meta.content_type.as_deref().and_then(header_value) {
        Some(v) => {
            h.insert(header::CONTENT_TYPE, v);
        }
        None => {
            h.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
        }
    }
    insert(h, header::LAST_MODIFIED, &http_date(meta.mtime_ms));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(header::CONTENT_LENGTH, HeaderValue::from(meta.size));
    res.body(Body::empty()).expect("empty body")
}

/// Insert header, only if the value is valid: HeaderValues with quote
/// or control chars from a caller-supplied value (e.g. Content-Type)
/// would otherwise panic — the fallback is skipping (the calling
/// sites set the S3 default).
fn insert(h: &mut axum::http::HeaderMap, name: axum::http::HeaderName, value: &str) {
    if let Some(v) = header_value(value) {
        h.insert(name, v);
    }
}

fn header_value(s: &str) -> Option<HeaderValue> {
    HeaderValue::from_str(s).ok()
}

/// XML response with application/xml (ListObjectsV2).
fn xml_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

/// ListObjectsV2 XML (S3 spec form). KeyCount = Contents +
/// CommonPrefixes (the merge counts both against max-keys — S3 rule).
/// ETags quoted (S3 form; botocore/s3fs scale them down).
pub fn list_objects_v2_xml(bucket: &str, params: &ListParams, out: &ListOutcome) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n");
    s.push_str(&format!("  <Name>{}</Name>\n", xml_escape(bucket)));
    s.push_str(&format!(
        "  <Prefix>{}</Prefix>\n",
        xml_escape(&params.prefix)
    ));
    if let Some(d) = &params.delimiter {
        s.push_str(&format!("  <Delimiter>{}</Delimiter>\n", xml_escape(d)));
    }
    // Echo the request tokens (Ceph s3-tests read both keys; AWS form).
    s.push_str(&format!(
        "  <ContinuationToken>{}</ContinuationToken>\n",
        xml_escape(params.continuation_token.as_deref().unwrap_or(""))
    ));
    s.push_str(&format!(
        "  <StartAfter>{}</StartAfter>\n",
        xml_escape(params.start_after.as_deref().unwrap_or(""))
    ));
    s.push_str(&format!("  <MaxKeys>{}</MaxKeys>\n", params.max_keys));
    s.push_str(&format!(
        "  <KeyCount>{}</KeyCount>\n",
        out.contents.len() + out.common_prefixes.len()
    ));
    s.push_str(&format!("  <IsTruncated>{}</IsTruncated>\n", out.truncated));
    if let Some(t) = &out.next_token {
        s.push_str(&format!(
            "  <NextContinuationToken>{}</NextContinuationToken>\n",
            xml_escape(t)
        ));
    }
    for c in &out.contents {
        s.push_str(&format!(
            "  <Contents>\n    <Key>{}</Key>\n    <LastModified>{}</LastModified>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n    <StorageClass>STANDARD</StorageClass>\n  </Contents>\n",
            xml_escape(&c.key),
            iso8601(c.mtime_ms / 1000),
            xml_escape(&c.etag),
            c.size
        ));
    }
    for p in &out.common_prefixes {
        s.push_str(&format!(
            "  <CommonPrefixes>\n    <Prefix>{}</Prefix>\n  </CommonPrefixes>\n",
            xml_escape(p)
        ));
    }
    s.push_str("</ListBucketResult>\n");
    s
}

/// ListObjects-V1 XML (S3 spec form; Task 13 — rclone/s3fs default).
/// V1 differences to V2: no KeyCount/ContinuationToken, instead
/// `Marker` (echo) + `NextMarker` (only on truncation — the cursor for
/// the next page). Contents/CommonPrefixes identical to V2.
pub fn list_objects_v1_xml(bucket: &str, params: &ListParams, out: &ListOutcome) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n");
    s.push_str(&format!("  <Name>{}</Name>\n", xml_escape(bucket)));
    s.push_str(&format!(
        "  <Prefix>{}</Prefix>\n",
        xml_escape(&params.prefix)
    ));
    s.push_str(&format!(
        "  <Marker>{}</Marker>\n",
        xml_escape(params.start_after.as_deref().unwrap_or(""))
    ));
    s.push_str(&format!("  <MaxKeys>{}</MaxKeys>\n", params.max_keys));
    if let Some(d) = &params.delimiter {
        s.push_str(&format!("  <Delimiter>{}</Delimiter>\n", xml_escape(d)));
    }
    s.push_str(&format!("  <IsTruncated>{}</IsTruncated>\n", out.truncated));
    if out.truncated {
        if let Some(t) = &out.next_token {
            s.push_str(&format!("  <NextMarker>{}</NextMarker>\n", xml_escape(t)));
        }
    }
    for c in &out.contents {
        s.push_str(&format!(
            "  <Contents>\n    <Key>{}</Key>\n    <LastModified>{}</LastModified>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n    <StorageClass>STANDARD</StorageClass>\n  </Contents>\n",
            xml_escape(&c.key),
            iso8601(c.mtime_ms / 1000),
            xml_escape(&c.etag),
            c.size
        ));
    }
    for p in &out.common_prefixes {
        s.push_str(&format!(
            "  <CommonPrefixes>\n    <Prefix>{}</Prefix>\n  </CommonPrefixes>\n",
            xml_escape(p)
        ));
    }
    s.push_str("</ListBucketResult>\n");
    s
}

// ---------------------------------------------------------------------------
// Wire parsing (range, list parameters)
// ---------------------------------------------------------------------------

/// ListVersions XML (S3 spec form): `ListVersionsResult` root; every
/// current object surfaces as its single version (VersionId "null",
/// IsLatest true) — the shape AWS/MinIO answer for non-versioned
/// buckets. `KeyMarker` echoes the request start; `NextKeyMarker` /
/// `NextVersionIdMarker` appear on truncation (the S3-form key cursor).
/// No DeleteMarker entries (no versioning). Owner is omitted (boto3 and
/// the s3-tests cleanup read Key/VersionId only).
pub fn list_objects_versions_xml(bucket: &str, params: &ListParams, out: &ListOutcome) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n");
    s.push_str(&format!("  <Name>{}</Name>\n", xml_escape(bucket)));
    s.push_str(&format!(
        "  <Prefix>{}</Prefix>\n",
        xml_escape(&params.prefix)
    ));
    if let Some(m) = &params.start_after {
        s.push_str(&format!(
            "  <KeyMarker>{}</KeyMarker>\n  <VersionIdMarker>null</VersionIdMarker>\n",
            xml_escape(m)
        ));
    }
    s.push_str(&format!("  <MaxKeys>{}</MaxKeys>\n", params.max_keys));
    s.push_str(&format!(
        "  <IsTruncated>{}</IsTruncated>\n",
        out.truncated
    ));
    if out.truncated {
        if let Some(last) = out.contents.last() {
            s.push_str(&format!(
                "  <NextKeyMarker>{}</NextKeyMarker>\n  <NextVersionIdMarker>null</NextVersionIdMarker>\n",
                xml_escape(&last.key)
            ));
        }
    }
    for c in &out.contents {
        s.push_str(&format!(
            "  <Version>\n    <Key>{}</Key>\n    <VersionId>null</VersionId>\n    <IsLatest>true</IsLatest>\n    <LastModified>{}</LastModified>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n    <StorageClass>STANDARD</StorageClass>\n  </Version>\n",
            xml_escape(&c.key),
            iso8601(c.mtime_ms / 1000),
            xml_escape(&c.etag),
            c.size
        ));
    }
    s.push_str("</ListVersionsResult>\n");
    s
}

/// Parse `Range: bytes=...`. Supports: `bytes=a-b` (both inclusive),
/// `bytes=a-` (open), `bytes=-n` (suffix). Unparseable or multi-range
/// (comma) -> `None` (whole content — documented shortcut).
/// Single-form rules like when signing: raw header values.
pub(crate) fn parse_range(header: &str) -> Option<ByteRange> {
    let (unit, spec) = header.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    if spec.contains(',') {
        return None;
    }
    let spec = spec.trim();
    if let Some(rest) = spec.strip_prefix('-') {
        let n: u64 = rest.trim().parse().ok()?;
        return Some(ByteRange::Suffix(n));
    }
    let (a, b) = spec.split_once('-')?;
    let start: u64 = a.trim().parse().ok()?;
    if b.trim().is_empty() {
        return Some(ByteRange::From(start));
    }
    let end: u64 = b.trim().parse().ok()?;
    Some(ByteRange::FromTo(start, end))
}

/// Strict single query parameter (meta API rule 5, generalized for the
/// S3 list parameters): raw `'+'` = space, encoded `%2B` = plus; broken
/// percent bytes/invalid UTF-8 -> `Err(())` (400). First parameter
/// occurrence counts. Pair without `'='` is skipped (form like
/// `strict_query_string` of the meta API). pub(crate) since Task 12
/// (multipart dispatch in the same handlers).
pub(crate) fn strict_param(raw_query: Option<&str>, want: &str) -> Result<Option<String>, ()> {
    let Some(qs) = raw_query else {
        return Ok(None);
    };
    for pair in qs.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != want {
            continue;
        }
        let plus_free = v.replace('+', " ");
        let decoded = percent_decode(plus_free.as_bytes())
            .decode_utf8()
            .map_err(|_| ())?;
        return Ok(Some(decoded.into_owned()));
    }
    Ok(None)
}

/// ListObjectsV2 parameters validated (border rules like the meta API +
/// S3 spec): NUL in prefix/delimiter/start-after/continuation-token ->
/// 400 (T9 edge — NUL would merge the meta key encoding); delimiter:
/// any string (Ceph s3-tests); max-keys 1..=1000 (0/missing = 1000,
/// more/junk -> 400).
fn parse_list_params(raw_query: Option<&str>) -> Result<ListParams, ()> {
    let prefix = strict_param(raw_query, "prefix")?.unwrap_or_default();
    if prefix.contains('\0') {
        return Err(());
    }
    let delimiter = strict_param(raw_query, "delimiter")?.unwrap_or_default();
    // Any delimiter string (Ceph s3-tests list with 'a', '%', ' ', '.',
    // '\n'); NUL rejected (merge encoding); empty -> None.
    if delimiter.contains('\0') {
        return Err(());
    }
    let delimiter = if delimiter.is_empty() {
        None
    } else {
        Some(delimiter)
    };
    let start_after = strict_param(raw_query, "start-after")?;
    if start_after.as_deref().is_some_and(|s| s.contains('\0')) {
        return Err(());
    }
    let continuation_token = strict_param(raw_query, "continuation-token")?;
    if continuation_token
        .as_deref()
        .is_some_and(|s| s.contains('\0'))
    {
        return Err(());
    }
    let max_keys = match strict_param(raw_query, "max-keys")?.as_deref() {
        None | Some("") | Some("0") => 1000,
        Some(s) => {
            let n: usize = s.parse().map_err(|_| ())?;
            if !(1..=1000).contains(&n) {
                return Err(());
            }
            n
        }
    };
    Ok(ListParams {
        prefix,
        delimiter,
        max_keys,
        start_after,
        continuation_token,
    })
}

/// ListObjects-V1 parameters (Task 13): like V2, but `marker` instead
/// of continuation-token/start-after — V1 has only the exclusive
/// marker cursor (it lands as `start_after` in the common backend
/// contract).
fn parse_list_params_v1(raw_query: Option<&str>) -> Result<ListParams, ()> {
    let prefix = strict_param(raw_query, "prefix")?.unwrap_or_default();
    if prefix.contains('\0') {
        return Err(());
    }
    let delimiter = strict_param(raw_query, "delimiter")?.unwrap_or_default();
    // Any delimiter string (Ceph s3-tests list with 'a', '%', ' ', '.',
    // '\n'); NUL rejected (merge encoding); empty -> None.
    if delimiter.contains('\0') {
        return Err(());
    }
    let delimiter = if delimiter.is_empty() {
        None
    } else {
        Some(delimiter)
    };
    let marker = strict_param(raw_query, "marker")?;
    if marker.as_deref().is_some_and(|s| s.contains('\0')) {
        return Err(());
    }
    let max_keys = match strict_param(raw_query, "max-keys")?.as_deref() {
        None | Some("") | Some("0") => 1000,
        Some(s) => {
            let n: usize = s.parse().map_err(|_| ())?;
            if !(1..=1000).contains(&n) {
                return Err(());
            }
            n
        }
    };
    Ok(ListParams {
        prefix,
        delimiter,
        max_keys,
        start_after: marker,
        continuation_token: None,
    })
}

/// ListVersions request params: `prefix`, `key-marker` (exclusive start,
/// S3 form), `max-keys` (1..=1000, 0/missing = 1000). `version-id-marker`
/// is ignored (no versioning — one null version per key); a delimiter is
/// not part of ListVersions and ignored like the marker.
fn parse_list_params_versions(raw_query: Option<&str>) -> Result<ListParams, ()> {
    let prefix = strict_param(raw_query, "prefix")?.unwrap_or_default();
    if prefix.contains('\0') {
        return Err(());
    }
    let key_marker = strict_param(raw_query, "key-marker")?;
    if key_marker.as_deref().is_some_and(|s| s.contains('\0')) {
        return Err(());
    }
    let max_keys = match strict_param(raw_query, "max-keys")?.as_deref() {
        None | Some("") | Some("0") => 1000,
        Some(s) => {
            let n: usize = s.parse().map_err(|_| ())?;
            if !(1..=1000).contains(&n) {
                return Err(());
            }
            n
        }
    };
    Ok(ListParams {
        prefix,
        delimiter: None,
        max_keys,
        start_after: key_marker,
        continuation_token: None,
    })
}

/// ListVersions (GET /{bucket}?versions): the bucket has no versioning —
/// every current object surfaces as its single version (VersionId "null",
/// IsLatest true), the shape AWS/MinIO answer for non-versioned buckets.
/// S3 clients list through this operation (e.g. the Ceph s3-tests bucket
/// cleanup); DeleteMarker entries never occur.
pub(crate) async fn list_objects_versions(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    raw_query: Option<&str>,
) -> Response {
    let params = match parse_list_params_versions(raw_query) {
        Ok(p) => p,
        Err(()) => return S3Error::InvalidRequest.to_response(),
    };
    match backend
        .list_objects_v2(bucket.to_string(), params.clone())
        .await
    {
        Ok(outcome) => xml_response(list_objects_versions_xml(bucket, &params, &outcome)),
        Err(e) => e.to_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Streaming contract test (Task 9): fake backend + handler test.
    use futures::StreamExt;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;

    use crate::buckets::{BoxFuture, BucketEntry};
    use crate::users::S3User;

    /// Range parse: the three single forms; comma/junk/other unit ->
    /// None (whole content — documented shortcut).
    #[test]
    fn range_parse_single_forms() {
        assert_eq!(parse_range("bytes=0-1"), Some(ByteRange::FromTo(0, 1)));
        assert_eq!(parse_range("bytes=100-"), Some(ByteRange::From(100)));
        assert_eq!(parse_range("bytes=-5"), Some(ByteRange::Suffix(5)));
        // Empty suffix ("bytes=-") and junk: None.
        assert_eq!(parse_range("bytes=-"), None);
        assert_eq!(parse_range("bytes=abc-"), None);
        assert_eq!(parse_range("items=0-1"), None);
        // Multi-range: deliberately not supported -> None.
        assert_eq!(parse_range("bytes=0-1,4-5"), None);
        // Upper/lower case of the unit counts (HTTP form).
        assert_eq!(parse_range("BYTES=2-3"), Some(ByteRange::FromTo(2, 3)));
    }

    /// List parameters: strict decoding (rule 5), delimiter limit,
    /// max-keys clamping, NUL rejection.
    #[test]
    fn list_parameter_limits() {
        // Default: everything missing.
        let p = parse_list_params(Some("list-type=2")).unwrap();
        assert_eq!(p.prefix, "");
        assert_eq!(p.delimiter, None);
        assert_eq!(p.max_keys, 1000);
        // Percent decoding + delimiter + max-keys.
        let p = parse_list_params(Some("prefix=dir%2F&delimiter=%2F&max-keys=2")).unwrap();
        assert_eq!(p.prefix, "dir/");
        assert_eq!(p.delimiter.as_deref(), Some("/"));
        assert_eq!(p.max_keys, 2);
        // Broken bytes -> 400 material (no U+FFFD silent miss).
        assert!(parse_list_params(Some("prefix=a%ff")).is_err());
        // NUL in prefix -> 400 (T9 edge).
        assert!(parse_list_params(Some("prefix=a%00b")).is_err());
        // delimiter: any string (Ceph s3-tests); NUL -> 400 material.
        assert_eq!(
            parse_list_params(Some("delimiter=\\")).unwrap().delimiter.as_deref(),
            Some("\\")
        );
        assert!(parse_list_params(Some("delimiter=%00")).is_err());
        // max-keys over the limit or junk -> 400; 0 = default.
        assert!(parse_list_params(Some("max-keys=1001")).is_err());
        assert!(parse_list_params(Some("max-keys=junk")).is_err());
        assert_eq!(
            parse_list_params(Some("max-keys=0")).unwrap().max_keys,
            1000
        );
        // continuation-token/start-after pass through (NUL -> 400).
        let p = parse_list_params(Some("continuation-token=t%2Fx&start-after=s")).unwrap();
        assert_eq!(p.continuation_token.as_deref(), Some("t/x"));
        assert_eq!(p.start_after.as_deref(), Some("s"));
        assert!(parse_list_params(Some("continuation-token=%00")).is_err());
    }

    /// ListObjects-V1 parameters (Task 13): marker = exclusive cursor
    /// (-> start_after), strict decoding/NUL limits like V2.
    #[test]
    fn list_parameter_v1_limits() {
        let p = parse_list_params_v1(Some("prefix=dir%2F&delimiter=%2F&max-keys=3&marker=m%2Fx"))
            .unwrap();
        assert_eq!(p.prefix, "dir/");
        assert_eq!(p.delimiter.as_deref(), Some("/"));
        assert_eq!(p.max_keys, 3);
        assert_eq!(p.start_after.as_deref(), Some("m/x"));
        assert_eq!(p.continuation_token, None);
        // Defaults: everything missing.
        let p = parse_list_params_v1(None).unwrap();
        assert_eq!(p.prefix, "");
        assert_eq!(p.max_keys, 1000);
        assert_eq!(p.start_after, None);
        // NUL in marker / junk max-keys / NUL delimiter -> 400 material.
        assert!(parse_list_params_v1(Some("marker=a%00b")).is_err());
        assert!(parse_list_params_v1(Some("max-keys=1001")).is_err());
        assert!(parse_list_params_v1(Some("delimiter=%00")).is_err());
        // Any delimiter string accepted (Ceph s3-tests).
        assert_eq!(
            parse_list_params_v1(Some("delimiter=\\")).unwrap().delimiter.as_deref(),
            Some("\\")
        );
        // prefix=...&delimiter=... combined (rclone form).
        let p = parse_list_params_v1(Some("prefix=a&delimiter=%2F")).unwrap();
        assert_eq!(p.prefix, "a");
        assert_eq!(p.delimiter.as_deref(), Some("/"));
    }

    /// ListObjects-V1 XML: Marker/MaxKeys/IsTruncated + NextMarker only
    /// on truncation; Contents/CommonPrefixes like V2; no KeyCount.
    #[test]
    fn list_objects_v1_xml_form() {
        let params = ListParams {
            prefix: "dir/".into(),
            delimiter: Some("/".into()),
            max_keys: 2,
            start_after: Some("before".into()),
            continuation_token: None,
        };
        let out = ListOutcome {
            contents: vec![ListedObject {
                key: "dir/a".into(),
                size: 7,
                etag: "ab".repeat(16),
                mtime_ms: 1_796_428_800_000,
            }],
            common_prefixes: vec!["dir/sub/".into()],
            truncated: true,
            next_token: Some("dir/a".into()),
        };
        let xml = list_objects_v1_xml("media", &params, &out);
        assert!(
            xml.contains("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"),
            "{xml}"
        );
        assert!(xml.contains("<Prefix>dir/</Prefix>"), "{xml}");
        assert!(xml.contains("<Marker>before</Marker>"), "{xml}");
        assert!(xml.contains("<MaxKeys>2</MaxKeys>"), "{xml}");
        assert!(xml.contains("<Delimiter>/</Delimiter>"), "{xml}");
        assert!(xml.contains("<IsTruncated>true</IsTruncated>"), "{xml}");
        assert!(xml.contains("<NextMarker>dir/a</NextMarker>"), "{xml}");
        assert!(xml.contains("<Key>dir/a</Key>"), "{xml}");
        assert!(xml.contains("<CommonPrefixes>"), "{xml}");
        assert!(!xml.contains("<KeyCount>"), "V1 has no KeyCount");
        assert!(!xml.contains("ContinuationToken"), "{xml}");
        // Without truncation: no NextMarker; marker empty at start.
        let params0 = ListParams {
            start_after: None,
            ..params
        };
        let out0 = ListOutcome {
            truncated: false,
            next_token: None,
            ..out
        };
        let xml0 = list_objects_v1_xml("media", &params0, &out0);
        assert!(xml0.contains("<Marker></Marker>"), "{xml0}");
        assert!(!xml0.contains("<NextMarker>"), "{xml0}");
        assert!(xml0.contains("<IsTruncated>false</IsTruncated>"), "{xml0}");
    }

    /// ListObjectsV2 XML: root + namespace + Name/Prefix/Delimiter/
    /// MaxKeys/KeyCount/IsTruncated/Token + Contents/Key/LastModified/
    /// ETag/Size/StorageClass + CommonPrefixes; escape + quoted ETag.
    #[test]
    fn list_objects_v2_xml_form() {
        let params = ListParams {
            prefix: "dir/".into(),
            delimiter: Some("/".into()),
            max_keys: 1000,
            start_after: None,
            continuation_token: None,
        };
        let out = ListOutcome {
            contents: vec![ListedObject {
                key: "dir/a<b>.txt".into(),
                size: 42,
                etag: "d41d8cd98f00b204e9800998ecf8427e".into(),
                mtime_ms: 1_796_428_800_000,
            }],
            common_prefixes: vec!["dir/sub/".into()],
            truncated: true,
            next_token: Some("dir/a<b>.txt".into()),
        };
        let xml = list_objects_v2_xml("media", &params, &out);
        assert!(
            xml.contains("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"),
            "{xml}"
        );
        assert!(xml.contains("<Name>media</Name>"), "{xml}");
        assert!(xml.contains("<Prefix>dir/</Prefix>"), "{xml}");
        assert!(xml.contains("<Delimiter>/</Delimiter>"), "{xml}");
        assert!(xml.contains("<MaxKeys>1000</MaxKeys>"), "{xml}");
        assert!(xml.contains("<KeyCount>2</KeyCount>"), "{xml}");
        assert!(xml.contains("<IsTruncated>true</IsTruncated>"), "{xml}");
        assert!(
            xml.contains("<NextContinuationToken>dir/a&lt;b&gt;.txt</NextContinuationToken>"),
            "{xml}"
        );
        assert!(xml.contains("<Key>dir/a&lt;b&gt;.txt</Key>"), "{xml}");
        assert!(
            xml.contains("<LastModified>2026-12-05T00:00:00Z</LastModified>"),
            "{xml}"
        );
        assert!(
            xml.contains("<ETag>\"d41d8cd98f00b204e9800998ecf8427e\"</ETag>"),
            "{xml}"
        );
        assert!(xml.contains("<Size>42</Size>"), "{xml}");
        assert!(
            xml.contains("<StorageClass>STANDARD</StorageClass>"),
            "{xml}"
        );
        assert!(xml.contains("<CommonPrefixes>"), "{xml}");
        assert!(xml.contains("<Prefix>dir/sub/</Prefix>"), "{xml}");
        // Empty page: roots stay, KeyCount 0, no token.
        let empty = list_objects_v2_xml(
            "b",
            &ListParams {
                prefix: String::new(),
                delimiter: None,
                max_keys: 1000,
                start_after: None,
                continuation_token: None,
            },
            &ListOutcome {
                contents: vec![],
                common_prefixes: vec![],
                truncated: false,
                next_token: None,
            },
        );
        assert!(empty.contains("<KeyCount>0</KeyCount>"), "{empty}");
        assert!(!empty.contains("NextContinuationToken"), "{empty}");
    }

    /// CopyObjectResult XML: ETag quoted + LastModified from
    /// mtime_ms.
    #[test]
    fn copy_result_xml_form() {
        let xml = copy_result_xml("abc123", 1_796_428_800_000);
        assert!(xml.contains("<CopyObjectResult>"), "{xml}");
        assert!(xml.contains("<ETag>\"abc123\"</ETag>"), "{xml}");
        assert!(
            xml.contains("<LastModified>2026-12-05T00:00:00Z</LastModified>"),
            "{xml}"
        );
    }

    /// DeleteObjects body parse: keys + Quiet; XML escape in keys is
    /// unescaped; junk forms -> Err (empty list, missing root, open
    /// Object block, empty key).
    #[test]
    fn delete_body_parse() {
        let ok = b"<Delete><Object><Key>a.txt</Key></Object><Object><Key>dir/b&amp;c</Key></Object></Delete>".to_vec();
        let (keys, quiet) = parse_delete_body(&ok).unwrap();
        assert_eq!(keys, vec!["a.txt".to_string(), "dir/b&c".to_string()]);
        assert!(!quiet);
        // Quiet variant (rclone/batch form).
        let quiet_body =
            b"<Delete><Quiet>true</Quiet><Object><Key>x</Key></Object></Delete>".to_vec();
        let (keys, quiet) = parse_delete_body(&quiet_body).unwrap();
        assert_eq!(keys, vec!["x".to_string()]);
        assert!(quiet);
        // Empty list / missing root / open block / empty key -> Err.
        assert!(parse_delete_body(b"<Delete></Delete>").is_err());
        assert!(parse_delete_body(b"<Object><Key>x</Key></Object>").is_err());
        assert!(parse_delete_body(b"<Delete><Object><Key>x</Key></Delete>").is_err());
        assert!(parse_delete_body(b"<Delete><Object><Key></Key></Object></Delete>").is_err());
        assert!(parse_delete_body(&[0xff, 0xfe]).is_err());
    }

    /// Delete root with xmlns attribute (client send behavior, Task
    /// 13): parsed like the bare form; "<Deleted>" is no Delete root.
    #[test]
    fn delete_body_with_namespace() {
        let ns = b"<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>a.txt</Key></Object></Delete>".to_vec();
        let (keys, quiet) = parse_delete_body(&ns).unwrap();
        assert_eq!(keys, vec!["a.txt".to_string()]);
        assert!(!quiet);
        assert!(parse_delete_body(b"<Deleted><Key>a</Key></Deleted>").is_err());
    }

    /// xml_unescape: the five entities, lone & stays, mixed.
    #[test]
    fn xml_unescape_entities() {
        assert_eq!(xml_unescape("&lt;&gt;&amp;&quot;&apos;"), "<>&\"'");
        assert_eq!(xml_unescape("a &amp; b & c"), "a & b & c");
        assert_eq!(xml_unescape("plain"), "plain");
    }

    /// DeleteResult XML: Deleted list with escaped keys; Quiet -> empty.
    #[test]
    fn delete_result_xml_form() {
        let keys = vec!["a.txt".to_string(), "dir/<b>".to_string()];
        let xml = delete_result_xml(&keys, false);
        assert!(
            xml.contains("<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"),
            "{xml}"
        );
        assert!(xml.contains("<Key>a.txt</Key>"), "{xml}");
        assert!(xml.contains("<Key>dir/&lt;b&gt;</Key>"), "{xml}");
        assert_eq!(xml.matches("<Deleted>").count(), 2, "{xml}");
        let quiet = delete_result_xml(&keys, true);
        assert!(!quiet.contains("<Deleted>"), "{quiet}");
    }

    // -----------------------------------------------------------------------
    // Streaming contract (Task 9): the GET handler streams the backend's
    // chunks — the node never holds the whole object (memory bounded by
    // the fragment size). The fake backend serves a 3000-byte object in
    // 3 chunks of 1000 bytes ("fragment size" here is a stand-in — the
    // contract is that the handler consumes the stream lazily, one
    // fragment at a time, instead of buffering the whole object).
    // -----------------------------------------------------------------------

    /// Deterministic fake object: 3000 bytes (3 chunks of 1000).
    fn fake_object() -> Vec<u8> {
        (0..3000u32).map(|i| (i % 251) as u8).collect()
    }

    /// Fake backend: only `get_object` serves (the contract test drives
    /// the GET handler); every other method is unreachable for the test.
    struct FakeBackend {
        /// Counts the chunks the fake produced — the handler pulls them
        /// lazily (streaming), never all at once (buffering).
        yielded: Arc<AtomicUsize>,
    }

    impl S3Backend for FakeBackend {
        fn get_object(
            &self,
            _bucket: String,
            _key: String,
            range: Option<ByteRange>,
        ) -> BoxFuture<'static, Result<ObjectGet, S3Error>> {
            let yielded = self.yielded.clone();
            Box::pin(async move {
                let data = fake_object();
                // Slice like the node's range resolution (the test fixes
                // the slice directly here).
                let (start, end) = match range {
                    None => (0u64, data.len() as u64),
                    Some(ByteRange::FromTo(a, b)) => (a, b + 1),
                    Some(ByteRange::From(a)) => (a, data.len() as u64),
                    Some(ByteRange::Suffix(n)) => (data.len() as u64 - n, data.len() as u64),
                };
                let slice = data[start as usize..end as usize].to_vec();
                // One chunk per 1000 bytes — each chunk is counted when
                // the handler pulls it from the stream.
                let chunks = futures::stream::unfold(slice, move |mut rest| {
                    let yielded = yielded.clone();
                    async move {
                        if rest.is_empty() {
                            return None;
                        }
                        let take = std::cmp::min(1000, rest.len());
                        let chunk: Vec<u8> = rest.drain(..take).collect();
                        yielded.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Some((Ok(axum::body::Bytes::from(chunk)), rest))
                    }
                });
                Ok(ObjectGet {
                    meta: ObjectMeta {
                        size: data.len() as u64,
                        etag: "fake-etag".into(),
                        mtime_ms: 1_796_428_800_000,
                        content_type: None,
                    },
                    body: Box::pin(chunks),
                    range: range.map(|_| (start, end - 1)),
                })
            })
        }

        fn s3_users(&self) -> BoxFuture<'static, BTreeMap<String, S3User>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn create_bucket(
            &self,
            _name: String,
            _owner: String,
        ) -> BoxFuture<'static, Result<(), S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn delete_bucket(&self, _name: String) -> BoxFuture<'static, Result<(), S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn bucket_exists(&self, _name: String) -> BoxFuture<'static, bool> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn list_buckets(&self) -> BoxFuture<'static, Vec<BucketEntry>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn put_object(
            &self,
            _bucket: String,
            _key: String,
            _content_type: Option<String>,
            _body: axum::body::Body,
        ) -> BoxFuture<'static, Result<ObjectPut, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn head_object(
            &self,
            _bucket: String,
            _key: String,
        ) -> BoxFuture<'static, Result<ObjectMeta, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn delete_object(
            &self,
            _bucket: String,
            _key: String,
        ) -> BoxFuture<'static, Result<bool, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn list_objects_v2(
            &self,
            _bucket: String,
            _params: ListParams,
        ) -> BoxFuture<'static, Result<ListOutcome, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn create_multipart_upload(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
        ) -> BoxFuture<'static, Result<(), S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn upload_part(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
            _part_number: u32,
            _body: axum::body::Body,
        ) -> BoxFuture<'static, Result<crate::multipart::PartPut, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn list_parts(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
        ) -> BoxFuture<'static, Result<crate::multipart::PartsList, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn complete_multipart_upload(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
            _parts: Vec<crate::multipart::CompletePart>,
        ) -> BoxFuture<'static, Result<crate::multipart::CompleteOut, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
        fn abort_multipart_upload(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
        ) -> BoxFuture<'static, Result<bool, S3Error>> {
            Box::pin(async { unreachable!("not used by the contract test") })
        }
    }

    /// Streaming contract (Task 9): the handler streams the backend's
    /// chunks — after the first response bytes only the FIRST fragment
    /// was produced (no whole-object buffering). Bytes stay identical;
    /// Content-Length = known length.
    #[tokio::test]
    async fn download_streams_fragment_by_fragment() {
        let yielded = Arc::new(AtomicUsize::new(0));
        let resp = object_get(
            State(S3State::new(Some(Arc::new(FakeBackend {
                yielded: yielded.clone(),
            })))),
            Extension(AuthUser {
                access_key: "AK".into(),
            }),
            axum::extract::Path(("media".to_string(), "big.bin".to_string())),
            HeaderMap::new(),
            axum::extract::RawQuery(None),
        )
        .await;
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_LENGTH)
                .map(|v| v.as_bytes()),
            Some(&b"3000"[..]),
            "Content-Length = object size (known length)"
        );
        let mut body = resp.into_body().into_data_stream();
        let first = body.next().await.unwrap().unwrap();
        assert_eq!(first.len(), 1000);
        assert_eq!(
            yielded.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "streaming contract: after the first response bytes only the \
             first fragment was produced — the node never buffers the \
             whole object"
        );
        let mut all = first.to_vec();
        while let Some(chunk) = body.next().await {
            all.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(all, fake_object(), "download stays byte-identical");
        assert_eq!(yielded.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    /// Range download keeps the wire form (Task 9): 206 + Content-Range +
    /// Content-Length = slice length; the streamed bytes are the slice.
    #[tokio::test]
    async fn download_range_keeps_wire_form() {
        let yielded = Arc::new(AtomicUsize::new(0));
        let mut headers = HeaderMap::new();
        headers.insert(header::RANGE, "bytes=1500-2499".parse().unwrap());
        let resp = object_get(
            State(S3State::new(Some(Arc::new(FakeBackend {
                yielded: yielded.clone(),
            })))),
            Extension(AuthUser {
                access_key: "AK".into(),
            }),
            axum::extract::Path(("media".to_string(), "big.bin".to_string())),
            headers,
            axum::extract::RawQuery(None),
        )
        .await;
        assert_eq!(resp.status(), 206);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_RANGE)
                .map(|v| v.as_bytes()),
            Some(&b"bytes 1500-2499/3000"[..])
        );
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_LENGTH)
                .map(|v| v.as_bytes()),
            Some(&b"1000"[..]),
            "Content-Length = slice length"
        );
        let mut body = resp.into_body().into_data_stream();
        let mut all = Vec::new();
        while let Some(chunk) = body.next().await {
            all.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(all, fake_object()[1500..2500]);
        assert_eq!(
            yielded.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the range slice is one fragment here"
        );
    }

    /// Delimiter: ANY string accepted (Ceph s3-tests list with 'a', '%',
    /// ' ', '.', '\n'); NUL rejected (merge encoding); empty -> None.
    /// Both list parsers (V1 + V2) share the rule.
    #[test]
    fn delimiter_any_string() {
        let cases = [
            ("delimiter=a", "a"),
            ("delimiter=%25", "%"),
            ("delimiter=%20", " "),
            ("delimiter=.", "."),
            ("delimiter=%0A", "\n"),
        ];
        for (q, want) in cases {
            let p = parse_list_params(Some(q)).unwrap_or_else(|_| panic!("accepted: {q}"));
            assert_eq!(p.delimiter.as_deref(), Some(want), "{q}");
            let p1 = parse_list_params_v1(Some(q)).unwrap_or_else(|_| panic!("v1: {q}"));
            assert_eq!(p1.delimiter.as_deref(), Some(want), "v1 {q}");
        }
        // empty -> None; NUL -> 400 material.
        assert_eq!(parse_list_params(Some("delimiter=")).unwrap().delimiter, None);
        assert!(parse_list_params(Some("delimiter=%00")).is_err());
        assert!(parse_list_params_v1(Some("delimiter=%00")).is_err());
    }

    /// ListObjectsV2 echoes ContinuationToken + StartAfter (the Ceph
    /// s3-tests read both keys; AWS includes them in the response).
    #[test]
    fn list_objects_v2_xml_echoes_tokens() {
        let out = ListOutcome {
            contents: vec![],
            common_prefixes: vec![],
            truncated: false,
            next_token: None,
        };
        let params = ListParams {
            prefix: String::new(),
            delimiter: None,
            max_keys: 1000,
            start_after: Some("bar".into()),
            continuation_token: Some("tok123".into()),
        };
        let xml = list_objects_v2_xml("media", &params, &out);
        assert!(xml.contains("<ContinuationToken>tok123</ContinuationToken>"), "{xml}");
        assert!(xml.contains("<StartAfter>bar</StartAfter>"), "{xml}");
        // Absent params echo empty.
        let params2 = ListParams {
            continuation_token: None,
            start_after: None,
            ..params
        };
        let xml2 = list_objects_v2_xml("media", &params2, &out);
        assert!(xml2.contains("<ContinuationToken></ContinuationToken>"), "{xml2}");
        assert!(xml2.contains("<StartAfter></StartAfter>"), "{xml2}");
    }

    /// ListVersions XML (S3 spec form): ListVersionsResult root; every
    /// current object surfaces as its single version (VersionId "null",
    /// IsLatest true) — the shape AWS/MinIO answer for non-versioned
    /// buckets. NextKeyMarker only on truncation; no DeleteMarkers
    /// (no versioning).
    #[test]
    fn list_objects_versions_xml_form() {
        let params = ListParams {
            prefix: String::new(),
            delimiter: None,
            max_keys: 1000,
            start_after: None,
            continuation_token: None,
        };
        let out = ListOutcome {
            contents: vec![ListedObject {
                key: "note.txt".into(),
                size: 12,
                etag: "abc123".into(),
                mtime_ms: 1_700_000_000_000,
            }],
            common_prefixes: vec![],
            truncated: false,
            next_token: None,
        };
        let xml = list_objects_versions_xml("media", &params, &out);
        assert!(xml.starts_with("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"), "prolog");
        assert!(xml.contains("<ListVersionsResult"), "root element");
        assert!(xml.contains("<Name>media</Name>"));
        assert!(xml.contains("<Version>"));
        assert!(xml.contains("<Key>note.txt</Key>"));
        assert!(xml.contains("<VersionId>null</VersionId>"));
        assert!(xml.contains("<IsLatest>true</IsLatest>"));
        assert!(xml.contains("<ETag>\"abc123\"</ETag>"));
        assert!(xml.contains("<Size>12</Size>"));
        assert!(!xml.contains("<DeleteMarker>"), "no versioning -> no markers");

        // Truncation: NextKeyMarker = last key (the S3-form cursor).
        let truncated = ListOutcome {
            truncated: true,
            ..out.clone()
        };
        let xml2 = list_objects_versions_xml("media", &params, &truncated);
        assert!(xml2.contains("<IsTruncated>true</IsTruncated>"));
        assert!(xml2.contains("<NextKeyMarker>note.txt</NextKeyMarker>"));
        assert!(xml2.contains("<NextVersionIdMarker>null</NextVersionIdMarker>"));
    }
}
