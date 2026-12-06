//! Objekt-Operationen der S3-Oberflaeche (Plan 3, Task 11): Put/Get(+Range)/
//! Head/Delete/Copy + ListObjectsV2 — gegengecheckt an denselben Routen wie
//! die Bucket-Operationen (task-10-report §2: dieselbe SigV4-Middleware,
//! `Extension<AuthUser>`, der Body bleibt unangetastet fuer die Pipeline —
//! der Body-Reader sitzt IM Handler, nicht in der Middleware).
//!
//! Backend-Naht: die Objekt-Methoden von [`crate::buckets::S3Backend`]
//! implementiert der Knoten (nodaric-node) gegen die Task-5/6-Pipelines
//! (Schreiben/Lesen/Loeschen) und gegen die geteilte Cross-Shard-Merge-
//! Engine `nodaric_meta::api::merged_prefix_scan` (ListObjectsV2). Der
//! Knoten reicht den Bucket-FAKTOR aus dem Config-State in die Pipeline
//! (Ledger H2 — `put_object`/`get_object`-Parameter `replication`).
//!
//! aws-chunked / `x-amz-checksum-*`: die Dekodierung ist Task 13 (Brief —
//! Chunk-Framing + Trailer-Parse ist nicht trivial). Ein Request mit
//! `Content-Encoding: aws-chunked` wird hier mit 501 abgelehnt statt das
//! Chunk-Framing still als Inhalt zu speichern. Checksummen-Header werden
//! ignoriert (Integritaet kommt aus BLAKE3/Manifest — Task-8-Regel).
//!
//! HEAD traegt die Metadata als HTTP-Header (ETag, Last-Modified,
//! Content-Length, Content-Type — S3-Spec + s3fs-Attribut-Caching), NICHT
//! als XML-Body: der Content-Length-Header muesst die Objekt-Groesse sein,
//! ein XML-Body wuerde genau diesen Wert verfaelschen (dokumentierte
//! Abweichung vom Brief-Wortlaut "metadata XML").

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Extension;
use percent_encoding::percent_decode;

use crate::buckets::{http_date, iso8601, xml_escape, S3Backend};
use crate::routes::{valid_bucket_name, valid_object_key, AuthUser, S3State};
use crate::xml::S3Error;

// ---------------------------------------------------------------------------
// Backend-Vertragstypen (Projectionen fuer die S3-Schicht — der Knoten
// uebersetzt sie von seinen Pipeline-Typen).
// ---------------------------------------------------------------------------

/// Objekt-Metadata (Projektion des `ObjectRegister`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: String,
    /// Erstellungs-/Ueberschreibzeit in ms seit der Epoch (Last-Modified).
    pub mtime_ms: u64,
    pub content_type: Option<String>,
}

/// Ergebnis von PutObject (auch CopyObject-Ziel).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPut {
    pub etag: String,
    pub size: u64,
    pub mtime_ms: u64,
}

/// Ergebnis von GetObject. `range` = die Aufgeloeste ABSOLUTE Slice-Grenze
/// (inklusiv), `None` = ganzer Inhalt — der Knoten loest die Range gegen
/// die Register-Groesse auf (416-Semantik sitzt dort).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectGet {
    pub meta: ObjectMeta,
    pub bytes: Vec<u8>,
    pub range: Option<(u64, u64)>,
}

/// Byte-Range eines GETs (S3-Wire-Form; der Knoten uebersetzt sie in den
/// Pipeline-Typ `nodaric_data::write::ByteRange` — Schicht-Regel: dieses
/// Crate kennt nodaric-data nicht).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `bytes=a-b` — beide Enden inklusiv.
    FromTo(u64, u64),
    /// `bytes=a-` — bis zum Ende.
    From(u64),
    /// `bytes=-n` — die letzten n Bytes.
    Suffix(u64),
}

/// Validierte ListObjectsV2-Parameter (strenge Dekodierung sitzt an der
/// Wire-Kante — Meta-API-Regel 5: defekte Prozent-Bytes sind 400, kein
/// U+FFFD-Silent-Miss).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListParams {
    pub prefix: String,
    /// Nur `'/'` oder leer (wie die Meta-API; andere Delimiter -> 400).
    pub delimiter: Option<String>,
    /// 1..=1000 (0/fehlend = 1000; mehr -> 400 an der Kante).
    pub max_keys: usize,
    /// Exklusiver Start in S3-Key-Form; `continuation_token` hat Vorrang
    /// (S3-Semantik).
    pub start_after: Option<String>,
    pub continuation_token: Option<String>,
}

/// Ein gelistetes Objekt (Key bereits in S3-Form — ohne `bucket\0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    pub etag: String,
    pub mtime_ms: u64,
}

/// Eine ListObjectsV2-Seite (Roh-Keys zurueckgemappt: `bucket\0key` ->
/// `key`; Cursor = letzter Roh-Key, Merge-Semantik T10).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOutcome {
    pub contents: Vec<ListedObject>,
    pub common_prefixes: Vec<String>,
    pub truncated: bool,
    pub next_token: Option<String>,
}

// ---------------------------------------------------------------------------
// Handler
// ---------------------------------------------------------------------------

/// PUT /v1/s3/{bucket}/{key..} — PutObject (Body-Stream unangebrochen in
/// die Task-5-Pipeline) oder CopyObject (`x-amz-copy-source`-Header).
/// Erfolg: 200 + ETag-Header (S3-Form: quoted).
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
    if !valid_bucket_name(&bucket) || !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    // ?uploadId= -> UploadPart (Task 12; partNumber Pflicht). Ohne
    // uploadId: normaler PUT (fremde Query-Paare ignoriert — S3-Regel).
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
    // aws-chunked-Framing: Dekodierung ist Task 13 (Brief) — bis dahin
    // explizit ablehnen statt das Chunk-Framing als Inhalt zu speichern.
    if headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("aws-chunked"))
    {
        return S3Error::NotImplemented.to_response();
    }
    // CopyObject: Quelle linearisiert lesen -> Ziel-Pipeline.
    if let Some(src) = headers
        .get("x-amz-copy-source")
        .and_then(|v| v.to_str().ok())
    {
        return copy_object(&backend, src, &bucket, &key).await;
    }
    // Content-Type: Header-Wert oder nichts (GET/HEAD servieren dann
    // application/octet-stream — S3-Default).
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

/// GET /v1/s3/{bucket}/{key..} — GetObject mit Range-Support. Gueltige
/// Range -> 206 + Content-Range; unerfuellbar -> 416 InvalidRange; ohne
/// Range -> 200. Nicht parsebare oder Multi-Range-Header werden ignoriert
/// (ganzer Inhalt — dokumentierter Shortcut; S3-Clients senden nur die
/// Einzel-Range-Form).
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
    if !valid_bucket_name(&bucket) || !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    // ?uploadId= -> ListParts (Task 12); sonst GetObject.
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
            object_response(status, &obj.meta, obj.range, obj.bytes)
        }
        Err(e) => e.to_response(),
    }
}

/// HEAD /v1/s3/{bucket}/{key..} — Metadata als Header (S3-Spec; s3fs-
/// Attribut-Caching liest ETag/Last-Modified/Content-Length). Kein
/// XML-Body (Modul-Doku: der Content-Length muesst die Objekt-Groesse
/// sein). Fehlendes Objekt -> 404 (Body fuer Clients blind — Task-10-
/// Muster).
pub(crate) async fn object_head(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) || !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    match backend.head_object(bucket, key).await {
        Ok(meta) => head_response(&meta),
        Err(e) => e.to_response(),
    }
}

/// DELETE /v1/s3/{bucket}/{key..} — S3-Semantik: IMMER 204, auch wenn das
/// Objekt fehlte (idempotent). Fehlendes Bucket bleibt 404 NoSuchBucket
/// (S3-Semantik — das Bucket-Register entscheidet).
pub(crate) async fn object_delete(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) || !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    // ?uploadId= -> AbortMultipartUpload (Task 12); sonst DeleteObject.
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

/// GET /v1/s3/{bucket}?list-type=2 — ListObjectsV2 (ersetzt den 501-Zweig
/// in `bucket_get` an derselben Route). Parameter werden hier streng an
/// der Wire-Kante dekodiert (Meta-API-Regel 5), dann geht der validierte
/// Vertrag an das Backend (Cross-Shard-Merge + Key-Rueckmapping).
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

// ---------------------------------------------------------------------------
// CopyObject
// ---------------------------------------------------------------------------

/// CopyObject: `x-amz-copy-source` = `bucket/key` (pro Prozent-Encoding
/// kodiert — botocore kodiert den Header-Wert; `?versionId=` wird
/// verworfen, Versioning ist kein Plan-3-Thema). Quelle wird linearisiert
/// gelesen (get_object/ReadIndex) und in die Ziel-Pipeline geschrieben
/// (neue Register-Zeile = neue Version; Cross-Bucket erlaubt, Copy im
/// gleichen Bucket ueberschreibt den Ziel-Key).
async fn copy_object(
    backend: &Arc<dyn S3Backend>,
    source: &str,
    bucket: &str,
    key: &str,
) -> Response {
    let decoded = match percent_decode(source.as_bytes()).decode_utf8() {
        Ok(s) => s.into_owned(),
        Err(_) => return S3Error::InvalidRequest.to_response(),
    };
    let decoded = decoded.split('?').next().unwrap_or_default().to_string();
    let Some((src_bucket, src_key)) = decoded.split_once('/') else {
        return S3Error::InvalidRequest.to_response();
    };
    if !valid_bucket_name(src_bucket) || !valid_object_key(src_key) {
        return S3Error::InvalidRequest.to_response();
    }
    match backend
        .get_object(src_bucket.to_string(), src_key.to_string(), None)
        .await
    {
        Ok(src) => {
            // Content-Type der Quelle wandert mit (S3-Copy-Semantik).
            let content_type = src.meta.content_type;
            match backend
                .put_object(
                    bucket.to_string(),
                    key.to_string(),
                    content_type,
                    Body::from(src.bytes),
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

/// CopyObjectResult-XML (200-Antwort von PUT mit x-amz-copy-source).
fn copy_result_xml(etag: &str, mtime_ms: u64) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult>\n  <ETag>\"{}\"</ETag>\n  <LastModified>{}</LastModified>\n</CopyObjectResult>\n",
        xml_escape(etag),
        iso8601(mtime_ms / 1000)
    )
}

// ---------------------------------------------------------------------------
// Antwort-Formen
// ---------------------------------------------------------------------------

/// GET-Antwort: 200 (ganzer Inhalt) oder 206 (Range-Slice) + Metadata-
/// Header. Content-Length setzt hyper aus dem Body (bekannte Laenge).
fn object_response(
    status: StatusCode,
    meta: &ObjectMeta,
    range: Option<(u64, u64)>,
    bytes: Vec<u8>,
) -> Response {
    let mut res = Response::builder().status(status);
    let h = res.headers_mut().expect("ResponseBuilder ohne Fehler");
    insert(h, header::ETAG, &format!("\"{}\"", meta.etag));
    // Content-Type: Register-Wert oder S3-Default octet-stream.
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
    res.body(Body::from(bytes)).expect("Body aus Vec<u8>")
}

/// HEAD-Antwort: dieselben Metadata-Header, Content-Length = Objekt-
/// Groesse, kein Body (Modul-Doku).
fn head_response(meta: &ObjectMeta) -> Response {
    let mut res = Response::builder().status(StatusCode::OK);
    let h = res.headers_mut().expect("ResponseBuilder ohne Fehler");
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
    res.body(Body::empty()).expect("leerer Body")
}

/// Header einsetzen, nur wenn der Wert gueltig ist: HeaderValues mit
/// Quote oder Steuerzeichen aus einem caller-gelieferten Wert (z. B.
/// Content-Type) wuerden sonst panic'en — der Fallback ist das
/// Ueberspringen (die aufrufenden Stellen setzen den S3-Default).
fn insert(h: &mut axum::http::HeaderMap, name: axum::http::HeaderName, value: &str) {
    if let Some(v) = header_value(value) {
        h.insert(name, v);
    }
}

fn header_value(s: &str) -> Option<HeaderValue> {
    HeaderValue::from_str(s).ok()
}

/// XML-Antwort mit application/xml (ListObjectsV2).
fn xml_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

/// ListObjectsV2-XML (S3-Spec-Form). KeyCount = Contents + CommonPrefixes
/// (der Merge zaehlt beides gegen max-keys — S3-Regel). ETags gequotet
/// (S3-Form; botocore/s3fs schalen sie runter).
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

// ---------------------------------------------------------------------------
// Wire-Parsing (Range, List-Parameter)
// ---------------------------------------------------------------------------

/// `Range: bytes=...` parsen. Unterstuetzt: `bytes=a-b` (beide inklusiv),
/// `bytes=a-` (offen), `bytes=-n` (Suffix). Nicht parsebar oder
/// Multi-Range (Komma) -> `None` (ganzer Inhalt — dokumentierter
/// Shortcut). Einzelform-Regeln wie beim Signieren: rohe Header-Werte.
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

/// Strenge Einzel-Query-Parameter (Meta-API-Regel 5, generalisiert fuer
/// die S3-List-Parameter): rohes `'+'` = Leerzeichen, kodiertes `%2B` =
/// Plus; defekte Prozent-Bytes/ungueltiges UTF-8 -> `Err(())` (400).
/// Erste Parameter-Stelle zaehlt. Paar ohne `'='` wird uebersprungen
/// (Form wie `strict_query_string` der Meta-API). pub(crate) seit Task 12
/// (Multipart-Dispatch in denselben Handlern).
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

/// ListObjectsV2-Parameter validiert (Grenzregeln wie die Meta-API +
/// S3-Spec): NUL in prefix/start-after/continuation-token -> 400
/// (T9-Kante — NUL wuerde die Meta-Key-Kodierung verschmelzen lassen);
/// delimiter nur `'/'` oder leer; max-keys 1..=1000 (0/fehlend = 1000,
/// mehr/Muell -> 400).
fn parse_list_params(raw_query: Option<&str>) -> Result<ListParams, ()> {
    let prefix = strict_param(raw_query, "prefix")?.unwrap_or_default();
    if prefix.contains('\0') {
        return Err(());
    }
    let delimiter = strict_param(raw_query, "delimiter")?.unwrap_or_default();
    let delimiter = match delimiter.as_str() {
        "" => None,
        "/" => Some("/".to_string()),
        _ => return Err(()),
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Range-Parse: die drei Einzelformen; Komma/Muell/andere Unit ->
    /// None (ganzer Inhalt — dokumentierter Shortcut).
    #[test]
    fn range_parse_einzelformen() {
        assert_eq!(parse_range("bytes=0-1"), Some(ByteRange::FromTo(0, 1)));
        assert_eq!(parse_range("bytes=100-"), Some(ByteRange::From(100)));
        assert_eq!(parse_range("bytes=-5"), Some(ByteRange::Suffix(5)));
        // Leerer Suffix ("bytes=-") und Muell: None.
        assert_eq!(parse_range("bytes=-"), None);
        assert_eq!(parse_range("bytes=abc-"), None);
        assert_eq!(parse_range("items=0-1"), None);
        // Multi-Range: bewusst nicht unterstuetzt -> None.
        assert_eq!(parse_range("bytes=0-1,4-5"), None);
        // Gross/Klein-Schreibung der Unit zaehlt (HTTP-Form).
        assert_eq!(parse_range("BYTES=2-3"), Some(ByteRange::FromTo(2, 3)));
    }

    /// List-Parameter: Strict-Dekodierung (Regel 5), delimiter-Grenze,
    /// max-keys-Klemmung, NUL-Ablehnung.
    #[test]
    fn list_parameter_grenzen() {
        // Default: alles fehlend.
        let p = parse_list_params(Some("list-type=2")).unwrap();
        assert_eq!(p.prefix, "");
        assert_eq!(p.delimiter, None);
        assert_eq!(p.max_keys, 1000);
        // Prozent-Dekodierung + delimiter + max-keys.
        let p = parse_list_params(Some("prefix=dir%2F&delimiter=%2F&max-keys=2")).unwrap();
        assert_eq!(p.prefix, "dir/");
        assert_eq!(p.delimiter.as_deref(), Some("/"));
        assert_eq!(p.max_keys, 2);
        // Defekte Bytes -> 400-Material (kein U+FFFD-Silent-Miss).
        assert!(parse_list_params(Some("prefix=a%ff")).is_err());
        // NUL im prefix -> 400 (T9-Kante).
        assert!(parse_list_params(Some("prefix=a%00b")).is_err());
        // delimiter nur '/' oder leer.
        assert!(parse_list_params(Some("delimiter=\\")).is_err());
        // max-keys ueber der Obergrenze oder Muell -> 400; 0 = Default.
        assert!(parse_list_params(Some("max-keys=1001")).is_err());
        assert!(parse_list_params(Some("max-keys=muell")).is_err());
        assert_eq!(
            parse_list_params(Some("max-keys=0")).unwrap().max_keys,
            1000
        );
        // continuation-token/start-after durchreichen (NUL -> 400).
        let p = parse_list_params(Some("continuation-token=t%2Fx&start-after=s")).unwrap();
        assert_eq!(p.continuation_token.as_deref(), Some("t/x"));
        assert_eq!(p.start_after.as_deref(), Some("s"));
        assert!(parse_list_params(Some("continuation-token=%00")).is_err());
    }

    /// ListObjectsV2-XML: Wurzel + Namespace + Name/Prefix/Delimiter/
    /// MaxKeys/KeyCount/IsTruncated/Token + Contents/Key/LastModified/
    /// ETag/Size/StorageClass + CommonPrefixes; Escape + quoted ETag.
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
        let xml = list_objects_v2_xml("medien", &params, &out);
        assert!(
            xml.contains("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"),
            "{xml}"
        );
        assert!(xml.contains("<Name>medien</Name>"), "{xml}");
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
        // Leere Seite: Wurzeln bleiben, KeyCount 0, kein Token.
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

    /// CopyObjectResult-XML: ETag gequotet + LastModified aus mtime_ms.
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
}
