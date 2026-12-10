//! S3 surface router (Plan 3, Task 10): SigV4 middleware + bucket routes,
//! mounted on the dedicated `[s3]` port (runtime.rs — decision in the
//! task-10 report: dev-cluster convention reserves 9001..9003, SigV4 is
//! the auth of this public surface, therefore NO G1 secret).
//!
//! Middleware contract for Tasks 11-13: `sigv4_auth` verifies every
//! request against the user register and inserts the authenticated
//! access key as an [`AuthUser`] extension; handlers pull it via
//! `Extension<AuthUser>`. An error is the response (S3 XML, 403/400) —
//! the handler is never reached without the extension. Nodes without `[raft]`
//! (`backend == None`) answer 503 on ALL routes (documented).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{middleware, Extension, Router};

use crate::buckets::{list_buckets_xml, location_xml, S3Backend};
use crate::sigv4::{parse_authorization, verify_sigv4, RequestParts, SigV4Error};
use crate::users::{lookup, SecretStatus};
use crate::xml::S3Error;

/// Router state: backend of the node (`None` = without `[raft]` layer -> 503).
#[derive(Clone)]
pub struct S3State {
    backend: Option<Arc<dyn S3Backend>>,
}

impl S3State {
    /// State with the given backend (Task 9: the streaming contract test
    /// drives the object handlers directly).
    pub(crate) fn new(backend: Option<Arc<dyn S3Backend>>) -> Self {
        Self { backend }
    }

    /// Backend clone for the handlers (object routes in `objects.rs` and
    /// the list branch of `bucket_get`).
    pub(crate) fn backend(&self) -> Option<Arc<dyn S3Backend>> {
        self.backend.clone()
    }
}

/// Authenticated caller — inserted by [`sigv4_auth`], owner context
/// for CreateBucket and the ListBuckets owner field.
#[derive(Debug, Clone)]
pub struct AuthUser {
    pub access_key: String,
}

/// The S3 router (Task 13 — wire form): root mount (`/` = ListBuckets,
/// `/{bucket}` = bucket operations incl. POST `?delete` = DeleteObjects,
/// `/{bucket}/{*key}` = object operations + multipart) is the form
/// real clients (aws-cli/rclone/s3fs) send — path-style, SigV4 signs
/// the REAL request path. The earlier `/v1/s3` prefix stays as a flat
/// second route table (Task-10/11/12-e2e contract): same
/// handlers, same middleware — the verification checks the wire path of
/// the request, both mounts therefore sign identically for clients.
pub fn s3_router(
    backend: Option<Arc<dyn S3Backend>>,
    metrics: Arc<crate::metrics::MetricsRegistry>,
) -> Router {
    let state = S3State::new(backend);
    Router::new()
        .merge(s3_routes())
        // The old path prefix as a FLAT route table (not `nest` —
        // matchit normalizes the nest path, and "/v1/s3/" with
        // trailing slash would otherwise fall through the root catch-all).
        // Static segments win against "{bucket}" — the Task-10/11/12-e2e
        // contract stays 1:1.
        .merge(s3_prefixed_routes())
        // Order per axum docs: routes first, then layers (they only
        // act on existing routes). Layers stack last-added-outermost:
        // sigv4_auth first (inner), metrics_record last (outermost —
        // it counts every response, including the auth rejections).
        .layer(middleware::from_fn_with_state(state.clone(), sigv4_auth))
        .layer(middleware::from_fn_with_state(metrics, metrics_record))
        .with_state(state)
}

/// Maps an S3 request to (bucket, operation class) — pure fn for
/// testability. Strips the flat `/v1/s3` prefix first (Task-10/11/12-e2e
/// contract: same handlers, same middleware); the first path segment is
/// the bucket, except at the root (`/` or `/v1/s3/` -> ListBuckets, no
/// bucket to attribute).
pub fn classify(
    method: &str,
    path: &str,
    query: Option<&str>,
) -> (Option<String>, crate::metrics::OpClass) {
    use crate::metrics::OpClass;
    let path = path.strip_prefix("/v1/s3").unwrap_or(path);
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if segments.is_empty() {
        return (None, OpClass::ListBuckets);
    }
    let bucket = segments[0].to_string();
    if segments.len() == 1 {
        // Bucket-level operation (trailing-slash form == no slash).
        let op = match method {
            "PUT" => OpClass::CreateBucket,
            "DELETE" => OpClass::DeleteBucket,
            "HEAD" => OpClass::HeadBucket,
            "POST" if has_param(query, "delete") => OpClass::DeleteObjects,
            "GET" if has_param(query, "list-type") => OpClass::ListObjects,
            // A versions listing IS a bucket listing (the OpClass enum
            // has no versions variant — ListObjects is the honest bucket).
            "GET" if has_param(query, "versions") => OpClass::ListObjects,
            "GET" => OpClass::HeadBucket,
            _ => OpClass::Other,
        };
        return (Some(bucket), op);
    }
    // Object-level operation.
    let op = match method {
        "GET" => OpClass::GetObject,
        "HEAD" => OpClass::HeadObject,
        "PUT" if has_param(query, "uploads") || has_param(query, "partNumber") => {
            OpClass::Multipart
        }
        "PUT" => OpClass::PutObject,
        "DELETE" => OpClass::DeleteObject,
        "POST" => OpClass::Multipart,
        _ => OpClass::Other,
    };
    (Some(bucket), op)
}

/// Records every S3-surface response (outermost layer — counts auth
/// rejections and a missing backend too) and passes the response through
/// UNCHANGED. Design 2026-12-09, package B: the counters must never
/// alter the wire.
async fn metrics_record(
    State(metrics): State<Arc<crate::metrics::MetricsRegistry>>,
    req: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let (bucket, op) = classify(req.method().as_str(), req.uri().path(), req.uri().query());
    let res = next.run(req).await;
    if let Some(bucket) = bucket {
        metrics.record(&bucket, op, res.status().as_u16());
    }
    res
}

/// The root route set (Task 13): ListBuckets on `/`, bucket operations on
/// `/{bucket}` (incl. POST `?delete` = DeleteObjects), object operations +
/// multipart on `/{bucket}/{*key}`.
///
/// Trailing-slash form `/{bucket}/`: s3fs sends CheckBucket/List as
/// `GET /{bucket}/?list-type=2` — matchit treats "/{bucket}" and
/// "/{bucket}/" as different patterns, hence explicitly mapped
/// (same handlers).
fn s3_routes() -> Router<S3State> {
    Router::new()
        .route("/", get(list_buckets))
        .route("/{bucket}", bucket_methods())
        .route("/{bucket}/", bucket_methods())
        .route("/{bucket}/{*key}", object_methods())
}

/// The earlier `/v1/s3` prefix — same handlers, mapped flat
/// (Task-10/11/12-e2e contract).
fn s3_prefixed_routes() -> Router<S3State> {
    Router::new()
        .route("/v1/s3/", get(list_buckets))
        .route("/v1/s3/{bucket}", bucket_methods())
        .route("/v1/s3/{bucket}/", bucket_methods())
        .route("/v1/s3/{bucket}/{*key}", object_methods())
}

/// Bucket method set (GET/HEAD/PUT/DELETE/POST) — shared by the three
/// bucket path forms.
fn bucket_methods() -> axum::routing::MethodRouter<S3State> {
    get(bucket_get)
        .head(bucket_head)
        .put(bucket_create)
        .delete(bucket_delete)
        // Task 13: POST = DeleteObjects (?delete); otherwise 400.
        .post(bucket_post)
}

/// Object method set (GET/HEAD/PUT/DELETE/POST=multipart) — shared by
/// root and prefix mount.
fn object_methods() -> axum::routing::MethodRouter<S3State> {
    get(crate::objects::object_get)
        .head(crate::objects::object_head)
        .put(crate::objects::object_put)
        .delete(crate::objects::object_delete)
        // Task 12: POST = multipart (Create ?uploads / Complete
        // ?uploadId=); the handler dispatches itself.
        .post(crate::multipart::object_post)
}

/// SigV4 middleware: Authorization + x-amz-date/x-amz-content-sha256 + host
/// -> RequestParts -> verification against the user from the backend.
/// Errors as S3 XML (table in the task-10 report); success -> extension.
async fn sigv4_auth(
    State(state): State<S3State>,
    mut req: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let Some(backend) = state.backend.clone() else {
        // Without [raft] layer: no user register, no bucket registers —
        // the whole S3 surface is not serviceable (documented).
        return S3Error::ServiceUnavailable.to_response();
    };
    // Collect headers as sent (names lowercase — HeaderName normalizes);
    // verify_sigv4 compares case-insensitively.
    let headers: Vec<(&str, &str)> = req
        .headers()
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v)))
        .collect();
    let parts = RequestParts {
        method: req.method().as_str(),
        path: req.uri().path(),
        query: req.uri().query().unwrap_or(""),
        headers: &headers,
    };
    // Pull the access key from the credential, look the user up in the
    // register, then verify (order like in the Task-8 report).
    let auth = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
        .map(|(_, v)| *v);
    let Some(auth) = auth else {
        return S3Error::AccessDenied.to_response();
    };
    let (cred, _signed, _sig) = match parse_authorization(auth) {
        Ok(v) => v,
        Err(e) => return sigv4_error_response(&e),
    };
    let users = backend.s3_users().await;
    let Some(user) = lookup(&users, cred.access_key) else {
        return S3Error::InvalidAccessKeyId.to_response();
    };
    // User management (Task 3): a revoked secret is rejected BEFORE the
    // signature check — it fails exactly like a wrong secret (the
    // existing AccessDenied error; no new wire error). Active secrets
    // proceed through verification unchanged.
    if user.status == SecretStatus::Revoked {
        return S3Error::AccessDenied.to_response();
    }
    if let Err(e) = verify_sigv4(&parts, user) {
        return sigv4_error_response(&e);
    }
    req.extensions_mut().insert(AuthUser {
        access_key: user.access_key.clone(),
    });
    next.run(req).await
}

/// SigV4Error -> S3 error (table in the task-10 report): missing header /
/// foreign credential -> AccessDenied, malformed data -> InvalidRequest,
/// signature -> SignatureDoesNotMatch, clock drift -> RequestTimeTooSkewed
/// (Plan 5, Task 9: ±15-minute window).
fn sigv4_error_response(e: &SigV4Error) -> Response {
    match e {
        SigV4Error::MissingHeader(_) | SigV4Error::CredentialMismatch => {
            S3Error::AccessDenied.to_response()
        }
        SigV4Error::Malformed(_) => S3Error::InvalidRequest.to_response(),
        SigV4Error::SignatureMismatch => S3Error::SignatureDoesNotMatch.to_response(),
        SigV4Error::RequestTimeTooSkewed => S3Error::RequestTimeTooSkewed.to_response(),
    }
}

/// GET / (root mount; old: GET /v1/s3/) — ListBuckets XML (owner =
/// calling access key).
async fn list_buckets(
    State(state): State<S3State>,
    Extension(auth): Extension<AuthUser>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    let buckets = backend.list_buckets().await;
    xml_response(list_buckets_xml(&buckets, &auth.access_key))
}

/// GET /{bucket} — `?location` (GetBucketLocation), `?uploads`
/// (ListMultipartUploads — not implemented: explicit 501, fixwave C1)
/// or `?list-type=2` (ListObjectsV2, Task 11); WITHOUT list-type:
/// ListObjects V1 (Task 13 — S3 default for GET bucket; rclone/s3fs list
/// with V1 by default).
async fn bucket_get(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
    uri: axum::http::Uri,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if has_param(uri.query(), "location") {
        if !backend.bucket_exists(bucket).await {
            return S3Error::NoSuchBucket.to_response();
        }
        return xml_response(location_xml());
    }
    // Fixwave C1: GET /{bucket}?uploads = ListMultipartUploads (one
    // defined S3 operation): not implemented — explicit 501 instead
    // of ListObjects V1 as fall-through (wrong form; runbook promise).
    if has_param(uri.query(), "uploads") {
        return S3Error::NotImplemented.to_response();
    }
    // GET /{bucket}?versions = ListVersions (S3 spec form): no
    // versioning — every current object surfaces as its single version
    // (VersionId "null"), the shape AWS/MinIO answer for non-versioned
    // buckets. S3 clients list through this operation (Ceph s3-tests
    // cleanup path). Before the list-type check: ?versions wins.
    if has_param(uri.query(), "versions") {
        return crate::objects::list_objects_versions(&backend, &bucket, uri.query()).await;
    }
    if is_list_type_2(uri.query()) {
        return crate::objects::list_objects_v2(&backend, &bucket, uri.query()).await;
    }
    // ListObjects V1 (S3 default for GET bucket without list-type; Task 13).
    crate::objects::list_objects_v1(&backend, &bucket, uri.query()).await
}

/// HEAD /{bucket} — 200 or 404 (HEAD body is blind for clients;
/// the XML form still serves as documentation).
async fn bucket_head(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if backend.bucket_exists(bucket).await {
        StatusCode::OK.into_response()
    } else {
        S3Error::NoSuchBucket.to_response()
    }
}

/// PUT /{bucket} — CreateBucket (factor default 3, owner = calling
/// access key — Ledger H-b).
async fn bucket_create(
    State(state): State<S3State>,
    Extension(auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    match backend.create_bucket(bucket, auth.access_key).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(e) => e.to_response(),
    }
}

/// DELETE /{bucket} — emptiness check + RemoveBucket in the backend (H-a).
async fn bucket_delete(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    match backend.delete_bucket(bucket).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => e.to_response(),
    }
}

/// POST /{bucket}?delete — DeleteObjects batch (Task 13, rclone bulk
/// delete): every key goes through the Task-6 pipeline. POST without
/// `?delete` is not an S3 operation -> 400 InvalidRequest.
async fn bucket_post(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
    uri: axum::http::Uri,
    body: axum::body::Body,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidBucketName.to_response();
    }
    if has_param(uri.query(), "delete") {
        return crate::objects::delete_objects(&backend, &bucket, body).await;
    }
    S3Error::InvalidRequest.to_response()
}

/// XML response with application/xml (ListBuckets and Location).
fn xml_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

/// Query parameter present? (`?location`, `?location=` and mixed queries
/// count; raw pairs like when signing — no decoding needed for
/// this name.) pub(crate) since Task 12 (multipart dispatch: `?uploads`).
pub(crate) fn has_param(query: Option<&str>, name: &str) -> bool {
    query.is_some_and(|q| {
        q.split('&').any(|pair| match pair.split_once('=') {
            Some((k, _)) => k == name,
            None => pair == name,
        })
    })
}

/// Bucket name at the edge — S3/RGW naming rules (Ceph s3-tests + AWS
/// docs): 3-63 chars; [a-z0-9.-] only; every dot-separated label starts
/// and ends with [a-z0-9] (no leading/trailing dash or dot, no empty
/// labels); not IP-like (digits+dots only — e.g. 192.168.5.123). NUL is
/// excluded by the charset (it would merge the meta key encoding).
///
/// Plane note: the UI/config bucket plane validates emptiness only —
/// non-S3-conform names created there are rejected here (S3 surface
/// enforces S3 rules; the UI gap is reported separately).
pub(crate) fn valid_bucket_name(name: &str) -> bool {
    if !(3..=63).contains(&name.len()) {
        return false;
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '-')
    {
        return false;
    }
    // IP-like: digits and dots only (with at least one dot).
    if name.contains('.') && name.chars().all(|c| c.is_ascii_digit() || c == '.') {
        return false;
    }
    // Every label starts and ends with [a-z0-9] (empty labels fail).
    name.split('.').all(|label| {
        label.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
            && label.ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
    })
}

/// Object key at the edge: not empty, no NUL byte (same
/// merge limit as the bucket name; empty key = trailing
/// slash only — 400).
pub(crate) fn valid_object_key(key: &str) -> bool {
    !key.is_empty() && !key.contains('\0')
}

/// `?list-type=2` present? (raw pair — same rule as `has_param`;
/// only the value `2` counts, other list-type values stay 501.)
fn is_list_type_2(query: Option<&str>) -> bool {
    query.is_some_and(|q| q.split('&').any(|pair| pair == "list-type=2"))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;

    use tower::ServiceExt;

    use crate::buckets::{BoxFuture, BucketEntry};
    use crate::sigv4::tests::{t_sign_at_now, EMPTY_SHA256};
    use crate::users::S3User;

    /// has_param: `?location`, `?location=` and mixed queries; empty/wrong
    /// -> false.
    #[test]
    fn query_param_finding() {
        assert!(has_param(Some("location"), "location"));
        assert!(has_param(Some("location="), "location"));
        assert!(has_param(Some("a=1&location=2"), "location"));
        assert!(has_param(Some("a=1&location"), "location"));
        assert!(!has_param(Some("locations"), "location"));
        assert!(!has_param(Some("a=1"), "location"));
        assert!(!has_param(None, "location"));
    }

    /// Bucket name limit: empty and NUL are 400 material, normal passes.
    #[test]
    fn bucket_name_limits() {
        assert!(valid_bucket_name("media"));
        assert!(valid_bucket_name("a-b.c.d"));
        // Underscore is invalid (S3 charset; Ceph s3-tests naming rules).
        assert!(!valid_bucket_name("a-b.c_d"));
        assert!(!valid_bucket_name(""));
        assert!(!valid_bucket_name("b\0ucket"));
    }

    /// list-type=2 finding: the raw pair `list-type=2` counts; other
    /// values/missing -> false (501 path stays).
    #[test]
    fn list_type_two_finding() {
        assert!(is_list_type_2(Some("list-type=2")));
        assert!(is_list_type_2(Some("prefix=a&list-type=2")));
        assert!(!is_list_type_2(Some("list-type=1")));
        assert!(!is_list_type_2(Some("list-type")));
        assert!(!is_list_type_2(Some("location")));
        assert!(!is_list_type_2(None));
    }

    /// Object key limit: empty (trailing slash only) and NUL are 400
    /// material, normal (also with slashes) passes.
    #[test]
    fn object_key_limits() {
        assert!(valid_object_key("dir/hello.txt"));
        assert!(valid_object_key("a"));
        assert!(!valid_object_key(""));
        assert!(!valid_object_key("s\0ssel"));
    }

    // ---------------------------------------------------------------------
    // User management (Task 3): the middleware rejects a REVOKED secret
    // before the signature check — the same wire error as a wrong secret
    // (AccessDenied, no new error shape); an Active secret authenticates
    // exactly as before.
    // ---------------------------------------------------------------------

    /// Fake backend for the auth test: serves the user register and an
    /// empty bucket list; everything else is unreachable for this test
    /// (pattern like the FakeBackend in objects.rs).
    struct FakeAuthBackend {
        users: BTreeMap<String, S3User>,
    }

    impl S3Backend for FakeAuthBackend {
        fn s3_users(&self) -> BoxFuture<'static, BTreeMap<String, S3User>> {
            let users = self.users.clone();
            Box::pin(async move { users })
        }

        fn list_buckets(&self) -> BoxFuture<'static, Vec<BucketEntry>> {
            Box::pin(async { Vec::new() })
        }

        fn create_bucket(
            &self,
            _name: String,
            _owner: String,
        ) -> BoxFuture<'static, Result<(), S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn delete_bucket(&self, _name: String) -> BoxFuture<'static, Result<(), S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn bucket_exists(&self, _name: String) -> BoxFuture<'static, bool> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn put_object(
            &self,
            _bucket: String,
            _key: String,
            _content_type: Option<String>,
            _body: axum::body::Body,
        ) -> BoxFuture<'static, Result<crate::objects::ObjectPut, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn get_object(
            &self,
            _bucket: String,
            _key: String,
            _range: Option<crate::objects::ByteRange>,
        ) -> BoxFuture<'static, Result<crate::objects::ObjectGet, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn head_object(
            &self,
            _bucket: String,
            _key: String,
        ) -> BoxFuture<'static, Result<crate::objects::ObjectMeta, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn delete_object(
            &self,
            _bucket: String,
            _key: String,
        ) -> BoxFuture<'static, Result<bool, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn list_objects_v2(
            &self,
            _bucket: String,
            _params: crate::objects::ListParams,
        ) -> BoxFuture<'static, Result<crate::objects::ListOutcome, S3Error>> {
            // Empty listing — enough for the metrics passthrough test
            // (200 + ListBucketResult XML), unlike the other ops which
            // stay unreachable (auth tests never reach them).
            Box::pin(async {
                Ok(crate::objects::ListOutcome {
                    contents: Vec::new(),
                    common_prefixes: Vec::new(),
                    truncated: false,
                    next_token: None,
                })
            })
        }
        fn create_multipart_upload(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
        ) -> BoxFuture<'static, Result<(), S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn upload_part(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
            _part_number: u32,
            _body: axum::body::Body,
        ) -> BoxFuture<'static, Result<crate::multipart::PartPut, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn list_parts(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
        ) -> BoxFuture<'static, Result<crate::multipart::PartsList, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn complete_multipart_upload(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
            _parts: Vec<crate::multipart::CompletePart>,
        ) -> BoxFuture<'static, Result<crate::multipart::CompleteOut, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
        fn abort_multipart_upload(
            &self,
            _bucket: String,
            _key: String,
            _upload_id: String,
        ) -> BoxFuture<'static, Result<bool, S3Error>> {
            Box::pin(async { unreachable!("not used by the auth test") })
        }
    }

    /// GET `/` carrying the signed header list of [`t_sign_at_now`].
    fn signed_get(headers: Vec<(String, String)>) -> axum::extract::Request {
        let mut req = axum::extract::Request::get("/")
            .body(axum::body::Body::empty())
            .unwrap();
        for (k, v) in headers {
            req.headers_mut().insert(
                k.parse::<axum::http::HeaderName>().unwrap(),
                v.parse().unwrap(),
            );
        }
        req
    }

    /// A request signed with the REVOKED secret is rejected before the
    /// signature check: 403 with the existing AccessDenied error (a
    /// revoked secret fails like a wrong secret — no new wire error).
    /// The same request shape with the ACTIVE secret authenticates
    /// (200 ListBuckets) — the Active path is unchanged.
    #[tokio::test]
    async fn revoked_secret_is_access_denied() {
        const ACTIVE_AK: &str = "ACTIVEACCESSKEY00001";
        const REVOKED_AK: &str = "REVOKEDACCESSKEY0001";
        // Both users share one secret: between the two cases only the
        // status differs (the signature of both requests is valid).
        const SECRET: &str = "TESTSECRET0123456789TESTSECRET0123456789";
        let mut users = BTreeMap::new();
        users.insert(
            ACTIVE_AK.into(),
            S3User {
                access_key: ACTIVE_AK.into(),
                secret: SECRET.into(),
                owner: String::new(),
                status: SecretStatus::Active,
                created_ms: 0,
                label: String::new(),
            },
        );
        users.insert(
            REVOKED_AK.into(),
            S3User {
                access_key: REVOKED_AK.into(),
                secret: SECRET.into(),
                owner: String::new(),
                status: SecretStatus::Revoked,
                created_ms: 0,
                label: String::new(),
            },
        );
        let app = s3_router(
            Some(Arc::new(FakeAuthBackend { users })),
            Arc::new(crate::metrics::MetricsRegistry::new()),
        );
        let sign = |ak: &str| {
            t_sign_at_now(
                ak,
                SECRET,
                "GET",
                "/",
                "",
                &[
                    ("host", "nodaric.local"),
                    ("x-amz-content-sha256", EMPTY_SHA256),
                ],
                &["host", "x-amz-content-sha256", "x-amz-date"],
                EMPTY_SHA256,
            )
        };

        // Revoked secret: rejected with the existing error shape.
        let resp = app
            .clone()
            .oneshot(signed_get(sign(REVOKED_AK)))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            body.contains("<Code>AccessDenied</Code>"),
            "a revoked secret fails like a wrong secret: {body}"
        );

        // Active secret: the same request shape authenticates.
        let resp = app.oneshot(signed_get(sign(ACTIVE_AK))).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // -- Metrics recording (design 2026-12-09, package B, Task 6) ----------

    /// classify: path + method + query -> (bucket, op). The design table —
    /// both mounts (`/` and `/v1/s3/...`) map identically.
    #[test]
    fn classify_table() {
        use crate::metrics::OpClass;
        let b = |s: &str| Some(s.to_string());
        assert_eq!(classify("GET", "/", None), (None, OpClass::ListBuckets));
        assert_eq!(classify("PUT", "/mybucket", None), (b("mybucket"), OpClass::CreateBucket));
        assert_eq!(classify("DELETE", "/mybucket", None), (b("mybucket"), OpClass::DeleteBucket));
        assert_eq!(classify("HEAD", "/mybucket", None), (b("mybucket"), OpClass::HeadBucket));
        assert_eq!(
            classify("GET", "/mybucket", Some("list-type=2")),
            (b("mybucket"), OpClass::ListObjects)
        );
        assert_eq!(classify("GET", "/mybucket", None), (b("mybucket"), OpClass::HeadBucket));
        assert_eq!(
            classify("POST", "/mybucket", Some("delete")),
            (b("mybucket"), OpClass::DeleteObjects)
        );
        assert_eq!(classify("GET", "/mybucket/a/b.txt", None), (b("mybucket"), OpClass::GetObject));
        assert_eq!(classify("HEAD", "/mybucket/a.txt", None), (b("mybucket"), OpClass::HeadObject));
        assert_eq!(classify("PUT", "/mybucket/a.txt", None), (b("mybucket"), OpClass::PutObject));
        assert_eq!(classify("PUT", "/mybucket/a.txt", Some("uploads")), (b("mybucket"), OpClass::Multipart));
        assert_eq!(classify("PUT", "/mybucket/a.txt", Some("partNumber=1")), (b("mybucket"), OpClass::Multipart));
        assert_eq!(classify("DELETE", "/mybucket/a.txt", None), (b("mybucket"), OpClass::DeleteObject));
        assert_eq!(classify("POST", "/mybucket/a.txt", None), (b("mybucket"), OpClass::Multipart));
        // The flat /v1/s3 prefix maps identically.
        assert_eq!(classify("GET", "/v1/s3/", None), (None, OpClass::ListBuckets));
        assert_eq!(classify("PUT", "/v1/s3/mybucket", None), (b("mybucket"), OpClass::CreateBucket));
        assert_eq!(classify("GET", "/v1/s3/mybucket/a.txt", None), (b("mybucket"), OpClass::GetObject));
    }

    /// The metrics middleware is the OUTERMOST layer: a successful
    /// ListObjects passes through unchanged (200 + XML body) AND the
    /// registry records (bucket, ListObjects, ok).
    #[tokio::test]
    async fn metrics_record_passthrough_and_records() {
        use crate::metrics::{MetricsRegistry, OpClass};
        const AK: &str = "ACTIVEACCESSKEY00001";
        const SECRET: &str = "TESTSECRET0123456789TESTSECRET0123456789";
        let mut users = BTreeMap::new();
        users.insert(
            AK.into(),
            S3User {
                access_key: AK.into(),
                secret: SECRET.into(),
                owner: String::new(),
                status: SecretStatus::Active,
                created_ms: 0,
                label: String::new(),
            },
        );
        let registry = Arc::new(MetricsRegistry::new());
        let app = s3_router(Some(Arc::new(FakeAuthBackend { users })), registry.clone());

        let sign = t_sign_at_now(
            AK,
            SECRET,
            "GET",
            "/mybucket",
            "list-type=2",
            &[("host", "nodaric.local"), ("x-amz-content-sha256", EMPTY_SHA256)],
            &["host", "x-amz-content-sha256", "x-amz-date"],
            EMPTY_SHA256,
        );
        let mut req = axum::extract::Request::get("/mybucket?list-type=2")
            .body(axum::body::Body::empty())
            .unwrap();
        for (k, v) in sign {
            req.headers_mut().insert(
                k.parse::<axum::http::HeaderName>().unwrap(),
                v.parse().unwrap(),
            );
        }
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            body.contains("ListBucketResult"),
            "the ListObjects XML passes through untouched: {body}"
        );

        let snap = registry.snapshot();
        assert_eq!(snap.buckets.len(), 1);
        assert_eq!(snap.buckets[0].bucket, "mybucket");
        assert_eq!(snap.buckets[0].total, 1);
        assert_eq!(snap.buckets[0].by_op[&OpClass::ListObjects].ok, 1);
        assert_eq!(snap.buckets[0].by_op[&OpClass::ListObjects].client_err, 0);
    }

    /// An unauthenticated request (403 from sigv4_auth) still counts —
    /// the middleware sits OUTSIDE the auth layer.
    #[tokio::test]
    async fn metrics_record_counts_auth_rejections() {
        use crate::metrics::{MetricsRegistry, OpClass};
        let users = BTreeMap::new();
        let registry = Arc::new(MetricsRegistry::new());
        let app = s3_router(Some(Arc::new(FakeAuthBackend { users })), registry.clone());

        let req = axum::extract::Request::get("/mybucket")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains("AccessDenied"), "the 403 passes through: {body}");

        let snap = registry.snapshot();
        assert_eq!(snap.buckets.len(), 1);
        assert_eq!(snap.buckets[0].bucket, "mybucket");
        assert_eq!(snap.buckets[0].by_op[&OpClass::HeadBucket].client_err, 1);
    }

    /// Bucket name rules (Ceph s3-tests + AWS docs): 3-63 chars;
    /// [a-z0-9.-] only; every dot-separated label starts and ends with
    /// [a-z0-9] (no leading/trailing dash or dot, no empty labels);
    /// not IP-like (digits+dots only).
    #[test]
    fn bucket_name_rules() {
        // invalid
        assert!(!valid_bucket_name(""));
        assert!(!valid_bucket_name("a"));
        assert!(!valid_bucket_name("aa"));
        assert!(!valid_bucket_name("foo_bar"));
        assert!(!valid_bucket_name("foo-"));
        assert!(!valid_bucket_name("foo..bar"));
        assert!(!valid_bucket_name("foo.-bar"));
        assert!(!valid_bucket_name("-foo"));
        assert!(!valid_bucket_name(".foo"));
        assert!(!valid_bucket_name("foo."));
        assert!(!valid_bucket_name("MY-BUCKET"));
        assert!(!valid_bucket_name("192.168.5.123"));
        assert!(!valid_bucket_name(&"a".repeat(64)));
        assert!(!valid_bucket_name("foo\0bar"));
        // valid
        assert!(valid_bucket_name("abc"));
        assert!(valid_bucket_name("my-bucket"));
        assert!(valid_bucket_name("my.bucket"));
        assert!(valid_bucket_name("123bucket"));
        assert!(valid_bucket_name("foo-bar"));
        assert!(valid_bucket_name(&"a".repeat(63)));
        assert!(valid_bucket_name("a.b-c.d"));
    }

    /// GET /{bucket}?versions = ListVersions (S3 spec form): the
    /// ListVersionsResult root — the Ceph s3-tests cleanup path lists
    /// through this operation (no versioning: current objects surface
    /// as their single version, VersionId "null").
    #[tokio::test]
    async fn list_versions_shape() {
        use crate::metrics::{MetricsRegistry, OpClass};
        const AK: &str = "ACTIVEACCESSKEY00001";
        const SECRET: &str = "TESTSECRET0123456789TESTSECRET0123456789";
        let mut users = BTreeMap::new();
        users.insert(
            AK.into(),
            S3User {
                access_key: AK.into(),
                secret: SECRET.into(),
                owner: String::new(),
                status: SecretStatus::Active,
                created_ms: 0,
                label: String::new(),
            },
        );
        let registry = Arc::new(MetricsRegistry::new());
        let app = s3_router(Some(Arc::new(FakeAuthBackend { users })), registry.clone());

        let sign = t_sign_at_now(
            AK,
            SECRET,
            "GET",
            "/mybucket",
            "versions=",
            &[("host", "nodaric.local"), ("x-amz-content-sha256", EMPTY_SHA256)],
            &["host", "x-amz-content-sha256", "x-amz-date"],
            EMPTY_SHA256,
        );
        let mut req = axum::extract::Request::get("/mybucket?versions")
            .body(axum::body::Body::empty())
            .unwrap();
        for (k, v) in sign {
            req.headers_mut().insert(
                k.parse::<axum::http::HeaderName>().unwrap(),
                v.parse().unwrap(),
            );
        }
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            body.contains("<ListVersionsResult"),
            "ListVersionsResult root: {body}"
        );
        assert!(body.contains("<IsTruncated>false</IsTruncated>"));

        // A versions listing counts as ListObjects in the metrics (it IS
        // a bucket listing; the OpClass enum has no versions variant).
        let snap = registry.snapshot();
        assert_eq!(
            snap.buckets[0].by_op[&OpClass::ListObjects].ok, 1,
            "the versions listing recorded as ListObjects: {snap:?}"
        );
    }
}
