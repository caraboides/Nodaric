//! UI object routes (Plan 4, Task 5): browse/listing, upload (stream PUT),
//! Download, single delete and folder marker — merged in
//! [`crate::ui::ui_router`] BEFORE the auth layer (Task-3 contract: auth +
//! immediate death + CSRF header + `Extension<UiAdmin>`; these routes
//! contain no own auth logic).
//!
//! Reuse instead of rebuild: the handlers speak the same
//! [`nodaric_s3::S3Backend`] as the S3 surface — the node
//! ([`crate::http::S3NodeBackend`]) brings the put/get/delete pipelines
//! (fragments <= 16 MiB internally, all-r-ACK on the put, one-time
//! register forward on followers — review focus 5) and the cross-shard
//! merge engine for the listing. The UI only translates the wire form:
//! JSON errors (`{"error", "code"}` instead of S3-XML), ms field names in the listing
//! and keys WITHOUT `bucket\0` prefix (the reverse mapping comes from the engine).
//!
//! Error codes (addition to the table in [`super::buckets`]): `invalid`
//! (400), `not_found` (404), `replica_unavailable` (503, PUT only —
//! retryable, with idempotency note), `unavailable` (503, retryable),
//! `internal` (500).

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use percent_encoding::percent_decode;

use nodaric_s3::{ListParams, S3Backend, S3Error};

// UI's own stable codes (the buckets.rs codes not_found/invalid/
// unavailable/intern are the very same words — each UI module keeps
// its constants, house pattern).
const CODE_INVALID: &str = "invalid";
const CODE_NOT_FOUND: &str = "not_found";
const CODE_REPLICA_UNAVAILABLE: &str = "replica_unavailable";
const CODE_UNAVAILABLE: &str = "unavailable";
const CODE_INTERNAL: &str = "internal";

/// Page of the listing without specification (like the S3 ListObjectsV2 edge).
const DEFAULT_MAX_KEYS: usize = 1000;

// ---------------------------------------------------------------------------
// routes
// ---------------------------------------------------------------------------

/// The UI object routes as `Router<Arc<AppState>>` —
/// [`crate::ui::ui_router`] merges them BEFORE the auth layer.
pub fn ui_routes() -> Router<Arc<crate::http::AppState>> {
    Router::new()
        .route("/v1/ui/buckets/{name}/objects", get(object_list))
        .route(
            "/v1/ui/buckets/{name}/objects/{*key}",
            get(object_get).put(object_put).delete(object_delete),
        )
}

/// GET /v1/ui/buckets/{name}/objects — browse via the cross-shard merge-
/// engine (same as ListObjectsV2):
/// `{entries:[{key, size, last_modified_ms, etag}], common_prefixes,
/// truncated, next_start_after}`. Keys WITHOUT `bucket\0` prefix;
/// `start_after` = exclusive cursor in S3 form (raw key of the last page
/// comes back as `next_start_after`). Foreign bucket -> 404
/// `not_found`; junk parameters -> 400 `invalid`.
async fn object_list(
    State(state): State<Arc<crate::http::AppState>>,
    Path(name): Path<String>,
    RawQuery(q): RawQuery,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) {
        return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "bucket name invalid");
    }
    let params = match parse_ui_list_params(q.as_deref()) {
        Ok(p) => p,
        Err(()) => {
            return ui_error(
                StatusCode::BAD_REQUEST,
                CODE_INVALID,
                "list parameter invalid",
            )
        }
    };
    match backend.list_objects_v2(name, params).await {
        Ok(out) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "entries": out
                    .contents
                    .iter()
                    .map(|o| serde_json::json!({
                        "key": o.key,
                        "size": o.size,
                        "last_modified_ms": o.mtime_ms,
                        "etag": o.etag,
                    }))
                    .collect::<Vec<_>>(),
                "common_prefixes": out.common_prefixes,
                "truncated": out.truncated,
                "next_start_after": out.next_token,
            })),
        )
            .into_response(),
        Err(e) => s3_error_response(e, false),
    }
}

/// PUT /v1/ui/buckets/{name}/objects/{key..} — upload as body stream (the
/// pipeline fragments internally into <= 16-MiB pieces with all-r-ACK; no
/// buffering beyond fragment size in this layer). Success:
/// 200 `{etag, size, version}` (version = Register-Log-Index).
/// `?folder=1` (strict — only the value "1") creates a folder marker:
/// the key gets a trailing slash, the content is a 0-byte marker
/// (s3fs-mkdir semantics, like the directory marker of the S3 surface); a
/// sent body is ignored. Replication/consensus error -> 503
/// `replica_unavailable` (retryable: fragments are content-addressed,
/// the same upload only raises the register version).
async fn object_put(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, key)): Path<(String, String)>,
    headers: HeaderMap,
    RawQuery(q): RawQuery,
    body: Body,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) || !valid_key(&key) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket name or key invalid",
        );
    }
    let folder = match strict_param(q.as_deref(), "folder") {
        Ok(Some(v)) => v == "1",
        Ok(None) => false,
        Err(()) => {
            return ui_error(
                StatusCode::BAD_REQUEST,
                CODE_INVALID,
                "folder parameter invalid",
            )
        }
    };
    let (key, body) = if folder {
        // Trailing-slash marker; no double "//" if the key already
        // carries a trailing slash.
        let key = if key.ends_with('/') {
            key
        } else {
            format!("{key}/")
        };
        (key, Body::empty())
    } else {
        (key, body)
    };
    // Content-Type from the request header (like the S3 put); the GET
    // serves the register value or the S3 default.
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    match backend.put_object(name, key, content_type, body).await {
        Ok(out) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "etag": out.etag,
                "size": out.size,
                "version": out.version,
            })),
        )
            .into_response(),
        Err(e) => s3_error_response(e, true),
    }
}

/// GET /v1/ui/buckets/{name}/objects/{key..} — download: the object
/// streams through (fragment-sized chunks — Task 9 streaming contract,
/// no whole-object buffering in the node) + `Content-Type` from the
/// register (missing -> S3 default application/octet-stream). Missing
/// object or bucket -> 404 `not_found`.
async fn object_get(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, key)): Path<(String, String)>,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) || !valid_key(&key) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket name or key invalid",
        );
    }
    match backend.get_object(name, key, None).await {
        Ok(obj) => {
            let mut res = Response::builder().status(StatusCode::OK);
            let h = res.headers_mut().expect("response builder without error");
            match obj.meta.content_type.as_deref().and_then(header_value) {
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
            // Content-Length: known length (whole object); explicit
            // because the body streams (Task 9 streaming contract — the
            // node no longer buffers the whole object).
            h.insert(header::CONTENT_LENGTH, HeaderValue::from(obj.meta.size));
            res.body(Body::from_stream(obj.body))
                .expect("body from stream")
        }
        Err(e) => s3_error_response(e, false),
    }
}

/// DELETE /v1/ui/buckets/{name}/objects/{key..} — 204 ALWAYS (S3 idempotency:
/// even if the object was missing); unknown bucket -> 404 `not_found`.
/// The register path is the one from `delete_object` (one-time forward on
/// Followern).
async fn object_delete(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, key)): Path<(String, String)>,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) || !valid_key(&key) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket name or key invalid",
        );
    }
    match backend.delete_object(name, key).await {
        Ok(_existed) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => s3_error_response(e, false),
    }
}

// ---------------------------------------------------------------------------
// backend seam + error/parameter shapes
// ---------------------------------------------------------------------------

/// Object backend for the handlers: same node adapter as the
/// S3 surface (pipelines + merge engine + follower forwards — only the
/// wire form differs). The middleware already filtered 503 without `[raft]`
/// ; this safeguard closes every panic path (pattern
/// `plane` in ui/buckets.rs). pub(crate) since Plan 4 Task 6: the
/// delete-job runner uses the same delete pipeline.
pub(crate) fn object_backend(
    state: &Arc<crate::http::AppState>,
) -> Option<crate::http::S3NodeBackend> {
    let raft = state.raft.as_ref()?;
    Some(crate::http::S3NodeBackend::new(
        raft.role.clone(),
        raft.meta.clone(),
        raft.chunks.clone(),
        state.config.cluster.id.clone(),
        raft.secret_hex.clone(),
    ))
}

/// S3 error (from the reused backend) -> UI form
/// `{"error", "code"}`. PUT names the retryable replication code
/// `replica_unavailable` (brief contract, with idempotency note);
/// Listing/GET/DELETE share `unavailable`.
fn s3_error_response(e: S3Error, put_path: bool) -> Response {
    match e {
        S3Error::NoSuchBucket => ui_error(
            StatusCode::NOT_FOUND,
            CODE_NOT_FOUND,
            "bucket does not exist",
        ),
        S3Error::NoSuchKey => ui_error(
            StatusCode::NOT_FOUND,
            CODE_NOT_FOUND,
            "object does not exist",
        ),
        // Defensive: the edge already validates key/bucket/parameters.
        S3Error::InvalidRequest | S3Error::InvalidArgument => {
            ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "invalid request")
        }
        S3Error::ServiceUnavailable => {
            if put_path {
                ui_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    CODE_REPLICA_UNAVAILABLE,
                    "data replicas or consensus unreachable — please try \
                     again; the same upload is safe to retry",
                )
            } else {
                ui_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    CODE_UNAVAILABLE,
                    "object operation not possible — please try again",
                )
            }
        }
        other => {
            // No secret path: only the stable code is logged.
            tracing::warn!("UI object route: S3 error {}", other.code());
            ui_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                CODE_INTERNAL,
                "internal server error",
            )
        }
    }
}

// Mirror of the S3 edge validation (nodaric-s3 routes.rs
// valid_bucket_name/valid_object_key — pub(crate) there, not exported;
// hence mirrored instead of imported): not empty, no NUL byte. The NUL
// would merge the register encoding `bucket\0key` (T9-
// boundary); empty key = trailing slash only. pub(crate) since Plan 4 Task 6
// (folder validation of the delete route).
pub(crate) fn valid_bucket(name: &str) -> bool {
    !name.is_empty() && !name.contains('\0')
}

pub(crate) fn valid_key(key: &str) -> bool {
    !key.is_empty() && !key.contains('\0')
}

fn header_value(s: &str) -> Option<HeaderValue> {
    HeaderValue::from_str(s).ok()
}

/// Strict single query parameters — mirror of the S3 edge (nodaric-s3
/// objects.rs `strict_param`, pub(crate) there): raw '+' = space,
/// encoded %2B = plus; broken percent bytes/invalid UTF-8 -> Err
/// (400). First parameter site counts; pair without '=' is skipped.
fn strict_param(raw_query: Option<&str>, want: &str) -> Result<Option<String>, ()> {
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

/// List parameters of the listing route, strictly decoded (boundary rules like the
/// S3 ListObjectsV2 edge): NUL in prefix/start_after -> 400 (the NUL
/// would merge the register encoding); delimiter only '/'
/// or empty; max_keys 1..=1000 (0/missing = 1000, more/junk -> 400).
fn parse_ui_list_params(raw_query: Option<&str>) -> Result<ListParams, ()> {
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
    let start_after = strict_param(raw_query, "start_after")?;
    if start_after.as_deref().is_some_and(|s| s.contains('\0')) {
        return Err(());
    }
    let max_keys = match strict_param(raw_query, "max_keys")?.as_deref() {
        None | Some("") | Some("0") => DEFAULT_MAX_KEYS,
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
        continuation_token: None,
    })
}

fn ui_error(status: StatusCode, code: &str, error: &str) -> Response {
    (
        status,
        Json(serde_json::json!({"error": error, "code": code})),
    )
        .into_response()
}

fn ui_unavailable() -> Response {
    ui_error(
        StatusCode::SERVICE_UNAVAILABLE,
        CODE_UNAVAILABLE,
        "UI needs a node with configured [raft]",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_parameter_default_and_decoding() {
        // Without query: defaults (prefix empty, no delimiter, 1000 keys).
        let p = parse_ui_list_params(None).unwrap();
        assert_eq!(p.prefix, "");
        assert_eq!(p.delimiter, None);
        assert_eq!(p.max_keys, DEFAULT_MAX_KEYS);
        assert_eq!(p.start_after, None);
        assert_eq!(p.continuation_token, None);
        // '+' = space, percent-encoded, delimiter '/'.
        let p = parse_ui_list_params(Some(
            "prefix=a+b%2Fc&delimiter=%2F&max_keys=2&start_after=x%20y",
        ))
        .unwrap();
        assert_eq!(p.prefix, "a b/c");
        assert_eq!(p.delimiter.as_deref(), Some("/"));
        assert_eq!(p.max_keys, 2);
        assert_eq!(p.start_after.as_deref(), Some("x y"));
    }

    #[test]
    fn list_parameter_max_keys_limits() {
        assert_eq!(
            parse_ui_list_params(Some("max_keys=0")).unwrap().max_keys,
            DEFAULT_MAX_KEYS
        );
        assert_eq!(
            parse_ui_list_params(Some("max_keys=")).unwrap().max_keys,
            DEFAULT_MAX_KEYS
        );
        assert_eq!(
            parse_ui_list_params(Some("max_keys=1")).unwrap().max_keys,
            1
        );
        assert_eq!(
            parse_ui_list_params(Some("max_keys=1000"))
                .unwrap()
                .max_keys,
            1000
        );
        assert!(parse_ui_list_params(Some("max_keys=1001")).is_err());
        assert!(parse_ui_list_params(Some("max_keys=junk")).is_err());
    }

    #[test]
    fn list_parameter_rejection() {
        // NUL in prefix/start_after (T9 boundary), delimiter only '/' or
        // empty, defective percent bytes -> 400; pair without '=' is
        // skipped.
        assert!(parse_ui_list_params(Some("prefix=a%00b")).is_err());
        assert!(parse_ui_list_params(Some("start_after=a%00b")).is_err());
        assert!(parse_ui_list_params(Some("delimiter=|")).is_err());
        assert!(parse_ui_list_params(Some("prefix=%FF")).is_err());
        assert_eq!(parse_ui_list_params(Some("folder")).unwrap().prefix, "");
    }

    #[test]
    fn key_and_bucket_validation_without_nul() {
        assert!(valid_bucket("media"));
        assert!(!valid_bucket(""));
        assert!(!valid_bucket("a\0b"));
        assert!(valid_key("dir/a.txt"));
        assert!(valid_key("with/trailing/"));
        assert!(!valid_key(""));
        assert!(!valid_key("bad\0key"));
    }
}
