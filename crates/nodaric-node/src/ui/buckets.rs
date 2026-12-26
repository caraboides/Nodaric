//! UI bucket routes (Plan 4, Task 4): list, create, change (factor/owner),
//! Delete (empty only) and the dry_run counting — merged in
//! [`crate::ui::ui_router`] BEFORE the auth layer (Task-3 contract: auth +
//! immediate death + CSRF header + `Extension<UiAdmin>` guaranteed; these
//! routes contain no own auth logic).
//!
//! Write routes follow the forward-once pattern of the S3 bucket routes
//! (`http.rs`, `forward_bucket_write` region): on the config leader commit
//! directly, on the follower forward exactly once to the G1-admin route of
//! the leader — one attempt, no retry loop; dead/unknown
//! leader is a retryable 503 (`forward_failed`).
//!
//! UI's own error shape (not S3-XML): `{"error": …, "code": …}`. Codes:
//! `invalid` / `invalid_factor` / `invalid_owner` (400), `already_exists` /
//! `bucket_not_empty` (409), `not_found` (404), `forward_failed` /
//! `unavailable` (503), `internal` (500).

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch};
use axum::{Json, Router};
use serde::Deserialize;

use crate::http::{check_protection, data_member_count, leader_addr, now_epoch_secs};

// UI's own stable codes (the config codes invalid_factor/invalid_owner/
// not_found/already_exists/invalid come 1:1 from the SM or the
// forward body of the G1 route).
const CODE_INVALID: &str = "invalid";
const CODE_ALREADY_EXISTS: &str = "already_exists";
const CODE_NOT_FOUND: &str = "not_found";
const CODE_BUCKET_NOT_EMPTY: &str = "bucket_not_empty";
const CODE_FORWARD_FAILED: &str = "forward_failed";
const CODE_UNAVAILABLE: &str = "unavailable";
const CODE_INTERNAL: &str = "internal";

/// Owner constant for UI creates (spec call): the UI admin surface has
/// no user context — no S3 access key, the token context of the
/// middleware (`UiAdmin.token_id`) stays reserved for that.
const UI_OWNER: &str = "admin";

/// Page of the dry_run counting (object register rows per leader round).
const DRY_RUN_PAGE: usize = 1000;

// ---------------------------------------------------------------------------
// routes
// ---------------------------------------------------------------------------

/// The UI bucket routes as `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// merges them BEFORE the auth layer.
pub fn ui_routes() -> Router<Arc<crate::http::AppState>> {
    Router::new()
        .route("/v1/ui/buckets", get(bucket_list).post(bucket_create))
        .route(
            "/v1/ui/buckets/{name}",
            patch(bucket_patch).delete(bucket_delete),
        )
}

/// Body of `POST /v1/ui/buckets`: bucket name; factor optional — WITHOUT
/// factor the bucket is EC-by-default (Task 7 scope note (a):
/// `Erasure { k: 2, m: 1 }`), with factor validated in the SM against the
/// committed member register.
#[derive(Debug, Deserialize)]
pub(crate) struct BucketCreateRequest {
    pub name: String,
    #[serde(default)]
    pub factor: Option<u16>,
}

/// Body of `PATCH /v1/ui/buckets/{name}`: factor, owner and/or protection
/// (Task 7); all optional, mindestens eins. Factor and protection are the
/// same axis — if both are given, the protection wins (commits last).
#[derive(Debug, Deserialize)]
pub(crate) struct BucketPatchRequest {
    #[serde(default)]
    pub factor: Option<u16>,
    #[serde(default)]
    pub owner: Option<String>,
    /// Task 7: switch the data protection (`SetBucketProtection`); guarded
    /// at the edge like the G1 route ([`crate::http::check_protection`]).
    #[serde(default)]
    pub protection: Option<nodaric_config::BucketProtection>,
}

/// GET /v1/ui/buckets — locally applied config view (authoritative on the
/// leader, lag ≤ 2 s on followers — like the S3-user list):
/// `[{name, factor, owner, created_at_ms, protection}]` (Task 7: the
/// protection feeds the badge per bucket).
async fn bucket_list(State(state): State<Arc<crate::http::AppState>>) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    let map = plane.role.local_shard_map().await;
    let list: Vec<serde_json::Value> = map
        .buckets
        .iter()
        .map(|(name, b)| {
            serde_json::json!({
                "name": name,
                "factor": b.factor,
                "owner": b.owner,
                // The register carries EPOCH SECONDS (the
                // S3 CreationDate formatting, iso8601 in nodaric-s3, depends
                // on it); the UI contract names created_at_ms — honest conversion, all
                // writers (G1/S3/UI) write seconds.
                "created_at_ms": b.created_at.saturating_mul(1000),
                "protection": b.protection,
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::Value::Array(list))).into_response()
}

/// POST /v1/ui/buckets — 201 `{name, factor, owner:"admin", protection}`;
/// Duplikat -> 409 `already_exists`; empty name -> 400 `invalid`. Task 7
/// scope note (a): WITHOUT factor the bucket is EC-by-default
/// (`Erasure { k: 2, m: 1 }`), guarded against the data member count
/// (scope note (b)); an explicit factor stays the replication opt-in and is
/// validated in the SM against the committed member register (>= 3, <=
/// data members) — rejection 400 `invalid_factor`.
async fn bucket_create(
    State(state): State<Arc<crate::http::AppState>>,
    Json(req): Json<BucketCreateRequest>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if req.name.is_empty() {
        return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "name missing");
    }
    let owner = UI_OWNER.to_string();
    // Register unit: seconds (like G1 create and S3 CreateBucket).
    let created_at = now_epoch_secs();
    let name = req.name;
    // Task 7: the EC default needs >= k+m data members BEFORE the commit
    // (the guard runs here AND on the leader — defense in depth).
    let (cmd, protection, body) = match req.factor {
        Some(factor) => (
            nodaric_config::ConfigCmd::AddBucketWithFactor {
                name: name.clone(),
                owner: owner.clone(),
                created_at,
                factor,
            },
            nodaric_config::BucketProtection::Replication { factor },
            serde_json::json!({"name": name, "owner": owner, "factor": factor}),
        ),
        None => {
            let protection = nodaric_config::BucketProtection::default();
            let data_members = data_member_count(&plane.role).await;
            if let Err(reason) = check_protection(&protection, data_members) {
                return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, &reason);
            }
            (
                nodaric_config::ConfigCmd::AddBucket {
                    name: name.clone(),
                    owner: owner.clone(),
                    created_at,
                },
                protection,
                serde_json::json!({"name": name, "owner": owner}),
            )
        }
    };
    match run_bucket_write(
        &plane,
        cmd,
        reqwest::Method::POST,
        "/v1/config/buckets".to_string(),
        Some(body),
    )
    .await
    {
        Ok(()) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "name": name,
                "factor": req.factor.unwrap_or(nodaric_config::DEFAULT_BUCKET_FACTOR),
                "owner": owner,
                "protection": protection,
            })),
        )
            .into_response(),
        Err(r) => r,
    }
}

/// PATCH /v1/ui/buckets/{name} — change factor, owner and/or protection;
/// 204; unknown bucket -> 404 `not_found`; empty body -> 400 `invalid`.
///
/// The fields are committed one AFTER the other (factor first, protection
/// last — if both were given, the protection wins): if a later part fails
/// (e.g. race for the bucket), the earlier stay applied — the client sees
/// the code of the rejected part. An empty owner and an invalid protection
/// are caught EARLY so the most common partial applies never happen.
async fn bucket_patch(
    State(state): State<Arc<crate::http::AppState>>,
    Path(name): Path<String>,
    Json(req): Json<BucketPatchRequest>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if req.factor.is_none() && req.owner.is_none() && req.protection.is_none() {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "neither factor, owner nor protection given",
        );
    }
    if req.owner.as_deref() == Some("") {
        return ui_error(
            StatusCode::BAD_REQUEST,
            "invalid_owner",
            "owner must not be empty",
        );
    }
    // Task 7 scope note (b): the protection guard runs EARLY (like the
    // empty-owner catch) — an invalid protection must not half-apply with
    // the other fields. The leader runs the same guard again (authoritative).
    if let Some(protection) = &req.protection {
        let data_members = data_member_count(&plane.role).await;
        if let Err(reason) = check_protection(protection, data_members) {
            return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, &reason);
        }
    }
    let patch_path = || format!("/v1/config/buckets/{}", pct_encode(&name));
    if let Some(factor) = req.factor {
        let r = run_bucket_write(
            &plane,
            nodaric_config::ConfigCmd::SetBucketFactor {
                name: name.clone(),
                factor,
            },
            reqwest::Method::PATCH,
            patch_path(),
            Some(serde_json::json!({"factor": factor})),
        )
        .await;
        if let Err(resp) = r {
            return resp;
        }
    }
    if let Some(owner) = req.owner {
        let r = run_bucket_write(
            &plane,
            nodaric_config::ConfigCmd::SetBucketOwner {
                name: name.clone(),
                owner: owner.clone(),
            },
            reqwest::Method::PATCH,
            patch_path(),
            Some(serde_json::json!({"owner": owner})),
        )
        .await;
        if let Err(resp) = r {
            return resp;
        }
    }
    if let Some(protection) = req.protection {
        let r = run_bucket_write(
            &plane,
            nodaric_config::ConfigCmd::SetBucketProtection {
                name: name.clone(),
                protection: protection.clone(),
            },
            reqwest::Method::PATCH,
            patch_path(),
            Some(serde_json::json!({"protection": protection})),
        )
        .await;
        if let Err(resp) = r {
            return resp;
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

/// DELETE /v1/ui/buckets/{name} — 204, only if empty; not empty -> 409
/// `bucket_not_empty` (empty rule, Ledger H-a); unknown -> 404
/// `not_found`. `?dry_run=true` (strict) counts the objects without
/// delete: 200 `{count}`; unknown bucket -> 404.
/// `?recursive=true` (strict, Task 6) starts the recursive delete job:
/// 202 `{job_id, total_keys}`. Both parameters at once: dry_run wins
/// (a dry run never starts a job).
async fn bucket_delete(
    State(state): State<Arc<crate::http::AppState>>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if params.get("dry_run").is_some_and(|v| v == "true") {
        return dry_run_count(&plane, &name).await;
    }
    if params.get("recursive").is_some_and(|v| v == "true") {
        return super::deletes::start_bucket_job(&state, &plane, &name).await;
    }
    // Empty check BEFORE RemoveBucket — same mechanics as the S3-
    // DeleteBucket path (http.rs `delete_bucket`, ledger H-a): object register-
    // prefix `bucket\0`, scan over ALL intersecting shards (after an
    // auto-split the bucket range spans several meta shards), limit=1 per
    // shard is enough for the yes/no question. Shard not replicated locally ->
    // 503 (fail-closed, nothing deleted); apply lag tolerated (the row
    // arrives via replication, the next check sees it).
    let prefix = nodaric_meta::object_key(&name, "");
    // Exclusive upper bound like the S3 path: last byte is NUL, +1 =>
    // 0x01, no overflow.
    let mut upper = prefix.clone();
    *upper.last_mut().expect("prefix ends on NUL") += 1;
    for shard in plane.meta.shards_intersecting(&prefix, Some(&upper)) {
        let Some(handle) = plane.meta.pinned_handle(shard.id).await else {
            return ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "register shard not replicated locally",
            );
        };
        match handle.sm.list(&prefix, None, 1) {
            Ok(rows) if !rows.is_empty() => {
                return ui_error(
                    StatusCode::CONFLICT,
                    CODE_BUCKET_NOT_EMPTY,
                    "bucket is not empty",
                );
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!("UI bucket empty check failed: {e}");
                return ui_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    CODE_INTERNAL,
                    "object register not readable",
                );
            }
        }
    }
    match run_bucket_write(
        &plane,
        nodaric_config::ConfigCmd::RemoveBucket { name: name.clone() },
        reqwest::Method::DELETE,
        format!("/v1/config/buckets/{}", pct_encode(&name)),
        None,
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(r) => r,
    }
}

/// dry_run counting: object count via the prefix listing (`bucket\0`), WITHOUT
/// delete action. Unknown bucket -> 404 (a dry run should not
/// claim "count 0, would work" for a missing bucket).
async fn dry_run_count(plane: &UiPlane, name: &str) -> Response {
    let map = plane.role.local_shard_map().await;
    if !map.buckets.contains_key(name) {
        return ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "bucket missing");
    }
    let prefix = nodaric_meta::object_key(name, "");
    let mut upper = prefix.clone();
    *upper.last_mut().expect("prefix ends on NUL") += 1;
    let meta = plane.meta.clone();
    // Counting mechanism (documented decision): merged_prefix_scan
    // (T10/T11 merge engine, reads the shard leaders) returns PAGES — a
    // limit=1 run per shard answers only empty/not-empty, NOT the number.
    // So page loop (start_after = next_raw, until !truncated), sum of the
    // content rows. Cost: O(objects) leader roundtrips per 1000 rows —
    // pages is bearable for an admin preview. delimiter=None => no
    // common-prefix entries; upload sessions live under "!uploads/" and
    // lie outside the `bucket\0` space — only
    // object register rows.
    let count = page_count(
        move |start| -> futures::future::BoxFuture<
            'static,
            Result<nodaric_meta::api::MergeOutcome, String>,
        > {
            let meta = meta.clone();
            let prefix = prefix.clone();
            let upper = upper.clone();
            Box::pin(async move {
                nodaric_meta::api::merged_prefix_scan(
                    &meta,
                    &prefix,
                    Some(&upper),
                    None,
                    start.as_deref(),
                    DRY_RUN_PAGE,
                    /*skip_register=*/ false,
                )
                .await
            })
        },
    )
    .await;
    match count {
        Ok(n) => (StatusCode::OK, Json(serde_json::json!({"count": n}))).into_response(),
        Err(e) => {
            // No shard/no leader/unreachable: no proof, no partial
            // count — retryable 503.
            tracing::warn!("UI dry_run counting failed: {e}");
            ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "object count not determinable",
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Write path: direct (leader) or one-time forward (follower)
// ---------------------------------------------------------------------------

/// The node background for the handlers. The middleware already filtered 503
/// without `[raft]`; this safeguard closes every panic path
/// (pattern `login` in auth.rs). pub(crate) since Plan 4 Task 6: the
/// delete-job runner ([`super::deletes`]) uses the same plane for the
/// RemoveBucket-Commit.
pub(crate) struct UiPlane {
    pub(crate) role: Arc<nodaric_config::ConfigRole>,
    pub(crate) meta: Arc<nodaric_meta::MetaService>,
    pub(crate) secret_hex: String,
}

/// pub(crate) since Plan 4 Task 6 (delete-job runner).
pub(crate) fn plane(state: &Arc<crate::http::AppState>) -> Option<UiPlane> {
    let view = state.raft.as_ref()?;
    Some(UiPlane {
        role: view.role.clone(),
        meta: view.meta.clone(),
        secret_hex: view.secret_hex.clone(),
    })
}

/// Run a bucket write command: on the leader commit directly,
/// on the follower forward exactly once to the G1-admin route of the
/// leader (house pattern `forward_bucket_write`: one attempt, no
/// retry loop; dead leader is a retryable 503 `forward_failed`). `Err` is the response for the client. pub(crate)
/// since Plan 4 Task 6: the delete-job runner commits the
/// RemoveBucket after the last batch.
pub(crate) async fn run_bucket_write(
    plane: &UiPlane,
    cmd: nodaric_config::ConfigCmd,
    method: reqwest::Method,
    path: String,
    body: Option<serde_json::Value>,
) -> Result<(), Response> {
    match plane.role.execute(cmd).await {
        Ok(resp) if resp.ok => Ok(()),
        Ok(resp) => Err(rejection(&resp)),
        Err(nodaric_config::ConfigError::ForwardToLeader(leader)) => {
            // Forward into the void (leader unknown/dead) is like the
            // S3 path a retryable 503.
            let addr = match leader {
                Some(id) => leader_addr(&plane.role, id).await,
                None => None,
            };
            let Some(addr) = addr else {
                return Err(forward_failed());
            };
            match forward_config_write(&plane.secret_hex, &addr, method, path, body).await {
                Forwarded::Success => Ok(()),
                Forwarded::Rejected {
                    status,
                    code,
                    error,
                } => Err(ui_error(status, &code, &error)),
                Forwarded::Unavailable => Err(forward_failed()),
            }
        }
        Err(e) => Err(config_error(e)),
    }
}

/// Result of a one-time forward to the G1-admin route.
enum Forwarded {
    /// Leader answered 2xx (the client floor is built per route).
    Success,
    /// Leader answered 4xx — status + body code pass through (the
    /// G1 rejections carry `{"error","code"}` with the same stable codes).
    Rejected {
        status: StatusCode,
        code: String,
        error: String,
    },
    /// Transport error or leader 5xx: retryable.
    Unavailable,
}

/// One-time forwarding attempt — mirrored after `forward_bucket_write`
/// (http.rs): 5 s timeout, G1 secret header, one attempt, no retry loop.
async fn forward_config_write(
    secret_hex: &str,
    addr: &str,
    method: reqwest::Method,
    path: String,
    body: Option<serde_json::Value>,
) -> Forwarded {
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
    else {
        return Forwarded::Unavailable;
    };
    let mut req = client
        .request(method, format!("http://{addr}{path}"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex);
    if let Some(body) = body {
        req = req.json(&body);
    }
    let Ok(res) = req.send().await else {
        return Forwarded::Unavailable;
    };
    let status = res.status();
    if status.is_success() {
        return Forwarded::Success;
    }
    if status.is_client_error() {
        let status = StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_REQUEST);
        // Leader 4xx body is JSON with stable codes; non-JSON falls back to
        // the status code (version-skew protection).
        let Ok(body) = res.json::<serde_json::Value>().await else {
            return Forwarded::Rejected {
                status,
                code: fallback_code(status.as_u16()).to_string(),
                error: "leader rejected the action".to_string(),
            };
        };
        let code = body
            .get("code")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| fallback_code(status.as_u16()))
            .to_string();
        let error = body
            .get("error")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("leader rejected the action")
            .to_string();
        return Forwarded::Rejected {
            status,
            code,
            error,
        };
    }
    Forwarded::Unavailable
}

/// Map G1 rejection status codes 1:1 to UI codes (ledger
/// T6->T9 order like `bucket_rejection`): duplicate -> 409, missing -> 404,
/// the rest -> 400.
fn rejection(resp: &nodaric_config::ConfigResponse) -> Response {
    let code = resp.code.as_deref().unwrap_or(CODE_INVALID);
    let status = match code {
        nodaric_config::code::ALREADY_EXISTS => StatusCode::CONFLICT,
        nodaric_config::code::NOT_FOUND => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    ui_error(status, code, resp.reason.as_deref().unwrap_or("rejected"))
}

/// Consensus error outside the forward path: no leader/redirect is
/// retryable (503 `forward_failed`), the rest a server problem (500).
fn config_error(e: nodaric_config::ConfigError) -> Response {
    match e {
        nodaric_config::ConfigError::NoLeader | nodaric_config::ConfigError::ForwardToLeader(_) => {
            forward_failed()
        }
        other => {
            tracing::warn!("UI bucket write error: {other}");
            ui_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                CODE_INTERNAL,
                "Config write error",
            )
        }
    }
}

fn forward_failed() -> Response {
    ui_error(
        StatusCode::SERVICE_UNAVAILABLE,
        CODE_FORWARD_FAILED,
        "config leader unreachable — please try again",
    )
}

fn fallback_code(status: u16) -> &'static str {
    match status {
        409 => CODE_ALREADY_EXISTS,
        404 => CODE_NOT_FOUND,
        _ => CODE_INVALID,
    }
}

/// Name as a percent-encoded path segment (review minor of the S3 forward:
/// `/ ? # %` would redirect the forward; the G1 route decodes back).
/// pub(crate) since Plan 4 Task 6 (delete-job runner).
pub(crate) fn pct_encode(name: &str) -> String {
    percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC).to_string()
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

/// Page loop over `merged_prefix_scan`: sums the page entries over
/// all pages (`start_after` = `next_raw`, until !truncated). Via a
/// scan closure synthetically testable — house pattern `merge_list`
/// (nodaric-meta api.rs): e2e proves the HTTP path. pub(crate) since Plan 4
/// Task 6: same counting for the job `total_keys`.
pub(crate) async fn page_count<F, Fut>(mut scan: F) -> Result<u64, String>
where
    F: FnMut(Option<Vec<u8>>) -> Fut,
    Fut: std::future::Future<Output = Result<nodaric_meta::api::MergeOutcome, String>>,
{
    let mut count: u64 = 0;
    let mut start: Option<Vec<u8>> = None;
    loop {
        let outcome = scan(start.clone()).await?;
        count += outcome.entries.len() as u64;
        if !outcome.truncated {
            return Ok(count);
        }
        match outcome.next_raw {
            Some(next) => start = Some(next),
            // Contract: truncated => next_raw Some. This safeguard ends
            // the loop instead of letting it run forever with start=None.
            None => return Ok(count),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_meta::api::{MergeOutcome, RawLogical};
    use nodaric_meta::ListEntry;

    fn outcome(keys: &[&str], truncated: bool, next_raw: Option<Vec<u8>>) -> MergeOutcome {
        MergeOutcome {
            entries: keys
                .iter()
                .map(|k| {
                    RawLogical::Content(ListEntry {
                        key: k.as_bytes().to_vec(),
                        version: 1,
                        value: vec![],
                    })
                })
                .collect(),
            truncated,
            next_raw,
        }
    }

    #[tokio::test]
    async fn page_count_sums_all_pages() {
        // Three pages (2+2+1 rows), the first two truncated.
        let mut pages = 0u32;
        let count = page_count(|_start: Option<Vec<u8>>| {
            pages += 1;
            let out = match pages {
                1 => outcome(&["a", "b"], true, Some(vec![b'b'])),
                2 => outcome(&["c", "d"], true, Some(vec![b'd'])),
                _ => outcome(&["e"], false, None),
            };
            async move { Ok(out) }
        })
        .await
        .unwrap();
        assert_eq!(count, 5);
        assert_eq!(pages, 3);
    }

    #[tokio::test]
    async fn page_count_stops_at_truncated_without_cursor() {
        // truncated without next_raw (contract-break protection): one page, then
        // Abort — no endless loop.
        let count = page_count(|_start| async { Ok(outcome(&["a", "b"], true, None)) })
            .await
            .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn page_count_propagates_scan_error() {
        let error = page_count(|_start| async { Err("leader gone".to_string()) }).await;
        assert!(error.is_err());
    }
}
