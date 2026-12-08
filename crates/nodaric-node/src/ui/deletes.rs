//! UI delete jobs (Plan 4, Task 6): recursive bucket/folder deletion as
//! async jobs — merged in [`crate::ui::ui_router`] BEFORE the auth layer
//! (Task-3 contract: auth + immediate death + CSRF header + `Extension<UiAdmin>`;
//! these routes contain no own auth logic). The recursive
//! bucket delete start hangs on the DELETE path of [`super::buckets`]
//! (`?recursive=true` — axum allows no second route entry for
//! the same path).
//!
//! Job model (plan contract): `DeleteJob { id (16-hex), kind:
//! bucket_recursive|folder, bucket, prefix, state: queued|running|done|failed|
//! cancelled, deleted_keys, total_keys, error, started_ms }`. The registry is
//! RAM per node — lost on a node restart (GET -> 404, honest;
//! the delete routes themselves are committed and survive).
//!
//! Runner: `tokio::spawn` pro Job. Batch <= [`DELETE_BATCH`] Keys (Listing
//! with cursor over the merge engine, like the dry_run counting of Task 4);
//! per key runs the Task-5 delete pipeline (register-only — ledger H1:
//! the job code NEVER deletes chunk files; the orphan GC collects them as
//! orphans after the deadline).
//! batch error -> `failed` + `error` + honest `deleted_keys`, NO
//! Auto-retry. Bucket-recursive: after the last batch the RemoveBucket-
//! commit -> `done`. The cancel flag is checked BETWEEN the batches.
//!
//! UI's own error shape (not S3-XML): `{"error": …, "code": …}`. Codes:
//! `invalid` (400), `not_found` (404), `unavailable` (503, retryable).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use nodaric_s3::S3Backend;
use serde::Serialize;

use super::{buckets, objects};

// UI's own stable codes (the buckets.rs/objects.rs codes not_found/invalid/
// unavailable are the very same words — each UI module keeps its
// constants, house pattern).
const CODE_INVALID: &str = "invalid";
const CODE_NOT_FOUND: &str = "not_found";
const CODE_UNAVAILABLE: &str = "unavailable";

/// Batch size of the job core (contract: <= 1000 keys per batch, listing with
/// cursor) — same page size as the dry_run counting of Task 4.
pub(crate) const DELETE_BATCH: usize = 1000;

/// Finished jobs stay this long after their end state, then evict
/// (Task 10 — bounded registry). Jobs in active use (queued/running) are
/// NEVER evicted — only finished jobs carry the TTL.
pub(crate) const FINISHED_TTL_MS: u64 = 3_600_000; // 1 h
/// Cap of registry entries (Task 10): only finished jobs drop to stay
/// inside the cap — a job in active use is never dropped.
pub(crate) const JOB_CAP: usize = 1_024;

// ---------------------------------------------------------------------------
// Job-Modell + Registry
// ---------------------------------------------------------------------------

/// Kind of delete job (plan contract): whole bucket or a folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    /// Recursive bucket deletion; after the last batch follows the
    /// RemoveBucket commit (-> done, bucket gone).
    BucketRecursive,
    /// Recursive folder deletion (prefix including the marker itself).
    Folder,
}

/// Lifecycle state of the job (plan contract).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// Created, runner not started yet.
    Queued,
    /// Runner runs; `deleted_keys` is updated per batch.
    Running,
    /// All batches done (bucket_recursive: incl. RemoveBucket commit).
    Done,
    /// Batch error (scan or delete) — honest `deleted_keys`, NO
    /// auto-retry (contract).
    Failed,
    /// cancel flag checked between batches — actual state reported.
    Cancelled,
}

/// One delete job (RAM registry; the contract names the fields 1:1).
#[derive(Debug, Clone, Serialize)]
pub struct DeleteJob {
    /// 16 lowercase hex (random, like the admin token id).
    pub id: String,
    pub kind: JobKind,
    pub bucket: String,
    /// S3 form: `""` for bucket_recursive; `backup/` for a folder
    /// (including marker — the scan range starts at the marker itself).
    pub prefix: String,
    pub state: JobState,
    /// Honest actual state (updated per batch).
    pub deleted_keys: u64,
    /// Total count at creation (page loop over the merge engine).
    pub total_keys: u64,
    /// Human text on `failed`, else null.
    pub error: Option<String>,
    /// Epoch ms at job creation (field name like the plan contract).
    pub started_ms: u64,
}

/// RAM registry of delete jobs (plan contract: volatile on restart —
/// after a node restart GET is 404). One entry per job; the locks
/// are short and never over an await (house pattern [`super::auth`]).
/// Bounded (Task 10): finished jobs evict after [`FINISHED_TTL_MS`], and
/// the cap [`JOB_CAP`] drops the oldest finished jobs — a job in active
/// use is never evicted.
pub struct DeleteRegistry {
    jobs: Mutex<HashMap<String, JobEntry>>,
    finished_ttl_ms: u64,
    cap: usize,
}

struct JobEntry {
    job: DeleteJob,
    /// Cancel flag of the runner (checked between the batches).
    cancel: Arc<AtomicBool>,
    /// Epoch ms of the end state (Done/Failed/Cancelled) — the basis of
    /// the finished-job TTL (Task 10); None while the job is active.
    finished_ms: Option<u64>,
}

impl Default for DeleteRegistry {
    fn default() -> Self {
        Self::with_limits(FINISHED_TTL_MS, JOB_CAP)
    }
}

impl DeleteRegistry {
    /// Test seam: finished-job TTL + entry cap.
    pub fn with_limits(finished_ttl_ms: u64, cap: usize) -> Self {
        Self {
            jobs: Mutex::new(HashMap::new()),
            finished_ttl_ms,
            cap,
        }
    }

    /// Number of registry entries (bounded-growth assertion in tests).
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Remove finished jobs whose end state is older than the TTL. Jobs
    /// in active use (queued/running) are never removed (Task 10).
    pub fn sweep_finished(&self, now_ms: u64) {
        let ttl = self.finished_ttl_ms;
        self.lock().retain(|_, e| match e.finished_ms {
            Some(finished) => now_ms.saturating_sub(finished) < ttl,
            None => true,
        });
    }

    /// Creates the job (state `queued`) and returns its cancel flag.
    /// Bounded (Task 10): finished jobs past the TTL sweep first, and a
    /// full registry drops the oldest finished job.
    pub fn insert(&self, job: DeleteJob) -> Arc<AtomicBool> {
        self.sweep_finished(now_epoch_ms());
        let cancel = Arc::new(AtomicBool::new(false));
        let mut jobs = self.lock();
        if jobs.len() >= self.cap {
            // Full registry: drop the oldest finished job. A job in
            // active use is NEVER dropped — with all entries active the
            // registry exceeds the cap (bounded by real concurrent work,
            // not by a flood).
            let oldest = jobs
                .iter()
                .filter(|(_, e)| e.finished_ms.is_some())
                .min_by_key(|(_, e)| (e.finished_ms.unwrap_or(u64::MAX), e.job.id.as_str()))
                .map(|(id, _)| id.clone());
            if let Some(oldest) = oldest {
                jobs.remove(&oldest);
            }
        }
        jobs.insert(
            job.id.clone(),
            JobEntry {
                job,
                cancel: cancel.clone(),
                finished_ms: None,
            },
        );
        cancel
    }

    /// Snapshot for GET; None = unknown (after restart: honest 404).
    /// Bounded (Task 10): the polling path sweeps too — a finished job
    /// past its TTL is gone (honest 404, like after a restart).
    pub fn get(&self, id: &str) -> Option<DeleteJob> {
        self.sweep_finished(now_epoch_ms());
        self.lock().get(id).map(|e| e.job.clone())
    }

    /// Set state + actual state (queued -> running, interim state per batch,
    /// final state); unknown id -> no-op. An end state records the finish
    /// time — the basis of the finished-job TTL (Task 10).
    pub fn update(&self, id: &str, state: JobState, deleted_keys: u64, error: Option<String>) {
        if let Some(entry) = self.lock().get_mut(id) {
            entry.job.state = state;
            entry.job.deleted_keys = deleted_keys;
            entry.job.error = error;
            if matches!(
                state,
                JobState::Done | JobState::Failed | JobState::Cancelled
            ) {
                entry.finished_ms = Some(now_epoch_ms());
            }
        }
    }

    /// Set cancel flag; false = job unknown (route -> 404). An already
    /// finished job keeps its end state (the runner no longer runs).
    pub fn cancel(&self, id: &str) -> bool {
        let jobs = self.lock();
        let Some(entry) = jobs.get(id) else {
            return false;
        };
        entry.cancel.store(true, Ordering::Relaxed);
        true
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, JobEntry>> {
        self.jobs.lock().expect("Delete-Registry")
    }
}

// ---------------------------------------------------------------------------
// job core (synthetically testable — house pattern `page_count`)
// ---------------------------------------------------------------------------

/// One list page for the job core (raw keys + cursor info, like the
/// `MergeOutcome` of the merge engine — the HTTP layer maps, the core sees
/// only bytes).
#[derive(Debug)]
struct JobPage {
    keys: Vec<Vec<u8>>,
    truncated: bool,
    next_raw: Option<Vec<u8>>,
}

/// Result of the job core.
#[derive(Debug, PartialEq, Eq)]
enum JobOutcome {
    /// All pages processed (for bucket_recursive follows the
    /// RemoveBucket commit outside the core).
    Completed,
    /// Cancel flag set between batches — actual state reported.
    Cancelled,
    /// Scan or delete error — NO auto-retry (contract).
    Failed(String),
}

/// Core of the delete job: list pages with cursor (batch size
/// [`DELETE_BATCH`]), per key the delete closure; the cancel flag is
/// checked BETWEEN the batches (after each batch, before the next
/// list run); `progress` reports the actual state per batch (poll progress
/// for the UI). Testable via closures like [`super::buckets::page_count`];
/// e2e proves the HTTP path.
async fn run_job_core<List, L, Delete, D>(
    mut list: List,
    mut delete: Delete,
    cancelled: impl Fn() -> bool,
    mut progress: impl FnMut(u64),
) -> (JobOutcome, u64)
where
    List: FnMut(Option<Vec<u8>>, usize) -> L,
    L: std::future::Future<Output = Result<JobPage, String>>,
    Delete: FnMut(Vec<u8>) -> D,
    D: std::future::Future<Output = Result<bool, String>>,
{
    let mut deleted: u64 = 0;
    let mut start: Option<Vec<u8>> = None;
    loop {
        if cancelled() {
            return (JobOutcome::Cancelled, deleted);
        }
        let page = match list(start.clone(), DELETE_BATCH).await {
            Ok(p) => p,
            Err(e) => return (JobOutcome::Failed(e), deleted),
        };
        for key in page.keys {
            match delete(key).await {
                Ok(_) => deleted += 1,
                // No auto-retry (contract): the error aborts immediately,
                // the actual state stays honest.
                Err(e) => return (JobOutcome::Failed(e), deleted),
            }
        }
        progress(deleted);
        if !page.truncated {
            return (JobOutcome::Completed, deleted);
        }
        match page.next_raw {
            Some(next) => start = Some(next),
            // Contract: truncated => next_raw Some (like `page_count`):
            // this safeguard ends the loop instead of letting it run forever
            // .
            None => return (JobOutcome::Completed, deleted),
        }
    }
}

// ---------------------------------------------------------------------------
// routes
// ---------------------------------------------------------------------------

/// The UI delete routes as `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// merges them BEFORE the auth layer. The recursive bucket delete start lives on
/// the DELETE path of [`super::buckets`] (`?recursive=true`).
pub fn ui_routes() -> Router<Arc<crate::http::AppState>> {
    Router::new()
        .route(
            // The contract path runs as `/folders/{folder}/delete`; the
            // tail is caught as a terminal wildcard segment and the
            // handler requires the `/delete` suffix (matchit loads no
            // wildcards before a suffix — see `parse_folder_tail`).
            "/v1/ui/buckets/{name}/folders/{*tail}",
            post(folder_delete),
        )
        .route("/v1/ui/deletes/{job_id}", get(delete_status))
        .route("/v1/ui/deletes/{job_id}/cancel", post(delete_cancel))
}

/// POST /v1/ui/buckets/{name}/folders/{folder}/delete — recursive
/// folder deletion as job: 202 `{job_id, total_keys}`; the prefix
/// INCLUDES the marker itself (`backup/` counts marker + children).
/// `?dry_run=true` (strict, like Task 4) only counts: 200 `{count}`, no job.
/// Unknown bucket -> 404 `not_found`; empty/NUL folder -> 400
/// `invalid`; a path without the `/delete` suffix -> 404 (not this route).
/// A missing folder is not an error: count 0 / job `done` with 0
/// Keys (idempotent).
async fn folder_delete(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, tail)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let Some(plane) = buckets::plane(&state) else {
        return ui_unavailable();
    };
    if !objects::valid_bucket(&name) {
        return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "bucket name invalid");
    }
    let folder = match parse_folder_tail(&tail) {
        FolderTail::NotDelete => {
            return ui_error(
                StatusCode::NOT_FOUND,
                CODE_NOT_FOUND,
                "no delete path (missing /delete suffix)",
            )
        }
        FolderTail::Invalid => {
            return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "folder invalid")
        }
        FolderTail::Folder(f) => f,
    };
    let prefix = folder_prefix(&folder);
    if params.get("dry_run").is_some_and(|v| v == "true") {
        return dry_run_count(&plane, &name, &prefix).await;
    }
    start_job(&state, &plane, JobKind::Folder, name, prefix).await
}

/// GET /v1/ui/deletes/{job_id} — status JSON of the job; unknown -> 404
/// `not_found`. The registry is RAM-volatile: after a node restart the
/// job is gone (404) — the delete routes themselves (committed) survive; that
/// is more honest than claiming a dead job again.
async fn delete_status(
    State(state): State<Arc<crate::http::AppState>>,
    Path(job_id): Path<String>,
) -> Response {
    match state.ui_deletes.get(&job_id) {
        Some(job) => (StatusCode::OK, Json(job)).into_response(),
        None => ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "job unknown"),
    }
}

/// POST /v1/ui/deletes/{job_id}/cancel — 202; the flag is checked BETWEEN the
/// batches (a running batch still ends, the next one does not
/// start). Unknown job -> 404 `not_found`; an already finished job ->
/// 202 without effect (flag set, runner no longer runs).
async fn delete_cancel(
    State(state): State<Arc<crate::http::AppState>>,
    Path(job_id): Path<String>,
) -> Response {
    if state.ui_deletes.cancel(&job_id) {
        (StatusCode::ACCEPTED, Json(serde_json::json!({}))).into_response()
    } else {
        ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "job unknown")
    }
}

/// Recursive bucket delete start — called by [`super::buckets::bucket_delete`]
/// (`?recursive=true`, merged there: axum allows no
/// second route entry for the same path). Prefix = `""` (the whole
/// bucket space); after the last batch the runner commits the
/// RemoveBucket (-> done, bucket gone).
pub(crate) async fn start_bucket_job(
    state: &Arc<crate::http::AppState>,
    plane: &buckets::UiPlane,
    name: &str,
) -> Response {
    if !objects::valid_bucket(name) {
        return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "bucket name invalid");
    }
    start_job(
        state,
        plane,
        JobKind::BucketRecursive,
        name.to_string(),
        String::new(),
    )
    .await
}

// ---------------------------------------------------------------------------
// Job-Anlage + Runner
// ---------------------------------------------------------------------------

/// Shared job create path (bucket-recursive + folder): bucket
/// exists? -> count `total_keys` (page loop over the merge engine,
/// like Task 4) -> create job (`queued`) -> spawn runner -> 202
/// `{job_id, total_keys}`. Scan not provable -> 503 `unavailable` (no
/// proof, no half number — like Task 4).
async fn start_job(
    state: &Arc<crate::http::AppState>,
    plane: &buckets::UiPlane,
    kind: JobKind,
    bucket: String,
    prefix: String,
) -> Response {
    let map = plane.role.local_shard_map().await;
    if !map.buckets.contains_key(&bucket) {
        return ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "bucket missing");
    }
    let total = match prefix_total(plane, &bucket, &prefix).await {
        Ok(n) => n,
        Err(e) => {
            tracing::warn!("UI delete-job counting failed: {e}");
            return ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "object count not determinable",
            );
        }
    };
    let job = DeleteJob {
        id: crate::http::random_hex(8),
        kind,
        bucket,
        prefix,
        state: JobState::Queued,
        deleted_keys: 0,
        total_keys: total,
        error: None,
        started_ms: now_epoch_ms(),
    };
    let body = serde_json::json!({"job_id": job.id, "total_keys": total});
    spawn_delete_job(state.clone(), job);
    (StatusCode::ACCEPTED, Json(body)).into_response()
}

/// dry_run counting for a folder (marker + children): 200 `{count}`,
/// WITHOUT delete action and without job.
async fn dry_run_count(plane: &buckets::UiPlane, bucket: &str, prefix: &str) -> Response {
    let map = plane.role.local_shard_map().await;
    if !map.buckets.contains_key(bucket) {
        return ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "bucket missing");
    }
    match prefix_total(plane, bucket, prefix).await {
        Ok(n) => (StatusCode::OK, Json(serde_json::json!({"count": n}))).into_response(),
        Err(e) => {
            tracing::warn!("UI dry_run counting (folder) failed: {e}");
            ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "object count not determinable",
            )
        }
    }
}

/// Total count of keys under `bucket\0` + `prefix` — page loop over
/// `merged_prefix_scan` (same mechanism as the Task-4 counting;
/// `delimiter = None` => no common-prefix entries).
async fn prefix_total(plane: &buckets::UiPlane, bucket: &str, prefix: &str) -> Result<u64, String> {
    let raw = nodaric_meta::object_key(bucket, prefix);
    // Exclusive upper bound like Task 4/5: last byte + 1 (the prefix ends
    // on NUL or '/' — no 0xFF overflow, both are valid UTF-8).
    let mut upper = raw.clone();
    *upper.last_mut().expect("object key not empty") += 1;
    let meta = plane.meta.clone();
    buckets::page_count(move |start| {
        let meta = meta.clone();
        let raw = raw.clone();
        let upper = upper.clone();
        Box::pin(async move {
            nodaric_meta::api::merged_prefix_scan(
                &meta,
                &raw,
                Some(&upper),
                None,
                start.as_deref(),
                DELETE_BATCH,
                /*skip_register=*/ false,
            )
            .await
        })
    })
    .await
}

/// Creates the job in the registry and starts the runner (`tokio::spawn`
/// per job — contract). The runner lives in the RAM of the node. A watcher task
/// watches the JoinHandle of the runner: a panic in it (expect paths,
/// mutex poisoning) skips the last update — the job would stay `running` forever
/// (UI polls forever, cancel is dead, the registry entry leaks). The
/// watcher then sets `failed` with an honest actual state.
fn spawn_delete_job(state: Arc<crate::http::AppState>, job: DeleteJob) {
    let cancel = state.ui_deletes.insert(job.clone());
    let id = job.id.clone();
    // Runner and watcher both need registry + job id — one clone each.
    let runner_state = state.clone();
    let runner_id = id.clone();
    let runner = tokio::spawn(async move {
        let (final_state, deleted, error) = run_one(runner_state.clone(), &job, cancel).await;
        runner_state
            .ui_deletes
            .update(&runner_id, final_state, deleted, error);
    });
    tokio::spawn(async move { watch_runner(&state.ui_deletes, &id, runner).await });
}

/// Watcher body (unit-testable without AppState): waits for the JoinHandle of the
/// runner; on panic (JoinError) sets the job `failed` with an honest
/// actual state — the last progress report of the runner sits in the
/// registry. The normal path (Ok) changes nothing: the runner's own final update
/// stays as it is.
async fn watch_runner(registry: &DeleteRegistry, id: &str, runner: tokio::task::JoinHandle<()>) {
    if let Err(e) = runner.await {
        tracing::warn!("UI delete job {id} crashed: {e}");
        let deleted = registry.get(id).map(|j| j.deleted_keys).unwrap_or(0);
        registry.update(
            id,
            JobState::Failed,
            deleted,
            Some("Delete job crashed (panic)".into()),
        );
    }
}

/// The one job run: queued -> running, core with real closures (merge-
/// engine listing + Task-5 delete pipeline per key), then final state —
/// including RemoveBucket commit for bucket_recursive.
async fn run_one(
    state: Arc<crate::http::AppState>,
    job: &DeleteJob,
    cancel: Arc<AtomicBool>,
) -> (JobState, u64, Option<String>) {
    state.ui_deletes.update(&job.id, JobState::Running, 0, None);
    let Some(plane) = buckets::plane(&state) else {
        return (
            JobState::Failed,
            0,
            Some("node without [raft] layer".into()),
        );
    };
    let Some(backend) = objects::object_backend(&state) else {
        return (
            JobState::Failed,
            0,
            Some("node without [raft] layer".into()),
        );
    };
    // List closure: merged_prefix_scan over the full key space
    // (`bucket\0` + prefix), pages of DELETE_BATCH keys (batch limit);
    // delimiter = None => only content rows (the variant is discarded —
    // the exhaustive match stays honest).
    let raw_prefix = nodaric_meta::object_key(&job.bucket, &job.prefix);
    let mut upper = raw_prefix.clone();
    *upper.last_mut().expect("object key not empty") += 1;
    let meta = plane.meta.clone();
    let list = move |start: Option<Vec<u8>>, limit: usize| {
        let meta = meta.clone();
        let raw_prefix = raw_prefix.clone();
        let upper = upper.clone();
        Box::pin(async move {
            let outcome = nodaric_meta::api::merged_prefix_scan(
                &meta,
                &raw_prefix,
                Some(&upper),
                None,
                start.as_deref(),
                limit,
                /*skip_register=*/ false,
            )
            .await?;
            let keys = outcome
                .entries
                .into_iter()
                .filter_map(|e| match e {
                    nodaric_meta::api::RawLogical::Content(c) => Some(c.key),
                    nodaric_meta::api::RawLogical::CommonPrefix(_) => None,
                })
                .collect();
            Ok(JobPage {
                keys,
                truncated: outcome.truncated,
                next_raw: outcome.next_raw,
            })
        })
    };
    // Delete closure: the Task-5 delete pipeline PER KEY (register-only,
    // ledger H1 — chunk files belong to the orphan GC; the job code
    // NEVER deletes chunk files). Raw key -> S3 key: cut the `bucket\0` prefix.
    let strip = nodaric_meta::object_key(&job.bucket, "").len();
    let bucket = job.bucket.clone();
    let delete = move |raw: Vec<u8>| {
        let backend = backend.clone();
        let bucket = bucket.clone();
        Box::pin(async move {
            // Honest instead of lossy: a non-UTF8 key would be a
            // wrongly deleted key with a false count. (Via the
            // public API never creatable — the register writes UTF-8.)
            let Ok(key) = String::from_utf8(raw[strip..].to_vec()) else {
                return Err("register row with non-UTF8 key".to_string());
            };
            match backend.delete_object(bucket, key).await {
                Ok(_) => Ok(true),
                Err(e) => Err(format!("deletion failed: {}", e.code())),
            }
        })
    };
    let (outcome, deleted) = run_job_core(
        list,
        delete,
        move || cancel.load(Ordering::Relaxed),
        move |d: u64| state.ui_deletes.update(&job.id, JobState::Running, d, None),
    )
    .await;
    match outcome {
        JobOutcome::Completed => {
            if job.kind != JobKind::BucketRecursive {
                return (JobState::Done, deleted, None);
            }
            // Bucket-recursive: after the last batch the RemoveBucket commit
            // (forward-once like in ui/buckets.rs) -> done, bucket gone.
            match buckets::run_bucket_write(
                &plane,
                nodaric_config::ConfigCmd::RemoveBucket {
                    name: job.bucket.clone(),
                },
                reqwest::Method::DELETE,
                format!("/v1/config/buckets/{}", buckets::pct_encode(&job.bucket)),
                None,
            )
            .await
            {
                Ok(()) => (JobState::Done, deleted, None),
                Err(resp) => {
                    let detail = response_error_text(resp).await;
                    (
                        JobState::Failed,
                        deleted,
                        Some(format!("bucket removal failed: {detail}")),
                    )
                }
            }
        }
        JobOutcome::Cancelled => (JobState::Cancelled, deleted, None),
        JobOutcome::Failed(e) => (JobState::Failed, deleted, Some(e)),
    }
}

/// Error detail from a response of the [`buckets::run_bucket_write`] routes
/// (`{"error", "code"}`) — for the honest `error` text of the job.
async fn response_error_text(resp: Response) -> String {
    let (parts, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, 1 << 16)
        .await
        .unwrap_or_default();
    serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|v| {
            v.get("error")
                .and_then(serde_json::Value::as_str)
                .map(String::from)
        })
        .unwrap_or_else(|| format!("HTTP {}", parts.status.as_u16()))
}

// ---------------------------------------------------------------------------
// path shapes
// ---------------------------------------------------------------------------

/// Result of the folder tail parsing.
enum FolderTail {
    /// No `/delete` suffix — the path is not the delete route (404).
    NotDelete,
    /// Empty folder or NUL in the folder (400 `invalid`).
    Invalid,
    /// Valid folder path (without the `/delete` suffix).
    Folder(String),
}

/// The wildcard tail of the folder route: the terminal wildcard segment
/// catches `{folder}/delete` as ONE string (matchit loads no wildcards
/// before a path suffix). Requires the suffix `/delete` and returns the
/// folder path back.
fn parse_folder_tail(tail: &str) -> FolderTail {
    let Some(folder) = tail.strip_suffix("/delete") else {
        return FolderTail::NotDelete;
    };
    if folder.is_empty() || folder.contains('\0') {
        return FolderTail::Invalid;
    }
    FolderTail::Folder(folder.to_string())
}

/// Prefix normalization: trailing slash — the marker itself sits under
/// `backup/`; without slash `backup.txt` would be counted/deleted as a child.
fn folder_prefix(folder: &str) -> String {
    if folder.ends_with('/') {
        folder.to_string()
    } else {
        format!("{folder}/")
    }
}

fn now_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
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

// ---------------------------------------------------------------------------
// Unit tests (batch limit + error path + cancel + registry — Brief Step 1)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::RefCell;
    use std::rc::Rc;

    /// Fake list over `keys`: returns pages of `limit` keys (cursor like
    /// the merge engine: `start_after` = last key of the page, exclusive)
    /// and counts the requested limits.
    fn fake_list(
        keys: Vec<Vec<u8>>,
        limits: Rc<RefCell<Vec<usize>>>,
    ) -> impl FnMut(Option<Vec<u8>>, usize) -> futures::future::BoxFuture<'static, Result<JobPage, String>>
    {
        move |start: Option<Vec<u8>>, limit: usize| {
            limits.borrow_mut().push(limit);
            let keys = keys.clone();
            Box::pin(async move {
                let from = match &start {
                    Some(s) => keys
                        .iter()
                        .position(|k| k.as_slice() > s.as_slice())
                        .expect("cursor is a real key"),
                    None => 0,
                };
                let to = (from + limit).min(keys.len());
                let truncated = to < keys.len();
                let next_raw = truncated.then(|| keys[to - 1].clone());
                Ok(JobPage {
                    keys: keys[from..to].to_vec(),
                    truncated,
                    next_raw,
                })
            })
        }
    }

    fn keys_of(count: u32) -> Vec<Vec<u8>> {
        (0..count)
            .map(|i| format!("k{i:04}").into_bytes().to_vec())
            .collect()
    }

    /// Batch limit: 2500 keys -> three list runs with DELETE_BATCH
    /// requested keys each (1000/1000/500 per page), all deleted, progress
    /// reported per batch.
    #[tokio::test]
    async fn job_core_batch_limit() {
        let limits = Rc::new(RefCell::new(Vec::new()));
        let progress = Rc::new(RefCell::new(Vec::new()));
        let (outcome, deleted) = run_job_core(
            fake_list(keys_of(2500), limits.clone()),
            |_key: Vec<u8>| async { Ok::<bool, String>(true) },
            || false,
            |d| progress.borrow_mut().push(d),
        )
        .await;
        assert_eq!(outcome, JobOutcome::Completed);
        assert_eq!(deleted, 2500);
        assert_eq!(
            *limits.borrow(),
            vec![DELETE_BATCH, DELETE_BATCH, DELETE_BATCH],
            "three list runs, {DELETE_BATCH} requested keys each"
        );
        assert_eq!(*progress.borrow(), vec![1000, 2000, 2500]);
    }

    /// Error path: the delete fails at the third key — the core breaks
    /// IMMEDIATELY (no auto-retry), reports Failed with error text + honest
    /// actual state.
    #[tokio::test]
    async fn job_core_error_path_without_retry() {
        let calls = Rc::new(RefCell::new(0u32));
        let limits = Rc::new(RefCell::new(Vec::new()));
        let cs = calls.clone();
        let (outcome, deleted) = run_job_core(
            fake_list(keys_of(5), limits.clone()),
            move |_key: Vec<u8>| {
                let cs = cs.clone();
                async move {
                    let n = {
                        let mut c = cs.borrow_mut();
                        *c += 1;
                        *c
                    };
                    if n == 3 {
                        Err("leader gone".to_string())
                    } else {
                        Ok(true)
                    }
                }
            },
            || false,
            |_d| {},
        )
        .await;
        assert_eq!(outcome, JobOutcome::Failed("leader gone".to_string()));
        assert_eq!(deleted, 2, "actual state honest: 2 keys before the error");
        assert_eq!(*calls.borrow(), 3, "no auto-retry after the error");
        assert_eq!(limits.borrow().len(), 1, "no further list run");
    }

    /// Cancel between batches: the flag is set after the first batch
    /// — the core checks it before the next list run and reports
    /// Cancelled with the actual state (1000), without the second batch
    /// beginnen.
    #[tokio::test]
    async fn job_core_cancel_between_batches() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let deleted_seen = Rc::new(RefCell::new(0u64));
        let limits = Rc::new(RefCell::new(Vec::new()));
        let cc = cancelled.clone();
        let dc = deleted_seen.clone();
        let (outcome, deleted) = run_job_core(
            fake_list(keys_of(2500), limits.clone()),
            move |_key: Vec<u8>| {
                let cc = cc.clone();
                let dc = dc.clone();
                async move {
                    let mut c = dc.borrow_mut();
                    *c += 1;
                    if *c >= 1000 {
                        cc.store(true, Ordering::Relaxed);
                    }
                    Ok(true)
                }
            },
            move || cancelled.load(Ordering::Relaxed),
            |_d| {},
        )
        .await;
        assert_eq!(outcome, JobOutcome::Cancelled);
        assert_eq!(deleted, 1000, "actual state of the first batch");
        assert_eq!(limits.borrow().len(), 1, "the second batch does not start");
    }

    /// Scan error -> Failed with the error text (no half proof).
    #[tokio::test]
    async fn job_core_scan_error() {
        let (outcome, deleted) = run_job_core(
            |_start: Option<Vec<u8>>, _limit: usize| async {
                Err::<JobPage, String>("leader gone".to_string())
            },
            |_key: Vec<u8>| async { Ok::<bool, String>(true) },
            || false,
            |_d| {},
        )
        .await;
        assert_eq!(outcome, JobOutcome::Failed("leader gone".to_string()));
        assert_eq!(deleted, 0);
    }

    /// Registry semantics: insert -> queued; update -> running/done/failed with
    /// actual state; cancel flag; unknown id -> None/false (after restart:
    /// ehrlicher 404).
    #[test]
    fn registry_states_and_cancel_flag() {
        let registry = DeleteRegistry::default();
        assert!(registry.get("a1b2c3d4e5f60718").is_none());
        let job = DeleteJob {
            id: "a1b2c3d4e5f60718".into(),
            kind: JobKind::Folder,
            bucket: "media".into(),
            prefix: "backup/".into(),
            state: JobState::Queued,
            deleted_keys: 0,
            total_keys: 9,
            error: None,
            started_ms: 1,
        };
        let cancel = registry.insert(job);
        assert!(!cancel.load(Ordering::Relaxed));
        assert_eq!(
            registry.get("a1b2c3d4e5f60718").unwrap().state,
            JobState::Queued
        );
        registry.update("a1b2c3d4e5f60718", JobState::Running, 7, None);
        let got = registry.get("a1b2c3d4e5f60718").unwrap();
        assert_eq!(got.state, JobState::Running);
        assert_eq!(got.deleted_keys, 7);
        registry.update(
            "a1b2c3d4e5f60718",
            JobState::Failed,
            7,
            Some("leader gone".into()),
        );
        let got = registry.get("a1b2c3d4e5f60718").unwrap();
        assert_eq!(got.state, JobState::Failed);
        assert_eq!(got.error.as_deref(), Some("leader gone"));
        // Update of an unknown id: no-op (the runner ends quietly).
        registry.update("unknown", JobState::Done, 0, None);
        assert!(registry.cancel("a1b2c3d4e5f60718"));
        assert!(cancel.load(Ordering::Relaxed));
        assert!(!registry.cancel("unknown"));
    }

    /// Panic guard (final review A1): a panic in the runner task skips the
    /// final update — the job would stay `running` forever (UI polls forever,
    /// cancel is dead, the registry entry leaks). The watcher watches the
    /// JoinHandle and sets `failed` with an honest actual state (the last
    /// progress report of the runner). The normal path changes nothing — the
    /// runner's final update stays as it is.
    #[tokio::test]
    async fn watcher_marks_panic_as_failed() {
        let registry = DeleteRegistry::default();
        let job = DeleteJob {
            id: "cafe000000000001".into(),
            kind: JobKind::Folder,
            bucket: "media".into(),
            prefix: "backup/".into(),
            state: JobState::Queued,
            deleted_keys: 0,
            total_keys: 9,
            error: None,
            started_ms: 1,
        };
        registry.insert(job);
        // Interim state: the runner reported 2 keys and panics after that.
        registry.update("cafe000000000001", JobState::Running, 2, None);
        let runner = tokio::spawn(async {
            panic!("expect path in the runner");
        });
        watch_runner(&registry, "cafe000000000001", runner).await;
        let got = registry.get("cafe000000000001").unwrap();
        assert_eq!(got.state, JobState::Failed);
        assert_eq!(
            got.deleted_keys, 2,
            "honest actual state of the last progress report"
        );
        assert!(got.error.as_deref().unwrap().contains("crashed"));

        // Normal path: the runner ends normally — the watcher touches nothing.
        let registry = DeleteRegistry::default();
        let job = DeleteJob {
            id: "cafe000000000002".into(),
            kind: JobKind::BucketRecursive,
            bucket: "media".into(),
            prefix: String::new(),
            state: JobState::Queued,
            deleted_keys: 0,
            total_keys: 9,
            error: None,
            started_ms: 1,
        };
        registry.insert(job);
        registry.update("cafe000000000002", JobState::Done, 9, None);
        let ok_runner = tokio::spawn(async {});
        watch_runner(&registry, "cafe000000000002", ok_runner).await;
        assert_eq!(
            registry.get("cafe000000000002").unwrap().state,
            JobState::Done
        );
    }

    /// Wire values of the model (plan contract: kind/states in lowercase
    /// with snake_case).
    #[test]
    fn json_values_of_job_model() {
        assert_eq!(
            serde_json::to_value(JobKind::BucketRecursive).unwrap(),
            json!("bucket_recursive")
        );
        assert_eq!(
            serde_json::to_value(JobKind::Folder).unwrap(),
            json!("folder")
        );
        assert_eq!(
            serde_json::to_value(JobState::Queued).unwrap(),
            json!("queued")
        );
        assert_eq!(
            serde_json::to_value(JobState::Running).unwrap(),
            json!("running")
        );
        assert_eq!(serde_json::to_value(JobState::Done).unwrap(), json!("done"));
        assert_eq!(
            serde_json::to_value(JobState::Failed).unwrap(),
            json!("failed")
        );
        assert_eq!(
            serde_json::to_value(JobState::Cancelled).unwrap(),
            json!("cancelled")
        );
    }

    /// folder tail parsing: `/delete` suffix required; empty/NUL folder ->
    /// Invalid; only ONE suffix site is trimmed.
    #[test]
    fn folder_tail_parsing() {
        assert!(matches!(
            parse_folder_tail("backup/delete"),
            FolderTail::Folder(f) if f == "backup"
        ));
        assert!(matches!(
            parse_folder_tail("backup//delete"),
            FolderTail::Folder(f) if f == "backup/"
        ));
        assert!(matches!(
            parse_folder_tail("a/b/delete"),
            FolderTail::Folder(f) if f == "a/b"
        ));
        assert!(matches!(
            parse_folder_tail("x/delete/delete"),
            FolderTail::Folder(f) if f == "x/delete"
        ));
        assert!(matches!(parse_folder_tail("backup"), FolderTail::NotDelete));
        assert!(matches!(parse_folder_tail("delete"), FolderTail::NotDelete));
        assert!(matches!(parse_folder_tail(""), FolderTail::NotDelete));
        assert!(matches!(parse_folder_tail("/delete"), FolderTail::Invalid));
        assert!(matches!(
            parse_folder_tail("bad\0folder/delete"),
            FolderTail::Invalid
        ));
    }

    /// Prefix normalization: trailing slash (marker sits under `backup/`).
    #[test]
    fn folder_prefix_gets_trailing_slash() {
        assert_eq!(folder_prefix("backup"), "backup/");
        assert_eq!(folder_prefix("backup/"), "backup/");
        assert_eq!(folder_prefix("a/b"), "a/b/");
    }

    /// One delete job for the registry tests (Task 10).
    fn test_job(id: &str) -> DeleteJob {
        DeleteJob {
            id: id.into(),
            kind: JobKind::Folder,
            bucket: "media".into(),
            prefix: "backup/".into(),
            state: JobState::Queued,
            deleted_keys: 0,
            total_keys: 9,
            error: None,
            started_ms: 1,
        }
    }

    /// Bounded growth (Task 10): finished jobs evict after the TTL (seam
    /// clock); a job in active use (queued/running) is never evicted.
    #[test]
    fn finished_jobs_evicted_after_ttl() {
        let registry = DeleteRegistry::with_limits(1_000, 100);
        registry.insert(test_job("dead0000000001"));
        registry.update("dead0000000001", JobState::Done, 9, None);
        // Inside the TTL the finished job stays...
        registry.sweep_finished(now_epoch_ms());
        assert_eq!(registry.len(), 1);
        // ...past the TTL it evicts.
        registry.sweep_finished(u64::MAX);
        assert_eq!(registry.len(), 0, "finished job evicted after the TTL");

        // Active use is never evicted: queued/running jobs survive any
        // time.
        registry.insert(test_job("live0000000001"));
        registry.update("live0000000001", JobState::Running, 3, None);
        registry.sweep_finished(u64::MAX);
        assert_eq!(registry.len(), 1, "a job in active use is never evicted");
    }

    /// Bounded growth (Task 10): the registry stays inside the cap — the
    /// oldest finished job drops first. A job in active use is never
    /// dropped to make room (the registry may then exceed the cap,
    /// bounded by real concurrent work).
    #[test]
    fn job_registry_cap_drops_oldest_finished() {
        let registry = DeleteRegistry::with_limits(3_600_000, 2);
        registry.insert(test_job("aaa00000000001"));
        registry.update("aaa00000000001", JobState::Done, 9, None);
        registry.insert(test_job("bbb00000000002"));
        registry.update("bbb00000000002", JobState::Done, 9, None);
        // Third job arrives: cap pressure drops the oldest finished job.
        registry.insert(test_job("ccc00000000003"));
        assert_eq!(registry.len(), 2, "registry stays inside the cap");
        assert!(
            registry.get("aaa00000000001").is_none(),
            "oldest finished dropped"
        );
        assert!(registry.get("bbb00000000002").is_some());
        assert!(registry.get("ccc00000000003").is_some());

        // All-active registry: the cap never drops an active job.
        let busy = DeleteRegistry::with_limits(3_600_000, 1);
        busy.insert(test_job("act00000000001"));
        busy.insert(test_job("act00000000002"));
        assert_eq!(busy.len(), 2, "active jobs are never dropped");
    }
}
