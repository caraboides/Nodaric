//! UI-Loesch-Jobs (Plan 4, Task 6): rekursive Bucket-/Ordner-Loeschung als
//! asynchrone Jobs — gemergt in [`crate::ui::ui_router`] VOR dem Auth-Layer
//! (Task-3-Vertrag: Auth + sofortiger Tod + CSRF-Header + `Extension<UiAdmin>`;
//! diese Routen enthalten keine eigene Auth-Logik). Der rekursive
//! Bucket-Loesch-Start haengt am DELETE-Pfad von [`super::buckets`]
//! (`?recursive=true` — axum erlaubt keinen zweiten Route-Eintrag fuer
//! denselben Pfad).
//!
//! Job-Modell (Plan-Vertrag): `DeleteJob { id (16-Hex), kind:
//! bucket_recursive|folder, bucket, prefix, state: queued|running|done|failed|
//! cancelled, deleted_keys, total_keys, error, started_ms }`. Die Registry ist
//! RAM pro Knoten — fluechtig bei einem Node-Neustart (GET -> 404, ehrlich;
//! die Loeschrouten selbst sind committet und ueberleben).
//!
//! Runner: `tokio::spawn` pro Job. Batch <= [`DELETE_BATCH`] Keys (Listing
//! mit Cursor ueber die Merge-Engine, wie die dry_run-Zaehlung von Task 4);
//! je Key laeuft die Task-5-Delete-Pipeline (Register-only — Ledger H1:
//! Chunk-Dateien loescht der Job-Code NIE; die Waisen-GC holt sie als
//! Waisen nach der Frist ein).
//! Batch-Fehler -> `failed` + `error` + ehrliches `deleted_keys`, KEIN
//! Auto-Retry. Bucket-rekursiv: nach dem letzten Batch der RemoveBucket-
//! Commit -> `done`. Cancel-Flag wird ZWISCHEN den Batches geprueft.
//!
//! Fehlerform UI-eigen (nicht S3-XML): `{"error": …, "code": …}`. Codes:
//! `invalid` (400), `not_found` (404), `unavailable` (503, wiederholbar).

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

// UI-eigene Stabile Codes (die buckets.rs/objects.rs-Codes not_found/invalid/
// unavailable sind 1:1 dieselben Woerter — jedes UI-Modul fuehrt seine
// Konstanten, Haus-Muster).
const CODE_INVALID: &str = "invalid";
const CODE_NOT_FOUND: &str = "not_found";
const CODE_UNAVAILABLE: &str = "unavailable";

/// Batch-Groesse des Job-Kerns (Vertrag: <= 1000 Keys je Batch, Listing mit
/// Cursor) — dieselbe Seitengroe wie die dry_run-Zaehlung von Task 4.
pub(crate) const DELETE_BATCH: usize = 1000;

// ---------------------------------------------------------------------------
// Job-Modell + Registry
// ---------------------------------------------------------------------------

/// Art des Loesch-Jobs (Plan-Vertrag): ganzer Bucket oder ein Ordner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    /// Rekursive Bucket-Loeschung; nach dem letzten Batch folgt der
    /// RemoveBucket-Commit (-> done, Bucket weg).
    BucketRecursive,
    /// Rekursive Ordner-Loeschung (Prefix inklusive Marker selbst).
    Folder,
}

/// Lebenszyklus-Zustand des Jobs (Plan-Vertrag).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// Angelegt, Runner noch nicht gestartet.
    Queued,
    /// Runner laeuft; `deleted_keys` wird je Batch fortgeschrieben.
    Running,
    /// Alle Batches erledigt (bucket_recursive: inkl. RemoveBucket-Commit).
    Done,
    /// Batch-Fehler (Scan oder Delete) — ehrliches `deleted_keys`, KEIN
    /// Auto-Retry (Vertrag).
    Failed,
    /// Cancel-Flag zwischen den Batches geprueft — Ist-Stand gemeldet.
    Cancelled,
}

/// Ein Loesch-Job (RAM-Registry; der Vertrag nennt die Felder 1:1).
#[derive(Debug, Clone, Serialize)]
pub struct DeleteJob {
    /// 16 Klein-Hex (Zufall, wie die Admin-Token-id).
    pub id: String,
    pub kind: JobKind,
    pub bucket: String,
    /// S3-Form: `""` fuer bucket_recursive; `backup/` fuer einen Ordner
    /// (inklusive Marker — der Scan-Bereich startet am Marker selbst).
    pub prefix: String,
    pub state: JobState,
    /// Ehrlicher Ist-Stand (je Batch fortgeschrieben).
    pub deleted_keys: u64,
    /// Gesamtzahl beim Anlegen (Seiten-Loop ueber die Merge-Engine).
    pub total_keys: u64,
    /// Menschatext bei `failed`, sonst null.
    pub error: Option<String>,
    /// Epoch-ms bei Job-Anlage (Feldname wie der Plan-Vertrag).
    pub started_ms: u64,
}

/// RAM-Registry der Loesch-Jobs (Plan-Vertrag: fluechtig bei Neustart —
/// nach einem Node-Neustart ist GET 404). Ein Eintrag pro Job; die Locks
/// sind kurz und nie ueber einem Await (Haus-Muster [`super::auth`]).
#[derive(Default)]
pub struct DeleteRegistry {
    jobs: Mutex<HashMap<String, JobEntry>>,
}

struct JobEntry {
    job: DeleteJob,
    /// Cancel-Flag des Runners (wird zwischen den Batches geprueft).
    cancel: Arc<AtomicBool>,
}

impl DeleteRegistry {
    /// Legt den Job an (State `queued`) und liefert sein Cancel-Flag.
    pub fn insert(&self, job: DeleteJob) -> Arc<AtomicBool> {
        let cancel = Arc::new(AtomicBool::new(false));
        self.lock().insert(
            job.id.clone(),
            JobEntry {
                job,
                cancel: cancel.clone(),
            },
        );
        cancel
    }

    /// Snapshot fuer GET; None = unbekannt (nach Neustart: ehrlicher 404).
    pub fn get(&self, id: &str) -> Option<DeleteJob> {
        self.lock().get(id).map(|e| e.job.clone())
    }

    /// State + Ist-Stand setzen (queued -> running, Zwischenstand je Batch,
    /// Finalstate); unbekannte id -> no-op.
    pub fn update(&self, id: &str, state: JobState, deleted_keys: u64, error: Option<String>) {
        if let Some(entry) = self.lock().get_mut(id) {
            entry.job.state = state;
            entry.job.deleted_keys = deleted_keys;
            entry.job.error = error;
        }
    }

    /// Cancel-Flag setzen; false = Job unbekannt (Route -> 404). Ein bereits
    /// beendeter Job behaelt seinen Endzustand (der Runner lauft nicht mehr).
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
// Job-Kern (synthetisch testbar — Haus-Muster `page_count`)
// ---------------------------------------------------------------------------

/// Eine List-Seite fuer den Job-Kern (Roh-Keys + Cursor-Info, wie das
/// `MergeOutcome` der Merge-Engine — der HTTP-Layer mappt, der Kern sieht
/// nur Bytes).
#[derive(Debug)]
struct JobPage {
    keys: Vec<Vec<u8>>,
    truncated: bool,
    next_raw: Option<Vec<u8>>,
}

/// Ergebnis des Job-Kerns.
#[derive(Debug, PartialEq, Eq)]
enum JobOutcome {
    /// Alle Seiten abgearbeitet (bei bucket_recursive folgt der
    /// RemoveBucket-Commit ausserhalb des Kerns).
    Completed,
    /// Cancel-Flag zwischen den Batches gesetzt — Ist-Stand gemeldet.
    Cancelled,
    /// Scan- oder Delete-Fehler — KEIN Auto-Retry (Vertrag).
    Failed(String),
}

/// Kern des Loesch-Jobs: List-Seiten mit Cursor (Batch-Groesse
/// [`DELETE_BATCH`]), je Key die Delete-Closure; das Cancel-Flag wird
/// ZWISCHEN den Batches geprueft (nach jedem Batch, vor dem naechsten
/// List-Lauf); `progress` meldt den Ist-Stand je Batch (Poll-Fortschritt
/// fuer die UI). Ueber Closures testbar wie [`super::buckets::page_count`];
/// e2e beweist den HTTP-Pfad.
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
                // Kein Auto-Retry (Vertrag): der Fehler bricht sofort ab,
                // der Ist-Stand bleibt ehrlich.
                Err(e) => return (JobOutcome::Failed(e), deleted),
            }
        }
        progress(deleted);
        if !page.truncated {
            return (JobOutcome::Completed, deleted);
        }
        match page.next_raw {
            Some(next) => start = Some(next),
            // Vertrag: truncated => next_raw Some (wie bei `page_count`):
            // diese Absicherung beendet den Loop, statt ihn endlos laufen
            // zu lassen.
            None => return (JobOutcome::Completed, deleted),
        }
    }
}

// ---------------------------------------------------------------------------
// Routen
// ---------------------------------------------------------------------------

/// Die UI-Loesch-Routen als `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// mergt sie VOR dem Auth-Layer. Der rekursive Bucket-Loesch-Start lebt am
/// DELETE-Pfad von [`super::buckets`] (`?recursive=true`).
pub fn ui_routes() -> Router<Arc<crate::http::AppState>> {
    Router::new()
        .route(
            // Der Contract-Pfad laeuft als `/folders/{folder}/delete`; der
            // Schwanz wird als terminales Wildcard-Segment gefangen und der
            // Handler verlangt das `/delete`-Suffix (matchit laedt keine
            // Wildcards vor einem Suffix — siehe `parse_folder_tail`).
            "/v1/ui/buckets/{name}/folders/{*tail}",
            post(folder_delete),
        )
        .route("/v1/ui/deletes/{job_id}", get(delete_status))
        .route("/v1/ui/deletes/{job_id}/cancel", post(delete_cancel))
}

/// POST /v1/ui/buckets/{name}/folders/{folder}/delete — rekursive
/// Ordner-Loeschung als Job: 202 `{job_id, total_keys}`; der Prefix
/// SCHLIESST den Marker selbst ein (`backup/` zaehlt Marker + Kinder).
/// `?dry_run=true` (strikt, wie Task 4) zaehlt nur: 200 `{count}`, kein Job.
/// Unbekanntes Bucket -> 404 `not_found`; leerer/NUL-Ordner -> 400
/// `invalid`; ein Pfad ohne `/delete`-Suffix -> 404 (nicht diese Route).
/// Ein Ordner, der fehlt, ist kein Fehler: Count 0 / Job `done` mit 0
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
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket-Name ungueltig",
        );
    }
    let folder = match parse_folder_tail(&tail) {
        FolderTail::NotDelete => {
            return ui_error(
                StatusCode::NOT_FOUND,
                CODE_NOT_FOUND,
                "kein Loesch-Pfad (Suffix /delete fehlt)",
            )
        }
        FolderTail::Invalid => {
            return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "Ordner ungueltig")
        }
        FolderTail::Folder(f) => f,
    };
    let prefix = folder_prefix(&folder);
    if params.get("dry_run").is_some_and(|v| v == "true") {
        return dry_run_count(&plane, &name, &prefix).await;
    }
    start_job(&state, &plane, JobKind::Folder, name, prefix).await
}

/// GET /v1/ui/deletes/{job_id} — Status-JSON des Jobs; unbekannt -> 404
/// `not_found`. Die Registry ist RAM-fluechtig: nach einem Node-Neustart ist
/// der Job weg (404) — die Loeschrouten selbst (committet) ueberleben; das
/// ist ehrlicher, als einen toten Job erneut zu behaupten.
async fn delete_status(
    State(state): State<Arc<crate::http::AppState>>,
    Path(job_id): Path<String>,
) -> Response {
    match state.ui_deletes.get(&job_id) {
        Some(job) => (StatusCode::OK, Json(job)).into_response(),
        None => ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "job unbekannt"),
    }
}

/// POST /v1/ui/deletes/{job_id}/cancel — 202; das Flag wird ZWISCHEN den
/// Batches geprueft (ein laufender Batch endet noch, der naechste startet
/// nicht). Unbekannter Job -> 404 `not_found`; ein bereits beendeter Job ->
/// 202 ohne Wirkung (Flag gesetzt, Runner lauft nicht mehr).
async fn delete_cancel(
    State(state): State<Arc<crate::http::AppState>>,
    Path(job_id): Path<String>,
) -> Response {
    if state.ui_deletes.cancel(&job_id) {
        (StatusCode::ACCEPTED, Json(serde_json::json!({}))).into_response()
    } else {
        ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "job unbekannt")
    }
}

/// Rekursive Bucket-Loesch-Start — von [`super::buckets::bucket_delete`]
/// aufgerufen (`?recursive=true`, dort gemergt: axum erlaubt keinen
/// zweiten Route-Eintrag fuer denselben Pfad). Prefix = `""` (der ganze
/// Bucket-Raum); nach dem letzten Batch committet der Runner das
/// RemoveBucket (-> done, Bucket weg).
pub(crate) async fn start_bucket_job(
    state: &Arc<crate::http::AppState>,
    plane: &buckets::UiPlane,
    name: &str,
) -> Response {
    if !objects::valid_bucket(name) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket-Name ungueltig",
        );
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

/// Gemeinsamer Job-Anlage-Pfad (Bucket-rekursiv + Ordner): Bucket
/// existiert? -> `total_keys` zaehlen (Seiten-Loop ueber die Merge-Engine,
/// wie Task 4) -> Job anlegen (`queued`) -> Runner spawnen -> 202
/// `{job_id, total_keys}`. Scan nicht belegbar -> 503 `unavailable` (kein
/// Beweis, keine halbe Zahl — wie Task 4).
async fn start_job(
    state: &Arc<crate::http::AppState>,
    plane: &buckets::UiPlane,
    kind: JobKind,
    bucket: String,
    prefix: String,
) -> Response {
    let map = plane.role.local_shard_map().await;
    if !map.buckets.contains_key(&bucket) {
        return ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "bucket fehlt");
    }
    let total = match prefix_total(plane, &bucket, &prefix).await {
        Ok(n) => n,
        Err(e) => {
            tracing::warn!("UI-Loesch-Job-Zaehlung fehlgeschlagen: {e}");
            return ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "Objektzahl nicht ermittelbar",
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

/// dry_run-Zaehlung fuer einen Ordner (Marker + Kinder): 200 `{count}`,
/// OHNE Loeschaktion und ohne Job.
async fn dry_run_count(plane: &buckets::UiPlane, bucket: &str, prefix: &str) -> Response {
    let map = plane.role.local_shard_map().await;
    if !map.buckets.contains_key(bucket) {
        return ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "bucket fehlt");
    }
    match prefix_total(plane, bucket, prefix).await {
        Ok(n) => (StatusCode::OK, Json(serde_json::json!({"count": n}))).into_response(),
        Err(e) => {
            tracing::warn!("UI-dry_run-Zaehlung (Ordner) fehlgeschlagen: {e}");
            ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "Objektzahl nicht ermittelbar",
            )
        }
    }
}

/// Gesamtzahl der Keys unter `bucket\0` + `prefix` — Seiten-Loop ueber
/// `merged_prefix_scan` (derselbe Mechanismus wie die Task-4-Zaehlung;
/// `delimiter = None` => keine Common-Prefix-Eintraege).
async fn prefix_total(plane: &buckets::UiPlane, bucket: &str, prefix: &str) -> Result<u64, String> {
    let raw = nodaric_meta::object_key(bucket, prefix);
    // Exklusive Obergrenze wie Task 4/5: letztes Byte + 1 (der Prefix endet
    // auf NUL oder '/' — kein 0xFF-Ueberlauf, beide sind gueltiges UTF-8).
    let mut upper = raw.clone();
    *upper.last_mut().expect("objektschluessel nicht leer") += 1;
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
            )
            .await
        })
    })
    .await
}

/// Legt den Job in der Registry an und startet den Runner (`tokio::spawn`
/// pro Job — Vertrag). Der Runner lebt im RAM des Knotens. Ein Watcher-Task
/// beobachtet den JoinHandle des Runners: ein Panic darin (Expect-Pfade,
/// Mutex-Poisoning) ueberspringt das letzte Update — der Job bliebe fuer immer
/// `running` (UI pollt ewig, Cancel ist tot, der Registry-Eintrag leckt). Der
/// Watcher setzt dann `failed` mit ehrlichem Ist-Stand.
fn spawn_delete_job(state: Arc<crate::http::AppState>, job: DeleteJob) {
    let cancel = state.ui_deletes.insert(job.clone());
    let id = job.id.clone();
    // Runner und Watcher brauchen beide Registry + Job-id — je ein Clone.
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

/// Watcher-Koerper (ohne AppState unit-testbar): wartet auf den JoinHandle des
/// Runners; bei Panic (JoinError) setzt der Job `failed` mit ehrlichem
/// Ist-Stand — die letzte Fortschrittsmeldung des Runners steht in der
/// Registry. Der Normalpfad (Ok)aendert nichts: das eigene Finalupdate des
/// Runners bleibt gelassen.
async fn watch_runner(registry: &DeleteRegistry, id: &str, runner: tokio::task::JoinHandle<()>) {
    if let Err(e) = runner.await {
        tracing::warn!("UI-Loesch-Job {id} abgestuerzt: {e}");
        let deleted = registry.get(id).map(|j| j.deleted_keys).unwrap_or(0);
        registry.update(
            id,
            JobState::Failed,
            deleted,
            Some("Loesch-Job abgestuerzt (Panic)".into()),
        );
    }
}

/// Der eine Job-Lauf: queued -> running, Kern mit echten Closures (Merge-
/// Engine-Listing + Task-5-Delete-Pipeline je Key), dann Finalstate —
/// inklusive RemoveBucket-Commit fuer bucket_recursive.
async fn run_one(
    state: Arc<crate::http::AppState>,
    job: &DeleteJob,
    cancel: Arc<AtomicBool>,
) -> (JobState, u64, Option<String>) {
    state.ui_deletes.update(&job.id, JobState::Running, 0, None);
    let Some(plane) = buckets::plane(&state) else {
        return (JobState::Failed, 0, Some("Knoten ohne [raft]-Ebene".into()));
    };
    let Some(backend) = objects::object_backend(&state) else {
        return (JobState::Failed, 0, Some("Knoten ohne [raft]-Ebene".into()));
    };
    // List-Closure: merged_prefix_scan ueber den vollen Key-Raum
    // (`bucket\0` + prefix), Seiten von DELETE_BATCH Keys (Batch-Grenze);
    // delimiter = None => nur Content-Zeilen (die Variante wird verworfen —
    // der exhaustive match bleibt ehrlich).
    let raw_prefix = nodaric_meta::object_key(&job.bucket, &job.prefix);
    let mut upper = raw_prefix.clone();
    *upper.last_mut().expect("objektschluessel nicht leer") += 1;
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
    // Delete-Closure: die Task-5-Delete-Pipeline PRO KEY (Register-only,
    // Ledger H1 — Chunk-Dateien gehort die Waisen-GC; der Job-Code loescht
    // NIE Chunk-Dateien). Raw-Key -> S3-Key: das `bucket\0`-Praefix ab.
    let strip = nodaric_meta::object_key(&job.bucket, "").len();
    let bucket = job.bucket.clone();
    let delete = move |raw: Vec<u8>| {
        let backend = backend.clone();
        let bucket = bucket.clone();
        Box::pin(async move {
            // Ehrlich statt verlustbehaftet: ein nicht-UTF8-Key waere ein
            // falsch geloeschelter Key mit gefaelschter Zaehlung. (Ueber die
            // oeffentliche API nie erzeugbar — das Register schreibt UTF-8.)
            let Ok(key) = String::from_utf8(raw[strip..].to_vec()) else {
                return Err("register-Zeile mit nicht-UTF8-Key".to_string());
            };
            match backend.delete_object(bucket, key).await {
                Ok(_) => Ok(true),
                Err(e) => Err(format!("Loeschung fehlgeschlagen: {}", e.code())),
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
            // Bucket-rekursiv: nach dem letzten Batch der RemoveBucket-Commit
            // (Forward-once wie in ui/buckets.rs) -> done, Bucket weg.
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
                        Some(format!("Bucket-Entfernen fehlgeschlagen: {detail}")),
                    )
                }
            }
        }
        JobOutcome::Cancelled => (JobState::Cancelled, deleted, None),
        JobOutcome::Failed(e) => (JobState::Failed, deleted, Some(e)),
    }
}

/// Fehlerdetail aus einer Response der [`buckets::run_bucket_write`]-Routen
/// (`{"error", "code"}`) — fuer den ehrlichen `error`-Text des Jobs.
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
// Pfad-Formen
// ---------------------------------------------------------------------------

/// Ergebnis der Ordner-Tail-Parsung.
enum FolderTail {
    /// Kein `/delete`-Suffix — der Pfad ist nicht die Loesch-Route (404).
    NotDelete,
    /// Leerer Ordner oder NUL im Ordner (400 `invalid`).
    Invalid,
    /// Gueltiger Ordner-Pfad (ohne das `/delete`-Suffix).
    Folder(String),
}

/// Der Wildcard-Schwanz der Ordner-Route: das terminale Wildcard-Segment
/// faengt `{folder}/delete` als EINEN String (matchit laedt keine Wildcards
/// vor einem Pfad-Suffix). Verlangt das Suffix `/delete` und liefert den
/// Ordner-Pfad zurueck.
fn parse_folder_tail(tail: &str) -> FolderTail {
    let Some(folder) = tail.strip_suffix("/delete") else {
        return FolderTail::NotDelete;
    };
    if folder.is_empty() || folder.contains('\0') {
        return FolderTail::Invalid;
    }
    FolderTail::Folder(folder.to_string())
}

/// Prefix-Normalisierung: Trailing-Slash — der Marker selbst liegt unter
/// `backup/`; ohne Slash wuerde `backup.txt` als Kind mitgezaehlt/-geloescht.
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
        "UI braucht einen Knoten mit konfiguriertem [raft]",
    )
}

// ---------------------------------------------------------------------------
// Unit-Tests (Batch-Grenze + Fehlerpfad + Cancel + Registry — Brief Step 1)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::RefCell;
    use std::rc::Rc;

    /// Fake-List ueber `keys`: liefert Seiten von `limit` Keys (Cursor wie
    /// die Merge-Engine: `start_after` = letzter Key der Seite, exklusiv)
    /// und zaehlt die angeforderten Limits.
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
                        .expect("Cursor ist ein echter Key"),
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

    /// Batch-Grenze: 2500 Keys -> drei List-Laufe mit je DELETE_BATCH
    /// angeforderten Keys (1000/1000/500-seitig), alles geloescht, Fortschritt
    /// je Batch gemeldet.
    #[tokio::test]
    async fn job_kern_batch_grenze() {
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
            "drei List-Laufe, je {DELETE_BATCH} angeforderte Keys"
        );
        assert_eq!(*progress.borrow(), vec![1000, 2000, 2500]);
    }

    /// Fehlerpfad: der Delete scheitert am dritten Key — der Kern bricht
    /// SOFORT ab (kein Auto-Retry), meldet Failed mit Fehlertext + ehrlichem
    /// Ist-Stand.
    #[tokio::test]
    async fn job_kern_fehlerpfad_ohne_retry() {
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
                        Err("Leader weg".to_string())
                    } else {
                        Ok(true)
                    }
                }
            },
            || false,
            |_d| {},
        )
        .await;
        assert_eq!(outcome, JobOutcome::Failed("Leader weg".to_string()));
        assert_eq!(deleted, 2, "Ist-Stand ehrlich: 2 Keys vor dem Fehler");
        assert_eq!(*calls.borrow(), 3, "kein Auto-Retry nach dem Fehler");
        assert_eq!(limits.borrow().len(), 1, "kein weiterer List-Lauf");
    }

    /// Cancel zwischen den Batches: das Flag wird nach dem ersten Batch
    /// gesetzt — der Kern prueft es vor dem naechsten List-Lauf und meldet
    /// Cancelled mit dem Ist-Stand (1000), ohne den zweiten Batch zu
    /// beginnen.
    #[tokio::test]
    async fn job_kern_cancel_zwischen_batches() {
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
        assert_eq!(deleted, 1000, "Ist-Stand des ersten Batches");
        assert_eq!(limits.borrow().len(), 1, "der zweite Batch startet nicht");
    }

    /// Scan-Fehler -> Failed mit dem Fehlertext (kein halber Beweis).
    #[tokio::test]
    async fn job_kern_scan_fehler() {
        let (outcome, deleted) = run_job_core(
            |_start: Option<Vec<u8>>, _limit: usize| async {
                Err::<JobPage, String>("leader weg".to_string())
            },
            |_key: Vec<u8>| async { Ok::<bool, String>(true) },
            || false,
            |_d| {},
        )
        .await;
        assert_eq!(outcome, JobOutcome::Failed("leader weg".to_string()));
        assert_eq!(deleted, 0);
    }

    /// Registry-Semantik: insert -> queued; update -> running/done/failed mit
    /// Ist-Stand; cancel-Flag; unbekannte id -> None/false (nach Neustart:
    /// ehrlicher 404).
    #[test]
    fn registry_zustaende_und_cancel_flag() {
        let registry = DeleteRegistry::default();
        assert!(registry.get("a1b2c3d4e5f60718").is_none());
        let job = DeleteJob {
            id: "a1b2c3d4e5f60718".into(),
            kind: JobKind::Folder,
            bucket: "medien".into(),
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
            Some("Leader weg".into()),
        );
        let got = registry.get("a1b2c3d4e5f60718").unwrap();
        assert_eq!(got.state, JobState::Failed);
        assert_eq!(got.error.as_deref(), Some("Leader weg"));
        // Update einer unbekannten id: no-op (der Runner endet still).
        registry.update("unbekannt", JobState::Done, 0, None);
        assert!(registry.cancel("a1b2c3d4e5f60718"));
        assert!(cancel.load(Ordering::Relaxed));
        assert!(!registry.cancel("unbekannt"));
    }

    /// Panic-Guard (Final-Review A1): ein Panic im Runner-Task ueberspringt das
    /// Finalupdate — der Job bliebe fuer immer `running` (UI pollt ewig,
    /// Cancel ist tot, der Registry-Eintrag leckt). Der Watcher beobachtet den
    /// JoinHandle und setzt `failed` mit ehrlichem Ist-Stand (die letzte
    /// Fortschrittsmeldung des Runners). Der Normalpfad aendert nichts — das
    /// Finalupdate des Runners bleibt gelassen.
    #[tokio::test]
    async fn watcher_markiert_panik_als_failed() {
        let registry = DeleteRegistry::default();
        let job = DeleteJob {
            id: "cafe000000000001".into(),
            kind: JobKind::Folder,
            bucket: "medien".into(),
            prefix: "backup/".into(),
            state: JobState::Queued,
            deleted_keys: 0,
            total_keys: 9,
            error: None,
            started_ms: 1,
        };
        registry.insert(job);
        // Zwischenstand: der Runner hat 2 Keys gemeldet und panikt danach.
        registry.update("cafe000000000001", JobState::Running, 2, None);
        let runner = tokio::spawn(async {
            panic!("Expect-Pfad im Runner");
        });
        watch_runner(&registry, "cafe000000000001", runner).await;
        let got = registry.get("cafe000000000001").unwrap();
        assert_eq!(got.state, JobState::Failed);
        assert_eq!(
            got.deleted_keys, 2,
            "ehrlicher Ist-Stand der letzten Fortschrittsmeldung"
        );
        assert!(got.error.as_deref().unwrap().contains("abgestuerzt"));

        // Normalpfad: der Runner endet regulär — der Watcher ruehrt nichts an.
        let registry = DeleteRegistry::default();
        let job = DeleteJob {
            id: "cafe000000000002".into(),
            kind: JobKind::BucketRecursive,
            bucket: "medien".into(),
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

    /// Wire-Werte des Modells (Plan-Vertrag: kind/states in Kleinbuchstaben
    /// mit Snake-Case).
    #[test]
    fn json_werte_des_job_modells() {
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

    /// Ordner-Tail-Parsung: `/delete`-Suffix verlangt; leerer/NUL-Ordner ->
    /// Invalid; nur EINE Suffix-Stelle wird abgetragen.
    #[test]
    fn ordner_tail_parsung() {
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
            parse_folder_tail("schlecht\0ordner/delete"),
            FolderTail::Invalid
        ));
    }

    /// Prefix-Normalisierung: Trailing-Slash (Marker liegt unter `backup/`).
    #[test]
    fn ordner_prefix_bekommt_traillingslash() {
        assert_eq!(folder_prefix("backup"), "backup/");
        assert_eq!(folder_prefix("backup/"), "backup/");
        assert_eq!(folder_prefix("a/b"), "a/b/");
    }
}
