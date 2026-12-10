//! GET /v1/ui/logs — node log viewer endpoint (design 2026-12-09,
//! package C). Reads the RAM ring the tracing capture layer feeds; behind
//! `ui_auth` like every /v1/ui/* route. The leak audit at the layer's
//! install (see logring.rs) is this endpoint's security contract: the
//! ring carries no secret material.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::http::AppState;
use crate::logring::{LogEntry, LOG_CAP};

/// The UI logs routes as `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// merges them BEFORE the auth layer (pattern: buckets.rs / metrics.rs).
pub fn ui_routes() -> Router<Arc<AppState>> {
    Router::new().route("/v1/ui/logs", get(logs_list))
}

/// Query params: `level` ∈ info|warn|error (case-insensitive, absent =
/// all), `contains` (case-insensitive substring over message + target +
/// fields, absent = no filter), `limit` (default 100, clamped to the
/// ring capacity).
#[derive(Debug, Deserialize)]
pub(crate) struct LogsQuery {
    pub level: Option<String>,
    pub contains: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub(crate) struct LogsResponse {
    pub entries: Vec<LogEntry>,
}

/// GET /v1/ui/logs — the ring snapshot, NEWEST first.
async fn logs_list(
    State(state): State<Arc<AppState>>,
    Query(q): Query<LogsQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(100).min(LOG_CAP);
    Json(LogsResponse {
        entries: state.log_ring.snapshot(q.level.as_deref(), q.contains.as_deref(), limit),
    })
}