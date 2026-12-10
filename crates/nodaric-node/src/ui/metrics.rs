//! GET /v1/ui/metrics — per-bucket S3 request counters (design 2026-12-09,
//! package B). Local node only: the S3 surface and the UI plane live in
//! the same process, so the endpoint reads the registry the metrics_record
//! middleware writes — no fan-out. RAM only: counters reset on restart
//! (the UI empty state documents this).

use std::sync::Arc;

use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};

use crate::http::AppState;
use nodaric_s3::metrics::MetricsSnapshot;

/// The UI metrics routes as `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// merges them BEFORE the auth layer (pattern: buckets.rs / users.rs).
pub fn ui_routes() -> Router<Arc<AppState>> {
    Router::new().route("/v1/ui/metrics", get(metrics_snapshot))
}

/// GET /v1/ui/metrics — the registry snapshot: `since_ms` + per-bucket
/// operation counts by status class. Read-only; behind `ui_auth` like
/// every /v1/ui/* route.
async fn metrics_snapshot(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    Json(state.metrics.snapshot())
}