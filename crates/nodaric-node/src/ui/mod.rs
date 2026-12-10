//! UI plane (Plan 4): mount + middleware wiring of the /v1/ui/* surface.
//! The routes hang on the UI listener (`ui_app`, http.rs) — NOT on the RPC port;
//! Nodes without `[raft]` get a 503 from the middleware.

pub mod auth;
pub mod buckets;
pub mod deletes;
pub mod logs;
pub mod metrics;
pub mod objects;
pub mod users;

use std::sync::Arc;

use axum::{middleware, Router};

use crate::http::AppState;

/// UI router: login/logout + bucket routes (Task 4) + object routes
/// (Task 5) + delete jobs (Task 6) + user routes (user management Task 6)
/// + auth middleware. Sub-routes are built as
/// `merge` BEFORE the layer (axum layers only act on routes that
/// already exist; pattern s3 routes.rs): sub-routes as
/// `Router<Arc<AppState>>` (WITHOUT `with_state`) and merge here.
///
/// The middleware [`auth::ui_auth`] then runs before EVERY one of these routes:
/// session + token status (immediate death) + CSRF header for writes; the
/// authenticated context sits as `Extension<auth::UiAdmin>` in the request.
pub fn ui_router(state: Arc<AppState>) -> Router {
    auth::login_logout()
        .merge(buckets::ui_routes())
        .merge(objects::ui_routes())
        .merge(deletes::ui_routes())
        .merge(users::ui_routes())
        .merge(metrics::ui_routes())
        .merge(logs::ui_routes())
        .layer(middleware::from_fn_with_state(state.clone(), auth::ui_auth))
        .with_state(state)
}
