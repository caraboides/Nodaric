//! UI-Plane (Plan 4): Mount + Middleware-Verkabelung der /v1/ui/*-Flaeche.
//! Die Routen haengen am UI-Listener (`ui_app`, http.rs) — NICHT am RPC-Port;
//! Knoten ohne `[raft]` bekommen von der Middleware ein 503.

pub mod auth;
pub mod buckets;
pub mod objects;

use std::sync::Arc;

use axum::{middleware, Router};

use crate::http::AppState;

/// UI-Router: Login/Logout + Bucket-Routen (Task 4) + Objekt-Routen
/// (Task 5) + Auth-Middleware. Task 6 haengt seinen Sub-Router hierAN —
/// als `merge` VOR dem Layer
/// (axum-Layer wirken nur auf Routen, die schon existieren; Muster
/// s3 routes.rs). Sub-Routen als `Router<Arc<AppState>>` bauen (OHNE
/// `with_state`) und hier mergen:
///
/// ```ignore
/// let routes = auth::login_logout()
///     .merge(buckets::ui_routes())   // Task 4
///     .merge(objects::ui_routes());  // Task 5
/// ```
///
/// Die Middleware [`auth::ui_auth`] laeuft dann vor JEDEM dieser Routen:
/// Session + Token-Status (sofortiger Tod) + CSRF-Header fuer Writes; der
/// authentifizierte Kontext liegt als `Extension<auth::UiAdmin>` im Request.
pub fn ui_router(state: Arc<AppState>) -> Router {
    auth::login_logout()
        .merge(buckets::ui_routes())
        .merge(objects::ui_routes())
        .layer(middleware::from_fn_with_state(state.clone(), auth::ui_auth))
        .with_state(state)
}
