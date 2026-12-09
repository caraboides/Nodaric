//! UI user routes (user management, Task 6): users + their secrets
//! behind the UI login — the same gate as the bucket routes (session +
//! CSRF header via the `ui_auth` middleware; these routes carry no own
//! auth logic).
//!
//! Writes execute the SAME `ConfigCmd`s as the config routes
//! (`/v1/config/users`, `/v1/config/s3-users`): on the config leader
//! commit directly, on the follower forward exactly once to the config
//! route of the leader (bucket pattern `run_bucket_write`: one attempt,
//! no retry loop; dead/unknown leader is a retryable 503
//! `forward_failed`). NOT the G1 split_guard — the UI session is the
//! gate.
//!
//! Secrets never leak: the create response carries the plaintext ONCE;
//! list and status show the constant mask (`********`) only.
//!
//! UI's own error shape (not S3-XML): `{"error": …, "code": …}`. Codes:
//! `invalid` / `already_exists` / `has_secrets` / `not_found` come 1:1
//! from the SM or the forward body of the config route, `forward_failed`
//! / `unavailable` (503), `internal` (500).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;

use crate::http::{leader_addr, AppState};
use crate::ui::buckets::{plane, UiPlane};

const CODE_FORWARD_FAILED: &str = "forward_failed";
const CODE_UNAVAILABLE: &str = "unavailable";
const CODE_INTERNAL: &str = "internal";

// ---------------------------------------------------------------------------
// routes
// ---------------------------------------------------------------------------

/// The UI user routes as `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// merges them BEFORE the auth layer.
pub fn ui_routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v1/ui/users", get(user_list).post(user_create))
        .route("/v1/ui/users/secrets", post(secret_create))
        .route(
            "/v1/ui/users/secrets/{access_key}/revoke",
            post(secret_revoke),
        )
        .route("/v1/ui/users/secrets/{access_key}", delete(secret_delete))
        .route("/v1/ui/users/{name}", delete(user_delete))
}

// ---------------------------------------------------------------------------
// handlers
// ---------------------------------------------------------------------------

/// GET /v1/ui/users — locally applied config view (authoritative on the
/// leader, lag ≤ 2 s on followers — like the bucket list): the users
/// (`{name, created_ms}`) + their secrets (`{access_key, secret_masked,
/// owner, status, created_ms, label}`). NEVER the plaintext secret.
async fn user_list(State(state): State<Arc<AppState>>) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    let users = plane.role.local_users().await;
    let secrets = plane.role.local_s3_users().await;
    let user_rows: Vec<serde_json::Value> = users
        .iter()
        .map(|(name, meta)| serde_json::json!({"name": name, "created_ms": meta.created_ms}))
        .collect();
    let secret_rows: Vec<serde_json::Value> = secrets
        .values()
        .map(|u| {
            let status = match u.status {
                nodaric_s3::SecretStatus::Active => "active",
                nodaric_s3::SecretStatus::Revoked => "revoked",
            };
            serde_json::json!({
                "access_key": u.access_key,
                "secret_masked": nodaric_s3::masked_secret(),
                "owner": u.owner,
                "status": status,
                "created_ms": u.created_ms,
                "label": u.label,
            })
        })
        .collect();
    (
        StatusCode::OK,
        Json(serde_json::json!({"users": user_rows, "secrets": secret_rows})),
    )
        .into_response()
}

/// Body of `POST /v1/ui/users`: the user name.
#[derive(Debug, Deserialize)]
pub struct UserCreateRequest {
    pub name: String,
}

/// POST /v1/ui/users — 201 `{name, created_ms}`; duplicate -> 409
/// `already_exists`; invalid name -> 400 `invalid` BEFORE the command
/// (so a name like "has secrets" can never hit the reason matching of
/// the apply — the collision edge, carry Task-2).
async fn user_create(
    State(state): State<Arc<AppState>>,
    Json(req): Json<UserCreateRequest>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if !crate::http::valid_user_name(&req.name) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            nodaric_config::code::INVALID,
            "name must be non-empty and contain only a-z A-Z 0-9 and - (alphanumeric + dash)",
        );
    }
    // The route stamps the creation time (same clock source as the
    // config route).
    let created_ms = nodaric_data::rebuild::now_ms();
    let name = req.name;
    match run_user_write(
        &plane,
        nodaric_config::ConfigCmd::User {
            name: name.clone(),
            created_ms,
            removed: false,
        },
        "/v1/config/users",
        serde_json::json!({"name": name}),
    )
    .await
    {
        Ok(_) => (
            StatusCode::CREATED,
            Json(serde_json::json!({"name": name, "created_ms": created_ms})),
        )
            .into_response(),
        Err(r) => r,
    }
}

/// DELETE /v1/ui/users/{name} — 204; while ANY secret (revoked included)
/// has this user as owner -> 409 `has_secrets`; unknown user -> 404
/// `not_found`.
async fn user_delete(State(state): State<Arc<AppState>>, Path(name): Path<String>) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if !crate::http::valid_user_name(&name) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            nodaric_config::code::INVALID,
            "name must be non-empty and contain only a-z A-Z 0-9 and - (alphanumeric + dash)",
        );
    }
    match run_user_write(
        &plane,
        nodaric_config::ConfigCmd::User {
            name: name.clone(),
            created_ms: 0,
            removed: true,
        },
        "/v1/config/users",
        serde_json::json!({"name": name, "removed": true}),
    )
    .await
    {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(r) => r,
    }
}

/// Body of `POST /v1/ui/users/secrets`: owner + label, both optional.
/// An empty owner lands under the reserved implicit account "default"
/// (Ruling 3 — same as the config route).
#[derive(Debug, Deserialize)]
pub struct SecretCreateRequest {
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub label: String,
}

/// POST /v1/ui/users/secrets — 200 `{access_key, secret}` ONCE (the
/// plaintext exists nowhere else; the list shows the mask only). On the
/// leader: this route generates the secret. On the follower: the forward
/// body carries NO access key — the config route of the leader generates
/// the secret and returns the plaintext in the response body.
async fn secret_create(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SecretCreateRequest>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    // Ruling 3: an ownerless create lands under the reserved implicit
    // account "default" — it is NOT a registry user.
    let owner = if req.owner.is_empty() {
        "default".to_string()
    } else {
        req.owner.clone()
    };
    let user = nodaric_s3::generate_user();
    let cmd = nodaric_config::ConfigCmd::S3User {
        access_key: user.access_key.clone(),
        secret: user.secret.clone(),
        owner: owner.clone(),
        label: req.label.clone(),
        // The route stamps the creation time (same clock source as the
        // config route).
        created_ms: nodaric_data::rebuild::now_ms(),
        removed: false,
        revoked: false,
    };
    // Forward body: no access key/secret — the config route of the
    // leader generates them and answers with the plaintext.
    let forward_body = serde_json::json!({"owner": owner, "label": req.label});
    match run_user_write(&plane, cmd, "/v1/config/s3-users", forward_body).await {
        // Forwarded: the leader-generated plaintext from the response body.
        Ok(Some(body)) => (StatusCode::OK, Json(body)).into_response(),
        // Committed here: the locally generated plaintext, ONCE.
        Ok(None) => (
            StatusCode::OK,
            Json(serde_json::json!({"access_key": user.access_key, "secret": user.secret})),
        )
            .into_response(),
        Err(r) => r,
    }
}

/// POST /v1/ui/users/secrets/{access_key}/revoke — 204; unknown OR
/// already revoked -> 404 `not_found` (the same code, like the config
/// route).
async fn secret_revoke(
    State(state): State<Arc<AppState>>,
    Path(access_key): Path<String>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    match run_user_write(
        &plane,
        nodaric_config::ConfigCmd::S3User {
            access_key: access_key.clone(),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: false,
            revoked: true,
        },
        "/v1/config/s3-users",
        serde_json::json!({"access_key": access_key, "revoked": true}),
    )
    .await
    {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(r) => r,
    }
}

/// DELETE /v1/ui/users/secrets/{access_key} — 204; unknown secret ->
/// 404 `not_found`.
async fn secret_delete(
    State(state): State<Arc<AppState>>,
    Path(access_key): Path<String>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    match run_user_write(
        &plane,
        nodaric_config::ConfigCmd::S3User {
            access_key: access_key.clone(),
            secret: String::new(),
            owner: String::new(),
            label: String::new(),
            created_ms: 0,
            removed: true,
            revoked: false,
        },
        "/v1/config/s3-users",
        serde_json::json!({"access_key": access_key, "removed": true}),
    )
    .await
    {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(r) => r,
    }
}

// ---------------------------------------------------------------------------
// Write path: direct (leader) or one-time forward (follower)
// ---------------------------------------------------------------------------

/// Run a user write command: on the leader commit directly, on the
/// follower forward exactly once to the config route of the leader
/// (bucket pattern `run_bucket_write`: one attempt, no retry loop;
/// dead/unknown leader is a retryable 503 `forward_failed`).
/// `Ok(None)` = committed on THIS node; `Ok(Some(body))` = forwarded,
/// `body` is the JSON response of the leader (secret create: the
/// plaintext generated there). `Err` is the response for the client.
async fn run_user_write(
    plane: &UiPlane,
    cmd: nodaric_config::ConfigCmd,
    path: &str,
    body: serde_json::Value,
) -> Result<Option<serde_json::Value>, Response> {
    match plane.role.execute(cmd).await {
        Ok(resp) if resp.ok => Ok(None),
        Ok(resp) => Err(ui_rejection(&resp)),
        Err(nodaric_config::ConfigError::ForwardToLeader(leader)) => {
            // Forward into the void (leader unknown/dead) is like the
            // bucket path a retryable 503.
            let addr = match leader {
                Some(id) => leader_addr(&plane.role, id).await,
                None => None,
            };
            let Some(addr) = addr else {
                return Err(forward_failed());
            };
            match forward_config_write(&plane.secret_hex, &addr, path, body).await {
                Forwarded::Success(body) => Ok(Some(body)),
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

/// Result of a one-time forward to the config route of the leader.
enum Forwarded {
    /// Leader answered 2xx; `body` is the parsed JSON response (the
    /// secret create needs the plaintext generated there; the other
    /// commands ignore it).
    Success(serde_json::Value),
    /// Leader answered 4xx — status + body code pass through (the config
    /// route rejections carry `{"error","code"}` with the same stable
    /// codes).
    Rejected {
        status: StatusCode,
        code: String,
        error: String,
    },
    /// Transport error or leader 5xx: retryable.
    Unavailable,
}

/// One-time forwarding attempt — mirrored after `forward_config_write`
/// (ui/buckets.rs): 5 s timeout, G1 secret header, one attempt, no retry
/// loop. Every user write is a POST to the config route (path fixed, no
/// percent-encoding needed).
async fn forward_config_write(
    secret_hex: &str,
    addr: &str,
    path: &str,
    body: serde_json::Value,
) -> Forwarded {
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
    else {
        return Forwarded::Unavailable;
    };
    let res = client
        .request(reqwest::Method::POST, format!("http://{addr}{path}"))
        .header(nodaric_raftbase::http::RAFT_AUTH_HEADER, secret_hex)
        .json(&body)
        .send()
        .await;
    let Ok(res) = res else {
        return Forwarded::Unavailable;
    };
    let status = res.status();
    if status.is_success() {
        // A 2xx without a readable body: the commit happened but the
        // answer is lost — treat it like a lost answer (retryable),
        // NEVER as a phantom success.
        match res.json::<serde_json::Value>().await {
            Ok(body) => Forwarded::Success(body),
            Err(_) => Forwarded::Unavailable,
        }
    } else if status.is_client_error() {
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
        Forwarded::Rejected {
            status,
            code,
            error,
        }
    } else {
        Forwarded::Unavailable
    }
}

/// Map an apply rejection to the UI error shape: duplicate/has_secrets ->
/// 409, missing -> 404, the rest (invalid, old data without a code) ->
/// 400. The code is the contract (1:1), the reason stays the human text.
fn ui_rejection(resp: &nodaric_config::ConfigResponse) -> Response {
    let code = resp
        .code
        .as_deref()
        .unwrap_or(nodaric_config::code::INVALID);
    let status = match code {
        nodaric_config::code::ALREADY_EXISTS | nodaric_config::code::HAS_SECRETS => {
            StatusCode::CONFLICT
        }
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
            tracing::warn!("UI user write error: {other}");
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
        409 => nodaric_config::code::ALREADY_EXISTS,
        404 => nodaric_config::code::NOT_FOUND,
        _ => nodaric_config::code::INVALID,
    }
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
