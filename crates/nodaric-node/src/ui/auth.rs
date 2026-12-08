//! UI auth (Plan 4, Task 3): admin-token login, RAM session store and the
//! `ui_auth` middleware for the whole /v1/ui/* surface.
//!
//! Revocation kills existing sessions AT ONCE (operator decision): the
//! middleware reads the token status on EVERY request against the locally
//! applied config view (`local_admin_tokens`) — not only after TTL.
//! The login check compares `admin_token_hash(id, token)` per id against the
//! register (Task-1 contract); uppercase is normalized BEFORE hashing
//! (controller ruling: one canonical form, the CLI always creates lowercase hex).

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};

use axum::extract::connect_info::ConnectInfo;
use axum::extract::Request;
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{extract::State, middleware, Extension, Json, Router};
use serde::Deserialize;

use crate::http::{random_hex, AppState};

/// Cookie name of the UI session (plan pin).
pub const SESSION_COOKIE: &str = "nodaric_ui_session";
/// CSRF header for UI write routes (everything except GET/HEAD).
pub const UI_HEADER: &str = "x-nodar-ui";
/// Default TTL of a UI session: 12 h (test seam: [`UiSessionStore::with_ttl`]).
pub const SESSION_TTL_MS_DEFAULT: u64 = 43_200_000;

/// Login rate limit (RAM): 10 failures per IP in 60 s -> 60 s lockout.
const LOGIN_FAIL_LIMIT: u32 = 10;
const LOGIN_FAIL_WINDOW_MS: u64 = 60_000;
const LOGIN_BLOCK_MS: u64 = 60_000;
/// Cap of the rate map (Task 10 — bounded memory): the map stays inside
/// this many IPs, even under a flood from many distinct IPs.
const RATE_IP_CAP: usize = 4_096;

/// One UI session: token id + absolute expiry time (epoch ms).
#[derive(Debug, Clone)]
pub struct UiSession {
    pub token_id: String,
    pub expires_ms: u64,
}

/// Cap of the session store (Task 10 — bounded memory): with the sliding
/// refresh, the session with the earliest expiry is the least recently
/// used one — it drops first.
const SESSION_CAP: usize = 10_000;

/// RAM session store (Plan 4, Task 3): session id (32 random bytes as hex)
/// -> session. `Arc<Mutex<HashMap>>` as in the brief; the critical sections
/// are short and never over an await (std mutex is enough). The TTL seam is
/// `with_ttl` — no prod config surface (Plan-3 pattern: tests fill the
/// value directly).
pub struct UiSessionStore {
    sessions: Arc<Mutex<HashMap<String, UiSession>>>,
    ttl_ms: u64,
    cap: usize,
}

impl Default for UiSessionStore {
    fn default() -> Self {
        Self::with_ttl(SESSION_TTL_MS_DEFAULT)
    }
}

impl UiSessionStore {
    /// Store with a different TTL (test seam).
    pub fn with_ttl(ttl_ms: u64) -> Self {
        Self::with_limits(ttl_ms, SESSION_CAP)
    }

    /// Test seam: TTL + store cap.
    pub fn with_limits(ttl_ms: u64, cap: usize) -> Self {
        Self {
            sessions: Arc::new(Mutex::new(HashMap::new())),
            ttl_ms,
            cap,
        }
    }

    pub fn ttl_ms(&self) -> u64 {
        self.ttl_ms
    }

    /// Number of stored sessions (bounded-growth assertion in tests).
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Remove expired sessions — abandoned logins that are never visited
    /// again. [`insert`] (the only creation path) sweeps first; the public
    /// form is the test seam (Task 10).
    pub fn sweep(&self, now_ms: u64) {
        self.lock().retain(|_, s| s.expires_ms > now_ms);
    }

    /// New session for `token_id`; returns the session id (64 lowercase hex).
    /// Bounded (Task 10): expired sessions sweep first, and a full store
    /// drops the least recently used session to make room.
    pub fn insert(&self, token_id: &str, now_ms: u64) -> String {
        self.sweep(now_ms);
        let mut sessions = self.lock();
        if sessions.len() >= self.cap {
            // Full store: drop the session with the earliest expiry —
            // with the sliding refresh, that is the least recently used
            // session. A session in use refreshes on every request, so it
            // carries a late expiry and is the last drop candidate.
            let oldest = sessions
                .iter()
                .min_by_key(|(id, s)| (s.expires_ms, id.as_str()))
                .map(|(id, _)| id.clone());
            if let Some(oldest) = oldest {
                sessions.remove(&oldest);
            }
        }
        let id = random_hex(32);
        let session = UiSession {
            token_id: token_id.to_string(),
            expires_ms: now_ms + self.ttl_ms,
        };
        sessions.insert(id.clone(), session);
        id
    }

    /// Get a valid session: TTL check + sliding refresh (every
    /// authenticated request reloads). Expired sessions are
    /// removed — RAM stays tight.
    pub fn valid_session(&self, id: &str, now_ms: u64) -> Option<UiSession> {
        let mut sessions = self.lock();
        let session = sessions.get(id)?;
        if session.expires_ms <= now_ms {
            sessions.remove(id);
            return None;
        }
        let mut session = session.clone();
        session.expires_ms = now_ms + self.ttl_ms;
        sessions.insert(id.to_string(), session.clone());
        Some(session)
    }

    /// Remove a session (logout or revoke death).
    pub fn remove(&self, id: &str) {
        self.lock().remove(id);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, UiSession>> {
        self.sessions.lock().expect("UiSession-Store")
    }
}

/// Per-IP counter for failed UI logins (RAM): 10 failures in
/// 60 s lock 60 s. Only the IP is stored — never token material.
/// Bounded (Task 10): entries that can no longer matter are swept, and
/// the map stays inside [`RATE_IP_CAP`] IPs.
pub struct UiLoginRates {
    entries: Mutex<HashMap<IpAddr, RateEntry>>,
    cap: usize,
}

#[derive(Debug, Clone, Copy)]
struct RateEntry {
    fails: u32,
    window_start_ms: u64,
    blocked_until_ms: u64,
}

impl Default for UiLoginRates {
    fn default() -> Self {
        Self::with_cap(RATE_IP_CAP)
    }
}

impl UiLoginRates {
    /// Test seam: a different map cap (default [`RATE_IP_CAP`]).
    pub fn with_cap(cap: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            cap,
        }
    }

    /// Number of recorded IPs (bounded-growth assertion in tests).
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Remove entries that can no longer matter: the block is over AND
    /// the failure window has run out. An entry that still blocks or
    /// still sits in its window is never removed — the rate-limit
    /// strength stays exactly the same (Task 10).
    pub fn sweep(&self, now_ms: u64) {
        sweep_expired(&mut self.lock(), now_ms);
    }

    /// Lockout state of the IP (429): `Some(lockout end, epoch ms)` if the IP
    /// is currently locked out, else `None`. The lockout end goes into the warn log
    /// (spec design-plan4: the rate-limit lockout emits a warn log — IP +
    /// lockout end, NEVER token material).
    pub fn blocked(&self, ip: IpAddr, now_ms: u64) -> Option<u64> {
        self.lock()
            .get(&ip)
            .filter(|e| e.blocked_until_ms > now_ms)
            .map(|e| e.blocked_until_ms)
    }

    /// Failure records; the tenth within 60 s locks out for 60 s.
    /// Bounded (Task 10): expired entries sweep first, and a full map
    /// makes room for the new IP.
    pub fn failure(&self, ip: IpAddr, now_ms: u64) {
        let mut entries = self.lock();
        sweep_expired(&mut entries, now_ms);
        if !entries.contains_key(&ip) && entries.len() >= self.cap {
            // Full map: drop the entry whose useful life ends first.
            // Reachable only when more than `cap` distinct IPs are live
            // at once. Trade-off: under such a flood this can evict a
            // blocked entry (lifting its lockout early) or reset a
            // nearly-blocked entry's window — the memory cap wins over
            // lockout persistence here. The TTL sweep above keeps blocked
            // entries for their whole lockout; this cap path does not.
            // Normal rate limiting (fewer than `cap` IPs) is unchanged.
            let oldest = entries
                .iter()
                .min_by_key(|(other, e)| (e.blocked_until_ms.max(e.window_start_ms), *other))
                .map(|(other, _)| *other);
            if let Some(oldest) = oldest {
                entries.remove(&oldest);
            }
        }
        let entry = entries.entry(ip).or_insert(RateEntry {
            fails: 0,
            window_start_ms: now_ms,
            blocked_until_ms: 0,
        });
        // saturating_sub: system time can be reset via NTP — no
        // debug panic; the window keeps running (fail-closed).
        if now_ms.saturating_sub(entry.window_start_ms) > LOGIN_FAIL_WINDOW_MS {
            entry.fails = 0;
            entry.window_start_ms = now_ms;
        }
        entry.fails += 1;
        if entry.fails >= LOGIN_FAIL_LIMIT {
            entry.blocked_until_ms = now_ms + LOGIN_BLOCK_MS;
            entry.fails = 0;
        }
    }

    /// Success resets the counter.
    pub fn success(&self, ip: IpAddr) {
        self.lock().remove(&ip);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<IpAddr, RateEntry>> {
        self.entries.lock().expect("UiLoginRates")
    }
}

/// An entry expires once 60 s passed its last useful moment (block end or
/// window start — whichever is later). From that point any new failure
/// would reset the window anyway, so removing the entry changes no
/// rate-limit behavior. The strict `>` matches the window reset in
/// `failure`; `saturating_sub` keeps entries on a clock rewind (NTP,
/// fail-closed).
fn sweep_expired(entries: &mut HashMap<IpAddr, RateEntry>, now_ms: u64) {
    entries.retain(|_, e| {
        let last = e.blocked_until_ms.max(e.window_start_ms);
        now_ms.saturating_sub(last) <= LOGIN_FAIL_WINDOW_MS
    });
}

/// Authenticated UI context — inserted by [`ui_auth`] (pattern
/// `AuthUser` in nodaric-s3). Tasks 4-6 pull it via `Extension` — whoever
/// does not need it, ignores it.
#[derive(Debug, Clone)]
pub struct UiAdmin {
    pub session_id: String,
    pub token_id: String,
}

/// UI's own error shape (NOT S3-XML): `{"error": …, "code": …}`.
fn ui_error(status: StatusCode, code: &str, error: &str) -> Response {
    (
        status,
        Json(serde_json::json!({"error": error, "code": code})),
    )
        .into_response()
}

/// Without the `[raft]` layer there is no token register — the whole UI surface is
/// not servable (plan constraint: /v1/ui/* -> 503).
fn ui_unavailable() -> Response {
    ui_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "UI needs a node with configured [raft]",
    )
}

/// Generic 401 — without a hint WHY (no enumeration).
fn ui_unauthorized() -> Response {
    ui_error(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "session missing or expired",
    )
}

/// Body of `POST /v1/ui/login`: the plaintext of the admin token.
#[derive(Debug, Deserialize)]
pub struct UiLoginRequest {
    pub token: String,
}

/// POST /v1/ui/login — check the token against the locally applied register
/// (non-revoked, `admin_token_hash(id, token)` comparison per id, Task-1-
/// contract). Wrong token: generic 401 + per-IP counter. Uppercase
/// is normalized BEFORE hashing (controller ruling).
async fn login(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<UiLoginRequest>,
) -> Response {
    let now_ms = nodaric_data::rebuild::now_ms();
    let ip = addr.ip();
    if let Some(blocked_until_ms) = state.ui_login_rates.blocked(ip, now_ms) {
        // spec design-plan4:94 — the lockout emits a warn log: IP +
        // lockout end; the counter never holds token material.
        tracing::warn!(
            ip = %ip,
            blocked_until_ms,
            "UI login: rate-limit lockout active (429)"
        );
        return ui_error(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "too many failed logins — please wait a moment",
        );
    }
    // The middleware already filtered the 503 without [raft]; this
    // safeguard costs two lines and closes every panic path.
    let Some(view) = state.raft.as_ref() else {
        return ui_unavailable();
    };
    let token = req.token.to_lowercase();
    let records = view.role.local_admin_tokens().await;
    let matched = records.iter().find(|(id, rec)| {
        !rec.revoked
            && constant_time_eq(
                nodaric_config::admin_token_hash(id, &token).as_bytes(),
                rec.token_hash.as_bytes(),
            )
    });
    let Some((token_id, _)) = matched else {
        state.ui_login_rates.failure(ip, now_ms);
        return ui_error(StatusCode::UNAUTHORIZED, "unauthorized", "access denied");
    };
    state.ui_login_rates.success(ip);
    let session_id = state.ui_sessions.insert(token_id, now_ms);
    (
        StatusCode::OK,
        [(header::SET_COOKIE, session_cookie(&session_id, None))],
        Json(serde_json::json!({})),
    )
        .into_response()
}

/// POST /v1/ui/logout — delete session + cut cookie. Auth and
/// CSRF header was already checked by the middleware.
async fn logout(
    State(state): State<Arc<AppState>>,
    Extension(admin): Extension<UiAdmin>,
) -> Response {
    state.ui_sessions.remove(&admin.session_id);
    (
        StatusCode::NO_CONTENT,
        [(header::SET_COOKIE, session_cookie("", Some(0)))],
    )
        .into_response()
}

/// Login/logout as Router<Arc<AppState>> — [`crate::ui::ui_router`] merges
/// later sub-routes (Tasks 4-6) BEFORE the auth layer.
pub fn login_logout() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v1/ui/login", post(login))
        .route("/v1/ui/logout", post(logout))
}

/// UI auth middleware (pattern `sigv4_auth` in nodaric-s3): without `[raft]` 503
/// on ALL /v1/ui/* paths (including login); except login:
/// cookie -> session (TTL + sliding refresh) -> token status against the
/// current local register view on EVERY request (immediate death) -> for
/// non-GET/HEAD the CSRF header `x-nodar-ui: 1`. Success inserts the
/// [`UiAdmin`] context as extension.
pub async fn ui_auth(
    State(state): State<Arc<AppState>>,
    mut req: Request,
    next: middleware::Next,
) -> Response {
    let Some(view) = state.raft.as_ref() else {
        return ui_unavailable();
    };
    if req.uri().path() == "/v1/ui/login" {
        return next.run(req).await;
    }
    let now_ms = nodaric_data::rebuild::now_ms();
    let Some(session_id) = cookie_session_id(req.headers()) else {
        return ui_unauthorized();
    };
    let Some(session) = state.ui_sessions.valid_session(&session_id, now_ms) else {
        return ui_unauthorized();
    };
    // Immediate death: token status on EVERY request against the locally
    // applied view (operator decision) — revoked kills the session.
    let records = view.role.local_admin_tokens().await;
    let alive = records
        .get(&session.token_id)
        .is_some_and(|rec| !rec.revoked);
    if !alive {
        state.ui_sessions.remove(&session_id);
        return ui_error(StatusCode::UNAUTHORIZED, "unauthorized", "access denied");
    }
    // CSRF: write routes (everything except GET/HEAD) require the UI header —
    // the handler is never reached without it.
    if !matches!(*req.method(), Method::GET | Method::HEAD)
        && req.headers().get(UI_HEADER).and_then(|v| v.to_str().ok()) != Some("1")
    {
        return ui_error(
            StatusCode::BAD_REQUEST,
            "csrf_guard",
            "write routes require the header x-nodar-ui: 1",
        );
    }
    req.extensions_mut().insert(UiAdmin {
        session_id,
        token_id: session.token_id,
    });
    next.run(req).await
}

/// Get the `nodaric_ui_session` value from the cookie header (multiple
/// cookies can occur). Foreign values fall through the
/// Store lookup — no own form validation needed.
fn cookie_session_id(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';').find_map(|pair| {
        let (name, value) = pair.trim().split_once('=')?;
        (name.trim() == SESSION_COOKIE).then(|| value.trim().to_string())
    })
}

/// Set-Cookie value: HttpOnly + SameSite=Strict + Path=/ (Plan-Pins);
/// `max_age_s` sets Max-Age (logout: 0 cuts the cookie).
fn session_cookie(value: &str, max_age_s: Option<u64>) -> HeaderValue {
    let mut header = format!("{SESSION_COOKIE}={value}; HttpOnly; SameSite=Strict; Path=/");
    if let Some(age) = max_age_s {
        header.push_str(&format!("; Max-Age={age}"));
    }
    HeaderValue::from_str(&header).expect("cookie header is pure ASCII")
}

/// Comparison without early exit on the first deviation (house pattern like in
/// nodaric-data/nodaric-raftbase): hash comparison without timing leak.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// TTL seam (Plan-3 pattern: tests fill the value directly — no prod
    /// config surface): mini TTL expires, sliding refresh keeps it alive.
    #[test]
    fn session_ttl_seam_expires() {
        let store = UiSessionStore::with_ttl(100);
        assert_eq!(store.ttl_ms(), 100);
        let id = store.insert("tok1", 1_000);
        assert_eq!(id.len(), 64, "session id = 32 random bytes as hex");
        assert!(store.valid_session(&id, 1_050).is_some());
        // Sliding refresh: the request at 1_090 reloads to 1_190 forward.
        assert!(store.valid_session(&id, 1_090).is_some());
        // After expiry the session drops out — and is removed (RAM stays
        // tight): the old time no longer finds it.
        assert!(store.valid_session(&id, 1_200).is_none());
        assert!(store.valid_session(&id, 1_000).is_none());
        // Unknown id: never valid.
        assert!(store.valid_session("new-id", 1_000).is_none());
        // Prod-Default = 12 h.
        assert_eq!(UiSessionStore::default().ttl_ms(), SESSION_TTL_MS_DEFAULT);
    }

    /// Rate-limit logic (RAM): 10 failures in 60 s lock 60 s; a
    /// success resets; outside the window does not count.
    #[test]
    fn login_rates_lock_after_ten_failures() {
        let rates = UiLoginRates::default();
        let ip = "127.0.0.1".parse::<IpAddr>().unwrap();
        for i in 0..10u64 {
            assert!(rates.blocked(ip, 1_000 + i).is_none());
            rates.failure(ip, 1_000 + i);
        }
        // Tenth failure (at 1_009) locks until 61_009.
        assert_eq!(rates.blocked(ip, 1_000), Some(1_009 + LOGIN_BLOCK_MS));
        assert!(rates.blocked(ip, 1_009 + LOGIN_BLOCK_MS + 1).is_none());
        // Success resets.
        rates.success(ip);
        assert!(rates.blocked(ip, 0).is_none());
        // New window: 9 failures + one outside 60 s do not lock out.
        for i in 0..9u64 {
            rates.failure(ip, 10_000 + i);
        }
        rates.failure(ip, 10_000 + LOGIN_FAIL_WINDOW_MS + 1);
        assert!(rates.blocked(ip, 0).is_none());
    }

    /// Cookie-Parser + Set-Cookie-Flags (Plan-Pins).
    #[test]
    fn cookie_finding_and_set_cookie_flags() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("other=x; nodaric_ui_session=abc123"),
        );
        assert_eq!(cookie_session_id(&headers).as_deref(), Some("abc123"));
        assert!(cookie_session_id(&HeaderMap::new()).is_none());

        let cookie = session_cookie("abc", None);
        let text = cookie.to_str().unwrap();
        assert!(text.starts_with("nodaric_ui_session=abc;"));
        assert!(text.contains("HttpOnly"));
        assert!(text.contains("SameSite=Strict"));
        assert!(text.contains("Path=/"));
        assert!(!text.contains("Max-Age"));
        let cleared = session_cookie("", Some(0));
        assert!(cleared.to_str().unwrap().contains("Max-Age=0"));
    }

    /// Bounded growth (Task 10): rate-map entries drop once they can no
    /// longer matter (block over + window run out). An entry that still
    /// blocks or still sits in its window is never dropped — the
    /// rate-limit strength stays exactly the same.
    #[test]
    fn rate_map_evicted_after_ttl() {
        let rates = UiLoginRates::default();
        let ip_a: IpAddr = "10.0.0.1".parse().unwrap();
        let ip_b: IpAddr = "10.0.0.2".parse().unwrap();
        rates.failure(ip_a, 1_000);
        rates.failure(ip_b, 1_000);
        assert_eq!(rates.len(), 2);
        // At the window edge the entry still counts (a failure at this
        // moment would continue the window).
        rates.sweep(1_000 + LOGIN_FAIL_WINDOW_MS);
        assert_eq!(rates.len(), 2, "window not run out — entry kept");
        // One ms past the window: both entries are gone.
        rates.sweep(1_000 + LOGIN_FAIL_WINDOW_MS + 1);
        assert_eq!(rates.len(), 0, "entries evicted after the TTL");
    }

    /// A blocked entry survives while the block is active — eviction
    /// never lifts a lockout early.
    #[test]
    fn rate_map_keeps_active_block() {
        let rates = UiLoginRates::default();
        let ip: IpAddr = "10.0.0.9".parse().unwrap();
        for i in 0..10u64 {
            rates.failure(ip, 1_000 + i);
        }
        // Blocked until 61_009; a sweep during the block keeps the entry.
        rates.sweep(61_008);
        assert_eq!(rates.blocked(ip, 61_008), Some(1_009 + LOGIN_BLOCK_MS));
        assert_eq!(rates.len(), 1);
        // Past block end + window: the entry drops (the block is over
        // anyway).
        rates.sweep(61_009 + LOGIN_FAIL_WINDOW_MS + 1);
        assert_eq!(rates.len(), 0);
        assert!(rates
            .blocked(ip, 61_009 + LOGIN_FAIL_WINDOW_MS + 1)
            .is_none());
    }

    /// Bounded growth (Task 10): a flood of distinct IPs stays inside the
    /// cap; a fresh IP keeps the full rate-limit strength (10 failures ->
    /// lockout).
    #[test]
    fn rate_map_cap_bounds_growth() {
        let rates = UiLoginRates::with_cap(8);
        for i in 0..20u64 {
            let ip: IpAddr = format!("10.1.0.{i}").parse().unwrap();
            rates.failure(ip, 1_000);
        }
        assert_eq!(rates.len(), 8, "map stays inside the cap under a flood");
        let ip: IpAddr = "10.2.0.1".parse().unwrap();
        for i in 0..10u64 {
            assert!(rates.blocked(ip, 1_000 + i).is_none());
            rates.failure(ip, 1_000 + i);
        }
        assert_eq!(rates.blocked(ip, 1_000), Some(1_009 + LOGIN_BLOCK_MS));
        assert_eq!(rates.len(), 8, "still inside the cap");
    }

    /// Bounded growth (Task 10): abandoned sessions (never visited again)
    /// are swept; the sliding refresh keeps a session in use; `insert`
    /// sweeps first.
    #[test]
    fn abandoned_sessions_swept() {
        let store = UiSessionStore::with_ttl(100);
        let a = store.insert("tok", 0); // expires at 100
        let b = store.insert("tok", 50); // expires at 150
        assert_eq!(store.len(), 2);
        // B is used at 120 — the refresh moves its expiry forward.
        assert!(store.valid_session(&b, 120).is_some()); // expires -> 220
                                                         // Sweep at 160: A is expired (abandoned), B is alive.
        store.sweep(160);
        assert_eq!(store.len(), 1, "abandoned session swept");
        assert!(store.valid_session(&a, 160).is_none());
        assert!(store.valid_session(&b, 160).is_some());
        // insert sweeps first: at 2_000 B is expired too — only the new
        // session stays.
        let c = store.insert("tok", 2_000);
        assert_eq!(store.len(), 1, "insert sweeps expired sessions");
        assert!(store.valid_session(&b, 2_000).is_none());
        assert!(store.valid_session(&c, 2_000).is_some());
    }

    /// Bounded growth (Task 10): the store stays inside the cap; the
    /// session with the earliest expiry (the least recently used one,
    /// because of the sliding refresh) drops first.
    #[test]
    fn session_cap_bounds_growth() {
        let store = UiSessionStore::with_limits(100, 3);
        let a = store.insert("tok", 0); // expires at 100
        let _b = store.insert("tok", 10); // expires at 110
        let _c = store.insert("tok", 20); // expires at 120
        assert_eq!(store.len(), 3);
        let d = store.insert("tok", 30); // cap pressure: A (100) drops
        assert_eq!(store.len(), 3, "store stays inside the cap");
        assert!(
            store.valid_session(&a, 30).is_none(),
            "least recently used dropped"
        );
        assert!(store.valid_session(&d, 30).is_some());
    }
}
