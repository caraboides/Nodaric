//! UI-Auth (Plan 4, Task 3): Admin-Token-Login, RAM-Session-Store und die
//! `ui_auth`-Middleware fuer die gesamte /v1/ui/*-Flaeche.
//!
//! Revocation tötet bestehende Sessions SOFORT (Betreiber-Entscheid): die
//! Middleware liest den Token-Status bei JEDEM Request gegen die lokal
//! angewandte Config-Sicht (`local_admin_tokens`) — nicht erst nach TTL.
//! Der Login-Check vergleicht `admin_token_hash(id, token)` pro id gegen das
//! Register (Task-1-Vertrag); Uppercase wird VOR dem Hash normalisiert
//! (Controller-Ruling: eine kanonische Form, die CLI erzeugt immer Klein-Hex).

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

/// Cookie-Name der UI-Session (Plan-Pin).
pub const SESSION_COOKIE: &str = "nodaric_ui_session";
/// CSRF-Header fuer UI-Schreib-Routen (alles ausser GET/HEAD).
pub const UI_HEADER: &str = "x-nodar-ui";
/// Default-TTL einer UI-Session: 12 h (Test-Seam: [`UiSessionStore::with_ttl`]).
pub const SESSION_TTL_MS_DEFAULT: u64 = 43_200_000;

/// Rate-Limit des Logins (RAM): 10 Fehlschläge je IP in 60 s -> 60 s Sperre.
const LOGIN_FAIL_LIMIT: u32 = 10;
const LOGIN_FAIL_WINDOW_MS: u64 = 60_000;
const LOGIN_BLOCK_MS: u64 = 60_000;

/// Eine UI-Session: Token-id + absolute Ablaufzeit (Epoch-ms).
#[derive(Debug, Clone)]
pub struct UiSession {
    pub token_id: String,
    pub expires_ms: u64,
}

/// RAM-Session-Store (Plan 4, Task 3): Session-ID (32 Zufalls-Bytes als Hex)
/// -> Session. `Arc<Mutex<HashMap>>` wie im Brief; die kritischen Sektionen
/// sind kurz und nie ueber einem Await (std-Mutex reicht). Der TTL-Seam ist
/// `with_ttl` — keine Prod-Config-Flaeche (Plan-3-Muster: Tests fuellen den
/// Wert direkt).
pub struct UiSessionStore {
    sessions: Arc<Mutex<HashMap<String, UiSession>>>,
    ttl_ms: u64,
}

impl Default for UiSessionStore {
    fn default() -> Self {
        Self::with_ttl(SESSION_TTL_MS_DEFAULT)
    }
}

impl UiSessionStore {
    /// Store mit abweichender TTL (Test-Seam).
    pub fn with_ttl(ttl_ms: u64) -> Self {
        Self {
            sessions: Arc::new(Mutex::new(HashMap::new())),
            ttl_ms,
        }
    }

    pub fn ttl_ms(&self) -> u64 {
        self.ttl_ms
    }

    /// Neue Session fuer `token_id`; liefert die Session-ID (64 Klein-Hex).
    pub fn insert(&self, token_id: &str, now_ms: u64) -> String {
        let id = random_hex(32);
        let session = UiSession {
            token_id: token_id.to_string(),
            expires_ms: now_ms + self.ttl_ms,
        };
        self.lock().insert(id.clone(), session);
        id
    }

    /// Gueltige Session holen: TTL-Pruefung + gleitender Refresh (jeder
    /// authentifizierte Request laedt ab). Abgelaufene Sessions werden
    /// entfernt — der RAM bleibt knapp.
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

    /// Session entfernen (Logout oder Revocierungs-Tod).
    pub fn remove(&self, id: &str) {
        self.lock().remove(id);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, UiSession>> {
        self.sessions.lock().expect("UiSession-Store")
    }
}

/// Pro-IP-Zaehler fuer fehlgeschlagene UI-Logins (RAM): 10 Fehlschläge in
/// 60 s sperren 60 s. Gespeichert wird NUR die IP — nie Token-Material.
#[derive(Default)]
pub struct UiLoginRates {
    entries: Mutex<HashMap<IpAddr, RateEntry>>,
}

#[derive(Debug, Clone, Copy)]
struct RateEntry {
    fails: u32,
    window_start_ms: u64,
    blocked_until_ms: u64,
}

impl UiLoginRates {
    /// Sperre-Zustand der IP (429): `Some(Sperre-Ende, Epoch-ms)`, wenn die IP
    /// gerade gesperrt ist, sonst `None`. Das Sperre-Ende geht ins Warn-Log
    /// (Spec design-plan4: die Rate-Limit-Sperre emittiert ein Warn-Log — IP +
    /// Sperre-Ende, NIE Token-Material).
    pub fn blocked(&self, ip: IpAddr, now_ms: u64) -> Option<u64> {
        self.lock()
            .get(&ip)
            .filter(|e| e.blocked_until_ms > now_ms)
            .map(|e| e.blocked_until_ms)
    }

    /// Fehlschlag records; der zehnte innerhalb von 60 s sperrt fuer 60 s.
    pub fn failure(&self, ip: IpAddr, now_ms: u64) {
        let mut entries = self.lock();
        let entry = entries.entry(ip).or_insert(RateEntry {
            fails: 0,
            window_start_ms: now_ms,
            blocked_until_ms: 0,
        });
        // saturating_sub: Systemzeit kann per NTP zuruecksetzen — kein
        // Debug-Panic; das Fenster laeuft (fail-closed) weiter.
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

    /// Erfolg setzt den Zaehler zurueck.
    pub fn success(&self, ip: IpAddr) {
        self.lock().remove(&ip);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<IpAddr, RateEntry>> {
        self.entries.lock().expect("UiLoginRates")
    }
}

/// Authentifizierter UI-Kontext — von [`ui_auth`] eingesteckt (Muster
/// `AuthUser` in nodaric-s3). Tasks 4-6 ziehen ihn per `Extension` — wer ihn
/// nicht braucht, ignoriert ihn.
#[derive(Debug, Clone)]
pub struct UiAdmin {
    pub session_id: String,
    pub token_id: String,
}

/// UI-eigene Fehlerform (NICHT S3-XML): `{"error": …, "code": …}`.
fn ui_error(status: StatusCode, code: &str, error: &str) -> Response {
    (
        status,
        Json(serde_json::json!({"error": error, "code": code})),
    )
        .into_response()
}

/// Ohne `[raft]`-Ebene gibt es kein Token-Register — die ganze UI-Flaeche ist
/// nicht bedienbar (Plan-Constraint: /v1/ui/* -> 503).
fn ui_unavailable() -> Response {
    ui_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "UI braucht einen Knoten mit konfiguriertem [raft]",
    )
}

/// Generisches 401 — ohne Hinweis darauf, WARUM (keine Enumeration).
fn ui_unauthorized() -> Response {
    ui_error(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "Sitzung fehlt oder ist abgelaufen",
    )
}

/// Body von `POST /v1/ui/login`: der Klartext des Admin-Tokens.
#[derive(Debug, Deserialize)]
pub struct UiLoginRequest {
    pub token: String,
}

/// POST /v1/ui/login — Token gegen das lokal angewandte Register pruefen
/// (non-revoked, `admin_token_hash(id, token)`-Vergleich pro id, Task-1-
/// Vertrag). Falscher Token: generisches 401 + Pro-IP-Zaehler. Uppercase
/// wird VOR dem Hash normalisiert (Controller-Ruling).
async fn login(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<UiLoginRequest>,
) -> Response {
    let now_ms = nodaric_data::rebuild::now_ms();
    let ip = addr.ip();
    if let Some(blocked_until_ms) = state.ui_login_rates.blocked(ip, now_ms) {
        // Spec design-plan4:94 — die Sperre emittiert ein Warn-Log: IP +
        // Sperre-Ende; der Zaehler haelt nie Token-Material.
        tracing::warn!(
            ip = %ip,
            blocked_until_ms,
            "UI-Login: Rate-Limit-Sperre aktiv (429)"
        );
        return ui_error(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "zu viele fehlgeschlagene Logins — bitte kurz warten",
        );
    }
    // Die Middleware hat das 503 ohne [raft] schon gefiltert; diese
    // Absicherung kostet zwei Zeilen und schliesst jeden Panic-Pfad.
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
        return ui_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "Zugriff verweigert",
        );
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

/// POST /v1/ui/logout — Session loeschen + Cookie kappen. Auth und
/// CSRF-Header hat die Middleware schon geprueft.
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

/// Login/Logout als Router<Arc<AppState>> — [`crate::ui::ui_router`] mergt
/// spatere Sub-Routen (Tasks 4-6) VOR dem Auth-Layer.
pub fn login_logout() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v1/ui/login", post(login))
        .route("/v1/ui/logout", post(logout))
}

/// UI-Auth-Middleware (Muster `sigv4_auth` in nodaric-s3): ohne `[raft]` 503
/// auf ALLEN /v1/ui/*-Pfaden (einschliesslich Login); ausser Login:
/// Cookie -> Session (TTL + gleitender Refresh) -> Token-Status gegen die
/// aktuelle lokale Register-Sicht bei JEDEM Request (sofortiger Tod) -> fuer
/// Nicht-GET/HEAD der CSRF-Header `x-nodar-ui: 1`. Erfolg steckt den
/// [`UiAdmin`]-Kontext als Extension.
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
    // Sofortiger Tod: Token-Status bei JEDEM Request gegen die lokal
    // angewandte Sicht (Betreiber-Entscheid) — revoked tötet die Session.
    let records = view.role.local_admin_tokens().await;
    let alive = records
        .get(&session.token_id)
        .is_some_and(|rec| !rec.revoked);
    if !alive {
        state.ui_sessions.remove(&session_id);
        return ui_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "Zugriff verweigert",
        );
    }
    // CSRF: Schreib-Routen (alles ausser GET/HEAD) verlangen den UI-Header —
    // der Handler wird ohne ihn nie erreicht.
    if !matches!(*req.method(), Method::GET | Method::HEAD)
        && req.headers().get(UI_HEADER).and_then(|v| v.to_str().ok()) != Some("1")
    {
        return ui_error(
            StatusCode::BAD_REQUEST,
            "csrf_guard",
            "Schreib-Routen verlangen den Header x-nodar-ui: 1",
        );
    }
    req.extensions_mut().insert(UiAdmin {
        session_id,
        token_id: session.token_id,
    });
    next.run(req).await
}

/// Den `nodaric_ui_session`-Wert aus dem Cookie-Header holen (mehrere
/// Cookies koennen vorkommen). Fremde Werte fallen ohnehin durch die
/// Store-Suche — keine eigene Form-Validierung noetig.
fn cookie_session_id(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    raw.split(';').find_map(|pair| {
        let (name, value) = pair.trim().split_once('=')?;
        (name.trim() == SESSION_COOKIE).then(|| value.trim().to_string())
    })
}

/// Set-Cookie-Wert: HttpOnly + SameSite=Strict + Path=/ (Plan-Pins);
/// `max_age_s` setzt Max-Age (Logout: 0 kapt das Cookie).
fn session_cookie(value: &str, max_age_s: Option<u64>) -> HeaderValue {
    let mut header = format!("{SESSION_COOKIE}={value}; HttpOnly; SameSite=Strict; Path=/");
    if let Some(age) = max_age_s {
        header.push_str(&format!("; Max-Age={age}"));
    }
    HeaderValue::from_str(&header).expect("Cookie-Header ist reines ASCII")
}

/// Vergleich ohne Early-Exit auf die erste Abweichung (Haus-Muster wie in
/// nodaric-data/nodaric-raftbase): Hash-Vergleich ohne Timing-Leck.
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

    /// TTL-Seam (Plan-3-Muster: Tests fuellen den Wert direkt — keine Prod-
    /// Config-Flaeche): Mini-TTL laeuft ab, gleitender Refresh haelt lebendig.
    #[test]
    fn session_ttl_seam_laesst_ablaufen() {
        let store = UiSessionStore::with_ttl(100);
        assert_eq!(store.ttl_ms(), 100);
        let id = store.insert("tok1", 1_000);
        assert_eq!(id.len(), 64, "Session-ID = 32 Zufalls-Bytes als Hex");
        assert!(store.valid_session(&id, 1_050).is_some());
        // Gleitender Refresh: der Request bei 1_090 laedt auf 1_190 nach vorn.
        assert!(store.valid_session(&id, 1_090).is_some());
        // Nach Ablauf faellt die Session raus — und ist entfernt (RAM bleibt
        // knapp): der alte Zeitpunkt findet sie nicht mehr.
        assert!(store.valid_session(&id, 1_200).is_none());
        assert!(store.valid_session(&id, 1_000).is_none());
        // Unbekannte ID: nie gueltig.
        assert!(store.valid_session("neue-id", 1_000).is_none());
        // Prod-Default = 12 h.
        assert_eq!(UiSessionStore::default().ttl_ms(), SESSION_TTL_MS_DEFAULT);
    }

    /// Rate-Limit-Logik (RAM): 10 Fehlschläge in 60 s sperren 60 s; ein
    /// Erfolg setzt zurueck; ausserhalb des Fensters zaehlt nicht.
    #[test]
    fn login_rates_sperren_nach_zehn_fehlschlaegen() {
        let rates = UiLoginRates::default();
        let ip = "127.0.0.1".parse::<IpAddr>().unwrap();
        for i in 0..10u64 {
            assert!(rates.blocked(ip, 1_000 + i).is_none());
            rates.failure(ip, 1_000 + i);
        }
        // Zehnter Fehlschlag (bei 1_009) sperrt bis 61_009.
        assert_eq!(rates.blocked(ip, 1_000), Some(1_009 + LOGIN_BLOCK_MS));
        assert!(rates.blocked(ip, 1_009 + LOGIN_BLOCK_MS + 1).is_none());
        // Erfolg setzt zurueck.
        rates.success(ip);
        assert!(rates.blocked(ip, 0).is_none());
        // Neues Fenster: 9 Fehlschläge + einer ausserhalb von 60 s sperren nicht.
        for i in 0..9u64 {
            rates.failure(ip, 10_000 + i);
        }
        rates.failure(ip, 10_000 + LOGIN_FAIL_WINDOW_MS + 1);
        assert!(rates.blocked(ip, 0).is_none());
    }

    /// Cookie-Parser + Set-Cookie-Flags (Plan-Pins).
    #[test]
    fn cookie_findung_und_set_cookie_flags() {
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
}
