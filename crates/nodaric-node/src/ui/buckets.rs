//! UI-Bucket-Routen (Plan 4, Task 4): Liste, Anlegen, Aendern (Faktor/Owner),
//! Loeschen (nur leer) und die dry_run-Zaehlung — gemergt in
//! [`crate::ui::ui_router`] VOR dem Auth-Layer (Task-3-Vertrag: Auth +
//! sofortiger Tod + CSRF-Header + `Extension<UiAdmin>` guaranteed; diese
//! Routen enthalten keine eigene Auth-Logik).
//!
//! Schreib-Routen folgen dem Forward-once-Muster der S3-Bucket-Routen
//! (`http.rs`, `forward_bucket_write`-Region): auf dem Config-Leader direkt
//! committen, auf dem Follower genau einmal an die G1-Admin-Route des
//! Leaders weiterleiten — ein Versuch, kein Retry-Loop; toter/unbekannter
//! Leader ist ein wiederholbarer 503 (`forward_failed`).
//!
//! Fehlerform UI-eigen (nicht S3-XML): `{"error": …, "code": …}`. Codes:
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

use crate::http::{leader_addr, now_epoch_secs};

// UI-eigene Stabile Codes (die Config-Codes invalid_factor/invalid_owner/
// not_found/already_exists/invalid kommen 1:1 aus der SM bzw. dem
// Forward-Body der G1-Route).
const CODE_INVALID: &str = "invalid";
const CODE_ALREADY_EXISTS: &str = "already_exists";
const CODE_NOT_FOUND: &str = "not_found";
const CODE_BUCKET_NOT_EMPTY: &str = "bucket_not_empty";
const CODE_FORWARD_FAILED: &str = "forward_failed";
const CODE_UNAVAILABLE: &str = "unavailable";
const CODE_INTERNAL: &str = "internal";

/// Owner-Konstante fuer UI-Anlagen (Spec-Call): die UI-Admin-Flaeche hat
/// keinen Benutzer-Kontext — kein S3-Access-Key, der Token-Kontext der
/// Middleware (`UiAdmin.token_id`) bleibt dafuer reserviert.
const UI_OWNER: &str = "admin";

/// Seite der dry_run-Zaehlung (Objekt-Register-Zeilen je Leader-Rundlauf).
const DRY_RUN_PAGE: usize = 1000;

// ---------------------------------------------------------------------------
// Routen
// ---------------------------------------------------------------------------

/// Die UI-Bucket-Routen als `Router<Arc<AppState>>` — [`crate::ui::ui_router`]
/// mergt sie VOR dem Auth-Layer.
pub fn ui_routes() -> Router<Arc<crate::http::AppState>> {
    Router::new()
        .route("/v1/ui/buckets", get(bucket_list).post(bucket_create))
        .route(
            "/v1/ui/buckets/{name}",
            patch(bucket_patch).delete(bucket_delete),
        )
}

/// Body von `POST /v1/ui/buckets`: Bucket-Name; Faktor optional (Default 3,
/// validiert in der SM gegen das committete Mitgliederregister).
#[derive(Debug, Deserialize)]
pub(crate) struct BucketCreateRequest {
    pub name: String,
    #[serde(default)]
    pub factor: Option<u16>,
}

/// Body von `PATCH /v1/ui/buckets/{name}`: Faktor und/oder Owner; beide
/// optional, mindestens eins.
#[derive(Debug, Deserialize)]
pub(crate) struct BucketPatchRequest {
    #[serde(default)]
    pub factor: Option<u16>,
    #[serde(default)]
    pub owner: Option<String>,
}

/// GET /v1/ui/buckets — lokal angewandte Config-Sicht (authoritative auf dem
/// Leader, Lag ≤ 2 s auf Followern — wie beim S3-User-List):
/// `[{name, factor, owner, created_at_ms}]`.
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
                // Das Register traegt EPOCH-SEKUNDEN (daran haengt die
                // S3-CreationDate-Formatierung, iso8601 in nodaric-s3); der
                // UI-Vertrag nennt created_at_ms — ehrliche Umrechnung, alle
                // Schreiber (G1/S3/UI) schreiben Sekunden.
                "created_at_ms": b.created_at.saturating_mul(1000),
            })
        })
        .collect();
    (StatusCode::OK, Json(serde_json::Value::Array(list))).into_response()
}

/// POST /v1/ui/buckets — 201 `{name, factor, owner:"admin"}`; Duplikat ->
/// 409 `already_exists`; leerer Name -> 400 `invalid`. Der Faktor wird in
/// der SM gegen das committete Mitgliederregister validiert (>= 3, <=
/// Daten-Mitglieder) — Ablehnung 400 `invalid_factor`.
async fn bucket_create(
    State(state): State<Arc<crate::http::AppState>>,
    Json(req): Json<BucketCreateRequest>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if req.name.is_empty() {
        return ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "name fehlt");
    }
    let factor = req.factor.unwrap_or(nodaric_config::DEFAULT_BUCKET_FACTOR);
    let owner = UI_OWNER.to_string();
    // Register-Einheit: Sekunden (wie G1-Create und S3-CreateBucket).
    let created_at = now_epoch_secs();
    let name = req.name;
    match run_bucket_write(
        &plane,
        nodaric_config::ConfigCmd::AddBucketWithFactor {
            name: name.clone(),
            owner: owner.clone(),
            created_at,
            factor,
        },
        reqwest::Method::POST,
        "/v1/config/buckets".to_string(),
        Some(serde_json::json!({"name": name, "owner": owner, "factor": factor})),
    )
    .await
    {
        Ok(()) => (
            StatusCode::CREATED,
            Json(serde_json::json!({"name": name, "factor": factor, "owner": owner})),
        )
            .into_response(),
        Err(r) => r,
    }
}

/// PATCH /v1/ui/buckets/{name} — Faktor und/oder Owner aendern; 204;
/// unbekanntes Bucket -> 404 `not_found`; leeres Body -> 400 `invalid`.
///
/// Beide Felder werden NACHEINANDER committet (Faktor zuerst): Faellt der
/// zweite Teil ab (z. B. Race um das Bucket), bleibt der erste angewandt —
/// der Client sieht den Code des abgelehnten Teils. Ein leerer Owner wird
/// FRUEH abgefangen, damit die haeufigste Teil-Anwendung (Faktor ja, Owner
/// leer) gar nicht erst entsteht.
async fn bucket_patch(
    State(state): State<Arc<crate::http::AppState>>,
    Path(name): Path<String>,
    Json(req): Json<BucketPatchRequest>,
) -> Response {
    let Some(plane) = plane(&state) else {
        return ui_unavailable();
    };
    if req.factor.is_none() && req.owner.is_none() {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "weder factor noch owner angegeben",
        );
    }
    if req.owner.as_deref() == Some("") {
        return ui_error(
            StatusCode::BAD_REQUEST,
            "invalid_owner",
            "owner darf nicht leer sein",
        );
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
    StatusCode::NO_CONTENT.into_response()
}

/// DELETE /v1/ui/buckets/{name} — 204, nur wenn leer; nicht leer -> 409
/// `bucket_not_empty` (Leere-Regel, Ledger H-a); unbekannt -> 404
/// `not_found`. `?dry_run=true` (strikt) zaehlt die Objekte, ohne zu
/// loeschen: 200 `{count}`; unbekanntes Bucket -> 404.
/// `?recursive=true` (strikt, Task 6) startet den rekursiven Loesch-Job:
/// 202 `{job_id, total_keys}`. Beide Parameter gleichzeitig: dry_run geht
/// vor (eine trockene Vorlage startet nie einen Job).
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
    // Leer-Check VOR RemoveBucket — dieselbe Mechanik wie der S3-
    // DeleteBucket-Pfad (http.rs `delete_bucket`, Ledger H-a): Objektregister-
    // Praefix `bucket\0`, Scan ueber ALLE schneidenden Shards (nach einem
    // Auto-Split spannt die Bucket-Range mehrere Meta-Shards), limit=1 pro
    // Shard genuegt fuer die Ja/Nein-Frage. Shard nicht lokal repliziert ->
    // 503 (fail-closed, nichts geloescht); Apply-Lag toleriert (die Zeile
    // trifft per Replikation ein, der naechste Check sieht sie).
    let prefix = nodaric_meta::object_key(&name, "");
    // Exklusive Obergrenze wie beim S3-Pfad: letztes Byte ist NUL, +1 =>
    // 0x01, kein Ueberlauf.
    let mut upper = prefix.clone();
    *upper.last_mut().expect("prefix endet auf NUL") += 1;
    for shard in plane.meta.shards_intersecting(&prefix, Some(&upper)) {
        let Some(handle) = plane.meta.pinned_handle(shard.id).await else {
            return ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "Register-Shard nicht lokal repliziert",
            );
        };
        match handle.sm.list(&prefix, None, 1) {
            Ok(rows) if !rows.is_empty() => {
                return ui_error(
                    StatusCode::CONFLICT,
                    CODE_BUCKET_NOT_EMPTY,
                    "Bucket ist nicht leer",
                );
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!("UI-Bucket-Leer-Check fehlgeschlagen: {e}");
                return ui_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    CODE_INTERNAL,
                    "Objektregister nicht lesbar",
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

/// dry_run-Zaehlung: Objektzahl ueber das Prefix-Listing (`bucket\0`), OHNE
/// Loeschaktion. Unbekanntes Bucket -> 404 (eine trockene Vorlage soll nicht
/// "count 0, wuerde klappen" fuer ein fehlendes Bucket behaupten).
async fn dry_run_count(plane: &UiPlane, name: &str) -> Response {
    let map = plane.role.local_shard_map().await;
    if !map.buckets.contains_key(name) {
        return ui_error(StatusCode::NOT_FOUND, CODE_NOT_FOUND, "bucket fehlt");
    }
    let prefix = nodaric_meta::object_key(name, "");
    let mut upper = prefix.clone();
    *upper.last_mut().expect("prefix endet auf NUL") += 1;
    let meta = plane.meta.clone();
    // Counting-Mechanismus (dokumentierte Entscheidung): merged_prefix_scan
    // (T10/T11-Merge-Engine, liest die Shard-Leader) liefert SEITEN — ein
    // limit=1-Lauf pro Shard beantwortet nur Leer/nicht-leer, NICHT die Zahl.
    // Darum Seiten-Loop (start_after = next_raw, bis !truncated), Summe der
    // Content-Zeilen. Kosten: O(Objekte) Leader-Roundtrips je 1000 Zeilen —
    // fuer eine Admin-Vorschau tragbar. delimiter=None => keine
    // Common-Prefix-Eintraege; Upload-Sessions leben unter "!uploads/" und
    // liegen ausserhalb des `bucket\0`-Raums — gezaehlt werden ausschliesslich
    // Objekt-Register-Zeilen.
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
                )
                .await
            })
        },
    )
    .await;
    match count {
        Ok(n) => (StatusCode::OK, Json(serde_json::json!({"count": n}))).into_response(),
        Err(e) => {
            // Kein Shard/kein Leader/unerreichbar: kein Beweis, keine halbe
            // Zahl — wiederholbarer 503.
            tracing::warn!("UI-dry_run-Zaehlung fehlgeschlagen: {e}");
            ui_error(
                StatusCode::SERVICE_UNAVAILABLE,
                CODE_UNAVAILABLE,
                "Objektzahl nicht ermittelbar",
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Schreib-Pfad: direkt (Leader) oder einmaliger Forward (Follower)
// ---------------------------------------------------------------------------

/// Der Knoten-Hintergrund fuer die Handler. Die Middleware hat 503 ohne
/// `[raft]` schon gefiltert; diese Absicherung schliesst jeden Panic-Pfad
/// (Muster `login` in auth.rs). pub(crate) seit Plan 4 Task 6: der
/// Loesch-Job-Runner ([`super::deletes`]) nutzt dieselbe Plane fuer den
/// RemoveBucket-Commit.
pub(crate) struct UiPlane {
    pub(crate) role: Arc<nodaric_config::ConfigRole>,
    pub(crate) meta: Arc<nodaric_meta::MetaService>,
    pub(crate) secret_hex: String,
}

/// pub(crate) seit Plan 4 Task 6 (Loesch-Job-Runner).
pub(crate) fn plane(state: &Arc<crate::http::AppState>) -> Option<UiPlane> {
    let view = state.raft.as_ref()?;
    Some(UiPlane {
        role: view.role.clone(),
        meta: view.meta.clone(),
        secret_hex: view.secret_hex.clone(),
    })
}

/// Ein Bucket-Schreibkommando ausfuehren: auf dem Leader direkt committen,
/// auf dem Follower genau einmal an die G1-Admin-Route des Leaders
/// weiterleiten (Haus-Muster `forward_bucket_write`: ein Versuch, kein
/// Retry-Loop; toter/unbekannter Leader = wiederholbarer 503
/// `forward_failed`). `Err` ist die Response fuer den Client. pub(crate)
/// seit Plan 4 Task 6: der Loesch-Job-Runner committet damit das
/// RemoveBucket nach dem letzten Batch.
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
            // Forward-Ins-Leere-Fall (Leader unbekannt/tot) ist wie beim
            // S3-Pfad ein wiederholbarer 503.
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

/// Ergebnis eines einmaligen Forwards an die G1-Admin-Route.
enum Forwarded {
    /// Leader hat 2xx geantwortet (der Client-Boden wird je Route gebaut).
    Success,
    /// Leader hat 4xx geantwortet — Status + Body-Code gehen durch (die
    /// G1-Ablehnungen tragen `{"error","code"}` mit denselben stabilen Codes).
    Rejected {
        status: StatusCode,
        code: String,
        error: String,
    },
    /// Transportfehler oder Leader-5xx: wiederholbar.
    Unavailable,
}

/// Einmaliger Weiterleitungs-Versuch — gespiegelt nach `forward_bucket_write`
/// (http.rs): 5 s Timeout, G1-Secret-Header, ein Versuch, kein Retry-Loop.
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
        // Leader-4xx-Body ist JSON mit stabilen Codes; nicht-JSON faellt auf
        // den Status-Code zurueck (Version-Skew-Schutz).
        let Ok(body) = res.json::<serde_json::Value>().await else {
            return Forwarded::Rejected {
                status,
                code: fallback_code(status.as_u16()).to_string(),
                error: "Leader hat die Aktion abgelehnt".to_string(),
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
            .unwrap_or("Leader hat die Aktion abgelehnt")
            .to_string();
        return Forwarded::Rejected {
            status,
            code,
            error,
        };
    }
    Forwarded::Unavailable
}

/// Status-Codes der G1-Ablehnungen 1:1 auf UI-Codes mappen (Ledger
/// T6->T9-Ordnung wie `bucket_rejection`): Duplikat -> 409, fehlt -> 404,
/// der Rest -> 400.
fn rejection(resp: &nodaric_config::ConfigResponse) -> Response {
    let code = resp.code.as_deref().unwrap_or(CODE_INVALID);
    let status = match code {
        nodaric_config::code::ALREADY_EXISTS => StatusCode::CONFLICT,
        nodaric_config::code::NOT_FOUND => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    ui_error(status, code, resp.reason.as_deref().unwrap_or("abgelehnt"))
}

/// Konsensfehler ausserhalb des Forward-Pfads: kein Leader/Redirect ist
/// wiederholbar (503 `forward_failed`), der Rest ein Server-Problem (500).
fn config_error(e: nodaric_config::ConfigError) -> Response {
    match e {
        nodaric_config::ConfigError::NoLeader | nodaric_config::ConfigError::ForwardToLeader(_) => {
            forward_failed()
        }
        other => {
            tracing::warn!("UI-Bucket-Schreibfehler: {other}");
            ui_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                CODE_INTERNAL,
                "Config-Schreibfehler",
            )
        }
    }
}

fn forward_failed() -> Response {
    ui_error(
        StatusCode::SERVICE_UNAVAILABLE,
        CODE_FORWARD_FAILED,
        "Config-Leader nicht erreichbar — bitte erneut versuchen",
    )
}

fn fallback_code(status: u16) -> &'static str {
    match status {
        409 => CODE_ALREADY_EXISTS,
        404 => CODE_NOT_FOUND,
        _ => CODE_INVALID,
    }
}

/// Name als percent-kodiertes Pfad-Segment (Review-Minor des S3-Forwards:
/// `/ ? # %` wuerden den Forward umleiten; die G1-Route dekodiert zurueck).
/// pub(crate) seit Plan 4 Task 6 (Loesch-Job-Runner).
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
        "UI braucht einen Knoten mit konfiguriertem [raft]",
    )
}

/// Page-Loop ueber `merged_prefix_scan`: summiert die Seiten-Eintraege ueber
/// alle Seiten (`start_after` = `next_raw`, bis !truncated). Ueber ein
/// scan-Closure synthetisch testbar — Haus-Muster `merge_list`
/// (nodaric-meta api.rs): e2e beweist den HTTP-Pfad. pub(crate) seit Plan 4
/// Task 6: dieselbe Zaehlung fuer die Job-`total_keys`.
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
            // Vertrag: truncated => next_raw Some. Diese Absicherung beendet
            // den Loop, statt ihn mit start=None endlos weiterlaufen zu lassen.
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
    async fn page_count_summiert_alle_seiten() {
        // Drei Seiten (2+2+1 Zeilen), die ersten beiden truncated.
        let mut seiten = 0u32;
        let count = page_count(|_start: Option<Vec<u8>>| {
            seiten += 1;
            let out = match seiten {
                1 => outcome(&["a", "b"], true, Some(vec![b'b'])),
                2 => outcome(&["c", "d"], true, Some(vec![b'd'])),
                _ => outcome(&["e"], false, None),
            };
            async move { Ok(out) }
        })
        .await
        .unwrap();
        assert_eq!(count, 5);
        assert_eq!(seiten, 3);
    }

    #[tokio::test]
    async fn page_count_stoppt_bei_truncated_ohne_cursor() {
        // truncated ohne next_raw (Vertragsbruch-Schutz): eine Seite, dann
        // Abbruch — kein Endlos-Loop.
        let count = page_count(|_start| async { Ok(outcome(&["a", "b"], true, None)) })
            .await
            .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn page_count_reicht_scan_fehler_weiter() {
        let fehler = page_count(|_start| async { Err("leader weg".to_string()) }).await;
        assert!(fehler.is_err());
    }
}
