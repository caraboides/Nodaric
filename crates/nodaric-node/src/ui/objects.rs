//! UI-Objekt-Routen (Plan 4, Task 5): Browse/Listing, Upload (Stream-PUT),
//! Download, Einzel-Loeschung und Ordner-Marker — gemergt in
//! [`crate::ui::ui_router`] VOR dem Auth-Layer (Task-3-Vertrag: Auth +
//! sofortiger Tod + CSRF-Header + `Extension<UiAdmin>`; diese Routen
//! enthalten keine eigene Auth-Logik).
//!
//! Wiederverwendung statt Neubau: die Handler sprechen dasselbe
//! [`nodaric_s3::S3Backend`] wie die S3-Oberflaeche — der Knoten
//! ([`crate::http::S3NodeBackend`]) bringt die Put/Get/Delete-Pipelines
//! (Fragmente <= 16 MiB intern, all-r-ACK beim Put, einmaliges
//! Register-Forward auf Followern — Review-Focus 5) und die Cross-Shard-
//! Merge-Engine fuer das Listing. Die UI uebersetzt nur die Wire-Form:
//! JSON-Fehler (`{"error", "code"}` statt S3-XML), ms-Feldnamen im Listing
//! und Keys OHNE `bucket\0`-Praefix (das Rueckmapping liefert die Engine).
//!
//! Fehler-Codes (Ergaenzung zur Tabelle in [`super::buckets`]): `invalid`
//! (400), `not_found` (404), `replica_unavailable` (503, nur PUT —
//! wiederholbar, mit Idempotenz-Hinweis), `unavailable` (503, wiederholbar),
//! `internal` (500).

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use percent_encoding::percent_decode;

use nodaric_s3::{ListParams, S3Backend, S3Error};

// UI-eigene Stabile Codes (die buckets.rs-Codes not_found/invalid/
// unavailable/intern sind 1:1 dieselben Worter — jedes UI-Modul fuehrt
// seine Konstanten, Haus-Muster).
const CODE_INVALID: &str = "invalid";
const CODE_NOT_FOUND: &str = "not_found";
const CODE_REPLICA_UNAVAILABLE: &str = "replica_unavailable";
const CODE_UNAVAILABLE: &str = "unavailable";
const CODE_INTERNAL: &str = "internal";

/// Seite des Listings ohne Angabe (wie die S3-ListObjectsV2-Kante).
const DEFAULT_MAX_KEYS: usize = 1000;

// ---------------------------------------------------------------------------
// Routen
// ---------------------------------------------------------------------------

/// Die UI-Objekt-Routen als `Router<Arc<AppState>>` —
/// [`crate::ui::ui_router`] mergt sie VOR dem Auth-Layer.
pub fn ui_routes() -> Router<Arc<crate::http::AppState>> {
    Router::new()
        .route("/v1/ui/buckets/{name}/objects", get(object_list))
        .route(
            "/v1/ui/buckets/{name}/objects/{*key}",
            get(object_get).put(object_put).delete(object_delete),
        )
}

/// GET /v1/ui/buckets/{name}/objects — Browse ueber die Cross-Shard-Merge-
/// Engine (dieselbe wie ListObjectsV2):
/// `{entries:[{key, size, last_modified_ms, etag}], common_prefixes,
/// truncated, next_start_after}`. Keys OHNE `bucket\0`-Praefix;
/// `start_after` = exklusive Cursor in S3-Form (Roh-Key der letzten Seite
/// kommt zurueck als `next_start_after`). Fremdes Bucket -> 404
/// `not_found`; muellige Parameter -> 400 `invalid`.
async fn object_list(
    State(state): State<Arc<crate::http::AppState>>,
    Path(name): Path<String>,
    RawQuery(q): RawQuery,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket-Name ungueltig",
        );
    }
    let params = match parse_ui_list_params(q.as_deref()) {
        Ok(p) => p,
        Err(()) => {
            return ui_error(
                StatusCode::BAD_REQUEST,
                CODE_INVALID,
                "List-Parameter ungueltig",
            )
        }
    };
    match backend.list_objects_v2(name, params).await {
        Ok(out) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "entries": out
                    .contents
                    .iter()
                    .map(|o| serde_json::json!({
                        "key": o.key,
                        "size": o.size,
                        "last_modified_ms": o.mtime_ms,
                        "etag": o.etag,
                    }))
                    .collect::<Vec<_>>(),
                "common_prefixes": out.common_prefixes,
                "truncated": out.truncated,
                "next_start_after": out.next_token,
            })),
        )
            .into_response(),
        Err(e) => s3_error_response(e, false),
    }
}

/// PUT /v1/ui/buckets/{name}/objects/{key..} — Upload als Body-Stream (die
/// Pipeline fragmentiert intern in <= 16-MiB-Stuecke mit all-r-ACK; kein
/// Puffern ueber Fragment-Groesse hinaus in dieser Schicht). Erfolg:
/// 200 `{etag, size, version}` (version = Register-Log-Index).
/// `?folder=1` (strikt — nur der Wert "1") legt einen Ordner-Marker an:
/// der Key bekommt einen Trailing-Slash, der Inhalt ist ein 0-Byte-Marker
/// (s3fs-mkdir-Semantik, wie der Directory-Marker der S3-Flaeche); ein
/// gesendeter Body wird ignoriert. Replikations-/Konsensfehler -> 503
/// `replica_unavailable` (wiederholbar: Fragmente sind content-addressed,
/// ein gleicher Upload hebt nur die Register-Version).
async fn object_put(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, key)): Path<(String, String)>,
    headers: HeaderMap,
    RawQuery(q): RawQuery,
    body: Body,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) || !valid_key(&key) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket-Name oder Key ungueltig",
        );
    }
    let folder = match strict_param(q.as_deref(), "folder") {
        Ok(Some(v)) => v == "1",
        Ok(None) => false,
        Err(()) => {
            return ui_error(
                StatusCode::BAD_REQUEST,
                CODE_INVALID,
                "folder-Parameter ungueltig",
            )
        }
    };
    let (key, body) = if folder {
        // Trailing-Slash-Marker; kein doppeltes "//", wenn der Key schon
        // einen Traillingslash traegt.
        let key = if key.ends_with('/') {
            key
        } else {
            format!("{key}/")
        };
        (key, Body::empty())
    } else {
        (key, body)
    };
    // Content-Type aus dem Request-Header (wie beim S3-Put); der GET
    // serviert den Register-Wert oder den S3-Default.
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    match backend.put_object(name, key, content_type, body).await {
        Ok(out) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "etag": out.etag,
                "size": out.size,
                "version": out.version,
            })),
        )
            .into_response(),
        Err(e) => s3_error_response(e, true),
    }
}

/// GET /v1/ui/buckets/{name}/objects/{key..} — Download: Bytes aus der
/// Get-Pipeline + `Content-Type` aus dem Register (fehlend -> S3-Default
/// application/octet-stream). Fehlendes Objekt oder Bucket -> 404
/// `not_found`.
async fn object_get(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, key)): Path<(String, String)>,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) || !valid_key(&key) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket-Name oder Key ungueltig",
        );
    }
    match backend.get_object(name, key, None).await {
        Ok(obj) => {
            let mut res = Response::builder().status(StatusCode::OK);
            let h = res.headers_mut().expect("ResponseBuilder ohne Fehler");
            match obj.meta.content_type.as_deref().and_then(header_value) {
                Some(v) => {
                    h.insert(header::CONTENT_TYPE, v);
                }
                None => {
                    h.insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/octet-stream"),
                    );
                }
            }
            res.body(Body::from(obj.bytes)).expect("Body aus Vec<u8>")
        }
        Err(e) => s3_error_response(e, false),
    }
}

/// DELETE /v1/ui/buckets/{name}/objects/{key..} — 204 IMMER (S3-Idempotenz:
/// auch wenn das Objekt fehlte); unbekanntes Bucket -> 404 `not_found`.
/// Der Register-Weg ist der von `delete_object` (einmaliges Forward auf
/// Followern).
async fn object_delete(
    State(state): State<Arc<crate::http::AppState>>,
    Path((name, key)): Path<(String, String)>,
) -> Response {
    let Some(backend) = object_backend(&state) else {
        return ui_unavailable();
    };
    if !valid_bucket(&name) || !valid_key(&key) {
        return ui_error(
            StatusCode::BAD_REQUEST,
            CODE_INVALID,
            "bucket-Name oder Key ungueltig",
        );
    }
    match backend.delete_object(name, key).await {
        Ok(_existed) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => s3_error_response(e, false),
    }
}

// ---------------------------------------------------------------------------
// Backend-Naht + Fehler-/Parameter-Formen
// ---------------------------------------------------------------------------

/// Objekt-Backend fuer die Handler: derselbe Knoten-Adapter wie die
/// S3-Oberflaeche (Pipelines + Merge-Engine + Follower-Forwards — nur die
/// Wire-Form unterscheidet sich). Die Middleware hat 503 ohne `[raft]`
/// schon gefiltert; diese Absicherung schliesst jeden Panic-Pfad (Muster
/// `plane` in ui/buckets.rs). pub(crate) seit Plan 4 Task 6: der
/// Loesch-Job-Runner nutzt dieselbe Delete-Pipeline.
pub(crate) fn object_backend(
    state: &Arc<crate::http::AppState>,
) -> Option<crate::http::S3NodeBackend> {
    let raft = state.raft.as_ref()?;
    Some(crate::http::S3NodeBackend::new(
        raft.role.clone(),
        raft.meta.clone(),
        raft.chunks.clone(),
        state.config.cluster.id.clone(),
        raft.secret_hex.clone(),
    ))
}

/// S3-Fehler (aus dem wiederverwendeten Backend) -> UI-Form
/// `{"error", "code"}`. PUT nennt den wiederholbaren Replikations-Code
/// `replica_unavailable` (Brief-Vertrag, mit Idempotenz-Hinweis);
/// Listing/GET/DELETE teilen sich `unavailable`.
fn s3_error_response(e: S3Error, put_path: bool) -> Response {
    match e {
        S3Error::NoSuchBucket => ui_error(
            StatusCode::NOT_FOUND,
            CODE_NOT_FOUND,
            "Bucket existiert nicht",
        ),
        S3Error::NoSuchKey => ui_error(
            StatusCode::NOT_FOUND,
            CODE_NOT_FOUND,
            "Objekt existiert nicht",
        ),
        // Defensive: die Kante validiert Key/Bucket/Parameter bereits.
        S3Error::InvalidRequest | S3Error::InvalidArgument => {
            ui_error(StatusCode::BAD_REQUEST, CODE_INVALID, "ungueltige Anfrage")
        }
        S3Error::ServiceUnavailable => {
            if put_path {
                ui_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    CODE_REPLICA_UNAVAILABLE,
                    "Daten-Replikate oder Konsens nicht erreichbar — bitte erneut \
                     versuchen; derselbe Upload ist erneut sicher",
                )
            } else {
                ui_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    CODE_UNAVAILABLE,
                    "Objekt-Operation nicht durchfuehrbar — bitte erneut versuchen",
                )
            }
        }
        other => {
            // Kein Secret-Pfad: nur der stabile Code wird geloggt.
            tracing::warn!("UI-Objekt-Route: S3-Fehler {}", other.code());
            ui_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                CODE_INTERNAL,
                "interner Server-Fehler",
            )
        }
    }
}

// Spiegel der S3-Kantenvalidierung (nodaric-s3 routes.rs
// valid_bucket_name/valid_object_key — dort pub(crate), nicht exportiert;
// daher gespiegelt statt importiert): nicht leer, kein NUL-Byte. Das NUL
// wuerde die Register-Kodierung `bucket\0key` verschmelzen lassen (T9-
// Grenze); leerer Key = nur Trailingslash. pub(crate) seit Plan 4 Task 6
// (Ordner-Validierung der Loesch-Route).
pub(crate) fn valid_bucket(name: &str) -> bool {
    !name.is_empty() && !name.contains('\0')
}

pub(crate) fn valid_key(key: &str) -> bool {
    !key.is_empty() && !key.contains('\0')
}

fn header_value(s: &str) -> Option<HeaderValue> {
    HeaderValue::from_str(s).ok()
}

/// Strenge Einzel-Query-Parameter — Spiegel der S3-Kante (nodaric-s3
/// objects.rs `strict_param`, dort pub(crate)): rohes '+' = Leerzeichen,
/// kodiertes %2B = Plus; defekte Prozent-Bytes/ungueltiges UTF-8 -> Err
/// (400). Erste Parameter-Stelle zaehlt; Paar ohne '=' wird uebersprungen.
fn strict_param(raw_query: Option<&str>, want: &str) -> Result<Option<String>, ()> {
    let Some(qs) = raw_query else {
        return Ok(None);
    };
    for pair in qs.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != want {
            continue;
        }
        let plus_free = v.replace('+', " ");
        let decoded = percent_decode(plus_free.as_bytes())
            .decode_utf8()
            .map_err(|_| ())?;
        return Ok(Some(decoded.into_owned()));
    }
    Ok(None)
}

/// List-Parameter der Listing-Route, strikt dekodiert (Grenzregeln wie die
/// S3-ListObjectsV2-Kante): NUL in prefix/start_after -> 400 (das NUL
/// wuerde die Register-Kodierung verschmelzen lassen); delimiter nur '/'
/// oder leer; max_keys 1..=1000 (0/fehlend = 1000, mehr/Muell -> 400).
fn parse_ui_list_params(raw_query: Option<&str>) -> Result<ListParams, ()> {
    let prefix = strict_param(raw_query, "prefix")?.unwrap_or_default();
    if prefix.contains('\0') {
        return Err(());
    }
    let delimiter = strict_param(raw_query, "delimiter")?.unwrap_or_default();
    let delimiter = match delimiter.as_str() {
        "" => None,
        "/" => Some("/".to_string()),
        _ => return Err(()),
    };
    let start_after = strict_param(raw_query, "start_after")?;
    if start_after.as_deref().is_some_and(|s| s.contains('\0')) {
        return Err(());
    }
    let max_keys = match strict_param(raw_query, "max_keys")?.as_deref() {
        None | Some("") | Some("0") => DEFAULT_MAX_KEYS,
        Some(s) => {
            let n: usize = s.parse().map_err(|_| ())?;
            if !(1..=1000).contains(&n) {
                return Err(());
            }
            n
        }
    };
    Ok(ListParams {
        prefix,
        delimiter,
        max_keys,
        start_after,
        continuation_token: None,
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_parameter_default_und_dekodierung() {
        // Ohne Query: Defaults (prefix leer, kein delimiter, 1000 Keys).
        let p = parse_ui_list_params(None).unwrap();
        assert_eq!(p.prefix, "");
        assert_eq!(p.delimiter, None);
        assert_eq!(p.max_keys, DEFAULT_MAX_KEYS);
        assert_eq!(p.start_after, None);
        assert_eq!(p.continuation_token, None);
        // '+' = Leerzeichen, percent-kodiert, delimiter '/'.
        let p = parse_ui_list_params(Some(
            "prefix=a+b%2Fc&delimiter=%2F&max_keys=2&start_after=x%20y",
        ))
        .unwrap();
        assert_eq!(p.prefix, "a b/c");
        assert_eq!(p.delimiter.as_deref(), Some("/"));
        assert_eq!(p.max_keys, 2);
        assert_eq!(p.start_after.as_deref(), Some("x y"));
    }

    #[test]
    fn list_parameter_max_keys_grenzen() {
        assert_eq!(
            parse_ui_list_params(Some("max_keys=0")).unwrap().max_keys,
            DEFAULT_MAX_KEYS
        );
        assert_eq!(
            parse_ui_list_params(Some("max_keys=")).unwrap().max_keys,
            DEFAULT_MAX_KEYS
        );
        assert_eq!(
            parse_ui_list_params(Some("max_keys=1")).unwrap().max_keys,
            1
        );
        assert_eq!(
            parse_ui_list_params(Some("max_keys=1000"))
                .unwrap()
                .max_keys,
            1000
        );
        assert!(parse_ui_list_params(Some("max_keys=1001")).is_err());
        assert!(parse_ui_list_params(Some("max_keys=muell")).is_err());
    }

    #[test]
    fn list_parameter_ablehnung() {
        // NUL in prefix/start_after (T9-Grenze), delimiter nur '/' oder
        // leer, defekte Prozent-Bytes -> 400; Paar ohne '=' wird
        // uebersprungen.
        assert!(parse_ui_list_params(Some("prefix=a%00b")).is_err());
        assert!(parse_ui_list_params(Some("start_after=a%00b")).is_err());
        assert!(parse_ui_list_params(Some("delimiter=|")).is_err());
        assert!(parse_ui_list_params(Some("prefix=%FF")).is_err());
        assert_eq!(parse_ui_list_params(Some("folder")).unwrap().prefix, "");
    }

    #[test]
    fn key_und_bucket_validierung_ohne_nul() {
        assert!(valid_bucket("medien"));
        assert!(!valid_bucket(""));
        assert!(!valid_bucket("gu\0st"));
        assert!(valid_key("dir/a.txt"));
        assert!(valid_key("mit/trailing/"));
        assert!(!valid_key(""));
        assert!(!valid_key("schlecht\0key"));
    }
}
