//! S3-Oberflachen-Router (Plan 3, Task 10): SigV4-Middleware + Bucket-Routen,
//! gemountet auf den dedizierten `[s3]`-Port (runtime.rs — Entscheidung im
//! task-10-report: dev-cluster-Konvention reserviert 9001..9003, SigV4 ist
//! die Auth dieser Public-Flaeche, daher KEIN G1-Secret).
//!
//! Middleware-Vertrag fuer Tasks 11-13: `sigv4_auth` verifiziert jeden
//! Request gegen das Benutzerregister und steckt den authentifizierten
//! Access-Key als [`AuthUser`]-Extension; Handler ziehen sie per
//! `Extension<AuthUser>`. Ein Fehler ist die Antwort (S3-XML, 403/400) —
//! der Handler wird nie ohne Extension erreicht. Nodes ohne `[raft]`
//! (`backend == None`) antworten 503 auf ALLE Routen (dokumentiert).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{middleware, Extension, Router};

use crate::buckets::{list_buckets_xml, location_xml, S3Backend};
use crate::sigv4::{parse_authorization, verify_sigv4, RequestParts, SigV4Error};
use crate::users::lookup;
use crate::xml::S3Error;

/// Router-State: Backend des Knotens (`None` = ohne `[raft]`-Ebene -> 503).
#[derive(Clone)]
pub struct S3State {
    backend: Option<Arc<dyn S3Backend>>,
}

impl S3State {
    /// Backend-Klon fuer die Handler (Objekt-Routen in `objects.rs` und
    /// der List-Zweig von `bucket_get`).
    pub(crate) fn backend(&self) -> Option<Arc<dyn S3Backend>> {
        self.backend.clone()
    }
}

/// Authentifizierter Anrufer — von [`sigv4_auth`] eingesteckt, owner-Kontext
/// fuer CreateBucket und ListBuckets-Owner-Feld.
#[derive(Debug, Clone)]
pub struct AuthUser {
    pub access_key: String,
}

/// Der S3-Router (Task 13 — Wire-Form): Root-Mount (`/` = ListBuckets,
/// `/{bucket}` = Bucket-Operationen inkl. POST `?delete` = DeleteObjects,
/// `/{bucket}/{*key}` = Objekt-Operationen + Multipart) ist die Form, die
/// echte Clients (aws-cli/rclone/s3fs) senden — path-style, SigV4 signiert
/// den REALLEN Request-Pfad. Der fruehere `/v1/s3`-Praefix bleibt als flache
/// zweite Route-Tabelle erhalten (Task-10/11/12-e2e-Vertrag): gleiche
/// Handler, dieselbe Middleware — die Verifikation prueft die Wire-Pfad des
/// Requests, beide Mounts signen daher fuer Clients identisch.
pub fn s3_router(backend: Option<Arc<dyn S3Backend>>) -> Router {
    let state = S3State { backend };
    Router::new()
        .merge(s3_routes())
        // Der alte Pfad-Praefix als FLACHE Route-Tabelle (nicht `nest` —
        // matchit normalisiert den nest-Pfad, und "/v1/s3/" mit
        // Trailingslash fiel sonst durchs Root-Catch-All). Statische
        // Segmente gewinnen gegen "{bucket}" — Task-10/11/12-e2e-Vertrag
        // bleibt 1:1 erhalten.
        .merge(s3_prefixed_routes())
        // Reihenfolge laut axum-Doku: Routen zuerst, dann Layer (wirkt nur
        // auf bestehende Routen).
        .layer(middleware::from_fn_with_state(state.clone(), sigv4_auth))
        .with_state(state)
}

/// Das Root-Route-Set (Task 13): ListBuckets auf `/`, Bucket-Operationen auf
/// `/{bucket}` (inkl. POST `?delete` = DeleteObjects), Objekt-Operationen +
/// Multipart auf `/{bucket}/{*key}`.
///
/// Trailingslash-Form `/{bucket}/`: s3fs sendet CheckBucket/List als
/// `GET /{bucket}/?list-type=2` — matchit behandelt "/{bucket}" und
/// "/{bucket}/" als verschiedene Patterns, deshalb explizit gemappt
/// (gleiche Handler).
fn s3_routes() -> Router<S3State> {
    Router::new()
        .route("/", get(list_buckets))
        .route("/{bucket}", bucket_methods())
        .route("/{bucket}/", bucket_methods())
        .route("/{bucket}/{*key}", object_methods())
}

/// Der fruehere `/v1/s3`-Praefix — dieselben Handler, flach gemappt
/// (Task-10/11/12-e2e-Vertrag).
fn s3_prefixed_routes() -> Router<S3State> {
    Router::new()
        .route("/v1/s3/", get(list_buckets))
        .route("/v1/s3/{bucket}", bucket_methods())
        .route("/v1/s3/{bucket}/", bucket_methods())
        .route("/v1/s3/{bucket}/{*key}", object_methods())
}

/// Bucket-Method-Set (GET/HEAD/PUT/DELETE/POST) — von den drei
/// Bucket-Pfad-Formen geteilt.
fn bucket_methods() -> axum::routing::MethodRouter<S3State> {
    get(bucket_get)
        .head(bucket_head)
        .put(bucket_create)
        .delete(bucket_delete)
        // Task 13: POST = DeleteObjects (?delete); sonst 400.
        .post(bucket_post)
}

/// Objekt-Method-Set (GET/HEAD/PUT/DELETE/POST=Multipart) — geteilt von
/// Root- und Praefix-Mount.
fn object_methods() -> axum::routing::MethodRouter<S3State> {
    get(crate::objects::object_get)
        .head(crate::objects::object_head)
        .put(crate::objects::object_put)
        .delete(crate::objects::object_delete)
        // Task 12: POST = Multipart (Create ?uploads / Complete
        // ?uploadId=); der Handler dispatcht selbst.
        .post(crate::multipart::object_post)
}

/// SigV4-Middleware: Authorization + x-amz-date/x-amz-content-sha256 + host
/// -> RequestParts -> Verifikation gegen den Benutzer aus dem Backend.
/// Fehler als S3-XML (Tabelle im task-10-report); Erfolg -> Extension.
async fn sigv4_auth(
    State(state): State<S3State>,
    mut req: axum::extract::Request,
    next: middleware::Next,
) -> Response {
    let Some(backend) = state.backend.clone() else {
        // Ohne [raft]-Ebene: kein Benutzerregister, keine Bucket-Register —
        // die ganze S3-Flaeche ist nicht bedienbar (dokumentiert).
        return S3Error::ServiceUnavailable.to_response();
    };
    // Header wie gesendet sammeln (Namen klein — HeaderName normalisiert);
    // verify_sigv4 vergleicht case-insensitiv.
    let headers: Vec<(&str, &str)> = req
        .headers()
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v)))
        .collect();
    let parts = RequestParts {
        method: req.method().as_str(),
        path: req.uri().path(),
        query: req.uri().query().unwrap_or(""),
        headers: &headers,
    };
    // Access-Key aus dem Credential ziehen, Benutzer im Register suchen,
    // dann verifizieren (Reihenfolge wie im Task-8-Report).
    let auth = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
        .map(|(_, v)| *v);
    let Some(auth) = auth else {
        return S3Error::AccessDenied.to_response();
    };
    let (cred, _signed, _sig) = match parse_authorization(auth) {
        Ok(v) => v,
        Err(e) => return sigv4_error_response(&e),
    };
    let users = backend.s3_users().await;
    let Some(user) = lookup(&users, cred.access_key) else {
        return S3Error::InvalidAccessKeyId.to_response();
    };
    if let Err(e) = verify_sigv4(&parts, user) {
        return sigv4_error_response(&e);
    }
    req.extensions_mut().insert(AuthUser {
        access_key: user.access_key.clone(),
    });
    next.run(req).await
}

/// SigV4Error -> S3-Fehler (Tabelle im task-10-report): fehlender Header /
/// fremdes Credential -> AccessDenied, missgebildete Daten -> InvalidRequest,
/// Signatur -> SignatureDoesNotMatch, Uhr-Drift -> RequestTimeTooSkewed
/// (Plan 5, Task 9: ±15-Minuten-Fenster).
fn sigv4_error_response(e: &SigV4Error) -> Response {
    match e {
        SigV4Error::MissingHeader(_) | SigV4Error::CredentialMismatch => {
            S3Error::AccessDenied.to_response()
        }
        SigV4Error::Malformed(_) => S3Error::InvalidRequest.to_response(),
        SigV4Error::SignatureMismatch => S3Error::SignatureDoesNotMatch.to_response(),
        SigV4Error::RequestTimeTooSkewed => S3Error::RequestTimeTooSkewed.to_response(),
    }
}

/// GET / (Root-Mount; alt: GET /v1/s3/) — ListBuckets-XML (Owner =
/// aufrufender Access-Key).
async fn list_buckets(
    State(state): State<S3State>,
    Extension(auth): Extension<AuthUser>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    let buckets = backend.list_buckets().await;
    xml_response(list_buckets_xml(&buckets, &auth.access_key))
}

/// GET /{bucket} — `?location` (GetBucketLocation), `?uploads`
/// (ListMultipartUploads — nicht implementiert: explizites 501, Fixwave C1)
/// oder `?list-type=2` (ListObjectsV2, Task 11); OHNE list-type: ListObjects
/// V1 (Task 13 — S3-Default fuer GET-Bucket; rclone/s3fs listen standard-
/// maessig mit V1).
async fn bucket_get(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
    uri: axum::http::Uri,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidRequest.to_response();
    }
    if has_param(uri.query(), "location") {
        if !backend.bucket_exists(bucket).await {
            return S3Error::NoSuchBucket.to_response();
        }
        return xml_response(location_xml());
    }
    // Fixwave C1: GET /{bucket}?uploads = ListMultipartUploads (eine
    // definierte S3-Operation): nicht implementiert — explizites 501 statt
    // ListObjects V1 als Fall-Through (falsche Form; Runbook-Zusage).
    if has_param(uri.query(), "uploads") {
        return S3Error::NotImplemented.to_response();
    }
    if is_list_type_2(uri.query()) {
        return crate::objects::list_objects_v2(&backend, &bucket, uri.query()).await;
    }
    // ListObjects V1 (S3-Default fuer GET-Bucket ohne list-type; Task 13).
    crate::objects::list_objects_v1(&backend, &bucket, uri.query()).await
}

/// HEAD /{bucket} — 200 oder 404 (HEAD-Body ist fuer Clients blind;
/// die XML-Form taugt trotzdem als Dokumentation).
async fn bucket_head(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if backend.bucket_exists(bucket).await {
        StatusCode::OK.into_response()
    } else {
        S3Error::NoSuchBucket.to_response()
    }
}

/// PUT /{bucket} — CreateBucket (Faktor Default 3, Owner = aufrufender
/// Access-Key — Ledger H-b).
async fn bucket_create(
    State(state): State<S3State>,
    Extension(auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidRequest.to_response();
    }
    match backend.create_bucket(bucket, auth.access_key).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(e) => e.to_response(),
    }
}

/// DELETE /{bucket} — Leere-Check + RemoveBucket im Backend (H-a).
async fn bucket_delete(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
) -> Response {
    let Some(backend) = state.backend else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidRequest.to_response();
    }
    match backend.delete_bucket(bucket).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => e.to_response(),
    }
}

/// POST /{bucket}?delete — DeleteObjects-Batch (Task 13, rclone-Bulk-Delete):
/// jeder Key geht durch die Task-6-Pipeline. POST ohne `?delete` ist keine
/// S3-Operation -> 400 InvalidRequest.
async fn bucket_post(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path(bucket): axum::extract::Path<String>,
    uri: axum::http::Uri,
    body: axum::body::Body,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) {
        return S3Error::InvalidRequest.to_response();
    }
    if has_param(uri.query(), "delete") {
        return crate::objects::delete_objects(&backend, &bucket, body).await;
    }
    S3Error::InvalidRequest.to_response()
}

/// XML-Antwort mit application/xml (ListBuckets und Location).
fn xml_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

/// Query-Parameter vorhanden? (`?location`, `?location=` und Misch-Queries
/// zaehlen; rohe Paare wie beim Signieren — keine Dekodierung noetig fuer
/// diesen Namen.) pub(crate) seit Task 12 (Multipart-Dispatch: `?uploads`).
pub(crate) fn has_param(query: Option<&str>, name: &str) -> bool {
    query.is_some_and(|q| {
        q.split('&').any(|pair| match pair.split_once('=') {
            Some((k, _)) => k == name,
            None => pair == name,
        })
    })
}

/// Bucket-Name an der Kante: nicht leer, kein NUL-Byte (NUL wuerde die
/// Meta-Key-Kodierung `bucket\0pfad` verschmelzen lassen — gleiche Grenze
/// wie die Meta-API).
pub(crate) fn valid_bucket_name(name: &str) -> bool {
    !name.is_empty() && !name.contains('\0')
}

/// Objekt-Key an der Kante: nicht leer, kein NUL-Byte (gleiche
/// Verschmelzungs-Grenze wie der Bucket-Name; leerer Key = nur
/// Trailingslash — 400).
pub(crate) fn valid_object_key(key: &str) -> bool {
    !key.is_empty() && !key.contains('\0')
}

/// `?list-type=2` vorhanden? (rohes Paar — gleiche Regel wie `has_param`;
/// nur der Wert `2` zaehlt, andere list-type-Werte bleiben 501.)
fn is_list_type_2(query: Option<&str>) -> bool {
    query.is_some_and(|q| q.split('&').any(|pair| pair == "list-type=2"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// has_param: `?location`, `?location=` und Misch-Queries; leer/falsch
    /// -> false.
    #[test]
    fn query_param_findung() {
        assert!(has_param(Some("location"), "location"));
        assert!(has_param(Some("location="), "location"));
        assert!(has_param(Some("a=1&location=2"), "location"));
        assert!(has_param(Some("a=1&location"), "location"));
        assert!(!has_param(Some("locations"), "location"));
        assert!(!has_param(Some("a=1"), "location"));
        assert!(!has_param(None, "location"));
    }

    /// Bucket-Namen-Grenze: leer und NUL sind 400-Material, normal passt.
    #[test]
    fn bucket_name_grenzen() {
        assert!(valid_bucket_name("medien"));
        assert!(valid_bucket_name("a-b.c_d"));
        assert!(!valid_bucket_name(""));
        assert!(!valid_bucket_name("b\0ucket"));
    }

    /// list-type=2-Findung: das rohe Paar `list-type=2` zaehlt; andere
    /// Werte/fehlend -> false (501-Pfad bleibt).
    #[test]
    fn list_type_zwei_findung() {
        assert!(is_list_type_2(Some("list-type=2")));
        assert!(is_list_type_2(Some("prefix=a&list-type=2")));
        assert!(!is_list_type_2(Some("list-type=1")));
        assert!(!is_list_type_2(Some("list-type")));
        assert!(!is_list_type_2(Some("location")));
        assert!(!is_list_type_2(None));
    }

    /// Objekt-Key-Grenze: leer (nur Trailingslash) und NUL sind 400-
    /// Material, normal (auch mit Slashes) passt.
    #[test]
    fn objekt_key_grenzen() {
        assert!(valid_object_key("dir/hallo.txt"));
        assert!(valid_object_key("a"));
        assert!(!valid_object_key(""));
        assert!(!valid_object_key("s\0ssel"));
    }
}
