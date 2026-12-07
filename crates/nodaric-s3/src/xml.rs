//! S3-Fehlerformat (Plan 3, Task 10): `<Error><Code/><Message/><RequestId/></Error>`
//! mit der HTTP-Status-Mapping der S3-Spec. Die Code-Namen sind die
//! S3-Spec-Namen (aws-cli/botocore/s3fs parsen genau diese); die vollstaendige
//! Tabelle Config-Code -> S3-Code steht im task-10-report.
//!
//! RequestId: Zufalls-Hex pro Fehlerantwort (OS-Zufall wie `users.rs`).

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};

/// S3-Fehlercodes dieser Oberflaeche mit ihrem HTTP-Status (S3-Spec).
/// Jede Variante ist eine Zeile der Mapping-Tabelle im task-10-report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3Error {
    /// 404 — Bucket existiert nicht (Config-Code `not_found`).
    NoSuchBucket,
    /// 404 — Objekt-Key existiert nicht (Task 11: GET/HEAD/Copy-Quelle).
    /// DELETE bleibt bewusst immer 204 (S3-Idempotenz).
    NoSuchKey,
    /// 404 — Upload-Session existiert nicht (oder ist abgeschlossen/
    /// abgebrochen — Task 12: ListParts/UploadPart/Complete/Abort auf
    /// unbekannter oder toter uploadId).
    NoSuchUpload,
    /// 409 — Bucket existiert bereits (Config-Code `already_exists`).
    BucketAlreadyExists,
    /// 409 — Bucket ist nicht leer (Leere-Regel, Ledger H-a: DeleteBucket
    /// listet das Objektregister bevor RemoveBucket committet).
    BucketNotEmpty,
    /// 403 — Request unsigniert oder Credential passt nicht zum Benutzer.
    AccessDenied,
    /// 403 — Access-Key steht nicht im Benutzerregister.
    InvalidAccessKeyId,
    /// 403 — Signaturpruefung fehlgeschlagen (falsches Secret).
    SignatureDoesNotMatch,
    /// 403 — x-amz-date ausserhalb des ±15-Minuten-Fensters (Plan 5,
    /// Task 9: Skew-/Replay-Grenz der LAN-Oberflaeche).
    RequestTimeTooSkewed,
    /// 400 — missgebildeter Request: missgebildete SigV4-Daten, leerer Name,
    /// Config-Code `invalid_factor`/`invalid`; Task 11: missgebildene
    /// List-Parameter (delimiter/max-keys/NUL im prefix/token); Task 12:
    /// missgebildete Multipart-Query (uploadId/partNumber).
    InvalidRequest,
    /// 400 — ungueltiger Argumentwert (Task 12: partNumber ausserhalb
    /// 1..=10000, uploadId mit `/`/NUL/leer).
    InvalidArgument,
    /// 400 — Part-Angabe im Complete-Request passt nicht zur Session
    /// (Nummer/ETag/Reihenfolge/Anzahl — Task 12).
    InvalidPart,
    /// 400 — nicht-letzter Part unter 5 MiB (S3-Regel, am Complete
    /// geprueft — Task 12).
    EntityTooSmall,
    /// 400 — Part groesser als 16 MiB (ein Part = ein Fragment — Task 12).
    EntityTooLarge,
    /// 400 — missgebildetes CompleteMultipartUpload-XML (Task 12).
    MalformedXML,
    /// 416 — Range nicht erfuellbar (Task 11: GET mit ungueltiger Range).
    InvalidRange,
    /// 503 — wiederholbar: kein Leader, Shard nicht lokal repliziert, oder
    /// Nodes ohne `[raft]`-Ebene (S3-Flaeche ohne Config-Plane).
    ServiceUnavailable,
    /// 500 — innerer Fehler.
    InternalError,
    /// 501 — Operation noch nicht implementiert (GET-Bucket `?uploads` =
    /// ListMultipartUploads; Fixwave C1 — vorhin fiel der Request durch zu
    /// ListObjects V1).
    NotImplemented,
}

impl S3Error {
    /// Code-Name nach S3-Spec (XML-`<Code>`-Wert).
    pub fn code(self) -> &'static str {
        match self {
            S3Error::NoSuchBucket => "NoSuchBucket",
            S3Error::NoSuchKey => "NoSuchKey",
            S3Error::NoSuchUpload => "NoSuchUpload",
            S3Error::BucketAlreadyExists => "BucketAlreadyExists",
            S3Error::BucketNotEmpty => "BucketNotEmpty",
            S3Error::AccessDenied => "AccessDenied",
            S3Error::InvalidAccessKeyId => "InvalidAccessKeyId",
            S3Error::SignatureDoesNotMatch => "SignatureDoesNotMatch",
            S3Error::RequestTimeTooSkewed => "RequestTimeTooSkewed",
            S3Error::InvalidRequest => "InvalidRequest",
            S3Error::InvalidArgument => "InvalidArgument",
            S3Error::InvalidPart => "InvalidPart",
            S3Error::EntityTooSmall => "EntityTooSmall",
            S3Error::EntityTooLarge => "EntityTooLarge",
            S3Error::MalformedXML => "MalformedXML",
            S3Error::InvalidRange => "InvalidRange",
            S3Error::ServiceUnavailable => "ServiceUnavailable",
            S3Error::InternalError => "InternalError",
            S3Error::NotImplemented => "NotImplemented",
        }
    }

    /// HTTP-Status nach S3-Spec.
    pub fn status(self) -> StatusCode {
        match self {
            S3Error::NoSuchBucket | S3Error::NoSuchKey | S3Error::NoSuchUpload => {
                StatusCode::NOT_FOUND
            }
            S3Error::BucketAlreadyExists | S3Error::BucketNotEmpty => StatusCode::CONFLICT,
            S3Error::AccessDenied
            | S3Error::InvalidAccessKeyId
            | S3Error::SignatureDoesNotMatch
            | S3Error::RequestTimeTooSkewed => StatusCode::FORBIDDEN,
            S3Error::InvalidRequest
            | S3Error::InvalidArgument
            | S3Error::InvalidPart
            | S3Error::EntityTooSmall
            | S3Error::EntityTooLarge
            | S3Error::MalformedXML => StatusCode::BAD_REQUEST,
            S3Error::InvalidRange => StatusCode::RANGE_NOT_SATISFIABLE,
            S3Error::ServiceUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            S3Error::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
            S3Error::NotImplemented => StatusCode::NOT_IMPLEMENTED,
        }
    }

    /// Menschentext (XML-`<Message>`). Bewusst statisch: interne Details
    /// leaken nie — gleiche Regel wie bei den Config-Rejections.
    pub fn message(self) -> &'static str {
        match self {
            S3Error::NoSuchBucket => "The specified bucket does not exist",
            S3Error::NoSuchKey => "The specified key does not exist",
            S3Error::NoSuchUpload => {
                "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed."
            }
            S3Error::BucketAlreadyExists => {
                "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Please select a different name and try again."
            }
            S3Error::BucketNotEmpty => "The bucket you tried to delete is not empty.",
            S3Error::AccessDenied => "Access Denied",
            S3Error::InvalidAccessKeyId => {
                "The AWS access key ID you provided does not exist in our records."
            }
            S3Error::SignatureDoesNotMatch => {
                "The request signature we calculated does not match the signature you provided. Check your key and signing method."
            }
            S3Error::RequestTimeTooSkewed => {
                "The difference between the request time and the current time is too large."
            }
            S3Error::InvalidRequest => "Invalid Request",
            S3Error::InvalidArgument => "Invalid Argument",
            S3Error::InvalidPart => {
                "One or more of the specified parts could not be found or do not match the upload session."
            }
            S3Error::EntityTooSmall => {
                "Each part except the last one in a multipart upload must be at least 5 MiB."
            }
            S3Error::EntityTooLarge => "The part you provided exceeds the maximum size of 16 MiB.",
            S3Error::MalformedXML => {
                "The XML you provided was not well-formed or did not validate against our published schema."
            }
            S3Error::InvalidRange => "The requested range is not satisfiable",
            S3Error::ServiceUnavailable => "Service temporarily unavailable, try again later",
            S3Error::InternalError => "Internal error on your request",
            S3Error::NotImplemented => "A feature you requested is not implemented",
        }
    }

    /// XML-Koerper (ohne Response-Wrapper) — fuer Tests und Wiederverwendung.
    pub fn to_body(self) -> String {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>\n  <Code>{}</Code>\n  <Message>{}</Message>\n  <RequestId>{}</RequestId>\n</Error>\n",
            self.code(),
            self.message(),
            request_id(),
        )
    }

    /// Vollstaendige XML-Antwort mit frischem RequestId.
    pub fn to_response(self) -> Response {
        (
            self.status(),
            [(header::CONTENT_TYPE, "application/xml")],
            self.to_body(),
        )
            .into_response()
    }
}

/// Zufalls-Request-ID (16 Hex-Zeichen): OS-Zufall ueber `getrandom` —
/// derselbe Pfad wie `users.rs::generate_user`.
pub fn request_id() -> String {
    let mut bytes = [0u8; 8];
    // getrandom 0.4: schreibt in den Puffer, panic nur bei Systemversagen
    // (wie in users.rs dokumentiert).
    getrandom::fill(&mut bytes).expect("kein Zufallsgenerator verfügbar");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Die Status-Mapping-Tabelle ist der Vertrag (task-10-report): jede
    /// Variante auf ihren S3-Spec-Status + Code-Name.
    #[test]
    fn code_und_status_tabelle() {
        let table = [
            (S3Error::NoSuchBucket, 404u16, "NoSuchBucket"),
            (S3Error::NoSuchKey, 404, "NoSuchKey"),
            (S3Error::NoSuchUpload, 404, "NoSuchUpload"),
            (S3Error::BucketAlreadyExists, 409, "BucketAlreadyExists"),
            (S3Error::BucketNotEmpty, 409, "BucketNotEmpty"),
            (S3Error::AccessDenied, 403, "AccessDenied"),
            (S3Error::InvalidAccessKeyId, 403, "InvalidAccessKeyId"),
            (S3Error::SignatureDoesNotMatch, 403, "SignatureDoesNotMatch"),
            (S3Error::RequestTimeTooSkewed, 403, "RequestTimeTooSkewed"),
            (S3Error::InvalidRequest, 400, "InvalidRequest"),
            (S3Error::InvalidArgument, 400, "InvalidArgument"),
            (S3Error::InvalidPart, 400, "InvalidPart"),
            (S3Error::EntityTooSmall, 400, "EntityTooSmall"),
            (S3Error::EntityTooLarge, 400, "EntityTooLarge"),
            (S3Error::MalformedXML, 400, "MalformedXML"),
            (S3Error::InvalidRange, 416, "InvalidRange"),
            (S3Error::ServiceUnavailable, 503, "ServiceUnavailable"),
            (S3Error::InternalError, 500, "InternalError"),
            (S3Error::NotImplemented, 501, "NotImplemented"),
        ];
        for (err, status, code) in table {
            assert_eq!(err.status().as_u16(), status, "{code}: HTTP-Status");
            assert_eq!(err.code(), code, "Code-Name");
        }
    }

    /// Fehler-XML-Form: Error-Wurzel, Code/Message/RequestId, 16-Hex-RequestId.
    #[test]
    fn to_body_form() {
        let body = S3Error::BucketAlreadyExists.to_body();
        assert!(
            body.starts_with("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"),
            "{body}"
        );
        assert!(body.contains("<Error>"), "{body}");
        assert!(body.contains("<Code>BucketAlreadyExists</Code>"), "{body}");
        assert!(body.contains("<Message>"), "{body}");
        let id = body
            .split("<RequestId>")
            .nth(1)
            .unwrap()
            .split("</RequestId>")
            .next()
            .unwrap();
        assert_eq!(id.len(), 16, "RequestId = 16 Hex: {id}");
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
    }

    /// RequestId ist Zufall: 50 Ziehungen ohne Kollision (Chance 2^-64 —
    /// eine Gleichheit waere ein Zufalls-Defekt).
    #[test]
    fn request_id_zufaellig() {
        let mut ids = std::collections::BTreeSet::new();
        for _ in 0..50 {
            let id = request_id();
            assert_eq!(id.len(), 16);
            assert!(
                ids.insert(id),
                "RequestId-Kollision nach {} Ziehungen",
                ids.len()
            );
        }
    }

    /// to_response traegt Status + Content-Type (Kern der Antwort; der
    /// Koerper ist to_body — ohne async-Body-Extraktion im Leaf-Crate pruefbar).
    #[test]
    fn to_response_status_und_content_type() {
        let res = S3Error::NoSuchBucket.to_response();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            res.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/xml"
        );
    }
}
