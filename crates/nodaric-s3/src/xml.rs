//! S3 error format (Plan 3, Task 10): `<Error><Code/><Message/><RequestId/></Error>`
//! with the HTTP status mapping of the S3 spec. The code names are the
//! S3 spec names (aws-cli/botocore/s3fs parse exactly these); the full
//! table config code -> S3 code lives in the task-10 report.
//!
//! RequestId: random hex per error response (OS randomness like `users.rs`).

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};

/// S3 error codes of this surface with their HTTP status (S3 spec).
/// Each variant is one row of the mapping table in the task-10 report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3Error {
    /// 404 — bucket does not exist (config code `not_found`).
    NoSuchBucket,
    /// 404 — object key does not exist (Task 11: GET/HEAD/copy source).
    /// DELETE stays deliberately always 204 (S3 idempotency).
    NoSuchKey,
    /// 404 — upload session does not exist (or is completed/
    /// aborted — Task 12: ListParts/UploadPart/Complete/Abort on
    /// unknown or dead uploadId).
    NoSuchUpload,
    /// 409 — bucket already exists (config code `already_exists`).
    BucketAlreadyExists,
    /// 409 — bucket is not empty (emptiness rule, Ledger H-a: DeleteBucket
    /// lists the object register before RemoveBucket commits).
    BucketNotEmpty,
    /// 403 — request unsigned or credential does not match the user.
    AccessDenied,
    /// 403 — access key is not in the user register.
    InvalidAccessKeyId,
    /// 403 — signature check failed (wrong secret).
    SignatureDoesNotMatch,
    /// 403 — x-amz-date outside the ±15-minute window (Plan 5,
    /// Task 9: skew/replay bound of the LAN surface).
    RequestTimeTooSkewed,
    /// 400 — malformed request: malformed SigV4 data, empty name,
    /// config code `invalid_factor`/`invalid`; Task 11: malformed
    /// list parameters (delimiter/max-keys/NUL in prefix/token); Task 12:
    /// malformed multipart query (uploadId/partNumber).
    InvalidRequest,
    /// 400 — bucket name violates the S3 naming rules (Ceph s3-tests
    /// expect this code, not InvalidRequest): 3-63 chars, [a-z0-9.-],
    /// labels start/end alphanumeric, not IP-like.
    InvalidBucketName,
    /// 400 — invalid argument value (Task 12: partNumber outside
    /// 1..=10000, uploadId with `/`/NUL/empty).
    InvalidArgument,
    /// 400 — part spec in the complete request does not match the session
    /// (number/ETag/order/count — Task 12).
    InvalidPart,
    /// 400 — non-last part under 5 MiB (S3 rule, checked at complete
    /// — Task 12).
    EntityTooSmall,
    /// 400 — part larger than 16 MiB (one part = one fragment — Task 12).
    EntityTooLarge,
    /// 400 — malformed CompleteMultipartUpload XML (Task 12).
    MalformedXML,
    /// 416 — range not satisfiable (Task 11: GET with invalid range).
    InvalidRange,
    /// 503 — retryable: no leader, shard not locally replicated, or
    /// nodes without `[raft]` layer (S3 surface without config plane).
    ServiceUnavailable,
    /// 500 — internal error.
    InternalError,
    /// 501 — operation not yet implemented (GET bucket `?uploads` =
    /// ListMultipartUploads; fixwave C1 — earlier the request fell through to
    /// ListObjects V1).
    NotImplemented,
}

impl S3Error {
    /// Code name per S3 spec (XML `<Code>` value).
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
            S3Error::InvalidBucketName => "InvalidBucketName",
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

    /// HTTP status per S3 spec.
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
            S3Error::InvalidBucketName
            | S3Error::InvalidRequest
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

    /// Human text (XML `<Message>`). Deliberately static: internal details
    /// never leak — same rule as the config rejections.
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
            S3Error::InvalidBucketName => "The specified bucket is not valid.",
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

    /// XML body (without response wrapper) — for tests and reuse.
    pub fn to_body(self) -> String {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>\n  <Code>{}</Code>\n  <Message>{}</Message>\n  <RequestId>{}</RequestId>\n</Error>\n",
            self.code(),
            self.message(),
            request_id(),
        )
    }

    /// Full XML response with fresh RequestId.
    pub fn to_response(self) -> Response {
        (
            self.status(),
            [(header::CONTENT_TYPE, "application/xml")],
            self.to_body(),
        )
            .into_response()
    }
}

/// Random request ID (16 hex chars): OS randomness via `getrandom` —
/// same path as `users.rs::generate_user`.
pub fn request_id() -> String {
    let mut bytes = [0u8; 8];
    // getrandom 0.4: writes into the buffer, panics only on system failure
    // (as documented in users.rs).
    getrandom::fill(&mut bytes).expect("no random generator available");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The status mapping table is the contract (task-10 report): every
    /// variant on its S3 spec status + code name.
    #[test]
    fn code_and_status_table() {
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
            (S3Error::InvalidBucketName, 400, "InvalidBucketName"),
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
            assert_eq!(err.status().as_u16(), status, "{code}: HTTP status");
            assert_eq!(err.code(), code, "code name");
        }
    }

    /// Error XML form: Error root, Code/Message/RequestId, 16-hex RequestId.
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
        assert_eq!(id.len(), 16, "RequestId = 16 hex: {id}");
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
    }

    /// RequestId is random: 50 draws without collision (chance 2^-64 —
    /// one equality would be a randomness defect).
    #[test]
    fn request_id_random() {
        let mut ids = std::collections::BTreeSet::new();
        for _ in 0..50 {
            let id = request_id();
            assert_eq!(id.len(), 16);
            assert!(
                ids.insert(id),
                "RequestId collision after {} draws",
                ids.len()
            );
        }
    }

    /// to_response carries status + content type (core of the response; the
    /// body is to_body — without async body extraction in the leaf crate
    /// checkable).
    #[test]
    fn to_response_status_and_content_type() {
        let res = S3Error::NoSuchBucket.to_response();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            res.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/xml"
        );
    }
}
