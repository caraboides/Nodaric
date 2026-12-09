//! S3 surface (Plan 3): SigV4 auth layer, S3 user management (Task 8),
//! client-facing bucket routes with XML error format (Task 10), and the
//! object operations Put/Get(+Range)/Head/Delete/Copy + ListObjectsV2
//! (Task 11 — [`objects`], same router / same middleware). Task 12 provides
//! the multipart operations (Create/UploadPart/ListParts/Complete/Abort —
//! [`multipart`], cross-checked on the same object routes). Task 13 builds
//! client acceptance: root mount (`/` + path style) for real aws-cli/rclone/
//! s3fs, aws-chunked decoding ([`chunked`]) and DeleteObjects batch.
//!
//! Trust domain: the secret sits in plaintext in the config state manager —
//! like the raft secret, an internal cluster address; IAM/policy is a
//! documented non-goal. No secret in logs or status (ledger rule).
//!
//! Layer rule: this crate does NOT know `nodaric-config`/`nodaric-meta`
//! (cycle via `S3User` in nodaric-config). The node world wires
//! [`buckets::S3Backend`] (config role + MetaService) into
//! [`routes::s3_router`].

pub mod buckets;
pub mod chunked;
pub mod metrics;
pub mod multipart;
pub mod objects;
pub mod routes;
pub mod sigv4;
pub mod users;
pub mod xml;

pub use buckets::{BucketEntry, S3Backend};
pub use objects::{
    ByteRange, ListOutcome, ListParams, ListedObject, ObjectBody, ObjectGet, ObjectMeta, ObjectPut,
};
pub use routes::s3_router;
pub use sigv4::{parse_authorization, verify_sigv4, Credential, RequestParts, SigV4Error};
pub use users::{generate_user, lookup, masked_secret, valid_access_key, S3User, SecretStatus};
pub use xml::{request_id, S3Error};
