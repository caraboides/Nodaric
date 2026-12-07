//! S3-Oberflaeche (Plan 3): SigV4-Authentiksschicht, S3-Benutzerverwaltung
//! (Task 8), die client-facing Bucket-Routen mit XML-Fehlerformat (Task 10)
//! und die Objekt-Operationen Put/Get(+Range)/Head/Delete/Copy +
//! ListObjectsV2 (Task 11 — [`objects`], am selben Router/gegene dieselbe
//! Middleware). Task 12 liefert die Multipart-Operationen
//! (Create/UploadPart/ListParts/Complete/Abort — [`multipart`], gegengecheckt
//! an denselben Objekt-Routen). Task 13 baut die Client-Akzeptanz: Root-Mount
//! (`/` + Path-Style) fuer echte aws-cli/rclone/s3fs, aws-chunked-Dekodierung
//! ([`chunked`]) und DeleteObjects-Batch.
//!
//! Vertrauensdomaene: das Secret liegt im Klartext im Config-State-Manager —
//! wie das raft-secret eine interne Cluster-Adresse; IAM/Policy ist ein
//! dokumentiertes Non-Goal. Kein Secret in Logs oder Status (Ledger-Regel).
//!
//! Schicht-Regel: dieses Crate kennt `nodaric-config`/`nodaric-meta` NICHT
//! (Zyklus ueber `S3User` in nodaric-config). Die Knoten-Welt verdrahtet
//! [`buckets::S3Backend`] (Config-Rolle + MetaService) an [`routes::s3_router`].

pub mod buckets;
pub mod chunked;
pub mod multipart;
pub mod objects;
pub mod routes;
pub mod sigv4;
pub mod users;
pub mod xml;

pub use buckets::{BucketEntry, S3Backend};
pub use objects::{
    ByteRange, ListOutcome, ListParams, ListedObject, ObjectGet, ObjectMeta, ObjectPut,
};
pub use routes::s3_router;
pub use sigv4::{parse_authorization, verify_sigv4, Credential, RequestParts, SigV4Error};
pub use users::{generate_user, lookup, masked_secret, valid_access_key, S3User};
pub use xml::{request_id, S3Error};
