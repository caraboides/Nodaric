//! S3-Oberflaeche (Plan 3): SigV4-Authentiksschicht, S3-Benutzerverwaltung
//! (Task 8) und die client-facing Bucket-Routen mit XML-Fehlerformat
//! (Task 10). Tasks 11-13 bauen Objekt-Routen und Client-Akzeptanz darauf.
//!
//! Vertrauensdomaene: das Secret liegt im Klartext im Config-State-Manager —
//! wie das raft-secret eine interne Cluster-Adresse; IAM/Policy ist ein
//! dokumentiertes Non-Goal. Kein Secret in Logs oder Status (Ledger-Regel).
//!
//! Schicht-Regel: dieses Crate kennt `nodaric-config`/`nodaric-meta` NICHT
//! (Zyklus ueber `S3User` in nodaric-config). Die Knoten-Welt verdrahtet
//! [`buckets::S3Backend`] (Config-Rolle + MetaService) an [`routes::s3_router`].

pub mod buckets;
pub mod routes;
pub mod sigv4;
pub mod users;
pub mod xml;

pub use buckets::{BucketEntry, S3Backend};
pub use routes::s3_router;
pub use sigv4::{parse_authorization, verify_sigv4, Credential, RequestParts, SigV4Error};
pub use users::{generate_user, lookup, masked_secret, S3User};
pub use xml::{request_id, S3Error};
