//! S3-Authentiksschicht (Plan 3, Task 8): SigV4-Verifizierung und
//! S3-Benutzerverwaltung fuer die kuenftige S3-Oberflaeche (Tasks 10-13
//! bauen ihre Routen darauf auf).
//!
//! Vertrauensdomaene: das Secret liegt im Klartext im Config-State-Manager —
//! wie das raft-secret eine interne Cluster-Adresse; IAM/Policy ist ein
//! dokumentiertes Non-Goal. Kein Secret in Logs oder Status (Ledger-Regel).

pub mod sigv4;
pub mod users;

pub use sigv4::{parse_authorization, verify_sigv4, Credential, RequestParts, SigV4Error};
pub use users::{generate_user, lookup, masked_secret, S3User};
