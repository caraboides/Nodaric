//! `nodaric-meta` — die Metadaten-Ebene: pro Range-Shard eine eigene
//! OpenRaft-Gruppe, deren State-Machine Objekt-Einträge (`MetaKey -> Version,
//! Wert`) in den geteilten redb-Tabellen von `nodaric-store` hält.
//!
//! Task 7 liefert Typ-Basis (`MetaTypeConfig`, `MetaCmd`, `MetaResp`) und die
//! persistierte State-Machine (`MetaStateMachine`) mit Snapshot-Bau/-Install
//! sowie den Lesehelfern `get`/`list` für die Meta-API (Task 9) und das
//! Prefix-Listing (Task 10). Task 8 ergänzt den Gruppen-Lebenszyklus
//! (`MetaService`). Task 4 (Plan 3) liefert die Objekt-Schemata
//! (`ObjectRegister`, `Manifest`, JSON-Codecs, `object_key`) und das
//! reservierte Upload-Praefix (`UPLOADS_PREFIX` — die oeffentliche API
//! sperrt `!`). Task 7 (Plan 3) liefert `gc_chunks`: den koordinators-
//! gesteuerten Waisen-Sweep der Datenbene (Referenz-Scan ueber alle
//! Register-Gruppen + Grace — Details am Modul). Task 12 (Plan 3) liefert
//! `uploads`: die Session-Zeilen-Codecs unter `!uploads/` (Multipart-Upload)
//! und die Sweeper-Erweiterung in `gc_chunks` (Session-Expiry — die
//! Task-7-Blocker-Bedingung: eine Session-Zeile darf den GC nicht
//! dauerhaft einfrieren).

pub mod api;
pub mod gc_chunks;
pub mod group_gc;
pub mod object;
pub mod replace;
pub mod service;
pub mod sm;
pub mod split;
pub mod uploads;

pub use gc_chunks::SweepReport;
pub use group_gc::GcReport;
pub use nodaric_raftbase::{GroupId, NodeId, NodeInfo};
pub use object::{
    manifest_bytes, object_key, parse_manifest, parse_register, register_bytes, Manifest,
    ManifestEntry, ObjectRegister, UPLOADS_PREFIX,
};
pub use service::{meta_group_key, GroupHandle, GroupStats, MetaError, MetaService, StatsResp};
pub use sm::{
    read_counters, ListEntry, MetaCmd, MetaRaft, MetaResp, MetaStateMachine, MetaTypeConfig,
    MetaValue, QuiesceGate, SmCounters, SnapshotData, GATE_TTL, SM_STATE_TABLE,
};
pub use split::{
    compute_plan, find_leader, plan_matches, witness_matches, SplitDriver, SplitError, SplitPlan,
    COMMIT_ATTEMPTS,
};
pub use uploads::{parse_session, session_bytes, session_key, PartMeta, SessionPhase, SessionRow};
