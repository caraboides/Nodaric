//! `nodaric-meta` — die Metadaten-Ebene: pro Range-Shard eine eigene
//! OpenRaft-Gruppe, deren State-Machine Objekt-Einträge (`MetaKey -> Version,
//! Wert`) in den geteilten redb-Tabellen von `nodaric-store` hält.
//!
//! Task 7 liefert Typ-Basis (`MetaTypeConfig`, `MetaCmd`, `MetaResp`) und die
//! persistierte State-Machine (`MetaStateMachine`) mit Snapshot-Bau/-Install
//! sowie den Lesehelfern `get`/`list` für die Meta-API (Task 9) und das
//! Prefix-Listing (Task 10). Task 8 ergänzt den Gruppen-Lebenszyklus
//! (`MetaService`).

pub mod api;
pub mod group_gc;
pub mod replace;
pub mod service;
pub mod sm;
pub mod split;

pub use group_gc::GcReport;
pub use nodaric_raftbase::{GroupId, NodeId, NodeInfo};
pub use service::{meta_group_key, GroupHandle, GroupStats, MetaError, MetaService, StatsResp};
pub use sm::{
    read_counters, ListEntry, MetaCmd, MetaRaft, MetaResp, MetaStateMachine, MetaTypeConfig,
    MetaValue, QuiesceGate, SmCounters, SnapshotData, GATE_TTL, MEDIAN_SCAN_BOUND, SM_STATE_TABLE,
};
pub use split::{
    compute_plan, find_leader, plan_matches, witness_matches, SplitDriver, SplitError, SplitPlan,
    COMMIT_ATTEMPTS,
};
