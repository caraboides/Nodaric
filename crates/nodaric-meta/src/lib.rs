//! `nodaric-meta` — the metadata layer: one OpenRaft group per range shard,
//! whose state machine keeps object entries (`MetaKey -> version, value`)
//! in the shared redb tables of `nodaric-store`.
//!
//! Task 7 provides the type basis (`MetaTypeConfig`, `MetaCmd`, `MetaResp`)
//! and the persisted state machine (`MetaStateMachine`) with snapshot
//! build/install, plus the read helpers `get`/`list` for the meta API
//! (Task 9) and prefix listing (Task 10). Task 8 adds the group lifecycle
//! (`MetaService`). Task 4 (Plan 3) provides the object schemas
//! (`ObjectRegister`, `Manifest`, JSON codecs, `object_key`) and the
//! reserved upload prefix (`UPLOADS_PREFIX` — the public API blocks `!`).
//! Task 7 (Plan 3) provides `gc_chunks`: the coordinator-driven orphan
//! sweep of the data layer (reference scan over all register groups +
//! grace — details in the module). Task 12 (Plan 3) provides `uploads`:
//! the session-row codecs under `!uploads/` (multipart upload) and the
//! sweeper extension in `gc_chunks` (session expiry — the Task-7 blocker
//! condition: a session row must not freeze the GC for good).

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
