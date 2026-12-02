//! `nodaric-meta` — die Metadaten-Ebene: pro Range-Shard eine eigene
//! OpenRaft-Gruppe, deren State-Machine Objekt-Einträge (`MetaKey -> Version,
//! Wert`) in den geteilten redb-Tabellen von `nodaric-store` hält.
//!
//! Task 7 liefert Typ-Basis (`MetaTypeConfig`, `MetaCmd`, `MetaResp`) und die
//! persistierte State-Machine (`MetaStateMachine`) mit Snapshot-Bau/-Install
//! sowie den Lesehelfern `get`/`list` für die Meta-API (Task 9) und das
//! Prefix-Listing (Task 10). Gruppen-Lebenszyklus (`MetaService`) folgt in
//! Task 8.

pub mod sm;

pub use nodaric_raftbase::{GroupId, NodeId, NodeInfo};
pub use sm::{
    ListEntry, MetaCmd, MetaRaft, MetaResp, MetaStateMachine, MetaTypeConfig, MetaValue,
    SnapshotData, SM_STATE_TABLE,
};
