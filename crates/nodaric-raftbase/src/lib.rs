//! Geteilte Identitäts- und Typ-Basis für die Meta-Daten-Ebene (Plan 2).
//!
//! Konvention für openraft: `C::NodeId = NodeId`, `C::Node = NodeInfo`.

pub mod log_store;
pub mod types;

pub use types::{group_id_for_range, openraft_node_id, GroupId, NodeId, NodeInfo};
