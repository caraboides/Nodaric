//! Geteilte Identitäts- und Typ-Basis für die Meta-Daten-Ebene (Plan 2).
//!
//! Konvention für openraft: `C::NodeId = NodeId`, `C::Node = NodeInfo`.

pub mod http;
pub mod log_store;
pub mod network;
pub mod types;

pub use http::{
    raft_router, raft_secret_hex, AppliedReport, RaftHttp, RaftHttpState, RaftInstance,
    SnapshotBytes,
};
pub use log_store::LogStore;
pub use network::{authenticated_client, HttpFactory, SnapshotEnvelope};
pub use types::{group_id_for_range, openraft_node_id, GroupId, NodeId, NodeInfo};
