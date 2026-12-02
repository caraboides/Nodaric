//! Konfigurations-Gruppe: die verbindliche Sicht auf Cluster-Mitglieder und
//! Shard-Grenzen. Eine eigene OpenRaft-Gruppe (3 Replikate), damit Join und
//! Shard-Zuschnitt erst nach Commit sichtbar sind — nicht über Gossip.
//!
//! Plan 1 betreibt die Gruppe in einem Prozess (Tests); HTTP-Transport und
//! Persistenz kommen mit dem Metadaten-Plan.

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::sync::{Arc, LazyLock, RwLock};

use futures::stream::TryStreamExt;
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::Backoff;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::type_config::alias::{
    LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{BasicNode, Config, LogState, RaftTypeConfig, Snapshot, StoredMembership};
use openraft::{OptionalSend, RaftNetworkV2};
use serde::{Deserialize, Serialize};

pub type NodeId = u64;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = ConfigCmd,
        R = ConfigResponse,
        Node = BasicNode,
);

/// Ein beitretender Node, über die Gruppe committet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerWire {
    /// 32 Hex-Zeichen (nodaric_core::identity::NodeId)
    pub node_id: String,
    pub public_key: String,
    pub addr: String,
    pub metadata_weight: u16,
    pub data_weight: u16,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ConfigCmd {
    #[error("Join({node_id})", node_id = .0.node_id)]
    Join(PeerWire),
    #[error("Remove({node_id})")]
    Remove { node_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigResponse;

impl fmt::Display for ConfigResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ok")
    }
}

/// Verbindliche Mitglieder- und Shard-Sicht. In Plan 1 die Mitgliederliste;
/// Range-Einträge kommen mit dem Metadaten-Plan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    pub members: BTreeMap<String, PeerWire>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("kein Leader erreichbar")]
    NoLeader,
    #[error("Schreibvorgang fehlgeschlagen: {0}")]
    Write(String),
}

// ---------------------------------------------------------------------------
// In-Memory-Log-Store (volatile; Persistenz folgt im Metadaten-Plan)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct LogInner<C: RaftTypeConfig> {
    last_purged: Option<LogIdOf<C>>,
    log: BTreeMap<u64, C::Entry>,
    committed: Option<LogIdOf<C>>,
    vote: Option<VoteOf<C>>,
}

impl<C: RaftTypeConfig> Default for LogInner<C> {
    fn default() -> Self {
        Self {
            last_purged: None,
            log: BTreeMap::new(),
            committed: None,
            vote: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LogStore<C: RaftTypeConfig> {
    inner: Arc<tokio::sync::Mutex<LogInner<C>>>,
}

impl<C: RaftTypeConfig> RaftLogReader<C> for LogStore<C>
where
    C::Entry: Clone,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(inner.log.range(range).map(|(_, v)| v.clone()).collect())
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        Ok(self.inner.lock().await.vote.clone())
    }
}

impl<C: RaftTypeConfig> RaftLogStorage<C> for LogStore<C>
where
    C::Entry: Clone,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let inner = self.inner.lock().await;
        let last = inner.log.iter().next_back().map(|(_, e)| e.log_id());
        let last = last.or_else(|| inner.last_purged.clone());
        Ok(LogState {
            last_purged_log_id: inner.last_purged.clone(),
            last_log_id: last,
        })
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        self.inner.lock().await.committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
        Ok(self.inner.lock().await.committed.clone())
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        self.inner.lock().await.vote = Some(vote.clone());
        Ok(())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = C::Entry>,
    {
        {
            let mut inner = self.inner.lock().await;
            for entry in entries {
                inner.log.insert(entry.index(), entry);
            }
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let start = last_log_id.map(|id| id.index() + 1).unwrap_or(0);
        let keys: Vec<u64> = {
            let inner = self.inner.lock().await;
            inner.log.range(start..).map(|(k, _)| *k).collect()
        };
        let mut inner = self.inner.lock().await;
        for k in keys {
            inner.log.remove(&k);
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        let mut inner = self.inner.lock().await;
        inner.last_purged = Some(log_id.clone());
        let keys: Vec<u64> = inner
            .log
            .range(..=log_id.index())
            .map(|(k, _)| *k)
            .collect();
        for k in keys {
            inner.log.remove(&k);
        }
        Ok(())
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }
}

// ---------------------------------------------------------------------------
// State Machine
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StateMachineData {
    pub members: BTreeMap<String, PeerWire>,
}

#[derive(Debug, Default)]
struct SmInner {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    state: StateMachineData,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

#[derive(Clone, Debug, Default)]
pub struct StateMachineStore(Arc<tokio::sync::Mutex<SmInner>>);

pub type SnapshotData = Cursor<Vec<u8>>;

impl StateMachineStore {
    pub async fn shard_map(&self) -> ShardMap {
        ShardMap {
            members: self.0.lock().await.state.members.clone(),
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, SnapshotData>, io::Error> {
        let mut inner = self.0.lock().await;
        let data = serde_json::to_vec(&inner.state)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: inner.last_applied.clone(),
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some((meta.clone(), data.clone()));
        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let inner = self.0.lock().await;
        Ok((inner.last_applied.clone(), inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut inner = self.0.lock().await;
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id().clone();
            let payload = entry.payload;
            inner.last_applied = Some(log_id.clone());
            match payload {
                openraft::EntryPayload::Normal(ConfigCmd::Join(peer)) => {
                    inner.state.members.insert(peer.node_id.clone(), peer);
                }
                openraft::EntryPayload::Normal(ConfigCmd::Remove { node_id }) => {
                    inner.state.members.remove(&node_id);
                }
                openraft::EntryPayload::Membership(mem) => {
                    inner.last_membership = StoredMembership::new(Some(log_id), mem);
                }
                openraft::EntryPayload::Blank => {}
            }
            if let Some(responder) = responder {
                responder.send(ConfigResponse);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let state: StateMachineData = serde_json::from_slice(&data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut inner = self.0.lock().await;
        inner.last_applied = meta.last_log_id.clone();
        inner.last_membership = meta.last_membership.clone();
        inner.state = state;
        inner.snapshot = Some((meta.clone(), data));
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, SnapshotData>>, io::Error> {
        let inner = self.0.lock().await;
        Ok(inner.snapshot.as_ref().map(|(meta, data)| Snapshot {
            meta: meta.clone(),
            snapshot: Cursor::new(data.clone()),
        }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

// ---------------------------------------------------------------------------
// In-Process-Netz (taggt nach Testlauf, damit parallele Tests sich nicht stören)
// ---------------------------------------------------------------------------

static REGISTRY: LazyLock<RwLock<BTreeMap<(u64, NodeId), Arc<Raft>>>> =
    LazyLock::new(|| RwLock::new(BTreeMap::new()));
static NEXT_TAG: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub type Raft = openraft::Raft<TypeConfig, StateMachineStore>;

fn lookup(tag: u64, target: NodeId) -> Option<Arc<Raft>> {
    REGISTRY.read().unwrap().get(&(tag, target)).cloned()
}

#[derive(Clone)]
struct Network {
    #[allow(dead_code)] // nur im Test zur Register-Cleanup
    tag: u64,
    target: NodeId,
}

impl RaftNetworkV2<TypeConfig> for Network {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let raft = lookup(self.tag, self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&io::Error::other(
                "node nicht registriert",
            )))
        })?;
        raft.append_entries(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&io::Error::other(e.to_string()))))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = lookup(self.tag, self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&io::Error::other(
                "node nicht registriert",
            )))
        })?;
        raft.vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&io::Error::other(e.to_string()))))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = lookup(self.tag, self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&io::Error::other(
                "node nicht registriert",
            )))
        })?;
        raft.pre_vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&io::Error::other(e.to_string()))))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, SnapshotData>,
        _cancel: impl std::future::Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let raft = lookup(self.tag, self.target).ok_or_else(|| {
            StreamingError::Unreachable(Unreachable::new(&io::Error::other(
                "node nicht registriert",
            )))
        })?;
        raft.install_full_snapshot(vote, snapshot)
            .await
            .map_err(|e| {
                StreamingError::Unreachable(Unreachable::new(&io::Error::other(e.to_string())))
            })
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = lookup(self.tag, self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&io::Error::other(
                "node nicht registriert",
            )))
        })?;
        raft.handle_transfer_leader(req)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&io::Error::other(e.to_string()))))
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(
            std::time::Duration::from_millis(50),
        )))
    }
}

#[derive(Clone)]
struct Factory {
    #[allow(dead_code)] // nur im Test zur Register-Cleanup
    tag: u64,
}

impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Network;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        Network {
            tag: self.tag,
            target,
        }
    }
}

// ---------------------------------------------------------------------------
// ConfigGroup
// ---------------------------------------------------------------------------

/// Die Konfigurations-Raft-Gruppe. `shard_map()` liest die Leadersicht;
/// Änderungen sind erst nach `join()`-Rückkehr (Commit) sichtbar.
pub struct ConfigGroup {
    #[allow(dead_code)] // nur im Test zur Register-Cleanup
    tag: u64,
    leader: Arc<Raft>,
    sm: StateMachineStore,
    _rafts: Vec<Arc<Raft>>,
}

impl ConfigGroup {
    /// Startet drei Mitglieder in diesem Prozess und initiiert die Gruppe.
    pub async fn bootstrap(members: [NodeId; 3]) -> Result<Self, ConfigError> {
        let tag = NEXT_TAG.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let config = Arc::new(
            Config {
                heartbeat_interval: 100,
                election_timeout_min: 300,
                election_timeout_max: 600,
                max_in_snapshot_log_to_keep: 0,
                ..Default::default()
            }
            .validate()
            .expect("config gültig"),
        );

        let nodes: BTreeMap<NodeId, BasicNode> = members
            .iter()
            .map(|id| {
                (
                    *id,
                    BasicNode {
                        addr: id.to_string(),
                    },
                )
            })
            .collect();

        let mut rafts = Vec::new();
        let mut leader: Option<Arc<Raft>> = None;
        let mut leader_sm: Option<StateMachineStore> = None;
        for id in members {
            let sm = StateMachineStore::default();
            let raft = Arc::new(
                openraft::Raft::new(
                    id,
                    config.clone(),
                    Factory { tag },
                    LogStore::default(),
                    sm.clone(),
                )
                .await
                .map_err(|e| ConfigError::Write(e.to_string()))?,
            );
            REGISTRY.write().unwrap().insert((tag, id), raft.clone());
            if id == members[0] {
                raft.initialize(nodes.clone()).await.ok();
                leader = Some(raft.clone());
                leader_sm = Some(sm);
            }
            rafts.push(raft);
        }

        let leader = leader.expect("members[0]");
        // Auf etablierte Leaderschaft warten (max. 10 s).
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let is_leader = {
                let rx = leader.metrics();
                let metrics = rx.borrow_watched();
                metrics.current_leader == Some(members[0])
                    && matches!(metrics.state, openraft::ServerState::Leader)
            };
            if is_leader {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::NoLeader);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        Ok(Self {
            tag,
            leader,
            sm: leader_sm.unwrap(),
            _rafts: rafts,
        })
    }

    /// Derzeitige committete Sicht (read-your-writes über den Leader).
    pub async fn shard_map(&self) -> ShardMap {
        self.sm.shard_map().await
    }

    /// Fügt ein Mitglied hinzu; kehrt erst nach Commit zurück.
    pub async fn join(&mut self, entry: PeerWire) -> Result<(), ConfigError> {
        self.leader
            .client_write(ConfigCmd::Join(entry))
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(id: &str) -> PeerWire {
        PeerWire {
            node_id: id.into(),
            public_key: "k".into(),
            addr: "127.0.0.1:9001".into(),
            metadata_weight: 5000,
            data_weight: 5000,
            generation: 1,
        }
    }

    #[tokio::test]
    async fn join_is_only_visible_after_commit() {
        let mut group = ConfigGroup::bootstrap([1, 2, 3]).await.unwrap();
        let new_node = peer("dddd");
        assert!(!group
            .shard_map()
            .await
            .members
            .contains_key(&new_node.node_id));
        group.join(new_node.clone()).await.unwrap();
        assert!(group.shard_map().await.members.contains_key("dddd"));
        // Aufräumen: Register-Einträge des Laufs entfernen.
        REGISTRY
            .write()
            .unwrap()
            .retain(|(t, _), _| *t != group.tag);
    }
}
