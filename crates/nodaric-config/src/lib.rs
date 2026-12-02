//! Konfigurations-Gruppe: die verbindliche Sicht auf Cluster-Mitglieder und
//! Shard-Grenzen. Eine eigene OpenRaft-Gruppe (3 Replikate), damit Join und
//! Shard-Zuschnitt erst nach Commit sichtbar sind — nicht über Gossip.
//!
//! Plan 2 stellt die Gruppe auf den echten Stapel um: 16-Byte-`NodeId` und
//! `NodeInfo` aus `nodaric-raftbase`, persistenter `LogStore` (redb-Datei
//! `<store_dir>/config.redb`), HTTP-Transport (`HttpFactory`, Gruppen-Key
//! `"config"`) und die Bring-up-Regel aus Spec §4: die ersten drei Nodes sind
//! Mitglieder, der Bootstrapper (niedrigste Node-ID) ruft `initialize()`
//! genau einmal, wenn die Gruppe uninitialisiert ist.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::stream::TryStreamExt;
use nodaric_raftbase::{
    authenticated_client, group_id_for_range, raft_router, HttpFactory, LogStore, RaftHttpState,
    RaftInstance, SnapshotBytes,
};
use nodaric_store::{group_key, Store, SM_TABLE};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::errors::ClientWriteError;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{Config, OptionalSend, Raft, ServerState, StoredMembership};
use serde::{Deserialize, Serialize};

// Identitäten kommen jetzt aus raftbase (16 Byte, nicht mehr u64).
pub use nodaric_raftbase::{GroupId, NodeId, NodeInfo};

openraft::declare_raft_types!(
    pub TypeConfig:
        NodeId = NodeId,
        Node = NodeInfo,
        D = ConfigCmd,
        R = ConfigResponse,
);

/// Stable Gruppen-ID der Config-Gruppe in den geteilten redb-Tabellen: gleiches
/// BLAKE3-Schema wie die Shard-Gruppen, Eingang hier ist der Gruppenname (die
/// Config-Gruppe ist kein Range-Shard).
pub fn config_group() -> GroupId {
    static GROUP: LazyLock<GroupId> = LazyLock::new(|| group_id_for_range(b"config"));
    *GROUP
}

/// Pfad der Config-Redb innerhalb des Store-Verzeichnisses.
pub fn config_store_path(store_dir: &Path) -> std::path::PathBuf {
    store_dir.join("config.redb")
}

/// Gruppen-Key der Config-Gruppe auf dem HTTP-Transport.
pub const HTTP_GROUP: &str = "config";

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
    #[error("Schreibvorgang/Lesung nur am Leader — weiterleiten an {0:?}")]
    ForwardToLeader(Option<NodeId>),
    #[error("Schreibvorgang fehlgeschlagen: {0}")]
    Write(String),
    #[error("Speicherfehler: {0}")]
    Storage(String),
}

impl From<io::Error> for ConfigError {
    fn from(e: io::Error) -> Self {
        ConfigError::Storage(e.to_string())
    }
}

fn storage_err<E: fmt::Display>(e: E) -> ConfigError {
    ConfigError::Storage(e.to_string())
}

// ---------------------------------------------------------------------------
// State Machine (persistiert den angewandten Zustand in der redb-Datei)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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

/// Persistierte Zeile des angewandten Zustands: eine Zeile in `SM_TABLE`
/// (Gruppen-Präfix ++ `"applied"`). Die Raft-Log-Einträge liegen getrennt im
/// `LogStore` (STATE/LOG-Tabelle) — hier lebt nur die Anwendungs-Sicht.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
struct SmPersist {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    state: StateMachineData,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

#[derive(Clone)]
pub struct StateMachineStore {
    inner: Arc<tokio::sync::Mutex<SmInner>>,
    store: Arc<Store>,
    group: GroupId,
}

pub type SnapshotData = SnapshotBytes;

impl StateMachineStore {
    /// Oeffnet die SM über die geteilte Datenbank und liest den persistierten
    /// angewandten Zustand (fehlende Zeile = frische Gruppe).
    pub fn open(store: Arc<Store>, group: GroupId) -> Result<Self, io::Error> {
        let inner = load_persisted(&store, group)?;
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            store,
            group,
        })
    }

    fn row_key(&self) -> Vec<u8> {
        group_key(self.group.0, b"applied")
    }

    /// Schreibt den SM-Zustand in EINER Transaktion und committet (fsync vor
    /// Rückkehr) — aufrufbar nur mit gehaltenem `inner`-Lock.
    fn persist_locked(&self, inner: &SmInner) -> Result<(), io::Error> {
        let json = serde_json::to_vec(&SmPersist {
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            state: inner.state.clone(),
            snapshot: inner.snapshot.clone(),
        })
        .map_err(io_err)?;
        let tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
            table
                .insert(&self.row_key()[..], json.as_slice())
                .map_err(io_err)?;
        }
        tx.commit().map_err(io_err)
    }

    pub async fn shard_map(&self) -> ShardMap {
        ShardMap {
            members: self.inner.lock().await.state.members.clone(),
        }
    }
}

fn io_err<E: fmt::Display>(e: E) -> io::Error {
    io::Error::other(e.to_string())
}

fn load_persisted(store: &Store, group: GroupId) -> Result<SmInner, io::Error> {
    let rx = store.reader().map_err(io_err)?;
    let table = match rx.open_table(SM_TABLE) {
        Ok(t) => t,
        // Frische Datei: noch keine SM-Zeile.
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(SmInner::default()),
        Err(e) => return Err(io_err(e)),
    };
    let Some(bytes) = table
        .get(&group_key(group.0, b"applied")[..])
        .map_err(io_err)?
    else {
        return Ok(SmInner::default());
    };
    let persist: SmPersist = serde_json::from_slice(bytes.value()).map_err(io_err)?;
    Ok(SmInner {
        last_applied: persist.last_applied,
        last_membership: persist.last_membership,
        state: persist.state,
        snapshot: persist.snapshot,
    })
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, SnapshotData>, io::Error> {
        let mut inner = self.inner.lock().await;
        let data = serde_json::to_vec(&inner.state).map_err(io_err)?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: inner.last_applied,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some((meta.clone(), data.clone()));
        // Snapshot-Marker mit fsync — purge-Ablauf und Rejoin dürfen nicht auf
        // einem Zustand ohne Snapshot-Zeile aufsetzen.
        self.persist_locked(&inner)?;
        Ok(SnapshotOf::<TypeConfig, SnapshotData> {
            meta,
            snapshot: SnapshotBytes::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut responders = Vec::new();
        {
            let mut inner = self.inner.lock().await;
            while let Some((entry, responder)) = entries.try_next().await? {
                let log_id = entry.log_id();
                inner.last_applied = Some(log_id);
                match entry.payload {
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
                responders.push(responder);
            }
            // fsync-before-reply: ein OK an den Client steht erst auf Disk,
            // wenn der angewandte Zustand committet ist.
            self.persist_locked(&inner)?;
        }
        for responder in responders.into_iter().flatten() {
            responder.send(ConfigResponse);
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
        let mut inner = self.inner.lock().await;
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.state = state;
        inner.snapshot = Some((meta.clone(), data));
        self.persist_locked(&inner)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, SnapshotData>>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(inner
            .snapshot
            .as_ref()
            .map(|(meta, data)| SnapshotOf::<TypeConfig, SnapshotData> {
                meta: meta.clone(),
                snapshot: SnapshotBytes::new(data.clone()),
            }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

// ---------------------------------------------------------------------------
// ConfigRole
// ---------------------------------------------------------------------------

pub type ConfigRaft = Raft<TypeConfig, StateMachineStore>;

fn raft_config() -> Arc<Config> {
    Arc::new(
        Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            max_in_snapshot_log_to_keep: 0,
            ..Default::default()
        }
        .validate()
        .expect("openraft-Konfiguration gültig"),
    )
}

/// Eine Rolle der Config-Gruppe: eigener Raft-Core + HTTP-Router auf einem
/// echten Listener, persistenter Log und SM in einer redb-Datei.
pub struct ConfigRole {
    id: NodeId,
    raft: Arc<ConfigRaft>,
    sm: StateMachineStore,
    store: Arc<Store>,
    members: BTreeMap<NodeId, NodeInfo>,
    addr: SocketAddr,
    secret: [u8; 32],
    server: Option<tokio::task::JoinHandle<()>>,
}

impl ConfigRole {
    /// Startet die Rolle und bindet den HTTP-Router an `bind`.
    pub async fn start(
        node: NodeId,
        bind: SocketAddr,
        members: BTreeMap<NodeId, NodeInfo>,
        store_dir: &Path,
        raft_secret: [u8; 32],
    ) -> Result<Self, ConfigError> {
        let listener = tokio::net::TcpListener::bind(bind)
            .await
            .map_err(storage_err)?;
        Self::start_with_listener(node, listener, members, store_dir, raft_secret).await
    }

    /// Wie [`start`](Self::start), aber mit vorab gebundenem Listener — so
    /// kennen Tests die Adresse, bevor die Membership-Karte gebaut wird, und
    /// der Port verfällt nicht zwischen Bind und Use.
    pub async fn start_with_listener(
        node: NodeId,
        listener: tokio::net::TcpListener,
        members: BTreeMap<NodeId, NodeInfo>,
        store_dir: &Path,
        raft_secret: [u8; 32],
    ) -> Result<Self, ConfigError> {
        std::fs::create_dir_all(store_dir).map_err(storage_err)?;
        let store = Arc::new(Store::open(&config_store_path(store_dir)).map_err(storage_err)?);
        let log_store = LogStore::<TypeConfig>::new(store.clone(), config_group());
        let sm = StateMachineStore::open(store.clone(), config_group()).map_err(storage_err)?;
        let factory = HttpFactory::<TypeConfig, SnapshotData>::new(
            HTTP_GROUP,
            authenticated_client(raft_secret),
        );
        let raft = Arc::new(
            ConfigRaft::new(node, raft_config(), factory, log_store, sm.clone())
                .await
                .map_err(|e| ConfigError::Write(e.to_string()))?,
        );
        let addr = listener.local_addr().map_err(storage_err)?;
        let server = Self::serve(listener, &raft, raft_secret);
        Ok(Self {
            id: node,
            raft,
            sm,
            store,
            members,
            addr,
            secret: raft_secret,
            server: Some(server),
        })
    }

    /// Rolle aus fertig gebauten Teilen (Task 8: der Node bringt Listener und
    /// `RaftHttpState` selbst mit und verbindet die Gruppe über
    /// [`register_http`](Self::register_http)).
    pub fn from_parts(
        node: NodeId,
        raft: Arc<ConfigRaft>,
        sm: StateMachineStore,
        store: Arc<Store>,
        members: BTreeMap<NodeId, NodeInfo>,
        addr: SocketAddr,
        raft_secret: [u8; 32],
    ) -> Self {
        Self {
            id: node,
            raft,
            sm,
            store,
            members,
            addr,
            secret: raft_secret,
            server: None,
        }
    }

    /// Registriert die Config-Gruppe unter [`HTTP_GROUP`] in einem (gemeinsamen)
    /// `RaftHttpState`, z. B. dem RPC-Listener des Nodes.
    pub fn register_http(raft: &Arc<ConfigRaft>, state: &RaftHttpState) {
        state.register(HTTP_GROUP, Arc::new(RaftInstance::new(raft.clone())));
    }

    fn serve(
        listener: tokio::net::TcpListener,
        raft: &Arc<ConfigRaft>,
        secret: [u8; 32],
    ) -> tokio::task::JoinHandle<()> {
        let state = RaftHttpState::new(secret);
        Self::register_http(raft, &state);
        tokio::spawn(async move {
            axum::serve(listener, raft_router(state)).await.ok();
        })
    }

    /// Bring-up-Regel aus Spec §4: nur die ersten drei Nodes sind Mitglieder
    /// (`leader_candidate`), und von ihnen initiiert NUR die niedrigste Node-ID
    /// — und das genau einmal, nämlich wenn `is_initialized()` false ist.
    /// Alle anderen laufen einfach mit. Rückgabe: hat dieser Aufruf die
    /// Gruppe gestiftet?
    pub async fn maybe_bootstrap(&self, leader_candidate: bool) -> Result<bool, ConfigError> {
        if !leader_candidate {
            return Ok(false);
        }
        if self.members.keys().next() != Some(&self.id) {
            return Ok(false);
        }
        if self
            .raft
            .is_initialized()
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?
        {
            return Ok(false);
        }
        self.raft
            .initialize(self.members.clone())
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        Ok(true)
    }

    /// Fügt ein Mitglied hinzu; kehrt erst nach Commit + Apply (mit fsync)
    /// zurück. Kein Leader hier -> `ConfigError::ForwardToLeader`.
    pub async fn join(&self, entry: PeerWire) -> Result<(), ConfigError> {
        self.raft
            .client_write(ConfigCmd::Join(entry))
            .await
            .map_err(map_write_err)?;
        Ok(())
    }

    /// Committete Sicht — nur am Leader (read-your-writes). Auf Followers:
    /// `ForwardToLeader(leader_id)` für das Redirect des Aufrufers.
    pub async fn shard_map(&self) -> Result<ShardMap, ConfigError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if !matches!(metrics.state, ServerState::Leader) {
            return Err(ConfigError::ForwardToLeader(metrics.current_leader));
        }
        Ok(self.sm.shard_map().await)
    }

    /// Lokal angewandte Sicht dieser Rolle (lineare Lesehilfe für Tests,
    /// Monitoring und Read-Fallbacks des Nodes).
    pub async fn local_shard_map(&self) -> ShardMap {
        self.sm.shard_map().await
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Aktuelle Knoten-Adressen aus der committeten Membership (nach Restart
    /// automatisch korrekt); Fallback: die Start-Karte.
    pub async fn nodes(&self) -> BTreeMap<NodeId, NodeInfo> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let nodes: BTreeMap<NodeId, NodeInfo> = metrics
            .committed_membership_config
            .membership()
            .nodes()
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        if nodes.is_empty() {
            self.members.clone()
        } else {
            nodes
        }
    }

    /// Leader laut lokaler Metrik (für Redirects des Node-Runtimes).
    pub async fn leader_id(&self) -> Option<NodeId> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub async fn is_leader(&self) -> bool {
        matches!(
            self.raft.metrics().borrow_watched().state,
            ServerState::Leader
        )
    }

    /// Wartet (max. `timeout`) auf einen erkennbaren Leader.
    pub async fn wait_leader(&self, timeout: Duration) -> Result<NodeId, ConfigError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(id) = self.leader_id().await {
                return Ok(id);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::NoLeader);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Index des letzten Log-Eintrags dieser Rolle.
    pub async fn last_log_index(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().last_log_index
    }

    /// Index bis wohin das Log dieser Rolle getilgt (purged) ist.
    pub async fn purged_log_index(&self) -> Option<u64> {
        self.raft
            .metrics()
            .borrow_watched()
            .purged
            .as_ref()
            .map(|id| id.index())
    }

    pub fn raft(&self) -> &Arc<ConfigRaft> {
        &self.raft
    }

    pub fn state_machine(&self) -> &StateMachineStore {
        &self.sm
    }

    /// Router offline nehmen (Partition testen): Raft-Core läuft weiter, aber
    /// keine eingehenden RPCs mehr.
    pub fn kill_router(&mut self) {
        if let Some(handle) = self.server.take() {
            handle.abort();
        }
    }

    /// Router auf derselben Adresse wieder anbinden (Membership-Adressen
    /// bleiben gültig).
    pub async fn restart_router(&mut self) -> Result<(), ConfigError> {
        let listener = tokio::net::TcpListener::bind(self.addr)
            .await
            .map_err(storage_err)?;
        self.server = Some(Self::serve(listener, &self.raft, self.secret));
        Ok(())
    }

    /// Rolle beenden: Router weg, Raft-Core gestoppt, Store freigegeben.
    pub async fn shutdown(self) -> Result<(), ConfigError> {
        if let Some(handle) = &self.server {
            handle.abort();
        }
        self.raft
            .shutdown()
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        // Die redb-Datei ist gesperrt, solange irgendwo ein Arc<Store> lebt —
        // auch Nachzügler-Tasks des Cores halten nach shutdown() kurz Referenzen.
        // Ohne dieses Warten schlägt ein sofortiger Re-Start mit
        // "Database already open" fehl.
        let weak = Arc::downgrade(&self.store);
        drop(self);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::Storage(
                    "Store-Referenzen nach Shutdown nicht frei".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

fn map_write_err(
    e: openraft::errors::RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
) -> ConfigError {
    match e {
        openraft::errors::RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => {
            ConfigError::ForwardToLeader(fwd.leader_id)
        }
        openraft::errors::RaftError::APIError(other) => ConfigError::Write(other.to_string()),
        fatal => ConfigError::Write(fatal.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_wire_und_kommandos_stabil_serialisiert() {
        let p = PeerWire {
            node_id: "dddd".into(),
            public_key: "k".into(),
            addr: "127.0.0.1:9001".into(),
            metadata_weight: 5000,
            data_weight: 5000,
            generation: 1,
        };
        let json = serde_json::to_string(&ConfigCmd::Join(p.clone())).unwrap();
        let back: ConfigCmd = serde_json::from_str(&json).unwrap();
        assert_eq!(back, ConfigCmd::Join(p));
        assert_eq!(
            ConfigCmd::Remove {
                node_id: "x".into()
            }
            .to_string(),
            "Remove(x)"
        );
    }

    #[test]
    fn config_gruppen_id_und_pfad_stabil() {
        assert_eq!(config_group(), group_id_for_range(b"config"));
        assert_eq!(
            config_store_path(Path::new("/data")),
            std::path::PathBuf::from("/data/config.redb")
        );
    }

    #[test]
    fn type_config_nutzt_16_byte_ids() {
        // Migration P1: C::NodeId ist der raftbase-NodeId (16 Bytes, hex-Serde).
        let id = NodeId([0xab; 16]);
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"{}\"", "ab".repeat(16)));
        let back: NodeId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
    }
}
