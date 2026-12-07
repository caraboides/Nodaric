//! Node-Runtime: Listener, Beitritt, Gossip-Schleifen, Raft-Ebene.
//!
//! Intervalle aus dem XtreemOS-Bericht (D3.2.7): Cyclon-Shuffle 4,9 s,
//! T-Man 10 s (hier: Dead-Check), Failure-Timeout 3 s. Mit konfigurierter
//! `[raft]`-Sektion kommt die Konsens-Ebene dazu: eine Config-Gruppe
//! (`ConfigRole`) und pro Meta-Shard eine Raft-Gruppe (`MetaService`) auf einer
//! gemeinsamen `meta.redb`, alles über denselben RPC-Listener (G1 hinter
//! Secret-Header).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodaric_config::planner::{Planner, ShardStats, SplitThresholds};
use nodaric_config::{
    config_group, raft_config, ConfigRaft, ConfigRole, PeerWire, SnapshotData as CfgSnapshot,
    StateMachineStore, TypeConfig as CfgType, HTTP_GROUP,
};
use nodaric_core::config::{DataSection, NodeConfig, RaftSection};
use nodaric_core::identity::NodeIdentity;
use nodaric_data::rebuild::{
    detect_and_enqueue, run_rebuild_pass, RebuildDeps, RebuildQueue, RebuildWorkerDeps,
    REBUILD_MAX_ATTEMPTS, REBUILD_MAX_MIB_PER_S, REBUILD_MAX_PARALLEL, REBUILD_RETRY_BACKOFF,
};
use nodaric_data::ChunkStore;
use nodaric_membership::failure::PeerState;
use nodaric_membership::view::{PeerEntry, ShuffleRequest, ShuffleResponse};
use nodaric_meta::gc_chunks::{orphan_sweep, SweepDeps, ORPHAN_GRACE, UPLOAD_SWEEP_AGE};
use nodaric_meta::{find_leader, meta_group_key, MetaService, SplitDriver, SplitPlan};
use nodaric_raftbase::{
    authenticated_client, GroupId, HttpFactory, LogStore, NodeId as RaftId, NodeInfo,
};
use nodaric_store::Store;
use rand::RngExt;
use tokio::task::JoinHandle;

use crate::composition::{SharedView, ViewStore};
use crate::http::{
    evict_session_lock, rpc_app, set_session_lock_ttl, ui_app, AppState, JoinResponse, RaftView,
};
use crate::ui::auth::{UiLoginRates, UiSessionStore};
use crate::ui::deletes::DeleteRegistry;

pub const CYCLON_INTERVAL: Duration = Duration::from_millis(4900);
pub const DEAD_CHECK_INTERVAL: Duration = Duration::from_secs(10);
pub const PING_INTERVAL: Duration = Duration::from_secs(1);
/// Watcher-Takt: Config-Map -> MetaService (Plan-2-Ruling: Poll statt Push).
pub const SHARD_SYNC_INTERVAL: Duration = Duration::from_secs(2);
/// Planner-Takt (Spec §6): Init-Shard-Prüfung auf dem Config-Leader. Kein
/// Test-Override nötig — die e2e-Budgets (wait_until) sind auf 10 s Takt
/// plus 2 s Watcher ausgelegt.
pub const PLANNER_INTERVAL: Duration = Duration::from_secs(10);
/// Gruppen-GC-Takt (Task 15): Waisen-Karenz + Mutter-Residuen + Learner-Nachlass.
/// Der Pass selbst ist billig (Map-Vergleich + gebundene Loeschungen); der Takt
/// muss die 60-s-Karenz im GC-Pass NICHT unterschreiten (Karenz ist zeitbasiert,
/// nicht taktdaehlend) — ein grober 10-s-Takt reicht, um Residuen zeitnah, aber
/// ohne heissen Loop zu tilgen.
pub const GC_INTERVAL: Duration = Duration::from_secs(10);
/// Chunk-GC-Takt (Task 7): Planner-Takt — der Waisen-Sweep ist auf v1-Skala
/// billig (Register-Scan + Manifest-Holung + Inventory je Daten-Knoten), und
/// die 3600-s-Grace dominiert die Wiedererkennungs-Latenz beliebig. Laeuft
/// NUR auf dem Config-Leader (Leader-Guard im Takt, wie der Planner): ein
/// Referenz-Scan pro Takt, nicht einer pro Knoten.
pub const CHUNK_GC_INTERVAL: Duration = PLANNER_INTERVAL;
/// Rebuild-Erkennungs-Takt (Task 14): Planner-Takt — der Scan ist auf
/// v1-Skala billig (Register-Scan ueber alle Gruppen + Manifest-Holung je
/// Objekt), und die Erkennung ist idempotent (Dedupe ueber die persistierte
/// Queue). Laeuft NUR auf dem Config-Leader (Leader-Guard im Takt, wie der
/// Planner/Chunk-GC): ein Scan pro Takt, nicht einer pro Knoten.
/// Test-Seam: die Konstante (Muster PLANNER_INTERVAL/CHUNK_GC_INTERVAL).
/// `[data]`-Feld (Task 18): `rebuild_interval_s`.
pub const REBUILD_INTERVAL: Duration = PLANNER_INTERVAL;
/// Einzel-Request-Frist des Stats-Polls (Task 12): deutlich unter dem 10-s-
/// Takt — ein toter Shard-Leader blockiert hoechstens seine Replika-Sweep-
/// Runde, nie den Planner selbst.
const STAT_POLL_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("Netzwerkfehler: {0}")]
    Io(#[from] std::io::Error),
    #[error("Seed gesetzt, aber kein join_token konfiguriert")]
    MissingJoinToken,
    #[error("Beitritt fehlgeschlagen: {0}")]
    Join(String),
    #[error("Raft-Konfiguration unvollständig: {0}")]
    RaftConfig(String),
    #[error("Raft-Ebene: {0}")]
    Raft(String),
}

pub struct NodeHandle {
    pub node_id: nodaric_core::identity::NodeId,
    pub rpc_addr: SocketAddr,
    pub ui_addr: SocketAddr,
    /// Dedizierter S3-Port (Plan 3, Task 10): `None` wenn kein `s3_listen`
    /// konfiguriert ist. Die S3-Flaeche lebt AUF diesem Port (SigV4-Auth,
    /// kein G1-Secret).
    pub s3_addr: Option<SocketAddr>,
    tasks: Vec<JoinHandle<()>>,
    /// Nur mit `[raft]`: Config-Rolle + MetaService auf geteiltem Store.
    raft: Option<Arc<RaftPlane>>,
}

impl NodeHandle {
    /// Beendet alles sauber: Gossip-/Server-Tasks abbrechen, dann Config-Gruppe
    /// und alle Meta-Gruppen stoppen und die Store-Datei freigeben.
    pub async fn shutdown(self) {
        for t in self.tasks {
            t.abort();
        }
        if let Some(plane) = self.raft {
            if let Err(e) = RaftPlane::shutdown(plane).await {
                tracing::warn!("Raft-Ebene Shutdown: {e}");
            }
        }
    }

    /// Lokale Rolle der Config-Gruppe (None ohne `[raft]`). Naht fuer Tests
    /// und spaetere Admin-Pfade: T9-e2e committet damit einen Shard von Hand;
    /// im Normalbetrieb legt der Planner (T11) den Init-Shard automatisch an.
    #[doc(hidden)]
    pub fn config_role(&self) -> Option<&ConfigRole> {
        self.raft.as_ref().map(|p| p.role.as_ref())
    }

    /// MetaService-Referenz dieses Nodes. Test-/Admin-Seam (Task 14): die
    /// Fencing-e2e-Pfade brauchen Zugriff auf `set_map_frozen` (Stale-Map-
    /// Simulation) und die Gruppe-Handles; Normalbetrieb laeuft ueber HTTP.
    #[doc(hidden)]
    pub fn meta(&self) -> Option<&MetaService> {
        self.raft.as_ref().map(|p| p.meta.as_ref())
    }

    /// Arc auf den MetaService dieses Nodes (Test-Seam, Task 5: die
    /// Objekt-Pipeline-e2e bauen `WriteDeps{meta, data, ring}`; Normalbetrieb
    /// laeuft ueber HTTP).
    #[doc(hidden)]
    pub fn meta_arc(&self) -> Option<Arc<MetaService>> {
        self.raft.as_ref().map(|p| p.meta.clone())
    }

    /// Arc auf den Chunk-Store dieses Nodes (Test-Seam, Task 5: `WriteDeps`
    /// der Pipeline-e2e; im Normalbetrieb bedienen die Daten-Routen den
    /// Store).
    #[doc(hidden)]
    pub fn chunks(&self) -> Option<Arc<ChunkStore>> {
        self.raft.as_ref().map(|p| p.view.chunks.clone())
    }
}

pub async fn start(config: NodeConfig) -> Result<NodeHandle, NodeError> {
    let identity = NodeIdentity::load_or_create(&config.node.identity_path)?;
    let rpc_listener = tokio::net::TcpListener::bind(config.node.listen).await?;
    let ui_listener = tokio::net::TcpListener::bind(config.node.ui_listen).await?;
    // Dedizierter S3-Listener (Plan 3, Task 10): fehlendes s3_listen = keine
    // S3-Flaeche. Fail-fast beim Binden wie die anderen Listener.
    let s3_listener = match config.node.s3_listen {
        Some(addr) => Some(tokio::net::TcpListener::bind(addr).await?),
        None => None,
    };

    let rpc_addr = rpc_listener.local_addr()?;
    let ui_addr = ui_listener.local_addr()?;
    let s3_addr = s3_listener.as_ref().map(|l| l.local_addr()).transpose()?;
    // Advertise: Ports übernehmen, die tatsächlich gebunden wurden.
    let advertise = {
        let mut a = config.node.advertise_addr;
        if a.port() == 0 {
            a.set_port(rpc_addr.port());
        }
        a
    };

    use base64::Engine;
    // Review-Fix #3: Generation = Boot-Zeit. Neustart mit neuer Adresse/Gewicht
    // überschreibt den alten Eintrag, statt auf Dead-Erkennung zu warten.
    let generation = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .max(1);
    let self_entry = PeerEntry {
        node_id: identity.node_id(),
        public_key: base64::engine::general_purpose::STANDARD
            .encode(identity.public_key().as_bytes()),
        addr: advertise,
        weights: config.weights,
        generation,
    };

    let view = Arc::new(SharedView::new(8, self_entry.clone()));
    // [raft] gesetzt -> Konsens-Ebene hochfahren (fail-fast bei inkonsistenter
    // Konfiguration, bevor Verkehr angenommen wird).
    let plane = match config.raft.as_ref() {
        Some(section) => Some(Arc::new(
            RaftPlane::start(
                RaftId::from(identity.node_id()),
                advertise,
                &config,
                section,
            )
            .await?,
        )),
        None => None,
    };
    // Task 16: die Rebuild-Queue wird mit der HTTP-Seite geteilt — der
    // Telemetrie-Endpunkt `/api/v1/rebuild` liest auf dem Koordinator den
    // Live-Stand; der Koordinator-Task bleibt der einzige Writer
    // (Single-Writer-Invariant, Task 14). Nur mit `[raft]`: ohne
    // Config-Gruppe gibt es keinen Koordinator.
    let rebuild_queue: Option<Arc<tokio::sync::Mutex<RebuildQueue>>> = plane.as_ref().map(|_| {
        Arc::new(tokio::sync::Mutex::new(RebuildQueue::load(
            config.node.data_dir.join("rebuild-queue.json"),
        )))
    });
    let state = Arc::new(AppState {
        config: config.clone(),
        self_entry: self_entry.clone(),
        view: view.clone(),
        started: Instant::now(),
        raft: plane.as_ref().map(|p| p.view.clone()),
        rebuild_queue: rebuild_queue.clone(),
        ui_sessions: UiSessionStore::default(),
        ui_login_rates: UiLoginRates::default(),
        ui_deletes: DeleteRegistry::default(),
    });

    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(800))
        .build()
        .map_err(|e| NodeError::Join(e.to_string()))?;

    // Beitritt zu Seeds, bevor der eigene Dienst Verkehr annimmt.
    if let Some(token) = &config.cluster.join_token {
        for seed in &config.cluster.seed {
            let url = format!("http://{seed}/v1/join");
            let mut last_err = String::from("kein Versuch");
            for _ in 0..6 {
                match client
                    .post(&url)
                    .json(&serde_json::json!({
                        "token": token,
                        "advertise_addr": self_entry.addr.to_string(),
                        "generation": self_entry.generation,
                    }))
                    .send()
                    .await
                {
                    Ok(res) if res.status().is_success() => {
                        let body: JoinResponse = res
                            .json()
                            .await
                            .map_err(|e| NodeError::Join(e.to_string()))?;
                        view.merge(body.members);
                        last_err.clear();
                        break;
                    }
                    Ok(res) => {
                        return Err(NodeError::Join(format!("seed {seed}: {}", res.status())))
                    }
                    Err(e) => {
                        last_err = e.to_string();
                        tokio::time::sleep(Duration::from_millis(400)).await;
                    }
                }
            }
            if !last_err.is_empty() {
                return Err(NodeError::Join(last_err));
            }
        }
    } else if !config.cluster.seed.is_empty() {
        return Err(NodeError::MissingJoinToken);
    }

    let rpc_app = rpc_app(state.clone()).into_make_service_with_connect_info::<SocketAddr>();
    let ui_app = ui_app(state.clone()).into_make_service_with_connect_info::<SocketAddr>();

    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(async move {
        axum::serve(rpc_listener, rpc_app).await.ok();
    }));
    tasks.push(tokio::spawn(async move {
        axum::serve(ui_listener, ui_app).await.ok();
    }));
    if let Some(listener) = s3_listener {
        // S3-Oberflaeche (Plan 3, Task 10): das Backend braucht die
        // [raft]-Ebene (Benutzer-/Bucket-Register + Objektregister). Ohne
        // [raft] antwortet der Router 503 auf alle Routen (dokumentiert).
        let backend: Option<Arc<dyn nodaric_s3::S3Backend>> = plane.as_ref().map(|p| {
            let role = p.role.clone();
            let meta = p.meta.clone();
            let chunks = p.view.chunks.clone();
            let cluster_id = config.cluster.id.clone();
            let secret_hex = p.view.secret_hex.clone();
            Arc::new(crate::http::S3NodeBackend::new(
                role, meta, chunks, cluster_id, secret_hex,
            )) as Arc<dyn nodaric_s3::S3Backend>
        });
        let app = nodaric_s3::s3_router(backend);
        tasks.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    tasks.push(spawn_shuffle(client.clone(), state.clone()));
    tasks.push(spawn_ping(client.clone(), state.clone()));
    // Rebuild-Erkennung (Task 14) braucht die Gossip-Sicht (Dead-Check-
    // Naht) — herausziehen, bevor `state` in den Dead-Check wandert.
    let rebuild_view = state.view.clone();
    let rebuild_cluster_id = config.cluster.id.clone();
    tasks.push(spawn_dead_check(client, state));
    if let Some(p) = &plane {
        tasks.push(spawn_config_self_join(
            p.clone(),
            self_entry.clone(),
            config.cluster.join_token.clone(),
        ));
        tasks.push(spawn_config_join_server(p.clone()));
        tasks.push(spawn_shard_watcher(p.clone()));
        tasks.push(spawn_planner(p.clone()));
        tasks.push(spawn_group_gc(p.clone()));
        tasks.push(spawn_chunk_gc(p.clone(), config.data.clone()));
        tasks.push(spawn_rebuild(
            p.clone(),
            rebuild_view,
            rebuild_cluster_id,
            rebuild_queue.expect("[raft]-Plane -> Queue vorhanden"),
            config.data.clone(),
        ));
    }

    Ok(NodeHandle {
        node_id: identity.node_id(),
        rpc_addr,
        ui_addr,
        s3_addr,
        tasks,
        raft: plane,
    })
}

fn spawn_shuffle(client: reqwest::Client, state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(CYCLON_INTERVAL);
        loop {
            tick.tick().await;
            let peers: Vec<PeerEntry> = state
                .view
                .snapshot()
                .into_iter()
                .filter(|p| p.node_id != state.self_entry.node_id)
                .collect();
            if peers.is_empty() {
                continue;
            }
            let target = &peers[rand::rng().random_range(0..peers.len())];
            // Review-Fix #4: Sample nach T-Man-Ringordnung (k/2 Pred, k/2 Succ),
            // damit Shuffles die Nachbarschaft pflegen und nicht nur verteilen.
            let mut sample = nodaric_membership::topology::tman_select(
                &state.self_entry.node_id,
                &state.view.snapshot(),
                8,
            );
            sample.retain(|p| p.node_id != target.node_id);
            let req = ShuffleRequest {
                sender: state.self_entry.clone(),
                sample,
            };
            match client
                .post(format!("http://{}/v1/gossip/shuffle", target.addr))
                .json(&req)
                .send()
                .await
            {
                Ok(res) if res.status() == reqwest::StatusCode::FORBIDDEN => {
                    // Bekanntheit verloren (z. B. nach Dead-Erklärung): regulär nachjoinen.
                    rejoin_with_seeds(&client, &state).await;
                }
                Ok(res) => {
                    if let Ok(body) = res.json::<ShuffleResponse>().await {
                        state.view.shuffle_in(target.clone(), body.sample);
                    }
                }
                Err(_) => {
                    state.view.record_failure(target);
                }
            }
        }
    })
}

/// Join bei Seeds wiederholen; nutzt Token und Adressen aus der Konfiguration.
async fn rejoin_with_seeds(client: &reqwest::Client, state: &AppState) {
    let Some(token) = &state.config.cluster.join_token else {
        return;
    };
    for seed in &state.config.cluster.seed {
        let res = client
            .post(format!("http://{seed}/v1/join"))
            .json(&serde_json::json!({
                "token": token,
                "advertise_addr": state.self_entry.addr.to_string(),
                "generation": state.self_entry.generation,
            }))
            .send()
            .await;
        if let Ok(res) = res {
            if res.status().is_success() {
                if let Ok(body) = res.json::<crate::http::JoinResponse>().await {
                    state.view.merge(body.members);
                }
            }
        }
    }
}

fn spawn_ping(client: reqwest::Client, state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(PING_INTERVAL);
        loop {
            tick.tick().await;
            for peer in state.view.snapshot() {
                if peer.node_id == state.self_entry.node_id {
                    continue;
                }
                let ok = client
                    .get(format!("http://{}/v1/status", peer.addr))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if ok {
                    state.view.record_success(&peer.node_id);
                } else {
                    state.view.record_failure(&peer);
                }
            }
        }
    })
}

fn spawn_dead_check(client: reqwest::Client, state: Arc<AppState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(DEAD_CHECK_INTERVAL);
        loop {
            tick.tick().await;
            for entry in state.view.due_dead_nodes() {
                let ok = client
                    .get(format!("http://{}/v1/status", entry.addr))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if ok {
                    state.view.revive_dead_node(entry);
                }
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Raft-Ebene ([raft]-Sektion)
// ---------------------------------------------------------------------------

/// Die Konsens-Ebene eines Nodes: Config-Rolle + MetaService auf EINER
/// `meta.redb` (Gruppen-Präfixe halten die Tabellen getrennt, in T7 bewiesen),
/// dazu die geteilte Route-Registry und die HTTP-Leseansicht.
struct RaftPlane {
    role: Arc<ConfigRole>,
    meta: Arc<MetaService>,
    view: Arc<RaftView>,
    store: Arc<Store>,
    /// Task 16: Auto-Split-Schwellen aus `[raft]` (Defaults 64 MiB / 500/s).
    split_th: SplitThresholds,
    /// Task 16: Handle des laufenden Split-Flugs — SINGLE-FLIGHT (Ledger T14
    /// Regel B): waehrend ein Flug laeuft, ueberspringt der Planner-Takt alle
    /// Split-Entscheidungen; der erledigte Flug wird beim naechsten Takt
    /// abgeerntet (ok -> info, Fehler -> warn, naechster Takt retryt mit dem
    /// natuerlichen Backoff von einem Intervall; die Abort-Pfade des Drivers
    /// haben den Cluster schon zurueck in den Bedienzustand gebracht, keine
    /// Planner-Seitige Nachraeumarbeit). Kein zweiter Treiberpfad: der Flug
    /// ruft ausschliesslich `SplitDriver::run` — dieselbe prepare+commit-
    /// Pipeline wie POST /v1/config/split.
    split_task: tokio::sync::Mutex<Option<JoinHandle<Result<SplitPlan, String>>>>,
}

impl RaftPlane {
    async fn start(
        self_node: RaftId,
        self_addr: SocketAddr,
        config: &NodeConfig,
        section: &RaftSection,
    ) -> Result<Self, NodeError> {
        // Fail-fast ohne Seiteneffekte: Secret und Mitglieder vor jedem Öffnen.
        let secret = section
            .secret_bytes()
            .map_err(|e| NodeError::RaftConfig(e.to_string()))?;
        let mut members: BTreeMap<RaftId, NodeInfo> = BTreeMap::new();
        for (id, addr) in section
            .parsed_members()
            .map_err(|e| NodeError::RaftConfig(e.to_string()))?
        {
            let id: RaftId = id
                .parse()
                .map_err(|e| NodeError::RaftConfig(format!("[raft] NodeId \"{id}\": {e}")))?;
            members.insert(
                id,
                NodeInfo {
                    addr: addr.to_string(),
                },
            );
        }
        if members.len() < 3 {
            return Err(NodeError::RaftConfig(format!(
                "[raft] braucht mindestens 3 Mitglieder (Konsens-Mehrheit), gesetzt: {}",
                members.len()
            )));
        }
        if !members.contains_key(&self_node) {
            return Err(NodeError::RaftConfig(
                "[raft] eigener Node ist nicht in den Mitgliedern".into(),
            ));
        }

        let store_dir = section
            .store_dir
            .clone()
            .unwrap_or_else(|| config.node.data_dir.clone());
        std::fs::create_dir_all(&store_dir)?;
        let store = Arc::new(
            Store::open(&store_dir.join("meta.redb"))
                .map_err(|e| NodeError::Raft(e.to_string()))?,
        );
        // MetaService zuerst: sein RaftHttpState ist die gemeinsame Registry,
        // in die sich auch die Config-Gruppe einträgt (ein Router, ein Port).
        // Arc, damit die `/v1/meta`-API denselben Dienst teilen (Task 9).
        let meta = Arc::new(MetaService::new(
            self_node,
            self_addr,
            store.clone(),
            secret,
        ));
        let http = meta.http_state();
        let sm = StateMachineStore::open(store.clone(), config_group())
            .map_err(|e| NodeError::Raft(e.to_string()))?;
        let log_store = LogStore::<CfgType>::new(store.clone(), config_group());
        let factory =
            HttpFactory::<CfgType, CfgSnapshot>::new(HTTP_GROUP, authenticated_client(secret));
        let raft = Arc::new(
            ConfigRaft::new(self_node, raft_config(), factory, log_store, sm.clone())
                .await
                .map_err(|e| NodeError::Raft(e.to_string()))?,
        );
        ConfigRole::register_http(&raft, &http);
        let role = ConfigRole::from_parts(
            self_node,
            raft,
            sm,
            store.clone(),
            members,
            self_addr,
            secret,
        );
        // Bring-up-Regel Spec §4: nur die niedrigste ID stiftet, genau einmal.
        role.maybe_bootstrap(true)
            .await
            .map_err(|e| NodeError::Raft(format!("bootstrap: {e}")))?;
        let role = Arc::new(role);
        // Chunk-Store der Datenbene (Plan 3, Task 2): Ablage unter
        // `data_dir/chunks/` (Vertrag aus nodaric-data). Der Daten-Router
        // wird nur im [raft]-Zweig gemountet und teilt das Raft-Secret —
        // eine Vertrauensdominanz (Ledger-Entscheidung Task 2).
        let chunks = Arc::new(
            ChunkStore::open(&config.node.data_dir.join("chunks"))
                .map_err(|e| NodeError::Raft(format!("chunk store: {e}")))?,
        );
        let view = Arc::new(RaftView::new(
            http,
            meta.clone(),
            role.clone(),
            chunks,
            nodaric_raftbase::http::raft_secret_hex(&secret),
        ));
        Ok(Self {
            role,
            meta,
            view,
            store,
            split_th: SplitThresholds {
                size_bytes: section.split_size_bytes(),
                writes_per_s: section.split_writes_per_s(),
            },
            split_task: tokio::sync::Mutex::new(None),
        })
    }

    /// Reihenfolge: Kerne stoppen, dann alle Referenzen fallen lassen (auch die
    /// Registry-Handles), zuletzt auf die frei gegebene Store-Datei warten —
    /// wie in `ConfigRole::shutdown`, aber über die geteilte Registry hinweg
    /// (deren Arc<Raft>-Handles sonst bis zum letzten Drop leben).
    async fn shutdown(plane: Arc<Self>) -> Result<(), NodeError> {
        let weak = Arc::downgrade(&plane.store);
        // Task 16: einen laufenden Split-Flug abbrechen, ehe die Gruppen
        // sterben — der Treiber wuerde sonst gegen Shutdown-Handles laufen.
        // Ein mitten im Prepare gekillter Flug hinterlaesst geoeffnete Gates
        // ueber die Gate-TTL (T14-Backstop) und rechte Genesis-Reste ueber
        // den Orphan-GC (T15); beides eingepasste Raeumwege, kein Planner-
        // Nachlauf noetig.
        if let Some(h) = plane.split_task.lock().await.take() {
            h.abort();
        }
        if let Err(e) = plane.role.raft().shutdown().await {
            tracing::debug!("config-raft shutdown: {e}");
        }
        plane.meta.shutdown().await;
        drop(plane);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return Err(NodeError::Raft(
                    "Store-Referenzen nach Shutdown nicht frei".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

/// eigener Eintrag als PeerWire — dieselben Felder wie der Gossip-Eintrag.
fn config_wire(entry: &PeerEntry) -> PeerWire {
    PeerWire {
        node_id: entry.node_id.to_string(),
        public_key: entry.public_key.clone(),
        addr: entry.addr.to_string(),
        metadata_weight: entry.weights.metadata,
        data_weight: entry.weights.data,
        generation: entry.generation,
    }
}

/// Reihenfolge Spec §4: erst der Gossip-Join (in `start`), dann commitet der
/// Node seinen eigenen Eintrag in der Config-Gruppe — am Leader. Leader ist
/// dieser Node selbst -> direkter `ConfigRole::join`; sonst POST auf
/// `/v1/config/join` des bekannten Leaders (Adresse aus der committeten
/// Membership). Kein Leader (noch) keine Mehrheit -> Wiederholen bis Frist.
/// Ein Doppel-Join ist als Idempotent-Insert harmlos.
fn spawn_config_self_join(
    plane: Arc<RaftPlane>,
    self_entry: PeerEntry,
    token: Option<String>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let wire = config_wire(&self_entry);
        // Gebundener Client: ein haengender Leader-POST darf den Join-Loop
        // nicht blockieren (Frist 1 s, ohnehin bis 60 s Wiederholung).
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("client-Bau mit fester Frist");
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if plane.role.is_leader().await {
                if plane.role.join(wire.clone()).await.is_ok() {
                    tracing::info!(node = %wire.node_id, "config-join committet");
                    return;
                }
            } else if let (Some(leader), Some(token)) = (plane.role.leader_id().await, &token) {
                if let Some(info) = plane.role.nodes().await.get(&leader) {
                    let res = client
                        .post(format!("http://{}/v1/config/join", info.addr))
                        .json(&serde_json::json!({
                            "token": token,
                            "advertise_addr": wire.addr,
                            "generation": wire.generation,
                        }))
                        .send()
                        .await;
                    if matches!(&res, Ok(r) if r.status().is_success()) {
                        tracing::info!(node = %wire.node_id, leader = %leader, "config-join am Leader committet");
                        return;
                    }
                    tracing::debug!("config-join via Leader {leader}: {res:?}");
                }
            }
            tokio::time::sleep(Duration::from_millis(1000)).await;
        }
        tracing::warn!("config-join nach 60 s nicht committet (keine Mehrheit?)");
    })
}

/// Konsument des `/v1/config/join`-Endpunkts: committet den geprüften Eintrag
/// an der lokalen Rolle (nur als Leader erfolgreich; sonst Antwort 503 — der
/// Klient wiederholt gegen die Leader-Adresse). Timeout, weil `client_write`
/// ohne Mehrheit blocken würde.
fn spawn_config_join_server(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rx = plane.view.join_rx.lock().await;
        while let Some(req) = rx.recv().await {
            let ok = tokio::time::timeout(Duration::from_secs(5), plane.role.join(req.wire)).await;
            let _ = req.respond.send(matches!(ok, Ok(Ok(()))));
        }
    })
}

/// Planner (Task 11, Spec §6) plus Stats-Poll (Task 12) plus Auto-Split
/// (Task 16): alle 10 s ein Takt gegen die Config-Rolle — nur der Leader
/// pollt und plant, alle anderen sind No-op (und leeren den Stats-Cache,
/// damit nach Fuehrungsuebergabe keine veralteten Zahlen im Status stehen).
/// Fehler (Fuehrungswechsel, keine Mehrheit) werden nur protokolliert; der
/// naechste Takt versucht erneut. Shutdown: wie beim Watcher —
/// `NodeHandle::shutdown` bricht den Task ab (und raeumt den Split-Flug,
/// siehe `RaftPlane::shutdown`).
fn spawn_planner(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(PLANNER_INTERVAL);
        // Nach einem langen Takt (Split-Pipeline bis ~15 s) nicht sofort
        // nachholen: Delay = garantierter Ein-Intervall-Backoff fuer den
        // naechsten Beschluss (auch nach einem Split-Flug mit Fehler).
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let client = reqwest::Client::builder()
            .timeout(STAT_POLL_TIMEOUT)
            .build()
            .expect("reqwest-Client baut");
        let mut samples: BTreeMap<nodaric_raftbase::GroupId, PollSample> = BTreeMap::new();
        loop {
            tick.tick().await;
            if !plane.role.is_leader().await {
                samples.clear();
                plane.view.set_stats(&[]);
                continue;
            }
            let stats = poll_shard_stats(&plane, &client, &mut samples).await;
            plane.view.set_stats(&stats);
            if let Err(e) = Planner::tick(&plane.role, &stats).await {
                tracing::warn!("planner: {e}");
            }
            auto_split_tick(&plane, &stats).await;
        }
    })
}

/// Auto-Split-Taktphase (Task 16): erledigten Flug aberten, dann bei
/// ueberschrittener Schwelle den Flug starten. SINGLE-FLIGHT (Ledger T14
/// Regel B): ein laufender Flug ueberspringt ALLE Split-Entscheidungen
/// (`plan_split` mit `inflight`); der Init-Beschluss ist unberuehrt — er
/// laeuft in `Planner::tick` vor dieser Phase und no-oppt bei nicht-leerer
/// Map. Ein Split pro Takt hoechstens (plan_split); Kinder ueber Schwelle
/// splitten spaeter erneut — log2, gewollt (Split-Sturm-Schutz: die Map muss
/// sich erst ueber den Watcher <= 2 s und einen frischen Stats-Takt
/// bestaetigen).
async fn auto_split_tick(plane: &RaftPlane, stats: &[ShardStats]) {
    let mut flight = plane.split_task.lock().await;
    if flight.as_ref().is_some_and(|h| h.is_finished()) {
        if let Some(h) = flight.take() {
            match h.await {
                Ok(Ok(plan)) => tracing::info!(
                    "planner: auto-split committet: {} + {} — split-key {:?} (median), stable applied {}",
                    plan.left.id.0,
                    plan.right.id.0,
                    String::from_utf8_lossy(&plan.left.end),
                    plan.stable_applied
                ),
                Ok(Err(e)) => {
                    tracing::warn!("planner: auto-split fehlgeschlagen — naechster takt retryt (backoff = ein intervall): {e}")
                }
                Err(e) => {
                    tracing::warn!("planner: auto-split-task abgebrochen (shutdown/fuhrungswechsel?): {e}")
                }
            }
        }
    }
    let inflight = flight.is_some();
    let map = plane.role.local_shard_map().await;
    if let Some(gid) = Planner::plan_split(&map, stats, &plane.split_th, inflight) {
        let meta = plane.meta.clone();
        let role = plane.role.clone();
        *flight = Some(tokio::spawn(run_auto_split(meta, role, gid)));
    }
}

/// Ausfuehrung eines Auto-Split-Flugs (Task 16) auf dem Config-Leader:
/// Loesung des Mutter-Leaders per Stats-Sweep (wiederverwendet T13s
/// `find_leader` ueber dieselbe `MetaService`; Replika-Adressen aus dem
/// Mitglieder-Register — keine zweite Erkundungslogik), dann Median-Split-Key
/// per G1-Route `GET /raft/{group}/split-key` AM LEADER mit kurzer Frist
/// (2 s) — ein unerreichbarer Leader beendet den Flug, der Cluster bleibt
/// unveraendert bedienbar.
///
/// Ausfuehrung durch `SplitDriver::run` — dieselbe One-Shot-Pipeline
/// (prepare+commit) wie POST /v1/config/split, in-process auf der eigenen
/// Rolle (der Driver uebernimmt cross-node HTTP selbst; keine
/// Parallelimplementierung). Rechte Replikate = Mutter-Replikate (Spec §2:
/// kein Rebalancing in Plan 2). Fehlerpfade: der Driver raeumt selbst ab
/// (Gate-TTL-Backstop, T14); der Planner wiederholt beim naechsten Takt,
/// solange die Schwelle ueberschritten bleibt — kontinuierliches
/// Nachsplitten ist intendiert.
async fn run_auto_split(
    meta: Arc<MetaService>,
    role: Arc<ConfigRole>,
    gid: GroupId,
) -> Result<SplitPlan, String> {
    let map = role.local_shard_map().await;
    let shard = map
        .shards
        .get(&gid)
        .cloned()
        .ok_or_else(|| format!("shard {gid:?} fehlt in der committeten map"))?;
    let addrs: Vec<String> = shard
        .replicas
        .iter()
        .filter_map(|r| meta.member_addr(*r))
        .filter(|a| !a.is_empty())
        .collect();
    let leader = find_leader(&meta, gid, &addrs)
        .await
        .map_err(|e| e.to_string())?;
    let res = meta
        .raft_client()
        .get(format!(
            "http://{leader}/raft/{}/split-key",
            meta_group_key(gid)
        ))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .map_err(|e| format!("split-key-abfrage an {leader}: {e}"))?;
    let code = res.status();
    if code == reqwest::StatusCode::CONFLICT {
        // Degeneriert: unter zwei verschiedenen Schluesseln in der Range
        // (z. B. ein einzelnes Riesenobjekt) — ein Split gewaehre ein leeres
        // Kind und brächte nichts. Als Fehler gemeldet: der naechste Takt
        // entscheidet neu, warn macht die Lage sichtbar.
        return Err(format!(
            "kein split-key fuer {gid:?}: unter zwei schluesseln in der range (409)"
        ));
    }
    if !code.is_success() {
        return Err(format!("split-key-route an {leader}: HTTP {code}"));
    }
    let body: serde_json::Value = res
        .json()
        .await
        .map_err(|e| format!("split-key-antwort unlesbar: {e}"))?;
    use base64::Engine as _;
    let Some(b64) = body["split_key_b64"].as_str() else {
        return Err("split-key-antwort ohne split_key_b64".into());
    };
    let split_key = base64::prelude::BASE64_STANDARD
        .decode(b64)
        .map_err(|e| format!("split_key_b64: {e}"))?;
    SplitDriver::run(&meta, &role, gid, split_key, shard.replicas, shard.replicas)
        .await
        .map_err(|e| e.to_string())
}

/// Letzter erfolgreicher Poll-Tastbefund je Gruppe: Zeitstempel und
/// kumulative Zaehler fuer die Rate, dazu die zuletzt gemeldeten Werte fuer
/// die ein-Takt-Ueberbrueckung (siehe `poll_shard_stats`).
#[derive(Clone)]
struct PollSample {
    at: Instant,
    misses: u32,
    writes_total: u64,
    size_bytes: u64,
    writes_1s: u64,
}

/// Rate aus Delta und verstrichener Zeit (e2e-unabhaengig testbar):
/// Zaehler-Ruecklauf (Neustart/Install mit Snapshot eines aelteren Stands,
/// Gruppe neu angelegt) => 0, keine negative Zeitstrahl-Rate; keine verstrichene
/// Zeit => 0; nach oben saettigend statt Panic.
fn writes_per_sec(prev_total: u64, cur_total: u64, elapsed: Duration) -> u64 {
    if elapsed.is_zero() {
        return 0;
    }
    let delta = cur_total.saturating_sub(prev_total);
    u64::try_from(u128::from(delta) * 1_000_000 / elapsed.as_micros()).unwrap_or(u64::MAX)
}

/// Pollt die Stats aller Shards der (leader-gelesenen) Config-Map und macht aus
/// den kumulativen Zaehlern Schreibraten pro Sekunde. Ausfall-Politik (Report):
/// kein erreichbarer Leader -> ueberspringen mit Warnung; der letzte bekannte
/// Wert ueberbrueckt GENAU EINEN Takt, danach faellt die Probe und die Rate
/// startet aus zwei frischen Tastbefunden neu.
async fn poll_shard_stats(
    plane: &RaftPlane,
    client: &reqwest::Client,
    samples: &mut BTreeMap<nodaric_raftbase::GroupId, PollSample>,
) -> Vec<ShardStats> {
    let map = plane.role.local_shard_map().await;
    // Shards, die die Map verlassen haben (Drop/Split), nehmen ihre Proben mit.
    samples.retain(|g, _| map.shards.contains_key(g));
    let mut out = Vec::with_capacity(map.shards.len());
    for shard in map.shards.values() {
        let gid = shard.id;
        match fetch_leader_stats(client, plane, shard).await {
            Some(gs) => {
                let now = Instant::now();
                let rate = samples
                    .get(&gid)
                    .map(|p| {
                        writes_per_sec(p.writes_total, gs.writes_total, now.duration_since(p.at))
                    })
                    .unwrap_or(0);
                out.push(ShardStats {
                    group: gid,
                    size_bytes: gs.size_bytes,
                    writes_1s: rate,
                });
                samples.insert(
                    gid,
                    PollSample {
                        at: now,
                        misses: 0,
                        writes_total: gs.writes_total,
                        size_bytes: gs.size_bytes,
                        writes_1s: rate,
                    },
                );
            }
            None => {
                tracing::warn!("stats-poll: shard {gid:?} ohne erreichbaren Leader");
                match samples.get_mut(&gid) {
                    Some(p) if p.misses == 0 => {
                        // shortcut: Die ein-Takt-Ueberbrueckung kann nach einem
                        // frischen Split den ALTEN (uebergrossen) Wert der Mutter
                        // fuer die Links-Kind-Gruppe (alte ID bleibt) zeigen ->
                        // ein zusaetzlicher Split des linken Kindes moeglich;
                        // selbstlimitierend (Kinder werden kleiner), keine
                        // Plan-2-Korrektur.
                        p.misses = 1;
                        out.push(ShardStats {
                            group: gid,
                            size_bytes: p.size_bytes,
                            writes_1s: p.writes_1s,
                        });
                    }
                    _ => {
                        samples.remove(&gid);
                    }
                }
            }
        }
    }
    out
}

/// Fuehrende Stats einer Shard-Gruppe: erst ueber den lokalen Handle-Befund
/// (current_leader + committete Membership-Adresse — dasselbe Muster wie die
/// T9-Forwards), unbekannte Fuehrung oder kein lokaler Handle -> Sweep der
/// Replika-Adressen, bis eine `is_leader` meldet. Die Zaehler sind auf allen
/// Replikaten gleich (identische Entries), gefragt wird trotzdem der Leader:
/// neuester Stand und ein klares Fuehrungs-Zeugnis fuer den Planner.
async fn fetch_leader_stats(
    client: &reqwest::Client,
    plane: &RaftPlane,
    shard: &nodaric_config::ShardWire,
) -> Option<nodaric_meta::GroupStats> {
    let mut addrs: Vec<String> = Vec::new();
    if let Some(raft) = plane.meta.group(shard.id).await {
        if let Some(l) = raft.current_leader().await {
            if let Some(a) = plane.meta.member_addr(l) {
                if !a.is_empty() {
                    addrs.push(a);
                }
            }
        }
    }
    for r in shard.replicas {
        if let Some(a) = plane.meta.member_addr(r) {
            if !a.is_empty() && !addrs.contains(&a) {
                addrs.push(a);
            }
        }
    }
    for addr in addrs {
        let Ok(res) = client
            .get(format!("http://{addr}/v1/meta/stats"))
            .query(&[("group", shard.id.0.to_string())])
            .send()
            .await
            .map(|r| r.status().is_success().then_some(r))
        else {
            continue;
        };
        let Some(res) = res else { continue };
        match res.json::<nodaric_meta::StatsResp>().await {
            Ok(body) => {
                if let Some(gs) = body
                    .stats
                    .into_iter()
                    .find(|g| g.is_leader && g.group == shard.id)
                {
                    return Some(gs);
                }
            }
            Err(e) => tracing::debug!("stats-antwort von {addr}: {e}"),
        }
    }
    None
}

/// Watcher (Ruling: kein Push in Plan 2): lokal angewandte Config-Map alle 2 s
/// holen, dem MetaService zum Sync geben und die Status-Sicht aktualisieren.
fn spawn_shard_watcher(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(SHARD_SYNC_INTERVAL);
        loop {
            tick.tick().await;
            let map = plane.role.local_shard_map().await;
            let leader = plane
                .role
                .leader_id()
                .await
                .map(nodaric_core::identity::NodeId::from);
            plane.view.set(&map, leader);
            if let Err(e) = plane.meta.sync_from(&map).await {
                tracing::warn!("meta-sync: {e}");
            }
        }
    })
}

/// Gruppen-GC (Task 15, Spec §5 Residuen): jeder Node raumt lokal auf — Waisen
/// (lokal vorhanden, aber nicht in der AUTHORITATIVEN committeten Map) nach der
/// Karenz, Mutter-Residuen-Zeilen und feststeckende Split-Learner. Laeuft auf
/// JEDER Rolle (nicht nur dem Leader): die Waisen-Sicht ist pro Node lokal. Die
/// Karenz im GC-Pass schuetzt einen laufenden Treiber (Ein-Flug-Annahme); der
/// Config-Leader selbst wird nicht gebraucht, nur die committete Map — die hat
/// jeder Node mit Apply-Lag Millisekunden.
fn spawn_group_gc(plane: Arc<RaftPlane>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(GC_INTERVAL);
        loop {
            tick.tick().await;
            let rep = plane.meta.gc_tick(&plane.role).await;
            if !rep.orphans.is_empty() || rep.residue_rows > 0 || !rep.learners.is_empty() {
                tracing::info!(
                    "group-gc: {} waisen, {} residuen-zeilen, {} learner",
                    rep.orphans.len(),
                    rep.residue_rows,
                    rep.learners.len()
                );
            }
        }
    })
}

/// Task-18-Reihenfolge (Config > Konstante > Test-Seam): ein `[data]`-Feld
/// oder sein Runtime-Wert. Die Konstante ist zugleich der Test-Seam-Wert —
/// Tests fuellen die Deps-Strukturen (SweepDeps/RebuildWorkerDeps) direkt und
/// umgehen Config wie Konstante.
fn data_secs(field: Option<u64>, fallback: Duration) -> Duration {
    field.map(Duration::from_secs).unwrap_or(fallback)
}

/// Chunk-GC (Task 7): der Waisen-Sweep der Datenbene — NUR auf dem Config-
/// Leader (Leader-Guard wie der Planner/Auto-Split: ein Referenz-Scan pro
/// Takt). Der Sweep liest die Register ueber alle Shard-Gruppen, laedt die
/// Manifeste der lebenden Register und tilgt pro Daten-Knoten die
/// unreferenzierten, reifen Chunks (Grace am Ort via `?max_age_ms=`).
/// Fehler (Fuehrungswechsel, unerreichbare Knoten) werden im Sweep selbst
/// fail-closed abgefangen (Null-Loeschungen + Warnung); der naechste Takt
/// versucht erneut. Shutdown: wie beim Watcher — `NodeHandle::shutdown`
/// bricht den Task ab. Karenz/Sweep-Alter kommen aus `[data]` (Task 18);
/// fehlt ein Feld, gilt die Runtime-Konstante (zugleich Test-Seam-Wert).
/// Task 5 (Plan 5): jeder Pass wird in den Health-Zustand des Nodes
/// gefaltet (`record_gc`) — Abbrueche zaehlen je Ursachen-Klasse, ein
/// erfolgreicher Pass resetzt; sichtbar als `gc_health` im Status (nur
/// hier auf dem Leader, RAM-only).
fn spawn_chunk_gc(plane: Arc<RaftPlane>, data: DataSection) -> JoinHandle<()> {
    let grace = data_secs(data.orphan_grace_s, ORPHAN_GRACE);
    let upload_sweep_age = data_secs(data.upload_sweep_age_s, UPLOAD_SWEEP_AGE);
    // Task 6 (Plan 5): Idle-TTL der Session-Lock-Map = 2× das Session-
    // Sweep-Alter — der Sweeper holt die Zeile nach 1× ein und evictiert
    // (Hook unten) den lokalen Eintrag; laenger idle ist verwaist.
    set_session_lock_ttl(upload_sweep_age * 2);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(CHUNK_GC_INTERVAL);
        loop {
            tick.tick().await;
            if !plane.role.is_leader().await {
                continue;
            }
            let rep = orphan_sweep(&SweepDeps {
                role: &plane.role,
                meta: &plane.meta,
                grace,
                upload_sweep_age,
                // Task 6 (Plan 5): eingesammelte Session-Zeilen evicten
                // auch den node-lokalen Lock-Eintrag (Holder-Schutz intern).
                on_session_reaped: Some(&evict_session_lock),
            })
            .await;
            // Task 5 (Plan 5): Pass-Ergebnis in den Health-Zustand falten —
            // Abbrueche zaehlen je Ursachen-Klasse (Freezer-Eskalation),
            // ein erfolgreicher Pass resetzt. RAM-only; der Status-
            // Endpunkt zeigt den Stand als `gc_health` (nur hier, auf dem
            // Leader, wo der Loop laeuft).
            plane.view.record_gc(&rep);
            if rep.deleted > 0 || rep.bytes_freed > 0 || rep.sessions_expired > 0 {
                tracing::info!(
                    "chunk-gc: {} waisen-chunks getilgt, {} bytes frei, {} sessions eingesammelt (referiert {} behalten, frisch {}; davon {} ownership-verwertete Kopien)",
                    rep.deleted,
                    rep.bytes_freed,
                    rep.sessions_expired,
                    rep.kept_referenced,
                    rep.kept_fresh,
                    rep.ownership_reclaimed
                );
            }
        }
    })
}

/// Rebuild-Erkennung (Task 14) + Worker (Task 15): der Koordinator-Scan der
/// Datenbene — NUR auf dem Config-Leader (Leader-Guard wie Planner/Chunk-GC).
/// Ein Takt = Erkennung + Worker-Pass (Retry-Policy, Claim, Ausfuehrung,
/// Owner-Migration). Der Task besitzt die persistierte Queue (einziger
/// Writer; der Neustart laedt `data_dir/rebuild-queue.json` — Re-Admission
/// von queued UND running, running-Jobs fuehrt der Worker idempotent erneut
/// aus). Die Queue wird in `start()` geladen und mit dem HTTP-Endpunkt
/// `/api/v1/rebuild` (Task 16) geteilt. Dead-Check-Naht: der Plan-1-
/// Dead-Node-Cache aus der Gossip-Sicht (SharedView) — nur `PeerState::Dead`
/// zaehlt (Suspect ist ein einzelner Ping-Fehlschlag, zu aggressiv fuer einen
/// Rebuild); die committete Mitgliedschaft bleibt die Autoritaet fuer
/// Mitglieder/Adressen. Fuehrungswechsel: der neue Leader leitet die Jobs aus
/// seinem eigenen data_dir neu ab (die Erkennung ist re-ableitbar; das Dedupe
/// haelt doppelte Einreihungen fern). Fehler (Fuehrungswechsel, unerreichbare
/// Knoten) faengt Erkennung und Worker selbst ab (warn, naechster Takt
/// retryt); Shutdown: wie beim Watcher — `NodeHandle::shutdown` bricht den
/// Task ab. Takt/Parallelitaet/Bandbreiten-Deckel kommen aus `[data]`
/// (Task 18); fehlt ein Feld, gilt die Runtime-Konstante (zugleich
/// Test-Seam-Wert der Worker-Deps).
fn spawn_rebuild(
    plane: Arc<RaftPlane>,
    view: Arc<SharedView>,
    cluster_id: String,
    queue: Arc<tokio::sync::Mutex<RebuildQueue>>,
    data: DataSection,
) -> JoinHandle<()> {
    let interval = data_secs(data.rebuild_interval_s, REBUILD_INTERVAL);
    let max_parallel = data.rebuild_max_parallel.unwrap_or(REBUILD_MAX_PARALLEL);
    let cap_mib_per_s = data.rebuild_max_mib_per_s.unwrap_or(REBUILD_MAX_MIB_PER_S);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        // Nach einem langen Takt nicht sofort nachholen (Muster Planner).
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Geteilte Queue (in `start()` geladen, Task 16): Erkennung und
        // Worker-Pass desselben Tasks; der Worker aktualisiert `bytes_done`
        // live (Task-16-Telemetrie) — alle Writes laufen ueber das Lock
        // (Single-Writer-Invariant, Task 14).
        let dead = move |hex: &str| -> bool {
            hex.parse::<nodaric_core::identity::NodeId>()
                .map(|id| view.state_of(&id) == PeerState::Dead)
                .unwrap_or(false)
        };
        loop {
            tick.tick().await;
            if !plane.role.is_leader().await {
                continue;
            }
            // (1) Erkennung (Task 14).
            {
                let mut q = queue.lock().await;
                let n = detect_and_enqueue(&mut RebuildDeps {
                    role: &plane.role,
                    meta: &plane.meta,
                    cluster_id: &cluster_id,
                    dead: &dead,
                    queue: &mut q,
                })
                .await;
                if n > 0 {
                    tracing::info!("rebuild: {n} Jobs eingereiht");
                }
            }
            // (2) Worker-Pass (Task 15): Retry + Claim + Kopie + Migration.
            let report = run_rebuild_pass(&RebuildWorkerDeps {
                role: &plane.role,
                meta: &plane.meta,
                cluster_id: &cluster_id,
                dead: &dead,
                queue: queue.clone(),
                max_parallel,
                cap_mib_per_s,
                max_attempts: REBUILD_MAX_ATTEMPTS,
                retry_backoff: REBUILD_RETRY_BACKOFF,
            })
            .await;
            if report.requeued + report.claimed + report.resumed + report.done + report.failed > 0 {
                tracing::info!(
                    "rebuild-worker: {} geclampt, {} fortgesetzt, {} done, {} failed, {} requeued",
                    report.claimed,
                    report.resumed,
                    report.done,
                    report.failed,
                    report.requeued
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{
        data_secs, writes_per_sec, DataSection, REBUILD_INTERVAL, REBUILD_MAX_MIB_PER_S,
        REBUILD_MAX_PARALLEL,
    };
    use nodaric_meta::gc_chunks::{ORPHAN_GRACE, UPLOAD_SWEEP_AGE};
    use std::time::Duration;

    /// Task 12: Rate aus Delta/verstrichener Zeit — Inklusive Gegenprobe auf
    /// Zaehler-Ruecklauf (Neustart/Install mit jüngerem Snapshot) und
    /// Sättigung statt Panic.
    #[test]
    fn writes_per_sec_delta_reset_und_saettigung() {
        assert_eq!(writes_per_sec(100, 150, Duration::from_secs(10)), 5);
        assert_eq!(writes_per_sec(50, 50, Duration::from_secs(10)), 0);
        assert_eq!(writes_per_sec(0, 5, Duration::from_millis(500)), 10);
        // Counter-Reset (restart/reinstall) -> 0, nie negativ.
        assert_eq!(writes_per_sec(150, 100, Duration::from_secs(10)), 0);
        // No elapsed time, no rate (division guard).
        assert_eq!(writes_per_sec(0, 5, Duration::ZERO), 0);
        assert_eq!(
            writes_per_sec(0, u64::MAX, Duration::from_micros(1)),
            u64::MAX
        );
    }

    /// Task 18: Reihenfolge-Beweis Config > Konstante > Test-Seam. Leere
    /// `[data]`-Felder fallen auf die Runtime-Konstanten zurueck (die zugleich
    /// die Test-Seam-Werte der Deps-Strukturen sind); gesetzte Felder
    /// gewinnen. Die Konstanten muessen damit die dokumentierten Defaults
    /// bleiben (Runbook/Spec) — hier mitgepinnt, damit kein stiller Drift.
    #[test]
    fn data_felder_fallen_auf_konstanten_zurueck() {
        let leer = DataSection::default();
        assert_eq!(data_secs(leer.orphan_grace_s, ORPHAN_GRACE), ORPHAN_GRACE);
        assert_eq!(
            data_secs(leer.upload_sweep_age_s, UPLOAD_SWEEP_AGE),
            UPLOAD_SWEEP_AGE
        );
        assert_eq!(
            data_secs(leer.rebuild_interval_s, REBUILD_INTERVAL),
            REBUILD_INTERVAL
        );
        assert_eq!(
            leer.rebuild_max_parallel.unwrap_or(REBUILD_MAX_PARALLEL),
            REBUILD_MAX_PARALLEL
        );
        assert_eq!(
            leer.rebuild_max_mib_per_s.unwrap_or(REBUILD_MAX_MIB_PER_S),
            REBUILD_MAX_MIB_PER_S
        );
        // Gesetzter Wert gewinnt gegen die Konstante.
        assert_eq!(data_secs(Some(60), ORPHAN_GRACE), Duration::from_secs(60));
        // Konstanten == dokumentierte Defaults (3600/86400/200/2/10 s).
        assert_eq!(ORPHAN_GRACE, Duration::from_secs(3600));
        assert_eq!(UPLOAD_SWEEP_AGE, Duration::from_secs(86400));
        assert_eq!(REBUILD_MAX_MIB_PER_S, 200);
        assert_eq!(REBUILD_MAX_PARALLEL, 2);
        assert_eq!(REBUILD_INTERVAL, Duration::from_secs(10));
    }
}
