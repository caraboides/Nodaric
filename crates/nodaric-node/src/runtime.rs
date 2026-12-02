//! Node-Runtime: Listener, Beitritt, Gossip-Schleifen.
//!
//! Intervalle aus dem XtreemOS-Bericht (D3.2.7): Cyclon-Shuffle 4,9 s,
//! T-Man 10 s (hier: Dead-Check), Failure-Timeout 3 s.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodaric_core::config::NodeConfig;
use nodaric_core::identity::NodeIdentity;
use nodaric_membership::view::{PeerEntry, ShuffleRequest, ShuffleResponse};
use rand::RngExt;
use tokio::task::JoinHandle;

use crate::composition::{SharedView, ViewStore};
use crate::http::{router, ui_app, AppState, JoinResponse};

pub const CYCLON_INTERVAL: Duration = Duration::from_millis(4900);
pub const DEAD_CHECK_INTERVAL: Duration = Duration::from_secs(10);
pub const PING_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("Netzwerkfehler: {0}")]
    Io(#[from] std::io::Error),
    #[error("Seed gesetzt, aber kein join_token konfiguriert")]
    MissingJoinToken,
    #[error("Beitritt fehlgeschlagen: {0}")]
    Join(String),
}

pub struct NodeHandle {
    pub node_id: nodaric_core::identity::NodeId,
    pub rpc_addr: SocketAddr,
    pub ui_addr: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}

impl NodeHandle {
    pub fn shutdown(self) {
        for t in self.tasks {
            t.abort();
        }
    }
}

pub async fn start(config: NodeConfig) -> Result<NodeHandle, NodeError> {
    let identity = NodeIdentity::load_or_create(&config.node.identity_path)?;
    let rpc_listener = tokio::net::TcpListener::bind(config.node.listen).await?;
    let ui_listener = tokio::net::TcpListener::bind(config.node.ui_listen).await?;

    let rpc_addr = rpc_listener.local_addr()?;
    let ui_addr = ui_listener.local_addr()?;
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
    let state = Arc::new(AppState {
        config: config.clone(),
        self_entry: self_entry.clone(),
        view: view.clone(),
        started: Instant::now(),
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

    let rpc_app = router(state.clone()).into_make_service_with_connect_info::<SocketAddr>();
    let ui_app = ui_app(state.clone()).into_make_service_with_connect_info::<SocketAddr>();

    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(async move {
        axum::serve(rpc_listener, rpc_app).await.ok();
    }));
    tasks.push(tokio::spawn(async move {
        axum::serve(ui_listener, ui_app).await.ok();
    }));
    tasks.push(spawn_shuffle(client.clone(), state.clone()));
    tasks.push(spawn_ping(client.clone(), state.clone()));
    tasks.push(spawn_dead_check(client, state));

    Ok(NodeHandle {
        node_id: identity.node_id(),
        rpc_addr,
        ui_addr,
        tasks,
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
