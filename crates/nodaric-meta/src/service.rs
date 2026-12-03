//! MetaService: der Gruppen-Lebenszyklus der Meta-Shards auf einem Node.
//!
//! Nach jedem Sync mit der committeten `ShardMap` (Watcher des Node-Runtimes,
//! 2-s-Polling) laeuft genau eine `Raft`-Gruppe pro Shard, in dem dieser Node
//! in `replicas` steht — gestartet, gehalten oder sauber beendet, idempotent.
//! Log und State-Machine teilen sich die eine `meta.redb` des Nodes
//! (`LogStore`/`MetaStateMachine` gruppieren praefixiert; Isolation in T7
//! bewiesen). Die Raft-Routes landen unter dem Gruppen-Key `meta-<u64>` im
//! geteilten `RaftHttpState`, das der Node auf dem RPC-Listener mountet.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};

use nodaric_config::{raft_config, ShardMap, ShardWire};
use nodaric_raftbase::{
    authenticated_client, GroupId, HttpFactory, LogStore, NodeId, NodeInfo, RaftHttpState,
    RaftInstance,
};
use nodaric_store::Store;
use serde::{Deserialize, Serialize};

use crate::sm::{read_counters, MetaRaft, MetaStateMachine, MetaTypeConfig, SnapshotData};

#[derive(Debug, thiserror::Error)]
pub enum MetaError {
    #[error("Speicherfehler: {0}")]
    Storage(String),
    #[error("Raft-Fehler: {0}")]
    Raft(String),
}

fn storage_err<E: std::fmt::Display>(e: E) -> MetaError {
    MetaError::Storage(e.to_string())
}

fn raft_err<E: std::fmt::Display>(e: E) -> MetaError {
    MetaError::Raft(e.to_string())
}

/// Gruppen-Key einer Meta-Shard-Gruppe auf dem HTTP-Transport.
pub fn meta_group_key(id: GroupId) -> String {
    format!("meta-{}", id.0)
}

/// Stats-Eintrag einer lokal replizierten Gruppe (`GET /v1/meta/stats`, T12):
/// die SM-Zaehler von Platte plus die lokale Fuehrungssicht. Gelesen ohne
/// Konsens — jeder Replikant antwortet; der Poller filtert ueber `is_leader`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupStats {
    pub group: GroupId,
    pub size_bytes: u64,
    pub writes_total: u64,
    pub is_leader: bool,
}

/// Antwort-Koerper der Stats-Route.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatsResp {
    pub stats: Vec<GroupStats>,
}

/// Holds all meta-raft groups this node replicates and their HTTP registrations.
pub struct MetaService {
    node: NodeId,
    self_addr: SocketAddr,
    store: Arc<Store>,
    /// Ein Client-Pool fuer alle Gruppen (openraft-multi-Muster); traegt das
    /// G1-Secret als Header.
    client: reqwest::Client,
    /// Gemeinsame (Gruppe->Handle)-Map; der Node mountet davon EINEN
    /// `raft_router` auf dem RPC-Listener.
    http: RaftHttpState,
    groups: tokio::sync::Mutex<BTreeMap<GroupId, Arc<MetaRaft>>>,
    /// Zuletzt gesyncte Map — Grundlage fuer `route` (Reads/Redirects in T9).
    map: RwLock<ShardMap>,
}

impl MetaService {
    pub fn new(
        node_id: NodeId,
        self_addr: SocketAddr,
        store: Arc<Store>,
        secret: [u8; 32],
    ) -> Self {
        Self {
            node: node_id,
            self_addr,
            store,
            client: authenticated_client(secret),
            http: RaftHttpState::new(secret),
            groups: tokio::sync::Mutex::new(BTreeMap::new()),
            map: RwLock::new(ShardMap::default()),
        }
    }

    /// Zugriff auf die geteilte Route-Registry (der Node haengt davon den
    /// `raft_router` an seine App; config- und meta-Gruppen teilen sie).
    pub fn http_state(&self) -> RaftHttpState {
        self.http.clone()
    }

    /// Owner-Shard eines Keys laut zuletzt committeter Map. Der Node hostet die
    /// Gruppe moeglicherweise nicht — `group`/`groups` zeigen, was lokal laeuft
    /// (T9 leitet sonst an den Leader weiter).
    pub fn route(&self, key: &[u8]) -> Option<GroupId> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shard_for(key)
            .map(|s| s.id)
    }

    /// Alle Shards der committeten Map, deren Range den kodierten Bereich
    /// `[start, end)` ueberschneidet (leeres Shard-Ende = +∞) — Grundlage des
    /// Listen-Merges ueber Shard-Grenzen (Task 10).
    pub fn shards_intersecting(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Vec<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shards_intersecting(start, end)
            .into_iter()
            .cloned()
            .collect()
    }

    /// Lokal laufende Gruppen-Handles (T9: client_write, reads, stats).
    pub async fn group(&self, id: GroupId) -> Option<Arc<MetaRaft>> {
        self.groups.lock().await.get(&id).cloned()
    }

    /// Shard-Eintrag der zuletzt committeten Map (T9: Replikat-Liste fuer den
    /// all-applied-Ack).
    pub fn shard(&self, id: GroupId) -> Option<nodaric_config::ShardWire> {
        self.map
            .read()
            .expect("MetaService map lock")
            .shards
            .get(&id)
            .cloned()
    }

    /// RPC-Adresse eines Config-Mitglieds aus der synchronisierten Map
    /// (dieselbe Quelle wie `ConfigRole::nodes()`, Watcher-Sicht <= 2 s).
    /// Unbekannt -> None; der Aufrufer (T9) behandelt das als nicht erreichbar.
    pub fn member_addr(&self, id: NodeId) -> Option<String> {
        self.map
            .read()
            .expect("MetaService map lock")
            .members
            .values()
            .find(|m| m.node_id == id.to_string())
            .map(|m| m.addr.clone())
    }

    /// Der authenticated Client (G1-Header) — fuer T9s Applied-Abfragen auf
    /// `/raft/{group}/applied` bei allen Replikaten.
    pub fn raft_client(&self) -> &reqwest::Client {
        &self.client
    }

    pub async fn groups(&self) -> BTreeMap<GroupId, Arc<MetaRaft>> {
        self.groups.lock().await.clone()
    }

    /// Lokale Gruppen-Stats (Task 12): Zaehler aus den Marker-Zeilen (Platte,
    /// kein raft-Queue-Kontakt — die Stats-Route haengt nie hinter einem
    /// langen Apply-Batch), `is_leader` aus der lokalen Raft-Metrik.
    /// `filter` = nur diese Gruppe. Speicherfehler an einer Gruppe uebergehen
    /// wir mit Warnung — die Route soll partial antworten koennen.
    pub async fn stats(&self, filter: Option<GroupId>) -> Vec<GroupStats> {
        let mut out = Vec::new();
        for (gid, raft) in self.groups().await {
            if filter.is_some_and(|f| f != gid) {
                continue;
            }
            let Ok(counters) = read_counters(&self.store, gid) else {
                tracing::warn!("meta-stats: Marker-Zeile {gid:?} unlesbar");
                continue;
            };
            out.push(GroupStats {
                group: gid,
                size_bytes: counters.size_bytes,
                writes_total: counters.writes_total,
                is_leader: raft.current_leader().await == Some(self.node),
            });
        }
        out
    }

    /// Startet/stopt Gruppen passend zur Map; idempotent (Watcher-Aufruf alle
    /// 2 s). Rueckgabe = erstem Fehler; bereits gestartete Gruppen bleiben
    /// stehen und der naechste Takt versucht den Rest.
    pub async fn sync_from(&self, map: &ShardMap) -> Result<(), MetaError> {
        *self.map.write().expect("MetaService map lock") = map.clone();
        let desired: BTreeMap<GroupId, &ShardWire> = map
            .shards
            .values()
            .filter(|s| s.replicas.contains(&self.node))
            .map(|s| (s.id, s))
            .collect();
        let mut groups = self.groups.lock().await;
        let stale: Vec<GroupId> = groups
            .keys()
            .filter(|g| !desired.contains_key(g))
            .cloned()
            .collect();
        for id in stale {
            if let Some(raft) = groups.remove(&id) {
                // shortcut: die Route bleibt als toter Handle in der Registry
                // stehen (kein unregister in raftbase); Orphan-Log-Freigabe
                // ist Task 15 (Gruppen-GC).
                let _ = raft.shutdown().await;
                tracing::info!("meta-Gruppe {id:?} beendet (nicht mehr repliziert)");
            }
        }
        let mut first_err = Ok(());
        for (id, shard) in desired {
            if groups.contains_key(&id) {
                continue;
            }
            match self.start_group(shard, map).await {
                Ok(raft) => {
                    groups.insert(id, raft);
                }
                Err(e) => {
                    tracing::warn!("meta-Gruppe {id:?} Start fehlgeschlagen: {e}");
                    if first_err.is_ok() {
                        first_err = Err(e);
                    }
                }
            }
        }
        first_err
    }

    async fn start_group(
        &self,
        shard: &ShardWire,
        map: &ShardMap,
    ) -> Result<Arc<MetaRaft>, MetaError> {
        let key = meta_group_key(shard.id);
        let log_store = LogStore::<MetaTypeConfig>::new(self.store.clone(), shard.id);
        let sm = MetaStateMachine::open(self.store.clone(), shard.id).map_err(storage_err)?;
        let factory =
            HttpFactory::<MetaTypeConfig, SnapshotData>::new(key.clone(), self.client.clone());
        let raft = Arc::new(
            MetaRaft::new(self.node, raft_config(), factory, log_store, sm)
                .await
                .map_err(raft_err)?,
        );
        self.http
            .register(key, Arc::new(RaftInstance::new(raft.clone())));
        // Bootstrap-Regel aus Spec §4 (auf Shards uebertragen): nur die
        // niedrigste Replica-ID stiftet, und nur wenn die Gruppe uninitialisiert
        // ist — Doppelbootstrap ist damit ausgeschlossen.
        if shard.replicas.iter().min() == Some(&self.node)
            && !raft.is_initialized().await.map_err(raft_err)?
        {
            let members: BTreeMap<NodeId, NodeInfo> = shard
                .replicas
                .iter()
                .map(|r| (*r, self.node_info(map, *r)))
                .collect();
            raft.initialize(members).await.map_err(raft_err)?;
        }
        Ok(raft)
    }

    /// RPC-Adresse eines Mitglieds: aus dem committeten Mitglieder-Register
    /// (PeerWire.addr ist die RPC-Adresse, ein Listener fuer alles); eigener
    /// Node und Unbekannte fallen auf die eigene Binde-Adresse zurueck.
    fn node_info(&self, map: &ShardMap, id: NodeId) -> NodeInfo {
        map.members
            .values()
            .find(|m| m.node_id == id.to_string())
            .map(|m| NodeInfo {
                addr: m.addr.clone(),
            })
            .unwrap_or_else(|| NodeInfo {
                addr: self.self_addr.to_string(),
            })
    }

    /// Alle Gruppen sauber beenden (Node-Shutdown). Die referenzen selbst
    /// (Registry, Store) fallen erst mit dem Drop des Dienstes.
    pub async fn shutdown(&self) {
        let drained: BTreeMap<GroupId, Arc<MetaRaft>> =
            std::mem::take(&mut *self.groups.lock().await);
        for (id, raft) in drained {
            if let Err(e) = raft.shutdown().await {
                tracing::debug!("meta-Gruppe {id:?} shutdown: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_raftbase::group_id_for_range;

    fn nid(n: u8) -> NodeId {
        NodeId([n; 16])
    }

    fn shard(replicas: [NodeId; 3]) -> ShardWire {
        ShardWire {
            id: group_id_for_range(b""),
            start: vec![],
            end: vec![],
            replicas,
            epoch: 1,
        }
    }

    fn map_with(shard: Option<ShardWire>) -> ShardMap {
        let mut map = ShardMap::default();
        if let Some(s) = shard {
            map.shards.insert(s.id, s);
        }
        map
    }

    #[tokio::test]
    async fn sync_from_startet_haelzt_und_stoppt_gruppen() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);

        // Fremde Replikate: Map known the shard, but starts no own group.
        let foreign = map_with(Some(shard([nid(8), nid(9), nid(10)])));
        svc.sync_from(&foreign).await.unwrap();
        assert_eq!(
            svc.route(b"key"),
            Some(foreign.shards.keys().next().copied().unwrap())
        );
        assert!(svc.groups().await.is_empty(), "ohne Rolle keine Gruppe");

        // Eigene Gruppe: startet, bootstrapped (niedrigste ID hier = me,
        // dreifach gesetzt -> Einwaehler-Mehrheit), laeuft nach erneutem Sync weiter.
        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let groups = svc.groups().await;
        assert_eq!(groups.len(), 1);
        let raft = groups.values().next().unwrap().clone();
        assert!(
            raft.is_initialized().await.unwrap(),
            "niedrigste Replica-ID bootstrapped"
        );
        svc.sync_from(&mine).await.unwrap();
        assert_eq!(svc.groups().await.len(), 1, "idempotent");

        // Shard faellt aus der Map: Gruppe sauber beendet, route leer.
        svc.sync_from(&ShardMap::default()).await.unwrap();
        assert!(svc.groups().await.is_empty());
        assert_eq!(svc.route(b"key"), None);

        svc.shutdown().await;
    }

    /// Task 12: `stats` liest die Zaehler aus den Marker-Zeilen der lokal
    /// laufenden Gruppen (kein Konsens needed) und meldet `is_leader` nach der
    /// lokalen Raft-Metrik. Fremde Filter-IDs Antwort leer.
    #[tokio::test]
    async fn stats_liest_marker_und_zeigt_eigene_fuehrung() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let svc = MetaService::new(me, "127.0.0.1:9999".parse().unwrap(), store, [7u8; 32]);
        assert!(svc.stats(None).await.is_empty(), "ohne Gruppen: leer");

        let mine = map_with(Some(shard([me, me, me])));
        svc.sync_from(&mine).await.unwrap();
        let gid = mine.shards.values().next().unwrap().id;

        // Einzel-Knoten-Stifter: Fuehrung nach der (kurzen) Wahl.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let got = loop {
            let s = svc.stats(Some(gid)).await;
            if s.iter().any(|g| g.is_leader) || std::time::Instant::now() >= deadline {
                break s;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert_eq!(got.len(), 1, "genau die gefilterte Gruppe");
        let g = &got[0];
        assert_eq!(g.group, gid);
        assert!(g.is_leader, "Gründer meldet eigene Führung: {g:?}");
        assert_eq!(
            (g.size_bytes, g.writes_total),
            (0, 0),
            "noch keine Daten-Anwendung: Nullen aus der Marker-Zeile"
        );
        assert!(svc.stats(Some(GroupId(4242))).await.is_empty());
        svc.shutdown().await;
    }
}
