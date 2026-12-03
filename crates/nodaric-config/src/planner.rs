//! Planner (Spec §6): laeuft auf dem Leader der Config-Gruppe und huetet die
//! Shard-Map. Task 11 kennt genau einen Plan: ist die Shard-Map leer und es
//! gibt mindestens drei Mitglieder mit `metadata_weight > 0`, wird EIN
//! Init-Shard ueber den ganzen Keyspace committet — Replikate sind die drei
//! besten Metadaten-Nodes (Tie-Break: Node-ID aufsteigend).
//!
//! Keyspace-Darstellung folgt der T6-Konvention: die volle Range ist
//! `{start: [], end: []}` (leeres `end` = +∞). Die Brief-Notation "0..FF"
//! beschreibt dieselbe Range — 0x00 ist als Lower-Bound implizit (start leer)
//! und ein "FF..Ende"-Sentinel existiert im Schema nicht.
//!
//! `ShardStats` sind fuer Task 12/13 vorbereitet (Split-Ausloeser
//! `size_bytes > 64 MB` bzw. Writes/s); der Init-Plan nimmt und ignoriert sie
//! bewusst — keine spekulative Split-Logik.

use nodaric_raftbase::{group_id_for_range, GroupId};
use serde::{Deserialize, Serialize};

use crate::{ConfigCmd, ConfigError, ConfigRole, NodeId, ShardMap, ShardWire};

/// Statistik je Shard-Gruppe, eingesammelt vom Stats-Report (Task 12) und an
/// [`Planner::tick`] weitergegeben. Bewusst minimal: nur die Split-Signale.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardStats {
    pub group: GroupId,
    pub size_bytes: u64,
    pub writes_1s: u64,
}

/// Replikate pro Shard (Global Constraint: 3).
const REPLICAS: usize = 3;

pub struct Planner;

impl Planner {
    /// Ein Planner-Takt (alle 10 s, Task-11-Regel): nur am Config-Leader
    /// (`leader_id() == self`) wird geplant — Nicht-Leader sind ein No-op.
    /// Commit-Fehler (kein Leader mehr, Mehrheit weg) kommen als `Err` zurueck;
    /// der Runtime protokolliert Warnung und versucht es beim naechsten Takt
    /// erneut. Panic ist hier nie moeglich.
    pub async fn tick(config: &ConfigRole, stats: &[ShardStats]) -> Result<(), ConfigError> {
        let _ = stats; // shortcut: Split-Ausloeser (Stats) leben ab Task 13.
        if config.leader_id().await != Some(config.id()) {
            return Ok(());
        }
        let map = config.local_shard_map().await;
        let Some(cmd) = Self::plan(&map) else {
            return Ok(());
        };
        let resp = config.execute(cmd).await?;
        if !resp.ok {
            // Eine Abweisung (Ueberlapp/Duplikat) kann nur ein Wettlauf mit
            // einem anderen (alten) Leader sein — der naechste Takt sieht die
            // Shard-Map gefuellt und hoert auf zu planen.
            return Err(ConfigError::Write(resp.reason.unwrap_or_default()));
        }
        Ok(())
    }

    /// Reine Init-Shard-Regel (Unit-Test-Fundament): leere Shard-Map und
    /// mindestens drei Mitglieder mit `metadata_weight > 0` -> `AddShard` ueber
    /// den ganzen Keyspace. Replikate: Rangfolge Weight absteigend, bei
    /// Gleichstand Node-ID aufsteigend. Unparseable Node-IDs zahlen nicht als
    /// Kandidaten (defensive Regel — der Join-Pfad schreibt nur valide IDs).
    fn plan(map: &ShardMap) -> Option<ConfigCmd> {
        if !map.shards.is_empty() {
            return None;
        }
        let mut best: Vec<(u16, NodeId)> = map
            .members
            .values()
            .filter(|p| p.metadata_weight > 0)
            .filter_map(|p| {
                p.node_id
                    .parse::<NodeId>()
                    .ok()
                    .map(|id| (p.metadata_weight, id))
            })
            .collect();
        if best.len() < REPLICAS {
            return None;
        }
        best.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        Some(ConfigCmd::AddShard {
            shard: ShardWire {
                id: group_id_for_range(b""),
                start: vec![],
                end: vec![], // leer = +∞ (T6-Konvention) -> ganzer Keyspace
                replicas: [best[0].1, best[1].1, best[2].1],
                epoch: 1,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PeerWire, StateMachineData};
    use nodaric_raftbase::NodeInfo;
    use std::collections::BTreeMap;
    use std::time::Duration;

    fn nid(n: u8) -> NodeId {
        NodeId([n; 16])
    }

    fn peer(n: u8, weight: u16) -> PeerWire {
        PeerWire {
            node_id: nid(n).to_string(),
            public_key: "k".into(),
            addr: "127.0.0.1:9001".into(),
            metadata_weight: weight,
            data_weight: 0,
            generation: 1,
        }
    }

    fn map_with(peers: &[PeerWire]) -> ShardMap {
        let mut sm = StateMachineData::default();
        for p in peers {
            sm.apply(&ConfigCmd::Join(p.clone())).unwrap();
        }
        sm.shard_map()
    }

    fn planned_shard(map: &ShardMap) -> ShardWire {
        match Planner::plan(map) {
            Some(ConfigCmd::AddShard { shard }) => shard,
            other => panic!("AddShard erwartet, bekam {other:?}"),
        }
    }

    #[test]
    fn init_shard_nimmt_best_drei_nach_weight() {
        // Gewichte absichtlich gegen die ID-Reihenfolge: 2->70, 3->100,
        // 5->90, 6->80, 1->50, 4->60 -> Top-3 in Rangfolge [3, 5, 6].
        let map = map_with(&[
            peer(2, 70),
            peer(3, 100),
            peer(5, 90),
            peer(6, 80),
            peer(1, 50),
            peer(4, 60),
        ]);
        let shard = planned_shard(&map);
        assert_eq!(shard.id, group_id_for_range(b""));
        assert!(
            shard.start.is_empty() && shard.end.is_empty(),
            "ganzer Keyspace (T6: leeres Ende = +∞)"
        );
        assert_eq!(shard.epoch, 1);
        assert_eq!(shard.replicas, [nid(3), nid(5), nid(6)]);
    }

    #[test]
    fn gleicher_weight_bricht_niedrigste_id() {
        // Sechs gleiche Gewichte -> die drei niedrigsten IDs, aufsteigend.
        let peers: Vec<PeerWire> = (1..=6u8).map(|n| peer(n, 5000)).collect();
        let shard = planned_shard(&map_with(&peers));
        assert_eq!(shard.replicas, [nid(1), nid(2), nid(3)]);
    }

    #[test]
    fn gewicht_null_zahlt_nicht_und_unter_drei_kein_plan() {
        // Zwei gewichtete Nodes + einer mit Weight 0 -> kein Plan.
        let map = map_with(&[peer(1, 5000), peer(2, 5000), peer(3, 0)]);
        assert_eq!(Planner::plan(&map), None);
        // Drei gewichtete Nodes -> Plan (die Weight-0-Node bleibt draussen).
        let map = map_with(&[peer(1, 1), peer(2, 1), peer(3, 1), peer(4, 0)]);
        assert_eq!(planned_shard(&map).replicas, [nid(1), nid(2), nid(3)]);
    }

    #[test]
    fn bestehende_shards_kein_plan() {
        let mut map = map_with(&[peer(1, 9), peer(2, 9), peer(3, 9)]);
        let seed = ShardWire {
            id: group_id_for_range(b"a"),
            start: b"a".to_vec(),
            end: vec![],
            replicas: [nid(1), nid(2), nid(3)],
            epoch: 1,
        };
        map.shards.insert(seed.id, seed);
        assert_eq!(Planner::plan(&map), None);
    }

    #[tokio::test]
    async fn tick_committed_init_shard_genau_einmal() {
        // Echte (ein-knotige) Config-Rolle: Takt committet den Init-Shard,
        // der naechste Takt ist dank Shard-Guard ein No-op — und die mit-
        // uebergebenen Stats aendern an beidem nichts (Task-13-Fundament).
        let dir = tempfile::tempdir().unwrap();
        let me = nid(1);
        let mut members: BTreeMap<NodeId, NodeInfo> = BTreeMap::new();
        members.insert(
            me,
            NodeInfo {
                addr: "127.0.0.1:0".into(),
            },
        );
        let role = ConfigRole::start(
            me,
            "127.0.0.1:0".parse().unwrap(),
            members,
            dir.path(),
            [3u8; 32],
        )
        .await
        .unwrap();
        role.maybe_bootstrap(true).await.unwrap();
        role.wait_leader(Duration::from_secs(5)).await.unwrap();
        for p in [peer(2, 300), peer(3, 100), peer(4, 200), peer(5, 0)] {
            role.execute(ConfigCmd::Join(p)).await.unwrap();
        }
        let stats = vec![ShardStats {
            group: group_id_for_range(b""),
            size_bytes: u64::MAX,
            writes_1s: u64::MAX,
        }];
        Planner::tick(&role, &stats).await.unwrap();
        let map = role.local_shard_map().await;
        assert_eq!(map.shards.len(), 1, "genau ein Init-Shard");
        let shard = map.shards.values().next().unwrap();
        assert_eq!(
            shard.replicas,
            [nid(2), nid(4), nid(3)],
            "best-3 nach Weight"
        );
        assert!(shard.start.is_empty() && shard.end.is_empty());
        // Zweiter Takt: Map nicht mehr leer -> kein Duplikat, kein Fehler.
        Planner::tick(&role, &stats).await.unwrap();
        assert_eq!(role.local_shard_map().await.shards.len(), 1);
        role.shutdown().await.unwrap();
    }
}
