//! Planner (Spec §6): laeuft auf dem Leader der Config-Gruppe und huetet die
//! Shard-Map. Task 11 kennt genau einen Plan: ist die Shard-Map leer und es
//! gibt mindestens drei Mitglieder mit `metadata_weight > 0`, wird EIN
//! Init-Shard ueber den ganzen Keyspace committet — Replikate sind die drei
//! besten Metadaten-Nodes (Tie-Break: Node-ID aufsteigend).
//!
//! Task 16 ergaenzt die Auto-Split-Entscheidung [`Planner::plan_split`]: die
//! Stats aus dem Poll (Task 12) treiben sie — `size_bytes` oder `writes_1s`
//! einer Gruppe ueber der Schwelle (TOML `[raft]`, Defaults unten) bedeutet
//! „splitte diese Gruppe". Die AUSFUEHRUNG (Median-Key beim Shard-Leader
//! holen, `SplitDriver` fahren) liegt im Node-Runtime, weil der Treiber das
//! Meta-Crate braucht — Config kann es nicht sehen (Zyklus). SINGLE-FLIGHT
//! (Ledger T14 Regel B): der Planner fahrt nie zwei Prepare gleichzeitig;
//! waehrend ein Flug laeuft, ueberspringt der Takt ALLE Split-Entscheidungen
//! (`inflight`-Parameter). Ein Flug pro Takt hoch eins (log2-Verhalten: ein
//! Kind ueber Schwelle splittet spaeter erneut).
//!
//! Keyspace-Darstellung folgt der T6-Konvention: die volle Range ist
//! `{start: [], end: []}` (leeres `end` = +∞). Die Brief-Notation "0..FF"
//! beschreibt dieselbe Range — 0x00 ist als Lower-Bound implizit (start leer)
//! und ein "FF..Ende"-Sentinel existiert im Schema nicht.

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

/// Split-Schwellen (Spec §6): die verglichenen Einheiten sind die
/// Stats-Felder — Bytes der Gruppe bzw. angewandte Writes pro Sekunde.
/// Werte kommen aus `[raft] meta_split_size_bytes` /
/// `meta_split_writes_per_s` (nodaric-core, Defaults dort dokumentiert:
/// 64 MiB / 500); der Planner sieht nur diese Struktur.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitThresholds {
    pub size_bytes: u64,
    pub writes_per_s: u64,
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
        let _ = stats; // Split-Ausloeser: hier uebergibt der Takt an plan_split (Runtime).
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

    /// Reine Auto-Split-Entscheidung (Task 16, Unit-Test-Fundament): welche
    /// Gruppe darf dieser Takt splitten — oder `None` (kein Beschluss). Regeln:
    /// - `inflight` -> `None`: ein laufender Split blockiert ALLE
    ///   Split-Entscheidungen (Single-Flight, Ledger T14 Regel B — nie zwei
    ///   Prepare concurrently; Init-Plan ist davon unberuehrt, `tick` laeuft
    ///   zuerst und no-oppt bei nicht-leerer Map ohnehin).
    /// - Keine Stats fuer eine Gruppe (Leader unerreichbar) -> Gruppe
    ///   ueberspringen: NIEMALS blind splitten.
    /// - Trigger strikt `>` (Groesse oder Rate ueber Schwelle) — die
    ///   Defaultgrenze selbst traegt nicht aus.
    /// - Hochstens EIN Split pro Takt: die erste Gruppe in Map-Reihenfolge
    ///   (Gruppen-ID aufsteigend), die ueberschreitet — kein Split-Sturm,
    ///   Kinder werden spaeter erneut bewertet (log2, gewollt).
    pub fn plan_split(
        map: &ShardMap,
        stats: &[ShardStats],
        th: &SplitThresholds,
        inflight: bool,
    ) -> Option<GroupId> {
        if inflight {
            return None;
        }
        map.shards
            .values()
            .find(|shard| {
                stats.iter().any(|s| {
                    s.group == shard.id
                        && (s.size_bytes > th.size_bytes || s.writes_1s > th.writes_per_s)
                })
            })
            .map(|s| s.id)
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

    // ---- Task 16: Auto-Split-Entscheidung (rein, ohne Rolle) ----

    fn split_map(shards: &[(GroupId, &[u8], &[u8])]) -> ShardMap {
        let mut map = ShardMap::default();
        for (id, start, end) in shards {
            map.shards.insert(
                *id,
                ShardWire {
                    id: *id,
                    start: start.to_vec(),
                    end: end.to_vec(),
                    replicas: [nid(1), nid(2), nid(3)],
                    epoch: 1,
                },
            );
        }
        map
    }

    fn th(size: u64, rate: u64) -> SplitThresholds {
        SplitThresholds {
            size_bytes: size,
            writes_per_s: rate,
        }
    }

    fn stat(g: GroupId, size: u64, rate: u64) -> ShardStats {
        ShardStats {
            group: g,
            size_bytes: size,
            writes_1s: rate,
        }
    }

    #[test]
    fn plan_split_grenzen_und_single_flight() {
        let a = GroupId(10);
        let map = split_map(&[(a, b"", b"")]);
        // Schwelle ueberschritten + Stats da -> Some(genau diese Gruppe).
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 1025, 0)], &th(1024, 500), false),
            Some(a)
        );
        // Schreibrate loest ebenso aus.
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 10, 501)], &th(1024, 500), false),
            Some(a)
        );
        // Strenges `>`: exakt an der Schwelle traegt nicht aus.
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 1024, 500)], &th(1024, 500), false),
            None
        );
        // Stats fehlen (Leader unerreichbar) -> NIE splitten.
        assert_eq!(Planner::plan_split(&map, &[], &th(1024, 500), false), None);
        // Stats fuer eine ANDERE Gruppe zaehlen nicht fuer die Map-Gruppe.
        assert_eq!(
            Planner::plan_split(
                &map,
                &[stat(GroupId(99), 1 << 40, 1 << 40)],
                &th(1024, 500),
                false
            ),
            None
        );
        // Single-Flight: laufender Flug -> keine einzige Split-Entscheidung.
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 1 << 40, 1 << 40)], &th(1024, 500), true),
            None
        );
    }

    #[test]
    fn plan_split_einer_pro_takt_in_map_reihenfolge() {
        // Zwei Shards, einer uebergross -> nur der uebergrosse; beide
        // uebergross -> die erste Map-Gruppe (GroupId aufsteigend): hochstens
        // ein Split pro Takt (kein Sturm), der Rest faellt spaeter.
        let map = split_map(&[(GroupId(20), b"m", b""), (GroupId(10), b"", b"m")]);
        let stats = [stat(GroupId(10), 9, 9), stat(GroupId(20), 9999, 0)];
        assert_eq!(
            Planner::plan_split(&map, &stats, &th(1024, 500), false),
            Some(GroupId(20)),
            "die einzige ueberschrittene Gruppe gewinnt"
        );
        let stats = [stat(GroupId(10), 9999, 0), stat(GroupId(20), 9999, 0)];
        assert_eq!(
            Planner::plan_split(&map, &stats, &th(1024, 500), false),
            Some(GroupId(10))
        );
    }
}
