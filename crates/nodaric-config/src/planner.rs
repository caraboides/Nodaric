//! Planner (Spec §6): runs on the leader of the config group and guards the
//! shard map. Task 11 knows exactly one plan: if the shard map is empty and
//! there are at least three members with `metadata_weight > 0`, ONE init
//! shard over the whole keyspace is committed — replicas are the three best
//! metadata nodes (tie-break: node ID ascending).
//!
//! Task 16 adds the auto-split decision [`Planner::plan_split`]: the stats
//! from the poll (Task 12) drive it — `size_bytes` or `writes_1s` of a group
//! over the threshold (TOML `[raft]`, defaults below) means "split this
//! group". The EXECUTION (fetch the median key at the shard leader, run the
//! `SplitDriver`) lives in the node runtime, because the driver needs the
//! meta crate — config cannot see it (cycle). SINGLE-FLIGHT (Ledger T14
//! rule B): the planner never runs two prepares at once; while a flight is
//! running, the tick SKIPS all split decisions (`inflight` parameter). One
//! flight per tick at most (log2 behavior: a child over the threshold splits
//! again later).
//!
//! Keyspace representation follows the T6 convention: the full range is
//! `{start: [], end: []}` (empty `end` = +∞). The brief notation "0..FF"
//! describes the same range — 0x00 is the implicit lower bound (empty start)
//! and an "FF..end" sentinel does not exist in the schema.

use nodaric_raftbase::{group_id_for_range, GroupId};
use serde::{Deserialize, Serialize};

use crate::{ConfigCmd, ConfigError, ConfigRole, NodeId, ShardMap, ShardWire};

/// Stats per shard group, collected by the stats report (Task 12) and passed
/// to [`Planner::tick`]. Deliberately minimal: only the split signals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardStats {
    pub group: GroupId,
    pub size_bytes: u64,
    pub writes_1s: u64,
}

/// Split thresholds (Spec §6): the compared units are the stats fields —
/// bytes of the group or applied writes per second. Values come from
/// `[raft] meta_split_size_bytes` / `meta_split_writes_per_s`
/// (nodaric-core, defaults documented there: 64 MiB / 500); the planner
/// only sees this structure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitThresholds {
    pub size_bytes: u64,
    pub writes_per_s: u64,
}

/// Replicas per shard (Global Constraint: 3).
const REPLICAS: usize = 3;

pub struct Planner;

impl Planner {
    /// One planner tick (every 10 s, Task-11 rule): only on the config
    /// leader (`leader_id() == self`) is planned — non-leaders are a no-op.
    /// Commit errors (no leader anymore, majority lost) come back as `Err`;
    /// the runtime logs a warning and retries on the next tick.
    /// Panic is never possible here.
    pub async fn tick(config: &ConfigRole, stats: &[ShardStats]) -> Result<(), ConfigError> {
        let _ = stats; // Split trigger: the tick hands it to plan_split (runtime).
        if config.leader_id().await != Some(config.id()) {
            return Ok(());
        }
        let map = config.local_shard_map().await;
        let Some(cmd) = Self::plan(&map) else {
            return Ok(());
        };
        let resp = config.execute(cmd).await?;
        if !resp.ok {
            // A rejection (overlap/duplicate) can only be a race with
            // another (old) leader — the next tick sees the shard map
            // filled and stops planning.
            return Err(ConfigError::Write(resp.reason.unwrap_or_default()));
        }
        Ok(())
    }

    /// Pure auto-split decision (Task 16, unit-test foundation): which group
    /// may this tick split — or `None` (no decision). Rules:
    /// - `inflight` -> `None`: a running split blocks ALL split decisions
    ///   (single-flight, Ledger T14 rule B — never two prepares
    ///   concurrently; the init plan is unaffected, `tick` runs first and
    ///   no-ops on a non-empty map anyway).
    /// - No stats for a group (leader unreachable) -> skip the group:
    ///   NEVER split blind.
    /// - Trigger strictly `>` (size or rate over threshold) — the default
    ///   limit itself does not trigger.
    /// - At most ONE split per tick: the first group in map order (group ID
    ///   ascending) that exceeds — no split storm, children are
    ///   re-evaluated later (log2, intended).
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

    /// Pure init-shard rule (unit-test foundation): empty shard map and at
    /// least three members with `metadata_weight > 0` -> `AddShard` over the
    /// whole keyspace. Replicas: rank by weight descending, ties by node ID
    /// ascending. Unparseable node IDs do not count as candidates (defensive
    /// rule — the join path only writes valid IDs).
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
                end: vec![], // empty = +∞ (T6 convention) -> whole keyspace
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
            other => panic!("expected AddShard, got {other:?}"),
        }
    }

    #[test]
    fn init_shard_takes_best_three_by_weight() {
        // Weights deliberately against the ID order: 2->70, 3->100,
        // 5->90, 6->80, 1->50, 4->60 -> top-3 in rank order [3, 5, 6].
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
            "whole keyspace (T6: empty end = +∞)"
        );
        assert_eq!(shard.epoch, 1);
        assert_eq!(shard.replicas, [nid(3), nid(5), nid(6)]);
    }

    #[test]
    fn equal_weight_picks_lowest_id() {
        // Six equal weights -> the three lowest IDs, ascending.
        let peers: Vec<PeerWire> = (1..=6u8).map(|n| peer(n, 5000)).collect();
        let shard = planned_shard(&map_with(&peers));
        assert_eq!(shard.replicas, [nid(1), nid(2), nid(3)]);
    }

    #[test]
    fn zero_weight_does_not_count_and_under_three_no_plan() {
        // Two weighted nodes + one with weight 0 -> no plan.
        let map = map_with(&[peer(1, 5000), peer(2, 5000), peer(3, 0)]);
        assert_eq!(Planner::plan(&map), None);
        // Three weighted nodes -> plan (the weight-0 node stays out).
        let map = map_with(&[peer(1, 1), peer(2, 1), peer(3, 1), peer(4, 0)]);
        assert_eq!(planned_shard(&map).replicas, [nid(1), nid(2), nid(3)]);
    }

    #[test]
    fn existing_shards_no_plan() {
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
    async fn tick_commits_init_shard_exactly_once() {
        // Real (single-node) config role: the tick commits the init shard,
        // the next tick is a no-op thanks to the shard guard — and the
        // passed stats change nothing in both (Task-13 foundation).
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
        assert_eq!(map.shards.len(), 1, "exactly one init shard");
        let shard = map.shards.values().next().unwrap();
        assert_eq!(shard.replicas, [nid(2), nid(4), nid(3)], "best-3 by weight");
        assert!(shard.start.is_empty() && shard.end.is_empty());
        // Second tick: map no longer empty -> no duplicate, no error.
        Planner::tick(&role, &stats).await.unwrap();
        assert_eq!(role.local_shard_map().await.shards.len(), 1);
        role.shutdown().await.unwrap();
    }

    // ---- Task 16: auto-split decision (pure, without role) ----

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
    fn plan_split_boundaries_and_single_flight() {
        let a = GroupId(10);
        let map = split_map(&[(a, b"", b"")]);
        // Threshold exceeded + stats present -> Some(exactly this group).
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 1025, 0)], &th(1024, 500), false),
            Some(a)
        );
        // Write rate triggers just the same.
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 10, 501)], &th(1024, 500), false),
            Some(a)
        );
        // Strict `>`: exactly at the threshold does not trigger.
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 1024, 500)], &th(1024, 500), false),
            None
        );
        // Stats missing (leader unreachable) -> NEVER split.
        assert_eq!(Planner::plan_split(&map, &[], &th(1024, 500), false), None);
        // Stats for a DIFFERENT group do not count for the map group.
        assert_eq!(
            Planner::plan_split(
                &map,
                &[stat(GroupId(99), 1 << 40, 1 << 40)],
                &th(1024, 500),
                false
            ),
            None
        );
        // Single-flight: a running flight -> not a single split decision.
        assert_eq!(
            Planner::plan_split(&map, &[stat(a, 1 << 40, 1 << 40)], &th(1024, 500), true),
            None
        );
    }

    #[test]
    fn plan_split_one_per_tick_in_map_order() {
        // Two shards, one oversized -> only the oversized one; both
        // oversized -> the first map group (GroupId ascending): at most one
        // split per tick (no storm), the rest comes later.
        let map = split_map(&[(GroupId(20), b"m", b""), (GroupId(10), b"", b"m")]);
        let stats = [stat(GroupId(10), 9, 9), stat(GroupId(20), 9999, 0)];
        assert_eq!(
            Planner::plan_split(&map, &stats, &th(1024, 500), false),
            Some(GroupId(20)),
            "the only exceeded group wins"
        );
        let stats = [stat(GroupId(10), 9999, 0), stat(GroupId(20), 9999, 0)];
        assert_eq!(
            Planner::plan_split(&map, &stats, &th(1024, 500), false),
            Some(GroupId(10))
        );
    }
}
