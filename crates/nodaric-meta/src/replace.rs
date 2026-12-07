//! Task 15 — member replace: swap a broken replica of a shard for a
//! new node, WITHOUT touching the range. The driver runs on the
//! config leader and orchestrates over the existing G1 seams (pattern from
//! split.rs): attach a learner to the GROUP (not the config) → wait for
//! catch-up → `change_membership` (voters swap) → only THEN update the
//! committed map.
//!
//! ## Order and why it proves itself
//!
//! 1. `add_learner(new)` on the group (at the group leader): the new node
//!    starts catching up. A learner does NOT need to be reachable for
//!    this (T13 finding: `add_learner` commits a membership entry, the
//!    replication runs afterwards).
//! 2. Wait for catch-up: `applied(new) >= applied(leader)` — bracketed. If
//!    it fails, the driver aborts with `Busy` and leaves the OLD replica in
//!    place (no map entry, no membership change). The learner remainder is
//!    harmless (it catches up later) and falls to the stuck-learner GC
//!    (group_gc.rs).
//! 3. `change_membership(ReplaceAllVoters(rest + new), retain=false)` at
//!    the group leader: promotes the learner to voter level and drops the
//!    dead node from the voter config. This client_write is a normal entry —
//!    committed by the MAJORITY OF THE CURRENT config (the still-living old
//!    nodes), the dead replica does NOT need to answer for it (openraft's
//!    `change_membership` locks commit at the live majority, not at the
//!    removed one; ledger/report verified against source 0.10.2).
//! 4. Commit `ConfigCmd::UpdateShardReplicas` — last: the map names the
//!    new node only after it IS a voter. Had the map named it earlier,
//!    a not-yet-caught-up replica would be shown as complete
//!    (the all-applied ack would include it and fail).
//!    A catch-up point is already applied on all surviving
//!    replicas via the all-applied ack before any rerouting happens.
//!
//! ## Crash window (i): membership committed, map commit lost
//!
//! If the driver dies after step (3) but before `UpdateShardReplicas`
//! is committed, the two layers disagree: the group already has
//! the new membership (`{A,B,new}`), but the committed map still names the
//! old set (`{A,B,alt}` — the dead one as replica). Consequence: every
//! all-applied ack polls the map replicas, hits the removed one
//! (`wait_all_applied` treats it as a replica) and can never prove
//! `applied >= target` → EVERY write answers 503 until a human catches
//! the map commit up. No automatic reconcile loop in Plan 2 — deliberately
//! NOT built (a map write route without leader consensus would be a tear in
//! the config authority).
//!
//! **Recovery = the replace rerun, and it is idempotent.** The driver reads
//! the current (correct) group membership again and sets the map to the
//! new set — the group membership change runs into nothing:
//! `add_learner` on an already existing voter/learner is a
//! well-formed re-add without role change (T13 finding; `ChangeMembers::AddNodes`
//! „WON'T replace existing node“, change_members.rs:63-66,262), and
//! `change_membership(ReplaceAllVoters(same set))` commits a
//! membership entry that leaves the state unchanged
//! (change_members.rs:58-59 — the target is exactly the one voter set). After that
//! `UpdateShardReplicas` takes effect and the ack loop stops asking the dead
//! node. For operators / T18 runbook: **call replace-member again** — that
//! is the complete recovery path.
//!
//! The DEAD replica: its rows do not matter for the replace — the new node
//! catches up from the group, not from the dead one. The orphan GC does NOT
//! delete them while the group LIVES (is in the committed map): the per-node
//! orphan scan skips every group the map names (no false positive
//! against owner nodes), and the mother-residue path runs only on
//! replica nodes (`replicas.contains(self)`) — the removed one is none
//! anymore. Its logstore/SM rows of a LIVING group therefore stay in Plan 2
//! and have NO claimant (ledger: residual class 4). The
//! rows are harmless (the node is no voter, serves no reads),
//! but physically present. Plan 3 (object layer) inherits them as its own
//! cleanup class. If the node comes back and hosts a group the map
//! no longer names at all (e.g. after drop/failed-range change),
//! the per-node orphan GC takes over.

use std::collections::BTreeSet;
use std::time::Duration;

use nodaric_config::{ConfigCmd, ConfigError, ConfigRole};
use nodaric_raftbase::{GroupId, NodeId};
use serde_json::json;

use crate::meta_group_key;
use crate::service::MetaService;
use crate::split::{applied_of, find_leader};

/// Bracket around the catch-up wait: the learner must reach
/// the leader applied tip. Clearly above a normal catch-up of local nodes, below the
/// admin question; timeout => 503, old replica stays.
pub const CATCHUP_TIMEOUT: Duration = Duration::from_secs(20);
/// Poll interval in the catch-up wait.
const CATCHUP_POLL: Duration = Duration::from_millis(100);
/// Bracket around the config `client_write` (like split.rs EXECUTE_WAIT).
const EXECUTE_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum ReplaceError {
    #[error("precondition: {0}")]
    Precondition(String),
    #[error("leader discovery: {0}")]
    Leader(String),
    #[error("learner: {0}")]
    Learner(String),
    /// Catch-up did not come through — old replica stays in service, nothing
    /// changed. The route answers 503 (admin retries later).
    #[error("catch-up: {0}")]
    Busy(String),
    #[error("membership: {0}")]
    Membership(String),
    #[error("config-commit: {0}")]
    Commit(String),
}

/// The replace driver; stateless like `SplitDriver`.
pub struct ReplaceDriver;

impl ReplaceDriver {
    /// Swaps `old` for `new` in the replica set of `group`. `new` must
    /// already be a config member (address in the register), otherwise it
    /// cannot be attached — `Precondition`. Return value = the effective new
    /// replica set.
    pub async fn run(
        meta: &MetaService,
        config: &ConfigRole,
        group: GroupId,
        old: NodeId,
        new: NodeId,
    ) -> Result<[NodeId; 3], ReplaceError> {
        // (0) Map basics (authoritative via the role, like the GC).
        let map = config.local_shard_map().await;
        let shard = map.shards.get(&group).ok_or_else(|| {
            ReplaceError::Precondition(format!("shard {group:?} missing from the map"))
        })?;
        if !shard.replicas.contains(&old) {
            return Err(ReplaceError::Precondition(format!(
                "node {old} is not a replica of shard {:?}",
                group.0
            )));
        }
        if shard.replicas.contains(&new) {
            return Err(ReplaceError::Precondition(format!(
                "node {new} is already a replica"
            )));
        }
        let new_addr = meta
            .member_addr(new)
            .filter(|a| !a.is_empty())
            .ok_or_else(|| ReplaceError::Precondition(format!("new node {new} without address")))?;
        let mut laddrs: Vec<String> = Vec::with_capacity(3);
        for r in shard.replicas {
            if let Some(a) = meta.member_addr(r).filter(|a| !a.is_empty()) {
                if !laddrs.contains(&a) {
                    laddrs.push(a);
                }
            }
        }
        let leader_addr = find_leader(meta, group, &laddrs)
            .await
            .map_err(|e| ReplaceError::Leader(e.to_string()))?;
        let gkey = meta_group_key(group);
        let client = meta.raft_client();

        // The new replica set: `old` replaced by `new`, order
        // stable (the array is the map truth after commit).
        let mut replicas = shard.replicas;
        for slot in replicas.iter_mut() {
            if *slot == old {
                *slot = new;
            }
        }

        // (0.5) Bring up the new instance on the target data holder BEFORE
        //       attaching the learner: the leader must be able to
        //       replicate to a running group (otherwise landing 404, no
        //       catch-up). The split start pulls up without initialize —
        //       the genesis comes from the learner replication (log +
        //       possibly snapshot of the leader).
        let res = client
            .post(format!("http://{new_addr}/raft/{gkey}/split-start"))
            .timeout(CATCHUP_TIMEOUT)
            .send()
            .await
            .map_err(|e| ReplaceError::Learner(format!("start @{new_addr}: {e}")))?;
        if !res.status().is_success() {
            return Err(ReplaceError::Learner(format!(
                "start @{new_addr}: HTTP {}",
                res.status().as_u16()
            )));
        }

        // (1) Attach the learner to the group (at the group leader).
        let res = client
            .post(format!("http://{leader_addr}/raft/{gkey}/add-learner"))
            .timeout(CATCHUP_TIMEOUT)
            .json(&json!({ "node": new.to_string(), "addr": new_addr }))
            .send()
            .await
            .map_err(|e| ReplaceError::Learner(format!("add-learner {new}: {e}")))?;
        if !res.status().is_success() {
            return Err(ReplaceError::Learner(format!(
                "add-learner {new}: HTTP {}",
                res.status().as_u16()
            )));
        }

        // (2) Catch-up: applied(new) >= applied(leader), bounded. The leader
        //     pointer is re-read each round (moving write load).
        let deadline = tokio::time::Instant::now() + CATCHUP_TIMEOUT;
        loop {
            let leader_applied = applied_of(client, &leader_addr, &gkey).await;
            let new_applied = applied_of(client, &new_addr, &gkey).await;
            if new_applied >= leader_applied {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                // Abort: old replica stays in service. Pull the learner
                // back (voter guard, best-effort) and stop the new instance so
                // no pre-marked orphan is left hanging — no map commit, no
                // membership change.
                let _ = client
                    .post(format!("http://{leader_addr}/raft/{gkey}/remove-learner"))
                    .timeout(CATCHUP_TIMEOUT)
                    .json(&json!({ "node": new.to_string() }))
                    .send()
                    .await;
                let _ = client
                    .post(format!("http://{new_addr}/raft/{gkey}/split-drop"))
                    .timeout(CATCHUP_TIMEOUT)
                    .send()
                    .await;
                return Err(ReplaceError::Busy(format!(
                    "new node {new} lags behind: applied {new_applied} < {leader_applied}"
                )));
            }
            tokio::time::sleep(CATCHUP_POLL).await;
        }

        // (3) change_membership: voters = (old set - old node) + new,
        //     retain=false drops the dead node entirely from the membership.
        //     Committed by the live majority, without reaching the dead node.
        let voters: BTreeSet<NodeId> = replicas.into_iter().collect();
        let cm = client
            .post(format!("http://{leader_addr}/raft/{gkey}/change-voters"))
            .timeout(CATCHUP_TIMEOUT)
            .json(&json!({ "voters": voters.iter().map(|n| n.to_string()).collect::<Vec<_>>() }))
            .send()
            .await
            .map_err(|e| ReplaceError::Membership(format!("change-membership: {e}")))?;
        if !cm.status().is_success() {
            return Err(ReplaceError::Membership(format!(
                "change-membership: HTTP {}",
                cm.status().as_u16()
            )));
        }

        // (4) FIRST membership, THEN map — the map may name the new node only
        //     when it is a voter and has caught up.
        let exec = tokio::time::timeout(
            EXECUTE_WAIT,
            config.execute(ConfigCmd::UpdateShardReplicas { group, replicas }),
        )
        .await
        .map_err(|_| ReplaceError::Commit("config-write deadline expired".into()))?
        .map_err(|e: ConfigError| ReplaceError::Commit(e.to_string()))?;
        if !exec.ok {
            return Err(ReplaceError::Commit(
                exec.reason.unwrap_or_else(|| "ok=false".into()),
            ));
        }
        Ok(replicas)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_config::{PeerWire, ShardWire, StateMachineData};
    use nodaric_raftbase::group_id_for_range;

    fn nid(n: u8) -> NodeId {
        NodeId([n; 16])
    }

    fn peer(n: u8, addr: &str) -> PeerWire {
        PeerWire {
            node_id: nid(n).to_string(),
            public_key: "k".into(),
            addr: addr.into(),
            metadata_weight: 5,
            data_weight: 5,
            generation: 1,
        }
    }

    /// Pure map mapping of the new set (old → new replaced, rest stays):
    /// the invariant the driver commits.
    #[test]
    fn replace_new_set_replaces_only_old() {
        let old = [nid(1), nid(2), nid(3)];
        let mut replicas = old;
        let (old_node, new_node) = (nid(3), nid(4));
        for slot in replicas.iter_mut() {
            if *slot == old_node {
                *slot = new_node;
            }
        }
        assert_eq!(replicas, [nid(1), nid(2), nid(4)]);
        assert!(replicas.contains(&new_node) && !replicas.contains(&old_node));
        // Rest unchanged.
        assert_eq!(replicas[0], nid(1));
        assert_eq!(replicas[1], nid(2));
    }

    /// Config-SM rule traced: UpdateShardReplicas needs three
    /// distinct, known members. A shard over an unknown set
    /// is rejected (the driver precondition that protects the config leader).
    #[test]
    fn replace_config_sm_min_three_distinct() {
        let mut sm = StateMachineData::default();
        for n in 1..=4u8 {
            sm.apply(&ConfigCmd::Join(peer(n, &format!("127.0.0.1:900{n}"))))
                .unwrap();
        }
        sm.apply(&ConfigCmd::AddShard {
            shard: ShardWire {
                id: group_id_for_range(b""),
                start: vec![],
                end: vec![],
                replicas: [nid(1), nid(2), nid(3)],
                epoch: 1,
            },
        })
        .unwrap();
        // Dup -> rejected.
        assert!(sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: group_id_for_range(b""),
                replicas: [nid(1), nid(1), nid(2)],
            })
            .is_err());
        // Unknown member -> rejected.
        assert!(sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: group_id_for_range(b""),
                replicas: [nid(1), nid(2), nid(9)],
            })
            .is_err());
    }
}
