//! Task 13/14 — split protocol PART A (quiesce + learner + snapshot)
//! and PART B (commit + unquiesce + cleanup).
//!
//! The `SplitDriver` runs on the config leader. Part A prepares the
//! right shard group, WITHOUT committing anything to the config; part B
//! commits the plan and opens both sides. Flow (spec §5, part A):
//!
//! 1. Discover the mother leader (stats sweep over the replica
//!    addresses — the driver does not necessarily host the mother
//!    group itself).
//! 2. Attach the right nodes as learners to the mother group
//!    (`add-learner`, non-blocking; spec §5 "right group: learner →
//!    …"). A learner whose address is missing from the register is
//!    skipped (warn) — without an address the mother cannot deliver
//!    anything to it anyway.
//! 3. Quiesce: set the gate on ALL mother replicas (not only at the
//!    leader: on a leadership change inside the window an un-gated
//!    successor would keep writing and acking — the alarm "no
//!    acked-write behind the inoculation point" only fires with the
//!    gate on all replicas). Watermark per node = its local committed
//!    at gate-set; wait for applied >= own watermark. The applied
//!    point may run past the watermark via straddle batches — what
//!    counts is the STABLE point from the snapshot, not the watermark
//!    number (sm.rs gate docs).
//! 4. Fetch the mother snapshot at the leader (the route builds it
//!    directly from the SM — the apply worker hangs on the gate, and
//!    the `with_state_machine` channel of the raft core anyway), filter
//!    rows on `>= split_key` (`MetaStateMachine::filter_snapshot`).
//!    There is ONE install AFTER the quiesce: spec §5 demands no warm
//!    seed before the gate, and a second install would be superfluous
//!    pull (deviation note in the report).
//! 5. Right nodes: start the group (`split-start`, without
//!    `initialize` — the genesis group is inoculated from the snapshot)
//!    and install the filtered snapshot via the EXISTING raftbase route
//!    `/raft/{group}/snapshot` (T5 envelope). The meta row carries the
//!    RIGHT membership (replicas_r), so the group can elect and serve
//!    from the snapshot alone; the applied pointer inherits the mother
//!    position, so "right applied >= mother applied at quiesce" counts
//!    directly.
//! 6. Verify: applied on all right nodes >= stable point.
//! 7. Success: plan back — the mother stays QUIESCED (T14 commits the
//!    map and opens both sides). Every failure from step 3 on runs into
//!    the abort: open the gate, pull the learners back, stop the right
//!    instances — all error paths leave the cluster writable.
//!
//! Residues (deliberate, T15-GC): the COMMIT path resets the right
//! genesis via `split-reset` (log/rows/meta rows away) when it breaks
//! off before the map commit or loses the witness. After a process
//! CRASH mid-window, orphaned right instances plus rows can stay in
//! the `meta.redb` (no driver left to clean); the registry by contrast
//! carries no corpses: since T15 the stop and GC paths unregister
//! their group (`RaftHttpState::unregister`).
//! Learner pull-back is best-effort: if it fails (e.g. leadership
//! change), the learner entry stays in the mother membership —
//! harmless (pure catch-up, blocks neither commit nor reads), GC with
//! T15.
//!
//! ## PART B (Task 14): commit + unquiesce
//!
//! `SplitDriver::commit(meta, config, plan)` commits the finished plan
//! and opens the mother. Order per attempt (`commit_once`):
//!
//! 1. WITNESS — the applied point of EVERY mother replica must not
//!    have passed `plan.stable_applied`. applied > stable means: the
//!    gate was open in between (process crash at the gate, TTL auto-
//!    release, or a failed rollback let writing continue) — ACKED
//!    writes above the inoculation point can exist, which the right
//!    genesis group never saw. Then: ABORT (rollback funnel, incl.
//!    `split-reset` of the right instances, so the next genesis
//!    install runs on PRISTINE log again — T13 finding: an install
//!    <= local committed is ignored) and RE-PREPARE (re-gate + fresh
//!    snapshot). Why the rule is exact: acked writes are applied on
//!    ALL replicas (all-applied ack, T9), so an acked write over
//!    stable shows on EVERY replica applied > stable; applied <
//!    stable is normal straddle load (watermark per node at gate-set,
//!    T13 gate docs) and NOT a failure.
//!    Loop bound: at most `COMMIT_ATTEMPTS` (3) attempts; after that
//!    the rollback funnel has opened (unquiesced) and the run breaks
//!    off with `Err` — the mother keeps serving, the map stays
//!    unsplit.
//! 2. RE-GATE — every mother replica gets a fresh gate (new TTL), so
//!    no write ack escapes through the opened TTL window between
//!    certificate and map reality.
//! 3. CONFIG-COMMIT — `ConfigCmd::SplitShard { old, split_key, right_replicas }`
//!    at the config leader (T6: the SM recomputes the children from
//!    the committed map state, client-offered children do not count).
//!    A timeout/error can nevertheless mask a committed entry — the
//!    shape check decides.
//! 4. SHAPE — the committed map must match the plan shape
//!    (`plan_matches`). If `resp.ok=true` but the shape deviates, a
//!    parallel map change won: the map IS split, UNQUIESCE is
//!    mandatory (otherwise the left half dies), the right instance
//!    stays in peace (no reset on map-active groups) — error =
//!    divergence. On `ok=false` without shape: nothing committed →
//!    full rollback.
//! 5. FRESH-MAP-WAIT — before the release every mother address must
//!    see the new map (`/raft/{g}/owns` says: split_key no longer lies
//!    in the mother range). Otherwise a still-stale mother leader
//!    could ack right keys to the mother (residue with 200 =
//!    linearizability break). Deadline 6 s; timeout warns and opens
//!    anyway — a node with a watcher stalled > 6 s is pathological,
//!    the fencing paths (570) catch it, as far as it takes traffic.
//! 6. UNQUIESCE — gate `gated:false` on ALL left replicas; the parked
//!    re-gate batches drain in order (committed-but-unacked — their
//!    right-key rows stay as RESIDUES in the mother, GC T15; nobody
//!    reads them, because the fresh map assigns every key to exactly
//!    one child and list filters by shard range, api.rs).
//! 7. LEARNER-CLEANUP — best-effort at the mother (route with voter
//!    guard). The removal order does not matter for CORRECTNESS: a
//!    learner (in our 3-node geometry a voter re-add nop) never
//!    repumps entries into the MOTHER group instance of the right
//!    nodes — that does NOT land in the right group. So learners stay
//!    until after commit + release (cheap, harmless); the client_write
//!    of the membership change runs only after the drain anyway
//!    (apply-ordered).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use base64::prelude::BASE64_STANDARD;
use base64::Engine as _;
use nodaric_config::{ConfigCmd, ConfigRole, ShardMap, ShardWire};
use nodaric_raftbase::{
    group_id_for_range, AppliedReport, GroupId, NodeId, NodeInfo, SnapshotEnvelope,
};
use openraft::impls::Membership;
use openraft::type_config::alias::SnapshotMetaOf;
use openraft::StoredMembership;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::meta_group_key;
use crate::service::MetaService;
use crate::sm::MetaStateMachine;
use crate::MetaTypeConfig;

/// Single-request deadline of the driver. Clearly above the submeter
/// roundtrips of the local transport, below the ~5-7 s a complete
/// prepare may cost; a stalled node fails earlier (connect error).
const REQ_TIMEOUT: Duration = Duration::from_millis(2500);
/// Deadline for "applied >= watermark" per replica and for the right
/// verification. The brief names 500 ms as target — the triple span
/// absorbs CI load without extending the quiesce window decisively.
const APPLIED_WAIT: Duration = Duration::from_millis(1500);
/// Poll interval in the wait loops.
const POLL_EVERY: Duration = Duration::from_millis(75);
/// Loop bound of the commit attempts (module docs PART B, step 1):
/// witness or commit error leads to abort + re-prepare; after the
/// third failure the driver gives up — the mother is open, the map
/// unsplit.
pub const COMMIT_ATTEMPTS: usize = 3;
/// Deadline for the fresh-map wait (commit step 5): the watcher ticks
/// every 2 s; the triple is buffer against load.
const FRESH_MAP_WAIT: Duration = Duration::from_secs(6);
/// Bracket around the config `client_write` (openraft has no own
/// deadline).
const EXECUTE_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum SplitError {
    #[error("precondition: {0}")]
    Precondition(String),
    #[error("leader discovery: {0}")]
    Leader(String),
    #[error("learner: {0}")]
    Learner(String),
    #[error("quiesce: {0}")]
    Quiesce(String),
    #[error("snapshot: {0}")]
    Snapshot(String),
    #[error("install: {0}")]
    Install(String),
    /// Witness failure (PART B step 1): the rollback funnel already
    /// ran, the cluster serves again — a re-prepare fixes it.
    #[error("witness: {0}")]
    Witness(String),
    /// Commit stage failed (re-gate / config-write / fresh-map) before
    /// the map commit; like witness rolled back and repeatable.
    #[error("commit: {0}")]
    Commit(String),
    /// The committed map deviates from the plan (parallel change).
    /// Not repeatable: the map is split, the mother was opened.
    #[error("divergence: {0}")]
    Divergence(String),
}

/// The result of part A — the plan ready for committing (T14), plus
/// the stable certificate for the fencing in part B. NOTHING of it is
/// committed to the config here; the map keeps naming the whole mother
/// range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitPlan {
    /// Left child = mother: old ID, `end = split_key`, `epoch + 1`.
    pub left: ShardWire,
    /// Right child: new ID from the border (`group_id_for_range`),
    /// `start = split_key`, end of the mother taken over, `epoch + 1`.
    pub right: ShardWire,
    /// fsynced applied index of the mother at the inoculation point
    /// of the snapshot. The right group carries exactly this applied
    /// pointer. For T14: no acked write lies above this point (acked
    /// => applied before the gate), and the mother will apply from
    /// stable+1 after the release_entries — right keys below are
    /// residues of the mother rows (superset), fencing per spec §5B.
    pub stable_applied: u64,
}

/// Pure plan computation (T6 SplitShard semantics, unit-test
/// foundation): left keeps ID and start, gets `end = split_key`; right
/// gets the new ID from the border, `start = split_key` and the former
/// (open) end of the mother. Both sides `epoch + 1`. `split_key` must
/// lie strictly within `[start, end)` — same rule as the config SM.
pub fn compute_plan(
    old: &ShardWire,
    split_key: &[u8],
    replicas_l: [NodeId; 3],
    replicas_r: [NodeId; 3],
) -> Result<SplitPlan, SplitError> {
    if old.start.as_slice() >= split_key || (!old.end.is_empty() && split_key >= old.end.as_slice())
    {
        return Err(SplitError::Precondition(format!(
            "split_key {:?} outside shard {} [{:?}, {:?})",
            split_key, old.id.0, old.start, old.end
        )));
    }
    let epoch = old.epoch + 1;
    Ok(SplitPlan {
        left: ShardWire {
            id: old.id,
            start: old.start.clone(),
            end: split_key.to_vec(),
            replicas: replicas_l,
            epoch,
        },
        right: ShardWire {
            id: group_id_for_range(split_key),
            start: split_key.to_vec(),
            end: old.end.clone(),
            replicas: replicas_r,
            epoch,
        },
        stable_applied: 0,
    })
}

/// The split driver; stateless — everything runs via the MetaService
/// reference of the config leader (G1 client, member addresses,
/// stats).
pub struct SplitDriver;

/// Wire form of the quiesce response (POST /raft/{group}/quiesce).
#[derive(Debug, Deserialize)]
struct QuiesceResp {
    watermark: u64,
}

impl SplitDriver {
    /// Runs part A against the running cluster. `meta` is the
    /// MetaService reference OF WHOEVER takes the driver up (config
    /// leader; `mother_raft_access` in the brief): G1 client,
    /// `member_addr`, stats — the driver does not need to host the
    /// mother group itself. Return only on success; every failure
    /// after the gate unquiesces beforehand.
    pub async fn start(
        meta: &MetaService,
        old: GroupId,
        split_key: Vec<u8>,
        replicas_l: [NodeId; 3],
        replicas_r: [NodeId; 3],
    ) -> Result<SplitPlan, SplitError> {
        let shard = meta.shard(old).ok_or_else(|| {
            SplitError::Precondition(format!("mother {old:?} missing from the map"))
        })?;
        let mut plan = compute_plan(&shard, &split_key, replicas_l, replicas_r)?;
        let old_key = meta_group_key(old);
        let right_key = meta_group_key(plan.right.id);
        let client = meta.raft_client();

        // (1) Mother addresses and leader.
        let mut laddrs: Vec<String> = Vec::with_capacity(3);
        for r in replicas_l {
            let a = meta
                .member_addr(r)
                .filter(|a| !a.is_empty())
                .ok_or_else(|| {
                    SplitError::Precondition(format!("mother replica {r} without address"))
                })?;
            if !laddrs.contains(&a) {
                laddrs.push(a);
            }
        }
        let leader_addr = find_leader(meta, old, &laddrs).await?;

        // (2) Learners at the mother (spec §5). Nodes without a
        //     register address cannot be blessed — skip with warn.
        //     T14-M1: a failure hands the partially filled learner
        //     stock through the rollback funnel (before: leak — the
        //     already attached learners stayed without counterpart).
        let mut learners: Vec<NodeId> = Vec::new();
        let mut learner_fail: Option<SplitError> = None;
        for r in replicas_r {
            let Some(addr) = meta.member_addr(r).filter(|a| !a.is_empty()) else {
                tracing::warn!("split: replica {r} without address — learner step skipped");
                continue;
            };
            let res = client
                .post(format!("http://{leader_addr}/raft/{old_key}/add-learner"))
                .timeout(REQ_TIMEOUT)
                .json(&json!({ "node": r.to_string(), "addr": addr }))
                .send()
                .await
                .map_err(|e| SplitError::Learner(format!("add-learner {r}: {e}")));
            let res = match res {
                Ok(res) => res,
                Err(e) => {
                    learner_fail = Some(e);
                    break;
                }
            };
            if !res.status().is_success() {
                learner_fail = Some(SplitError::Learner(format!(
                    "add-learner {r}: HTTP {}",
                    res.status().as_u16()
                )));
                break;
            }
            learners.push(r);
        }
        if let Some(e) = learner_fail {
            rollback(
                meta,
                &leader_addr,
                &old_key,
                &[],
                &right_key,
                &[],
                &learners,
                true,
            )
            .await;
            return Err(e);
        }

        // (3)-(6) Gate, snapshot, ship, verify — with shared abort
        //         body.
        let mut gated: Vec<String> = Vec::new();
        let mut started: Vec<String> = Vec::new();
        let result = Self::prepare(
            meta,
            client,
            &old_key,
            &right_key,
            &mut plan,
            &split_key,
            replicas_r,
            &laddrs,
            &leader_addr,
            &mut gated,
            &mut started,
        )
        .await;
        if let Err(e) = result {
            rollback(
                meta,
                &leader_addr,
                &old_key,
                &gated,
                &right_key,
                &started,
                &learners,
                true,
            )
            .await;
            return Err(e);
        }
        Ok(plan)
    }

    /// Steps 3 to 6. `gated`/`started` fill with what the rollback
    /// must take back; errors from here on leave the gate OPEN.
    #[allow(clippy::too_many_arguments)]
    async fn prepare(
        meta: &MetaService,
        client: &reqwest::Client,
        old_key: &str,
        right_key: &str,
        plan: &mut SplitPlan,
        split_key: &[u8],
        replicas_r: [NodeId; 3],
        laddrs: &[String],
        leader_addr: &str,
        gated: &mut Vec<String>,
        started: &mut Vec<String>,
    ) -> Result<(), SplitError> {
        // (3) Gate on every replica; watermark = its local committed.
        let mut marks: Vec<(String, u64)> = Vec::new();
        for addr in laddrs {
            let res = client
                .post(format!("http://{addr}/raft/{old_key}/quiesce"))
                .timeout(REQ_TIMEOUT)
                .json(&json!({ "gated": true }))
                .send()
                .await
                .map_err(|e| SplitError::Quiesce(format!("quiesce {addr}: {e}")))?;
            if !res.status().is_success() {
                return Err(SplitError::Quiesce(format!(
                    "quiesce {addr}: HTTP {}",
                    res.status().as_u16()
                )));
            }
            let q: QuiesceResp = res
                .json()
                .await
                .map_err(|e| SplitError::Quiesce(format!("quiesce response {addr}: {e}")))?;
            gated.push(addr.clone());
            marks.push((addr.clone(), q.watermark));
        }
        // applied >= own watermark, bounded — the straddle batch runs
        // out.
        for (addr, wm) in marks {
            let deadline = tokio::time::Instant::now() + APPLIED_WAIT;
            loop {
                let a = applied_of(client, &addr, old_key).await;
                if a >= wm {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(SplitError::Quiesce(format!(
                        "applied {a} < watermark {wm} on {addr} after {APPLIED_WAIT:?}"
                    )));
                }
                tokio::time::sleep(POLL_EVERY).await;
            }
        }

        // (4) Snapshot of the mother at the leader — directly from
        //     the SM, not via the (parked) apply channel.
        let res = client
            .get(format!("http://{leader_addr}/raft/{old_key}/snapshot"))
            .timeout(REQ_TIMEOUT)
            .send()
            .await
            .map_err(|e| SplitError::Snapshot(format!("snapshot-fetch: {e}")))?;
        if !res.status().is_success() {
            return Err(SplitError::Snapshot(format!(
                "snapshot-fetch: HTTP {}",
                res.status().as_u16()
            )));
        }
        let envelope: SnapshotEnvelope<MetaTypeConfig> = res
            .json()
            .await
            .map_err(|e| SplitError::Snapshot(format!("snapshot-decode: {e}")))?;
        let raw = envelope.decode_data().map_err(SplitError::Snapshot)?;
        let stable = envelope
            .meta
            .last_log_id
            .as_ref()
            .map(|id| id.index())
            .ok_or_else(|| SplitError::Snapshot("snapshot without last_log_id".into()))?;
        let right_data = MetaStateMachine::filter_snapshot(&raw, split_key)
            .map_err(|e| SplitError::Snapshot(format!("filter: {e}")))?;

        // (5) Right genesis: start the instance (without initialize)
        //     and install the filtered snapshot with RIGHT
        //     membership. Address resolution belongs here — an unknown
        //     right replica fails AFTER the gate and leads the abort
        //     path.
        let mut nodes: BTreeMap<NodeId, NodeInfo> = BTreeMap::new();
        for r in replicas_r {
            let addr = meta
                .member_addr(r)
                .filter(|a| !a.is_empty())
                .ok_or_else(|| SplitError::Install(format!("right replica {r} without address")))?;
            nodes.insert(r, NodeInfo { addr });
        }
        let right_members = Membership::<NodeId, NodeInfo>::new(
            vec![replicas_r.into_iter().collect::<BTreeSet<_>>()],
            nodes.clone(),
        )
        .map_err(|e| SplitError::Install(format!("right membership: {e}")))?;
        let right_meta = SnapshotMetaOf::<MetaTypeConfig> {
            last_log_id: envelope.meta.last_log_id,
            last_membership: StoredMembership::new(envelope.meta.last_log_id, right_members),
        };
        let ship = SnapshotEnvelope::<MetaTypeConfig> {
            vote: envelope.vote,
            meta: right_meta,
            data_base64: BASE64_STANDARD.encode(&right_data),
        };
        for r in replicas_r {
            let addr = nodes[&r].addr.clone();
            // Reset pre-run (Task 14): a left-over old instance/old
            // log would let the genesis install silently stay
            // "covered" (openraft compares LogId term-first — api.rs
            // split_reset docs). A 409 says: the group already stands
            // in the COMMITTED config map — this prepare runs with
            // stale view and WOULD overwrite a living group with
            // split-start+install (clobber path, T14-review C1).
            // Therefore 409 is a HARD abort (precondition), no
            // march-on: the caller falls into the rollback funnel,
            // `started` is still empty, the right group keeps serving
            // unchanged. Other reset errors warn best-effort (the
            // verification afterwards catches an too-old genesis
            // image).
            let res = client
                .post(format!("http://{addr}/raft/{right_key}/split-reset"))
                .timeout(REQ_TIMEOUT)
                .send()
                .await;
            match &res {
                Ok(r) if r.status().as_u16() == 409 => {
                    return Err(SplitError::Precondition(format!(
                        "right group {right_key} already stands in the committed map — ship aborted"
                    )));
                }
                Ok(r) if !r.status().is_success() => {
                    tracing::warn!("split: reset @{addr}: HTTP {}", r.status().as_u16());
                }
                Err(e) => tracing::warn!("split: reset @{addr}: {e}"),
                _ => {}
            }
            let res = client
                .post(format!("http://{addr}/raft/{right_key}/split-start"))
                .timeout(REQ_TIMEOUT)
                .send()
                .await;
            match res {
                Ok(r) if r.status().is_success() => {
                    started.push(addr.clone());
                }
                Ok(r) => {
                    return Err(SplitError::Install(format!(
                        "split-start @{addr}: HTTP {}",
                        r.status().as_u16()
                    )))
                }
                Err(e) => return Err(SplitError::Install(format!("split-start @{addr}: {e}"))),
            }
            let res = client
                .post(format!("http://{addr}/raft/{right_key}/snapshot"))
                .timeout(REQ_TIMEOUT)
                .json(&ship)
                .send()
                .await
                .map_err(|e| SplitError::Install(format!("install-ship @{addr}: {e}")))?;
            if !res.status().is_success() {
                return Err(SplitError::Install(format!(
                    "install-ship @{addr}: HTTP {}",
                    res.status().as_u16()
                )));
            }
        }

        // (6) Verify: right applied >= stable point on all nodes.
        for r in replicas_r {
            let addr = nodes[&r].addr.clone();
            let deadline = tokio::time::Instant::now() + APPLIED_WAIT;
            loop {
                let a = applied_of(client, &addr, right_key).await;
                if a >= stable {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(SplitError::Install(format!(
                        "right applied {a} < {stable} on {addr}"
                    )));
                }
                tokio::time::sleep(POLL_EVERY).await;
            }
        }

        plan.stable_applied = stable;
        Ok(())
    }

    /// PART B, one step (module docs): witness -> re-gate ->
    /// config-commit -> shape -> fresh-map-wait -> unquiesce ->
    /// learner. On all errors BEFORE the map commit the rollback
    /// funnel runs (cluster stays serviceable); already the address/
    /// leader discovery opens the prepare gate beforehand (I2), so no
    /// error-path combination locks the mother TTL-long; divergence is
    /// the only error after the commit — map split, mother opened,
    /// right instance stays (it is map-active).
    async fn commit_once(
        meta: &MetaService,
        config: &ConfigRole,
        plan: &SplitPlan,
    ) -> Result<(), SplitError> {
        let old = plan.left.id;
        let split_key = plan.left.end.clone();
        let old_key = meta_group_key(old);
        let right_key = meta_group_key(plan.right.id);
        let client = meta.raft_client();

        let mut laddrs: Vec<String> = Vec::with_capacity(3);
        for r in plan.left.replicas {
            let Some(a) = meta.member_addr(r).filter(|a| !a.is_empty()) else {
                // I2 (T14-review): the mother is still GATED from the
                // prepare — an early error must not lock her until the
                // gate TTL. The already resolvable ones are opened
                // (rollback-funnel part); without leader, learner/
                // reset cleanup is not possible — the remaining traces
                // are provably harmless.
                if !laddrs.is_empty() {
                    unquiesce_all(meta, &laddrs, &old_key).await;
                }
                return Err(SplitError::Commit(format!(
                    "mother replica {r} without address"
                )));
            };
            if !laddrs.contains(&a) {
                laddrs.push(a);
            }
        }
        let mut raddrs: Vec<String> = Vec::with_capacity(3);
        for r in plan.right.replicas {
            if let Some(a) = meta.member_addr(r).filter(|a| !a.is_empty()) {
                if !raddrs.contains(&a) {
                    raddrs.push(a);
                }
            }
        }
        let leader_addr = match find_leader(meta, old, &laddrs).await {
            Ok(a) => a,
            // I2 like above: an early error releases the gate of all
            // known mother addresses first — the error path ends
            // serviceable, not TTL-dependent.
            Err(e) => {
                unquiesce_all(meta, &laddrs, &old_key).await;
                return Err(SplitError::Commit(format!("mother leader: {e}")));
            }
        };
        let learners: Vec<NodeId> = plan.right.replicas.to_vec();

        // (1) Witness: no replica may have applied above the
        //     inoculation point.
        let mut pts = Vec::with_capacity(laddrs.len());
        for addr in &laddrs {
            pts.push(applied_of(client, addr, &old_key).await);
        }
        if let Some(i) = witness_matches(&pts, plan.stable_applied) {
            rollback(
                meta,
                &leader_addr,
                &old_key,
                &laddrs,
                &right_key,
                &raddrs,
                &learners,
                true,
            )
            .await;
            return Err(SplitError::Witness(format!(
                "replica {}: applied {} > stable {} — gate was open, re-prepare needed",
                i, pts[i], plan.stable_applied
            )));
        }

        // (2) Re-gate with fresh TTL: between certificate and map
        //     reality no ack may escape through an expired deadline.
        for addr in &laddrs {
            let res = client
                .post(format!("http://{addr}/raft/{old_key}/quiesce"))
                .timeout(REQ_TIMEOUT)
                .json(&json!({ "gated": true }))
                .send()
                .await;
            let reason = match res {
                Ok(r) if r.status().is_success() => None,
                Ok(r) => Some(format!("HTTP {}", r.status().as_u16())),
                Err(e) => Some(e.to_string()),
            };
            if let Some(reason) = reason {
                rollback(
                    meta,
                    &leader_addr,
                    &old_key,
                    &laddrs,
                    &right_key,
                    &raddrs,
                    &learners,
                    true,
                )
                .await;
                return Err(SplitError::Commit(format!("re-gate {addr}: {reason}")));
            }
        }

        // (3) Config commit (client_write without own deadline ->
        //     bracketed). A timeout/error can nevertheless mask a
        //     committed entry: decided via the shape of the committed
        //     map.
        let cmd = ConfigCmd::SplitShard {
            old,
            split_key: split_key.clone(),
            right_replicas: plan.right.replicas,
        };
        let exec = tokio::time::timeout(EXECUTE_WAIT, config.execute(cmd)).await;

        // (4) Shape check with short re-poll (apply lags behind).
        let mut shape;
        let mut right_live;
        let wait = tokio::time::Instant::now();
        loop {
            let map = config.local_shard_map().await;
            shape = plan_matches(&map, plan);
            right_live = map.shards.contains_key(&plan.right.id);
            if shape || wait.elapsed() >= APPLIED_WAIT {
                break;
            }
            tokio::time::sleep(POLL_EVERY).await;
        }
        if !shape {
            if right_live || matches!(&exec, Ok(Ok(resp)) if resp.ok) {
                // Map is split, but different than planned (parallel
                // change): unquiesce is mandatory, right instance
                // stays.
                unquiesce_all(meta, &laddrs, &old_key).await;
                return Err(SplitError::Divergence(format!(
                    "committed map deviates from the plan (exec: {exec:?})"
                )));
            }
            let reason = match &exec {
                Err(_elapsed) => "execute deadline expired".to_string(),
                Ok(Err(e)) => e.to_string(),
                Ok(Ok(r)) => r.reason.clone().unwrap_or_else(|| "ok=false".into()),
            };
            rollback(
                meta,
                &leader_addr,
                &old_key,
                &laddrs,
                &right_key,
                &raddrs,
                &learners,
                true,
            )
            .await;
            return Err(SplitError::Commit(format!(
                "config-commit failed: {reason}"
            )));
        }

        // (5) Fresh-map wait: every mother address must see the
        //     narrowed range before writes flow again (otherwise a
        //     stale mother leader could ack right keys to the
        //     mother). Timeout: warn + open — 570 fencing holds, as
        //     far as the node takes traffic.
        for addr in &laddrs {
            let deadline = tokio::time::Instant::now() + FRESH_MAP_WAIT;
            loop {
                let fresh = match client
                    .get(format!("http://{addr}/raft/{old_key}/owns"))
                    .timeout(REQ_TIMEOUT)
                    .query(&[("key_b64", BASE64_STANDARD.encode(&split_key))])
                    .send()
                    .await
                {
                    Ok(r) if r.status().is_success() => {
                        r.json::<serde_json::Value>()
                            .await
                            .ok()
                            .and_then(|v| v["in_range"].as_bool())
                            == Some(false)
                    }
                    _ => false,
                };
                if fresh {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    tracing::warn!(
                        "split-commit: {addr} does not see the new map within {FRESH_MAP_WAIT:?} — \
                         opening anyway unreleased (570-fencing carries it)"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }

        // (6) Unquiesce on all left replicas — parked batches drain
        //     in order; right-key rows stay residues (module docs).
        unquiesce_all(meta, &laddrs, &old_key).await;

        // (7) Remove learners best-effort (voter guard in the route).
        //     The order is correction-free: learner catch-up never
        //     fills the right group; the client_write runs behind the
        //     drain.
        for node in &learners {
            let res = client
                .post(format!(
                    "http://{leader_addr}/raft/{old_key}/remove-learner"
                ))
                .timeout(REQ_TIMEOUT)
                .json(&json!({ "node": node.to_string() }))
                .send()
                .await;
            if let Err(e) = res {
                tracing::warn!("split-commit: remove-learner {node}: {e} (rest harmless, t15-gc)");
            }
        }
        Ok(())
    }

    /// PART B entry: commits a (brought from split-prepare) plan.
    /// Witness/commit errors are RE-PREPARE-able after rollback: the
    /// plan is regenerated and tried again — at most `COMMIT_ATTEMPTS`
    /// times (module docs PART B step 1: after that the mother is
    /// open and the run breaks off with `Err`, never commits blind).
    pub async fn commit(
        meta: &MetaService,
        config: &ConfigRole,
        plan: &SplitPlan,
    ) -> Result<SplitPlan, SplitError> {
        let mut plan = plan.clone();
        for attempt in 1..=COMMIT_ATTEMPTS {
            let err = match Self::commit_once(meta, config, &plan).await {
                Ok(()) => return Ok(plan),
                Err(e) => e,
            };
            let retryable = matches!(err, SplitError::Witness(_) | SplitError::Commit(_));
            if !retryable || attempt == COMMIT_ATTEMPTS {
                return Err(err);
            }
            tracing::warn!(
                "split-commit attempt {attempt}/{COMMIT_ATTEMPTS} failed — re-prepare: {err}"
            );
            plan = Self::start(
                meta,
                plan.left.id,
                plan.left.end.clone(),
                plan.left.replicas,
                plan.right.replicas,
            )
            .await?;
        }
        unreachable!("the loop ends with return in the last attempt");
    }

    /// One-shot prepare + commit (seam POST /v1/config/split; T16-CLI
    /// calls the same). Return = the finally effective plan (after
    /// re-prepare `stable_applied` may have shifted).
    pub async fn run(
        meta: &MetaService,
        config: &ConfigRole,
        old: GroupId,
        split_key: Vec<u8>,
        replicas_l: [NodeId; 3],
        replicas_r: [NodeId; 3],
    ) -> Result<SplitPlan, SplitError> {
        let plan = Self::start(meta, old, split_key, replicas_l, replicas_r).await?;
        Self::commit(meta, config, &plan).await
    }
}

/// Witness decision (PART B step 1, pure and unit-testable):
/// Some(Index) when a replica applied above the inoculation point —
/// the gate was open and acked (or committed) writes lie beyond the
/// genesis of the right group. `applied < stable` is straddle load
/// (watermark per node, T13 gate docs) and NOT a witness failure.
pub fn witness_matches(applied: &[u64], stable: u64) -> Option<usize> {
    applied.iter().position(|a| *a > stable)
}

/// Does the committed map match the plan (PART B step 4)? Left checks
/// the fields the config SM writes (T6 narrows end and bumps epoch;
/// the replicas stay the mother's). Right checks the full form (T6
/// recomputes it from border + right_replicas — if it deviates, a
/// parallel map change counts).
pub fn plan_matches(map: &ShardMap, plan: &SplitPlan) -> bool {
    let Some(l) = map.shards.get(&plan.left.id) else {
        return false;
    };
    let Some(r) = map.shards.get(&plan.right.id) else {
        return false;
    };
    l.end == plan.left.end && l.epoch == plan.left.epoch && *r == plan.right
}

/// Opens the gate on all given addresses (idempotent; one error only
/// warns — the gate TTL (sm.rs) is the backstop: no write stack stays
/// longer than the deadline).
async fn unquiesce_all(meta: &MetaService, addrs: &[String], old_key: &str) {
    let client = meta.raft_client();
    for addr in addrs {
        let res = client
            .post(format!("http://{addr}/raft/{old_key}/quiesce"))
            .timeout(REQ_TIMEOUT)
            .json(&json!({ "gated": false }))
            .send()
            .await;
        if let Err(e) = res {
            tracing::warn!("split-rollback: unquiesce {addr}: {e}");
        }
    }
}

/// Brings the gate back and takes part-A traces back best-effort.
/// Order: first gate open (the learner pull-back is a client_write,
/// which must run through), then remove learners, then stop the right
/// instances. `reset_right` (T14) additionally deletes the redb traces
/// of the right group, so a re-prepare sets the genesis install on a
/// PRISTINE group again (T13 finding: an install <= local committed is
/// ignored); the reset route answers 409 if the group stands in the
/// COMMITTED config map (guard against the role, not against the
/// <=2-s watcher copy — T14-review C1: map-active groups are never
/// purged; the ship pre-run breaks hard on 409 instead of running on).
/// All error paths end serviceable.
#[allow(clippy::too_many_arguments)]
async fn rollback(
    meta: &MetaService,
    leader_addr: &str,
    old_key: &str,
    gated: &[String],
    right_key: &str,
    started: &[String],
    learners: &[NodeId],
    reset_right: bool,
) {
    unquiesce_all(meta, gated, old_key).await;
    let client = meta.raft_client();
    for node in learners {
        let res = client
            .post(format!(
                "http://{leader_addr}/raft/{old_key}/remove-learner"
            ))
            .timeout(REQ_TIMEOUT)
            .json(&json!({ "node": node.to_string() }))
            .send()
            .await;
        if let Err(e) = res {
            tracing::warn!("split-rollback: remove-learner {node}: {e}");
        }
    }
    for addr in started {
        let res = client
            .post(format!("http://{addr}/raft/{right_key}/split-drop"))
            .timeout(REQ_TIMEOUT)
            .send()
            .await;
        if let Err(e) = res {
            tracing::warn!("split-rollback: drop {addr}: {e}");
        }
        if reset_right {
            let res = client
                .post(format!("http://{addr}/raft/{right_key}/split-reset"))
                .timeout(REQ_TIMEOUT)
                .send()
                .await;
            if let Err(e) = res {
                tracing::warn!("split-rollback: reset {addr}: {e} (orphan stays with t15-gc)");
            }
        }
    }
}

/// Leading address of the group: stats sweep over the replica
/// addresses, pattern from T12 (`is_leader == true` at the answering
/// node). Also for the member replace driver (Task 15) and the
/// auto-split planner (Task 16) — therefore public (the node runtime
/// resolves the mother leader for the split-key query with it).
pub async fn find_leader(
    meta: &MetaService,
    gid: GroupId,
    addrs: &[String],
) -> Result<String, SplitError> {
    let client = meta.raft_client();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        for addr in addrs {
            let Ok(res) = client
                .get(format!("http://{addr}/v1/meta/stats"))
                .timeout(REQ_TIMEOUT)
                .query(&[("group", gid.0.to_string())])
                .send()
                .await
            else {
                continue;
            };
            if !res.status().is_success() {
                continue;
            }
            let Ok(body) = res.json::<crate::StatsResp>().await else {
                continue;
            };
            if body.stats.iter().any(|s| s.is_leader && s.group == gid) {
                return Ok(addr.clone());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(SplitError::Leader(format!(
                "no leading node for {gid:?} via {addrs:?}"
            )));
        }
        tokio::time::sleep(POLL_EVERY).await;
    }
}

/// Applied pointer of a group at one address (`/raft/{key}/applied`,
/// G1); unreachability counts as 0 — the wait loops run against the
/// deadline.
pub(crate) async fn applied_of(client: &reqwest::Client, addr: &str, group_key: &str) -> u64 {
    let Ok(res) = client
        .get(format!("http://{addr}/raft/{group_key}/applied"))
        .timeout(REQ_TIMEOUT)
        .send()
        .await
    else {
        return 0;
    };
    res.json::<AppliedReport>()
        .await
        .map(|a| a.applied_index)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nid(n: u8) -> NodeId {
        NodeId([n; 16])
    }

    fn mother(start: &[u8], end: &[u8], epoch: u64) -> ShardWire {
        ShardWire {
            id: group_id_for_range(start),
            start: start.to_vec(),
            end: end.to_vec(),
            replicas: [nid(1), nid(2), nid(3)],
            epoch,
        }
    }

    /// T6 semantics (left child = mother): ID stays, range narrows,
    /// epoch +1; right gets new ID from the border, open end taken
    /// over.
    #[test]
    fn split_plan_wire_forms() {
        let old = mother(b"", b"", 1);
        let plan = compute_plan(
            &old,
            b"m",
            [nid(1), nid(2), nid(3)],
            [nid(4), nid(5), nid(6)],
        )
        .unwrap();
        assert_eq!(plan.left.id, old.id, "left child carries the old id");
        assert_eq!(plan.left.start, Vec::<u8>::new());
        assert_eq!(plan.left.end, b"m");
        assert_eq!(plan.left.replicas, [nid(1), nid(2), nid(3)]);
        assert_eq!(plan.left.epoch, 2);
        assert_eq!(
            plan.right.id,
            group_id_for_range(b"m"),
            "new id from the border"
        );
        assert_eq!(plan.right.start, b"m");
        assert_eq!(
            plan.right.end,
            Vec::<u8>::new(),
            "right inherits the open end"
        );
        assert_eq!(plan.right.replicas, [nid(4), nid(5), nid(6)]);
        assert_eq!(plan.right.epoch, 2);
    }

    /// split_key strictly within [start, end) — same rule as the
    /// config SM on SplitShard; the borders themselves are warded
    /// off.
    #[test]
    fn split_plan_limits() {
        let old = mother(b"a", b"m", 7);
        assert!(
            compute_plan(&old, b"a", old.replicas, old.replicas).is_err(),
            "left border would make the left range empty"
        );
        assert!(
            compute_plan(&old, b"m", old.replicas, old.replicas).is_err(),
            "right border is exclusive"
        );
        assert!(
            compute_plan(&old, b"z", old.replicas, old.replicas).is_err(),
            "beyond the end"
        );
        let plan = compute_plan(&old, b"b", old.replicas, old.replicas).unwrap();
        assert_eq!(plan.left.end, b"b");
        assert_eq!(plan.right.start, b"b");
        assert_eq!(plan.right.end, b"m");
        assert_eq!((plan.left.epoch, plan.right.epoch), (8, 8));
    }

    /// Task 14 (witness, step 1): ONLY `applied > stable` is a
    /// witness failure — straddle load (`applied < stable`, watermark
    /// per node) is normal and must not let endless re-prepare run.
    #[test]
    fn witness_shows_over_stable_and_not_straddle() {
        assert_eq!(witness_matches(&[7, 7, 7], 7), None);
        assert_eq!(
            witness_matches(&[5, 7, 6], 7),
            None,
            "straddle load is okay"
        );
        assert_eq!(witness_matches(&[7, 8, 7], 7), Some(1), "acked over stable");
        assert_eq!(witness_matches(&[9], 0), Some(0), "gate was open from 0");
        assert_eq!(
            witness_matches(&[], 4),
            None,
            "empty set: no witness refuted"
        );
    }

    /// Task 14 (shape, step 4): T6 semantics — left end/epoch
    /// narrowed, right full form from border + right_replicas.
    /// Deviations (parallel map change, missing child) are
    /// divergence, not success.
    #[test]
    fn plan_matches_committed_form() {
        let old = mother(b"", b"", 1);
        let plan = compute_plan(
            &old,
            b"m",
            [nid(1), nid(2), nid(3)],
            [nid(1), nid(2), nid(3)],
        )
        .unwrap();
        let mut sm = nodaric_config::StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard { shard: old.clone() })
            .unwrap();
        assert!(
            !plan_matches(&sm.shard_map(), &plan),
            "before the commit: no match"
        );
        sm.apply(&ConfigCmd::SplitShard {
            old: old.id,
            split_key: b"m".to_vec(),
            right_replicas: plan.right.replicas,
        })
        .unwrap();
        assert!(plan_matches(&sm.shard_map(), &plan), "commit-form == plan");
        // Parallel change: epoch of the mother goes on — shape does
        // not match.
        sm.shards.get_mut(&old.id).unwrap().epoch = 5;
        assert!(
            !plan_matches(&sm.shard_map(), &plan),
            "divergence shows in the shape"
        );
    }

    /// T14-review I2 (regression): an early error of the commit
    /// discovery must not lock the mother until the gate TTL — the
    /// unquiesce part of the rollback funnel runs on the path "replica
    /// without address". Setup: real, GATED one-node group behind a
    /// leader_router; the plan additionally names a replica that is
    /// missing from the member register -> commit_once breaks at the
    /// address resolution, the reachable address must have opened the
    /// gate immediately.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_early_error_opens_gate_immediately() {
        use nodaric_config::{PeerWire, ShardMap};
        use std::collections::BTreeMap;

        let dir = tempfile::tempdir().unwrap();
        let store =
            std::sync::Arc::new(nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nid(1);
        let meta = std::sync::Arc::new(MetaService::new(
            me,
            "127.0.0.1:0".parse().unwrap(),
            store.clone(),
            [9u8; 32],
        ));
        // Start own group with run address (map + members on the
        // later listener port).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv = listener.local_addr().unwrap().to_string();
        let mut map = ShardMap::default();
        map.members.insert(
            me.to_string(),
            PeerWire {
                node_id: me.to_string(),
                public_key: "k".into(),
                addr: srv.clone(),
                metadata_weight: 5,
                data_weight: 5,
                generation: 1,
            },
        );
        let shard = ShardWire {
            id: GroupId(4242),
            start: vec![],
            end: vec![],
            replicas: [me, me, me],
            epoch: 1,
        };
        map.shards.insert(shard.id, shard.clone());
        meta.sync_from(&map).await.unwrap();
        let role = std::sync::Arc::new(
            nodaric_config::ConfigRole::start(
                nid(9),
                "127.0.0.1:0".parse().unwrap(),
                BTreeMap::new(),
                &dir.path().join("cfg"),
                [9u8; 32],
            )
            .await
            .unwrap(),
        );
        let router = crate::api::leader_router(meta.clone(), role.clone());
        tokio::spawn(async move {
            axum::serve(listener, router).await.ok();
        });

        // Simulate prepare gate: real group gated, applied stands
        // still.
        let handle = meta.handle(GroupId(4242)).await.unwrap();
        handle.sm.gate().quiesce(0);
        assert!(handle.sm.gate().is_gated());

        // Plan with one replica WITHOUT register entry: commit_once
        // fails at the address resolution (I2 path) — the reachable
        // address must have opened the gate before the error comes
        // back.
        let ghost = nid(77);
        let mut bad = shard.clone();
        bad.replicas = [me, ghost, ghost];
        bad.end = b"m".to_vec(); // split_key strictly in the (real) mother range
        let plan = SplitPlan {
            left: bad,
            right: ShardWire {
                id: GroupId(4243),
                start: b"m".to_vec(),
                end: vec![],
                replicas: [me, me, me],
                epoch: 2,
            },
            stable_applied: 0,
        };
        let err = SplitDriver::commit(&meta, &role, &plan).await;
        // Early-error class: commit_once reports Commit (I2 path),
        // the re-prepare of the loop on the same plan reports
        // Precondition — both are early-error paths that must NOT
        // lock the gate. A success or another category would be a
        // regression.
        assert!(
            matches!(
                err,
                Err(SplitError::Commit(_) | SplitError::Precondition(_))
            ),
            "ghost replica: early error expected, got {err:?}"
        );
        // Only the retry path (3 attempts) run through; gate is open.
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while meta
                    .handle(GroupId(4242))
                    .await
                    .unwrap()
                    .sm
                    .gate()
                    .is_gated()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            })
            .await
            .is_ok(),
            "gate released IMMEDIATELY (I2), not TTL-dependent"
        );
        // Writability proven: client_write of the one-node group goes
        // through (if the gate were closed, this would hang here).
        handle
            .raft
            .client_write(crate::MetaCmd::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            })
            .await
            .expect("writes flow after early error");
        // The ConfigRole core (only mounted for the map guard of the
        // routes) stays until process end — shutdown consumes self
        // from the Arc.
        meta.shutdown().await;
    }
}
