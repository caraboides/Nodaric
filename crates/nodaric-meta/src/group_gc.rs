//! Task 15 — group GC: the junk pile that splits and member replace
//! leave behind.
//!
//! The driver cleans up on its NORMAL paths itself (split.rs rollback
//! funnel, replace.rs), but three residue classes remain when it DIES or
//! a change runs outside its jurisdiction (Ledger T14 note C, spec §5
//! crash point 1). The GC pass runs periodically per node against the
//! AUTHORITATIVE committed config map (`ConfigRole::local_shard_map`,
//! apply lag milliseconds — pattern from T14 fix 832a8ff, never the
//! <=2-s watcher copy):
//!
//! 1. **Orphan waifs.** A locally present group prefix the committed
//!    map does NOT name, after a grace period `grace` (default 60 s) →
//!    stop the group (raft core + apply task), delete its redb traces
//!    (`purge_group`) AND remove its handle from the `RaftHttpState`
//!    registry (new raftbase `unregister` — closes the leak parked in
//!    Task 8: a finished core left its dead handle, `/raft/{g}/applied`
//!    kept answering). The grace protects a driver that is just
//!    committing while the map propagation is still running: only the
//!    FIRST SIGHT as an orphan counts, then only a later pass deletes
//!    (accounting in [`MetaService::orphan_matured`]).
//!
//! 2. **Mother residues.** Rows of a LIVING mother group that lie
//!    outside its committed range `[start, end)` — the right-key residue
//!    of a committed split (the mother keeps it because its SM has no
//!    drop mechanism, T13). ONLY meta rows are deleted, bounded per
//!    pass (rule A, ledger T14): an object-layer GC is Plan 3 and hangs
//!    on the LIVING map owner shard, never on a per-group scan. The
//!    pass skips a mother that is currently GATED or whose right child
//!    is still reserved (no race with the driver drain).
//!
//! 3. **Stuck learners.** Learners of a LIVING, UN-QUIESCED group
//!    without a running split — the catch-ups of a failed learner
//!    pull-back (leadership change inside the cleanup window,
//!    T13/T14). Their `change_membership RemoveNodes(retain=true)`
//!    pull-back is the T13-finding API; voters stay untouched. In the
//!    3-node geometry (all right nodes are mother voters) learners are
//!    the empty set anyway — the step is then a well-formed no-op.
//!
//! One-flight assumption (ledger rule B): planner/CLI never run two
//! prepares for the same range at the same time; the GC relies on that
//! and checks only the gate/pending signals of the respective group, no
//! global driver table.

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use nodaric_config::{config_group, ShardMap};
use nodaric_store::Store;
use openraft::async_runtime::WatchReceiver;
use openraft::impls::ChangeMembers;
use redb::ReadableTable;

use crate::meta_group_key;
use crate::service::MetaService;
use crate::sm::SM_STATE_TABLE;

/// Standard grace period before a locally hosted but map-foreign group
/// is collected as an orphan. Clearly above the watcher tick (2 s) AND
/// a normal prepare+commit (<= ~10 s), so the GC never interrupts a
/// living driver; far below human reaction time.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(60);

/// Upper bound of mother residue rows one single pass deletes. Bounds
/// the pass runtime against a large right residue (one split can have
/// shaded many rows); the rest falls to the next tick.
pub const RESIDUE_LIMIT: usize = 4096;

/// Result of one GC pass — for logging and tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    /// Orphans that were stopped, purged and deregistered.
    pub orphans: Vec<nodaric_raftbase::GroupId>,
    /// Mother residue rows that were deleted (sum over groups).
    pub residue_rows: u64,
    /// Learner nodes that were pulled back (group, node).
    pub learners: Vec<(nodaric_raftbase::GroupId, nodaric_raftbase::NodeId)>,
}

/// All group IDs whose marker row (`SM_STATE_TABLE`) lies in `store` —
/// the physically locally present groups (even a never-restarted orphan
/// leaves exactly this row behind). The key is the pure group prefix
/// (8 B BE), so directly readable back.
fn local_group_ids(store: &Store) -> Vec<nodaric_raftbase::GroupId> {
    let rx = match store.reader() {
        Ok(r) => r,
        Err(_) => return Vec::new(),
    };
    let table = match rx.open_table(SM_STATE_TABLE) {
        Ok(t) => t,
        // Fresh DB: no marker row yet, no group.
        Err(redb::TableError::TableDoesNotExist(_)) => return Vec::new(),
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    // The marker row (SM_STATE_TABLE) is written by EVERY meta group —
    // at apply AND at snapshot install (sm.rs install_snapshot →
    // write_marker). A locally present group prefix without a map entry
    // therefore has exactly one invisible trace here. Pure, one key per
    // group, no full data-table scan.
    if let Ok(iter) = table.iter() {
        for r in iter.flatten() {
            let (k, _) = r;
            let b = k.value();
            if b.len() >= 8 {
                let mut a = [0u8; 8];
                a.copy_from_slice(&b[..8]);
                out.push(nodaric_raftbase::GroupId(u64::from_be_bytes(a)));
            }
        }
    }
    out
}

impl MetaService {
    /// The GC pass. `committed` = the authoritative committed map
    /// (called from `ConfigRole::local_shard_map()`); `grace` = orphan
    /// grace (tests can shrink it); `now` = tick clock since service
    /// start (tests can move it forward instead of sleeping);
    /// `fresh_authority` = a re-read of the committed map the pass takes
    /// DIRECTLY BEFORE every orphan deletion (Minor 8): closes the race
    /// in which a split/replace would have put the group (again) into
    /// the map exactly between pass-map read and stop_group — the
    /// deletion is then skipped.
    pub async fn gc_pass<F, Fut>(
        &self,
        committed: &ShardMap,
        grace: Duration,
        now: Duration,
        fresh_authority: F,
    ) -> GcReport
    where
        F: Fn(nodaric_raftbase::GroupId) -> Fut,
        Fut: Future<Output = bool>,
    {
        let mut rep = GcReport::default();

        // 1) Orphan waifs: locally present (handle or redb row), but
        //    not in the committed map, and not split-reserved (the
        //    reservation is the driver protection wall — not an orphan,
        //    but a running project).
        let running: BTreeSet<_> = self.groups().await.keys().copied().collect();
        let mut disk = local_group_ids(self.store());
        for gid in &running {
            if !disk.contains(gid) {
                disk.push(*gid);
            }
        }
        for gid in disk {
            // Never touch the config group: in the node it shares the
            // `meta.redb` (STATE/SM prefixes visible), but is NOT a
            // range shard of the map — without this filter it would be
            // a false-positive orphan and the pass would destroy the
            // cluster.
            if gid == config_group() {
                continue;
            }
            if committed.shards.contains_key(&gid) {
                self.orphan_forget(gid).await;
                continue;
            }
            if self.in_split_pending(gid).await {
                continue;
            }
            if !self.orphan_matured(gid, grace, now).await {
                continue;
            }
            // Minor 8: re-read the authority immediately before the
            // deletion — if a commit (re-)legitimized the group since
            // the pass-map read, it is no longer an orphan and stays.
            if fresh_authority(gid).await {
                self.orphan_forget(gid).await;
                continue;
            }
            // Ripe orphan: stop instance (if running), delete traces,
            // remove registry handle. stop_group covers the reservation
            // too.
            self.stop_group(gid).await;
            if let Err(e) = self.purge_group(gid).await {
                tracing::warn!("gc: purge {gid:?}: {e}");
            }
            let removed = self.http_state().unregister(&meta_group_key(gid));
            tracing::info!("gc: orphan {gid:?} deleted (registry-handle: {removed})");
            rep.orphans.push(gid);
        }

        // 2) Mother residues: living, locally hosted groups with
        //    right-key rows outside their committed range.
        let pending_any = self.any_split_pending().await;
        for shard in committed.shards.values() {
            if !shard.replicas.contains(&self.node()) {
                continue;
            }
            let Some(handle) = self.handle(shard.id).await else {
                continue; // not running here — nothing to clean.
            };
            // No race with the driver: quiesced mother (drain running)
            // or a split project reserved somewhere → skip this time.
            if handle.sm.gate().is_gated() || pending_any {
                continue;
            }
            if shard.end.is_empty() {
                continue; // open range, no right residue possible.
            }
            match self
                .purge_out_of_range(shard.id, &shard.start, &shard.end, RESIDUE_LIMIT)
                .await
            {
                Ok(n) if n > 0 => {
                    tracing::info!("gc: {n} mother residue rows deleted in {:?}", shard.id);
                    rep.residue_rows += n;
                }
                Err(e) => tracing::warn!("gc: residue {:?}: {e}", shard.id),
                _ => {}
            }
        }

        // 3) Stuck learners on living, UN-QUIESCED groups without a
        //    running split (reservation empty): catch-ups of a failed
        //    learner pull-back. Only the leader can change membership.
        //    Grace ripeness (I1): a learner must be seen as surplus
        //    over >=2 passes (> grace) before it falls. So the 10-s
        //    tick NEVER hits a replace learner mid catch-up
        //    (60 s grace > 20 s catch-up deadline). Only such distant,
        //    real abort-remainder learners are pulled.
        if !pending_any {
            for shard in committed.shards.values() {
                let Some(handle) = self.handle(shard.id).await else {
                    continue;
                };
                if handle.sm.gate().is_gated() {
                    continue;
                }
                if handle.raft.current_leader().await != Some(self.node()) {
                    continue;
                }
                let m = handle.raft.metrics().borrow_watched().clone();
                let mem = m.membership_config.membership();
                let voters: BTreeSet<_> = mem.voter_ids().collect();
                // Learner = known node that stands in NO voter config
                // (T13 finding; openraft 0.10 calls it non_write_voter).
                let current: BTreeSet<_> = mem
                    .nodes()
                    .map(|(id, _)| *id)
                    .filter(|id| !voters.contains(id))
                    .collect();
                // Clean up accounting: nodes that are no longer learners
                // (stopped, promoted) fall out of the grace table.
                self.learner_prune(shard.id, &current).await;
                // Ripe candidates: observed > grace since first sight.
                let mut victims: BTreeSet<_> = BTreeSet::new();
                for id in &current {
                    if self.learner_matured(shard.id, *id, grace, now).await {
                        victims.insert(*id);
                    }
                }
                if victims.is_empty() {
                    continue;
                }
                match handle
                    .raft
                    .change_membership(ChangeMembers::RemoveNodes(victims.clone()), true)
                    .await
                {
                    Ok(_) => {
                        for n in &victims {
                            tracing::info!("gc: stuck learner {n} pulled from {:?}", shard.id);
                            rep.learners.push((shard.id, *n));
                        }
                    }
                    Err(e) => tracing::warn!("gc: learner pull-back {:?}: {e}", shard.id),
                }
            }
        }

        rep
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_config::ShardWire;
    use nodaric_raftbase::{group_id_for_range, GroupId, NodeId};
    use nodaric_store::SM_TABLE;
    use std::sync::Arc;

    fn nid(n: u8) -> NodeId {
        NodeId([n; 16])
    }

    fn store(dir: &std::path::Path) -> Arc<Store> {
        Arc::new(Store::open(&dir.join("meta.redb")).unwrap())
    }

    /// A locally present but map-foreign group is stopped, purged AND
    /// removed from the registry after the grace. Before the grace it
    /// stays untouched (driver protection). This is the brief level-1
    /// assertion.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn orphan_group_gc_after_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );

        // Orphan: locally brought up via split-start (handle + registry
        // + marker), but in NO map and not reserved (reservation removed
        // manually).
        let orphan = GroupId(707_001);
        svc.start_group_local(orphan).await.unwrap();
        // Clear the reservation so the GC sees it as an orphan (crash
        // simulation: driver dead, split_pending RAM-only lost).
        svc.forget_split_pending(orphan).await;
        let key = meta_group_key(orphan);

        // Registry life: before the GC the route answers (dead handle,
        // the T8 leak).
        let http = svc.http_state();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, nodaric_raftbase::raft_router(http))
                .await
                .ok();
        });
        let client = nodaric_raftbase::authenticated_client([7u8; 32]);
        let applied = client
            .get(format!("{base}/raft/{key}/applied"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            applied.status(),
            200,
            "before GC the route lives as a dead handle (the leak)"
        );

        let empty = ShardMap::default();
        // First pass: grace not expired yet — orphan stays.
        let r1 = svc
            .gc_pass(
                &empty,
                Duration::from_secs(60),
                Duration::from_secs(0),
                |_| async { false },
            )
            .await;
        assert!(r1.orphans.is_empty(), "fresh orphan stays (grace)");
        assert!(svc.handle(orphan).await.is_some() || store_has(&store, orphan));

        // Second pass, clock 61 s past the grace: ripe → stop + purge + unregister.
        let r2 = svc
            .gc_pass(
                &empty,
                Duration::from_secs(60),
                Duration::from_secs(61),
                |_| async { false },
            )
            .await;
        assert_eq!(r2.orphans, vec![orphan], "ripe orphan is deleted");
        assert!(
            !store_has(&store, orphan),
            "redb rows of the orphan are gone"
        );
        // Registry handle gone: route answers 404 — the T8 leak is closed.
        let after = client
            .get(format!("{base}/raft/{key}/applied"))
            .send()
            .await
            .unwrap();
        assert_eq!(after.status(), 404, "registry cleaned");

        // Minor 6: the same group may run legitimately again afterwards —
        // sync_from with it in the map restarts instance + route, the
        // registry answer is 200 again (GC deletes only orphans, never
        // a permanent state).
        let mut again = ShardMap::default();
        again.shards.insert(
            orphan,
            ShardWire {
                id: orphan,
                start: vec![],
                end: vec![],
                replicas: [me, me, me],
                epoch: 1,
            },
        );
        svc.sync_from(&again).await.unwrap();
        let back = client
            .get(format!("{base}/raft/{key}/applied"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            back.status(),
            200,
            "re-add via sync_from: route lives again"
        );

        svc.shutdown().await;
    }

    /// A living group in the map stays UNTOUCHED (no false positive),
    /// and an orphan within the grace also stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_spares_living_group() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let gid = group_id_for_range(b"");
        let mut map = ShardMap::default();
        map.shards.insert(
            gid,
            ShardWire {
                id: gid,
                start: vec![],
                end: vec![],
                replicas: [me, me, me],
                epoch: 1,
            },
        );
        svc.sync_from(&map).await.unwrap();
        let r = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(999),
                |_| async { false },
            )
            .await;
        assert!(r.orphans.is_empty(), "map-living is no orphan");
        assert!(svc.handle(gid).await.is_some(), "group keeps running");
        svc.shutdown().await;
    }

    /// Mother residue: rows of a living group outside its committed
    /// range are deleted; owner-side (here: the range rows themselves)
    /// everything stays readable. No split reserved, group un-quiesced.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mother_residue_gc_deletes_only_out_of_range() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let gid = group_id_for_range(b"");
        let mut map = ShardMap::default();
        // Range [b"", b"m"): right-key rows >= "m" are residues.
        map.shards.insert(
            gid,
            ShardWire {
                id: gid,
                start: b"".to_vec(),
                end: b"m".to_vec(),
                replicas: [me, me, me],
                epoch: 2,
            },
        );
        svc.sync_from(&map).await.unwrap();
        // Write rows directly under the mother (left like right of the
        // border).
        {
            let tx = store.writer().unwrap();
            {
                let mut t = tx.open_table(SM_TABLE).unwrap();
                for k in [b"a".as_slice(), b"z".as_slice()] {
                    t.insert(&nodaric_store::group_key(gid.0, k)[..], b"v".as_slice())
                        .unwrap();
                }
            }
            tx.commit().unwrap();
        }
        let r = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(1),
                |_| async { false },
            )
            .await;
        assert_eq!(r.residue_rows, 1, "exactly the right row >= 'm' falls");
        let rx = store.reader().unwrap();
        let t = rx.open_table(SM_TABLE).unwrap();
        assert!(
            t.get(&nodaric_store::group_key(gid.0, b"a")[..])
                .unwrap()
                .is_some(),
            "owner row (left) stays"
        );
        assert!(
            t.get(&nodaric_store::group_key(gid.0, b"z")[..])
                .unwrap()
                .is_none(),
            "residue (right) is gone"
        );
        svc.shutdown().await;
    }

    /// A quiesced mother (driver drain running) is NOT touched.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn residue_gc_skips_quiesced_mother() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let gid = group_id_for_range(b"");
        let mut map = ShardMap::default();
        map.shards.insert(
            gid,
            ShardWire {
                id: gid,
                start: vec![],
                end: b"m".to_vec(),
                replicas: [me, me, me],
                epoch: 2,
            },
        );
        svc.sync_from(&map).await.unwrap();
        {
            let tx = store.writer().unwrap();
            {
                let mut t = tx.open_table(SM_TABLE).unwrap();
                t.insert(&nodaric_store::group_key(gid.0, b"z")[..], b"v".as_slice())
                    .unwrap();
            }
            tx.commit().unwrap();
        }
        let h = svc.handle(gid).await.unwrap();
        h.sm.gate().quiesce_ttl(0, Duration::from_secs(3600));
        let r = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(1),
                |_| async { false },
            )
            .await;
        assert_eq!(r.residue_rows, 0, "quiesced mother stays spared");
        h.sm.gate().resume();
        svc.shutdown().await;
    }

    /// I1: a learner is removed only after grace ripeness (>=2 passes
    /// > grace). One pass sees it once — it stays. A second pass (clock
    /// > grace) pulls it. A replace learner in catch-up (<20 s) thus
    /// never falls victim to the 10-s tick.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn learner_gc_only_after_grace_ripeness() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let gid = group_id_for_range(b"");
        let mut map = ShardMap::default();
        map.shards.insert(
            gid,
            ShardWire {
                id: gid,
                start: vec![],
                end: vec![],
                replicas: [me, me, me],
                epoch: 1,
            },
        );
        svc.sync_from(&map).await.unwrap();
        let raft = svc.group(gid).await.unwrap();

        // Wait for leadership, then attach a foreign learner.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while raft.current_leader().await != Some(me) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(raft.current_leader().await, Some(me), "elector leads");
        let learner = nid(0xab);
        raft.add_learner(
            learner,
            nodaric_raftbase::NodeInfo {
                addr: "127.0.0.1:9998".into(),
            },
            false,
        )
        .await
        .expect("learner attached");

        // Pass 1 (clock 0): first sight — learner stays, no removal.
        let r1 = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(0),
                |_| async { false },
            )
            .await;
        assert!(r1.learners.is_empty(), "fresh learner survives pass 1");
        let m = raft.metrics().borrow_watched().clone();
        assert!(
            m.membership_config
                .membership()
                .get_node(&learner)
                .is_some(),
            "learner still there"
        );

        // Pass 2 (clock 61 s > grace): ripe — change_membershipRemoveNodes.
        let r2 = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(61),
                |_| async { false },
            )
            .await;
        assert_eq!(r2.learners, vec![(gid, learner)], "ripe learner is pulled");
        let m = raft.metrics().borrow_watched().clone();
        assert!(
            m.membership_config
                .membership()
                .get_node(&learner)
                .is_none(),
            "learner removed from membership"
        );
        // Voter (the own node) stays untouched.
        assert!(
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me),
            "voter stays (retain=true)"
        );
        svc.shutdown().await;
    }

    /// Minor 8: a mid-pass re-add — the map snapshot does not name the
    /// group, but the re-read (fresh_authority) does — skips the
    /// deletion.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_recheck_skips_returning_group() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        let gid = GroupId(808_001);
        svc.start_group_local(gid).await.unwrap();
        svc.forget_split_pending(gid).await;
        let empty = ShardMap::default();
        // Grace expired (clock far ahead), BUT the re-read reports the
        // group as in-the-map (simulates the commit between read and
        // deletion time).
        let r = svc
            .gc_pass(
                &empty,
                Duration::from_secs(60),
                Duration::from_secs(9999),
                |g| async move { g == gid },
            )
            .await;
        assert!(r.orphans.is_empty(), "re-read legitimizes → no deletion");
        assert!(svc.handle(gid).await.is_some(), "group keeps running");
        svc.shutdown().await;
    }

    fn store_has(store: &Store, gid: GroupId) -> bool {
        let rx = store.reader().unwrap();
        let t = match rx.open_table(SM_STATE_TABLE) {
            Ok(t) => t,
            Err(_) => return false,
        };
        t.get(&gid.0.to_be_bytes()[..]).unwrap().is_some()
    }

    /// Regression (critical): the config group shares the `meta.redb`
    /// in the node, but is NOT a map shard. A naive orphan scan would
    /// view it as an orphan and destroy the cluster. The pass must
    /// spare it without exception — even with expired grace and empty
    /// map.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_never_forgets_the_config_group() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        // Write the config marker directly into the shared DB
        // (simulation of the node share), without starting the config
        // role.
        {
            let tx = store.writer().unwrap();
            {
                let mut t = tx.open_table(SM_STATE_TABLE).unwrap();
                let cg = config_group();
                t.insert(&cg.0.to_be_bytes()[..], b"{}".as_slice()).unwrap();
            }
            tx.commit().unwrap();
        }
        let empty = ShardMap::default();
        let r = svc
            .gc_pass(
                &empty,
                Duration::from_secs(0),
                Duration::from_secs(9999),
                |_| async { false },
            )
            .await;
        assert!(
            r.orphans.is_empty(),
            "config group is no orphan: {:?}",
            r.orphans
        );
        assert!(
            store_has(&store, config_group()),
            "config marker stays untouched"
        );
        svc.shutdown().await;
    }
}
