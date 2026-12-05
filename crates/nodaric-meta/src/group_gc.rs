//! Task 15 — Gruppen-GC: die Muellhalde, die Split und Member-Replace hinterlassen.
//!
//! Der Treiber raeumt auf seinen NORMALPFADEN selbst (split.rs Rollback-Trichter,
//! replace.rs), aber drei Residuenklassen bleiben, wenn er STIRBT oder eine
//! Aenderung ausserhalb seiner Reichfaelle laeuft (Ledger T14 Notiz C, Spec §5
//! Crash-Punkt 1). Der GC-Pass laeuft periodisch pro Node gegen die
//! AUTHORITATIVE committete Config-Map (`ConfigRole::local_shard_map`, Apply-Lag
//! Millisekunden — Muster aus T14 Fix 832a8ff, nie die <=2-s-Watcher-Kopie):
//!
//! 1. **Orphan-Waisen.** Ein lokal vorhandener Gruppenpraefix, den die committete
//!    Map NICHT nennt, nach einer Karenzzeit `grace` (Standard 60 s) → Gruppe
//!    stoppen (Raft-Core + Apply-Task), ihre redb-Spuren tilgen (`purge_group`)
//!    UND ihren Handle aus der `RaftHttpState`-Registry entfernen (neues
//!    raftbase-`unregister` — schliesst den in Task 8 geparkten Leak: ein
//!    beendeter Core liess seinen toten Handle, `/raft/{g}/applied` meldete
//!    weiter). Die Karenz schuetzt einen Treiber, der gerade committet, aber die
//!    Map-Propagagation noch laeuft: erst die ERSTSICHT als Waise zaehlt, dann
//!    erst ein spaeterer Pass tilgt (Buchhaltung in [`MetaService::orphan_matured`]).
//!
//! 2. **Mutter-Residuen.** Zeilen einer LEBENDEN Muttergruppe, die ausserhalb
//!    ihrer committeten Range `[start, end)` liegen — das Rechts-Key-Residuum
//!    eines committeten Splits (die Mutter laesst es, weil ihr SM keinen
//!    Drop-Mechanismus hat, T13). Geloescht werden NUR Meta-Zeilen, gebunden pro
//!    Pass (Regel A, Ledger T14): ein Object-Layer-GC ist Plan 3 und haengt an
//!    der LEBENDEN Map-Owner-Shard, niemals an einem Pro-Gruppen-Scan. Der Pass
//!    ueberspringt eine Mutter, die gerade GATED ist oder deren rechtes Kind
//!    noch vorgemerkt ist (kein Wettlauf mit dem Treiber-Drain).
//!
//! 3. **Feststeckende Learner.** Learner einer LEBENDEN, UNGEQUIETEN Gruppe ohne
//!    laufendes Split — die Nachzuege eines fehlgeschlagenen Learner-Rueckzugs
//!    ( Fuehrungswechsel im Raeumen-Fenster, T13/T14). Ihr `change_membership
//!    RemoveNodes(retain=true)`-Rueckzug ist die T13-Befund-API; Voters bleiben
//!    unangetastet. In der 3er-Geometrie (alle Rechts-Nodes sind Mutter-Voters)
//!    sind Learner ohnehin die leere Menge — der Schritt ist dann ein wohlgeformter
//!    No-op.
//!
//! Ein-Flug-Annahme (Ledger Regel B): Planner/CLI fahren nie zwei Prepare
//! gleichzeitig fuer dieselbe Range; der GC verlaesst sich darauf und prueft nur
//! die gate-/pending-Signale der jeweiligen Gruppe, keine globale Treiber-Tabelle.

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

/// Standard-Karenzzeit, ehe eine lokal gehostete, aber map-fremde Gruppe als
/// Waise eingesammelt wird. Deutlich ueber Watcher-Takt (2 s) UND einem
/// normalen Prepare+Commit (<= ~10 s), damit der GC einem lebenden Treiber nie
/// ins Wort faellt; weit unter menschlicher Reaktionszeit.
pub const ORPHAN_GRACE: Duration = Duration::from_secs(60);

/// Obergrenze der Mutter-Residuen-Zeilen, die ein einzelner Pass tilgt. Bindet
/// die Pass-Laufzeit gegen ein grosses Rechts-Residuum (ein Split kann viele
/// Zeilen beschattet haben); der Rest faellt dem naechsten Takt.
pub const RESIDUE_LIMIT: usize = 4096;

/// Ergebnis eines GC-Passes — fuer Protokoll und Tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    /// Waisen, die gestoppt, gepurged und deregistriert wurden.
    pub orphans: Vec<nodaric_raftbase::GroupId>,
    /// Mutter-Residuen-Zeilen, die geloescht wurden (Summe ueber Gruppen).
    pub residue_rows: u64,
    /// Learner-Knoten, die zurueckgezogen wurden (Gruppe, Node).
    pub learners: Vec<(nodaric_raftbase::GroupId, nodaric_raftbase::NodeId)>,
}

/// Alle Gruppen-IDs, deren Marker-Zeile (`SM_STATE_TABLE`) in `store` liegt —
/// die physisch lokal vorhandenen Gruppen (auch eine nie wieder gestartete
/// Waise hinterlaesst genau diese Zeile). Schluessel ist das reine
/// Gruppen-Praefix (8 B BE), also direkt zuruecklesbar.
fn local_group_ids(store: &Store) -> Vec<nodaric_raftbase::GroupId> {
    let rx = match store.reader() {
        Ok(r) => r,
        Err(_) => return Vec::new(),
    };
    let table = match rx.open_table(SM_STATE_TABLE) {
        Ok(t) => t,
        // Frische DB: noch keine Marker-Zeile, keine Gruppe.
        Err(redb::TableError::TableDoesNotExist(_)) => return Vec::new(),
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    // Die Marker-Zeile (SM_STATE_TABLE) schreibt JEDE Meta-Gruppe — bei Apply
    // UND bei Snapshot-Install (sm.rs install_snapshot → write_marker). Ein
    // lokal vorhandener Gruppenpraefix ohne Map-Eintrag hat also genau hier eine
    // unsichtbare Spur. Rein, ein Key pro Gruppe, kein voller Datentabellen-Scan.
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
    /// Der GC-Pass. `committed` = die authoritative committete Map (aufrufend
    /// von `ConfigRole::local_shard_map()`); `grace` = Waisen-Karenz (Test kann
    /// sie verkleinern); `now` = Taktuhr seit Dienststart (Test kann sie
    /// vorziehen, statt zu sleepen); `fresh_authority` = ein Re-Read der
    /// committeten Map, den der Pass DIREKT VOR jeder Waisen-Tilgung huelt
    /// (Minor 8): schliesst das Rennen, in dem ein Split/Replace genau
    /// zwischen Pass-Map-Lesung und stop_group die Gruppe (wieder) in die Map
    /// gesetzt haette — die Tilgung wird dann uebersprungen.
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

        // 1) Orphan-Waisen: lokal vorhanden (Handle oder redb-Zeile), aber nicht
        //    in der committeten Map, und nicht split-vorgemerkt (die Vormerkung
        //    ist der Treiber-Schutzwall — keine Waise, sondern ein laufendes
        //    Projekt).
        let running: BTreeSet<_> = self.groups().await.keys().copied().collect();
        let mut disk = local_group_ids(self.store());
        for gid in &running {
            if !disk.contains(gid) {
                disk.push(*gid);
            }
        }
        for gid in disk {
            // Nie die Config-Gruppe anfasst: im Node teilt sie sich die
            // `meta.redb` (STATE-/SM-Praefix sichtbar), ist aber KEIN
            // Range-Shard der Map — ohne diesen Filter waere sie ein falsch
            // positiver Waise und der Pass wuerde das Cluster zerstoeren.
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
            // Minor 8: Re-Read der Authoritaet unmittelbar vor der Tilgung —
            // haette ein Commit die Gruppe seit der Pass-Map-Lesung (wieder)
            // legitimiert, ist sie keine Waise mehr und bleibt stehen.
            if fresh_authority(gid).await {
                self.orphan_forget(gid).await;
                continue;
            }
            // Reifer Orphan: Instanz stoppen (falls laufend), Spuren tilgen,
            // Registry-Handle entfernen. stop_group deckt die Vormerkung mit ab.
            self.stop_group(gid).await;
            if let Err(e) = self.purge_group(gid).await {
                tracing::warn!("gc: purge {gid:?}: {e}");
            }
            let removed = self.http_state().unregister(&meta_group_key(gid));
            tracing::info!("gc: Waise {gid:?} getilgt (registry-handle: {removed})");
            rep.orphans.push(gid);
        }

        // 2) Mutter-Residuen: lebende, lokal gehostete Gruppen mit Rechts-Key-
        //    Zeilen ausserhalb ihrer committeten Range.
        let pending_any = self.any_split_pending().await;
        for shard in committed.shards.values() {
            if !shard.replicas.contains(&self.node()) {
                continue;
            }
            let Some(handle) = self.handle(shard.id).await else {
                continue; // laeuft hier nicht — nichts zu Raeumen.
            };
            // Kein Wettlauf mit dem Treiber: gequietete Mutter (Drain laeuft)
            // oder ein Split-Projekt ist irgendwo vorgemerkt → dieses Mal aus.
            if handle.sm.gate().is_gated() || pending_any {
                continue;
            }
            if shard.end.is_empty() {
                continue; // offene Range, kein Rechts-Residuum moeglich.
            }
            match self
                .purge_out_of_range(shard.id, &shard.start, &shard.end, RESIDUE_LIMIT)
                .await
            {
                Ok(n) if n > 0 => {
                    tracing::info!("gc: {n} Mutter-Residuen-Zeilen in {:?} getilgt", shard.id);
                    rep.residue_rows += n;
                }
                Err(e) => tracing::warn!("gc: residue {:?}: {e}", shard.id),
                _ => {}
            }
        }

        // 3) Feststeckende Learner auf lebenden, UNGEQUIETEN Gruppen ohne
        //    laufendes Split (Vormerkung leer): Nachzuege eines fehlgeschlagenen
        //    Learner-Rueckzugs. Nur der Fuehrende kann membership aendern.
        //    Karenz-Reife (I1): ein Learner muss ueber >=2 Paelaenge hinweg
        //    (> grace) als uberfluessig gesehen werden, ehe er faellt. Damit
        //    trifft der 10-s-Takt NIEMALS einen Replace-Learner im Catch-up
        //    (60 s Karenz > 20 s Catch-up-Frist). Nur so weit entfernte, echte
        //    Abbruch-Rest learners werden gezogen.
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
                // Learner = bekannter Knoten, der in KEINER Voter-Config steht
                // (T13-Befund; openraft 0.10 heisst das non_write_voter).
                let current: BTreeSet<_> = mem
                    .nodes()
                    .map(|(id, _)| *id)
                    .filter(|id| !voters.contains(id))
                    .collect();
                // Buchhaltung bereinigen: Knoten, die nicht mehr Learner sind
                // (beendet, befoerdert), fallen aus der Karenz-Tabelle.
                self.learner_prune(shard.id, &current).await;
                // Reife Kandidaten: > grace seit Erstsicht beobachtet.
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
                            tracing::info!(
                                "gc: feststeckender learner {n} von {:?} abgezogen",
                                shard.id
                            );
                            rep.learners.push((shard.id, *n));
                        }
                    }
                    Err(e) => tracing::warn!("gc: learner-rueckzug {:?}: {e}", shard.id),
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

    /// Eine lokal vorhandene, aber map-fremde Gruppe wird nach der Karenz
    /// gestoppt, gepurged UND aus der Registry entfernt. Vor der Karenz bleibt
    /// sie unangetastet (Treiber-Schutz). Das ist die Brief-Stufe-1-Assertion.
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

        // Waise: lokal via split-start hochgezogen (Handle + Registry + Marker),
        // aber in KEINER Map und nicht vorgemerkt (Vormerkung manuell entfernt).
        let orphan = GroupId(707_001);
        svc.start_group_local(orphan).await.unwrap();
        // Vormerkung loesen, damit der GC sie als Waise sieht (Crash-Simulation:
        // Treiber tot, split_pending RAM-only verloren).
        svc.forget_split_pending(orphan).await;
        let key = meta_group_key(orphan);

        // Registry-Leben: vor dem GC meldet die Route (toter Handle, der T8-Leak).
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
            "vor GC lebt die Route als toter Handle (der Leak)"
        );

        let empty = ShardMap::default();
        // Erster Pass: Karenz noch nicht abgelaufen — Waise bleibt.
        let r1 = svc
            .gc_pass(
                &empty,
                Duration::from_secs(60),
                Duration::from_secs(0),
                |_| async { false },
            )
            .await;
        assert!(r1.orphans.is_empty(), "frische Waise bleibt (Karenz)");
        assert!(svc.handle(orphan).await.is_some() || store_has(&store, orphan));

        // Zweiter Pass, Uhr 61 s vor der Karenz: reif → stop + purge + unregister.
        let r2 = svc
            .gc_pass(
                &empty,
                Duration::from_secs(60),
                Duration::from_secs(61),
                |_| async { false },
            )
            .await;
        assert_eq!(r2.orphans, vec![orphan], "reife Waise wird getilgt");
        assert!(!store_has(&store, orphan), "redb-Zeilen der Waise sind weg");
        // Registry-Handle weg: Route antwortet 404 — der T8-Leak ist geschlossen.
        let after = client
            .get(format!("{base}/raft/{key}/applied"))
            .send()
            .await
            .unwrap();
        assert_eq!(after.status(), 404, "Registry bereinigt");

        // Minor 6: die gleiche Gruppe darf danach wieder legitim laufen —
        // sync_from mit ihr in der Map startet Instanz + Route neu, die
        // Registry-Antwort ist wieder 200 (GC tilgt nur Waisen, nie Dauerzustand).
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
            "re-add ueber sync_from: Route lebt wieder"
        );

        svc.shutdown().await;
    }

    /// Lebende Gruppe in der Map bleibt UNANGETASTET (kein false positive), und
    /// eine Waise innerhalb der Karenz bleibt ebenfalls stehen.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_schont_lebende_gruppe() {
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
        assert!(r.orphans.is_empty(), "Map-Lebende ist keine Waise");
        assert!(svc.handle(gid).await.is_some(), "Gruppe laeuft weiter");
        svc.shutdown().await;
    }

    /// Mutter-Residuum: Zeilen einer lebenden Gruppe ausserhalb ihrer committeten
    /// Range werden getilgt; Inhaber-seitig (hier: die Range-Zeilen selbst)
    /// bleibt alles lesbar. Kein Split vorgemerkt, Gruppe ungequiet.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mother_residue_gc_loescht_nur_out_of_range() {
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
        // Range [b"", b"m"): Rechts-Key-Zeilen >= "m" sind Residuen.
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
        // Zeilen direkt unter die Mutter schreiben (links wie rechts der Grenze).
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
        assert_eq!(r.residue_rows, 1, "genau die Rechts-Zeile >= 'm' faellt");
        let rx = store.reader().unwrap();
        let t = rx.open_table(SM_TABLE).unwrap();
        assert!(
            t.get(&nodaric_store::group_key(gid.0, b"a")[..])
                .unwrap()
                .is_some(),
            "Inhaber-Zeile (links) bleibt"
        );
        assert!(
            t.get(&nodaric_store::group_key(gid.0, b"z")[..])
                .unwrap()
                .is_none(),
            "Residuum (rechts) ist weg"
        );
        svc.shutdown().await;
    }

    /// Eine gequietete Mutter (Treiber-Drain laeuft) wird NICHT angefasst.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn residue_gc_ueberspringt_gequietete_mutter() {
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
        assert_eq!(r.residue_rows, 0, "gequietete Mutter bleibt verschont");
        h.sm.gate().resume();
        svc.shutdown().await;
    }

    /// I1: ein Learner wird erst nach Karenz-Reife (>=2 Paelaenge > grace)
    /// entfernt. Ein Pass sieht ihn einmal — er bleibt. Ein zweiter Pass (Uhr
    /// > grace) zieht ihn ab. Ein Replace-Learner im Catch-up (<20 s) faellt so
    /// nie dem 10-s-Takt zum Opfer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn learner_gc_erst_nach_karenz_reife() {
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

        // Fuehrung abwarten, dann einen fremden Learner anhaengen.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while raft.current_leader().await != Some(me) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(raft.current_leader().await, Some(me), "einwaehler fuehrt");
        let learner = nid(0xab);
        raft.add_learner(
            learner,
            nodaric_raftbase::NodeInfo {
                addr: "127.0.0.1:9998".into(),
            },
            false,
        )
        .await
        .expect("learner angehaengt");

        // Pass 1 (Uhr 0): Erstsicht — Learner bleibt, keine Entfernung.
        let r1 = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(0),
                |_| async { false },
            )
            .await;
        assert!(r1.learners.is_empty(), "frischer learner ueberlebt pass 1");
        let m = raft.metrics().borrow_watched().clone();
        assert!(
            m.membership_config
                .membership()
                .get_node(&learner)
                .is_some(),
            "learner noch da"
        );

        // Pass 2 (Uhr 61 s > grace): reif — change_membershipRemoveNodes.
        let r2 = svc
            .gc_pass(
                &map,
                Duration::from_secs(60),
                Duration::from_secs(61),
                |_| async { false },
            )
            .await;
        assert_eq!(
            r2.learners,
            vec![(gid, learner)],
            "reifer learner wird abgezogen"
        );
        let m = raft.metrics().borrow_watched().clone();
        assert!(
            m.membership_config
                .membership()
                .get_node(&learner)
                .is_none(),
            "learner aus mitgliedschaft entfernt"
        );
        // Voter (der eigene Knoten) bleibt unangetastet.
        assert!(
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me),
            "voter bleibt (retain=true)"
        );
        svc.shutdown().await;
    }

    /// Minor 8: ein mid-pass Re-Add — die Map-Snapshot nennt die Gruppe nicht,
    /// der Re-Read (fresh_authority) aber schon — ueberspringt die Tilgung.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_recheck_ueberspringt_wiederkehrende_gruppe() {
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
        // Karenz abgelaufen (Uhr weit vor), ABER der Re-Read meldet die Gruppe
        // als in-der-Map (simuliert den Commit zwischen Lese- und Tilgezeitpunkt).
        let r = svc
            .gc_pass(
                &empty,
                Duration::from_secs(60),
                Duration::from_secs(9999),
                |g| async move { g == gid },
            )
            .await;
        assert!(r.orphans.is_empty(), "re-read legitimiert → keine tilgung");
        assert!(svc.handle(gid).await.is_some(), "gruppe laeuft weiter");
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

    /// Regression (kritisch): die Config-Gruppe teilt sich im Node die
    /// `meta.redb`, ist aber KEIN Map-Shard. Ein naiver Waisen-Scan wuerde sie
    /// als Orphan ansehen und das Cluster zerstoeren. Der Pass muss sie
    /// ausnahmslos verschonen — auch mit abgelaufener Karenz und leerer Map.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_vergisst_die_config_gruppe_nie() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path());
        let me = nid(1);
        let svc = MetaService::new(
            me,
            "127.0.0.1:9999".parse().unwrap(),
            store.clone(),
            [7u8; 32],
        );
        // Config-Marker direkt in die geteilte DB schreiben (Simulation des
        // Node-Shares), ohne die Config-Rolle zu starten.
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
            "config-gruppe ist keine waise: {:?}",
            r.orphans
        );
        assert!(
            store_has(&store, config_group()),
            "config-marker bleibt unangetastet"
        );
        svc.shutdown().await;
    }
}
