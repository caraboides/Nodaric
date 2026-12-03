//! Task 13 — Split-Protokoll TEIL A: Quiesce + Learner + Snapshot.
//!
//! Der `SplitDriver` laeuft auf dem Config-Leader und bereitet die rechte
//! Shard-Gruppe vor, OHNE etwas an der Config zu committen (das ist Task 14,
//! Teil B: Map-Commit + Fencing). Fluss (Spec §5, Teil A):
//!
//! 1. Mutter-Leader erkunden (Stats-Sweep ueber die Replika-Adressen — der
//!    Driver hostet die Muttergruppe nicht notwendigerweise selbst).
//! 2. Rechte Nodes als Learner an die Mutter-Gruppe haengen (`add-learner`,
//!    nicht-blockierend; Spec §5 "Rechte Gruppe: Learner → …"). Ein Learner,
//!    dessen Adresse im Register fehlt, wird uebersprungen (warn) — ohne
//!    Adresse kann die Mutter ihm ohnehin nichts zustellen.
//! 3. Quiesce: Gate auf ALLEN Mutter-Replikaten setzen (nicht nur am Leader:
//!    bei einem Fuehrungswechsel im Fenster wuerde ein ungegatester
//!    Nachfolger weiterschreiben und acken — der Alarm "kein acked-Write
//!    hinter dem Impfpunkt" schlaegt nur mit Gate auf allen Replikaten).
//!    Watermark je Knoten = dessen local committed beim Gate-Set; gewartet
//!    wird applied >= eigener Watermark. Der applied-Punkt darf durch
//!    straddle-Batches ueber den Watermark hinauslaufen — massgeblich ist der
//!    STABILE Punkt aus dem Snapshot, nicht die Watermark-Zahl (sm.rs-Gate-
//!    Doku).
//! 4. Snapshot der Mutter am Leader holen (die Route baut ihn direkt aus der
//!    SM — der Apply-Worker haengt am Gate, und der `with_state_machine`-
//!    Kanal des raft-cores sowieso), Zeilen auf `>= split_key` filtern
//!    (`MetaStateMachine::filter_snapshot`). Es gibt EINEN Install NACH dem
//!    Quiesce: Spec §5 verlangt keinen Warm-Seed vor dem Gate, und der
//!    Zweite Install waere ueberflussiger Sog (Abweichungs-Notiz im Report).
//! 5. Rechte Knoten: Gruppe starten (`split-start`, ohne `initialize` — die
//!    Genesis-Gruppe wird aus dem Snapshot geimpft) und den gefilterten
//!    Snapshot ueber die BESTEHENDE raftbase-Route `/raft/{group}/snapshot`
//!    (T5-Envelope) installieren. Die Metazeile traegt die RECHTE
//!    Mitgliedschaft (replicas_r), damit die Gruppe aus dem Snapshot allein
//!    waehlen und dienen kann; der applied-Zeiger erbt die Mutter-Position,
//!    damit "right applied >= mother applied at quiesce" direkt zaehlt.
//! 6. Verify: applied auf allen rechten Knoten >= stabiler Punkt.
//! 7. Erfolg: Plan zurueck — die Mutter bleibt QUIESCED (T14 committet die
//!    Map und oeffnet beide Seiten). Jeder Fehlschlag ab Schritt 3 laeuft in
//!    den Abort: Gate oeffnen, Learner zurueckziehen, rechte Instanzen
//!    stoppen — alle Fehlerpfade verlassen den Cluster schreibend.
//!
//! Residuen (bewusst, T15-GC): abgebrochte rechte Gruppen lassen Zeilen und
//! Log praefixiert in der `meta.redb` zurueck; die Route der gestoppten
//! Gruppe bleibt als toter Handle in der Registry (kein unregister in
//! raftbase — dasselbe Muster, das `sync_from` bereits dokumentiert).
//! Learner-Rueckzug ist best-effort: scheitert er (z. B. Fuehrungswechsel),
//! bleibt der Learner-Eintrag in der Mutter-Mitgliedschaft — unschaedlich
//! (reiner Nachzug, blockiert weder Commit noch Reads), GC mit T15.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use base64::prelude::BASE64_STANDARD;
use base64::Engine as _;
use nodaric_config::ShardWire;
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

/// Einzel-Request-Frist des Drivers. Deutlich ueber den Submeter-Roundtrips
/// des lokalen Transports, unterhalb der ~5-7 s, die ein kompletter Prepare
/// kosten darf; ein abgestuerzter Knoten scheitert frueher (Connect-Fehler).
const REQ_TIMEOUT: Duration = Duration::from_millis(2500);
/// Frist fuer "applied >= watermark" je Replikat und fuer die rechte
/// Verifikation. Der Brief nennt 500 ms als Ziel — die dreifache Spanne
/// raedt CI-Last, ohne das Quiesce-Fenster entscheidend zu verlaengern.
const APPLIED_WAIT: Duration = Duration::from_millis(1500);
/// Poll-Intervall in den Warteschlaufen.
const POLL_EVERY: Duration = Duration::from_millis(75);

#[derive(Debug, thiserror::Error)]
pub enum SplitError {
    #[error("vorbedingung: {0}")]
    Precondition(String),
    #[error("leader-erkundung: {0}")]
    Leader(String),
    #[error("learner: {0}")]
    Learner(String),
    #[error("quiesce: {0}")]
    Quiesce(String),
    #[error("snapshot: {0}")]
    Snapshot(String),
    #[error("install: {0}")]
    Install(String),
}

/// Das Ergebnis von Teil A — der zur Committierung fertige Plan (T14), plus
/// das Stabil-zeugnis fuer das Fencing in Teil B. NICHTS davon ist hier an
/// die Config committet worden; die Map nennt weiter die ganze Mutter-Range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitPlan {
    /// Linkes Kind = Mutter: alte ID, `end = split_key`, `epoch + 1`.
    pub left: ShardWire,
    /// Rechtes Kind: neue ID aus der Grenze (`group_id_for_range`),
    /// `start = split_key`, Ende der Mutter uebernommen, `epoch + 1`.
    pub right: ShardWire,
    /// fsyncierter applied-Index der Mutter am Impfpunkt des Snapshots.
    /// Die rechte Gruppe traegt genau diesen applied-Zeiger. Fuer T14:
    /// keine acked-Schreibung liegt ueber diesem Punkt (acked => applied
    /// vor dem Gate), und die Mutter wird nach dem Release_entries ab
    /// stable+1 anwenden — Rechte-Keys darunter sind Residuen der
    /// Mutter-Zeilen (Superset), Fencing laut Spec §5B.
    pub stable_applied: u64,
}

/// Reine Plan-Rechnung (T6-SplitShard-Semantik, Unit-Test-Fundament):
/// links behaelt ID und Start, bekommt `end = split_key`; rechts bekommt
/// die neue ID aus der Grenze, `start = split_key` und das bisherige (offene)
/// Ende der Mutter. Beide Seiten `epoch + 1`. `split_key` muss streng
/// innerhalb `[start, end)` liegen — dieselbe Regel wie die Config-SM.
pub fn compute_plan(
    old: &ShardWire,
    split_key: &[u8],
    replicas_l: [NodeId; 3],
    replicas_r: [NodeId; 3],
) -> Result<SplitPlan, SplitError> {
    if old.start.as_slice() >= split_key || (!old.end.is_empty() && split_key >= old.end.as_slice())
    {
        return Err(SplitError::Precondition(format!(
            "split_key {:?} ausserhalb von shard {} [{:?}, {:?})",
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

/// Der Split-Treiber; zustandlos — alles laeuft ueber die MetaService-
/// Referenz des Config-Leaders (G1-Client, Mitglied-Adressen, Stats).
pub struct SplitDriver;

/// Drahtform des Quiesce-Responses (POST /raft/{group}/quiesce).
#[derive(Debug, Deserialize)]
struct QuiesceResp {
    watermark: u64,
}

impl SplitDriver {
    /// Treibt Teil A gegen den laufenden Cluster. `meta` ist die
    /// MetaService-Referenz DESSEN, der den Driver aufnimmt (Config-Leader;
    /// `mother_raft_access` im Brief): G1-Client, `member_addr`, Stats — der
    /// Driver muss die Muttergruppe nicht selbst hosten. Rueckgabe nur im
    /// Erfolgsfall; jeder Fehlschlag nach dem Gate hat vorher unquiesct.
    pub async fn start(
        meta: &MetaService,
        old: GroupId,
        split_key: Vec<u8>,
        replicas_l: [NodeId; 3],
        replicas_r: [NodeId; 3],
    ) -> Result<SplitPlan, SplitError> {
        let shard = meta
            .shard(old)
            .ok_or_else(|| SplitError::Precondition(format!("mutter {old:?} fehlt in der map")))?;
        let mut plan = compute_plan(&shard, &split_key, replicas_l, replicas_r)?;
        let old_key = meta_group_key(old);
        let right_key = meta_group_key(plan.right.id);
        let client = meta.raft_client();

        // (1) Mutter-Adressen und Leader.
        let mut laddrs: Vec<String> = Vec::with_capacity(3);
        for r in replicas_l {
            let a = meta
                .member_addr(r)
                .filter(|a| !a.is_empty())
                .ok_or_else(|| {
                    SplitError::Precondition(format!("mutter-replika {r} ohne adresse"))
                })?;
            if !laddrs.contains(&a) {
                laddrs.push(a);
            }
        }
        let leader_addr = find_leader(meta, old, &laddrs).await?;

        // (2) Learner an der Mutter (Spec §5). Nodes ohne Register-Adresse
        //     koennen nicht beglueckt werden — ueberspringen mit warn.
        let mut learners: Vec<NodeId> = Vec::new();
        for r in replicas_r {
            let Some(addr) = meta.member_addr(r).filter(|a| !a.is_empty()) else {
                tracing::warn!("split: replika {r} ohne adresse — learner-schritt uebersprungen");
                continue;
            };
            let res = client
                .post(format!("http://{leader_addr}/raft/{old_key}/add-learner"))
                .timeout(REQ_TIMEOUT)
                .json(&json!({ "node": r.to_string(), "addr": addr }))
                .send()
                .await
                .map_err(|e| SplitError::Learner(format!("add-learner {r}: {e}")))?;
            if !res.status().is_success() {
                return Err(SplitError::Learner(format!(
                    "add-learner {r}: HTTP {}",
                    res.status().as_u16()
                )));
            }
            learners.push(r);
        }

        // (3)-(6) Gate, Snapshot, Ship, Verify — mit gemeinsamem Abort-Rumpf.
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
            )
            .await;
            return Err(e);
        }
        Ok(plan)
    }

    /// Schritt 3 bis 6. `gated`/`started` fuellen sich mit, was der Rollback
    /// zuruecknehmen muss; Fehler ab hier verlassen das Gate GEoeffnet.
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
        // (3) Gate auf jedem Replikat; Watermark = dessen local committed.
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
                .map_err(|e| SplitError::Quiesce(format!("quiesce-antwort {addr}: {e}")))?;
            gated.push(addr.clone());
            marks.push((addr.clone(), q.watermark));
        }
        // applied >= eigene Watermark, bounded — der straddle-Batch laeuft aus.
        for (addr, wm) in marks {
            let deadline = tokio::time::Instant::now() + APPLIED_WAIT;
            loop {
                let a = applied_of(client, &addr, old_key).await;
                if a >= wm {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(SplitError::Quiesce(format!(
                        "applied {a} < watermark {wm} auf {addr} nach {APPLIED_WAIT:?}"
                    )));
                }
                tokio::time::sleep(POLL_EVERY).await;
            }
        }

        // (4) Snapshot der Mutter am Leader — direkt aus der SM, nicht ueber
        //     den (parkenden) Apply-Kanal.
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
            .ok_or_else(|| SplitError::Snapshot("snapshot ohne last_log_id".into()))?;
        let right_data = MetaStateMachine::filter_snapshot(&raw, split_key)
            .map_err(|e| SplitError::Snapshot(format!("filter: {e}")))?;

        // (5) Rechte Genesis: Instanz starten (ohne initialize) und den
        //     gefilterten Snapshot mit RECHTER Mitgliedschaft installieren.
        //     Adressaufloesung gehoert hierher — ein unbekanntes rechtes
        //     Replika scheitert NACH dem Gate und fuehrt den Abort-Pfad.
        let mut nodes: BTreeMap<NodeId, NodeInfo> = BTreeMap::new();
        for r in replicas_r {
            let addr = meta
                .member_addr(r)
                .filter(|a| !a.is_empty())
                .ok_or_else(|| SplitError::Install(format!("rechts-replika {r} ohne adresse")))?;
            nodes.insert(r, NodeInfo { addr });
        }
        let right_members = Membership::<NodeId, NodeInfo>::new(
            vec![replicas_r.into_iter().collect::<BTreeSet<_>>()],
            nodes.clone(),
        )
        .map_err(|e| SplitError::Install(format!("rechte mitgliedschaft: {e}")))?;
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

        // (6) Verify: rechte applied >= stabiler Punkt auf allen Nodes.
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
                        "rechte applied {a} < {stable} auf {addr}"
                    )));
                }
                tokio::time::sleep(POLL_EVERY).await;
            }
        }

        plan.stable_applied = stable;
        Ok(())
    }
}

/// Fahrt das Gate zurueck und nimmt Teil-A-Spuren best-effort zurueck.
/// Reihenfolge: erst Gate auf (der Learner-Rueckzug ist ein client_write,
/// der durchlaufen muss), dann Learner entfernen, dann rechte Instanzen
/// stoppen. Alle Fehlerpfade enden bedienbar.
async fn rollback(
    meta: &MetaService,
    leader_addr: &str,
    old_key: &str,
    gated: &[String],
    right_key: &str,
    started: &[String],
    learners: &[NodeId],
) {
    let client = meta.raft_client();
    for addr in gated {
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
    }
}

/// Fuehrende Adresse der Gruppe: Stats-Sweep ueber die Replika-Adressen,
/// Muster aus T12 (`is_leader == true` am antwortenden Knoten).
async fn find_leader(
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
                "kein fuehrender knoten fuer {gid:?} ueber {addrs:?}"
            )));
        }
        tokio::time::sleep(POLL_EVERY).await;
    }
}

/// Applied-Zeiger einer Gruppe an einer Adresse (`/raft/{key}/applied`, G1);
/// Unerreichbarkeit zaehlt als 0 — die Warteschlaufen laufen gegen die Frist.
async fn applied_of(client: &reqwest::Client, addr: &str, group_key: &str) -> u64 {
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

    /// T6-Semantik (linkes Kind = Mutter): ID bleibt, Range verengt,
    /// epoch +1; rechts neue ID aus der Grenze, offenes Ende uebernommen.
    #[test]
    fn split_plan_wire_formen() {
        let old = mother(b"", b"", 1);
        let plan = compute_plan(
            &old,
            b"m",
            [nid(1), nid(2), nid(3)],
            [nid(4), nid(5), nid(6)],
        )
        .unwrap();
        assert_eq!(plan.left.id, old.id, "linkes kind traegt die alte id");
        assert_eq!(plan.left.start, Vec::<u8>::new());
        assert_eq!(plan.left.end, b"m");
        assert_eq!(plan.left.replicas, [nid(1), nid(2), nid(3)]);
        assert_eq!(plan.left.epoch, 2);
        assert_eq!(
            plan.right.id,
            group_id_for_range(b"m"),
            "neue id aus der grenze"
        );
        assert_eq!(plan.right.start, b"m");
        assert_eq!(
            plan.right.end,
            Vec::<u8>::new(),
            "rechts erbt das offene ende"
        );
        assert_eq!(plan.right.replicas, [nid(4), nid(5), nid(6)]);
        assert_eq!(plan.right.epoch, 2);
    }

    /// split_key streng innerhalb [start, end) — dieselbe Regel wie die
    /// Config-SM beim SplitShard; die Grenzen selbst sind abgewehrt.
    #[test]
    fn split_plan_grenzen() {
        let old = mother(b"a", b"m", 7);
        assert!(
            compute_plan(&old, b"a", old.replicas, old.replicas).is_err(),
            "linkere grenze wuerde die linke range leer machen"
        );
        assert!(
            compute_plan(&old, b"m", old.replicas, old.replicas).is_err(),
            "rechte grenze ist exklusiv"
        );
        assert!(
            compute_plan(&old, b"z", old.replicas, old.replicas).is_err(),
            "hinter dem ende"
        );
        let plan = compute_plan(&old, b"b", old.replicas, old.replicas).unwrap();
        assert_eq!(plan.left.end, b"b");
        assert_eq!(plan.right.start, b"b");
        assert_eq!(plan.right.end, b"m");
        assert_eq!((plan.left.epoch, plan.right.epoch), (8, 8));
    }
}
