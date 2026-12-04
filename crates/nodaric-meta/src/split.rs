//! Task 13/14 — Split-Protokoll TEIL A (Quiesce + Learner + Snapshot) und
//! TEIL B (Commit + Unquiesce + Raeumen).
//!
//! Der `SplitDriver` laeuft auf dem Config-Leader. Teil A bereitet die rechte
//! Shard-Gruppe vor, OHNE etwas an der Config zu committen; Teil B committet
//! den Plan und oeffnet beide Seiten. Fluss (Spec §5, Teil A):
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
//! Residuen (bewusst, T15-GC): der COMMIT-Pfad raeumt die rechte Genesis per
//! `split-reset` (Log/Zeilen/Metazeilen weg) zurueck, wenn er vor dem
//! Map-Commit abbricht oder den Witness verliert. Nach einem Prozess-CRASH
//! mitten im Fenster koennen verwaiste rechte Instanzen samt Zeilen in der
//! `meta.redb` bleiben (kein Treiber mehr da, der raeumt); die Route der
//! gestoppten Gruppe bleibt als toter Handle in der Registry (kein unregister
//! in raftbase — dasselbe Muster, das `sync_from` bereits dokumentiert).
//! Learner-Rueckzug ist best-effort: scheitert er (z. B. Fuehrungswechsel),
//! bleibt der Learner-Eintrag in der Mutter-Mitgliedschaft — unschaedlich
//! (reiner Nachzug, blockiert weder Commit noch Reads), GC mit T15.
//!
//! ## TEIL B (Task 14): Commit + Unquiesce
//!
//! `SplitDriver::commit(meta, config, plan)` committet den fertigen Plan und
//! oeffnet die Mutter. Reihenfolge pro Versuch (`commit_once`):
//!
//! 1. WITNESS — der applied-Punkt JEDES Mutter-Replikats darf
//!    `plan.stable_applied` nicht ueberschritten haben. applied > stable
//!    heisst: das Gate war zwischendurch offen (Prozess-Crash im Gate,
//!    TTL-Auto-Release, oder ein fehlgeschlagener Rollback hat weiter-
//!    schreiben lassen) — es koennen GEACKTE Schreibungen ueber dem Impfpunkt
//!    existieren, die die rechte Genesis-Gruppe nie gesehen hat. Dann: ABORT
//!    (Rollback-Trichter, inkl. `split-reset` der rechten Instanzen, damit
//!    der naechste Genesis-Install wieder auf PRISTINE-Log laeuft —
//!    T13-Befund: ein Install <= lokaler committed wird ignoriert) und
//!    RE-PREPARE (neu gate + frisch snapshotten). Warum die Regel exakt ist:
//!    geackte Writes sind auf ALLEN Replikaten angewandt (all-applied-Ack,
//!    T9), ein ackter Write ueber stable zeigt also auf JEDEM Replikat
//!    applied > stable; applied < stable ist normale Straddle-Last (Watermark
//!    je Knoten beim Gate-Set, T13-Gate-Doku) und KEIN Fehlschlag.
//!    Loop-Schranke: maximal `COMMIT_ATTEMPTS` (3) Versuche; danach ist durch
//!    den Rollback-Trichter geoeffnet (unquiesced) und der Lauf bricht mit
//!    `Err` ab — die Mutter bedient weiter, die Map bleibt ungeteilt.
//! 2. RE-GATE — jedes Mutter-Replikat bekommt ein frisches Gate (neue TTL),
//!    damit zwischen Zeugnis und Map-Wirklichkeit kein Schreib-Ack durch die
//!    geoeffnete TTL-Frist entkommt.
//! 3. CONFIG-COMMIT — `ConfigCmd::SplitShard { old, split_key, right_replicas }`
//!    am Config-Leader (T6: die SM rechnet die Kinder aus dem committeten
//!    Map-Stand neu aus, client-gebotene Kinder zaehlen nicht). Ein
//!    Timeout/Fehler kann einen dennoch committeten Eintrag verdecken — der
//!    Shape-Check entscheidet.
//! 4. SHAPE — die committete Map muss den Planformen gleichen
//!    (`plan_matches`). War `resp.ok=true`, aber die Form weicht ab, hat eine
//!    parallele Map-Aenderung gewonnen: die Map IST gespalten, UNQUIESCE ist
//!    Pflicht (sonst stirbt die linke Haelfte), die rechte Instanz bleibt im
//!    Frieden (kein reset auf map-aktiven Gruppen) — Fehler = Divergence.
//!    Bei `ok=false` ohne Shape: nichts committet → voller Rollback.
//! 5. FRESH-MAP-WAIT — vor dem Release muss jede Mutter-Adresse die neue Map
//!    sehen (`/raft/{g}/owns` sagt: split_key liegt NICHT mehr in der
//!    Mutter-Range). Sonst koennte ein noch veralteter Mutter-Leader
//!    Rechts-Keys an die Mutter acken (Residuum mit 200 = linearisierbarkeits-
//!    bruch). Frist 6 s; Timeout warnnt und laesst trotzdem oeffnen — ein
//!    Knoten mit > 6 s abgestuerztem Watcher ist pathologisch, die
//!    Fencing-Pfade (570) fangen ihn ab, soweit er traffic annimmt.
//! 6. UNQUIESCE — Gate `gated:false` auf ALLEN linken Replikaten; die
//!    geparkten Nachgate-Batches drainen in Order (committed-but-unacked —
//!    ihre Rechts-Key-Zeilen bleiben als RESIDUEN in der Mutter, GC T15;
//!    Reads sieht niemand, weil die frische Map jeden Schluessel exakt einem
//!    Kind zuweist und list die Shard-Range filtert, api.rs).
//! 7. LEARNER-RAEUMEN — best-effort an der Mutter (Route mit Voter-Guard).
//!    Die Entfernen-Reihenfolge ist fuer die KORREKTHEIT egal: Ein Learner
//!    (in unserer 3-Node-Geometrie ein Voter-Re-Add-Nop) repumpt Eintraege
//!    in die MOTHER-Gruppen-Instanz der Rechts-Nodes — das faedt NICHT in
//!    die rechte Gruppe. Deshalb bleiben Learner bis nach Commit + Release
//!    (billig, harmlos); der client_write der Mitgliedschafts-Aenderung
//!    laeuft ohnehin erst nach dem Drain durch (apply-Ordered).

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
/// Loop-Schranke der Commit-Versuche (Modul-Doku TEIL B, Schritt 1): Witness-
/// oder Commit-Fehler fuehren zu Abort + Re-Prepare; nach dem dritten Fehlschlag
/// gibt der Treiber auf — die Mutter ist geoeffnet, die Map ungeteilt.
pub const COMMIT_ATTEMPTS: usize = 3;
/// Frist fuer den Fresh-Map-Wait (Commit-Schritt 5): der Watcher taellt alle
/// 2 s; das Dreifache ist Puffer gegen Last.
const FRESH_MAP_WAIT: Duration = Duration::from_secs(6);
/// Klammer um den Config-`client_write` (keine eigene Frist in openraft).
const EXECUTE_WAIT: Duration = Duration::from_secs(5);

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
    /// Witness-Fehlschlag (TEIL B Schritt 1): der Rollback-Trichter ist
    /// bereits gelaufen, der Cluster bedient wieder — ein Re-Prepare loest.
    #[error("witness: {0}")]
    Witness(String),
    /// Commit-Stufe fehlgeschlagen (re-gate / config-write / fresh-map) vor
    /// dem Map-Commit; wie Witness zurueckgerollt und wiederholbar.
    #[error("commit: {0}")]
    Commit(String),
    /// Die committete Map weicht vom Plan ab (parallele Aenderung). Nicht
    /// wiederholbar: die Map ist gespalten, die Mutter wurde geoeffnet.
    #[error("divergenz: {0}")]
    Divergence(String),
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
        //     T14-M1: ein Fehlschlag raedt den teilweise gefuellten Learner-
        //     Bestand durch den Rollback-Trichter (vorher: Leck — die schon
        //     angehaengten Learner blieben ohne Gegenstelle zurueck).
        let mut learners: Vec<NodeId> = Vec::new();
        let mut learner_fail: Option<SplitError> = None;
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
                true,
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
            // Reset-Vorlauf (Task 14): eine stehengelassene Alt-Instanz/
            // Alt-Log wuerde den Genesis-Install still "abgedeckt" lassen
            // (openraft vergleicht LogId term-erst — api.rs split_reset-
            // Doku). Ein 409 sagt: die Gruppe steht bereits in der
            // COMMITTETEN Config-Map — dieser Prepare laeuft mit veralteter
            // Sicht und WUERDE mit split-start+install eine lebende Gruppe
            // ueberschreiben (Clobber-Pfad, T14-Review C1). Deshalb ist 409
            // ein HARTER Abbruch (Precondition), kein Weitermarsch: der
            // Aufrufer faellt in den Rollback-Trichter, `started` ist noch
            // leer, die rechte Gruppe bleibt ungeaendert dienen. Sonstige
            // Reset-Fehler warnen best-effort (die Verifikation danach
            // faengt ein zu altes Genesis-Bild).
            let res = client
                .post(format!("http://{addr}/raft/{right_key}/split-reset"))
                .timeout(REQ_TIMEOUT)
                .send()
                .await;
            match &res {
                Ok(r) if r.status().as_u16() == 409 => {
                    return Err(SplitError::Precondition(format!(
                        "rechte gruppe {right_key} steht bereits in der committeten map — ship abgebrochen"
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

    /// TEIL B, ein Schritt (Modul-Doku): Witness -> re-gate -> Config-Commit ->
    /// Shape -> Fresh-Map-Wait -> Unquiesce -> Learner. Bei allen Fehlern VOR
    /// dem Map-Commit laeuft der Rollback-Trichter (Cluster bleibt bedienbar);
    /// schon die Adress-/Leader-Erkundung oeffnet vorab das Prepare-Gate
    /// (I2), damit keine Fehlerpfad-Kombination die Mutter TTL-lang sperrt;
    /// Divergence ist der einzige Fehler nach dem Commit — Map gespalten,
    /// Mutter geoeffnet, rechte Instanz bleibt (sie ist map-aktiv).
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
                // I2 (T14-Review): die Mutter ist aus dem Prepare noch GATED —
                // ein Fruhfehler darf sie nicht bis zur Gate-TTL verriegeln.
                // Die bereits Aufloesbaren werden geoeffnet (Rollback-Trichter-
                // Teil); ohne Leader sind Learner-/Reset-Raeumen nicht
                // moeglich — die Restspuren sind nachweislich unschaedlich.
                if !laddrs.is_empty() {
                    unquiesce_all(meta, &laddrs, &old_key).await;
                }
                return Err(SplitError::Commit(format!(
                    "mutter-replika {r} ohne adresse"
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
            // I2 wie oben: Fruhfehler entlaesst zuerst das Gate aller
            // bekannten Mutter-Adressen — der Fehlerweg endet bedienbar,
            // nicht TTL-abhaengig.
            Err(e) => {
                unquiesce_all(meta, &laddrs, &old_key).await;
                return Err(SplitError::Commit(format!("mutter-leader: {e}")));
            }
        };
        let learners: Vec<NodeId> = plan.right.replicas.to_vec();

        // (1) Witness: kein Replikat darf ueber dem Impfpunkt angewandt haben.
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
                "replika {}: applied {} > stable {} — gate war offen, re-prepare noetig",
                i, pts[i], plan.stable_applied
            )));
        }

        // (2) Re-gate mit frischer TTL: zwischen Zeugnis und Map-Wirklichkeit
        //     darf kein Ack durch eine abgelaufene Frist entkommen.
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

        // (3) Config-Commit (client_write ohne eigene Frist -> geklammert). Ein
        //     Timeout/Fehler kann einen dennoch committeten Eintrag verdecken:
        //     entschieden wird ueber die Shape der committeten Map.
        let cmd = ConfigCmd::SplitShard {
            old,
            split_key: split_key.clone(),
            right_replicas: plan.right.replicas,
        };
        let exec = tokio::time::timeout(EXECUTE_WAIT, config.execute(cmd)).await;

        // (4) Shape-Check mit kurzem Nachpollen (apply laeuft nach).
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
                // Map ist gespalten, aber anders als geplant (parallele
                // Aenderung): Unquiesce ist Pflicht, rechte Instanz bleibt.
                unquiesce_all(meta, &laddrs, &old_key).await;
                return Err(SplitError::Divergence(format!(
                    "committete map weicht vom plan ab (exec: {exec:?})"
                )));
            }
            let reason = match &exec {
                Err(_elapsed) => "execute-frist abgelaufen".to_string(),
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
                "config-commit fehlgeschlagen: {reason}"
            )));
        }

        // (5) Fresh-Map-Wait: jede Mutter-Adresse muss die verengte Range sehen,
        //     bevor Writes wieder fliessen (sonst koennte ein veralteter
        //     Mutter-Leader Rechts-Keys an die Mutter acken). Timeout: warn +
        //     oeffnen — 570-Fencing haelt, soweit der Knoten Verkehr annimmt.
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
                        "split-commit: {addr} sieht die neue map nicht binnen {FRESH_MAP_WAIT:?} — \
                         unreleased trotzdem geoeffnet (570-fencing traegt es)"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }

        // (6) Unquiesce auf allen linken Replikaten — geparkte Batches drainen
        //     in Order; Rechts-Key-Zeilen bleiben Residuen (Modul-Doku).
        unquiesce_all(meta, &laddrs, &old_key).await;

        // (7) Learner best-effort entfernen (Voter-Guard in der Route). Die
        //     Reihenfolge ist korrektursfrei: Learner-Nachzug fuellt nie die
        //     rechte Gruppe; der client_write laeuft hinter dem drain durch.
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
                tracing::warn!(
                    "split-commit: remove-learner {node}: {e} (rest unschaedlich, t15-gc)"
                );
            }
        }
        Ok(())
    }

    /// TEIL B-Einstieg: committet einen (aus split-prepare mitgebrachten) Plan.
    /// Witness-/Commit-Fehler sind nach Rollback RE-PREPARE-bar: der Plan wird
    /// neu erzeugt und erneut versucht — hoechstens `COMMIT_ATTEMPTS` mal
    /// (Modul-Doku TEIL B Schritt 1: danach ist die Mutter geoeffnet und der
    /// Lauf bricht mit `Err` ab, nie blind committet).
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
                "split-commit versuch {attempt}/{COMMIT_ATTEMPTS} fehlgeschlagen — re-prepare: {err}"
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
        unreachable!("die schleife endet mit rueckgabe im letzten versuch");
    }

    /// One-shot prepare + commit (Seam POST /v1/config/split; T16-CLI ruft
    /// dasselbe). Rueckgabe = der schliesslich wirksame Plan (nach Re-Prepare
    /// kann sich `stable_applied` verschoben haben).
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

/// Witness-Entscheidung (TEIL B Schritt 1, pur und unit-testbar): Some(Index)
/// wenn ein Replikat ueber dem Impfpunkt angewandt hat — das Gate war offen
/// und geackte (oder committede) Writes liegen jenseits der Genesis der
/// rechten Gruppe. `applied < stable` ist Straddle-Last (Watermark je Knoten,
/// T13-Gate-Doku) und KEIN Zeugenfehler.
pub fn witness_matches(applied: &[u64], stable: u64) -> Option<usize> {
    applied.iter().position(|a| *a > stable)
}

/// Passt die committete Map zum Plan (TEIL B Schritt 4)? Links pruefen die
/// Felder, die die Config-SM schreibt (T6 verengt ende und hebt epoch; die
/// Replikate bleiben die der Mutter). Rechts die volle Form (T6 rechnet es
/// aus Grenze + right_replicas neu aus — weicht es ab, zaehlt eine parallele
/// Map-Aenderung).
pub fn plan_matches(map: &ShardMap, plan: &SplitPlan) -> bool {
    let Some(l) = map.shards.get(&plan.left.id) else {
        return false;
    };
    let Some(r) = map.shards.get(&plan.right.id) else {
        return false;
    };
    l.end == plan.left.end && l.epoch == plan.left.epoch && *r == plan.right
}

/// Oeffnet die Gate auf allen gegebenen Adressen (idempotent; ein Fehler
/// warnt nur — die Gate-TTL (sm.rs) ist der Backstop: kein Write-Stau bleibt
/// laenger als die Frist stehen).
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

/// Fahrt das Gate zurueck und nimmt Teil-A-Spuren best-effort zurueck.
/// Reihenfolge: erst Gate auf (der Learner-Rueckzug ist ein client_write,
/// der durchlaufen muss), dann Learner entfernen, dann rechte Instanzen
/// stoppen. `reset_right` (T14) loescht zusaetzlich die redb-Spuren der
/// rechten Gruppe, damit ein Re-Prepare den Genesis-Install wieder auf eine
/// PRISTINE-Gruppe setzt (T13-Befund: ein Install <= lokal committet wird
/// ignoriert); die Reset-Route vergibt 409, falls die Gruppe in der
/// COMMITTETEN Config-Map steht (Guard gegen die Rolle, nicht gegen die
/// <=2-s-Watcher-Kopie — T14-Review C1: map-aktive Gruppen werden nie
/// gepurged; der Ship-Vorlauf bricht bei 409 hart ab statt weiterzulaufen).
/// Alle Fehlerpfade enden bedienbar.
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
                tracing::warn!("split-rollback: reset {addr}: {e} (orphan bleibt bei t15-gc)");
            }
        }
    }
}

/// Fuehrende Adresse der Gruppe: Stats-Sweep ueber die Replika-Adressen,
/// Muster aus T12 (`is_leader == true` am antwortenden Knoten). Auch fuer den
/// Member-Replace-Treiber (Task 15) und den Auto-Split-Planner (Task 16) —
/// daher oeffentlich (der Node-Runtime loest damit den Mutter-Leader fuer
/// die split-key-Abfrage auf).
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
                "kein fuehrender knoten fuer {gid:?} ueber {addrs:?}"
            )));
        }
        tokio::time::sleep(POLL_EVERY).await;
    }
}

/// Applied-Zeiger einer Gruppe an einer Adresse (`/raft/{key}/applied`, G1);
/// Unerreichbarkeit zaehlt als 0 — die Warteschlaufen laufen gegen die Frist.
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

    /// Task 14 (Witness, Schritt 1): NUR `applied > stable` Zeugenfehler —
    /// Straddle-Last (`applied < stable`, Watermark je Knoten) ist normal und
    /// darf nicht endlos re-preparen lassen.
    #[test]
    fn witness_zeigt_ueber_stable_und_nicht_straddle() {
        assert_eq!(witness_matches(&[7, 7, 7], 7), None);
        assert_eq!(
            witness_matches(&[5, 7, 6], 7),
            None,
            "straddle-last ist okay"
        );
        assert_eq!(
            witness_matches(&[7, 8, 7], 7),
            Some(1),
            "geacked ueber stable"
        );
        assert_eq!(witness_matches(&[9], 0), Some(0), "gate war offen ab 0");
        assert_eq!(
            witness_matches(&[], 4),
            None,
            "leere Menge: kein Zeuge widerlegt"
        );
    }

    /// Task 14 (Shape, Schritt 4): T6-Semantik — links Ende/epoch verengt,
    /// rechts volle Form aus Grenze + right_replicas. Abweichungen (parallele
    /// Map-Aenderung, fehlendes Kind) sind Divergenz, nicht Erfolg.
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
            "vor dem commit: kein match"
        );
        sm.apply(&ConfigCmd::SplitShard {
            old: old.id,
            split_key: b"m".to_vec(),
            right_replicas: plan.right.replicas,
        })
        .unwrap();
        assert!(plan_matches(&sm.shard_map(), &plan), "commit-form == plan");
        // Parallele Aenderung: Epoch der Mutter weiter — Form passt nicht.
        sm.shards.get_mut(&old.id).unwrap().epoch = 5;
        assert!(
            !plan_matches(&sm.shard_map(), &plan),
            "divergenz zeigt sich im shape"
        );
    }

    /// T14-Review I2 (Regression): Fruhfehler der Commit-Erkundung darf die
    /// Mutter nicht bis zur Gate-TTL verriegeln — der Unquiesce-Teil des
    /// Rollback-Trichters laeuft auf dem Pfad „Replik ohne Adresse".
    /// Aufbau: echte, GATEDe Ein-Knoten-Gruppe hinter einem leader_router;
    /// der Plan nennt zusaetzlich ein Replikat, das im Mitglieder-Register
    /// fehlt -> commit_once bricht an der Adressaufloesung ab, die erreichbare
    /// Adresse muss das Gate sofort geoeffnet haben.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_fruhfehler_oefnet_gate_sofort() {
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
        // Eigene Gruppe mit Lauf-Adresse starten (Map + members auf den
        // spaeteren Listener-Port).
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

        // Prepare-Gate simulieren: echte Gruppe gated, applied steht still.
        let handle = meta.handle(GroupId(4242)).await.unwrap();
        handle.sm.gate().quiesce(0);
        assert!(handle.sm.gate().is_gated());

        // Plan mit einem Replikat OHNE Register-Eintrag: commit_once failt an
        // der Adressaufloesung (I2-Pfad) — die erreichbare Adresse muss das
        // Gate geoeffnet haben, bevor der Fehler zurueckkommt.
        let ghost = nid(77);
        let mut bad = shard.clone();
        bad.replicas = [me, ghost, ghost];
        bad.end = b"m".to_vec(); // split_key streng in der (echten) Mutter-Range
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
        // Fruhfehler-Klasse: commit_once meldet Commit (I2-Pfad), der Re-Prepare
        // des Loops desselben Plans meldet Precondition — beide sind Fruh-
        // Fehlerpfade, die das Gate NICHT verriegeln duerfen. Ein Success oder
        // eine andere Kategorie waere ein Regress.
        assert!(
            matches!(
                err,
                Err(SplitError::Commit(_) | SplitError::Precondition(_))
            ),
            "ghost-replika: frueher Fehler erwartet, bekam {err:?}"
        );
        // Nur der Retry-Pfad (3 Versuche) durchlaufen; Gate ist offen.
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
            "gate SOFORT entlassen (I2), nicht TTL-variant"
        );
        // Schreibfaehigkeit bewiesen: client_write der Ein-Knoten-Gruppe geht
        // durch (waere das Gate zu, wuerde das hier haengen).
        handle
            .raft
            .client_write(crate::MetaCmd::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            })
            .await
            .expect("writes fliessen nach fruehfehler");
        // Der ConfigRole-Kern (nur fuer den Map-Guard der Routes montiert)
        // bleibt bis Prozessende stehen — shutdown verbraucht self aus dem Arc.
        meta.shutdown().await;
    }
}
