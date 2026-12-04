//! Task 15 — Member-Replace: ein defektes Replikat eines Shards gegen einen
//! neuen Knoten tauschen, OHNE die Range anzufassen. Der Treiber laeuft auf dem
//! Config-Leader und orchestriert ueber die bestehenden G1-Seams (Muster aus
//! split.rs): Learner an der GRUPPE (nicht der Config) anhaengen → Catch-up
//! abwarten → `change_membership` (Voters tauschen) → erst DANN die committete
//! Map aktualisieren.
//!
//! ## Reihenfolge und warum sie es beweist
//!
//! 1. `add_learner(new)` an der Gruppe (am Gruppen-Leader): der neue Knoten
//!    faengt an nachzuziehen. Ein Learner muss dafuer NICHT erreichbar sein
//!    (T13-Befund: `add_learner` committet einen Membership-Eintrag, die
//!    Replikation laeuft danach).
//! 2. Catch-up warten: `applied(new) >= applied(Leader)` — geklammert. Scheitert
//!    es, bricht der Treiber mit `Busy` ab und laesst das ALTE Replikat stehen
//!    (kein Map-Eintrag, keine Membership-Aenderung). Der Learner-Rest ist
//!    unschaedlich (Nachzug) und faellt dem Stuck-Learner-GC (group_gc.rs).
//! 3. `change_membership(ReplaceAllVoters(übrige + new), retain=false)` am
//!    Gruppen-Leader: hebt den Learner auf Voter-Stufe und wirft den toten Knoten
//!    aus der Voter-Config. Dieser client_write ist ein normaler Eintrag —
//!    committet von der MEHRHEIT DER AKTUELLEN Config (der noch lebenden Altknoten),
//!    das tote Replikat muss dafuer NICHT antworten (openrafts
//!    `change_membership` schluesselt Commit an der Live-Mehrheit, nicht am
//!    Entfernten; Ledger/Report verifiziert gegen Quelle 0.10.2).
//! 4. `ConfigCmd::UpdateShardReplicas` committen — zuletzt: die Map nennt den
//!    neuen Knoten erst, nachdem er Voter IST. Haette die Map ihn frueher
//!    genannt, waere ein noch nicht nachgezogenes Replikat als vollgueltig
//!    ausgewiesen (all-applied-Ack wuerde ihn einbeziehen und fehlschlagen).
//!    Ein Catch-up-Punkt ist per all-applied-Ack bereits auf allen ueberlebenden
//!    Replikaten angewandt, bevor ueberhaupt umgeroutet wird.
//!
//! ## Crash-Fenster (i): Membership committet, Map-Commit verloren
//!
//! Stirbt der Treiber nach Schritt (3), aber bevor `UpdateShardReplicas`
//! committet ist, widersprechen sich die beiden Ebenen: die Gruppe hat bereits
//! die neue Mitgliedschaft (`{A,B,new}`), die committete Map nennt aber noch das
//! alte Set (`{A,B,alt}` — der Tote als Replikat). Folge: jeder all-applied-Ack
//! pollt die Map-Replikate, trifft den entfernten (`wait_all_applied` haelt ihn
//! fuer ein Replikat) und kann nie `applied >= target` beweisen → JEDE
//! Schreibung antwortet 503, bis ein Manuell den Map-Commit nachholt. Kein
//! automatischer Reconcile-Loop in Plan 2 — bewusst NICHT gebaut (eine
//! Map-Schreib-Route ohne Leader-Konsens waere ein Riss in der
//! Config-Autoritaet).
//!
//! **Recovery = der Replace-Rerun, und er ist idempotent.** Der Treiber liest
//! die aktuelle (richtige) Gruppen-Memberschaft erneut und setzt die Map auf das
//! neue Set — die Gruppen-Memberschaft-Aenderung laeuft dabei ins Leere:
//! `add_learner` auf einen bereits vorhandenen Voter/Learner ist ein
//! wohlgeformter Re-Add ohne Rollenwechsel (T13-Befund; `ChangeMembers::AddNodes`
//! „WON'T replace existing node“, change_members.rs:63-66,262), und
//! `change_membership(ReplaceAllVoters(selbes Set))` committet einen
//! Membership-Eintrag, der den Zustand unveraendert laesst
//! (change_members.rs:58-59 — das Ziel ist genau die eine Voter-Menge). Danach
//! wirkt `UpdateShardReplicas` und der Ack-Loop hoert auf, den Toten zu befragen.
//! Fuer Operator/T18-Runbook: **replace-member erneut aufrufen** — das ist der
//! komplette Wiederherstellungspfad.
//!
//! Das TOTE Replikat: seine Zeilen sind fuer den Replace egal — der neue Knoten
//! zieht aus der Gruppe nach, nicht von dem Toten. Der Orphan-GC tilgt sie aber
//! NICHT, solange die Gruppe LEBT (in der committeten Map ist): der per-Node
//! Waisen-Scan ueberspringt jede Gruppe, die die Map nennt (kein False-Positive
//! gegen Inhaber-Knoten), und der Mutter-Residuen-Pfad laeuft nur auf
//! Replikats-Knoten (`replicas.contains(self)`) — der Entfernte ist keins mehr.
//! Seine LogStore-/SM-Zeilen einer LEBENDEN Gruppe bleiben damit in Plan 2
//! liegen und haben KEINEN Zurueckforderer (Ledger: Residual-Klasse 4). Die
//! Zeilen sind unschaedlich (der Knoten ist kein Voter, bedient keine Reads),
//! aber physisch vorhanden. Plan 3 (Objekt-Ebene) erbt sie als eigene
//! Aueraeum-Klasse. Kehrt der Knoten zurueck und hostet eine Gruppe, die die Map
//! GAR nicht mehr nennt (z. B. nach Drop/gescheiterter-Range-Aenderung),
//! uebernimmt der per-Node Orphan-GC.

use std::collections::BTreeSet;
use std::time::Duration;

use nodaric_config::{ConfigCmd, ConfigError, ConfigRole};
use nodaric_raftbase::{GroupId, NodeId};
use serde_json::json;

use crate::meta_group_key;
use crate::service::MetaService;
use crate::split::{applied_of, find_leader};

/// Klammer um den Catch-up-Wart: der Learner muss die Leader-Applied-Spitze
/// erreichen. Deutlich ueber einem normalen Nachzug lokaler Knoten, unter der
/// Admin-Rueckfrage; Timeout => 503, altes Replikat bleibt.
pub const CATCHUP_TIMEOUT: Duration = Duration::from_secs(20);
/// Poll-Intervall im Catch-up-Wart.
const CATCHUP_POLL: Duration = Duration::from_millis(100);
/// Klammer um den Config-`client_write` (wie split.rs EXECUTE_WAIT).
const EXECUTE_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum ReplaceError {
    #[error("vorbedingung: {0}")]
    Precondition(String),
    #[error("leader-erkundung: {0}")]
    Leader(String),
    #[error("learner: {0}")]
    Learner(String),
    /// Catch-up kam nicht durch — altes Replikat bleibt im Dienst, nichts
    /// geaendert. Die Route antwortet 503 (Admin wiederholt spaeter).
    #[error("catch-up: {0}")]
    Busy(String),
    #[error("membership: {0}")]
    Membership(String),
    #[error("config-commit: {0}")]
    Commit(String),
}

/// Der Replace-Treiber; zustandlos wie `SplitDriver`.
pub struct ReplaceDriver;

impl ReplaceDriver {
    /// Tauscht `old` gegen `new` in der Replikat-Menge von `group`. `new` muss
    /// bereits Config-Mitglied sein (Adresse im Register), sonst laesst sich
    /// nicht anhaengen — `Precondition`. Rueckgabe = das wirksame neue
    /// Replikate-Set.
    pub async fn run(
        meta: &MetaService,
        config: &ConfigRole,
        group: GroupId,
        old: NodeId,
        new: NodeId,
    ) -> Result<[NodeId; 3], ReplaceError> {
        // (0) Map-Grundlagen (authoritativ ueber die Rolle, wie der GC).
        let map = config.local_shard_map().await;
        let shard = map.shards.get(&group).ok_or_else(|| {
            ReplaceError::Precondition(format!("shard {group:?} fehlt in der map"))
        })?;
        if !shard.replicas.contains(&old) {
            return Err(ReplaceError::Precondition(format!(
                "knoten {old} ist kein replikat von shard {:?}",
                group.0
            )));
        }
        if shard.replicas.contains(&new) {
            return Err(ReplaceError::Precondition(format!(
                "knoten {new} ist bereits replikat"
            )));
        }
        let new_addr = meta
            .member_addr(new)
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                ReplaceError::Precondition(format!("neuer knoten {new} ohne adresse"))
            })?;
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

        // Das neue Replikate-Set: `old` durch `new` ersetzt, Reihenfolge
        // stabil (der Array ist die Map-Wahrheit nach Commit).
        let mut replicas = shard.replicas;
        for slot in replicas.iter_mut() {
            if *slot == old {
                *slot = new;
            }
        }

        // (0.5) Neue Instanz auf dem Zieldatenhalter HOCHZIEHEN, bevor der
        //       Learner anhaengt: der Leader muss an eine laufende Gruppe
        //       replizieren koennen (sonst landing 404, kein Nachzug). Der
        //       Split-Start zieht ohne initialize hoch — die Genesis kommt aus
        //       der Learner-Replikation (Log + ggf. Snapshot des Leaders).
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

        // (1) Learner an der Gruppe anhaengen (am Gruppen-Leader).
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

        // (2) Catch-up: applied(new) >= applied(Leader), bounded. Der Leader-
        //     Zeiger wird je Runde neu gelesen (mitlaufende Schreiblast).
        let deadline = tokio::time::Instant::now() + CATCHUP_TIMEOUT;
        loop {
            let leader_applied = applied_of(client, &leader_addr, &gkey).await;
            let new_applied = applied_of(client, &new_addr, &gkey).await;
            if new_applied >= leader_applied {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                // Abbruch: altes Replikat bleibt im Dienst. Learner zurueckziehen
                // (Voter-Guard, best-effort) und die neue Instanz stoppen, damit
                // kein vorgemerkter Waise haengen bleibt — kein Map-Commit, keine
                // Membership-Aenderung.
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
                    "neuer knoten {new} hinkt nach: applied {new_applied} < {leader_applied}"
                )));
            }
            tokio::time::sleep(CATCHUP_POLL).await;
        }

        // (3) change_membership: Voters = (alt - old) + new,retain=false wirft
        //     den toten Knoten ganz aus der Mitgliedschaft. Committet von der
        //     Live-Mehrheit, ohne den Toten zu erreichen.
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

        // (4) ZUERST Membership, DANN Map — die Map darf den neuen Knoten erst
        //     nennen, wenn er Voter und nachgezogen ist.
        let exec = tokio::time::timeout(
            EXECUTE_WAIT,
            config.execute(ConfigCmd::UpdateShardReplicas { group, replicas }),
        )
        .await
        .map_err(|_| ReplaceError::Commit("config-write frist abgelaufen".into()))?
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

    /// Reines Map-Mapping des neuen Sets (alt → neu ersetzt, Rest bleibt):
    /// die Invariante, die der Treiber committet.
    #[test]
    fn replace_neues_set_ersetzt_nur_alt() {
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
        // Uebrige unveraendert.
        assert_eq!(replicas[0], nid(1));
        assert_eq!(replicas[1], nid(2));
    }

    /// Config-SM-Regel nachgezeichnet: UpdateShardReplicas braucht drei
    /// verschiedene, bekannte Mitglieder. Ein Shard ueber ein unbekanntes Set
    /// wird abgelehnt (die Treiber-Vorbedingung, die den Config-Leader schuetzt).
    #[test]
    fn replace_config_sm_min_drei_verschieden() {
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
        // Dup -> abgelehnt.
        assert!(sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: group_id_for_range(b""),
                replicas: [nid(1), nid(1), nid(2)],
            })
            .is_err());
        // Unbekanntes Mitglied -> abgelehnt.
        assert!(sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: group_id_for_range(b""),
                replicas: [nid(1), nid(2), nid(9)],
            })
            .is_err());
    }
}
