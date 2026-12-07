//! Konfigurations-Gruppe: die verbindliche Sicht auf Cluster-Mitglieder und
//! Shard-Grenzen. Eine eigene OpenRaft-Gruppe (3 Replikate), damit Join und
//! Shard-Zuschnitt erst nach Commit sichtbar sind — nicht über Gossip.
//!
//! Plan 2 stellt die Gruppe auf den echten Stapel um: 16-Byte-`NodeId` und
//! `NodeInfo` aus `nodaric-raftbase`, persistenter `LogStore` (redb-Datei
//! `<store_dir>/config.redb`), HTTP-Transport (`HttpFactory`, Gruppen-Key
//! `"config"`) und die Bring-up-Regel aus Spec §4: die ersten drei Nodes sind
//! Mitglieder, der Bootstrapper (niedrigste Node-ID) ruft `initialize()`
//! genau einmal, wenn die Gruppe uninitialisiert ist.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::stream::TryStreamExt;
use nodaric_raftbase::{
    authenticated_client, group_id_for_range, raft_router, HttpFactory, LogStore, RaftHttpState,
    RaftInstance, SnapshotBytes,
};
use nodaric_s3::S3User;
use nodaric_store::{group_key, Store, SM_TABLE};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::errors::ClientWriteError;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{Config, OptionalSend, Raft, ServerState, StoredMembership};
use serde::{Deserialize, Serialize};

// Identitäten kommen jetzt aus raftbase (16 Byte, nicht mehr u64).
pub use nodaric_raftbase::{GroupId, NodeId, NodeInfo};

pub mod planner;

openraft::declare_raft_types!(
    pub TypeConfig:
        NodeId = NodeId,
        Node = NodeInfo,
        D = ConfigCmd,
        R = ConfigResponse,
);

/// Stable Gruppen-ID der Config-Gruppe in den geteilten redb-Tabellen: gleiches
/// BLAKE3-Schema wie die Shard-Gruppen, Eingang hier ist der Gruppenname (die
/// Config-Gruppe ist kein Range-Shard).
pub fn config_group() -> GroupId {
    static GROUP: LazyLock<GroupId> = LazyLock::new(|| group_id_for_range(b"config"));
    *GROUP
}

/// Pfad der Config-Redb innerhalb des Store-Verzeichnisses.
pub fn config_store_path(store_dir: &Path) -> std::path::PathBuf {
    store_dir.join("config.redb")
}

/// Gruppen-Key der Config-Gruppe auf dem HTTP-Transport.
pub const HTTP_GROUP: &str = "config";

/// Ein beitretender Node, über die Gruppe committet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerWire {
    /// 32 Hex-Zeichen (nodaric_core::identity::NodeId)
    pub node_id: String,
    pub public_key: String,
    pub addr: String,
    pub metadata_weight: u16,
    pub data_weight: u16,
    pub generation: u64,
}

/// Range-Eintrag der Shard-Map (Spec §5): halboffen `[start, end)`; ein leeres
/// `end` bedeutet unbounded (Keyspace-Ende), damit der initiale Ganz-Keypace-
/// Shard `{start: [], end: []}` darstellbar ist. `id` ist die Gruppe der
/// Range-START-Grenze (`group_id_for_range`); `epoch` steigt mit jedem Split
/// dieser Range (Fencing, Spec §5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardWire {
    pub id: GroupId,
    pub start: Vec<u8>,
    /// Exklusive obere Grenze; leer = unbounded.
    pub end: Vec<u8>,
    pub replicas: [NodeId; 3],
    pub epoch: u64,
}

impl ShardWire {
    /// Liegt `key` in dieser Range ([start, end), leeres end = unbounded)?
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && (self.end.is_empty() || key < self.end.as_slice())
    }

    /// Überlappen sich zwei halboffene Ranges? Leeres `end` zählt als +∞;
    /// blosses Grenzberühren ([a,m) und [m,z)) ist kein Überlapp.
    fn overlaps(&self, other: &ShardWire) -> bool {
        (other.end.is_empty() || self.start.as_slice() < other.end.as_slice())
            && (self.end.is_empty() || other.start.as_slice() < self.end.as_slice())
    }
}

/// Default-Replikationsfaktor pro Bucket (design.md:164/173: Default 3,
/// Minimum 3; r=2 lehnt design.md:282 ab).
pub const DEFAULT_BUCKET_FACTOR: u16 = 3;

fn default_bucket_factor() -> u16 {
    DEFAULT_BUCKET_FACTOR
}

/// Eintrag im Bucket-Register (Spec §7). Die Leere-Regel für Delete (S3: 409
/// bei nicht leerem Bucket) kann DIESE State-Machine nicht prüfen — die
/// Emptiness lebt in der META-Gruppe (anderes Keyspace-Gebiet). Ruling
/// Task 9: die Config-Seite bleibt bewusst lenzend (`RemoveBucket` kennt
/// keine Objekte); das 409-not_empty-Mapping liegt in Task 10 auf der S3-
/// Ebene (DeleteBucket fragt das Objektregister der Meta-Shards).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketInfo {
    pub owner: String,
    pub created_at: u64,
    /// Replikationsfaktor pro Bucket (Plan 3, Task 9). `serde(default = 3)`:
    /// ältere persistierte Zustände, Snapshots und Marker-Zeilen ohne das
    /// Feld bleiben lesbar.
    #[serde(default = "default_bucket_factor")]
    pub factor: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ConfigCmd {
    #[error("Join({node_id})", node_id = .0.node_id)]
    Join(PeerWire),
    #[error("Remove({node_id})")]
    Remove { node_id: String },
    #[error("AddShard({})", shard.id.0)]
    AddShard { shard: ShardWire },
    #[error("SplitShard({})", old.0)]
    SplitShard {
        old: GroupId,
        split_key: Vec<u8>,
        right_replicas: [NodeId; 3],
    },
    #[error("DropShard({})", id.0)]
    DropShard { id: GroupId },
    #[error("UpdateShardReplicas({})", group.0)]
    UpdateShardReplicas {
        group: GroupId,
        replicas: [NodeId; 3],
    },
    #[error("AddBucket({name})")]
    AddBucket {
        name: String,
        owner: String,
        created_at: u64,
    },
    /// Bucket mit explizitem Replikationsfaktor (Plan 3, Task 9). Bewusst
    /// EIGENE Variante statt eines Feldes am alten `AddBucket`: der
    /// serde_json-LogStore repliziert alte Log-Einträge weiter, die ein
    /// zusaetzliches Feld am alten Variant nicht kennen — deren
    /// Deserialisierung würde dann scheitern. Apply von `AddBucket`
    /// defaultt auf 3.
    #[error("AddBucketWithFactor({name}, factor={factor})")]
    AddBucketWithFactor {
        name: String,
        owner: String,
        created_at: u64,
        factor: u16,
    },
    /// Replikationsfaktor eines bestehenden Buckets aendern (Plan 3, Task 9):
    /// unbekanntes Bucket oder ungueltiger Faktor -> Ablehnung.
    #[error("SetBucketFactor({name}, factor={factor})")]
    SetBucketFactor { name: String, factor: u16 },
    #[error("RemoveBucket({name})")]
    RemoveBucket { name: String },
    /// S3-Benutzer (Plan 3, Task 8): `removed=false` legt den Benutzer an
    /// (Duplikat -> Ablehnung), `removed=true` loescht ihn (fehlt ->
    /// Ablehnung). Das Secret ist ein Klartext-Feld der Config-SM
    /// (Vertrauensdomaene wie raft-secret); Display/Logs zeigen NIE das
    /// Secret (Ledger-Regel). Charset-Regel (Plan 5, Task 9): angelegte
    /// Keys muessen ASCII-alphanumerisch sein (`a-z A-Z 0-9`) — ein `/`
    /// wuerde den Credential-Scope der SigV4-Verifizierung aufteilen und
    /// den Key nie authentifizierbar machen. Geloescht wird OHNE
    /// Charset-Pruefung: Alt-Keys (z. B. mit `/`) bleiben so loeschbar
    /// (Rotations-Pfad: loeschen + neu anlegen).
    #[error("S3User({access_key}, removed={removed})")]
    S3User {
        access_key: String,
        secret: String,
        removed: bool,
    },
    /// Admin-Token der UI (Plan 4, Task 1): `revoked=false` legt den Token an
    /// bzw. aktualisiert ihn (Insert/Update ueber die id), `revoked=true`
    /// revoked einen bestehenden Token. Persistiert wird NUR der keyed
    /// BLAKE3-Hash (siehe [`admin_token_hash`]); der Klartext existiert nur
    /// einmalig im CLI-Output. Display/Logs zeigen nie das Hash-Material —
    /// nur die id (Anti-Ziel-Regel).
    #[error("AdminToken({id}, revoked={revoked})")]
    AdminToken {
        id: String,
        token_hash: String,
        created_at_ms: u64,
        revoked: bool,
    },
    /// Bucket-Owner wechseln (Plan 4, Task 4: UI-PATCH owner). Unbekanntes
    /// Bucket -> `not_found`; leerer owner -> `invalid_owner`.
    #[error("SetBucketOwner({name}, owner={owner})")]
    SetBucketOwner { name: String, owner: String },
}

/// Eintrag im Admin-Token-Register (Plan 4, Task 1). Der Klartext-Tokens
/// existiert nirgends — persistiert ist nur der keyed BLAKE3-Hash (siehe
/// [`admin_token_hash`]). `revoked` tötet UI-Sessions sofort: die Middleware
/// prüft den Status bei jedem Request gegen diese Sicht.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminTokenRecord {
    /// keyed BLAKE3-Hash des Tokens als Hex (64 Zeichen); nie der Klartext.
    pub token_hash: String,
    pub created_at_ms: u64,
    pub revoked: bool,
}

/// Hash-Ableitung fuer Admin-Tokens (Plan 4, Task 1 — Vertrags-Pin):
/// `blake3::keyed_hash` mit der Token-id als Key und dem Klartext-Token als
/// Input, Ausgabe als Hex (64 Zeichen, klein). `keyed_hash` verlangt einen
/// Fix-Key von 32 Bytes: die id-Bytes werden auf 32 Byte mit Nullen
/// aufgefuellt (echte ids sind 16-Zeichen-Hex aus Task 2 — keine Kuerzung).
/// Das Keying macht jeden Hash id-spezifisch: der Login vergleicht pro
/// token_id, ein Hash ueber einer id laesst sich nicht gegen eine andere id
/// pruefen.
pub fn admin_token_hash(id: &str, token: &str) -> String {
    let mut key = [0u8; 32];
    let n = id.len().min(key.len());
    key[..n].copy_from_slice(&id.as_bytes()[..n]);
    blake3::keyed_hash(&key, token.as_bytes())
        .to_hex()
        .to_string()
}

/// Stabile Apply-Codes (Plan 3, Task 9) — Maschinen-Vertrag fuer HTTP/CLI:
/// der Reason-String bleibt fuer Menschen, der Code ist das Mapping.
/// Festlegung: Aenderungen nur mit Doku hier + Ledger-Notiz.
pub mod code {
    /// Angewandt (Anlage/Aenderung).
    pub const OK: &str = "ok";
    /// Geloescht (RemoveBucket/DropShard/S3User-Loeschung).
    pub const REMOVED_OK: &str = "removed_ok";
    /// Existiert bereits (Duplikat-Bucket/-Shard/-Benutzer). HTTP: 409.
    pub const ALREADY_EXISTS: &str = "already_exists";
    /// Eintrag fehlt (Loeschen/Drop/Update eines unbekannten Eintrags).
    /// HTTP: 404 (Ledger T6->T9: DropShard/fehlt -> 404).
    pub const NOT_FOUND: &str = "not_found";
    /// Bucket-Faktor < 3 oder > Anzahl Daten-Gewichts-Mitglieder. HTTP: 400.
    pub const INVALID_FACTOR: &str = "invalid_factor";
    /// Bucket-Owner leer (SetBucketOwner). HTTP: 400.
    pub const INVALID_OWNER: &str = "invalid_owner";
    /// Shard-Range-Ueberlapp (AddShard). HTTP: 400.
    pub const OVERLAP: &str = "overlap";
    /// Split-Kollision auf der rechten ID — Alarm-Pfad (Ledger T6->T9).
    pub const COLLISION_ALARM: &str = "collision_alarm";
    /// Replikat ist kein Mitglied (Member-Replace).
    pub const MISSING_MEMBER: &str = "missing_member";
    /// Replikat-Set ungueltig (nicht drei verschiedene Knoten).
    pub const INVALID_REPLICAS: &str = "invalid_replicas";
    /// split_key liegt nicht streng innerhalb der Mutter-Range.
    pub const INVALID_SPLIT_KEY: &str = "invalid_split_key";
    /// Allgemeiner Eingabefehler (z. B. S3User ohne access_key/secret).
    /// HTTP: 400.
    pub const INVALID: &str = "invalid";
}

/// Stabiler Code fuer eine ERFOLGREICHE Apply: Loesch-Kommandos tragen
/// `removed_ok`, alles andere `ok`.
pub fn success_code(cmd: &ConfigCmd) -> &'static str {
    match cmd {
        ConfigCmd::RemoveBucket { .. } | ConfigCmd::DropShard { .. } => code::REMOVED_OK,
        ConfigCmd::S3User { removed: true, .. } => code::REMOVED_OK,
        _ => code::OK,
    }
}

/// Mappt eine Apply-Ablehnung auf den stabilen Code. Die Reason-Strings
/// werden in diesem Crate gebaut (gleiche Datei), das Matching ist damit ein
/// interner Vertrag — jede Zuordnung ist in `code_field_stable` gepinnt.
pub fn rejection_code(cmd: &ConfigCmd, reason: &str) -> &'static str {
    match cmd {
        ConfigCmd::AddShard { .. } => {
            if reason.contains("overlap") {
                code::OVERLAP
            } else {
                code::ALREADY_EXISTS
            }
        }
        ConfigCmd::SplitShard { .. } => {
            if reason.contains("existiert bereits") {
                // Ledger T6->T9: rechte Split-ID kollidiert -> Alarm.
                code::COLLISION_ALARM
            } else if reason.contains("fehlt") {
                code::NOT_FOUND
            } else {
                code::INVALID_SPLIT_KEY
            }
        }
        ConfigCmd::DropShard { .. } => code::NOT_FOUND,
        ConfigCmd::UpdateShardReplicas { .. } => {
            if reason.contains("fehlt") {
                code::NOT_FOUND
            } else if reason.contains("Mitglied") {
                code::MISSING_MEMBER
            } else {
                code::INVALID_REPLICAS
            }
        }
        ConfigCmd::AddBucket { .. } | ConfigCmd::AddBucketWithFactor { .. } => {
            if reason.contains("existiert bereits") {
                code::ALREADY_EXISTS
            } else if reason.contains("factor") {
                code::INVALID_FACTOR
            } else {
                code::INVALID
            }
        }
        ConfigCmd::SetBucketFactor { .. } => {
            if reason.contains("fehlt") {
                code::NOT_FOUND
            } else {
                code::INVALID_FACTOR
            }
        }
        ConfigCmd::AdminToken { .. } => {
            if reason.contains("fehlt") || reason.contains("bereits revoked") {
                // Unbekannte id UND bereits revoked: fuer den Client gibt es
                // unter dieser id keinen revocierbaren Token -> 404 (der
                // Revoke-Vertrag kennt nur 204 und 404).
                code::NOT_FOUND
            } else {
                code::INVALID
            }
        }
        ConfigCmd::SetBucketOwner { .. } => {
            if reason.contains("fehlt") {
                code::NOT_FOUND
            } else {
                code::INVALID_OWNER
            }
        }
        ConfigCmd::RemoveBucket { .. } => code::NOT_FOUND,
        ConfigCmd::S3User { .. } => {
            if reason.contains("existiert bereits") {
                code::ALREADY_EXISTS
            } else if reason.contains("fehlt") {
                code::NOT_FOUND
            } else {
                code::INVALID
            }
        }
        // Join/Remove lehnt nie ab — der Pfad ist defensiv.
        ConfigCmd::Join(_) | ConfigCmd::Remove { .. } => code::OK,
    }
}

/// Antwort auf jeden client_write: `ok=false` bei abgelehnter Apply (z. B.
/// Range-Overlap, Bucket-Duplikat) mit Grund — der Eintrag wurde NICHT
/// geändert, aber committet (Raft-Log behält das Kommando; Ablehnung ist ein
/// legitimer, wiederholbarer Zustand, kein Fehler des Konsenses).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigResponse {
    pub ok: bool,
    pub reason: Option<String>,
    /// Stabiler Maschinen-Code (Modul [`code`], Plan 3 Task 9).
    /// `serde(default)`: ältere serialisierte Antworten ohne das Feld bleiben
    /// lesbar.
    #[serde(default)]
    pub code: Option<String>,
}

impl ConfigResponse {
    fn applied(code: &'static str) -> Self {
        Self {
            ok: true,
            reason: None,
            code: Some(code.to_string()),
        }
    }

    fn rejected(reason: String, code: &'static str) -> Self {
        Self {
            ok: false,
            reason: Some(reason),
            code: Some(code.to_string()),
        }
    }
}

impl fmt::Display for ConfigResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.ok {
            write!(f, "ok")
        } else {
            write!(f, "abgelehnt: {}", self.reason.as_deref().unwrap_or("?"))
        }
    }
}

/// Verbindliche Mitglieder-, Shard- und Bucket-Sicht (read-only Projektion
/// des SM-Zustands).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    pub members: BTreeMap<String, PeerWire>,
    /// Shard-ID -> Range-Eintrag. Nach GroupId (Hash) sortiert, NICHT nach
    /// Keyspace — Range-Lookups linearen Uberlauf nutzen (Map-Groesse ist
    /// klein: Splits, keine Per-Key-Eintraege).
    #[serde(default)]
    pub shards: BTreeMap<GroupId, ShardWire>,
    #[serde(default)]
    pub buckets: BTreeMap<String, BucketInfo>,
}

impl ShardMap {
    /// Owner-Shard eines Keys: halboffen [start, end), leeres end = unbounded.
    pub fn shard_for(&self, key: &[u8]) -> Option<&ShardWire> {
        self.shards.values().find(|s| s.contains(key))
    }

    /// Alle Shards, deren Range den Bereich [start, end) echt schneidet
    /// (leeres `end` = +∞; blosses Beruehren wie bei `overlaps` Keiner) —
    /// Praefix-Listing (Task 10) ueber die Shard-Grenzen hinweg.
    pub fn shards_intersecting(&self, start: &[u8], end: Option<&[u8]>) -> Vec<&ShardWire> {
        self.shards
            .values()
            .filter(|s| {
                end.is_none_or(|e| s.start.as_slice() < e)
                    && (s.end.is_empty() || start < s.end.as_slice())
            })
            .collect()
    }

    pub fn contains_bucket(&self, name: &str) -> bool {
        self.buckets.contains_key(name)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("kein Leader erreichbar")]
    NoLeader,
    #[error("Schreibvorgang/Lesung nur am Leader — weiterleiten an {0:?}")]
    ForwardToLeader(Option<NodeId>),
    #[error("Schreibvorgang fehlgeschlagen: {0}")]
    Write(String),
    #[error("Speicherfehler: {0}")]
    Storage(String),
}

impl From<io::Error> for ConfigError {
    fn from(e: io::Error) -> Self {
        ConfigError::Storage(e.to_string())
    }
}

fn storage_err<E: fmt::Display>(e: E) -> ConfigError {
    ConfigError::Storage(e.to_string())
}

// ---------------------------------------------------------------------------
// State Machine (persistiert den angewandten Zustand in der redb-Datei)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMachineData {
    pub members: BTreeMap<String, PeerWire>,
    #[serde(default)]
    pub shards: BTreeMap<GroupId, ShardWire>,
    #[serde(default)]
    pub buckets: BTreeMap<String, BucketInfo>,
    /// S3-Benutzer nach Access Key (Plan 3, Task 8). `serde(default)`:
    /// aeltere persistierte/Snapshot-Zustaende ohne das Feld bleiben lesbar.
    #[serde(default)]
    pub s3_users: BTreeMap<String, S3User>,
    /// Admin-Tokens nach Token-id (Plan 4, Task 1). `serde(default)`:
    /// aeltere persistierte/Snapshot-Zustaende ohne das Feld bleiben lesbar.
    #[serde(default)]
    pub admin_tokens: BTreeMap<String, AdminTokenRecord>,
}

impl StateMachineData {
    /// Mitglieder mit Daten-Gewicht > 0 — Obergrenze fuer den Bucket-Faktor
    /// (design.md:173). Quelle der Wahrheit ist das COMMITTETE
    /// Mitgliederregister dieser State-Machine (T14-Lehre: nicht die
    /// <= 2 s alte Watcher-Kopie).
    fn data_members(&self) -> usize {
        self.members.values().filter(|p| p.data_weight > 0).count()
    }

    /// Faktor-Validierung (Spec): >= 3 (r=2 bietet keinen Ausfallschutz)
    /// und <= Anzahl Mitglieder mit data_weight > 0.
    fn check_factor(&self, factor: u16) -> Result<(), String> {
        if factor < DEFAULT_BUCKET_FACTOR {
            return Err(format!(
                "factor muss mindestens {DEFAULT_BUCKET_FACTOR} sein"
            ));
        }
        let data_members = self.data_members();
        if (factor as usize) > data_members {
            return Err(format!(
                "factor {factor} groesser als die {data_members} Daten-Mitglieder"
            ));
        }
        Ok(())
    }

    /// Apply eines Normal-Kommandos; `Err(Grund)` = bewusste Abweisung ohne
    /// Zustandsaenderung (Ueberlapp-Schutz, Duplikat-/Unbekannt-Faelle).
    pub fn apply(&mut self, cmd: &ConfigCmd) -> Result<(), String> {
        match cmd {
            ConfigCmd::Join(peer) => {
                self.members.insert(peer.node_id.clone(), peer.clone());
                Ok(())
            }
            ConfigCmd::Remove { node_id } => {
                self.members.remove(node_id);
                Ok(())
            }
            ConfigCmd::AddShard { shard } => {
                if self.shards.contains_key(&shard.id) {
                    return Err(format!("shard {} existiert bereits", shard.id.0));
                }
                if let Some(hit) = self.shards.values().find(|s| s.overlaps(shard)) {
                    return Err(format!("range overlap with shard {}", hit.id.0));
                }
                self.shards.insert(shard.id, shard.clone());
                Ok(())
            }
            ConfigCmd::SplitShard {
                old,
                split_key,
                right_replicas,
            } => {
                let Some(prev) = self.shards.get(old) else {
                    return Err(format!("shard {} fehlt", old.0));
                };
                // split_key muss streng innerhalb [start, end) liegen, sonst
                // entsteht eine leere/verkehrte Links-Range.
                if prev.start.as_slice() >= split_key.as_slice()
                    || (!prev.end.is_empty() && split_key.as_slice() >= prev.end.as_slice())
                {
                    return Err(format!(
                        "split_key ausserhalb von shard {} ({:?})",
                        old.0, split_key
                    ));
                }
                let (end, epoch) = (prev.end.clone(), prev.epoch + 1);
                // Rechtes Kind: neue ID aus der Split-Grenze (kann mit dem
                // Ueberlapp-Schutz gueltiger Sequenzen nicht kollidieren;
                // der Check ist nur die Verteidigung) — VOR der Mutter-
                // Aenderung, damit ein abgelehnter Split nichts veraendert.
                let right_id = group_id_for_range(split_key);
                if self.shards.contains_key(&right_id) {
                    return Err(format!("shard {} existiert bereits", right_id.0));
                }
                // Linkes Kind = Mutter: ID bleibt, Range verengt, epoch +1.
                let left = self.shards.get_mut(old).expect("just looked up");
                left.end = split_key.clone();
                left.epoch = epoch;
                let right = ShardWire {
                    id: right_id,
                    start: split_key.clone(),
                    end,
                    replicas: *right_replicas,
                    epoch,
                };
                self.shards.insert(right.id, right);
                Ok(())
            }
            ConfigCmd::DropShard { id } => {
                // Konsistent mit RemoveBucket: fehlender Eintrag -> ok=false.
                if self.shards.remove(id).is_none() {
                    return Err(format!("shard {} fehlt", id.0));
                }
                Ok(())
            }
            ConfigCmd::UpdateShardReplicas { group, replicas } => {
                // Member-Replace (Task 15): tauscht die Replikate eines
                // bestehenden Shards, OHNE seine Range zu veraendern — die
                // Ueberlapp-Regel bleibt unangetastet, die ID und das Ende sind
                // gleich. Epoch bleibt as-is: Replace ist kein Split (kein
                // Range-Wechsel, der ein Fencing-zeugnis braeuchte); die neue
                // Mitgliedschaft ist bereits per change_membership committet,
                // ehe dieser Eintrag committet wird (Reihenfolge: split.rs /
                // replace-driver). Validierung: Gruppe muss existieren, die
                // drei Replikate paarweise verschieden und im Mitglieder-
                // Register bekannt (min-3-Regel Spec §2, r=3 fix).
                let Some(shard) = self.shards.get_mut(group) else {
                    return Err(format!("shard {} fehlt", group.0));
                };
                if replicas[0] == replicas[1]
                    || replicas[0] == replicas[2]
                    || replicas[1] == replicas[2]
                {
                    return Err("replicas brauchen drei verschiedene Knoten".into());
                }
                for r in replicas {
                    if !self.members.contains_key(&r.to_string()) {
                        return Err(format!("replica {r} ist kein Mitglied"));
                    }
                }
                shard.replicas = *replicas;
                Ok(())
            }
            ConfigCmd::AddBucket {
                name,
                owner,
                created_at,
            } => {
                // Alter Befehl bleibt unveraendert (Log-Replay): Faktor
                // defaultet auf 3.
                if self.buckets.contains_key(name) {
                    return Err(format!("bucket {name} existiert bereits"));
                }
                self.buckets.insert(
                    name.clone(),
                    BucketInfo {
                        owner: owner.clone(),
                        created_at: *created_at,
                        factor: DEFAULT_BUCKET_FACTOR,
                    },
                );
                Ok(())
            }
            ConfigCmd::AddBucketWithFactor {
                name,
                owner,
                created_at,
                factor,
            } => {
                if self.buckets.contains_key(name) {
                    return Err(format!("bucket {name} existiert bereits"));
                }
                self.check_factor(*factor)?;
                self.buckets.insert(
                    name.clone(),
                    BucketInfo {
                        owner: owner.clone(),
                        created_at: *created_at,
                        factor: *factor,
                    },
                );
                Ok(())
            }
            ConfigCmd::SetBucketFactor { name, factor } => {
                self.check_factor(*factor)?;
                let Some(bucket) = self.buckets.get_mut(name) else {
                    return Err(format!("bucket {name} fehlt"));
                };
                bucket.factor = *factor;
                Ok(())
            }
            ConfigCmd::RemoveBucket { name } => {
                if self.buckets.remove(name).is_none() {
                    return Err(format!("bucket {name} fehlt"));
                }
                Ok(())
            }
            ConfigCmd::S3User {
                access_key,
                secret,
                removed,
            } => {
                if *removed {
                    // Konsistent mit RemoveBucket/DropShard: fehlt -> Ablehnung.
                    if self.s3_users.remove(access_key).is_none() {
                        return Err(format!("s3-user {access_key} fehlt"));
                    }
                    Ok(())
                } else {
                    if access_key.is_empty() || secret.is_empty() {
                        return Err("s3-user braucht access_key und secret".into());
                    }
                    // Charset (Plan 5, Task 9): Defense in Depth — die Route
                    // (http.rs) prueft dasselbe vor; hier faellt die zweite
                    // Linie (jeder Apply-Pfad, nicht nur der Route-Pfad).
                    if !nodaric_s3::valid_access_key(access_key) {
                        return Err(
                            "s3-user access_key nur mit a-z A-Z 0-9 (alphanumerisch)".into()
                        );
                    }
                    if self.s3_users.contains_key(access_key) {
                        return Err(format!("s3-user {access_key} existiert bereits"));
                    }
                    self.s3_users.insert(
                        access_key.clone(),
                        S3User {
                            access_key: access_key.clone(),
                            secret: secret.clone(),
                        },
                    );
                    Ok(())
                }
            }
            ConfigCmd::AdminToken {
                id,
                token_hash,
                created_at_ms,
                revoked,
            } => {
                if *revoked {
                    // Revoke: nur bestehende, noch nicht revoked Tokens —
                    // unbekannte id und doppelter Revoke lehnen ab (beide
                    // munden auf not_found). token_hash/created_at_ms bleiben
                    // dabei unangetastet: das CLI kennt den Klartext (und
                    // damit den vollen Hash) nicht zurueck.
                    let Some(record) = self.admin_tokens.get_mut(id) else {
                        return Err(format!("admin-token {id} fehlt"));
                    };
                    if record.revoked {
                        return Err(format!("admin-token {id} ist bereits revoked"));
                    }
                    record.revoked = true;
                    Ok(())
                } else {
                    if id.is_empty() || token_hash.is_empty() {
                        return Err("admin-token braucht id und token_hash".into());
                    }
                    // Insert/Update: gleiche id ueberschreibt den Record.
                    self.admin_tokens.insert(
                        id.clone(),
                        AdminTokenRecord {
                            token_hash: token_hash.clone(),
                            created_at_ms: *created_at_ms,
                            revoked: false,
                        },
                    );
                    Ok(())
                }
            }
            ConfigCmd::SetBucketOwner { name, owner } => {
                if owner.is_empty() {
                    return Err("bucket-owner darf nicht leer sein".into());
                }
                let Some(bucket) = self.buckets.get_mut(name) else {
                    return Err(format!("bucket {name} fehlt"));
                };
                bucket.owner = owner.clone();
                Ok(())
            }
        }
    }

    /// Read-only-Projektion des angewandten Zustands.
    pub fn shard_map(&self) -> ShardMap {
        ShardMap {
            members: self.members.clone(),
            shards: self.shards.clone(),
            buckets: self.buckets.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct SmInner {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    state: StateMachineData,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

/// Persistierte Zeile des angewandten Zustands: eine Zeile in `SM_TABLE`
/// (Gruppen-Präfix ++ `"applied"`). Die Raft-Log-Einträge liegen getrennt im
/// `LogStore` (STATE/LOG-Tabelle) — hier lebt nur die Anwendungs-Sicht.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
struct SmPersist {
    last_applied: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    state: StateMachineData,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

#[derive(Clone)]
pub struct StateMachineStore {
    inner: Arc<tokio::sync::Mutex<SmInner>>,
    store: Arc<Store>,
    group: GroupId,
}

pub type SnapshotData = SnapshotBytes;

impl StateMachineStore {
    /// Oeffnet die SM über die geteilte Datenbank und liest den persistierten
    /// angewandten Zustand (fehlende Zeile = frische Gruppe).
    pub fn open(store: Arc<Store>, group: GroupId) -> Result<Self, io::Error> {
        let inner = load_persisted(&store, group)?;
        Ok(Self {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            store,
            group,
        })
    }

    fn row_key(&self) -> Vec<u8> {
        group_key(self.group.0, b"applied")
    }

    /// Schreibt den SM-Zustand in EINER Transaktion und committet (fsync vor
    /// Rückkehr) — aufrufbar nur mit gehaltenem `inner`-Lock.
    fn persist_locked(&self, inner: &SmInner) -> Result<(), io::Error> {
        let json = serde_json::to_vec(&SmPersist {
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            state: inner.state.clone(),
            snapshot: inner.snapshot.clone(),
        })
        .map_err(io_err)?;
        let tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
            table
                .insert(&self.row_key()[..], json.as_slice())
                .map_err(io_err)?;
        }
        tx.commit().map_err(io_err)
    }

    pub async fn shard_map(&self) -> ShardMap {
        self.inner.lock().await.state.shard_map()
    }

    /// Angewandte S3-Benutzer-Sicht (Lesepfad der SigV4-Verifizierung,
    /// Task 10): Access Key -> Benutzer.
    pub async fn s3_users(&self) -> BTreeMap<String, S3User> {
        self.inner.lock().await.state.s3_users.clone()
    }

    /// Angewandte Admin-Token-Sicht (Lesepfad der UI-Auth, Plan 4): Token-id
    /// -> Record (Hash, Zeitstempel, Revocierungs-Status).
    pub async fn admin_tokens(&self) -> BTreeMap<String, AdminTokenRecord> {
        self.inner.lock().await.state.admin_tokens.clone()
    }
}

fn io_err<E: fmt::Display>(e: E) -> io::Error {
    io::Error::other(e.to_string())
}

fn load_persisted(store: &Store, group: GroupId) -> Result<SmInner, io::Error> {
    let rx = store.reader().map_err(io_err)?;
    let table = match rx.open_table(SM_TABLE) {
        Ok(t) => t,
        // Frische Datei: noch keine SM-Zeile.
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(SmInner::default()),
        Err(e) => return Err(io_err(e)),
    };
    let Some(bytes) = table
        .get(&group_key(group.0, b"applied")[..])
        .map_err(io_err)?
    else {
        return Ok(SmInner::default());
    };
    let persist: SmPersist = serde_json::from_slice(bytes.value()).map_err(io_err)?;
    Ok(SmInner {
        last_applied: persist.last_applied,
        last_membership: persist.last_membership,
        state: persist.state,
        snapshot: persist.snapshot,
    })
}

impl RaftSnapshotBuilder<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, SnapshotData>, io::Error> {
        let mut inner = self.inner.lock().await;
        let data = serde_json::to_vec(&inner.state).map_err(io_err)?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: inner.last_applied,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some((meta.clone(), data.clone()));
        // Snapshot-Marker mit fsync — purge-Ablauf und Rejoin dürfen nicht auf
        // einem Zustand ohne Snapshot-Zeile aufsetzen.
        self.persist_locked(&inner)?;
        Ok(SnapshotOf::<TypeConfig, SnapshotData> {
            meta,
            snapshot: SnapshotBytes::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut responders = Vec::new();
        {
            let mut inner = self.inner.lock().await;
            while let Some((entry, responder)) = entries.try_next().await? {
                let log_id = entry.log_id();
                inner.last_applied = Some(log_id);
                let resp = match entry.payload {
                    openraft::EntryPayload::Normal(cmd) => match inner.state.apply(&cmd) {
                        Ok(()) => ConfigResponse::applied(success_code(&cmd)),
                        Err(reason) => {
                            tracing::warn!("ConfigCmd {cmd} abgelehnt: {reason}");
                            let code = rejection_code(&cmd, &reason);
                            ConfigResponse::rejected(reason, code)
                        }
                    },
                    openraft::EntryPayload::Membership(mem) => {
                        inner.last_membership = StoredMembership::new(Some(log_id), mem);
                        ConfigResponse::applied(code::OK)
                    }
                    openraft::EntryPayload::Blank => ConfigResponse::applied(code::OK),
                };
                responders.push((responder, resp));
            }
            // fsync-before-reply: ein OK an den Client steht erst auf Disk,
            // wenn der angewandte Zustand committet ist.
            self.persist_locked(&inner)?;
        }
        for (responder, resp) in responders {
            if let Some(responder) = responder {
                responder.send(resp);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let state: StateMachineData = serde_json::from_slice(&data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut inner = self.inner.lock().await;
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.state = state;
        inner.snapshot = Some((meta.clone(), data));
        self.persist_locked(&inner)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, SnapshotData>>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(inner
            .snapshot
            .as_ref()
            .map(|(meta, data)| SnapshotOf::<TypeConfig, SnapshotData> {
                meta: meta.clone(),
                snapshot: SnapshotBytes::new(data.clone()),
            }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

// ---------------------------------------------------------------------------
// ConfigRole
// ---------------------------------------------------------------------------

pub type ConfigRaft = Raft<TypeConfig, StateMachineStore>;

/// Offene Heartbeat-/Wahl-Taktung aller Nodaric-Gruppen (config + meta-shards):
/// schnell genug fuer Tests, gleichmaessig statt je Crate dupliziert.
pub fn raft_config() -> Arc<Config> {
    Arc::new(
        Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            max_in_snapshot_log_to_keep: 0,
            ..Default::default()
        }
        .validate()
        .expect("openraft-Konfiguration gültig"),
    )
}

/// Eine Rolle der Config-Gruppe: eigener Raft-Core + HTTP-Router auf einem
/// echten Listener, persistenter Log und SM in einer redb-Datei.
pub struct ConfigRole {
    id: NodeId,
    raft: Arc<ConfigRaft>,
    sm: StateMachineStore,
    store: Arc<Store>,
    members: BTreeMap<NodeId, NodeInfo>,
    addr: SocketAddr,
    secret: [u8; 32],
    server: Option<tokio::task::JoinHandle<()>>,
}

impl ConfigRole {
    /// Startet die Rolle und bindet den HTTP-Router an `bind`.
    pub async fn start(
        node: NodeId,
        bind: SocketAddr,
        members: BTreeMap<NodeId, NodeInfo>,
        store_dir: &Path,
        raft_secret: [u8; 32],
    ) -> Result<Self, ConfigError> {
        let listener = tokio::net::TcpListener::bind(bind)
            .await
            .map_err(storage_err)?;
        Self::start_with_listener(node, listener, members, store_dir, raft_secret).await
    }

    /// Wie [`start`](Self::start), aber mit vorab gebundenem Listener — so
    /// kennen Tests die Adresse, bevor die Membership-Karte gebaut wird, und
    /// der Port verfällt nicht zwischen Bind und Use.
    pub async fn start_with_listener(
        node: NodeId,
        listener: tokio::net::TcpListener,
        members: BTreeMap<NodeId, NodeInfo>,
        store_dir: &Path,
        raft_secret: [u8; 32],
    ) -> Result<Self, ConfigError> {
        std::fs::create_dir_all(store_dir).map_err(storage_err)?;
        let store = Arc::new(Store::open(&config_store_path(store_dir)).map_err(storage_err)?);
        let log_store = LogStore::<TypeConfig>::new(store.clone(), config_group());
        let sm = StateMachineStore::open(store.clone(), config_group()).map_err(storage_err)?;
        let factory = HttpFactory::<TypeConfig, SnapshotData>::new(
            HTTP_GROUP,
            authenticated_client(raft_secret),
        );
        let raft = Arc::new(
            ConfigRaft::new(node, raft_config(), factory, log_store, sm.clone())
                .await
                .map_err(|e| ConfigError::Write(e.to_string()))?,
        );
        let addr = listener.local_addr().map_err(storage_err)?;
        let server = Self::serve(listener, &raft, raft_secret);
        Ok(Self {
            id: node,
            raft,
            sm,
            store,
            members,
            addr,
            secret: raft_secret,
            server: Some(server),
        })
    }

    /// Rolle aus fertig gebauten Teilen (Task 8: der Node bringt Listener und
    /// `RaftHttpState` selbst mit und verbindet die Gruppe über
    /// [`register_http`](Self::register_http)).
    pub fn from_parts(
        node: NodeId,
        raft: Arc<ConfigRaft>,
        sm: StateMachineStore,
        store: Arc<Store>,
        members: BTreeMap<NodeId, NodeInfo>,
        addr: SocketAddr,
        raft_secret: [u8; 32],
    ) -> Self {
        Self {
            id: node,
            raft,
            sm,
            store,
            members,
            addr,
            secret: raft_secret,
            server: None,
        }
    }

    /// Registriert die Config-Gruppe unter [`HTTP_GROUP`] in einem (gemeinsamen)
    /// `RaftHttpState`, z. B. dem RPC-Listener des Nodes.
    pub fn register_http(raft: &Arc<ConfigRaft>, state: &RaftHttpState) {
        state.register(HTTP_GROUP, Arc::new(RaftInstance::new(raft.clone())));
    }

    fn serve(
        listener: tokio::net::TcpListener,
        raft: &Arc<ConfigRaft>,
        secret: [u8; 32],
    ) -> tokio::task::JoinHandle<()> {
        let state = RaftHttpState::new(secret);
        Self::register_http(raft, &state);
        tokio::spawn(async move {
            axum::serve(listener, raft_router(state)).await.ok();
        })
    }

    /// Bring-up-Regel aus Spec §4: nur die ersten drei Nodes sind Mitglieder
    /// (`leader_candidate`), und von ihnen initiiert NUR die niedrigste Node-ID
    /// — und das genau einmal, nämlich wenn `is_initialized()` false ist.
    /// Alle anderen laufen einfach mit. Rückgabe: hat dieser Aufruf die
    /// Gruppe gestiftet?
    pub async fn maybe_bootstrap(&self, leader_candidate: bool) -> Result<bool, ConfigError> {
        if !leader_candidate {
            return Ok(false);
        }
        if self.members.keys().next() != Some(&self.id) {
            return Ok(false);
        }
        if self
            .raft
            .is_initialized()
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?
        {
            return Ok(false);
        }
        self.raft
            .initialize(self.members.clone())
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        Ok(true)
    }

    /// Fügt ein Mitglied hinzu; kehrt erst nach Commit + Apply (mit fsync)
    /// zurück. Kein Leader hier -> `ConfigError::ForwardToLeader`.
    pub async fn join(&self, entry: PeerWire) -> Result<(), ConfigError> {
        self.raft
            .client_write(ConfigCmd::Join(entry))
            .await
            .map_err(map_write_err)?;
        Ok(())
    }

    /// Committet ein beliebiges Konfig-Kommando und liefert das Apply-Votum
    /// (`ok`/`reason`) zurueck — der Schreibpfad der Meta-API (T9): eine
    /// Abweisung (Ueberlapp, Duplikat, fehlt) ist `Ok(resp)` mit `ok=false`,
    /// kein Konsensfehler. Konsens-/Redirect-Fehler bleiben `ConfigError`.
    pub async fn execute(&self, cmd: ConfigCmd) -> Result<ConfigResponse, ConfigError> {
        let resp = self.raft.client_write(cmd).await.map_err(map_write_err)?;
        Ok(resp.data)
    }

    /// Bequemer Einstieg fuer den Member-Replace (Task 15): persistiert das
    /// neue Replikate-Set eines Shards in der committeten Map. Wird VON dem
    /// Treiber erst NACH catch-up + change_membership gerufen — die Map darf
    /// nie ein Replikat nennen, das noch nicht nachgezogen hat.
    pub async fn update_shard_replicas(
        &self,
        group: GroupId,
        replicas: [NodeId; 3],
    ) -> Result<ConfigResponse, ConfigError> {
        self.execute(ConfigCmd::UpdateShardReplicas { group, replicas })
            .await
    }

    /// Committete Sicht — nur am Leader (read-your-writes). Auf Followers:
    /// `ForwardToLeader(leader_id)` für das Redirect des Aufrufers.
    pub async fn shard_map(&self) -> Result<ShardMap, ConfigError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if !matches!(metrics.state, ServerState::Leader) {
            return Err(ConfigError::ForwardToLeader(metrics.current_leader));
        }
        Ok(self.sm.shard_map().await)
    }

    /// Lokal angewandte Sicht dieser Rolle (lineare Lesehilfe für Tests,
    /// Monitoring und Read-Fallbacks des Nodes).
    pub async fn local_shard_map(&self) -> ShardMap {
        self.sm.shard_map().await
    }

    /// Lokal angewandte S3-Benutzer-Sicht dieser Rolle (wie
    /// `local_shard_map`; der G1-Admin-Endpunkt `/v1/config/s3-users` laeuft
    /// bereits auf dem Config-Leader).
    pub async fn local_s3_users(&self) -> BTreeMap<String, S3User> {
        self.sm.s3_users().await
    }

    /// Lokal angewandte Admin-Token-Sicht dieser Rolle (wie `local_s3_users`;
    /// die UI-Middleware prueft den Revocierungs-Status bei JEDEM Request —
    /// sofortiger Session-Tod bei Revocation, Betreiber-Entscheid Plan 4).
    pub async fn local_admin_tokens(&self) -> BTreeMap<String, AdminTokenRecord> {
        self.sm.admin_tokens().await
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Aktuelle Knoten-Adressen aus der committeten Membership (nach Restart
    /// automatisch korrekt); Fallback: die Start-Karte.
    pub async fn nodes(&self) -> BTreeMap<NodeId, NodeInfo> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let nodes: BTreeMap<NodeId, NodeInfo> = metrics
            .committed_membership_config
            .membership()
            .nodes()
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        if nodes.is_empty() {
            self.members.clone()
        } else {
            nodes
        }
    }

    /// Leader laut lokaler Metrik (für Redirects des Node-Runtimes).
    pub async fn leader_id(&self) -> Option<NodeId> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub async fn is_leader(&self) -> bool {
        matches!(
            self.raft.metrics().borrow_watched().state,
            ServerState::Leader
        )
    }

    /// Wartet (max. `timeout`) auf einen erkennbaren Leader.
    pub async fn wait_leader(&self, timeout: Duration) -> Result<NodeId, ConfigError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(id) = self.leader_id().await {
                return Ok(id);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::NoLeader);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Index des letzten Log-Eintrags dieser Rolle.
    pub async fn last_log_index(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().last_log_index
    }

    /// Index bis wohin das Log dieser Rolle getilgt (purged) ist.
    pub async fn purged_log_index(&self) -> Option<u64> {
        self.raft
            .metrics()
            .borrow_watched()
            .purged
            .as_ref()
            .map(|id| id.index())
    }

    pub fn raft(&self) -> &Arc<ConfigRaft> {
        &self.raft
    }

    pub fn state_machine(&self) -> &StateMachineStore {
        &self.sm
    }

    /// Router offline nehmen (Partition testen): Raft-Core läuft weiter, aber
    /// keine eingehenden RPCs mehr.
    pub fn kill_router(&mut self) {
        if let Some(handle) = self.server.take() {
            handle.abort();
        }
    }

    /// Router auf derselben Adresse wieder anbinden (Membership-Adressen
    /// bleiben gültig).
    pub async fn restart_router(&mut self) -> Result<(), ConfigError> {
        let listener = tokio::net::TcpListener::bind(self.addr)
            .await
            .map_err(storage_err)?;
        self.server = Some(Self::serve(listener, &self.raft, self.secret));
        Ok(())
    }

    /// Rolle beenden: Router weg, Raft-Core gestoppt, Store freigegeben.
    pub async fn shutdown(self) -> Result<(), ConfigError> {
        if let Some(handle) = &self.server {
            handle.abort();
        }
        self.raft
            .shutdown()
            .await
            .map_err(|e| ConfigError::Write(e.to_string()))?;
        // Die redb-Datei ist gesperrt, solange irgendwo ein Arc<Store> lebt —
        // auch Nachzügler-Tasks des Cores halten nach shutdown() kurz Referenzen.
        // Ohne dieses Warten schlägt ein sofortiger Re-Start mit
        // "Database already open" fehl.
        let weak = Arc::downgrade(&self.store);
        drop(self);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while weak.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return Err(ConfigError::Storage(
                    "Store-Referenzen nach Shutdown nicht frei".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

fn map_write_err(
    e: openraft::errors::RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
) -> ConfigError {
    match e {
        openraft::errors::RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => {
            ConfigError::ForwardToLeader(fwd.leader_id)
        }
        openraft::errors::RaftError::APIError(other) => ConfigError::Write(other.to_string()),
        fatal => ConfigError::Write(fatal.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer() -> PeerWire {
        PeerWire {
            node_id: "dddd".into(),
            public_key: "k".into(),
            addr: "127.0.0.1:9001".into(),
            metadata_weight: 5000,
            data_weight: 5000,
            generation: 1,
        }
    }

    fn rep(n: u8) -> [NodeId; 3] {
        [NodeId([n; 16]), NodeId([n + 1; 16]), NodeId([n + 2; 16])]
    }

    fn shard(start: &[u8], end: &[u8], epoch: u64) -> ShardWire {
        ShardWire {
            id: group_id_for_range(start),
            start: start.to_vec(),
            end: end.to_vec(),
            replicas: rep(1),
            epoch,
        }
    }

    #[test]
    fn peer_wire_und_kommandos_stabil_serialisiert() {
        let p = peer();
        let json = serde_json::to_string(&ConfigCmd::Join(p.clone())).unwrap();
        let back: ConfigCmd = serde_json::from_str(&json).unwrap();
        assert_eq!(back, ConfigCmd::Join(p));
        assert_eq!(
            ConfigCmd::Remove {
                node_id: "x".into()
            }
            .to_string(),
            "Remove(x)"
        );
        // Neue Kommandos muessen ueber den Raft-Draht (serde) stabil roundtrippen.
        let cmds = [
            ConfigCmd::AddShard {
                shard: shard(b"a", b"m", 1),
            },
            ConfigCmd::SplitShard {
                old: GroupId(5),
                split_key: b"m".to_vec(),
                right_replicas: rep(4),
            },
            ConfigCmd::DropShard { id: GroupId(5) },
            ConfigCmd::UpdateShardReplicas {
                group: GroupId(5),
                replicas: rep(4),
            },
            ConfigCmd::AddBucket {
                name: "medien".into(),
                owner: "alice".into(),
                created_at: 7,
            },
            ConfigCmd::RemoveBucket {
                name: "medien".into(),
            },
        ];
        for cmd in cmds {
            let json = serde_json::to_string(&cmd).unwrap();
            assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
        }
    }

    #[test]
    fn add_shard_visible_after_commit() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .expect("AddShard links");
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"m", b"", 1),
        })
        .expect("AddShard rechts (offenes Ende)");
        let map = sm.shard_map();
        assert_eq!(map.shards.len(), 2);
        assert_eq!(map.shard_for(b"abc").unwrap().start, b"a");
        assert_eq!(map.shard_for(b"z").unwrap().start, b"m");
        // Mitglieder bleiben von Shard-Kommandos unberuehrt.
        assert_eq!(map.members, sm.members);
        // DropShard entfernt den Eintrag wieder.
        sm.apply(&ConfigCmd::DropShard {
            id: group_id_for_range(b"a"),
        })
        .expect("DropShard");
        let map = sm.shard_map();
        assert_eq!(map.shards.len(), 1);
        assert_eq!(map.shard_for(b"abc"), None);
        // Unbekannter DropShard -> abgelehnt (konsistent mit RemoveBucket).
        assert!(sm
            .apply(&ConfigCmd::DropShard { id: GroupId(999) })
            .is_err());
        assert_eq!(sm.shard_map().shards.len(), 1);
    }

    #[test]
    fn overlap_guard_add_shard_rejected() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .unwrap();
        // Ueberlappende Range -> No-op mit Grund (kein stiller Ersatz).
        let err = sm
            .apply(&ConfigCmd::AddShard {
                shard: shard(b"b", b"z", 1),
            })
            .expect_err("Overlap muss abgelehnt werden");
        assert!(err.contains("overlap"), "Grund: {err}");
        assert_eq!(sm.shards.len(), 1);
        // Grenzberuehrung ist KEIN Ueberlapp (halboffen): [a,m) und [m,z).
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"m", b"z", 1),
        })
        .expect("Grenze beruehrt nur");
        // Gleiches Ende wie der Nachbar mit offenem Ende: [m,z) vs. [z,∅) okay.
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"z", b"", 1),
        })
        .expect("offenes Ende schliesst an");
    }

    #[test]
    fn add_shard_duplicate_id_rejected_without_overlap() {
        // Der ID-Check zindet auch ohne Range-Ueberlapp (BLAKE3-Praefix-
        // Kollision nachgestellt: gleiche GroupId, disjunkte Range).
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .unwrap();
        let err = sm
            .apply(&ConfigCmd::AddShard {
                shard: ShardWire {
                    id: group_id_for_range(b"a"),
                    start: b"z".to_vec(),
                    end: b"zz".to_vec(),
                    replicas: rep(1),
                    epoch: 1,
                },
            })
            .expect_err("doppelte Shard-ID muss ablehnen");
        assert!(err.contains("existiert bereits"), "Grund: {err}");
        assert_eq!(sm.shards.len(), 1);
    }

    #[test]
    fn split_collision_rejects_without_touching_mother() {
        // Apply-Vertrag: Err = keine Zustandsaenderung. Gesaete Kollision auf
        // der Rechten-ID (id == group_id_for_range(split_key)) darf die
        // Mutter nicht verengt/gebumpt hinterlassen.
        let mut sm = StateMachineData::default();
        let mother = shard(b"", b"", 1);
        sm.apply(&ConfigCmd::AddShard {
            shard: mother.clone(),
        })
        .unwrap();
        // Seed direkt ins Feld: Range-ueberlappende Waise mit der Rechten-ID.
        sm.shards
            .insert(group_id_for_range(b"m"), shard(b"m", b"n", 1));
        let err = sm
            .apply(&ConfigCmd::SplitShard {
                old: mother.id,
                split_key: b"m".to_vec(),
                right_replicas: rep(7),
            })
            .expect_err("Rechten-ID-Kollision muss ablehnen");
        assert!(err.contains("existiert bereits"), "Grund: {err}");
        let left = &sm.shards[&mother.id];
        assert_eq!(
            (left.start.as_slice(), left.end.as_slice()),
            (&b""[..], &b""[..]),
            "Mutter-Range unveraendert"
        );
        assert_eq!(left.epoch, 1, "epoch nicht angehoben");
        assert_eq!(sm.shards.len(), 2, "kein rechtes Kind eingefuegt");
    }

    #[test]
    fn split_replaces_entry_and_bumps_epoch() {
        let mut sm = StateMachineData::default();
        let mother = shard(b"", b"", 3); // ganzer Keyspace
        sm.apply(&ConfigCmd::AddShard {
            shard: mother.clone(),
        })
        .unwrap();
        sm.apply(&ConfigCmd::SplitShard {
            old: mother.id,
            split_key: b"m".to_vec(),
            right_replicas: rep(7),
        })
        .expect("Split");
        assert_eq!(sm.shards.len(), 2);
        // Linkes Kind = Mutter: behaelt ID, verengt die Range, epoch +1.
        let left = &sm.shards[&mother.id];
        assert_eq!(
            (left.start.as_slice(), left.end.as_slice()),
            (&b""[..], &b"m"[..])
        );
        assert_eq!(left.epoch, 4);
        // Rechtes Kind: neue ID aus der Split-Grenze, erbt das alte Ende,
        // gleiche hochgezogene Epoch, neue Replikate.
        let right_id = group_id_for_range(b"m");
        let right = &sm.shards[&right_id];
        assert_eq!(
            (right.start.as_slice(), right.end.as_slice()),
            (&b"m"[..], &b""[..])
        );
        assert_eq!(right.epoch, 4);
        assert_eq!(right.replicas, rep(7));
        // Nach dem Commit routingt die Map auf beide Kinder.
        assert_eq!(sm.shard_map().shard_for(b"mz").unwrap().id, right_id);
        assert_eq!(sm.shard_map().shard_for(b"az").unwrap().id, mother.id);
        // Unbekanntes Alter / Schluessel ausserhalb der Range -> abgelehnt,
        // Map unveraendert.
        assert!(sm
            .apply(&ConfigCmd::SplitShard {
                old: GroupId(999),
                split_key: b"x".to_vec(),
                right_replicas: rep(7),
            })
            .is_err());
        assert!(sm
            .apply(&ConfigCmd::SplitShard {
                old: right_id,
                split_key: b"a".to_vec(), // unterhalb von [m,∞)
                right_replicas: rep(7),
            })
            .is_err());
        assert!(sm
            .apply(&ConfigCmd::SplitShard {
                old: mother.id,
                split_key: b"m".to_vec(), // == Ende, nicht streng innerhalb
                right_replicas: rep(7),
            })
            .is_err());
        assert_eq!(sm.shards.len(), 2);
    }

    #[test]
    fn update_shard_replicas_validierung_und_persistenz() {
        // Gruppe mit drei Replikaten + Mitglieder-Register.
        let mut sm = StateMachineData::default();
        for n in 1..=4u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5,
                data_weight: 5,
                generation: 1,
            }))
            .unwrap();
        }
        let shard = shard(b"", b"", 7);
        sm.apply(&ConfigCmd::AddShard {
            shard: shard.clone(),
        })
        .unwrap();

        // Unbekannte Gruppe -> abgelehnt, Zustand unveraendert.
        assert!(sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: GroupId(999),
                replicas: [NodeId([1; 16]), NodeId([2; 16]), NodeId([3; 16])],
            })
            .is_err());

        // Unbekanntes Mitglied -> abgelehnt.
        let err = sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: shard.id,
                replicas: [NodeId([1; 16]), NodeId([2; 16]), NodeId([9; 16])],
            })
            .expect_err("kein Mitglied muss ablehnen");
        assert!(err.contains("Mitglied"), "Grund: {err}");

        // Duplikat-Replikat -> abgelehnt.
        let err = sm
            .apply(&ConfigCmd::UpdateShardReplicas {
                group: shard.id,
                replicas: [NodeId([1; 16]), NodeId([1; 16]), NodeId([2; 16])],
            })
            .expect_err("dup muss ablehnen");
        assert!(err.contains("verschiedene"), "Grund: {err}");

        // Gueltiger Tausch (3 -> 4): setzt die Replikate, laesst Range + Epoch.
        let neu = [NodeId([2; 16]), NodeId([3; 16]), NodeId([4; 16])];
        sm.apply(&ConfigCmd::UpdateShardReplicas {
            group: shard.id,
            replicas: neu,
        })
        .expect("valides Update");
        let got = &sm.shards[&shard.id];
        assert_eq!(got.replicas, neu);
        assert_eq!(got.epoch, 7, "epoch bleibt as-is (kein Split)");
        assert_eq!(
            (got.start.as_slice(), got.end.as_slice()),
            (&b""[..], &b""[..])
        );
        assert_eq!(sm.shards.len(), 1, "keine neue Range angelegt");

        // JSON-Roundtrip (Persistenz/Snapshot-Form): StateMachineData traegt
        // shards direkt — Update ist damit automatisch snapshot-faehig.
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.shards[&shard.id].replicas, neu);
    }

    #[test]
    fn bucket_add_remove() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // Duplikat -> abgelehnt mit Flag (idempotenter No-op).
        let err = sm
            .apply(&ConfigCmd::AddBucket {
                name: "medien".into(),
                owner: "bob".into(),
                created_at: 9,
            })
            .expect_err("Duplikat abgelehnt");
        assert!(err.contains("medien"), "Grund: {err}");
        let map = sm.shard_map();
        assert!(map.contains_bucket("medien"));
        assert_eq!(map.buckets["medien"].owner, "alice");
        assert_eq!(map.buckets["medien"].created_at, 7);
        // Unbekanntes Remove -> abgelehnt (T9 mappt das auf 404).
        assert!(sm
            .apply(&ConfigCmd::RemoveBucket {
                name: "fehlt".into()
            })
            .is_err());
        sm.apply(&ConfigCmd::RemoveBucket {
            name: "medien".into(),
        })
        .unwrap();
        assert!(!sm.shard_map().contains_bucket("medien"));
    }

    #[test]
    fn s3_user_roundtrip() {
        // Anlegen (erzeugte Form 20/40), Duplikat und leer werden abgelehnt.
        let mut sm = StateMachineData::default();
        let user = nodaric_s3::generate_user();
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: user.secret.clone(),
            removed: false,
        })
        .expect("Anlage");
        let err = sm
            .apply(&ConfigCmd::S3User {
                access_key: user.access_key.clone(),
                secret: user.secret.clone(),
                removed: false,
            })
            .expect_err("Duplikat abgelehnt");
        assert!(err.contains("existiert bereits"), "Grund: {err}");
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: String::new(),
                secret: String::new(),
                removed: false,
            })
            .is_err());
        // Charset (Plan 5, Task 9): '/' ist der Fail-Closed-Footgun
        // (Credential-Scope-Zerlegung), auch Leerzeichen faellt durch;
        // alphanumeric kleingeschrieben gilt (Akzeptanz-Anker).
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: "AKID/SLASH".into(),
                secret: "S".into(),
                removed: false,
            })
            .is_err());
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: "AK ID".into(),
                secret: "S".into(),
                removed: false,
            })
            .is_err());
        sm.apply(&ConfigCmd::S3User {
            access_key: "acceptance".into(),
            secret: "S".into(),
            removed: false,
        })
        .expect("alphanumeric (klein) gilt");
        sm.apply(&ConfigCmd::S3User {
            access_key: "acceptance".into(),
            secret: String::new(),
            removed: true,
        })
        .expect("Loeschung");
        // Alt-Keys (praexistent, z. B. mit '/') werden NICHT migriert,
        // bleiben aber loeschbar — Rotations-Pfad: loeschen + neu anlegen.
        sm.s3_users.insert(
            "ALT/KEY".into(),
            nodaric_s3::S3User {
                access_key: "ALT/KEY".into(),
                secret: "S".into(),
            },
        );
        sm.apply(&ConfigCmd::S3User {
            access_key: "ALT/KEY".into(),
            secret: String::new(),
            removed: true,
        })
        .expect("Alt-Key mit '/' muss loeschbar bleiben");
        // Persistenz-/Snapshot-Form: StateMachineData traegt s3_users direkt.
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.s3_users[&user.access_key], user);
        // Aeltere Zustaende ohne das Feld bleiben lesbar.
        let old: StateMachineData = serde_json::from_str(r#"{"members":{}}"#).unwrap();
        assert!(old.s3_users.is_empty());
        // Kommando roundtrippt stabil ueber den Raft-Draht (serde/JSON).
        let cmd = ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: user.secret.clone(),
            removed: false,
        };
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
        // Display (landet in Logs/tracing) nennt NIE das Secret.
        let shown = cmd.to_string();
        assert!(shown.contains(&user.access_key), "Display: {shown}");
        assert!(!shown.contains(&user.secret), "Secret im Display: {shown}");
        // Loeschen: vorhanden -> weg; fehlt -> Ablehnung (wie RemoveBucket).
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: String::new(),
            removed: true,
        })
        .expect("Loeschung");
        assert!(sm.s3_users.is_empty());
        assert!(sm
            .apply(&ConfigCmd::S3User {
                access_key: user.access_key.clone(),
                secret: String::new(),
                removed: true,
            })
            .is_err());
    }

    #[test]
    fn shard_for_picks_correct_range() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 1),
        })
        .unwrap();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"t", b"", 1),
        })
        .unwrap();
        let map = sm.shard_map();
        // start inklusiv, Ende exklusiv.
        assert_eq!(map.shard_for(b"a").unwrap().start, b"a");
        assert_eq!(map.shard_for(b"m"), None); // Ende exklusiv -> Luecke
        assert_eq!(map.shard_for(b"s"), None); // Luecke zwischen den Shards
        assert_eq!(map.shard_for(b"t").unwrap().start, b"t");
        // Offenes Ende (leeres `end`) faengt alles bis Keyspace-Ende.
        assert_eq!(map.shard_for(&[0xff, 0xfe]).unwrap().start, b"t");
        // Unterhalb aller Shards -> None.
        assert_eq!(map.shard_for(b""), None);
    }

    #[test]
    fn shards_intersecting_findet_praefix_bereich() {
        // Task 10: ein Praefix-Listing deckt den kodierten Bereich [start, end)
        // ab; gesuchte Shards sind alle Ranges mit echtem Ueberlapp (leeres
        // Shard-Ende = +∞; blosses Beruehren wie bei `overlaps` Keiner).
        let mut map = ShardMap::default();
        for s in [
            shard(b"a", b"m", 1),
            shard(b"m", b"t", 1),
            shard(b"t", b"", 1),
        ] {
            map.shards.insert(s.id, s);
        }
        // Verglichen wird sortiert nach Range-Start — die Map haelt nach
        // GroupId (Hash), nicht nach Keyspace.
        let ids = |v: Vec<&ShardWire>| -> Vec<Vec<u8>> {
            let mut starts: Vec<Vec<u8>> = v.into_iter().map(|s| s.start.clone()).collect();
            starts.sort();
            starts
        };
        // Query [m, t): genau der mittlere Shard; die Nachbarn beruehren nur.
        assert_eq!(
            ids(map.shards_intersecting(b"m", Some(b"t"))),
            vec![b"m".to_vec()]
        );
        // Query [a, z): alle drei — auch der offene [t,∞).
        assert_eq!(ids(map.shards_intersecting(b"a", Some(b"z"))).len(), 3);
        // Query [a, m): nur der erste (Beruehren bei m schliesst den zweiten aus).
        assert_eq!(
            ids(map.shards_intersecting(b"a", Some(b"m"))),
            vec![b"a".to_vec()]
        );
        // Ende None = +∞: trifft jeden Shard ab m.
        assert_eq!(
            ids(map.shards_intersecting(b"m", None)),
            vec![b"m".to_vec(), b"t".to_vec()]
        );
        // Query unterhalb aller Shards -> keiner.
        assert!(map.shards_intersecting(b"0", Some(b"a")).is_empty());
    }

    #[test]
    fn state_machine_data_json_roundtrip() {
        // Persistenzpfad (SmPersist/SmInner) und Snapshot serialisieren genau
        // dieses Struct — Round-trip haelt auch ueber einen Restart.
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::Join(peer())).unwrap();
        sm.apply(&ConfigCmd::AddShard {
            shard: shard(b"a", b"m", 2),
        })
        .unwrap();
        sm.apply(&ConfigCmd::AddBucket {
            name: "b".into(),
            owner: "o".into(),
            created_at: 1,
        })
        .unwrap();
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back, sm);
        // Aeltere persistierten Zustaende ohne die neuen Felder bleiben lesbar.
        let old: StateMachineData = serde_json::from_str(r#"{"members":{}}"#).unwrap();
        assert!(old.shards.is_empty() && old.buckets.is_empty());
    }

    #[test]
    fn config_gruppen_id_und_pfad_stabil() {
        assert_eq!(config_group(), group_id_for_range(b"config"));
        assert_eq!(
            config_store_path(Path::new("/data")),
            std::path::PathBuf::from("/data/config.redb")
        );
    }

    #[test]
    fn add_bucket_with_factor_persists() {
        // Plan 3, Task 9: neue Variante statt Feld am alten AddBucket —
        // der serde_json-LogStore behält alte Einträge replay-fähig.
        let mut sm = StateMachineData::default();
        // Fünf Daten-Mitglieder, damit Faktor 5 die Validierung besteht.
        for n in 1..=5u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            }))
            .unwrap();
        }
        sm.apply(&ConfigCmd::AddBucketWithFactor {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
            factor: 5,
        })
        .expect("AddBucketWithFactor");
        assert_eq!(sm.shard_map().buckets["medien"].factor, 5);
        // Snapshot-/Persistenz-Form: StateMachineData wird direkt
        // serialisiert — der Faktor übersteht den Roundtrip.
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.buckets["medien"].factor, 5);
        // Alte Bucket-Zeile OHNE Faktor (aeltere Snapshots/Marker-Zeilen):
        // lesbar mit Default 3.
        let alt: StateMachineData = serde_json::from_str(
            r#"{"members":{},"buckets":{"alt":{"owner":"o","created_at":1}}}"#,
        )
        .unwrap();
        assert_eq!(alt.buckets["alt"].factor, DEFAULT_BUCKET_FACTOR);
        // Kommando roundtrippt stabil über den Raft-Draht.
        let cmd = ConfigCmd::AddBucketWithFactor {
            name: "b".into(),
            owner: "o".into(),
            created_at: 1,
            factor: 4,
        };
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
    }

    #[test]
    fn old_addbucket_defaults_factor3() {
        // Der alte AddBucket bleibt unverändert (Log-Replay): Apply füllt
        // den Default-Faktor 3 (design.md:164).
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        assert_eq!(sm.shard_map().buckets["medien"].factor, 3);
    }

    #[test]
    fn factor_validation() {
        // Quelle der Wahrheit ist das committete SM-Mitgliederregister
        // (T14-Lehre: NICHT die <= 2 s alte Watcher-Kopie); zaehlen
        // Mitglieder mit data_weight > 0 (design.md:173).
        let mut sm = StateMachineData::default();
        // Noch keine Mitglieder: schon Faktor 3 ueberschreitet die Zahl.
        let err = sm
            .apply(&ConfigCmd::AddBucketWithFactor {
                name: "frueh".into(),
                owner: "o".into(),
                created_at: 1,
                factor: 3,
            })
            .expect_err("keine Daten-Mitglieder -> ablehnen");
        assert!(err.contains("factor"), "Grund: {err}");
        // Drei Daten-Mitglieder + ein reines Meta-Mitglied (zaehlt nicht).
        for (n, dw) in [(1u8, 5000u16), (2, 5000), (3, 5000), (4, 0)] {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: dw,
                generation: 1,
            }))
            .unwrap();
        }
        let add = |sm: &mut StateMachineData, name: &str, factor: u16| {
            sm.apply(&ConfigCmd::AddBucketWithFactor {
                name: name.into(),
                owner: "o".into(),
                created_at: 1,
                factor,
            })
        };
        // < 3 -> abgelehnt (r=2 bietet keinen Ausfallschutz, design.md:282).
        assert!(add(&mut sm, "klein", 2).is_err());
        // > Daten-Mitglieder (3; das Meta-Mitglied zaehlt nicht) ->
        // abgelehnt.
        let err = add(&mut sm, "gross", 4).expect_err("Faktor 4 > 3 Daten-Mitglieder");
        assert!(err.contains("Daten-Mitglieder"), "Grund: {err}");
        // Grenzwert: Faktor == Daten-Mitglieder ist erlaubt.
        add(&mut sm, "rand", 3).expect("Faktor 3 == Daten-Mitglieder");
    }

    #[test]
    fn set_bucket_factor() {
        let mut sm = StateMachineData::default();
        for n in 1..=4u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            }))
            .unwrap();
        }
        sm.apply(&ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // Vorhanden -> Faktor gesetzt; owner/created_at bleiben.
        sm.apply(&ConfigCmd::SetBucketFactor {
            name: "medien".into(),
            factor: 4,
        })
        .expect("SetBucketFactor");
        let b = &sm.shard_map().buckets["medien"];
        assert_eq!((b.factor, b.owner.as_str(), b.created_at), (4, "alice", 7));
        // Unbekanntes Bucket -> abgelehnt, Zustand unveraendert.
        assert!(sm
            .apply(&ConfigCmd::SetBucketFactor {
                name: "fehlt".into(),
                factor: 3,
            })
            .is_err());
        // Ungueltiger Faktor (< 3) -> abgelehnt.
        let err = sm
            .apply(&ConfigCmd::SetBucketFactor {
                name: "medien".into(),
                factor: 2,
            })
            .expect_err("Faktor 2 muss ablehnen");
        assert!(err.contains("factor"), "Grund: {err}");
        assert_eq!(sm.shard_map().buckets["medien"].factor, 4, "unverandert");
        // JSON-Roundtrip (Snapshot-Form).
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back.buckets["medien"].factor, 4);
    }

    #[test]
    fn code_field_stable() {
        // Maschinen-Vertrag (Plan 3, Task 9): jede Ablehnung mündet in einen
        // stabilen Code; der Reason-String bleibt fuer Menschen. Der Apply-
        // Loop fuellt beides — hier ist die Zuordnung gepinnt, den Loop
        // beweisen die HTTP-e2e-Tests (Code im Antwort-Body).
        let mut sm = StateMachineData::default();
        for n in 1..=3u8 {
            sm.apply(&ConfigCmd::Join(PeerWire {
                node_id: NodeId([n; 16]).to_string(),
                public_key: "k".into(),
                addr: format!("127.0.0.1:900{n}"),
                metadata_weight: 5000,
                data_weight: 5000,
                generation: 1,
            }))
            .unwrap();
        }
        let reject = |sm: &mut StateMachineData, cmd: &ConfigCmd| -> String {
            match sm.apply(cmd) {
                Ok(()) => panic!("{} muss ablehnen", cmd),
                Err(reason) => rejection_code(cmd, &reason).to_string(),
            }
        };

        // Bucket-/Benutzer-Faelle.
        sm.apply(&ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddBucket {
                    name: "medien".into(),
                    owner: "bob".into(),
                    created_at: 9,
                }
            ),
            "already_exists"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddBucketWithFactor {
                    name: "klein".into(),
                    owner: "o".into(),
                    created_at: 1,
                    factor: 2,
                }
            ),
            "invalid_factor"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddBucketWithFactor {
                    name: "gross".into(),
                    owner: "o".into(),
                    created_at: 1,
                    factor: 4,
                }
            ),
            "invalid_factor"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SetBucketFactor {
                    name: "fehlt".into(),
                    factor: 3,
                }
            ),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SetBucketFactor {
                    name: "medien".into(),
                    factor: 2,
                }
            ),
            "invalid_factor"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::RemoveBucket {
                    name: "fehlt".into()
                }
            ),
            "not_found"
        );
        let user = nodaric_s3::generate_user();
        sm.apply(&ConfigCmd::S3User {
            access_key: user.access_key.clone(),
            secret: user.secret.clone(),
            removed: false,
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: user.access_key.clone(),
                    secret: user.secret.clone(),
                    removed: false,
                }
            ),
            "already_exists"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: String::new(),
                    secret: String::new(),
                    removed: false,
                }
            ),
            "invalid"
        );
        // Charset-Ablehnung (Plan 5, Task 9) muendet auf invalid — der
        // Reason nennt die erlaubten Zeichen, nicht "fehlt"/"bereits".
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: "AKID/SLASH".into(),
                    secret: "S".into(),
                    removed: false,
                }
            ),
            "invalid"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::S3User {
                    access_key: "fehlt".into(),
                    secret: String::new(),
                    removed: true,
                }
            ),
            "not_found"
        );

        // Shard-Faelle (Ledger T6->T9: Kollision auf der rechten Split-ID =
        // collision_alarm).
        let mother = shard(b"", b"", 1);
        sm.apply(&ConfigCmd::AddShard {
            shard: mother.clone(),
        })
        .unwrap();
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddShard {
                    shard: ShardWire {
                        id: group_id_for_range(b"a"),
                        start: b"b".to_vec(),
                        end: b"z".to_vec(),
                        replicas: rep(1),
                        epoch: 1,
                    },
                }
            ),
            "overlap"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::AddShard {
                    shard: ShardWire {
                        id: mother.id,
                        start: b"z".to_vec(),
                        end: b"zz".to_vec(),
                        replicas: rep(1),
                        epoch: 1,
                    },
                }
            ),
            "already_exists"
        );
        // Gesaete Kollision auf der rechten ID (direkt ins Feld, wie im
        // split_collision-Test).
        sm.shards
            .insert(group_id_for_range(b"m"), shard(b"m", b"n", 1));
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SplitShard {
                    old: mother.id,
                    split_key: b"m".to_vec(),
                    right_replicas: rep(7),
                }
            ),
            "collision_alarm"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SplitShard {
                    old: GroupId(999),
                    split_key: b"x".to_vec(),
                    right_replicas: rep(7),
                }
            ),
            "not_found"
        );
        // split_key ausserhalb der Mutter-Range: bounded Mutter noetig.
        let bounded = shard(b"a", b"m", 1);
        sm.shards.insert(bounded.id, bounded.clone());
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::SplitShard {
                    old: bounded.id,
                    split_key: b"z".to_vec(),
                    right_replicas: rep(7),
                }
            ),
            "invalid_split_key"
        );
        assert_eq!(
            reject(&mut sm, &ConfigCmd::DropShard { id: GroupId(999) }),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::UpdateShardReplicas {
                    group: GroupId(999),
                    replicas: rep(1),
                }
            ),
            "not_found"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::UpdateShardReplicas {
                    group: bounded.id,
                    replicas: [NodeId([1; 16]), NodeId([2; 16]), NodeId([9; 16])],
                }
            ),
            "missing_member"
        );
        assert_eq!(
            reject(
                &mut sm,
                &ConfigCmd::UpdateShardReplicas {
                    group: bounded.id,
                    replicas: [NodeId([1; 16]), NodeId([1; 16]), NodeId([2; 16])],
                }
            ),
            "invalid_replicas"
        );

        // Erfolgs-Codes: Loesch-Kommandos tragen removed_ok, der Rest ok.
        sm.apply(&ConfigCmd::RemoveBucket {
            name: "medien".into(),
        })
        .unwrap();
        assert_eq!(
            success_code(&ConfigCmd::RemoveBucket { name: "x".into() }),
            "removed_ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::DropShard { id: GroupId(1) }),
            "removed_ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::S3User {
                access_key: "k".into(),
                secret: String::new(),
                removed: true,
            }),
            "removed_ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::AddBucket {
                name: "x".into(),
                owner: "o".into(),
                created_at: 1,
            }),
            "ok"
        );
        assert_eq!(
            success_code(&ConfigCmd::AddBucketWithFactor {
                name: "x".into(),
                owner: "o".into(),
                created_at: 1,
                factor: 3,
            }),
            "ok"
        );

        // ConfigResponse: code ist serde-default — aeltere serialisierte
        // Antworten ohne das Feld bleiben lesbar.
        let old: ConfigResponse = serde_json::from_str(r#"{"ok":false,"reason":"x"}"#).unwrap();
        assert_eq!(old.code, None);
        let resp = ConfigResponse {
            ok: false,
            reason: Some("x".into()),
            code: Some("not_found".into()),
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert_eq!(serde_json::from_str::<ConfigResponse>(&json).unwrap(), resp);
    }

    #[test]
    fn type_config_nutzt_16_byte_ids() {
        // Migration P1: C::NodeId ist der raftbase-NodeId (16 Bytes, hex-Serde).
        let id = NodeId([0xab; 16]);
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"{}\"", "ab".repeat(16)));
        let back: NodeId = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
    }

    #[test]
    fn admin_token_hash_ableitung_ist_gekeytes_blake3_hex() {
        // Exakte Vertrags-Ableitung (Plan-Pin): keyed_hash(id als Key,
        // token als Input), Hex. keyed_hash verlangt 32 Byte: die id wird
        // mit Nullen aufgefuellt (echte ids: 16-Zeichen-Hex, keine Kuerzung).
        let h = admin_token_hash("mein-id", "mein-token");
        let mut key = [0u8; 32];
        key[..b"mein-id".len()].copy_from_slice(b"mein-id");
        assert_eq!(
            h,
            blake3::keyed_hash(&key, b"mein-token").to_hex().to_string()
        );
        assert_eq!(h.len(), 64, "64 Hex-Zeichen");
        assert!(h
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        // Deterministisch + id-spezifisch (Keying): gleicher Token, andere id
        // -> anderer Hash (der Login prüft pro token_id).
        assert_eq!(h, admin_token_hash("mein-id", "mein-token"));
        assert_ne!(h, admin_token_hash("andere-id", "mein-token"));
        assert_ne!(h, admin_token_hash("mein-id", "anderer-token"));
    }

    #[test]
    fn admin_token_anlegen_und_revocieren() {
        let mut sm = StateMachineData::default();
        // Anlegen: Record landet mit Hash + Zeitstempel, revoked=false.
        let create = ConfigCmd::AdminToken {
            id: "abcd1234".into(),
            token_hash: admin_token_hash("abcd1234", "klartext"),
            created_at_ms: 1234,
            revoked: false,
        };
        sm.apply(&create).expect("Anlage");
        let rec = &sm.admin_tokens["abcd1234"];
        assert_eq!(rec.token_hash, admin_token_hash("abcd1234", "klartext"));
        assert_eq!(rec.created_at_ms, 1234);
        assert!(!rec.revoked);
        // Insert/Update: gleiche id ueberschreibt den Record.
        sm.apply(&ConfigCmd::AdminToken {
            id: "abcd1234".into(),
            token_hash: "neuer-hash".into(),
            created_at_ms: 5678,
            revoked: false,
        })
        .expect("Update");
        assert_eq!(sm.admin_tokens.len(), 1);
        assert_eq!(sm.admin_tokens["abcd1234"].token_hash, "neuer-hash");
        // Leere Felder -> abgelehnt (invalid).
        let leer = ConfigCmd::AdminToken {
            id: String::new(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: false,
        };
        let err = sm.apply(&leer).expect_err("leere Felder muessen ablehnen");
        assert_eq!(rejection_code(&leer, &err), "invalid");
        // Revoke unbekannter id -> not_found.
        let fehlt = ConfigCmd::AdminToken {
            id: "fehlt".into(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        };
        let err = sm.apply(&fehlt).expect_err("unbekannte id muss ablehnen");
        assert!(err.contains("fehlt"), "Grund: {err}");
        assert_eq!(rejection_code(&fehlt, &err), "not_found");
        // Revoke: Flag setzt; Register-Werte bleiben stehen (Hash/Zeit
        // werden beim Revoke ignoriert — das CLI kennt den Klartext nicht).
        let revoke = ConfigCmd::AdminToken {
            id: "abcd1234".into(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        };
        sm.apply(&revoke).expect("Revoke");
        let rec = &sm.admin_tokens["abcd1234"];
        assert!(rec.revoked);
        assert_eq!(rec.token_hash, "neuer-hash");
        assert_eq!(rec.created_at_ms, 5678);
        // Zweiter Revoke -> abgelehnt (not_found: kein revocierbarer Token).
        let err = sm
            .apply(&revoke)
            .expect_err("doppelter Revoke muss ablehnen");
        assert_eq!(rejection_code(&revoke, &err), "not_found");
        // Erfolgs-Code: ok — Revoke loescht nichts (Record bleibt stehen).
        assert_eq!(success_code(&revoke), "ok");
        // Display nennt nie den Hash (Anti-Ziel: Token/Hash nicht in Logs).
        let shown = create.to_string();
        assert!(shown.contains("abcd1234"), "Display: {shown}");
        assert!(
            !shown.contains(&admin_token_hash("abcd1234", "klartext")),
            "Hash im Display: {shown}"
        );
        // Kommando roundtrippt stabil ueber den Raft-Draht (serde).
        let json = serde_json::to_string(&create).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), create);
    }

    #[test]
    fn admin_token_snapshot_roundtrip() {
        let mut sm = StateMachineData::default();
        for (id, tok, ts) in [("t1", "tok1", 100u64), ("t2", "tok2", 200)] {
            sm.apply(&ConfigCmd::AdminToken {
                id: id.into(),
                token_hash: admin_token_hash(id, tok),
                created_at_ms: ts,
                revoked: false,
            })
            .expect("Anlage");
        }
        sm.apply(&ConfigCmd::AdminToken {
            id: "t1".into(),
            token_hash: String::new(),
            created_at_ms: 0,
            revoked: true,
        })
        .expect("Revoke");
        // Snapshot-/Persistenz-Form: StateMachineData wird direkt serialisiert
        // (SmPersist und der Snapshot-Builder nutzen genau dieses Struct).
        let json = serde_json::to_string(&sm).unwrap();
        let back: StateMachineData = serde_json::from_str(&json).unwrap();
        assert_eq!(back, sm);
        assert!(back.admin_tokens["t1"].revoked);
        assert!(!back.admin_tokens["t2"].revoked);
        assert_eq!(
            back.admin_tokens["t2"].token_hash,
            admin_token_hash("t2", "tok2")
        );
    }

    #[test]
    fn set_bucket_owner_wechselt_und_validiert() {
        let mut sm = StateMachineData::default();
        sm.apply(&ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .unwrap();
        // Erfolg: owner wechselt, created_at/factor bleiben.
        let cmd = ConfigCmd::SetBucketOwner {
            name: "medien".into(),
            owner: "bob".into(),
        };
        sm.apply(&cmd).expect("SetBucketOwner");
        let b = &sm.shard_map().buckets["medien"];
        assert_eq!(
            (b.owner.as_str(), b.created_at, b.factor),
            ("bob", 7, DEFAULT_BUCKET_FACTOR)
        );
        // Unbekanntes Bucket -> not_found.
        let fehlt = ConfigCmd::SetBucketOwner {
            name: "fehlt".into(),
            owner: "bob".into(),
        };
        let err = sm
            .apply(&fehlt)
            .expect_err("unbekanntes Bucket muss ablehnen");
        assert!(err.contains("fehlt"), "Grund: {err}");
        assert_eq!(rejection_code(&fehlt, &err), "not_found");
        // Reihenfolge (Final-Review C2): leerer Owner wird VOR dem Lookup
        // geprueft — unbekanntes Bucket + leerer Owner ist invalid_owner
        // (nicht not_found).
        let leer_fehlt = ConfigCmd::SetBucketOwner {
            name: "fehlt".into(),
            owner: String::new(),
        };
        let err = sm
            .apply(&leer_fehlt)
            .expect_err("leerer owner muss ablehnen");
        assert_eq!(rejection_code(&leer_fehlt, &err), "invalid_owner");
        // Leerer owner -> invalid_owner; Zustand unveraendert.
        let leer = ConfigCmd::SetBucketOwner {
            name: "medien".into(),
            owner: String::new(),
        };
        let err = sm.apply(&leer).expect_err("leerer owner muss ablehnen");
        assert_eq!(rejection_code(&leer, &err), "invalid_owner");
        assert_eq!(sm.shard_map().buckets["medien"].owner, "bob", "unverandert");
        // Erfolgs-Code ok + Kommando roundtrippt ueber den Raft-Draht.
        assert_eq!(success_code(&cmd), "ok");
        let json = serde_json::to_string(&cmd).unwrap();
        assert_eq!(serde_json::from_str::<ConfigCmd>(&json).unwrap(), cmd);
    }

    #[test]
    fn alter_state_ohne_admin_tokens_laedt() {
        // serde-default: aeltere persistierte/Snapshot-Zustaende ohne das
        // Feld admin_tokens bleiben lesbar (Muster: BucketInfo.factor).
        let old: StateMachineData = serde_json::from_str(r#"{"members":{}}"#).unwrap();
        assert!(old.admin_tokens.is_empty());
        // Uebergangszustand Plan 3 -> 4: Buckets da, Tokens noch nicht.
        let alt: StateMachineData = serde_json::from_str(
            r#"{"members":{},"buckets":{"b":{"owner":"o","created_at":1,"factor":3}}}"#,
        )
        .unwrap();
        assert!(alt.admin_tokens.is_empty());
        assert_eq!(alt.buckets["b"].owner, "o");
    }
}
