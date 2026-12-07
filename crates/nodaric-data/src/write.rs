//! Objekt-Schreib- und Lesepipeline (Plan 3, Task 5): der Heart of §A.
//!
//! Ablauf von `put_object` (design-plan3 §A, design.md:49 verbindlich):
//!
//! 1. Body streamen in ≤ 16-MiB-Fragmente; pro Fragment BLAKE3, ueber den
//!    GESAMTEN Strom parallel MD5 (ETag — S3-Single-Part-Regel; Multipart-
//!    `md5-N` kommt mit Task 12).
//! 2. `place()` pro Fragment (Ring-Startpunkt = pro-Objekt-Key, s.u.).
//! 3. Fragment parallel an die r Daten-Nodes via `POST /v1/data/chunk/{hash}`
//!    (T2-Routen, G1-Header) — **alle r** muessen mit 200 antworten (der
//!    Store fsynct vor der Antwort: fsync-Ack). Jeder Fehler/Timeout ->
//!    `WriteError::ReplicaUnavailable` (503-Semantik, kein Teil-Erfolg);
//!    abgelagerte Fragmente bleiben liegen (Abandon, Controller-Ruling):
//!    die Waisen-GC (Task 7) holt nicht referierte Chunks nach der Frist
//!    ein — kein DELETE im Fehlerpfad, weil der Store content-addressed ist.
//! 4. Manifest bauen (Entries in Offset-Reihenfolge, Owner-Sets aus der
//!    Platzierung) und den Manifest-Chunk selbst r-fach replizieren.
//! 5. EIN `client_write` (`MetaCmd::Put`) auf der Meta-Gruppe des Objekts:
//!    Register-Zeile (JSON via `object`-Codec) -> all-applied-Ack (T9-
//!    Muster). Erst dieser Commit macht das Objekt sichtbar.
//!
//! G1/Secret (Ledger-Entscheidung Task 2): die Daten-Routen wiederverwenden
//! das Raft-Secret — EINE Vertrauensdominanz. Der Pipeline-Client ist daher
//! `MetaService::raft_client()`: der authentifizierte Client traegt den
//! `x-nodar-raft`-Header auf jedem Request bereits (network.rs: "Task 5/8
//! bauen damit ihre Clients"). Ein zweites Daten-Secret gibt es bewusst nicht.
//!
//! Replikationsfaktor (Ledger H2 — mit Task 11 geschlossen): `put_object`
//! nimmt den Faktor als Parameter `replication` — die oeffentliche S3-Schicht
//! reicht den `factor` aus dem Bucket-Register (`BucketInfo.factor`, Task 9)
//! weiter; `DEFAULT_REPLICATION = 3` bleibt der dokumentierte Default (Tests,
//! Admin-Route). Der Lesepfad (`get_object`) braucht keinen Faktor: der
//! Manifest-Fetch ist content-addressed (all-nodes), die Fragment-Owner
//! stehen im Manifest (Fixwave B1; Task 8 hat den ungenutzten Param entfernt).
//! Ein Cluster mit weniger als r Knoten ohne Daten-Gewicht lehnt via
//! `PlacementError::NotEnoughDataNodes` ab (kein unterreplizierter Betrieb).
//!
//! Chunk-Keys (design.md:155: "pro Objekt gebildet, nicht global ueber den
//! Content-Hash"): der Platzierungs-Key eines Fragments ist
//! `object_key(bucket, key) ++ u64-be(index)` — pro Objekt, festbreiter
//! Suffix (Injektivitaet ueber (Objekt, index)). Der Storage-Key bleibt der
//! Content-Hash (T1/T2). Der Manifest-Chunk ist die Ausnahme: sein
//! Platzierungs-Key ist INHALTSABGELEITET (`manifest_chunk_key`, s.u. Doku —
//! Abweichung von design.md:155 mit Begruendung).
//!
//! Follower-Verhalten (Task 11): `put_object`/`delete_object` schreiben ueber
//! den LOKALEN Gruppen-Handle (T9-Muster). Auf einem Followern antwortet
//! `client_write` mit ForwardToLeader — strukturiert als
//! `WriteError::Follower`/`DeleteError::Follower` (Key/Wert liegen bereit;
//! ForwardToLeader heisst: abgelehnt VOR dem Append, nichts committet). Die
//! oeffentliche S3-Schicht forwardet diese Zeile genau einmal an die interne
//! G1-Register-Route `/v1/object/register` des Leaders (Haus-Muster,
//! task-10-report §6); die Library selbst bleibt lokal. `get_object`/
//! `head_object` lesen linearisierbar (ReadIndex) — am Follow ->
//! `ReadError::Meta` (Leader-Routing der Reads waere ein Proxy-Pfad; 503 ist
//! hier die wiederholbare Antwort).
//!
//! Reading back: `get_object` ist die minimale Library-Variante fuer die
//! T5-e2e (Register -> Manifest -> Fragmente ueber die Owner, BLAKE3-
//! Verifikation); Task 11 formalisiert die S3-Oberflaeche (Range, Streaming,
//! Header). Bewusst in `write.rs` (ein Objekt-Modul bis T11) — kein eigenes
//! `read.rs`.
//!
//! Loeschen (Task 6): `delete_object` loescht NUR die Register-Zeile (ein
//! linearisierbarer `MetaCmd::Delete` + all-applied-Ack) — die Chunk-/
//! Manifest-Loeschung delegiert an die Waisen-GC (Task 7), weil der Store
//! content-addressed ist und ein blindes Chunk-DELETE fremde lebende Objekte
//! schaedigen koennte (Ledger H1; Details an `delete_object`).

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::{future::join_all, AsyncRead, AsyncReadExt};
use md5::{Digest, Md5};
use nodaric_meta::{
    manifest_bytes, meta_group_key, object_key, parse_register, register_bytes, Manifest,
    ManifestEntry, MetaCmd, MetaService, NodeId, ObjectRegister,
};
use openraft::async_runtime::WatchReceiver;
use openraft::{LinearizerOption, ReadPolicy};

use crate::placement::{self, Candidate};
use crate::ChunkStore;

/// Fragment-Groesse: 16 MiB (design.md:49, verbindlich).
pub const FRAGMENT_SIZE: usize = 16 * 1024 * 1024;

/// Dokumentierter Default-Faktor (design.md:164): 3. Der echte Faktor pro
/// Objekt-Operation kommt aus dem Bucket-Register (Ledger H2, Task 11:
/// `put_object`-Parameter `replication`; der Lesepfad ist faktor-frei,
/// Task 8).
pub const DEFAULT_REPLICATION: usize = 3;

/// Einzel-Request-Frist gegen die Daten-Nodes (POST/GET): ein haengender
/// Knoten darf die Pipeline nicht aufhalten; Connection-Refused (toter Knoten)
/// kommt sofort durch.
const REPLICA_TIMEOUT: Duration = Duration::from_secs(10);

/// Frist fuer `client_write` und den all-applied-Ack (T9-Budget: je 2 s).
const META_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const META_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Text des Fehlers nach ack-Abbruch: der Eintrag KANN committet sein — ein
/// Retry mit gleichem Key/Wert ist idempotent (gleiche Zusage wie T9).
const RETRY_NOTE: &str = "write may be committed - retry same key/value is idempotent";

// ---------------------------------------------------------------------------
// Daten-Ring (Ledger-Ruling Task 5: RingInfo wird HIER definiert).
// ---------------------------------------------------------------------------

/// Ein Mitglied des Daten-Rings — die committete Config-Mitgliedschaft
/// (`PeerWire`) in Platzierungs-Form.
#[derive(Debug, Clone)]
pub struct RingMember {
    /// raftbase-NodeId (byte-identisch zu `placement::NodeId`; Konversion per
    /// Tuple-Feld, T3-Uebergabe).
    pub node_id: NodeId,
    /// Public Key WORTVERSTAENDLICH aus `PeerWire`: Base64, nicht Hex
    /// (Ledger M1, Task 3) — `keyspace_token` bekommt ihn unveraendert.
    pub public_key: String,
    /// RPC-Adresse (die Daten-Routen laufen auf demselben Listener).
    pub addr: String,
    /// Daten-Gewicht aus `PeerWire`; 0 heisst "nie waehlen".
    pub data_weight: u16,
}

/// Daten-Ring fuer die Platzierung: Cluster-ID plus Mitglieder.
///
/// Konstruktions-QUELLE (im Report dokumentiert): die committete
/// Config-Mitgliedschaft — kanonische Runtime-Quelle ist
/// `ConfigRole::local_shard_map()` (lokal angewandte Config-SM; dieselbe Map,
/// die der Node-Watcher zum MetaService syncnt). `cluster_id` stammt aus der
/// `[cluster]`-Config (`NodeConfig::cluster::id` — der Join-Token traegt
/// denselben Wert).
#[derive(Debug, Clone)]
pub struct RingInfo {
    pub cluster_id: String,
    pub members: Vec<RingMember>,
}

impl RingInfo {
    /// Platzierungskandidaten (T3): Token je Mitglied via `keyspace_token`;
    /// der Public Key geht wortverstaendlich durch (Base64 — Ledger M1).
    pub fn candidates(&self) -> Vec<Candidate> {
        self.members
            .iter()
            .map(|m| Candidate {
                id: placement::NodeId(m.node_id.0),
                token: placement::keyspace_token(&self.cluster_id, &m.public_key),
                data_weight: m.data_weight,
            })
            .collect()
    }

    /// RPC-Adresse eines Mitglieds; `None` = unbekannt (interne Inkonsistenz —
    /// Owner stammen aus derselben Kandidatenliste).
    pub fn addr_of(&self, id: NodeId) -> Option<&str> {
        self.members
            .iter()
            .find(|m| m.node_id == id)
            .map(|m| m.addr.as_str())
    }
}

// ---------------------------------------------------------------------------
// Schreib-Pipeline
// ---------------------------------------------------------------------------

/// Abhaengigkeiten der Schreib-Pipeline (Ledger-Ruling Task 5).
///
/// `data`: der lokale Chunk-Store — die Pipeline spricht alle Owner per HTTP
/// (einschliesslich dieses Knotens), deshalb nutzt sie das Feld in v1 nicht;
/// es ist reserviert fuer T12 (Part-Verifikation gegen den Chunk-Store) und
/// T14 (Rebuild-Quellen).
pub struct WriteDeps {
    pub meta: Arc<MetaService>,
    pub data: Arc<ChunkStore>,
    pub ring: RingInfo,
}

/// Ergebnis eines gueltigen `put_object`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutResult {
    /// ETag = MD5-Hex des GESAMTEN Inhalts (S3-Single-Part-Regel; Multipart-
    /// `md5-N` ist Task 12).
    pub etag: String,
    /// Gesamtgroesse in Bytes.
    pub size: u64,
    /// Raft-Log-Index des Register-Commits (T9-Konvention: version =
    /// Log-Index; ein identischer Retry hebt ihn).
    pub version: u64,
    /// Erstellungszeit des Register-Eintrags in ms seit der Epoch —
    /// Last-Modified-Quelle fuer HEAD/GET/CopyObject-Antwort (Task 11).
    pub mtime_ms: u64,
}

/// Byte-Range eines GETs (S3-Form: inclusive Enden wie das HTTP-Format).
/// Der Leser loest sie gegen die Register-Groesse auf — unerfuellbar ->
/// `ReadError::InvalidRange` (S3-Semantik 416).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `bytes=a-b` — beide Enden inklusiv.
    FromTo(u64, u64),
    /// `bytes=a-` — bis zum Ende.
    From(u64),
    /// `bytes=-n` — die letzten n Bytes.
    Suffix(u64),
}

/// Fehler der Schreib-Pipeline.
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// NUL in bucket oder key (T9-Regel: `object_key` ist nur ohne NUL-Bytes
    /// injektiv — die oeffentliche API lehnt solche Eingaben mit 400 ab).
    #[error("bucket und key duerfen kein NUL-Byte enthalten")]
    InvalidKey,

    /// Lesefehler auf dem Body-Stream.
    #[error("body-stream: {0}")]
    Body(#[source] std::io::Error),

    /// Platzierung nicht moeglich (zu wenige Knoten mit Daten-Gewicht).
    #[error("platzierung: {0}")]
    Placement(#[source] placement::PlacementError),

    /// Ein der r Replikate ist fehlgeschlagen/timeout (503-Semantik: kein
    /// Teil-Erfolg; abgelagerte Fragmente/Manifest bleiben liegen — Abandon,
    /// Waisen-GC Task 7 — der Register-Commit wurde NICHT ausgefuehrt).
    #[error("replikat nicht erreichbar: {0}")]
    ReplicaUnavailable(String),

    /// Meta-Ebene: kein Shard, keine lokale Gruppe, Raft-Fehler oder Ack-
    /// Abbruch. Ein fehlgeschlagener Schreibversuch KANN committet sein
    /// (Retry-Hinweis in der Meldung).
    #[error("meta: {0}")]
    Meta(String),

    /// Register-Commit auf einem FOLLOWER (ForwardToLeader — openraft lehnt
    /// den Entry VOR dem Append ab, also ist nichts committet). Die
    /// oeffentliche HTTP-Schicht (Task 11) forwardet Key/Wert genau einmal
    /// an die G1-Register-Route des Leaders; die Library bleibt lokal.
    #[error("meta: follower (leader {leader:?}); register-Zeile bereit zum Forward")]
    Follower {
        key: Vec<u8>,
        value: Vec<u8>,
        leader: Option<NodeId>,
    },
}

/// Ergebnis eines Register-Commits (`commit_register`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegisterCommit {
    /// SM-Version des Commits (T9-Konvention wie `PutResult::version`).
    pub version: u64,
    /// Beim Delete: existierte die Zeile (Put: irrelevant).
    pub existed: bool,
}

/// Platzierungs-Key des Manifest-Chunks: BLAKE3("nodaric:manifest:" ||
/// manifest_hash).
///
/// INHALTSABGELEITET, nicht pro Objekt — dokumentierte Abweichung von
/// design.md:155 (Brief Task 5 erlaubt die Wahl): das Register traegt nur den
/// `manifest_hash`, damit ein Leser die Platzierung nachrechnen und den
/// Manifest-Chunk wiederfinden kann — ein Manifest kann seine eigenen Owner
/// nicht festhalten (Chicken-and-Egg; das T4-Schema ist strict). Gleicher
/// Inhalt -> gleicher Key -> deterministische Owner ueberall.
pub fn manifest_chunk_key(manifest_hash: &[u8; 32]) -> Vec<u8> {
    let mut h = blake3::Hasher::new();
    h.update(b"nodaric:manifest:");
    h.update(manifest_hash);
    h.finalize().as_bytes().to_vec()
}

/// Platzierungs-Key des Fragments `index`: `object_key(bucket, key) ++
/// u64-be(index)` — pro Objekt (design.md:155), Suffix fester Breite haelt
/// die Kodierung injektiv ueber (Objekt, index). NICHT der Storage-Key (der
/// ist der Content-Hash, T1/T2).
fn fragment_chunk_key(bucket: &str, key: &str, index: u64) -> Vec<u8> {
    let mut out = object_key(bucket, key);
    out.extend_from_slice(&index.to_be_bytes());
    out
}

/// Streamt `body` in ≤ 16-MiB-Fragmente und repliziert sie; liefert das
/// Ergebnis von `put_object`. Siehe Modul-Doku fuer den Ablauf.
/// `replication`: Faktor aus dem Bucket-Register (Ledger H2, Task 11) —
/// Fragment- UND Manifest-Platzierung nutzen denselben Wert; die Owner
/// stehen im Manifest und werden beim Lesen direkt abgerufen (der
/// Lesepfad braucht den Faktor nicht, Task 8).
pub async fn put_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    mut body: impl AsyncRead + Unpin,
    content_type: Option<String>,
    replication: usize,
) -> Result<PutResult, WriteError> {
    // NUL-Regel an der API-Grenze (T9): object_key ist nur ohne NUL-Bytes
    // injektiv. Die S3-Schicht validiert zusaetzlich; die Library wehrt ab.
    if bucket.contains('\0') || key.contains('\0') {
        return Err(WriteError::InvalidKey);
    }
    // G1: der authentifizierte Meta-Client traegt das Raft-Secret (eine
    // Vertrauensdominanz, Ledger T2) — fuer die Daten-Routen dieselbe Dom.
    let client = deps.meta.raft_client();
    let candidates = deps.ring.candidates();

    // (1) Streamen in Fragmente: MD5 ueber den ganzen Strom (ETag), BLAKE3
    // je Fragment.
    let mut md5 = Md5::new();
    let mut entries: Vec<ManifestEntry> = Vec::new();
    let mut size = 0u64;
    let mut buf = vec![0u8; FRAGMENT_SIZE];
    let mut index = 0u64;
    loop {
        let mut fill = 0usize;
        while fill < FRAGMENT_SIZE {
            let n = body
                .read(&mut buf[fill..])
                .await
                .map_err(WriteError::Body)?;
            if n == 0 {
                break;
            }
            fill += n;
        }
        if fill == 0 {
            break; // Stream-Ende (ggf. sofort: leeres Objekt -> 0 Fragmente).
        }
        let frag = &buf[..fill];
        md5.update(frag);
        let mut hasher = blake3::Hasher::new();
        hasher.update(frag);
        let hash = *hasher.finalize().as_bytes();

        // (2) Platzierung pro Fragment (Ring-Startpunkt = Objekt-Key + index).
        // Konversion placement::NodeId -> raftbase-NodeId per Tuple-Feld
        // (byte-identisch, T3-Uebergabe).
        let chunk_key = fragment_chunk_key(bucket, key, index);
        let owners: Vec<NodeId> = placement::place(&chunk_key, &candidates, replication)
            .map_err(WriteError::Placement)?
            .into_iter()
            .map(|o| NodeId(o.0))
            .collect();

        // (3) Parallel an die r Daten-Nodes — alle muessen fsyncen.
        if let Err(e) = replicate_to_owners(client, &deps.ring, &hash, frag, &owners).await {
            // Controller-Ruling (Task 5): fehlgeschlagene Puts lassen ihre
            // Fragmente liegen (Abandon); die Waisen-GC (Task 7) holt nicht
            // referierte Chunks nach der Frist ein. Kein DELETE hier: der
            // Store ist content-addressed und ein Schwest-Objekt kann
            // denselben Chunk referenzieren (identische Fragmente von
            // restic/rsync sind normal).
            return Err(WriteError::ReplicaUnavailable(format!(
                "fragment {index}: {e}"
            )));
        }
        entries.push(ManifestEntry {
            offset: size,
            len: fill as u64,
            hash,
            owners,
        });
        size += fill as u64;
        index += 1;
    }

    // (4) Manifest (Entries in Offset-Reihenfolge — der Strom schreibt so)
    // und seine r-fache Replikation.
    let manifest = Manifest {
        version: 1,
        prev: None,
        entries,
    };
    let manifest_content = manifest_bytes(&manifest);
    let manifest_hash = *blake3::hash(&manifest_content).as_bytes();
    let mkey = manifest_chunk_key(&manifest_hash);
    let mowners: Vec<NodeId> = placement::place(&mkey, &candidates, replication)
        .map_err(WriteError::Placement)?
        .into_iter()
        .map(|o| NodeId(o.0))
        .collect();
    if let Err(e) = replicate_to_owners(
        client,
        &deps.ring,
        &manifest_hash,
        &manifest_content,
        &mowners,
    )
    .await
    {
        // Wie beim Fragment-Pfad: Abandon statt DELETE — die Waisen-GC
        // (Task 7) holt auch den Manifest-Chunk auf, wenn kein Register ihn
        // referenziert.
        return Err(WriteError::ReplicaUnavailable(format!(
            "manifest-chunk: {e}"
        )));
    }

    // (5) EIN linearisierbarer Register-Commit (T9-Muster — geteilt mit der
    // G1-Register-Route; Follower -> WriteError::Follower mit Zeile).
    let register = ObjectRegister {
        size,
        etag: md5_hex(md5),
        manifest_hash,
        mtime_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0),
        content_type,
    };
    let key_bytes = object_key(bucket, key);
    let cmd = MetaCmd::Put {
        key: key_bytes,
        value: register_bytes(&register),
    };
    let commit = commit_register(&deps.meta, cmd).await?;
    Ok(PutResult {
        etag: register.etag,
        size,
        version: commit.version,
        mtime_ms: register.mtime_ms,
    })
}

/// EIN Register-Commit im T9-Muster: Route -> gepinnte Gruppe ->
/// `client_write` mit Frist -> all-applied-Ack. Geteilt zwischen
/// `put_object` (Schritt 5), `delete_object` (Schritt 2) und der internen
/// G1-Register-Route des Knotens (Task 11 — das Forward-Ziel, wenn ein
/// Objekt-Write auf einem Meta-FOLLOWER anlief; die Route leitet selbst
/// NICHT weiter, Ein-Versuch-Muster wie task-10-report §6).
///
/// Fehler: `WriteError::Meta` (inkl. Retry-Note — der Commit KANN
/// committet sein) oder `WriteError::Follower` (ForwardToLeader: abgelehnt
/// VOR dem Append, nichts committet; Key/Wert liegen bereit).
pub async fn commit_register(
    meta: &MetaService,
    cmd: MetaCmd,
) -> Result<RegisterCommit, WriteError> {
    let (key, value) = match &cmd {
        MetaCmd::Put { key, value } => (key.clone(), value.clone()),
        MetaCmd::Delete { key } => (key.clone(), Vec::new()),
    };
    // Retry-Note je Kommando (Schreib- vs. Loesch-Semantik).
    let retry_note = if matches!(cmd, MetaCmd::Delete { .. }) {
        DELETE_RETRY_NOTE
    } else {
        RETRY_NOTE
    };
    let gid = meta.route(&key).ok_or_else(|| {
        WriteError::Meta("kein shard fuer den objektschluessel (map leer?)".into())
    })?;
    let raft = meta.pinned_group(gid).await.ok_or_else(|| {
        WriteError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))
    })?;
    let resp = match tokio::time::timeout(META_WRITE_TIMEOUT, raft.client_write(cmd)).await {
        Err(_) => return Err(WriteError::Meta(format!("write ack timeout: {retry_note}"))),
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            // Follow: strukturiert — die oeffentliche S3-Schicht (Task 11)
            // forwardet Key/Wert genau einmal an den Leader.
            return match e.forward_to_leader() {
                Some(fwd) => Err(WriteError::Follower {
                    key,
                    value,
                    leader: fwd.leader_id,
                }),
                None => Err(WriteError::Meta(format!(
                    "meta-gruppe {gid:?}: {e}; {retry_note}"
                ))),
            };
        }
    };
    // All-applied-Ack (T9): alle Replikate muessen applied >= Schreib-Index
    // melden. Adressen wie im T9-Handler: committete Map, sonst die
    // committete Mitgliedschaft der Gruppe selbst.
    let target = resp.log_id.index();
    let addrs: Vec<String> = match meta.shard(gid) {
        Some(shard) => shard
            .replicas
            .iter()
            .map(|r| meta.member_addr(*r).unwrap_or_default())
            .collect(),
        None => raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .nodes()
            .map(|(_id, node)| node.addr.clone())
            .collect(),
    };
    if !nodaric_meta::api::wait_all_applied(
        meta.raft_client(),
        &meta_group_key(gid),
        &addrs,
        target,
        META_ACK_TIMEOUT,
    )
    .await
    {
        return Err(WriteError::Meta(format!(
            "all-applied ack timeout: {retry_note}"
        )));
    }
    Ok(RegisterCommit {
        version: resp.data.version,
        existed: resp.data.existed,
    })
}

/// Register-Commit OHNE all-applied-Ack (Task 15 — Rebuild): identisch zu
/// [`commit_register`] bis zum `client_write`, aber es wird NICHT auf den
/// all-applied-Ack aller Replikate gewartet. Grund: ein Rebuild committet
/// genau waehrend ein Replikat TOt ist (der Grund fuer den Job) — ein
/// all-applied-Ack wuerde auf das tote Replikat bis zum Timeout warten und
/// den (bereits committeten) Commit als Err melden. Ein committeter Commit
/// (Quorum + Leader applied) wird linearisierbaren Reads (ReadIndex) nie
/// verborgen; Apply-Lag auf Followern verzoegert nur den naechsten Retry um
/// einen Takt (Prazedenz: `gc_chunks::delete_sm_row`). Fehler: wie
/// `commit_register` (`WriteError::Meta` / `WriteError::Follower`).
pub async fn commit_register_quorum(
    meta: &MetaService,
    cmd: MetaCmd,
) -> Result<RegisterCommit, WriteError> {
    let (key, value) = match &cmd {
        MetaCmd::Put { key, value } => (key.clone(), value.clone()),
        MetaCmd::Delete { key } => (key.clone(), Vec::new()),
    };
    let retry_note = if matches!(cmd, MetaCmd::Delete { .. }) {
        DELETE_RETRY_NOTE
    } else {
        RETRY_NOTE
    };
    let gid = meta.route(&key).ok_or_else(|| {
        WriteError::Meta("kein shard fuer den objektschluessel (map leer?)".into())
    })?;
    let raft = meta.pinned_group(gid).await.ok_or_else(|| {
        WriteError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))
    })?;
    let resp = match tokio::time::timeout(META_WRITE_TIMEOUT, raft.client_write(cmd)).await {
        Err(_) => return Err(WriteError::Meta(format!("write ack timeout: {retry_note}"))),
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            return match e.forward_to_leader() {
                Some(fwd) => Err(WriteError::Follower {
                    key,
                    value,
                    leader: fwd.leader_id,
                }),
                None => Err(WriteError::Meta(format!(
                    "meta-gruppe {gid:?}: {e}; {retry_note}"
                ))),
            };
        }
    };
    Ok(RegisterCommit {
        version: resp.data.version,
        existed: resp.data.existed,
    })
}

// ---------------------------------------------------------------------------
// Lese-Pipeline (Task 5 minimal, Task 11 formalisiert: head_object,
// Range-Lesung, Bucket-Faktor).
// ---------------------------------------------------------------------------

/// Vollstaendige Lesung eines Objekts.
#[derive(Debug, Clone)]
pub struct ObjectData {
    /// Register-Zeile der Meta-SM (die einzige Wahrheit, design.md:73).
    pub register: ObjectRegister,
    /// Manifest-Chunk (streng geparst, Hash verifiziert).
    pub manifest: Manifest,
    /// Konkatenierte Fragment-Bytes in Offset-Reihenfolge.
    pub bytes: Vec<u8>,
    /// Aufgeloeste ABSOLUTE Range der `bytes` (inkklusive Enden); `None` =
    /// ganzer Inhalt (Task 11: die S3-Schicht braucht sie fuer
    /// Content-Range — der Knoten kennt die Objekt-Groesse nicht).
    pub range: Option<(u64, u64)>,
}

/// Fehler der Lese-Pipeline.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// NUL in bucket oder key (T9-Regel).
    #[error("bucket und key duerfen kein NUL-Byte enthalten")]
    InvalidKey,

    /// Keine Register-Zeile (S3-404-Semantik).
    #[error("objekt nicht vorhanden: {0}")]
    NotFound(String),

    /// Meta-Lesung fehlgeschlagen (kein Shard, keine lokale Gruppe, Follow,
    /// Raft-Fehler).
    #[error("meta-lesung: {0}")]
    Meta(String),

    /// Manifest-Chunk oder Fragment bei keinem (gemeldeten) Owner erreichbar.
    #[error("chunk nicht erreichbar: {0}")]
    ChunkUnavailable(String),

    /// Bytes weichen vom Schema/Hash ab (Korruption oder fremde Daten).
    #[error("beschaedigt: {0}")]
    Corrupt(String),

    /// Unerfuellbare Range (Start hinter dem Objekt-Ende, leeres Suffix) —
    /// S3-Semantik 416 InvalidRange (Task 11).
    #[error("range nicht erfuellbar")]
    InvalidRange,
}

/// Reine Register-Lesung (HeadObject, Task 11): linearisierbar wie der
/// T9-GET (ReadIndex bestaetigt die Fuehrung per Quorum-Rundflug am Leader),
/// aber OHNE Manifest-/Chunk-Fetch — HEAD braucht nur die Register-Zeile
/// (s3fs-Attribut-Caching).
///
/// Follow-Verhalten: die Lesung laeuft am lokalen Handle — ein Follow
/// antwortet mit `ReadError::Meta` (503-Semantik, wiederholbar).
pub async fn head_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<ObjectRegister, ReadError> {
    if bucket.contains('\0') || key.contains('\0') {
        return Err(ReadError::InvalidKey);
    }
    let key_bytes = object_key(bucket, key);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| ReadError::Meta("kein shard fuer den objektschluessel".into()))?;
    let handle = deps.meta.pinned_handle(gid).await.ok_or_else(|| {
        ReadError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))
    })?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| {
            ReadError::Meta(format!(
                "linearisierbare lesung: {e} (follower? Leader-Routing der Reads waere ein Proxy-Pfad)"
            ))
        })?;
    let value = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| ReadError::Meta(format!("state-machine: {e}")))?
        .ok_or_else(|| ReadError::NotFound(key.to_string()))?;
    parse_register(&value.value).map_err(|e| ReadError::Corrupt(format!("register-zeile: {e}")))
}

/// Liest ein Objekt: Register-Zeile (linearisierbar, T9-GET-Muster —
/// `head_object`) -> Manifest-Chunk (content-addressed von ALLEN Daten-
/// Knoten — s. `fetch_manifest_for_read`) -> Fragmente ueber die im
/// Manifest festgehaltenen Owner (BLAKE3-verifiziert).
///
/// `range`: optional — nur die Fragmente, die [start, ende] schneiden,
/// werden geholt und uber Chunk-Grenzen hinweg geslicet (Task 11);
/// unerfuellbar -> `ReadError::InvalidRange` (416). Kein
/// Replikationsfaktor: der Manifest-Fetch ist content-addressed (all-nodes,
/// Fixwave B1) und die Fragment-Owner stehen im Manifest — der Lesepfad
/// braucht den Bucket-Faktor nicht (Task 8).
pub async fn get_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    range: Option<ByteRange>,
) -> Result<ObjectData, ReadError> {
    let register = head_object(deps, bucket, key).await?;
    get_object_with_register(deps, register, range).await
}

/// Wie `get_object`, aber mit bereits gelesener Register-Zeile — Manifest-
/// Fetch, Range-Aufloesung und Fragment-Montage laufen identisch. Task 13:
/// Read-Forwarding liest die Zeile auf einem Meta-Follower ueber den Leader
/// (G1-Route) und montiert dann hier lokal (der Daten-Ring ist
/// knotenuebergreifend — nur die Register-Lesung braucht den Leader).
///
/// Kein Replikationsfaktor (Task 8): der Manifest-Fetch ist content-
/// addressed; der Hint (Task 7) rechnet die Platzierung intern mit r=1 nach
/// (nicht-authoritativ), der Fallback probeiert alle Daten-Knoten (Drift-
/// Toleranz, s. `fetch_manifest_for_read`).
pub async fn get_object_with_register(
    deps: &WriteDeps,
    register: ObjectRegister,
    range: Option<ByteRange>,
) -> Result<ObjectData, ReadError> {
    // Manifest-Chunk: HINT zuerst (Task 7: gegen den aktuellen Ring
    // nachgerechnete Platzierung, nicht-authoritativ), dann content-
    // addressed Fetch von ALLEN Daten-Knoten (Muster Task 14 §2 /
    // gc_chunks) — der Fallback ist bewusst NICHT nur die nachgerechnete
    // Platzierung: bei Mitgliedschafts-Drift (oder SetBucketFactor) kann die
    // Platzierung vom echten Traeger streuen (Ledger H4) und das Manifest waere
    // via S3 GET/HEAD unerreichbar, obwohl ein ueberlebender Knoten es traegt.
    let manifest =
        fetch_manifest_for_read(deps.meta.raft_client(), &deps.ring, &register.manifest_hash)
            .await
            .map_err(ReadError::ChunkUnavailable)?;

    // Range gegen die Register-Groesse aufloesen (416 = unerfuellbar).
    let (start, end) = resolve_range(range, register.size)?;

    // Fragmente in Manifest-Reihenfolge (Put-Vertrag: offset-aufwaerts);
    // jeder Owner-Eintrag ist bei der Platzierung festgehalten (E13). Nur
    // Fragmente, die die Range schneiden, werden geholt (Task 11: Range
    // quer ueber Chunk-Grenzen — Slice pro Treffer). Kappe bei 1 GiB: ein
    // beschaedigtes Register mit riesiger size darf keine Riesen-Allokation
    // ausloesen (extend waechst bei Bedarf).
    let mut bytes = Vec::with_capacity((end - start).min(1 << 30) as usize);
    for entry in &manifest.entries {
        let entry_end = entry.offset + entry.len;
        if entry.offset >= end || entry_end <= start {
            continue; // Fragment liegt nicht in der Range — kein Fetch.
        }
        let frag = fetch_chunk(
            deps.meta.raft_client(),
            &deps.ring,
            &entry.hash,
            &entry.hash,
            &entry.owners,
        )
        .await
        .map_err(ReadError::ChunkUnavailable)?;
        if frag.len() as u64 != entry.len {
            return Err(ReadError::Corrupt(format!(
                "fragment bei offset {}: laenge {} != manifest {}",
                entry.offset,
                frag.len(),
                entry.len
            )));
        }
        let from = (start.max(entry.offset) - entry.offset) as usize;
        let to = (end.min(entry_end) - entry.offset) as usize;
        bytes.extend_from_slice(&frag[from..to]);
    }
    let want = if range.is_none() {
        register.size
    } else {
        end - start
    };
    if bytes.len() as u64 != want {
        return Err(ReadError::Corrupt(format!(
            "gesamtgroesse {} != erwartet {}",
            bytes.len(),
            want
        )));
    }
    Ok(ObjectData {
        register,
        manifest,
        bytes,
        // Absolute Slice-Grenze (inklusiv) fuer die S3-Schicht; ohne
        // Range-Wunsch: None (ganzer Inhalt, 200-Antwort).
        range: range.map(|_| (start, end.saturating_sub(1))),
    })
}

/// Range -> (start, ende_exklusiv) gegen die Objekt-Groesse; unerfuellbare
/// Lage -> `ReadError::InvalidRange` (S3-416-Semantik).
fn resolve_range(range: Option<ByteRange>, size: u64) -> Result<(u64, u64), ReadError> {
    match range {
        None => Ok((0, size)),
        Some(ByteRange::FromTo(a, b)) => {
            if a >= size || a > b {
                return Err(ReadError::InvalidRange);
            }
            Ok((a, b.min(size - 1) + 1))
        }
        Some(ByteRange::From(a)) => {
            if a >= size {
                return Err(ReadError::InvalidRange);
            }
            Ok((a, size))
        }
        Some(ByteRange::Suffix(n)) => {
            if n == 0 || size == 0 {
                return Err(ReadError::InvalidRange);
            }
            Ok((size.saturating_sub(n), size))
        }
    }
}

// ---------------------------------------------------------------------------
// Loesch-Pipeline (Plan 3, Task 6).
// ---------------------------------------------------------------------------

/// Fehler der Loesch-Pipeline.
#[derive(Debug, thiserror::Error)]
pub enum DeleteError {
    /// NUL in bucket oder key (T9-Regel: `object_key` ist nur ohne NUL-Bytes
    /// injektiv — die oeffentliche API lehnt solche Eingaben mit 400 ab).
    #[error("bucket und key duerfen kein NUL-Byte enthalten")]
    InvalidKey,

    /// Meta-Ebene: kein Shard, keine lokale Gruppe, Raft-Fehler oder Ack-
    /// Abbruch. Ein fehlgeschlagener Loeschversuch KANN committet sein
    /// (Retry-Hinweis in der Meldung; ein Retry ist idempotent: das Objekt
    /// bleibt weg).
    #[error("meta: {0}")]
    Meta(String),

    /// Loesch-Vorgang auf einem FOLLOWER (Vor-Lesen oder Commit —
    /// ForwardToLeader). Die oeffentliche HTTP-Schicht (Task 11) forwardet
    /// den Delete genau einmal an den Leader (G1-Register-Route).
    #[error("meta: follower (leader {leader:?})")]
    Follower {
        key: Vec<u8>,
        leader: Option<NodeId>,
    },
}

/// Retry-Hinweis nach ack-Abbruch im Loeschen: der Delete KANN committet
/// sein — ein Retry meldet dann `false` (das Objekt ist weg), hebt nichts
/// wieder her (Analogon zu `RETRY_NOTE` fuer den Schreibpfad;
/// `commit_register` waehlt je nach Kommando).
const DELETE_RETRY_NOTE: &str = "delete may be committed - retry is idempotent";

/// Loescht ein Objekt: die Register-Zeile ist die Wahrheit (design.md:73) —
/// EIN linearisierbarer `MetaCmd::Delete`-Commit + all-applied-Ack (T5/T9-
/// Muster). Liefert `true`, wenn das Objekt existierte (Register-Zeile war
/// vorhanden und der Delete committet), `false` wenn es fehlte (keine
/// Nebenwirkung, kein Commit).
///
/// **Loesch-Regel (Ledger H1): Register-only.** Der Store ist content-
/// addressed (Storage-Key = Content-Hash): identische Fragmente
/// unterschiedlicher Objekte teilen dieselbe Datei. Ein Chunk-DELETE hier
/// koennte Daten zerstoeren, die ein ANDERES lebendes Register referenziert
/// — design.md:157 ("loescht genau seine Chunks") ist ohne Refcount unwahr.
/// Die einzig korrekte fruehe Regel ("nur Chunks loeschen, die kein
/// anderes lebendes Register referenziert") ist ein Referenz-Scan ueber alle
/// Shard-Gruppen — genau die Orphan-GC von Task 7 (Referenz-Scan + Grace als
/// Schutz vor In-Flight-Writes). Fragment- und Manifest-Chunks werden deshalb
/// HIER NICHT geloescht; die GC holt sie als Waisen nach der Frist ein. Der
/// Register-Weg ist die Wahrheit: nach dem Delete sind Get/List 404.
///
/// Follow-Verhalten (Task 11): wie `put_object` laeuft der Commit ueber den
/// lokalen Gruppen-Handle — ein Follow liefert `DeleteError::Follower`
/// (Vor-Lesen oder Commit); die oeffentliche S3-Schicht forwardet den
/// Delete genau einmal an den Leader (G1-Register-Route).
pub async fn delete_object(deps: &WriteDeps, bucket: &str, key: &str) -> Result<bool, DeleteError> {
    // NUL-Regel an der API-Grenze (T9), wie bei put/get.
    if bucket.contains('\0') || key.contains('\0') {
        return Err(DeleteError::InvalidKey);
    }
    let key_bytes = object_key(bucket, key);
    let gid = deps.meta.route(&key_bytes).ok_or_else(|| {
        DeleteError::Meta("kein shard fuer den objektschluessel (map leer?)".into())
    })?;

    // (1) Linearisierbar Existenz-Lesen (T9-GET-Muster: ReadIndex bestaetigt
    // die Fuehrung per Quorum-Rundflug am Leader). Der Wert selbst wird nicht
    // gebraucht — ob die Zeile da ist, entscheidet ueber `true`/`false`.
    // Follow (Task 11): strukturiert — die oeffentliche Schicht forwardet.
    let handle = deps.meta.pinned_handle(gid).await.ok_or_else(|| {
        DeleteError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))
    })?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| match e.forward_to_leader() {
            Some(fwd) => DeleteError::Follower {
                key: key_bytes.clone(),
                leader: fwd.leader_id,
            },
            None => DeleteError::Meta(format!(
                "linearisierbare lesung: {e} (follower? Leader-Routing der Loeschung waere ein Proxy-Pfad)"
            )),
        })?;
    let present = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| DeleteError::Meta(format!("state-machine: {e}")))?
        .is_some();
    if !present {
        // Fehlt: keine Nebenwirkung, kein Commit.
        return Ok(false);
    }

    // (2) Register-Zeile: EIN linearisierbarer Delete-Commit (T5-Schreib-
    // Muster + all-applied-Ack — geteilt mit put_object und der
    // G1-Register-Route; Follower -> DeleteError::Follower).
    let cmd = MetaCmd::Delete { key: key_bytes };
    match commit_register(&deps.meta, cmd).await {
        Ok(_) => {}
        Err(WriteError::Follower { key, leader, .. }) => {
            return Err(DeleteError::Follower { key, leader });
        }
        Err(WriteError::Meta(m)) => return Err(DeleteError::Meta(m)),
        Err(e) => return Err(DeleteError::Meta(e.to_string())),
    }

    // (4) Fragment- + Manifest-Chunks: KEIN Loeschen hier — Delegation an
    // die Waisen-GC (Task 7), s. Funktionsdoku (Ledger H1: content-
    // addressed Store ohne Refcount; das Register ist die Wahrheit, die
    // Chunks sind Waisen bis zur GC).
    Ok(true)
}

// ---------------------------------------------------------------------------
// Interne HTTP-Helfer (G1 via raft_client; Frist je Request).
// ---------------------------------------------------------------------------

/// POSTet `bytes` unter `hash` parallel an alle Owner; `Ok` nur wenn ALLE r
/// mit 200 antworten (der Store fsynct vor der Antwort — fsync-Ack,
/// design.md:49).
pub(crate) async fn replicate_to_owners(
    client: &reqwest::Client,
    ring: &RingInfo,
    hash: &[u8; 32],
    bytes: &[u8],
    owners: &[NodeId],
) -> Result<(), String> {
    let hex = crate::hash_hex(hash);
    let suffix = format!("/v1/data/chunk/{hex}?size={}", bytes.len());
    let results = join_all(owners.iter().map(|owner| {
        let client = client.clone();
        let suffix = suffix.clone();
        async move {
            let outcome = async {
                let addr = ring
                    .addr_of(*owner)
                    .ok_or_else(|| format!("knoten {owner}: keine adresse im ring"))?;
                let res = client
                    .post(format!("http://{addr}{suffix}"))
                    .timeout(REPLICA_TIMEOUT)
                    .body(bytes.to_vec())
                    .send()
                    .await
                    .map_err(|e| format!("{addr}: {e}"))?;
                if !res.status().is_success() {
                    return Err(format!("{addr}: HTTP {}", res.status()));
                }
                let body: serde_json::Value = res
                    .json()
                    .await
                    .map_err(|e| format!("{addr}: antwort unlesbar: {e}"))?;
                // Size-Echo der T2-Route: Abweichung = Protokoll-Drift.
                if body["size"].as_u64() != Some(bytes.len() as u64) {
                    return Err(format!("{addr}: size-echo weicht ab"));
                }
                Ok(())
            }
            .await;
            (*owner, outcome)
        }
    }))
    .await;
    let failed: Vec<String> = results
        .iter()
        .filter(|(_, r)| r.is_err())
        .map(|(o, r)| format!("{o}: {}", r.as_ref().unwrap_err()))
        .collect();
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failed.join("; "))
    }
}

/// GETet den Chunk vom ersten Owner, der antwortet (gemeldete Owner-Reihen-
///folge); verifiziert BLAKE3 gegen `expected` (Integritaets-Vertrag,
/// design.md:81 — ein Chunk, der nicht zum Hash passt, wird nie liefern).
pub(crate) async fn fetch_chunk(
    client: &reqwest::Client,
    ring: &RingInfo,
    hash: &[u8; 32],
    expected: &[u8; 32],
    owners: &[NodeId],
) -> Result<Vec<u8>, String> {
    let hex = crate::hash_hex(hash);
    let mut errors = Vec::new();
    for owner in owners {
        let Some(addr) = ring.addr_of(*owner) else {
            errors.push(format!("{owner}: keine adresse im ring"));
            continue;
        };
        match client
            .get(format!("http://{addr}/v1/data/chunk/{hex}"))
            .timeout(REPLICA_TIMEOUT)
            .send()
            .await
        {
            Ok(res) if res.status().is_success() => {
                let bytes = res
                    .bytes()
                    .await
                    .map_err(|e| format!("{addr}: body: {e}"))?;
                if *blake3::hash(&bytes).as_bytes() != *expected {
                    return Err(format!("{addr}: BLAKE3-Abweichung beim Chunk {hex}"));
                }
                return Ok(bytes.to_vec());
            }
            Ok(res) => errors.push(format!("{addr}: HTTP {}", res.status())),
            Err(e) => errors.push(format!("{addr}: {e}")),
        }
    }
    Err(format!(
        "chunk {hex} bei keinem Owner erreichbar: {}",
        errors.join("; ")
    ))
}

/// Manifest-Fetch fuer den LESEPFAD (Fixwave B1, Muster Task 14 §2; Task 7:
/// Hint vorangestellt): ZUERST ein nicht-authoritativer HINT — die Platzierung
/// (`manifest_chunk_key` -> `place()`, r=1) gegen den AKTUELLEN Ring
/// nachrechnen und deren Owner zuerst probeieren. Der Hint ist bewusst NICHT
/// autoritativ: bei Mitgliedschafts-Drift zwischen Write und Read (oder
/// SetBucketFactor) kann die Platzierung vom echten Traeger streuen (Ledger
/// H4) — ein Hint-Fehlversuch faellt deshalb unveraendert in den vollen
/// Probe-Durchlauf zurueck. Fallback (Fixwave B1, unveraendert):
/// content-addressed von ALLEN Daten-Knoten der committeten Mitgliedschaft —
/// dieselbe Strategie wie [`nodaric_meta::gc_chunks::fetch_manifest`]
/// (BLAKE3-verifiziert, erster Traeger liefert); ein ueberlebender Traeger
/// liefert das Manifest immer. Gewichts-0-Mitglieder bleiben in der Liste
/// (wie `gc_chunks::data_node_addrs`: sie koennen Alt-Bestand halten). Kein
/// Traeger -> `Err` (der Aufrufer mappt auf 503/retryable).
pub(crate) async fn fetch_manifest_for_read(
    client: &reqwest::Client,
    ring: &RingInfo,
    manifest_hash: &[u8; 32],
) -> Result<Manifest, String> {
    let mut addrs: Vec<String> = Vec::new();
    // Nicht-authoritativer Hint (Task 7): gegen den aktuellen Ring
    // nachgerechnete Platzierung. Jeder Fehler (z.B. kein Mitglied mit
    // Gewicht) heisst: kein Hint — der Read geht direkt in den vollen
    // Probe-Durchlauf (fail-open: kein Read faellt wegen des Hints aus).
    if let Ok(hint) = placement::place(&manifest_chunk_key(manifest_hash), &ring.candidates(), 1) {
        for owner in hint {
            if let Some(addr) = ring.addr_of(NodeId(owner.0)) {
                if !addr.is_empty() && !addrs.contains(&addr.to_string()) {
                    addrs.push(addr.to_string());
                }
            }
        }
    }
    // Fallback unveraendert (Fixwave B1): ALLE Mitglieder in Ring-Reihen-
    // folgt, Gewichts-0 eingeschlossen — der Hint steht davor, ersetzt
    // nichts.
    for m in &ring.members {
        if !m.addr.is_empty() && !addrs.contains(&m.addr) {
            addrs.push(m.addr.clone());
        }
    }
    nodaric_meta::gc_chunks::fetch_manifest(client, &addrs, manifest_hash).await
}

/// Hex des gestreamten MD5 (ETag — Kleinbuchstaben-Hex, S3-Form).
pub(crate) fn md5_hex(md5: Md5) -> String {
    let out: [u8; 16] = md5.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// resolve_range-Tabelle (Task-11-Minor-3): die drei Einzelformen gegen
    /// die Objektgroesse — Klemmung, 416-Faelle und Suffix-Semantik.
    #[test]
    fn resolve_range_tabelle() {
        // Ohne Range: ganzer Inhalt.
        assert_eq!(resolve_range(None, 100).unwrap(), (0, 100));
        // FromTo: beide Enden inklusiv; Ende hinter dem Objekt wird geklemmt.
        assert_eq!(
            resolve_range(Some(ByteRange::FromTo(10, 19)), 100).unwrap(),
            (10, 20)
        );
        assert_eq!(
            resolve_range(Some(ByteRange::FromTo(10, 500)), 100).unwrap(),
            (10, 100)
        );
        // FromTo: Start hinter dem Objekt-Ende oder gedreht -> 416.
        assert!(matches!(
            resolve_range(Some(ByteRange::FromTo(100, 110)), 100),
            Err(ReadError::InvalidRange)
        ));
        assert!(matches!(
            resolve_range(Some(ByteRange::FromTo(20, 10)), 100),
            Err(ReadError::InvalidRange)
        ));
        // From: bis zum Ende; Start == Groesse -> 416 (leeres Slice).
        assert_eq!(
            resolve_range(Some(ByteRange::From(10)), 100).unwrap(),
            (10, 100)
        );
        assert!(matches!(
            resolve_range(Some(ByteRange::From(100)), 100),
            Err(ReadError::InvalidRange)
        ));
        // Suffix: die letzten n Bytes; n > Groesse deckt das ganze Objekt ab.
        assert_eq!(
            resolve_range(Some(ByteRange::Suffix(10)), 100).unwrap(),
            (90, 100)
        );
        assert_eq!(
            resolve_range(Some(ByteRange::Suffix(500)), 100).unwrap(),
            (0, 100)
        );
        // Suffix(0) und leeres Objekt -> 416.
        assert!(matches!(
            resolve_range(Some(ByteRange::Suffix(0)), 100),
            Err(ReadError::InvalidRange)
        ));
        assert!(matches!(
            resolve_range(Some(ByteRange::Suffix(4)), 0),
            Err(ReadError::InvalidRange)
        ));
        // Leeres Objekt ohne Range: leerer Slice.
        assert_eq!(resolve_range(None, 0).unwrap(), (0, 0));
    }

    /// Manifest-Chunk-Key: kanonisch (gleicher Hash -> gleiche Bytes),
    /// hash-sensitiv, 32 Bytes (BLAKE3-Digest).
    #[test]
    fn manifest_chunk_key_kanonisch_und_stabil() {
        let h1 = [0xAB; 32];
        let k1 = manifest_chunk_key(&h1);
        assert_eq!(k1, manifest_chunk_key(&h1));
        assert_ne!(k1, manifest_chunk_key(&[0xAC; 32]));
        assert_eq!(k1.len(), 32);
    }

    /// Fragment-Key: pro Objekt + index, festbreites u64-be-Suffix —
    /// verschiedene (bucket, key, index) ergeben verschiedene Keys.
    #[test]
    fn fragment_chunk_key_pro_objekt_und_injektiv() {
        let k0 = fragment_chunk_key("b", "p", 0);
        let k1 = fragment_chunk_key("b", "p", 1);
        assert_ne!(k0, k1, "index aendert den key");
        assert_ne!(
            fragment_chunk_key("b", "p", 0),
            fragment_chunk_key("b", "q", 0),
            "objekt aendert den key"
        );
        assert!(k0.ends_with(&0u64.to_be_bytes()), "u64-be-Suffix");
        // Kodierung = object_key + index (T4-Codec).
        assert_eq!(
            k0,
            [object_key("b", "p"), 0u64.to_be_bytes().to_vec()].concat()
        );
    }

    /// RingInfo -> Kandidaten: Token via keyspace_token (Public Key
    /// wortverstaendlich, Ledger M1), Tuple-Feld-Konversion (T3-Uebergabe),
    /// Gewicht 0 wird von place() gefiltert.
    #[test]
    fn ring_info_baut_kandidaten() {
        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: "127.0.0.1:1".into(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: "127.0.0.1:2".into(),
                    data_weight: 0,
                },
            ],
        };
        let c = ring.candidates();
        assert_eq!(c.len(), 2);
        assert_eq!(c[0].token, placement::keyspace_token("test", "a2V5"));
        assert_eq!(c[1].id.0, [2; 16], "Tuple-Feld-Konversion");
        assert_eq!(c[1].data_weight, 0);
        assert_eq!(ring.addr_of(NodeId([1; 16])), Some("127.0.0.1:1"));
        assert_eq!(ring.addr_of(NodeId([9; 16])), None);
        // Ein Knoten ohne Gewicht: r=2 nicht erfuellbar.
        assert!(placement::place(b"x", &c, 2).is_err());
        assert_eq!(
            placement::place(b"x", &c, 1).unwrap(),
            vec![placement::NodeId([1; 16])]
        );
    }

    /// MD5-Hex-Form (S3-Single-Part: Kleinschreibung, kein Quote).
    #[test]
    fn md5_hex_form() {
        let mut h = Md5::new();
        h.update(b"");
        assert_eq!(md5_hex(h), "d41d8cd98f00b204e9800998ecf8427e");
    }

    /// Fixwave B1 (Drift-Toleranz des Manifest-Fetchs): der Read-Pfad holt
    /// das Manifest content-addressed von ALLEN Daten-Knoten — nicht von den
    /// nachgerechneten Platzierungs-Ownern. Der Traeger ist bewusst KEIN
    /// Platzierungs-Owner (Gewicht 0 — place() filtert ihn heraus; die
    /// Drift-Klasse: beim Write noch Traeger, jetzt nicht mehr waehlbar) und
    /// steht ZULETZT in der Mitgliederliste — die ersten zwei Adressen sind
    /// tode Ports, die Probe darf also nicht frueh abbrechen. Der alte
    /// platzierungs-basierte Pfad haette hier ChunkUnavailable geliefert; der
    /// neue Fetch findet das Manifest auf dem Traeger.
    #[tokio::test]
    async fn manifest_fetch_findet_nicht_owner_traeger() {
        // Gueltiges Manifest + sein Hash (= register.manifest_hash).
        let manifest = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&manifest);
        let hash = *blake3::hash(&bytes).as_bytes();

        // Mock-Knoten, der das Manifest traegt (echter Listener, echte Route).
        let app = axum::Router::new().route(
            "/v1/data/chunk/{hex}",
            axum::routing::get(move || {
                let bytes = bytes.clone();
                async move { bytes }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let carrier_addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        // Ring: zwei gewichts-5-Mitglieder (Adressen 127.0.0.1:1/:2 = tode
        // Ports — der Probe-Durchlauf bleibt kurz) + der Traeger mit Gewicht 0.
        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: "127.0.0.1:1".into(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: "127.0.0.1:2".into(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([3; 16]),
                    public_key: "ZHJpZnQ=".into(),
                    addr: carrier_addr,
                    data_weight: 0,
                },
            ],
        };
        // Praemisse: die nachgerechnete Platzierung (r=1) zeigt niemals auf den
        // Traeger — sonst pinnte der Test nichts (kein Drift-Fall).
        let owners = placement::place(&manifest_chunk_key(&hash), &ring.candidates(), 1).unwrap();
        assert_ne!(
            owners[0].0, [3u8; 16],
            "Traeger ist kein Platzierungs-Owner"
        );

        // Der Fetch probeiert alle Mitglieder (auch Gewicht 0) und findet das
        // Manifest auf dem Traeger — BLAKE3-verifiziert, strict geparst.
        let m = fetch_manifest_for_read(&reqwest::Client::new(), &ring, &hash)
            .await
            .unwrap();
        assert_eq!(m, manifest);
    }

    /// Task 7 (Hint-Prioritaet): der Read-Pfad probeiert den Hint-Owner
    /// ZUERST — die gegen den AKTUELLEN Ring nachgerechnete Platzierung (r=1)
    /// geht der Mitgliederliste voraus. Jedes Mitglied ist ein echter
    /// Listener, der das Manifest liefert und seine eigene Adresse
    /// aufzeichnet: der erste Treffer beendet die Probe, also geht GENAU EINE
    /// Anfrage an den Hint-Owner — und der ist bewusst NICHT das erste
    /// Mitglied (Praemisse), der Hint verschiebt also die Reihenfolge.
    /// Happy Path: O(1) GETs statt O(Mitglieder).
    #[tokio::test]
    async fn manifest_fetch_hint_owner_wird_erst_geprobeert() {
        let manifest = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&manifest);
        let hash = *blake3::hash(&bytes).as_bytes();

        // Anfrage-Mitschnitt ueber alle Listener (Reihenfolge = Anfrage-
        // Reihenfolge: die Probe laeuft sequenziell).
        let recorded: std::sync::Arc<std::sync::Mutex<Vec<String>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

        // Drei LEBENDE Mitglieder, jedes ein echter Listener, das Manifest
        // liefernd und die eigene adresse mitschreibend.
        let mut addrs: Vec<String> = Vec::new();
        let mut serves: Vec<(tokio::net::TcpListener, axum::Router)> = Vec::new();
        for _ in 0..3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let rec = recorded.clone();
            let bytes_h = bytes.clone();
            let addr_h = addr.clone();
            let app = axum::Router::new().route(
                "/v1/data/chunk/{hex}",
                axum::routing::get(move || {
                    let bytes = bytes_h.clone();
                    let rec = rec.clone();
                    async move {
                        rec.lock().unwrap().push(addr_h);
                        bytes
                    }
                }),
            );
            addrs.push(addr);
            serves.push((listener, app));
        }
        for (listener, app) in serves {
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
        }

        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: addrs[0].clone(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: addrs[1].clone(),
                    data_weight: 5,
                },
                RingMember {
                    node_id: NodeId([3; 16]),
                    public_key: "ZHJpZnQ=".into(),
                    addr: addrs[2].clone(),
                    data_weight: 5,
                },
            ],
        };
        // Praemisse: der Hint-Owner (nachgerechnete Platzierung, r=1) ist
        // NICHT das erste Mitglied — sonst pinnte der Test keine Umstellung.
        let hint = placement::place(&manifest_chunk_key(&hash), &ring.candidates(), 1).unwrap();
        let hint_owner = hint[0];
        assert_ne!(
            hint_owner.0, [1u8; 16],
            "Praemisse: Hint-Owner darf nicht das erste Mitglied sein"
        );
        let hint_addr = ring.addr_of(NodeId(hint_owner.0)).unwrap().to_string();

        let m = fetch_manifest_for_read(&reqwest::Client::new(), &ring, &hash)
            .await
            .unwrap();
        assert_eq!(m, manifest);
        // Genau EINE Probe, an den Hint-Owner (erster Treffer beendet den
        // Durchlauf) — Happy Path O(1) statt O(Mitglieder).
        assert_eq!(
            *recorded.lock().unwrap(),
            vec![hint_addr],
            "der Hint-Owner muss zuerst geprobt werden"
        );
    }

    /// Task 7 (Fail-Open): kein Mitglied mit Daten-Gewicht -> die Hint-
    /// Berechnung FEHLERLAUFEND (Platzierung) — der Read geht dann direkt in
    /// den vollen All-Knoten-Fallback und findet den Traeger (Gewicht 0)
    /// trotzdem. Kein Read faellt wegen eines fehlenden Hints aus.
    #[tokio::test]
    async fn manifest_fetch_hint_ausfaellig_volle_probe() {
        let manifest = Manifest {
            version: 1,
            prev: None,
            entries: vec![],
        };
        let bytes = manifest_bytes(&manifest);
        let hash = *blake3::hash(&bytes).as_bytes();

        // Traeger (echter Listener), Gewicht 0 — hinter einem toten Port.
        let app = axum::Router::new().route(
            "/v1/data/chunk/{hex}",
            axum::routing::get(move || {
                let bytes = bytes.clone();
                async move { bytes }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let carrier_addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let ring = RingInfo {
            cluster_id: "test".into(),
            members: vec![
                RingMember {
                    node_id: NodeId([1; 16]),
                    public_key: "a2V5".into(),
                    addr: "127.0.0.1:1".into(),
                    data_weight: 0,
                },
                RingMember {
                    node_id: NodeId([2; 16]),
                    public_key: "bXVlbGw=".into(),
                    addr: carrier_addr,
                    data_weight: 0,
                },
            ],
        };
        // Praemisse: ohne Kandidaten mit Gewicht laeuft die Hint-Berechnung
        // in den Fehler — der Hint fehlt, der volle Probe-Durchlauf bleibt.
        assert!(
            placement::place(&manifest_chunk_key(&hash), &ring.candidates(), 1).is_err(),
            "Praemisse: keine Kandidaten mit Gewicht -> Hint-Berechnung muss fehlschlagen"
        );

        let m = fetch_manifest_for_read(&reqwest::Client::new(), &ring, &hash)
            .await
            .unwrap();
        assert_eq!(m, manifest);
    }
}
