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
//! Replikationsfaktor v1: `DEFAULT_REPLICATION = 3` (design.md:164 Default;
//! r=2 lehnt design.md ab). Der Faktor wird mit dem Bucket-Register (T9/T10,
//! `AddBucketWithFactor`) pro Bucket konfigurierbar — bis dahin Konstante;
//! ein Cluster mit weniger als r Knoten ohne Daten-Gewicht lehnt via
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
//! Follower-Grenze (dokumentiert fuer T6/T8): `put_object` schreibt ueber den
//! LOKALEN Gruppen-Handle (T9-Muster). Auf einem Followern antwortet
//! `client_write` mit ForwardToLeader — die oeffentliche `/v1/meta/put` kann
//! keine Register-Zeilen tragen (NUL-bucketierte MetaRecord-Form, T4-Review),
//! ein Roh-Write-Route fehlt noch: der Fehler nennt den Leader, das
//! Forwarding ist ein Folge-Task. Gleiches gilt fuer `get_object` (Lesung am
//! Follow -> `ReadError::Meta`).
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
    manifest_bytes, meta_group_key, object_key, parse_manifest, parse_register, register_bytes,
    Manifest, ManifestEntry, MetaCmd, MetaService, NodeId, ObjectRegister,
};
use openraft::async_runtime::WatchReceiver;
use openraft::{LinearizerOption, ReadPolicy};

use crate::placement::{self, Candidate};
use crate::ChunkStore;

/// Fragment-Groesse: 16 MiB (design.md:49, verbindlich).
pub const FRAGMENT_SIZE: usize = 16 * 1024 * 1024;

/// Replikationsfaktor v1: 3 (design.md:164 Default; Bucket-Faktor folgt mit
/// T9/T10 — siehe Modul-Doku).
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

    /// Meta-Ebene: kein Shard, keine lokale Gruppe, Follow (Forwarding fehlt
    /// noch — Modul-Doku), Raft-Fehler oder Ack-Abbruch. Ein fehlgeschlagener
    /// Schreibversuch KANN committet sein (Retry-Hinweis in der Meldung).
    #[error("meta: {0}")]
    Meta(String),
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
pub async fn put_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    mut body: impl AsyncRead + Unpin,
    content_type: Option<String>,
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
            let n = body.read(&mut buf[fill..]).await.map_err(WriteError::Body)?;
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
        let owners: Vec<NodeId> = placement::place(&chunk_key, &candidates, DEFAULT_REPLICATION)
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
    let mowners: Vec<NodeId> = placement::place(&mkey, &candidates, DEFAULT_REPLICATION)
        .map_err(WriteError::Placement)?
        .into_iter()
        .map(|o| NodeId(o.0))
        .collect();
    if let Err(e) =
        replicate_to_owners(client, &deps.ring, &manifest_hash, &manifest_content, &mowners).await
    {
        // Wie beim Fragment-Pfad: Abandon statt DELETE — die Waisen-GC
        // (Task 7) holt auch den Manifest-Chunk auf, wenn kein Register ihn
        // referenziert.
        return Err(WriteError::ReplicaUnavailable(format!(
            "manifest-chunk: {e}"
        )));
    }

    // (5) EIN linearisierbarer Register-Commit (T9-Muster: client_write auf
    // der Gruppe des Objekts + all-applied-Ack).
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
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| WriteError::Meta("kein shard fuer den objektschluessel (map leer?)".into()))?;
    let raft = deps
        .meta
        .pinned_group(gid)
        .await
        .ok_or_else(|| WriteError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert")))?;
    let cmd = MetaCmd::Put {
        key: key_bytes,
        value: register_bytes(&register),
    };
    let resp = match tokio::time::timeout(META_WRITE_TIMEOUT, raft.client_write(cmd)).await {
        Err(_) => return Err(WriteError::Meta(format!("write ack timeout: {RETRY_NOTE}"))),
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            // Follow: Forwarding der Register-Zeile ist ein Folge-Task
            // (Modul-Doku) — der Fehler nennt den Leader als Hinweis.
            match e.forward_to_leader().and_then(|f| f.leader_id) {
                Some(l) => {
                    return Err(WriteError::Meta(format!(
                        "meta-gruppe {gid:?}: follower, leader {l}; {RETRY_NOTE}"
                    )))
                }
                None => {
                    return Err(WriteError::Meta(format!(
                        "meta-gruppe {gid:?}: {e}; {RETRY_NOTE}"
                    )))
                }
            }
        }
    };
    // All-applied-Ack (T9): alle Replikate muessen applied >= Schreib-Index
    // melden. Adressen wie im T9-Handler: committete Map, sonst die
    // committete Mitgliedschaft der Gruppe selbst.
    let target = resp.log_id.index();
    let addrs: Vec<String> = match deps.meta.shard(gid) {
        Some(shard) => shard
            .replicas
            .iter()
            .map(|r| deps.meta.member_addr(*r).unwrap_or_default())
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
        client,
        &meta_group_key(gid),
        &addrs,
        target,
        META_ACK_TIMEOUT,
    )
    .await
    {
        return Err(WriteError::Meta(format!(
            "all-applied ack timeout: {RETRY_NOTE}"
        )));
    }
    Ok(PutResult {
        etag: register.etag,
        size,
        version: resp.data.version,
    })
}

// ---------------------------------------------------------------------------
// Lese-Pipeline (minimale Library-Variante fuer die T5-e2e; Task 11
// formalisiert die S3-Oberflaeche).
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
}

/// Liest ein Objekt: Register-Zeile (linearisierbar, T9-GET-Muster) ->
/// Manifest-Chunk (Platzierung aus `manifest_chunk_key` nachgerechnet) ->
/// Fragmente ueber die im Manifest festgehaltenen Owner (BLAKE3-verifiziert).
///
/// Follow-Grenze: wie beim Schreiben laeuft die Lesung am lokalen Handle —
/// ein Follow antwortet mit `ReadError::Meta` (Leader-Routing ist Task 11).
pub async fn get_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<ObjectData, ReadError> {
    if bucket.contains('\0') || key.contains('\0') {
        return Err(ReadError::InvalidKey);
    }
    let key_bytes = object_key(bucket, key);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| ReadError::Meta("kein shard fuer den objektschluessel".into()))?;
    let handle = deps
        .meta
        .pinned_handle(gid)
        .await
        .ok_or_else(|| ReadError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert")))?;
    // Linearisierbar wie der T9-GET: ReadIndex bestaetigt die Fuehrung per
    // Quorum-Rundflug am Leader.
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| {
            ReadError::Meta(format!("linearisierbare lesung: {e} (follower? Leader-Routing ist Task 11)"))
        })?;
    let value = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| ReadError::Meta(format!("state-machine: {e}")))?
        .ok_or_else(|| ReadError::NotFound(key.to_string()))?;
    let register = parse_register(&value.value)
        .map_err(|e| ReadError::Corrupt(format!("register-zeile: {e}")))?;

    // Manifest-Chunk: Platzierungs-Key ist inhaltsabgeleitet (s. Doku) —
    // aus dem manifest_hash allein nachrechenbar.
    let mkey = manifest_chunk_key(&register.manifest_hash);
    let mowners_read: Vec<NodeId> = placement::place(&mkey, &deps.ring.candidates(), DEFAULT_REPLICATION)
        .map_err(|e| ReadError::ChunkUnavailable(format!("manifest-platzierung: {e}")))?
        .into_iter()
        .map(|o| NodeId(o.0))
        .collect();
    let mbytes = fetch_chunk(
        deps.meta.raft_client(),
        &deps.ring,
        &register.manifest_hash,
        &register.manifest_hash,
        &mowners_read,
    )
    .await
    .map_err(ReadError::ChunkUnavailable)?;
    let manifest = parse_manifest(&mbytes)
        .map_err(|e| ReadError::Corrupt(format!("manifest: {e}")))?;

    // Fragmente in Manifest-Reihenfolge (Put-Vertrag: offset-aufwaerts);
    // jeder Owner-Eintrag ist bei der Platzierung festgehalten (E13).
    // Kappe bei 1 GiB: ein beschaedigtes Register mit riesiger size darf
    // keine Riesen-Allokation ausloesen (extend waechst bei Bedarf).
    let mut bytes = Vec::with_capacity(register.size.min(1 << 30) as usize);
    for entry in &manifest.entries {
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
        bytes.extend_from_slice(&frag);
    }
    if bytes.len() as u64 != register.size {
        return Err(ReadError::Corrupt(format!(
            "gesamtgroesse {} != register {}",
            bytes.len(),
            register.size
        )));
    }
    Ok(ObjectData {
        register,
        manifest,
        bytes,
    })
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

    /// Meta-Ebene: kein Shard, keine lokale Gruppe, Follow (Forwarding fehlt
    /// noch — Ledger H3; der Fehler nennt den Leader), Raft-Fehler oder
    /// Ack-Abbruch. Ein fehlgeschlagener Loeschversuch KANN committet sein
    /// (Retry-Hinweis in der Meldung; ein Retry ist idempotent: das Objekt
    /// bleibt weg).
    #[error("meta: {0}")]
    Meta(String),
}

/// Retry-Hinweis nach ack-Abbruch im Loeschen: der Delete KANN committet
/// sein — ein Retry meldet dann `false` (das Objekt ist weg), hebt nichts
/// wieder her (Analogon zu `RETRY_NOTE` fuer den Schreibpfad).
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
/// Follow-Grenze: wie `put_object` laeuft der Commit ueber den lokalen
/// Gruppen-Handle — ein Follow antwortet mit ForwardToLeader ->
/// `DeleteError::Meta` mit Leader-Hinweis (Forwarding ist ein Folge-Task,
/// Ledger H3).
pub async fn delete_object(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<bool, DeleteError> {
    // NUL-Regel an der API-Grenze (T9), wie bei put/get.
    if bucket.contains('\0') || key.contains('\0') {
        return Err(DeleteError::InvalidKey);
    }
    let key_bytes = object_key(bucket, key);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| DeleteError::Meta("kein shard fuer den objektschluessel (map leer?)".into()))?;

    // (1) Linearisierbar Existenz-Lesen (T9-GET-Muster: ReadIndex bestaetigt
    // die Fuehrung per Quorum-Rundflug am Leader). Der Wert selbst wird nicht
    // gebraucht — ob die Zeile da ist, entscheidet ueber `true`/`false`.
    let handle = deps
        .meta
        .pinned_handle(gid)
        .await
        .ok_or_else(|| DeleteError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert")))?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| {
            DeleteError::Meta(format!(
                "linearisierbare lesung: {e} (follower? Leader-Routing ist ein Folge-Task)"
            ))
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
    // Muster: client_write auf der Gruppe + all-applied-Ack).
    let cmd = MetaCmd::Delete { key: key_bytes };
    let resp = match tokio::time::timeout(META_WRITE_TIMEOUT, handle.raft.client_write(cmd)).await {
        Err(_) => {
            return Err(DeleteError::Meta(format!("write ack timeout: {DELETE_RETRY_NOTE}")))
        }
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            // Follow: Forwarding der Register-Zeile ist ein Folge-Task
            // (Ledger H3) — der Fehler nennt den Leader als Hinweis.
            match e.forward_to_leader().and_then(|f| f.leader_id) {
                Some(l) => {
                    return Err(DeleteError::Meta(format!(
                        "meta-gruppe {gid:?}: follower, leader {l}; {DELETE_RETRY_NOTE}"
                    )))
                }
                None => {
                    return Err(DeleteError::Meta(format!(
                        "meta-gruppe {gid:?}: {e}; {DELETE_RETRY_NOTE}"
                    )))
                }
            }
        }
    };

    // (3) All-applied-Ack (T9): alle Replikate muessen applied >=
    // Schreib-Index melden. Adressen wie im T5-Schreibpfad: committete Map,
    // sonst die committete Mitgliedschaft der Gruppe selbst.
    let target = resp.log_id.index();
    let addrs: Vec<String> = match deps.meta.shard(gid) {
        Some(shard) => shard
            .replicas
            .iter()
            .map(|r| deps.meta.member_addr(*r).unwrap_or_default())
            .collect(),
        None => handle
            .raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .nodes()
            .map(|(_id, node)| node.addr.clone())
            .collect(),
    };
    if !nodaric_meta::api::wait_all_applied(
        deps.meta.raft_client(),
        &meta_group_key(gid),
        &addrs,
        target,
        META_ACK_TIMEOUT,
    )
    .await
    {
        return Err(DeleteError::Meta(format!(
            "all-applied ack timeout: {DELETE_RETRY_NOTE}"
        )));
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
async fn replicate_to_owners(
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
async fn fetch_chunk(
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

/// Hex des gestreamten MD5 (ETag — Kleinbuchstaben-Hex, S3-Form).
fn md5_hex(md5: Md5) -> String {
    let out: [u8; 16] = md5.finalize().into();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(k0, [object_key("b", "p"), 0u64.to_be_bytes().to_vec()].concat());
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
        assert_eq!(placement::place(b"x", &c, 1).unwrap(), vec![placement::NodeId([1; 16])]);
    }

    /// MD5-Hex-Form (S3-Single-Part: Kleinschreibung, kein Quote).
    #[test]
    fn md5_hex_form() {
        let mut h = Md5::new();
        h.update(b"");
        assert_eq!(md5_hex(h), "d41d8cd98f00b204e9800998ecf8427e");
    }
}