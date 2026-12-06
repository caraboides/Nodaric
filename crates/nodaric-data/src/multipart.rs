//! Multipart-Upload-Pipeline (Plan 3, Task 12): CreateMultipartUpload /
//! UploadPart / ListParts / CompleteMultipartUpload / AbortMultipartUpload.
//!
//! Die Session-Zeile (Codec in `nodaric_meta::uploads`, Key `!uploads/...`)
//! ist das Register der laufenden Session bis zum Objekt-Register-Commit von
//! Complete — danach ist das Objekt-Register die Wahrheit und die Zeile ist
//! weg (Ueberlebende Residuen sammelt der Sweeper in `gc_chunks` ein).
//!
//! **UploadPart** reuse't die Fragment-Maschinerie von Task 5: ein Part ist
//! EIN Fragment <= 16 MiB (`PART_MAX_SIZE` == `FRAGMENT_SIZE`) — BLAKE3 +
//! MD5 (Part-ETag; die Multipart-Regel braucht beide), Platzierung mit dem
//! Bucket-FAKTOR (Ledger H2 — `replication`-Parameter), r-fache Replikation
//! mit fsync-Ack. Der Part-Chunk bleibt ein normaler Content-Chunk (T2-
//! Store); sein Platzierungs-Key ist pro (Objekt, Session, PartNumber).
//!
//! **CompleteMultipartUpload** streamt NICHT neu: die Session-Zaehlung
//! liefert Part-Hashes/Owner/MD5s — das Manifest wird aus den Parts gebaut
//! (Offset kumuliert, sortiert nach part_number), der Manifest-Chunk r-fach
//! repliziert, EIN `client_write` committet das Register (ETag =
//! `md5(concat der Part-MD5s)-N` — S3-Regel). Jeder Part-Chunk wird vorher
//! ueber die Owner geholt und BLAKE3-verifiziert (die gewaehlte Variante
//! "Hash gegen Chunk-Store pruefen" — ein Teil-Upload, dessen Chunk
//! zwischenzeitlich verschwunden ist, scheitert hier statt stilles
//! Korrupt-Objekt zu committen).
//!
//! **Part-Groessen-Regel (S3):** Nicht-letzte Parts muessen >= 5 MiB sein
//! (`PART_MIN_SIZE`), der letzte darf beliebig klein (auch 0 Bytes) sein —
//! geprueft beim Complete (S3-Semantik: `EntityTooSmall` kommt vom Complete,
//! nicht vom UploadPart). Ein 0-Bytes-Part erzeugt keinen Chunk und traegt
//! keinen Manifest-Eintrag (er hat keine Bytes) — zaehlt aber fuer den
//! ETag-Nenner N (S3 zaehlt alle Parts der Session).
//!
//! **Idempotenz (dokumentierte Wahl):** Complete nach Erfolg (Zeile weg,
//! Register da) liefert das Register-Resultat zurueck (idempotent-success
//! statt S3-Fehler — freundlicher fuer Clients, die den Commit-ACK verloren
//! haben). Ein Replay einer open-Session (Zeile noch da, z. B. weil der
//! Zeilen-Loescher nach dem Register-Commit fehlschlug) laeuft erneut durch
//! und committet das Register erneut — idempotent im RESULTAT (gleicher
//! Register-Inhalt/ETag), NICHT in den Bytes: `register_bytes` traegt
//! `mtime_ms = jetzt`, das weicht bei jedem Replay vom ersten Commit ab.
//!
//! **Follower:** wie `put_object` (Task 11) bleibt die Library lokal —
//! Linearisierbare Reads (ReadIndex) funktionieren auch am Follower; ein
//! Commit auf einem Follow antwortet mit `UploadError::Follower` (Zeile +
//! bereits berechnetes Resultat liegen bereit) und die oeffentliche Schicht
//! forwardet die Zeile(n) genau einmal an die G1-Register-Route des Leaders.
//!
//! **Abort:** loescht NUR die Session-Zeile — die Part-Chunks werden als
//! Waisen liegen gelassen und von der Waisen-GC (Task 7) eingesammelt
//! (Referenz-Scan + Grace + `max_age_ms`). Grund (Ledger H1, wie beim
//! `delete_object` in `write`): der Store ist content-addressed — identischer
//! Inhalt unterschiedlicher Objekte teilt dieselbe Chunk-Datei, der einzige
//! sichere Chunk-Loescher ist der referenzgepruefte GC. Nach dem Zeilen-
//! Loescher zaehlt die Session nicht mehr als Referenz (der Scan sieht nur
//! lebende Zeilen), die Parts fallen als Waisen in Phase 2. Das schliesst
//! auch die Race des alten Pfads (Chunk-DELETE VOR dem Zeilen-Loescher: ein
//! gleichzeitiges Complete, das die Zeile als open las, haette ein Register
//! auf geloeschte Chunks committet). Die Spec-Form ("gibt Part-Chunks frei"
//! und 24h-Sweeper) ist damit erfuellt: die GC-Wiedergewinnung ist die
//! Freigabe, das Anti-Goal verbietet nur PERMANENTES Residuum.

use std::time::{SystemTime, UNIX_EPOCH};

use futures::{AsyncRead, AsyncReadExt};
use md5::{Digest, Md5};
use nodaric_meta::{
    manifest_bytes, object_key, parse_session, register_bytes, session_bytes, session_key,
    Manifest, ManifestEntry, MetaCmd, NodeId, ObjectRegister, PartMeta, SessionPhase, SessionRow,
};
use openraft::{LinearizerOption, ReadPolicy};

use crate::placement;
use crate::write::{
    self, commit_register, fetch_chunk, manifest_chunk_key, md5_hex, replicate_to_owners,
    WriteDeps, WriteError, FRAGMENT_SIZE,
};

/// Part-Groessen-Obergrenze: 16 MiB — ein Part ist EIN Fragment (die
/// Task-5-Pipeline streamt in genau dieser Breite; ein groesserer Part
/// waere ein Multi-Fragment-Chunk und zerbroechte das Session-Schema).
pub const PART_MAX_SIZE: usize = FRAGMENT_SIZE;

/// Part-Groessen-Untergrenze fuer NICHT-letzte Parts (S3-Regel): 5 MiB.
/// Der letzte Part darf beliebig klein sein (auch 0 Bytes).
pub const PART_MIN_SIZE: u64 = 5 * 1024 * 1024;

/// Part-Nummer-Bereich (S3-Spec): 1..=10000.
pub const PART_NUMBER_MIN: u32 = 1;
pub const PART_NUMBER_MAX: u32 = 10000;

/// Eine Part-Angabe aus dem Complete-Request (S3-Wire: PartNumber + ETag;
/// die S3-Schicht parst das XML und strip't die Quotes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartRequest {
    pub part_number: u32,
    pub etag: String,
}

/// Ergebnis eines gueltigen `complete_upload`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteResult {
    /// Multipart-ETag: `md5(concat der Part-MD5s)-N` (S3-Regel).
    pub etag: String,
    /// Gesamtgroesse in Bytes (Summe der Part-Laengen).
    pub size: u64,
    /// Raft-Log-Index des Register-Commits (0 = Idempotenz-Pfad/Forward).
    pub version: u64,
    /// Erstellungszeit des Register-Eintrags in ms seit der Epoch.
    pub mtime_ms: u64,
}

/// Ergebnis eines `abort_upload`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortOutcome {
    /// Zeile war open: Zeile geloescht (Part-Chunks werden als Waisen
    /// liegen gelassen — die Waisen-GC holt sie referenzgeprueft ein,
    /// Ledger H1).
    Aborted,
    /// Zeile fehlte oder war completed/aborted-Residuum: nichts zu
    /// abbrechen (S3-Schicht: 404 NoSuchUpload).
    Gone,
}

/// Was ein Follower-Forward zurueckliefern soll (die Library hat das
/// Resultat schon berechnet, bevor der Commit anlief).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FollowerResult {
    /// CreateMultipartUpload: Zeile committet, nichts zuAntworten ausser OK.
    Created,
    /// UploadPart: der Part-ETag (MD5-Hex) der Session-Zeile.
    PartUploaded(String),
    /// CompleteMultipartUpload: das berechnete Register-Resultat.
    Complete(CompleteResult),
    /// AbortMultipartUpload: die Session war open (204).
    Aborted,
}

/// Fehler der Multipart-Pipeline.
#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// NUL in bucket/key oder Muell in der uploadId (T9-Regel + Key-Form —
    /// die oeffentliche Kante lehnt solche Eingaben mit 400 ab).
    #[error("bucket, key und uploadId duerfen kein NUL/'/'-Muell enthalten")]
    InvalidKey,

    /// Lesefehler auf dem Body-Stream.
    #[error("body-stream: {0}")]
    Body(#[source] std::io::Error),

    /// Platzierung nicht moeglich (zu wenige Knoten mit Daten-Gewicht).
    #[error("platzierung: {0}")]
    Placement(#[source] placement::PlacementError),

    /// Ein der r Replikate ist fehlgeschlagen/timeout (503-Semantik: kein
    /// Teil-Erfolg; abgelagerte Part-Chunks bleiben liegen — Abandon,
    /// Waisen-GC Task 7).
    #[error("replikat nicht erreichbar: {0}")]
    ReplicaUnavailable(String),

    /// Meta-Ebene: kein Shard, keine lokale Gruppe, Raft-Fehler oder Ack-
    /// Abbruch. Ein fehlgeschlagener Versuch KANN committet sein (Retry-
    /// Note in der Meldung; Replays sind idempotent).
    #[error("meta: {0}")]
    Meta(String),

    /// Die Session existiert nicht (oder ist abgeschlossen/abgebrochen —
    /// S3-404-Semantik NoSuchUpload).
    #[error("upload-session existiert nicht (oder ist nicht mehr open)")]
    NoSuchUpload,

    /// Part groesser als `PART_MAX_SIZE` (16 MiB — ein Part = ein Fragment).
    #[error("part groesser als {max} bytes", max = PART_MAX_SIZE)]
    EntityTooLarge,

    /// Nicht-letzter Part unter `PART_MIN_SIZE` (5 MiB — S3-Regel, am
    /// Complete geprueft).
    #[error("nicht-letzter part unter {min} bytes", min = PART_MIN_SIZE)]
    EntityTooSmall,

    /// Unpassende Part-Angabe im Complete-Request (Nummer/ETag/Reihenfolge/
    /// Anzahl weichen von der Session ab).
    #[error("ungueltige part-Angabe: {0}")]
    InvalidPart(String),

    /// Bytes weichen vom Schema/Hash ab (Korruption oder fremde Daten).
    #[error("beschaedigt: {0}")]
    Corrupt(String),

    /// Commit auf einem FOLLOWER (Vor-Lesen oder Commit — ForwardToLeader:
    /// abgelehnt VOR dem Append, nichts committet). Die oeffentliche Schicht
    /// forwardet die Zeile(n) genau einmal an die G1-Register-Route des
    /// Leaders; `result` traegt das bereits berechnete Ergebnis.
    #[error("meta: follower (leader {leader:?}); zeile bereit zum forward")]
    Follower {
        key: Vec<u8>,
        value: Vec<u8>,
        leader: Option<NodeId>,
        result: FollowerResult,
    },
}

// ---------------------------------------------------------------------------
// Interne Helfer
// ---------------------------------------------------------------------------

/// Jetzt als Millisekunden seit der Epoch (wie in der Schreib-Pipeline).
fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Kanten-Validierung: bucket/key NUL-frei (T9-Regel), uploadId nicht leer,
/// kein NUL, kein '/' (Key-Segment-Trenner — sonst verschwommen die
/// Session-Keys).
fn validate(bucket: &str, key: &str, upload_id: &str) -> Result<(), UploadError> {
    if bucket.contains('\0') || key.contains('\0') {
        return Err(UploadError::InvalidKey);
    }
    if upload_id.is_empty() || upload_id.contains('\0') || upload_id.contains('/') {
        return Err(UploadError::InvalidKey);
    }
    Ok(())
}

/// Linearisierbare Session-Lesung (T9-GET-Muster wie `head_object`:
/// ReadIndex bestaetigt die Fuehrung; auch am Follow funktioniert der
/// ReadIndex-Read). `None` = Zeile fehlt.
/// Die Session-Zeile linearisierbar lesen (ReadIndex) — `None` = Zeile fehlt.
///
/// pub seit Task 13: die Knoten-Seite liest die Zeile VOR den Multipart-
/// Operationen (UploadPart/Complete/Abort/ListParts) und forwardet sie auf
/// einem Meta-Follower einmalig an den Leader (G1-Register-Route — die
/// Session-Zeile ist eine Register-Zeile). Ein Follower-Scheitern kommt als
/// `UploadError::Meta` zurueck (die Library bleibt lokal — Haus-Regel).
pub async fn read_session(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<Option<SessionRow>, UploadError> {
    let key_bytes = session_key(bucket, key, upload_id);
    let gid = deps
        .meta
        .route(&key_bytes)
        .ok_or_else(|| UploadError::Meta("kein shard fuer den session-schluessel".into()))?;
    let handle = deps.meta.pinned_handle(gid).await.ok_or_else(|| {
        UploadError::Meta(format!("meta-gruppe {gid:?} wird nicht lokal repliziert"))
    })?;
    handle
        .raft
        .ensure_linearizable(LinearizerOption::from(ReadPolicy::ReadIndex))
        .await
        .map_err(|e| {
            UploadError::Meta(format!(
                "linearisierbare lesung: {e} (follower? Leader-Routing der Reads waere ein Proxy-Pfad)"
            ))
        })?;
    let value = handle
        .sm
        .get(&key_bytes)
        .map_err(|e| UploadError::Meta(format!("state-machine: {e}")))?;
    match value {
        None => Ok(None),
        Some(v) => parse_session(&v.value)
            .map(Some)
            .map_err(|e| UploadError::Corrupt(format!("session-zeile: {e}"))),
    }
}

/// Platzierungs-Key eines Part-Chunks: Session-Key + `/part/` +
/// u64-be(partNumber) — pro (Objekt, Session, Part), wie `fragment_chunk_key`
/// pro (Objekt, index). NICHT der Storage-Key (der ist der Content-Hash).
fn part_chunk_key(bucket: &str, key: &str, upload_id: &str, part_number: u32) -> Vec<u8> {
    let mut out = session_key(bucket, key, upload_id);
    out.extend_from_slice(b"/part/");
    out.extend_from_slice(&part_number.to_be_bytes());
    out
}

/// Offsets der Part-Menge neu berechnen: sortiert nach part_number,
/// kumulativ aufwaerts. Wird bei jedem Session-Update gerufen — das Offset-
/// Feld traegt damit immer den Stand der aktuellen Part-Menge (Parts
/// koennen ausser der Reihenfolge eintreffen; der endgueltige Offset steht
/// so schon in der Zeile).
fn recompute_offsets(parts: &mut [PartMeta]) {
    parts.sort_by_key(|p| p.part_number);
    let mut offset = 0u64;
    for p in parts.iter_mut() {
        p.offset = offset;
        offset += p.len;
    }
}

/// MD5-Hex einer 16-Byte-Digest-Zeile (Part-ETag / Multipart-Regel).
fn md5_digest_hex(md5: &[u8; 16]) -> String {
    md5.iter().map(|b| format!("{b:02x}")).collect()
}

/// Idempotenz-Pfad von Complete: die Session-Zeile ist weg (oder completed)
/// — das Register ist die Wahrheit. Existiert ein Register, ist das Objekt
/// da und das Complete-Ergebnis ist sein ETag/ seine Groesse (dokumentierte
/// Wahl: idempotent-success). Fehlt auch das Register: NoSuchUpload.
async fn idempotent_result(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
) -> Result<CompleteResult, UploadError> {
    match write::head_object(deps, bucket, key).await {
        Ok(register) => Ok(CompleteResult {
            etag: register.etag,
            size: register.size,
            version: 0,
            mtime_ms: register.mtime_ms,
        }),
        Err(write::ReadError::NotFound(_)) => Err(UploadError::NoSuchUpload),
        Err(e) => Err(UploadError::Meta(e.to_string())),
    }
}

// ---------------------------------------------------------------------------
// Operationen
// ---------------------------------------------------------------------------

/// CreateMultipartUpload: die offene Session-Zeile (kein Part, created_at =
/// jetzt) via `client_write` — interner Pfad, NICHT die oeffentliche Meta-
/// Route (die sperrt `!`-Praefixe; Task-4-Review).
pub async fn create_upload(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<(), UploadError> {
    validate(bucket, key, upload_id)?;
    let row = SessionRow {
        phase: SessionPhase::Open,
        created_at_ms: now_epoch_ms(),
        parts: vec![],
    };
    let cmd = MetaCmd::Put {
        key: session_key(bucket, key, upload_id),
        value: session_bytes(&row),
    };
    match commit_register(&deps.meta, cmd).await {
        Ok(_) => Ok(()),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::Created,
        }),
        Err(e) => Err(UploadError::Meta(e.to_string())),
    }
}

/// UploadPart: ein Part <= 16 MiB als EIN Fragment (BLAKE3 + MD5, r-fache
/// Replikation mit fsync-Ack), dann die Session-Zeile updaten (gleiche
/// PartNumber ueberschreibt — S3-Semantik; Offsets neu berechnet).
/// `replication`: Bucket-FAKTOR (Ledger H2 — Part-Platzierung wie die
/// Fragment-Pipeline).
pub async fn upload_part(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    body: impl AsyncRead + Unpin,
    replication: usize,
) -> Result<PartMeta, UploadError> {
    validate(bucket, key, upload_id)?;
    if !(PART_NUMBER_MIN..=PART_NUMBER_MAX).contains(&part_number) {
        return Err(UploadError::InvalidPart(format!(
            "partNumber {part_number} ausserhalb {}..={}",
            PART_NUMBER_MIN, PART_NUMBER_MAX
        )));
    }
    let mut row = match read_session(deps, bucket, key, upload_id).await? {
        None => return Err(UploadError::NoSuchUpload),
        Some(r) => r,
    };
    if row.phase != SessionPhase::Open {
        return Err(UploadError::NoSuchUpload);
    }
    let part = stage_part(deps, bucket, key, upload_id, part_number, body, replication).await?;
    apply_part_to_session(&mut row, &part);
    let cmd = MetaCmd::Put {
        key: session_key(bucket, key, upload_id),
        value: session_bytes(&row),
    };
    match commit_register(&deps.meta, cmd).await {
        Ok(_) => Ok(part),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::PartUploaded(md5_digest_hex(&part.md5)),
        }),
        Err(e) => Err(UploadError::Meta(e.to_string())),
    }
}

/// Body-Staging eines Parts (Task 13): Body lesen (<= 16 MiB), BLAKE3/MD5,
/// Platzierung + r-fache Replikation der Fragment-Chunks — OHNE Session-
/// Zeilen-Commit.
///
/// Warum getrennt: aws-cli laedt Parts PARALLEL (s3transfer). Der alte
/// Weg (Read der Zeile -> Chunk -> Commit der ganzen Zeile) war ein
/// loser Read-Modify-Write: zwei parallele Parts lasen dieselbe Zeile,
/// der letzte Commit gewann — Updates gingen verloren. Der Knoten ruft
/// daher hier nur das Staging auf und commitet die Zeile anschliessend
/// atomar AM Leader (`apply_part_to_session` unter Leader-Mutex, Route
/// `/v1/object/session-part`).
pub async fn stage_part(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    mut body: impl AsyncRead + Unpin,
    replication: usize,
) -> Result<PartMeta, UploadError> {
    validate(bucket, key, upload_id)?;
    if !(PART_NUMBER_MIN..=PART_NUMBER_MAX).contains(&part_number) {
        return Err(UploadError::InvalidPart(format!(
            "partNumber {part_number} ausserhalb {}..={}",
            PART_NUMBER_MIN, PART_NUMBER_MAX
        )));
    }
    // Body mit Obergrenze lesen: > 16 MiB -> EntityTooLarge (ein Part =
    // ein Fragment; darueber zerbroechte das Session-Schema).
    let mut buf = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        let n = body.read(&mut chunk).await.map_err(UploadError::Body)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > PART_MAX_SIZE {
            return Err(UploadError::EntityTooLarge);
        }
    }

    // BLAKE3 (Chunk-Store) + MD5 (Part-ETag / Multipart-Regel).
    let mut md5 = Md5::new();
    md5.update(&buf);
    let md5_bytes: [u8; 16] = md5.finalize().into();
    let mut hasher = blake3::Hasher::new();
    hasher.update(&buf);
    let hash = *hasher.finalize().as_bytes();

    // Platzierung + r-fache Replikation (leerer Part: kein Chunk).
    let mut owners: Vec<NodeId> = Vec::new();
    if !buf.is_empty() {
        let pkey = part_chunk_key(bucket, key, upload_id, part_number);
        owners = placement::place(&pkey, &deps.ring.candidates(), replication)
            .map_err(UploadError::Placement)?
            .into_iter()
            .map(|o| NodeId(o.0))
            .collect();
        let client = deps.meta.raft_client();
        if let Err(e) = replicate_to_owners(client, &deps.ring, &hash, &buf, &owners).await {
            // Controller-Ruling (Task 5): Abandon statt DELETE — der
            // Waisen-GC (Task 7) holt nicht referierte Part-Chunks ein.
            return Err(UploadError::ReplicaUnavailable(format!(
                "part {part_number}: {e}"
            )));
        }
    }

    let len = buf.len() as u64;
    Ok(PartMeta {
        part_number,
        offset: 0,
        len,
        hash,
        md5: md5_bytes,
        size: len,
        owners,
    })
}

/// Part in die Session-Zeile einfuegen: gleiche PartNumber ueberschreibt
/// (S3), sonst anhaengen; Offsets neu berechnen. Geteilt zwischen der
/// Pipeline (`upload_part`) und der Leader-Route `/v1/object/session-part`
/// (Task 13 — atomarer Merge paralleler Parts).
pub fn apply_part_to_session(row: &mut SessionRow, part: &PartMeta) {
    match row
        .parts
        .iter_mut()
        .find(|p| p.part_number == part.part_number)
    {
        Some(slot) => *slot = part.clone(),
        None => row.parts.push(part.clone()),
    }
    recompute_offsets(&mut row.parts);
}

/// ListParts: die Session-Zeile (nur open — fehlend/aborted/completed ->
/// NoSuchUpload, S3-Semantik). Die Parts sind sortiert (recompute_offsets
/// sortiert bei jedem Update; hier zusaetzlich defensive Sortierung fuer
/// die Antwort).
pub async fn list_parts(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<SessionRow, UploadError> {
    validate(bucket, key, upload_id)?;
    let row = match read_session(deps, bucket, key, upload_id).await? {
        None => return Err(UploadError::NoSuchUpload),
        Some(r) => r,
    };
    list_parts_with_session(row)
}

/// Wie `list_parts`, aber mit bereits gelesener Session-Zeile (Task 13 —
/// Read-Forwarding; synchron, keine weiteren Reads).
pub fn list_parts_with_session(row: SessionRow) -> Result<SessionRow, UploadError> {
    if row.phase != SessionPhase::Open {
        return Err(UploadError::NoSuchUpload);
    }
    let mut row = row;
    row.parts.sort_by_key(|p| p.part_number);
    Ok(row)
}

/// Complete-Request gegen die Session pruefen: nicht leer, part_number
/// streng aufsteigend, Anzahl + Nummern + ETags genau wie die Session
/// (ETag-Vergleich case-insensitive gegen das gespeicherte Part-MD5).
fn validate_complete_request(row: &SessionRow, parts: &[PartRequest]) -> Result<(), UploadError> {
    if parts.is_empty() {
        return Err(UploadError::InvalidPart(
            "leere part-liste (mindestens ein part)".into(),
        ));
    }
    for w in parts.windows(2) {
        if w[0].part_number >= w[1].part_number {
            return Err(UploadError::InvalidPart(
                "part-nummern nicht streng aufsteigend".into(),
            ));
        }
    }
    if parts.len() != row.parts.len() {
        return Err(UploadError::InvalidPart(format!(
            "part-anzahl {} != session {}",
            parts.len(),
            row.parts.len()
        )));
    }
    for (req, meta) in parts.iter().zip(row.parts.iter()) {
        if req.part_number != meta.part_number {
            return Err(UploadError::InvalidPart(format!(
                "part {} fehlt in der session",
                req.part_number
            )));
        }
        if !req.etag.eq_ignore_ascii_case(&md5_digest_hex(&meta.md5)) {
            return Err(UploadError::InvalidPart(format!(
                "etag von part {} stimmt nicht mit der session ueberein",
                req.part_number
            )));
        }
    }
    Ok(())
}

/// Part-Chunk ueber die Owner holen und BLAKE3 gegen das Session-Hash
/// verifizieren (geteilt mit der Lese-Pipeline). Ein BLAKE3-Abweichler ist
/// Korruption (`Corrupt`, 500); Unerreichbarkeit bleibt retryable
/// (`ReplicaUnavailable`, 503) — die Fehlermeldung von `fetch_chunk` traegt
/// die Unterschied in beiden Faellen ("BLAKE3-Abweichung" vs. HTTP/Fehler).
async fn fetch_part_chunk(deps: &WriteDeps, part: &PartMeta) -> Result<Vec<u8>, UploadError> {
    if part.len == 0 {
        return Ok(Vec::new()); // Leerer Part: kein Chunk.
    }
    let client = deps.meta.raft_client();
    match fetch_chunk(client, &deps.ring, &part.hash, &part.hash, &part.owners).await {
        Ok(bytes) => Ok(bytes),
        Err(e) => {
            let detail = format!("part {}: {e}", part.part_number);
            if e.contains("BLAKE3") {
                Err(UploadError::Corrupt(detail))
            } else {
                Err(UploadError::ReplicaUnavailable(detail))
            }
        }
    }
}

/// CompleteMultipartUpload: Session lesen -> Parts pruefen (Anzahl/Nummern/
/// ETags + 5-MiB-Regel fuer Nicht-letztere) -> jeden Part-Chunk verifizieren
/// -> Manifest aus den Parts bauen -> Manifest r-fach replizieren -> EIN
/// Register-Commit (ETag `md5(concat)-N`) -> Session-Zeile loeschen.
/// `replication`: Bucket-FAKTOR (Manifest-Platzierung, Ledger H2).
pub async fn complete_upload(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[PartRequest],
    replication: usize,
) -> Result<CompleteResult, UploadError> {
    validate(bucket, key, upload_id)?;
    let row = match read_session(deps, bucket, key, upload_id).await? {
        // Idempotenz (dokumentiert): Zeile weg oder completed -> das
        // Register ist die Wahrheit.
        None => return idempotent_result(deps, bucket, key).await,
        Some(r) if r.phase == SessionPhase::Completed => {
            return idempotent_result(deps, bucket, key).await
        }
        Some(r) if r.phase == SessionPhase::Aborted => return Err(UploadError::NoSuchUpload),
        Some(r) => r,
    };
    complete_upload_with_session(deps, row, bucket, key, upload_id, parts, replication).await
}

/// Wie `complete_upload`, aber mit bereits gelesener Session-Zeile (Task 13
/// — Read-Forwarding). Die Zeile muss `Open` sein: verschwunden/completed
/// mappt der Wrapper auf die idempotente Register-Antwort, aborted auf
/// NoSuchUpload.
pub async fn complete_upload_with_session(
    deps: &WriteDeps,
    mut row: SessionRow,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: &[PartRequest],
    replication: usize,
) -> Result<CompleteResult, UploadError> {
    if row.phase != SessionPhase::Open {
        return Err(UploadError::NoSuchUpload);
    }

    // (1) Request gegen die Session pruefen + 5-MiB-Regel (S3: am Complete).
    // Defensive Sortierung: unsere Schreibpfade sortieren bei jedem Update,
    // aber die Validierung vergleicht streng aufsteigende Requests.
    row.parts.sort_by_key(|p| p.part_number);
    validate_complete_request(&row, parts)?;
    let non_final = row.parts.len().saturating_sub(1);
    for p in &row.parts[..non_final] {
        if p.len < PART_MIN_SIZE {
            return Err(UploadError::EntityTooSmall);
        }
    }

    // (2) Jeden Part-Chunk verifizieren (BLAKE3 gegen das Session-Hash) —
    // gewaehlte Variante: Hash gegen Chunk-Store pruefen (statt den
    // Session-Hash blind zu trauen).
    for p in &row.parts {
        let frag = fetch_part_chunk(deps, p).await?;
        if frag.len() as u64 != p.len {
            return Err(UploadError::Corrupt(format!(
                "part {}: laenge {} != session {}",
                p.part_number,
                frag.len(),
                p.len
            )));
        }
    }

    // (3) Manifest aus den Parts bauen (Offset kumuliert, sortiert nach
    // part_number — die Zeile traegt die Offsets schon). Leere Parts haben
    // keine Bytes: kein Manifest-Eintrag (ein Leser holt sonst einen
    // nicht existierenden Chunk).
    let entries: Vec<ManifestEntry> = row
        .parts
        .iter()
        .filter(|p| p.len > 0)
        .map(|p| ManifestEntry {
            offset: p.offset,
            len: p.len,
            hash: p.hash,
            owners: p.owners.clone(),
        })
        .collect();
    let manifest = Manifest {
        version: 1,
        prev: None,
        entries,
    };
    let manifest_content = manifest_bytes(&manifest);
    let manifest_hash = *blake3::hash(&manifest_content).as_bytes();
    let mkey = manifest_chunk_key(&manifest_hash);
    let mowners: Vec<NodeId> = placement::place(&mkey, &deps.ring.candidates(), replication)
        .map_err(UploadError::Placement)?
        .into_iter()
        .map(|o| NodeId(o.0))
        .collect();
    let client = deps.meta.raft_client();
    replicate_to_owners(
        client,
        &deps.ring,
        &manifest_hash,
        &manifest_content,
        &mowners,
    )
    .await
    .map_err(|e| UploadError::ReplicaUnavailable(format!("manifest-chunk: {e}")))?;

    // (4) ETag = md5(concat der Part-MD5-Digests)-N (S3-Regel; N = Anzahl
    // der Parts der Session, leere Parts zaehlen mit).
    let mut md5 = Md5::new();
    for p in &row.parts {
        md5.update(p.md5);
    }
    let etag = format!("{}-{}", md5_hex(md5), row.parts.len());
    let total_size: u64 = row.parts.iter().map(|p| p.len).sum();
    let register = ObjectRegister {
        size: total_size,
        etag: etag.clone(),
        manifest_hash,
        mtime_ms: now_epoch_ms(),
        content_type: None,
    };
    let mut result = CompleteResult {
        etag,
        size: total_size,
        version: 0,
        mtime_ms: register.mtime_ms,
    };

    // (5) EIN Register-Commit (T9-Muster) — das Objekt wird erst hier
    // sichtbar.
    let cmd = MetaCmd::Put {
        key: object_key(bucket, key),
        value: register_bytes(&register),
    };
    let commit = match commit_register(&deps.meta, cmd).await {
        Ok(c) => c,
        Err(WriteError::Follower { key, value, leader }) => {
            return Err(UploadError::Follower {
                key,
                value,
                leader,
                result: FollowerResult::Complete(result),
            })
        }
        Err(e) => return Err(UploadError::Meta(e.to_string())),
    };
    result.version = commit.version;

    // (6) Session-Zeile loeschen — das Register ist die Wahrheit. Schlaegt
    // der Loescher fehl (Meta), bleibt die Zeile open: ein Replay laeuft
    // erneut durch und committet das Register erneut — idempotent im
    // RESULTAT (gleicher Inhalt/ETag; mtime_ms weicht auf die Replay-Zeit —
    // register_bytes traegt `mtime_ms = jetzt`) — der Residuen-Pfad ist der
    // Sweeper (gc_chunks, completed-Residuen).
    let del = MetaCmd::Delete {
        key: session_key(bucket, key, upload_id),
    };
    match commit_register(&deps.meta, del).await {
        Ok(_) => Ok(result),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::Complete(result),
        }),
        Err(e) => {
            // Register steht (Wahrheit); nur der Zeilen-Loescher haengt —
            // kein Fehler fuer den Client, der Sweep raeumt das Residuum.
            tracing::warn!(
                "multipart: session-zeile nach register-commit nicht geloescht ({e}) — sweep raeumt das residuum"
            );
            Ok(result)
        }
    }
}

/// AbortMultipartUpload: offene Session -> NUR die Zeile loeschen. Die
/// Part-Chunks werden NICHT hier getilgt (Ledger H1 — der Store ist
/// content-addressed, ein Chunk identischen Inhalts kann von einem anderen
/// lebenden Objekt referenziert werden; der einzige sichere Chunk-Loescher
/// ist die referenzgepruefte Waisen-GC, Task 7): nach dem Zeilen-Loescher
/// zaehlt die Session nicht mehr als Referenz, die Parts fallen als Waisen
/// und der GC holt sie nach der Grace ein.
/// Fehlende/completed/aborted-Zeile -> `Gone` (S3-Schicht: 404
/// NoSuchUpload — dokumentierte Wahl statt 409: die Session ist nicht
/// mehr abortierbar).
pub async fn abort_upload(
    deps: &WriteDeps,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<AbortOutcome, UploadError> {
    validate(bucket, key, upload_id)?;
    let row = match read_session(deps, bucket, key, upload_id).await? {
        None => return Ok(AbortOutcome::Gone),
        Some(r) => r,
    };
    abort_upload_with_session(deps, row, bucket, key, upload_id).await
}

/// Wie `abort_upload`, aber mit bereits gelesener Session-Zeile (Task 13 —
/// Read-Forwarding); `None` (Zeile weg) mappt der Wrapper auf `Gone`.
pub async fn abort_upload_with_session(
    deps: &WriteDeps,
    row: SessionRow,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<AbortOutcome, UploadError> {
    if row.phase != SessionPhase::Open {
        // Residuum (completed/aborted-Zeile ueberlebt): nur die Zeile weg —
        // die Parts referenziert das Objekt (completed) bzw. sind schon weg.
        delete_row_best_effort(deps, bucket, key, upload_id).await;
        return Ok(AbortOutcome::Gone);
    }

    // Zeile loeschen (das Ende der Session) — die einzige Aktion. Follower
    // wird PROPAGIERT: auf einem Follow muss die oeffentliche Schicht die
    // Zeile an den Leader forwarden — ein bloes Best-Effort liesse die
    // Session dort open ueberleben (und wuerde sie wiedererstehen).
    let del = MetaCmd::Delete {
        key: session_key(bucket, key, upload_id),
    };
    match commit_register(&deps.meta, del).await {
        Ok(_) => Ok(AbortOutcome::Aborted),
        Err(WriteError::Follower { key, value, leader }) => Err(UploadError::Follower {
            key,
            value,
            leader,
            result: FollowerResult::Aborted,
        }),
        Err(e) => {
            // Selten (Gruppe nicht lokal): Kein Fehler fuer den Client —
            // der Sweeper raeumt die Zeile nach der Frist auf.
            tracing::warn!(
                "multipart: session-zeile nicht geloescht ({e}) — sweeper raeumt das residuum auf"
            );
            Ok(AbortOutcome::Aborted)
        }
    }
}

/// Zeilen-Loescher fuer Abort/Residuen: Follower -> strukturiert (die
/// oeffentliche Schicht forwardet); Meta-Fehler nur protokolliert (der
/// Sweeper raeumt Residuen nach der Frist auf — ein Abort-Scheitern waer
/// fuer den Client ein 503, obwohl die Session inhaltlich tot ist).
async fn delete_row_best_effort(deps: &WriteDeps, bucket: &str, key: &str, upload_id: &str) {
    let cmd = MetaCmd::Delete {
        key: session_key(bucket, key, upload_id),
    };
    if let Err(e) = commit_register(&deps.meta, cmd).await {
        tracing::warn!(
            "multipart: session-zeile nicht geloescht ({e}) — sweeper raeumt das residuum auf"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Part-Groessen-Konstanten (S3-Regel + Fragment-Breite).
    #[test]
    fn part_grenzen() {
        assert_eq!(PART_MAX_SIZE, 16 * 1024 * 1024);
        assert_eq!(PART_MIN_SIZE, 5 * 1024 * 1024);
        assert_eq!((PART_NUMBER_MIN, PART_NUMBER_MAX), (1, 10000));
    }

    /// Offsets: sortiert nach part_number, kumulativ — auch wenn die Parts
    /// ausser der Reihenfolge in der Zeile liegen (Replay-Upload).
    #[test]
    fn recompute_offsets_sortiert_kumulativ() {
        let mut parts = vec![
            PartMeta {
                part_number: 3,
                offset: 999,
                len: 5,
                hash: [0; 32],
                md5: [0; 16],
                size: 5,
                owners: vec![],
            },
            PartMeta {
                part_number: 1,
                offset: 999,
                len: 10,
                hash: [0; 32],
                md5: [0; 16],
                size: 10,
                owners: vec![],
            },
            PartMeta {
                part_number: 2,
                offset: 999,
                len: 0,
                hash: [0; 32],
                md5: [0; 16],
                size: 0,
                owners: vec![],
            },
        ];
        recompute_offsets(&mut parts);
        let order: Vec<u32> = parts.iter().map(|p| p.part_number).collect();
        assert_eq!(order, vec![1, 2, 3]);
        let offsets: Vec<u64> = parts.iter().map(|p| p.offset).collect();
        assert_eq!(offsets, vec![0, 10, 10], " leerer Part verschiebt nichts");
    }

    /// apply_part_to_session (Task 13): neuer Part wird angehaengt, gleiche
    /// PartNumber ueberschreibt (S3) — Offsets bleiben kumulativ sortiert.
    #[test]
    fn apply_part_to_session_anhaengen_und_ueberschreiben() {
        let mut row = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 0,
            parts: vec![],
        };
        let p1 = PartMeta {
            part_number: 1,
            offset: 0,
            len: 10,
            hash: [1; 32],
            md5: [1; 16],
            size: 10,
            owners: vec![],
        };
        let p2 = PartMeta {
            part_number: 2,
            offset: 0,
            len: 5,
            hash: [2; 32],
            md5: [2; 16],
            size: 5,
            owners: vec![],
        };
        apply_part_to_session(&mut row, &p1);
        apply_part_to_session(&mut row, &p2);
        assert_eq!(row.parts.len(), 2);
        assert_eq!(row.parts[1].offset, 10, "kumulativer Offset");
        // Gleiche Nummer ueberschreibt (Laege bleibt, Inhalt neu).
        let p1b = PartMeta {
            part_number: 1,
            offset: 0,
            len: 7,
            hash: [3; 32],
            md5: [3; 16],
            size: 7,
            owners: vec![],
        };
        apply_part_to_session(&mut row, &p1b);
        assert_eq!(row.parts.len(), 2, "Ueberschreiben, kein Anhaengen");
        assert_eq!(row.parts[0].md5, [3; 16]);
        let offsets: Vec<u64> = row.parts.iter().map(|p| p.offset).collect();
        assert_eq!(offsets, vec![0, 7], "Offsets nach Ueberschreibung neu");
    }

    /// Kanten-Validierung: NUL in bucket/key, leere uploadId, '/' oder NUL
    /// in der uploadId -> InvalidKey; normale Werte passen.
    #[test]
    fn validate_ablehnt_nul_und_slash() {
        assert!(validate("b", "k", "0123456789abcdef").is_ok());
        assert!(matches!(
            validate("b\0", "k", "id"),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k\0", "id"),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k", ""),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k", "a/b"),
            Err(UploadError::InvalidKey)
        ));
        assert!(matches!(
            validate("b", "k", "a\0b"),
            Err(UploadError::InvalidKey)
        ));
    }

    /// Complete-Request-Validierung: leer, nicht aufsteigend, Anzahl/Muster/
    /// ETag-Abweichung -> InvalidPart; exakte Übereinstimmung geht durch.
    #[test]
    fn validate_complete_request_prueft_session() {
        let row = SessionRow {
            phase: SessionPhase::Open,
            created_at_ms: 0,
            parts: vec![
                PartMeta {
                    part_number: 1,
                    offset: 0,
                    len: 5 * 1024 * 1024,
                    hash: [0; 32],
                    md5: [0xAB; 16],
                    size: 5 * 1024 * 1024,
                    owners: vec![],
                },
                PartMeta {
                    part_number: 2,
                    offset: 5 * 1024 * 1024,
                    len: 7,
                    hash: [0; 32],
                    md5: [0xCD; 16],
                    size: 7,
                    owners: vec![],
                },
            ],
        };
        let ok = |parts: Vec<PartRequest>| validate_complete_request(&row, &parts).is_ok();
        let bad = |parts: Vec<PartRequest>| validate_complete_request(&row, &parts).is_err();
        assert!(ok(vec![
            PartRequest {
                part_number: 1,
                etag: "ab".repeat(16)
            },
            PartRequest {
                part_number: 2,
                etag: "cd".repeat(16)
            },
        ]));
        // Case-insensitive (S3-ETags sind lowercase; Clients koessen Grossbuchstaben).
        assert!(ok(vec![
            PartRequest {
                part_number: 1,
                etag: "AB".repeat(16)
            },
            PartRequest {
                part_number: 2,
                etag: "CD".repeat(16)
            },
        ]));
        assert!(bad(vec![]), "leere liste");
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 2,
                    etag: "cd".repeat(16)
                },
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
            ]),
            "nicht aufsteigend"
        );
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
            ]),
            "doppelte nummer"
        );
        assert!(
            bad(vec![PartRequest {
                part_number: 1,
                etag: "ab".repeat(16)
            }]),
            "anzahl"
        );
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 1,
                    etag: "ef".repeat(16)
                },
                PartRequest {
                    part_number: 2,
                    etag: "cd".repeat(16)
                },
            ]),
            "etag-weichung"
        );
        assert!(
            bad(vec![
                PartRequest {
                    part_number: 1,
                    etag: "ab".repeat(16)
                },
                PartRequest {
                    part_number: 3,
                    etag: "cd".repeat(16)
                },
            ]),
            " fremde nummer"
        );
    }
}
