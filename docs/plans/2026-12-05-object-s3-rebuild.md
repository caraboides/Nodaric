# Nodaric Plan 3: Objektdaten, S3-Oberfläche, Rebuild — Implementierungsplan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `aws cp` (inkl. grosser Dateien), `s3fs`-Mount und `rclone` funktionieren gegen einen echten 3-Knoten-dev-cluster; Node-Ausfall wird automatisch nachgebaut und im Admin-UI als Ring mit Flüssen sichtbar.

**Architecture:** Neues Crate `nodaric-data` (Chunk-Ablage + interne Daten-Routen + Platzierung) unterhält die Content-Schicht; Objekt-Register und Multipart-Sessions liegen als Zeilen in der bestehenden Meta-SM (linearisiert, repliziert, snapshotfähig); `nodaric-s3` (SigV4 + XML) ist die client-facing Fassade; ein Rebuild-Koordinator auf dem Config-Leader treibt Nachbau mit Manifest-V2-Owner-Wechsel und Telemetrie für die UI.

**Tech Stack:** Rust (stable 1.100.1, rust-toolchain.toml), axum, redb, openraft 0.10.2 (workspace), blake3, md5 (neue kleine Dep), tokio; UI: React + CoreUI + Vite (bestehend).

**Spec:** `docs/design-plan3-object-s3-rebuild.md` (freigegeben 2026-12-05); Systemregeln aus `docs/design.md`; Plan-2-Primitive aus den gemergten Crates.

## Global Constraints

- `cargo test --workspace` bleibt bei jedem Task grün (Basis: 169 Tests); keine bestehende Test-Assertion abgeschwächt oder gelöscht.
- Gate G1: jede neue **interne** Route (Daten, Rebuild-Koordination) verlangt `X-Nodar-Raft`-Secret **vor** jedem Handle-/IO-Kontakt (401 sonst); nur `/v1/s3/**`-Public-Fläche nutzt SigV4.
- Zahlen aus `design.md` sind verbindlich: 16-MiB-Chunk-Grösse, r ≥ 3 (kein r=2), `PutObject`-ACK erst wenn **alle** r Replikate fsync-bestätigt haben, sonst `503`; Disjunkte Replikate; keine Deduplizierung.
- Deutsch + Schweiz (Schweizer Rechtschreibung, keine Eszett-Ligatur) in Doku/Kommentaren; Code-Identifikatoren englisch.
- Wiederverwendung vor Neubau: `verify_secret`/`RaftHttpState`-Muster, `strict_query_string`, `client_write` + `wait_all_applied`, Watcher-Mapperneuerung (≤ 2 s), `split_guard`-Muster, Store-Tx-Muster (fsync vor Antwort).
- Neue Secrets/Keys nie in Status-Outputs oder Logs serialisieren.
- Kein TLS (Betreiber-Entscheid); LAN-Trust wie raft-secret.

## Review Focus

1. **aws-cli-Wire-Kompatibilität**: `aws cp` sendet teils `aws-chunked`-Transfer-Encoding und Checksum Trailer (`x-amz-checksum-*`) — Gateway muss dekodieren oder sauber ablehnen; ein Reasonable erwartet: `aws s3 cp` ohne Flags funktioniert. → Task 13 pinnt es mit echtem aws-cli-Lauf.
2. **s3fs-Alltag**: Attribut-Caching braucht `Last-Modified`, Delimiter-Listing (`/`), Directory-Marker (`key/`), `GetBucketLocation`, path-style — ein Reasonable erwartet: Mount + `ls`/`cp`/`stat` funktionieren. → Tasks 4, 11–13.
3. **rclone-Bulk-Delete + Continuation**: `DeleteObjects`-Batch-XML und `continuation-token`-Semantik (kein S3-Seiten-Sprungfehler) — ein Reasonable erwartet: `rclone copy` + `rclone delete` komplett. → Tasks 12–13.
4. **Multipart-Crash-Fenster**: Chunk fsync, aber Session-Zeile verloren; Complete doppelt; Abort gegen Complete — Expectation: keine verwaisten gezählten Chunks (GC), idempotentes Complete, Abort räumt ab. → Tasks 12, 7.
5. **Rebuild-Crash + Owner-Wechsel**: Manifest-V2-Commit mitten im Nachbau, Ziel-Knoten stirbt, alter Knoten kehrt mit Stale-Chunks zurück — Expectation: Objekt bleibt lesbar via Überlebende, Stale-Chunks werden eingesammelt. → Tasks 15, 7.

---

## Abschnitt A — Chunk-Plane

### Task 1: ChunkStore (Disk-Ablage)

**Files:**
- Create: `crates/nodaric-data/Cargo.toml`, `crates/nodaric-data/src/lib.rs`
- Modify: Root-`Cargo.toml` (workspace member + `blake3` vorhanden, `md5` neu als Dep von nodaric-s3 in Task 8)

**Interfaces:**
- Consumes: `nodaric-store` nicht (eigene Dateiablage unter `data_dir/chunks/`)
- Produces: `pub struct ChunkStore::open(dir: &Path) -> io::Result<Self>`; `put(hash: &[u8; 32], bytes: impl AsyncRead + Unpin) -> io::Result<u64 /*groesse*/>` (idempotent: gleiche Hashes überschreiben sich inhaltlich nicht); `get(hash) -> io::Result<Option<Cursor-ish Bytes>>`; `delete(hash) -> io::Result<bool /*war da*/>`; `inventory() -> io::Result<Vec<[u8; 32]>>`; `size_on_disk() -> io::Result<u64>`

- [x] Step 1: Unit-Tests `roundtrip_binfaellige_bytes` (0x00/0xFF-Inhalt), `put_idempotent_gleicher_hash`, `delete_entfernt_nur_das_chunk`, `inventory_sortiert`, `restart_behaelt_alle_chunks` (Store droppen, neu öffnen aus demselben Verzeichnis)
- [x] Step 2: Laufen lassen → rot (Crate existiert nicht)
- [x] Step 3: Implementieren: ein File pro Chunk (`<hex>.chunk`, tmp + `rename` atomar), `fsync` vor Antwort, Hash-Verifikation beim `put` (BLAKE3 inkrementell über den Stream, Abbruch bei Mismatch → File weg)
- [x] Step 4: `cargo test -p nodaric-data` grün
- [x] Step 5: Commit `feat(data): chunk store on disk`

### Task 2: Interne Daten-Routen (G1)

**Files:**
- Create: `crates/nodaric-data/src/http.rs`
- Modify: `crates/nodaric-node/src/http.rs` (`rpc_app`: `data_router` mergen, nur im `[raft]`-Zweig wie raft/meta)

**Interfaces:**
- Consumes: `ChunkStore`, `verify_secret`-Muster aus `nodaric-raftbase/src/http.rs` (**Entscheidung hier fest: wiederverwendetes raft-secret**, eigenes Daten-Secret bewusst verworfen — eine Vertrauensdominanz, dev-cluster generiert bereits eines)
- Produces: `pub fn data_router(store: Arc<ChunkStore>, secret: String) -> Router` mit `POST /v1/data/chunk/:hash` (Body = Rohe Bytes, Query `?size=`), `GET /v1/data/chunk/:hash` (Bytes + `X-Nodar-Chunk-Size`), `DELETE /v1/data/chunk/:hash` (idempotent 200/404-frei), `GET /v1/data/inventory`

- [x] Step 1: Test `data_routes_require_secret` durch den **echten** Node-Router (Muster `meta_mount_requires_secret`): ohne Header → 401, Handler zählt Kontaktzähler
- [x] Step 2: rot → gruen: `put_chunk_http_roundtrip` (POST→GET Bytes identisch, gross 17 MiB), `delete_chunk_idempotent`, `inventory_route`
- [x] Step 3: `cargo test --workspace` grün
- [x] Step 4: Commit `feat(data): chunk http routes behind g1`

### Task 3: Platzierung (Ring + disjunkte Replikate)

**Files:**
- Create: `crates/nodaric-data/src/placement.rs`

**Interfaces:**
- Produces: `pub fn keyspace_token(cluster_id: &str, public_key_hex: &str) -> u64` (= BLAKE3(`cluster_id || public_key_hex`)[..8] big-endian; `cluster_id` stammt aus dem Join-Token/`[cluster]`-Config, `public_key` aus `PeerWire`); `pub struct Candidate { pub id: NodeId, pub token: u64, pub data_weight: u16 }`; `pub fn place(chunk_key: &[u8], candidates: &[Candidate], r: usize) -> Result<[NodeId; r], PlacementError>` — Ring-Sortierung aufsteigend nach `token`, Startposition = BLAKE3(chunk_key)[..8] als Ring-Index, danach die ersten `r` **verschiedenen** Kandidaten mit `data_weight > 0` im Wrap; deterministisch; `PlacementError::NotEnoughDataNodes` wenn Kandidaten < r

- [x] Step 1: Unit-Tests `ring_start_rotation` (Startpunkt variiert pro chunk_key, Reihenfolge trotzdem deterministisch), `disjunkt_und_gewicht_gefiltert` (data_weight=0-Kandidaten werden nie gewählt), `zu_wenig_knoten_fehler`, `wrap_ueber_ringende`
- [x] Step 2: rot → gruen; `cargo test -p nodaric-data`
- [x] Step 3: Commit `feat(data): token ring placement`

### Task 4: Objekt-Register + Manifest-Schemata + Reserviertes Präfix

**Files:**
- Create: `crates/nodaric-meta/src/object.rs`
- Modify: `crates/nodaric-meta/src/api.rs` (public `/v1/meta/list` und `get` lehnen Präfix `!uploads/` bzw. `!` mit 400 ab)

**Interfaces:**
- Produces: `pub struct ObjectRegister { pub size: u64, pub etag: String, pub manifest_hash: [u8; 32], pub mtime_ms: u64, pub content_type: Option<String> }`; `pub struct ManifestEntry { pub offset: u64, pub len: u64, pub hash: [u8; 32], pub owners: Vec<NodeId> }`; `pub struct Manifest { pub version: u8, pub prev: Option<[u8; 32]>, pub entries: Vec<ManifestEntry> }` (V1: version=1, prev=None); `pub fn manifest_bytes(m: &Manifest) -> Vec<u8>` (serde_json kanonisch); `pub fn parse_manifest(bytes) -> Result<Manifest, ...>`; Codecs für Register/Manifest als JSON-Bytes; `pub const UPLOADS_PREFIX: &[u8] = b"!uploads/"`; `pub fn object_key(bucket: &str, key: &str) -> Vec<u8>` (= `bucket ++ [0] ++ key`, NUL-Regeln wie `MetaKey::encode`)

- [x] Step 1: Unit `manifest_roundtrip` (inkl. leere entries, binäre Hashes), `register_roundtrip` (alle Felder, content_type None), `object_key_nul_regeln` (Muster aus T9)
- [x] Step 2: rot → gruen
- [x] Step 3: API-Sperre: `list`/`get` mit Präfix `!` → 400 `Gesperrtes Präfix`; Test `reserved_prefix_blocked`
- [x] Step 4: `cargo test -p nodaric-meta` grün
- [x] Step 5: Commit `feat(meta): object register and manifest schemas`

### Task 5: Schreib-Pipeline (einteilig + Multi-Chunk)

**Files:**
- Create: `crates/nodaric-data/src/write.rs`
- Modify: `crates/nodaric-node/src/runtime.rs` (Daten-Zugriff für Tests-Seam), `crates/nodaric-node/tests/data_e2e.rs` (neu)

**Interfaces:**
- Consumes: Tasks 1–4; `MetaRaft`-Client der Objekt-Shard-Gruppe (via `MetaService`/ConfigRole-Mitglieder, inkl. `data_weight` aus `PeerWire`/`ConfigRole`)
- Produces: `pub struct WriteDeps { pub meta: Arc<MetaService>, pub data: Arc<ChunkStore>, pub ring: RingInfo /* Token je Member + data_weight */ }`; `pub async fn put_object(deps: &WriteDeps, bucket: &str, key: &str, body: ByteStream, content_type: Option<String>) -> Result<PutResult, WriteError>` mit `PutResult { etag: String, size: u64, version: u64 }`; Ablauf: (1) Body streamen in ≤ 16-MiB-Fragmente, pro Fragment BLAKE3; (2) `place()` pro Fragment; (3) Fragment parallel an r Daten-Nodes via `POST /v1/data/chunk/{hash}`, **alle r** fsync-Bestätigungen abwarten, Timeout/Fehler → `WriteError::ReplicaUnavailable` (503-semantik, kein Teil-Erfolg); (4) Manifest bauen (entries mit Owner-Sets), Manifest-Chunks selbst r-fach replizieren; (5) **ein** `client_write` auf der Meta-Gruppe: Objekt-Register-Zeile (`MetaCmd::Put`) mit JSON des Registers → `wait_all_applied` über alle Replikate (Muster T9); `mtime_ms = SystemTime::now()`

- [x] Step 1: e2e `put_object_small_and_get_over_owners`: 3-Knoten-Cluster (T11-Helfer), `put_object` 100 KiB → GET an einem Owner-Lesen gibt identische Bytes, Register-Zeile exists mit size/etag/manifest_hash
- [x] Step 2: e2e `put_object_multi_chunk_replicates_all_r`: 40 MiB → 3 Fragmente, je Owner-Set disjunkt, GET über jeden Owner funktioniert, Manifest-Liste sortiert nach offset
- [x] Step 3: rot → implementieren → gruen; e2e `put_object_503_when_replica_down`: ein Daten-Knoten gestoppt → `ReplicaUnavailable`, **kein** Register-Commit (objekt fehlt danach)
- [x] Step 4: `cargo test --workspace` grün
- [x] Step 5: Commit `feat(data): object write pipeline with all-replica ack`

### Task 6: Lösch-Pipeline

**Files:**
- Modify: `crates/nodaric-data/src/write.rs`
- Test: `crates/nodaric-node/tests/data_e2e.rs`

**Interfaces:**
- Produces: `pub async fn delete_object(deps, bucket, key) -> Result<bool /*existierte*/, DeleteError>`; Reihenfolge: Register-Zeile linearisiert löschen (`MetaCmd::Delete` + `wait_all_applied`) → danach Chunk- und Manifest-Löschung auf den Owner-Nodes best-effort (Fehler → warn; Orphans fängt Task 7). Register-Weg ist die Wahrheit: nach Delete sind Get/List 404.

- [x] Step 1: e2e `delete_object_removes_register_then_chunks`: put → delete → get 404; Owner-Chunk-Files weg (Direkt-Lesartefakt oder inventory-Route)
- [x] Step 2: e2e `delete_missing_returns_false`
- [x] Step 3: rot → gruen → `cargo test --workspace`
- [x] Step 4: Commit `feat(data): object delete pipeline`

### Task 7: Orphan-GC (Koordinator-gesteuert)

**Files:**
- Create: `crates/nodaric-meta/src/gc_chunks.rs` (Koordinator-Logik, läuft auf Config-Leader wie Planner/GC-Muster T15)
- Modify: `crates/nodaric-node/src/runtime.rs` (Spawn im Planner-Takt)

**Interfaces:**
- Consumes: `GET /v1/data/inventory` (Task 2) pro Daten-Node; Register-Scan über alle Shard-Gruppen (`MetaStateMachine::list` je Gruppe, `!uploads/`-Zeilen mitzählen als lebende Referenzen); Konfig-Schwelle `orphan_grace` (Default 3600 s, Test-Seam)
- Produces: `pub async fn orphan_sweep(deps) -> SweepReport { deleted: usize, bytes_freed: u64, kept_referenced: usize }`; Regel: Chunk auf Node N ist Referenz-frei, wenn (a) kein Manifest **irgendeiner** Gruppenreferenz ihn listet ODER das referenzierende Manifest kein existierendes Register hat, und (b) kein Inventory-Eintrag jünger als Grace ist (Schutz vor In-Flight-Writes: Chunk-File-Mtimestamp); deletion via `DELETE /v1/data/chunk/{hash}` auf dem Besitz-Node

- [x] Step 1: Unit `referenced_survives` / `unreferenced_after_grace_deleted` / `fresh_chunk_kept` (Grace-Test-Seam)
- [x] Step 2: e2e `orphan_chunk_gc_collects_unreferenced`: Chunk per Route direkt ablegen (kein Register) + Grace=0 → Sweep löscht ihn; echtes Objekt bleibt heil
- [x] Step 3: rot → gruen → `cargo test --workspace`
- [x] Step 4: Commit `feat(data): orphan chunk gc`

---

## Abschnitt B — S3-Gateway (inkl. vorgezogener Abschnitt-C-Basis)

### Task 8: SigV4 + S3-Benutzerverwaltung

**Files:**
- Create: `crates/nodaric-s3/Cargo.toml`, `crates/nodaric-s3/src/sigv4.rs`, `crates/nodaric-s3/src/users.rs`
- Modify: `crates/nodaric-config/src/lib.rs` (`ConfigCmd::S3User { access_key, secret, removed: bool }` + Apply + Persistenz), `crates/nodaric-node/src/cli.rs` (`nodaric s3-user create|list|delete`), Root-Cargo (`md5`-Dep)

**Interfaces:**
- Produces: `pub struct S3User { pub access_key: String, pub secret: String }`; `pub fn generate_user() -> S3User` (20/40 Zeichen, OS-Random wie `cluster keygen`); `pub fn verify_sigv4(req: &RequestParts, user: &S3User) -> Result<(), SigV4Error>` — Canonical Request (Method, Path, Query sortiert, Header `host` + signed), Scope `date/region/s3/aws4_request`, Signing-Key-Kette, **constant-time** Secret-Vergleich; `UNSIGNED-PAYLOAD` und `x-amz-content-sha256` werden akzeptiert (LAN-Trust, inhaltliche Integrität kommt aus BLAKE3/Manifest); Secret liegt im Klartext in der Config-SM (dokumentiert: Vertrauensdomäne wie raft-secret, Non-Goal IAM)

- [x] Step 1: Unit `sigv4_valid_signature_ok`, `tampered_secret_rejected`, `missing_header_rejected`, `unsigned_payload_accepted`, `query_sortierung_kanonisch` (feste Vektoren nach AWS-Beispiel)
- [x] Step 2: config-Unit `s3_user_roundtrip` (create/apply/reload/snapshot); CLI-Unit Parse
- [x] Step 3: rot → gruen → `cargo test --workspace`
- [x] Step 4: Commit `feat(s3): sigv4 verification and user management`

### Task 9: Bucket-Fläche + stabiles Code-Feld (Abschnitt C, vorgezogen)

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs` (`ConfigCmd::AddBucketWithFactor { name, owner, created_at, factor: u16 }` + `SetBucketFactor { name, factor }`; **AddBucket bleibt unverändert** (Bincode-Log-Replay!), Apply setzt bei altem Befehl factor=3; `ConfigResponse` bekommt `code: Option<String>` mit stabilen Werten `"already_exists" | "not_found" | "invalid_factor" | "overlap" | …` — Reason-String-Kopplung aus T6/T9 ablösen), `crates/nodaric-node/src/http.rs` (`POST/DELETE /v1/config/buckets`, G1 via `split_guard`-Muster; `status.buckets`-Feld), `crates/nodaric-node/src/cli.rs` (`nodaric bucket create|delete`)
- Bucket-Faktor-Validierung: `factor ≥ 3` und `factor ≤ Anzahl Members mit data_weight > 0` (gegen die committete Map prüfen — T14-Lehre)

**Interfaces:**
- Produces: HTTP `POST /v1/config/buckets {name, factor?}` → 201 | 409 `already_exists`; `DELETE /v1/config/buckets/{name}` → 204 | 404 `not_found`; Status `buckets: [{name, factor, owner, created_at}]`

- [x] Step 1: config-Units `add_bucket_with_factor_persists`, `old_addbucket_defaults_factor3` (Replay-Verträglichkeit!), `factor_validation` (<3, > Knotenzahl, unbekannte Member), `code_field_stable`
- [x] Step 2: rot → gruen; HTTP-Test durch echten Router: dup → 409 + code, remove-fehlend → 404 + code (Muster T14-Regressionen)
- [x] Step 3: `cargo test --workspace`
- [x] Step 4: Commit `feat(config): bucket surface with factor and stable codes`

### Task 10: S3-Bucket-Operationen + XML-Fehlerformat

**Files:**
- Create: `crates/nodaric-s3/src/buckets.rs`, `crates/nodaric-s3/src/xml.rs` (S3Error: `<Error><Code/><Message/><RequestId/></Error>` + korrekte HTTP-Codes), `crates/nodaric-s3/src/routes.rs` (Mount)
- Modify: `crates/nodaric-node/src/{http.rs,runtime.rs}` (SigV4-Middleware vor den S3-Routen; `[s3]`-Port oder rpc-Listener-Nest — Entscheidung im Task, dev-cluster-Konvention wins)

**Interfaces:**
- Produces: `PUT /v1/s3/{bucket}` (CreateBucket — serialisiert via Config-`client_write`, Mapping: code `already_exists` → 409 BucketAlreadyExists), `DELETE` (leer-Check via Meta-SM `list(prefix=bucket\0, limit=1)` → 409 BucketNotEmpty), `HEAD` (200|404), `GET /v1/s3/` (ListBuckets-XML), `GET /v1/s3/{bucket}?location` (GetBucketLocation → `<LocationConstraint>us-east-1</LocationConstraint>`)

- [x] Step 1: e2e (signed HTTP) `s3_bucket_lifecycle`: create → head → list → delete → head 404; dup create → 409 mit korrektem XML-Code
- [x] Step 2: `delete_nonempty_bucket_409`
- [x] Step 3: rot → gruen → `cargo test --workspace`
- [x] Step 4: Commit `feat(s3): bucket operations`

### Task 11: Objekt-Operationen (Put/Get/Head/Delete/Copy + Range)

**Files:**
- Create: `crates/nodaric-s3/src/objects.rs`
- Modify: `crates/nodaric-s3/src/routes.rs`

**Interfaces:**
- Consumes: Task-5/6-Pipelines; `MetaStateMachine::get` linearisiert (Leader-Route-Muster T9)
- Produces: `PUT /v1/s3/{bucket}/{key..}` (Body-Stream; `Content-Type`-Header oder `application/octet-stream`; `x-amz-checksum-*`/`aws-chunked`-Dekodierung hier schon andocken, falls trivial — sonst Task 13), ETag = MD5-Inhalt hex; `GET` inkl. `Range: bytes=a-b` (Chunk-Offsets aus Manifest → Slice über Chunk-Grenzen hinweg; 206 + Content-Range, sonst 200); `HEAD` (Last-Modified = `mtime_ms` als HTTP-Datum — s3fs-Attribut-Caching); `DELETE` → 204 (immer, auch fehlend — S3-Semantik); `PUT` mit `x-amz-copy-source` → CopyObject (Quelle linearisiert lesen → Ziel-Pipeline); **`GET /v1/s3/{bucket}?list-type=2`** (ListObjectsV2: `prefix`, `delimiter`, `continuation-token`, `max-keys` ≤ 1000, `start-after`) — gebaut auf dem bestehenden Multi-Shard-Merge `nodaric_meta::api::merge_list` (T10-Semantik: Common-Prefixes, Cursor = letzter Roh-Key), Keys werden auf S3-Form zurückgemappt (`bucket\0key` → `key`), `IsTruncated`/`NextContinuationToken` aus `truncated`/`next_start_after`

- [x] Step 1: e2e `s3_object_roundtrip_signed` (put→head(LastModified≠0)→get Bytes identisch→delete→get 404)
- [x] Step 2: `range_get_across_chunk_boundary` (40-MiB-Objekt, Range quer über Chunk 1/2-Grenze: korrekte Bytes + 206)
- [x] Step 3: `copy_object_works` (gleiches/unterschiedliches Bucket)
- [x] Step 4: `list_objects_v2_prefix_delimiter_pagination` (Keys mit `dir/`-Struktur: Common-Prefix-Gruppe exakt einmal über Seiten, continuation-token-Loop sammelt alle Keys genau einmal)
- [x] Step 5: rot → gruen → `cargo test --workspace`
- [x] Step 6: Commit `feat(s3): object operations with range, copy and list`

### Task 12: Multipart + Session-Registry + Sweeper

**Files:**
- Create: `crates/nodaric-s3/src/multipart.rs`, `crates/nodaric-meta/src/uploads.rs` (Session-Zeilen-Codec unter `!uploads/`)
- Modify: `crates/nodaric-meta/src/gc_chunks.rs` (Sweeper für verlassene Sessions > `upload_sweep_age`, Default 86400 s)

**Interfaces:**
- Session-Zeile (Meta-SM, Key `!uploads/{bucket}/{key}/{uploadId}`, uploadId = hex(u64) aus OS-Random): `{ phase: open|aborted|completed, parts: Vec<{part_number, offset, len, hash, size}> }`; Operationen: `CreateMultipartUpload` (Zeile via `client_write`), `UploadPart` (Part-Pipeline wie Task 5, aber Fragment → **ein** Part ≤ 16 MiB; Session-Zeile aktualisieren via `client_write`), `ListParts` (Zeile lesen, sortiert), `CompleteMultipartUpload` (Zeile lesen → alle Parts verifizieren (Hash gegen Chunk-Store) → Manifest aus Parts bauen → Manifest r-fach replizieren → Register-Commit → Session-Zeile auf `completed` + Parts-Chunks bleiben (Referenz da!) → **idempotent**: gleicher Call = gleiches Resultat), `AbortMultipartUpload` (Phase aborted → Part-Chunks löschen; bereits completed → 409/200-Konflikt sauber); ETag = `md5(concat(mdns je Part))-N` (S3-Standard)

- [x] Step 1: e2e `multipart_full_flow`: 2 Parts à 16 MiB (Gesamt 32 MiB) → complete → get Bytes identisch → ETag endet auf `-2` → HeadObject size 32 MiB
- [x] Step 2: `multipart_abort_removes_part_chunks` (inventory prüft: Parts weg)
- [x] Step 3: `complete_idempotent_same_result` + `listparts_sorted`
- [x] Step 4: `sweeper_collects_stale_sessions` (Test-Seam age=0: Session ohne complete → Chunks weg)
- [x] Step 5: rot → gruen → `cargo test --workspace`
- [x] Step 6: Commit `feat(s3): multipart upload`

### Task 13: Client-Akzeptanz (aws / rclone / s3fs) + Wire-Fixes

**Files:**
- Modify: `crates/nodaric-s3/src/**` ( aws-chunked-Dekodierung, Directory-Marker-Toleranz, `DeleteObjects`-Batch), `scripts/tests/s3_clients.sh` (neu), `docs/runbook-dev-cluster.md` (s3fs-Abschnitt)

**Interfaces:**
- `DeleteObjects` (`POST /v1/s3/{bucket}?delete`): Batch-XML `{objects:[{key}], quiet}` → Response-XML mit deleted-Liste; pro Key die Task-6-Pipeline
- `aws-chunked`: `Transfer-Encoding: aws-chunked` + Trailer-Decode im Body-Reader (chunk-size-Framing hex; falls `aws configure`-Flags das umgehen, Dokumentieren im Runbook statt Dekoder — Entscheidung nach erstem Lauf)
- Directory-Marker: Keys endend auf `/` mit size 0 sind vollwertige Objekte (put/get/list)

- [x] Step 1: `scripts/tests/s3_clients.sh` schreiben (dev-cluster fresh; `aws s3 cp` klein + **50 MiB multipart** + `md5sum`-Check; `aws s3 ls` mit delimiter; `rclone` (s3-Provider, path-style, URL-Style) copy + `rclone lsl` + `rclone delete` (bulk); s3fs: wenn fuse ci-tauglich → Mount+ls+dd-Check, sonst dokumentierter manueller Schritt)
- [x] Step 2: Lauf gegen den Stand → Failures dokumentieren (Wire-Minefield erwartet: Checksummen, aws-chunked, Encoding-Ecken)
- [x] Step 3: Fixes in `nodaric-s3` bis Skript grün; keine Client-Flags als Workaround ausser dokumentiert im Runbook
- [x] Step 4: `bash scripts/tests/s3_clients.sh` grün (2×); `cargo test --workspace`
- [x] Step 5: Commit `test(s3): client acceptance aws rclone s3fs`

---

## Abschnitt D — Rebuilder + Admin-UI

### Task 14: Rebuild-Erkennung + Job-Queue (Koordinator)

**Files:**
- Create: `crates/nodaric-data/src/rebuild.rs` (Koordinator), `crates/nodaric-node/src/runtime.rs` (Spawn)
- Persistenz: Job-Queue als JSON-Datei `data_dir/rebuild-queue.json` (einziger Writer = Koordinator; Node-Restart übernimmt Queue)

**Interfaces:**
- Produces: `pub struct RebuildJob { pub id: u64, pub chunk: [u8; 32], pub object_key: Vec<u8>, pub missing_owner: NodeId, pub sources: Vec<String /*addr*/>, pub target: NodeId, pub state: queued|running|done|failed, pub bytes_total: u64 }`; Scan (im Planner-Takt, Config-Leader): Manifeste aller registrierten Objekte lesen → Owner ∉ committete Members (oder im Dead-Node-Cache aus Plan 1) → Job mit Ziel via `place()` (disjunkt zu Quellen); `pub async fn detect_and_enqueue(deps) -> usize`

- [x] Step 1: Unit `detect_flags_dead_owner` / `healthy_cluster_no_jobs` / `queue_persisted_across_restart`
- [x] Step 2: e2e `rebuild_detects_killed_node`: 3-Knoten, Objekt mit Owner n1, n1 SIGKILL → innerhalb bounded time Job queued mit target ≠ {n1} ∪ Sources
- [x] Step 3: rot → gruen → `cargo test --workspace`
- [x] Step 4: Commit `feat(data): rebuild detection and queue`

### Task 15: Rebuild-Worker + Owner-Wechsel (Manifest V2)

**Files:**
- Modify: `crates/nodaric-data/src/rebuild.rs`, `crates/nodaric-data/src/write.rs` (Worker-Teil), Route `POST /v1/data/chunk/:hash/complete` (G1) für Ziel-Bestätigung

**Interfaces:**
- Ablauf pro Job: Koordinator (Config-Leader, Amendement — umgesetzt als Push statt Ziel-Node-Pull) `GET` vom erstbesten gesunden Source (Pacing + BLAKE3-Verifikation) → `POST` des Chunks an den Ziel-Node (`ChunkStore::put` + fsync + Ack) → Ziel-Bestaetigung `POST .../complete` (Read-Back) → Koordinator: **neues Manifest V2** `{version: 2, prev: Some(old_manifest_hash), entries mit aktualisiertem Owner-Set}` als neuen Chunk r-fach auf das **neue** Owner-Set replizieren → Register-Commit (`client_write`, `manifest_hash` + `mtime_ms`? — Register-Metadaten äusserlich unverändert ausser manifest_hash) → alter Job `done`; Crash-Fenster: Queue bleibt `running` → Neustart des Koordinators nimmt running-Jobs erneut an (idempotent: Chunk-put ist idempotent)
- **[data]-Config:** `rebuild_max_mib_per_s` (Default 200), `rebuild_max_parallel` (Default 2); Prioritätsregel Writes > Reads > Rebuild = Scheduler issuiert nie mehr als `max_parallel` Jobs; Bandbreiten-Messung pro Job (Bytes/Zeit) für ETA
- **Stale-Chunks bei Rückkehr** (Ledger-Klasse 4): Knoten nach Rejoin meldet Inventory vs. seine Ownership → Chunks ohne lebende Ownership-Referenz → Task-7-Sweep deckt ab (kein Sonderpfad)

- [x] Step 1: e2e `rebuild_restores_replication`: Kill n1 → Job läuft → Objekt voll funktionsfähig (get über jeden Owner) → Inventory auf Ziel zeigt Chunk → `manifest.prev` verweist auf V1
- [x] Step 2: `rebuild_survives_coordinator_restart` (Job running + Koordinator neu → fertig)
- [x] Step 3: `bandwidth_cap_respected` (messbar: parallel ≤ max_parallel)
- [x] Step 4: rot → gruen → `cargo test --workspace`
- [x] Step 5: Commit `feat(data): rebuild worker with manifest v2`

### Task 16: Rebuild-Telemetrie

**Files:**
- Modify: `crates/nodaric-data/src/rebuild.rs` (State+Report), `crates/nodaric-node/src/http.rs` (`/api/v1/rebuild`)

**Interfaces:**
- Produces: `GET /api/v1/rebuild` (Public-UI-Port wie `/api/v1/status`, read-only): `{ coordinator: <addr>, jobs: [{id, from, to, chunk_hex, object, bytes_total, bytes_done, mb_per_s, pct, eta_s, state}], history: [...] letzte 20 }` auf dem Koordinator; andere Nodes: `{ coordinator: <addr>, jobs: [] }` (Pointer-Muster)

- [x] Step 1: Unit `report_shape` + e2e `telemetry_visible_during_rebuild` (nach Kill: jobs[].pct wächst, mb_per_s > 0, nach done in history)
- [x] Step 2: rot → gruen → `cargo test --workspace`
- [x] Step 3: Commit `feat(data): rebuild telemetry endpoint`

### Task 17: Admin-UI Rebuild-Ring

**Files:**
- Create: `ui/src/RebuildPanel.tsx`, `ui/src/RebuildPanel.test.tsx`; Modify: `ui/src/App.tsx` (Tab/Seite „Rebuild"), `ui/src/types.ts`

**Interfaces:**
- Ring: Nodes auf Kreis (Position = sortierte `keyspace_token`/NodeId-Reihenfolge, Labels = Kurz-ID); aktiver Fluss = animierte Kante Source→Target (CSS-Pfad-Animation, keine neue Dep wenn CoreUI reicht), Farbe nach State (running=grün pulsierend, queued=grau, done=blau ausblending); Flow-Tabelle unter dem Ring: `von → nach | Objekt | MB/s | Fortschritt Balken | ETA | Status`; Polling 2 s (Muster StatusTable); leeren Zustand „Kein Rebuild aktiv"

- [x] Step 1: Vitest `renders ring with nodes and flow` (Mock-JSON: 2 Nodes, 1 running-Job → Kante + Tabellenzeile mit pct/ETA), `empty state`
- [x] Step 2: rot → `cd ui && npx vitest run` → gruen
- [x] Step 3: Commit `feat(ui): rebuild ring panel`

### Task 18: Runbook + Konfiguration + Abschluss-Doku

**Files:**
- Modify: `docs/runbook-dev-cluster.md` (s3-user-Verwaltung, s3fs-Konfiguration inkl. `url=`-Style, Rebuild-Panel-Bedeutung, „Node-Tod → Fenster bis Rebuilder", aws/rclone-Flags falls nötig), `crates/nodaric-core/src/config.rs` (`[data]`-Sektion: `orphan_grace`, `upload_sweep_age`, `rebuild_max_mib_per_s`, `rebuild_max_parallel` + Defaults, rückwärtskompatibel), dev-cluster.sh (`[data]`-Einträge, s3-Port-Hinweis)

- [x] Step 1: config-Unit `data_section_defaults_and_validation`
- [x] Step 2: Runbook-Abschnitte geschrieben (Verfahren, nicht Prosa); dev-cluster-Start zeigt s3-Endpunkt-Zeile analog Meta-API-Zeile
- [x] Step 3: `bash scripts/tests/cli_meta_roundtrip.sh` + `bash scripts/tests/s3_clients.sh` grün; `cargo test --workspace`
- [x] Step 4: Commit `docs(plan3): runbook and config`

---

## Abschluss

Plan 3 gilt als erfüllt, wenn: `scripts/tests/s3_clients.sh` (aws klein+gross, rclone, s3fs-Stand) grün, Rebuild-E2E (`rebuild_restores_replication` + Telemetrie-Test) grün, `cargo test --workspace` vollständig grün, Runbook aktuell, und die vier Akzeptanz-Punkte aus dem Spec (Zweck) manuell nachspielbar sind. restic bleibt explizit ein Folge-Plan.