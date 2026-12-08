# Nodaric Plan 3: Object Data, S3 Surface, Rebuild — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `aws cp` (incl. large files), an `s3fs` mount, and `rclone` work against a real 3-node dev cluster; node failure is rebuilt automatically and visible in the admin UI as a ring with flows.

**Architecture:** A new crate `nodaric-data` (chunk storage + internal data routes + placement) maintains the content layer; the object register and multipart sessions live as rows in the existing meta SM (linearized, replicated, snapshot-capable); `nodaric-s3` (SigV4 + XML) is the client-facing facade; a rebuild coordinator on the config leader drives rebuild with manifest-V2 owner change and telemetry for the UI.

**Tech Stack:** Rust (stable 1.100.1, rust-toolchain.toml), axum, redb, openraft 0.10.2 (workspace), blake3, md5 (new small dep), tokio; UI: React + CoreUI + Vite (existing).

**Spec:** `docs/design-plan3-object-s3-rebuild.md` (approved 2026-12-05); system rules from `docs/design.md`; Plan-2 primitives from the merged crates.

## Global Constraints

- `cargo test --workspace` stays green at every task (base: 169 tests); no existing test assertion weakened or deleted.
- Gate G1: every new **internal** route (data, rebuild coordination) demands the `X-Nodar-Raft` secret **before** any handler/IO contact (401 otherwise); only the `/v1/s3/**` public surface uses SigV4.
- Numbers from `design.md` are binding: 16-MiB chunk size, r ≥ 3 (no r=2), `PutObject` ACK only when **all** r replicas have fsync-confirmed, else `503`; disjoint replicas; no deduplication.
- German + Swiss (Swiss spelling, no eszett ligature) in docs/comments; code identifiers English. *(House language rule at the time of this plan; since Plan 6 all project text is simple English.)*
- Reuse before rebuild: `verify_secret`/`RaftHttpState` pattern, `strict_query_string`, `client_write` + `wait_all_applied`, watcher map refresh (≤ 2 s), `split_guard` pattern, store Tx pattern (fsync before reply).
- Never serialize new secrets/keys into status outputs or logs.
- No TLS (operator decision); LAN trust like the raft secret.

## Review Focus

1. **aws-cli wire compatibility**: `aws cp` sometimes sends `aws-chunked` transfer encoding and checksum trailers (`x-amz-checksum-*`) — the gateway must decode or cleanly reject; one reasonable expectation: `aws s3 cp` without flags works. → Task 13 pins it with a real aws-cli run.
2. **s3fs daily use**: attribute caching needs `Last-Modified`, delimiter listing (`/`), directory markers (`key/`), `GetBucketLocation`, path style — one reasonable expectation: mount + `ls`/`cp`/`stat` work. → Tasks 4, 11–13.
3. **rclone bulk delete + continuation**: `DeleteObjects` batch XML and `continuation-token` semantics (no S3 page-skip bug) — one reasonable expectation: `rclone copy` + `rclone delete` complete. → Tasks 12–13.
4. **Multipart crash windows**: chunk fsync but session row lost; complete twice; abort against complete — expectation: no orphaned counted chunks (GC), idempotent complete, abort cleans up. → Tasks 12, 7.
5. **Rebuild crash + owner change**: manifest-V2 commit mid-rebuild, target node dies, old node returns with stale chunks — expectation: object stays readable via survivors, stale chunks are collected. → Tasks 15, 7.

---

## Section A — Chunk plane

### Task 1: ChunkStore (on-disk storage)

**Files:**
- Create: `crates/nodaric-data/Cargo.toml`, `crates/nodaric-data/src/lib.rs`
- Modify: root `Cargo.toml` (workspace member + `blake3` present, `md5` new as a dep of nodaric-s3 in Task 8)

**Interfaces:**
- Consumes: `nodaric-store` not used (own file layout under `data_dir/chunks/`)
- Produces: `pub struct ChunkStore::open(dir: &Path) -> io::Result<Self>`; `put(hash: &[u8; 32], bytes: impl AsyncRead + Unpin) -> io::Result<u64 /*size*/>` (idempotent: same hashes do not overwrite each other in content); `get(hash) -> io::Result<Option<Cursor-ish Bytes>>`; `delete(hash) -> io::Result<bool /*was there*/>`; `inventory() -> io::Result<Vec<[u8; 32]>>`; `size_on_disk() -> io::Result<u64>`

- [x] Step 1: Unit tests `roundtrip_binary_bytes` (0x00/0xFF content), `put_idempotent_same_hash`, `delete_removes_only_the_chunk`, `inventory_sorted`, `restart_keeps_all_chunks` (drop store, reopen from the same directory)
- [x] Step 2: Run → red (crate does not exist)
- [x] Step 3: Implement: one file per chunk (`<hex>.chunk`, tmp + `rename` atomic), `fsync` before reply, hash verification on `put` (BLAKE3 incremental over the stream, abort on mismatch → file gone)
- [x] Step 4: `cargo test -p nodaric-data` green
- [x] Step 5: Commit `feat(data): chunk store on disk`

### Task 2: Internal data routes (G1)

**Files:**
- Create: `crates/nodaric-data/src/http.rs`
- Modify: `crates/nodaric-node/src/http.rs` (`rpc_app`: merge `data_router`, only in the `[raft]` branch like raft/meta)

**Interfaces:**
- Consumes: `ChunkStore`, `verify_secret` pattern from `nodaric-raftbase/src/http.rs` (**decision fixed here: reused raft secret**, own data secret deliberately rejected — one trust domain, the dev cluster already generates one)
- Produces: `pub fn data_router(store: Arc<ChunkStore>, secret: String) -> Router` with `POST /v1/data/chunk/:hash` (body = raw bytes, query `?size=`), `GET /v1/data/chunk/:hash` (bytes + `X-Nodar-Chunk-Size`), `DELETE /v1/data/chunk/:hash` (idempotent 200/404-free), `GET /v1/data/inventory`

- [x] Step 1: Test `data_routes_require_secret` through the **real** node router (pattern `meta_mount_requires_secret`): without header → 401, handler counts a contact counter
- [x] Step 2: red → green: `put_chunk_http_roundtrip` (POST→GET bytes identical, large 17 MiB), `delete_chunk_idempotent`, `inventory_route`
- [x] Step 3: `cargo test --workspace` green
- [x] Step 4: Commit `feat(data): chunk http routes behind g1`

### Task 3: Placement (ring + disjoint replicas)

**Files:**
- Create: `crates/nodaric-data/src/placement.rs`

**Interfaces:**
- Produces: `pub fn keyspace_token(cluster_id: &str, public_key_hex: &str) -> u64` (= BLAKE3(`cluster_id || public_key_hex`)[..8] big-endian; `cluster_id` comes from the join token/`[cluster]` config, `public_key` from `PeerWire`); `pub struct Candidate { pub id: NodeId, pub token: u64, pub data_weight: u16 }`; `pub fn place(chunk_key: &[u8], candidates: &[Candidate], r: usize) -> Result<[NodeId; r], PlacementError>` — ring sort ascending by `token`, start position = BLAKE3(chunk_key)[..8] as ring index, then the first `r` **distinct** candidates with `data_weight > 0` in the wrap; deterministic; `PlacementError::NotEnoughDataNodes` if candidates < r

- [x] Step 1: Unit tests `ring_start_rotation` (start point varies per chunk_key, order still deterministic), `disjoint_and_zero_weight_filtered` (data_weight=0 candidates are never chosen), `too_few_nodes_error`, `wrap_over_ring_end`
- [x] Step 2: red → green; `cargo test -p nodaric-data`
- [x] Step 3: Commit `feat(data): token ring placement`

### Task 4: Object register + manifest schemas + reserved prefix

**Files:**
- Create: `crates/nodaric-meta/src/object.rs`
- Modify: `crates/nodaric-meta/src/api.rs` (public `/v1/meta/list` and `get` reject prefix `!uploads/` resp. `!` with 400)

**Interfaces:**
- Produces: `pub struct ObjectRegister { pub size: u64, pub etag: String, pub manifest_hash: [u8; 32], pub mtime_ms: u64, pub content_type: Option<String> }`; `pub struct ManifestEntry { pub offset: u64, pub len: u64, pub hash: [u8; 32], pub owners: Vec<NodeId> }`; `pub struct Manifest { pub version: u8, pub prev: Option<[u8; 32]>, pub entries: Vec<ManifestEntry> }` (V1: version=1, prev=None); `pub fn manifest_bytes(m: &Manifest) -> Vec<u8>` (serde_json canonical); `pub fn parse_manifest(bytes) -> Result<Manifest, ...>`; codecs for register/manifest as JSON bytes; `pub const UPLOADS_PREFIX: &[u8] = b"!uploads/"`; `pub fn object_key(bucket: &str, key: &str) -> Vec<u8>` (= `bucket ++ [0] ++ key`, NUL rules like `MetaKey::encode`)

- [x] Step 1: Unit `manifest_roundtrip` (incl. empty entries, binary hashes), `register_roundtrip` (all fields, content_type None), `object_key_nul_rules` (pattern from T9)
- [x] Step 2: red → green
- [x] Step 3: API lock: `list`/`get` with prefix `!` → 400 `Blocked prefix: path must not start with !` (current message; the German-era quote is retired); test `reserved_prefix_blocked`
- [x] Step 4: `cargo test -p nodaric-meta` green
- [x] Step 5: Commit `feat(meta): object register and manifest schemas`

### Task 5: Write pipeline (single-part + multi-chunk)

**Files:**
- Create: `crates/nodaric-data/src/write.rs`
- Modify: `crates/nodaric-node/src/runtime.rs` (data access for the test seam), `crates/nodaric-node/tests/data_e2e.rs` (new)

**Interfaces:**
- Consumes: Tasks 1–4; the `MetaRaft` client of the object shard group (via `MetaService`/ConfigRole members, incl. `data_weight` from `PeerWire`/`ConfigRole`)
- Produces: `pub struct WriteDeps { pub meta: Arc<MetaService>, pub data: Arc<ChunkStore>, pub ring: RingInfo /* token per member + data_weight */ }`; `pub async fn put_object(deps: &WriteDeps, bucket: &str, key: &str, body: ByteStream, content_type: Option<String>) -> Result<PutResult, WriteError>` with `PutResult { etag: String, size: u64, version: u64 }`; flow: (1) stream the body into ≤ 16-MiB fragments, BLAKE3 per fragment; (2) `place()` per fragment; (3) fragment in parallel to r data nodes via `POST /v1/data/chunk/{hash}`, **wait for all r** fsync confirmations, timeout/error → `WriteError::ReplicaUnavailable` (503 semantics, no partial success); (4) build the manifest (entries with owner sets), replicate the manifest chunks themselves r-fold; (5) **one** `client_write` on the meta group: object register row (`MetaCmd::Put`) with JSON of the register → `wait_all_applied` over all replicas (pattern T9); `mtime_ms = SystemTime::now()`

- [x] Step 1: e2e `put_object_small_and_get_over_owners`: 3-node cluster (T11 helper), `put_object` 100 KiB → GET at one owner reads identical bytes, register row exists with size/etag/manifest_hash
- [x] Step 2: e2e `put_object_multi_chunk_replicates_all_r`: 40 MiB → 3 fragments, each owner set disjoint, GET via every owner works, manifest list sorted by offset
- [x] Step 3: red → implement → green; e2e `put_object_503_when_replica_down`: one data node stopped → `ReplicaUnavailable`, **no** register commit (object missing afterwards)
- [x] Step 4: `cargo test --workspace` green
- [x] Step 5: Commit `feat(data): object write pipeline with all-replica ack`

### Task 6: Delete pipeline

**Files:**
- Modify: `crates/nodaric-data/src/write.rs`
- Test: `crates/nodaric-node/tests/data_e2e.rs`

**Interfaces:**
- Produces: `pub async fn delete_object(deps, bucket, key) -> Result<bool /*existed*/, DeleteError>`; order: delete the register row linearized (`MetaCmd::Delete` + `wait_all_applied`) → then chunk and manifest deletion on the owner nodes best-effort (error → warn; orphan caught by Task 7). The register path is the truth: after delete, get/list are 404.

- [x] Step 1: e2e `delete_object_removes_register_keeps_chunks_for_gc` (landed under this name — the GC owns chunk removal): put → delete → get 404; owner chunk files handled via the GC path
- [x] Step 2: e2e `delete_missing_returns_false`
- [x] Step 3: red → green → `cargo test --workspace`
- [x] Step 4: Commit `feat(data): object delete pipeline`

### Task 7: Orphan GC (coordinator-driven)

**Files:**
- Create: `crates/nodaric-meta/src/gc_chunks.rs` (coordinator logic, runs on the config leader like planner/GC pattern T15)
- Modify: `crates/nodaric-node/src/runtime.rs` (spawn on the planner tick)

**Interfaces:**
- Consumes: `GET /v1/data/inventory` (Task 2) per data node; register scan over all shard groups (`MetaStateMachine::list` per group, count `!uploads/` rows as living references); config threshold `orphan_grace` (default 3600 s, test seam)
- Produces: `pub async fn orphan_sweep(deps) -> SweepReport { deleted: usize, bytes_freed: u64, kept_referenced: usize }`; rule: a chunk on node N is reference-free when (a) no manifest of **any** group reference lists it OR the referencing manifest has no existing register, and (b) no inventory entry is younger than the grace (protection against in-flight writes: chunk-file mtime); deletion via `DELETE /v1/data/chunk/{hash}` on the owning node

- [x] Step 1: Unit `referenced_survives` / `unreferenced_after_grace_deleted` / `fresh_chunk_kept` (grace test seam)
- [x] Step 2: e2e `orphan_chunk_gc_collects_unreferenced`: place a chunk directly via route (no register) + grace=0 → sweep deletes it; a real object stays intact
- [x] Step 3: red → green → `cargo test --workspace`
- [x] Step 4: Commit `feat(data): orphan chunk gc`

---

## Section B — S3 gateway (incl. pulled-forward section-C base)

### Task 8: SigV4 + S3 user management

**Files:**
- Create: `crates/nodaric-s3/Cargo.toml`, `crates/nodaric-s3/src/sigv4.rs`, `crates/nodaric-s3/src/users.rs`
- Modify: `crates/nodaric-config/src/lib.rs` (`ConfigCmd::S3User { access_key, secret, removed: bool }` + apply + persistence), `crates/nodaric-node/src/cli.rs` (`nodaric s3-user create|list|delete`), root Cargo (`md5` dep)

**Interfaces:**
- Produces: `pub struct S3User { pub access_key: String, pub secret: String }`; `pub fn generate_user() -> S3User` (20/40 chars, OS random like `cluster keygen`); `pub fn verify_sigv4(req: &RequestParts, user: &S3User) -> Result<(), SigV4Error>` — canonical request (method, path, sorted query, headers `host` + signed), scope `date/region/s3/aws4_request`, signing-key chain, **constant-time** secret comparison; `UNSIGNED-PAYLOAD` and `x-amz-content-sha256` are accepted (LAN trust, content integrity comes from BLAKE3/manifest); the secret lies in plaintext in the config SM (documented: trust domain like the raft secret, non-goal IAM)

- [x] Step 1: Unit `sigv4_valid_signature_ok`, `tampered_secret_rejected`, `missing_header_rejected`, `unsigned_payload_accepted`, `query_sorting_canonical` (fixed vectors per the AWS example)
- [x] Step 2: config unit `s3_user_roundtrip` (create/apply/reload/snapshot); CLI unit parse
- [x] Step 3: red → green → `cargo test --workspace`
- [x] Step 4: Commit `feat(s3): sigv4 verification and user management`

### Task 9: Bucket surface + stable code field (section C, pulled forward)

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs` (`ConfigCmd::AddBucketWithFactor { name, owner, created_at, factor: u16 }` + `SetBucketFactor { name, factor }`; **AddBucket stays unchanged** (bincode log replay!), apply sets factor=3 for the old command; `ConfigResponse` gets `code: Option<String>` with stable values `"already_exists" | "not_found" | "invalid_factor" | "overlap" | …` — replacing the reason-string coupling from T6/T9), `crates/nodaric-node/src/http.rs` (`POST/DELETE /v1/config/buckets`, G1 via `split_guard` pattern; `status.buckets` field), `crates/nodaric-node/src/cli.rs` (`nodaric bucket create|delete`)
- Bucket-factor validation: `factor ≥ 3` and `factor ≤ number of members with data_weight > 0` (check against the committed map — T14 lesson)

**Interfaces:**
- Produces: HTTP `POST /v1/config/buckets {name, factor?}` → 201 | 409 `already_exists`; `DELETE /v1/config/buckets/{name}` → 204 | 404 `not_found`; status `buckets: [{name, factor, owner, created_at}]`

- [x] Step 1: config units `add_bucket_with_factor_persists`, `old_addbucket_defaults_factor3` (replay compatibility!), `factor_validation` (<3, > node count, unknown members), `code_field_stable`
- [x] Step 2: red → green; HTTP test through the real router: dup → 409 + code, remove-missing → 404 + code (pattern T14 regressions)
- [x] Step 3: `cargo test --workspace`
- [x] Step 4: Commit `feat(config): bucket surface with factor and stable codes`

### Task 10: S3 bucket operations + XML error format

**Files:**
- Create: `crates/nodaric-s3/src/buckets.rs`, `crates/nodaric-s3/src/xml.rs` (S3Error: `<Error><Code/><Message/><RequestId/></Error>` + correct HTTP codes), `crates/nodaric-s3/src/routes.rs` (mount)
- Modify: `crates/nodaric-node/src/{http.rs,runtime.rs}` (SigV4 middleware before the S3 routes; `[s3]` port or rpc-listener nest — decision in the task, dev-cluster convention wins)

**Interfaces:**
- Produces: `PUT /v1/s3/{bucket}` (CreateBucket — serialized via config `client_write`, mapping: code `already_exists` → 409 BucketAlreadyExists), `DELETE` (empty check via meta SM `list(prefix=bucket\0, limit=1)` → 409 BucketNotEmpty), `HEAD` (200|404), `GET /v1/s3/` (ListBuckets XML), `GET /v1/s3/{bucket}?location` (GetBucketLocation → `<LocationConstraint>us-east-1</LocationConstraint>`)

- [x] Step 1: e2e (signed HTTP) `s3_bucket_lifecycle`: create → head → list → delete → head 404; dup create → 409 with the correct XML code
- [x] Step 2: `delete_nonempty_bucket_409`
- [x] Step 3: red → green → `cargo test --workspace`
- [x] Step 4: Commit `feat(s3): bucket operations`

### Task 11: Object operations (put/get/head/delete/copy + range)

**Files:**
- Create: `crates/nodaric-s3/src/objects.rs`
- Modify: `crates/nodaric-s3/src/routes.rs`

**Interfaces:**
- Consumes: Task-5/6 pipelines; `MetaStateMachine::get` linearized (leader-route pattern T9)
- Produces: `PUT /v1/s3/{bucket}/{key..}` (body stream; `Content-Type` header or `application/octet-stream`; `x-amz-checksum-*`/`aws-chunked` decoding docks here if trivial — else Task 13), ETag = MD5 content hex; `GET` incl. `Range: bytes=a-b` (chunk offsets from manifest → slice across chunk boundaries; 206 + Content-Range, else 200); `HEAD` (Last-Modified = `mtime_ms` as HTTP date — s3fs attribute caching); `DELETE` → 204 (always, also missing — S3 semantics); `PUT` with `x-amz-copy-source` → CopyObject (read source linearized → target pipeline); **`GET /v1/s3/{bucket}?list-type=2`** (ListObjectsV2: `prefix`, `delimiter`, `continuation-token`, `max-keys` ≤ 1000, `start-after`) — built on the existing multi-shard merge `nodaric_meta::api::merge_list` (T10 semantics: common prefixes, cursor = last raw key), keys are mapped back to S3 form (`bucket\0key` → `key`), `IsTruncated`/`NextContinuationToken` from `truncated`/`next_start_after`

- [x] Step 1: e2e `s3_object_roundtrip_signed` (put→head(LastModified≠0)→get bytes identical→delete→get 404)
- [x] Step 2: `range_get_across_chunk_boundary` (40-MiB object, range across the chunk 1/2 boundary: correct bytes + 206)
- [x] Step 3: `copy_object_works` (same/different bucket)
- [x] Step 4: `list_objects_v2_prefix_delimiter_pagination` (keys with `dir/` structure: common-prefix group exactly once across pages, continuation-token loop collects all keys exactly once)
- [x] Step 5: red → green → `cargo test --workspace`
- [x] Step 6: Commit `feat(s3): object operations with range, copy and list`

### Task 12: Multipart + session registry + sweeper

**Files:**
- Create: `crates/nodaric-s3/src/multipart.rs`, `crates/nodaric-meta/src/uploads.rs` (session-row codec under `!uploads/`)
- Modify: `crates/nodaric-meta/src/gc_chunks.rs` (sweeper for abandoned sessions > `upload_sweep_age`, default 86400 s)

**Interfaces:**
- Session row (meta SM, key `!uploads/{bucket}/{key}/{uploadId}`, uploadId = hex(u64) from OS random): `{ phase: open|aborted|completed, parts: Vec<{part_number, offset, len, hash, size}> }`; operations: `CreateMultipartUpload` (row via `client_write`), `UploadPart` (part pipeline like Task 5, but fragment → **one** part ≤ 16 MiB; update the session row via `client_write`), `ListParts` (read the row, sorted), `CompleteMultipartUpload` (read the row → verify all parts (hash against chunk store) → build manifest from parts → replicate manifest r-fold → register commit → session row to `completed` + part chunks stay (reference exists!) → **idempotent**: same call = same result), `AbortMultipartUpload` (phase aborted → delete part chunks; already completed → clean 409/200 conflict); ETag = `md5(concat(md5 per part))-N` (S3 standard)

- [x] Step 1: e2e `multipart_full_flow`: 2 parts à 16 MiB (total 32 MiB) → complete → get bytes identical → ETag ends on `-2` → HeadObject size 32 MiB
- [x] Step 2: `multipart_abort_removes_part_chunks` (inventory checks: parts gone)
- [x] Step 3: `complete_idempotent_same_result` + `listparts_sorted`
- [x] Step 4: `sweeper_collects_stale_sessions` (test seam age=0: session without complete → chunks gone)
- [x] Step 5: red → green → `cargo test --workspace`
- [x] Step 6: Commit `feat(s3): multipart upload`

### Task 13: Client acceptance (aws / rclone / s3fs) + wire fixes

**Files:**
- Modify: `crates/nodaric-s3/src/**` (aws-chunked decoding, directory-marker tolerance, `DeleteObjects` batch), `scripts/tests/s3_clients.sh` (new), `docs/runbook-dev-cluster.md` (s3fs section)

**Interfaces:**
- `DeleteObjects` (`POST /v1/s3/{bucket}?delete`): batch XML `{objects:[{key}], quiet}` → response XML with deleted list; per key the Task-6 pipeline
- `aws-chunked`: `Transfer-Encoding: aws-chunked` + trailer decode in the body reader (chunk-size framing hex; if `aws configure` flags bypass it, document in the runbook instead of a decoder — decision after the first run)
- Directory markers: keys ending on `/` with size 0 are full objects (put/get/list)

- [x] Step 1: write `scripts/tests/s3_clients.sh` (dev cluster fresh; `aws s3 cp` small + **50 MiB multipart** + `md5sum` check; `aws s3 ls` with delimiter; `rclone` (s3 provider, path-style, URL style) copy + `rclone lsl` + `rclone delete` (bulk); s3fs: if fuse is CI-capable → mount+ls+dd check, else documented manual step)
- [x] Step 2: run against the landed state → document failures (wire minefield expected: checksums, aws-chunked, encoding corners)
- [x] Step 3: fixes in `nodaric-s3` until the script is green; no client flags as workaround unless documented in the runbook
- [x] Step 4: `bash scripts/tests/s3_clients.sh` green (2×); `cargo test --workspace`
- [x] Step 5: Commit `test(s3): client acceptance aws rclone s3fs`

---

## Section D — Rebuilder + admin UI

### Task 14: Rebuild detection + job queue (coordinator)

**Files:**
- Create: `crates/nodaric-data/src/rebuild.rs` (coordinator), `crates/nodaric-node/src/runtime.rs` (spawn)
- Persistence: job queue as JSON file `data_dir/rebuild-queue.json` (single writer = coordinator; node restart takes over the queue)

**Interfaces:**
- Produces: `pub struct RebuildJob { pub id: u64, pub chunk: [u8; 32], pub object_key: Vec<u8>, pub missing_owner: NodeId, pub sources: Vec<String /*addr*/>, pub target: NodeId, pub state: queued|running|done|failed, pub bytes_total: u64 }`; scan (on the planner tick, config leader): read manifests of all registered objects → owner ∉ committed members (or in the Plan-1 dead-node cache) → job with target via `place()` (disjoint from sources); `pub async fn detect_and_enqueue(deps) -> usize`

- [x] Step 1: Unit `detect_flags_dead_owner` / `healthy_cluster_no_jobs` / `queue_persisted_across_restart`
- [x] Step 2: e2e `rebuild_detects_killed_node`: 3 nodes, object with owner n1, n1 SIGKILL → within bounded time job queued with target ≠ {n1} ∪ sources
- [x] Step 3: red → green → `cargo test --workspace`
- [x] Step 4: Commit `feat(data): rebuild detection and queue`

### Task 15: Rebuild worker + owner change (manifest V2)

**Files:**
- Modify: `crates/nodaric-data/src/rebuild.rs`, `crates/nodaric-data/src/write.rs` (worker part), route `POST /v1/data/chunk/:hash/complete` (G1) for target confirmation

**Interfaces:**
- Flow per job: coordinator (config leader, amendment — implemented as push instead of target-node pull) `GET`s from the first healthy source (pacing + BLAKE3 verification) → `POST`s the chunk to the target node (`ChunkStore::put` + fsync + ack) → target confirmation `POST .../complete` (read-back) → coordinator: **new manifest V2** `{version: 2, prev: Some(old_manifest_hash), entries with updated owner set}` replicated r-fold as a new chunk onto the **new** owner set → register commit (`client_write`, `manifest_hash` + `mtime_ms`? — register metadata externally unchanged except manifest_hash) → old job `done`; crash window: queue stays `running` → coordinator restart takes running jobs again (idempotent: chunk put is idempotent)
- **[data] config:** `rebuild_max_mib_per_s` (default 200), `rebuild_max_parallel` (default 2); priority rule writes > reads > rebuild = scheduler never issues more than `max_parallel` jobs; bandwidth measurement per job (bytes/time) for ETA
- **Stale chunks on return** (ledger class 4): a node after rejoin reports inventory vs. its ownership → chunks without living ownership reference → covered by the Task-7 sweep (no special path)

- [x] Step 1: e2e `rebuild_restores_replication`: kill n1 → job runs → object fully functional (get via every owner) → inventory on target shows the chunk → `manifest.prev` points to V1
- [x] Step 2: `rebuild_survives_coordinator_restart` (job running + coordinator restarted → finished)
- [x] Step 3: `bandwidth_cap_respected` (measurable: parallel ≤ max_parallel)
- [x] Step 4: red → green → `cargo test --workspace`
- [x] Step 5: Commit `feat(data): rebuild worker with manifest v2`

### Task 16: Rebuild telemetry

**Files:**
- Modify: `crates/nodaric-data/src/rebuild.rs` (state + report), `crates/nodaric-node/src/http.rs` (`/api/v1/rebuild`)

**Interfaces:**
- Produces: `GET /api/v1/rebuild` (public UI port like `/api/v1/status`, read-only): `{ coordinator: <addr>, jobs: [{id, from, to, chunk_hex, object, bytes_total, bytes_done, mb_per_s, pct, eta_s, state}], history: [...] last 20 }` on the coordinator; other nodes: `{ coordinator: <addr>, jobs: [] }` (pointer pattern)

- [x] Step 1: Unit `telemetry_report_form` (landed under this name) + e2e `telemetry_visible_during_rebuild` (after kill: jobs[].pct grows, mb_per_s > 0, after done in history)
- [x] Step 2: red → green → `cargo test --workspace`
- [x] Step 3: Commit `feat(data): rebuild telemetry endpoint`

### Task 17: Admin UI rebuild ring

**Files:**
- Create: `ui/src/RebuildPanel.tsx`, `ui/src/RebuildPanel.test.tsx`; modify: `ui/src/App.tsx` (tab/page «Rebuild»), `ui/src/types.ts`

**Interfaces:**
- Ring: nodes on a circle (position = sorted `keyspace_token`/node-ID order, labels = short ID); active flow = animated edge source→target (CSS path animation, no new dep if CoreUI suffices), color by state (running=green pulsing, queued=grey, done=blue fading out); flow table below the ring: `from → to | object | MB/s | progress bar | ETA | status`; polling 2 s (StatusTable pattern); empty state «No rebuild active»

- [x] Step 1: Vitest `renders ring with nodes and flow` (mock JSON: 2 nodes, 1 running job → edge + table row with pct/ETA), `empty state`
- [x] Step 2: red → `cd ui && npx vitest run` → green
- [x] Step 3: Commit `feat(ui): rebuild ring panel`

### Task 18: Runbook + configuration + closing docs

**Files:**
- Modify: `docs/runbook-dev-cluster.md` (s3-user management, s3fs configuration incl. `url=` style, rebuild-panel meaning, «node death → window until rebuilder», aws/rclone flags if needed), `crates/nodaric-core/src/config.rs` (`[data]` section: `orphan_grace`, `upload_sweep_age`, `rebuild_max_mib_per_s`, `rebuild_max_parallel` + defaults, backward compatible), dev-cluster.sh (`[data]` entries, s3-port hint)

- [x] Step 1: config unit `data_section_defaults_and_validation`
- [x] Step 2: runbook sections written (procedure, not prose); dev-cluster start shows the s3 endpoint line analogous to the meta-API line
- [x] Step 3: `bash scripts/tests/cli_meta_roundtrip.sh` + `bash scripts/tests/s3_clients.sh` green; `cargo test --workspace`
- [x] Step 4: Commit `docs(plan3): runbook and config`

---

## Completion criteria

Plan 3 counts as fulfilled when: `scripts/tests/s3_clients.sh` (aws small+large, rclone, s3fs state) green, rebuild E2E (`rebuild_restores_replication` + telemetry test) green, `cargo test --workspace` fully green, runbook current, and the four acceptance points from the spec (purpose) are manually reproducible. restic stays explicitly a follow-up plan.
