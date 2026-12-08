# Nodaric Plan 3: Object Data Plane, S3 Surface, and Automatic Rebuild

- **Status:** Implemented with amendment (draft/brainstorming with operator, 2026-12-05; amendment see section D)
- **Scope:** one plan, four sections (A–D), implemented as numbered tasks in the existing subagent-driven process
- **Basis:** `docs/design.md` (system specification, decisions E1–E18), Plan-2 ledger (`.superpowers/sdd/`, merged as PR #2)

## Purpose

After Plan 3 the operator wants to be able to do two concrete things:

1. `aws cp` works against the dev cluster (upload and download, also large files).
2. An `s3fs` mount works for daily filesystem access.
3. `rclone` works as a third client (operator decision 2026-12-05: in Plan 3, accepted).
   `restic` is deliberately deferred (operator decision: ignore; anti-goal mitigation: rclone
   covers bulk deletes and listing edges, restic follows as its own plan after Plan 3).

Everything below (chunk plane, manifests, multipart, S3 gateway, rebuilder with visible
admin panel) serves this goal. The metadata plane from Plan 2 already stands: linearizable
range shards, multi-Raft, auto-split, orphan GC, replace, crash matrix green.

## Goals

1. Vertical data path: S3 gateway (SigV4, XML, streaming) → object/manifest layer → replicated chunks on nodes with data weight.
2. Multipart complete and fully working from the start (Initiate, UploadPart, Complete, Abort, ListParts) — no trailing behind.
3. Bucket API surface closes the Plan-2 debt: HTTP endpoints, CLI, status field, empty rule (409) together with the moved mappings.
4. Automatic rebuilder daemon (operator decision: variant 2), plus admin web UI: nodes as a ring, animated data flows from where to where, bandwidth per flow, progress and ETA until completion.

## Non-goals

- No full AWS IAM (already stated in `design.md`): no bucket policies, roles, STS. Auth = access key + secret (SigV4), management via CLI.
- No object versioning, no object lock, no lifecycle rules, no cross-region replication.
- No cross-object deduplication (E12) and no erasure coding: replication stays the means.
- No rack/zone failure-domain model (only prepared, as soon as rack information exists — `design.md`).
- No multi-item transactions; one commit affects exactly one object or one bucket row.

## Anti-goals

As in `design.md`: data loss with a correctly configured replication factor is a failure —
as is a node failure that stops *reads*. Additionally for Plan 3:

- An aborted or never-completed multipart upload must never lead to invisible but counted leftover chunks that eat storage (orphan GC mandatory).
- The rebuilder must not strangle the write path (bandwidth cap, priority: writes > reads > rebuild).
- The UI is strictly read-only (grandfathered from `design.md`).

## Constraints

- Every existing promise stays: Plan-1 and Plan-2 tests stay green unchanged; gate G1 (all internal cluster routes behind a secret) still applies and is extended to the new data routes.
- Existing primitives are reused instead of rebuilt: meta SM (`client_write`, snapshot), raftbase HTTP (`RaftHttpState`, `X-Nodar-Raft`), store table (`SM_TABLE` pattern for new domains), `strict_query_string`, applied poll (`wait_all_applied`), watcher/map refresh (≤ 2 s), `split_guard` pattern for admin seams.
- Numbers from `design.md` are binding: 16-MiB chunk, r ≥ 3 (no r=2), ACK only when all r replicas have fsync-confirmed (`PutObject` 200 afterwards), 503 instead of under-replicated writing, quorum = majority of r.
- German/Swiss in docs/comments; English identifiers; Swiss spelling without the eszett ligature. *(House language rule at the time of this spec; since Plan 6 all project text is simple English.)*

## Approaches

### Structure: one plan, four sections — chosen

| Approach | Trade-off | Verdict |
|---|---|---|
| **One plan with four sections** (chosen) | One document, one ledger; section order enforces dependencies; large, but the proven cadence (Plan 2: 18 tasks) worked | Chosen by the operator |
| Two plans (object+gateway first, rebuilder+UI later) | Smaller first release cycle; risk: UI telemetry grows twice, foundations planned twice | Rejected: section D lives directly off telemetry from A/B |
| Vertical mini-slice without multipart first | Fastest demo-ready state | Rejected by the operator ("multipart immediately") |

### Section order and rationale

A → B → C → D. A (chunk plane) is the foundation; B builds gateway + multipart on it; C closes
the debts from Plan 2 that B definitely needs (CreateBucket serialization, buckets with factor r);
D builds rebuilder + UI on top of A+B+C. Within a section, task details stay reserved to the plan
(see Plan-2 format).

## Design: A — Chunk plane (object/manifest layer)

### Addressing and storage

- Object register lives in the meta plane (existing shard SM): key = `bucket ++ [0] ++ objectKey`, value = `{size, etag, manifest_hash, mtime, content_type?}` (`mtime` = creation/overwrite time in ms since epoch, `content_type` optional; builder-check finding: without Last-Modified s3fs degrades on attribute caching; the fields stay small and thus compatible with E11).
- The manifest itself is an immutable content chunk (BLAKE3 of the manifest content): ordered list `{offset, len, blake3, owners[NodeId; r]}`. Owners are recorded at placement time (E13), not computed from the ring at runtime.
- Chunks are formed per object (not globally deduplicated, E12): deleting an object deletes exactly its chunks incl. manifest.
- Chunk data lands only on nodes with data weight, replicas disjoint (E18).

### Write path (`PutObject`/UploadPart internally)

1. Gateway unpacks the body as a stream into 16-MiB fragments, BLAKE3 during transfer.
2. Per fragment: HTTP POST to the r target nodes (placement via token-ring hint, disjoint); each side writes into its own chunk stock, fsync, answers with hash. **ACK only when all r confirmed** — like the Plan-2 rule, here explicitly from `design.md:177`.
3. Part metadata (offset, length, hash, owner) goes into the upload session (for multipart) or directly into the manifest (single-part).
4. Complete: build the manifest chunk, replicate it r-fold itself, then **one single** `client_write` on the meta group updates the object register (linearizable like Plan 2; the register is the single source of truth).

### Read path

- `GetObject`: owner set from manifest; read from one healthy replica; soft replica failure → error to the client, repair takes over via D. On disagreement between replicas the majority of r decides (`design.md` decision #18).
- Chunks are never renamed; rebalancing only moves future writes (the ring "serves as a hint for repair and replacement", `design.md:160`).

### Orphan GC (anti-goal coverage)

Chunks without a surviving pointer arise in four windows: lost session row after fsync,
uncommitted register commit after manifest replication, interrupted `DeleteObject` after
register deletion, and overwrite (old manifest + old chunks). Mechanism (builder-check triage,
decided myself): **local chunk inventory scan per data node + periodic comparison against
register/session rows** — per chunk the node checks whether any register value (manifest) or
a living upload session references it; not referenced beyond a grace window (proposal: 1 h)
→ release. No write-ahead intent on the write path (write amplification disproportionate for
the same guarantee); chunk keys are formed per object (E12), which allows the comparison.

### New internal routes (secured G1-style)

- `/v1/data/{chunk-hash}` POST (announce fragment + fsync + confirmation), GET (download for readers AND for rebuilder sources), DELETE (GC/replace). Securing: own secret in `[raft]` style (data secret) or reuse — builder decision, documented.
- All routes follow the `verify_secret` prologue pattern; no route reachable without a secret before handler contact (G1 extension to data routes).

### Open points for the builder (documented, not operations-deciding)

- Chunk stock layout on disk (one file per chunk vs. segment files with index): builder choice, alignment and crash behaviour decisive.
- Backpressure/limits per connection and request-body size limits.
- Exact payload format of the confirmation (hash + path + fsync duration for telemetry).

## Design: B — S3 surface (gateway)

### Operations (binding from `design.md:213-223`)

`PutObject`, `GetObject` (incl. range), `HeadObject`, `DeleteObject`, `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets`, `ListObjectsV2` (prefix, delimiter, continuation-token), multipart (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`), `CopyObject`. Path-style addressing suffices for the target clients.

### Multipart session registry

Upload state lives in the **meta SM** under reserved prefix `!uploads/` (linearized, snapshotable, replicated — free from Plan 2): per `(bucket, key, uploadId)` one row with phase, parts `{partNumber → offset, len, hash, owners}`. Reason: gateway requests hit arbitrary nodes; the session must be cluster-wide visible and atomically completable. Complete reads the session, verifies all parts (hash against chunk store), builds the manifest, commits the register — all idempotently repeatable (same complete call = same result).

- **Abort/cleanup**: `AbortMultipartUpload` marks the session discarded and frees part chunks; a sweeper handles forgotten sessions (> config threshold, proposal 24 h) — mandatory GC per anti-goal.
- `ListParts` reads the session row.

### ETag rules

Single-part: MD5 of the content. Multipart: `md5-N` (N = number of parts), like the S3 standard — required for aws cli/rclone compatibility.

### SigV4 authentication (builder design, operation follows standard)

Transport: **plain HTTP** (operator decision 2026-12-05) — consistent with Plan 2, LAN/DC trust
like the raft secret; TLS stays explicitly deferred (then certificate provisioning + endpoint schema
+ runbook change as their own step). Access stays restricted to LAN interfaces.

Access key + secret, created via `nodaric s3-user create [--access-key …]`; persistence as raft config commits (linearization + replication for free). SigV4 validation per AWS spec (canonical request, signing key from secret + date + region, constant-time comparison). The secret must be present in plaintext (signature computation); trust = LAN cluster like the raft secret. No full IAM (non-goal).

Extra operation: `GetBucketLocation` (called by aws cli and s3fs; missing from the ops list of
`design.md` — builder-check finding, trivial: always answer `us-east-1` or cluster default).

### Mapping table (Plan-2 debts, section C picks them up)

`AddBucket`/`RemoveBucket` get HTTP (`/v1/config/buckets`), CLI, and status field; delete empty bucket → 409. Existing ok=false mappings: DropShard → 404, duplicate bucket → 409, split collision → alarm (ledger-noted since T6).

## Design: C — Buckets and Plan-2 debts

- Bucket register handling surfaces: `PUT/DELETE /v1/buckets/{name}` (S3 semantics, serialized via config client write — CreateBucket serialization was a Garage criticism point), owner/factor r per bucket (default 3, validation ≥ 3 and ≤ data-weight nodes).
- `ListBuckets`/`HeadBucket` read the register.
- Reason-string coupling (T9/T6 ledger) is replaced: stable `code` field on `ConfigResponse`, mappings derived from it (DropShard 404 etc.).
- Status/UI: buckets with factor and object count (from shard counters, approximate during rebuild — `design.md:232`).
- Class-4 residuals (rows of removed nodes in living groups): rebuilder/replace gets the data equivalent (chunks on retired nodes move away), otherwise ledger update.

## Design: D — Rebuilder + admin UI

### Daemon (variant 2, operator decision)

- **Coordinator** on the config leader (planner pattern): periodic scan "which manifest owners are missing/dead?" based on membership + dead-node cache (Plan 1). Output: rebuild jobs `{chunk, missing_owner, source(any healthy replica), target(ring hint, disjoint)}`.
- ~~**Worker** on every data node: pulls missing replicas from the source (the chunk route already exists from A), returns progress + bandwidth.~~ **Amendment (implementation):** the worker pass runs on the config leader like detection — the coordinator pulls from the source and pushes to the target node (push), progress + bandwidth back (runbook-dev-cluster.md «Node death»).
- **Scheduler**: one job per target node at a time, bandwidth cap configurable (`[data]` config section, default proposal: 200 MiB/s aggregate), priority writes > reads > rebuild, jobs survive node restarts as a persisted queue.
- Done = target fsync + confirmation + (if needed) manifest/owner update — manifests are immutable: new owner list only via new manifest chunk + register commit (**note**: rebuild changes the owner set ⇒ manifest version 2; old manifest stays referenced until no replica needs it anymore — builder detail solution needed, proposal: append-new-manifest with `prev` reference).

### Telemetry + UI (read-only)

- JSON under `/api/v1/rebuild` on the coordinator (other nodes deliver a pointer): active jobs with `from → to`, bytes, MB/s, percent, ETA, status; history of the last completed runs.
- Admin SPA (React/CoreUI, existing): new page "Rebuild": **nodes as a ring** (position = keyspace token order, `design.md:122`), flow overlay from→to with animation direction, color coding (active/waiting/done), flow table with bandwidth + total progress + ETA. Polling ~2 s like the rest of the SPA. Admin-token protection stays as built.
- Existing status fields (shards, config_leader, meta_stats) stay additive.

### Acceptance chain (whole plan)

1. `scripts/tests/` gets a bash E2E: dev cluster up, `aws s3 cp` small + **large** (> 16 MiB, multipart) file in and out, checksum check via `md5`/BLAKE3.
2. s3fs mount test (where possible headless/CI-capable via fuse-overlay; otherwise manual runbook step with documented expectation).
3. rclone smoke test (operator decision): dev cluster as rclone remote (`s3` provider, path-style), copy + list + bulk delete; in the bash E2E or as its own test, budget decision in the plan.
4. Rebuilder exercise: kill a node, panel shows job with flow + ETA, replacement finished, object readable, no data loss (crash-matrix style from Plan 2).
5. **Not part of Plan 3**: restic compatibility (explicitly deferred, see goals).

## What stays up to the builder

- Disk layout of the chunks, segment size, internal CRC/checksum strategy.
- Exact signature of the data routes and secret-management details within the G1 doctrine.
- Manifest versioning on owner change (proposal above, must be crash-safe).
- Granularity of the UI animation (sensible: CSS/path interpolation, no new libraries if CoreUI suffices).

## Operational

- Runbook extension (`docs/runbook-dev-cluster.md`): s3fs configuration, S3 key management, rebuild panel description, what happens on node death (window until the rebuilder acts).
- Configuration: new `[data]` section (bandwidth cap, GC thresholds), `[raft]` stays structurally as in Plan 2.
