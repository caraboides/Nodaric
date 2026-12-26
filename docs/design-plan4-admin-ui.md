# Nodaric Plan 4: Admin UI as a Write Surface

- **Status:** Implemented (approved + landed 2026-12-06; see `docs/plans/2026-12-06-admin-ui.md`)
- **Scope:** one plan; follow-up plan "Plan 5" carries the old Plan-3 backlog (restic + 8 maintenance points, `docs/plan4-backlog.md` → renamed/taken over at Plan-5 start)
- **Basis:** `docs/design.md` (operations surface, amendment see below), `docs/design-plan3-object-s3-rebuild.md`, merged state `main` = `2cdf654`

## Purpose

So far the operator manages the cluster only via CLI and S3 clients. Plan 4 turns the existing
admin SPA (React/CoreUI on the UI listener) into a **write surface**:

1. Admin login via **admin token** (operator decision — no SigV4 in the browser, no separate password system).
2. **Bucket list**, buckets **created**, **factor changed**, **owner changed**, **deleted**.
3. **Open folders and files of a bucket** (browser listing; folder = S3 directory marker + prefix view).
4. **Upload, download, delete** of files — **no content editing** (operator decision).
5. **Create and delete folders including the keys underneath** (recursive over the prefix,
   confirmation dialog with key count — operator decision).

The `design.md` sentence "The interface offers no write actions" is thereby **explicitly lifted**
(operator confirmation 2026-12-06); amendment in the Plan-4 commit.

## Goals

1. One auth surface (admin token) for all UI write actions; login session with timeout.
2. Complete reuse of the Plan-3 pipelines (object write path with all-r-fsync ACK,
   DeleteObjects batches, config commands via `client_write`, follower forwarding) — no new
   data path, no second implementation of the semantics.
3. Cluster-wide token management via the config SM (replicated, i.e. one token is valid on every
   node; rotation/revocation via CLI).
4. UI tests (vitest) for the new panels + HTTP e2e for the UI routes (real login→action chains).
5. Runbook section «Admin UI» (login, token rotation, what the pages can do, limits).

## Non-goals

- No content editing in the browser (confirmed).
- No renaming of files/folders in the UI (copy+delete stays an API matter; not required).
- No multi-user/role model: one admin token, no "who may use which bucket".
- No TLS for the UI port (LAN trust like everywhere; amendment pattern from Plan 3).
- No multipart in the browser: one upload is a single PUT request; the node fragments internally
  (put_object splits from 16 MiB anyway) — the UI sees one object, not parts.
- No backlog engineering points (restic, keyspace separation, ownership GC, …) — own follow-up plan.

## Anti-goals

- An accidental click deletes no folders/buckets without visible confirmation with key/object count.
- The admin token (or its hash) never appears in logs, status outputs, or error messages.
- The UI proxy routes open no new data paths: every action runs through the existing,
  reviewed pipeline (same ACK and GC invariants as Plan 3).
- No cookie with a broader validity scope than needed (UI listener only, path/SameSite binding).

## Constraints

- `cargo test --workspace` stays green; no existing test assertion weakened.
- German + Swiss (no ß) in docs/comments/UI texts; English identifiers. *(House language rule at the time of this spec; since Plan 6 all project text is simple English.)*
- New internal routes follow the house pattern: auth **before** handler work; `verify_secret`-like
  prologues; forwarding pattern (one attempt, retryable 503) for leader commands from followers.
- Reuse before rebuild: `object_ctx_for` + object pipelines (S3 handlers), config commands,
  DeleteObjects batch, directory-marker support, `strict_query_string`, forward helper.
- New config commands as **new enum variants** (replay compatibility, serde_json log).
- No new npm dependencies (existing: React + CoreUI + Vite + vitest).

## Approaches

### A) UI proxy on the node with admin token — chosen (operator decision)

New routes `/v1/ui/*` on the UI listener, auth via admin-token login (session cookie). The browser
talks only to the UI port; the node calls internally the same service layers as the S3 handlers.
**Trade-off:** large uploads stream through the node (LAN ok, streaming already exists). In return
one auth surface, no CORS, no keys in the browser, full reuse.

### B) Browser signs directly against the S3 API (SigV4 in WebCrypto) — rejected

Signature logic in the browser (critical new code path), CORS on the S3 port, two auth systems,
SigV4 keys in the browser context. Contradicts the token decision.

### C) Presigned URLs from the node — rejected

Presigning would be a new server feature; CORS stays; two request paths per operation
(metadata via proxy, bytes via S3). Extra effort without LAN benefit.

## Design

### Admin token (lifecycle)

- **Creation/rotation/revocation via CLI**: `nodaric admin-token create|list|revoke` (pattern
  `s3-user`/`bucket`: `--addr --secret`, German errors, exit codes). `create` prints the token **once**
  on stdout; `list` shows only short fingerprints (first bytes of the hash) + creation time — never plaintext.
- **Persistence**: new config command `ConfigCmd::AdminToken { id, token_hash, created_at_ms, revoked }`
  (new variant; hash = BLAKE3 of the token, salted with `id`); replicated in the config SM, snapshot-capable.
  The plaintext exists only in the CLI output and in the browser (until login).
- **Login**: `POST /v1/ui/login {token}` → constant-time comparison against all non-revoked hashes →
  session cookie (`HttpOnly`, `SameSite=Strict`, `Path=/`, content = random session ID + expiry;
  server keeps sessions in RAM per node, TTL 12 h, sliding refresh on activity). Failed attempts:
  generic error, no user-enumeration leak; simple rate-limit threshold per IP (warn log).
- **Revocation kills sessions at once** (operator decision 2026-12-06): the middleware checks
  on EVERY request the revocation status of the associated token against the local config SM
  (≤2 s old, BTreeMap lookup, no raft read — pattern `local_s3_users`); a revoked token makes the
  session immediately useless (401), not only after TTL expiry. Revocation is the incident lever —
  an hours-long window would be none.
- **Middleware**: every `/v1/ui/*` route (except `/v1/ui/login`) requires a valid session **and**
  non-revoked token status **before** handler work (401 JSON otherwise); write routes additionally
  require the `X-Nodar-UI: 1` header (double-simple protection against CSRF with cookie auth).
- **Boundary**: the token is valid cluster-wide (config SM); a node without `[raft]` has no config SM →
  UI write routes there answer 503 (analogue to S3 without raft).

### UI proxy routes (`/v1/ui/*`, UI listener)

All read/write via the existing layers (`object_ctx_for`, object pipelines, config `client_write`
with follower forwarding like the S3 handlers):

| Route | Action | Reuse |
|---|---|---|
| `GET /v1/ui/buckets` | List (name, factor, owner, created) | status `buckets` source / config SM |
| `POST /v1/ui/buckets {name, factor?}` | create | `ConfigCmd::AddBucketWithFactor` (owner = login-authorized admin context "admin"; S3-user context dropped — UI admin is its own context) |
| `PATCH /v1/ui/buckets/{name} {factor?, owner?}` | change factor/owner | `SetBucketFactor` existing; **new:** `ConfigCmd::SetBucketOwner { name, owner }` |
| `DELETE /v1/ui/buckets/{name}?recursive=true` | delete bucket | **background job** (see below); `?dry_run=true` delivers the object count for the confirm dialog (my call: bucket gets the same count pre-stage as folders); without parameter: empty only (S3 rule, synchronous, `RemoveBucket`) |
| `GET /v1/ui/buckets/{name}/objects?prefix=&delimiter=&start_after=&max_keys=` | browser listing | ListObjectsV2 logic (merge, common prefixes) — handler reuse, keys returned without `bucket\0` |
| `PUT /v1/ui/buckets/{name}/objects/{key..}` (body stream, query `?folder=` for marker) | upload / create folder | put pipeline (fragmentation internal, all-r ACK); `?folder=` sets trailing-slash marker |
| `GET /v1/ui/buckets/{name}/objects/{key..}` | download | get object pipeline (stream, range not needed for download — whole file) |
| `DELETE /v1/ui/buckets/{name}/objects/{key..}` | delete file | delete pipeline (register-only; GC collects) |
| `POST /v1/ui/buckets/{name}/folders/{folder..}/delete` | delete folder incl. keys | **background job** (see below); `POST .../delete?dry_run=true` delivers key count for the confirm dialog |
| `GET /v1/ui/deletes/{job_id}` | job status (polling) | `{state: queued\|running\|done\|failed\|cancelled, deleted_keys, total_keys, error?}` — rebuild-panel pattern (2-s polling) |
| `POST /v1/ui/deletes/{job_id}/cancel` | cancel job | flag on the job; batch loop holds between batches |

- **Forwarding**: config write commands run like on the S3 bucket routes (one forward attempt to
  the config leader, retryable 503); object reads/write-register follow the follower-forwarding pattern
  from Plan 3 (`ReadError::Meta` → forward once).
- **Error format**: JSON `{error, code}` (UI-specific, not S3 XML — the UI talks to no S3 clients).

### Recursive delete jobs (operator decision: background job, not synchronous)

- **Model**: `DELETE /v1/ui/buckets/{name}?recursive=true` and `POST .../folders/{folder..}/delete`
  start a job and answer immediately with `{job_id}`; status via `GET /v1/ui/deletes/{job_id}`
  (polling like the rebuild panel), cancel via `POST /v1/ui/deletes/{job_id}/cancel`.
- **Flow**: job determines `total_keys` via prefix listing (the same count the
  confirm dialog shows via `dry_run`) → DeleteObjects batch loop (≤ 1000 keys/batch, each batch via
  the existing delete pipeline: register-only, GC collects) → bucket case additionally
  `RemoveBucket` after the last batch.
- **Partial failure**: a failing batch aborts the job (`state: failed` + `error` + already
  `deleted_keys`); NO automatic retry (operator decides again — idempotency: a new run
  continues what is left). A half-deleted bucket stays with remaining keys — the report says how much is gone.
- **Cancel**: flag checked between batches; a running batch finishes itself (no half
  register commits — every batch is individually linearizable).
- **Lifetime**: job registry in the RAM of the accepting node (ephemeral like sessions; a node restart
  loses the job — status then `failed`/404, operator starts anew; for LAN management ok,
  persistence like the rebuild queue would be overkill for this action).
- **Boundary**: a single file delete stays synchronous (one pipeline, no job machine needed).

### UI pages (existing SPA, additive)

- **Login page**: token field → session; error/expired → back to login.
- **Buckets page**: list + actions (create dialog with factor; change factor/owner; delete with
  confirmation dialog + object count from `dry_run`; "delete recursively" starts the job and polls
  `GET /v1/ui/deletes/{id}` (2 s) until `done`/`failed`/`cancelled` — progress `deleted_keys/total_keys`).
- **File browser** (per bucket): folder/object listing with delimiter navigation (breadcrumbs),
  upload (file picker, stream PUT, progress via XHR), download (blob), delete (confirm),
  "create folder" (name → marker PUT), "delete folder" (confirm with key count from dry_run,
  then job polling as above).
- Existing pages (status, rebuild ring) unchanged; navigation additive.
- No new npm deps; charts/icons via CoreUI/existing.

### design.md amendment

One sentence in the section «Operations surface»: since Plan 4 the UI offers write actions behind
admin login (token management via CLI); read-only applies only to the public status port.

### Acceptance chain

1. **HTTP e2e** (in-process, real routes): login (valid/invalid/revoked) → **login → revoke →
   session request → 401 (operator decision: immediate death)** → create bucket →
   change factor/owner → upload (small + 20-MiB file, fragmentation internal) → listing with
   delimiter/folder → download (bytes identical, md5) → delete file → create folder +
   recursive delete incl. keys (job: start → poll until `done`, dry_run count matches, keys gone) →
   **cancel case** (job starts, cancel between batches, rest stays, status `cancelled`) →
   delete bucket (recursive) → config commands verifiable in the SM; follower nodes: action via
   forward works.
2. **vitest**: login guard, bucket dialogs, browser listing with mock JSON (contract like types.ts),
   confirm flows with key count, delete-job polling + progress display; existing 9/9 stays green.
3. **CLI e2e**: `admin-token create/list/revoke` against a real node (token afterwards 401 — login AND
   existing session).
4. **Runbook**: admin-UI section (login, rotation, what the pages can do, limits: no editing,
   no rename, LAN trust, delete jobs ephemeral on node restart).
5. Manual smoke (runbook step): browser against dev cluster — create/upload/download/delete.

## What stays up to the builder

- Cookie/session details (RAM store structure, refresh logic, cleanup).
- Batch-loop limits and detail errors in the delete job (abort semantics are fixed: batch error →
  job `failed` + report, no retry; what stays for the builder: timeout per batch request).
- Rate-limit threshold/format of the login error text.
- UI layout finesse (CoreUI component choice), breadcrumb detail level.
- Whether `SetBucketOwner` allows owner as a free string or only existing S3 users (proposal:
  free string, same validation as on create).

## Decisions (as of 2026-12-06)

**Operator-decided:** approach A (UI proxy, admin token) · admin-token login · no content editing ·
bucket actions create/factor/owner/delete · folder delete incl. keys · **revocation kills sessions
at once** · **recursive delete as background job**.

**My calls (correctable when picked up):** `dry_run` count also on the bucket route ·
partial failure in the job = abort + report, no auto-retry · job registry ephemeral (RAM) ·
UI admin as its own owner context · upload = one PUT request (internal fragmentation) ·
`design.md` amendment sentence.
