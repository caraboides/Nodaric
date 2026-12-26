# Design: Admin-UI User Management (S3 accounts with multiple secrets)

Status: Implemented (approved + landed; see `docs/plans/2026-12-08-user-management.md`) · 2026-12-08 · simple English

## Intent and why

The admin UI today manages buckets and files, but S3 credentials are CLI-only
(`nodaric s3-user create/list/delete`) and the model is flat: one S3 user =
exactly one `access_key` + `secret` pair, no revoke (delete is the only removal).

The operator wants user management in the admin UI, AWS-IAM-style: a **user**
(an S3 account) owns **multiple secrets** — one per client (aws-cli on the
laptop, rclone on a server, a restic backup, …) — and every client reaches the
same buckets. Each secret can be created (plaintext shown/downloaded once),
revoked (that client stops working, the others keep running), and deleted.

Why multiple secrets per user: so a single client's credential can be rotated or
killed (leak, decommission) without touching the account or the other clients.

## Goals

- A **Users** tab in the admin UI: list users, their secrets (masked), and
  create / revoke / delete secrets; create / delete users.
- Backend model: a user (account) owns several secrets; each secret is an
  `access_key` + `secret` pair with a lifecycle `active → revoked → deleted`.
- Creating a secret shows its plaintext **exactly once** and offers a download
  (plus copy), like the admin-token and s3-user flows already do.
- Revoking a secret makes it fail SigV4 authentication, but it stays visible
  (masked, status `revoked`) for audit.
- Deleting a secret removes it.
- SigV4 verification rejects non-active (revoked) secrets.
- The s3-user create + SigV4 auth flow keeps working under the new model — the
  acceptance scripts (s3_clients.sh, restic_e2e.sh) stay green. **No migration:**
  there are no existing clusters, so the model is the new shape from the start
  (dev-cluster state is disposable via `--reset`).
- CLI parity: `s3-user` keeps working and gains `revoke`.

## Non-goals

- **Permissions / policies / IAM scopes.** Secrets stay full-access credentials:
  any active secret can access any bucket. Per-user or per-secret bucket ACLs
  remain a non-goal (consistent with Plan 3's "IAM/policy is a non-goal").
- **UI login accounts.** Admin tokens (UI login) are a separate system and stay
  as they are; this feature is about S3 credentials.
- Secret expiry / TTL / auto-rotation, and secret last-used tracking — out of
  scope here (candidate backlog items later).

## Anti-goals (what would make this a failure)

- Breaking existing S3 clients (aws-cli, rclone, restic, s3fs): SigV4 auth for
  an active secret must behave exactly as today.
- Leaking a secret into logs or status (ledger rule: secrets are masked, never
  logged, delivered once).
- Introducing a second, parallel credential system next to the existing one.

## Constraints

- The config state machine is replicated consensus state — the model change must
  be deterministic on every node. No existing clusters means no backward
  migration; `#[serde(default)]` on the new fields is optional cheap robustness.
- SigV4 verification is on the hot path (every S3 request). The chosen approach
  keeps the access-key lookup O(log n) (flat `BTreeMap<access_key, …>` stays).
- LAN trust, no TLS: the secret sits in plaintext in the config SM (documented
  trust domain, like the raft secret). Unchanged by this feature.
- Repo language: all new text in simple English.
- The dev machine runs under load; new tests must be deterministic (no timing
  races), following the hardened wait patterns.

## Approaches considered

- **Way 1 — extend the existing S3 users (CHOSEN).** Keep the flat
  `BTreeMap<access_key, S3User>` (SigV4 lookup unchanged, O(log n)); each secret
  gains `owner` (the account), `status` (`Active`/`Revoked`), and `created`; a
  light user registry is added on top. New UI tab manages users + their secrets.
  The CLI `s3-user` keeps working and gains `revoke`. There is no data
  migration — the operator confirmed no existing clusters, so the structure
  just changes shape.
  - Trade-off: smallest disruption, hot path untouched; a "user" is a registry
    entry + an owner tag rather than a deep entity.
- **Way 2 — user-centric restructure (rejected).** A user entity owns a list of
    secrets; the access-key lookup then needs an index or a scan; storage,
    routes and UI are re-cut around users.
  - Trade-off: cleanest model (user first-class), but a materially bigger change
    for the same operator-visible outcome.
- Dropped: keep S3 users 1:1 and bolt "secrets" on top — does not fit "one user,
  several secrets" and would create two parallel credential systems.

The operator picked Way 1.

## How they decided it (operator calls)

- One user owns several secrets (AWS-IAM access-key model).
- Use case: a user's several clients each get a secret; all reach the buckets.
- Way 1 (extend the existing model).
- Secret lifecycle: create (download once) → revoke → delete.
- It lives in the admin UI (a new tab).
- **User deletion = reject:** deleting a user fails while any of its secrets
  exists (revoked ones included) — no cascade. The operator must revoke + delete
  each secret first. (The “revoked ones also block” sub-default is mine, not
  overridden — say so if revoked should not block.)

## Builder calls (my proposals — the operator can correct any of these)

1. **Data model.** `S3User` gains `owner: String` (account name),
   `status: SecretStatus` (`Active` | `Revoked`), `created_ms: u64`. Storage
   stays a flat map keyed by `access_key` so SigV4 stays O(log n). A new
   `users: BTreeMap<String, UserMeta>` registry holds accounts (name → created).
2. **User identity.** An account is a user-chosen name (validated like an access
   key: non-empty, alphanumeric + `-`), unique. The operator creates users
   explicitly ("User anlegen"), so a chosen name beats a generated id.
3. **Per-secret label.** Each secret may carry an optional free-text `label`
   ("which client") — shown in the UI list, never required. Cheap, and it is the
   natural answer to "which of my secrets is the laptop?".
4. **Revoke visibility.** A revoked secret stays in the list (masked, status
   `Revoked`, still deletable) for audit; it simply fails SigV4. Delete removes.
5. **No migration.** The operator confirmed there are no existing clusters, so
   the model is the new shape from the start — there is no old state to map and
   dev-cluster state is disposable (`--reset`). The one compatibility
   requirement that stays: `s3-user create` without an owner (the CLI + the
   acceptance scripts) keeps working — such a secret lands under a default or
   derived owner.
6. **Routes.** Extend the config surface: secret create/list/revoke/delete (the
   existing `/v1/config/s3-users` grows a revoke + owner/label fields) and user
   create/list/delete. Exact route shapes are a builder detail; they stay behind
   the same G1 + config-leader gate (`split_guard`) as today.
7. **CLI parity.** `nodaric s3-user` gains `revoke` (and shows owner/status/
   label in `list`); user create/list/delete get CLI commands too (cheap, keeps
   the CLI a full mirror of the UI).
8. **UI.** A "Users" tab (CoreUI, like `BucketsPanel`): user list → per user,
   its secrets (access key, masked secret, status, created, label) with actions
   create-secret (plaintext once + download + copy), revoke, delete; plus
   create-user and delete-user. Revoked secrets stay visible, visually distinct.
9. **Download.** Creating a secret returns the plaintext once; the UI offers a
   download (a small credentials file) and a copy button, matching the
   shown-once rule.

## Builder-check resolutions (my calls — correctable while you read)

The builder-check (a fresh reviewer reading this doc + the repo) found one real
open question — user deletion, answered above (reject). Everything else it
raised is decidable from this doc or existing codebase patterns; I settle it
here as my calls:

- **Revoked secret at SigV4:** reuse the existing `AccessDenied` error variant
  (routes.rs already has it) — a revoked secret fails auth like a wrong secret,
  no new error shape on the wire.
- **Revoke idempotency:** revoking an already-revoked or missing secret → 404,
  matching the admin-token revoke precedent.
- **Labels:** set at secret creation, not editable afterwards (the lifecycle has
  no update op). Renaming a label would be a new op — out of scope.
- **No migration:** the operator confirmed there are no existing clusters, so
  there is no old state to map. `#[serde(default)]` on owner/status/created is
  optional cheap robustness (a stale dev state would deserialize with defaults),
  not a migration step.
- **Bucket `owner` after user deletion:** buckets keep their owner string
  (display-only); deleting a user does not touch buckets. Out of scope per
  non-goals (no permissions).
- **Ownerless `s3-user create` (CLI):** keeps working — a create without an
  owner lands under a default/derived account; the existing acceptance scripts
  (s3_clients.sh, restic_e2e.sh) must stay green.
- **Deletion contract mechanics (from the reject decision):** user-delete gains
  a rejection case + a stable `code` (e.g. `has_secrets`, 409); the UI delete
  button is blocked with a confirm/explain (never silently cascades); the CLI
  prints the reason; "delete user while owning secrets" is a required test case.

## What is left to the builder (plan phase)

- Exact config-SM command variants (revoke, user registry) and their codes.
- Exact route + handler shapes behind `split_guard`.
- Exact UI components, state, and the download mechanism.
- Test strategy: model, SigV4 status rejection, route handlers, CLI, UI panel
  (vitest), and an e2e that an active secret authenticates while a revoked one
  gets rejected.