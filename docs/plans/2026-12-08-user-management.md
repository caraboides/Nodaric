# Admin-UI User Management Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add AWS-IAM-style user management to the Nodaric admin UI + backend: an S3 account (user) owns several secrets (access-key + secret pairs, one per client), each with a create → revoke → delete lifecycle, managed from a new "Users" tab.

**Architecture:** Way 1 (extend the existing model). Keep the flat `BTreeMap<access_key, S3User>` in the config state machine so the SigV4 hot path stays O(log n); each secret gains `owner`/`status`/`created_ms`/`label`; add a light `users` registry. New config-SM commands drive the secret lifecycle + user CRUD; `/v1/config/*` (CLI, split_guard) and `/v1/ui/*` (admin UI, session+CSRF) surfaces expose them; the CLI mirrors them; a new UI tab manages users + secrets.

**Tech Stack:** Rust (config SM, SigV4, axum routes, CLI), React + CoreUI + Vite + vitest (UI), bash (acceptance suites).

**Spec:** `docs/design-user-management.md` (approved 2026-12-08). The plan argues from it; executors read both.

## Global Constraints

- **No migration.** There are no existing clusters (operator-confirmed); the model is the new shape from the start. `#[serde(default)]` on the new fields is optional cheap robustness, not a migration step. Dev-cluster state is disposable (`--reset`).
- **SigV4 hot path:** the access-key lookup stays O(log n) — the flat `BTreeMap<access_key, S3User>` is NOT replaced by a scan or a user-nested structure.
- **Config SM is replicated consensus state** — every apply must be deterministic; new `ConfigCmd` variants follow the existing `S3User`/`AdminToken` shape and the `code` module contract.
- **Secrets are never leaked:** the secret plaintext is delivered exactly once at creation, never logged, never in status/list (masked `********`, the existing `masked_secret()`).
- **Acceptance scripts stay green:** `scripts/tests/s3_clients.sh` + `restic_e2e.sh` use `nodaric s3-user create` (ownerless) — that path keeps working (ownerless create lands under a default/derived owner).
- **Active-secret auth is byte-identical to today:** an `Active` secret authenticates exactly as before (anti-goal: do not break existing S3 clients).
- **Repo language:** all new text (comments, names, messages, docs) in simple English.
- **Tests are deterministic** (the dev machine runs under load); follow the hardened wait patterns (event-driven convergence, bounded waits, `multi_thread` runtime where the house convention requires it). No retries that mask failures.
- **LAN trust, no TLS** — unchanged; the secret stays plaintext in the config SM (documented trust domain, like the raft secret).
- **User deletion = reject** (operator decision): deleting a user fails while ANY of its secrets exists (revoked included) — no cascade.

## Review Focus

Failure modes the spec implies that no single task's unit test exercises alone — each is pinned to a task below:

1. **A revoked secret still authenticates** (the whole point of revoke) — pinned by Task 3 (SigV4 rejects `Revoked` with `AccessDenied`, `Active` still authenticates).
2. **Deleting a user cascades or silently drops the audit trail** — pinned by Task 2 (user-delete rejected with `has_secrets`/409 while any secret, incl. revoked, exists; succeeds only when none remain).
3. **A secret leaks into logs or a list/status** — pinned by Task 1 + Task 4 (list returns the masked secret only; the plaintext appears solely in the create response).
4. **Existing S3 clients break** (ownerless create, active-secret auth) — pinned by Task 5 (CLI ownerless create works) + Task 8 (acceptance suites green, active secret authenticates end-to-end).
5. **The UI shows a revoked secret as usable, or hides it** — pinned by Task 7 (revoked visible + visually distinct, active not; delete-user blocked with explanation).

---

### Task 1: Secret + user model (types and serialization)

**Files:**
- Modify: `crates/nodaric-s3/src/users.rs` (`S3User`, new `SecretStatus`)
- Modify: `crates/nodaric-config/src/lib.rs` (new `UserMeta`; `StateMachineData.users` field)
- Test: `crates/nodaric-s3/src/users.rs` (`#[cfg(test)] mod tests`), `crates/nodaric-config/src/lib.rs` (tests mod)

**Interfaces:**
- Consumes: nothing (foundational).
- Produces:
  - `nodaric_s3::SecretStatus` — `#[derive(Serialize, Deserialize, ...)] pub enum SecretStatus { #[default] Active, Revoked }`.
  - `nodaric_s3::S3User` — gains fields: `owner: String`, `status: SecretStatus`, `created_ms: u64`, `label: String`. Existing `access_key`/`secret` unchanged. New fields carry `#[serde(default)]` (owner/label default empty, status defaults Active, created_ms defaults 0) so any stale state still deserializes.
  - `nodaric_config::UserMeta` — `pub struct UserMeta { pub created_ms: u64 }` (Serialize/Deserialize).
  - `StateMachineData.users: BTreeMap<String, UserMeta>` (new field, `#[serde(default)]`).
  - `generate_user()` keeps its signature (returns `S3User`); it now also sets `status: Active`, `created_ms` left to the caller/command, `owner`/`label` empty (the command fills them).

- [ ] **Step 1: Write the failing test** (in `users.rs` tests mod)

```rust
#[test]
fn s3_user_new_fields_serialize_and_default() {
    // New shape round-trips with owner/status/created_ms/label.
    let u = S3User { access_key: "AK".repeat(10), secret: "S".repeat(40),
        owner: "laptop".into(), status: SecretStatus::Revoked,
        created_ms: 7, label: "cli".into() };
    let j = serde_json::to_string(&u).unwrap();
    let back: S3User = serde_json::from_str(&j).unwrap();
    assert_eq!(back, u);
    // A stale (old-shape) JSON without the new fields still deserializes.
    let old = serde_json::json!({"access_key":"AK","secret":"S"}).to_string();
    let back: S3User = serde_json::from_str(&old).unwrap();
    assert_eq!(back.status, SecretStatus::Active);
    assert_eq!(back.owner, "");
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p nodaric-s3 s3_user_new_fields_serialize_and_default`
Expected: FAIL — `S3User` has no `owner`/`status`/`created_ms`/`label` fields (compile error).

- [ ] **Step 3: Implement the types** — add `SecretStatus` + the four `S3User` fields (with `#[serde(default)]`) in `users.rs`; add `UserMeta` + `StateMachineData.users` (`#[serde(default)]`) in `config/lib.rs`; update `generate_user()` to set `status: Active` (owner/label/created_ms default). Keep `valid_access_key`, `lookup`, `masked_secret` unchanged.

- [ ] **Step 4: Run test + the crate suite to verify it passes**

Run: `cargo test -p nodaric-s3 && cargo test -p nodaric-config`
Expected: PASS (new test + existing `generate_user_form_and_randomness` etc. still green).

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-s3/src/users.rs crates/nodaric-config/src/lib.rs
git commit -m "feat(s3): secret owner/status/label + user registry model"
```

---

### Task 2: Config SM — secret lifecycle + user registry commands

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs` (`ConfigCmd`, apply, `code`, `success_code`/`rejection_code`, read path)
- Test: `crates/nodaric-config/src/lib.rs` (tests mod — mirror the existing `S3User`/`AdminToken` apply tests)

**Interfaces:**
- Consumes: Task 1 (`S3User` fields, `SecretStatus`, `UserMeta`, `StateMachineData.users`).
- Produces:
  - `ConfigCmd::S3User` extended to `{ access_key: String, secret: String, owner: String, label: String, created_ms: u64, removed: bool, revoked: bool }` (create = `removed=false, revoked=false`; revoke = `revoked=true`; delete = `removed=true`). Apply: delete removes (missing → reject `not_found`); revoke sets `status=Revoked` on an existing non-revoked secret (missing/already-revoked → reject, both map to `not_found`, mirroring AdminToken); create validates (non-empty access_key+secret, `valid_access_key`, no duplicate → `already_exists`), inserts with `status=Active`, `owner`, `label`, `created_ms`.
  - `ConfigCmd::User { name: String, created_ms: u64, removed: bool }` — create inserts `users[name] = UserMeta { created_ms }`; delete removes the user, **rejecting with the new code `has_secrets` if ANY secret in `s3_users` has `owner == name`** (revoked included). Empty/invalid name → `invalid`. (Mirrors `AdminToken`'s command-carries-`created_at_ms` shape.)
  - `code::HAS_SECRETS: &str = "has_secrets"` (HTTP 409, documented in the `code` module like the others).
  - `success_code` / `rejection_code` extended: `S3User{removed:true}` → `removed_ok`; revoke success → `ok`; `User{removed:true}` → `removed_ok`; user-delete rejection (`... has secrets ...`) → `has_secrets`; secret revoke missing/already-revoked → `not_found`; user create duplicate → `already_exists`.
  - Read path: `StateMachineStore::users() -> BTreeMap<String, UserMeta>` (new, mirrors `s3_users()`); `s3_users()` now returns the extended `S3User` (with status).

- [ ] **Step 1: Write the failing test** (config lib.rs tests mod)

```rust
#[test]
fn secret_lifecycle_and_user_delete_guard() {
    let mut sm = StateMachineData::default();
    // create a secret under owner "laptop"
    sm.apply_cmd(&ConfigCmd::S3User { access_key: "AK".repeat(10), secret: "S".repeat(40),
        owner: "laptop".into(), label: "cli".into(), created_ms: 1,
        removed: false, revoked: false }).unwrap();
    assert_eq!(sm.s3_users[&"AK".repeat(10)].status, SecretStatus::Active);
    // user create, then user delete is REJECTED while the secret exists
    sm.apply_cmd(&ConfigCmd::User { name: "laptop".into(), created_ms: 1, removed: false }).unwrap();
    let err = sm.apply_cmd(&ConfigCmd::User { name: "laptop".into(), created_ms: 1, removed: true }).unwrap_err();
    assert!(err.contains("has secrets"), "{err}");
    assert_eq!(rejection_code(&ConfigCmd::User { name: "laptop".into(), created_ms: 1, removed: true }, &err), code::HAS_SECRETS);
    // revoke the secret -> status Revoked, still blocks delete (revoked included)
    sm.apply_cmd(&ConfigCmd::S3User { access_key: "AK".repeat(10), secret: String::new(), owner: String::new(), label: String::new(), created_ms: 0, removed: false, revoked: true }).unwrap();
    assert_eq!(sm.s3_users[&"AK".repeat(10)].status, SecretStatus::Revoked);
    assert!(sm.apply_cmd(&ConfigCmd::User { name: "laptop".into(), created_ms: 1, removed: true }).is_err());
    // delete the secret -> now the user deletes
    sm.apply_cmd(&ConfigCmd::S3User { access_key: "AK".repeat(10), secret: String::new(), owner: String::new(), label: String::new(), created_ms: 0, removed: true, revoked: false }).unwrap();
    sm.apply_cmd(&ConfigCmd::User { name: "laptop".into(), created_ms: 1, removed: true }).unwrap();
    assert!(sm.users.is_empty());
}
```

(Adjust `apply_cmd`/`StateMachineData` test entry point to the real one used by the existing S3User/AdminToken apply tests — mirror those exactly.)

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p nodaric-config secret_lifecycle_and_user_delete_guard`
Expected: FAIL — `ConfigCmd::User` / `code::HAS_SECRETS` / revoke path do not exist.

- [ ] **Step 3: Implement** — extend `ConfigCmd::S3User`, add `ConfigCmd::User`, the apply branches (mirroring the AdminToken revoke + S3User create/delete logic), `code::HAS_SECRETS`, the `success_code`/`rejection_code` arms, and `StateMachineStore::users()`. The user-delete guard scans `s3_users.values()` for `owner == name`.

- [ ] **Step 4: Run test + crate suite**

Run: `cargo test -p nodaric-config`
Expected: PASS (new test + existing apply tests green).

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-config/src/lib.rs
git commit -m "feat(config): secret lifecycle + user registry commands (reject user-delete with secrets)"
```

---

### Task 3: SigV4 rejects revoked secrets

**Files:**
- Modify: `crates/nodaric-s3/src/routes.rs` (`sigv4_auth`, after the user lookup ~line 166)
- Test: `crates/nodaric-s3/src/` (a routes/sigv4 test — mirror the existing verify tests)

**Interfaces:**
- Consumes: Task 1 (`S3User.status`, `SecretStatus`), Task 2 (revoke sets `Revoked`).
- Produces: in `sigv4_auth`, after `lookup(&users, cred.access_key)` returns a user and BEFORE `verify_sigv4`, if `user.status == SecretStatus::Revoked` → return `S3Error::AccessDenied.to_response()` (the existing variant — a revoked secret fails like a wrong secret, no new wire error). `Active` secrets proceed unchanged.

- [ ] **Step 1: Write the failing test**

```rust
#[test] // or the async harness the existing sigv4 routes tests use
fn revoked_secret_is_access_denied() {
    // Build a user register with one Revoked secret + one Active secret.
    // A SigV4 request signed with the Revoked secret -> AccessDenied.
    // The same request shape with the Active secret -> authenticates (no AccessDenied).
    // (Mirror the existing verify_sigv4/routes test harness; assert the error variant.)
}
```

(Specify the exact assertions against the real test harness in `routes.rs`/`sigv4.rs` tests — reuse the existing request-signing helper so only the status differs.)

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p nodaric-s3 revoked_secret_is_access_denied`
Expected: FAIL — the revoked secret is not yet rejected (auth proceeds).

- [ ] **Step 3: Implement** — add the `status == Revoked → AccessDenied` check in `sigv4_auth` after the lookup, before `verify_sigv4`.

- [ ] **Step 4: Run test + crate suite**

Run: `cargo test -p nodaric-s3`
Expected: PASS (new test + existing sigv4/routes tests green — active-secret auth unchanged).

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-s3/src/routes.rs
git commit -m "feat(s3): SigV4 rejects revoked secrets (AccessDenied)"
```

---

### Task 4: Config routes (`/v1/config/s3-users` + `/v1/config/users`)

**Files:**
- Modify: `crates/nodaric-node/src/http.rs` (`s3_user_write`, `s3_user_list`, route registration ~line 308; add user routes)
- Test: `crates/nodaric-node/src/http.rs` (tests mod — mirror the existing s3-user/admin-token route tests)

**Interfaces:**
- Consumes: Task 2 (`ConfigCmd::S3User` extended, `ConfigCmd::User`, codes).
- Produces:
  - `s3_user_write` extended: the create body carries `owner`/`label` (and the route sets `created_ms` = now-ms); a revoke path (body flag `revoked=true` → `ConfigCmd::S3User{revoked:true, access_key}`); delete unchanged (`removed=true`). Response on create still returns `{access_key, secret}` ONCE (plaintext, never logged). List returns `access_key`, `secret_masked` (`masked_secret()`), `owner`, `status`, `created_ms`, `label` — never the secret.
  - New user routes behind the same `split_guard`: `GET /v1/config/users` (list: name, created_ms), `POST /v1/config/users` (create `{name}`; duplicate → 409 `already_exists`), `POST /v1/config/users` delete or `DELETE` (reject → 409 `has_secrets` with the reason; success → removed_ok). Exact verb/shape is the builder's but stays behind `split_guard` + maps apply codes to HTTP like the s3-user route does (409/404/400 per the `code` module).
  - Ownerless create keeps working: an empty `owner` lands under a default owner (pin: `owner = "default"`, and the `default` user is implicit/always present — OR the route auto-creates it; builder's choice, documented, acceptance scripts stay green).

- [ ] **Step 1: Write the failing test** (http.rs tests — mirror the existing `s3_user` route tests: build state, POST/GET, assert JSON + code)

```rust
// create secret with owner+label -> 200 {access_key, secret}; list shows owner/status/masked secret, never the secret;
// revoke -> 200; revoke again -> 404 not_found;
// user create -> 200; user delete while a secret (incl revoked) exists -> 409 has_secrets; after secret delete -> success.
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p nodaric-node <new test names>`
Expected: FAIL — routes do not yet carry owner/label/revoke or the user endpoints.

- [ ] **Step 3: Implement** — extend `s3_user_write`/`s3_user_list`, add the user routes behind `split_guard`, map apply codes to HTTP statuses exactly like the existing s3-user/admin-token handlers.

- [ ] **Step 4: Run test + crate suite**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node/src/http.rs
git commit -m "feat(node): config routes for secret lifecycle + user management"
```

---

### Task 5: CLI parity (`s3-user revoke` + user commands)

**Files:**
- Modify: `crates/nodaric-node/src/cli.rs` (`S3UserAction`, new `UserAction`, the match arms ~542-602 that call the config routes)
- Test: `crates/nodaric-node/src/cli.rs` (tests mod — mirror `parses_s3_user_commands`)

**Interfaces:**
- Consumes: Task 4 (the `/v1/config` routes).
- Produces:
  - `S3UserAction::Revoke { addr, secret, access_key }` → POST to the s3-users route with `revoked=true`; prints the result. `S3UserAction::Create` gains optional `--owner`/`--label` (ownerless still works → default owner); `List` shows owner/status/label.
  - New `Command::User { action: UserAction }` with `UserAction::{Create { addr, secret, name }, List { addr, secret }, Delete { addr, secret, name }}` → the user routes. Create prints nothing secret; delete prints the reason on `has_secrets` rejection.
  - Follow the existing `S3UserAction`/`AdminTokenAction` HTTP-call + `meta_err` error pattern exactly.

- [ ] **Step 1: Write the failing test** (mirror `parses_s3_user_commands`)

```rust
#[test]
fn parses_user_and_s3_user_revoke_commands() {
    // Cli::parse from args -> Command::S3User{Revoke{access_key,..}} and Command::User{Create{..}} etc.
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p nodaric-node parses_user_and_s3_user_revoke_commands`
Expected: FAIL — the variants do not exist.

- [ ] **Step 3: Implement** — add the variants + match arms (HTTP calls to the Task-4 routes), mirroring the admin-token/s3-user call pattern.

- [ ] **Step 4: Run test + crate suite**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node/src/cli.rs
git commit -m "feat(cli): s3-user revoke + user management commands"
```

---

### Task 6: UI routes (`/v1/ui/users`)

**Files:**
- Create: `crates/nodaric-node/src/ui/users.rs`
- Modify: `crates/nodaric-node/src/ui/mod.rs` (register the router), the UI-port route registration in `http.rs` (~line 3070 UI port surface)
- Test: `crates/nodaric-node/src/ui/users.rs` or http.rs tests (mirror the `/v1/ui/buckets` route tests — session + CSRF gate)

**Interfaces:**
- Consumes: Task 2 (config commands), the UI route pattern (`ui/buckets.rs`: session-gated handlers that execute a `ConfigCmd` via the `run_*_write` helper; `X-Nodar-UI: 1` CSRF + session cookie enforced by the UI middleware).
- Produces: `/v1/ui/users` surface (session-gated, behind the UI login like buckets):
  - `GET /v1/ui/users` → `{ users: [{name, created_ms}], secrets: [{access_key, secret_masked, owner, status, created_ms, label}] }` (or two endpoints — builder's choice; never the secret plaintext).
  - `POST /v1/ui/users` (create `{name}`), `DELETE`/`POST /v1/ui/users/{name}` (delete; 409 `has_secrets` on rejection).
  - `POST /v1/ui/users/secrets` (create `{owner, label?}` → 200 `{access_key, secret}` ONCE), `POST /v1/ui/users/secrets/{access_key}/revoke`, `DELETE`/`POST .../delete`.
  - These execute the same `ConfigCmd`s as Task 4/5 (reuse the config-execute helper), gated by the UI session + CSRF, NOT the G1 split_guard.

- [ ] **Step 1: Write the failing test** (mirror the `/v1/ui/buckets` route tests: session cookie + `X-Nodar-UI` header; assert 401 without session, CSRF 400 without header, and the happy path)

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p nodaric-node <new ui users tests>`
Expected: FAIL — routes do not exist.

- [ ] **Step 3: Implement** — `ui/users.rs` handlers mirroring `ui/buckets.rs` (session gate, execute the Task-2 config commands, map codes to the UI error shape `{"error","code"}`).

- [ ] **Step 4: Run test + crate suite**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node/src/ui/users.rs crates/nodaric-node/src/ui/mod.rs crates/nodaric-node/src/http.rs
git commit -m "feat(node): /v1/ui/users routes for admin user management"
```

---

### Task 7: UI panel (Users tab)

**Files:**
- Create: `ui/src/UsersPanel.tsx`, `ui/src/UsersPanel.test.tsx`
- Modify: `ui/src/App.tsx` (Tab type + nav button + render), `ui/src/types.ts` (user/secret types), `ui/src/ui-api.ts` only if a new helper is needed (prefer the existing `uiJson`/`uiFetch`)
- Test: `ui/src/UsersPanel.test.tsx` (vitest, mirror `BucketsPanel.test.tsx` mock-fetch style)

**Interfaces:**
- Consumes: Task 6 (`/v1/ui/users`), the UI patterns (`App.tsx` tabs, `ui-api.ts` `uiJson`/`uiFetch`, `BucketsPanel.tsx` CoreUI table + action buttons + dialog pattern).
- Produces:
  - `type Tab = "status" | "rebuild" | "buckets" | "users"` in `App.tsx`; a "Users" nav `CButton`; `{tab === "users" && <UsersPanel />}` behind the login gate (like buckets).
  - `UsersPanel` — lists users; per user, its secrets (access key, masked secret, status badge, created, label) with actions: create-secret (a dialog → on success shows the plaintext ONCE with a **download** (a small `.txt`/credentials blob) + copy button), revoke, delete; plus create-user and delete-user (delete blocked with an explanation when the user has secrets — the 409 `has_secrets` reason). Revoked secrets stay visible, visually distinct (e.g. a `Revoked` badge), active ones not.
  - Types in `types.ts`: `UiUser { name, created_ms }`, `UiSecret { access_key, secret_masked, owner, status: "Active"|"Revoked", created_ms, label }`.
  - Download: build a `Blob` from the one-time plaintext, trigger an anchor download (the FileBrowser download path already does blob downloads — reuse that mechanism).

- [ ] **Step 1: Write the failing vitest test** (mirror `BucketsPanel.test.tsx`: stub fetch for `/v1/ui/users`, render, assert the user/secret list, the create-secret flow shows the plaintext once + offers download, revoke/delete call the right endpoints, delete-user with secrets shows the blocked reason)

```tsx
it("lists users and secrets, revokes, and blocks deleting a user with secrets", async () => {
  // stub GET /v1/ui/users -> { users:[{name:"laptop",created_ms:1}], secrets:[{access_key:"AK..",secret_masked:"********",owner:"laptop",status:"Active",created_ms:1,label:"cli"}] }
  // render <UsersPanel/>; assert the user + secret row (masked, Active badge)
  // click revoke -> POST .../revoke called; row shows Revoked
  // click delete-user -> 409 has_secrets -> the blocked explanation renders (no silent cascade)
});
it("create-secret shows the plaintext once with a download", async () => {
  // stub POST /v1/ui/users/secrets -> {access_key, secret}; assert plaintext shown once + a download/copy affordance
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ui && npx vitest run UsersPanel`
Expected: FAIL — `UsersPanel` does not exist.

- [ ] **Step 3: Implement** — `UsersPanel.tsx` (+ types, App tab) per the Interfaces above, reusing the `ui-api` helpers + the CoreUI/blob-download patterns.

- [ ] **Step 4: Run tests + typecheck**

Run: `cd ui && npx vitest run && npx tsc --noEmit`
Expected: PASS (30+new vitest, tsc clean).

- [ ] **Step 5: Commit**

```bash
git add ui/src/UsersPanel.tsx ui/src/UsersPanel.test.tsx ui/src/App.tsx ui/src/types.ts
git commit -m "feat(ui): Users tab — manage S3 accounts and their secrets"
```

---

### Task 8: End-to-end proof + acceptance green

**Files:**
- Create/Modify: a node e2e test (mirror `crates/nodaric-node/tests/s3_*_e2e.rs` harness) OR extend `scripts/tests/s3_clients.sh`
- Test: the e2e + the existing acceptance suites

**Interfaces:**
- Consumes: Tasks 1-7 (the whole feature).
- Produces: proof that an `Active` secret authenticates against the S3 API while a `Revoked` one is rejected (`AccessDenied`), and that the existing acceptance suites stay green.

- [ ] **Step 1: Write the failing e2e test** — start a cluster (house harness), create a user + secret via the config/UI route, PUT/GET an object with the Active secret (authenticates), revoke the secret, retry → `AccessDenied`; then delete the secret + user. (Deterministic; bounded waits; `multi_thread` runtime per house convention.)

- [ ] **Step 2: Run test to verify it fails** (against pre-Task-1 code it would; now confirm it passes only with the feature wired)

Run: `cargo test -p nodaric-node --test <e2e>`
Expected: PASS with the feature; the test is the proof.

- [ ] **Step 3: Run the acceptance suites** — `bash scripts/tests/s3_clients.sh` + `bash scripts/tests/restic_e2e.sh` (ownerless `s3-user create` still works; active-secret auth unchanged). Also `bash scripts/tests/cli_meta_roundtrip.sh` (unaffected, sanity).

Run: the three suites.
Expected: all green.

- [ ] **Step 4: Full workspace gate**

Run: `cargo test --workspace --no-fail-fast` (expect the prior count + the new tests, 0 failed) + `cd ui && npx vitest run && npx tsc --noEmit` + `cargo fmt --all -- --check`.
Expected: green (solo-verify any known environmental flake under load; do not chase).

- [ ] **Step 5: Commit**

```bash
git add <e2e test file>
git commit -m "test(s3): e2e — active secret authenticates, revoked is rejected"
```

---

## Notes for the executor

- The `code` module contract (`crates/nodaric-config/src/lib.rs` ~237-267) is a documented machine contract: `has_secrets` is added there + in `rejection_code`, with the HTTP status (409) like the others.
- Mirror the **admin-token** pattern everywhere it applies (revoke flag, once-delivered plaintext, masked list, 404 on missing/already-revoked) — it is the house precedent for a revocable credential.
- The secret plaintext exists ONLY in the create response (config route, UI route, CLI create) — never in list/status/logs (the `masked_secret()` rule).
- No migration code, no `docs/papers`-style purge, no version bumps — the model is the new shape from the start.