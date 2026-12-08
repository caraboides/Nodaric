# Nodaric Plan 5: restic Backup/Restore + Maintenance Backlog — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** restic `backup`+`restore` runs against the dev cluster for both data classes (many small files + one large dump file), and the 8 ledgered Plan-3 maintenance points are worked off.

**Architecture:** Block A is acceptance-driven (operator decision): real restic 0.18.1 (apt) drives `scripts/tests/restic_e2e.sh`, the first-run error list drives product fixes in `nodaric-s3`/`nodaric-data`/`nodaric-node`. Block B works off the maintenance points — first harness hardening (stability anchor for all following review cycles), then keyspace separation, ownership GC, freezer escalation, lock eviction, probe optimization, param migration, LAN revalidation.

**Tech Stack:** Rust (stable via rust-toolchain.toml), axum, tokio, blake3, serde_json; bash (acceptance suite); restic 0.18.1 (apt, installed).

**Spec:** `docs/design-plan5-restic-maintenance.md` (accepted 2026-12-07).

**Start condition:** after the merge of Plan 4 — branch `feat/restic-maintenance` from main; spec + this plan as the first commit on the branch (both lie untracked on feat/admin-ui until then).

## Global Constraints

- `cargo test --workspace` stays green at every task; **regression anchors**: `scripts/tests/cli_meta_roundtrip.sh`, `scripts/tests/s3_clients.sh` (for tasks touching `nodaric-s3`/`nodaric-data`/S3 routes: run `s3_clients.sh` once), UI vitest suite green.
- H1 invariant: the orphan GC stays the SINGLE chunk deleter in production paths; no maintenance point opens a data-loss path (ownership GC: never delete the last reachable copy — safety test mandatory).
- G1/house patterns: auth before handler work; forward-once retryable 503; new routes wired like Plan 3/4.
- **Additivity towards Plan 4** (builder-check rebase note): re-check items keyspace separation and ownership GC against the current code on rebase; no rebuilds of Plan-4 contracts.
- German + Swiss (no ß) in docs/comments/UI texts; English identifiers. *(House language rule at the time of this plan; since Plan 6 all project text is simple English.)*
- No existing test assertion weakened or deleted (reserve_port hardening makes tests more stable, never looser).
- restic prerequisite: `command -v restic` in the script with a clear error message (no silent skip). *(The error message text is English since Plan 6.)*
- Fixture defaults (spec call): ~50,000 × 4-KiB files (seeded, reproducible) + one 300-MiB file; suite budget < ~10 min; `restic check` as a verification step of the suite.

## Review Focus

1. **restic locks under concurrency**: restic locks via object operations (write-read-verify); wrong consistency behaviour corrupts repo state or blocks backups — pin: Task 1 contains a parallel-backup attempt (two restic processes against the same repo, one must find/release the lock).
2. **Part-size fix does not break the Plan-3 multipart contract** (`md5-N` ETag, 5-MiB minimum, session-row codec) — pin: Task 1 (s3_clients.sh multipart path green + new unit tests for the part→fragment mapping).
3. **Keyspace separation does not break legitimate `/v1/meta` use** (the Plan-2 CLI roundtrip script is the anchor) — pin: Task 3 (`cli_meta_roundtrip.sh` green + fence tests).
4. **Ownership GC never deletes the last reachable copy** (H1) — pin: Task 4 (safety test: owner set only on a killed node + non-owner candidate → no delete proposal).
5. **LAN revalidation (skew window) breaks no SigV4 clients** (aws/rclone/s3fs suite + old fixed-date vectors) — pin: Task 10 (suite green; vectors switched to dynamic dates, signature logic unchanged).

---

### Task 1: restic acceptance harness + fix loop (Block A)

**Files:**
- Create: `scripts/tests/restic_e2e.sh`
- Modify: `crates/nodaric-s3/src/**`, `crates/nodaric-data/src/**`, `crates/nodaric-node/src/**`, `crates/nodaric-meta/src/**` — ONLY driven by the error list (each fix its own commit)
- Modify: `docs/runbook-dev-cluster.md` (restic section, at the end of the task)

**Interfaces:**
- Consumes: dev cluster (`scripts/dev-cluster.sh`), `nodaric bucket create`, `nodaric s3-user create`, S3 surface (Plan 3), restic 0.18.1 (apt).
- Produces: `scripts/tests/restic_e2e.sh` (green ×2); gap list in the report (each gap: symptom, root cause, fix, test); part→fragment model (if Gap 1 confirmed).

- [x] Step 1: Write the script (house style: `set -euo pipefail`, any-cwd, cleanup trap, bounded polls, log dump on timeout): dev cluster fresh → bucket + S3 user via CLI → fixture generation (seeded: 50k×4KiB in the tree `home/…` + 300-MiB file `dump.img` in a `mktemp` directory) → `restic init` + `backup` ×2 + `snapshots` + `restore` to temp → byte comparison (sha256 lists diff) → `restic check` → **parallel-backup attempt** (review focus 1).
- [x] Step 2: First run against the landed state → complete error list in the report (expected classes from recon: `PART_MAX_SIZE=16 MiB` vs restic/SDK part choice; aws-chunked/checksum header tolerance; list consistency/forwarding on followers; lock flow; ETag quoting — each confirmed/refuted with evidence).
- [x] Step 3: Fix loop: each gap → product fix WITH test (unit where possible, e2e where HTTP-level needed); part-fix direction on confirmation: **part = logical unit, fragment = 16-MiB storage unit** (UploadPart fragments internally; session row: part → fragment hashes; manifest/complete stay fragment-based) — spec call; fragment size NOT changed (Plan-3 invariant). No client-flag workarounds (unless documented unavoidable + runbook).
- [x] Step 4: `bash scripts/tests/restic_e2e.sh` green **×2**; `cargo test --workspace --no-fail-fast` green; `s3_clients.sh` green once (multipart contract).
- [x] Step 5: Runbook section restic (repo setup, fixture, gap explanations/workarounds if needed) + commit `docs(plan5): restic runbook`.

### Task 2: reserve_port harness hardening (stability anchor)

**Files:**
- Modify: `crates/nodaric-node/tests/support/mod.rs` (reserve_port ~line 97-102: bind-read-drop TOCTOU)
- Test: no new tests (hardening); evidence = stability proof

**Interfaces:**
- Consumes: existing e2e suites (meta_e2e, data_e2e, s3_*_e2e, rebuild_e2e …).
- Produces: more stable `reserve_port`/boot helpers for all following tasks.

- [x] Step 1: Set the direction (builder check clarified the fork: **harness-side**, production startup stays fail-fast): hold reserved listeners until just before spawn OR boot with backoff retry — recon in the task, decision + rationale in the report.
- [x] Step 2: Implement; all existing e2e files content-wise UNCHANGED (helpers only).
- [x] Step 3: Stability evidence: the three most flake-prone suites (`meta_e2e`, `data_e2e`, `s3_bucket_e2e`) each **3× full run** without AddrInUse — numbers in the report; `cargo test --workspace` green.
- [x] Step 4: Commit `test(harness): reserve port stability`

### Task 3: Keyspace separation `/v1/meta` ↔ object register

**Files:**
- Modify: `crates/nodaric-meta/src/api.rs` (public handlers), possibly `crates/nodaric-meta/src/object.rs` (fence helper)
- Test: `crates/nodaric-node/tests/meta_e2e.rs` or a new `keyspace_fence_e2e.rs`

**Interfaces:**
- Consumes: Plan-3-S2 finding (meta tampering → cloning register rows → GC-relevant states); the `!uploads` lock as analogue (api.rs prefix block); ObjectRegister codec.
- Produces: the `/v1/meta` API can neither write, read, nor delete object-register rows.

- [x] Step 1: Recon + direction decision in the report (controller pre-assumption: **value-level fence** — `/v1/meta` writes reject values that parse as `ObjectRegister` (code `register_keyspace`), reads/deletes of register-shaped rows likewise; NO key migration needed, old rows are fenced immediately; if recon forces otherwise: decision + rationale, then implement).
- [x] Step 2: RED: e2e/unit — `/v1/meta/put` with a register-shaped value → 400 `register_keyspace`; `/v1/meta/get` on a register row → 404/400 (fence); `/v1/meta/delete` analogous; data-plane put unaffected (put→get→register intact); `!uploads` lock unchanged.
- [x] Step 3: Implement → green; `bash scripts/tests/cli_meta_roundtrip.sh` green (legitimate meta use does not break); `cargo test --workspace` green.
- [x] Step 4: Commit `feat(meta): fence object register keyspace from public meta api`

### Task 4: Ownership-aware GC (class 4)

**Files:**
- Modify: `crates/nodaric-meta/src/gc_chunks.rs` (reference/owner model), `crates/nodaric-data/src/**` (stat sources where needed)
- Test: gc unit + `data_e2e`/`rebuild_e2e` extension

**Interfaces:**
- Consumes: manifest owner sets (`entry.owners`), committed members (`local_shard_map`), existing reference scan + grace + `max_age_ms` (T7/T12/T14 patterns); class-4 docs in the runbook (runbook-dev-cluster.md:433-435).
- Produces: GC reclaims copies on node N when N is not an owner of the referencing chunk AND the safety rule is fulfilled; reference scan stays first priority (H1).

- [x] Step 1: Record the safety rule (pre-assumption, refinable in the task): deletion of N's copy only if (a) the chunk is referenced by a living manifest, (b) N ∉ `entry.owners` of the referencing manifest, (c) **at least one owner ∈ committed members** (so the copy is not the last reachable one) — grace stays mandatory.
- [x] Step 2: RED: unit — non-owner copy on a removed/replaced node is reclaimed after grace; **safety test**: owner set only on a dead node → NO delete proposal; reference scan stays first priority (chunk only on N, N not owner → stays).
- [x] Step 3: Implement → green; update the runbook class-4 section (what is collected now); `cargo test --workspace` green.
- [x] Step 4: Commit `feat(meta): ownership-aware chunk gc`

### Task 5: GC freezer escalation

**Files:**
- Modify: `crates/nodaric-meta/src/gc_chunks.rs` (counters), `crates/nodaric-node/src/http.rs` (status field)
- Test: gc unit + status e2e

**Interfaces:**
- Consumes: existing warn loop for a permanently lost manifest (warn every 10 s, no alert — Plan-3-T7-M1); `/v1/status` field pattern.
- Produces: `gc_health` field in the status (e.g. `{consecutive_failures, last_error, frozen_since_ms?}`) + runbook watch entry; no alerting system.

- [x] Step 1: RED: unit — N failed sweeps → counter rises; status field mirrors counter + last error cause; recovery after a successful sweep resets the counter.
- [x] Step 2: Implement → green; runbook watch line (what the fields mean, what to do); `cargo test --workspace` green.
- [x] Step 3: Commit `feat(meta): gc freezer escalation status`

### Task 6: Session-lock eviction

**Files:**
- Modify: `crates/nodaric-node/src/http.rs` (~line 2383: session mutex map, `shortcut:` comment)
- Test: s3_multipart_e2e extension or unit

**Interfaces:**
- Consumes: existing per-session mutex map (T13 concurrency fix); session lifecycle (complete/abort/sweep from T12).
- Produces: map eviction at session end + idle TTL (test seam); eviction cannot remove a running part-upload lock (the lock frees only when no holder remains).

- [x] Step 1: RED: unit/e2e — after complete/abort/sweep the map entry is gone; the idle-TTL seam removes orphaned entries; parallel UploadParts on a LIVE session still serialize (existing tests green).
- [x] Step 2: Implement → `shortcut:` comment replaced by a real mechanism; `cargo test -p nodaric-node --test s3_multipart_e2e` + workspace green.
- [x] Step 3: Commit `fix(node): session lock eviction`

### Task 7: Manifest probe optimization

**Files:**
- Modify: `crates/nodaric-data/src/write.rs` (`fetch_manifest_for_read` ~line 1012)
- Test: data-lib unit (fake node list like `manifest_fetch_finds_non_owner_carrier`)

**Interfaces:**
- Consumes: `placement::place()` + `keyspace_token` (Plan-3-T3); all-node probe (drift-tolerant, fix-wave-B1).
- Produces: ring-recomputed **non-authoritative hint** (first attempt) before the all-node probe; fallback unchanged (spec call: variant (b), builder check).

- [x] Step 1: RED: unit — the hint owner is probed FIRST (probe order pinnable via fake listener/counter); a carrier outside the hint is still found (fallback, existing drift test stays green).
- [x] Step 2: Implement → green; `cargo test -p nodaric-data --lib` + workspace.
- [x] Step 3: Commit `perf(data): manifest probe owner hint`

### Task 8: `_replication` param migration

**Files:**
- Modify: `crates/nodaric-data/src/write.rs` (~line 677: unused `_replication` parameter)
- Test: compile + existing tests (no behaviour change)

**Interfaces:**
- Consumes: fix-wave concern 1 (API stability vs cleanliness).
- Produces: cleaned-up signature — pre-assumption: **remove the parameter** (internal crate, no external consumers), if recon finds no real caller; else pass it through with a test.

- [x] Step 1: Recon (grep callers) → decision in the report.
- [x] Step 2: Remove or pass through + `cargo test --workspace` green (behaviour unchanged — no new test needed for removal; if pass-through: factor-threading test).
- [x] Step 3: Commit `refactor(data): drop unused replication param` (or `refactor(data): thread replication param`)

### Task 9: LAN revalidation (SigV4 skew + key validation)

**Files:**
- Modify: `crates/nodaric-s3/src/sigv4.rs` (~line 145: no date freshness), `crates/nodaric-s3/src/users.rs` / config apply (access_key characters), `crates/nodaric-config/src/lib.rs` (S3User apply validation)
- Test: sigv4 unit (skew), s3-user/config unit, s3_clients.sh anchor

**Interfaces:**
- Consumes: Plan-3-T8 minors (no replay window; `/` footgun on access_keys).
- Produces: ±15-minute skew window for `x-amz-date` (outside → 403 `RequestTimeTooSkewed`); access_key character validation (alphanumeric) at create/apply; documented LAN-trust boundary stays.

- [x] Step 1: RED: unit — signature with date ±16 min → 403 RequestTimeTooSkewed; ±10 min → ok; **switch existing fixed-date vectors (20200101) to a dynamic date** (signature logic unchanged — test adaptation, no weakening, justify in the report); access_key with `/` → 400/apply-reject.
- [x] Step 2: Implement → `cargo test -p nodaric-s3` + `bash scripts/tests/s3_clients.sh` green (aws/rclone/s3fs use current time — unchanged) + workspace green.
- [x] Step 3: Commit `feat(s3): sigv4 skew window and key validation`

### Task 10: Docs + backlog pickup + final verification

**Files:**
- Modify: `docs/runbook-dev-cluster.md` (maintenance section: gc_health, ownership-GC behaviour, LAN limits), `docs/plan4-backlog.md` (all points checked off → pointer to this plan), `docs/plans/2026-12-05-…`/this plan (checkboxes)
- Modify: no code files

**Interfaces:**
- Consumes: Tasks 1-9.

- [x] Step 1: Runbook maintenance section + update the backlog file (each of the 9 points: done-pointer + one sentence what changed).
- [x] Step 2: Final verification: `cargo test --workspace --no-fail-fast` · `bash scripts/tests/cli_meta_roundtrip.sh` · `bash scripts/tests/s3_clients.sh` · `bash scripts/tests/restic_e2e.sh` · UI vitest · `grep -rn 'ß' crates/ ui/src scripts/ docs/runbook-dev-cluster.md docs/design.md` = 0 (plan/spec docs are out of scope — they quote the rule itself and would therefore never fail on it; note self-quotes in the report) · `cargo fmt --all -- --check`. *(The ß rule is retired since Plan 6; the historical command stands as recorded.)*
- [x] Step 3: All checkboxes of this plan ticked (only landed work); commit `docs(plan5): runbook, backlog done, final verification`.

---

## Completion criteria

Plan 5 counts as fulfilled when: `restic_e2e.sh` green ×2 (backup small+large, restore byte-identical, `restic check` ok, parallel-lock attempt documented), all 8 maintenance points' named tests green, all suites/anchors green, runbook current, backlog checked off.
