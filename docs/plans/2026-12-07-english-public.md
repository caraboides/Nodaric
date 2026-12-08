# Nodaric Plan 6: Simple English, Backlog, README, Public Preparation — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the project public-ready: every project text in simple English (docs, comments, test names, UI/CLI messages, AND all German commit messages), the 6 backlog items landed, a README written, papers replaced by BibTeX, and the git history rewritten locally so the work email is gone from every form.

**Architecture:** Approach A (operator decision): translation first in 5 crate-group batches while the tree is stable; then the 6 backlog items written directly in English; then README + papers removal + handoff doc; the history rewrite (git-filter-repo: mailmap + blob replace-text + papers path purge + message translation) runs LAST on local `main` after the feature branch is merged. No GitHub actions — the operator pushes the rewritten `main` to their new repo.

**Tech Stack:** Rust (stable via rust-toolchain.toml), React+CoreUI+Vite+vitest (ui/), bash suites, git-filter-repo (pip), Python 3 (pip tooling only).

**Spec:** `docs/design-plan6-english-public.md` (approved by operator 2026-12-07; decisions section records both operator answers and the builder's calls).

## Global Constraints

- `cargo test --workspace` green at EVERY commit (translation baseline: exactly 400 — renames, not removals; count before = count after per batch).
- Bash suites (`cli_meta_roundtrip.sh`, `s3_clients.sh`, `restic_e2e.sh`) and vitest (30) + `tsc --noEmit` green after the batch that touches their asserted strings; if a translated string is asserted in a suite, the assertion updates IN THE SAME COMMIT (grep-audit before translating).
- Simple English in all new project text; German only in scratch (ledgers, briefs, reports — gitignored or deleted at plan end).
- Operator email for new commits: `caraboides@googlemail.com` (git config already set). The work email never appears in any committed file — the spec, briefs, reports, mailmap and replace-text expressions all live OUTSIDE the repo tree or avoid the literal.
- The history rewrite touches ONLY: the email map, the work-email string inside blob contents, the papers paths, and German commit messages. Drops/reorders/other alterations = defect.
- MIT license untouched; author names untouched; commit count untouched by the rewrite.
- No GitHub actions (no push, no visibility change, no PR contact) — the operator pushes the rewritten `main` themselves.
- No new features beyond the 6 backlog items; no restic prune/forget; no part>16MiB model.

## Review Focus

1. **Renamed tests that no longer run** (name mismatch between definition and runner, or a test silently dropped): pinned by the count-identical gate in every translation batch (T1–T5: exactly 400 after each batch) + suite runs per batch.
2. **Translated strings break asserted outputs** (bash suites grep German messages; vitest asserts labels): pinned by the grep-audit step in T1–T4 and by running the affected suites in the same batch.
3. **The rewrite drops, reorders, or alters commits** beyond the four allowed touches: pinned by T14 verification (d) rev-list count + (e) suite green + per-commit diff of the mapping table application.
4. **The email leaks through an overlooked path** (expressions file committed; spec/briefs quoting it; blobs outside docs/): pinned by T14 verification (a) metadata scan + (b) blob scan over ALL revisions; expressions files live outside the tree by constraint.
5. **A German commit message survives** (missed in the mapping table — umlaut-less German like "Plan 2: Metadata-Ebene ... Persistenz"): pinned by T14 verification (f): German-marker scan over `git log --all --format='%B'` (umlauts/ß + function-word list + manual review of the translated set).

---

### Task 1: Translation Batch 1 — core crates

**Files:**
- Modify: `crates/nodaric-core/src/**` + `tests/**`, `crates/nodaric-membership/src/**` + `tests/**`, `crates/nodaric-config/src/**` + `tests/**` (comments, German test names, German error strings + their asserting tests; integration tests under tests/ are visitor-visible and IN SCOPE per spec)

**Interfaces:**
- Consumes: spec §1 mapping rules (`gruen`→`green`, `loescht`→`deletes`, `prueft`→`checks`, `erzeugt`→`creates`, `laeuft`→`runs`, `_ueber`→`_over`, `_mit`→`_with`, `_auf`→`_on`).
- Produces: the English error strings and test names that Tasks 2–14 reference; the batch pattern (audit → translate → gate → commit) that Tasks 2–5 repeat.

- [ ] Step 1: Build the test-name mapping table for these three crates (every German `fn` name → English; count must stay identical). Grep-audit: which of the crate's German error strings are asserted in tests, scripts (`scripts/tests/*.sh`, `scripts/dev-cluster.sh`) or ui code — list them; each gets its assertion updated in the same commit later in this task.
- [ ] Step 2: Translate comments + strings; rename tests per the table; sync every asserted string in the same commit.
- [ ] Step 3: `cargo test -p nodaric-core -p nodaric-membership -p nodaric-config` green; `cargo test --workspace --no-fail-fast` → EXACTLY 400 passed / 0 failed.
- [ ] Step 4: Commit `chore(i18n): translate core crates to simple English`

### Task 2: Translation Batch 2 — storage/raft crates

**Files:**
- Modify: `crates/nodaric-raftbase/src/**` + `tests/**`, `crates/nodaric-store/src/**` + `tests/**`, `crates/nodaric-data/src/**` + `tests/**` (comments, test names, `shortcut:` comments keep the marker but become English)

**Interfaces:**
- Consumes: Task 1's batch pattern + mapping table conventions.
- Produces: English test names referenced by Tasks 6 (flake evidence names tests across suites) and 9–11 (backlog tests in data/node).

- [ ] Step 1: Mapping table + grep-audit (as Task 1 Step 1).
- [ ] Step 2: Translate + rename + sync.
- [ ] Step 3: `cargo test -p nodaric-raftbase -p nodaric-store -p nodaric-data` green; workspace EXACTLY 400/0.
- [ ] Step 4: Commit `chore(i18n): translate storage/raft crates to simple English`

### Task 3: Translation Batch 3 — meta + s3

**Files:**
- Modify: `crates/nodaric-meta/src/**` + `tests/**`, `crates/nodaric-s3/src/**` + `tests/**` (comments, test names; UI-facing `{"error","code"}` message strings → English, `code` VALUES stay; S3 wire format/code names are already English per spec — untouched)

**Interfaces:**
- Consumes: Tasks 1–2 pattern.
- Produces: English error-message strings + test names for Tasks 7–10 (fence, cursor, buffering, RAM eviction all live in these crates).

- [ ] Step 1: Mapping table + grep-audit — critical here: `s3_clients.sh` asserts on message strings (e.g. the alphanumerisch-anchor from Plan 5 Task 9) and vitest asserts UI error texts; list every cross-surface assertion.
- [ ] Step 2: Translate + rename + sync (including the asserting script/ui lines in the same commit where the string crosses the batch boundary — coordinate with Task 4's script pass if an assertion lives there: update BOTH in this commit).
- [ ] Step 3: `cargo test -p nodaric-meta -p nodaric-s3` green; workspace EXACTLY 400/0; `bash scripts/tests/s3_clients.sh` green if any asserted string was touched (otherwise defer to Task 4's full gate).
- [ ] Step 4: Commit `chore(i18n): translate meta/s3 crates to simple English`

### Task 4: Translation Batch 4 — node + UI + scripts

**Files:**
- Modify: `crates/nodaric-node/src/**` + `tests/**` (comments, CLI messages, test names), `ui/src/**` (labels, comments, test assertions on labels), `scripts/dev-cluster.sh` (summary lines), `scripts/tests/*.sh` (asserted strings + echo messages), `.gitignore` (+ `session.json`)

**Interfaces:**
- Consumes: Tasks 1–3 (string inventories).
- Produces: fully English runtime surface; the green-suite baseline (400 + all bash + vitest 30) that Tasks 6–13 build on.

- [ ] Step 1: Mapping table + grep-audit across ALL surfaces: CLI messages asserted in tests? dev-cluster summary lines parsed by any script/test? UI labels asserted in vitest? bash-suite greps on German output?
- [ ] Step 2: Translate node comments/CLI messages/test names; UI labels + comments + vitest assertions; script summaries + echoed messages + asserted strings; add `session.json` to `.gitignore`.
- [ ] Step 3: FULL GATE: workspace EXACTLY 400/0 · `cargo test -p nodaric-node` · `npx vitest run` (30) · `npx tsc --noEmit` · ALL THREE bash suites green.
- [ ] Step 4: Commit `chore(i18n): translate node, UI and scripts to simple English`

### Task 5: Translation Batch 5 — docs + references.bib

**Files:**
- Modify: every doc: `docs/design.md`, `docs/design-plan2-metadata.md`, `docs/design-plan3-object-s3-rebuild.md`, `docs/design-plan4-admin-ui.md`, `docs/design-plan5-restic-maintenance.md`, `docs/design-plan6-english-public.md` (already English — proofread only), `docs/plans/*` (all 5 plan docs incl. Plan 6's own), `docs/runbook-dev-cluster.md`, `docs/plan4-backlog.md`, `docs/review-2026-12-01.md`, `docs/todo.md`, `docs/spec/README.md`
- Create: `docs/references.bib` (the two entries: XtreemOS D3.2.7 scalaris overlay maintenance 2009; ZIB paxos-commit-dht 2009 — fields only as verifiable, never invent DOIs)

**Interfaces:**
- Consumes: Tasks 1–4 renamed test names (docs reference them) + the English string inventory.
- Produces: fully English docs; `references.bib` keys that Task 12's dangling-reference check uses.

- [ ] Step 1: Enumerate the exact doc file list (the 14+ from spec §1; include this plan's own doc — it is already English, proofread only).
- [ ] Step 2: Translate all docs to simple English; the house language rule inside `design.md` becomes "project text in simple English" (the ß rule dies with the German docs); update every reference to renamed tests to the new names; `docs/papers/*.pdf` references become `references.bib` keys (the PDFs still exist in the tree until Task 12 removes them — citations switch now, files vanish later).
- [ ] Step 3: Fix or drop `docs/spec/README.md`'s broken document table (pre-existing wart; builder's call).
- [ ] Step 4: `docs/` contains zero German prose (grep for umlauts/ß + German function words; the Plan-6 spec itself stays English); workspace still 400/0 (docs-only task — run once).
- [ ] Step 5: Commit `chore(i18n): translate docs and add references.bib`

### Task 6: Backlog — leader-timing flake class

**Files:**
- Modify: `crates/nodaric-node/tests/ui_deletes_e2e.rs` (full_chain_login_to_bucket_gone), `crates/nodaric-node/tests/rebuild_e2e.rs` (bandwidth_cap_respected premise), `crates/nodaric-meta` learner_gc test (group_gc), `crates/nodaric-node/tests/failure.rs` (two_nodes...)

**Interfaces:**
- Consumes: Task 4's green-suite baseline.
- Produces: a stable suite surface for Tasks 7–14 (their verification runs depend on it).

- [ ] Step 1: Root-cause each of the 4 named tests (read the failure mode: wait-window too short vs real race; the Plan-5 evidence: all solo-green under parallel load).
- [ ] Step 2: Fix = deterministic leader pin or convergence window where safe; NEVER mask with retries that hide failures (house rule from Plan 5).
- [ ] Step 3: Evidence: 3 consecutive FULL `cargo test --workspace --no-fail-fast` runs with ZERO solo-reruns needed for these four (record the runs in the report).
- [ ] Step 4: Commit `test(harness): harden leader-timing flake class`

### Task 7: Backlog — fence TOCTOU (conditional apply)

**Files:**
- Modify: `crates/nodaric-meta/src/api.rs` (fence), `crates/nodaric-meta/src/sm.rs` (conditional apply mechanism — builder's design detail; invariant: register rows can only be written by the data plane once the fence exists)

**Interfaces:**
- Consumes: Task 5's English strings; Task 3's translated fence code.
- Produces: closed TOCTOU window (Plan-5 backlog item 1) — register rows can no longer be clobbered by a racing meta write.

- [ ] Step 1: RED test — a racing meta-PUT against a data-plane write on the same key must NOT clobber the fresh register row (simulate the race window deterministically, e.g. fence-read → interleaved data write → meta-commit attempt).
- [ ] Step 2: Implement conditional apply (reject a write whose target row changed since the fence read — version/index check); design detail is the builder's (spec leaves it open); keep the LAN-trust fence semantics unchanged.
- [ ] Step 3: Test green; workspace 400+new/0; `bash scripts/tests/cli_meta_roundtrip.sh` green (meta API anchor).
- [ ] Step 4: Commit `feat(meta): conditional apply closes fence TOCTOU window`

### Task 8: Backlog — LIST-cursor register naming

**Files:**
- Modify: `crates/nodaric-meta/src/api.rs` (list_h cursor: track the last UNFILTERED key for `next_start_after`)

**Interfaces:**
- Consumes: Task 7 (same file); Task 5 (English strings).
- Produces: `/v1/meta/list` cursor that can never name a register row (Plan-5 backlog item 2).

- [ ] Step 1: RED test — a list where register rows dominate a truncated scan: `next_start_after` must NOT be a register row's path (the fence already knows which rows are register-shaped).
- [ ] Step 2: Implement last-unfiltered-key tracking; existing LIST tests (delimiter/cursor/pagination from Plan 2/3) stay green UNCHANGED in assertions.
- [ ] Step 3: Test green; workspace 400+new/0.
- [ ] Step 4: Commit `fix(meta): list cursor never names register rows`

### Task 9: Backlog — download buffering (streaming contract)

**Files:**
- Modify: `crates/nodaric-s3/src/**` (`S3Backend` trait: `ObjectGet.bytes` → streaming contract; objects.rs download handler), `crates/nodaric-node/src/http.rs` (adapter), `ui/src/FileBrowser.tsx` (download path — blob still fine for browser, but the NODE side must not hold whole objects)

**Interfaces:**
- Consumes: Task 3 (s3 crate English); Task 4 (node adapter).
- Produces: large-object download memory bounded by fragment size (Plan-5 backlog item 2); write path (all-r-ACK) UNTOUCHED — reads only.

- [ ] Step 1: RED test/unit — download of a multi-fragment object streams (assert the contract: no whole-object allocation in the node adapter; the e2e download stays byte-identical — md5 anchor from s3_clients).
- [ ] Step 2: Implement the streaming trait + adapter + handler; keep S3 wire behavior identical (Range support stays; 206/200 semantics unchanged).
- [ ] Step 3: `cargo test -p nodaric-s3 -p nodaric-node` green; workspace 400+new/0; `bash scripts/tests/s3_clients.sh` green (download anchors).
- [ ] Step 4: Commit `feat(s3): streaming download contract (bounded memory)`

### Task 10: Backlog — UI RAM growth (eviction)

**Files:**
- Modify: `crates/nodaric-node/src/http.rs` (rate-map per IP, abandoned sessions, job registry — eviction with TTL/LRU + caps)

**Interfaces:**
- Consumes: Task 4 (node English); Plan-4's session/job structures.
- Produces: no unbounded growth under a long-running node (Plan-5 backlog item 1).

- [ ] Step 1: RED tests — rate-map entries evicted after TTL (test seam); abandoned sessions swept; job registry evicts finished jobs after TTL with caps (a long-running node stays bounded — assert map sizes under a seam-driven clock).
- [ ] Step 2: Implement eviction + caps; eviction must not evict a job/view in active use (finished-jobs TTL only); rate-limit semantics unchanged (Plan-4: 10 fails/60 s → 429).
- [ ] Step 3: Tests green; `cargo test -p nodaric-node --test ui_auth_e2e` green (rate-limit e2e unchanged in strength); workspace 400+new/0.
- [ ] Step 4: Commit `feat(node): evict ui rate-map, sessions and job registry`

### Task 11: Backlog — FileBrowser stale-response guard

**Files:**
- Modify: `ui/src/FileBrowser.tsx` (request-sequence id or AbortController), `ui/src/FileBrowser.test.tsx`

**Interfaces:**
- Consumes: Task 4 (UI English); Task 9 (download path — same file).
- Produces: a slow fetch from an old prefix can never land under new breadcrumbs (Plan-4 residual).

- [ ] Step 1: RED vitest test — deferred mock fetch for prefix A, prefix switch to B, fetch A settles late: entries must NOT render under B's breadcrumbs (sequence-id drop).
- [ ] Step 2: Implement the guard (request-sequence id or AbortController — builder's choice); existing listing tests stay green.
- [ ] Step 3: `npx vitest run` green (30+new); `npx tsc --noEmit` clean.
- [ ] Step 4: Commit `fix(ui): guard FileBrowser against stale responses`

### Task 12: README + papers removal

**Files:**
- Create: `README.md` (repo root)
- Delete: `docs/papers/*.pdf` (git rm — the HISTORY purge happens in Task 14)
- Verify: `docs/references.bib` (from Task 5) — all citations resolve, no dangling PDF-path references remain

**Interfaces:**
- Consumes: Task 5 (translated docs + bib); everything before it (README describes the final state).
- Produces: the public-facing entry point; the tree free of third-party PDFs (copyright).

- [ ] Step 1: README (simple English, ≤ ~150 lines): what Nodaric is (P2P object storage, S3-compatible) · features · architecture one paragraph + crate table · quickstart (toolchain, `scripts/dev-cluster.sh`, CLI examples) · client compatibility (aws cli, rclone, restic backup/restore, s3fs — proven by suites) · testing (counts + suites) · limits (LAN trust, no TLS, single region) · license (MIT) · doc map.
- [ ] Step 2: `git rm docs/papers/*.pdf`; grep the docs for remaining PDF-path references → all point to `references.bib` keys now.
- [ ] Step 3: Mark the 6 backlog items DONE in `docs/plan4-backlog.md` with task/commit pointers (house pattern from Plan 5's Task 10) — the items are done by Tasks 6–11; the file must not still list them as open.
- [ ] Step 4: Verify: no dangling references (`grep -rn "papers/" docs/` → only historical plan-doc mentions in past tense, acceptable); workspace 400+new/0 (docs-only task — run once); README renders (markdown sanity).
- [ ] Step 5: Commit `docs: README and papers removal (BibTeX references)`

### Task 13: Publish handoff

**Files:**
- Create: `docs/publishing.md` (simple English)

**Interfaces:**
- Consumes: Tasks 1–12 (describes the finished state); feeds Task 14 (the rewrite target).
- Produces: the operator's instructions for the new-repo push.

- [ ] Step 1: Write `docs/publishing.md`: how to create the new repo (empty, no README init), add it as a remote, push the rewritten `main`, what to verify (no work email in `git log --all --format='%ae %ce'`, no blobs via `git log --all -S'<work-email literal>'`, no PDFs in any tree, license present), and that the old repo stays private as archive. The work-email literal stays OUT of this file (placeholder `<work-email>` — the expressions file for the rewrite lives outside the repo and holds the literal).
- [ ] Step 2: Commit `docs: publishing handoff`

### Task 14: Merge to main + history rewrite + verification

**Files:**
- Modify: git history (local `main` only — NO push)
- Outside the repo: mailmap + replace-text expressions + message-translation mapping (never committed; e.g. `~/.config/nodaric-rewrite/`)

**Interfaces:**
- Consumes: Tasks 1–13 (the final tree + the final message set).
- Produces: the rewritten local `main` the operator pushes to their new repo.

- [ ] Step 1: Merge `feat/english-public` into local `main` (fast-forward; main is the ancestor), then delete the feature branch (a stale branch ref would keep pre-rewrite history alive). Pre-rewrite hygiene: `git stash list` must be EMPTY (drop anything left from task comparisons — stash refs carry old messages and blobs into `git log --all`).
- [ ] Step 2: Install `git-filter-repo` (pip). Inspect ALL commit messages (116 — small enough to eyeball); build the German→English mapping table for every commit with German subject/body (preliminary scans: ~24; umlaut-less German like "Plan 2: Metadata-Ebene ... Persistenz" COUNTS — the authoritative list comes from this inspection, not from a grep).
- [ ] Step 3: Generate mailmap (work email → `caraboides@googlemail.com`, author+committer), replace-text expression (work-email literal → `<work-email>`, blobs), papers path purge, and the message-callback mapping — ALL outside the repo tree.
- [ ] Step 4: Run filter-repo on `main` (mailmap + replace-text + `--path docs/papers --invert-paths` + message callback).
- [ ] Step 5: Ref hygiene BEFORE verification: filter-repo removes the `origin` remote by default — verify `git remote -v` and `git for-each-ref` show NO remote-tracking refs (the stale `origin/main` points at pre-rewrite history and would poison every `git log --all` scan; remove it if any survived). Then expire reflogs + prune (`git reflog expire --expire=now --all && git gc --prune=now`) so no old objects linger locally.
- [ ] Step 6: Verification (evidence in the report, per spec §5): (a) `git log --all --format='%ae%n%ce'` → zero work-email hits; (b) blob scan over ALL revisions (`git log --all -S'<literal>'` + git grep per revision) → zero; (c) `git log --all -- docs/papers` → empty; (d) `git rev-list --all --count` unchanged vs pre-rewrite; (e) `cargo test --workspace --no-fail-fast` green; (f) German-marker scan over `git log --all --format='%B'` (umlauts/ß + function words + manual review of the translated set) → zero.
- [ ] Step 7: NO push. Report the rewritten `main` hash + the handoff pointer (`docs/publishing.md`). Final commit on the branch if the report/notes need one; the rewrite itself IS the change.

---

## Completion criteria

Plan 6 counts as fulfilled when: `grep -rn '[äöüß]' crates/ ui/src scripts/ docs/ README.md` → 0 (text files), workspace 400+new/0, all three bash suites + vitest green, README + references.bib + publishing.md exist, no PDFs in the tree, and Task-14 verification (a)–(f) is fully evidenced in the report. The push into the new repo is the operator action from `docs/publishing.md`.