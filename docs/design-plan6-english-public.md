# Nodaric Plan 6: Simple English, Backlog, README, Public Preparation

- **Status:** Implemented (approved + landed; see `docs/plans/2026-12-07-english-public.md`)
- **Scope:** One plan. The operator wants to make the project public. Plan 6 does four things:
  (1) converts all project text to simple English, (2) works off the remaining backlog,
  (3) writes the README, (4) rewrites the git history so the work-email disappears.
- **Basis:** `docs/design.md` (system spec), `docs/plan4-backlog.md` (open candidates),
  Plans 1-5 (merged: PR #1-#5, main `3f180c4`).

## Intent

The operator will push this project to a new public repository. For that:

1. Everything a visitor reads must be in **simple English**: docs, code comments, test names,
   UI labels, CLI messages, and every commit message in the history (subjects AND bodies).
   German text must not appear in the public repo — including `git log`.
2. The open backlog (6 items) should be finished — they are stability and hygiene items
   from the Plan-4/Plan-5 reviews.
3. A **README** must exist (the repo has none).
4. The commit history must not contain the work email — in ANY form: not in commit
   metadata (author/committer fields) and not in file contents of ANY revision. This
   document never spells out the work email (spelling it would defeat the purpose);
   the rewrite task keeps its mailmap/replace expressions outside the repo.
   The operator will push the rewritten history to the new repository themselves.

## Goals

1. **One language: simple English.** Short sentences. No idioms. No German-English hybrids.
   The `ß` rule dies with the German docs (English has no ß).
2. **All 6 backlog items landed** (see section "Backlog").
3. **README** in simple English: what Nodaric is, features, quickstart, client compatibility,
   limits, license, doc map.
4. **Papers become BibTeX**: `docs/papers/*.pdf` leave the tree AND the history; a
   `docs/references.bib` keeps the two citations.
5. **History rewritten locally**: every commit's work-email metadata becomes
   `caraboides@googlemail.com` (the operator's personal address, already used in early
   history), and the work-email string is replaced in the content of EVERY blob of
   EVERY revision. Names stay. Commit content stays (except the email string), and
   German commit messages are translated to simple English (operator decision: "Alles"
   — everything, see section 5). Then verification proves the email is gone from
   metadata AND content, and no German remains in any commit message.
6. Chat and scratch ledgers stay German — they are not project text.

## Non-Goals

- No GitHub actions. Plan 6 never pushes, never changes the visibility of
  `caraboides/Nodaric`, never touches PR #1-#5. The operator pushes the rewritten history
  to a new repo themselves. The old repo (private) keeps the old history as an archive.
- No PR-ref leak handling: the operator decided to ignore it (the new repo starts clean).
- No new features beyond the 6 backlog items. No restic prune/forget. No part>16MiB model
  (dormant until a client needs it).
- No license change (MIT stays, `LICENSE` untouched).

## Anti-Goals

- Translation must not change behavior. After every translation batch: workspace green,
  all suites green. A renamed test that no longer runs is a defect.
- No coverage loss through renames: every German test name gets an English counterpart
  with the same assertions. Count before = count after.
- The history rewrite must not touch anything besides the email map, the work-email
  string inside blob contents, the papers paths, and German commit messages
  (subject/body translation). A rewrite that drops, reorders, or alters commits beyond
  those four is a defect.
- The public repo must not contain secrets: no tokens, no keys, no `.dev-cluster/` state.
  (Current state is clean; verification re-checks it.)

## Constraints

- `cargo test --workspace` green at every commit (baseline 400; translation batches must
  keep the count identical — renames, not removals).
- Bash suites (`cli_meta_roundtrip.sh`, `s3_clients.sh`, `restic_e2e.sh`) green after the
  batch that touches their asserted strings.
- Vitest (30) green after the UI batch; `tsc --noEmit` clean.
- Simple English in all new text; German only in scratch (ledger, briefs, reports — all
  gitignored or deleted at plan end).
- The operator's email for new commits: `caraboides@googlemail.com` (git config set).
- `git-filter-repo` for the rewrite (install via pip; no tags exist, remote has only main).

## Approach

**A) Translation first, backlog second, rewrite last** — operator decision.

- Batch 1-5 translate the repo into simple English while it is stable.
- The 6 backlog items are then written directly in English (no re-translation).
- README + references.bib come after the backlog.
- The history rewrite is the last step: it runs on the final tree, so it scrubs
  everything in one pass — old German commits (messages included), the new English
  commits, the email, and the papers.

Rejected: B (backlog first, translate once at the end — delays the public-readiness the
operator cares about) and C (translate per task — mixed-language review diffs).

## Design

### 1. English conversion (batches)

Scope = everything a visitor sees. Batches, each one task, each gated by workspace green:

- **Batch 1 — core crates**: `nodaric-core`, `nodaric-membership`, `nodaric-config`
  (comments + German test names + German error strings; error-string tests updated in sync).
- **Batch 2 — storage/raft**: `nodaric-raftbase`, `nodaric-store`, `nodaric-data`
  (comments, test names, `shortcut:` comments keep their marker but become English).
- **Batch 3 — meta + s3**: `nodaric-meta`, `nodaric-s3` (comments, test names; HTTP error
  message strings → English; S3 wire format/code names are already English per spec —
  untouched; UI-facing `{"error","code"}` messages → English, `code` values stay).
- **Batch 4 — node + UI**: `nodaric-node` (comments, CLI messages, test names),
  `ui/src/*` (labels, comments, test assertions on labels), `scripts/dev-cluster.sh`
  (summary lines), `scripts/tests/*.sh` (asserted strings + echo messages),
  `.gitignore` (+ `session.json`).
- **Batch 5 — docs**: all 14 docs (`design.md`, `design-plan2/3/4/5`, `plans/*`, runbook,
  backlog file, review, todo, `docs/spec/README.md`) → English; the house language rule
  inside `design.md` becomes "project text in simple English"; references to renamed tests
  updated to the new names; `docs/papers/*.pdf` references become `references.bib` keys.
  Known pre-existing wart: `docs/spec/README.md`'s document table links to files that do
  not exist — fix or drop the table while translating (builder's call).

Test-name mapping rules (builder fixes the table, examples): `gruen`→`green`,
`loescht`→`deletes`, `prueft`→`checks`, `erzeugt`→`creates`, `laeuft`→`runs`,
`_ueber`→`_over`, `_mit`→`_with`, `_auf`→`_on`. Assertions stay byte-identical in meaning;
only identifiers and asserted message strings change (message strings change in lockstep
with the code that produces them).

### 2. Backlog (6 items, in this order)

1. **Leader-timing flake class** — 4 named tests (`ui_deletes_e2e::full_chain_login_to_bucket_gone`,
   `bandwidth_cap_respected` premise, `learner_gc`, `two_nodes...`). Root-cause each
   (wait-window too short vs real race); fix = deterministic leader pin or convergence
   window where safe; never mask with retries that hide failures. Evidence: 3 consecutive
   full-workspace runs without solo-reruns for these four.
2. **Fence TOCTOU** — meta-API fence check happens before commit; a racing data-plane
   write can still be clobbered. Fix = conditional apply in the meta SM (apply rejects a
   write whose target row changed since the fence read — version/index check), closing the
   window without a second roundtrip. Design detail left to the builder; invariant:
   register rows can only be written by the data plane once the fence exists.
3. **LIST-cursor register naming** — `next_start_after` can name a register row. Fix:
   track the last UNFILTERED key for the cursor (the fence already knows which rows are
   register-shaped).
4. **Download buffering** — `S3Backend::get_object` returns `ObjectGet.bytes` (whole
   object in RAM). Fix: streaming contract (reader/callback), ripple through the node
   adapter + UI download path; large-object memory bounded by fragment size. Keep the
   all-r-ACK write path untouched (reads only).
5. **UI RAM growth** — rate-map per IP, abandoned sessions, job registry: eviction
   (TTL/LRU) with caps; no unbounded growth under a long-running node.
6. **FileBrowser stale-response guard** — request-sequence id (or AbortController) so a
   slow fetch from an old prefix cannot land under new breadcrumbs.

### 3. README (new, English)

Sections: what Nodaric is (P2P object storage, S3-compatible) · features (cluster,
shards, replication, admin UI, clients) · architecture in one short paragraph + crate
table · quickstart (toolchain, `scripts/dev-cluster.sh`, CLI examples) · client
compatibility (aws cli, rclone, restic backup/restore, s3fs — proven by suites) ·
testing (counts + suites) · limits (LAN trust, no TLS, single region) · license (MIT) ·
doc map. Simple English, ≤ ~150 lines.

### 4. Papers → BibTeX

- `git rm docs/papers/*.pdf` (tree) — the rewrite purges the paths from history.
- New `docs/references.bib` with both entries (XtreemOS D3.2.7 scalaris overlay
  maintenance 2009; ZIB paxos-commit-dht 2009). Builder reconstructs the entries from the
  docs that cite them + PDF metadata where readable; fields that cannot be verified stay
  out (no invented DOIs).
- Doc citations switch to `[@key]`-style or plain "(see references.bib)" in the
  translation batch.

### 5. History rewrite (last, local only)

- Tool: `git-filter-repo` (pip install). Runs on local `main` AFTER `feat/english-public`
  is merged into it (the handoff pushes that `main`).
- Identity: mailmap maps the work email → `caraboides@googlemail.com`;
  `Christian Hennig` name stays; author AND committer mapped.
- Content: `--replace-text` maps the work-email string → `<work-email>` in EVERY blob of
  EVERY revision. (Verified: the only blob carrying it today is the Plan-6 spec draft,
  which quotes it 4 times — this document is being fixed to never spell it out, and the
  replace step neutralizes the old draft blob in history.)
- Path purge: `docs/papers/` (all blobs gone from all trees).
- Messages: EVERY commit whose subject or body contains German is translated to simple
  English via a mapping table applied by the filter-repo message callback. Preliminary
  scans (umlauts/ß + German function words, two passes) found ~24 of 116 commits; the
  authoritative list comes from inspecting ALL messages during the task (116 messages is
  small enough to eyeball). Subjects and bodies only — names, dates, order, and the
  commit count stay untouched.
- The mailmap and replace-text expressions are generated during the task and live OUTSIDE
  the repo tree — they are never committed (committing them would reintroduce the email).
- Verification (evidence in the report):
  (a) `git log --all --format='%ae%n%ce'` → zero work-email hits;
  (b) blob scan over ALL revisions (`git log --all -S'<work-email literal>'` plus
  `git grep` over every revision) → zero hits;
  (c) `git log --all -- docs/papers` → empty;
  (d) `git rev-list --all --count` unchanged vs pre-rewrite (no commits lost/dropped);
  (e) workspace suite green post-rewrite;
  (f) German-marker scan over `git log --all --format='%B'` (umlauts/ß + function-word
      list + manual review of the translated set) → zero hits.
- NO push. The rewritten `main` stays local; the operator pushes it to their new repo.

### 6. Publish handoff (documentation only)

The plan ends with a short handoff note (in the runbook or a `docs/publishing.md`):
how to create the new repo, push the rewritten `main`, what to verify (no email in
`git log`, no PDFs, license present), and that the old repo stays private as archive.

## What the builder decides

- The exact test-name mapping table and batch splits (crate groups are fixed, file lists
  inside a batch are the builder's).
- The flake root-cause fixes (item 1) and the conditional-apply mechanism (item 2).
- BibTeX entry fields that cannot be verified (omit, never invent).
- README section order within the constraints above.

## Decisions (2026-12-07)

**Operator:** everything to simple English · approach A (translation first) · gmail email
for new commits and as rewrite target · PR-ref leak ignored (operator pushes to a new
repo themselves) · papers replaced by BibTeX references · **German commit messages:
translate ALL of them in the rewrite ("Alles" — German for "everything")** · **work email gone from the repo in
ANY form — metadata AND file contents ("nicht mehr im repo" — German for "no longer in the repo")**.

**My calls (correctable):** email scrub covers blob contents, not just metadata (read
from "nicht mehr im repo") · mailmap/replace expressions live outside the repo, never
committed · authoritative German-message list comes from inspecting all 116 messages
during the rewrite task (preliminary scans: ~24) · batch order (core→storage→meta/s3→
node/UI→docs) · test-name mapping rules · backlog order (flakes first = verification
speed for everything after) · README outline · handoff note as `docs/publishing.md` ·
`session.json` into `.gitignore` · rewrite runs on local `main` after merging the
feature branch (the handoff pushes that `main`).