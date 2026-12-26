# Nodaric Plan 5: restic Backup/Restore + Maintenance Backlog

- **Status:** Implemented (approved + landed; see `docs/plans/2026-12-07-restic-maintenance.md`)
- **Scope:** one plan with two blocks: (A) restic compatibility driven by acceptance, (B) the 8 maintenance points from the Plan-3 backlog
- **Basis:** `docs/plan4-backlog.md` (collection point), `docs/design.md`, merged state main (Plan 3 = `2cdf654`), Plan-3 ledger findings
- **Order:** Plan 5 starts after the merge of Plan 4 (avoid code conflicts; branch `feat/restic-maintenance` from main after the Plan-4 merge)

## Purpose

Two things the operator demanded:

1. **restic works as a backup client** against the dev cluster: `backup` AND `restore` for
   two data classes (operator decision): **personal data/home dirs** (many small files)
   and **images/dumps** (large files, multipart-critical).
2. **The Plan-3 maintenance backlog is worked off** (8 points, ledgered in Plan-3 reviews):
   keyspace separation, ownership-aware GC, GC freezer escalation, session-lock eviction,
   manifest probe optimization, `_replication` param migration, reserve_port harness hardening,
   LAN revalidation.

## Goals

1. **Acceptance-driven (operator decision A):** `scripts/tests/restic_e2e.sh` with real restic
   (apt 0.18.1) is the first task step; the first run produces the error list (gold list like
   Plan 3 Task 13), then a fix loop until green. No speculative pre-fixing.
2. Fixtures (my defaults, correctable): home-dir tree with ~50,000 small files (~4 KiB,
   total ~200 MiB) + one 300-MiB file as a "dump". Runtime budget < ~10 min.
3. Verification: `restic restore` into a temp directory + byte comparison (checksums/diff) +
   `restic check` as integrity proof (my call: check is a verification tool, no
   product feature — prune/forget stay non-goals).
4. The 8 maintenance points each as their own task with own test + review; no point may break
   Plan-3 invariants (H1: GC is the single chunk deleter; G1; all-r ACK).
5. Runbook section restic + update of the backlog file (checked off).

## Non-goals

- restic `prune`/`forget`/`unlock`/lifecycle as product feature (check only as verification).
- Performance tuning beyond the fixture budgets (restic --limit-upload etc. are client matters).
- New clients (aws/rclone/s3fs are accepted); no S3 features beyond restic needs.
- Versioning, object lock, bucket policies (non-goals from design.md).

## Anti-goals

- The acceptance suite must not be whitewashed by client flags/fixtures; workarounds only
  if technically unavoidable AND documented in the runbook (Plan-3-Task-13 discipline).
- Maintenance points must not weaken existing tests (reserve_port hardening makes tests
  more stable, never looser).
- GC/ownership changes must not open data-loss paths (reference scan stays mandatory).

## Constraints

- `cargo test --workspace` stays green; both bash suites from Plan 3 (`cli_meta_roundtrip.sh`,
  `s3_clients.sh`) stay green (regression anchors).
- German + Swiss (no ß); English identifiers. *(House language rule at the time of this spec; since Plan 6 all project text is simple English.)*
- restic prerequisite: apt package 0.18.1 (installed on the dev machine); the script checks
  `command -v restic` with a clear error message instead of a silent skip.
- G1/patterns from Plan 3/4 still apply; new routes (if needed) auth-before-handler.
- **Rebase note (builder check):** Plan 4 (branch feat/admin-ui) is merged at Plan-5 start,
  BUT: if items 1 (keyspace separation) and 3 (ownership GC/status) are touched by Plan-4 changes in
  the status endpoint or in the meta API, re-check against the code on rebase —
  Plan-5 changes stay additive (no rebuilds of Plan-4 contracts).

## Approaches

### A) Acceptance-driven — chosen (operator decision)

Real restic first, the error list drives fixes. Rationale: all known "gaps" are only confirmed or
refuted in a real run — e.g. restic/AWS SDK picks part sizes by its own
heuristic; whether `PART_MAX_SIZE = 16 MiB` (`nodaric-data/src/multipart.rs:10`) is hit at all is
only empirical knowledge. The pattern worked in Plan 3 Task 13 (11 real client errors).

### B) Audit-driven — rejected

Static comparison S3 surface ↔ restic expectations, speculative fixing, acceptance at the end.
Risk: wrong targets (part-size rebuild without proof) + later large fix loop.

## Design: Block A — restic acceptance

### Script `scripts/tests/restic_e2e.sh`

1. Start dev cluster fresh (`scripts/dev-cluster.sh`), create bucket via `nodaric bucket create`.
2. Fixture generation: `mktemp` tree; 50,000 × 4-KiB files (pseudo-random data, deterministic
   per seed for reproducibility) + 300-MiB file (from /dev/urandom or seeded).
3. restic repo: `restic init` against an `s3:s3.amazonaws.com`-style endpoint… concretely:
   `RESTIC_REPOSITORY=s3:http://127.0.0.1:9001/` + `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`
   (from `nodaric s3-user create`) + `AWS_SANITY=0`/`--no-cache` details — details in the task.
4. `restic backup` twice (home-dir fixture, dump file) → `restic snapshots` → `restic restore`
   into temp directory → byte comparison (sha256 list) → `restic check`.
5. Cleanup trap like house style; bounded polls; log dump on timeout.

### Expected gap classes (from recon — confirmed/refuted in the first run)

1. **Part size:** `PART_MAX_SIZE = 16 MiB` vs. restic/SDK part choice for the 300-MiB file.
   Fix direction (if confirmed): part = logical unit, fragment = 16-MiB storage unit;
   UploadPart fragments internally (session row: part → fragment hashes), manifest/complete
   stay fragment-based. Alternative (reject if possible): increase fragment size —
   breaks Plan-3 storage invariants.
2. **Checksums/trailers:** aws-chunked decoder discards `x-amz-checksum-*` trailers (trust model);
   restic/SDK might send header combinations we reject hard instead of tolerating.
3. **List consistency under parallelism:** restic lists a lot (repo scan, snapshots);
   `list_objects_v2` over `merged_prefix_scan` — follower path/forwarding for lists was built in
   Plan 3 only for GET/HEAD/session reads; verify list consistency + forwarding.
4. **Lock files:** restic locks via object operations (write-unlock-check-read); our
   linearizable register path should hold — but LIST is not snapshot-consistent across shards
   (Plan-2 docs); check the lock flow empirically.
5. **ETag handling:** `md5-N` with/without quotes in complete responses vs. SDK expectation.
6. **GetBucketLocation/HeadBucket** already exist (Plan 3) — verification only.

### Fix discipline

Every gap found → product fix in `nodaric-s3`/`nodaric-data`/`nodaric-node` WITH test
(unit where possible, e2e where the gap only appears over HTTP). No assertion weakening, no
client flags as workaround (unless documented unavoidable). Suite must run green 2×.

## Design: Block B — the 8 maintenance points (each one task, ordered by risk)

1. **Keyspace separation `/v1/meta` ↔ object register** (Plan-3-S2 finding: meta tampering can
   clone register rows → GC-relevant states). Direction: lock the object-register key space
   (`bucket\0…`) for the public `/v1/meta` API (analogue to the `!uploads` lock) OR
   separate tables; spec decision in the task brief after recon.
2. **Ownership-aware GC** (class 4: chunks/rows of removed nodes stay in living groups
   as harmless redundancy until unreferenced). Direction: GC knows manifest owner sets and
   reclaims non-owner copies after grace; reference scan stays first priority (H1).
3. **GC freezer escalation** (manifest permanently lost on all nodes → warn loop every 10 s,
   no alert). Direction: counter in GC status + status-endpoint field + runbook watch entry
   (no alerting system in Plan 5).
4. **Session-lock eviction** (S3 multipart session mutex map without eviction, `shortcut:` comment
   in http.rs; bounded by the sweeper, but TTL/refcount cleaner). Direction: eviction at
   session end (complete/abort/sweep) + idle TTL.
5. **Manifest probe optimization** (read path probes all members sequentially; owner-hint fast path
   first, then all nodes — fix-wave concern 2). Direction (builder-check finding, my call):
   `ObjectRegister` carries NO manifest owners — a "recorded owner" does not exist in the read path.
   So: **ring-recomputed `place(manifest_chunk_key)` as a non-authoritative hint** (first attempt),
   the existing all-node probe stays the drift-tolerant fallback. Variant (a) "persist owners in
   the register row" is rejected: register-format change breaks the Plan-3 invariant
   (small register values, E11) and collides with the rebuild-V2/prev chain.
6. **`_replication` param migration** (unused parameter in get_object after the fix wave;
   API stability vs. cleanliness). Direction: remove the param or use it (pass the bucket factor
   through where the signature expects it) — recon in the task.
7. **reserve_port harness hardening** (AddrInUse flake class in `tests/support/mod.rs`: bind-read-drop
   TOCTOU). Direction: hold the port until spawn OR boot retry with backoff; all existing e2e
   stay content-wise unchanged (only more stable).
8. **LAN revalidation** (SigV4 without replay window; access_key `/` footgun makes the key never
   authenticatable). Direction: ±15-minute skew window for x-amz-date + key character validation
   (alphanumeric) at create/apply; documented LAN-trust boundary stays.

Each task: RED test first where a test pins the change (states/flakes/numbers), otherwise
unit evidence + workspace green. No point mixes with block A except via rebase.

## Acceptance chain (whole plan)

1. `scripts/tests/restic_e2e.sh` green ×2 (backup small+large, restore byte-identical, `restic check` ok).
2. All 8 maintenance points: named tests green.
3. `cargo test --workspace --no-fail-fast` green; `cli_meta_roundtrip.sh` + `s3_clients.sh` green.
4. Runbook: restic section (repo setup, fixture hints, gap explanations if workarounds) +
   backlog file checked off.
5. Vitest unchanged green (UI from Plan 4 untouched).

## What stays up to the builder

- Fixture generation details (seed strategy, file-name schema).
- Whether `restic check` is part of the suite or a manual runbook step (proposal: suite).
- Ordering of the maintenance points among themselves (direction above = risk, details in the plan).
- Concrete lock verification (restic `--no-lock`? no — the lock is core to backup; verification
   via parallel-backup attempt in the task).

## Decisions (as of 2026-12-07)

**Operator-decided:** Plan 5 = restic (backup+restore; images/dumps + home dirs) + all 8
maintenance points in one plan · approach A (acceptance-driven) · Plan 4 first, Plan 5 after.

**My calls (correctable):** `restic check` as verification (no product feature) ·
fixture defaults (50k×4KiB + 300 MiB, budget ~10 min) · part-fix direction "part = logical,
fragment = storage" if the gap is confirmed · maintenance ordering by risk ·
**item 5 = variant (b)** (builder-check finding: `ObjectRegister` carries no manifest owners;
ring-recomputed hint as first attempt instead of register-format change — (a) would break the
Plan-3 register invariant) · rebase note for items 1/3 (Plan 4 stays additively respected).

**Result (2026-12-07, Task 10):** all calls as implemented — `restic check` in the suite ·
fixture defaults seeded (50,000 × 4 KiB + 300-MiB dump) · maintenance ordering as ordered ·
item 5 = variant (b) landed. The part-fix direction was NOT needed: Gap 2
(`PART_MAX_SIZE` 16 MiB vs. restic part choice) is refuted in the first run (task-1-report §Gap 2) —
`PART_MAX_SIZE`/`FRAGMENT_SIZE` untouched.
