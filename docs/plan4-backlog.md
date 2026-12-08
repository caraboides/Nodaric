# Plan 4 — Backlog (collection, before brainstorming)

As of: 2026-12-07. This file holds what was ledgered out of Plan 3 and later demanded by
the operator, until the Plan-4 brainstorming turns it into a spec.

**Update 2026-12-06:** The UI write-surface requirement is transferred and implemented
in Plan 4 — Spec: `docs/design-plan4-admin-ui.md`, Plan: `docs/plans/2026-12-06-admin-ui.md`
(branch feat/admin-ui; landed: admin login with token CLI, bucket management, file browser
with upload/download/delete and recursive delete jobs — see runbook section «Admin UI»).
The remaining backlog (points 1–9: restic + 8 maintenance points) becomes **Plan 5**; operator
requirement on restic scope: **backup and restore** both in scope. This file stays the
collection point until Plan 5 has a spec.

**Update 2026-12-07:** Plan 5 has landed (Spec: `docs/design-plan5-restic-maintenance.md`,
Plan: `docs/plans/2026-12-07-restic-maintenance.md`; branch feat/restic-maintenance) — points 1–9
below are done (pointer per point). This file stays the collection point for the open
candidates (Plan-6 section below).

**Update 2026-12-08:** Plan 6 has landed (Plan: `docs/plans/2026-12-07-english-public.md`;
branch feat/english-public) — all six remaining candidates below are done (pointer per
point, Tasks 6–11). No open candidates remain in this file.

## From the Plan-4 backlog (deferred minors + explicit deferrals)

1. **restic compatibility** — explicitly deferred from Plan 3 (operator decision); anti-goal
   mitigation: rclone covers bulk deletes/listing edges.
   **DONE** (Plan 5 Task 1, commits facce83/87ad0a5/645071b/55afe78): `scripts/tests/restic_e2e.sh`
   drives real restic 0.18.1 (backup+restore byte-identical, `restic check`, parallel-lock
   attempt); one product fix (aws-chunked streaming decode), Gap 2 (part size) refuted.
2. `/v1/meta` keyspace separation from the object registers (LAN-trust model; meta tampering →
   GC-relevant states, runbook note).
   **DONE** (Plan 5 Task 3, commit ee53401): value-level fence — `/v1/meta` can neither write,
   read, nor delete object-register rows (400 `register_keyspace`, list filters); data path
   untouched.
3. Ownership-aware GC (class-4 retention: rows/chunks of removed nodes in living groups —
   currently harmless redundancy).
   **DONE** (Plan 5 Task 4, commit f0c561e): chunk GC collects non-owner copies after grace +
   safety rule (referenced, owner ∈ committed members, verified carrier); reference scan
   stays first priority (H1).
4. GC freezer escalation for permanently lost manifests (warn loop instead of alert).
   **DONE** (Plan 5 Task 5, commit d7e4adf): `gc_health` field in status (state healthy/frozen,
   abort counter per cause, last_error) + runbook watch entry; no alerting system (non-goal).
5. Session-lock eviction (mutex map without eviction, `shortcut:` comment in http.rs).
   **DONE** (Plan 5 Task 6, commit b700047): map eviction at session end (complete/abort/sweep)
   + idle TTL; parallel part uploads on a LIVE session still serialize.
6. Manifest probe optimization (owner-hint fast path; currently sequential all-node probe).
   **DONE** (Plan 5 Task 7, commit 4d5b0e2): ring-recomputed owner hint as first attempt
   (spec variant b); all-node probe stays the drift-tolerant fallback.
7. `_replication` param migration (unused in get_object after the fix wave).
   **DONE** (Plan 5 Task 8, commit 668c0a2): parameter removed (recon: no real callers);
   behaviour unchanged.
8. reserve_port harness hardening (documented parallel-load flake class).
   **DONE** (Plan 5 Task 2, commit b352c80): harness holds the listener until just before the
   node spawn; 9 full-suite runs without AddrInUse.
9. LAN-trust revalidation before non-LAN exposure (SigV4 without replay window; access_key
   '/' footgun).
   **DONE** (Plan 5 Task 9, commit f2c4bb0): ±15-minute skew window (403 `RequestTimeTooSkewed`)
   + access_key charset [a-zA-Z0-9] at route/config apply; LAN-trust boundary documented
   (runbook «SigV4» section).

## New operator requirement: admin UI becomes a write surface (2026-12-06)

**Status: transferred and implemented in Plan 4 (2026-12-06).** Spec:
`docs/design-plan4-admin-ui.md`; Plan: `docs/plans/2026-12-06-admin-ui.md`;
ops doc: `docs/runbook-dev-cluster.md`, section «Admin UI».

**Operator decision: the "UI is read-only" rule from `design.md` (operations surface) is
explicitly lifted.** Plan 4 requires:

- **Admin login** for the UI — **model: admin token** (operator decision 2026-12-06; no
  SigV4 keys in the browser, no separate session concept — token management/rotation to be
  precise in the brainstorming; comparison point: `design.md` already says "optionally
  protected with an admin token" for the UI).
- **Bucket list** in the web UI.
- **Create and edit buckets** — concretely (operator decision): **create, change replication
  factor, change owner, delete** (factor change uses `SetBucketFactor`, owner change a new
  config command; bucket deletion follows the empty rule — see point "delete folders/buckets").
- **Open folders and files of a bucket** (browser listing, folder = S3 directory marker).
- **Upload, download, delete** of files (confirmed: NO content editing in the browser).
- **Create and delete folders** — **delete including the keys underneath** (operator decision
  2026-12-06: recursive over the prefix, not just the marker; UX safety against accidental
  clicks to verify in the brainstorming — e.g. confirmation dialog with key count).

Confirmed limits: no editing of file contents; upload/download/delete; "folder" is a UI view
on prefixes/markers, not a real S3 entity. Renaming files/folders was not required — only
create/delete (copy+delete stays an API matter, no UI obligation).

## Candidates from the Plan-4 final review (2026-12-07)

1. **UI RAM growth** — rate map per IP, un-swept sessions, job registry without eviction:
   carried by LAN trust; revalidate on exposure outside LAN (Plan-5/6 candidate).
   **DONE** (Plan 6 Task 10, commit f485c1a; trade-off comment 0eac228): eviction of the
   UI rate map, sessions and job registry.
2. **Download buffering** — the S3Backend contract (`ObjectGet.bytes`) buffers the whole
   object; real streaming as a Plan-5/6 candidate.
   **DONE** (Plan 6 Task 9, commit 918233c): streaming download contract, bounded memory.
10. **FileBrowser stale-response guard** (Plan-4 final-review residual, pre-existing):
    `fetchPage` has no request-sequence guard — a slow fetch of the old prefix can land
    under new breadcrumbs after the prefix-switch clear (narrow window, UX nit). Candidate:
    request-ID/AbortController in the next UI task.
    **DONE** (Plan 6 Task 11, commits 7d4d24c + 39c42dd): request-sequence guard in
    `fetchPage`; stale errors dropped too.

## Candidates from Plan 5 (Plan-6 candidates, 2026-12-07)

Handoffs from the Plan-5 review — all six done in Plan 6 (Tasks 6–11):

1. **Keyspace-fence TOCTOU window** (Task-3 residual): between the fence read
   and the commit, a parallel data-plane write (S3 PUT on the same key) can
   commit — the meta PUT would then overwrite the fresh register row
   (window milliseconds; an attacker would need an exactly racing S3
   PUT). Full atomicity would be a conditional SM check at apply
   (SM-conditional-apply) — Plan-6 candidate.
   **DONE** (Plan 6 Task 7, commit 8e0765e): conditional apply at commit —
   the fence check and the write become one atomic step.
2. **LIST-cursor register naming** (Task-3 minor): the cursor of
   `/v1/meta/list` (`next_start_after` = last scanned raw key) can name a
   register row — enumeration channel weaker than the GET fence target. The fix
   would track the last UNFILTERED key.
   **DONE** (Plan 6 Task 8, commit 8cee210): the cursor tracks the last
   unfiltered key and never names a register row.
3. **Leader-timing flake class: hardening** (stability-task candidate):
   evidence across Tasks 2/4/5/6/8 — `ui_deletes_e2e::full_chain_login_to_bucket_gone`
   (solo green under full load), `bandwidth_cap_respected` premise (rebuild_e2e),
   `learner_gc` (group_gc), `two_nodes_are_read_only_and_rejoin_restores_writes`
   (failure). Class pre-existing, not caused or fixed by Plan 5.
   **DONE** (Plan 6 Task 6, commits 2cf6751 + dec2752): test-harness hardening
   for the leader-timing waits (bounded waits; multi_thread runtime for the
   two-nodes rejoin test).

The three candidates from the Plan-4 final review above (UI RAM growth,
download buffering, FileBrowser stale-response guard = point 10) landed in
Plan 6 too — pointers in that section.
