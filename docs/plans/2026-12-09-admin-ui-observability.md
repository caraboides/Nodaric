# Admin UI Observability Wave (A+B+C) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the admin console into a real observability surface: dashboard from existing status data, icons everywhere, per-bucket request metrics, and a node log viewer.

**Architecture:** Three packages on one branch: A (frontend-only: status sync + cards + icons + relative time), B (Rust metrics registry + middleware in the S3 surface + `/v1/ui/metrics` + Metrics tab), C (Rust tracing ring-buffer layer + `/v1/ui/logs` + Logs tab). The UI plane (`/v1/ui/*`) is mounted in `crates/nodaric-node/src/ui/` behind the `ui_auth` middleware; the S3 surface is `crates/nodaric-s3/src/routes.rs` on a dedicated port, same process.

**Tech Stack:** Rust (axum, tokio, tracing/tracing-subscriber), React 18 + TypeScript + Vite, Tabler 1.8 CSS + `@tabler/icons-react` v3, vitest + testing-library, cargo test.

**Spec:** `docs/design-admin-ui-observability.md` (approved 2026-12-09; the spec travels with this plan — executors read both).

## Global Constraints

- **Secrets never leak (binding):** the logs endpoint sits behind `ui_auth` like all `/v1/ui/*`; a leak audit of every `tracing::` call site (message AND field values) runs before C ships (Task 10); any token/plaintext-secret material found is redacted or removed in the same commit.
- **UI polling convention:** never `setInterval`; await-then-schedule with `setTimeout` after each answer (the BucketsPanel/DeleteJobView pattern). Metrics rates use deltas between consecutive polls held in a ref.
- **Backend contract style:** every new TS type is verified field-by-field against the Rust serde struct, with a comment citing the struct (repo convention, see `ui/src/types.ts`).
- **Design contract 2026-12-09 stays binding:** 8px spacing rhythm, one solid primary per view, soft badges (`bg-*-lt`), outline row actions, ghost cancels, skip link, view title layer (h2 + muted description), icons decorative (`aria-hidden="true"`, name from the text label), never icon-only buttons.
- **Heavy-load machine:** known environmental e2e flakes are solo-verified + recorded, never chased.
- **Gates per task:** frontend tasks — `npx vitest run`, `npx tsc --noEmit`, `npm run build` (from `ui/`); backend tasks — `cargo test -p <crate>` plus `cargo test --workspace` before the package commit; branch `feat/admin-ui-observability`.
- **Delivery:** packages A (Tasks 1–4), B (Tasks 5–9), C (Tasks 10–12). The spec's "three commits" is read as three logical packages; each task commits its own green state (review gates per task).

## Review Focus

Five input classes the spec implies whose failure a reasonable user would notice first:

1. **The metrics middleware must never alter an S3 response** — including 403/503 error paths, which it must still count. Pinned by Task 6 (response-equality test + error-status counting test).
2. **First Metrics poll has no previous delta** — must show counts only, never NaN/Infinity. Pinned by Task 8 (first-poll test).
3. **Follower / no-`[raft]` node** — `objects`, `meta_stats`, `gc_health`, `config_leader` are null; cards and tables must show guidance, never crash. Pinned by Tasks 2 and 3 (null-render tests).
4. **Log fields must never carry secret material** (admin token, plaintext secrets) — including after a failed login. Pinned by Task 10 (audit step) and Task 11 (endpoint test asserts no token value in the answer).
5. **Log ring ordering and bounds** — over capacity the oldest entries are evicted; the API returns newest first; `limit` clamps to ≤ 500. Pinned by Task 10 (eviction test) and Task 11 (order/limit tests).

## File Structure

**New:**
- `ui/src/time.ts` — `timeAgo` helper (+ `ui/src/time.test.ts`).
- `ui/src/StatusCards.tsx` — the four overview cards (+ test).
- `ui/src/MetricsPanel.tsx` — Metrics tab content (+ test).
- `ui/src/LogsPanel.tsx` — Logs tab content (+ test).
- `crates/nodaric-s3/src/metrics.rs` — `MetricsRegistry`, `OpClass`, `StatusClass`, snapshot types.
- `crates/nodaric-node/src/logring.rs` — `LogRing`, `LogEntry`, capture layer.
- `crates/nodaric-node/src/ui/metrics.rs`, `crates/nodaric-node/src/ui/logs.rs` — the two new UI-plane endpoints.
- `crates/nodaric-node/tests/metrics_e2e.rs` — the one e2e (Task 9).

**Modified:**
- `ui/src/types.ts` — `StatusResponse` sync + `MetricsSnapshot` + `LogEntry` types.
- `ui/src/App.tsx` — header icons, `metrics`/`logs` tabs, `<StatusCards>` render.
- `ui/src/StatusTable.tsx` — leader badge, state badges, write-rates section.
- `ui/src/BucketsPanel.tsx`, `ui/src/UsersPanel.tsx`, `ui/src/FileBrowser.tsx` — icons, relative time, empty-state icons.
- `crates/nodaric-s3/src/lib.rs` (+ `pub mod metrics;`), `crates/nodaric-s3/src/routes.rs` (middleware + `s3_router` signature).
- `crates/nodaric-node/src/http.rs` (`AppState` fields `metrics`, `log_ring`), `runtime.rs` (plumbing), `cli.rs` (`run` signature), `main.rs` (capture layer install).
- `crates/nodaric-node/src/ui/mod.rs` (merge the two new sub-routers).

---

### Task 1: `timeAgo` helper + wiring (Package A)

**Files:**
- Create: `ui/src/time.ts`, `ui/src/time.test.ts`
- Modify: `ui/src/BucketsPanel.tsx` (bucket `created_at_ms`), `ui/src/UsersPanel.tsx` (user/secret `created_ms`), `ui/src/RebuildPanel.tsx` (history `finished_ms`)

**Interfaces:**
- Produces: `timeAgo(epochMs: number, nowMs?: number): string` in `ui/src/time.ts`. Tasks 2–3 use it for GC `last_success_ms`; Task 12 renders absolute times only (not timeAgo).

- [ ] **Step 1: Write the failing test** — `ui/src/time.test.ts`:

```ts
import { timeAgo } from "./time";
const NOW = 1_700_000_000_000;
it("formats relative times", () => {
  expect(timeAgo(NOW - 30_000, NOW)).toBe("just now");          // < 60 s
  expect(timeAgo(NOW - 5 * 60_000, NOW)).toBe("5 min ago");     // < 1 h
  expect(timeAgo(NOW - 3 * 3_600_000, NOW)).toBe("3 h ago");    // < 24 h
  expect(timeAgo(NOW - 2 * 86_400_000, NOW)).toBe("2 d ago");   // < 30 d
  expect(timeAgo(NOW - 40 * 86_400_000, NOW)).toBe("2023-10-28"); // >= 30 d: ISO date
});
```

- [ ] **Step 2: Run to verify it fails** — `cd ui && npx vitest run src/time.test.ts` → FAIL (module missing).
- [ ] **Step 3: Implement `timeAgo`** in `ui/src/time.ts`: thresholds `<60 s → "just now"`, `<60 min → "N min ago"`, `<24 h → "N h ago"`, `<30 d → "N d ago"`, else `new Date(epochMs).toISOString().slice(0, 10)`. Negative/future input → `"just now"`. Default `nowMs = Date.now()`.
- [ ] **Step 4: Run to verify it passes** — `npx vitest run src/time.test.ts` → PASS.
- [ ] **Step 5: Wire into the panels** — BucketsPanel: bucket row creation time renders `timeAgo(b.created_at_ms)` (title attribute keeps the ISO date). UsersPanel: user + secret rows same. RebuildPanel: history `finished_ms` same. Update the three panel tests where they asserted the old rendering (they assert presence/role, adjust the text expectations to the relative format; keep the `title` ISO assertion where useful).
- [ ] **Step 6: Run the full frontend gates** — `npx vitest run && npx tsc --noEmit && npm run build` → all green.
- [ ] **Step 7: Commit**

```bash
git add ui/src
git commit -m "feat(ui): timeAgo helper + relative timestamps in bucket/user/secret/rebuild views"
```

---

### Task 2: Status contract sync + `StatusCards` (Package A)

**Files:**
- Modify: `ui/src/types.ts` (the `StatusResponse` block, lines ~9–18)
- Create: `ui/src/StatusCards.tsx`, `ui/src/StatusCards.test.tsx`
- Modify: `ui/src/App.tsx` (render `<StatusCards status={status} />` directly under the Status title layer, above `<StatusTable>`)

**Interfaces:**
- Consumes: nothing from earlier tasks except `timeAgo` (Task 1) for the GC last-success time.
- Produces: updated `StatusResponse` type (field-by-field against `crates/nodaric-node/src/http.rs` `StatusResponse`, lines 177–205) + new types `BucketStatus`, `MetaStatEntry`, `GcHealthStatus`; `StatusCards({ status }: { status: StatusResponse })` — Task 3 reads the same types.

- [ ] **Step 1: Sync the types** in `ui/src/types.ts`. Current (wrong) shape: `buckets: number | null`, missing the rest. New shape, verified field-by-field against the Rust struct (comment citing `http.rs StatusResponse`):

```ts
export interface BucketStatus { name: string; factor: number; owner: string; created_at: number; } // seconds
export interface MetaStatEntry { group_id: number; size_bytes: number; writes_1s: number; }
export interface GcHealthStatus {
  state: "healthy" | "frozen";
  consecutive_failures: Record<string, number>;
  last_error: string | null;
  last_success_ms: number | null;
}
export interface StatusResponse {
  node_id: string; cluster_id: string; version: string; uptime_s: number; writable: boolean;
  buckets: BucketStatus[]; objects: number | null; members: MemberInfo[];
  shards: number; shard_map_version: number; config_leader: string | null;
  meta_stats: MetaStatEntry[] | null; gc_health: GcHealthStatus | null;
}
```

Fix any TS fallout in App/StatusTable (the old `buckets: number | null` was never rendered).

- [ ] **Step 2: Write the failing test** — `ui/src/StatusCards.test.tsx`: render with a full sample (objects 12480, shards 64, shard_map_version 12, config_leader "node-a", gc_health healthy with last_success_ms) and assert: "12,480" (toLocaleString), "64" + "Config v12", "node-a", "healthy" badge class `bg-success-lt`, relative last-success text. Second render with nulls (objects null, config_leader null, gc_health null): assert "—" for objects, "Not elected" for leader, "Leader only" for GC — no crash.
- [ ] **Step 3: Run to verify it fails** — `npx vitest run src/StatusCards.test.tsx` → FAIL.
- [ ] **Step 4: Implement `StatusCards`** — one `row` with four `col` cards (Tabler `.card` / `.card-body`, `mb-4` rhythm): **Objects** (`status.objects` null → "—", else toLocaleString), **Shards** (`status.shards` + subtitle "Config v{shard_map_version}"), **Leader** (`config_leader` ?? "Not elected" + muted hint "without [raft] or no leader"), **Chunk-GC** (`gc_health` null → "Leader only"; else soft badge `bg-success-lt`/`bg-warning-lt` on state + `last_success_ms ? timeAgo(...) : "never"`). Card titles `h3.h6`-style muted; values prominent. Icons per the design contract (decorative, aria-hidden): Objects `IconBox`, Shards `IconGridDots`, Leader `IconCrown`, GC `IconRecycle` (verify exports against `@tabler/icons-react` v3).
- [ ] **Step 5: Render in App.tsx** — `<StatusCards status={status} />` between the Status title layer and `<StatusTable>`.
- [ ] **Step 6: Run gates** — `npx vitest run && npx tsc --noEmit && npm run build` → green.
- [ ] **Step 7: Commit**

```bash
git add ui/src
git commit -m "feat(ui): status contract sync + overview cards (objects, shards, leader, GC)"
```

---

### Task 3: `StatusTable` leader badge + state badges + write rates (Package A)

**Files:**
- Modify: `ui/src/StatusTable.tsx`, `ui/src/StatusTable.test.tsx`

**Interfaces:**
- Consumes: `StatusResponse` from Task 2 (`config_leader`, `meta_stats`, `members[].state`).
- Produces: nothing later tasks depend on.

- [ ] **Step 1: Write the failing tests** — extend `StatusTable.test.tsx`:
  - sample with `config_leader` equal to one member's `node_id` → that row contains a badge with classes `badge bg-primary-lt` and text "leader"; other rows do not.
  - member states render as soft badges: alive → `badge bg-success-lt`, suspect → `badge bg-warning-lt`, dead → `badge bg-danger-lt`.
  - `meta_stats` filled → a "Write rates" section lists each group: `group {group_id}`, size formatted (e.g. `1.5 MiB`), `{writes_1s} writes/s`.
  - `meta_stats: null` → the section shows the guidance text "Available on the config leader" and no table.
- [ ] **Step 2: Run to verify they fail** — `npx vitest run src/StatusTable.test.tsx` → FAIL.
- [ ] **Step 3: Implement** in `StatusTable.tsx`: leader badge on the matching row (node_id === `status.config_leader`); state cell becomes the soft badge; write-rates section under the member table (local `formatBytes` helper: <1024 → "N B", <1024² → "N KiB", else `(n/1048576).toFixed(1) + " MiB"`); null → guidance paragraph. Keep the existing writability badge and table structure (soft-badge pin from the design pass stays).
- [ ] **Step 4: Run gates** — `npx vitest run && npx tsc --noEmit && npm run build` → green.
- [ ] **Step 5: Commit**

```bash
git add ui/src
git commit -m "feat(ui): status table leader marker, state badges, per-group write rates"
```

---

### Task 4: Icon pass — headers, buttons, states, empty states (Package A)

**Files:**
- Modify: `ui/src/App.tsx`, `ui/src/BucketsPanel.tsx`, `ui/src/UsersPanel.tsx`, `ui/src/FileBrowser.tsx` (+ the four `.test.tsx` files where assertions change)

**Interfaces:**
- Consumes: baseline nav icons already in App.tsx (`IconActivity`, `IconRefresh`, `IconDatabase`, `IconUsers`, `IconSun`/`IconMoon`) — **keep them unchanged**.
- Produces: nothing later tasks depend on (Tasks 8/12 add their own tab icons).

- [ ] **Step 1: Write the failing tests** — in `App.test.tsx`: after render, the Status view h2 "Status" is inside a heading that contains an `aria-hidden` SVG (header icon); same for Rebuild/Buckets/Users headers. In `UsersPanel.test.tsx`: the "Create user" button contains an SVG (aria-hidden). In `BucketsPanel.test.tsx`: the empty state ("No buckets yet…") contains an SVG. In `FileBrowser.test.tsx`: the Upload button contains an SVG.
- [ ] **Step 2: Run to verify they fail** — `npx vitest run src/App.test.tsx src/UsersPanel.test.tsx src/BucketsPanel.test.tsx src/FileBrowser.test.tsx` → FAIL.
- [ ] **Step 3: Implement** (icons decorative: `aria-hidden="true"`, size 18 in buttons / 20 in headers / 32 in empty states, inherited `currentColor`):
  - **View headers** (App.tsx): icon next to each h2 — Status `IconActivity`, Rebuild `IconRefresh`, Buckets `IconDatabase`, Users `IconUsers`.
  - **Buttons** (icon + text, never icon-only): Create user / Create secret / Create bucket / Create folder → `IconPlus`; Delete user / Delete secret / Delete (folder/file) / Delete permanently → `IconTrash`; Revoke → `IconBan`; Upload → `IconUpload`; Download → `IconDownload`; Copy → `IconCopy`; Refresh / Load more → `IconRefresh`; logout → `IconLogout`; Back to bucket list → `IconArrowLeft`.
  - **States**: success `IconCheck` (secret-once alert), danger `IconX` + warning `IconAlertTriangle` in delete/revoke dialogs and the GC frozen case; secret-once alert keeps `alert-warning`.
  - **Empty states**: BucketsPanel "No buckets yet" → `IconBucketOff`; UsersPanel "No users yet" → `IconUsersGroup`; FileBrowser "No objects in this folder" → `IconFileOff`. (Verify the exact export names against `@tabler/icons-react` v3; pick the closest available if one is missing.)
- [ ] **Step 4: Run gates** — `npx vitest run && npx tsc --noEmit && npm run build` → green.
- [ ] **Step 5: Commit**

```bash
git add ui/src
git commit -m "feat(ui): icon pass — view headers, action buttons, state and empty-state icons"
```

---

### Task 5: `MetricsRegistry` (Package B)

**Files:**
- Create: `crates/nodaric-s3/src/metrics.rs`
- Modify: `crates/nodaric-s3/src/lib.rs` (add `pub mod metrics;`)

**Interfaces:**
- Consumes: nothing.
- Produces (Task 6 + 7 depend on these exact names):

```rust
pub enum OpClass { ListBuckets, CreateBucket, DeleteBucket, HeadBucket, ListObjects,
    GetObject, HeadObject, PutObject, DeleteObject, DeleteObjects, Multipart, Other } // serde: snake_case
pub enum StatusClass { Ok, ClientErr, ServerErr } // From<u16>: 2xx/3xx->Ok, 4xx->ClientErr, 5xx->ServerErr
pub struct MetricsRegistry { /* since_ms: u64, counters: Mutex<HashMap<(String, OpClass, StatusClass), u64>> */ }
impl MetricsRegistry {
    pub fn new() -> Self;                       // since_ms = now ms
    pub fn record(&self, bucket: &str, op: OpClass, status: u16);
    pub fn snapshot(&self) -> MetricsSnapshot;
}
pub struct MetricsSnapshot { pub since_ms: u64, pub buckets: Vec<BucketMetrics> } // serde, snake_case
pub struct BucketMetrics { pub bucket: String, pub total: u64, pub by_op: BTreeMap<OpClass, OpCounts> }
pub struct OpCounts { pub ok: u64, pub client_err: u64, pub server_err: u64 }
```

- [ ] **Step 1: Write the failing test** — in `metrics.rs` (`#[cfg(test)] mod tests`): `record` three ops on one bucket + one on another → `snapshot` shows both buckets sorted by name, correct totals, `by_op` counts per status class; `StatusClass::from(403) == ClientErr`, `from(200) == Ok`, `from(500) == ServerErr`; empty registry → empty `buckets`.
- [ ] **Step 2: Run to verify it fails** — `cargo test -p nodaric-s3 metrics` → FAIL/compile error.
- [ ] **Step 3: Implement** the module (std `Mutex<HashMap<...>>`, `now_ms` from the crate's existing time helper or `std::time::SystemTime`). RAM only — document the restart reset in a module comment.
- [ ] **Step 4: Run to verify it passes** — `cargo test -p nodaric-s3 metrics` → PASS.
- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-s3/src/metrics.rs crates/nodaric-s3/src/lib.rs
git commit -m "feat(s3): request metrics registry (per-bucket op counters by status class)"
```

---

### Task 6: `metrics_record` middleware + `s3_router` signature + runtime plumbing (Package B)

**Files:**
- Modify: `crates/nodaric-s3/src/routes.rs` (middleware + `s3_router` signature + `classify` fn + tests)
- Modify: `crates/nodaric-node/src/http.rs` (`AppState` gains `pub metrics: Arc<nodaric_s3::metrics::MetricsRegistry>`)
- Modify: `crates/nodaric-node/src/runtime.rs` (build the registry at the AppState construction (~line 218); pass `state.metrics.clone()` to `nodaric_s3::s3_router(backend, metrics)` at ~line 301)

**Interfaces:**
- Consumes: `MetricsRegistry` from Task 5.
- Produces: `s3_router(backend: Option<Arc<dyn S3Backend>>, metrics: Arc<MetricsRegistry>) -> Router` (Task 9's e2e and any other caller compile against this); `pub fn classify(method: &str, path: &str, query: Option<&str>) -> (Option<String>, OpClass)` (testable pure fn); `AppState.metrics` (Task 7's endpoint reads it).

- [ ] **Step 1: Write the failing tests** — in `routes.rs` tests:
  - `classify` table: `("GET", "/", None) → (None, ListBuckets)`; `("PUT", "/mybucket", None) → (Some("mybucket"), CreateBucket)`; `("DELETE", "/mybucket", None) → DeleteBucket`; `("HEAD", "/mybucket", None) → HeadBucket`; `("GET", "/mybucket", Some("list-type=2")) → ListObjects`; `("POST", "/mybucket", Some("delete")) → DeleteObjects`; `("GET", "/mybucket/a/b.txt", None) → GetObject`; `("HEAD", "/mybucket/a.txt", None) → HeadObject`; `("PUT", "/mybucket/a.txt", None) → PutObject`; `("PUT", "/mybucket/a.txt", Some("uploads")) → Multipart`; `("PUT", "/mybucket/a.txt", Some("partNumber=1")) → Multipart`; `("DELETE", "/mybucket/a.txt", None) → DeleteObject`; `("POST", "/mybucket/a.txt", None) → Multipart`; `/v1/s3/mybucket` maps identically to `/mybucket`; `("GET", "/mybucket", None) → (Some("mybucket"), HeadBucket)` when no list-type query.
  - Middleware test (oneshot on the router with a stub backend): a normal request returns the SAME response the stub produced (passthrough — compare status + body), and the registry recorded `(bucket, op, status)`.
  - Error counting: request without auth (403 from `sigv4_auth`) still records `ClientErr` (the middleware is the OUTERMOST layer).
- [ ] **Step 2: Run to verify they fail** — `cargo test -p nodaric-s3` → FAIL.
- [ ] **Step 3: Implement** — `classify` per the table above (strip a leading `/v1/s3` prefix, then first path segment = bucket unless the path is `/` or `/v1/s3/`); `metrics_record` middleware: `let res = next.run(req).await;` record `(bucket, op, res.status().as_u16())` when the path is an S3 surface path (never for non-S3 paths), return `res` unchanged; mount as the outermost layer in `s3_router` (before `sigv4_auth`), via `middleware::from_fn_with_state(metrics.clone(), metrics_record)`; `S3State` gains the registry (or pass via a separate layer state — builder's choice, keep it compiling); update `runtime.rs` call site + `AppState`.
- [ ] **Step 4: Run to verify it passes** — `cargo test -p nodaric-s3 && cargo test -p nodaric-node` → PASS.
- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-s3/src/routes.rs crates/nodaric-node/src/http.rs crates/nodaric-node/src/runtime.rs
git commit -m "feat(s3): metrics_record middleware (outermost, passthrough) + router plumbing"
```

---

### Task 7: `/v1/ui/metrics` endpoint (Package B)

**Files:**
- Create: `crates/nodaric-node/src/ui/metrics.rs`
- Modify: `crates/nodaric-node/src/ui/mod.rs` (`pub mod metrics;` + `.merge(metrics::ui_routes())` before the `ui_auth` layer, following the buckets/users pattern)

**Interfaces:**
- Consumes: `AppState.metrics` (Task 6), `MetricsSnapshot` (Task 5).
- Produces: `GET /v1/ui/metrics` → `200 { since_ms, buckets: [{ bucket, total, by_op: { <op>: { ok, client_err, server_err } } }] }` behind `ui_auth` (Task 8's UI and Task 9's e2e consume this).

- [ ] **Step 1: Write the failing test** — in `http.rs` tests (oneshot pattern of the existing UI tests): without a session → 401; with a session → 200, body parses as `MetricsSnapshot`, `buckets` is an array; after `state.metrics.record("b1", OpClass::PutObject, 200)` the snapshot shows `b1` total 1 (drive the registry through `AppState` before the request).
- [ ] **Step 2: Run to verify they fail** — `cargo test -p nodaric-node ui_metrics` (or the test name you use) → FAIL.
- [ ] **Step 3: Implement** `ui/metrics.rs` following `ui/buckets.rs` structure: `pub fn ui_routes() -> Router<Arc<AppState>>` with `.route("/v1/ui/metrics", get(metrics_snapshot))`; handler `async fn metrics_snapshot(State(state): State<Arc<AppState>>) -> Json<MetricsSnapshot> { Json(state.metrics.snapshot()) }`.
- [ ] **Step 4: Run to verify it passes** — `cargo test -p nodaric-node && cargo test --workspace` → PASS.
- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node/src/ui/metrics.rs crates/nodaric-node/src/ui/mod.rs crates/nodaric-node/src/http.rs
git commit -m "feat(node): GET /v1/ui/metrics — per-bucket request counters (ui_auth)"
```

---

### Task 8: UI `MetricsPanel` + Metrics tab (Package B)

**Files:**
- Create: `ui/src/MetricsPanel.tsx`, `ui/src/MetricsPanel.test.tsx`
- Modify: `ui/src/types.ts` (add `OpCounts`, `BucketMetrics`, `MetricsSnapshot` — verified field-by-field against `crates/nodaric-s3/src/metrics.rs`, comment citing it), `ui/src/App.tsx` (`Tab` union += `"metrics"`; `NAV_ENTRIES` += `{ id: "metrics", label: "Metrics", Icon: IconChartHistogram }`; render branch with the title layer "Metrics" + "S3 request counters per bucket")

**Interfaces:**
- Consumes: `GET /v1/ui/metrics` (Task 7), `uiJson` from `ui-api.ts`, icons from Task 4's package.
- Produces: nothing later tasks depend on.

- [ ] **Step 1: Write the failing tests** — `MetricsPanel.test.tsx` (stubbed fetch pattern of the other panels):
  - render from a snapshot with two buckets → table rows with totals and per-op columns (GET/PUT/DELETE/LIST/OTHER/ERRORS — op mapping: get_object→GET, put_object→PUT, delete_object+delete_objects→DELETE, list_objects+list_buckets→LIST, rest→OTHER; errors = client_err + server_err).
  - **first poll shows counts only** with the text "measuring…" where a rate would be (no NaN/Infinity ever).
  - second poll (delta 50 ops over ~5 s) → rate line shows e.g. "10.0 ops/s" (delta / elapsed seconds, rounded to 1 decimal; deltas held in a ref keyed by bucket).
  - empty snapshot → empty state "No S3 requests recorded yet — requests to the S3 port are counted here. Counters reset on restart."
  - polling stops when the component unmounts (no further fetch calls after unmount — await-then-schedule convention, never setInterval).
- [ ] **Step 2: Run to verify they fail** — `npx vitest run src/MetricsPanel.test.tsx` → FAIL.
- [ ] **Step 3: Implement** `MetricsPanel` — fetch loop: `const load = async () => { ...; timer = window.setTimeout(load, 5000); }` started in `useEffect`, cleared on unmount (same pattern as the App status poll); delta ref `useRef<Record<string, { ops: number; at: number }>>`; rate = (ops - prev.ops) / ((now - prev.at)/1000), first sighting → no rate + "measuring…". Table: Tabler `.table`, soft badges not needed here; empty state per the design contract (one muted icon `IconChartOff` + guidance text, no duplicate CTA).
- [ ] **Step 4: Run gates** — `npx vitest run && npx tsc --noEmit && npm run build` → green.
- [ ] **Step 5: Commit**

```bash
git add ui/src
git commit -m "feat(ui): Metrics tab — per-bucket counters, poll-delta rates, empty state"
```

---

### Task 9: e2e — metrics reflect real S3 traffic (Package B)

**Files:**
- Create: `crates/nodaric-node/tests/metrics_e2e.rs` (follow the harness pattern of `crates/nodaric-node/tests/s3_users_e2e.rs`)

**Interfaces:**
- Consumes: the full B stack (Tasks 5–8), the existing e2e harness (dev-cluster style node startup + SigV4 client from the s3_users e2e).
- Produces: nothing.

- [ ] **Step 1: Write the failing test** — start a node (with `[raft]` + `[s3]` like the existing e2e), log in via `/v1/ui/login`, create a bucket through the UI API, then PUT one object + GET it back over SigV4, then `GET /v1/ui/metrics` and assert: the bucket appears, `put_object.ok >= 1`, `get_object.ok >= 1`, `total >= 2`.
- [ ] **Step 2: Run to verify it fails** — `cargo test -p nodaric-node --test metrics_e2e` → FAIL (endpoint missing on a pre-B tree) / on the completed tree it should PASS immediately; if it passes on first run, that is the expected end state — the test pins the wire contract.
- [ ] **Step 3: If it fails on the completed tree**, fix the wiring (most likely: the middleware path classification for the e2e's request shape) — do not weaken the assertions.
- [ ] **Step 4: Run the full suite** — `cargo test --workspace` → green. Known environmental flakes under load: solo-verify + record, never chase.
- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node/tests/metrics_e2e.rs
git commit -m "test(e2e): S3 traffic shows up in /v1/ui/metrics"
```

---

### Task 10: `LogRing` + capture layer + leak audit + plumbing (Package C)

**Files:**
- Create: `crates/nodaric-node/src/logring.rs`
- Modify: `crates/nodaric-node/src/main.rs` (create the ring, install the capture layer on the existing fmt subscriber, pass the ring to `cli::run`), `crates/nodaric-node/src/cli.rs` (`pub async fn run(command: Command, log_ring: Arc<LogRing>) -> Result<(), Box<dyn std::error::Error>>`; `Command::Node` passes it to `runtime::start`; other commands ignore it), `crates/nodaric-node/src/runtime.rs` (`pub async fn start(config: NodeConfig, log_ring: Arc<LogRing>)`; `AppState` gains `pub log_ring: Arc<LogRing>`), `crates/nodaric-node/src/lib.rs` (`pub mod logring;`)

**Interfaces:**
- Consumes: nothing.
- Produces (Task 11 depends on these exact names):

```rust
pub struct LogEntry { pub ts_ms: u64, pub level: String, pub target: String, pub message: String, pub fields: String } // serde, snake_case
pub struct LogRing { /* Mutex<VecDeque<LogEntry>>, cap: 500 */ }
impl LogRing {
    pub fn new() -> Self;
    pub fn push(&self, entry: LogEntry); // evicts oldest when over cap
    pub fn snapshot(&self, level: Option<&str>, contains: Option<&str>, limit: usize) -> Vec<LogEntry>; // newest first; contains = case-insensitive substring over message+target+fields; limit clamped to <= 500
}
pub struct LogCaptureLayer; // tracing_subscriber::Layer; implements Layer<S> with an `event` that visits fields (field::Visit), formats each as key=value (Display), space-joined into `fields`; ignores the fmt output (the fmt layer still writes to stderr)
```

- [ ] **Step 0: Leak audit (binding, before any code)** — grep every `tracing::info!/warn!/error!/debug!` call site in the workspace (`grep -rn "tracing::" crates/ --include="*.rs"`), read each one's message AND field values. Expected clean today (verified call sites: `cli.rs` "started" carries node/rpc/ui addresses; `ui/auth.rs` lockout carries ip + blocked_until_ms — both fine). Any call site that logs the admin token, a plaintext secret, or a SigV4 secret: redact or remove in THIS commit and note it in the commit message. Record the audit result in the commit message.
- [ ] **Step 1: Write the failing tests** — in `logring.rs` (`#[cfg(test)]`):
  - capture an event with fields (`info!(node = "n1", rpc = "127.0.0.1:7000", "started")`) through the layer into a ring → entry has `message == "started"`, `fields == "node=n1 rpc=127.0.0.1:7000"` (key=value, space-joined, Display form).
  - event without fields → `fields == ""`.
  - push 600 entries → ring length 500, oldest evicted (first entry is the 101st).
  - `snapshot` order newest first; `level` filter exact (case-insensitive "warn" matches WARN); `contains` matches case-insensitively over message+target+fields; `limit` clamps (limit 1000 → at most 500).
- [ ] **Step 2: Run to verify they fail** — `cargo test -p nodaric-node logring` → FAIL.
- [ ] **Step 3: Implement** — the layer follows the standard `tracing_subscriber::Layer` capture pattern (e.g. as used by tracing-journal/logcut): `fn event(&self, event: &Event<'_>, _ctx, _out)` visits fields with a small `field::Visit` impl collecting `(name, Display-formatted value)` pairs, builds the `key=value` string, constructs `LogEntry` (ts_ms from `SystemTime`, level from `event.metadata().level().as_str()`, target from metadata, message from the event), pushes into the ring; `register_callsites` returns the default; the layer never writes to `out`. Plumbing per the Interfaces block: `main.rs` builds `Arc<LogRing>`, `.with(LogCaptureLayer::new(ring.clone()))` on `tracing_subscriber::fmt()`, passes the ring to `cli::run`; `AppState` field set in `runtime.rs`.
- [ ] **Step 4: Run to verify it passes** — `cargo test -p nodaric-node logring && cargo test --workspace` → PASS.
- [ ] **Step 5: Commit** (commit message includes the leak-audit result)

```bash
git add crates/nodaric-node/src/logring.rs crates/nodaric-node/src/lib.rs crates/nodaric-node/src/main.rs crates/nodaric-node/src/cli.rs crates/nodaric-node/src/runtime.rs crates/nodaric-node/src/http.rs
git commit -m "feat(node): log ring buffer + tracing capture layer (fields as key=value); leak audit clean"
```

---

### Task 11: `/v1/ui/logs` endpoint (Package C)

**Files:**
- Create: `crates/nodaric-node/src/ui/logs.rs`
- Modify: `crates/nodaric-node/src/ui/mod.rs` (`pub mod logs;` + `.merge(logs::ui_routes())`)

**Interfaces:**
- Consumes: `AppState.log_ring` + `LogRing::snapshot` (Task 10).
- Produces: `GET /v1/ui/logs?level=&contains=&limit=` → `200 { entries: LogEntry[] }` newest first, behind `ui_auth` (Task 12 consumes this). Query params: `level` ∈ info|warn|error (case-insensitive, absent = all), `contains` (absent = no filter), `limit` (default 100, clamped ≤ 500).

- [ ] **Step 1: Write the failing test** — in `http.rs` tests: without a session → 401; with a session → 200 `{ entries: [] }` on a fresh node; after pushing entries into `state.log_ring` (levels INFO/WARN/ERROR, one containing a marker string): default call returns all newest first; `level=warn` filters; `contains=<marker>` matches case-insensitively; `limit=1` returns 1; **security assertion:** after simulating a failed UI login (the existing auth test pattern), the logs answer contains no token material (assert the response body does not contain the test token string).
- [ ] **Step 2: Run to verify they fail** — `cargo test -p nodaric-node ui_logs` → FAIL.
- [ ] **Step 3: Implement** `ui/logs.rs` following the `ui/buckets.rs` structure: `Query<LogsQuery>` extractor (`level: Option<String>, contains: Option<String>, limit: Option<usize>`), handler calls `state.log_ring.snapshot(...)` with the clamped limit, returns `Json(LogsResponse { entries })`.
- [ ] **Step 4: Run to verify it passes** — `cargo test -p nodaric-node && cargo test --workspace` → PASS.
- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node/src/ui/logs.rs crates/nodaric-node/src/ui/mod.rs
git commit -m "feat(node): GET /v1/ui/logs — filtered node log viewer endpoint (ui_auth)"
```

---

### Task 12: UI `LogsPanel` + Logs tab (Package C)

**Files:**
- Create: `ui/src/LogsPanel.tsx`, `ui/src/LogsPanel.test.tsx`
- Modify: `ui/src/types.ts` (add `LogEntry` — verified field-by-field against `crates/nodaric-node/src/logring.rs`, comment citing it), `ui/src/App.tsx` (`Tab` union += `"logs"`; `NAV_ENTRIES` += `{ id: "logs", label: "Logs", Icon: IconFileText }`; render branch with the title layer "Logs" + "Node log stream (RAM, resets on restart)")

**Interfaces:**
- Consumes: `GET /v1/ui/logs` (Task 11), `uiJson`, the level-badge conventions from the design contract.
- Produces: nothing.

- [ ] **Step 1: Write the failing tests** — `LogsPanel.test.tsx` (stubbed fetch):
  - render from a stubbed answer (entries with INFO/WARN/ERROR + fields text) → rows show timestamp (HH:MM:SS from ts_ms), level badge classes (`bg-info-lt` / `bg-warning-lt` / `bg-danger-lt`), target, message, and the muted fields text after the message.
  - level select "warn" → the fetch URL carries `level=warn`; search input "lockout" → the URL carries `contains=lockout` (URL built from control state).
  - empty answer → empty state ("No log entries match" + guidance, muted icon).
  - Refresh button re-fetches.
- [ ] **Step 2: Run to verify they fail** — `npx vitest run src/LogsPanel.test.tsx` → FAIL.
- [ ] **Step 3: Implement** `LogsPanel` — controls row (level `select`, search `input`, Refresh `btn btn-ghost btn-sm` with `IconRefresh`); list: one `div` per entry (Tabler card-less rows, `mb-2` rhythm): time (`new Date(ts_ms).toLocaleTimeString()`), level badge, target (`text-secondary small`), message + fields (`text-secondary` after the message); newest first as returned by the API; fetch on mount + on Refresh (manual — no auto-poll for logs; the design keeps it manual).
- [ ] **Step 4: Run gates** — `npx vitest run && npx tsc --noEmit && npm run build` → green.
- [ ] **Step 5: Whole-branch gates** — `cargo test --workspace && npx vitest run` from a clean checkout state → all green.
- [ ] **Step 6: Commit**

```bash
git add ui/src
git commit -m "feat(ui): Logs tab — level filter, search, refreshed log stream"
```

---

## Self-Review Notes

- Spec coverage: A1→T2, A2→T2/T3, A3→T4, A4→T1; B1→T5, B2→T6, B3→T7, B4→T8, e2e→T9; C1→T10 (audit inside), C2→T11, C3→T12. All spec sections have an owning task.
- Review Focus items 1–5 each have a named test in Tasks 6, 8, 2/3, 10/11, 10/11.
- Type consistency: `OpClass`/`StatusClass`/`MetricsSnapshot` (T5→T6→T7→T8); `LogEntry`/`LogRing::snapshot` (T10→T11→T12); `timeAgo` (T1→T2); `StatusResponse` (T2→T3).
- Proportion: plan ≈ 2.5× spec length; code blocks are tests + signatures only, no implementation transcripts.