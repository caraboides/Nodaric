# Admin UI: Observability & Polish — Design

Date: 2026-12-09. Status: Implemented (approved by the operator 2026-12-09; see `docs/plans/2026-12-09-admin-ui-observability.md`).
Location note: the repo convention is `docs/design-*.md` (see `design-user-management.md`,
`design-tabler-ui.md`), so this spec lives there instead of `docs/superpowers/specs/`.

## Intent

The admin console (Tabler 1.8, React/Vite) has four views: Status, Rebuild, Buckets, Users.
The operator wants it closer to competitor admin UIs (MinIO Console, Garage 6.0 WebUI,
SeaweedFS Admin UI): a real observability surface and a polished look. Research findings:

1. Competitors lead with an overview dashboard (objects, size, nodes, health) and use icons
   in nav/actions everywhere.
2. Nodaric's backend already sends far more status data than the UI shows: `/v1/status`
   carries `objects`, `shards`, `shard_map_version`, `config_leader`, `meta_stats`
   (per-group size + writes/s), `gc_health` — the Status view shows only the member table
   and writability. The TS `StatusResponse` type is out of sync with the Rust struct.
3. `@tabler/icons-react` (v3) is installed AND partially used: the sidebar nav icons
   (IconActivity, IconRefresh, IconDatabase, IconUsers) and the theme toggle
   (IconSun/IconMoon) already exist (Tabler foundation). View headers, buttons, state
   icons and empty states have none yet — that is the gap A3 closes.

## Goals

- G1: Status view becomes a dashboard: overview cards, leader marker, write rates, GC
  health — all from data the backend already sends.
- G2: Icons across the UI (nav, view headers, buttons, badges, empty states), dark-mode
  safe.
- G3: Request metrics: per-bucket operation counters with error classes, new Metrics tab,
  rates from poll deltas.
- G4: Log viewer: node log ring buffer + Logs tab with level filter and search.
- G5: All existing gates stay green (vitest, tsc, cargo workspace tests, build).

## Non-goals / anti-goals

- No Prometheus/Grafana export, no persistent metrics or logs. RAM only, reset on restart
  (documented in the UI empty states).
- No log levels below INFO; no persistent log storage.
- No changes to S3 wire behavior or SigV4 auth semantics; metrics counting must not alter
  any response.
- No new CSS framework, no icon-font swap — Tabler Icons via the installed package.
- Anti-goal: do not restyle views beyond what the three packages touch. The approved design
  contract of 2026-12-09 (8px rhythm, one solid primary per view, soft badges, outline row
  actions, ghost cancels) stays binding.

## Constraints

- **Secrets never leak (binding):** before C ships, audit every `tracing::` call site in
  the workspace for secret material (admin token, plaintext secrets). The login handler
  must never log the token. Anything found: redact or remove in the same commit. The logs
  endpoint sits behind the existing `ui_auth` middleware like all `/v1/ui/*`.
- **UI polling convention:** never `setInterval`; await-then-schedule (the pattern used by
  BucketsPanel/DeleteJobView). Rates for B use deltas between consecutive polls held in a
  ref.
- **Backend contract style:** TS types verified field-by-field against the serde structs
  (repo convention — see the comments in `ui/src/types.ts`).
- Heavy-load machine: known environmental e2e flakes are solo-verified + recorded, never
  chased.
- Delivery: one branch `feat/admin-ui-observability`, three logical commits (A, B, C),
  each with its own tests green. Operator decides merge/push after visual review.

## Approaches considered

- **A only (observability light + icons)** — frontend-only, fastest, but the operator
  explicitly asked for metrics and logs too. Rejected as whole wave.
- **B/C first** — backend work before the visual foundation. Rejected: A defines the
  dashboard + icon language that B and C mount into.
- **A → B → C in one wave (chosen)** — A first (no backend risk, fastest visible win),
  B second (metrics registry + tab), C third (log ring buffer + tab). Each package ships
  as its own commit with tests.

## Work package A — Dashboard + icons (frontend only)

### A1. Sync the status contract (`ui/src/types.ts`)

`StatusResponse` currently has `buckets: number | null` and lacks `shards`,
`shard_map_version`, `config_leader`, `meta_stats`, `gc_health`. Update field-by-field
against `crates/nodaric-node/src/http.rs` (comment citing the struct, per repo
convention). Add:

- `BucketStatus` — `name`, `factor`, `owner`, `created_at` (seconds; x1000 for display).
- `MetaStatEntry` — `group_id`, `size_bytes`, `writes_1s`.
- `GcHealthStatus` — `state` ("healthy" | "frozen"), `consecutive_failures` (map
  cause → count), `last_error`, `last_success_ms`.
- `members[].state` is already typed `"alive" | "suspect" | "dead"` — keep.

### A2. Status view dashboard (`App.tsx`, `StatusTable.tsx`)

- Title layer stays ("Status" + "Cluster health and member weights").
- Row of four overview cards (Tabler `.card`, one row, `row` + `col`):
  1. **Objects** — `status.objects` (null → "—").
  2. **Shards** — `status.shards`, subtitle "Config v{shard_map_version}".
  3. **Leader** — `config_leader` node id; null → "Not elected" (no `[raft]`) with muted
     guidance.
  4. **Chunk-GC** — `gc_health.state` soft badge (healthy → `bg-success-lt`, frozen →
     `bg-warning-lt`) + last-success time; null (follower) → guidance "Leader only".
- Member table: the row whose `node_id` equals `config_leader` gets a `bg-primary-lt`
  "leader" badge; `state` becomes a soft badge (alive → `bg-success-lt`, suspect →
  `bg-warning-lt`, dead → `bg-danger-lt`).
- **Write rates** section: `meta_stats` list — per group: formatted size + `writes_1s`.
  Null (follower / no raft) → guidance text "Available on the config leader".
- Writability badge and uptime/version stay where they are (topbar meta already shows
  Node/Version/Uptime).

### A3. Icons — extension of the existing baseline (`@tabler/icons-react` v3)

**Baseline (already shipped, keep unchanged):** sidebar nav (Status → `IconActivity`,
Rebuild → `IconRefresh`, Buckets → `IconDatabase`, Users → `IconUsers`, size 18) and the
theme toggle (`IconSun`/`IconMoon`). No gratuitous swaps — the builder may refine a
single nav glyph only if the current one is genuinely wrong for the view.

**New in A3 (the actual work):**

- View headers: matching icon next to each h2 (size 20, `text-secondary`): Status →
  `IconActivity`, Rebuild → `IconRefresh`, Buckets → `IconDatabase`, Users → `IconUsers`,
  Metrics → `IconChartHistogram`, Logs → `IconFileText`.
- Buttons (icon + text, never icon-only): Create → `IconPlus`; Delete → `IconTrash`;
  Revoke → `IconBan`; Upload → `IconUpload`; Download → `IconDownload`; Copy → `IconCopy`;
  Refresh / Load more → `IconRefresh`; logout → `IconLogout`.
- States: success → `IconCheck`, danger → `IconX`, warning → `IconAlertTriangle` (GC card,
  secret-once alert, delete dialogs).
- Empty states: one muted icon (size 32) above the guidance text (e.g. `IconBucketOff`,
  `IconUsersGroup`).
- Rules: stroke icons inherit `currentColor` — dark-mode safe. Icons are decorative →
  `aria-hidden="true"`; the accessible name comes from the text label (accessibility
  contract).

### A4. Relative timestamps

- Small helper `timeAgo(epochMs)` in a shared util: "just now", "5 min ago", "3 h ago",
  "2 d ago", beyond that the absolute date. Used for: bucket `created_at` (BucketsPanel),
  user/secret `created_ms` (UsersPanel), GC `last_success_ms`, rebuild history
  `finished_ms`. FileBrowser `last_modified` stays ISO — object rows are data, not
  narrative.

### A tests

- StatusTable.test: leader badge, state badges. New Status cards tests (objects/shards/
  leader/GC render; follower guidance text). App.test: the NEW header/button icons render
  as aria-hidden SVGs (nav icons + theme toggle are the pre-existing baseline — assert
  the additions, not the baseline), skip link intact. `timeAgo` unit tests. Gates:
  vitest, tsc, build.

## Work package B — Request metrics (backend + UI)

### B1. Registry (`crates/nodaric-s3/src/metrics.rs`, new)

`MetricsRegistry` — Arc-shareable counter store: `Mutex<HashMap<(String bucket, OpClass,
StatusClass), u64>>` plus totals.

- `OpClass` (serde snake_case): one class per S3 operation the route table exposes —
  `list_buckets`, `create_bucket`, `delete_bucket`, `head_bucket`, `list_objects`,
  `get_object`, `put_object`, `delete_object`, `delete_objects` (bucket POST ?delete),
  `multipart`, `other`. Builder finalizes the enum against the route table.
- `StatusClass`: `ok` (2xx/3xx) | `client_err` (4xx) | `server_err` (5xx).
- Methods: `record(bucket, op, status)`, `snapshot() -> MetricsSnapshot` (serde,
  snake_case, `since_ms` = registry creation). RAM only; reset on restart (documented).

### B2. Middleware (`crates/nodaric-s3/src/routes.rs`)

- `metrics_record` tower middleware, mounted as the OUTERMOST layer of `s3_router`
  (before `sigv4_auth`, so 403/503 also count). Classification from method + path + query,
  mirroring the route table: `/` GET → list_buckets; `/{bucket}` PUT → create_bucket,
  DELETE → delete_bucket, HEAD → head_bucket, GET `?list-type=2` → list_objects,
  POST `?delete` → delete_objects; `/{bucket}/{*key}` GET → get_object, HEAD → head_object,
  PUT → put_object (or multipart on `?uploads`/`?partNumber`), DELETE → delete_object,
  POST → multipart/other. The `/v1/s3/...` flat prefix maps identically.
- `s3_router(backend, metrics: Arc<MetricsRegistry>)` — new parameter. `runtime.rs`
  builds the registry and passes it to both `s3_router` and the UI endpoint.

### B3. Endpoint (nodaric-node UI plane)

- `GET /v1/ui/metrics` (behind `ui_auth`) → `MetricsSnapshot`: per bucket, op counts by
  status class + totals; `since_ms`. Local node only (S3 port and UI port are the same
  process); no fan-out.

### B4. UI Metrics tab

- New sidebar entry "Metrics" (`IconChartHistogram`), view title layer like the others.
- Table per bucket: total ops, then GET / PUT / DELETE / LIST / OTHER / ERRORS columns.
- Rate line: ops/sec = delta between consecutive polls / elapsed seconds, deltas held in a
  ref; the first poll shows counts only ("measuring…").
- Polling: await-then-schedule every 5 s while the tab is visible (repo convention: no
  `setInterval`), stopped when the tab is left. Manual Refresh button.
- Empty state: "No S3 requests recorded yet — requests to the S3 port are counted here.
  Counters reset on restart."

### B tests

- Rust: registry unit tests (record/snapshot, status classes); middleware classification
  table-driven tests (path+method+query → op); http.rs endpoint test (auth required,
  shape). UI: MetricsPanel tests (render from stubbed fetch, delta rate, empty state).
- e2e: one test — SigV4 PUT+GET, then `GET /v1/ui/metrics` shows the counts (respect the
  load-flake rules).

## Work package C — Log viewer (backend + UI)

### C1. Capture layer (nodaric-node)

- New `tracing_subscriber::Layer`: pushes
  `LogEntry { ts_ms, level, target, message, fields }` into a shared
  `Arc<Mutex<VecDeque<LogEntry>>>` (capacity 500, oldest evicted).
- **Fields are captured, not dropped (ruling from the builder check — my call):** several
  call sites carry operationally important values in tracing *fields*, e.g.
  `cli.rs` `tracing::info!(node = %…, rpc = %…, ui = %…, "started")` and `ui/auth.rs`
  lockout warn with `ip` + `blocked_until_ms`. Message-only capture would render those
  rows as bare "started". The layer formats each field as `key=value` (Display form,
  space-joined) into the `fields: String` (empty when the event has none); the UI renders
  it as muted text after the message (C3). No secret material may enter `fields` — the
  leak audit below covers fields too.
- Installed in `main.rs` on the existing fmt subscriber (`.with(...)`); the Arc flows into
  `cli::run` → `AppState` → the UI route.
- **Leak audit (binding, before C ships):** grep every `tracing::` call site in the
  workspace for token/plaintext-secret material (message AND field values). Current scan
  shows only UI error strings and addresses/IPs; verify fully during implementation.
  Anything found: redact or remove in the same commit.

### C2. Endpoint (nodaric-node UI plane)

- `GET /v1/ui/logs?level=info|warn|error&contains=<text>&limit=<n>` (behind `ui_auth`;
  default limit 100, max 500) → `{ entries: LogEntry[] }`, newest first. `contains` =
  case-insensitive substring over message + target.

### C3. UI Logs tab

- New sidebar entry "Logs" (`IconFileText`), view title layer.
- Controls: level select (All / Info / Warn / Error), search input, Refresh button.
- List rows: timestamp (HH:MM:SS), level badge (info → `bg-info-lt`, warn →
  `bg-warning-lt`, error → `bg-danger-lt`), target (muted, small), message — and the
  captured `fields` string as muted text right after the message (e.g.
  `started  node=abc123 rpc=127.0.0.1:7000 ui=127.0.0.1:7002`). Newest first, no
  auto-scroll. `contains` search also matches the fields text.
- Empty/error states follow the A conventions.

### C tests

- Rust: ring-buffer layer tests (capacity eviction, level filter, **field capture** —
  an event with fields yields the formatted `key=value` string, an event without yields
  an empty string); endpoint tests (auth, filters, limit, order). UI: LogsPanel tests
  (render incl. fields text, filter via stubbed fetch, search).
- No e2e required (observational surface; unit + endpoint tests suffice).

## What's left to the builder

- Final `OpClass` enum wording in B1 (align with the route table's operation set).
- Card guidance wording for leader-only fields (spec gives the intent; builder finalizes).
- Icon component names for the NEW icons from the installed package (verify against
  `@tabler/icons-react` v3 exports; the baseline icons in App.tsx stay).
- If the log audit finds secret material at a call site: fix in the same commit as C1,
  noted in the commit message.

## Rulings from the builder check (settled in-conversation, marked here)

1. **Log rows capture field values** (C1): formatted `key=value` strings into
   `LogEntry.fields`, rendered muted after the message. Reason: verified call sites
   (`cli.rs` "started" with node/rpc/ui, `ui/auth.rs` lockout with ip) carry their
   important values in fields; message-only would lose them. Operator may override on
   reading.
2. **Icon baseline is the shipped nav set** (A3): the doc's earlier "unused anywhere"
   claim was wrong — nav icons + theme toggle exist since the Tabler foundation. A3 =
   extension (headers/buttons/states/empty states), tests assert the additions.

## Sequencing and delivery

- One branch `feat/admin-ui-observability`, three commits (A, B, C), each gates green:
  vitest, tsc, `cargo test --workspace`, `npm run build`. e2e only where B adds one.
- Operator decides merge/push after visual review (their machine: `git pull` +
  `./scripts/dev-cluster.sh` + hard reload).