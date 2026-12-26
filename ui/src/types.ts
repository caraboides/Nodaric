export interface MemberInfo {
  node_id: string;
  addr: string;
  state: "alive" | "suspect" | "dead";
  metadata_weight: number;
  data_weight: number;
}

export interface StatusResponse {
  node_id: string;
  cluster_id: string;
  version: string;
  uptime_s: number;
  writable: boolean;
  buckets: BucketStatus[];
  objects: number | null;
  members: MemberInfo[];
  shards: number;
  shard_map_version: number;
  config_leader: string | null;
  meta_stats: MetaStatEntry[] | null;
  gc_health: GcHealthStatus | null;
  /** EC-hybrid plan, Task 11: physical chunk bytes on THIS node's disk
   *  (chunk files only — tmp does not count). null without [raft] — no
   *  local data plane (like the other raft-bound fields). */
  chunk_bytes: number | null;
}

// /v1/status sub-structures — field by field against crates/nodaric-node/
// src/http.rs (BucketStatus, MetaStatEntry, GcHealthStatus; watcher view
// <= 2 s old). consecutive_failures keys are the GcAbortCause variants
// (serde snake_case).
export interface BucketStatus {
  name: string;
  factor: number;
  owner: string;
  /** Epoch SECONDS (register writes seconds — x1000 for display). */
  created_at: number;
  /** EC-hybrid plan, Task 7/11: data protection (externally tagged serde —
   *  `{Erasure:{k,m}}` / `{Replication:{factor}}`); the Status view's
   *  "Erasure coding" card derives tolerance + efficiency from it. */
  protection: UiBucketProtection;
}

export interface MetaStatEntry {
  group_id: number;
  size_bytes: number;
  writes_1s: number;
}

export interface GcHealthStatus {
  state: "healthy" | "frozen";
  consecutive_failures: Record<string, number>;
  last_error: string | null;
  last_success_ms: number | null;
}

// ---------------------------------------------------------------------------
// design 2026-12-09, package B: request metrics (GET /v1/ui/metrics).
// Field by field against crates/nodaric-s3/src/metrics.rs verified
// (MetricsSnapshot / BucketMetrics / OpCounts; op keys are the serde
// snake_case OpClass variants). RAM only — counters reset on restart.
// ---------------------------------------------------------------------------

export interface OpCounts {
  ok: number;
  client_err: number;
  server_err: number;
}

export interface BucketMetrics {
  bucket: string;
  total: number;
  by_op: Partial<Record<string, OpCounts>>;
}

export interface MetricsSnapshot {
  since_ms: number;
  buckets: BucketMetrics[];
}

// ---------------------------------------------------------------------------
// design 2026-12-09, package C: node log ring (GET /v1/ui/logs).
// Field by field against crates/nodaric-node/src/logring.rs verified
// (LogEntry; `fields` is the captured tracing fields as key=value text,
// empty when the event has none). RAM only — resets on restart.
// ---------------------------------------------------------------------------

export interface LogEntry {
  ts_ms: number;
  level: string;
  target: string;
  message: string;
  fields: string;
}

export interface LogsAnswer {
  entries: LogEntry[];
}

// ---------------------------------------------------------------------------
// plan 3, task 17: rebuild telemetry (GET /api/v1/rebuild) — contract task-16
// §1, field by field against rebuild.rs (JobReport/HistoryEntry/RebuildReport)
// and the handler (node/http.rs `rebuild`) verified.
// ---------------------------------------------------------------------------

/** Job state (contract: serde enum with `rename_all = "lowercase"`). */
export type RebuildJobState = "queued" | "running" | "done" | "failed";

/**
 * One rebuild job. `object` is the SM row key (`bucket\0key`, NUL-
 * separated) as hex; `to` the 32-char hex node id; `from` the
 * source addresses (worker-observed, if `sources_observed`, else
 * detection time). `pct` is clamped to [0, 100] (ledger M4 — display
 * side follows the ACTUAL state, no monotonicity assumption).
 */
export interface RebuildJob {
  id: number;
  from: string[];
  to: string;
  chunk_hex: string;
  object: string;
  bytes_total: number;
  bytes_done: number;
  mb_per_s: number;
  pct: number;
  eta_s: number;
  state: RebuildJobState;
  attempts: number;
  sources_observed: boolean;
}

/** History entry: job fields (flattened) + duration + finish time (ms since epoch). */
export interface RebuildHistoryEntry extends RebuildJob {
  duration_s: number;
  finished_ms: number;
}

/**
 * One EC stripe degraded with no rebuild target (m=1 cliff — Task 6 alarm,
 * serde `DegradedEcNoTarget`): a shard owner is dead/missing and no
 * disjoint target exists — the stripe stays degraded until the dead node
 * rejoins or a new node joins. `object_key`/`shard` hex, `missing_owner`
 * the 32-char hex node id.
 */
export interface DegradedEcNoTarget {
  object_key: string;
  shard: string;
  missing_owner: string;
}

/**
 * Telemetry report: `coordinator` = address of the config leader (null without
 * [raft]); `jobs` = only active (queued/running); `history` = the last 20
 * done/failed, newest first. On followers the pointer pattern:
 * `coordinator` set, `jobs`/`history` empty. The same job id can reappear
 * in `jobs` after a failed history entry (retry) — never
 * simultaneously in both lists (ledger M3, Task-16 review).
 * `degraded_ec_no_target` = the m=1 cliff alarm (Task 6): EC stripes with a
 * missing shard and no rebuild target — non-empty means the system is
 * vulnerable (one more node failure loses data).
 */
export interface RebuildReport {
  coordinator: string | null;
  jobs: RebuildJob[];
  history: RebuildHistoryEntry[];
  degraded_ec_no_target: DegradedEcNoTarget[];
}

// ---------------------------------------------------------------------------
// Plan 4, Task 7: UI contracts (Task-3 auth, Task-4 buckets, Task-6 delete jobs).
// Field by field against the serde structures in crates/nodaric-node/src/ui/
// (buckets.rs List-Response, deletes.rs DeleteJob) verified.
// ---------------------------------------------------------------------------

/** Bucket row of the UI list (GET /v1/ui/buckets — bare array, sorted). */
/** Task 7: data protection per bucket — the server sends the `BucketProtection`
 *  serde shape (externally tagged enum): `{Erasure:{k,m}}` or
 *  `{Replication:{factor}}`. */
export type UiBucketProtection =
  | { Erasure: { k: number; m: number } }
  | { Replication: { factor: number } };

export interface UiBucket {
  name: string;
  factor: number;
  owner: string;
  /** Epoch ms (register entry in seconds x 1000 — Task-4 decision). */
  created_at_ms: number;
  /** Task 7: the list carries the protection (the badge reads it). */
  protection: UiBucketProtection;
}

/** Kind of a delete job (serde snake_case: bucket_recursive | folder). */
export type UiDeleteJobKind = "bucket_recursive" | "folder";

/** Lifecycle of a delete job (serde snake_case). */
export type UiDeleteJobState = "queued" | "running" | "done" | "failed" | "cancelled";

/**
 * One delete job (Task-6 contract — DeleteJob structure 1:1). `deleted_keys`
 * is the honest actual state (updated per batch) and can under
 * concurrent writes exceed `total_keys` (ledger M4) — the display
 * clamps the progress to [0, 100], the raw numbers stay honest.
 */
export interface UiDeleteJob {
  id: string;
  kind: UiDeleteJobKind;
  bucket: string;
  /** `""` for bucket_recursive; `"<folder>/"` for folder (incl. marker). */
  prefix: string;
  state: UiDeleteJobState;
  deleted_keys: number;
  total_keys: number;
  /** Human text on `failed`, else null. */
  error: string | null;
  /** Epoch ms at job creation. */
  started_ms: number;
}

// ---------------------------------------------------------------------------
// plan 4, task 8: UI object listing (task-5 contract — GET
// /v1/ui/buckets/{name}/objects). Field by field against objects.rs verified.
// ---------------------------------------------------------------------------

/**
 * One object row of the listing. Keys come WITHOUT `bucket\0` prefix (reverse
 * mapping of the merge engine). `last_modified_ms` is already milliseconds
 * (the object register writes ms — NO x1000 conversion like the bucket-
 * `created_at`, Task-5 decision).
 */
export interface UiObjectEntry {
  key: string;
  size: number;
  last_modified_ms: number;
  etag: string;
}

/**
 * Page answer of the listing. `truncated` + `next_start_after` are the
 * pagination cursor (`start_after` of the next call); null if not
 * trunciert.
 */
export interface UiObjectList {
  entries: UiObjectEntry[];
  common_prefixes: string[];
  truncated: boolean;
  next_start_after: string | null;
}

// ---------------------------------------------------------------------------
// User management Task 7: UI users + their secrets (Task-6 contract —
// GET /v1/ui/users). Secrets never leak: the list shows the constant mask
// only; the plaintext appears ONCE in the create answer. The wire status
// is lowercase ("active"/"revoked" — ui/users.rs); the panel shows the
// labels "Active"/"Revoked".
// ---------------------------------------------------------------------------

/** One user row of the UI list. */
export interface UiUser {
  name: string;
  /** Epoch ms at creation. */
  created_ms: number;
}

/** One secret row of the UI list. `secret_masked` is the constant mask —
 *  NEVER the plaintext (that exists once, at create). */
export interface UiSecret {
  access_key: string;
  secret_masked: string;
  /** Owner: a user name, or "default" for the implicit account. */
  owner: string;
  status: "active" | "revoked";
  /** Epoch ms at creation. */
  created_ms: number;
  label: string;
}

/** Answer of GET /v1/ui/users: users + their secrets (masked). */
export interface UiUserList {
  users: UiUser[];
  secrets: UiSecret[];
}
