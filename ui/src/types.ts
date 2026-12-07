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
  buckets: number | null;
  objects: number | null;
  members: MemberInfo[];
}

// ---------------------------------------------------------------------------
// Plan 3, Task 17: Rebuild-Telemetrie (GET /api/v1/rebuild) — Vertrag Task-16
// §1, Feld fuer Feld gegen rebuild.rs (JobReport/HistoryEntry/RebuildReport)
// und den Handler (node/http.rs `rebuild`) verifiziert.
// ---------------------------------------------------------------------------

/** Job-State (Vertrag: serde-Enum mit `rename_all = "lowercase"`). */
export type RebuildJobState = "queued" | "running" | "done" | "failed";

/**
 * Ein Rebuild-Job. `object` ist der SM-Zeilen-Key (`bucket\0key`, NUL-
 * getrennt) als Hex; `to` der 32-stellige Hex-NodeId; `from` die
 * Source-Adressen (worker-beobachtet, wenn `sources_observed`, sonst
 * Erkennungs-Zeit). `pct` ist auf [0, 100] geklemmt (Ledger M4 — Darstellungs-
 * seite folgt dem IST-Stand, keine Monotonie-Annahme).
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

/** Historie-Eintrag: Job-Felder (geflatten) + Dauer + Abschlusszeit (ms seit Epoch). */
export interface RebuildHistoryEntry extends RebuildJob {
  duration_s: number;
  finished_ms: number;
}

/**
 * Telemetrie-Report: `coordinator` = Adresse des Config-Leaders (null ohne
 * [raft]); `jobs` = nur aktive (queued/running); `history` = die letzten 20
 * done/failed, neueste zuerst. Auf Followern das Pointer-Muster:
 * `coordinator` gesetzt, `jobs`/`history` leer. Dieselbe Job-ID kann nach
 * einem failed-Historie-Eintrag wieder in `jobs` auftauchen (Retry) — nie
 * gleichzeitig in beiden Listen (Ledger M3, Task-16-Review).
 */
export interface RebuildReport {
  coordinator: string | null;
  jobs: RebuildJob[];
  history: RebuildHistoryEntry[];
}

// ---------------------------------------------------------------------------
// Plan 4, Task 7: UI-Vertraege (Task-3-Auth, Task-4-Buckets, Task-6-Loesch-Jobs).
// Feld fuer Feld gegen die serde-Strukturen in crates/nodaric-node/src/ui/
// (buckets.rs List-Response, deletes.rs DeleteJob) verifiziert.
// ---------------------------------------------------------------------------

/** Bucket-Zeile der UI-List (GET /v1/ui/buckets — nacktes Array, sortiert). */
export interface UiBucket {
  name: string;
  factor: number;
  owner: string;
  /** Epoch-ms (Register-Eintrag in Sekunden x 1000 — Task-4-Entscheidung). */
  created_at_ms: number;
}

/** Art eines Loesch-Jobs (serde snake_case: bucket_recursive | folder). */
export type UiDeleteJobKind = "bucket_recursive" | "folder";

/** Lebenszyklus eines Loesch-Jobs (serde snake_case). */
export type UiDeleteJobState = "queued" | "running" | "done" | "failed" | "cancelled";

/**
 * Ein Loesch-Job (Task-6-Vertrag — DeleteJob-Struktur 1:1). `deleted_keys`
 * ist der ehrliche Ist-Stand (je Batch fortgeschrieben) und kann unter
 * Concurrent Writes `total_keys` uebersteigen (Ledger M4) — die Anzeige
 * klemmt den Fortschritt auf [0, 100], die Rohezahlen bleiben ehrlich.
 */
export interface UiDeleteJob {
  id: string;
  kind: UiDeleteJobKind;
  bucket: string;
  /** `""` bei bucket_recursive; `"<ordner>/"` bei folder (inkl. Marker). */
  prefix: string;
  state: UiDeleteJobState;
  deleted_keys: number;
  total_keys: number;
  /** Menschatext bei `failed`, sonst null. */
  error: string | null;
  /** Epoch-ms bei Job-Anlage. */
  started_ms: number;
}

// ---------------------------------------------------------------------------
// Plan 4, Task 8: UI-Objekt-Listing (Task-5-Vertrag — GET
// /v1/ui/buckets/{name}/objects). Feld fuer Feld gegen objects.rs verifiziert.
// ---------------------------------------------------------------------------

/**
 * Eine Objekt-Zeile des Listings. Keys kommen OHNE `bucket\0`-Praefix (Rueck-
 * mapping der Merge-Engine). `last_modified_ms` ist bereits Millisekunden
 * (das Objektregister schreibt ms — KEINE x1000-Konversion wie das Bucket-
 * `created_at`, Task-5-Entscheidung).
 */
export interface UiObjectEntry {
  key: string;
  size: number;
  last_modified_ms: number;
  etag: string;
}

/**
 * Seiten-Antwort des Listings. `truncated` + `next_start_after` sind der
 * Pagination-Cursor (`start_after` des naechsten Aufrufs); null wenn nicht
 * trunciert.
 */
export interface UiObjectList {
  entries: UiObjectEntry[];
  common_prefixes: string[];
  truncated: boolean;
  next_start_after: string | null;
}
