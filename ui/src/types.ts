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
