import { useCallback, useEffect, useState } from "react";
import { IconFileText, IconRefresh } from "@tabler/icons-react";
import { uiJson } from "./ui-api";
import type { LogEntry, LogsAnswer } from "./types";

const LIMIT = 100;

function logsUrl(level: string, search: string): string {
  let url = `/v1/ui/logs?limit=${LIMIT}`;
  if (level) url += `&level=${level}`;
  if (search) url += `&contains=${encodeURIComponent(search)}`;
  return url;
}

const LEVEL_BADGE: Record<string, string> = {
  INFO: "bg-info-lt",
  WARN: "bg-warning-lt",
  ERROR: "bg-danger-lt",
};

/** Logs tab (design 2026-12-09, package C): the node log stream from
 *  GET /v1/ui/logs. MANUAL refresh (no auto-poll): the level select and
 *  the search (applied on Enter) refetch; Refresh re-runs the current
 *  filters. The ring is RAM-only — it resets on restart. */
export function LogsPanel() {
  const [entries, setEntries] = useState<LogEntry[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [level, setLevel] = useState("");
  const [searchDraft, setSearchDraft] = useState("");
  const [search, setSearch] = useState("");

  const load = useCallback(async (lvl: string, term: string) => {
    try {
      const data = await uiJson<LogsAnswer>(logsUrl(lvl, term));
      setEntries(data.entries);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }, []);

  useEffect(() => {
    load("", "");
  }, [load]);

  return (
    <>
      <div className="mb-3 d-flex flex-wrap align-items-center gap-2">
        <label className="d-flex align-items-center gap-1 mb-0">
          <span className="text-secondary small">Level</span>
          <select
            className="form-select form-select-sm"
            style={{ width: "auto" }}
            aria-label="Level"
            value={level}
            onChange={(e) => {
              const v = e.target.value;
              setLevel(v);
              void load(v, search);
            }}
          >
            <option value="">All</option>
            <option value="info">Info</option>
            <option value="warn">Warn</option>
            <option value="error">Error</option>
          </select>
        </label>
        <input
          className="form-control form-control-sm"
          style={{ maxWidth: 240 }}
          aria-label="Search"
          placeholder="Filter messages…"
          value={searchDraft}
          onChange={(e) => setSearchDraft(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              setSearch(searchDraft);
              void load(level, searchDraft);
            }
          }}
        />
        <button
          type="button"
          className="btn btn-ghost btn-sm d-inline-flex align-items-center gap-1"
          onClick={() => void load(level, search)}
        >
          <IconRefresh aria-hidden="true" size={16} /> Refresh
        </button>
      </div>
      {error && <p className="text-danger">Logs unreachable: {error}</p>}
      {entries === null && !error && <p className="text-secondary">Loading logs…</p>}
      {entries !== null && entries.length === 0 && (
        <div data-testid="logs-empty" className="text-secondary py-3 d-flex align-items-center gap-2">
          <IconFileText aria-hidden="true" size={32} />
          <p className="mb-0">
            No log entries match the current filters. The ring is RAM-only — it resets on
            restart.
          </p>
        </div>
      )}
      {entries !== null &&
        entries.map((e) => (
          <div
            key={`${e.ts_ms}-${e.message}`}
            data-testid={`log-row-${e.ts_ms}`}
            className="d-flex flex-wrap align-items-baseline gap-2 mb-2"
          >
            <span className="text-secondary small">{new Date(e.ts_ms).toLocaleTimeString()}</span>
            <span className={`badge ${LEVEL_BADGE[e.level] ?? "bg-secondary-lt"}`}>{e.level}</span>
            <span className="text-secondary small">{e.target}</span>
            <span>{e.message}</span>
            {e.fields && <span className="text-secondary small">{e.fields}</span>}
          </div>
        ))}
    </>
  );
}