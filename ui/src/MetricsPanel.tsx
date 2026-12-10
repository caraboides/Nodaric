import { useEffect, useRef, useState } from "react";
import { IconChartHistogram } from "@tabler/icons-react";
import { uiJson } from "./ui-api";
import type { BucketMetrics, MetricsSnapshot } from "./types";

/** The op columns of the table — each S3 op class maps to exactly one
 *  column (design 2026-12-09, package B). Errors sum client+server across
 *  ALL ops (not just the listed ones). */
const OP_COLUMNS: { label: string; ops: string[] }[] = [
  { label: "GET", ops: ["get_object"] },
  { label: "PUT", ops: ["put_object"] },
  { label: "DELETE", ops: ["delete_object", "delete_objects"] },
  { label: "LIST", ops: ["list_objects", "list_buckets"] },
  {
    label: "OTHER",
    ops: [
      "create_bucket",
      "delete_bucket",
      "head_bucket",
      "head_object",
      "multipart",
      "other",
    ],
  },
];

const POLL_MS = 5000;

function opCount(b: BucketMetrics, ops: string[]): number {
  return ops.reduce((sum, op) => {
    const c = b.by_op[op];
    return sum + (c ? c.ok + c.client_err + c.server_err : 0);
  }, 0);
}

function errorCount(b: BucketMetrics): number {
  return Object.values(b.by_op).reduce(
    (sum, c) => sum + (c ? c.client_err + c.server_err : 0),
    0,
  );
}

/** Metrics tab (design 2026-12-09, package B): per-bucket S3 request
 *  counters from GET /v1/ui/metrics. Rates are deltas between consecutive
 *  polls (held in a ref) — the first poll shows counts only ("measuring…",
 *  never NaN). Polling: await-then-schedule (house convention, never
 *  setInterval), stopped on unmount. RAM counters reset on restart. */
export function MetricsPanel() {
  const [snap, setSnap] = useState<MetricsSnapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [rates, setRates] = useState<Record<string, number | null>>({});
  const prev = useRef<Record<string, { ops: number; at: number }>>({});

  useEffect(() => {
    let cancelled = false;
    let timer = 0;
    const load = async () => {
      try {
        const data = await uiJson<MetricsSnapshot>("/v1/ui/metrics");
        if (!cancelled) {
          const now = Date.now();
          const next: Record<string, number | null> = {};
          for (const b of data.buckets) {
            const p = prev.current[b.bucket];
            if (p) {
              const elapsed = (now - p.at) / 1000;
              next[b.bucket] = elapsed > 0 ? (b.total - p.ops) / elapsed : null;
            } else {
              next[b.bucket] = null; // first sighting — measuring
            }
            prev.current[b.bucket] = { ops: b.total, at: now };
          }
          setRates(next);
          setSnap(data);
          setError(null);
        }
      } catch (e) {
        // Transient errors keep the polling running — last state visible.
        if (!cancelled) setError(e instanceof Error ? e.message : String(e));
      }
      if (!cancelled) timer = window.setTimeout(load, POLL_MS);
    };
    load();
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, []);

  if (error && snap === null) {
    return <p className="text-danger">Metrics unreachable: {error}</p>;
  }
  if (snap === null) {
    return <p className="text-secondary">Loading metrics…</p>;
  }
  if (snap.buckets.length === 0) {
    return (
      <div data-testid="metrics-empty" className="text-secondary py-3 d-flex align-items-center gap-2">
        <IconChartHistogram aria-hidden="true" size={32} />
        <p className="mb-0">
          No S3 requests recorded yet — requests to the S3 port are counted here. Counters reset
          on restart.
        </p>
      </div>
    );
  }

  return (
    <>
      {error && <p className="text-danger">Metrics fetch error: {error}</p>}
      <table className="table table-striped">
        <thead>
          <tr>
            <th>Bucket</th>
            <th>Total</th>
            {OP_COLUMNS.map((c) => (
              <th key={c.label}>{c.label}</th>
            ))}
            <th>Errors</th>
            <th>Rate</th>
          </tr>
        </thead>
        <tbody>
          {snap.buckets.map((b) => (
            <tr key={b.bucket} data-testid={`metrics-row-${b.bucket}`}>
              <td>{b.bucket}</td>
              <td>{b.total}</td>
              {OP_COLUMNS.map((c) => (
                <td key={c.label}>{opCount(b, c.ops)}</td>
              ))}
              <td>{errorCount(b)}</td>
              <td>
                {rates[b.bucket] === null || rates[b.bucket] === undefined
                  ? "measuring…"
                  : `${(rates[b.bucket] as number).toFixed(1)} ops/s`}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}