import { useEffect, useState } from "react";
import { IconAlertTriangle, IconShieldHalf } from "@tabler/icons-react";
import type { RebuildReport, StatusResponse } from "./types";

/** EC-hybrid plan, Task 11 — the "Erasure coding" card of the Status view.
 *
 *  Transparency -> trust (binding design principle): the card makes the
 *  internal data protection visible and understandable — the operator sees
 *  the system protecting their data (healthy/repairing badges, tolerance,
 *  efficiency as a benefit) and knows when it is vulnerable (a loud red
 *  state while degraded stripes have no rebuild target). Plain English,
 *  soft badges (bg-*-lt), decorative icons aria-hidden with a text label,
 *  8px rhythm — the design contract of 2026-12-09.
 *
 *  Data sources (no second detection path):
 *  - degraded stripes + repair jobs: GET /api/v1/rebuild (the Task 5/6
 *    `degraded_ec_no_target` signal — one source of truth).
 *  - bucket protection + physical bytes: GET /v1/status (already polled by
 *    the app; `chunk_bytes` + `buckets[].protection` are Task 11 fields).
 */

/** Poll tick: ~2 s sequential (await-then-schedule — the same mandatory
 *  rule as RebuildPanel: the rebuild endpoint blocks during a detection
 *  pass at the queue lock. The Status and Rebuild tabs are never open at
 *  the same time, so at most one poller per endpoint exists. */
const POLL_MS = 2000;

/** Same shape as the StatusTable house formatter (plus GiB — chunk stores
 *  grow past MiB). */
function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${Math.floor(n / 1024)} KiB`;
  if (n < 1024 * 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(n / (1024 * 1024 * 1024)).toFixed(1)} GiB`;
}

/** EC(k,m) overhead ratio as text: physical = (k+m)/k of logical.
 *  "1.5" / "2" / "1.33" — trimmed, never a raw float dump. */
function overheadRatio(k: number, m: number): string {
  const r = (k + m) / k;
  if (Number.isInteger(r)) return String(r);
  return r.toFixed(2).replace(/0+$/, "").replace(/\.$/, "");
}

/** Distinct EC protections (k,m) across the buckets, first-seen order. */
function ecProtections(status: StatusResponse): { k: number; m: number }[] {
  const out: { k: number; m: number }[] = [];
  for (const b of status.buckets) {
    if ("Erasure" in b.protection) {
      const { k, m } = b.protection.Erasure;
      if (!out.some((e) => e.k === k && e.m === m)) out.push({ k, m });
    }
  }
  return out;
}

/** Distinct replication factors across the buckets, first-seen order. */
function replicationFactors(status: StatusResponse): number[] {
  const out: number[] = [];
  for (const b of status.buckets) {
    if ("Replication" in b.protection && !out.includes(b.protection.Replication.factor)) {
      out.push(b.protection.Replication.factor);
    }
  }
  return out;
}

/**
 * Pure rendering: health/risk (the primary line), read tolerance and
 * storage efficiency — for tests directly playable with status + report.
 * `report === null` means the rebuild telemetry has not answered yet
 * (loading or unreachable): the health line guides, the other sections
 * still render from the status.
 */
export function EcStatusCard({
  status,
  report,
  error,
}: {
  status: StatusResponse;
  report: RebuildReport | null;
  error?: string | null;
}) {
  const degraded = report?.degraded_ec_no_target.length ?? 0;
  const rebuilding = report?.jobs.length ?? 0;
  const ec = ecProtections(status);
  const rep = replicationFactors(status);

  return (
    <div className="card mb-4" data-testid="ec-status-card">
      <div className="card-body">
        <div className="text-secondary small mb-2 d-flex align-items-center gap-1">
          <IconShieldHalf aria-hidden="true" size={16} /> Erasure coding
        </div>

        {/* Health / risk — the primary line (safety-critical). */}
        {report === null ? (
          <p className="text-secondary mb-2" data-testid="ec-health-unknown">
            {error
              ? `Health unknown — rebuild telemetry unreachable (${error}).`
              : "Loading health…"}
          </p>
        ) : degraded > 0 ? (
          <div
            className="bg-danger-lt rounded d-flex align-items-start gap-2 p-3 mb-2"
            role="alert"
            data-testid="ec-risk"
          >
            <IconAlertTriangle aria-hidden="true" size={18} className="text-danger flex-shrink-0" />
            <div>
              <p className="mb-1 fw-semibold">
                {degraded} {degraded === 1 ? "stripe is" : "stripes are"} degraded — one more
                node failure loses data.
              </p>
              <p className="mb-0">
                No rebuild target — a separate node is needed. The data stays safe until one
                more node fails.
              </p>
            </div>
          </div>
        ) : rebuilding > 0 ? (
          <p className="mb-2 d-flex align-items-center gap-2">
            <span className="badge bg-info-lt">repairing</span>
            <span>
              The system is repairing itself — {rebuilding}{" "}
              {rebuilding === 1 ? "shard is" : "shards are"} rebuilding.
            </span>
          </p>
        ) : (
          <p className="mb-2 d-flex align-items-center gap-2">
            <span className="badge bg-success-lt">healthy</span>
            <span>All stripes healthy — no shard is missing.</span>
          </p>
        )}

        {/* Read tolerance — what the protection actually buys. */}
        <div className="mb-2">
          <div className="text-secondary small mb-1">Read tolerance</div>
          {ec.length === 0 ? (
            <div className="text-secondary">
              No erasure-coded buckets yet — protection is set per bucket.
            </div>
          ) : (
            ec.map(({ k, m }) => (
              <div key={`tol-${k}-${m}`}>
                EC({k},{m}): survives {m} {m === 1 ? "node loss" : "node losses"}
              </div>
            ))
          )}
        </div>

        {/* Storage efficiency — the overhead as a benefit, never a raw dump.
            A live logical-vs-physical ratio needs an object-register scan
            (expensive) — deferred; the ratio comes from the protection
            config, the physical bytes from this node's chunk store. */}
        <div>
          <div className="text-secondary small mb-1">Storage efficiency</div>
          {ec.map(({ k, m }) => {
            const ratio = (k + m) / k;
            const saves = Math.round((1 - ratio / 3) * 100);
            return (
              <div key={`eff-${k}-${m}`}>
                EC({k},{m}): {overheadRatio(k, m)}× storage
                {saves > 0 ? ` — saves ${saves}% vs 3 copies` : ""}
              </div>
            );
          })}
          {rep.map((f) => (
            <div key={`rep-${f}`}>Replication ×{f}: every object stored {f} times</div>
          ))}
          {ec.length === 0 && rep.length === 0 && (
            <div className="text-secondary">No buckets yet.</div>
          )}
          {status.chunk_bytes !== null && (
            <div className="text-secondary">
              On this node: {formatBytes(status.chunk_bytes)} of chunk data
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

/**
 * Polling container: fetches /api/v1/rebuild sequentially (~2 s,
 * await-then-schedule like the status page and RebuildPanel). The card
 * itself renders without a report (health line guides instead of
 * crashing) — tolerance + efficiency come from the status the app
 * already polls.
 */
export function EcStatusPanel({ status }: { status: StatusResponse }) {
  const [report, setReport] = useState<RebuildReport | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    let timer = 0;
    const load = async () => {
      try {
        const res = await fetch("/api/v1/rebuild");
        if (!res.ok) throw new Error(String(res.status));
        const data = (await res.json()) as RebuildReport;
        if (!cancelled) {
          setReport(data);
          setError(null);
        }
      } catch (e) {
        if (!cancelled) setError(String(e));
      }
      // Sequential: the next poll is scheduled only after this answer.
      if (!cancelled) timer = window.setTimeout(load, POLL_MS);
    };
    load();
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, []);

  return <EcStatusCard status={status} report={report} error={error} />;
}