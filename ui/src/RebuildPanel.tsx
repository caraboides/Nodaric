import { useEffect, useState } from "react";
import { IconAlertTriangle } from "@tabler/icons-react";
import type { MemberInfo, RebuildHistoryEntry, RebuildJob, RebuildJobState, RebuildReport } from "./types";
import { timeAgo } from "./time";
import "./rebuild.css";

/** Poll tick: ~2 s sequential (await-then-schedule — mandatory rule ledger T16 review). */
const POLL_MS = 2000;

/** Ring-Geometrie: SVG-Canvas 340x340, Kreisradius 130, Nodes r=16. */
const RING = { size: 340, center: 170, radius: 130, nodeRadius: 16, labelOffset: 30 };

/** Short ID for labels/edges: first 8 hex chars of the 32-char node id. */
function shortId(nodeId: string): string {
  return nodeId.slice(0, 8);
}

const STATE_LABEL: Record<RebuildJobState, string> = {
  queued: "queued",
  running: "running",
  done: "done",
  failed: "failed",
};

const STATE_COLOR: Record<RebuildJobState, string> = {
  queued: "secondary",
  running: "success",
  done: "info",
  failed: "danger",
};

interface RingNode extends MemberInfo {
  x: number;
  y: number;
}

/**
 * Ring geometry: nodes on the circle, sorted by node_id (hex order).
 * Decision (Task-17): /api/v1/status delivers members with node_id+addr —
 * the keyspace_token (BLAKE3(cluster_id||public_key)) is NOT included there.
 * design.md:120-124: the node ring serves only the routing display, it determines
 * no shard boundaries — therefore the node_id order is the legitimate,
 * deterministic placeholder for the token order. Start angle top (-90°),
 * clockwise.
 */
function ringNodes(members: MemberInfo[]): RingNode[] {
  const sorted = [...members].sort((a, b) => (a.node_id < b.node_id ? -1 : a.node_id > b.node_id ? 1 : 0));
  return sorted.map((member, i) => {
    const angle = (2 * Math.PI * i) / sorted.length - Math.PI / 2;
    return {
      ...member,
      x: RING.center + RING.radius * Math.cos(angle),
      y: RING.center + RING.radius * Math.sin(angle),
    };
  });
}

interface FlowEdge {
  key: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  state: RebuildJobState;
}

/**
 * Active flows: edges only from `jobs` (queued/running) — the ring shows the
 * active data stream, not the history. Source = `from` address (mapped
 * via member.addr to a ring node), target = `to` node id. Endpoints
 * outside the membership (e.g. already removed) get no edge —
 * the table shows the text anyway.
 */
function flowEdges(jobs: RebuildJob[], nodes: RingNode[]): FlowEdge[] {
  const byNodeId = new Map(nodes.map((n) => [n.node_id, n]));
  const byAddr = new Map(nodes.map((n) => [n.addr, n]));
  const edges: FlowEdge[] = [];
  for (const job of jobs) {
    const target = byNodeId.get(job.to);
    if (!target) continue;
    for (const addr of job.from) {
      const source = byAddr.get(addr);
      if (!source) continue;
      edges.push({
        key: `${job.id}-${addr}`,
        x1: source.x,
        y1: source.y,
        x2: target.x,
        y2: target.y,
        state: job.state,
      });
    }
  }
  return edges;
}

function StateBadge({ state }: { state: RebuildJobState }) {
  return (
    <span className={`badge bg-${STATE_COLOR[state]}-lt${state === "done" ? " rebuild-state-done" : ""}`}>
      {STATE_LABEL[state]}
    </span>
  );
}

function FlowCells({ job }: { job: RebuildJob }) {
  return (
    <>
      <td>
        {job.from.join(", ")} &rarr; <span title={job.to}>{shortId(job.to)}</span>
      </td>
      <td>
        <code className="rebuild-object" title={job.object}>
          {job.object}
        </code>
      </td>
    </>
  );
}

/** Flow table under the ring: active jobs (queued/running). */
function FlowTable({ jobs }: { jobs: RebuildJob[] }) {
  return (
    <table className="table table-striped">
      <thead>
        <tr>
          <th>From &rarr; To</th>
          <th>Object</th>
          <th>MB/s</th>
          <th>Progress</th>
          <th>ETA</th>
          <th>Status</th>
          <th>Attempts</th>
        </tr>
      </thead>
      <tbody>
        {jobs.map((job) => (
          <tr key={job.id} data-testid={`rebuild-job-${job.id}`}>
            <FlowCells job={job} />
            <td>{job.mb_per_s}</td>
            <td>
              <div className="progress">
                <div
                  className={`progress-bar bg-${STATE_COLOR[job.state]}`}
                  role="progressbar"
                  aria-label="Rebuild job progress"
                  aria-valuenow={job.pct}
                  aria-valuemin={0}
                  aria-valuemax={100}
                  style={{ width: `${job.pct}%` }}
                >
                  {job.pct} %
                </div>
              </div>
            </td>
            <td>{job.eta_s > 0 ? `${job.eta_s} s` : "—"}</td>
            <td>
              <StateBadge state={job.state} />
            </td>
            <td>{job.attempts}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** History: the last 20 done/failed (newest first) with duration. */
function HistoryTable({ history }: { history: RebuildHistoryEntry[] }) {
  return (
    <table className="table table-striped">
      <thead>
        <tr>
          <th>From &rarr; To</th>
          <th>Object</th>
          <th>Status</th>
          <th>Duration</th>
          <th>Finished</th>
          <th>Attempts</th>
        </tr>
      </thead>
      <tbody>
        {history.map((entry) => (
          <tr key={entry.id} data-testid={`rebuild-history-${entry.id}`}>
            <FlowCells job={entry} />
            <td>
              <StateBadge state={entry.state} />
            </td>
            <td>{entry.duration_s > 0 ? `${entry.duration_s} s` : "—"}</td>
            <td title={new Date(entry.finished_ms).toISOString()}>{timeAgo(entry.finished_ms)}</td>
            <td>{entry.attempts}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/**
 * m=1 cliff alarm (Task 6): EC stripes whose shard owner is dead/missing and
 * for which NO rebuild target exists — the system is vulnerable right now
 * (one more node failure loses data). Loud, plain, honest: what is degraded,
 * why there is no rebuild target, and the risk. Soft warning badge per the
 * design contract (bg-warning-lt, decorative icon with a text label, 8px
 * rhythm). Shown only while the report carries degraded stripes.
 */
function EcCliffWarning({ count }: { count: number }) {
  return (
    <div
      className="bg-warning-lt rounded d-flex align-items-start gap-2 p-3 mb-2"
      role="alert"
      data-testid="ec-cliff-warning"
    >
      <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
      <div>
        <p className="mb-1 fw-semibold">
          EC degraded — {count} {count === 1 ? "stripe is" : "stripes are"} missing a shard.
        </p>
        <p className="mb-0">
          No rebuild target — a separate node is needed. Risk: one more node failure loses data.
        </p>
      </div>
    </div>
  );
}

/**
 * Pure rendering: ring + flow table + history + pointer/empty states.
 * Without fetch — for tests directly playable with report+members.
 */
export function RebuildView({ report, members }: { report: RebuildReport; members: MemberInfo[] }) {
  const nodes = ringNodes(members);
  const edges = flowEdges(report.jobs, nodes);
  const noJobs = report.jobs.length === 0;
  const noHistory = report.history.length === 0;

  return (
    <div className="card">
      <div className="card-body">
        {report.degraded_ec_no_target.length > 0 && (
          <EcCliffWarning count={report.degraded_ec_no_target.length} />
        )}
        {report.coordinator !== null && (
          <p className="text-secondary mb-2">Coordinator: {report.coordinator}</p>
        )}
        <svg
          className="rebuild-ring"
          viewBox={`0 0 ${RING.size} ${RING.size}`}
          width={RING.size}
          height={RING.size}
          role="img"
          aria-label="Rebuild ring: nodes and active data flows"
        >
          {edges.map((e) => (
            <line
              key={e.key}
              x1={e.x1}
              y1={e.y1}
              x2={e.x2}
              y2={e.y2}
              className={`rebuild-edge rebuild-edge-${e.state}`}
            />
          ))}
          {nodes.map((n) => (
            <g key={n.node_id}>
              <circle className="rebuild-node" cx={n.x} cy={n.y} r={RING.nodeRadius} />
              <text
                className="rebuild-node-label"
                x={n.x}
                y={n.y + RING.labelOffset}
                textAnchor="middle"
              >
                {shortId(n.node_id)}
              </text>
            </g>
          ))}
        </svg>
        {noJobs && noHistory && <p className="text-secondary">No rebuild active</p>}
        {!noJobs && <FlowTable jobs={report.jobs} />}
        {!noHistory && (
          <>
            <h3 className="mt-4">History (last 20)</h3>
            <HistoryTable history={report.history} />
          </>
        )}
      </div>
    </div>
  );
}

/**
 * Polling container: fetches /api/v1/rebuild sequentially (~2 s, await-then-schedule
 * like the status page). NEVER fire-and-forget-setInterval: the endpoint
 * blocks during a detection pass at the queue lock; parallel polls
 * would stack on the mutex (mandatory rule ledger T16 review).
 *
 * Follower/pointer: the response then contains `coordinator` + empty
 * jobs/history. Cross-origin fetch to the coordinator address would be blocked
 * (no CORS layer in the node HTTP stack, different port) — therefore the
 * pointer is shown as an info line; live jobs are shown by the coordinator UI.
 */
export function RebuildPanel({ members }: { members: MemberInfo[] }) {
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

  if (error && !report) {
    return <p className="text-secondary">Rebuild telemetry unreachable: {error}</p>;
  }
  if (!report) {
    return <p className="text-secondary">Loading rebuild…</p>;
  }
  return <RebuildView report={report} members={members} />;
}
