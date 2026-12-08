import { useEffect, useState } from "react";
import {
  CBadge,
  CProgressBar,
  CTable,
  CTableBody,
  CTableDataCell,
  CTableHead,
  CTableHeaderCell,
  CTableRow,
} from "@coreui/react";
import type { MemberInfo, RebuildHistoryEntry, RebuildJob, RebuildJobState, RebuildReport } from "./types";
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
    <CBadge color={STATE_COLOR[state]} className={state === "done" ? "rebuild-state-done" : undefined}>
      {STATE_LABEL[state]}
    </CBadge>
  );
}

function FlowCells({ job }: { job: RebuildJob }) {
  return (
    <>
      <CTableDataCell>
        {job.from.join(", ")} &rarr; <span title={job.to}>{shortId(job.to)}</span>
      </CTableDataCell>
      <CTableDataCell>
        <code className="rebuild-object" title={job.object}>
          {job.object}
        </code>
      </CTableDataCell>
    </>
  );
}

/** Flow table under the ring: active jobs (queued/running). */
function FlowTable({ jobs }: { jobs: RebuildJob[] }) {
  return (
    <CTable striped>
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>From &rarr; To</CTableHeaderCell>
          <CTableHeaderCell>Object</CTableHeaderCell>
          <CTableHeaderCell>MB/s</CTableHeaderCell>
          <CTableHeaderCell>Progress</CTableHeaderCell>
          <CTableHeaderCell>ETA</CTableHeaderCell>
          <CTableHeaderCell>Status</CTableHeaderCell>
          <CTableHeaderCell>Attempts</CTableHeaderCell>
        </CTableRow>
      </CTableHead>
      <CTableBody>
        {jobs.map((job) => (
          <CTableRow key={job.id} data-testid={`rebuild-job-${job.id}`}>
            <FlowCells job={job} />
            <CTableDataCell>{job.mb_per_s}</CTableDataCell>
            <CTableDataCell>
              <div className="progress">
                <CProgressBar color={STATE_COLOR[job.state]} value={job.pct}>
                  {job.pct} %
                </CProgressBar>
              </div>
            </CTableDataCell>
            <CTableDataCell>{job.eta_s > 0 ? `${job.eta_s} s` : "—"}</CTableDataCell>
            <CTableDataCell>
              <StateBadge state={job.state} />
            </CTableDataCell>
            <CTableDataCell>{job.attempts}</CTableDataCell>
          </CTableRow>
        ))}
      </CTableBody>
    </CTable>
  );
}

/** History: the last 20 done/failed (newest first) with duration. */
function HistoryTable({ history }: { history: RebuildHistoryEntry[] }) {
  return (
    <CTable striped>
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>From &rarr; To</CTableHeaderCell>
          <CTableHeaderCell>Object</CTableHeaderCell>
          <CTableHeaderCell>Status</CTableHeaderCell>
          <CTableHeaderCell>Duration</CTableHeaderCell>
          <CTableHeaderCell>Attempts</CTableHeaderCell>
        </CTableRow>
      </CTableHead>
      <CTableBody>
        {history.map((entry) => (
          <CTableRow key={entry.id} data-testid={`rebuild-history-${entry.id}`}>
            <FlowCells job={entry} />
            <CTableDataCell>
              <StateBadge state={entry.state} />
            </CTableDataCell>
            <CTableDataCell>{entry.duration_s > 0 ? `${entry.duration_s} s` : "—"}</CTableDataCell>
            <CTableDataCell>{entry.attempts}</CTableDataCell>
          </CTableRow>
        ))}
      </CTableBody>
    </CTable>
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
    <div>
      {report.coordinator !== null && (
        <p className="text-medium-emphasis mb-2">Coordinator: {report.coordinator}</p>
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
      {noJobs && noHistory && <p className="text-medium-emphasis">No rebuild active</p>}
      {!noJobs && <FlowTable jobs={report.jobs} />}
      {!noHistory && (
        <>
          <h3 className="mt-3">History (last 20)</h3>
          <HistoryTable history={report.history} />
        </>
      )}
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
    return <p className="text-medium-emphasis">Rebuild telemetry unreachable: {error}</p>;
  }
  if (!report) {
    return <p className="text-medium-emphasis">Loading rebuild…</p>;
  }
  return <RebuildView report={report} members={members} />;
}
