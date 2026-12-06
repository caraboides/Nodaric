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

/** Poll-Takt: ~2 s sequentiel (await-then-schedule — Pflichtregel Ledger T16-Review). */
const POLL_MS = 2000;

/** Ring-Geometrie: SVG-Canvas 340x340, Kreisradius 130, Nodes r=16. */
const RING = { size: 340, center: 170, radius: 130, nodeRadius: 16, labelOffset: 30 };

/** Kurz-ID fuer Labels/Kanten: erste 8 Hex-Zeichen des 32-stelligen NodeIds. */
function shortId(nodeId: string): string {
  return nodeId.slice(0, 8);
}

const STATE_LABEL: Record<RebuildJobState, string> = {
  queued: "wartend",
  running: "läuft",
  done: "abgeschlossen",
  failed: "fehlgeschlagen",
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
 * Ring-Geometrie: Nodes auf dem Kreis, sortiert nach node_id (Hex-Reihenfolge).
 * Entscheidung (Task-17): /api/v1/status liefert Mitglieder mit node_id+addr —
 * der keyspace_token (BLAKE3(cluster_id||public_key)) ist dort NICHT enthalten.
 * design.md:120-124: der Node-Ring dient nur der Routing-Anzeige, er bestimmt
 * keine Shard-Grenzen — daher ist die node_id-Reihenfolge der legitime,
 * deterministische Platzhalter fuer die Token-Ordnung. Startwinkel oben (-90°),
 * im Uhrzeigersinn.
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
 * Aktive Fluesse: Kanten nur aus `jobs` (queued/running) — der Ring zeigt den
 * aktiven Datenstrom, nicht die Historie. Quelle = `from`-Adresse (ueber
 * member.addr auf einen Ring-Knoten gemappt), Ziel = `to`-NodeId. Endpunkte
 * ausserhalb der Mitgliedschaft (z. B. bereits entfernt) bekommen keine Kante —
 * die Tabelle zeigt den Text trotzdem.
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

/** Flow-Tabelle unter dem Ring: aktive Jobs (queued/running). */
function FlowTable({ jobs }: { jobs: RebuildJob[] }) {
  return (
    <CTable striped>
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>Von &rarr; Nach</CTableHeaderCell>
          <CTableHeaderCell>Objekt</CTableHeaderCell>
          <CTableHeaderCell>MB/s</CTableHeaderCell>
          <CTableHeaderCell>Fortschritt</CTableHeaderCell>
          <CTableHeaderCell>ETA</CTableHeaderCell>
          <CTableHeaderCell>Status</CTableHeaderCell>
          <CTableHeaderCell>Versuche</CTableHeaderCell>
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

/** Historie: die letzten 20 done/failed (neueste zuerst) mit Dauer. */
function HistoryTable({ history }: { history: RebuildHistoryEntry[] }) {
  return (
    <CTable striped>
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>Von &rarr; Nach</CTableHeaderCell>
          <CTableHeaderCell>Objekt</CTableHeaderCell>
          <CTableHeaderCell>Status</CTableHeaderCell>
          <CTableHeaderCell>Dauer</CTableHeaderCell>
          <CTableHeaderCell>Versuche</CTableHeaderCell>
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
 * Reine Darstellung: Ring + Flow-Tabelle + Historie + Pointer-/Leer-Zustaende.
 * Ohne Fetch — fuer Tests direkt mit Report+Members bespielbar.
 */
export function RebuildView({ report, members }: { report: RebuildReport; members: MemberInfo[] }) {
  const nodes = ringNodes(members);
  const edges = flowEdges(report.jobs, nodes);
  const noJobs = report.jobs.length === 0;
  const noHistory = report.history.length === 0;

  return (
    <div>
      {report.coordinator !== null && (
        <p className="text-medium-emphasis mb-2">Koordinator: {report.coordinator}</p>
      )}
      <svg
        className="rebuild-ring"
        viewBox={`0 0 ${RING.size} ${RING.size}`}
        width={RING.size}
        height={RING.size}
        role="img"
        aria-label="Rebuild-Ring: Knoten und aktive Datenfluesse"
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
      {noJobs && noHistory && <p className="text-medium-emphasis">Kein Rebuild aktiv</p>}
      {!noJobs && <FlowTable jobs={report.jobs} />}
      {!noHistory && (
        <>
          <h3 className="mt-3">Verlauf (letzte 20)</h3>
          <HistoryTable history={report.history} />
        </>
      )}
    </div>
  );
}

/**
 * Polling-Container: holt /api/v1/rebuild sequentiel (~2 s, await-then-schedule
 * wie die Status-Seite). NIEMALS fire-and-forget-setInterval: der Endpunkt
 * blockiert waehrend eines Erkennungs-Passes am Queue-Lock; parallele Polls
 * wuerden sich auf dem Mutex stapeln (Pflichtregel Ledger T16-Review).
 *
 * Follower/Pointer: die Antwort enthaelt dann `coordinator` + leere
 * jobs/history. Cross-Origin-Fetch zur Koordinator-Adresse ware blockiert
 * (kein CORS-Layer im Node-HTTP-Stack, anderer Port) — daher wird der
 * Pointer als Info-Zeile gezeigt; live Jobs zeigt das UI des Koordinators.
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
      // Sequentiell: der naechste Poll wird erst nach dieser Antwort geplant.
      if (!cancelled) timer = window.setTimeout(load, POLL_MS);
    };
    load();
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, []);

  if (error && !report) {
    return <p className="text-medium-emphasis">Rebuild-Telemetrie nicht erreichbar: {error}</p>;
  }
  if (!report) {
    return <p className="text-medium-emphasis">Lade Rebuild…</p>;
  }
  return <RebuildView report={report} members={members} />;
}
