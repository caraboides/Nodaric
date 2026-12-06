import { useEffect, useState } from "react";
import { CContainer, CProgressBar, CRow, CCol } from "@coreui/react";
import { StatusTable } from "./StatusTable";
import { RebuildPanel } from "./RebuildPanel";
import type { StatusResponse } from "./types";

export function App() {
  const [status, setStatus] = useState<StatusResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let timer: number;
    const load = async () => {
      try {
        const res = await fetch("/api/v1/status");
        if (!res.ok) throw new Error(String(res.status));
        setStatus(await res.json());
        setError(null);
      } catch (e) {
        setError(String(e));
      }
      timer = window.setTimeout(load, 5000);
    };
    load();
    return () => window.clearTimeout(timer);
  }, []);

  if (error && !status) return <p>Status nicht erreichbar: {error}</p>;
  if (!status) return <p>Lade Status…</p>;

  const up = status.members.filter((m) => m.state === "alive").length;
  return (
    <CContainer className="py-4">
      <h1>Nodaric — {status.cluster_id}</h1>
      <p>
        Node {status.node_id} · Version {status.version} · Uptime {status.uptime_s}s ·{" "}
        {status.members.length} Mitglieder ({up} alive)
      </p>
      <CRow className="mb-3">
        <CCol md={6}>
          <CProgressBar color={status.writable ? "success" : "warning"} value={status.writable ? 100 : 30}>
            {status.writable ? "Cluster beschreibbar" : "Cluster nur lesend"}
          </CProgressBar>
        </CCol>
      </CRow>
      <StatusTable status={status} />
      <h2 className="mt-4">Rebuild</h2>
      <RebuildPanel members={status.members} />
      <p className="text-medium-emphasis mt-3">
        Buckets und Objekte: folgen mit Metadaten-Plan · Kein Docker, keine Schreibaktion
      </p>
    </CContainer>
  );
}
