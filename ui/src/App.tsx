import { useEffect, useState } from "react";
import { CButton, CContainer, CProgressBar, CRow, CCol } from "@coreui/react";
import { StatusTable } from "./StatusTable";
import { RebuildPanel } from "./RebuildPanel";
import { BucketsPanel } from "./BucketsPanel";
import { FileBrowser } from "./FileBrowser";
import { LoginPanel } from "./LoginPanel";
import { setUnauthorizedHandler } from "./ui-api";
import type { StatusResponse, UiBucket } from "./types";

/** Navigation (Plan 4, Task 7): Status und Rebuild laufen ohne UI-Session;
 *  Buckets geht hinter das Login-Gate (401 aus ui-api flippt aufs Panel). */
type Tab = "status" | "rebuild" | "buckets";

export function App() {
  const [status, setStatus] = useState<StatusResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [tab, setTab] = useState<Tab>("status");
  const [showLogin, setShowLogin] = useState(false);
  const [browserBucket, setBrowserBucket] = useState<UiBucket | null>(null);

  // 401-Event aus ui-api (Session abgelaufen oder Token revoked — Task 3:
  // sofortiger Tod) flippt die App aufs LoginPanel.
  useEffect(() => {
    setUnauthorizedHandler(() => setShowLogin(true));
    return () => setUnauthorizedHandler(null);
  }, []);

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

  if (showLogin) {
    return <LoginPanel onLoggedIn={() => setShowLogin(false)} />;
  }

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
      <div className="btn-group mb-3" role="group" aria-label="Navigation">
        <CButton
          color={tab === "status" ? "primary" : "secondary"}
          size="sm"
          onClick={() => setTab("status")}
        >
          Status
        </CButton>
        <CButton
          color={tab === "rebuild" ? "primary" : "secondary"}
          size="sm"
          onClick={() => setTab("rebuild")}
        >
          Rebuild
        </CButton>
        <CButton
          color={tab === "buckets" ? "primary" : "secondary"}
          size="sm"
          onClick={() => setTab("buckets")}
        >
          Buckets
        </CButton>
      </div>
      {tab === "status" && (
        <>
          <CRow className="mb-3">
            <CCol md={6}>
              <CProgressBar color={status.writable ? "success" : "warning"} value={status.writable ? 100 : 30}>
                {status.writable ? "Cluster beschreibbar" : "Cluster nur lesend"}
              </CProgressBar>
            </CCol>
          </CRow>
          <StatusTable status={status} />
        </>
      )}
      {tab === "rebuild" && (
        <>
          <h2 className="mt-2">Rebuild</h2>
          <RebuildPanel members={status.members} />
        </>
      )}
      {tab === "buckets" &&
        (browserBucket ? (
          <FileBrowser bucket={browserBucket.name} onBack={() => setBrowserBucket(null)} />
        ) : (
          <>
            <h2 className="mt-2">Buckets</h2>
            <BucketsPanel onOpenBrowser={setBrowserBucket} />
          </>
        ))}
      <p className="text-medium-emphasis mt-3">Kein Docker</p>
    </CContainer>
  );
}
