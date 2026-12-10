import { useEffect, useState } from "react";
import {
  IconActivity,
  IconChartHistogram,
  IconDatabase,
  IconFileText,
  IconMoon,
  IconRefresh,
  IconSun,
  IconUsers,
} from "@tabler/icons-react";
import { StatusTable } from "./StatusTable";
import { StatusCards } from "./StatusCards";
import { RebuildPanel } from "./RebuildPanel";
import { BucketsPanel } from "./BucketsPanel";
import { UsersPanel } from "./UsersPanel";
import { MetricsPanel } from "./MetricsPanel";
import { LogsPanel } from "./LogsPanel";
import { FileBrowser } from "./FileBrowser";
import { LoginPanel } from "./LoginPanel";
import { setUnauthorizedHandler } from "./ui-api";
import { useTheme } from "./theme";
import type { StatusResponse, UiBucket } from "./types";

/** Navigation (Plan 4, Task 7): status and rebuild run without a UI session;
 *  buckets and users go behind the login gate (401 from ui-api flips to the
 *  panel; user management Task 7). */
type Tab = "status" | "rebuild" | "buckets" | "users" | "metrics" | "logs";

/** Sidebar entries (Tabler UI redesign): the old top tab row, now nav items. */
const NAV_ENTRIES: readonly { id: Tab; label: string; Icon: typeof IconActivity }[] = [
  { id: "status", label: "Status", Icon: IconActivity },
  { id: "rebuild", label: "Rebuild", Icon: IconRefresh },
  { id: "buckets", label: "Buckets", Icon: IconDatabase },
  { id: "users", label: "Users", Icon: IconUsers },
  { id: "metrics", label: "Metrics", Icon: IconChartHistogram },
  { id: "logs", label: "Logs", Icon: IconFileText },
];

export function App() {
  const [status, setStatus] = useState<StatusResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [tab, setTab] = useState<Tab>("status");
  const [showLogin, setShowLogin] = useState(false);
  const [browserBucket, setBrowserBucket] = useState<UiBucket | null>(null);
  const { theme, toggleTheme } = useTheme();

  // 401 event from ui-api (session expired or token revoked — Task 3:
  // immediate death) flips the app to the LoginPanel.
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

  if (error && !status) return <p>Status unreachable: {error}</p>;
  if (!status) return <p>Loading status…</p>;

  const up = status.members.filter((m) => m.state === "alive").length;
  return (
    <div className="page">
      <a className="visually-hidden-focusable" href="#main-content">
        Skip to content
      </a>
      <aside className="navbar navbar-vertical navbar-expand-md">
        <div className="container-fluid">
          <h1 className="navbar-brand">Nodaric</h1>
          <p className="text-secondary small px-3 mb-2">Cluster {status.cluster_id}</p>
          <nav aria-label="Views">
            <ul className="navbar-nav">
              {NAV_ENTRIES.map(({ id, label, Icon }) => {
                const active = tab === id;
                return (
                  <li className={active ? "nav-item active" : "nav-item"} key={id}>
                    <button
                      type="button"
                      className="nav-link w-100 text-start"
                      aria-current={active ? "page" : undefined}
                      onClick={() => setTab(id)}
                    >
                      <Icon className="icon me-2" />
                      <span className="nav-link-title">{label}</span>
                    </button>
                  </li>
                );
              })}
            </ul>
          </nav>
        </div>
      </aside>
      <div className="page-wrapper">
        <header className="navbar">
          <p className="mb-0 text-secondary small">
            Node {status.node_id} · Version {status.version} · Uptime {status.uptime_s}s ·{" "}
            {status.members.length} members ({up} alive)
          </p>
          <button
            type="button"
            className="btn ms-auto"
            aria-label={theme === "dark" ? "Switch to light theme" : "Switch to dark theme"}
            onClick={toggleTheme}
          >
            {theme === "dark" ? <IconSun className="icon" /> : <IconMoon className="icon" />}
          </button>
        </header>
        <div className="page-body">
          <main id="main-content" className="container-xl">
            {tab === "status" && (
              <>
                <h2 className="mb-2 d-flex align-items-center gap-2">
                  <IconActivity aria-hidden="true" size={20} /> Status
                </h2>
                <p className="text-secondary mb-4">Cluster health and member weights</p>
                <StatusCards status={status} />
                <div className="row mb-4">
                  <div className="col-12 col-md-6">
                    <div className="progress">
                      <div
                        className={`progress-bar ${status.writable ? "bg-success" : "bg-warning text-dark"}`}
                        role="progressbar"
                        aria-label="Cluster writability"
                        aria-valuenow={status.writable ? 100 : 30}
                        aria-valuemin={0}
                        aria-valuemax={100}
                        style={{ width: status.writable ? "100%" : "30%" }}
                      >
                        {status.writable ? "Cluster writable" : "Cluster read-only"}
                      </div>
                    </div>
                  </div>
                </div>
                <StatusTable status={status} />
              </>
            )}
            {tab === "rebuild" && (
              <>
                <h2 className="mb-2 d-flex align-items-center gap-2">
                  <IconRefresh aria-hidden="true" size={20} /> Rebuild
                </h2>
                <p className="text-secondary mb-4">Node ring and rebuild jobs</p>
                <RebuildPanel members={status.members} />
              </>
            )}
            {tab === "buckets" &&
              (browserBucket ? (
                <FileBrowser bucket={browserBucket.name} onBack={() => setBrowserBucket(null)} />
              ) : (
                <>
                  <h2 className="mb-2 d-flex align-items-center gap-2">
                    <IconDatabase aria-hidden="true" size={20} /> Buckets
                  </h2>
                  <p className="text-secondary mb-4">Create, edit and delete buckets</p>
                  <BucketsPanel onOpenBrowser={setBrowserBucket} />
                </>
              ))}
            {tab === "users" && (
              <>
                <h2 className="mb-2 d-flex align-items-center gap-2">
                  <IconUsers aria-hidden="true" size={20} /> Users
                </h2>
                <p className="text-secondary mb-4">S3 accounts and their secrets</p>
                <UsersPanel />
              </>
            )}
            {tab === "metrics" && (
              <>
                <h2 className="mb-2 d-flex align-items-center gap-2">
                  <IconChartHistogram aria-hidden="true" size={20} /> Metrics
                </h2>
                <p className="text-secondary mb-4">S3 request counters per bucket</p>
                <MetricsPanel />
              </>
            )}
            {tab === "logs" && (
              <>
                <h2 className="mb-2 d-flex align-items-center gap-2">
                  <IconFileText aria-hidden="true" size={20} /> Logs
                </h2>
                <p className="text-secondary mb-4">Node log stream (RAM, resets on restart)</p>
                <LogsPanel />
              </>
            )}
          </main>
        </div>
      </div>
    </div>
  );
}
