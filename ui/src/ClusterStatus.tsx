import type { CSSProperties } from "react";

/** Cluster writability as a Tabler status indicator (spec:
 *  docs/design-status-indicator.md): pulsing green dot while writes are
 *  accepted, steady amber while locked. The dot is decorative — the label
 *  carries the state; no aria-live because status polls every 5 s. */
export function ClusterStatus({ writable }: { writable: boolean }) {
  return (
    <span className="d-flex align-items-center gap-2">
      <span
        className={`status-indicator${writable ? " status-indicator-animated" : ""}`}
        aria-hidden="true"
        style={
          {
            "--tblr-status-color": writable
              ? "var(--tblr-success)"
              : "var(--tblr-warning)",
          } as CSSProperties
        }
      >
        <span className="status-indicator-circle" />
        <span className="status-indicator-circle" />
        <span className="status-indicator-circle" />
      </span>
      <span className="fw-semibold">{writable ? "Writable" : "Read-only"}</span>
    </span>
  );
}