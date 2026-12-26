import { useCallback, useEffect, useState } from "react";
import type { FormEvent } from "react";
import { uiFetch, uiJson } from "./ui-api";
import type { UiBucket, UiBucketProtection, UiDeleteJob, UiDeleteJobState } from "./types";
import { timeAgo } from "./time";
import {
  IconAlertTriangle,
  IconBucketOff,
  IconPlus,
  IconTrash,
} from "@tabler/icons-react";

/**
 * Poll tick for delete jobs: ~2 s sequential (await-then-schedule — like
 * RebuildPanel; mandatory rule from Plan 3: NEVER setInterval, the endpoint
 * must never stack in parallel).
 */
const POLL_MS = 2000;

const JOB_STATE_LABEL: Record<UiDeleteJobState, string> = {
  queued: "queued",
  running: "running",
  done: "done",
  failed: "failed",
  cancelled: "cancelled",
};

const JOB_STATE_COLOR: Record<UiDeleteJobState, string> = {
  queued: "secondary",
  running: "success",
  done: "info",
  failed: "danger",
  cancelled: "warning",
};

/** End states (Task-6 contract): no more polling after these states. */
const TERMINAL_STATES: ReadonlySet<UiDeleteJobState> = new Set<UiDeleteJobState>([
  "done",
  "failed",
  "cancelled",
]);

/**
 * Progress in percent, clamped to [0, 100] (ledger M4): under concurrent
 * writes `deleted_keys` can exceed `total_keys` — the display follows the
 * actual state, never > 100 % and never negative. `done` is always 100 % (also at
 * 0 keys — an empty bucket is fully deleted).
 */
export function jobPct(job: UiDeleteJob): number {
  if (job.state === "done") return 100;
  if (job.total_keys <= 0) return 0;
  const pct = Math.round((job.deleted_keys / job.total_keys) * 100);
  return Math.min(100, Math.max(0, pct));
}

/**
 * Polling container for one delete job (Task-6 contract):
 * GET /v1/ui/deletes/{id} sequential every ~2 s. End states end the
 * polling; `done` reports to the parent list (bucket is then gone). `failed`
 * shows the server error text + the honest state, `cancelled` the
 * honest state (the rest stays).
 */
export function DeleteJobView({
  jobId,
  onDone,
  onClose,
}: {
  jobId: string;
  onDone: () => void;
  onClose: () => void;
}) {
  const [job, setJob] = useState<UiDeleteJob | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    let timer = 0;
    const load = async () => {
      try {
        const data = await uiJson<UiDeleteJob>(`/v1/ui/deletes/${jobId}`);
        if (!cancelled) {
          setJob(data);
          setError(null);
        }
        if (!cancelled && TERMINAL_STATES.has(data.state)) {
          if (data.state === "done") onDone(); // bucket gone — reload list
          return;
        }
      } catch (e) {
        // Transient errors (network/503) keep the polling running — like
        // RebuildPanel; the last known state stays visible.
        if (!cancelled) setError(e instanceof Error ? e.message : String(e));
      }
      if (!cancelled) timer = window.setTimeout(load, POLL_MS);
    };
    load();
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
    // deliberately only jobId: onDone/onClose are stable (useCallback in parent).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jobId]);

  const cancel = async () => {
    try {
      // Contract Task 6: 202 {} — the flag is checked between batches.
      await uiFetch(`/v1/ui/deletes/${jobId}/cancel`, { method: "POST" });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  if (error && !job) {
    return <p className="text-danger mt-3">Delete job unreachable: {error}</p>;
  }
  if (!job) {
    return <p className="text-secondary mt-3">Loading delete job…</p>;
  }

  const pct = jobPct(job);
  const active = job.state === "queued" || job.state === "running";
  const terminal = TERMINAL_STATES.has(job.state);
  return (
    <div className="card mt-4" data-testid={`delete-job-${job.id}`}>
      <div className="card-body">
        <p>
          Job {job.id} · {job.kind === "bucket_recursive" ? "Bucket" : "Folder"} «{job.bucket}
          {job.prefix}» ·{" "}
          <span className={`badge bg-${JOB_STATE_COLOR[job.state]}-lt`}>
            {JOB_STATE_LABEL[job.state]}
          </span>
        </p>
        <div className="progress">
          <div
            className={`progress-bar bg-${JOB_STATE_COLOR[job.state]}`}
            role="progressbar"
            aria-label="Delete job progress"
            aria-valuenow={pct}
            aria-valuemin={0}
            aria-valuemax={100}
            style={{ width: `${pct}%` }}
          >
            {pct} %
          </div>
        </div>
        {/* Honest raw numbers (ledger M4): even 5/3 stays visible — only the
            Balken klemmt. */}
        <p className="text-secondary">
          {job.deleted_keys} / {job.total_keys} keys deleted
        </p>
        {job.state === "failed" && job.error && <p className="text-danger">{job.error}</p>}
        {job.state === "cancelled" && (
          <p className="text-secondary">Cancelled — the rest stays.</p>
        )}
        {active && (
          <button type="button" className="btn btn-outline-warning btn-sm" onClick={cancel}>
            Cancel
          </button>
        )}
        {terminal && (
          <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={onClose}>
            Close
          </button>
        )}
      </div>
    </div>
  );
}

/**
 * Task 7: the data protection of a bucket at a glance — a soft badge per
 * row (design contract 2026-12-09: `bg-*-lt`, text label, never icon-only,
 * simple English). EC reads "EC {k}+{m}" (the default), replication reads
 * "Replication {factor}" (the explicit opt-in). Transparency -> trust: the
 * operator sees what protects the bucket without opening anything.
 */
function ProtectionBadge({ protection }: { protection: UiBucketProtection }) {
  if ("Erasure" in protection) {
    const { k, m } = protection.Erasure;
    return <span className="badge bg-info-lt">EC {k}+{m}</span>;
  }
  return (
    <span className="badge bg-secondary-lt">Replication {protection.Replication.factor}</span>
  );
}

/**
 * Create-Dialog (Task 4; Task 7 follow-up): POST /v1/ui/buckets
 * {"name", "factor"?}. Factor EMPTY (the default) = the EC(2,1) default —
 * the body carries no factor, so the route issues AddBucket; a factor is
 * the explicit replication opt-in. Transparency -> trust: the dialog SEES
 * the default (the hint below the field), it is never hidden in a prefill.
 */
function CreateDialog({
  onClose,
  onSubmit,
  error,
}: {
  onClose: () => void;
  onSubmit: (name: string, factor: string) => Promise<void>;
  error: string | null;
}) {
  const [name, setName] = useState("");
  // Empty = EC(2,1) default (Task 7): the untouched dialog creates an EC
  // bucket — never a hidden replication prefill.
  const [factor, setFactor] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(name, factor);
  };

  return (
    <div className="card mt-4" data-testid="create-dialog">
      <div className="card-body">
        <h3 className="h5">Create bucket</h3>
        <form onSubmit={submit}>
          <div className="mb-2">
            <label className="form-label" htmlFor="create-name">
              Name
            </label>
            <input
              id="create-name"
              className="form-control"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>
          <div className="mb-2">
            <label className="form-label" htmlFor="create-factor">
              Factor
            </label>
            <input
              id="create-factor"
              className="form-control"
              type="number"
              min={3}
              value={factor}
              aria-describedby="create-factor-hint"
              onChange={(e) => setFactor(e.target.value)}
            />
            <div id="create-factor-hint" className="form-text">
              Empty = EC (2+1) default; a factor switches the bucket to replication.
            </div>
          </div>
          {error && <p className="text-danger">{error}</p>}
          <button
            type="submit"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
          >
            <IconPlus aria-hidden="true" size={16} /> Create
          </button>
          <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={onClose}>
            Cancel
          </button>
        </form>
      </div>
    </div>
  );
}

/**
 * Patch-Dialog (Task 4): PATCH /v1/ui/buckets/{name} {"factor"?, "owner"?>.
 * Prefill with the current value; empty fields are omitted (the
 * server commits factor and owner one after another — an empty owner would be a
 * 400 invalid_owner).
 */
function PatchDialog({
  bucket,
  onClose,
  onSubmit,
  error,
}: {
  bucket: UiBucket;
  onClose: () => void;
  onSubmit: (factor: string, owner: string) => Promise<void>;
  error: string | null;
}) {
  const [factor, setFactor] = useState(String(bucket.factor));
  const [owner, setOwner] = useState(bucket.owner);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(factor, owner);
  };

  return (
    <div className="card mt-4" data-testid="patch-dialog">
      <div className="card-body">
        <h3 className="h5">Edit bucket «{bucket.name}»</h3>
        <form onSubmit={submit}>
          <div className="mb-2">
            <label className="form-label" htmlFor="patch-factor">
              Factor
            </label>
            <input
              id="patch-factor"
              className="form-control"
              type="number"
              min={3}
              value={factor}
              onChange={(e) => setFactor(e.target.value)}
            />
          </div>
          <div className="mb-2">
            <label className="form-label" htmlFor="patch-owner">
              Owner
            </label>
            <input
              id="patch-owner"
              className="form-control"
              value={owner}
              onChange={(e) => setOwner(e.target.value)}
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <button type="submit" className="btn btn-primary btn-sm">
            Save
          </button>
          <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={onClose}>
            Cancel
          </button>
        </form>
      </div>
    </div>
  );
}

type BucketDialog =
  | { kind: "create" }
  | { kind: "patch"; bucket: UiBucket }
  | { kind: "delete"; bucket: UiBucket }
  | { kind: "recursive"; bucket: UiBucket; count: number };

/**
 * bucket page (plan 4, task 7; contracts task 4 + task 6): list, create,
 * factor/owner patch, empty-delete confirm and the recursive delete flow
 * (dry run with count -> confirm -> job polling every 2 s).
 *
 * House pattern: one container with fetch + pure rendering inline; no
 * state kit, dialogs are inline cards (no portals).
 */
export function BucketsPanel({
  onOpenBrowser,
}: {
  /** Task 8: opens the file browser for a bucket (App wires it). */
  onOpenBrowser?: (bucket: UiBucket) => void;
} = {}) {
  const [buckets, setBuckets] = useState<UiBucket[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [dialog, setDialog] = useState<BucketDialog | null>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [job, setJob] = useState<{ jobId: string } | null>(null);

  const load = useCallback(async () => {
    try {
      const data = await uiJson<UiBucket[]>("/v1/ui/buckets");
      setBuckets(data);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }, []);

  useEffect(() => {
    load();
  }, [load]);

  const closeDialog = () => {
    setDialog(null);
    setDialogError(null);
  };

  /** Dialog action: success closes the dialog + reloads the list;
   *  error stays visible in the dialog (user corrects and repeats). */
  const runDialogAction = async (action: () => Promise<void>) => {
    setDialogError(null);
    try {
      await action();
      closeDialog();
      await load();
    } catch (e) {
      setDialogError(e instanceof Error ? e.message : String(e));
    }
  };

  const createBucket = (name: string, factor: string) =>
    runDialogAction(async () => {
      const body: { name: string; factor?: number } = { name };
      if (factor !== "") body.factor = Number(factor);
      await uiFetch("/v1/ui/buckets", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
    });

  const patchBucket = (name: string, factor: string, owner: string) =>
    runDialogAction(async () => {
      const body: { factor?: number; owner?: string } = {};
      if (factor !== "") body.factor = Number(factor);
      if (owner !== "") body.owner = owner;
      await uiFetch(`/v1/ui/buckets/${encodeURIComponent(name)}`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
    });

  const deleteEmpty = (name: string) =>
    runDialogAction(async () => {
      // Only empty buckets: the server answers 409 bucket_not_empty if
      // there are keys after all — the error stays visible in the dialog.
      await uiFetch(`/v1/ui/buckets/${encodeURIComponent(name)}`, { method: "DELETE" });
    });

  /** Dry run (Task 4/6): DELETE ?dry_run=true counts without
   *  delete action — the count only appears in the confirm dialog. */
  const startRecursive = async (bucket: UiBucket) => {
    setDialogError(null);
    try {
      const { count } = await uiJson<{ count: number }>(
        `/v1/ui/buckets/${encodeURIComponent(bucket.name)}?dry_run=true`,
        { method: "DELETE" },
      );
      setDialog({ kind: "recursive", bucket, count });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const confirmRecursive = (bucket: UiBucket) =>
    runDialogAction(async () => {
      const { job_id } = await uiJson<{ job_id: string; total_keys: number }>(
        `/v1/ui/buckets/${encodeURIComponent(bucket.name)}?recursive=true`,
        { method: "DELETE" },
      );
      setJob({ jobId: job_id });
    });

  return (
    <div className="card">
      <div className="card-body">
        <div className="mb-3">
          <button
            type="button"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
            onClick={() => setDialog({ kind: "create" })}
          >
            <IconPlus aria-hidden="true" size={16} /> Create bucket
          </button>
        </div>
        {error && <p className="text-danger">Buckets unreachable: {error}</p>}
        {buckets === null && !error && <p className="text-secondary">Loading buckets…</p>}
        {buckets !== null && buckets.length === 0 && !error && (
          <div data-testid="buckets-empty" className="text-secondary py-3 d-flex align-items-center gap-2">
            <IconBucketOff aria-hidden="true" size={32} />
            <p className="mb-0">No buckets yet — «Create bucket» adds the first one.</p>
          </div>
        )}
        {buckets !== null && buckets.length > 0 && (
          <table className="table table-striped">
            <thead>
              <tr>
                <th>Name</th>
                <th>Protection</th>
                <th>Owner</th>
                <th>Created</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {buckets.map((b) => (
                <tr key={b.name} data-testid={`bucket-row-${b.name}`}>
                  <td>{b.name}</td>
                  <td>
                    <ProtectionBadge protection={b.protection} />
                  </td>
                  <td>{b.owner}</td>
                  <td title={new Date(b.created_at_ms).toISOString()}>{timeAgo(b.created_at_ms)}</td>
                  <td>
                    <button
                      type="button"
                      className="btn btn-ghost btn-sm"
                      onClick={() => setDialog({ kind: "patch", bucket: b })}
                    >
                      Edit
                    </button>
                    {onOpenBrowser && (
                      <button
                        type="button"
                        className="btn btn-ghost btn-sm ms-1"
                        onClick={() => onOpenBrowser(b)}
                      >
                        Browser
                      </button>
                    )}
                    <button
                      type="button"
                      className="btn btn-outline-danger btn-sm ms-1 d-inline-flex align-items-center gap-1"
                      onClick={() => setDialog({ kind: "delete", bucket: b })}
                    >
                      <IconTrash aria-hidden="true" size={16} /> Delete
                    </button>
                    {/* M2/B1 (final review): while a job is running in the
                        view, the button stays locked — a second
                        recursive delete run would leave the first job view
                        orphaned (server keeps deleting, no re-track path).
                        Symmetric to FileBrowser.tsx. */}
                    <button
                      type="button"
                      className="btn btn-outline-danger btn-sm ms-1 d-inline-flex align-items-center gap-1"
                      disabled={job !== null}
                      onClick={() => startRecursive(b)}
                    >
                      <IconTrash aria-hidden="true" size={16} /> Delete recursively
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}

        {dialog?.kind === "create" && (
          <CreateDialog onClose={closeDialog} onSubmit={createBucket} error={dialogError} />
        )}
        {dialog?.kind === "patch" && (
          <PatchDialog
            bucket={dialog.bucket}
            onClose={closeDialog}
            onSubmit={(factor, owner) => patchBucket(dialog.bucket.name, factor, owner)}
            error={dialogError}
          />
        )}
        {dialog?.kind === "delete" && (
          <div className="card mt-4" data-testid="delete-dialog">
            <div className="card-body">
              <p className="d-flex align-items-start gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
                <span>
                  Delete bucket «{dialog.bucket.name}»? Only empty buckets can be deleted
                  this way — non-empty show 409 and stay.
                </span>
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-danger btn-sm d-inline-flex align-items-center gap-1"
                onClick={() => deleteEmpty(dialog.bucket.name)}
              >
                <IconTrash aria-hidden="true" size={16} /> Delete permanently
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                Cancel
              </button>
            </div>
          </div>
        )}
        {dialog?.kind === "recursive" && (
          <div className="card mt-4" data-testid="recursive-dialog">
            <div className="card-body">
              <p className="d-flex align-items-start gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
                <span>
                  Bucket «{dialog.bucket.name}» contains {dialog.count} keys. Delete recursively —
                  all keys and the bucket disappear?
                </span>
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-danger btn-sm d-inline-flex align-items-center gap-1"
                onClick={() => confirmRecursive(dialog.bucket)}
              >
                <IconTrash aria-hidden="true" size={16} /> Yes, delete recursively
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                No
              </button>
            </div>
          </div>
        )}

        {job && <DeleteJobView jobId={job.jobId} onDone={load} onClose={() => setJob(null)} />}
      </div>
    </div>
  );
}
