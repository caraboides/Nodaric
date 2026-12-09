import { useCallback, useEffect, useRef, useState } from "react";
import type { ChangeEvent, FormEvent } from "react";
import { uiFetch, uiJson, uiUpload } from "./ui-api";
import { DeleteJobView } from "./BucketsPanel";
import type { UiObjectEntry, UiObjectList } from "./types";
import {
  IconAlertTriangle,
  IconArrowLeft,
  IconDownload,
  IconFileOff,
  IconPlus,
  IconRefresh,
  IconTrash,
  IconUpload,
} from "@tabler/icons-react";

/**
 * File browser (Plan 4, Task 8; contracts Task 5 + Task 6): folder/object-
 * Listing with breadcrumbs (delimiter navigation), upload (stream PUT with
 * XHR progress), download (Blob), file delete confirm, create folder
 * (`?folder=1`) and folder delete flow (dry run with count -> confirm
 * -> job polling via the shared DeleteJobView).
 *
 * House pattern: one container with fetch + inline cards as dialogs (no
 * portal/modal); polling lives in DeleteJobView (await-then-schedule, never
 * setInterval).
 */

type BrowserDialog =
  | { kind: "mkdir" }
  | { kind: "deleteFile"; entry: UiObjectEntry }
  | { kind: "deleteFolder"; prefix: string; count: number };

/**
 * key fields percent-encode per segment: slashes stay path-
 * separators (wildcard tail of the object/folder route), special chars (#, ?,
 * %, spaces, umlauts) are encoded — wire form like the e2e tests.
 */
const encodeKeyPath = (key: string): string => key.split("/").map(encodeURIComponent).join("/");

/** Create dialog: PUT ?folder=1 (Task-5 contract, folder marker). */
function MkdirDialog({
  onClose,
  onSubmit,
  error,
  busy,
}: {
  onClose: () => void;
  onSubmit: (name: string) => Promise<void>;
  error: string | null;
  busy: boolean;
}) {
  const [name, setName] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(name);
  };

  return (
    <div className="card mt-4" data-testid="mkdir-dialog">
      <div className="card-body">
        <h3 className="h5">Create folder</h3>
        <form onSubmit={submit}>
          <div className="mb-2">
            <label className="form-label" htmlFor="mkdir-name">
              Folder name
            </label>
            <input
              id="mkdir-name"
              className="form-control"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <button
            type="submit"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
            disabled={busy}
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

export function FileBrowser({ bucket, onBack }: { bucket: string; onBack?: () => void }) {
  const [prefix, setPrefix] = useState("");
  const [entries, setEntries] = useState<UiObjectEntry[] | null>(null);
  const [folders, setFolders] = useState<string[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [dialog, setDialog] = useState<BrowserDialog | null>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [dialogBusy, setDialogBusy] = useState(false);
  const [uploadPct, setUploadPct] = useState<number | null>(null);
  const [deleteJobId, setDeleteJobId] = useState<string | null>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);

  // The job view callback (onDone) lives once in the effect in DeleteJobView —
  // a ref keeps the current prefix without a stale closure.
  const prefixRef = useRef(prefix);
  prefixRef.current = prefix;

  // Stale-response guard (Plan-4 residual): the number grows with every
  // prefix/bucket change; a listing fetch only renders when its number is
  // still the latest — a slow answer from an old prefix can never land
  // under the new breadcrumbs.
  const listSeq = useRef(0);

  const listUrl = (p: string, startAfter: string | null): string => {
    const q = new URLSearchParams({ prefix: p, delimiter: "/" });
    if (startAfter) q.set("start_after", startAfter);
    return `/v1/ui/buckets/${encodeURIComponent(bucket)}/objects?${q.toString()}`;
  };

  const objectUrl = (key: string): string =>
    `/v1/ui/buckets/${encodeURIComponent(bucket)}/objects/${encodeKeyPath(key)}`;

  /** Folder delete route (Task 6): the trailing slash is omitted in the path —
   *  the server normalizes to "<folder>/" (marker + children). */
  const folderDeleteUrl = (folderPrefix: string, dryRun: boolean): string => {
    const folder = folderPrefix.endsWith("/") ? folderPrefix.slice(0, -1) : folderPrefix;
    return `/v1/ui/buckets/${encodeURIComponent(bucket)}/folders/${encodeKeyPath(folder)}/delete${
      dryRun ? "?dry_run=true" : ""
    }`;
  };

  const fetchPage = useCallback(
    async (p: string, startAfter: string | null, append: boolean) => {
      const seq = listSeq.current;
      try {
        const data = await uiJson<UiObjectList>(listUrl(p, startAfter));
        // A newer request took over (navigation): drop the stale answer.
        if (seq !== listSeq.current) return;
        setEntries((prev) => (append && prev ? [...prev, ...data.entries] : data.entries));
        // Multi-page pages can deliver the same prefix again — dedupe.
        setFolders((prev) =>
          append ? [...new Set([...prev, ...data.common_prefixes])] : data.common_prefixes,
        );
        setNextCursor(data.truncated ? data.next_start_after : null);
        setError(null);
      } catch (e) {
        // A newer request took over: drop the stale error too, so a failed
        // old-prefix fetch can neither set nor persist an error under the
        // new prefix (the success guard above alone would let a late error
        // land after the newer listing already cleared it).
        if (seq !== listSeq.current) return;
        setError(e instanceof Error ? e.message : String(e));
      }
    },
    // listUrl depends only on bucket — deps like the house containers.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [bucket],
  );

  useEffect(() => {
    // Navigation: every in-flight fetch becomes stale (guard, see listSeq).
    listSeq.current += 1;
    // B3 (final review): prefix/bucket change discards the old listing —
    // otherwise it hangs under the new breadcrumbs until the new fetch
    // arrives (the mount path is unchanged: everything is already empty).
    setEntries(null);
    setFolders([]);
    setNextCursor(null);
    void fetchPage(prefix, null, false);
  }, [prefix, bucket, fetchPage]);

  /** Reload after mutations — never throws (errors land in the error state). */
  const reload = () => fetchPage(prefixRef.current, null, false);

  const loadMore = () => {
    if (!nextCursor) return;
    void fetchPage(prefixRef.current, nextCursor, true);
  };

  const closeDialog = () => {
    setDialog(null);
    setDialogError(null);
  };

  /** Dialog action: success closes the dialog + reloads the listing;
   *  error stays visible in the dialog (user corrects and repeats). */
  const runDialogAction = async (action: () => Promise<void>) => {
    setDialogBusy(true);
    setDialogError(null);
    try {
      await action();
      setDialog(null);
      await reload();
    } catch (e) {
      setDialogError(e instanceof Error ? e.message : String(e));
    } finally {
      setDialogBusy(false);
    }
  };

  const createFolder = (name: string) =>
    runDialogAction(async () => {
      const trimmed = name.trim();
      if (trimmed === "") return; // the required attribute holds the normal case
      // Contract Task 5: ?folder=1 STRICT — folder marker (0 bytes); the
      // server attaches the trailing slash, here the key goes without.
      await uiFetch(`${objectUrl(prefix + trimmed)}?folder=1`, { method: "PUT" });
    });

  const deleteFile = (entry: UiObjectEntry) =>
    runDialogAction(async () => {
      // Contract Task 5: DELETE is idempotent (204 also for a missing object).
      await uiFetch(objectUrl(entry.key), { method: "DELETE" });
    });

  /** Dry run (Task 6): POST ?dry_run=true counts without delete action —
   *  the count only appears in the confirm dialog. */
  const startFolderDelete = async (folderPrefix: string) => {
    setDialogError(null);
    try {
      const { count } = await uiJson<{ count: number }>(
        folderDeleteUrl(folderPrefix, true),
        { method: "POST" },
      );
      setDialog({ kind: "deleteFolder", prefix: folderPrefix, count });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  /** Confirm starts the job (202 {job_id}) — no listing reload here: the
   *  deletion runs only in the job, the end state reloads via onDone. */
  const confirmFolderDelete = async (folderPrefix: string) => {
    setDialogBusy(true);
    setDialogError(null);
    try {
      const { job_id } = await uiJson<{ job_id: string; total_keys: number }>(
        folderDeleteUrl(folderPrefix, false),
        { method: "POST" },
      );
      setDialog(null);
      setDeleteJobId(job_id);
    } catch (e) {
      setDialogError(e instanceof Error ? e.message : String(e));
    } finally {
      setDialogBusy(false);
    }
  };

  const onUploadPicked = async (event: ChangeEvent<HTMLInputElement>) => {
    const file = event.target.files?.[0];
    event.target.value = ""; // the same file can be chosen again
    if (!file) return;
    setUploadPct(0);
    setError(null);
    try {
      // Stream body: the file goes unchanged to xhr.send (no buffering in the
      // JS heap); progress comes from upload.onprogress (uiUpload).
      await uiUpload(objectUrl(prefix + file.name), file, (loaded, total) => {
        setUploadPct(total > 0 ? Math.min(100, Math.round((loaded / total) * 100)) : 0);
      });
      await reload();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setUploadPct(null);
    }
  };

  const download = async (entry: UiObjectEntry) => {
    setError(null);
    try {
      const res = await uiFetch(objectUrl(entry.key));
      const blob = await res.blob();
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = entry.key.split("/").pop() ?? entry.key;
      a.click();
      URL.revokeObjectURL(url);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const segments = prefix ? prefix.split("/").filter((s) => s !== "") : [];

  return (
    <div className="card">
      <div className="card-body">
        <div className="mb-2 d-flex flex-wrap align-items-center gap-2">
          {onBack && (
            <button
              type="button"
              className="btn btn-ghost btn-sm d-inline-flex align-items-center gap-1"
              onClick={onBack}
            >
              <IconArrowLeft aria-hidden="true" size={16} /> Back to bucket list
            </button>
          )}
          <button
            type="button"
            className="btn btn-outline-primary btn-sm d-inline-flex align-items-center gap-1"
            onClick={() => setDialog({ kind: "mkdir" })}
          >
            <IconPlus aria-hidden="true" size={16} /> Create folder
          </button>
          <input
            ref={fileInputRef}
            type="file"
            data-testid="upload-input"
            className="d-none"
            onChange={onUploadPicked}
          />
          <button
            type="button"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
            disabled={uploadPct !== null}
            onClick={() => fileInputRef.current?.click()}
          >
            <IconUpload aria-hidden="true" size={16} /> Upload
          </button>
          {uploadPct !== null && (
            <div className="progress" style={{ minWidth: 200, maxWidth: 320 }}>
              <div
                className="progress-bar"
                role="progressbar"
                aria-label="Upload progress"
                aria-valuenow={uploadPct}
                aria-valuemin={0}
                aria-valuemax={100}
                style={{ width: `${uploadPct}%` }}
              >
                {uploadPct} %
              </div>
            </div>
          )}
        </div>

        {/* Breadcrumbs (delimiter navigation): bucket root + per segment a
            click point that sets the prefix to this depth. */}
        <nav aria-label="Navigation" data-testid="breadcrumbs" className="mb-2">
          <button type="button" className="btn btn-link btn-sm p-0" onClick={() => setPrefix("")}>
            {bucket}
          </button>
          {segments.map((seg, i) => (
            <span key={i}>
              <span className="mx-1">/</span>
              <button
                type="button"
                className="btn btn-link btn-sm p-0"
                onClick={() => setPrefix(segments.slice(0, i + 1).join("/") + "/")}
              >
                {seg}
              </button>
            </span>
          ))}
        </nav>

        {error && <p className="text-danger">{error}</p>}
        {entries === null && !error && <p className="text-secondary">Loading objects…</p>}
        {entries !== null && entries.length === 0 && folders.length === 0 && (
          <div data-testid="objects-empty" className="text-secondary py-3 d-flex align-items-center gap-2">
            <IconFileOff aria-hidden="true" size={32} />
            <p className="mb-0">No objects in this folder</p>
          </div>
        )}
        {entries !== null && (entries.length > 0 || folders.length > 0) && (
          <table className="table table-striped">
            <thead>
              <tr>
                <th>Name</th>
                <th>Type</th>
                <th>Size</th>
                <th>Modified</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {folders.map((f) => {
                const name = f.endsWith("/") ? f.slice(0, -1) : f;
                return (
                  <tr key={f} data-testid={`folder-row-${name}`}>
                    <td>
                      <button type="button" className="btn btn-link btn-sm p-0" onClick={() => setPrefix(f)}>
                        {name}
                      </button>
                    </td>
                    <td>Folder</td>
                    <td>—</td>
                    <td>—</td>
                    <td>
                      {/* M2: while a delete job runs, the button stays locked,
                          until the job view is closed — a second job
                          could not leave the view orphaned. */}
                      <button
                        type="button"
                        className="btn btn-outline-danger btn-sm d-inline-flex align-items-center gap-1"
                        disabled={deleteJobId !== null}
                        onClick={() => void startFolderDelete(f)}
                      >
                        <IconTrash aria-hidden="true" size={16} /> Delete
                      </button>
                    </td>
                  </tr>
                );
              })}
              {entries.map((e) => (
                <tr key={e.key} data-testid={`file-row-${e.key}`}>
                  <td>{e.key}</td>
                  <td>File</td>
                  <td>{e.size}</td>
                  <td>{new Date(e.last_modified_ms).toISOString()}</td>
                  <td>
                    <button
                      type="button"
                      className="btn btn-ghost btn-sm d-inline-flex align-items-center gap-1"
                      onClick={() => void download(e)}
                    >
                      <IconDownload aria-hidden="true" size={16} /> Download
                    </button>
                    <button
                      type="button"
                      className="btn btn-outline-danger btn-sm ms-1 d-inline-flex align-items-center gap-1"
                      onClick={() => setDialog({ kind: "deleteFile", entry: e })}
                    >
                      <IconTrash aria-hidden="true" size={16} /> Delete
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
        {nextCursor && (
          <button
            type="button"
            className="btn btn-ghost btn-sm mt-2 d-inline-flex align-items-center gap-1"
            onClick={loadMore}
          >
            <IconRefresh aria-hidden="true" size={16} /> Load more
          </button>
        )}

        {dialog?.kind === "mkdir" && (
          <MkdirDialog onClose={closeDialog} onSubmit={createFolder} error={dialogError} busy={dialogBusy} />
        )}
        {dialog?.kind === "deleteFile" && (
          <div className="card mt-4" data-testid="delete-file-dialog">
            <div className="card-body">
              <p className="d-flex align-items-start gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
                <span>Delete object «{dialog.entry.key}»?</span>
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-danger btn-sm"
                disabled={dialogBusy}
                onClick={() => void deleteFile(dialog.entry)}
              >
                <IconTrash aria-hidden="true" size={16} /> Delete permanently
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                Cancel
              </button>
            </div>
          </div>
        )}
        {dialog?.kind === "deleteFolder" && (
          <div className="card mt-4" data-testid="folder-delete-dialog">
            <div className="card-body">
              <p className="d-flex align-items-start gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
                <span>
                  Folder «{dialog.prefix}» contains {dialog.count} keys (incl. marker). Delete
                  recursively — all keys and the marker disappear?
                </span>
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-danger btn-sm"
                disabled={dialogBusy}
                onClick={() => void confirmFolderDelete(dialog.prefix)}
              >
                <IconTrash aria-hidden="true" size={16} /> Yes, delete
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                No
              </button>
            </div>
          </div>
        )}

        {/* Shared job view (Task 6/7): sequential polling, M4 clamp,
            Cancel + end states — here with onDone = reload listing. */}
        {deleteJobId && (
          <DeleteJobView
            jobId={deleteJobId}
            onDone={() => void reload()}
            onClose={() => setDeleteJobId(null)}
          />
        )}
      </div>
    </div>
  );
}
