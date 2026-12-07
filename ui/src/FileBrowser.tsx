import { useCallback, useEffect, useRef, useState } from "react";
import type { ChangeEvent, FormEvent } from "react";
import {
  CButton,
  CCard,
  CCardBody,
  CFormInput,
  CFormLabel,
  CProgressBar,
  CTable,
  CTableBody,
  CTableDataCell,
  CTableHead,
  CTableHeaderCell,
  CTableRow,
} from "@coreui/react";
import { uiFetch, uiJson, uiUpload } from "./ui-api";
import { DeleteJobView } from "./BucketsPanel";
import type { UiObjectEntry, UiObjectList } from "./types";

/**
 * Datei-Browser (Plan 4, Task 8; Vertraege Task 5 + Task 6): Ordner-/Objekt-
 * Listing mit Breadcrumbs (Delimiter-Navigation), Upload (Stream-PUT mit
 * XHR-Fortschritt), Download (Blob), Datei-Loesch-Confirm, Ordner anlegen
 * (`?folder=1`) und Ordner-Loesch-Flow (trockene Vorlage mit Count -> Confirm
 * -> Job-Polling ueber die geteilte DeleteJobView).
 *
 * House-Muster: ein Container mit Fetch + Inline-Karten als Dialoge (kein
 * Portal/Modal); Polling lives in DeleteJobView (await-then-schedule, nie
 * setInterval).
 */

type BrowserDialog =
  | { kind: "mkdir" }
  | { kind: "deleteFile"; entry: UiObjectEntry }
  | { kind: "deleteFolder"; prefix: string; count: number };

/**
 * Key-Felder pro Segment percent-kodieren: Schraegstriche bleiben Pfad-
 * trenner (Wildcard-Schwanz der Objekt-/Ordner-Route), Sonderzeichen (#, ?,
 * %, Leerzeichen, Umlaute) werden kodiert — Wire-Form wie die e2e-Tests.
 */
const encodeKeyPath = (key: string): string => key.split("/").map(encodeURIComponent).join("/");

/** Anlegen-Dialog: PUT ?folder=1 (Task-5-Vertrag, Ordner-Marker). */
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
    <CCard className="mt-3" data-testid="mkdir-dialog">
      <CCardBody>
        <h2 className="h5">Ordner anlegen</h2>
        <form onSubmit={submit}>
          <div className="mb-2">
            <CFormLabel htmlFor="mkdir-name">Ordnername</CFormLabel>
            <CFormInput id="mkdir-name" value={name} onChange={(e) => setName(e.target.value)} required />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <CButton type="submit" color="primary" size="sm" disabled={busy}>
            Anlegen
          </CButton>
          <CButton type="button" color="secondary" size="sm" className="ms-2" onClick={onClose}>
            Abbrechen
          </CButton>
        </form>
      </CCardBody>
    </CCard>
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

  // Der Job-Sicht-Callback (onDone) lebt in DeleteJobView einmalig im Effect —
  // ein Ref haelt den aktuellen Prefix ohne stale Closure.
  const prefixRef = useRef(prefix);
  prefixRef.current = prefix;

  const listUrl = (p: string, startAfter: string | null): string => {
    const q = new URLSearchParams({ prefix: p, delimiter: "/" });
    if (startAfter) q.set("start_after", startAfter);
    return `/v1/ui/buckets/${encodeURIComponent(bucket)}/objects?${q.toString()}`;
  };

  const objectUrl = (key: string): string =>
    `/v1/ui/buckets/${encodeURIComponent(bucket)}/objects/${encodeKeyPath(key)}`;

  /** Ordner-Loesch-Route (Task 6): der Trailing-Slash entfaellt im Pfad —
   *  der Server normalisiert auf "<ordner>/" (Marker + Kinder). */
  const folderDeleteUrl = (folderPrefix: string, dryRun: boolean): string => {
    const folder = folderPrefix.endsWith("/") ? folderPrefix.slice(0, -1) : folderPrefix;
    return `/v1/ui/buckets/${encodeURIComponent(bucket)}/folders/${encodeKeyPath(folder)}/delete${
      dryRun ? "?dry_run=true" : ""
    }`;
  };

  const fetchPage = useCallback(
    async (p: string, startAfter: string | null, append: boolean) => {
      const data = await uiJson<UiObjectList>(listUrl(p, startAfter));
      setEntries((prev) => (append && prev ? [...prev, ...data.entries] : data.entries));
      // Mehrseitige Pages koennen denselben Prefix wieder Liefern — dedupen.
      setFolders((prev) =>
        append ? [...new Set([...prev, ...data.common_prefixes])] : data.common_prefixes,
      );
      setNextCursor(data.truncated ? data.next_start_after : null);
      setError(null);
    },
    // listUrl haengt nur am bucket — deps wie die House-Container.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [bucket],
  );

  useEffect(() => {
    // B3 (Final-Review): Prefix-/Bucket-Wechsel verwirft das alte Listing —
    // sonst haengt es unter den neuen Breadcrumbs, bis der neue Fetch
    // eintrifft (der Mount-Pfad ist unveraendert: alles ist schon leer).
    setEntries(null);
    setFolders([]);
    setNextCursor(null);
    void fetchPage(prefix, null, false).catch((e) =>
      setError(e instanceof Error ? e.message : String(e)),
    );
  }, [prefix, bucket, fetchPage]);

  /** Reload fuer nach Mutationen — wirft nie (Fehler landen im Error-State). */
  const reload = () =>
    fetchPage(prefixRef.current, null, false).catch((e) =>
      setError(e instanceof Error ? e.message : String(e)),
    );

  const loadMore = () => {
    if (!nextCursor) return;
    void fetchPage(prefixRef.current, nextCursor, true).catch((e) =>
      setError(e instanceof Error ? e.message : String(e)),
    );
  };

  const closeDialog = () => {
    setDialog(null);
    setDialogError(null);
  };

  /** Dialog-Aktion: Erfolg schliesst den Dialog + laedt das Listing neu;
   *  Fehler bleibt im Dialog sichtbar (Nutzer korrigiert und wiederholt). */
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
      if (trimmed === "") return; // requiredAttribut haelt den Normalfall
      // Vertrag Task 5: ?folder=1 STRIKT — Ordner-Marker (0 Bytes); der
      // Server haengt den Traillingslash an, hier geht der Key ohne.
      await uiFetch(`${objectUrl(prefix + trimmed)}?folder=1`, { method: "PUT" });
    });

  const deleteFile = (entry: UiObjectEntry) =>
    runDialogAction(async () => {
      // Vertrag Task 5: DELETE ist idempotent (204 auch fuer fehlendes Objekt).
      await uiFetch(objectUrl(entry.key), { method: "DELETE" });
    });

  /** Trockene Vorlage (Task 6): POST ?dry_run=true zaehlt ohne Loeschaktion —
   *  der Count steht erst im Confirm-Dialog. */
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

  /** Confirm startet den Job (202 {job_id}) — ohne Listing-Reload hier: die
   *  Loeschung laeft erst im Job, der Endzustand laedt ueber onDone neu. */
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
    event.target.value = ""; // dieselbe Datei laesst sich erneut waehlen
    if (!file) return;
    setUploadPct(0);
    setError(null);
    try {
      // Stream-Body: der File geht unveraendert an xhr.send (kein Puffern im
      // JS-Heap); Fortschritt kommt aus upload.onprogress (uiUpload).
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
    <div>
      <div className="mb-2 d-flex flex-wrap align-items-center gap-2">
        {onBack && (
          <CButton color="secondary" size="sm" onClick={onBack}>
            Zurück zur Bucket-Liste
          </CButton>
        )}
        <CButton color="primary" size="sm" onClick={() => setDialog({ kind: "mkdir" })}>
          Ordner anlegen
        </CButton>
        <input
          ref={fileInputRef}
          type="file"
          data-testid="upload-input"
          className="d-none"
          onChange={onUploadPicked}
        />
        <CButton
          color="primary"
          size="sm"
          disabled={uploadPct !== null}
          onClick={() => fileInputRef.current?.click()}
        >
          Hochladen
        </CButton>
        {uploadPct !== null && (
          <div className="progress" style={{ minWidth: 200, maxWidth: 320 }}>
            <CProgressBar value={uploadPct}>{uploadPct} %</CProgressBar>
          </div>
        )}
      </div>

      {/* Breadcrumbs (Delimiter-Navigation): Bucket-Wurzel + je Segment ein
          Klick-Punkt, der den Prefix auf diese Tiefe setzt. */}
      <nav aria-label="Navigation" data-testid="breadcrumbs" className="mb-2">
        <CButton color="link" size="sm" className="p-0" onClick={() => setPrefix("")}>
          {bucket}
        </CButton>
        {segments.map((seg, i) => (
          <span key={i}>
            <span className="mx-1">/</span>
            <CButton
              color="link"
              size="sm"
              className="p-0"
              onClick={() => setPrefix(segments.slice(0, i + 1).join("/") + "/")}
            >
              {seg}
            </CButton>
          </span>
        ))}
      </nav>

      {error && <p className="text-danger">{error}</p>}
      {entries === null && !error && <p className="text-medium-emphasis">Lade Objekte…</p>}
      {entries !== null && entries.length === 0 && folders.length === 0 && (
        <p className="text-medium-emphasis">Keine Objekte in diesem Ordner</p>
      )}
      {entries !== null && (entries.length > 0 || folders.length > 0) && (
        <CTable striped>
          <CTableHead>
            <CTableRow>
              <CTableHeaderCell>Name</CTableHeaderCell>
              <CTableHeaderCell>Typ</CTableHeaderCell>
              <CTableHeaderCell>Grösse</CTableHeaderCell>
              <CTableHeaderCell>Geändert</CTableHeaderCell>
              <CTableHeaderCell>Aktionen</CTableHeaderCell>
            </CTableRow>
          </CTableHead>
          <CTableBody>
            {folders.map((f) => {
              const name = f.endsWith("/") ? f.slice(0, -1) : f;
              return (
                <CTableRow key={f} data-testid={`folder-row-${name}`}>
                  <CTableDataCell>
                    <CButton color="link" size="sm" className="p-0" onClick={() => setPrefix(f)}>
                      {name}
                    </CButton>
                  </CTableDataCell>
                  <CTableDataCell>Ordner</CTableDataCell>
                  <CTableDataCell>—</CTableDataCell>
                  <CTableDataCell>—</CTableDataCell>
                  <CTableDataCell>
                    {/* M2: laeuft ein Loesch-Job, bleibt die Taste gesperrt,
                        bis die Job-Sicht geschlossen ist — ein zweiter Job
                        koennte die Ansicht nicht verwaissen lassen. */}
                    <CButton
                      color="danger"
                      size="sm"
                      disabled={deleteJobId !== null}
                      onClick={() => void startFolderDelete(f)}
                    >
                      Löschen
                    </CButton>
                  </CTableDataCell>
                </CTableRow>
              );
            })}
            {entries.map((e) => (
              <CTableRow key={e.key} data-testid={`file-row-${e.key}`}>
                <CTableDataCell>{e.key}</CTableDataCell>
                <CTableDataCell>Datei</CTableDataCell>
                <CTableDataCell>{e.size}</CTableDataCell>
                <CTableDataCell>{new Date(e.last_modified_ms).toISOString()}</CTableDataCell>
                <CTableDataCell>
                  <CButton color="secondary" size="sm" onClick={() => void download(e)}>
                    Herunterladen
                  </CButton>
                  <CButton
                    color="danger"
                    size="sm"
                    className="ms-1"
                    onClick={() => setDialog({ kind: "deleteFile", entry: e })}
                  >
                    Löschen
                  </CButton>
                </CTableDataCell>
              </CTableRow>
            ))}
          </CTableBody>
        </CTable>
      )}
      {nextCursor && (
        <CButton color="secondary" size="sm" className="mt-2" onClick={loadMore}>
          Mehr laden
        </CButton>
      )}

      {dialog?.kind === "mkdir" && (
        <MkdirDialog onClose={closeDialog} onSubmit={createFolder} error={dialogError} busy={dialogBusy} />
      )}
      {dialog?.kind === "deleteFile" && (
        <CCard className="mt-3" data-testid="delete-file-dialog">
          <CCardBody>
            <p>Objekt «{dialog.entry.key}» wirklich löschen?</p>
            {dialogError && <p className="text-danger">{dialogError}</p>}
            <CButton
              color="danger"
              size="sm"
              disabled={dialogBusy}
              onClick={() => void deleteFile(dialog.entry)}
            >
              Endgültig löschen
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={closeDialog}>
              Abbrechen
            </CButton>
          </CCardBody>
        </CCard>
      )}
      {dialog?.kind === "deleteFolder" && (
        <CCard className="mt-3" data-testid="folder-delete-dialog">
          <CCardBody>
            <p>
              Ordner «{dialog.prefix}» enthält {dialog.count} Keys (inkl. Marker). Rekursiv
              löschen — alle Keys und der Marker verschwinden?
            </p>
            {dialogError && <p className="text-danger">{dialogError}</p>}
            <CButton
              color="danger"
              size="sm"
              disabled={dialogBusy}
              onClick={() => void confirmFolderDelete(dialog.prefix)}
            >
              Ja, löschen
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={closeDialog}>
              Nein
            </CButton>
          </CCardBody>
        </CCard>
      )}

      {/* Geteilte Job-Sicht (Task 6/7): sequentielles Polling, M4-Klemmung,
          Cancel + Endzustaende — hier mit onDone = Listing neu laden. */}
      {deleteJobId && (
        <DeleteJobView
          jobId={deleteJobId}
          onDone={() => void reload()}
          onClose={() => setDeleteJobId(null)}
        />
      )}
    </div>
  );
}