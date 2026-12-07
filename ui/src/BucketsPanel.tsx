import { useCallback, useEffect, useState } from "react";
import type { FormEvent } from "react";
import {
  CBadge,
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
import { uiFetch, uiJson } from "./ui-api";
import type { UiBucket, UiDeleteJob, UiDeleteJobState } from "./types";

/**
 * Poll-Takt fuer Loesch-Jobs: ~2 s sequentiel (await-then-schedule — wie
 * RebuildPanel; Pflichtregel aus Plan 3: NIEMALS setInterval, der Endpunkt
 * soll nie parallel stapeln).
 */
const POLL_MS = 2000;

const JOB_STATE_LABEL: Record<UiDeleteJobState, string> = {
  queued: "wartend",
  running: "läuft",
  done: "abgeschlossen",
  failed: "fehlgeschlagen",
  cancelled: "abgebrochen",
};

const JOB_STATE_COLOR: Record<UiDeleteJobState, string> = {
  queued: "secondary",
  running: "success",
  done: "info",
  failed: "danger",
  cancelled: "warning",
};

/** Endzustaende (Task-6-Vertrag): nach diesen States wird nicht mehr gepollt. */
const TERMINAL_STATES: ReadonlySet<UiDeleteJobState> = new Set<UiDeleteJobState>([
  "done",
  "failed",
  "cancelled",
]);

/**
 * Fortschritt in Prozent, geklemmt auf [0, 100] (Ledger M4): unter Concurrent
 * Writes kann `deleted_keys` `total_keys` uebersteigen — die Anzeige folgt dem
 * Ist-Stand, nie > 100 % und nie negativ. `done` ist immer 100 % (auch bei
 * 0 Keys — ein leeres Bucket ist vollstaendig geloescht).
 */
export function jobPct(job: UiDeleteJob): number {
  if (job.state === "done") return 100;
  if (job.total_keys <= 0) return 0;
  const pct = Math.round((job.deleted_keys / job.total_keys) * 100);
  return Math.min(100, Math.max(0, pct));
}

/**
 * Polling-Container fuer einen Loesch-Job (Task-6-Vertrag):
 * GET /v1/ui/deletes/{id} sequentiel alle ~2 s. Endzustaende beenden das
 * Polling; `done` meldet der Parent-Liste (Bucket ist dann weg). `failed`
 * zeigt den Server-Fehlertext + den ehrlichen Stand, `cancelled` den
 * ehrlichen Stand (der Rest bleibt erhalten).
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
          if (data.state === "done") onDone(); // Bucket weg — Liste neu laden
          return;
        }
      } catch (e) {
        // Transiente Fehler (Netz/503) lassen das Polling laufen — wie
        // RebuildPanel; der letzte bekannte Stand bleibt sichtbar.
        if (!cancelled) setError(e instanceof Error ? e.message : String(e));
      }
      if (!cancelled) timer = window.setTimeout(load, POLL_MS);
    };
    load();
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
    // bewusst nur jobId: onDone/onClose sind stabil (useCallback im Parent).
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jobId]);

  const cancel = async () => {
    try {
      // Vertrag Task 6: 202 {} — das Flag wird zwischen den Batches geprueft.
      await uiFetch(`/v1/ui/deletes/${jobId}/cancel`, { method: "POST" });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  if (error && !job) {
    return <p className="text-danger mt-3">Loesch-Job nicht erreichbar: {error}</p>;
  }
  if (!job) {
    return <p className="text-medium-emphasis mt-3">Lade Loesch-Job…</p>;
  }

  const pct = jobPct(job);
  const active = job.state === "queued" || job.state === "running";
  const terminal = TERMINAL_STATES.has(job.state);
  return (
    <CCard className="mt-3" data-testid={`delete-job-${job.id}`}>
      <CCardBody>
        <p>
          Job {job.id} · {job.kind === "bucket_recursive" ? "Bucket" : "Ordner"} «{job.bucket}
          {job.prefix}» ·{" "}
          <CBadge color={JOB_STATE_COLOR[job.state]}>{JOB_STATE_LABEL[job.state]}</CBadge>
        </p>
        <div className="progress">
          <CProgressBar color={JOB_STATE_COLOR[job.state]} value={pct}>
            {pct} %
          </CProgressBar>
        </div>
        {/* Ehrliche Rohezahlen (Ledger M4): auch 5/3 bleibt sichtbar — nur der
            Balken klemmt. */}
        <p className="text-medium-emphasis">
          {job.deleted_keys} / {job.total_keys} Keys gelöscht
        </p>
        {job.state === "failed" && job.error && <p className="text-danger">{job.error}</p>}
        {job.state === "cancelled" && (
          <p className="text-medium-emphasis">Abgebrochen — der Rest bleibt erhalten.</p>
        )}
        {active && (
          <CButton color="danger" size="sm" onClick={cancel}>
            Abbrechen
          </CButton>
        )}
        {terminal && (
          <CButton color="secondary" size="sm" className="ms-2" onClick={onClose}>
            Schliessen
          </CButton>
        )}
      </CCardBody>
    </CCard>
  );
}

/** Anlegen-Dialog (Task 4): POST /v1/ui/buckets {"name", "factor"?}. */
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
  const [factor, setFactor] = useState("3");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(name, factor);
  };

  return (
    <CCard className="mt-3" data-testid="create-dialog">
      <CCardBody>
        <h2 className="h5">Bucket anlegen</h2>
        <form onSubmit={submit}>
          <div className="mb-2">
            <CFormLabel htmlFor="create-name">Name</CFormLabel>
            <CFormInput
              id="create-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>
          <div className="mb-2">
            <CFormLabel htmlFor="create-factor">Faktor</CFormLabel>
            <CFormInput
              id="create-factor"
              type="number"
              min={3}
              value={factor}
              onChange={(e) => setFactor(e.target.value)}
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <CButton type="submit" color="primary" size="sm">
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

/**
 * Patch-Dialog (Task 4): PATCH /v1/ui/buckets/{name} {"factor"?, "owner"?>.
 * Prefill mit dem aktuellen Wert; leere Felder werden weggelassen (der
 * Server committet Faktor und Owner nacheinander — leere Owner ware ein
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
    <CCard className="mt-3" data-testid="patch-dialog">
      <CCardBody>
        <h2 className="h5">Bucket «{bucket.name}» bearbeiten</h2>
        <form onSubmit={submit}>
          <div className="mb-2">
            <CFormLabel htmlFor="patch-factor">Faktor</CFormLabel>
            <CFormInput
              id="patch-factor"
              type="number"
              min={3}
              value={factor}
              onChange={(e) => setFactor(e.target.value)}
            />
          </div>
          <div className="mb-2">
            <CFormLabel htmlFor="patch-owner">Owner</CFormLabel>
            <CFormInput
              id="patch-owner"
              value={owner}
              onChange={(e) => setOwner(e.target.value)}
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <CButton type="submit" color="primary" size="sm">
            Speichern
          </CButton>
          <CButton type="button" color="secondary" size="sm" className="ms-2" onClick={onClose}>
            Abbrechen
          </CButton>
        </form>
      </CCardBody>
    </CCard>
  );
}

type BucketDialog =
  | { kind: "create" }
  | { kind: "patch"; bucket: UiBucket }
  | { kind: "delete"; bucket: UiBucket }
  | { kind: "recursive"; bucket: UiBucket; count: number };

/**
 * Bucket-Seite (Plan 4, Task 7; Vertraege Task 4 + Task 6): Liste, Anlegen,
 * Faktor/Owner-Patch, Leer-Loesch-Confirm und der rekursive Loesch-Flow
 * (trockene Vorlage mit Count -> Confirm -> Job-Polling alle 2 s).
 *
 * House-Muster: ein Container mit Fetch + reine Darstellung inline; kein
 * State-Kit, Dialoge sind Inline-Karten (keine Portale).
 */
export function BucketsPanel({
  onOpenBrowser,
}: {
  /** Task 8: oeffnet den Datei-Browser fuer ein Bucket (App verdrahtet). */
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

  /** Dialog-Aktion: Erfolg schliesst den Dialog + laedt die Liste neu;
   *  Fehler bleibt im Dialog sichtbar (Nutzer korrigiert und wiederholt). */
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
      // Nur leere Buckets: der Server antwortet 409 bucket_not_empty, wenn
      // doch Keys drin sind — der Fehler bleibt im Dialog sichtbar.
      await uiFetch(`/v1/ui/buckets/${encodeURIComponent(name)}`, { method: "DELETE" });
    });

  /** Trockene Vorlage (Task 4/6): DELETE ?dry_run=true zaehlt ohne
   *  Loeschaktion — der Count steht erst im Confirm-Dialog. */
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
    <div>
      <div className="mb-2">
        <CButton color="primary" size="sm" onClick={() => setDialog({ kind: "create" })}>
          Bucket anlegen
        </CButton>
      </div>
      {error && <p className="text-danger">Buckets nicht erreichbar: {error}</p>}
      {buckets === null && !error && <p className="text-medium-emphasis">Lade Buckets…</p>}
      {buckets !== null && buckets.length === 0 && !error && (
        <p className="text-medium-emphasis">Keine Buckets vorhanden</p>
      )}
      {buckets !== null && buckets.length > 0 && (
        <CTable striped>
          <CTableHead>
            <CTableRow>
              <CTableHeaderCell>Name</CTableHeaderCell>
              <CTableHeaderCell>Faktor</CTableHeaderCell>
              <CTableHeaderCell>Owner</CTableHeaderCell>
              <CTableHeaderCell>Erstellt</CTableHeaderCell>
              <CTableHeaderCell>Aktionen</CTableHeaderCell>
            </CTableRow>
          </CTableHead>
          <CTableBody>
            {buckets.map((b) => (
              <CTableRow key={b.name} data-testid={`bucket-row-${b.name}`}>
                <CTableDataCell>{b.name}</CTableDataCell>
                <CTableDataCell>{b.factor}</CTableDataCell>
                <CTableDataCell>{b.owner}</CTableDataCell>
                <CTableDataCell>{new Date(b.created_at_ms).toISOString()}</CTableDataCell>
                <CTableDataCell>
                  <CButton
                    color="secondary"
                    size="sm"
                    onClick={() => setDialog({ kind: "patch", bucket: b })}
                  >
                    Bearbeiten
                  </CButton>
                  {onOpenBrowser && (
                    <CButton
                      color="secondary"
                      size="sm"
                      className="ms-1"
                      onClick={() => onOpenBrowser(b)}
                    >
                      Browser
                    </CButton>
                  )}
                  <CButton
                    color="danger"
                    size="sm"
                    className="ms-1"
                    onClick={() => setDialog({ kind: "delete", bucket: b })}
                  >
                    Löschen
                  </CButton>
                  {/* M2/B1 (Final-Review): laeuft bzw. ist ein Job in der
                      Ansicht, bleibt die Taste gesperrt — ein zweiter
                      rekursiver Loeschlauf verliess die erste Job-Sicht
                      verwaist (Server loescht weiter, kein Re-Track-Pfad).
                      Symmetrisch zu FileBrowser.tsx. */}
                  <CButton
                    color="danger"
                    size="sm"
                    className="ms-1"
                    disabled={job !== null}
                    onClick={() => startRecursive(b)}
                  >
                    Rekursiv löschen
                  </CButton>
                </CTableDataCell>
              </CTableRow>
            ))}
          </CTableBody>
        </CTable>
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
        <CCard className="mt-3" data-testid="delete-dialog">
          <CCardBody>
            <p>
              Bucket «{dialog.bucket.name}» wirklich löschen? Nur leere Buckets lassen sich so
              löschen — nicht-leere zeigen 409 und bleiben erhalten.
            </p>
            {dialogError && <p className="text-danger">{dialogError}</p>}
            <CButton color="danger" size="sm" onClick={() => deleteEmpty(dialog.bucket.name)}>
              Endgültig löschen
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={closeDialog}>
              Abbrechen
            </CButton>
          </CCardBody>
        </CCard>
      )}
      {dialog?.kind === "recursive" && (
        <CCard className="mt-3" data-testid="recursive-dialog">
          <CCardBody>
            <p>
              Bucket «{dialog.bucket.name}» enthält {dialog.count} Keys. Rekursiv löschen — alle
              Keys und das Bucket verschwinden?
            </p>
            {dialogError && <p className="text-danger">{dialogError}</p>}
            <CButton color="danger" size="sm" onClick={() => confirmRecursive(dialog.bucket)}>
              Ja, rekursiv löschen
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={closeDialog}>
              Nein
            </CButton>
          </CCardBody>
        </CCard>
      )}

      {job && <DeleteJobView jobId={job.jobId} onDone={load} onClose={() => setJob(null)} />}
    </div>
  );
}
