import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { BucketsPanel, jobPct } from "./BucketsPanel";
import type { UiBucket, UiDeleteJob } from "./types";

// Mock-JSON/HTTP-Antworten nach Haus-Muster (RebuildPanel.test.tsx):
// {ok, json} fuer Erfolg, {ok: false, status, json} fuer die UI-Fehlerform
// {"error", "code"} (Task-3/4/6-Vertrag).
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });
const errorResponse = (status: number, body: { error: string; code: string }) => ({
  ok: false,
  status,
  json: async () => body,
});

// Liste exakt nach dem Task-4-Vertrag (nacktes Array, Feld fuer Feld).
const BUCKET: UiBucket = { name: "medien", factor: 3, owner: "admin", created_at_ms: 1796428800000 };

// Job-Form exakt nach dem Task-6-Vertrag (DeleteJob-Struktur).
const JOB_ID = "a1b2c3d4e5f60718";
const baseJob = (over: Partial<UiDeleteJob> = {}): UiDeleteJob => ({
  id: JOB_ID,
  kind: "bucket_recursive",
  bucket: "medien",
  prefix: "",
  state: "running",
  deleted_keys: 1,
  total_keys: 3,
  error: null,
  started_ms: 1796594664976,
  ...over,
});

interface Call {
  url: string;
  init?: RequestInit;
}

/** Router-Fetch wie in den Tests: (url, methode) -> Antwort; ruft alles mit. */
function stubFetch(routes: (call: Call) => { ok: boolean; status: number; json: () => Promise<unknown> } | undefined) {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const call = { url: String(input), init };
      calls.push(call);
      const answer = routes(call);
      if (!answer) throw new Error(`unerwartete URL: ${call.url}`);
      return answer;
    }),
  );
  return calls;
}

const listRoute = (buckets: UiBucket[] = [BUCKET]) => (call: Call) => {
  if (call.url === "/v1/ui/buckets" && (call.init?.method ?? "GET") === "GET") {
    return jsonResponse(buckets);
  }
  return undefined;
};

// Fake-Timer-Flush: mount-Effekt + Fetch-Kette (mehrere Microtask-Hops) +
// React-Commit. advanceTimersByTimeAsync(0) feuert keine 2000-ms-Poll-Timer.
async function flush() {
  for (let i = 0; i < 3; i++) {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
  }
}

// Echt-Timer-Flush fuer die Interaktionstests (ein Makro-Tick leert die
// komplette Microtask-Queue vor dem Callback).
async function flushReal() {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

describe("BucketsPanel", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("bucket_liste_rendert_aktionen", async () => {
    vi.useFakeTimers();
    stubFetch(listRoute());
    render(<BucketsPanel />);
    await flush();

    const row = screen.getByTestId("bucket-row-medien");
    expect(within(row).getByText("medien")).toBeInTheDocument();
    expect(within(row).getByText("3")).toBeInTheDocument(); // Faktor
    expect(within(row).getByText("admin")).toBeInTheDocument(); // Owner
    // Aktionen pro Zeile + Anlegen-Button (Task-4/6-Flaechen).
    expect(within(row).getByRole("button", { name: "Bearbeiten" })).toBeInTheDocument();
    expect(within(row).getByRole("button", { name: "Löschen" })).toBeInTheDocument();
    expect(within(row).getByRole("button", { name: "Rekursiv löschen" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Bucket anlegen" })).toBeInTheDocument();
  });

  it("create_dialog_sendet_name_factor", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets" && call.init?.method === "POST") {
        return jsonResponse({ name: "neu", factor: 4, owner: "admin" }, 201);
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Bucket anlegen" }));
    const dialog = screen.getByTestId("create-dialog");
    fireEvent.change(within(dialog).getByLabelText("Name"), { target: { value: "neu" } });
    fireEvent.change(within(dialog).getByLabelText("Faktor"), { target: { value: "4" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Anlegen" }));
    await flush();

    const post = calls.find((c) => c.url === "/v1/ui/buckets" && c.init?.method === "POST");
    expect(post).toBeDefined();
    // Vertrag Task 4: Body {"name", "factor"}; Write traegt den CSRF-Header.
    expect(JSON.parse(String(post?.init?.body))).toEqual({ name: "neu", factor: 4 });
    expect(new Headers(post?.init?.headers).get("X-Nodar-UI")).toBe("1");
    // Erfolg: Dialog zu, Liste neu geladen (zweiter GET).
    expect(screen.queryByTestId("create-dialog")).toBeNull();
    expect(calls.filter((c) => c.url === "/v1/ui/buckets" && (c.init?.method ?? "GET") === "GET")).toHaveLength(2);
  });

  it("patch_dialog_sendet_faktor_oder_owner", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien" && call.init?.method === "PATCH") {
        return jsonResponse(null, 204);
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(
      within(screen.getByTestId("bucket-row-medien")).getByRole("button", { name: "Bearbeiten" }),
    );
    const dialog = screen.getByTestId("patch-dialog");
    // Prefill mit dem aktuellen Wert (Faktor zuerst, Owner zweiter Commit — Task 4).
    // number-Inputs liefern den Wert als Zahl (jest-dom toHaveValue).
    expect(within(dialog).getByLabelText("Faktor")).toHaveValue(3);
    expect(within(dialog).getByLabelText("Owner")).toHaveValue("admin");
    fireEvent.change(within(dialog).getByLabelText("Faktor"), { target: { value: "4" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Speichern" }));
    await flush();

    const patch = calls.find((c) => c.init?.method === "PATCH");
    expect(patch?.url).toBe("/v1/ui/buckets/medien");
    // Vertrag Task 4: {"factor"?, "owner"?} — leere Felder werden weggelassen.
    expect(JSON.parse(String(patch?.init?.body))).toEqual({ factor: 4, owner: "admin" });
    expect(new Headers(patch?.init?.headers).get("X-Nodar-UI")).toBe("1");
    expect(screen.queryByTestId("patch-dialog")).toBeNull();
  });

  it("delete_confirm_zeigt_dry_run_count", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      // Vertrag Task 4/6: DELETE ?dry_run=true zaehlt ohne Loeschaktion.
      if (call.url === "/v1/ui/buckets/medien?dry_run=true" && call.init?.method === "DELETE") {
        return jsonResponse({ count: 7 });
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Rekursiv löschen" }));
    await flush();

    const dialog = screen.getByTestId("recursive-dialog");
    expect(within(dialog).getByText(/7 Keys/)).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Ja, rekursiv löschen" })).toBeInTheDocument();
    // Trockene Vorlage aendert nichts: kein rekursiver DELETE gesendet.
    expect(calls.some((c) => c.url.includes("recursive=true"))).toBe(false);
  });

  it("job_polling_rendert_fortschritt", async () => {
    vi.useFakeTimers();
    // Job-Zustand change sich pro Poll: 1/3 (laufend) -> 5/3 (Ledger M4:
    // deleted_keys UEBER total_keys unter Concurrent Writes) -> 3/3 done.
    let job = baseJob();
    let jobReads = 0;
    // Poll 1 bleibt offen (deferred): der Haus-Beweis fuer sequentielles
    // Polling (await-then-schedule wie RebuildPanel) — ein Vortick darf
    // KEINEN zweiten Fetch produzieren.
    let settlePoll1!: (value: UiDeleteJob) => void;
    const pendingPoll1 = new Promise<UiDeleteJob>((resolve) => {
      settlePoll1 = resolve;
    });
    stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien?dry_run=true") return jsonResponse({ count: 3 });
      if (call.url === "/v1/ui/buckets/medien?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) {
        jobReads += 1;
        if (jobReads === 1) return { ok: true, status: 200, json: () => pendingPoll1 };
        const snapshot = { ...job };
        if (snapshot.deleted_keys === 5) job = { ...job, deleted_keys: 3, state: "done" };
        return jsonResponse(snapshot);
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    // Rekursiv-Loesch-Flow: dry_run-Count -> Confirm -> 202 -> Job-Polling.
    fireEvent.click(screen.getByRole("button", { name: "Rekursiv löschen" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Ja, rekursiv löschen" }));
    await flush();
    expect(jobReads).toBe(1); // erster Poll laeuft, Antwort offen

    // 20 s Vortick bei offener Antwort: kein zweiter Fetch (NIEMALS
    // setInterval — der Endpunkt duerfte nie parallel stapeln).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(jobReads).toBe(1);

    // Antwort trifft ein -> naechster Poll wird erst jetzt geplant (+2 s).
    await act(async () => {
      settlePoll1(baseJob()); // 1/3, laufend
      await vi.advanceTimersByTimeAsync(0);
    });
    job = { ...job, deleted_keys: 5 }; // Ledger M4: naechster Poll meldet 5/3
    expect(screen.getByText("33 %")).toBeInTheDocument();
    expect(screen.getByText("1 / 3 Keys gelöscht")).toBeInTheDocument();

    // Poll 2: 5/3 — der Fortschritt klemmt auf 100 % (Ledger M4: nie
    // > 100 %, nie negativ); die Rohezahl bleibt ehrlich sichtbar.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("100 %")).toBeInTheDocument();
    expect(screen.queryByText(/167/)).toBeNull();
    expect(screen.getByText("5 / 3 Keys gelöscht")).toBeInTheDocument();

    // Poll 3: done -> Endzustand, Polling stoppt.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("abgeschlossen")).toBeInTheDocument();
    expect(jobReads).toBe(3);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(jobReads).toBe(3); // kein weiterer Poll nach Endzustand

    // Die Klemm-Regel zusaetzlich unit-gepinnt (negativ + ueber 100).
    expect(jobPct({ ...baseJob(), deleted_keys: -5, total_keys: 3 })).toBe(0);
    expect(jobPct({ ...baseJob(), deleted_keys: 99, total_keys: 3 })).toBe(100);
    expect(jobPct({ ...baseJob(), deleted_keys: 0, total_keys: 0 })).toBe(0);
    expect(jobPct({ ...baseJob(), state: "done", deleted_keys: 0, total_keys: 0 })).toBe(100);
  });

  it("rekursiv_taste_gesperrt_solange_job_offen_ist", async () => {
    vi.useFakeTimers();
    let job = baseJob();
    stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien?dry_run=true") return jsonResponse({ count: 3 });
      if (call.url === "/v1/ui/buckets/medien?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) return jsonResponse(job);
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    const rekursiv = () => screen.getByRole("button", { name: "Rekursiv löschen" });
    expect(rekursiv()).toBeEnabled();
    fireEvent.click(rekursiv());
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Ja, rekursiv löschen" }));
    await flush();

    // B1 (Final-Review): solange die Job-Sicht offen ist, liesse ein zweiter
    // rekursiver Loeschlauf die erste Job-Sicht verwaissen — die Taste bleibt
    // gesperrt (symmetrisch zu FileBrowser.tsx).
    expect(rekursiv()).toBeDisabled();

    // Nach dem Schliessen der Job-Sicht (Endzustand) ist sie wieder frei.
    job = { ...job, state: "done", deleted_keys: 3 };
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    fireEvent.click(screen.getByRole("button", { name: "Schliessen" }));
    await flush();
    expect(rekursiv()).toBeEnabled();
  });

  it("cancel_button_sendet_cancel", async () => {
    vi.useFakeTimers();
    let job = baseJob({ deleted_keys: 1000, total_keys: 2100 });
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien?dry_run=true") return jsonResponse({ count: 2100 });
      if (call.url === "/v1/ui/buckets/medien?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}/cancel`) {
        // Vertrag Task 6: Cancel-Flag zwischen den Batches -> Endzustand
        // "cancelled" mit ehrlichem Ist-Stand.
        job = { ...job, state: "cancelled" };
        return jsonResponse({}, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) return jsonResponse(job);
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Rekursiv löschen" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Ja, rekursiv löschen" }));
    await flush();
    expect(screen.getByText("läuft")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Abbrechen" }));
    await flush();
    const cancel = calls.find((c) => c.url === `/v1/ui/deletes/${JOB_ID}/cancel`);
    expect(cancel).toBeDefined();
    // Vertrag Task 3/6: POST + CSRF-Header (Write).
    expect(cancel?.init?.method).toBe("POST");
    expect(new Headers(cancel?.init?.headers).get("X-Nodar-UI")).toBe("1");

    // Naechster Poll meldet "cancelled": ehrlicher Stand, kein Cancel mehr.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("abgebrochen")).toBeInTheDocument();
    expect(screen.getByText("1000 / 2100 Keys gelöscht")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Abbrechen" })).toBeNull();
  });

  it("failed_job_zeigt_fehlertext_und_ehrlichen_stand", async () => {
    vi.useFakeTimers();
    // Vertrag Task 6: failed = sofortiger Abbruch, KEIN Auto-Retry; der
    // Fehler-Text + der ehrliche deleted_keys-Stand sind Pflicht.
    const job = baseJob({
      state: "failed",
      deleted_keys: 2,
      total_keys: 2100,
      error: "Loeschung fehlgeschlagen: NoSuchKey",
    });
    stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien?dry_run=true") return jsonResponse({ count: 2100 });
      if (call.url === "/v1/ui/buckets/medien?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) return jsonResponse(job);
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Rekursiv löschen" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Ja, rekursiv löschen" }));
    await flush();

    expect(screen.getByText("fehlgeschlagen")).toBeInTheDocument();
    expect(screen.getByText("Loeschung fehlgeschlagen: NoSuchKey")).toBeInTheDocument();
    expect(screen.getByText("2 / 2100 Keys gelöscht")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Schliessen" })).toBeInTheDocument();
  });
});
