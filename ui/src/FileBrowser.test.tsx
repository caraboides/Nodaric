import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FileBrowser } from "./FileBrowser";
import { setUnauthorizedHandler } from "./ui-api";
import type { UiDeleteJob, UiObjectEntry, UiObjectList } from "./types";

// Mock-JSON/HTTP-Antworten nach Haus-Muster (BucketsPanel.test.tsx):
// {ok, json} fuer Erfolg, {ok, status, blob} fuer Downloads (Task 5 GET = Bytes).
const jsonResponse = (body: unknown, status = 200) => ({
  ok: true,
  status,
  json: async () => body,
  blob: async () => new Blob([JSON.stringify(body)]),
});
const blobResponse = (blob: Blob) => ({ ok: true, status: 200, blob: async () => blob });

// Listing exakt nach dem Task-5-Vertrag (Keys OHNE bucket\0-Praefix).
const ENTRY: UiObjectEntry = {
  key: "top.txt",
  size: 12,
  last_modified_ms: 1796428800000,
  etag: "abc123",
};
const LIST_ROOT: UiObjectList = {
  entries: [ENTRY],
  common_prefixes: ["backup/"],
  truncated: false,
  next_start_after: null,
};
const LIST_BACKUP: UiObjectList = {
  entries: [],
  common_prefixes: ["backup/2026/"],
  truncated: false,
  next_start_after: null,
};
const LIST_EMPTY: UiObjectList = {
  entries: [],
  common_prefixes: [],
  truncated: false,
  next_start_after: null,
};

// Job-Form exakt nach dem Task-6-Vertrag (DeleteJob-Struktur), hier Ordner-Job.
const JOB_ID = "a1b2c3d4e5f60718";
const baseJob = (over: Partial<UiDeleteJob> = {}): UiDeleteJob => ({
  id: JOB_ID,
  kind: "folder",
  bucket: "medien",
  prefix: "backup/",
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
function stubFetch(
  routes: (call: Call) => { ok: boolean; status: number; json?: () => Promise<unknown>; blob?: () => Promise<Blob> } | undefined,
) {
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

/** Listing-Route: prefix-Qualitaet entscheidet die Seite (delimiter ist fix "/"). */
const listRoute = (pages: Record<string, UiObjectList> = { "": LIST_ROOT }) => (call: Call) => {
  if (call.url.startsWith("/v1/ui/buckets/medien/objects?") && (call.init?.method ?? "GET") === "GET") {
    const prefix = new URL(call.url, "http://local").searchParams.get("prefix") ?? "";
    const page = pages[prefix] ?? LIST_EMPTY;
    return jsonResponse(page);
  }
  return undefined;
};

const listCalls = (calls: Call[]) => calls.filter((c) => c.url.startsWith("/v1/ui/buckets/medien/objects?"));

/** Fake-Timer-Flush: mount-Effekt + Fetch-Kette (mehrere Microtask-Hops) +
 *  React-Commit. advanceTimersByTimeAsync(0) feuert keine 2000-ms-Poll-Timer. */
async function flush() {
  for (let i = 0; i < 3; i++) {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
  }
}

/**
 * Fake-XHR fuer den Upload (fetch kann Upload-Fortschritt nicht melden —
 * uiUpload lebt deshalb auf XHR). Die Tests treiben die Events selbst:
 * emitProgress feuert upload.onprogress, finish settled die Anfrage.
 */
class FakeXHR {
  static last: FakeXHR | null = null;
  method = "";
  url = "";
  withCredentials = false;
  headers: Record<string, string> = {};
  body: unknown = null;
  status = 200;
  responseText = "";
  upload: { onprogress: ((e: { loaded: number; total: number; lengthComputable: boolean }) => void) | null } = {
    onprogress: null,
  };
  onload: (() => void) | null = null;
  onerror: (() => void) | null = null;

  open(method: string, url: string): void {
    this.method = method;
    this.url = url;
  }
  setRequestHeader(name: string, value: string): void {
    this.headers[name] = value;
  }
  send(body: unknown): void {
    this.body = body;
    FakeXHR.last = this;
  }
  emitProgress(loaded: number, total: number): void {
    this.upload.onprogress?.({ loaded, total, lengthComputable: true });
  }
  finish(status: number, responseText: string): void {
    this.status = status;
    this.responseText = responseText;
    this.onload?.();
  }
}

describe("FileBrowser", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    vi.useRealTimers();
    setUnauthorizedHandler(null);
    Reflect.deleteProperty(URL, "createObjectURL");
    Reflect.deleteProperty(URL, "revokeObjectURL");
  });

  it("listing_rendert_ordner_und_dateien", async () => {
    vi.useFakeTimers();
    const calls = stubFetch(listRoute());
    render(<FileBrowser bucket="medien" />);
    await flush();

    // Breadcrumbs:Bucket-Wurzel als Einstieg.
    const crumbs = screen.getByTestId("breadcrumbs");
    expect(within(crumbs).getByRole("button", { name: "medien" })).toBeInTheDocument();

    // Ordner-Zeile: klickbarer Name + rekursiver Loesch-Action.
    const folderRow = screen.getByTestId("folder-row-backup");
    expect(within(folderRow).getByRole("button", { name: "backup" })).toBeInTheDocument();
    expect(within(folderRow).getByRole("button", { name: "Löschen" })).toBeInTheDocument();

    // Datei-Zeile: Name, Groesse, Zeitstempel, Aktionen.
    const fileRow = screen.getByTestId("file-row-top.txt");
    expect(within(fileRow).getByText("top.txt")).toBeInTheDocument();
    expect(within(fileRow).getByText("12")).toBeInTheDocument();
    expect(within(fileRow).getByText(new Date(ENTRY.last_modified_ms).toISOString())).toBeInTheDocument();
    expect(within(fileRow).getByRole("button", { name: "Herunterladen" })).toBeInTheDocument();
    expect(within(fileRow).getByRole("button", { name: "Löschen" })).toBeInTheDocument();

    // Toolbar + keine Pagination bei truncated=false.
    expect(screen.getByRole("button", { name: "Ordner anlegen" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Hochladen" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Mehr laden" })).toBeNull();

    // Klick auf den Ordner-Namen navigiert per Prefix in den Ordner.
    fireEvent.click(within(folderRow).getByRole("button", { name: "backup" }));
    await flush();
    const prefixes = listCalls(calls).map((c) => new URL(c.url, "http://local").searchParams.get("prefix"));
    expect(prefixes).toEqual(["", "backup/"]);
    expect(new URL(listCalls(calls)[0].url, "http://local").searchParams.get("delimiter")).toBe("/");
  });

  it("breadcrumbs_navigieren_per_prefix", async () => {
    vi.useFakeTimers();
    const calls = stubFetch(
      listRoute({ "": LIST_ROOT, "backup/": LIST_BACKUP, "backup/2026/": LIST_EMPTY }),
    );
    render(<FileBrowser bucket="medien" />);
    await flush();

    // In "backup/" navigieren (Ordner-Zeile) — Breadcrumb waechst.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    const crumbs = screen.getByTestId("breadcrumbs");
    expect(within(crumbs).getByRole("button", { name: "backup" })).toBeInTheDocument();
    expect(screen.getByTestId("folder-row-backup/2026")).toBeInTheDocument();

    // Tiefer: "backup/2026/" — leerer Ordner meldet das ehrlich. Die Ordner-
    // Zeile zeigt den vollen Pfad-Namen, der Breadcrumb nur das Segment.
    fireEvent.click(
      within(screen.getByTestId("folder-row-backup/2026")).getByRole("button", {
        name: "backup/2026",
      }),
    );
    await flush();
    expect(screen.getByText("Keine Objekte in diesem Ordner")).toBeInTheDocument();

    // Breadcrumb "medien" zurueck zur Wurzel.
    fireEvent.click(within(screen.getByTestId("breadcrumbs")).getByRole("button", { name: "medien" }));
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    const prefixes = listCalls(calls).map((c) => new URL(c.url, "http://local").searchParams.get("prefix"));
    expect(prefixes).toEqual(["", "backup/", "backup/2026/", ""]);
  });

  it("prefixwechsel_verwirft_altes_listing", async () => {
    vi.useFakeTimers();
    // B3 (Final-Review): der Fetch fuer den neuen Prefix bleibt offen — bis
    // er eintrifft darf das alte Listing nicht unter den neuen Breadcrumbs
    // haengen.
    let settleBackup!: (value: UiObjectList) => void;
    const pendingBackup = new Promise<UiObjectList>((resolve) => {
      settleBackup = resolve;
    });
    stubFetch((call) => {
      if (call.url.startsWith("/v1/ui/buckets/medien/objects?") && (call.init?.method ?? "GET") === "GET") {
        const prefix = new URL(call.url, "http://local").searchParams.get("prefix") ?? "";
        if (prefix === "backup/") return { ok: true, status: 200, json: () => pendingBackup };
        if (prefix === "") return jsonResponse(LIST_ROOT);
        return jsonResponse(LIST_EMPTY);
      }
      return undefined;
    });
    render(<FileBrowser bucket="medien" />);
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    // Prefix gewechselt, Antwort fuer "backup/" noch offen: das Wurzel-
    // Listing ist verworfen (Statt alter Zeilen: Lade-Hinweis).
    expect(screen.queryByTestId("file-row-top.txt")).toBeNull();
    expect(screen.getByText("Lade Objekte…")).toBeInTheDocument();

    // Die Antwort trifft ein: das neue Rendering steht.
    await act(async () => {
      settleBackup(LIST_BACKUP);
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByTestId("folder-row-backup/2026")).toBeInTheDocument();
    expect(screen.queryByTestId("file-row-top.txt")).toBeNull();
  });

  it("upload_show_progress", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("XMLHttpRequest", FakeXHR);
    const calls = stubFetch(listRoute());
    render(<FileBrowser bucket="medien" />);
    await flush();

    const file = new File(["inhalt"], "neu.txt", { type: "text/plain" });
    const input = screen.getByTestId("upload-input");
    Object.defineProperty(input, "files", { value: [file], configurable: true });
    await act(async () => {
      fireEvent.change(input);
    });

    // Vertrag Task 5: PUT auf den Objekt-Pfad; Contract aus ui-api (CSRF +
    // Session) plus Stream-Body: der File geht unveraendert an XHR.send.
    const xhr = FakeXHR.last;
    expect(xhr).not.toBeNull();
    expect(xhr?.method).toBe("PUT");
    expect(xhr?.url).toBe("/v1/ui/buckets/medien/objects/neu.txt");
    expect(xhr?.headers["X-Nodar-UI"]).toBe("1");
    expect(xhr?.withCredentials).toBe(true);
    expect(xhr?.body).toBe(file);

    // Fortschritts-Events -> Prozent im Balken.
    act(() => {
      xhr?.emitProgress(50, 100);
    });
    expect(screen.getByText("50 %")).toBeInTheDocument();

    // Abschluss: Balken weg, Listing neu geladen (zweiter GET).
    await act(async () => {
      xhr?.finish(200, JSON.stringify({ etag: "e1", size: 6, version: 1 }));
    });
    expect(screen.queryByText("50 %")).toBeNull();
    expect(listCalls(calls)).toHaveLength(2);
  });

  it("upload_401_feuert_login_handler", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("XMLHttpRequest", FakeXHR);
    // Vertrag ui-api: 401 feuert den Handler VOR dem Throw — die App flippt
    // aufs LoginPanel; der Panel-Text kommt 1:1 vom Server.
    const handler = vi.fn();
    setUnauthorizedHandler(handler);
    stubFetch(listRoute());
    render(<FileBrowser bucket="medien" />);
    await flush();

    const file = new File(["x"], "g.txt");
    const input = screen.getByTestId("upload-input");
    Object.defineProperty(input, "files", { value: [file], configurable: true });
    await act(async () => {
      fireEvent.change(input);
    });
    await act(async () => {
      FakeXHR.last?.finish(401, JSON.stringify({ error: "Sitzung abgelaufen", code: "unauthorized" }));
    });

    expect(handler).toHaveBeenCalledTimes(1);
    expect(screen.getByText("Sitzung abgelaufen")).toBeInTheDocument();
  });

  it("download_loest_blob_aus", async () => {
    vi.useFakeTimers();
    const blob = new Blob(["inhalt"], { type: "text/plain" });
    // jsdom hat KEIN URL.createObjectURL — hier injiziert (TS-DOM-Lib kennt
    // die Methoden, die Laufzeit-Umgebung nicht).
    const createObjectURL = vi.fn((_obj: Blob) => "blob:mock-url");
    const revokeObjectURL = vi.fn((_url: string) => {});
    URL.createObjectURL = createObjectURL;
    URL.revokeObjectURL = revokeObjectURL;
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    const calls = stubFetch((call) => {
      // Verschachtelter Key: der Pfad traegt die Segmente, der Anchor den
      // letzten Abschnitt als Dateiname.
      if (call.url === "/v1/ui/buckets/medien/objects/dir/a.txt") return blobResponse(blob);
      if (call.url.startsWith("/v1/ui/buckets/medien/objects?")) {
        return jsonResponse({
          entries: [{ key: "dir/a.txt", size: 6, last_modified_ms: 1796428800000, etag: "abc" }],
          common_prefixes: [],
          truncated: false,
          next_start_after: null,
        } satisfies UiObjectList);
      }
      return undefined;
    });
    render(<FileBrowser bucket="medien" />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Herunterladen" }));
    await flush();

    // GET auf den Objekt-Pfad (Segment-Form, keine %2F-Verschmelzung).
    const get = calls.find((c) => c.url === "/v1/ui/buckets/medien/objects/dir/a.txt");
    expect(get).toBeDefined();
    expect(get?.init?.method ?? "GET").toBe("GET");
    // Blob-Erzeugung + Anchor-Download (nicht Browser-Internas pruefen).
    expect(createObjectURL).toHaveBeenCalledTimes(1);
    expect(createObjectURL.mock.calls[0]?.[0]).toBeInstanceOf(Blob);
    expect(clickSpy).toHaveBeenCalledTimes(1);
    const anchor = clickSpy.mock.instances[0] as unknown as HTMLAnchorElement;
    expect(anchor).toBeInstanceOf(HTMLAnchorElement);
    expect(anchor.getAttribute("href")).toBe("blob:mock-url");
    expect(anchor.getAttribute("download")).toBe("a.txt");
    expect(revokeObjectURL).toHaveBeenCalledWith("blob:mock-url");
  });

  it("file_delete_confirm_sendet_delete", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien/objects/top.txt" && call.init?.method === "DELETE") {
        return jsonResponse(null, 204); // Vertrag Task 5: 204 idempotent
      }
      return listRoute()(call);
    });
    render(<FileBrowser bucket="medien" />);
    await flush();

    // Confirm zuerst — kein Delete ohne Bestaetigung.
    fireEvent.click(within(screen.getByTestId("file-row-top.txt")).getByRole("button", { name: "Löschen" }));
    await flush();
    const dialog = screen.getByTestId("delete-file-dialog");
    expect(within(dialog).getByText(/top\.txt/)).toBeInTheDocument();
    expect(calls.some((c) => c.init?.method === "DELETE")).toBe(false);

    fireEvent.click(within(dialog).getByRole("button", { name: "Endgültig löschen" }));
    await flush();

    const del = calls.find((c) => c.url === "/v1/ui/buckets/medien/objects/top.txt" && c.init?.method === "DELETE");
    expect(del).toBeDefined();
    // Vertrag Task 3: Write traegt den CSRF-Header.
    expect(new Headers(del?.init?.headers).get("X-Nodar-UI")).toBe("1");
    // Erfolg: Dialog zu, Listing neu geladen.
    expect(screen.queryByTestId("delete-file-dialog")).toBeNull();
    expect(listCalls(calls)).toHaveLength(2);
  });

  it("folder_anlegen_sendet_folder_flag", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/medien/objects/backup/2026?folder=1" && call.init?.method === "PUT") {
        // Vertrag Task 5: Ordner-Marker — 0 Bytes, leeres-MD5.
        return jsonResponse({ etag: "d41d8cd98f00b204e9800998ecf8427e", size: 0, version: 1 });
      }
      return listRoute({ "": LIST_ROOT, "backup/": LIST_EMPTY })(call);
    });
    render(<FileBrowser bucket="medien" />);
    await flush();

    // Im Ordner "backup/" anlegen: der Key traegt den aktuellen Prefix.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Ordner anlegen" }));
    const dialog = screen.getByTestId("mkdir-dialog");
    fireEvent.change(within(dialog).getByLabelText("Ordnername"), { target: { value: "2026" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Anlegen" }));
    await flush();

    const put = calls.find((c) => c.init?.method === "PUT");
    expect(put?.url).toBe("/v1/ui/buckets/medien/objects/backup/2026?folder=1");
    // Vertrag Task 5: ?folder=1 STRIKT (nur der Wert "1").
    expect(new URL(put?.url ?? "", "http://local").searchParams.get("folder")).toBe("1");
    expect(new Headers(put?.init?.headers).get("X-Nodar-UI")).toBe("1");
    expect(screen.queryByTestId("mkdir-dialog")).toBeNull();
  });

  it("folder_delete_confirm_zeigt_count_und_pollt_job", async () => {
    vi.useFakeTimers();
    let jobReads = 0;
    // Poll 1 bleibt offen (deferred): Haus-Beweis fuer sequentielles Polling
    // (await-then-schedule) — ein Vortick darf KEINEN zweiten Fetch produzieren.
    let settlePoll1!: (value: UiDeleteJob) => void;
    const pendingPoll1 = new Promise<UiDeleteJob>((resolve) => {
      settlePoll1 = resolve;
    });
    const calls = stubFetch((call) => {
      const method = call.init?.method ?? "GET";
      if (call.url === "/v1/ui/buckets/medien/folders/backup/delete?dry_run=true" && method === "POST") {
        return jsonResponse({ count: 3 });
      }
      if (call.url === "/v1/ui/buckets/medien/folders/backup/delete" && method === "POST") {
        return jsonResponse({ job_id: JOB_ID, total_keys: 3 }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}/cancel` && method === "POST") {
        // Vertrag Task 6: 202 {} — Flag zwischen den Batches; der Endzustand
        // hier kommt aus dem Stub (poll 2 meldet done).
        return jsonResponse({}, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) {
        jobReads += 1;
        if (jobReads === 1) return { ok: true, status: 200, json: () => pendingPoll1 };
        return jsonResponse(baseJob({ state: "done", deleted_keys: 3, total_keys: 3 }));
      }
      return listRoute({ "": { ...LIST_ROOT, entries: [] } })(call);
    });
    render(<FileBrowser bucket="medien" />);
    await flush();

    // Trockene Vorlage: dry_run-Count steht erst im Confirm — kein Job.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "Löschen" }));
    await flush();
    const dialog = screen.getByTestId("folder-delete-dialog");
    expect(within(dialog).getByText(/3 Keys/)).toBeInTheDocument();
    expect(calls.some((c) => c.url === "/v1/ui/buckets/medien/folders/backup/delete" && c.init?.method === "POST")).toBe(false);

    // Confirm -> 202 -> Job-Polling startet.
    fireEvent.click(within(dialog).getByRole("button", { name: "Ja, löschen" }));
    await flush();
    expect(jobReads).toBe(1);

    // 20 s Vortick bei offener Antwort: kein zweiter Fetch (NIEMALS
    // setInterval — der Endpunkt duerfte nie parallel stapeln).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(jobReads).toBe(1);

    // running: Fortschritt + Cancel-Button + M2 (Loeschen gesperrt, solange
    // der Job-Sicht offen ist — kein zweiter Job kann die Ansicht verwaisen).
    await act(async () => {
      settlePoll1(baseJob());
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByText("läuft")).toBeInTheDocument();
    expect(screen.getByText("1 / 3 Keys gelöscht")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Abbrechen" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Löschen" })).toBeDisabled();

    // Cancel-Verdrahtung: POST + CSRF-Header (Endzustand liefert der Stub).
    fireEvent.click(screen.getByRole("button", { name: "Abbrechen" }));
    await flush();
    const cancel = calls.find((c) => c.url === `/v1/ui/deletes/${JOB_ID}/cancel`);
    expect(cancel?.init?.method).toBe("POST");
    expect(new Headers(cancel?.init?.headers).get("X-Nodar-UI")).toBe("1");

    // Poll 2: done -> Endzustand, Polling stoppt, Listing neu geladen.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("abgeschlossen")).toBeInTheDocument();
    expect(screen.getByText("3 / 3 Keys gelöscht")).toBeInTheDocument();
    expect(jobReads).toBe(2);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(jobReads).toBe(2); // kein weiterer Poll nach Endzustand
    expect(listCalls(calls)).toHaveLength(2); // initiales Listing + onDone-Reload

    // M2 bleibt bis zum Schliessen gesperrt, danach frei.
    fireEvent.click(screen.getByRole("button", { name: "Schliessen" }));
    await flush();
    expect(screen.getByRole("button", { name: "Löschen" })).toBeEnabled();
  });

  it("progress_clamp_ueber_100", async () => {
    vi.useFakeTimers();
    let jobReads = 0;
    stubFetch((call) => {
      const method = call.init?.method ?? "GET";
      if (call.url === "/v1/ui/buckets/medien/folders/backup/delete?dry_run=true" && method === "POST") {
        return jsonResponse({ count: 3 });
      }
      if (call.url === "/v1/ui/buckets/medien/folders/backup/delete" && method === "POST") {
        return jsonResponse({ job_id: JOB_ID, total_keys: 3 }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) {
        jobReads += 1;
        // Ledger M4: deleted_keys kann total_keys uebersteigen — der Balken
        // klemmt auf [0, 100], die Rohezahlen bleiben ehrlich sichtbar.
        if (jobReads === 1) return jsonResponse(baseJob({ deleted_keys: 5, total_keys: 3 }));
        return jsonResponse(baseJob({ state: "done", deleted_keys: 3, total_keys: 3 }));
      }
      return listRoute({ "": { ...LIST_ROOT, entries: [] } })(call);
    });
    render(<FileBrowser bucket="medien" />);
    await flush();

    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "Löschen" }));
    await flush();
    fireEvent.click(within(screen.getByTestId("folder-delete-dialog")).getByRole("button", { name: "Ja, löschen" }));
    await flush();

    // 5/3 -> "100 %" (nie "167 %"), Rohezahl ehrlich daneben.
    expect(screen.getByText("100 %")).toBeInTheDocument();
    expect(screen.queryByText(/167/)).toBeNull();
    expect(screen.getByText("5 / 3 Keys gelöscht")).toBeInTheDocument();

    // done -> 100 %, Polling stoppt.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("abgeschlossen")).toBeInTheDocument();
    expect(screen.getByText("100 %")).toBeInTheDocument();
    expect(jobReads).toBe(2);
  });
});