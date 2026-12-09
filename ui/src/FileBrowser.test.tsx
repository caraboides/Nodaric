import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { FileBrowser } from "./FileBrowser";
import { setUnauthorizedHandler } from "./ui-api";
import type { UiDeleteJob, UiObjectEntry, UiObjectList } from "./types";

// Mock JSON/HTTP answers per house pattern (BucketsPanel.test.tsx):
// {ok, json} for success, {ok, status, blob} for downloads (Task 5 GET = bytes).
const jsonResponse = (body: unknown, status = 200) => ({
  ok: true,
  status,
  json: async () => body,
  blob: async () => new Blob([JSON.stringify(body)]),
});
const blobResponse = (blob: Blob) => ({ ok: true, status: 200, blob: async () => blob });

// Listing exactly per the Task-5 contract (keys WITHOUT bucket\0 prefix).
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

// Job shape exactly per the Task-6 contract (DeleteJob structure), here folder job.
const JOB_ID = "a1b2c3d4e5f60718";
const baseJob = (over: Partial<UiDeleteJob> = {}): UiDeleteJob => ({
  id: JOB_ID,
  kind: "folder",
  bucket: "media",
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

/** Router fetch like in the tests: (url, method) -> answer; records everything. */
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
      if (!answer) throw new Error(`unexpected URL: ${call.url}`);
      return answer;
    }),
  );
  return calls;
}

/** Listing route: prefix quality decides the page (delimiter is fixed "/"). */
const listRoute = (pages: Record<string, UiObjectList> = { "": LIST_ROOT }) => (call: Call) => {
  if (call.url.startsWith("/v1/ui/buckets/media/objects?") && (call.init?.method ?? "GET") === "GET") {
    const prefix = new URL(call.url, "http://local").searchParams.get("prefix") ?? "";
    const page = pages[prefix] ?? LIST_EMPTY;
    return jsonResponse(page);
  }
  return undefined;
};

const listCalls = (calls: Call[]) => calls.filter((c) => c.url.startsWith("/v1/ui/buckets/media/objects?"));

/** Fake-timer flush: mount effect + fetch chain (several microtask hops) +
 *  React commit. advanceTimersByTimeAsync(0) does not fire the 2000-ms poll timers. */
async function flush() {
  for (let i = 0; i < 3; i++) {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
  }
}

/**
 * Fake XHR for the upload (fetch cannot report upload progress —
 * uiUpload lives on XHR for that reason). The tests drive the events themselves:
 * emitProgress fires upload.onprogress, finish settles the request.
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

  it("listing_renders_folders_and_files", async () => {
    vi.useFakeTimers();
    const calls = stubFetch(listRoute());
    render(<FileBrowser bucket="media" />);
    await flush();

    // Breadcrumbs: bucket root as entry point.
    const crumbs = screen.getByTestId("breadcrumbs");
    expect(within(crumbs).getByRole("button", { name: "media" })).toBeInTheDocument();

    // Folder row: clickable name + recursive delete action.
    const folderRow = screen.getByTestId("folder-row-backup");
    expect(within(folderRow).getByRole("button", { name: "backup" })).toBeInTheDocument();
    expect(within(folderRow).getByRole("button", { name: "Delete" })).toBeInTheDocument();

    // File row: name, size, timestamp, actions.
    const fileRow = screen.getByTestId("file-row-top.txt");
    expect(within(fileRow).getByText("top.txt")).toBeInTheDocument();
    expect(within(fileRow).getByText("12")).toBeInTheDocument();
    expect(within(fileRow).getByText(new Date(ENTRY.last_modified_ms).toISOString())).toBeInTheDocument();
    expect(within(fileRow).getByRole("button", { name: "Download" })).toBeInTheDocument();
    expect(within(fileRow).getByRole("button", { name: "Delete" })).toBeInTheDocument();

    // Toolbar + no pagination at truncated=false.
    expect(screen.getByRole("button", { name: "Create folder" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Upload" })).toBeInTheDocument();
    // Design pass (package A): action buttons carry a decorative icon.
    expect(
      screen.getByRole("button", { name: "Upload" }).querySelector("svg[aria-hidden='true']"),
    ).not.toBeNull();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();

    // Click on the folder name navigates via prefix into the folder.
    fireEvent.click(within(folderRow).getByRole("button", { name: "backup" }));
    await flush();
    const prefixes = listCalls(calls).map((c) => new URL(c.url, "http://local").searchParams.get("prefix"));
    expect(prefixes).toEqual(["", "backup/"]);
    expect(new URL(listCalls(calls)[0].url, "http://local").searchParams.get("delimiter")).toBe("/");
  });

  it("breadcrumbs_navigate_by_prefix", async () => {
    vi.useFakeTimers();
    const calls = stubFetch(
      listRoute({ "": LIST_ROOT, "backup/": LIST_BACKUP, "backup/2026/": LIST_EMPTY }),
    );
    render(<FileBrowser bucket="media" />);
    await flush();

    // Navigate into "backup/" (folder row) — breadcrumb grows.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    const crumbs = screen.getByTestId("breadcrumbs");
    expect(within(crumbs).getByRole("button", { name: "backup" })).toBeInTheDocument();
    expect(screen.getByTestId("folder-row-backup/2026")).toBeInTheDocument();

    // Deeper: "backup/2026/" — empty folder reports it honestly. The folder-
    // row shows the full path name, the breadcrumb only the segment.
    fireEvent.click(
      within(screen.getByTestId("folder-row-backup/2026")).getByRole("button", {
        name: "backup/2026",
      }),
    );
    await flush();
    expect(screen.getByText("No objects in this folder")).toBeInTheDocument();

    // Breadcrumb "media" back to the root.
    fireEvent.click(within(screen.getByTestId("breadcrumbs")).getByRole("button", { name: "media" }));
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    const prefixes = listCalls(calls).map((c) => new URL(c.url, "http://local").searchParams.get("prefix"));
    expect(prefixes).toEqual(["", "backup/", "backup/2026/", ""]);
  });

  it("prefix_change_discards_old_listing", async () => {
    vi.useFakeTimers();
    // B3 (final review): the fetch for the new prefix stays open — until
    // it arrives the old listing must not hang under the new breadcrumbs
    // haengen.
    let settleBackup!: (value: UiObjectList) => void;
    const pendingBackup = new Promise<UiObjectList>((resolve) => {
      settleBackup = resolve;
    });
    stubFetch((call) => {
      if (call.url.startsWith("/v1/ui/buckets/media/objects?") && (call.init?.method ?? "GET") === "GET") {
        const prefix = new URL(call.url, "http://local").searchParams.get("prefix") ?? "";
        if (prefix === "backup/") return { ok: true, status: 200, json: () => pendingBackup };
        if (prefix === "") return jsonResponse(LIST_ROOT);
        return jsonResponse(LIST_EMPTY);
      }
      return undefined;
    });
    render(<FileBrowser bucket="media" />);
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    // Prefix changed, answer for "backup/" still open: the root-
    // listing is discarded (instead of old rows: loading note).
    expect(screen.queryByTestId("file-row-top.txt")).toBeNull();
    expect(screen.getByText("Loading objects…")).toBeInTheDocument();

    // The answer arrives: the new rendering stands.
    await act(async () => {
      settleBackup(LIST_BACKUP);
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByTestId("folder-row-backup/2026")).toBeInTheDocument();
    expect(screen.queryByTestId("file-row-top.txt")).toBeNull();
  });

  it("stale_response_from_old_prefix_is_dropped", async () => {
    vi.useFakeTimers();
    // Plan-4 residual: the fetch for "backup/" stays open (slow). The user
    // navigates back to the root before it arrives — the late answer must
    // NOT render under the root breadcrumbs.
    let settleBackup!: (value: UiObjectList) => void;
    const pendingBackup = new Promise<UiObjectList>((resolve) => {
      settleBackup = resolve;
    });
    stubFetch((call) => {
      if (call.url.startsWith("/v1/ui/buckets/media/objects?") && (call.init?.method ?? "GET") === "GET") {
        const prefix = new URL(call.url, "http://local").searchParams.get("prefix") ?? "";
        if (prefix === "backup/") return { ok: true, status: 200, json: () => pendingBackup };
        return jsonResponse(LIST_ROOT);
      }
      return undefined;
    });
    render(<FileBrowser bucket="media" />);
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    // Into "backup/": the fetch stays open — the listing is discarded
    // (loading note), the breadcrumbs show "backup".
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    expect(screen.getByText("Loading objects…")).toBeInTheDocument();

    // Back to the root before the "backup/" answer arrives: the root
    // listing renders again.
    fireEvent.click(within(screen.getByTestId("breadcrumbs")).getByRole("button", { name: "media" }));
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    // The slow "backup/" answer lands LATE under the root breadcrumbs:
    // its entries must NOT render (the stale response is dropped).
    await act(async () => {
      settleBackup(LIST_BACKUP);
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.queryByTestId("folder-row-backup/2026")).toBeNull();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();
  });

  it("stale_error_from_old_prefix_is_dropped", async () => {
    vi.useFakeTimers();
    // Same Plan-4 residual as the success guard, but the stale fetch FAILS:
    // the "backup/" listing rejects after the user is back at the root. Its
    // error must NOT render under the root breadcrumbs (and must not persist
    // there after the root listing already cleared the error state).
    let rejectBackup!: (reason: unknown) => void;
    const pendingBackup = new Promise<UiObjectList>((_resolve, reject) => {
      rejectBackup = reject;
    });
    stubFetch((call) => {
      if (call.url.startsWith("/v1/ui/buckets/media/objects?") && (call.init?.method ?? "GET") === "GET") {
        const prefix = new URL(call.url, "http://local").searchParams.get("prefix") ?? "";
        if (prefix === "backup/") return { ok: true, status: 200, json: () => pendingBackup };
        return jsonResponse(LIST_ROOT);
      }
      return undefined;
    });
    render(<FileBrowser bucket="media" />);
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    // Into "backup/": the fetch stays open.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();

    // Back to the root before the "backup/" answer: the root listing renders.
    fireEvent.click(within(screen.getByTestId("breadcrumbs")).getByRole("button", { name: "media" }));
    await flush();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();

    // The slow "backup/" fetch FAILS late under the root: the error must NOT
    // render (the stale error is dropped, like a stale success).
    await act(async () => {
      rejectBackup(new Error("backup fetch failed"));
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.queryByText("backup fetch failed")).toBeNull();
    expect(screen.getByTestId("file-row-top.txt")).toBeInTheDocument();
  });

  it("upload_show_progress", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("XMLHttpRequest", FakeXHR);
    const calls = stubFetch(listRoute());
    render(<FileBrowser bucket="media" />);
    await flush();

    const file = new File(["content"], "new.txt", { type: "text/plain" });
    const input = screen.getByTestId("upload-input");
    Object.defineProperty(input, "files", { value: [file], configurable: true });
    await act(async () => {
      fireEvent.change(input);
    });

    // Contract Task 5: PUT on the object path; contract from ui-api (CSRF +
    // session) plus stream body: the file goes unchanged to XHR.send.
    const xhr = FakeXHR.last;
    expect(xhr).not.toBeNull();
    expect(xhr?.method).toBe("PUT");
    expect(xhr?.url).toBe("/v1/ui/buckets/media/objects/new.txt");
    expect(xhr?.headers["X-Nodar-UI"]).toBe("1");
    expect(xhr?.withCredentials).toBe(true);
    expect(xhr?.body).toBe(file);

    // Progress events -> percent in the bar.
    act(() => {
      xhr?.emitProgress(50, 100);
    });
    expect(screen.getByText("50 %")).toBeInTheDocument();

    // Finish: bar gone, listing reloaded (second GET).
    await act(async () => {
      xhr?.finish(200, JSON.stringify({ etag: "e1", size: 6, version: 1 }));
    });
    expect(screen.queryByText("50 %")).toBeNull();
    expect(listCalls(calls)).toHaveLength(2);
  });

  it("upload_401_fires_login_handler", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("XMLHttpRequest", FakeXHR);
    // Contract ui-api: 401 fires the handler BEFORE the throw — the app flips
    // to the LoginPanel; the panel text comes 1:1 from the server.
    const handler = vi.fn();
    setUnauthorizedHandler(handler);
    stubFetch(listRoute());
    render(<FileBrowser bucket="media" />);
    await flush();

    const file = new File(["x"], "g.txt");
    const input = screen.getByTestId("upload-input");
    Object.defineProperty(input, "files", { value: [file], configurable: true });
    await act(async () => {
      fireEvent.change(input);
    });
    await act(async () => {
      FakeXHR.last?.finish(401, JSON.stringify({ error: "session expired", code: "unauthorized" }));
    });

    expect(handler).toHaveBeenCalledTimes(1);
    expect(screen.getByText("session expired")).toBeInTheDocument();
  });

  it("download_triggers_blob", async () => {
    vi.useFakeTimers();
    const blob = new Blob(["content"], { type: "text/plain" });
    // jsdom has NO URL.createObjectURL — injected here (TS DOM lib knows
    // the methods, the runtime environment does not).
    const createObjectURL = vi.fn((_obj: Blob) => "blob:mock-url");
    const revokeObjectURL = vi.fn((_url: string) => {});
    URL.createObjectURL = createObjectURL;
    URL.revokeObjectURL = revokeObjectURL;
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    const calls = stubFetch((call) => {
      // Nested key: the path carries the segments, the anchor the
      // last section as filename.
      if (call.url === "/v1/ui/buckets/media/objects/dir/a.txt") return blobResponse(blob);
      if (call.url.startsWith("/v1/ui/buckets/media/objects?")) {
        return jsonResponse({
          entries: [{ key: "dir/a.txt", size: 6, last_modified_ms: 1796428800000, etag: "abc" }],
          common_prefixes: [],
          truncated: false,
          next_start_after: null,
        } satisfies UiObjectList);
      }
      return undefined;
    });
    render(<FileBrowser bucket="media" />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Download" }));
    await flush();

    // GET on the object path (segment form, no %2F merging).
    const get = calls.find((c) => c.url === "/v1/ui/buckets/media/objects/dir/a.txt");
    expect(get).toBeDefined();
    expect(get?.init?.method ?? "GET").toBe("GET");
    // Blob creation + anchor download (do not test browser internals).
    expect(createObjectURL).toHaveBeenCalledTimes(1);
    expect(createObjectURL.mock.calls[0]?.[0]).toBeInstanceOf(Blob);
    expect(clickSpy).toHaveBeenCalledTimes(1);
    const anchor = clickSpy.mock.instances[0] as unknown as HTMLAnchorElement;
    expect(anchor).toBeInstanceOf(HTMLAnchorElement);
    expect(anchor.getAttribute("href")).toBe("blob:mock-url");
    expect(anchor.getAttribute("download")).toBe("a.txt");
    expect(revokeObjectURL).toHaveBeenCalledWith("blob:mock-url");
  });

  it("file_delete_confirm_sends_delete", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media/objects/top.txt" && call.init?.method === "DELETE") {
        return jsonResponse(null, 204); // contract task 5: 204 idempotent
      }
      return listRoute()(call);
    });
    render(<FileBrowser bucket="media" />);
    await flush();

    // Confirm first — no delete without confirmation.
    fireEvent.click(within(screen.getByTestId("file-row-top.txt")).getByRole("button", { name: "Delete" }));
    await flush();
    const dialog = screen.getByTestId("delete-file-dialog");
    expect(within(dialog).getByText(/top\.txt/)).toBeInTheDocument();
    expect(calls.some((c) => c.init?.method === "DELETE")).toBe(false);

    fireEvent.click(within(dialog).getByRole("button", { name: "Delete permanently" }));
    await flush();

    const del = calls.find((c) => c.url === "/v1/ui/buckets/media/objects/top.txt" && c.init?.method === "DELETE");
    expect(del).toBeDefined();
    // Contract Task 3: write carries the CSRF header.
    expect(new Headers(del?.init?.headers).get("X-Nodar-UI")).toBe("1");
    // Success: dialog closed, listing reloaded.
    expect(screen.queryByTestId("delete-file-dialog")).toBeNull();
    expect(listCalls(calls)).toHaveLength(2);
  });

  it("folder_create_sends_folder_flag", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media/objects/backup/2026?folder=1" && call.init?.method === "PUT") {
        // Contract Task 5: folder marker — 0 bytes, empty-MD5.
        return jsonResponse({ etag: "d41d8cd98f00b204e9800998ecf8427e", size: 0, version: 1 });
      }
      return listRoute({ "": LIST_ROOT, "backup/": LIST_EMPTY })(call);
    });
    render(<FileBrowser bucket="media" />);
    await flush();

    // Create in the folder "backup/": the key carries the current prefix.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "backup" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Create folder" }));
    const dialog = screen.getByTestId("mkdir-dialog");
    fireEvent.change(within(dialog).getByLabelText("Folder name"), { target: { value: "2026" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Create" }));
    await flush();

    const put = calls.find((c) => c.init?.method === "PUT");
    expect(put?.url).toBe("/v1/ui/buckets/media/objects/backup/2026?folder=1");
    // Contract Task 5: ?folder=1 STRICT (only the value "1").
    expect(new URL(put?.url ?? "", "http://local").searchParams.get("folder")).toBe("1");
    expect(new Headers(put?.init?.headers).get("X-Nodar-UI")).toBe("1");
    expect(screen.queryByTestId("mkdir-dialog")).toBeNull();
  });

  it("folder_delete_confirm_shows_count_and_polls_job", async () => {
    vi.useFakeTimers();
    let jobReads = 0;
    // Poll 1 stays open (deferred): house proof for sequential polling
    // (await-then-schedule) — an early tick must NOT produce a second fetch.
    let settlePoll1!: (value: UiDeleteJob) => void;
    const pendingPoll1 = new Promise<UiDeleteJob>((resolve) => {
      settlePoll1 = resolve;
    });
    const calls = stubFetch((call) => {
      const method = call.init?.method ?? "GET";
      if (call.url === "/v1/ui/buckets/media/folders/backup/delete?dry_run=true" && method === "POST") {
        return jsonResponse({ count: 3 });
      }
      if (call.url === "/v1/ui/buckets/media/folders/backup/delete" && method === "POST") {
        return jsonResponse({ job_id: JOB_ID, total_keys: 3 }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}/cancel` && method === "POST") {
        // Contract Task 6: 202 {} — flag between batches; the end state
        // here comes from the stub (poll 2 reports done).
        return jsonResponse({}, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) {
        jobReads += 1;
        if (jobReads === 1) return { ok: true, status: 200, json: () => pendingPoll1 };
        return jsonResponse(baseJob({ state: "done", deleted_keys: 3, total_keys: 3 }));
      }
      return listRoute({ "": { ...LIST_ROOT, entries: [] } })(call);
    });
    render(<FileBrowser bucket="media" />);
    await flush();

    // Dry run: dry_run count only appears in the confirm — no job.
    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "Delete" }));
    await flush();
    const dialog = screen.getByTestId("folder-delete-dialog");
    expect(within(dialog).getByText(/3 keys/)).toBeInTheDocument();
    expect(calls.some((c) => c.url === "/v1/ui/buckets/media/folders/backup/delete" && c.init?.method === "POST")).toBe(false);

    // Confirm -> 202 -> job polling starts.
    fireEvent.click(within(dialog).getByRole("button", { name: "Yes, delete" }));
    await flush();
    expect(jobReads).toBe(1);

    // 20 s early tick with open answer: no second fetch (NEVER
    // setInterval — the endpoint must never stack in parallel).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(jobReads).toBe(1);

    // running: progress + cancel button + M2 (delete locked, while
    // the job view is open — no second job can orphan the view).
    await act(async () => {
      settlePoll1(baseJob());
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByText("running")).toBeInTheDocument();
    expect(screen.getByText("1 / 3 keys deleted")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Cancel" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Delete" })).toBeDisabled();

    // Cancel wiring: POST + CSRF header (end state delivered by the stub).
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await flush();
    const cancel = calls.find((c) => c.url === `/v1/ui/deletes/${JOB_ID}/cancel`);
    expect(cancel?.init?.method).toBe("POST");
    expect(new Headers(cancel?.init?.headers).get("X-Nodar-UI")).toBe("1");

    // Poll 2: done -> end state, polling stops, listing reloaded.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("done")).toBeInTheDocument();
    expect(screen.getByText("3 / 3 keys deleted")).toBeInTheDocument();
    expect(jobReads).toBe(2);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(jobReads).toBe(2); // no further poll after end state
    expect(listCalls(calls)).toHaveLength(2); // initiales Listing + onDone-Reload

    // M2 stays locked until closing, then free.
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    await flush();
    expect(screen.getByRole("button", { name: "Delete" })).toBeEnabled();
  });

  it("progress_clamp_over_100", async () => {
    vi.useFakeTimers();
    let jobReads = 0;
    stubFetch((call) => {
      const method = call.init?.method ?? "GET";
      if (call.url === "/v1/ui/buckets/media/folders/backup/delete?dry_run=true" && method === "POST") {
        return jsonResponse({ count: 3 });
      }
      if (call.url === "/v1/ui/buckets/media/folders/backup/delete" && method === "POST") {
        return jsonResponse({ job_id: JOB_ID, total_keys: 3 }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) {
        jobReads += 1;
        // Ledger M4: deleted_keys can exceed total_keys — the bar
        // clamps to [0, 100], the raw numbers stay honestly visible.
        if (jobReads === 1) return jsonResponse(baseJob({ deleted_keys: 5, total_keys: 3 }));
        return jsonResponse(baseJob({ state: "done", deleted_keys: 3, total_keys: 3 }));
      }
      return listRoute({ "": { ...LIST_ROOT, entries: [] } })(call);
    });
    render(<FileBrowser bucket="media" />);
    await flush();

    fireEvent.click(within(screen.getByTestId("folder-row-backup")).getByRole("button", { name: "Delete" }));
    await flush();
    fireEvent.click(within(screen.getByTestId("folder-delete-dialog")).getByRole("button", { name: "Yes, delete" }));
    await flush();

    // 5/3 -> "100 %" (never "167 %"), raw number honestly next to it.
    expect(screen.getByText("100 %")).toBeInTheDocument();
    expect(screen.queryByText(/167/)).toBeNull();
    expect(screen.getByText("5 / 3 keys deleted")).toBeInTheDocument();

    // done -> 100 %, Polling stoppt.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("done")).toBeInTheDocument();
    expect(screen.getByText("100 %")).toBeInTheDocument();
    expect(jobReads).toBe(2);
  });

  // Migration-completeness pin (task 3, ruling P2/R-T2a): the toolbar/listing
  // sits in NEW Tabler card chrome (.card > .card-body) — genuine RED before
  // conversion. The striped .table is byte-identical CoreUI→Tabler and cannot
  // go red (DOM probe documented in the task-3 report); kept as a permanent
  // completeness pin.
  it("renders the listing in Tabler card chrome above a .table", async () => {
    vi.useFakeTimers();
    stubFetch(listRoute());
    render(<FileBrowser bucket="media" />);
    await flush();

    expect(
      screen.getByTestId("file-row-top.txt").closest(".card .card-body"),
    ).not.toBeNull();
    expect(
      document.querySelector("table.table.table-striped tbody tr[data-testid='folder-row-backup']"),
    ).not.toBeNull();
  });
});
