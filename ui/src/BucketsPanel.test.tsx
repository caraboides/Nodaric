import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { BucketsPanel, jobPct } from "./BucketsPanel";
import type { UiBucket, UiDeleteJob } from "./types";

// Mock JSON/HTTP answers per house pattern (RebuildPanel.test.tsx):
// {ok, json} for success, {ok: false, status, json} for the UI error shape
// {"error", "code"} (task-3/4/6 contract).
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });
const errorResponse = (status: number, body: { error: string; code: string }) => ({
  ok: false,
  status,
  json: async () => body,
});

// List exactly per the Task-4 contract (bare array, field by field) + the
// Task-7 protection field (the badge reads it; the server always sends it).
const BUCKET: UiBucket = {
  name: "media",
  factor: 3,
  owner: "admin",
  created_at_ms: 1796428800000,
  protection: { Erasure: { k: 2, m: 1 } },
};

// Job shape exactly per the Task-6 contract (DeleteJob structure).
const JOB_ID = "a1b2c3d4e5f60718";
const baseJob = (over: Partial<UiDeleteJob> = {}): UiDeleteJob => ({
  id: JOB_ID,
  kind: "bucket_recursive",
  bucket: "media",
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

/** Router fetch like in the tests: (url, method) -> answer; records everything. */
function stubFetch(routes: (call: Call) => { ok: boolean; status: number; json: () => Promise<unknown> } | undefined) {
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

const listRoute = (buckets: UiBucket[] = [BUCKET]) => (call: Call) => {
  if (call.url === "/v1/ui/buckets" && (call.init?.method ?? "GET") === "GET") {
    return jsonResponse(buckets);
  }
  return undefined;
};

// Fake-timer flush: mount effect + fetch chain (several microtask hops) +
// React commit. advanceTimersByTimeAsync(0) does not fire the 2000-ms poll timers.
async function flush() {
  for (let i = 0; i < 3; i++) {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
  }
}

// Real-timer flush for the interaction tests (one macro tick empties the
// whole microtask queue before the callback).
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

  it("bucket_list_renders_actions", async () => {
    vi.useFakeTimers();
    stubFetch(listRoute());
    render(<BucketsPanel />);
    await flush();

    const row = screen.getByTestId("bucket-row-media");
    expect(within(row).getByText("media")).toBeInTheDocument();
    // Task 7: the Factor column is the protection badge now ("EC 2+1" for
    // the EC-default fixture; a replication bucket reads "Replication {n}").
    expect(within(row).getByText("EC 2+1")).toBeInTheDocument();
    expect(within(row).getByText("admin")).toBeInTheDocument(); // Owner
    // actions per row + create button (task-4/6 surfaces).
    expect(within(row).getByRole("button", { name: "Edit" })).toBeInTheDocument();
    expect(within(row).getByRole("button", { name: "Delete" })).toBeInTheDocument();
    expect(within(row).getByRole("button", { name: "Delete recursively" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Create bucket" })).toBeInTheDocument();
  });

  // Task 7: the protection of every bucket is legible at a glance — a soft
  // badge per row (design contract 2026-12-09: `bg-*-lt`, text label, no
  // icon-only), simple English.
  it("shows the data protection (EC 2+1 / Replication 3) per bucket", async () => {
    vi.useFakeTimers();
    const backup: UiBucket = {
      name: "backup",
      factor: 3,
      owner: "admin",
      created_at_ms: BUCKET.created_at_ms,
      protection: { Replication: { factor: 3 } },
    };
    stubFetch(listRoute([BUCKET, backup]));
    render(<BucketsPanel />);
    await flush();

    const media = screen.getByTestId("bucket-row-media");
    const rep = screen.getByTestId("bucket-row-backup");
    expect(within(media).getByText("EC 2+1")).toBeInTheDocument();
    expect(within(rep).getByText("Replication 3")).toBeInTheDocument();
    // Soft badges (bg-*-lt) — never the solid variants.
    expect(within(media).getByText("EC 2+1")).toHaveClass("badge", "bg-info-lt");
    expect(within(rep).getByText("Replication 3")).toHaveClass("badge", "bg-secondary-lt");
  });

  it("create_dialog_sends_name_factor", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets" && call.init?.method === "POST") {
        return jsonResponse({ name: "new", factor: 4, owner: "admin" }, 201);
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Create bucket" }));
    const dialog = screen.getByTestId("create-dialog");
    fireEvent.change(within(dialog).getByLabelText("Name"), { target: { value: "new" } });
    fireEvent.change(within(dialog).getByLabelText("Factor"), { target: { value: "4" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Create" }));
    await flush();

    const post = calls.find((c) => c.url === "/v1/ui/buckets" && c.init?.method === "POST");
    expect(post).toBeDefined();
    // Contract Task 4: body {"name", "factor"}; write carries the CSRF header.
    expect(JSON.parse(String(post?.init?.body))).toEqual({ name: "new", factor: 4 });
    expect(new Headers(post?.init?.headers).get("X-Nodar-UI")).toBe("1");
    // Success: dialog closed, list reloaded (second GET).
    expect(screen.queryByTestId("create-dialog")).toBeNull();
    expect(calls.filter((c) => c.url === "/v1/ui/buckets" && (c.init?.method ?? "GET") === "GET")).toHaveLength(2);
  });

  // Task 7 follow-up (EC-by-default): creating WITHOUT touching the Factor
  // field must yield an EC bucket — the body carries no factor, so the
  // route issues AddBucket (the EC(2,1) default; pinned Rust-side by
  // bucket_create_defaults_to_ec). Transparency -> trust: the dialog SEES
  // the default (the hint), never a hidden replication prefill.
  it("create_dialog_defaults_to_ec", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets" && call.init?.method === "POST") {
        return jsonResponse(
          { name: "fresh", factor: 3, owner: "admin", protection: { Erasure: { k: 2, m: 1 } } },
          201,
        );
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Create bucket" }));
    const dialog = screen.getByTestId("create-dialog");
    fireEvent.change(within(dialog).getByLabelText("Name"), { target: { value: "fresh" } });
    // The Factor field starts EMPTY (an empty number input reads as null
    // to jest-dom) and the EC default is visible.
    expect(within(dialog).getByLabelText("Factor")).toHaveValue(null);
    expect(within(dialog).getByText(/EC \(2\+1\) default/)).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole("button", { name: "Create" }));
    await flush();

    const post = calls.find((c) => c.url === "/v1/ui/buckets" && c.init?.method === "POST");
    expect(post).toBeDefined();
    // No factor in the body -> the route takes the EC path (AddBucket).
    expect(JSON.parse(String(post?.init?.body))).toEqual({ name: "fresh" });
  });

  it("patch_dialog_sends_factor_or_owner", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media" && call.init?.method === "PATCH") {
        return jsonResponse(null, 204);
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(
      within(screen.getByTestId("bucket-row-media")).getByRole("button", { name: "Edit" }),
    );
    const dialog = screen.getByTestId("patch-dialog");
    // Prefill with the current value (factor first, owner second commit — Task 4).
    // number inputs deliver the value as a number (jest-dom toHaveValue).
    expect(within(dialog).getByLabelText("Factor")).toHaveValue(3);
    expect(within(dialog).getByLabelText("Owner")).toHaveValue("admin");
    fireEvent.change(within(dialog).getByLabelText("Factor"), { target: { value: "4" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await flush();

    const patch = calls.find((c) => c.init?.method === "PATCH");
    expect(patch?.url).toBe("/v1/ui/buckets/media");
    // Contract Task 4: {"factor"?, "owner"?} — empty fields are omitted.
    expect(JSON.parse(String(patch?.init?.body))).toEqual({ factor: 4, owner: "admin" });
    expect(new Headers(patch?.init?.headers).get("X-Nodar-UI")).toBe("1");
    expect(screen.queryByTestId("patch-dialog")).toBeNull();
  });

  it("delete_confirm_shows_dry_run_count", async () => {
    vi.useFakeTimers();
    const calls = stubFetch((call) => {
      // Contract Task 4/6: DELETE ?dry_run=true counts without delete action.
      if (call.url === "/v1/ui/buckets/media?dry_run=true" && call.init?.method === "DELETE") {
        return jsonResponse({ count: 7 });
      }
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Delete recursively" }));
    await flush();

    const dialog = screen.getByTestId("recursive-dialog");
    expect(within(dialog).getByText(/7 keys/)).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Yes, delete recursively" })).toBeInTheDocument();
    // Dry run changes nothing: no recursive DELETE sent.
    expect(calls.some((c) => c.url.includes("recursive=true"))).toBe(false);
  });

  it("job_polling_renders_progress", async () => {
    vi.useFakeTimers();
    // Job state changes per poll: 1/3 (running) -> 5/3 (Ledger M4:
    // deleted_keys OVER total_keys under concurrent writes) -> 3/3 done.
    let job = baseJob();
    let jobReads = 0;
    // Poll 1 stays open (deferred): the house proof for sequential
    // polling (await-then-schedule like RebuildPanel) — an early tick must not
    // produce a second fetch.
    let settlePoll1!: (value: UiDeleteJob) => void;
    const pendingPoll1 = new Promise<UiDeleteJob>((resolve) => {
      settlePoll1 = resolve;
    });
    stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media?dry_run=true") return jsonResponse({ count: 3 });
      if (call.url === "/v1/ui/buckets/media?recursive=true") {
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

    // Recursive delete flow: dry_run count -> Confirm -> 202 -> job polling.
    fireEvent.click(screen.getByRole("button", { name: "Delete recursively" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Yes, delete recursively" }));
    await flush();
    expect(jobReads).toBe(1); // first poll runs, answer open

    // 20 s early tick with open answer: no second fetch (NEVER
    // setInterval — the endpoint must never stack in parallel).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(jobReads).toBe(1);

    // Answer arrives -> next poll is scheduled only now (+2 s).
    await act(async () => {
      settlePoll1(baseJob()); // 1/3, running
      await vi.advanceTimersByTimeAsync(0);
    });
    job = { ...job, deleted_keys: 5 }; // Ledger M4: next poll reports 5/3
    expect(screen.getByText("33 %")).toBeInTheDocument();
    expect(screen.getByText("1 / 3 keys deleted")).toBeInTheDocument();

    // Poll 2: 5/3 — the progress clamps at 100 % (ledger M4: never
    // > 100 %, never negative); the raw number stays honestly visible.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("100 %")).toBeInTheDocument();
    expect(screen.queryByText(/167/)).toBeNull();
    expect(screen.getByText("5 / 3 keys deleted")).toBeInTheDocument();

    // poll 3: done -> end state, polling stops.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("done")).toBeInTheDocument();
    expect(jobReads).toBe(3);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(jobReads).toBe(3); // no further poll after end state

    // The clamp rule additionally unit-pinned (negative + over 100).
    expect(jobPct({ ...baseJob(), deleted_keys: -5, total_keys: 3 })).toBe(0);
    expect(jobPct({ ...baseJob(), deleted_keys: 99, total_keys: 3 })).toBe(100);
    expect(jobPct({ ...baseJob(), deleted_keys: 0, total_keys: 0 })).toBe(0);
    expect(jobPct({ ...baseJob(), state: "done", deleted_keys: 0, total_keys: 0 })).toBe(100);
  });

  it("recursive_button_locked_while_job_open", async () => {
    vi.useFakeTimers();
    let job = baseJob();
    stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media?dry_run=true") return jsonResponse({ count: 3 });
      if (call.url === "/v1/ui/buckets/media?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) return jsonResponse(job);
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    const recursive = () => screen.getByRole("button", { name: "Delete recursively" });
    expect(recursive()).toBeEnabled();
    fireEvent.click(recursive());
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Yes, delete recursively" }));
    await flush();

    // B1 (final review): while the job view is open, a second
    // recursive delete run would orphan the first job view — the button stays
    // locked (symmetric to FileBrowser.tsx).
    expect(recursive()).toBeDisabled();

    // After closing the job view (end state) it is free again.
    job = { ...job, state: "done", deleted_keys: 3 };
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    await flush();
    expect(recursive()).toBeEnabled();
  });

  it("cancel_button_sends_cancel", async () => {
    vi.useFakeTimers();
    let job = baseJob({ deleted_keys: 1000, total_keys: 2100 });
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media?dry_run=true") return jsonResponse({ count: 2100 });
      if (call.url === "/v1/ui/buckets/media?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}/cancel`) {
        // Contract Task 6: cancel flag between batches -> end state
        // "cancelled" with honest actual state.
        job = { ...job, state: "cancelled" };
        return jsonResponse({}, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) return jsonResponse(job);
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Delete recursively" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Yes, delete recursively" }));
    await flush();
    expect(screen.getByText("running")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await flush();
    const cancel = calls.find((c) => c.url === `/v1/ui/deletes/${JOB_ID}/cancel`);
    expect(cancel).toBeDefined();
    // contract task 3/6: POST + CSRF header (write).
    expect(cancel?.init?.method).toBe("POST");
    expect(new Headers(cancel?.init?.headers).get("X-Nodar-UI")).toBe("1");

    // Next poll reports "cancelled": honest state, no more cancel.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(screen.getByText("cancelled")).toBeInTheDocument();
    expect(screen.getByText("1000 / 2100 keys deleted")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Cancel" })).toBeNull();
  });

  it("failed_job_shows_error_text_and_honest_state", async () => {
    vi.useFakeTimers();
    // Contract Task 6: failed = immediate abort, NO auto-retry; the
    // error text + the honest deleted_keys state are mandatory.
    const job = baseJob({
      state: "failed",
      deleted_keys: 2,
      total_keys: 2100,
      error: "delete failed: NoSuchKey",
    });
    stubFetch((call) => {
      if (call.url === "/v1/ui/buckets/media?dry_run=true") return jsonResponse({ count: 2100 });
      if (call.url === "/v1/ui/buckets/media?recursive=true") {
        return jsonResponse({ job_id: JOB_ID, total_keys: job.total_keys }, 202);
      }
      if (call.url === `/v1/ui/deletes/${JOB_ID}`) return jsonResponse(job);
      return listRoute()(call);
    });
    render(<BucketsPanel />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Delete recursively" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Yes, delete recursively" }));
    await flush();

    expect(screen.getByText("failed")).toBeInTheDocument();
    expect(screen.getByText("delete failed: NoSuchKey")).toBeInTheDocument();
    expect(screen.getByText("2 / 2100 keys deleted")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Close" })).toBeInTheDocument();
  });

  // Migration-completeness pins (task 3, ruling P2/R-T2a). The card chrome is
  // NEW under Tabler markup — genuine RED before conversion. The .table part
  // is byte-identical between CoreUI and Tabler output and cannot go red
  // (DOM probe documented in the task-3 report); it stays as a permanent
  // completeness pin.
  it("wraps the panel in Tabler card chrome with a .table list", async () => {
    vi.useFakeTimers();
    stubFetch(listRoute());
    render(<BucketsPanel />);
    await flush();

    expect(
      screen.getByTestId("bucket-row-media").closest(".card .card-body"),
    ).not.toBeNull();
    expect(
      document.querySelector("table.table.table-striped tbody tr[data-testid='bucket-row-media']"),
    ).not.toBeNull();
  });

  // Dialog cards carry .card classes — byte-identical CoreUI→Tabler (CCard
  // emits exactly these classes), kept as a permanent completeness pin.
  it("dialogs render as Tabler .card cards", async () => {
    vi.useFakeTimers();
    stubFetch(listRoute());
    render(<BucketsPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Create bucket" }));
    const dialog = screen.getByTestId("create-dialog");
    expect(dialog).toHaveClass("card");
    expect(dialog.querySelector(".card-body")).not.toBeNull();
  });

  // Design pass (package A): the empty state carries a muted icon.
  it("shows an icon in the empty state", async () => {
    vi.useFakeTimers();
    stubFetch(() => jsonResponse([], 200));
    render(<BucketsPanel />);
    await flush();

    const empty = screen.getByTestId("buckets-empty");
    expect(within(empty).getByText(/No buckets yet/)).toBeInTheDocument();
    expect(empty.querySelector("svg[aria-hidden='true']")).not.toBeNull();
  });
});
