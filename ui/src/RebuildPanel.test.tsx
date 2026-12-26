import { act, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RebuildPanel, RebuildView } from "./RebuildPanel";
import type { MemberInfo, RebuildHistoryEntry, RebuildJob, RebuildReport } from "./types";

// 32-char hex node ids (realistic: hash-shaped, so short IDs
// (first 8 chars) are collision-free) + matching addresses.
const NODE_A = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
const NODE_B = "0123456789abcdef0123456789abcdef";

const members: MemberInfo[] = [
  { node_id: NODE_A, addr: "127.0.0.1:9001", state: "alive", metadata_weight: 5000, data_weight: 5000 },
  { node_id: NODE_B, addr: "127.0.0.1:9002", state: "alive", metadata_weight: 5000, data_weight: 5000 },
];

// Mock JSON exactly per the Task-16 contract (types.ts / rebuild.rs JobReport).
const runningJob: RebuildJob = {
  id: 1,
  from: ["127.0.0.1:9002"],
  to: NODE_A,
  chunk_hex: "aa".repeat(32),
  object: "6275636b6574006b65792f31", // hex of "bucket\0key/1"
  bytes_total: 16777216,
  bytes_done: 8388608,
  mb_per_s: 53,
  pct: 50,
  eta_s: 8,
  state: "running",
  attempts: 1,
  sources_observed: true,
};

const emptyReport: RebuildReport = {
  coordinator: null,
  jobs: [],
  history: [],
  degraded_ec_no_target: [],
};

const jsonResponse = (report: RebuildReport) => ({
  ok: true,
  json: async () => report,
});

describe("RebuildPanel (polling container)", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("renders ring with nodes and flow (2 nodes, 1 running job)", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        jsonResponse({
          coordinator: "127.0.0.1:9001",
          jobs: [runningJob],
          history: [],
          degraded_ec_no_target: [],
        }),
      ),
    );
    render(<RebuildPanel members={members} />);

    // Ring: both nodes with short ID (first 8 hex chars) in the SVG, sorted by
    // node_id. Limited to the SVG — the flow table shows the target short ID
    // additionally as text.
    const ring = await screen.findByRole("img", { name: /Rebuild ring/ });
    expect(within(ring).getByText("01234567")).toBeInTheDocument();
    expect(within(ring).getByText("a1b2c3d4")).toBeInTheDocument();

    // Active flow: exactly one animated edge source->target in running style.
    const edges = document.querySelectorAll("line.rebuild-edge");
    expect(edges).toHaveLength(1);
    expect(edges[0].classList.contains("rebuild-edge-running")).toBe(true);

    // Flow table: row with progress (pct) and ETA.
    expect(screen.getByText("50 %")).toBeInTheDocument();
    expect(screen.getByText("8 s")).toBeInTheDocument();
    expect(screen.getByText("53")).toBeInTheDocument(); // MB/s
    expect(screen.getByText("running")).toBeInTheDocument();
  });

  it("polls sequentially: the next fetch is only scheduled after the previous response settled", async () => {
    vi.useFakeTimers();
    let settle!: (value: { ok: boolean; json: () => Promise<RebuildReport> }) => void;
    const pending = new Promise<{ ok: boolean; json: () => Promise<RebuildReport> }>((resolve) => {
      settle = resolve;
    });
    const fetchMock = vi.fn().mockReturnValueOnce(pending).mockResolvedValue(jsonResponse(emptyReport));
    vi.stubGlobal("fetch", fetchMock);

    render(<RebuildPanel members={members} />);
    // Mount triggers the first poll; let load() run until the first await.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // A fire-and-forget interval would fire again here already; sequential
    // polling waits through the 20 s for the open answer (endpoint blocks
    // at the queue lock — parallel polls would stack on the mutex).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Only when the first answer arrives is the next poll scheduled (+2 s).
    await act(async () => {
      settle(jsonResponse(emptyReport));
      await vi.advanceTimersByTimeAsync(0); // microtask flush: load() schedules the timer
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});

describe("RebuildView (rendering)", () => {
  // Structural pin (Tabler migration, controller ruling P2): the panel chrome
  // must be Tabler card markup (.card > .card-body).
  it("wraps the panel content in Tabler card chrome", () => {
    render(<RebuildView report={emptyReport} members={members} />);
    expect(document.querySelector(".card .card-body")).not.toBeNull();
  });

  it("shows the empty state when there are no jobs and no coordinator", () => {
    render(<RebuildView report={emptyReport} members={members} />);
    expect(screen.getByText("No rebuild active")).toBeInTheDocument();
    expect(screen.queryByText(/Coordinator:/)).toBeNull();
    // No degraded stripes -> no m=1 cliff warning (Task 6).
    expect(screen.queryByTestId("ec-cliff-warning")).toBeNull();
  });

  it("shows the coordinator pointer on follower responses (jobs/history empty)", () => {
    const pointer: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [],
      history: [],
      degraded_ec_no_target: [],
    };
    render(<RebuildView report={pointer} members={members} />);
    expect(screen.getByText(/Coordinator: 127\.0\.0\.1:9001/)).toBeInTheDocument();
    expect(screen.getByText("No rebuild active")).toBeInTheDocument();
  });

  it("renders the m=1 cliff warning when degraded EC stripes have no target", () => {
    // Task 6 alarm: the report carries EC stripes whose shard owner is
    // dead/missing and for which NO rebuild target exists — the panel must
    // show a loud, plain warning (the system is vulnerable right now).
    const report: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [],
      history: [],
      degraded_ec_no_target: [
        { object_key: "6275636b6574006b", shard: "aa".repeat(32), missing_owner: NODE_A },
        { object_key: "6275636b6574006c", shard: "bb".repeat(32), missing_owner: NODE_B },
      ],
    };
    render(<RebuildView report={report} members={members} />);

    const warning = screen.getByTestId("ec-cliff-warning");
    // Simple English: what is degraded, why there is no rebuild, the risk.
    expect(
      within(warning).getByText(/EC degraded — 2 stripes are missing a shard/),
    ).toBeInTheDocument();
    expect(
      within(warning).getByText(/No rebuild target — a separate node is needed/),
    ).toBeInTheDocument();
    expect(
      within(warning).getByText(/Risk: one more node failure loses data/),
    ).toBeInTheDocument();
    // Design contract: soft-colored warning badge, decorative icon
    // (aria-hidden, never icon-only — the text label carries the message),
    // 8px rhythm.
    expect(warning).toHaveClass("bg-warning-lt");
    expect(warning.querySelector("svg")).toHaveAttribute("aria-hidden", "true");
  });

  it("renders the history section with duration and state badges", () => {
    const done: RebuildHistoryEntry = {
      ...runningJob,
      id: 2,
      state: "done",
      pct: 100,
      eta_s: 0,
      duration_s: 12,
      finished_ms: 1733470000000,
    };
    const failed: RebuildHistoryEntry = {
      ...runningJob,
      id: 3,
      state: "failed",
      attempts: 3,
      duration_s: 0,
      finished_ms: 1733470001000,
    };
    const report: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [],
      history: [done, failed],
      degraded_ec_no_target: [],
    };
    render(<RebuildView report={report} members={members} />);
    expect(screen.getByTestId("rebuild-history-2")).toBeInTheDocument();
    expect(screen.getByTestId("rebuild-history-3")).toBeInTheDocument();
    expect(screen.getByText("done")).toBeInTheDocument();
    expect(screen.getByText("failed")).toBeInTheDocument();
    expect(screen.getByText("12 s")).toBeInTheDocument();
    // done = blue, fades out (CSS class on the badge).
    expect(document.querySelector(".rebuild-state-done")).not.toBeNull();
  });

  it("renders a reappeared job id (failed history -> queued jobs) without double-counting", () => {
    // Snapshot 1: job 7 failed in the history (retry backoff running).
    const failedInHistory: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [],
      history: [{ ...runningJob, id: 7, state: "failed", attempts: 1, duration_s: 5, finished_ms: 1733470000000 }],
      degraded_ec_no_target: [],
    };
    // Snapshot 2 (next poll): job 7 re-queued — back in `jobs`,
    // no longer in the history (ledger M3: never in both at once).
    const requeued: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [{ ...runningJob, id: 7, state: "queued", attempts: 2, mb_per_s: 0, pct: 0, eta_s: 0 }],
      history: [],
      degraded_ec_no_target: [],
    };

    const { rerender } = render(<RebuildView report={failedInHistory} members={members} />);
    expect(screen.getByTestId("rebuild-history-7")).toBeInTheDocument();
    expect(screen.queryByTestId("rebuild-job-7")).toBeNull();

    rerender(<RebuildView report={requeued} members={members} />);
    expect(screen.getByTestId("rebuild-job-7")).toBeInTheDocument();
    expect(screen.queryByTestId("rebuild-history-7")).toBeNull();
    // Exactly one instance of job 7 across both tables — no double counting.
    expect(screen.getAllByTestId(/^rebuild-(job|history)-7$/)).toHaveLength(1);
  });
});
