import { act, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MetricsPanel } from "./MetricsPanel";
import type { MetricsSnapshot } from "./types";

// Mock JSON/HTTP answers per house pattern (UsersPanel.test.tsx).
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });

interface Call {
  url: string;
  init?: RequestInit;
}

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

const route = (snap: () => MetricsSnapshot) => (call: Call) => {
  if (call.url === "/v1/ui/metrics") return jsonResponse(snap());
  return undefined;
};

// Fake-timer flush (house pattern from BucketsPanel.test.tsx): advance by 0
// repeatedly to drain the microtask queue + immediate timers.
async function flush() {
  for (let i = 0; i < 5; i++) {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
  }
}

const T0 = 1_700_000_000_000;

// Self-consistent fixture: the op sums (all status classes) add up to the
// bucket total — the backend snapshot guarantees this.
const SNAP: MetricsSnapshot = {
  since_ms: T0,
  buckets: [
    {
      bucket: "media",
      total: 110,
      by_op: {
        get_object: { ok: 60, client_err: 5, server_err: 0 }, // 65
        put_object: { ok: 30, client_err: 0, server_err: 5 }, // 35
        delete_object: { ok: 5, client_err: 0, server_err: 0 }, // 5
        list_objects: { ok: 5, client_err: 0, server_err: 0 }, // 5
      },
    },
    { bucket: "logs", total: 20, by_op: { other: { ok: 20, client_err: 0, server_err: 0 } } },
  ],
};

describe("MetricsPanel", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("renders per-bucket counters with the op columns", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    stubFetch(route(() => SNAP));
    render(<MetricsPanel />);
    await flush();

    const media = screen.getByTestId("metrics-row-media");
    expect(within(media).getByText("media")).toBeInTheDocument();
    expect(within(media).getByText("110")).toBeInTheDocument(); // total
    expect(within(media).getByText("65")).toBeInTheDocument(); // GET (60 ok + 5 err)
    expect(within(media).getByText("35")).toBeInTheDocument(); // PUT (30 ok + 5 err)
    expect(within(media).getByText("10")).toBeInTheDocument(); // errors 5+5
    const logs = screen.getByTestId("metrics-row-logs");
    // "20" twice: the total AND the OTHER column (both 20 for logs).
    expect(within(logs).getAllByText("20")).toHaveLength(2);
  });

  // Review Focus #2: the FIRST poll has no previous delta — counts only,
  // "measuring…", never NaN/Infinity.
  it("shows measuring on the first poll and the delta rate on the next", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    let snap = SNAP;
    stubFetch(route(() => snap));
    render(<MetricsPanel />);
    await flush();

    // Both buckets are on their first poll — counts only, no rate yet.
    expect(screen.getAllByText("measuring…")).toHaveLength(2);

    // +50 ops on "media" over the 5 s poll interval -> 10.0 ops/s.
    snap = {
      ...SNAP,
      buckets: SNAP.buckets.map((b) => (b.bucket === "media" ? { ...b, total: 160 } : b)),
    };
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    await flush();

    expect(screen.getByText("10.0 ops/s")).toBeInTheDocument();
    expect(screen.queryByText(/NaN|Infinity/)).toBeNull();
  });

  it("shows the guidance empty state when nothing was recorded", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    stubFetch(route(() => ({ since_ms: T0, buckets: [] })));
    render(<MetricsPanel />);
    await flush();

    const empty = screen.getByTestId("metrics-empty");
    expect(within(empty).getByText(/No S3 requests recorded yet/)).toBeInTheDocument();
    expect(empty.querySelector("svg[aria-hidden='true']")).not.toBeNull();
  });

  it("stops polling after unmount", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    const calls = stubFetch(route(() => SNAP));
    const { unmount } = render(<MetricsPanel />);
    await flush();
    const afterFirst = calls.length;
    unmount();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    expect(calls.length).toBe(afterFirst);
  });
});