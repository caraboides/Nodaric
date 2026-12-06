import { act, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RebuildPanel, RebuildView } from "./RebuildPanel";
import type { MemberInfo, RebuildHistoryEntry, RebuildJob, RebuildReport } from "./types";

// 32-stellige Hex-NodeIds (realistisch: hash-foermig, damit Kurz-IDs
// (erste 8 Zeichen) kollisionsfrei sind) + zugehoerige Adressen.
const NODE_A = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
const NODE_B = "0123456789abcdef0123456789abcdef";

const members: MemberInfo[] = [
  { node_id: NODE_A, addr: "127.0.0.1:9001", state: "alive", metadata_weight: 5000, data_weight: 5000 },
  { node_id: NODE_B, addr: "127.0.0.1:9002", state: "alive", metadata_weight: 5000, data_weight: 5000 },
];

// Mock-JSON exakt nach dem Task-16-Vertrag (types.ts / rebuild.rs JobReport).
const runningJob: RebuildJob = {
  id: 1,
  from: ["127.0.0.1:9002"],
  to: NODE_A,
  chunk_hex: "aa".repeat(32),
  object: "6275636b6574006b65792f31", // hex von "bucket\0key/1"
  bytes_total: 16777216,
  bytes_done: 8388608,
  mb_per_s: 53,
  pct: 50,
  eta_s: 8,
  state: "running",
  attempts: 1,
  sources_observed: true,
};

const emptyReport: RebuildReport = { coordinator: null, jobs: [], history: [] };

const jsonResponse = (report: RebuildReport) => ({
  ok: true,
  json: async () => report,
});

describe("RebuildPanel (Polling-Container)", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("renders ring with nodes and flow (2 Nodes, 1 running-Job)", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(jsonResponse({ coordinator: "127.0.0.1:9001", jobs: [runningJob], history: [] })),
    );
    render(<RebuildPanel members={members} />);

    // Ring: beide Nodes mit Kurz-ID (erste 8 Hex-Zeichen) im SVG, sortiert nach
    // node_id. Auf das SVG begrenzt — die Flow-Tabelle zeigt die Ziel-Kurz-ID
    // zusaetzlich als Text.
    const ring = await screen.findByRole("img", { name: /Rebuild-Ring/ });
    expect(within(ring).getByText("01234567")).toBeInTheDocument();
    expect(within(ring).getByText("a1b2c3d4")).toBeInTheDocument();

    // Aktiver Fluss: genau eine animierte Kante source->target im running-Stil.
    const edges = document.querySelectorAll("line.rebuild-edge");
    expect(edges).toHaveLength(1);
    expect(edges[0].classList.contains("rebuild-edge-running")).toBe(true);

    // Flow-Tabelle: Zeile mit Fortschritt (pct) und ETA.
    expect(screen.getByText("50 %")).toBeInTheDocument();
    expect(screen.getByText("8 s")).toBeInTheDocument();
    expect(screen.getByText("53")).toBeInTheDocument(); // MB/s
    expect(screen.getByText("läuft")).toBeInTheDocument();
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
    // Mount loest den ersten Poll aus; lasse load() bis zum ersten await laufen.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Fire-and-forget-Intervall wuerde hier schon erneut feuern; sequentielles
    // Polling wartet die 20 s hindurch auf die offene Antwort (Endpunkt blockiert
    // am Queue-Lock — parallele Polls wuerden sich auf dem Mutex stapeln).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);

    // Erst wenn die erste Antwort eintrifft, wird der naechste Poll geplant (+2 s).
    await act(async () => {
      settle(jsonResponse(emptyReport));
      await vi.advanceTimersByTimeAsync(0); // Microtask-Flush: load() plant den Timer
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000);
    });
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});

describe("RebuildView (darstellung)", () => {
  it("shows the empty state when there are no jobs and no coordinator", () => {
    render(<RebuildView report={emptyReport} members={members} />);
    expect(screen.getByText("Kein Rebuild aktiv")).toBeInTheDocument();
    expect(screen.queryByText(/Koordinator:/)).toBeNull();
  });

  it("shows the coordinator pointer on follower responses (jobs/history leer)", () => {
    const pointer: RebuildReport = { coordinator: "127.0.0.1:9001", jobs: [], history: [] };
    render(<RebuildView report={pointer} members={members} />);
    expect(screen.getByText(/Koordinator: 127\.0\.0\.1:9001/)).toBeInTheDocument();
    expect(screen.getByText("Kein Rebuild aktiv")).toBeInTheDocument();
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
    const report: RebuildReport = { coordinator: "127.0.0.1:9001", jobs: [], history: [done, failed] };
    render(<RebuildView report={report} members={members} />);
    expect(screen.getByTestId("rebuild-history-2")).toBeInTheDocument();
    expect(screen.getByTestId("rebuild-history-3")).toBeInTheDocument();
    expect(screen.getByText("abgeschlossen")).toBeInTheDocument();
    expect(screen.getByText("fehlgeschlagen")).toBeInTheDocument();
    expect(screen.getByText("12 s")).toBeInTheDocument();
    // done = blau, blendet aus (CSS-Klasse am Badge).
    expect(document.querySelector(".rebuild-state-done")).not.toBeNull();
  });

  it("renders a reappeared job id (failed history -> queued jobs) without double-counting", () => {
    // Snapshot 1: Job 7 failed in der Historie (Retry-Backoff laeuft).
    const failedInHistory: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [],
      history: [{ ...runningJob, id: 7, state: "failed", attempts: 1, duration_s: 5, finished_ms: 1733470000000 }],
    };
    // Snapshot 2 (naechster Poll): Job 7 re-eingeiht — wieder in `jobs`,
    // nicht mehr in der Historie (Ledger M3: nie gleichzeitig in beiden).
    const requeued: RebuildReport = {
      coordinator: "127.0.0.1:9001",
      jobs: [{ ...runningJob, id: 7, state: "queued", attempts: 2, mb_per_s: 0, pct: 0, eta_s: 0 }],
      history: [],
    };

    const { rerender } = render(<RebuildView report={failedInHistory} members={members} />);
    expect(screen.getByTestId("rebuild-history-7")).toBeInTheDocument();
    expect(screen.queryByTestId("rebuild-job-7")).toBeNull();

    rerender(<RebuildView report={requeued} members={members} />);
    expect(screen.getByTestId("rebuild-job-7")).toBeInTheDocument();
    expect(screen.queryByTestId("rebuild-history-7")).toBeNull();
    // Genau eine Instanz von Job 7 ueber beide Tables hinweg — kein Doppel-Zaehlen.
    expect(screen.getAllByTestId(/^rebuild-(job|history)-7$/)).toHaveLength(1);
  });
});
