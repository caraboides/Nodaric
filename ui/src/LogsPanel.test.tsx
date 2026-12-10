import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { LogsPanel } from "./LogsPanel";
import type { LogEntry } from "./types";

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

async function flush() {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

const T0 = 1_700_000_000_000;

const ENTRY_INFO: LogEntry = {
  ts_ms: T0,
  level: "INFO",
  target: "nodaric_node",
  message: "started",
  fields: "node=n1 rpc=127.0.0.1:7000 ui=127.0.0.1:7002",
};
const ENTRY_WARN: LogEntry = {
  ts_ms: T0 + 1000,
  level: "WARN",
  target: "nodaric_node::ui::auth",
  message: "UI login: rate-limit lockout active (429)",
  fields: "ip=1.2.3.4 blocked_until_ms=1700000060000",
};
const ENTRY_ERROR: LogEntry = {
  ts_ms: T0 + 2000,
  level: "ERROR",
  target: "nodaric_node::runtime",
  message: "boom",
  fields: "",
};

const route = (entries: LogEntry[]) => (call: Call) => {
  if (call.url.startsWith("/v1/ui/logs")) return jsonResponse({ entries });
  return undefined;
};

describe("LogsPanel", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("renders entries with level badges, target, message and fields", async () => {
    stubFetch(route([ENTRY_INFO, ENTRY_WARN, ENTRY_ERROR]));
    render(<LogsPanel />);
    await flush();

    const rows = screen.getAllByTestId(/^log-row-/);
    expect(rows).toHaveLength(3);
    expect(screen.getByText("started")).toBeInTheDocument();
    expect(screen.getByText("node=n1 rpc=127.0.0.1:7000 ui=127.0.0.1:7002")).toBeInTheDocument();
    expect(screen.getByText("UI login: rate-limit lockout active (429)")).toBeInTheDocument();
    expect(screen.getByText("ip=1.2.3.4 blocked_until_ms=1700000060000")).toBeInTheDocument();
    // Level badges: soft semantics per the design contract.
    expect(screen.getByText("INFO")).toHaveClass("badge", "bg-info-lt");
    expect(screen.getByText("WARN")).toHaveClass("badge", "bg-warning-lt");
    expect(screen.getByText("ERROR")).toHaveClass("badge", "bg-danger-lt");
    // Targets visible.
    expect(screen.getByText("nodaric_node::runtime")).toBeInTheDocument();
    // Timestamps render as clock times.
    expect(within(rows[0]!).getByText(/\d{2}:\d{2}:\d{2}/)).toBeInTheDocument();
  });

  it("level filter refetches with the level param", async () => {
    const calls = stubFetch(route([ENTRY_WARN]));
    render(<LogsPanel />);
    await flush();

    fireEvent.change(screen.getByLabelText("Level"), { target: { value: "warn" } });
    await flush();

    const last = calls[calls.length - 1]!;
    expect(last.url).toContain("level=warn");
  });

  it("search applies on Enter with the contains param", async () => {
    const calls = stubFetch(route([ENTRY_WARN]));
    render(<LogsPanel />);
    await flush();

    fireEvent.change(screen.getByLabelText("Search"), { target: { value: "lockout" } });
    fireEvent.keyDown(screen.getByLabelText("Search"), { key: "Enter" });
    await flush();

    const last = calls[calls.length - 1]!;
    expect(last.url).toContain("contains=lockout");
  });

  it("shows the empty state when no entries match", async () => {
    stubFetch(route([]));
    render(<LogsPanel />);
    await flush();

    const empty = screen.getByTestId("logs-empty");
    expect(within(empty).getByText(/No log entries/)).toBeInTheDocument();
    expect(empty.querySelector("svg[aria-hidden='true']")).not.toBeNull();
  });

  it("Refresh refetches", async () => {
    const calls = stubFetch(route([ENTRY_INFO]));
    render(<LogsPanel />);
    await flush();
    const before = calls.length;

    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await flush();

    expect(calls.length).toBe(before + 1);
  });
});