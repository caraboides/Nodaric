import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "./App";
import type { StatusResponse } from "./types";

// Mock JSON/HTTP answers per house pattern (BucketsPanel.test.tsx):
// {ok, json} for success, {ok: false, status, json} for the UI error shape
// {"error", "code"} (task-3 contract).
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });
const errorResponse = (status: number, body: { error: string; code: string }) => ({
  ok: false,
  status,
  json: async () => body,
});

// Status answer for the app tests (GET /api/v1/status — no auth needed).
// Shape copied from StatusTable.test.tsx.
const statusSample: StatusResponse = {
  node_id: "aaaa",
  cluster_id: "test",
  version: "0.1.0",
  uptime_s: 12,
  writable: true,
  buckets: [],
  objects: null,
  members: [
    { node_id: "aaaa", addr: "127.0.0.1:9001", state: "alive", metadata_weight: 5000, data_weight: 5000 },
    { node_id: "bbbb", addr: "127.0.0.1:9002", state: "suspect", metadata_weight: 5000, data_weight: 5000 },
  ],
  shards: 0,
  shard_map_version: 0,
  config_leader: null,
  meta_stats: null,
  gc_health: null,
  chunk_bytes: null,
};

interface Call {
  url: string;
  init?: RequestInit;
}

/** Router fetch like in the tests: route(call) -> answer; records everything. */
function stubFetch(routes: (call: Call) => { ok: boolean; status: number; json: () => Promise<unknown> } | undefined) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const call = { url: String(input), init };
      const answer = routes(call);
      if (!answer) throw new Error(`unexpected URL: ${call.url}`);
      return answer;
    }),
  );
}

// Valid empty answers for all four views, so view switches never hit an
// unexpected URL (the panels fetch their own data on mount).
function shellRoutes(call: Call) {
  if (call.url === "/api/v1/status") return jsonResponse(statusSample);
  if (call.url === "/api/v1/rebuild") return jsonResponse({ coordinator: null, jobs: [], history: [], degraded_ec_no_target: [] });
  if (call.url === "/v1/ui/buckets") return jsonResponse([]);
  if (call.url === "/v1/ui/users") return jsonResponse({ users: [], secrets: [] });
  if (call.url === "/v1/ui/metrics") return jsonResponse({ since_ms: 0, buckets: [] });
  if (call.url.startsWith("/v1/ui/logs")) return jsonResponse({ entries: [] });
  return undefined;
}

// Real-timer flush for the interaction tests (one macro tick empties the
// whole microtask queue before the callback) — house pattern.
async function flush() {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

function navButtons() {
  return within(screen.getByRole("navigation", { name: "Views" })).getAllByRole("button");
}

describe("App shell", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    localStorage.clear();
  });

  it("sidebar_nav_switches_views_and_moves_aria_current", async () => {
    stubFetch(shellRoutes);
    render(<App />);
    await flush();

    // Starts in the status view: member table + writability bar.
    expect(screen.getByRole("table")).toBeInTheDocument();
    expect(screen.getByText("Writable")).toBeInTheDocument();

    // Sidebar brand + the node identity moved from the old page heading.
    expect(screen.getByRole("heading", { name: "Nodaric" })).toBeInTheDocument();
    expect(screen.getByText(/Node aaaa · Version 0\.1\.0 · Uptime 12s/)).toBeInTheDocument();

    // Six nav entries (Status/Rebuild/Buckets/Users/Metrics/Logs), each
    // carrying an icon.
    const buttons = navButtons();
    expect(buttons).toHaveLength(6);
    buttons.forEach((button) => expect(button.querySelector("svg")).not.toBeNull());

    // Status starts current.
    expect(buttons[0]).toHaveAttribute("aria-current", "page");
    expect(buttons[0]).toHaveTextContent("Status");

    // Rebuild: the entry becomes current, the status content disappears.
    fireEvent.click(within(screen.getByRole("navigation", { name: "Views" })).getByRole("button", { name: "Rebuild" }));
    await flush();
    expect(navButtons().find((b) => b.textContent === "Rebuild")).toHaveAttribute("aria-current", "page");
    expect(navButtons().find((b) => b.textContent === "Status")).not.toHaveAttribute("aria-current");
    expect(screen.getByText("No rebuild active")).toBeInTheDocument();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByText("Writable")).toBeNull();

    // Buckets and Users switch the same way.
    fireEvent.click(within(screen.getByRole("navigation", { name: "Views" })).getByRole("button", { name: "Buckets" }));
    await flush();
    expect(navButtons().find((b) => b.textContent === "Buckets")).toHaveAttribute("aria-current", "page");
    expect(screen.getByText(/No buckets/)).toBeInTheDocument();

    fireEvent.click(within(screen.getByRole("navigation", { name: "Views" })).getByRole("button", { name: "Users" }));
    await flush();
    expect(navButtons().find((b) => b.textContent === "Users")).toHaveAttribute("aria-current", "page");
    expect(screen.getByText(/No users/)).toBeInTheDocument();

    // Metrics (design 2026-12-09, package B) switches the same way — the
    // empty snapshot lands in the guidance empty state.
    fireEvent.click(within(screen.getByRole("navigation", { name: "Views" })).getByRole("button", { name: "Metrics" }));
    await flush();
    expect(navButtons().find((b) => b.textContent === "Metrics")).toHaveAttribute("aria-current", "page");
    expect(screen.getByText(/No S3 requests recorded yet/)).toBeInTheDocument();

    // Logs (design 2026-12-09, package C) switches the same way — the
    // empty answer lands in the guidance empty state.
    fireEvent.click(within(screen.getByRole("navigation", { name: "Views" })).getByRole("button", { name: "Logs" }));
    await flush();
    expect(navButtons().find((b) => b.textContent === "Logs")).toHaveAttribute("aria-current", "page");
    expect(screen.getByText(/No log entries/)).toBeInTheDocument();
  });

  it("theme_defaults_to_light_without_stored_choice", async () => {
    localStorage.removeItem("nodaric-theme");
    stubFetch(shellRoutes);
    render(<App />);
    await flush();
    expect(document.documentElement.dataset.bsTheme).toBe("light");
  });

  it("theme_stored_dark_applies_before_paint_and_toggle_persists_light", async () => {
    localStorage.setItem("nodaric-theme", "dark");
    stubFetch(shellRoutes);
    render(<App />);

    // The stored theme is on <html> as soon as the app mounts — no
    // wrong-theme flash (asserted synchronously, before any flush).
    expect(document.documentElement.dataset.bsTheme).toBe("dark");
    await flush();

    // Toggle: flips <html> AND writes the new choice to localStorage.
    fireEvent.click(screen.getByRole("button", { name: "Switch to light theme" }));
    expect(document.documentElement.dataset.bsTheme).toBe("light");
    expect(localStorage.getItem("nodaric-theme")).toBe("light");
  });

  it("login_gate_flips_to_login_panel_on_401", async () => {
    // Through the new shell: GET /api/v1/status succeeds, the Buckets view
    // triggers GET /v1/ui/buckets -> 401 -> ui-api handler -> LoginPanel.
    stubFetch((call) => {
      if (call.url === "/api/v1/status") return jsonResponse(statusSample);
      if (call.url === "/v1/ui/buckets") {
        return errorResponse(401, { error: "session missing or expired", code: "unauthorized" });
      }
      return undefined;
    });

    render(<App />);
    await flush();
    expect(screen.getByRole("table")).toBeInTheDocument();

    fireEvent.click(within(screen.getByRole("navigation", { name: "Views" })).getByRole("button", { name: "Buckets" }));
    await flush();

    // 401 from GET /v1/ui/buckets -> ui-api handler -> app flips to the
    // LoginPanel (the shell and the status table disappear).
    expect(screen.getByText("Nodaric sign-in")).toBeInTheDocument();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByRole("navigation", { name: "Views" })).toBeNull();
  });

  // Design pass (accessibility + typography contract): a skip-to-content link
  // targeting <main>, and every view carries a title layer (h2 + description).
  it("has a skip link to main and view title layers", async () => {
    stubFetch(shellRoutes);
    render(<App />);
    await flush();

    const skip = screen.getByRole("link", { name: "Skip to content" });
    expect(skip).toHaveAttribute("href", "#main-content");
    expect(document.getElementById("main-content")?.tagName).toBe("MAIN");

    expect(screen.getByRole("heading", { level: 2, name: "Status" })).toBeInTheDocument();
    expect(screen.getByText("Cluster health and member weights")).toBeInTheDocument();
  });

  // Design pass (package A): every view header carries an aria-hidden icon.
  it("gives every view header an aria-hidden icon", async () => {
    stubFetch(shellRoutes);
    render(<App />);
    await flush();

    const expectHeaderIcon = () => {
      const heading = screen.getByRole("heading", { level: 2 });
      expect(heading.querySelector("svg[aria-hidden='true']")).not.toBeNull();
    };
    expectHeaderIcon(); // Status (start view)
    for (const label of ["Rebuild", "Buckets", "Users", "Metrics", "Logs"]) {
      const button = navButtons().find((b) => b.textContent?.includes(label));
      fireEvent.click(button!);
      await flush();
      expectHeaderIcon();
    }
  });
});
