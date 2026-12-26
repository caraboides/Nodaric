import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "./App";
import { LoginPanel } from "./LoginPanel";
import type { StatusResponse } from "./types";

// Mock JSON/HTTP answers per house pattern (RebuildPanel.test.tsx):
// {ok, json} for success, {ok: false, status, json} for the UI error shape.
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });
const errorResponse = (status: number, body: { error: string; code: string }) => ({
  ok: false,
  status,
  json: async () => body,
});

// Status answer for the app test (GET /api/v1/status — no auth needed).
const statusSample: StatusResponse = {
  node_id: "aaaa",
  cluster_id: "test",
  version: "0.1.0",
  uptime_s: 12,
  writable: true,
  buckets: [],
  objects: null,
  members: [{ node_id: "aaaa", addr: "127.0.0.1:9001", state: "alive", metadata_weight: 5000, data_weight: 5000 }],
  shards: 0,
  shard_map_version: 0,
  config_leader: null,
  meta_stats: null,
  gc_health: null,
  chunk_bytes: null,
};

describe("LoginPanel", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("login_sends_token_to_ui_login", async () => {
    const fetchMock = vi.fn(async () => jsonResponse({}, 200));
    vi.stubGlobal("fetch", fetchMock);
    const onLoggedIn = vi.fn();
    render(<LoginPanel onLoggedIn={onLoggedIn} />);

    fireEvent.change(screen.getByLabelText("Admin token"), { target: { value: "secret" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    // One macro tick empties the whole fetch/microtask chain (inside act,
    // so the state change in submit() is caught cleanly).
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(onLoggedIn).toHaveBeenCalledTimes(1);
    // Contract Task 3: POST /v1/ui/login with body {"token": ...}; uiFetch sets
    // credentials + CSRF header (login is a write).
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/ui/login",
      expect.objectContaining({ method: "POST", body: JSON.stringify({ token: "secret" }) }),
    );
  });

  it("login_error_on_401", async () => {
    // 401 contract Task 3: generic text + code "unauthorized" (no enumeration).
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => errorResponse(401, { error: "access denied", code: "unauthorized" })),
    );
    const onLoggedIn = vi.fn();
    render(<LoginPanel onLoggedIn={onLoggedIn} />);

    fireEvent.change(screen.getByLabelText("Admin token"), { target: { value: "wrong" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(screen.getByTestId("login-error")).toHaveTextContent("access denied");
    expect(onLoggedIn).not.toHaveBeenCalled();
  });

  it("login_gate_shows_panel_on_401", async () => {
    // App integration: status/rebuild run without a UI session; the buckets tab
    // triggers GET /v1/ui/buckets → 401 → ui-api handler flips the app to the
    // LoginPanel (the status table disappears).
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/v1/status") return jsonResponse(statusSample);
        if (url === "/v1/ui/buckets") {
          return errorResponse(401, { error: "session missing or expired", code: "unauthorized" });
        }
        throw new Error(`unexpected URL: ${url}`);
      }),
    );

    render(<App />);
    // Status tab content (fetch chain inside act, so no act warning).
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(screen.getByRole("table")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Buckets" }));

    // 401 from GET /v1/ui/buckets -> ui-api handler -> app flips to the LoginPanel.
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(screen.getByText("Nodaric sign-in")).toBeInTheDocument();
    expect(screen.queryByRole("table")).toBeNull();
  });
});
