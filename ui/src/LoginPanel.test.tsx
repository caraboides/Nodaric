import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "./App";
import { LoginPanel } from "./LoginPanel";
import type { StatusResponse } from "./types";

// Mock-JSON/HTTP-Antworten nach Haus-Muster (RebuildPanel.test.tsx):
// {ok, json} fuer Erfolg, {ok: false, status, json} fuer die UI-Fehlerform.
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });
const errorResponse = (status: number, body: { error: string; code: string }) => ({
  ok: false,
  status,
  json: async () => body,
});

// Status-Antwort fuer den App-Test (GET /api/v1/status — keine Auth noetig).
const statusSample: StatusResponse = {
  node_id: "aaaa",
  cluster_id: "test",
  version: "0.1.0",
  uptime_s: 12,
  writable: true,
  buckets: null,
  objects: null,
  members: [{ node_id: "aaaa", addr: "127.0.0.1:9001", state: "alive", metadata_weight: 5000, data_weight: 5000 }],
};

describe("LoginPanel", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("login_sendet_token_an_ui_login", async () => {
    const fetchMock = vi.fn(async () => jsonResponse({}, 200));
    vi.stubGlobal("fetch", fetchMock);
    const onLoggedIn = vi.fn();
    render(<LoginPanel onLoggedIn={onLoggedIn} />);

    fireEvent.change(screen.getByLabelText("Admin-Token"), { target: { value: "geheim" } });
    fireEvent.click(screen.getByRole("button", { name: "Anmelden" }));
    // Ein Makro-Tick leert die komplette Fetch-/Microtask-Kette (inside act,
    // damit der State-Wechsel in submit() sauber abgefangen ist).
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(onLoggedIn).toHaveBeenCalledTimes(1);
    // Vertrag Task 3: POST /v1/ui/login mit Body {"token": ...}; uiFetch setzt
    // credentials + CSRF-Header (Login ist ein Write).
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/ui/login",
      expect.objectContaining({ method: "POST", body: JSON.stringify({ token: "geheim" }) }),
    );
  });

  it("login_fehler_bei_401", async () => {
    // 401-Vertrag Task 3: generischer Text + Code "unauthorized" (keine Enumeration).
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => errorResponse(401, { error: "Zugriff verweigert", code: "unauthorized" })),
    );
    const onLoggedIn = vi.fn();
    render(<LoginPanel onLoggedIn={onLoggedIn} />);

    fireEvent.change(screen.getByLabelText("Admin-Token"), { target: { value: "falsch" } });
    fireEvent.click(screen.getByRole("button", { name: "Anmelden" }));
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(screen.getByTestId("login-error")).toHaveTextContent("Zugriff verweigert");
    expect(onLoggedIn).not.toHaveBeenCalled();
  });

  it("login_gate_zeigt_panel_bei_401", async () => {
    // App-Integration: Status/Rebuild laufen ohne UI-Session; der Buckets-Tab
    // triggert GET /v1/ui/buckets → 401 → ui-api-Handler flippt die App aufs
    // LoginPanel (das Status-Table verschwindet).
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/v1/status") return jsonResponse(statusSample);
        if (url === "/v1/ui/buckets") {
          return errorResponse(401, { error: "Sitzung fehlt oder ist abgelaufen", code: "unauthorized" });
        }
        throw new Error(`unerwartete URL: ${url}`);
      }),
    );

    render(<App />);
    // Status-Tab-Inhalt (Fetch-Kette inside act, damit kein act-Warning).
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(screen.getByRole("table")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Buckets" }));

    // 401 aus GET /v1/ui/buckets -> ui-api-Handler -> App flippt aufs LoginPanel.
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(screen.getByText("Nodaric-Anmeldung")).toBeInTheDocument();
    expect(screen.queryByRole("table")).toBeNull();
  });
});
