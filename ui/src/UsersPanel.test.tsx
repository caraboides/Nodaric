import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { UsersPanel } from "./UsersPanel";
import type { UiSecret, UiUser, UiUserList } from "./types";

// Mock JSON/HTTP answers per house pattern (BucketsPanel.test.tsx):
// {ok, json} for success, {ok: false, status, json} for the UI error shape
// {"error", "code"} (task-3/6 contract).
const jsonResponse = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body });
const errorResponse = (status: number, body: { error: string; code: string }) => ({
  ok: false,
  status,
  json: async () => body,
});

// Shapes exactly per the Task-6 contract (GET /v1/ui/users). The wire status
// is lowercase ("active"/"revoked" — ui/users.rs); the panel shows the labels
// "Active"/"Revoked".
const USER: UiUser = { name: "laptop", created_ms: 1796428800000 };
const SECRET: UiSecret = {
  access_key: "AKIAEXAMPLE",
  secret_masked: "********",
  owner: "laptop",
  status: "active",
  created_ms: 1796515200000,
  label: "cli",
};
const LIST: UiUserList = { users: [USER], secrets: [SECRET] };

interface Call {
  url: string;
  init?: RequestInit;
}

/** Router fetch like in the other tests: (url, method) -> answer; records everything. */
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

const listRoute = (list: UiUserList = LIST) => (call: Call) => {
  if (call.url === "/v1/ui/users" && (call.init?.method ?? "GET") === "GET") {
    return jsonResponse(list);
  }
  return undefined;
};

// No polling in this panel (no delete jobs) — one macro tick empties the
// whole microtask queue before the callback.
async function flush() {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

describe("UsersPanel", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("list_renders_users_and_masked_secrets", async () => {
    stubFetch(listRoute());
    render(<UsersPanel />);
    await flush();

    const userRow = screen.getByTestId("user-row-laptop");
    expect(within(userRow).getByText("laptop")).toBeInTheDocument();
    expect(
      within(userRow).getByText(`created ${new Date(USER.created_ms).toISOString()}`),
    ).toBeInTheDocument();
    expect(within(userRow).getByRole("button", { name: "Delete user" })).toBeInTheDocument();

    // The secret row shows the MASK only — the plaintext exists nowhere
    // in the list (global constraint: secrets never leak).
    const secretRow = screen.getByTestId("secret-row-AKIAEXAMPLE");
    expect(within(secretRow).getByText("AKIAEXAMPLE")).toBeInTheDocument();
    expect(within(secretRow).getByText("********")).toBeInTheDocument();
    expect(within(secretRow).getByText("Active")).toBeInTheDocument();
    expect(within(secretRow).getByText("cli")).toBeInTheDocument();
    expect(within(secretRow).getByRole("button", { name: "Revoke" })).toBeInTheDocument();
    expect(within(secretRow).getByRole("button", { name: "Delete" })).toBeInTheDocument();

    expect(screen.getByRole("button", { name: "Create user" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Create secret" })).toBeInTheDocument();
  });

  it("revoke_calls_endpoint_and_shows_revoked", async () => {
    // After the revoke the list reports the secret as revoked — the row
    // stays visible (task-6: revoked secrets stay visible, never hidden).
    let list = LIST;
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/users" && (call.init?.method ?? "GET") === "GET") {
        return jsonResponse(list);
      }
      if (call.url === `/v1/ui/users/secrets/${SECRET.access_key}/revoke` && call.init?.method === "POST") {
        list = { users: LIST.users, secrets: [{ ...SECRET, status: "revoked" }] };
        return jsonResponse(null, 204);
      }
      return undefined;
    });
    render(<UsersPanel />);
    await flush();

    fireEvent.click(
      within(screen.getByTestId("secret-row-AKIAEXAMPLE")).getByRole("button", { name: "Revoke" }),
    );
    await flush();

    const post = calls.find((c) => c.url === `/v1/ui/users/secrets/${SECRET.access_key}/revoke`);
    expect(post).toBeDefined();
    // Contract task 3/6: POST + CSRF header (write).
    expect(post?.init?.method).toBe("POST");
    expect(new Headers(post?.init?.headers).get("X-Nodar-UI")).toBe("1");

    // The row stays, the badge flips to Revoked, the row is visually
    // distinct, and no Revoke button remains (revoked is the end state).
    const row = screen.getByTestId("secret-row-AKIAEXAMPLE");
    expect(within(row).getByText("Revoked")).toBeInTheDocument();
    expect(row).toHaveClass("text-medium-emphasis");
    expect(within(row).queryByRole("button", { name: "Revoke" })).toBeNull();
    expect(within(row).getByRole("button", { name: "Delete" })).toBeInTheDocument();
  });

  it("create_secret_shows_plaintext_once_with_download_and_copy", async () => {
    const PLAIN = "wJalrXUtnFEMIPLAINtextSECRETvalue0000000001";
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/users/secrets" && call.init?.method === "POST") {
        // Contract task 6: the plaintext comes ONCE in the create answer.
        return jsonResponse({ access_key: "AKIANEW", secret: PLAIN });
      }
      return listRoute()(call);
    });
    // jsdom has NO URL.createObjectURL — injected here (house note from
    // FileBrowser.test.tsx: the TS DOM lib knows the methods, the runtime
    // environment does not).
    const createObjectURL = vi.fn((_obj: Blob) => "blob:mock-url");
    const revokeObjectURL = vi.fn((_url: string) => {});
    URL.createObjectURL = createObjectURL;
    URL.revokeObjectURL = revokeObjectURL;
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });

    render(<UsersPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Create secret" }));
    const dialog = screen.getByTestId("create-secret-dialog");
    fireEvent.change(within(dialog).getByLabelText("Owner"), { target: { value: "laptop" } });
    fireEvent.change(within(dialog).getByLabelText("Label"), { target: { value: "cli" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Create" }));
    await flush();

    const post = calls.find((c) => c.url === "/v1/ui/users/secrets" && c.init?.method === "POST");
    expect(post).toBeDefined();
    expect(JSON.parse(String(post?.init?.body))).toEqual({ owner: "laptop", label: "cli" });
    expect(new Headers(post?.init?.headers).get("X-Nodar-UI")).toBe("1");

    // The plaintext shows ONCE in the one-time card (download + copy).
    const once = screen.getByTestId("secret-once");
    expect(within(once).getByText("AKIANEW")).toBeInTheDocument();
    expect(within(once).getByText(PLAIN)).toBeInTheDocument();
    // The list still shows masks only: the plaintext exists nowhere else.
    expect(screen.queryAllByText(PLAIN)).toHaveLength(1);

    // Download: blob from the one-time plaintext + anchor click (the
    // FileBrowser blob-download mechanism).
    fireEvent.click(within(once).getByRole("button", { name: "Download" }));
    expect(createObjectURL).toHaveBeenCalledTimes(1);
    expect(createObjectURL.mock.calls[0]?.[0]).toBeInstanceOf(Blob);
    expect(clickSpy).toHaveBeenCalledTimes(1);
    const anchor = clickSpy.mock.instances[0] as unknown as HTMLAnchorElement;
    expect(anchor.getAttribute("href")).toBe("blob:mock-url");
    expect(anchor.getAttribute("download")).toBe("AKIANEW.txt");
    expect(revokeObjectURL).toHaveBeenCalledWith("blob:mock-url");

    // Copy: the clipboard gets the plaintext.
    fireEvent.click(within(once).getByRole("button", { name: "Copy secret" }));
    expect(writeText).toHaveBeenCalledWith(PLAIN);

    // Closing the card drops the plaintext for good (shown ONCE).
    fireEvent.click(within(once).getByRole("button", { name: "Close" }));
    await flush();
    expect(screen.queryByText(PLAIN)).toBeNull();
    expect(screen.queryByTestId("secret-once")).toBeNull();
  });

  it("delete_user_with_secrets_shows_blocked_reason", async () => {
    // Contract task 6: DELETE user while ANY secret (revoked included)
    // owns the user -> 409 has_secrets. The UI must surface the reason —
    // never a silent cascade.
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/users/laptop" && call.init?.method === "DELETE") {
        return errorResponse(409, { error: "user laptop has secrets", code: "has_secrets" });
      }
      return listRoute()(call);
    });
    render(<UsersPanel />);
    await flush();

    fireEvent.click(
      within(screen.getByTestId("user-row-laptop")).getByRole("button", { name: "Delete user" }),
    );
    const dialog = screen.getByTestId("delete-user-dialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete permanently" }));
    await flush();

    const del = calls.find((c) => c.url === "/v1/ui/users/laptop" && c.init?.method === "DELETE");
    expect(del).toBeDefined();
    expect(new Headers(del?.init?.headers).get("X-Nodar-UI")).toBe("1");
    // The blocked reason renders in the dialog; the dialog stays open and
    // the user row stays (nothing was deleted).
    expect(screen.getByTestId("delete-user-dialog")).toBeInTheDocument();
    expect(screen.getByText(/still has secrets/)).toBeInTheDocument();
    expect(screen.getByTestId("user-row-laptop")).toBeInTheDocument();
  });

  it("create_user_sends_name", async () => {
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/users" && call.init?.method === "POST") {
        return jsonResponse({ name: "phone", created_ms: 2 }, 201);
      }
      return listRoute()(call);
    });
    render(<UsersPanel />);
    await flush();

    fireEvent.click(screen.getByRole("button", { name: "Create user" }));
    const dialog = screen.getByTestId("create-user-dialog");
    fireEvent.change(within(dialog).getByLabelText("Name"), { target: { value: "phone" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Create" }));
    await flush();

    const post = calls.find((c) => c.url === "/v1/ui/users" && c.init?.method === "POST");
    expect(post).toBeDefined();
    expect(JSON.parse(String(post?.init?.body))).toEqual({ name: "phone" });
    expect(new Headers(post?.init?.headers).get("X-Nodar-UI")).toBe("1");
    // Success: dialog closed, list reloaded (second GET).
    expect(screen.queryByTestId("create-user-dialog")).toBeNull();
    expect(
      calls.filter((c) => c.url === "/v1/ui/users" && (c.init?.method ?? "GET") === "GET"),
    ).toHaveLength(2);
  });

  it("shows_secrets_without_a_user_account", async () => {
    // Ruling 3 (task 6): an ownerless secret lands under the implicit
    // account "default" — it is NOT a registry user, but the UI must
    // still show and manage it (never hidden).
    stubFetch(
      listRoute({ users: [], secrets: [{ ...SECRET, owner: "default", label: "" }] }),
    );
    render(<UsersPanel />);
    await flush();

    expect(screen.getByTestId("secret-row-AKIAEXAMPLE")).toBeInTheDocument();
    expect(screen.getByText("default")).toBeInTheDocument();
    expect(screen.getByText(/without a user account/i)).toBeInTheDocument();
  });
});
