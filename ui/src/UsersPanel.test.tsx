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
    vi.useRealTimers();
  });

  it("list_renders_users_and_masked_secrets", async () => {
    // "created" renders relative (timeAgo) — fix the clock BEFORE the render
    // (Date only; the flush() setTimeout stays real) so it is deterministic.
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(USER.created_ms + 5 * 86_400_000);

    stubFetch(listRoute());
    render(<UsersPanel />);
    await flush();

    const userRow = screen.getByTestId("user-row-laptop");
    expect(within(userRow).getByText("laptop")).toBeInTheDocument();
    expect(within(userRow).getByText("created 5 d ago")).toBeInTheDocument();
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
    // Design pass (package A): action buttons carry a decorative icon.
    expect(
      screen.getByRole("button", { name: "Create user" }).querySelector("svg[aria-hidden='true']"),
    ).not.toBeNull();
    // Secret creation lives in the user context: the button sits in the user
    // row (next to "Delete user") — there is no panel-level create-secret.
    expect(within(userRow).getByRole("button", { name: "Create secret" })).toBeInTheDocument();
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

    // Revoke is TERMINAL (no un-revoke) — it confirms first (design pass).
    const confirmDialog = screen.getByTestId("revoke-secret-dialog");
    fireEvent.click(within(confirmDialog).getByRole("button", { name: "Revoke permanently" }));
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
    expect(row).toHaveClass("text-secondary");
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

    // The button lives in the user row; the dialog is scoped to that user —
    // there is NO owner field anymore (the owner IS the context).
    fireEvent.click(
      within(screen.getByTestId("user-row-laptop")).getByRole("button", { name: "Create secret" }),
    );
    const dialog = screen.getByTestId("create-secret-dialog");
    expect(within(dialog).getByText(/for «laptop»/)).toBeInTheDocument();
    expect(within(dialog).queryByLabelText("Owner")).toBeNull();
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

  // User-context creation (operator request 2026-12-09): every user row
  // carries its own "Create secret" button; the dialog is scoped to that
  // user; the request always sends owner = that user. Exactly one button
  // per user — a panel-level global button would make the count higher.
  it("creates a secret in the clicked user's context", async () => {
    const calls = stubFetch((call) => {
      if (call.url === "/v1/ui/users/secrets" && call.init?.method === "POST") {
        return jsonResponse({ access_key: "AKIAPHONE", secret: "PLAINPHONESecretValue00000000001" });
      }
      return listRoute({
        users: [USER, { name: "phone", created_ms: 1796515200000 }],
        secrets: [],
      })(call);
    });
    render(<UsersPanel />);
    await flush();

    expect(screen.getAllByRole("button", { name: "Create secret" })).toHaveLength(2);
    fireEvent.click(
      within(screen.getByTestId("user-row-phone")).getByRole("button", { name: "Create secret" }),
    );
    const dialog = screen.getByTestId("create-secret-dialog");
    expect(within(dialog).getByText(/for «phone»/)).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole("button", { name: "Create" }));
    await flush();

    const post = calls.find((c) => c.url === "/v1/ui/users/secrets" && c.init?.method === "POST");
    expect(post).toBeDefined();
    expect(JSON.parse(String(post?.init?.body))).toEqual({ owner: "phone" });
    expect(new Headers(post?.init?.headers).get("X-Nodar-UI")).toBe("1");
  });

  // Migration-completeness pins (task 4, ruling P2/R-T2a): the panel chrome
  // is NEW under Tabler markup — genuine RED before conversion. The semantic
  // .table rows are byte-identical CoreUI→Tabler and cannot go red (DOM probe
  // documented in the task-4 report); they stay as permanent completeness
  // pins.
  it("wraps the panel in Tabler card chrome with a .table secrets list", async () => {
    stubFetch(listRoute());
    render(<UsersPanel />);
    await flush();

    expect(
      screen.getByRole("button", { name: "Create user" }).closest(".card > .card-body"),
    ).not.toBeNull();
    expect(
      document.querySelector(
        "table.table.table-striped tbody tr[data-testid='secret-row-AKIAEXAMPLE']",
      ),
    ).not.toBeNull();
  });

  // Invariant pin (Review Focus 3): Active/Revoked badges carry distinct
  // Tabler styling hooks. The badge classes themselves are byte-identical
  // CoreUI→Tabler (CBadge emits badge bg-*), but the muted Revoked row class
  // is a migration change (CoreUI muted-emphasis class → text-secondary) —
  // genuine RED before conversion.
  it("renders Active and Revoked badges with distinct Tabler styling hooks", async () => {
    stubFetch(
      listRoute({
        users: [USER, { name: "phone", created_ms: 1796515200000 }],
        secrets: [
          SECRET,
          { ...SECRET, access_key: "AKIAREVOKED", owner: "phone", status: "revoked", label: "old" },
        ],
      }),
    );
    render(<UsersPanel />);
    await flush();

    expect(within(screen.getByTestId("secret-row-AKIAEXAMPLE")).getByText("Active")).toHaveClass(
      "badge",
      "bg-success-lt",
    );
    const revokedRow = screen.getByTestId("secret-row-AKIAREVOKED");
    expect(within(revokedRow).getByText("Revoked")).toHaveClass("badge", "bg-secondary-lt");
    expect(revokedRow).toHaveClass("text-secondary");
  });

  // Invariant pin (Review Focus 2): the one-time plaintext card stays a
  // Tabler .card with native .btn Download/Copy affordances, and the
  // plaintext shows EXACTLY once. Byte-identical CoreUI→Tabler (CCard/CButton
  // emit exactly these classes) — permanent completeness pin.
  it("shows the one-time plaintext in a Tabler card with btn Download/Copy", async () => {
    const PLAIN = "wJalrXUtnFEMIPLAINtextSECRETvalue0000000002";
    stubFetch((call) => {
      if (call.url === "/v1/ui/users/secrets" && call.init?.method === "POST") {
        return jsonResponse({ access_key: "AKIANEW2", secret: PLAIN });
      }
      return listRoute()(call);
    });
    render(<UsersPanel />);
    await flush();

    fireEvent.click(
      within(screen.getByTestId("user-row-laptop")).getByRole("button", { name: "Create secret" }),
    );
    expect(screen.getByTestId("create-secret-dialog")).toHaveClass("card");
    fireEvent.click(
      within(screen.getByTestId("create-secret-dialog")).getByRole("button", { name: "Create" }),
    );
    await flush();

    const once = screen.getByTestId("secret-once");
    expect(once).toHaveClass("card");
    expect(once.querySelector(".card-body")).not.toBeNull();
    expect(screen.queryAllByText(PLAIN)).toHaveLength(1);
    expect(within(once).getByRole("button", { name: "Download" })).toHaveClass("btn");
    expect(within(once).getByRole("button", { name: "Copy secret" })).toHaveClass("btn");
  });

  // Invariant pin (Review Focus 3): the 409 has_secrets reason renders
  // INSIDE the dialog card (visible, never a silent failure). Byte-identical
  // CoreUI→Tabler (CCard emits .card/.card-body) — permanent completeness
  // pin.
  it("surfaces the blocked-delete reason inside the dialog card", async () => {
    stubFetch((call) => {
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
    fireEvent.click(
      within(screen.getByTestId("delete-user-dialog")).getByRole("button", {
        name: "Delete permanently",
      }),
    );
    await flush();

    const dialog = screen.getByTestId("delete-user-dialog");
    expect(dialog).toHaveClass("card");
    expect(dialog.querySelector(".card-body")).not.toBeNull();
    expect(within(dialog).getByText(/still has secrets/)).toBeInTheDocument();
  });

  // Design pass: revoke is TERMINAL (no un-revoke) — it confirms first, and
  // cancel leaves the secret untouched.
  it("canceling the revoke dialog leaves the secret active", async () => {
    const calls = stubFetch(listRoute());
    render(<UsersPanel />);
    await flush();

    fireEvent.click(
      within(screen.getByTestId("secret-row-AKIAEXAMPLE")).getByRole("button", { name: "Revoke" }),
    );
    await flush();
    expect(screen.getByTestId("revoke-secret-dialog")).toBeInTheDocument();
    fireEvent.click(
      within(screen.getByTestId("revoke-secret-dialog")).getByRole("button", { name: "Cancel" }),
    );
    await flush();

    expect(calls.some((c) => c.url.includes("/revoke"))).toBe(false);
    expect(
      within(screen.getByTestId("secret-row-AKIAEXAMPLE")).getByText("Active"),
    ).toBeInTheDocument();
  });

  // Design pass (ux-design: empty states carry a call to action): the empty
  // state points at the toolbar primary — guidance, never a duplicate button
  // (ui-design: one primary CTA per viewport).
  it("points at the create action when no users exist", async () => {
    stubFetch(listRoute({ users: [], secrets: [] }));
    render(<UsersPanel />);
    await flush();

    expect(screen.getByText(/No users yet/)).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: "Create user" })).toHaveLength(1);
  });
});
