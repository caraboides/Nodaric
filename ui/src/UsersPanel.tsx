import { useCallback, useEffect, useState } from "react";
import type { FormEvent } from "react";
import { UiError, uiFetch, uiJson } from "./ui-api";
import type { UiSecret, UiUser, UiUserList } from "./types";
import { timeAgo } from "./time";
import {
  IconAlertTriangle,
  IconBan,
  IconCopy,
  IconDownload,
  IconPlus,
  IconTrash,
  IconUsersGroup,
} from "@tabler/icons-react";

/**
 * Users page (user management Task 7; Task-6 contract): the users and
 * their secrets behind the login gate (ui-api 401 flips to the LoginPanel,
 * like the buckets).
 *
 * Secrets never leak: the list shows the constant mask only; the plaintext
 * appears ONCE after a secret create — in the one-time card below, with a
 * download (blob) and a copy button. Revoked secrets stay visible and get
 * a distinct badge. Deleting a user with secrets is blocked by the server
 * (409 has_secrets) — the panel shows the reason, never a silent cascade.
 *
 * House pattern: one container with fetch + inline dialogs (no portals).
 */

/** The secret rows of one owner (or the ownerless "default" account). */
function SecretsTable({
  secrets,
  showOwner = false,
  onRevoke,
  onDelete,
}: {
  secrets: UiSecret[];
  showOwner?: boolean;
  onRevoke: (secret: UiSecret) => void;
  onDelete: (secret: UiSecret) => void;
}) {
  return (
    <table className="table table-striped">
      <thead>
        <tr>
          <th>Access key</th>
          {showOwner && <th>Owner</th>}
          <th>Secret</th>
          <th>Status</th>
          <th>Created</th>
          <th>Label</th>
          <th>Actions</th>
        </tr>
      </thead>
      <tbody>
        {secrets.map((s) => (
          <tr
            key={s.access_key}
            data-testid={`secret-row-${s.access_key}`}
            // Revoked secrets stay visible — but visually distinct.
            className={s.status === "revoked" ? "text-secondary" : undefined}
          >
            <td>{s.access_key}</td>
            {showOwner && <td>{s.owner}</td>}
            <td>{s.secret_masked}</td>
            <td>
              <span className={`badge bg-${s.status === "active" ? "success-lt" : "secondary-lt"}`}>
                {s.status === "active" ? "Active" : "Revoked"}
              </span>
            </td>
            <td title={new Date(s.created_ms).toISOString()}>{timeAgo(s.created_ms)}</td>
            <td>{s.label}</td>
            <td>
              {s.status === "active" && (
                <button
                  type="button"
                  className="btn btn-outline-warning btn-sm d-inline-flex align-items-center gap-1"
                  onClick={() => onRevoke(s)}
                >
                  <IconBan aria-hidden="true" size={16} /> Revoke
                </button>
              )}
              <button
                type="button"
                className="btn btn-outline-danger btn-sm ms-1 d-inline-flex align-items-center gap-1"
                onClick={() => onDelete(s)}
              >
                <IconTrash aria-hidden="true" size={16} /> Delete
              </button>
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** Create-user dialog: POST /v1/ui/users {"name"}. */
function CreateUserDialog({
  onClose,
  onSubmit,
  error,
}: {
  onClose: () => void;
  onSubmit: (name: string) => Promise<void>;
  error: string | null;
}) {
  const [name, setName] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(name);
  };

  return (
    <div className="card mt-4" data-testid="create-user-dialog">
      <div className="card-body">
        <h3 className="h5">Create user</h3>
        <form onSubmit={submit}>
          <div className="mb-2">
            <label className="form-label" htmlFor="user-name">
              Name
            </label>
            <input
              id="user-name"
              className="form-control"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <button
            type="submit"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
          >
            <IconPlus aria-hidden="true" size={16} /> Create
          </button>
          <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={onClose}>
            Cancel
          </button>
        </form>
      </div>
    </div>
  );
}

/** Create-secret dialog for ONE user context: POST /v1/ui/users/secrets
 *  {"owner": <user>, "label"?}. The owner IS the context (the user row the
 *  button lives in) — there is no owner field; only the label is optional.
 *  Ownerless secrets ("default") are created via CLI/API, never here. */
function CreateSecretDialog({
  user,
  onClose,
  onSubmit,
  error,
}: {
  user: string;
  onClose: () => void;
  onSubmit: (label: string) => Promise<void>;
  error: string | null;
}) {
  const [label, setLabel] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(label);
  };

  return (
    <div className="card mt-4" data-testid="create-secret-dialog">
      <div className="card-body">
        <h3 className="h5">Create secret for «{user}»</h3>
        <form onSubmit={submit}>
          <div className="mb-2">
            <label className="form-label" htmlFor="secret-label">
              Label
            </label>
            <input
              id="secret-label"
              className="form-control"
              value={label}
              onChange={(e) => setLabel(e.target.value)}
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <button
            type="submit"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
          >
            <IconPlus aria-hidden="true" size={16} /> Create
          </button>
          <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={onClose}>
            Cancel
          </button>
        </form>
      </div>
    </div>
  );
}

type UserDialog =
  | { kind: "create-user" }
  | { kind: "create-secret"; user: string }
  | { kind: "delete-user"; user: UiUser }
  | { kind: "revoke-secret"; secret: UiSecret }
  | { kind: "delete-secret"; secret: UiSecret }
  | null;

export function UsersPanel() {
  const [data, setData] = useState<UiUserList | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [dialog, setDialog] = useState<UserDialog>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  // The one-time plaintext: it lives ONLY here — from the create answer
  // until the user closes the card. The list never carries it.
  const [once, setOnce] = useState<{ access_key: string; secret: string } | null>(null);

  const load = useCallback(async () => {
    try {
      setData(await uiJson<UiUserList>("/v1/ui/users"));
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }, []);

  useEffect(() => {
    load();
  }, [load]);

  const closeDialog = () => {
    setDialog(null);
    setDialogError(null);
  };

  /** Dialog action: success closes the dialog + reloads the list;
   *  error stays visible in the dialog (user corrects and repeats). */
  const runDialogAction = async (action: () => Promise<void>) => {
    setDialogError(null);
    try {
      await action();
      closeDialog();
      await load();
    } catch (e) {
      setDialogError(e instanceof Error ? e.message : String(e));
    }
  };

  const createUser = (name: string) =>
    runDialogAction(async () => {
      await uiFetch("/v1/ui/users", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name }),
      });
    });

  /** Create secret for one user: the owner is the context user (always sent).
   *  On success the plaintext lands in the one-time card (shown ONCE) and
   *  the dialog closes + the list reloads. */
  const createSecret = async (user: string, label: string) => {
    setDialogError(null);
    try {
      const body: { owner: string; label?: string } = { owner: user };
      if (label !== "") body.label = label;
      const created = await uiJson<{ access_key: string; secret: string }>("/v1/ui/users/secrets", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      setDialog(null);
      setDialogError(null);
      setOnce(created);
      await load();
    } catch (e) {
      setDialogError(e instanceof Error ? e.message : String(e));
    }
  };

  /** Revoking is TERMINAL (no un-revoke) — the dialog confirms first;
   *  runDialogAction closes + reloads on success, errors stay in the dialog. */
  const revokeSecret = (accessKey: string) =>
    runDialogAction(async () => {
      await uiFetch(`/v1/ui/users/secrets/${encodeURIComponent(accessKey)}/revoke`, {
        method: "POST",
      });
    });

  const deleteSecret = (accessKey: string) =>
    runDialogAction(async () => {
      await uiFetch(`/v1/ui/users/secrets/${encodeURIComponent(accessKey)}`, { method: "DELETE" });
    });

  const deleteUser = (user: UiUser) =>
    runDialogAction(async () => {
      try {
        await uiFetch(`/v1/ui/users/${encodeURIComponent(user.name)}`, { method: "DELETE" });
      } catch (e) {
        // 409 has_secrets: the server blocks while ANY secret (revoked
        // included) owns this user. Say it plainly — never a silent cascade.
        if (e instanceof UiError && e.code === "has_secrets") {
          throw new Error(
            `User «${user.name}» still has secrets. Revoke or delete the secrets first — nothing was deleted.`,
          );
        }
        throw e;
      }
    });

  /** Download the one-time plaintext as a small credentials file — the
   *  FileBrowser blob-download mechanism (object URL + anchor click). */
  const downloadOnce = () => {
    if (!once) return;
    const blob = new Blob([`access_key: ${once.access_key}\nsecret: ${once.secret}\n`], {
      type: "text/plain",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${once.access_key}.txt`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const copyOnce = () => {
    if (once) void navigator.clipboard?.writeText(once.secret);
  };

  // Secrets without a registry user (e.g. the implicit "default" account):
  // never hidden — they get their own card below the users.
  const orphans = data
    ? data.secrets.filter((s) => !data.users.some((u) => u.name === s.owner))
    : [];

  return (
    <div className="card">
      <div className="card-body">
        <div className="mb-3 d-flex flex-wrap gap-2">
          <button
            type="button"
            className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
            onClick={() => setDialog({ kind: "create-user" })}
          >
            <IconPlus aria-hidden="true" size={16} /> Create user
          </button>
        </div>
        {error && <p className="text-danger">Users unreachable: {error}</p>}
        {data === null && !error && <p className="text-secondary">Loading users…</p>}
        {data !== null && data.users.length === 0 && !error && (
          <div data-testid="users-empty" className="text-secondary py-3 d-flex align-items-center gap-2">
            <IconUsersGroup aria-hidden="true" size={32} />
            <p className="mb-0">No users yet — «Create user» adds the first one.</p>
          </div>
        )}

        {data?.users.map((u) => (
          <div key={u.name} className="card mb-3" data-testid={`user-row-${u.name}`}>
            <div className="card-body">
              <div className="d-flex flex-wrap align-items-center gap-2 mb-2">
                <strong>{u.name}</strong>
                <span
                  className="text-secondary"
                  title={new Date(u.created_ms).toISOString()}
                >
                  created {timeAgo(u.created_ms)}
                </span>
                <button
                  type="button"
                  className="btn btn-outline-primary btn-sm ms-auto d-inline-flex align-items-center gap-1"
                  onClick={() => setDialog({ kind: "create-secret", user: u.name })}
                >
                  <IconPlus aria-hidden="true" size={16} /> Create secret
                </button>
                <button
                  type="button"
                  className="btn btn-outline-danger btn-sm d-inline-flex align-items-center gap-1"
                  onClick={() => setDialog({ kind: "delete-user", user: u })}
                >
                  <IconTrash aria-hidden="true" size={16} /> Delete user
                </button>
              </div>
              {data.secrets.filter((s) => s.owner === u.name).length === 0 ? (
                <p className="text-secondary">No secrets</p>
              ) : (
                <SecretsTable
                  secrets={data.secrets.filter((s) => s.owner === u.name)}
                  onRevoke={(s) => setDialog({ kind: "revoke-secret", secret: s })}
                  onDelete={(s) => setDialog({ kind: "delete-secret", secret: s })}
                />
              )}
            </div>
          </div>
        ))}

        {orphans.length > 0 && (
          <div className="card mb-3" data-testid="other-secrets">
            <div className="card-body">
              <p className="mb-2">
                Secrets without a user account <span className="text-secondary">(the implicit
                &quot;default&quot; account or an unknown owner)</span>
              </p>
              <SecretsTable
                secrets={orphans}
                showOwner
                onRevoke={(s) => setDialog({ kind: "revoke-secret", secret: s })}
                onDelete={(s) => setDialog({ kind: "delete-secret", secret: s })}
              />
            </div>
          </div>
        )}

        {/* The one-time secret: the ONLY place the plaintext is shown. */}
        {once && (
          <div className="card mt-4 border-warning" data-testid="secret-once">
            <div className="card-body">
              <h3 className="h5">New secret — shown one time only</h3>
              <div className="alert alert-warning d-flex align-items-start gap-2" role="alert">
                <IconAlertTriangle aria-hidden="true" size={18} className="flex-shrink-0" />
                <span>
                  Save it now: this is the only time the secret is shown. The list keeps the mask
                  only.
                </span>
              </div>
              <p>
                Access key: <code>{once.access_key}</code>
              </p>
              <p>
                Secret: <code>{once.secret}</code>
              </p>
              <button
                type="button"
                className="btn btn-primary btn-sm d-inline-flex align-items-center gap-1"
                onClick={downloadOnce}
              >
                <IconDownload aria-hidden="true" size={16} /> Download
              </button>
              <button
                type="button"
                className="btn btn-ghost btn-sm ms-2 d-inline-flex align-items-center gap-1"
                onClick={copyOnce}
              >
                <IconCopy aria-hidden="true" size={16} /> Copy secret
              </button>
              <button
                type="button"
                className="btn btn-ghost btn-sm ms-2"
                onClick={() => setOnce(null)}
              >
                Close
              </button>
            </div>
          </div>
        )}

        {dialog?.kind === "create-user" && (
          <CreateUserDialog onClose={closeDialog} onSubmit={createUser} error={dialogError} />
        )}
        {dialog?.kind === "create-secret" && (
          <CreateSecretDialog
            user={dialog.user}
            onClose={closeDialog}
            onSubmit={(label) => createSecret(dialog.user, label)}
            error={dialogError}
          />
        )}
        {dialog?.kind === "delete-user" && (
          <div className="card mt-4" data-testid="delete-user-dialog">
            <div className="card-body">
              <p className="d-flex align-items-start gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
                <span>
                  Delete user «{dialog.user.name}»? Only users without secrets can be deleted — a
                  user with secrets (revoked included) is blocked and stays.
                </span>
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-danger btn-sm d-inline-flex align-items-center gap-1"
                onClick={() => deleteUser(dialog.user)}
              >
                <IconTrash aria-hidden="true" size={16} /> Delete permanently
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                Cancel
              </button>
            </div>
          </div>
        )}
        {dialog?.kind === "delete-secret" && (
          <div className="card mt-3" data-testid="delete-secret-dialog">
            <div className="card-body">
              <p className="d-flex align-items-start gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning flex-shrink-0" />
                <span>
                  Delete secret «{dialog.secret.access_key}»? It stops working at once and cannot be
                  restored.
                </span>
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-danger btn-sm d-inline-flex align-items-center gap-1"
                onClick={() => deleteSecret(dialog.secret.access_key)}
              >
                <IconTrash aria-hidden="true" size={16} /> Delete permanently
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                Cancel
              </button>
            </div>
          </div>
        )}
        {dialog?.kind === "revoke-secret" && (
          <div className="card mt-4" data-testid="revoke-secret-dialog">
            <div className="card-body">
              <h3 className="h5 d-flex align-items-center gap-2">
                <IconAlertTriangle aria-hidden="true" size={18} className="text-warning" /> Revoke
                secret
              </h3>
              <p>
                Revoke secret «{dialog.secret.access_key}»? It stops working at once and cannot be
                restored.
              </p>
              {dialogError && <p className="text-danger">{dialogError}</p>}
              <button
                type="button"
                className="btn btn-warning btn-sm d-inline-flex align-items-center gap-1"
                onClick={() => revokeSecret(dialog.secret.access_key)}
              >
                <IconBan aria-hidden="true" size={16} /> Revoke permanently
              </button>
              <button type="button" className="btn btn-ghost btn-sm ms-2" onClick={closeDialog}>
                Cancel
              </button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
