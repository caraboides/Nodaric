import { useCallback, useEffect, useState } from "react";
import type { FormEvent } from "react";
import {
  CBadge,
  CButton,
  CCard,
  CCardBody,
  CFormInput,
  CFormLabel,
  CTable,
  CTableBody,
  CTableDataCell,
  CTableHead,
  CTableHeaderCell,
  CTableRow,
} from "@coreui/react";
import { UiError, uiFetch, uiJson } from "./ui-api";
import type { UiSecret, UiUser, UiUserList } from "./types";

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
  onRevoke: (accessKey: string) => void;
  onDelete: (secret: UiSecret) => void;
}) {
  return (
    <CTable striped>
      <CTableHead>
        <CTableRow>
          <CTableHeaderCell>Access key</CTableHeaderCell>
          {showOwner && <CTableHeaderCell>Owner</CTableHeaderCell>}
          <CTableHeaderCell>Secret</CTableHeaderCell>
          <CTableHeaderCell>Status</CTableHeaderCell>
          <CTableHeaderCell>Created</CTableHeaderCell>
          <CTableHeaderCell>Label</CTableHeaderCell>
          <CTableHeaderCell>Actions</CTableHeaderCell>
        </CTableRow>
      </CTableHead>
      <CTableBody>
        {secrets.map((s) => (
          <CTableRow
            key={s.access_key}
            data-testid={`secret-row-${s.access_key}`}
            // Revoked secrets stay visible — but visually distinct.
            className={s.status === "revoked" ? "text-medium-emphasis" : undefined}
          >
            <CTableDataCell>{s.access_key}</CTableDataCell>
            {showOwner && <CTableDataCell>{s.owner}</CTableDataCell>}
            <CTableDataCell>{s.secret_masked}</CTableDataCell>
            <CTableDataCell>
              <CBadge color={s.status === "active" ? "success" : "secondary"}>
                {s.status === "active" ? "Active" : "Revoked"}
              </CBadge>
            </CTableDataCell>
            <CTableDataCell>{new Date(s.created_ms).toISOString()}</CTableDataCell>
            <CTableDataCell>{s.label}</CTableDataCell>
            <CTableDataCell>
              {s.status === "active" && (
                <CButton color="warning" size="sm" onClick={() => onRevoke(s.access_key)}>
                  Revoke
                </CButton>
              )}
              <CButton
                color="danger"
                size="sm"
                className="ms-1"
                onClick={() => onDelete(s)}
              >
                Delete
              </CButton>
            </CTableDataCell>
          </CTableRow>
        ))}
      </CTableBody>
    </CTable>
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
    <CCard className="mt-3" data-testid="create-user-dialog">
      <CCardBody>
        <h2 className="h5">Create user</h2>
        <form onSubmit={submit}>
          <div className="mb-2">
            <CFormLabel htmlFor="user-name">Name</CFormLabel>
            <CFormInput
              id="user-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <CButton type="submit" color="primary" size="sm">
            Create
          </CButton>
          <CButton type="button" color="secondary" size="sm" className="ms-2" onClick={onClose}>
            Cancel
          </CButton>
        </form>
      </CCardBody>
    </CCard>
  );
}

/** Create-secret dialog: POST /v1/ui/users/secrets {"owner"?, "label"?}.
 *  Owner and label are both optional (an empty owner lands under the
 *  implicit account "default" — Task-6 Ruling 3). */
function CreateSecretDialog({
  onClose,
  onSubmit,
  error,
}: {
  onClose: () => void;
  onSubmit: (owner: string, label: string) => Promise<void>;
  error: string | null;
}) {
  const [owner, setOwner] = useState("");
  const [label, setLabel] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    void onSubmit(owner, label);
  };

  return (
    <CCard className="mt-3" data-testid="create-secret-dialog">
      <CCardBody>
        <h2 className="h5">Create secret</h2>
        <form onSubmit={submit}>
          <div className="mb-2">
            <CFormLabel htmlFor="secret-owner">Owner</CFormLabel>
            <CFormInput
              id="secret-owner"
              value={owner}
              onChange={(e) => setOwner(e.target.value)}
              placeholder="empty = the default account"
            />
          </div>
          <div className="mb-2">
            <CFormLabel htmlFor="secret-label">Label</CFormLabel>
            <CFormInput
              id="secret-label"
              value={label}
              onChange={(e) => setLabel(e.target.value)}
            />
          </div>
          {error && <p className="text-danger">{error}</p>}
          <CButton type="submit" color="primary" size="sm">
            Create
          </CButton>
          <CButton type="button" color="secondary" size="sm" className="ms-2" onClick={onClose}>
            Cancel
          </CButton>
        </form>
      </CCardBody>
    </CCard>
  );
}

type UserDialog =
  | { kind: "create-user" }
  | { kind: "create-secret" }
  | { kind: "delete-user"; user: UiUser }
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

  /** Create secret: on success the plaintext lands in the one-time card
   *  (shown ONCE) and the dialog closes + the list reloads. */
  const createSecret = async (owner: string, label: string) => {
    setDialogError(null);
    try {
      const body: { owner?: string; label?: string } = {};
      if (owner !== "") body.owner = owner;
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

  const revokeSecret = async (accessKey: string) => {
    try {
      await uiFetch(`/v1/ui/users/secrets/${encodeURIComponent(accessKey)}/revoke`, {
        method: "POST",
      });
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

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
    <div>
      <div className="mb-2 d-flex flex-wrap gap-2">
        <CButton color="primary" size="sm" onClick={() => setDialog({ kind: "create-user" })}>
          Create user
        </CButton>
        <CButton color="primary" size="sm" onClick={() => setDialog({ kind: "create-secret" })}>
          Create secret
        </CButton>
      </div>
      {error && <p className="text-danger">Users unreachable: {error}</p>}
      {data === null && !error && <p className="text-medium-emphasis">Loading users…</p>}
      {data !== null && data.users.length === 0 && !error && (
        <p className="text-medium-emphasis">No users</p>
      )}

      {data?.users.map((u) => (
        <CCard key={u.name} className="mb-2" data-testid={`user-row-${u.name}`}>
          <CCardBody>
            <div className="d-flex flex-wrap align-items-center gap-2 mb-2">
              <strong>{u.name}</strong>
              <span className="text-medium-emphasis">
                created {new Date(u.created_ms).toISOString()}
              </span>
              <CButton
                color="danger"
                size="sm"
                className="ms-auto"
                onClick={() => setDialog({ kind: "delete-user", user: u })}
              >
                Delete user
              </CButton>
            </div>
            {data.secrets.filter((s) => s.owner === u.name).length === 0 ? (
              <p className="text-medium-emphasis">No secrets</p>
            ) : (
              <SecretsTable
                secrets={data.secrets.filter((s) => s.owner === u.name)}
                onRevoke={revokeSecret}
                onDelete={(s) => setDialog({ kind: "delete-secret", secret: s })}
              />
            )}
          </CCardBody>
        </CCard>
      ))}

      {orphans.length > 0 && (
        <CCard className="mb-2" data-testid="other-secrets">
          <CCardBody>
            <p className="mb-2">
              Secrets without a user account <span className="text-medium-emphasis">(the implicit
              &quot;default&quot; account or an unknown owner)</span>
            </p>
            <SecretsTable
              secrets={orphans}
              showOwner
              onRevoke={revokeSecret}
              onDelete={(s) => setDialog({ kind: "delete-secret", secret: s })}
            />
          </CCardBody>
        </CCard>
      )}

      {/* The one-time secret: the ONLY place the plaintext is shown. */}
      {once && (
        <CCard className="mt-3 border-warning" data-testid="secret-once">
          <CCardBody>
            <h2 className="h5">New secret — shown one time only</h2>
            <p className="text-danger">
              Save it now: this is the only time the secret is shown. The list keeps the mask
              only.
            </p>
            <p>
              Access key: <code>{once.access_key}</code>
            </p>
            <p>
              Secret: <code>{once.secret}</code>
            </p>
            <CButton color="primary" size="sm" onClick={downloadOnce}>
              Download
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={copyOnce}>
              Copy secret
            </CButton>
            <CButton
              color="secondary"
              size="sm"
              className="ms-2"
              onClick={() => setOnce(null)}
            >
              Close
            </CButton>
          </CCardBody>
        </CCard>
      )}

      {dialog?.kind === "create-user" && (
        <CreateUserDialog onClose={closeDialog} onSubmit={createUser} error={dialogError} />
      )}
      {dialog?.kind === "create-secret" && (
        <CreateSecretDialog onClose={closeDialog} onSubmit={createSecret} error={dialogError} />
      )}
      {dialog?.kind === "delete-user" && (
        <CCard className="mt-3" data-testid="delete-user-dialog">
          <CCardBody>
            <p>
              Delete user «{dialog.user.name}»? Only users without secrets can be deleted — a
              user with secrets (revoked included) is blocked and stays.
            </p>
            {dialogError && <p className="text-danger">{dialogError}</p>}
            <CButton color="danger" size="sm" onClick={() => deleteUser(dialog.user)}>
              Delete permanently
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={closeDialog}>
              Cancel
            </CButton>
          </CCardBody>
        </CCard>
      )}
      {dialog?.kind === "delete-secret" && (
        <CCard className="mt-3" data-testid="delete-secret-dialog">
          <CCardBody>
            <p>
              Delete secret «{dialog.secret.access_key}»? It stops working at once and cannot be
              restored.
            </p>
            {dialogError && <p className="text-danger">{dialogError}</p>}
            <CButton color="danger" size="sm" onClick={() => deleteSecret(dialog.secret.access_key)}>
              Delete permanently
            </CButton>
            <CButton color="secondary" size="sm" className="ms-2" onClick={closeDialog}>
              Cancel
            </CButton>
          </CCardBody>
        </CCard>
      )}
    </div>
  );
}
