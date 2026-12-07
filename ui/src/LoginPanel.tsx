import { useState } from "react";
import type { FormEvent } from "react";
import { CButton, CCard, CCardBody, CFormInput, CFormLabel } from "@coreui/react";
import { uiFetch } from "./ui-api";

/**
 * Login-Gate (Plan 4, Task 7; Vertrag Task-3): POST /v1/ui/login `{"token"}` —
 * Erfolg setzt das Session-Cookie (HttpOnly, SameSite=Strict, kein Body-Inhalt
 * noetig: nur Status 200 zaehlt). 401 meldet `{"error","code":"unauthorized"}`
 * — generisch, keine Enumeration; der Server-Text ist bereits Menschentext und
 * wird 1:1 gezeigt.
 */
export function LoginPanel({ onLoggedIn }: { onLoggedIn: () => void }) {
  const [token, setToken] = useState("");
  const [error, setError] = useState<string | null>(null);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    try {
      await uiFetch("/v1/ui/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ token }),
      });
      onLoggedIn();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div className="container py-5" style={{ maxWidth: 480 }}>
      <CCard>
        <CCardBody>
          <h1 className="h4 mb-3">Nodaric-Anmeldung</h1>
          <form onSubmit={submit}>
            <div className="mb-3">
              <CFormLabel htmlFor="ui-login-token">Admin-Token</CFormLabel>
              <CFormInput
                id="ui-login-token"
                type="password"
                autoComplete="current-password"
                value={token}
                onChange={(e) => setToken(e.target.value)}
                required
              />
            </div>
            {error && (
              <p className="text-danger" data-testid="login-error">
                {error}
              </p>
            )}
            <CButton type="submit" color="primary">
              Anmelden
            </CButton>
          </form>
        </CCardBody>
      </CCard>
    </div>
  );
}
