import { useState } from "react";
import type { FormEvent } from "react";
import { uiFetch } from "./ui-api";

/**
 * login gate (plan 4, task 7; contract task-3): POST /v1/ui/login `{"token"}` —
 * Success sets the session cookie (HttpOnly, SameSite=Strict, no body content
 * needed: only status 200 counts). 401 reports `{"error","code":"unauthorized"}`
 * — generic, no enumeration; the server text is already human text and
 * is shown 1:1.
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
    <div className="page page-center">
      <div className="container container-tight py-4">
        <div className="card card-md">
          <div className="card-body">
            <h1 className="h2 text-center mb-4">Nodaric sign-in</h1>
            <form onSubmit={submit}>
              <div className="mb-3">
                <label className="form-label" htmlFor="ui-login-token">
                  Admin token
                </label>
                <input
                  id="ui-login-token"
                  type="password"
                  className="form-control"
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
              <div className="form-footer">
                <button type="submit" className="btn btn-primary w-100">
                  Sign in
                </button>
              </div>
            </form>
          </div>
        </div>
      </div>
    </div>
  );
}
