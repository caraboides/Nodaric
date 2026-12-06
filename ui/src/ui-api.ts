/**
 * UI-Fetch-Helper (Plan 4, Task 7): der einzige Zugang zu den /v1/ui/*-Routen.
 *
 * Vertrags-Fixpunkte (Task-3-Report):
 * - `credentials: "include"` — das Session-Cookie `nodaric_ui_session` reist
 *   mit (HttpOnly; der Browser fuehrt es ohnehin, der Helper stellt es sicher).
 * - Writes (alles ausser GET/HEAD) tragen `X-Nodar-UI: 1` — ohne den Header
 *   lehnt die Middleware mit 400 `csrf_guard` ab, bevor der Handler läuft.
 * - 401 (`unauthorized`) feuert den registrierten Handler — die App flippt
 *   damit aufs LoginPanel (House-Muster: kein State-Kit, ein Callback).
 *
 * Fehlerform der UI (Task-3/4/6): `{"error": <Menschentext>, "code": <stabiler
 * Code>}` — nicht-ok-Antworten werfen `UiError` mit geparstem Body.
 */

export interface UiErrorBody {
  error: string;
  code: string;
}

/** Nicht-ok-Antwort einer UI-Route: HTTP-Status, stabiler Code, Menschatext. */
export class UiError extends Error {
  readonly status: number;
  readonly code: string | null;

  constructor(status: number, message: string, code: string | null) {
    super(message);
    this.name = "UiError";
    this.status = status;
    this.code = code;
  }
}

let unauthorizedHandler: (() => void) | null = null;

/**
 * Registriert den 401-Handler (App: Flip aufs LoginPanel); `null` meldet ab.
 * Bewusst ein einzelner Callback statt Event-Bus — nur die App lauscht.
 */
export function setUnauthorizedHandler(handler: (() => void) | null): void {
  unauthorizedHandler = handler;
}

/**
 * Fetch gegen die UI-Routen: Session-Cookie + CSRF-Header auf Writes +
 * 401-Event. Nicht-ok wirft `UiError` (der Body `{"error","code"}` wird hier
 * geschluckt und geparst — Aufrufer brauchen ihn sonst nicht).
 */
export async function uiFetch(path: string, init: RequestInit = {}): Promise<Response> {
  const method = (init.method ?? "GET").toUpperCase();
  const headers = new Headers(init.headers);
  if (method !== "GET" && method !== "HEAD") {
    headers.set("X-Nodar-UI", "1");
  }
  const res = await fetch(path, { ...init, credentials: "include", headers });
  if (res.status === 401) {
    unauthorizedHandler?.();
  }
  if (!res.ok) {
    let body: UiErrorBody | null = null;
    try {
      body = (await res.json()) as UiErrorBody;
    } catch {
      // leerer oder nicht-JSON-Body — der Status bleibt die ehrliche Quelle
    }
    throw new UiError(res.status, body?.error ?? `HTTP ${res.status}`, body?.code ?? null);
  }
  return res;
}

/** Komfort fuer Antworten mit Payload (200/201/202): uiFetch + JSON-Body. */
export async function uiJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await uiFetch(path, init);
  return (await res.json()) as T;
}
