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

/**
 * Upload mit Fortschritts-Events (Plan 4, Task 8): PUT mit Stream-Body
 * (File/Blob — XHR streamt den Body, kein Puffern im JS-Heap; die Server-
 * Pipeline fragmentiert intern, Task-5-Vertrag). fetch kann Upload-
 * fortschritt nicht melden, darum lebt dieser Pfad neben uiFetch — mit
 * identischem Vertrag: Session-Cookie (`withCredentials`), `X-Nodar-UI: 1`
 * (Write/CSRF), 401 feuert den registrierten Handler, nicht-ok wirft
 * `UiError` (gleiche Fehlerform). Der Body geht unveraendert an `xhr.send`
 * (Stream, nicht Buffer).
 */
export function uiUpload<T = void>(
  path: string,
  // XMLHttpRequestBodyInit (Blob/File/Buffer) — XHR kennt keinen
  // ReadableStream-Body; der Blob-Stream geht unveraendert an xhr.send.
  body: XMLHttpRequestBodyInit,
  onProgress?: (loaded: number, total: number) => void,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("PUT", path);
    xhr.withCredentials = true;
    xhr.setRequestHeader("X-Nodar-UI", "1");
    if (onProgress) {
      xhr.upload.onprogress = (event) => {
        if (event.lengthComputable) onProgress(event.loaded, event.total);
      };
    }
    xhr.onload = () => {
      if (xhr.status === 401) {
        unauthorizedHandler?.();
      }
      if (xhr.status >= 200 && xhr.status < 300) {
        try {
          resolve(JSON.parse(xhr.responseText) as T);
        } catch {
          resolve(undefined as unknown as T); // 204/leerer Body
        }
      } else {
        let parsed: UiErrorBody | null = null;
        try {
          parsed = JSON.parse(xhr.responseText) as UiErrorBody;
        } catch {
          // leerer oder nicht-JSON-Body — der Status bleibt die ehrliche Quelle
        }
        reject(new UiError(xhr.status, parsed?.error ?? `HTTP ${xhr.status}`, parsed?.code ?? null));
      }
    };
    xhr.onerror = () => reject(new Error("Upload fehlgeschlagen (Netzwerkfehler)"));
    xhr.send(body);
  });
}
