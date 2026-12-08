/**
 * UI fetch helper (Plan 4, Task 7): the only access to the /v1/ui/* routes.
 *
 * Contract fixed points (Task-3 report):
 * - `credentials: "include"` — the session cookie `nodaric_ui_session` travels
 *   with it (HttpOnly; the browser carries it anyway, the helper makes sure).
 * - Writes (everything except GET/HEAD) carry `X-Nodar-UI: 1` — without the header
 *   the middleware rejects with 400 `csrf_guard` before the handler runs.
 * - 401 (`unauthorized`) fires the registered handler — the app flips
 *   to the LoginPanel (house pattern: no state kit, one callback).
 *
 * Error shape of the UI (Task-3/4/6): `{"error": <human text>, "code": <stable
 * code>}` — non-ok answers throw `UiError` with parsed body.
 */

export interface UiErrorBody {
  error: string;
  code: string;
}

/** Non-ok answer of a UI route: HTTP status, stable code, human text. */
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
 * Registers the 401 handler (App: flip to LoginPanel); `null` unsubscribes.
 * Deliberately a single callback instead of an event bus — only the app listens.
 */
export function setUnauthorizedHandler(handler: (() => void) | null): void {
  unauthorizedHandler = handler;
}

/**
 * Fetch against the UI routes: session cookie + CSRF header on writes +
 * 401 event. Non-ok throws `UiError` (the body `{"error","code"}` is swallowed
 * and parsed here — callers do not need it otherwise).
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
      // empty or non-JSON body — the status stays the honest source
    }
    throw new UiError(res.status, body?.error ?? `HTTP ${res.status}`, body?.code ?? null);
  }
  return res;
}

/** Convenience for answers with payload (200/201/202): uiFetch + JSON body. */
export async function uiJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await uiFetch(path, init);
  return (await res.json()) as T;
}

/**
 * Upload with progress events (Plan 4, Task 8): PUT with stream body
 * (File/Blob — XHR streams the body, no buffering in the JS heap; the server
 * pipeline fragments internally, Task-5 contract). fetch cannot report upload
 * progress, so this path lives next to uiFetch — with
 * identical contract: session cookie (`withCredentials`), `X-Nodar-UI: 1`
 * (write/CSRF), 401 fires the registered handler, non-ok throws
 * `UiError` (same error shape). The body goes unchanged to `xhr.send`
 * (stream, not buffer).
 */
export function uiUpload<T = void>(
  path: string,
  // XMLHttpRequestBodyInit (Blob/File/Buffer) — XHR knows no
  // ReadableStream body; the blob stream goes unchanged to xhr.send.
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
          resolve(undefined as unknown as T); // 204/empty body
        }
      } else {
        let parsed: UiErrorBody | null = null;
        try {
          parsed = JSON.parse(xhr.responseText) as UiErrorBody;
        } catch {
          // empty or non-JSON body — the status stays the honest source
        }
        reject(new UiError(xhr.status, parsed?.error ?? `HTTP ${xhr.status}`, parsed?.code ?? null));
      }
    };
    xhr.onerror = () => reject(new Error("upload failed (network error)"));
    xhr.send(body);
  });
}
