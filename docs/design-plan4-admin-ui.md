# Nodaric Plan 4: Admin-UI als Schreib-Fläche

- **Status:** Entwurf (Brainstorming mit Betreiber, 2026-12-06)
- **Umfang:** Ein Plan; Folge-Plan „Plan 5" trägt den alten Plan-3-Backlog (restic + 8 Wartepunkte, `docs/plan4-backlog.md` → wird bei Plan-5-Start umbenannt/übernommen)
- **Grundlage:** `docs/design.md` (Betriebs-Oberfläche, Amendement siehe unten), `docs/design-plan3-object-s3-rebuild.md`, gemergter Stand `main` = `2cdf654`

## Zweck

Der Betreiber verwaltet das Cluster bisher nur über CLI und S3-Clients. Plan 4 macht die bestehende
Admin-SPA (React/CoreUI auf dem UI-Listener) zur **Schreib-Fläche**:

1. Admin-Login per **Admin-Token** (Betreiber-Entscheid — kein SigV4 im Browser, kein eigenes Passwort-System).
2. **Bucket-Liste**, Buckets **anlegen**, **Faktor ändern**, **Owner ändern**, **löschen**.
3. **Ordner und Dateien eines Buckets öffnen** (Browser-Listing; Ordner = S3-Directory-Marker + Präfix-Sicht).
4. **Upload, Download, Delete** von Dateien — **kein Inhalts-Editing** (Betreiber-Entscheid).
5. **Ordner anlegen und löschen inkl. der darunterliegenden Keys** (rekursiv über das Präfix,
   Bestätigungsdialog mit Key-Anzahl — Betreiber-Entscheid).

Der `design.md`-Satz „Schreibende Aktionen bietet das Interface nicht" wird damit **explizit aufgehoben**
(Betreiber-Bestätigung 2026-12-06); Amendement im Plan-4-Committ.

## Ziele

1. Eine Auth-Fläche (Admin-Token) für alle UI-Schreibaktionen; Login-Session mit Timeout.
2. Komplette Wiederverwendung der Plan-3-Pipelines (Objekt-Schreibpfad mit all-r-fsync-ACK,
   DeleteObjects-Batches, Config-Kommandos via `client_write`, Follower-Forwarding) — kein neuer
   Datenpfad, keine zweite Implementierung der Semantik.
3. Cluster-weite Token-Verwaltung über die Config-SM ( repliziert, d. h. ein Token gilt auf jedem
   Knoten; Rotation/Revocation via CLI).
4. UI-Tests (vitest) für die neuen Panels + HTTP-e2e für die UI-Routen (echte Login→Aktion-Ketten).
5. Runbook-Abschnitt „Admin-UI" (Login, Token-Rotation, was die Seiten können, Grenzen).

## Nicht-Ziele

- Kein Inhalts-Editing im Browser (bestätigt).
- Kein Rename von Dateien/Ordnern in der UI (copy+delete bleibt API-Sache; nicht gefordert).
- Kein Mehrfach-User-/Rollen-Modell: ein Admin-Token, kein „wer darf welchen Bucket".
- Kein TLS für den UI-Port ( LAN-Trust wie überall; Amendement-Muster aus Plan 3).
- Kein Multipart im Browser: ein Upload ist eine einzige PUT-Anfrage; der Node fragmentiert intern
  (put_object teilt ab 16 MiB ohnehin) — die UI sieht ein Objekt, nicht Teile.
- Keine Backlog-Ingenieurspunkte (restic, Keyspace-Trennung, Ownership-GC, …) — eigener Folge-Plan.

## Anti-Ziele

- Ein versehentliches Wegklicken löscht keine Ordner/Buckets ohne sichtbare Bestätigung mit Key-/Objektzahl.
- Das Admin-Token (oder sein Hash) erscheint nie in Logs, Status-Outputs oder Fehlernachrichten.
- Die UI-Proxy-Routen öffnen keine neuen Datenpfade: jede Aktion läuft durch die bestehende,
  reviewte Pipeline (dieselben ACK- und GC-Invarianten wie Plan 3).
- Kein Cookie mit breiterem Gültigkeitsbereich als nötig (nur UI-Listener, Pfad-/SameSite-Bindung).

## Constraints

- `cargo test --workspace` bleibt grün; keine bestehende Test-Assertion abgeschwächt.
- Deutsch + Schweiz (kein ß) in Doku/Kommentaren/UI-Texten; englische Identifikatoren.
- Neue interne Routen folgen dem Haus-Muster: Auth **vor** Handler-Arbeit; `verify_secret`-artige
  Prologues; Forwarding-Muster (ein Versuch, retryable 503) für Leader-Kommandos von Followern.
- Wiederverwendung vor Neubau: `object_ctx_for` + Objekt-Pipelines (S3-Handler), Config-Kommandos,
  DeleteObjects-Batch, Directory-Marker-Unterstützung, `strict_query_string`, Forward-Helper.
- Neue Config-Kommandos als **neue Enum-Varianten** (Replay-Verträglichkeit, serde_json-Log).
- Keine neuen npm-Dependencies (Bestand: React + CoreUI + Vite + vitest).

## Ansätze

### A) UI-Proxy auf dem Node mit Admin-Token — gewählt (Betreiber-Entscheid)

Neue Routen `/v1/ui/*` auf dem UI-Listener, Auth per Admin-Token-Login (Session-Cookie). Der Browser
spricht nur mit dem UI-Port; der Node ruft intern dieselben Service-Layer wie die S3-Handler.
**Trade-off:** grosse Uploads streamen durch den Node (LAN ok, Streaming besteht schon). Dafür eine
Auth-Fläche, kein CORS, keine Keys im Browser, volle Wiederverwendung.

### B) Browser signiert direkt gegen die S3-API (SigV4 in WebCrypto) — verworfen

Signatur-Logik im Browser (kritischer neuer Code-Pfad), CORS auf dem S3-Port, zwei Auth-Systeme,
SigV4-Keys im Browser-Kontext. Widerspricht der Token-Entscheidung.

### C) Presigned URLs vom Node — verworfen

Presigning wäre eine neue Server-Feature; CORS bleibt; zwei Request-Wege pro Operation
(Metadaten über Proxy, Bytes über S3). Mehraufwand ohne LAN-Nutzen.

## Design

### Admin-Token (Lebenszyklus)

- **Erzeugung/Rotation/Revocation via CLI**: `nodaric admin-token create|list|revoke` (Muster
  `s3-user`/`bucket`: `--addr --secret`, deutsche Fehler, Exit-Codes). `create` gibt das Token **einmalig**
  auf stdout; `list` zeigt nur Kurz-Fingerprints (erster Bytes des Hashes) + Erstellungszeit — nie Klartext.
- **Persistenz**: neues Config-Kommando `ConfigCmd::AdminToken { id, token_hash, created_at_ms, revoked }`
  (neue Variante; Hash = BLAKE3 des Tokens, salted mit `id`); repliziert in der Config-SM, snapshotfähig.
  Der Klartext existiert nur im CLI-Output und im Browser (bis Login).
- **Login**: `POST /v1/ui/login {token}` → constant-time-Vergleich gegen alle nicht-revoced hashes →
  Session-Cookie (`HttpOnly`, `SameSite=Strict`, `Path=/`, Inhalt = random Session-ID + Ablauf;
  Server hält Sessions im RAM pro Knoten, TTL 12 h, Sliding-Refresh bei Aktivität). Fehlversuche:
  generischer Fehler, kein User-Enumerations-Leak; simple Rate-Limit-Schwelle pro IP (Warn-Log).
- **Revocation tötet Sessions sofort** (Betreiber-Entscheid 2026-12-06): die Middleware prüft bei
  JEDEM Request den Revocierungs-Status des zugehörigen Tokens gegen die lokale Config-SM
  (≤2 s alt, BTreeMap-Lookup, kein Raft-Read — Muster `local_s3_users`); ein revoked Token macht die
  Session sofort unbrauchbar (401), nicht erst nach TTL-Ablauf. Revocation ist der Incident-Hebel —
  ein Stunden-Fenster wäre keiner.
- **Middleware**: jede `/v1/ui/*`-Route (ausser `/v1/ui/login`) verlangt gültige Session **und**
  nicht-revoced Token-Status **vor** Handler-Arbeit (401 JSON otherwise); Schreib-Routen zusätzlich
  `X-Nodar-UI: 1`-Header-Pflicht (Double-Simple-Schutz gegen CSRF bei Cookie-Auth).
- **Grenze**: Token gilt clusterweit (Config-SM); ein Knoten ohne `[raft]` hat keine Config-SM →
  UI-Schreib-Routen dort 503 (Analogon zu S3 ohne raft).

### UI-Proxy-Routen (`/v1/ui/*`, UI-Listener)

Alle lesen/schreiben über die bestehenden Layer (`object_ctx_for`, Objekt-Pipelines, Config-`client_write`
mit Follower-Forwarding wie die S3-Handler):

| Route | Aktion | Wiederverwendung |
|---|---|---|
| `GET /v1/ui/buckets` | Liste (Name, Faktor, Owner, erstellt) | Status-`buckets`-Quelle / Config-SM |
| `POST /v1/ui/buckets {name, factor?}` | anlegen | `ConfigCmd::AddBucketWithFactor` (Owner = login-berechtigter Admin-Kontext „admin"; S3-User-Context entfällt — UI-Admin ist eigener Kontext) |
| `PATCH /v1/ui/buckets/{name} {factor?, owner?}` | Faktor/Owner ändern | `SetBucketFactor` existierend; **neu:** `ConfigCmd::SetBucketOwner { name, owner }` |
| `DELETE /v1/ui/buckets/{name}?recursive=true` | Bucket löschen | **Hintergrund-Job** (siehe unten); `?dry_run=true` liefert die Objektzahl für den Confirm-Dialog (meine Call: Bucket bekommt dieselbe Count-Vorstufe wie Ordner); ohne Parameter: nur leer (S3-Regel, synchron, `RemoveBucket`) |
| `GET /v1/ui/buckets/{name}/objects?prefix=&delimiter=&start_after=&max_keys=` | Browser-Listing | ListObjectsV2-Logik (Merge, CommonPrefixes) — Handler-Reuse, Keys ohne `bucket\0` zurückgegeben |
| `PUT /v1/ui/buckets/{name}/objects/{key..}` (Body-Stream, Query `?folder=` für Marker) | Upload / Ordner anlegen | put-_pipeline (Fragmentierung intern, all-r-ACK); `?folder=` setzt Trailing-Slash-Marker |
| `GET /v1/ui/buckets/{name}/objects/{key..}` | Download | get-Objekt-Pipeline (Stream, Range nicht nötig für Download — volle Datei) |
| `DELETE /v1/ui/buckets/{name}/objects/{key..}` | Datei löschen | delete-Pipeline (register-only; GC einsammeln) |
| `POST /v1/ui/buckets/{name}/folders/{folder..}/delete` | Ordner löschen inkl. Keys | **Hintergrund-Job** (siehe unten); `POST .../delete?dry_run=true` liefert Key-Anzahl für den Confirm-Dialog |
| `GET /v1/ui/deletes/{job_id}` | Job-Status (Polling) | `{state: queued\|running\|done\|failed\|cancelled, deleted_keys, total_keys, error?}` — Rebuild-Panel-Muster (2-s-Polling) |
| `POST /v1/ui/deletes/{job_id}/cancel` | Job abbrechen | Flag am Job; Batch-Loop hält zwischen Batches |

- **Forwarding**: Config-Schreib-Kommandos laufen wie bei den S3-Bucket-Routen (ein Forward-Versuch an
  den Config-Leader, retryable 503); Objekt-Reads/Write-Register folgen dem Follower-Forwarding-Muster
  aus Plan 3 (`ReadError::Meta` → einmal forward).
- **Fehlerformat**: JSON `{error, code}` (UI-eigen, nicht S3-XML — die UI spricht keine S3-Clients).

### Rekursive Lösch-Jobs (Betreiber-Entscheid: Hintergrund-Job, nicht synchron)

- **Modell**: `DELETE /v1/ui/buckets/{name}?recursive=true` und `POST .../folders/{folder..}/delete`
  starten einen Job und antworten sofort mit `{job_id}`; Status via `GET /v1/ui/deletes/{job_id}`
  (Polling wie das Rebuild-Panel), Abbruch via `POST /v1/ui/deletes/{job_id}/cancel`.
- **Ablauf**: Job determiniert `total_keys` per Präfix-Listing (dieselbe Zählung, die der
  Confirm-Dialog per `dry_run` zeigt) → DeleteObjects-Batch-Loop (≤ 1000 Keys/Batch, jeder Batch über
  die bestehende Delete-Pipeline: register-only, GC sammelt ein) → Bucket-Fall zusätzlich
  `RemoveBucket` nach letztem Batch.
- **Teilfehler**: ein fehlschlagender Batch bricht den Job ab (`state: failed` + `error` + bereits
  `deleted_keys`); KEIN automatischer Retry (Operator entscheidet neu — Idempotenz: erneuter Lauf
  setzt fort, was übrig ist). Ein halb gelöschter Bucket bleibt mit Rest-Keys stehen — Report sagt, wie viel weg ist.
- **Cancel**: Flag wird zwischen Batches geprüft; ein laufender Batch beendet sich selbst (keine halben
  Register-Commits — jeder Batch ist einzeln linearisierbar).
- **Leben**: Job-Registry im RAM des annehmenden Knotens (flüchtig wie Sessions; ein Node-Neustart
  macht den Job verloren — Status dann `failed`/404, Operator startet neu; für LAN-Verwaltung ok,
  persistenz wie die Rebuild-Queue wäre Overkill für diese Aktion).
- **Grenze**: ein einzelner Datei-Delete bleibt synchron (eine Pipeline, keine Job-Maschine nötig).

### UI-Seiten (bestehende SPA, additive)

- **Login-Seite**: Token-Feld → Session; Fehler/abgelaufen → zurück zum Login.
- **Buckets-Seite**: Liste + Aktionen (anlegen-Dialog mit Faktor; Faktor/Owner-Ändern; Löschen mit
  Bestätigungsdialog + Objektzahl aus `dry_run`; „rekursiv löschen" startet den Job und pollt
  `GET /v1/ui/deletes/{id}` (2 s) bis `done`/`failed`/`cancelled` — Fortschritt `deleted_keys/total_keys`).
- **Datei-Browser** (pro Bucket): Ordner-/Objekt-Listing mit Delimiter-Navigation (Breadcrumbs),
  Upload (Datei-Wähler, Stream-PUT, Fortschritt via XHR), Download (Blob), Löschen (Confirm),
  „Ordner anlegen" (Name → Marker-PUT), „Ordner löschen" (Confirm mit Key-Anzahl aus dry_run,
  dann Job-Polling wie oben).
- Bestehende Seiten (Status, Rebuild-Ring) unverändert; Navigation additiv.
- Keine neuen npm-Deps; Charts/Icons via CoreUI/Bestand.

### design.md-Amendement

Ein Satz im Abschnitt „Betriebs-Oberfläche": die UI bietet seit Plan 4 schreibende Aktionen hinter
Admin-Login (Token-Verwaltung via CLI); read-only gilt nur für den öffentlichen Status-Port.

### Akzeptanz-Kette

1. **HTTP-e2e** (in-process, echte Routen): login (gültig/ungültig/revoked) → **Login → revoke →
   Session-Request → 401 (Betreiber-Entscheid: sofortiger Tod)** → Bucket anlegen →
   Faktor/Owner ändern → Upload (klein + 20-MiB-File, Fragmentierung intern) → Listing mit
   Delimiter/Ordner → Download (Bytes identisch, md5) → Datei löschen → Ordner anlegen +
   rekursiv löschen inkl. Keys (Job: Start → Polling bis `done`, dry_run-Count stimmt, Keys weg) →
   **Cancel-Fall** (Job startet, cancel zwischen Batches, Rest bleibt stehen, Status `cancelled`) →
   Bucket (rekursiv) löschen → Config-Kommandos in der SM nachweisbar; Follower-Knoten: Aktion via
   Forward funktioniert.
2. **vitest**: Login-Guard, Bucket-Dialoge, Browser-Listing mit Mock-JSON (Contract wie types.ts),
   Confirm-Flows mit Key-Anzahl, Delete-Job-Polling + Fortschrittsanzeige; Bestand 9/9 bleibt grün.
3. **CLI-e2e**: `admin-token create/list/revoke` gegen echten Knoten (Token danach 401 — Login UND
   bestehende Session).
4. **Runbook**: Admin-UI-Abschnitt (Login, Rotation, was die Seiten können, Grenzen: kein Editing,
   kein Rename, LAN-Trust, Lösch-Jobs flüchtig bei Node-Neustart).
5. Manueller Smoke (Runbook-Schritt): Browser gegen dev-cluster — anlegen/hochladen/herunterladen/löschen.

## Was dem Builder überlassen bleibt

- Cookie-/Session-Details (RAM-Store-Struktur, Refresh-Logik, Cleanup).
- Batch-Loop-Grenzen und Detailfehler im Delete-Job (Abbruch-Semantik ist fest: Batch-Fehler →
  Job `failed` + Report, kein Retry; was Builder bleibt: Timeout pro Batch-Request).
- Rate-Limit-Schwelle/Format des Login-Fehlertextes.
- UI-Layout-Feinheiten (CoreUI-Komponenten-Wahl), Breadcrumb-Detailgrade.
- Ob `SetBucketOwner` Owner als freien String oder nur auf existierende S3-User-Zulässt (Vorschlag:
  freier String, gleiche Validierung wie beim Anlegen).

## Entscheidungen (Stand 2026-12-06)

**Betreiber-entschieden:** Ansatz A (UI-Proxy, Admin-Token) · Admin-Token-Login · kein Inhalts-Editing ·
Bucket-Aktionen anlegen/Faktor/Owner/löschen · Ordner löschen inkl. Keys · **Revocation tötet Sessions
sofort** · **rekursives Löschen als Hintergrund-Job**.

**Meine Calls (korrigierbar beim Abnehmen):** `dry_run`-Count auch auf der Bucket-Route ·
Teilfehler im Job = abbrechen + Report, kein Auto-Retry · Job-Registry flüchtig (RAM) ·
UI-Admin als eigener Owner-Kontext · Upload = eine PUT-Anfrage (interne Fragmentierung) ·
`design.md`-Amendement-Satz.