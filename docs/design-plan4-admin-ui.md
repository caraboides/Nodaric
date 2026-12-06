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
- **Middleware**: jede `/v1/ui/*`-Route (ausser `/v1/ui/login`) verlangt gültige Session **vor**
  Handler-Arbeit (401 JSON otherwise); Schreib-Routen zusätzlich `X-Nodar-UI: 1`-Header-Pflicht
  (Double-Simple-Schutz gegen CSRF bei Cookie-Auth).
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
| `DELETE /v1/ui/buckets/{name}?recursive=true` | Bucket löschen | leer → `RemoveBucket`; `recursive=true` → erst alle Keys via DeleteObjects-Batch-Loop (≤1000/Batch), dann `RemoveBucket`; ohne Parameter: nur leer (S3-Regel) |
| `GET /v1/ui/buckets/{name}/objects?prefix=&delimiter=&start_after=&max_keys=` | Browser-Listing | ListObjectsV2-Logik (Merge, CommonPrefixes) — Handler-Reuse, Keys ohne `bucket\0` zurückgegeben |
| `PUT /v1/ui/buckets/{name}/objects/{key..}` (Body-Stream, Query `?folder=` für Marker) | Upload / Ordner anlegen | put-_pipeline (Fragmentierung intern, all-r-ACK); `?folder=` setzt Trailing-Slash-Marker |
| `GET /v1/ui/buckets/{name}/objects/{key..}` | Download | get-Objekt-Pipeline (Stream, Range nicht nötig für Download — volle Datei) |
| `DELETE /v1/ui/buckets/{name}/objects/{key..}` | Datei löschen | delete-Pipeline (register-only; GC einsammeln) |
| `POST /v1/ui/buckets/{name}/folders/{folder..}/delete` | Ordner löschen inkl. Keys | Listing des Präfixes (Count first → Response für Bestätigungs-UX getrennt: `POST .../delete?dry_run=true` liefert Key-Anzahl) → DeleteObjects-Batch-Loop inkl. Marker |

- **Forwarding**: Config-Schreib-Kommandos laufen wie bei den S3-Bucket-Routen (ein Forward-Versuch an
  den Config-Leader, retryable 503); Objekt-Reads/Write-Register folgen dem Follower-Forwarding-Muster
  aus Plan 3 (`ReadError::Meta` → einmal forward).
- **Fehlerformat**: JSON `{error, code}` (UI-eigen, nicht S3-XML — die UI spricht keine S3-Clients).

### UI-Seiten (bestehende SPA, additive)

- **Login-Seite**: Token-Feld → Session; Fehler/abgelaufen → zurück zum Login.
- **Buckets-Seite**: Liste + Aktionen (anlegen-Dialog mit Faktor; Faktor/Owner-Ändern; Löschen mit
  Bestätigungsdialog; „rekursiv löschen" warnt mit Objektzahl aus einem Count-Listing).
- **Datei-Browser** (pro Bucket): Ordner-/Objekt-Listing mit Delimiter-Navigation (Breadcrumbs),
  Upload (Datei-Wähler, Stream-PUT, Fortschritt via XHR), Download (Blob), Löschen (Confirm),
  „Ordner anlegen" (Name → Marker-PUT), „Ordner löschen" (Confirm mit Key-Anzahl aus dry_run).
- Bestehende Seiten (Status, Rebuild-Ring) unverändert; Navigation additiv.
- Keine neuen npm-Deps; Charts/Icons via CoreUI/Bestand.

### design.md-Amendement

Ein Satz im Abschnitt „Betriebs-Oberfläche": die UI bietet seit Plan 4 schreibende Aktionen hinter
Admin-Login (Token-Verwaltung via CLI); read-only gilt nur für den öffentlichen Status-Port.

### Akzeptanz-Kette

1. **HTTP-e2e** (in-process, echte Routen): login (gültig/ungültig/revoked) → Bucket anlegen →
   Faktor/Owner ändern → Upload (klein + 20-MiB-File, Fragmentierung intern) → Listing mit
   Delimiter/Ordner → Download (Bytes identisch, md5) → Datei löschen → Ordner anlegen +
   rekursiv löschen inkl. Keys (dry_run-Count stimmt) → Bucket (rekursiv) löschen → Config-Kommandos
   in der SM nachweisbar; Follower-Knoten: Aktion via Forward funktioniert.
2. **vitest**: Login-Guard, Bucket-Dialoge, Browser-Listing mit Mock-JSON (Contract wie types.ts),
   Confirm-Flows mit Key-Anzahl; Bestand 9/9 bleibt grün.
3. **CLI-e2e**: `admin-token create/list/revoke` gegen echten Knoten (Token danach 401).
4. **Runbook**: Admin-UI-Abschnitt (Login, Rotation, Grenzen: kein Editing, kein Rename, LAN-Trust).
5. Manueller Smoke (Runbook-Schritt): Browser gegen dev-cluster — anlegen/hochladen/herunterladen/löschen.

## Was dem Builder überlassen bleibt

- Cookie-/Session-Details (RAM-Store-Struktur, Refresh-Logik, Cleanup).
- Exakte Batch-Loop-Grenzen und Teilfehler-Semantik im rekursiven Löschen (was passiert bei
  Batch-Fehler Mitte: abbrechen + Report vs. weiter; Vorschlag: abbrechen, UI zeigt Fortschritt).
- Rate-Limit-Schwelle/Format des Login-Fehlertextes.
- UI-Layout-Feinheiten (CoreUI-Komponenten-Wahl), Breadcrumb-Detailgrade.
- Ob `SetBucketOwner` Owner als freien String oder nur auf existierende S3-User-Zulässt (Vorschlag:
  freier String, gleiche Validierung wie beim Anlegen).