# Plan 4 — Backlog (Sammlung, vor Brainstorming)

Stand: 2026-12-07. Diese Datei hält, was aus Plan 3 geledgert und vom Betreiber nachträglich gefordert wurde,
bis das Plan-4-Brainstorming einen Spec daraus macht.

**Update 2026-12-06:** Die UI-Schreib-Fläche-Anforderung ist überführt und in Plan 4
umgesetzt — Spec: `docs/design-plan4-admin-ui.md`, Plan: `docs/plans/2026-12-06-admin-ui.md`
(Branch feat/admin-ui; gelandet: Admin-Login mit Token-CLI, Bucket-Verwaltung, Datei-Browser
mit Upload/Download/Löschen und rekursiven Lösch-Jobs — siehe Runbook-Abschnitt «Admin-UI»).
Der verbleibende Backlog (Punkte 1–9: restic + 8 Wartepunkte) wird **Plan 5**; Betreiber-Vorgabe
zur restic-Grösse: **Backup und Restore** beiderscope. Diese Datei bleibt die Sammelstelle,
bis Plan 5 einen Spec hat.

**Update 2026-12-07:** Plan 5 ist gelandet (Spec: `docs/design-plan5-restic-maintenance.md`,
Plan: `docs/plans/2026-12-07-restic-maintenance.md`; Branch feat/restic-maintenance) — die Punkte 1–9
unten sind erledigt (Pointer je Punkt). Diese Datei bleibt die Sammelstelle für die offenen
Kandidaten (Plan-6-Abschnitt unten).

## Aus Plan 4-Backlog (deferred minors + Explicit Verschiebungen)

1. **restic-Kompatibilität** — explizit verschoben aus Plan 3 (Betreiber-Entscheid); Anti-Ziel-Milderung: rclone deckt Bulk-Deletes/Listing-Kanten.
   **ERLEDIGT** (Plan 5 Task 1, Commits facce83/87ad0a5/645071b/55afe78): `scripts/tests/restic_e2e.sh` fährt echtes restic 0.18.1 (backup+restore byte-identisch, `restic check`, Parallel-Lock-Versuch); ein Product-Fix (aws-chunked-Streaming-Dekodierung), Gap 2 (Part-Grösse) refuted.
2. `/v1/meta`-Keyspace-Trennung von den Objekt-Registern (LAN-Trust-Modell; Meta-Tampering → GC-relevante Zustände, Runbook-Notiz).
   **ERLEDIGT** (Plan 5 Task 3, Commit ee53401): Value-Level-Fence — `/v1/meta` kann Objekt-Register-Zeilen weder schreiben noch lesen noch löschen (400 `register_keyspace`, List filtert); Datenpfad unberührt.
3. Ownership-aware GC (Klasse-4-Retention: Zeilen/Chunks entfernter Knoten lebender Gruppen — aktuell harmlose Redundanz).
   **ERLEDIGT** (Plan 5 Task 4, Commit f0c561e): Chunk-GC sammelt Nicht-Owner-Kopien nach Grace + Sicherheitsregel (referenziert, Owner ∈ committete Members, verifizierter Carrier); Referenz-Scan bleibt Vorrang (H1).
4. GC-Freezer-Eskalation bei dauerhaft verlorenen Manifesten (Warn-Loop statt Alert).
   **ERLEDIGT** (Plan 5 Task 5, Commit d7e4adf): `gc_health`-Feld im Status (state healthy/frozen, Abbruch-Zähler je Ursache, last_error) + Runbook-Watch-Eintrag; kein Alerting-System (Non-Goal).
5. Session-Lock-Eviction (Mutex-Map ohne Eviction, `shortcut:`-Kommentar in http.rs).
   **ERLEDIGT** (Plan 5 Task 6, Commit b700047): Map-Eviction bei Session-Ende (complete/abort/sweep) + Idle-TTL; parallele Part-Uploads auf LIVE-Session serialisieren weiter.
6. Manifest-Probe-Optimierung (Owner-Hint fast path; aktuell sequenzieller Alle-Knoten-Probe).
   **ERLEDIGT** (Plan 5 Task 7, Commit 4d5b0e2): Ring-recomputierter Owner-Hint als Erstversuch (Spec-Variante b); All-Knoten-Probe bleibt drift-toleranter Fallback.
7. `_replication`-Param-Migration (unbenutzt in get_object nach Fix-Welle).
   **ERLEDIGT** (Plan 5 Task 8, Commit 668c0a2): Parameter entfernt (Recon: keine echten Caller); Verhalten unverändert.
8. reserve_port-Harness-Härtung (dokumentierte Parallel-Load-Flake-Klasse).
   **ERLEDIGT** (Plan 5 Task 2, Commit b352c80): Harness hält den Listener bis kurz vor den Node-Spawn; 9 Suiten-Volllauf-Läufe ohne AddrInUse.
9. LAN-Trust-Revalidierung vor Nicht-LAN-Exposure (SigV4 ohne Replay-Fenster; access_key '/'-Footgun).
   **ERLEDIGT** (Plan 5 Task 9, Commit f2c4bb0): ±15-Minuten-Skew-Fenster (403 `RequestTimeTooSkewed`) + access_key-Charset [a-zA-Z0-9] an Route/Config-Apply; LAN-Trust-Grenze dokumentiert (Runbook «SigV4»-Abschnitt).

## Neue Betreiber-Anforderung: Admin-UI wird Schreib-Fläche (2026-12-06)

**Status: überführt und umgesetzt in Plan 4 (2026-12-06).** Spec:
`docs/design-plan4-admin-ui.md`; Plan: `docs/plans/2026-12-06-admin-ui.md`;
Betriebs-Doku: `docs/runbook-dev-cluster.md`, Abschnitt «Admin-UI».

**Entscheidung des Betreibers: Die „UI ist read-only"-Regel aus `design.md` (Betriebs-Oberfläche) wird
explizit aufgehoben.** Plan 4 verlangt:

- **Admin-Login** für die UI — **Modell: Admin-Token** (Betreiber-Entscheid 2026-12-06; kein SigV4-Keys-im-Browser,
  kein eigenes Session-Konzept — Token-Verwaltung/Rotation im Brainstorming zu präzisieren, Vergleichspunkt:
  `design.md` nennt bereits „optional mit Admin-Token geschützt" für die UI).
- **Bucket-Liste** in der Web-UI.
- **Buckets erzeugen und bearbeiten** — konkret (Betreiber-Entscheid): **anlegen, Replikationsfaktor ändern,
  Owner ändern, löschen** (Faktor-Änderung nutzt `SetBucketFactor`, Owner-Änderung ein neues Config-Kommando;
  Bucket-Löschung folgt der Leere-Regel — siehe Punkt „Ordner/Buckets löschen").
- **Ordner und Dateien eines Buckets öffnen** (Browser-Listing, Ordner = S3-Directory-Marker).
- **Upload, Download, Delete** von Dateien (bestätigt: KEIN Inhalts-Editing im Browser).
- **Ordner anlegen und löschen** — **Löschen inkl. der darunterliegenden Keys** (Betreiber-Entscheid
  2026-12-06: rekursiv über das Präfix, nicht nur Marker; UX-Sicherheit gegen versehentliches Wegklicken
  im Brainstorming prüfen — z.B. Bestätigungsdialog mit Key-Anzahl).

Bestätigte Grenzen: kein Editieren von Datei-Inhalten; Upload/Download/Delete; „Ordner" ist eine UI-Sicht
auf Präfixe/Marker, keine echte S3-Entität. Rename von Dateien/Ordnern wurde nicht gefordert — nur
anlegen/löschen (copy+delete bleibt API-Sache, keine UI-Pflicht).

## Kandidaten aus dem Plan-4-Final-Review (2026-12-07)

1. **UI-RAM-Wachstum** — Rate-Map pro IP, ungeswepte Sessions, Job-Registry ohne Eviction: im
   LAN-Trust getragen; bei Exposure ausserhalb LAN revalidieren (Plan-5/6-Kandidat).
2. **Download-Buffering** — der S3Backend-Vertrag (`ObjectGet.bytes`) puffert das ganze Objekt;
   echtes Streaming als Plan-5/6-Kandidat.
10. **FileBrowser stale-response-guard** (Plan-4-Final-Review-Residual, praexistierend): `fetchPage` hat keinen Request-Sequenz-Guard — ein langsamer Fetch des alten Prefix kann nach dem Prefix-Wechsel-Clear unter neuen Breadcrumbs landen (Fenster schmal, UX-Niff). Kandidat: Request-ID/AbortController im naechsten UI-Task.

## Kandidaten aus Plan 5 (Plan-6-Kandidaten, 2026-12-07)

Offen — NICHT in Plan 5 gelandet (Review-Übergaben an den Doku-Pass):

1. **Keyspace-Fence TOCTOU-Fenster** (Task-3-Residual): zwischen Fence-Lesung
   und Commit kann eine parallel laufende Datenpfad-Schreibung (S3-PUT auf
   denselben Key) committen — das Meta-PUT überschriebe dann die frische
   Register-Zeile (Fenster Millisekunden; Angreifer bräuchte ein exakt
   raceendes S3-PUT). Volle Atomizität wäre eine bedingte SM-Prüfung beim
   Apply (SM-conditional-apply) — Plan-6-Kandidat.
2. **LIST-Cursor Register-Nennung** (Task-3-Minor): der Cursor von
   `/v1/meta/list` (`next_start_after` = letzter gescannter Roh-Key) kann eine
   Register-Zeile benennen — Enumeration-Kanal schwächer als das
   GET-Fence-Ziel. Fix würde den letzten UNgefilterten Key tracken.
3. **Leader-Timing-Flake-Klasse: Härtung** (Stabilitäts-Task-Kandidat):
   Evidenz über Task 2/4/5/6/8 — `ui_deletes_e2e::vollkette` (solo grün bei
   Volllaufen), `bandwidth_cap_respected`-Premise (rebuild_e2e),
   `learner_gc` (group_gc), `two_nodes_are_read_only_and_rejoin_restores_writes`
   (failure). Klasse praexistent, nicht durch Plan 5 verursacht oder behoben.

Die drei Kandidaten aus dem Plan-4-Final-Review oben (UI-RAM-Wachstum,
Download-Buffering, FileBrowser stale-response-guard = Punkt 10) bleiben
ebenfalls offen — in Plan 5 wurden sie nicht behandelt.
