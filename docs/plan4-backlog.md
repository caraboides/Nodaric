# Plan 4 — Backlog (Sammlung, vor Brainstorming)

Stand: 2026-12-06. Diese Datei hält, was aus Plan 3 geledgert und vom Betreiber nachträglich gefordert wurde,
bis das Plan-4-Brainstorming einen Spec daraus macht.

**Update 2026-12-06:** Die UI-Schreib-Fläche-Anforderung ist überführt und in Plan 4
umgesetzt — Spec: `docs/design-plan4-admin-ui.md`, Plan: `docs/plans/2026-12-06-admin-ui.md`
(Branch feat/admin-ui; gelandet: Admin-Login mit Token-CLI, Bucket-Verwaltung, Datei-Browser
mit Upload/Download/Löschen und rekursiven Lösch-Jobs — siehe Runbook-Abschnitt «Admin-UI»).
Der verbleibende Backlog (Punkte 1–9: restic + 8 Wartepunkte) wird **Plan 5**; Betreiber-Vorgabe
zur restic-Grösse: **Backup und Restore** beiderscope. Diese Datei bleibt die Sammelstelle,
bis Plan 5 einen Spec hat.

## Aus Plan 4-Backlog (deferred minors + Explicit Verschiebungen)

1. **restic-Kompatibilität** — explizit verschoben aus Plan 3 (Betreiber-Entscheid); Anti-Ziel-Milderung: rclone deckt Bulk-Deletes/Listing-Kanten.
2. `/v1/meta`-Keyspace-Trennung von den Objekt-Registern (LAN-Trust-Modell; Meta-Tampering → GC-relevante Zustände, Runbook-Notiz).
3. Ownership-aware GC (Klasse-4-Retention: Zeilen/Chunks entfernter Knoten lebender Gruppen — aktuell harmlose Redundanz).
4. GC-Freezer-Eskalation bei dauerhaft verlorenen Manifesten (Warn-Loop statt Alert).
5. Session-Lock-Eviction (Mutex-Map ohne Eviction, `shortcut:`-Kommentar in http.rs).
6. Manifest-Probe-Optimierung (Owner-Hint fast path; aktuell sequenzieller Alle-Knoten-Probe).
7. `_replication`-Param-Migration (unbenutzt in get_object nach Fix-Welle).
8. reserve_port-Harness-Härtung (dokumentierte Parallel-Load-Flake-Klasse).
9. LAN-Trust-Revalidierung vor Nicht-LAN-Exposure (SigV4 ohne Replay-Fenster; access_key '/'-Footgun).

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
   echtes Streaming als Plan-5/6-Kandidat.10. **FileBrowser stale-response-guard** (Plan-4-Final-Review-Residual,praexistierend): `fetchPage` hat keinen Request-Sequenz-Guard — ein langsamer Fetch des alten Prefix kann nach dem Prefix-Wechsel-Clear unter neuen Breadcrumbs landen (Fenster schmal, UX-Niff). Kandidat: Request-ID/AbortController im naechsten UI-Task.
