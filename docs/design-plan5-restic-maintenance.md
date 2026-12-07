# Nodaric Plan 5: restic-Backup/Restore + Wartungs-Backlog

- **Status:** Entwurf (Brainstorming mit Betreiber, 2026-12-07)
- **Umfang:** Ein Plan mit zwei Blöcken: (A) restic-Kompatibilität akzeptanz-getrieben, (B) die 8 Wartepunkte aus dem Plan-3-Backlog
- **Grundlage:** `docs/plan4-backlog.md` (Sammelstelle), `docs/design.md`, gemergter Stand main (Plan 3 = `2cdf654`), Plan-3-Ledger-Fundstellen
- **Reihenfolge:** Plan 5 startet nach dem Merge von Plan 4 (Code-Konflikte vermeiden; Branch `feat/restic-maintenance` von main nach Plan-4-Merge)

## Zweck

Zwei Dinge, die der Betreiber gefordert hat:

1. **restic funktioniert als Backup-Client** gegen den dev-cluster: `backup` UND `restore` für
   zwei Data-Klassen (Betreiber-Entscheid): **persönliche Daten/Home-Dirs** (viele kleine Dateien)
   und **Images/Dumps** (grosse Dateien, Multipart-kritisch).
2. **Der Plan-3-Wartungs-Backlog wird abgearbeitet** (8 Punkte, geledgert in Plan-3-Reviews):
   Keyspace-Trennung, Ownership-aware GC, GC-Freezer-Eskalation, Session-Lock-Eviction,
   Manifest-Probe-Optimierung, `_replication`-Param-Migration, reserve_port-Harness-Härtung,
   LAN-Revalidierung.

## Ziele

1. **Akzeptanz-getrieben (Betreiber-Entscheid A):** `scripts/tests/restic_e2e.sh` mit echtem restic
   (apt 0.18.1) ist der erste Task-Schritt; der erste Lauf erzeugt die Fehlerliste (Gold-Liste wie
   Plan 3 Task 13), danach Fix-Schleife bis grün. Kein spekulatives Vorab-Fixen.
2. Fixtures (meine Defaults, korrigierbar): Home-Dir-Baum mit ~50 000 kleinen Dateien (~4 KiB,
   gesamt ~200 MiB) + eine 300-MiB-Datei als „Dump". Laufzeit-Budget < ~10 min.
3. Verifikation: `restic restore` in ein Temp-Verzeichnis + Byte-Vergleich (checksums/Diff) +
   `restic check` als Integritäts-Nachweis (mein Call: check ist Verifikations-Werkzeug, kein
   Produkt-Feature — prune/forget bleiben Non-Ziele).
4. Die 8 Wartepunkte je als eigener Task mit eigenem Test + Review; kein Punkt darf Plan-3-
   Invarianten brechen (H1: GC ist einziger Chunk-Deleter; G1; all-r-ACK).
5. Runbook-Abschnitt restic + Aktualisierung der Backlog-Datei (abgehakt).

## Nicht-Ziele

- restic `prune`/`forget`/`unlock`/Lifecycle als Produkt-Feature (check nur als Verifikation).
- Performance-Tuning über die Fixture-Budgets hinaus (restic --limit-upload etc. sind Client-Sache).
- Neue Clients (aws/rclone/s3fs sind abgenommen); keine S3-Features über restic-Bedarf hinaus.
- Versioning, Object-Lock, Bucket-Policies (Non-Ziele aus design.md).

## Anti-Ziele

- Die Akzeptanz-Suite darf nicht durch Client-Flags/Fixtures beschönigt werden; Workarounds nur
  wenn technisch unvermeidbar UND im Runbook dokumentiert (Plan-3-Task-13-Disziplin).
- Wartungs-Punkte dürfen keine bestehenden Tests schwächen (reserve_port-Härtung macht Tests
  stabiler, nie lockerer).
- GC/Ownership-Änderungen dürfen keine Datenverlust-Pfade öffnen (Referenz-Scan bleibt Pflicht).

## Constraints

- `cargo test --workspace` bleibt grün; beide bash-Suiten aus Plan 3 (`cli_meta_roundtrip.sh`,
  `s3_clients.sh`) bleiben grün (Regressionsanker).
- Deutsch + Schweiz (kein ß); englische Identifikatoren.
- restic-Prerequisite: apt-Paket 0.18.1 (auf der Dev-Maschine installiert); das Skript checkt
  `command -v restic` mit klarer Fehlermeldung statt stummem Skip.
- G1/Muster aus Plan 3/4 gelten weiter; neue Routen (falls nötig) auth-vor-Handler.
- **Rebase-Hinweis (Builder-Check):** Plan 4 (Branch feat/admin-ui) ist beim Plan-5-Start gemergt,
  ABER: falls Items 1 (Keyspace-Trennung) und 3 (Ownership-GC/Status) durch Plan-4-Änderungen im
  Status-Endpoint oder in der meta-API berührt werden, bei Rebase erneut gegen den Code prüfen —
  Plan-5-Änderungen bleiben additiv (keine Umbauten an Plan-4-Verträgen).

## Ansätze

### A) Akzeptanz-getrieben — gewählt (Betreiber-Entscheid)

Echtes restic zuerst, Fehlerliste drives Fixes. Begründung: alle bekannten „Gaps" sind erst im
echten Lauf bestätigt oder verworfen — z.B. wählt restic/AWS-SDK Part-Grössen nach eigenem
Heuristik; ob `PART_MAX_SIZE = 16 MiB` (`nodaric-data/src/multipart.rs:10`) überhaupt fällt, ist
nur empirischwissen. Das Muster hat in Plan 3 Task 13 funktioniert (11 echte Client-Fehler).

### B) Audit-getrieben — verworfen

Statischer Abgleich S3-Oberfläche ↔ restic-Erwartungen, spekulatives Fixen, Akzeptanz am Ende.
Risiko: Fehlziele (Part-Size-Umbau ohne Beweis) + später grosser Fix-Loop.

## Design: Block A — restic-Akzeptanz

### Skript `scripts/tests/restic_e2e.sh`

1. dev-cluster fresh starten (`scripts/dev-cluster.sh`), Bucket via `nodaric bucket create` anlegen.
2. Fixture-Erzeugung: `mktemp`-Baum; 50 000 × 4-KiB-Dateien (Pseudo-Zufallsdaten, deterministisch
   per Seed für Reproduzierbarkeit) + 300-MiB-Datei (von /dev/urandom oder seeded).
3. restic-Repo: `restic init` gegen `s3:s3.amazonaws.com`-Style-Endpoint… konkret:
   `RESTIC_REPOSITORY=s3:http://127.0.0.1:9001/` + `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`
   (aus `nodaric s3-user create`) + `AWS_SANITY=0`/`--no-cache`-Feinheiten — Details im Task.
4. `restic backup` zweimal (Home-Dir-Fixture, Dump-Datei) → `restic snapshots` → `restic restore`
   in Temp-Verzeichnis → Byte-Vergleich (sha256-Liste) → `restic check`.
5. Cleanup-Trap wie House-Style; bounded polls; Log-Dump bei Timeout.

### Erwartete Gap-Klassen (aus Recon — werden im Erstlauf bestätigt/refutiert)

1. **Part-Grösse:** `PART_MAX_SIZE = 16 MiB` vs. restic/SDK-Part-Wahl für 300-MiB-Datei.
   Fix-Richtung (falls bestätigt): Part = logische Einheit, Fragment = 16-MiB-Storage-Einheit;
   UploadPart fragmentiert intern (Session-Zeile: Part → Fragment-Hashes), Manifest/Complete
   bleiben fragment-basiert. Alternative (verwerfen wenn möglich): Fragment-Grösse erhöhen —
   brecht Plan-3-Storage-Invarianten.
2. **Checksummen/Trailer:** aws-chunked-Dekoder verwirft `x-amz-checksum-*`-Trailer (Trust-Modell);
   restic/SDK könnte Header-Kombis senden, die wir hart ablehnen statt tolerieren.
3. **List-Konsistenz unter Parallelität:** restic listet viel (Repo-Scan, Snapshots);
   `list_objects_v2` über `merged_prefix_scan` — Follower-Pfad/Forwarding für Listen war in
   Plan 3 nur für GET/HEAD/session-Reads gebaut; Listen-Konsistenz + Forwarding verifizieren.
4. **Lock-Dateien:** restic lockt via Objekt-Operationen (write-unlock-check-read); unser
   linearisierbarer Register-Pfad sollte tragen — aber LIST ist über Shards nicht
   snapshot-konsistent (Plan-2-Doku); Lock-Flow empirisch prüfen.
5. **ETag-Handhabung:** `md5-N` ohne/mit Quotes in Complete-Responses vs. SDK-Erwartung.
6. **GetBucketLocation/HeadBucket** existieren bereits (Plan 3) — nur Verifikation.

### Fix-Disziplin

Jeder gefundene Gap → Product-Fix in `nodaric-s3`/`nodaric-data`/`nodaric-node` MIT Test
(Unit wo möglich, e2e wo der Gap nur über HTTP erscheint). Keine Assertion-Schwächung, keine
Client-Flags als Workaround (ausser dokumentiert unvermeidbar). Suite muss 2× grün laufen.

## Design: Block B — die 8 Wartepunkte (je ein Task, Reihung nach Risiko)

1. **Keyspace-Trennung `/v1/meta` ↔ Objekt-Register** (Plan-3-S2-Fund: Meta-Tampering kann
   Register-Zeilen klonen → GC-relevante Zustände). Richtung: Objekt-Register-Key-Space
   (`bucket\0…`) für die public `/v1/meta`-API sperren (Analogon zur `!uploads`-Sperre) ODER
   getrennte Tabellen; Spec-Entscheidung im Task-Brief nach Recon.
2. **Ownership-aware GC** (Klasse 4: Chunks/Zeilen entfernter Knoten in lebenden Gruppen bleiben
   als harmlose Redundanz erhalten, bis unreferring). Richtung: GC kennt Manifest-Owner-Sets und
   reclaimt Nicht-Owner-Kopien nach Grace; Referenz-Scan bleibt Vorrang (H1).
3. **GC-Freezer-Eskalation** (Manifest dauerhaft an allen Knoten verloren → Warn-Loop alle 10 s,
   kein Alert). Richtung: Zähler im GC-Status + Status-Endpoint-Feld + Runbook-Watch-Eintrag
   (kein Alerting-System in Plan 5).
4. **Session-Lock-Eviction** (S3-Multipart-Session-Mutex-Map ohne Eviction, `shortcut:`-Kommentar
   in http.rs; durch Sweeper begrenzt, aber TTL/Refcount sauberer). Richtung: Eviction bei
   Session-Ende (complete/abort/sweep) + Idle-TTL.
5. **Manifest-Probe-Optimierung** (Lese-Pfad probe't sequenziell alle Members; Owner-Hint-Fast-Path
   zuerst, dann All-Knoten — Fix-Welle-Concern 2). Richtung (Builder-Check-Befund, mein Call):
   `ObjectRegister` trägt KEINE Manifest-Owner — ein „recorded owner" existiert im Lese-Pfad nicht.
   Also: **Ring-recomputed `place(manifest_chunk_key)` als nicht-authoritativer Hint** (Erstversuch),
   der existierende All-Knoten-Probe bleibt drift-toleranter Fallback. Variante (a) „Owner in der
   Register-Zeile persistieren" ist verworfen: Register-Format-Änderung bricht die Plan-3-Invariante
   (kleine Registerwerte, E11) und kollidiert mit der Rebuild-V2/prev-Kette.
6. **`_replication`-Param-Migration** (unbenutzter Parameter in get_object nach Fix-Welle;
   API-Stabilität vs. Sauberkeit). Richtung: Param entfernen oder nutzen (Bucket-Faktor durchreichen
   wo die Signatur ihn erwartet) — Recon im Task.
7. **reserve_port-Harness-Härtung** (AddrInUse-Flake-Klasse in `tests/support/mod.rs`: bind-read-drop
   TOCTOU). Richtung: Port halten bis Spawn ODER Boot-Retry mit Backoff; alle bestehenden e2e
   bleiben inhaltlich unverändert (nur stabiler).
8. **LAN-Revalidierung** (SigV4 ohne Replay-Fenster; access_key `/`-Footgun macht Key nie
   authentifizierbar). Richtung: ±15-Minuten-Skew-Fenster für x-amz-date + Key-Zeichenvalidierung
   (alphanumerisch) bei create/apply; dokumentierte LAN-Trust-Grenze bleibt.

Jeder Task: RED-Test zuerst, wo ein Test die Änderung pinsst (States/Flakes/Zahlen), sonst
Unit-Evidenz + Workspace-Grün. Kein Punkt vermischt sich mit Block A ausser via Rebase.

## Akzeptanz-Kette (gesamter Plan)

1. `scripts/tests/restic_e2e.sh` grün ×2 (backup klein+gross, restore byte-identisch, `restic check` ok).
2. Alle 8 Wartepunkte: benannte Tests grün.
3. `cargo test --workspace --no-fail-fast` grün; `cli_meta_roundtrip.sh` + `s3_clients.sh` grün.
4. Runbook: restic-Abschnitt (Repo-Setup, Fixture-Hinweise, Gap-Erklärungen falls Workarounds) +
   Backlog-Datei abgehakt.
5. Vitest unverändert grün (UI aus Plan 4 untouched).

## Was dem Builder überlassen bleibt

- Fixture-Generierungsdetails (Seed-Strategie, Dateinamen-Schema).
- Ob `restic check` Teil der Suite oder manueller Runbook-Schritt ist (Vorschlag: Suite).
- Reihung der Wartepunkte untereinander (Richtung oben = Risiko, Details im Plan).
- Konkrete Lock-Verifikation (restic `--no-lock`? nein — Lock ist Kern des Backups; Verifikation
  via Parallel-Backup-Versuch im Task).

## Entscheidungen (Stand 2026-12-07)

**Betreiber-entschieden:** Plan 5 = restic (backup+restore; Images/Dumps + Home-Dirs) + alle 8
Wartepunkte in einem Plan · Ansatz A (akzeptanz-getrieben) · Plan 4 zuerst, Plan 5 danach.

**Meine Calls (korrigierbar):** `restic check` als Verifikation (kein Produkt-Feature) ·
Fixture-Defaults (50k×4KiB + 300 MiB, Budget ~10 min) · Part-Fix-Richtung „Part = logisch,
Fragment = Storage" falls Gap bestätigt · Wartungs-Reihung nach Risiko ·
**Item 5 = Variante (b)** (Builder-Check-Fund: `ObjectRegister` trägt keine Manifest-Owner;
Ring-recomputed Hint als Erstversuch statt Register-Format-Änderung — (a) würde die Plan-3-
Register-Invariante brechen) · Rebase-Hinweis für Items 1/3 (Plan 4 bleibt additiv-respektiert).

**Ergebnis (2026-12-07, Task 10):** alle Calls wie umgesetzt — `restic check` in der Suite ·
Fixture-Defaults seeded (50 000 × 4 KiB + 300-MiB-Dump) · Wartungs-Reihung wie gereiht ·
Item 5 = Variante (b) gelandet. Die Part-Fix-Richtung wurde NICHT gebraucht: Gap 2
(`PART_MAX_SIZE` 16 MiB vs. restic-Part-Wahl) ist im Erstlauf refuted (task-1-report §Gap 2) —
`PART_MAX_SIZE`/`FRAGMENT_SIZE` unangetastet.