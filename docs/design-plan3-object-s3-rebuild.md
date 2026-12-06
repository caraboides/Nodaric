# Nodaric Plan 3: Objektdatenebene, S3-Oberfläche und automatischer Rebuild

- **Status:** Umgesetzt mit Amendement (Entwurf/Brainstorming mit Betreiber, 2026-12-05; Amendement s. Abschnitt D)
- **Umfang:** Ein Plan, vier Abschnitte (A–D), implementiert als nummerierte Tasks im bestehenden Subagent-driven-Verfahren
- **Grundlage:** `docs/design.md` (Systemspezifikation, Entscheidungen E1–E18), Plan-2-Ledger (`.superpowers/sdd/`, merged als PR #2)

## Zweck

Der Betreiber will nach Plan 3 zwei konkrete Dinge tun können:

1. `aws cp` funktioniert gegen den dev-cluster (hochladen und herunterladen, auch grosse Dateien).
2. Ein `s3fs`-Mount funktioniert für tägliche Dateisystem-Zugriffe.
3. `rclone` funktioniert als dritter Client (Betreiber-Entscheid 2026-12-05: in Plan 3, akzeptiert).
   `restic` ist bewusst verschoben (Betreiber-Entscheid: ignorieren; Anti-Ziel-Milderung: rclone
   deckt Bulk-Deletes und Listing-Kanten ab, restic folgt als eigener Plan nach Plan 3).

Alles darunter (Chunk-Plane, Manifeste, Multipart, S3-Gateway, Rebuilder mit sichtbarem
Admin-Panel) dient diesem Ziel. Die Metadaten-Ebene aus Plan 2 steht bereits: linearisierbare
Range-Shards, Multi-Raft, Auto-Split, Orphan-GC, Replace, Crash-Matrix grün.

## Ziele

1. Vertikaler Datenpfad: S3-Gateway (SigV4, XML, Streaming) → Objekt-/Manifest-Schicht → replizierte Chunks auf Nodes mit Daten-Gewicht.
2. Multipart sofort vollständig (Initiate, UploadPart, Complete, Abort, ListParts) — kein Nachtrailen.
3. Bucket-API-Fläche schliesst die Plan-2-Schuld: HTTP-Endpoints, CLI, Status-Feld, Leere-Regel (409) samt der verlegten Mappings.
4. Automatischer Rebuilder-Daemon (Betreiber-Entscheid: Variante 2), plus Admin-Web-UI: Knoten als Ring, animierte Datenflüsse von wo nach wo, Bandbreite pro Fluss, Fortschritt und ETA bis Abschluss.

## Nicht-Ziele

- Kein volles AWS-IAM (steht schon in `design.md`): keine Bucket-Policies, Rollen, STS. Auth = Access Key + Secret (SigV4), Verwaltung über CLI.
- Keine Objekt-Versionierung, kein Object-Lock, keine Lifecycle-Regeln, keine Cross-Region-Replikation.
- Keine objektübergreifende Deduplizierung (E12) und kein Erasure Coding: Replikation bleibt das Mittel.
- Kein Rack-/Zonen-Failure-Domain-Modell (nur vorbereitet, sobald Rack-Information existiert — `design.md`).
- Keine Mehr-Item-Transaktionen; ein Commit betrifft genau ein Objekt bzw. eine Bucket-Zeile.

## Anti-Ziele

Wie in `design.md`: Datenverlust bei korrekt konfiguriertem Replicationsfaktor ist ein Fehlschlag —
ebenso wie ein Node-Ausfall, der *Lesen* stoppt. Zusätzlich gilt für Plan 3:

- Ein abgebrochener oder nie abgeschlossener Multipart-Upload darf niemals zu unsichtbaren, aber gezählten Rest-Chunks führen, die Storage auffressen (Orphan-GC Pflicht).
- Der Rebuilder darf den Schreibpfad nicht erwürgen (Bandbreiten-Deckel, Priorität: Writes > Reads > Rebuild).
- Die UI ist strikt read-only (Bestandsschutz aus `design.md`).

## Constraints

- Jede bestehende Zusage bleibt: Plan-1- und Plan-2-Tests bleiben grün unverändert; Gate G1 (alle internen Cluster-Routen hinter Secret) gilt weiter und wird auf die neuen Daten-Routen erweitert.
- Bestehende Primitive werden wiederverwendet statt neu gebaut: Meta-SM (`client_write`, Snapshot), raftbase-HTTP (`RaftHttpState`, `X-Nodar-Raft`), Store-Tabelle (`SM_TABLE`-Muster für neue Domänen), `strict_query_string`, applied-Poll (`wait_all_applied`), Watcher/Mapperneuerung (≤ 2 s), `split_guard`-Muster für Admin-Seams.
- Zahlen aus `design.md` sind verbindlich: 16-MiB-Chunk, r ≥ 3 (kein r=2), ACK erst wenn alle r Replikate fsync-bestätigt haben (`PutObject` 200 danach), 503 statt unterrepliziertem Schreiben, Quorum = Mehrheit von r.
- Deutsch/Schweiz in Doku/Kommentaren; englische Identifikatoren; Schweizer Rechtschreibung ohne Eszett-Ligatur.

## Ansätze

### Struktur: ein Plan, vier Abschnitte — gewählt

| Ansatz | Trade-off | Urteil |
|---|---|---|
| **Ein Plan mit vier Abschnitten** (gewählt) | Ein Dokument, ein Ledger; Abschnitt-Reihenfolge erzwingt Abhängigkeiten; gross, aber der bewährte Takt (Plan 2: 18 Tasks) hat funktioniert | Gewählt vom Betreiber |
| Zwei Pläne (Objekt+Gateway zuerst, Rebuilder+UI später) | Kleinerer erster Release-Zyklus; Risico: UI-Telemetrie wächst zweimal, Fundamente doppelt geplant | Verworfen: Abschnitt D lebt direkt von Telemetrie aus A/B |
| Vertikaler Mini-Slice ohne Multipart zuerst | Schnellster demo-fähiger Stand | Vom Betreiber verworfen („sofort multipart") |

### Abschnitt-Reihenfolge und Begründung

A → B → C → D. A (Chunk-Plane) ist das Fundament; B setzt Gateway + Multipart darauf; C schliesst
die Schulden aus Plan 2, die B zwingend braucht (CreateBucket-Serialisierung, Buckets mit Faktor r);
D baut Rebuilder + UI auf A+B+C auf. Innerhalb eines Abschnitts bleiben Task-Details dem Plan
(vgl. Plan-2-Format) vorbehalten.

## Design: A — Chunk-Plane (Objekt-/Manifest-Schicht)

### Adressierung und Ablage

- Objekt-Register liegt in der Meta-Ebene (bestehende Shard-SM): Schlüssel = `bucket ++ [0] ++ objectKey`, Wert = `{size, etag, manifest_hash, mtime, content_type?}` (`mtime` = Erstellungs-/Überschreibzeit in ms seit Epoch, `content_type` optional; Builder-Check-Fund: ohne Last-Modified degradiert s3fs beim Attribut-Caching; die Felder bleiben klein und damit mit E11 vereinbar).
- Manifest selbst ist ein unveränderlicher Content-Chunk (BLAKE3-des-Manifest-Inhalts): geordnete Liste `{offset, len, blake3, owners[NodeId; r]}`. Besitzer werden bei Platzierung festgehalten (E13), nicht zur Laufzeit aus dem Ring berechnet.
- Chunks liegen pro Objekt gebildet (nicht global dedupliziert, E12): Löschen eines Objekts löscht genau seine Chunks inkl. Manifest.
- Chunk-Daten landen nur auf Nodes mit Daten-Gewicht, Replikate disjunkt (E18).

### Schreibpfad (`PutObject`/UploadPart intern)

1. Gateway entpackt den Body als Stream in 16-MiB-Fragmente, BLAKE3 während des Transfers.
2. Pro Fragment: HTTP-POST an die r Ziel-Nodes (Platzierung via Token-Ring-Hinweis, disjunkt); jede Seite schreibt in eigenen Chunk-Vorrat, fsync, antwortet mit Hash. **ACK nur wenn alle r bestätigt** — wie Plan-2-Regel, hier explizit aus `design.md:177`.
3. Part-Metadaten (Offset, Länge, Hash, Owner) kommen in die Upload-Session (bei Multipart) bzw. direkt ins Manifest (einteilig).
4. Complete: Manifest-Chunk bauen, selbst r-fach replizieren, dann **ein einziger** `client_write` auf der Meta-Gruppe aktualisiert das Objekt-Register (linearisierbar wie Plan 2; Register ist die einzige Wahrheit).

### Lesepfad

- `GetObject`: Owner-Set aus Manifest; Lesen von einem gesunden Replikat; weichen Replikat-Ausfall → Fehler an den Client, Reparatur übernimmt D. Bei Meinungsverschiedenheit zwischen Replikaten entscheidet die Mehrheit von r (`design.md` Entscheid #18).
- Chunks werden nie umbenannt; Rebalancing verschiebt nur future writes (Ring „dient als Hinweis für Reparatur und Neuplatzierung", `design.md:160`).

### Orphan-GC (Anti-Ziel-Deckung)

Chunks ohne überlebenden Zeiger entstehen in vier Fenstern: verlorene Session-Zeile nach fsync,
nicht committetes Register-Commit nach Manifest-Replikation, unterbrochenes `DeleteObject` nach
Register-Löschung, und Überschreiben (altes Manifest + alte Chunks). Mechanismus (Builder-Check-Triage,
selbst entschieden): **lokaler Chunk-Inventar-Scan pro Daten-Node + periodischer Abgleich gegen
Register-/Session-Zeilen** — pro Chunk prüft der Node, ob irgendein Register-Wert (Manifest) oder eine
lebende Upload-Session ihn referenziert; nicht referenziert über ein Gnadenfenster (Vorschlag: 1 h)
→ frei geben. Kein Write-Ahead-Intent auf dem Schreibpfad (Write-Amplification unverhältnismässig für
dieselbe Garantie); Chunk-Schlüssel sind per Objekt gebildet (E12), was den Abgleich erlaubt.

### Neue interne Routen (G1-artig abgesichert)

- `/v1/data/{chunk-hash}` POST (Fragment einsagen + fsync + Bestätigung), GET (Download für Leser UND für Rebuilder-Quellen), DELETE (GC/Replace). Absicherung: eigenes Secret im `[raft]`-Stil (Daten-Geheimnis) oder Wiederverwendung — Builder-Entscheidung, dokumentiert.
- Alle Routen folgen dem `verify_secret`-Prologue-Muster; keine Route erreichbar ohne Secret vor Handle-Kontakt (G1-Erweiterung um Daten-Routen).

### Offene Punkte für den Builder (dokumentiert, nicht betrieben-entscheidend)

- Chunk-Vorratslayout auf Disk (ein File pro Chunk vs. Segmentsdateien mit Index): Builder-Wahl, Ausrichtungs- und Crash-Verhalten massgebend.
- Backpressure/Limits pro Verbindung und Request-Body-Grössengrenzen.
- exaktes Payload-Format der Bestätigung (Hash + Pfad + fsync-Dauer für Telemetrie).

## Design: B — S3-Oberfläche (Gateway)

### Operationen (verbindlich aus `design.md:213-223`)

`PutObject`, `GetObject` (inkl. Range), `HeadObject`, `DeleteObject`, `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets`, `ListObjectsV2` (prefix, delimiter, continuation-token), Multipart (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`), `CopyObject`. Path-Style-Addressing genügt für die Ziel-Clients.

### Multipart-Session-Registry

Upload-State liegt in der **Meta-SM** unter reserviertem Präfix `!uploads/` (linearisiert, snapshottbar, repliziert — gratis aus Plan 2): pro `(bucket, key, uploadId)` eine Zeile mit Phase, Parts `{partNumber → offset, len, hash, owners}`. Grund: Gateway-Requests treffen beliebige Nodes; Session muss clusterweit sichtbar und atomar komplettierbar sein. Complete liest die Session, verifiziert alle Parts (Hash gegen Chunk-Store), baut Manifest, committet Register — alles idempotent wiederholbar (gleicher Complete-Call = gleiches Resultat).

- **Abbruch/Säuberung**: `AbortMultipartUpload` markiert Session verworfen und gibt Part-Chunks frei; ein Sweeper erledigt vergessene Sessions (> Konfigurationsschwelle, Vorschlag 24 h) — Pflicht-GC je Anti-Ziel.
- `ListParts` liest die Session-Zeile.

### ETag-Regeln

Einteilig: MD5 des Inhalts. Multipart: `md5-N` (N = Anzahl Parts), wie S3-Standard — Required von aws cli/rclone-Kompatibilität.

### SigV4-Authentifizierung (Builder-Design, Betrieb folgt Standard)

Transport: **plain HTTP** (Betreiber-Entscheid 2026-12-05) — konsistent zu Plan 2, LAN-/DC-Vertrauen
wie beim raft-secret; TLS bleibt explizit verschoben (dann Zertifikatsprovisionierung + Endpoint-Schema
+ Runbook-Änderung als eigener Schritt). Zugriff bleibt auf LAN-Interfaces beschränkt.

Access Key + Secret, erzeugt via `nodaric s3-user create [--access-key …]`; Persistenz als Raft-Config-Commits (Linearisierung + Replikation gratis). SigV4-Validierung nach AWS-Spec (Canonical Request, Signing Key aus Secret + Datum + Region constant-time-Vergleich). Secret muss im Klartext vorliegen (Signaturberechnung); Vertrauen = LAN-Cluster wie raft-secret. Kein vollständiges IAM (Non-Goal).

Zusatz-Operation: `GetBucketLocation` (von aws cli und s3fs aufgerufen; fehlte in der Ops-Liste von
`design.md` — Builder-Check-Fund, trivial: immer `us-east-1`-Antwort oder Cluster-Default).

### Mapping-Tabelle (Plan-2-Schulden, Abschnitt C greift sie auf)

`AddBucket`/`RemoveBucket` bekommen HTTP (`/v1/config/buckets`), CLI und Status-Feld; Leeres-Bucket-Löschen → 409. Existing ok=false-Mappings: DropShard → 404, dupliziertes Bucket → 409, Split-Kollision → Alarm (Ledger-notiert seit T6).

## Design: C — Buckets und Plan-2-Schulden

- Bucket-Register-HANDLINGSflächen: `PUT/DELETE /v1/buckets/{name}` (S3-Semantik, serialisiert via Config-Client-Write — CreateBucket-Serialisierung war Garage-Kritikpunkt), Owner/Faktor r pro Bucket (Default 3, Validierung ≥ 3 und ≤ Daten-Gewichts-Nodes).
- `ListBuckets`/`HeadBucket` lesen das Register.
- Reason-String-Kopplung (T9/T6-Ledger) wird abgelöst: stabiles `code`-Feld auf `ConfigResponse`, Mappings daraus (DropShard 404 etc.).
- Status/UI: Buckets mit Faktor und Objektzahl (aus Shard-Zählern, näherungsweise während Rebuild — `design.md:232`).
- Klasse-4-Residuen (Zeilen entfernter Knoten lebender Gruppen): Rebuilder/Replace bekommt Daten-Äquivalent (Chunks auf retired nodes wandern weg), sonst Ledger-Update.

## Design: D — Rebuilder + Admin-UI

### Daemon (Variante 2, Betreiber-Entscheid)

- **Koordinator** auf dem Config-Leader (Muster planner): periodisch Scan „welche Manifest-Owners fehlen / sind tot?" anhand der Mitgliedschaft + Dead-Node-Cache (Plan 1). Output: Rebuild-Jobs `{chunk, missing_owner, quelle(alles gesunde Replikat), ziel(Ring-Hinweis, disjunkt)}`.
- ~~**Worker** auf jedem Daten-Node: zieht fehlende Replikate von der Quelle (existiert die Chunk-Route schon aus A), liefert Fortschritt + Bandbreite zurück.~~ **Amendement (Umsetzung):** der Worker-Pass laeuft auf dem Config-Leader wie die Erkennung — der Koordinator holt vom Source und schiebt zum Ziel-Node (Push), Fortschritt + Bandbreite zurueck (runbook-dev-cluster.md «Node-Tod»).
- **Scheduler**: ein Job pro Ziel-Node gleichzeitig, Bandbreiten-Deckel konfigurierbar (`[data]`-Konfigurationsabschnitt, Default Vorschlag: 200 MiB/s Aggregate), Priorität Writes > Reads > Rebuild, Jobs überleben Node-Restarts als persistierte Queue.
- Fertig = Ziel-fsync + Bestätigung + (falls nötig) Manifest/Owner-Update — Manifeste sind unveränderlich: neue Besitzerliste nur via neuem Manifest-Chunk + Register-Commit (**achtung**: Rebuild ändert Owner-Set ⇒ Manifest-Version 2; Alt-Manifest wird referenziert bis kein Replikat es mehr braucht — Builder Detailsolution nötig, Vorschlag: Append-new-manifest mit `prev`-Verweis).

### Telemetrie + UI (read-only)

- JSON unter `/api/v1/rebuild` auf dem Koordinator (andere Nodes liefern Pointer): aktive Jobs mit `von → nach`, Bytes, MB/s, Prozent, ETA, Status; Historie der letzten abgeschlossenen Runs.
- Admin-SPA (React/CoreUI, bestehend): neue Seite „Rebuild": **Knoten als Ring** (Position = Keyspace-Token-Reihenfolge, `design.md:122`), Flussoverblendung von→nach mit Animationsrichtung, Farbcodierung (aktiv/wartend/fertig), Flow-Tabelle mit Bandbreite + Gesamtfortschritt + ETA. Polling ~2 s wie Rest des SPA. Admin-Token-Schutz bleibt wie bestanden.
- Bestehende Statusfelder (shards, config_leader, meta_stats) bleiben additiv.

### Akzeptanz Kette (gesamter Plan)

1. `scripts/tests/` erhält einen bash-E2E: dev-cluster hoch, `aws s3 cp` kleines + **grosses** (> 16 MiB, multipart) File rein und raus, Checksummen-Check via `md5`/BLAKE3.
2. s3fs-Mount-Test (wo möglich headless/ci-tauglich via fuse-overlay; sonst manueller Runbook-Schritt mit dokumentierter Erwartung).
3. rclone-Smoke-Test (Betreiber-Entscheid): dev-cluster als rclone-Remote (`s3`-Provider, path-style), Copy + List + Bulk-Delete; im bash-E2E oder als eigener Test, Budget-entscheid im Plan.
4. Rebuilder-Übung: Node töten, Panel zeigt Job mit Fluss + ETA, Replacement fertig, Objekt lesbar, kein Datenverlust (Crash-matrix-Stil aus Plan 2).
5. **Nicht Teil von Plan 3**: restic-Kompatibilität (explizit verschoben, siehe Ziele).

## Was bleibt dem\Builder überlassen

- Disk-Layout der Chunks, Segmentgroesse, CRC/Checksummen-Strategie intern.
- Exakte Signatur der Daten-Routen und Secret-Management-Details innerhalb der G1-Doktrin.
- Manifest-Versionierung beim Owner-Wechsel (Vorschlag oben, muss crash-sicher sein).
- Granularität der UI-Animation (sinnvoll: CSS/Pfad-Interpolation, keine Libraries neu einführen wenn CoreUI reicht).

## Betriebliches

- Runbook-Erweiterung (`docs/runbook-dev-cluster.md`): s3fs-Konfiguration, S3-Key-Verwaltung, Rebuild-Panel-Beschreibung, was passiert bei Node-Tod (Fenster bis Rebuilder eingreift).
- Konfiguration: neuer `[data]`-Abschnitt (Bandbreiten-Deckel, GC-Schwellen), `[raft]` bleibt strukturell wie in Plan 2.