# Nodaric Plan 5: restic-Backup/Restore + Wartungs-Backlog — Implementierungsplan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** restic `backup`+`restore` läuft gegen den dev-cluster für beide Datenklassen (viele kleine Dateien + grosse Dump-Datei), und die 8 geledgerten Plan-3-Wartepunkte sind abgearbeitet.

**Architecture:** Block A ist akzeptanz-getrieben (Betreiber-Entscheid): echtes restic 0.18.1 (apt) fährt `scripts/tests/restic_e2e.sh`, die Erstlauf-Fehlerliste treibt Product-Fixes in `nodaric-s3`/`nodaric-data`/`nodaric-node`. Block B arbeitet die Wartepunkte ab — zuerst Harness-Härtung (Stabilitätsanker für alle folgenden Review-Zyklen), dann Keyspace-Trennung, Ownership-GC, Freezer-Eskalation, Lock-Eviction, Probe-Optimierung, Param-Migration, LAN-Revalidierung.

**Tech Stack:** Rust (stable via rust-toolchain.toml), axum, tokio, blake3, serde_json; bash (Akzeptanz-Suite); restic 0.18.1 (apt, installiert).

**Spec:** `docs/design-plan5-restic-maintenance.md` (abgenommen 2026-12-07).

**Startbedingung:** Nach Merge von Plan 4 — Branch `feat/restic-maintenance` von main; Spec + dieser Plan als erster Commit auf dem Branch (beide liegen bis dahin untracked auf feat/admin-ui).

## Global Constraints

- `cargo test --workspace` bleibt bei jedem Task grün; **Regressionsanker**: `scripts/tests/cli_meta_roundtrip.sh`, `scripts/tests/s3_clients.sh` (bei Tasks, die `nodaric-s3`/`nodaric-data`/S3-Routen anfassen: `s3_clients.sh` einmal), UI-vitest-Suite grün.
- H1-Invariante: die Orphan-GC bleibt der EINZIGE Chunk-Deleter in Produktionspfaden; kein Wartepunkt öffnet einen Datenverlust-Pfad (Ownership-GC: niemals die letzte erreichbare Kopie löschen — Safety-Test Pflicht).
- G1/Haus-Muster: auth vor Handler-Arbeit; Forward-once retryable 503; neue Routen wie Plan 3/4 verdrahtet.
- **Additivität gegenüber Plan 4** (Builder-Check-Rebase-Hinweis): Items Keyspace-Trennung und Ownership-GC bei Rebase gegen den aktuellen Code erneut prüfen; keine Umbauten an Plan-4-Verträgen.
- Deutsch + Schweiz (kein ß) in Doku/Kommentaren/UI-Texten; englische Identifikatoren.
- Keine bestehende Test-Assertion abgeschwächt oder gelöscht (reserve_port-Härtung macht Tests stabiler, nie lockerer).
- restic-Prerequisite: `command -v restic` im Skript mit klarer deutscher Fehlermeldung (kein stummer Skip).
- Fixture-Defaults (Spec-Call): ~50 000 × 4-KiB-Dateien (seeded, reproduzierbar) + eine 300-MiB-Datei; Suite-Budget < ~10 min; `restic check` als Verifikationsschritt der Suite.

## Review Focus

1. **restic-Locks unter Nebenläufigkeit**: restic lockt via Objekt-Operationen (write-read-verify); ein falsches Consistency-Verhalten corruptiert Repo-State oder blockiert Backups — Pin: Task 1 enthält einen Parallel-Backup-Versuch (zwei restic-Prozesse gegen dasselbe Repo, einer muss den Lock vorfinden/aufgeben können).
2. **Part-Grössen-Fix bricht nicht das Plan-3-Multipart-Vertrag** (`md5-N`-ETag, 5-MiB-Minimum, Session-Zeilen-Codec) — Pin: Task 1 (s3_clients.sh multipart-Pfad grün + neue Unit-Tests für Part→Fragment-Abbildung).
3. **Keyspace-Trennung bricht legitime `/v1/meta`-Nutzung nicht** (Plan-2-CLI-Roundtrip-Script ist Anker) — Pin: Task 3 (`cli_meta_roundtrip.sh` grün + Fence-Tests).
4. **Ownership-GC löscht nie die letzte erreichbare Kopie** (H1) — Pin: Task 4 (Safety-Test: Owner-Set nur auf getötetem Knoten + Nicht-Owner-Kandidat → kein Lösch-Vorschlag).
5. **LAN-Revalidierung (Skew-Fenster) bricht keine SigV4-Clients** (aws/rclone/s3fs-Suite + alte Fix-Datum-Vektoren) — Pin: Task 10 (Suite grün; Vektoren auf dynamische Daten umgestellt, Signatur-Logik unverändert).

---

### Task 1: restic-Akzeptanz-Harness + Fix-Schleife (Block A)

**Files:**
- Create: `scripts/tests/restic_e2e.sh`
- Modify: `crates/nodaric-s3/src/**`, `crates/nodaric-data/src/**`, `crates/nodaric-node/src/**`, `crates/nodaric-meta/src/**` — NUR durch die Fehlerliste getrieben (jeder Fix ein eigener Commit)
- Modify: `docs/runbook-dev-cluster.md` (restic-Abschnitt, am Ende des Tasks)

**Interfaces:**
- Consumes: dev-cluster (`scripts/dev-cluster.sh`), `nodaric bucket create`, `nodaric s3-user create`, S3-Oberfläche (Plan 3), restic 0.18.1 (apt).
- Produces: `scripts/tests/restic_e2e.sh` (grün ×2); Gap-Liste im Report (jeder Gap: Symptom, Wurzel, Fix, Test); Part→Fragment-Modell (falls Gap 1 bestätigt).

- [x] Step 1: Skript schreiben (House-Style: `set -euo pipefail`, any-cwd, Cleanup-Trap, bounded polls, Log-Dump bei Timeout): dev-cluster fresh → Bucket + S3-User via CLI → Fixture-Erzeugung (seeded: 50k×4KiB im Baum `home/…` + 300-MiB-Datei `dump.img` in `mktemp`-Verzeichnis) → `restic init` + `backup` ×2 + `snapshots` + `restore` nach Temp → Byte-Vergleich (sha256-Listen diff) → `restic check` → **Parallel-Backup-Versuch** (Review-Focus 1).
- [x] Step 2: Ersterlauf gegen den gelandeten Stand → Fehlerliste Vollständig in den Report (erwartete Klassen aus Recon: `PART_MAX_SIZE=16 MiB` vs restic/SDK-Part-Wahl; aws-chunked/Checksummen-Header-Toleranz; List-Konsistenz/Forwarding auf Followern; Lock-Flow; ETag-Quoting — bestätigt/refutiert JEWEILS mit Beweis).
- [x] Step 3: Fix-Schleife: jeder Gap → Product-Fix MIT Test (Unit wo möglich, e2e wo HTTP-level nötig); Part-Fix-Richtung bei Bestätigung: **Part = logische Einheit, Fragment = 16-MiB-Storage-Einheit** (UploadPart fragmentiert intern; Session-Zeile: Part → Fragment-Hashes; Manifest/Complete bleiben fragment-basiert) — Spec-Call; Fragment-Grösse NICHT ändern (Plan-3-Invariante). Keine Client-Flag-Workarounds (ausser dokumentiert unvermeidbar + Runbook).
- [x] Step 4: `bash scripts/tests/restic_e2e.sh` grün **×2**; `cargo test --workspace --no-fail-fast` grün; `s3_clients.sh` einmal grün (Multipart-Vertrag).
- [x] Step 5: Runbook-Abschnitt restic (Repo-Setup, Fixture, Gap-Erklärungen/Workarounds falls nötig) + Commit `docs(plan5): restic runbook`.

### Task 2: reserve_port-Harness-Härtung (Stabilitätsanker)

**Files:**
- Modify: `crates/nodaric-node/tests/support/mod.rs` (reserve_port ~Zeile 97-102: bind-read-drop TOCTOU)
- Test: keine neuen Tests (Härtung); Evidenz = Stabilitätsnachweis

**Interfaces:**
- Consumes: bestehende e2e-Suiten (meta_e2e, data_e2e, s3_*_e2e, rebuild_e2e …).
- Produces: stabilere `reserve_port`/Boot-Helfer für alle folgenden Tasks.

- [x] Step 1: Direction festlegen (Builder-Check hat die Gabel geklärt: **Harness-seitig**, Produktions-Startup bleibt fail-fast): reservierte Listener bis kurz vor Spawn halten ODER Boot mit Backoff-Retry — Recon im Task, Entscheidung + Begründung in den Report.
- [x] Step 2: Implementieren; alle bestehenden e2e-Dateien inhaltlich UNVERÄNDERT (nur Helper).
- [x] Step 3: Stabilitäts-Evidenz: die drei flake-anfälligsten Suiten (`meta_e2e`, `data_e2e`, `s3_bucket_e2e`) je **3×Volllauf** ohne AddrInUse — Zahlen in den Report; `cargo test --workspace` grün.
- [x] Step 4: Commit `test(harness): reserve port stability`

### Task 3: Keyspace-Trennung `/v1/meta` ↔ Objekt-Register

**Files:**
- Modify: `crates/nodaric-meta/src/api.rs` (public-Handler), ggf. `crates/nodaric-meta/src/object.rs` (Fence-Helper)
- Test: `crates/nodaric-node/tests/meta_e2e.rs` oder neue `keyspace_fence_e2e.rs`

**Interfaces:**
- Consumes: Plan-3-S2-Fund (Meta-Tampering → Register-Zeilen klonen → GC-relevante Zustände); `!uploads`-Sperre als Analogon (api.rs-Präfix-Block); ObjectRegister-Codec.
- Produces: `/v1/meta`-API kann Objekt-Register-Zeilen weder schreiben noch lesen noch löschen.

- [x] Step 1: Recon + Richtungs-Entscheidung in den Report (Controller-Vorabannahme: **Value-Level-Fence** — `/v1/meta`-Writes lehnen Values ab, die als `ObjectRegister` parsen (code `register_keyspace`), Reads/Deletes von Register-förmigen Zeilen ebenso; KEIN Key-Migration nötig, Alt-Zeilen sind sofort gefenced; falls Recon zwingt: Entscheidung + Begründung, dann umsetzen).
- [x] Step 2: RED: e2e/unit — `/v1/meta/put` mit Register-förmigem Value → 400 `register_keyspace`; `/v1/meta/get` auf eine Register-Zeile → 404/400 (Fence); `/v1/meta/delete` analog; Data-Plane-Put bleibt unberührt (Put→Get→Register intakt); `!uploads`-Sperre unverändert.
- [x] Step 3: Implementieren → grün; `bash scripts/tests/cli_meta_roundtrip.sh` grün (legitime Meta-Nutzung bricht nicht); `cargo test --workspace` grün.
- [x] Step 4: Commit `feat(meta): fence object register keyspace from public meta api`

### Task 4: Ownership-aware GC (Klasse 4)

**Files:**
- Modify: `crates/nodaric-meta/src/gc_chunks.rs` (Referenz-/Owner-Modell), `crates/nodaric-data/src/**` (Stat-Quellen wo nötig)
- Test: gc-Unit + `data_e2e`/`rebuild_e2e`-Erweiterung

**Interfaces:**
- Consumes: Manifest-Owner-Sets (`entry.owners`), committete Members (`local_shard_map`), bestehender Referenz-Scan + Grace + `max_age_ms` (T7/T12/T14-Muster); Klasse-4-Doku im Runbook (runbook-dev-cluster.md:433-435).
- Produces: GC reclaimt Kopien auf Knoten N, wenn N kein Owner des referenzierenden Chunks ist UND Sicherheitsregel erfüllt; Referenz-Scan bleibt Vorrang (H1).

- [x] Step 1: Sicherheitsregel festhalten (Vorabnahme, im Task verfeinerbar): Löschung von N's Kopie nur wenn (a) Chunk von einem lebenden Manifest referenziert wird, (b) N ∉ `entry.owners` des referenzierenden Manifests, (c) **mindestens ein Owner ∈ committete Members** (die Kopie ist also nicht die letzte erreichbare) — Grace bleibt Pflicht.
- [x] Step 2: RED: Unit — Nicht-Owner-Kopie auf entferntem/ersetztrem Knoten wird nach Grace reclaimt; **Safety-Test**: Owner-Set nur auf totem Knoten → KEIN Lösch-Vorschlag; Referenz-Scan bleibt Vorrang (Chunk nur auf N, N nicht Owner → bleibt).
- [x] Step 3: Implementieren → grün; Runbook-Klasse-4-Abschnitt aktualisieren (was jetzt eingesammelt wird); `cargo test --workspace` grün.
- [x] Step 4: Commit `feat(meta): ownership-aware chunk gc`

### Task 5: GC-Freezer-Eskalation

**Files:**
- Modify: `crates/nodaric-meta/src/gc_chunks.rs` (Zähler), `crates/nodaric-node/src/http.rs` (Status-Feld)
- Test: gc-Unit + Status-e2e

**Interfaces:**
- Consumes: bestehender Warn-Loop bei dauerhaft verlorenem Manifest (warn alle 10 s, kein Alert — Plan-3-T7-M1); `/v1/status`-Feld-Muster.
- Produces: `gc_health`-Feld im Status (z.B. `{consecutive_failures, last_error, frozen_since_ms?}`) + Runbook-Watch-Eintrag; kein Alerting-System.

- [x] Step 1: RED: Unit — Nfailed Sweeps → Zähler steigt; Status-Feld spiegelt Zähler + letzte Fehlerursache; Erholung nach erfolgreichem Sweep setzt Zähler.
- [x] Step 2: Implementieren → grün; Runbook-Watch-Zeile (Was bedeuten die Felder, was zu tun ist); `cargo test --workspace` grün.
- [x] Step 3: Commit `feat(meta): gc freezer escalation status`

### Task 6: Session-Lock-Eviction

**Files:**
- Modify: `crates/nodaric-node/src/http.rs` (~Zeile 2383: Session-Mutex-Map, `shortcut:`-Kommentar)
- Test: s3_multipart_e2e-Erweiterung oder Unit

**Interfaces:**
- Consumes: bestehende Per-Session-Mutex-Map (T13-Concurrency-Fix); Session-Lebenszyklus (complete/abort/sweep aus T12).
- Produces: Map-Eviction bei Session-Ende + Idle-TTL (Test-Seam); Eviction kann keinen laufenden Part-UploadENTfernen (Lock wird erst frei wenn kein Holder).

- [x] Step 1: RED: Unit/e2e — nach complete/abort/sweep ist der Map-Eintrag weg; Idle-TTL-Seam entfernt verwaiste Einträge; parallele UploadParts auf LIVE-Session serialisieren weiterhin (bestehende Tests grün).
- [x] Step 2: Implementieren → `shortcut:`-Kommentar durch echten Mechanus ersetzt; `cargo test -p nodaric-node --test s3_multipart_e2e` + workspace grün.
- [x] Step 3: Commit `fix(node): session lock eviction`

### Task 7: Manifest-Probe-Optimierung

**Files:**
- Modify: `crates/nodaric-data/src/write.rs` (`fetch_manifest_for_read` ~Zeile 1012)
- Test: data-lib-Unit (Fake-Node-Liste wie `manifest_fetch_findet_nicht_owner_traeger`)

**Interfaces:**
- Consumes: `placement::place()` + `keyspace_token` (Plan-3-T3); All-Knoten-Probe (drift-tolerant, Fix-Welle-B1).
- Produces: Ring-recomputed **nicht-authoritativer Hint** (Erstversuch) vor All-Knoten-Probe; Fallback unverändert (Spec-Call: Variante (b), Builder-Check).

- [x] Step 1: RED: Unit — Hint-Owner wird ERST geprobt (Probe-Reihenfolge pinbar via Fake-Listener/Counter); Carrier nur ausserhalb des Hints trotzdem gefunden (Fallback, existierender Drift-Test bleibt grün).
- [x] Step 2: Implementieren → grün; `cargo test -p nodaric-data --lib` + workspace.
- [x] Step 3: Commit `perf(data): manifest probe owner hint`

### Task 8: `_replication`-Param-Migration

**Files:**
- Modify: `crates/nodaric-data/src/write.rs` (~Zeile 677: ungenutzter `_replication`-Parameter)
- Test: Compile + bestehende Tests (keine Verhaltensänderung)

**Interfaces:**
- Consumes: Fix-Welle-Concern 1 (API-Stabilität vs Sauberkeit).
- Produces: aufgeräumte Signatur — Vorabnahme: **Parameter entfernen** (internes Crate, keine externen Konsumenten), falls Recon keinen echten Caller-Fund; sonst durchreichen mit Test.

- [x] Step 1: Recon (Caller grepen) → Entscheidung in den Report.
- [x] Step 2: Entfernen oder Durchreichen + `cargo test --workspace` grün (Verhalten unverändert — kein neuer Test nötig wenn Remove; wenn Durchreichen: Faktor-Threadings-Test).
- [x] Step 3: Commit `refactor(data): drop unused replication param` (oder `refactor(data): thread replication param`)

### Task 9: LAN-Revalidierung (SigV4-Skew + Key-Validierung)

**Files:**
- Modify: `crates/nodaric-s3/src/sigv4.rs` (~Zeile 145: keine Date-Freshness), `crates/nodaric-s3/src/users.rs` / Config-Apply (access_key-Zeichen), `crates/nodaric-config/src/lib.rs` (S3User-Apply-Validierung)
- Test: sigv4-Unit (skew), s3-user/config-Unit, s3_clients.sh-Anker

**Interfaces:**
- Consumes: Plan-3-T8-Minors (kein Replay-Fenster; `/`-Footgun bei access_keys).
- Produces: ±15-Minuten-Skew-Fenster für `x-amz-date` (ausserhalb → 403 `RequestTimeTooSkewed`); access_key-Zeichenvalidierung (alphanumerisch) bei create/apply; dokumentierte LAN-Trust-Grenze bleibt.

- [x] Step 1: RED: Unit — Signatur mit Datum ±16 min → 403 RequestTimeTooSkewed; ±10 min → ok; **bestehende Fix-Datum-Vektoren (20200101) auf dynamisches Datum umstellen** (Signatur-Logik unverändert — Test-Adaption, keine Schwächung, im Report begründen); access_key mit `/` → 400/Apply-Reject.
- [x] Step 2: Implementieren → `cargo test -p nodaric-s3` + `bash scripts/tests/s3_clients.sh` grün (aws/rclone/s3fs nutzen aktuelle Zeit — unverändert) + workspace grün.
- [x] Step 3: Commit `feat(s3): sigv4 skew window and key validation`

### Task 10: Doku + Backlog-Abholung + Finalverifikation

**Files:**
- Modify: `docs/runbook-dev-cluster.md` (Wartungs-Abschnitt: gc_health, Ownership-GC-Verhalten, LAN-Grenzen), `docs/plan4-backlog.md` (alle Punkte abgehakt → Verweis auf diesen Plan), `docs/plans/2026-12-05-…`/dieser Plan (Checkboxen)
- Modify: keine Code-Dateien

**Interfaces:**
- Consumes: Tasks 1-9.

- [x] Step 1: Runbook-Wartungs-Abschnitt + Backlog-Datei aktualisieren (Jeder der 9 Punkte: erledigt-Verweis + ein Satz Was geändert wurde).
- [x] Step 2: Finalverifikation: `cargo test --workspace --no-fail-fast` · `bash scripts/tests/cli_meta_roundtrip.sh` · `bash scripts/tests/s3_clients.sh` · `bash scripts/tests/restic_e2e.sh` · UI-vitest · `grep -rn 'ß' crates/ ui/src scripts/ docs/runbook-dev-cluster.md docs/design.md` = 0 (Plan-/Spec-Doku ist ausserhalb des Scopes — sie zitiert die Regel selbst und duerfte daher nie an ihr scheitern; Self-Quotes im Report notieren) · `cargo fmt --all -- --check`.
- [x] Step 3: Alle Checkboxen dieses Plans ticken (nur gelandete Arbeit); Commit `docs(plan5): runbook, backlog done, final verification`.

---

## Abschluss

Plan 5 gilt als erfüllt, wenn: `restic_e2e.sh` grün ×2 (backup klein+gross, restore byte-identisch, `restic check` ok, Parallel-Lock-Versuch dokumentiert), alle 8 Wartepunkte benannte Tests grün, alle Suites/Anker grün, Runbook aktuell, Backlog abgehakt.