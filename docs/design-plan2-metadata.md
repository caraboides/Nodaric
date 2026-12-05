# Nodaric — Design Plan 2: Metadaten-Ebene

- **Status:** Entwurf zur Freigabe
- **Datum:** 2026-12-02
- **Vorlage:** `docs/design.md` (Systemdesign), gebaut auf Plan 1 (`main`)

## Zweck

Die Metadaten-Ebene macht das Design-Versprechen einlösbar: Objekte
(Bucket + Pfad + Metadaten) liegen konsens-repliziert in einem **geordneten
Keyspace mit Range-Shards und Multi-Raft** — von Anfang an shards-fähig, damit
Prefix-Listen, Schreiblast und Store-Grösse über die ganze Clustergrösse
(3–1000 Nodes) verteilt sind statt an einer Gruppe zu hängen.

## Akzeptanzkriterien (Plan 2 fertig = alle erfüllt)

1. Drei echte Node-Prozesse bilden 2+ Range-Shards; ein Write auf Key X landet in der Gruppe, deren Range X enthält; die `ShardMap` in der Config-Gruppe ist die einzige Quelle für Range→Replikate.
2. Prefix-`list(prefix, delimiter?, cursor?)` liefert sortierte Einträge über
   alle betroffenen Shards, pro Shard snapshot-konsistent, global
   nicht-snapshot-konsistent (wie S3).
3. Linearisierbare Point-Reads. Schreib-Antwort folgt der Spec (`design.md`
   Entscheidungen 3/14): Commit auf Mehrheit, **Antwort erst nach apply+fsync auf
   allen drei Replikaten** (Timeout 2 s → 503). Abhängig von AC3: ein Kill eines
   Nodes lässt Writes auf Shards **ohne** seinen Replica unbeeinträchtigt
   weiterlaufen (Leaderwechsel automatisch); Shards **mit** betroffenem Replica
   antworten 503 bis zum Rejoin — kein Datenverlust, kein Commit im
   unterreplizierten Zustand. Rejoin nach Neustart stellt volle
   Schreibbarkeit wieder her.
4. Shard-Split: ein Range wird bei Grösse/Schreibdruck geteilt; während des
   Splits sind Writes auf den Bereich kurz (ms) blockiert, Reads weiter möglich;
   danach liegen beide Shards auf (überlappend erlaubten) Replikaten.
5. Persistenter Raft-Log + State-Machine: Kill -9 eines Nodes, Neustart, keine
   committeten Writes verloren, keine manuelle Wiederherstellung nötig.
6. `scripts/dev-cluster.sh` zeigt die Metadaten-Dienste zusätzlich an; ein Debug-CLI (`nodaric meta put/get/list`) bedient die Ebene direkt.

## Nicht-Ziele in Plan 2

- Kein S3-HTTP-Frontend, keine Chunks/Datenpfad (Plan 3).
- Kein Learner-basiertes Rebalancing über Node-Grenzen (nur Split/Merge-Grundpfad).
- Keine Verschlüsselung at rest, kein TLS (wie bisher).

## Bausteine

### 1. Keyspace und Keyform

`MetaKey = bucket + \0 + pfad` (byteweise sortiert; `\0` trennt, da in Pfaden
per S3-Regel OK aber bucket-Namen kein `\0` enthalten). Range-Grenzen sind
`MetaKey`-Bytestrings. Shard-ID = u64 aus BLAKE3 der Range-Startgrenze (zur
Initialzeit).

### 2. Multi-Raft-Gruppen

- Crate-Aufteilung: `nodaric-meta` (neues Crate) mit ShardGroup-Logik;
  `nodaric-config` hält die `ShardMap`.
- Pro Shard eine `openraft::Raft`-Gruppe; gemeinsame HTTP-Verbindungen pro
  Node-Paar über das Muster aus `openraft-multi` (Factory teilt Client-Pool).
  Node-ID im Raft = unser `NodeId` (u128 → `C::NodeId = [u8;16]` mit Ord/Display;
  or u64-Prefix-Kollision vermeiden: volle 16 Bytes).
- Schreibpfad: Client → beliebiger Node → Node löst Shard via ShardMap auf →
  Forward an Leader → Commit auf Mehrheit (3 Replikate, r=3 fix in Plan 2).
- Lesepfad: Point-Read via Leader-Lease (`ReadPolicy::ReadIndex` auf dem
  bekannten Leader, Fallback: majority read); Snapshot-List aus der lokalen
  apply-pipeline des Leaders (iterierbarer KV-Scan).
- `NodeInfo` enthält RPC-Adresse des Nodes (nur 1 Port für alles: Raft-Routes
  hängen an der bestehenden axum-App, `/raft/<group>/...`).

### 3. Storage (Entscheidung)

- Engine: **redb** (pure Rust, sortierte `MultimapTable`, transaktional).
  Begründung: RocksDB = C-Buildlast;sled eingestellt.
- Ein `meta.redb` pro Node: Tabellen `raft_log(<group, index>, entry)`,
  `raft_sm(<group>, key) → MetaValue`, `raft_meta(<group>, committed/vote/applied)`.
- Snapshot: serialisierter Range-Klon des SM-Teils via `openraft::Snapshot`-
  Streaming (Chunk-Upload wie im `raft-kv-rocksdb`-Beispiel).

### 4. Config-Gruppe: Bring-up, Persistenz, Konfig-Membership

Die Config-Gruppe verlässt den In-Memory-Zustand aus Plan 1:

- **Persistenz:** gleiches `meta.redb`-Schema wie die Shard-Gruppen (Tabellen-
  Präfix `cfg`). Damit übersteht die Gruppe Node-Kills und -Restarts (AC5).
- **Initiale Mitglieder:** die ersten drei Nodes, die dem Cluster beitreten.
  Bootstrapper ist derjenige mit dem niedrigsten `NodeId` (deterministisch); er
  ruft `initialize()` genau einmal auf, wenn `is_initialized()` false ist.
  Doppelbootstrap ist dadurch ausgeschlossen, Partitionen verlieren die Gruppe
  nur bei Verlust der Mehrheit.
- **Reihenfolge Join:** erst Config-Commit (`AddMember`), dann Gossip-View-Merge.
  Ein Node gilt als Mitglied erst nach dem Commit.
- **Ausfall:** Tod eines Config-Mitglieds stoppt die Gruppe nicht (Mehrheit 2/3);
  Replace ist in Plan 2 manuell per CLI, kein automatischer Ersatz-Planner.

### 5. Split: linkes Kind = Muttergruppe

- Die **Muttergruppe behält ihre Shard-ID** und wird auf die linke Range
  verengt; die rechte Range bekommt eine **neue** Gruppe/ID. Damit ist die
  Säufung nur für eine Seite nötig und die ShardMap bleibt stabil referenziert.
- **Rechte Gruppe:** Learner → Snapshot aus der Mutter → `add_learner` →
  `change_membership`; Log startet leer (Standard-Raft-Lernerverhalten).
- **Fencing nach Commit:** jede Gruppe trägt eine `epoch` (monoton, mit jedem
  Map-Eintrag in der Config committet). Schreibzugriffe prüfen die eigene
  Range gegen die lokale ShardMap-Kopie; liegt der Key ausserhalb (weil gesplittet
  und die eigene Range verengt ist) oder stimmt die `epoch` nicht, antwortet die
  Gruppe `570 NotShardOwner` mit Ziel-Shard — Clients refetchen die Map und
  routen neu. Kein „Wackelkontakt": die Mutter lehnt die rechte Range nach
  verengtem Commit dauerhaft ab.
- **Crash-Punkte:**
  - Snapshot fertig, Config-Commit nicht erreicht → Mutter schreibt weiter
    (Commit nie committet); die verwaiste rechte Learner-Gruppe wird beim
    nächsten Planner-Lauf als Orphan eingesammelt (GC nach TTL).
  - Abort mitten im Quiesce (Timeout) → Mutter unquiesct, kein Config-Eintrag.
  - Config-Commit erreicht, Node crasht vor Apply → Raft-Log + redb sichern
    den committeten Eintrag; nach Rejoin greift Fencing automatisch.

### 6. Initiale Shards und Planner

- **Initiales Mapping:** beim ersten Write auf ein Shard-loses Keyspace-Segment
  legt die Config-Gruppe genau **eine** initiale Gruppe an (ganzer Keyspace,
  Replikate = 3 beste Metadaten-Nodes). AC1 („2+ Shards") wird durch einen
  erzwungenen Split erfüllt, nicht durch Vorab-Zerschneidung.
- **Planner** (läuft auf dem Leader der Config-Gruppe): pollt Shard-Statistik
  (`size_bytes`, `writes_total`, `epoch`) im bestehenden Ping-/Status-Pfad und
  löst Split aus, wenn `size_bytes > 64 MB` oder Writes/s über Schwelle.
  Die Split-Auslöser sind damit ein echtes, getestetes Bauteil: ein Task für
  Statistik-Report, einer für die Planner-Loop, einer für Orphan-GC.

### 7. Scope: Merge und Bucket-Register

- **Merge ist NICHT in Plan 2.** Kein `ConfigCmd::MergeShard`, kein Protokoll,
  kein Abnahmekriterium. Merge wird auf Plan 3 oder später vertagt; die
  Split-Umkehrbarkeit ist nicht Teil der Abnahme. (Entscheidung, damit der
  zweite Quiesce-/Fencing-Pfad nicht versteckt in den Scope kriecht.)
- **Bucket-Register IST in Plan 2** (nicht Plan 3), weil AC2 (`list`) und AC6
  (`meta put/get/list`) Bucket-Grenzen brauchen und `design.md` das Register im
  Config-Bereich verortet. `ConfigCmd::{AddBucket, RemoveBucket}` + Status-API;
  Leere-Bucket-Regel für Delete wie S3 (409 bei Nicht-leer).

### 8. Node-API (intern, JSON)

`POST /v1/meta/put {key, value}` · `GET /v1/meta/get?key=` ·
`GET /v1/meta/list?prefix=&start_after=&limit=` (cursor = start_after) ·
`DELETE /v1/meta/delete {key}`. Fehler: 503 `not_leader` mit Leader-Hinweis,
404, 409. S3-Plan 3 mappt darauf.

## Getestete Risiken / offene Punkte

- Multi-Raft-Verbindungszahl: 1000 Nodes × viele Gruppen → Connection-Pool pro
  Node-Paar (openraft-multi-Muster), ein HTTP-Listener.
- Split während Node-Kill: Quiesce-Fenster muss Timeout + Abbruch haben
  (Abort → kein Commit, Mutter schreibt weiter).
- redb concurrent writers vs. apply-Pipeline: ein Writer-Task pro Gruppe,
  Queue davor.
- Gossip vs. Config-Gruppe: Join-Reihenfolge — erst Config-committen, dann
  View-Merge (Plan-1-Verhalten bleibt, Config-Gruppe wird verdrahtet).

## Mein Stand zu den Entscheidungen

1. **redb** als Engine — meine Wahl, begründet oben.
2. **Ein HTTP-Listener** für Raft+Gossip+Meta (Ports: rpc 9001) — hält Ops einfach.
3. **r=3 fix für Metadaten** in Plan 2; Bucket-Faktor nur für Daten (Plan 3).
4. **NodeId = 16 Bytes als openraft-NodeId** — keine Kollisions-Bastelpfade.

Zeitbild: grob 1,5–2 Wochen Agent-Zeit bei Plan-1-Tempo (14 → ~16–18 Tasks).

Betrieb: Der Dev-Cluster inkl. seiner Crash-Fenster (Replace, Bootstrap-Falle,
Quiesce-Gate) ist dokumentiert in [Runbook: Nodaric-Dev-Cluster](runbook-dev-cluster.md).
