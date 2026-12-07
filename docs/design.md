# Nodaric — Design

- **Status:** Entwurf nach Review
- **Datum:** 2026-12-01
- **Umfang:** Projekt (nicht kleine Änderung)

## Zweck und Warum

Nodaric ist ein Peer-to-Peer-Speichercluster. Unabhängige Nodes schliessen sich zu einem
Verbund zusammen und stellen ihren Speicher Nutzern über eine S3-kompatible API bereit.

Der Anlass ist konkret: MinIO wird aus Sicht des Betreibers nicht mehr weiterentwickelt,
Ceph ist für den Betrieb zu komplex und skaliert aus seiner Erfahrung schlecht. Es soll
deshalb eine neue, kleinere Implementierung entstehen, die den P2P-Ansatz ernst nimmt:
kein zentraler Controller, kein shared-nothing-Monolith, sondern ein Cluster aus
gleichberechtigten Nodes mit klarer Mitgliedschaft.

Die Umsetzung in Rust dient zwei Zielen: Performance und Speichersicherheit.

### Abgrenzung zu bestehenden Systemen

MinIO ist archiviert (GitHub-API: `archived: true`, letzter Push 24.04.2026). Ceph ist für
den Betrieb zu komplex. Garage ist technisch am nächsten, aber auf Geo-Verteilung
ausgelegt: Eventual Consistency und CRDTs statt Konsens. Seine dokumentierten Grenzen
sind genau die Punkte, die Nodaric anders lösen soll:

- Metadaten-Leistung bricht ab etwa 10 Mio. Objekten ein.
- Grosse Objekte erzeugen O(n²)-Metadatenpfade, weil die Blockliste pro Objekt steht.
- Keine bedingten Schreibvorgänge, keine `CreateBucket`-Serialisierung.
- Ein gemeinsamer Replikationsfaktor für Metadaten und Daten.
- 256 Partitionen begrenzen die Verteilung auf grosse Cluster.

Nodaric setzt dagegen: geordnete Range-Shards, Manifest als eigener Chunk, replizierten
Konsens pro Shard, getrennte Replikationsfaktoren und keine feste Partitionszahl.

## Ziele

1. S3-kompatible API, die mit `aws cli`, `rclone`, `restic` und `s3fs` funktioniert.
2. Metadaten in einer geordneten DHT, damit Prefix-Abfragen (`begins with`) effizient sind.
3. Starke Konsistenz pro Objekt (linearisierbar), hergestellt über Raft auf einer
   Mehrheit der Replikate.
4. Betrieb im selben LAN bzw. Rechenzentrum, Cluster von 3 bis 1000 Nodes.
5. Jeder Node kann Metadaten und Daten halten; die Anteile sind konfigurierbar.
6. Ausfall eines Nodes darf Lesen nicht stoppen; Schreiben pausiert bewusst, solange nicht
   alle Replikate erreichbar sind.

## Nicht-Ziele

- Kein offenes, permissionless Netz. Ohne Join-Token kein Beitritt.
- Keine Byzantinische Fehlertoleranz. Ein kompromittierter Node ist ein Betriebsfehler,
  kein vorgesehener Zustand.
- Keine Multi-Region- oder Geo-Replikation in Version 1.
- Kein vollständiges AWS-IAM: keine Bucket-Policies, keine Rollen, kein STS.
- Keine Object-Lock- oder Compliance-Funktionen in Version 1.

## Anti-Ziele

Das Projekt gilt als gescheitert, wenn:

- ein Node-Ausfall zu Datenverlust führt, obwohl die Replikation korrekt konfiguriert war;
- ein Prefix-Scan über einen Bucket einen Full-Scan über alle Nodes auslöst;
- die Bedienung mehr Konfiguration verlangt als ein vergleichbarer MinIO-Start;
- die S3-Kompatibilität nur für `aws cli` reicht und `rclone` oder `restic` brechen.

## Randbedingungen

- Netzwerk: ein LAN oder Rechenzentrum, Latenzen im einstelligen Millisekundenbereich.
- Mindestgrösse: 3 Nodes. Darunter startet der Cluster nicht.
- Vertrauen: alle Nodes im Cluster sind vertrauenswürdig. Zugang wird beim Beitritt
  geprüft, nicht im laufenden Betrieb.
- Objektgrössen: Mix. Kleine Objekte bis 16 MiB werden ganz gespeichert, grössere in
  Chunks.
- Sprache: Rust.

## Architekturüberblick

```
Nutzer (aws cli, rclone, restic, s3fs)
              |
              v
   S3-Gateway auf jedem Node (SigV4, XML, Streaming)
              |
      +-------+--------+
      |                |
      v                v
 Metadaten-DHT     Datenplatzierung
 Keyspace-Ranges   Chunk-Key -> Token-Ring
 Multi-Raft/Shard  r Replikate (Bucket)
      |                |
      +-------+--------+
              |
        Gossip-Membership
        (T-Man + Cyclon)
```

Jeder Node läuft als ein Prozess mit vier Aufgaben: S3-Gateway, Metadata-Service,
Chunk-Service und Membership. Welche Aufgaben wie viel Kapazität bekommen, steuert das
Gewicht des Nodes.

### Metadaten

Der Keyspace ist sortiert und bleibt es. Ein Metadaten-Key sieht so aus:

```
<bucket>/<pfad/im/bucket>
```

Die Sortierung ist byteweise. Ein Prefix-Scan ist damit eine Bereichsanfrage über einen
zusammenhängenden Teil des Keyspace.

Der Keyspace ist in Range-Shards geteilt. Jeder Shard ist eine eigene Raft-Gruppe mit drei
Replikaten und einem Leader. Schreibvorgänge werden im Log angeordnet und committet,
sobald eine Mehrheit bestätigt; der Antwort-Pfad wartet auf den Abschluss auf allen
Replikaten. Gelesen wird über eine Leader-Lease mit Read-Index aus einer Mehrheit. Das
Modell bleibt linearisierbar pro Objekt, ohne Mehr-Item-Transaktionen.

Die Replikationseinheit nutzt Multi-Raft-Gruppen mit gemeinsamen Verbindungen zwischen
Nodes. Das hält die Verbindungszahl bei vielen Shards begrenzt.

**Keyspace und Node-Ring sind getrennte Ordnungen.** Ein Node besitzt ein Token im
Keyspace: `keyspace_token = BLAKE3(cluster_id || public_key)`. Ein Shard ist ein
halboffenes Intervall `[start, end)` über den Objekt-Keys. Der Ring aus Node-IDs dient nur
dem Routing; er bestimmt keine Shard-Grenzen. Bei einer Platzierungsänderung wandern
Grenzen, ohne dass die Node-Position davon abhängt.

Sind nur zwei Nodes erreichbar, bleiben Lesezugriffe möglich, Schreibzugriffe antworten mit
`503 Service Unavailable`. Der Cluster geht bewusst nicht in einen unterreplizierten
Schreibbetrieb.

Ein Prefix-Scan liest einen konsistenten Schnappschuss des Shard-Logs. Über mehrere
Shards hinweg ist die Liste nicht snapshot-konsistent.

Der Shard-Zuschnitt liegt nicht im Gossip, sondern in einer eigenen Raft-Gruppe auf drei
Metadaten-Nodes. Gossip verteilt nur Gesundheitszustand und Mitgliederkandidaten. Ein Join
wird erst gültig, wenn er in dieser Gruppe committet ist; damit kann kein Node auf einem
veralteten Shard-Zuschnitt einen zweiten Leader bilden. Die Gruppe ist in Plan 1
einzurichten, weil jede spätere Platzierung davon abhängt.

Buckets sind kein Sonderfall im Pfad-Keyspace: ein separates Bucket-Register im selben
Konfigurationsbereich hält Name, Besitzer und Erstellungszeit.

### Daten

Chunks werden über ihren Content-Hash adressiert (BLAKE3). Die Platzierung nutzt
denselben Keyspace-Token-Ring und dieselbe Mitgliedschaft, aber eine eigene Policy:
Chunks gehen nur an Nodes mit Daten-Gewicht, Metadaten nur an Nodes mit Metadaten-Gewicht.

Ein Objekt unter 16 MiB ist ein einzelner Chunk. Darüber wird es in 16-MiB-Chunks
geschnitten. Die geordnete Chunk-Liste steht nicht im Objekt-Register, sondern ist selbst
ein unveränderlicher Manifest-Chunk; das Objekt-Register hält nur dessen Hash und Länge.
Damit bleiben Registerwerte klein, auch bei 5 TiB.

Chunk-Keys sind pro Objekt gebildet, nicht global über den Content-Hash. Es gibt in
Version 1 keine objektübergreifende Deduplizierung: damit entfällt die Refcount-Frage, und
das Löschen eines Objekts löscht genau seine Chunks. `restic` dedupliziert ohnehin auf
Client-Seite.

Die drei Besitzer eines Chunks werden bei der Platzierung im Manifest festgehalten und
nicht bei jedem Zugriff neu aus dem Ring berechnet. Der Ring dient als Hinweis für
Reparatur und Neuplatzierung.

### Replikationsfaktor pro Bucket

Der Replikationsfaktor für Daten ist Teil der Bucket-Metadaten, Default 3. Er gilt für
Chunks; die Metadaten-Replikation bleibt clusterweit bei 3. Erlaubt ist jeder Wert von 3
bis zur Anzahl der Nodes mit Daten-Gewicht. r=2 wird abgelehnt: Sein Quorum ist 2, damit
überlebt kein einziger Node-Ausfall. Das Quorum ist die Mehrheit von r.

Die Replikate eines Objekts liegen auf disjunkten Nodes; kein Node hält zwei Replikate
desselben Chunks. Sobald Rack- oder Zonen-Information vorliegt, wird daraus eine
Failure-Domain-Regel: ein Replikat pro Domain, soweit möglich.

Ein Bucket mit Faktor r lässt sich nur anlegen, wenn genug Nodes mit Daten-Gewicht
vorhanden sind. Fällt die Zahl darunter, bleiben bestehende Objekte lesbar, neue
Schreibvorgänge melden einen Fehler statt still unterzureplizieren.

`PutObject` antwortet mit 200, sobald alle r Chunks fsync-bestätigt sind. Ist ein Replikat
nicht erreichbar, antwortet der Schreibpfad mit `503`; es wird nicht unterrepliziert
geschrieben. Reparatur läuft im Hintergrund. Der Antwort-Pfad darf einen Commit warten,
bricht aber nie mit einem Erfolg ab, bevor alle Replikate bestätigt haben.

Ein Shard-Split quiesciert den Bereich, holt das Log nach und schaltet dann um. Der
Bereich ist dabei kurz nicht beschreibbar, im Millisekundenbereich.

### Mitgliedschaft und Beitritt

Die Mitgliedschaft nutzt zwei Gossip-Protokolle, wie im XtreemOS-Bericht D3.2.7 für
Scalaris beschrieben: **Cyclon** liefert Peer Sampling, **T-Man** baut daraus die
Ring-Topologie. Jeder Node hält eine Nachfolger- und Vorgängerliste, je zur Hälfte
Successors und Predecessors, und tauscht sie in Shuffle-Runden aus. Ein Failure Detector
überwacht die Einträge; ausgefallene Nodes landen in einem Dead-Node-Cache und werden
periodisch erneut geprüft. Startwerte aus dem Bericht: Cyclon 4,9 s, T-Man 10 s,
Failure-Timeout 3 s.

Das ist bewusst kein Minimalansatz: SWIM wäre für kleine Cluster einfacher, skaliert aber
nicht mit einem geordneten Overlay. HyParView heilt Views schneller, bildet aber keinen
Ring. T-Man + Cyclon bleibt deshalb die Wahl, auch weil der Cluster bis 1000 Nodes wachsen
soll.

Der Ring bleibt damit auch nach Partitionen und korrelierten Ausfällen reparierbar,
solange Cyclon nicht selbst zerteilt ist.

Gossip verteilt Gesundheitszustand, Gewichte und Mitgliederkandidaten. Der verbindliche
Shard-Zuschnitt liegt weiterhin in der Raft-Konfigurationsgruppe.

Ein neuer Node startet mit einem Join-Token. Das Token ist ein signiertes, ablaufbares
JWT (Ed25519) und enthält Node-ID, Public Key, Gewichte und Gültigkeit. Bestehende Nodes
prüfen die Signatur mit dem Cluster-Schlüssel und bestätigen den Beitritt. Ohne gültiges
Token gibt es keinen Kontakt mit dem Cluster.

### S3-Oberfläche

Version 1 muss diese Operationen korrekt bedienen:

- `PutObject`, `GetObject` (inkl. Range), `HeadObject`, `DeleteObject`
- `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets`
- `ListObjectsV2` mit `prefix`, `delimiter`, `continuation-token`
- Multipart: `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`,
  `AbortMultipartUpload`, `ListParts`
- `CopyObject`
- SigV4-Authentifizierung mit Access Key und Secret

ETag: MD5 für einteilige Objekte, `md5-N` für Multipart, wie im S3-Standard.

### Betriebsoberfläche

Jeder Node bietet ein Webinterface auf einem eigenen Port, standardmässig 8090. Es ist
read-only und zeigt den lokalen Blick auf den Cluster:

- Mitglieder mit Health, Gewichten und Dead-Node-Cache
- Shard-Map, Leader je Shard, Replikationsstände
- Buckets mit Replikationsfaktor und Objektzahl (aus Shard-Zählern, während Reparatur
  näherungsweise)
- Kapazität je Node und im Cluster: belegt, frei, Chunk-Anzahl
- Repair-Rückstand, Rebucket-Fortschritt, letzte Fehler
- Version, Uptime, S3-Anfragen und Fehlerraten pro Operation

Die Seite ist eine React-SPA mit CoreUI, gebaut über Vite. Der Node liefert die gebauten
Dateien als statische Assets unter `/` aus und die Daten als JSON unter `/api/v1/...`.
Damit kann später Prometheus oder ein eigenes Dashboard andocken.

Zugriff: standardmässig aus dem LAN erreichbar, optional mit Admin-Token geschützt.
Schreibende Aktionen bietet das Interface nicht.

**Amendement (Plan 4, 2026-12-06):** Diese Regel ist aufgehoben. Seit
Plan 4 ist die Web-UI eine Schreib-Fläche hinter einem Admin-Login: Admin-Tokens
verwaltet die CLI (`nodaric admin-token create|list|revoke`), der Login setzt ein
Session-Cookie (`nodaric_ui_session`, TTL 12 h mit gleitendem Refresh; Revocation
tötet laufende Sessions sofort). Die UI bietet Bucket-Verwaltung (anlegen, Faktor und
Owner ändern, löschen — leer oder rekursiv als Job) und einen Datei-Browser mit
Upload, Download, Löschen und Ordnern. Read-only bleibt nur der öffentliche
Statusbereich (Status- und Rebuild-Endpunkte ohne Anmeldung). Details: Spec
`docs/design-plan4-admin-ui.md`, Runbook-Abschnitt «Admin-UI».

## Betrachtete Alternativen

### A) Geordnete DHT mit Range-Shards — gewählt

Metadaten sind partitioniert, Prefix-Scans treffen wenige Bereiche, Schreiblast verteilt
sich. Preis: Bereichsgrenzen müssen bei Platzierungsänderungen wandern, und die
Range-Map liegt in einer eigenen Raft-Gruppe.

### B) Voll replizierte Metadaten

Jeder Node hält alle Metadaten. Prefix-Abfragen sind lokal und trivial, der Betrieb ist
einfacher. Preis: Metadaten müssen auf jeden Node passen, jeder Schreibvorgang geht an
alle, ein neuer Node synct alles. Sinnvoll bis etwa 10–20 Nodes, danach eine Sackgasse.

A wurde gewählt, weil es mit dem Ziel skaliert und die Prefix-Anforderung natürlich
abbildet. B wäre schneller fertig, hätte aber einen späteren Umbau erzwungen.

## Entscheidungen

| # | Entscheidung | Begründung |
|---|---|---|
| 1 | Geschlossener Verbund, Join per signiertem Token | Alle Nodes vertrauen einander; Schutz beim Beitritt reicht |
| 2 | Konsistenz pro Objekt, keine Mehr-Item-Transaktionen | Vom Betreiber so entschieden; spart Locks und Latenz |
| 3 | Commit braucht Mehrheit; Antwort erst nach allen Replikaten; Lesen braucht Mehrheit | Konsistenz über Quorum, Antwort-Semantik separat |
| 4 | Geordneter Keyspace, Range-Shards | Prefix-Scans ohne Full-Scan |
| 5 | Ein Keyspace-Token-Ring, zwei Platzierungspolicies | Eine Mitgliedschaft, getrennte Gewichte |
| 6 | 16-MiB-Chunks, darunter ganzes Objekt | Passt zu S3-Multipart (min. 5 MiB) |
| 7 | T-Man + Cyclon für Membership | In Scalaris erprobt, repariert den Ring nach Partitionen |
| 8 | Rust | Performance und Speichersicherheit |
| 9 | Multi-Raft-Log pro Shard, Leader-Lease für Reads | Erprobte Gruppenlogik, Snapshots, Leader-Wechsel |
| 10 | Shard-Map in eigener Raft-Gruppe, Gossip nur Health | Verhindert Split-Brain bei veralteter Sicht |
| 11 | Manifest als eigener Chunk | Kleine Registerwerte, auch bei 5 TiB |
| 12 | Kein Cross-Object-Dedup in v1 | Vermeidet verteiltes Refcounting ohne Mehr-Item-Txn |
| 13 | Chunk-Platzierung im Manifest festgehalten | Rebalancing darf keine Chunks unerreichbar machen |
| 14 | Antwort erst nach r von r fsync; Commit braucht Mehrheit | Kein Schreiben in unterreplizierten Zustand |
| 15 | Upload- und Multipart-Zustand linearisierbar | `restic` und `rclone` brechen sonst bei Wiederaufnahme |
| 16 | `CopyObject` über 5 MiB intern als Multipart | Kein grosser Wert in einem Schritt |
| 17 | Replikationsfaktor pro Bucket, Default 3, Minimum 3 | Unterschiedliche Haltbarkeit je Datensatz; r=2 bietet keinen Ausfallschutz |
| 18 | Replikate auf disjunkten Nodes, Lesen braucht Mehrheit von r | Ein Node-Ausfall darf kein Objekt verlieren |
| 19 | Membership über T-Man + Cyclon und Dead-Node-Cache | Ring-Reparatur nach Partitionen ist belegt |
| 20 | Mindestgrösse 3 Nodes, kein Dev-Modus mit 1–2 Nodes | Keine vorgetäuschte Haltbarkeit |
| 21 | Webinterface pro Node auf Port 8090, read-only, plus JSON-API — seit Plan 4 schreibend hinter Admin-Login (Amendement in Betriebsoberfläche) | Betriebszustand ohne extra Werkzeug sichtbar |
| 22 | Oberfläche als React-SPA mit CoreUI | Schnell baubar, vertraute Komponenten |
| 23 | Dependency Injection über Shaku | Services austauschbar, Tests ohne Netzwerk |
| 24 | Bei 2 erreichbaren Nodes: Lesen ja, Schreiben 503 | Verfügbarkeit ohne Unterreplikation |
| 25 | E2E mit drei Node-Instanzen, ohne Docker | Schnelle Tests ohne Container-Abhängigkeit |

## Meine Annahmen

Diese Punkte habe ich entschieden, damit das Design planbar ist. Sie sind korrigierbar:

1. **Nutzer-Auth:** statische Access Keys pro Nutzer, per CLI angelegt, Secrets in den
   Metadaten. Kein IAM.
2. **Transport:** TLS zwischen Nodes und zum Client. Verschlüsselung at rest später.
3. **Cluster-Grösse:** Ziel 3–1000 Nodes. Darüber wird das Design neu bewertet.
4. **List-Konsistenz:** Ein `ListObjectsV2` liefert pro Range einen konsistenten Stand,
   aber keinen globalen Snapshot über alle Ranges. Das ist die übliche S3-Schwäche und
   für die genannten Clients akzeptabel.
5. **Maximale Objektgrösse:** 5 TiB, wie bei S3.
6. **Metadaten-Engine:** eingebettete KV-Datenbank pro Node, Auswahl bleibt dem Builder
   überlassen.

## Teststrategie

- **Unit:** pro Crate, ohne Netzwerk. Shaku erlaubt es, Clock, RNG und Peer-Transport zu
  ersetzen.
- **Integration:** drei Node-Instanzen im selben Prozess mit Port 0, echte HTTP-Aufrufe.
  Das ist der Standard-E2E-Pfad in `cargo test`; kein Docker nötig.
- **Prozess-E2E:** drei getrennte Binaries über einen Test-Runner mit `std::process::Command`
  für Abnahme und CLI-Verhalten. Docker-Compose und testcontainers sind bewusst nicht Teil
  des Projekts.
- **Frontend:** Vitest plus React Testing Library für die Statusansicht. Kein Browser-E2E
  in Version 1.

## Erster Meilenstein

Drei Nodes im LAN, Beitritt per Join-Token, danach:

1. Bucket anlegen, Objekt per `aws cli` schreiben und lesen.
2. `rclone` kopiert einen Verzeichnisbaum und listet ihn mit Prefix.
3. `restic` sichert und stellt wieder her.
4. `s3fs` mountet einen Bucket und liest eine Datei per Range.
5. Ein Node wird hart beendet: Lesen läuft weiter, Schreiben antwortet `503`.

## Was dem Builder überlassen bleibt

- Wahl der KV-Engine und des Serialisierungsformats.
- Interne Crate-Aufteilung und Modulgrenzen.
- Konkreter Gossip-Algorithmus und Timing-Parameter.
- Leader-Wahl pro Shard und Lease-Dauer.
- Repair-Strategie im Detail (Priorisierung, Drosselung).
- Metrik- und Log-Format.

## Referenzen

- Schintke, Reinefeld, Haridi, Schütt: *Enhanced Paxos Commit for Transactions on DHTs*.
  ZIB-Report 09-28, 2009. → `docs/papers/2009-zib-09-28-paxos-commit-dht.pdf`
- Hennig: *Resilience and Scalability of the publish/subscribe system*. XtreemOS
  Deliverable D3.2.7, 2009 (Overlay-Maintenance mit T-Man und Cyclon).
  → `docs/papers/2009-xtreemos-d3.2.7-scalaris-overlay-maintenance.pdf`
- Jelasity, Babaoglu: *T-Man: Gossip-based Overlay Topology Management*.
- Voulgaris, Gavidia, van Steen: *Cyclon: Inexpensive Membership Management for
  Unstructured P2P Overlays*.
- OpenRaft: Multi-Raft, Joint Consensus, Snapshots, Linearizable Reads.
  https://github.com/databendlabs/openraft
- Garage: Design, Internals und dokumentierte Grenzen.
  https://garagehq.deuxfleurs.fr/documentation/reference-manual/known-issues/
- MinIO-Repository: archiviert, letzter Push 24.04.2026.
  https://api.github.com/repos/minio/minio
