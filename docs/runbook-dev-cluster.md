# Runbook: Nodaric-Dev-Cluster

Betriebsanleitung für den lokalen 3-Node-Cluster aus `scripts/dev-cluster.sh`
(Metadaten-Ebene aus Plan 2, Objekt-/S3-/Rebuild-Schicht aus Plan 3).
Verfahren vor Prosa; alle Wege sind mit den Crash-Matrix-Tests
(`crates/nodaric-node/tests/meta_crash.rs`) grün gemessen.

## Schnellstart

```bash
./scripts/dev-cluster.sh          # starten; State liegt in .dev-cluster/ und bleibt erhalten
./scripts/dev-cluster.sh --reset  # State loeschen und neu starten
```

Das Skript uebernimmt den Ablauf selbst. Hinweis zu den Befehlen in diesem
Runbook: `nodaric ...` steht fuer das Build-Artefakt
`target/debug/nodaric-node ...` (gebaut mit `cargo build -p nodaric-node`).

1. **Cluster-Key:** `nodaric cluster keygen --out .dev-cluster/cluster.key`
   (idempotent — ein vorhandener Seed wird nicht ueberschrieben).
2. **Raft-Secret (G1):** liegt in `.dev-cluster/raft.secret`, wird beim ersten
   Start aus `/dev/urandom` erzeugt und bei allen Folgestarts wiederverwendet.
   Es MUSS auf allen Nodes identisch sein (Header-Vergleich der
   `/raft/*`-Routes); ohne Secret im Config-Verzeichnis haelt das Skript es
   fest, damit Neustarts dieselbe Spur nutzen.
3. **Identitaeten und Tokens:** je Node `identity.key` (persistent im
   Node-Ordner, daher stabile Node-Ids) plus `nodaric token create
   --ttl 2592000`. Die Node-Ids sammelt das Skript mit `nodaric cluster
   node-id` VOR dem Start, weil die `[raft]`-members-Liste alle drei braucht
   (der Runtime fail-fast sonst).
4. **Start:** Nodes auf RPC `127.0.0.1:9101..9103`, UI
   `http://127.0.0.1:8091..8093`. Readiness: Config-Leader gewaehlt und
   Init-Shard committet (`writable == true`, `shards >= 1` auf node-1,
   Frist 90 s; bei Timeout dumpen die letzten Log-Zeilen aller Nodes).
5. **Ausgabe:** Meta-API-Zeile `http://127.0.0.1:9101/v1/meta/list?prefix=`,
   S3-API-Zeile `http://127.0.0.1:9001/` (SigV4; Ports 9001..9003) und
   Web-UI-Zeile.

### Die `[raft]`-Sektion in `node.toml`

```toml
[raft]
secret = "<64 Hex-Zeichen>"            # Pflicht, identisch auf allen Nodes
members = ["<id1>:127.0.0.1:9101", ...] # alle drei Mitglieder (Node-ID:RPC)
meta_split_size_bytes = 67108864        # Auto-Split-Groessenschwelle (Default 64 MiB)
meta_split_writes_per_s = 500           # Auto-Split-Schreibrate (Default)
```

Die beiden `meta_split_*`-Felder (Task 16) liest nur der Knoten, der gerade
Config-Leader ist — sie müssen auf allen drei Nodes IDENTISCH stehen, sonst
wechselt die Planner-Konfiguration mit der Fuehrung.

### Die `[data]`-Sektion in `node.toml` (Plan 3, Task 18)

Feinjustierung der Datenbene. Alle Felder sind optional — fehlt die Sektion
oder ein Feld, gilt die Runtime-Konstante. Reihenfolge: **Config-Wert >
Konstante > Test-Seam** (Tests fuellen die Deps-Strukturen direkt und umgehen
beides). Werte auf allen drei Nodes IDENTISCH setzen: Chunk-GC und Rebuild-
Koordinator lesen ihre lokale Konfiguration.

```toml
[data]
orphan_grace_s = 3600        # Karenz fuer verwaiste Chunks (Sekunden)
upload_sweep_age_s = 86400   # Frist bis zur Session-Expiry (Sekunden)
rebuild_max_mib_per_s = 200  # Bandbreiten-Deckel des Rebuilds (MiB/s je Job)
rebuild_max_parallel = 2     # parallele Rebuild-Jobs
rebuild_interval_s = 10      # Rebuild-Erkennungs-/Worker-Takt (Sekunden)
```

| Feld | Default | Wirkung |
| --- | --- | --- |
| `orphan_grace_s` | 3600 | Chunks juenger als die Karenz werden nie eingesammelt (Schutz vor In-Flight-Writes). Der Chunk-GC laeuft alle 10 s auf dem Config-Leader. |
| `upload_sweep_age_s` | 86400 | Verlassene Multipart-Sessions laufen nach dieser Frist in die Expiry; ihre Part-Chunks sammelt der Chunk-GC ein. |
| `rebuild_max_mib_per_s` | 200 | Pacing-Deckel des Rebuild-Lesestroms (je Job). Die Vordergrund-Pipelines (put/get) werden nie gebremst — Prioritaet Writes > Reads > Rebuild. |
| `rebuild_max_parallel` | 2 | Der Scheduler issued nie mehr Jobs als diese Zahl. |
| `rebuild_interval_s` | 10 | Takt von Erkennung + Worker-Pass auf dem Config-Leader (Default = Planner-Takt). |

Alle Schwellen muessen strikt > 0 sein — ein `0`-Wert lehnt der Node beim
Start ab (Parse-Fehler, wie bei den `[raft]`-Split-Schwellen). NICHT
konfigurierbar (Konstanten in `nodaric-data::rebuild`): Retry-Backoff
(`Basis × 2^(Versuch−1)`, saettigt bei `2^20`: erster Retry 10 s nach dem
ersten Fehlschlag, pro weiterem Fehlschlag verdoppelt) und maximale Versuche
(3).

### Meta-API direkt bedienen (AC6)

```bash
nodaric meta put   --addr 127.0.0.1:9101 --bucket demo --path a/b --data-file ./x.bin
nodaric meta get   --addr 127.0.0.1:9101 --bucket demo --path a/b
nodaric meta list  --addr 127.0.0.1:9101 --bucket demo [--prefix p/] [--delimiter] [--start-after CURSOR]
nodaric meta delete --addr 127.0.0.1:9101 --bucket demo --path a/b
```

Caveat (LAN-Trust): diese RPC-Port-API teilt den Keyspace des Objekt-Registers
— Manipulation von Meta-Zeilen (z. B. Register-Clobber) kann GC-relevante
Zustaende erzeugen (Chunks werden zu Waisen-Kandidaten). Code-Level-Separation
von Meta-API und Objekt-Register ist ein Plan-4-Kandidat.

## Node starten/stoppen (Workaround, weil kein `stop-node`-Subcommand existiert)

Der Watch-Loop von `dev-cluster.sh` haengt an der PID von node-1: ein Kill von
node-1 reist das ganze Cluster (das Trap raeumt alle Kinder ein). Einzelknoten
praezise beenden:

```bash
pkill -f "nodaric-node node --config .dev-cluster/node-2/node.toml"   # nur node-2
pkill -f "nodaric-node node --config .dev-cluster/"                   # alle drei (Cluster-Stop)
```

Knoten-Neustart nach Kill: dasselbe `node.toml` erneut starten —
`nodaric-node node --config .dev-cluster/node-2/node.toml &`. Identitaet,
Raft-Log und `meta.redb` liegen im Ordner des Knotens; der Rejoin laeuft
ueber Gossip und die statische members-Liste. Fuer Crashtests einzelner
Knoten ist das Muster der e2e-Prozess-Suiten
(`crates/nodaric-node/tests/support/process_cluster.rs`) der sichere Weg —
der Dev-Cluster-Loop ist dafuer nicht gebaut (Ledger T17-Hinweis 1).

## Logs

- Dev-Cluster: `.dev-cluster/logs/node-<i>.log` (bei `--reset` geloescht).
- Crash-Matrix-Tests: `/tmp/opencode/nodaric-crash/<tag>-<pid>/node-<i>.log`
  — diese Logs liegen bewusst AUSSERHALB des Temp-Verzeichnisses des Tests,
  damit ein spaeterer assert-Fall die Boot-Spur nicht mit dem TempDir
  entsorgt.

## Reset

```bash
./scripts/dev-cluster-reset.sh   # loescht .dev-cluster/ komplett (vorher Cluster beenden!)
```

Achtung: danach sind Cluster-Key, Raft-Secret, Identitaeten und alle
Raft-Logs weg — der naechste Start ist ein Jungfrau-Cluster. Ein laufender
Cluster mit denselben Dateien restartet dagegen verlustfrei (AC5).

## Replace-Crash-Fenster (i): alle Writes 503 nach change_membership

Symptom: ein Replace war angestossen, der Treiber starb (oder crashte) NACH
`change_membership`, ABER BEVOR `UpdateShardReplicas` committet wurde. Die
Gruppe hat dann die neue Mitgliedschaft, die committete Map nennt aber noch
das alte Set — der all-applied-Ack pollt den entfernten Knoten und kann nie
bestaetigt werden. Folge: **jede Schreibung auf dem Shard antwortet 503**,
Reads laufen weiter. Es gibt keinen automatischen Reconcile-Loop in Plan 2
(bewusst — eine Map-Schreib-Route ohne Leader-Konsens waere ein Riss in der
Config-Autoritaet; Quelle: `crates/nodaric-meta/src/replace.rs`, Modul-Doku
„Crash-Fenster (i)“).

**Recovery = Replace erneut ausführen. Der Treiber ist idempotent:**

```bash
nodaric replace --addr <config-leader>:9101 --group <gid> \
  --old <alt-node> --new <neu-node> --secret "$(cat .dev-cluster/raft.secret)"
```

Begruendung (replace.rs): das erneute `add_learner` auf einen vorhandenen
Voter ist ein wohlgeformter Re-Add ohne Rollenwechsel; das erneute
`change_membership` auf dasselbe Ziel-Set committet einen unveraenderten
Membership-Eintrag; erst danach wirkt `UpdateShardReplicas` und der Ack-Loop
hoert auf, den Toten zu befragen. Pruefen: `GET /v1/status` (shards-Feld),
`GET /raft/{group}/owns?key_b64=…` (authoritative_owner = Map-Wahrheit) und
ein Test-Put, der 200 werden muss.

## Bootstrapper-Knoten down: Gruppe bleibt uninitialized, Writes 503

Symptom: ein Shard schreibt nicht an — jede Schreibung auf diesem Shard
antwortet 503, Reads laufen weiter, und die Gruppe wird nie gewaehlt.
Ursache (T11-M1, Ops-Falle): die Bootstrap-Regel aus Spec §4 gilt auf
Shards uebertragen — nur der Knoten mit der niedrigsten Replica-ID stiftet
die Gruppe. Ist genau dieser tiefste Replica-Knoten down, bevor die Gruppe
initialisiert war, bleibt sie uninitialized; die uebrigen Replikaten warten
bewusst (ein Doppel-Bootstrap zerraette die Gruppe).

**Recovery: Knoten wieder hoch** -> Bootstrap erfolgt mit dem naechsten
Watcher-Takt. **Ist der Stiftende dauerhaft weg, Ersatz einspielen** (derselbe
idempotente Treiber wie beim Replace-Fenster oben):

```bash
nodaric replace --addr <config-leader>:9101 --group <gid> \
  --old <tiefster-replica> --new <ersatz> --secret "$(cat .dev-cluster/raft.secret)"
```

Betrifft nur noch-nicht-initialisierte Gruppen: eine einmal initialisierte
Gruppe uebersteht Leaders-Verlust per Wahl und Mitglieder-Verlust per
Replace — ohne diesen Fall.

## Gate / stuck Quiesce

Ein Split quiesciert die Mutter-Gruppe. Das Gate ist RAM-Zustand
(NICHT persistiert) und hat einen **TTL von 10 s** (`GATE_TTL` in
`crates/nodaric-meta/src/sm.rs`, Task-14-Ruling): Ein Prozess-Crash im
Split-Fenster oeffnet die Mutter beim Restart automatisch wieder (Gate weg),
ein vergessenes Gate auf lebenden Knoten entlaesst sich nach der Frist selbst.
Datenkontinuitaet beweist die Crash-Matrix (Test (b) unten).

Manuelle Hebel (G1-Header `x-nodar-raft: <secret>`):

```bash
# Zustand/Watermark je Replikat und Gate setzen/oeffnen:
curl -s -X POST -H "x-nodar-raft: $(cat .dev-cluster/raft.secret)" \
  -d '{"gated": false}' http://127.0.0.1:9101/raft/meta-<gid>/quiesce
# Applied-Zeiger:
curl -s -H "x-nodar-raft: $(cat .dev-cluster/raft.secret)" \
  http://127.0.0.1:9101/raft/meta-<gid>/applied
```

Ein festgefressenes Gate (Treiber tot, TTL noch nicht abgelaufen) loescht man
mit `{"gated": false}` auf JEDEM Replikat der Gruppe — die Route wirkt pro
Knoten. Der Normalfall ist der TTL; die Route ist der
Sicherheitsanker fuer Operator.

## Orphan-GC: was eingesammelt wird — und was nicht

Der Gruppen-GC (Task 15, `crates/nodaric-meta/src/group_gc.rs`) laeuft im
Planner-Takt und zusaetzlich auf Zuruf:

```bash
curl -s -X POST -H "x-nodar-raft: $(cat .dev-cluster/raft.secret)" \
  http://127.0.0.1:9101/v1/config/gc
```

Er sammelt (Karenz 60 s gegen Treiber-in-Flight, `ORPHAN_GRACE`):

1. **Mutter-Restzeilen** nach einem Split (Rechts-Key-Zeilen der Mutter) —
   nur Meta-Zeilen, niemals Objekt-Level-Daten (Ledger-Regel A: Objekt-GC
   haengt an der LIVE-MAP-Owner-Shard).
2. **Verwaiste rechte Gruppen** (Instanzen + Zeilen), die die committete Map
   nicht nennt.
3. **Feststeckende Split-Learner** nach Karenz (Voter-Guard beachten: ein
   Learner muss ueber >= 2 Paelaenge hinweg unbefoerdert geblieben sein).

NICHT gesammelt (bewusst geparkt, Plan 3): **Residual-Klasse 4** — Zeilen
ENTFERNTER Knoten an LEBENDEN Gruppen (z. B. nach Member-Replace: der tote
Knoten hostet weiter seine Log-/SM-Spueren, waehrend die Gruppe ohne ihn
lauft). Die Map nennt die Gruppe, also ist der Scan blind — unschaedlich,
aber physisch vorhanden. Erwartung im Betrieb: ein zurueckkehrender Knoten
raeumt eigene Spuren erst, wenn die Map die Gruppe GAR nicht mehr nennt.
Die Zeilen dieser Klasse bleiben geparkt; die CHUNK-Kopien derselben Klasse
(Reststand auf retired Knoten) werden seit Plan 5 Task 4 vom Chunk-GC
eingesammelt — siehe «Stale-Chunks» im Rebuild-Abschnitt unten.

## Crash-Matrix: Was ist auf echten Prozessen bewiesen

`crates/nodaric-node/tests/meta_crash.rs` (drei echte
`nodaric-node`-Prozesse je Szenario, SIGKILL, Restart auf denselben Dateien;
Portbloecke 19801+/19811+/19821+, sequenziert ueber ein Test-Mutex;
Gesamtlauf ~3 min debug):

| Test | Szenario | Beweis |
| --- | --- | --- |
| `kill_9_during_writes_recovers_no_loss` | 500 Put-flug, SIGKILL eines zufaellig Nodes mitten im Flug + zweiter Kill mitten im Restart-Zyklus | Alle quittierten Werte auf allen Nodes mit exakt gleicher Version/etag lesbar; keine Phantomwerte (Keyspace-Rundgang gegen das Manifest); Version uniqueness; 503-Fenster WAHREND des Ausfalls erwartet und assertiert (design.md 126–128: reads weiter, writes 503, kein unterreplizierter Ack); Rejoin stellt volle Schreibbarkeit wieder her |
| `kill_during_split` | Split-prepare, SIGKILL des Mutter-Leaders zwischen prepare und commit, Restart, commit; zusaetzlich Kill eines Nicht-Leaders mitten im Ship + GC-Paesse | Binärer Map-Zustand: unveraendert ODER voellig gespalten (beide Kinder serviert) — „kein Mittelding“ ueber `owns`/authoritative-Map und Servier-Proben; Mutter-Gate gueltig (offen oder TTL-entlassen), Writes fliessen; alle Vor-Kill-Werte lesbar |
| `leader_transfer_stability` | 100 Put-ueber ~60 s bei Fuehrungswechsel alle ~6 s (`/raft/{group}/transfer-leader`, 10 wirksame Flips gemessen) | Keine Doppelversion (Response-Indexmenge = 100 eindeutige), kein Rollback (Phasenproben auf allen drei Knoten, einmal gesehene Version nie kleiner), Response↔SM deckungsgleich; Retry-Idempotenz nach 503 dokumentiert (neuer Index legal, etag bleibt) |

Nicht direkt e2e’d (Ledger): der Buchstabenfall „TTL-Ablauf EXAKT mitten im
Commit-RPC“ (die Matrix ueberschreitet das TTL-Fenster real im Kill-Zyklus,
der Witness-Re-Prepare-Pfad ist in Task 14 unit-/in-process bewiesen);
Snapshot-Install-Mid-Crash auf der rechten Gruppe ist ueber die Ship-Variante
abgedeckt, ein Kill zwischen `split-start` und letztem Verify-Schritt ist
statistisch, nicht deterministisch getroffen.

## S3-Benutzer verwalten (`s3-user`)

Die S3-Authentifizierung ist SigV4 mit lokalen Benutzern (kein IAM —
dokumentiertes Non-Goal). Benutzer liegen in der Config-SM (repliziert).
Alle drei Subcommands laufen gegen die G1-Config-Route, die Follower mit 503
ablehnt («not config leader») — alle drei RPC-Adressen probieren, bis eine
davon funktioniert (exakt so macht es `scripts/tests/s3_clients.sh`):

```bash
SECRET="$(cat .dev-cluster/raft.secret)"

# Anlegen (ohne --access-key erzeugt der Server den Access Key):
for addr in 9101 9102 9103; do
  nodaric s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" && break
done
# Ausgabe: access_key: ... / secret: ... — das Secret erscheint NUR hier.

# Listen (Secrets maskiert):
for addr in 9101 9102 9103; do
  nodaric s3-user list --addr "127.0.0.1:$addr" --secret "$SECRET" && break
done

# Loeschen:
for addr in 9101 9102 9103; do
  nodaric s3-user delete --addr "127.0.0.1:$addr" --secret "$SECRET" \
    --access-key <ak> && break
done
```

Secret-Handling:

- Das Secret wird bei der Erzeugung **einmalig** gedruckt und laesst sich
  spaeter nicht mehr beschaffen (`list` zeigt nur die Maske). Verlorenes
  Secret: Benutzer loeschen und neu anlegen.
- Benutzer und Secrets liegen im Klartext in der Config-SM — dieselbe
  Vertrauensdomaene wie das raft-secret (LAN-Trust, kein TLS:
  Betreiber-Entscheid).
- Secrets nie ins Repo oder in Status-Outputs schreiben; im Dev-Cluster
  leben sie nur in der Shell-Ausgabe des Erzeugungs-Schritts.

## S3-Clients: aws-cli / rclone / s3fs (Plan 3, Task 13)

Die Akzeptanz-Suite `scripts/tests/s3_clients.sh` bootet einen frischen
Dev-Cluster, legt einen S3-Benutzer ueber die CLI an und laesst echte
Clients gegen die S3-Ports 9001-9003 laufen (aws: klein + 50-MiB-Multipart +
ls/rm, rclone: copy/lsl/Bulk-Delete, s3fs: Mount + Roundtrip — ueber alle
drei Nodes, Read-/Write-Forwarding inbegriffen). Laufzeit < ~3 min; das
Skript ist der Betriebsbeweis — bei Wire-Aenderungen zuerst hier lang laufen.

### aws-cli (v1)

```bash
export AWS_ACCESS_KEY_ID=<ak> AWS_SECRET_ACCESS_KEY=<secret>
export AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
# SigV4 explicit (die Oberflaeche verifiziert nur SigV4):
printf '[default]\nregion = us-east-1\nsignature_version = s3v4\n' > aws.config
export AWS_CONFIG_FILE=aws.config
aws --endpoint-url http://127.0.0.1:9001 s3 mb s3://bucket
aws --endpoint-url http://127.0.0.1:9001 s3 cp file.txt s3://bucket/file.txt
```

Path-Style ist bei IP-Endpoints automatisch (botocore). `s3 ls` nutzt
ListObjectsV2 mit Delimiter; `--prefix` gibt es bei `s3 ls` nicht — das
Praefix gehoert in die URI (`s3://bucket/sub/`).

### rclone

```ini
; rclone.conf
[acc]
type = s3
provider = Other
access_key_id = <ak>
secret_access_key = <secret>
endpoint = http://127.0.0.1:9001
force_path_style = true
region = us-east-1
```

```bash
rclone --config rclone.conf copy ./dir acc:bucket/prefix
rclone --config rclone.conf lsl acc:bucket/prefix
rclone --config rclone.conf delete acc:bucket/prefix   # Bulk DeleteObjects
```

rclone listet standardmaessig mit ListObjects **V1** (`marker`/`prefix`/
`delimiter`) — die Surface serviert beide List-Formen (V1 seit Task 13).

### s3fs (nur mit FUSE — headless/CI: SKIP ist ok)

Manuelle Anleitung (das Skript mountet, ls't, schreibt 3 MiB und liest zurueck,
sobald `/dev/fuse` + `s3fs` + `fusermount` existieren):

```bash
printf '%s:%s\n' <ak> <secret> > passwd-s3fs && chmod 600 passwd-s3fs
mkdir -p /mnt/nodaric
s3fs <bucket> /mnt/nodaric \
  -o url=http://127.0.0.1:9001 \
  -o use_path_request_style \
  -o sigv4 \
  -o passwd_file=passwd-s3fs \
  -o endpoint=us-east-1 \
  -o listobjectsv2
ls /mnt/nodaric                      # Bucket-Inhalt (V2-Liste)
dd if=/dev/urandom of=/tmp/x bs=1M count=3
cp /tmp/x /mnt/nodaric/x.bin         # PUT beim Close
cat /mnt/nodaric/x.bin | md5sum      # == md5sum /tmp/x
mkdir /mnt/nodaric/sub               # Directory-Marker ("sub/", 0 Bytes)
fusermount -u /mnt/nodaric
```

Erwartetes Verhalten: Mount dauert 1-2 s (CheckBucket-List); `ls` zeigt
Objekte + Verzeichnisse; `cp` laedt beim Close hoch (Roundtrip erst nach
Close pruefen). Ohne `-o listobjectsv2` listet s3fs mit V1 — beide funktionieren.

### Wire-Vertrag, den die Clients sehen (Task-13-Fixes)

- **Root-Mount**: `GET /` = ListBuckets, `/{bucket}`, `/{bucket}/`
  (Trailingslash — s3fs-CheckBucket), `/{bucket}/{*key}`; der alte
  `/v1/s3`-Praefix bleibt parallel. SigV4 wird gegen den REALLEN Wire-Pfad
  verifiziert.
- **Query-Kanonisierung** (SigV4): Decode + Re-Encode pro Komponente —
  bedient botocore (kodierte Wire-Query) UND s3fs (rohe Wire-Query, kodierte
  Signatur, z. B. `delimiter=/` vs `delimiter=%2F`).
- **aws-chunked**: Dekodiert am Body-Strom (Chunk-Framing + Trailer);
  `chunk-signature`-Werte und Trailer-Checksummen werden NICHT verifiziert
  (Integritaet kommt aus BLAKE3/Manifest — Task-8-Regel). Der fruehere
  501-Guard ist entfallen.
- **Read-/Write-Forwarding**: jeder Nodebedienung — GET/HEAD auf einem
  Meta-Follower forwardet die Register-Zeile an den Meta-Shard-Leader (G1);
  Multipart-Part-Adds laufen atomar am Leader (parallele Parts, wie
  aws-cli/s3transfer sie schickt, verlieren keine Updates).
- **ListMultipartUploads**: bleibt 501 — kein Ziel-Client brauchte es
  (aws/rclone completen aus ihrer eigenen Part-Liste; dokumentierte Wahl).
- **CompleteMultipartUpload**: verlangt die exakte Part-Menge der Session
  (strenger als S3 — fuer aws/rclone korrektes Verhalten, dokumentiert).
- **Directory-Marker** (`dir/`, 0 Bytes): vollwertige Objekte (PUT/HEAD/
  GET); mit Delimiter foldet die Merge-Engine sie in die Common-Prefix-
  Gruppe (Clients sehen das Verzeichnis).
- **CopyObject**: `?versionId=` wird am ROHEN Header verworfen (vor der
  Prozent-Dekodierung); Versioning ist kein Plan-3-Thema.
- **Multi-Range**: wird als ganzer Inhalt (200) serviert (dokumentierter
  Shortcut seit Task 11; keine der Zielsendern braucht Multi-Range).

## restic als Backup-Client (Plan 5, Task 1)

Die Akzeptanz-Suite `scripts/tests/restic_e2e.sh` faehrt echtes restic (apt
0.18.1) gegen einen frisch booteten Dev-Cluster: Home-Baum (50.000 Dateien)
+ 300-MiB-Dump, backup/restore mit Byte-Vergleich (sha256-Listen),
`restic check` und der Parallel-Lock-Versuch (Review Focus 1). Das Skript
ist der Betriebsbeweis — bei S3-Flaechen-Aenderungen zusaetzlich zu
`s3_clients.sh` hier lang laufen.

### Repo-Setup (manuell)

```bash
# Cluster booten (Schnellstart), dann Bucket + Benutzer:
nodaric bucket create --addr 127.0.0.1:9101 \
  --secret "$(cat .dev-cluster/raft.secret)" --name restic
nodaric s3-user create --addr 127.0.0.1:9101 \
  --secret "$(cat .dev-cluster/raft.secret)" --access-key restic

export RESTIC_REPOSITORY="s3:http://127.0.0.1:9001/restic/"
export RESTIC_PASSWORD=<test-passwort>
export AWS_ACCESS_KEY_ID=<ak> AWS_SECRET_ACCESS_KEY=<secret>
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true

restic init
restic backup /pfad/zu/daten
restic snapshots
restic restore <snapshot-id> --target /tmp/restore
restic check
```

Plain HTTP läuft ohne jedes TLS-Flag (das Projekt ist ueberall Kern-HTTP;
restic/minio-go akzeptieren das `s3:http://`-Schema unveraendert). Path-Style
ist fuer IP-Endpoints automatisch (minio-go `BucketLookupAuto`). Es ist
keine Client-Flag noetig — dokumentierte Workarounds: keine
(Plan-3-Task-13-Disziplin).

### Fixtures fuer sinnvolle Läufe

restic packt + komprimiert (auto/zstd): komprimierbare Testdaten (Nullen,
Text, wiederholte Digeste) kollabieren auf Mini-Packs — der Datenpfad
läuft dann nie wirklich. Hochentrophe Fixtures verwenden (`/dev/urandom`, gesester
PRNG) — die Suite erzeugt seeded Fixtures (50.000 × 4-KiB-Home-Baum +
300-MiB-Dump + 512-MiB-Lock-Quelle), Erzeugung in Sekunden.

### Wire-Vertrag, den restic sieht (Plan 5, Task 1)

- **aws-chunked, beide Formen**: die Header-Form (`Content-Encoding:
  aws-chunked`, botocore) und die headerlose Streaming-Form (minio-go/
  restic: `x-amz-content-sha256: STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-
  TRAILER]`, kein Content-Encoding auf der Wire — Go serialisiert sein
  `TransferEncoding`-Feld nicht). Beide werden am Body-Strom dekodiert;
  `chunk-signature`-Werte und Trailer werden NICHT verifiziert (Task-8-
  Regel — Integritaet aus BLAKE3/Manifest).
- **Kein Multipart von restic aus**: restic packt in 16-MiB-Packs
  (`DefaultPackSize`), minio-go multipartet erst ueber seinem 200-MiB-
  `PartSize` → alle restic-Objekte sind einfache PutObjects. Der
  Multipart-Vertrag (md5-N-ETag, 5-MiB-Minimum, Session-Codec) bleibt via
  `s3_clients.sh` (aws-cli 50-MiB-Multipart) + `s3_multipart_e2e` verankert.
- **Lock-Semantik**: `restic backup` nimmt ein non-exclusives (append)
  Lock — parallele Backups sind restic-Intention (`openWithAppendLock`,
  exclusive=false). Exklusive Kommandos (`check`, `forget`, `prune`,
  `repair`, …) werden abgewiesen, solange ein Lock existiert („repository
  is already locked"); `restic unlock` entfernt veraltete Locks. Lock-
  Objekte liegen unter `locks/<id>` und durchlaufen vollen PUT/GET/LIST/
  DELETE-Zyklus.

### Bekannte Beobachtungen (keine Gaps)

- Der restic-Lock-Check wiederholt sich bei Load-Fehlschlägen
  (Backend-Settle-Retry, `checkForOtherLocks`): ein gelisteter,
  momentan nicht ladbarer Lock kann als `Load(<locks/…>) failed: …` im Log
  tauchen — restics Retry-Logik faengt das ab; nach dem Retry gilt der
  Stand der Liste.

## SigV4: Skew-Fenster, Replay-Grenze und Legacy-Keys (Plan 5, Task 9)

Seit Plan 5 Task 9 hat die SigV4-Flaeche die Betriebs-Grenzen unten (LAN-
Trust bleibt: kein TLS, kein IAM — sie sind dokumentierte Wahlen, keine
Bugs):

- **Skew-Fenster ±15 min:** `x-amz-date` ausserhalb des Fensters zur
  Server-Uhr wird mit 403 `RequestTimeTooSkewed` abgelehnt (die Grenze ist
  INKLUSIV: genau ±15 min wird noch akzeptiert). Missgebildete Stempel
  scheitern frueher mit 400 `Malformed`. Die Signatur-Logik selbst ist
  unveraendert — aws/rclone/s3fs signieren mit aktueller Zeit und laufen
  unveraendert (Anker: `s3_clients.sh`).
- **NTP ist jetzt operationell relevant:** ein Knoten mit Uhr-Drift > 15 min
  lehnt ALLE S3-Requests mit 403 `RequestTimeTooSkewed` ab — nicht einzelne.
  Zeit-Sync auf den Cluster-Hosts sicherstellen (chrony/ntp); nach einer
  Korrektur laufen S3-Clients ohne Gegenmassnahme weiter.
- **Legacy-Keys mit `/` (nicht migriert):** ein bestehender Access-Key mit
  `/` bleibt im Register, kann aber NIE authentifizieren —
  `parse_authorization` zerlegt den Credential-Scope an `/` und verlangt
  genau 5 Teile; ein solcher Key konnte schon vorher nicht authentifizieren
  (fail-closed, wie immer). Der Loesch-Pfad hat keine Charset-Pruefung:
  Alt-`/`-Keys bleiben loeschbar. Rotations-Pfad:
  `nodaric s3-user delete` + `nodaric s3-user create` — neu angelegte Keys
  muessen alphanumerisch sein (`a-z A-Z 0-9`, erzwungen an der Route und
  beim Config-Apply).
- **Replay-Schutz (ehrliche Grenze):** innerhalb ±15 min ist ein
  abgefangener Request wiederverwendbar — es gibt keinen Nonce-/Replay-Cache.
  Das Skew-Fenster begrenzt das Replay-Fenster auf 15 min; es ist KEIN
  Replay-Schutz. Das ist die LAN-Trust-Grenze (dokumentierter Betreiber-
  Entscheid; vor Exposure ausserhalb LAN revalidieren).

## Node-Tod: das Fenster bis zum Rebuild

Ablauf (Konstanten in `crates/nodaric-node/src/runtime.rs`, Failure-Modell in
`nodaric-membership::failure`):

1. **Ping** laeuft alle 1 s gegen alle Peers (`GET /v1/status`).
2. Erster Fehlschlag -> **Suspect**; bleiben die Fehlschlaege 3 s an, wird der
   Peer **Dead** (Failure-Timeout 3 s). Tote Nodes wandern in den
   Dead-Node-Cache und werden alle 10 s erneut geprueft — ein wieder
   erreichbarer Knoten lebt automatisch wieder auf.
3. **Rebuild-Erkennung** laeuft alle 10 s auf dem Config-Leader und zaehlt
   nur **Dead**-Peers (Suspect ist ein einzelner Ping-Fehlschlag — zu
   aggressiv fuer einen Rebuild).
4. Einreihung und Worker-Pass laufen im selben Takt.

Resultat: vom Node-Tod bis zum Job-Start typischerweise **~5–20 s** (Dead-
Erkennung ~3–4 s + Erkennungs-Takt bis 10 s). Die UI pollt mit ~2 s und zeigt
den Job direkt danach.

**Grenze: Manifest ohne Carrier (Datenverlust-Klasse).** Verschwindet das
Manifest auf ALLEN ueberlebenden Daten-Knoten (alle r Owner tot), ist das
Objekt unlesbar (503) und kein Rebuild-Job bildebbar (kein Replikat als
Quelle — task-14-report §2): Recovery nur ueber Backup/Restore. Der
Read-Pfad ist seit Fixwave B1 drift-tolerant (Manifest-Fetch content-
addressed von allen Daten-Knoten); offen bleibt allein dieser
„Manifest ueberall weg"-Fall.

**Grenze: 3 Knoten + Default-Faktor 3 (r=3).** Ein Chunk hat drei Owner;
faellt einer aus, sind die uebrigen zwei die Quellen — es gibt keinen
vierten, disjunkten Ziel-Knoten. Die Erkennung loggt dann
`Eintraege ohne disjunktes Ziel` (no_target) und reiht NICHTS ein: die
Replikation ist erst mit weiteren Knoten wiederherstellbar. Im 3-Knoten-
Cluster erscheint der Rebuild-Job ueber den **Replace-Weg** (Abschnitt
«Replace-Crash-Fenster»): der Ersatz-Knoten ist Kandidat, aber kein Owner —
er wird zum Ziel, und der Worker fuellt ihn.

Was Admins NICHT tun:

- **Chunk-Dateien (`<data_dir>/chunks/`) nie manuell loeschen:** der Chunk-GC
  besitzt die Loeschung. Chunks sind content-addressed; nur sein
  Referenz-Scan weiss, welche Chunks noch referenziert sind (Manifeste ueber
  alle Gruppen, samt In-Flight-Writes hinter der Grace). Manuelles Loeschen
  zerstoert lebende Daten.
- `rebuild-queue.json` bei laufendem Koordinator nicht per Hand editieren:
  der Koordinator ist der einzige Writer und ueberschreibt beim naechsten
  Save.
- Stale-Chunks rueckkehrender/ersetzter Knoten nicht manuell aufraumen:
  die Ownership-Verwertung des Chunk-GC (Plan 5 Task 4, Klasse 4) sammelt
  sie automatisch ein — siehe unten.

### Ownership-Verwertung (Klasse 4, Plan 5 Task 4): was der Chunk-GC einsammelt

Der Chunk-GC (`gc_chunks.rs`, Config-Leader, Planner-Takt) haelt nicht mehr
blind alle Kopien referenzierter Chunks. Eine Kopie auf einem Daten-Knoten
faellt (nach Grace + `?max_age_ms=` am Ort der Loeschung), wenn die
Sicherheitsregel erfuellt ist:

1. der Chunk ist von einem lebenden Register/Manifest referenziert
   (Referenz-Scan bleibt Vorrang — Ledger H1; unreferenzierte Chunks laufen
   weiter ueber den Waisen-Pfad),
2. der Knoten ist kein Owner des Eintrags (seine Adresse steht nicht in der
   Owner-Adressmenge der referenzierenden Manifest-Eintraege bzw.
   Part-Owner lebender Upload-Sessions),
3. mindestens ein Owner ist ein committetes Mitglied UND traegt den Chunk
   im selben Sweep-Pass (verifizierter Traeger: sein Inventory hat den Hash
   gemeldet — damit ist die Kopie bewiesen nicht die letzte erreichbare).

Damit werden Residuen ersetzt/entfernter Knoten eingesammelt, sobald die
Rebuild-Migration abgeschlossen ist: nach dem V2-Commit listet kein
lebendes Manifest den Alt-Owner mehr, committete Owner tragen weiter — die
Alt-Owner-Kopie faellt in einem spaeteren Takt. Laufende Rebuilds sind
uber die Grace gedeckt (die Ziel-Kopie des Workers ist frisch) und ueber
die Regel «Owner bis zum Commit» geschuetzt.

**Bewusst NICHT eingesammelt (geparkt):**

- **Owner-lose Manifest-Kopien** (geparkt, aus zwei unterschiedlichen
  Gruenden): `manifest_hash` eines Registers — der LesePFAD laedt es
  content-addressed ueber ALLE Daten-Knoten, jede Kopie ist ein lebender
  Traeger, nie die letzte. `prev` einer V2-Kette — der LesePFAD laedt es
  NIE (er laedt nur das aktuelle Manifest); der `prev`-Park ist eine
  bewusste konservative Entscheidung (V2-Ketten-Invariante: ein V2-Commit
  darf das Vorgaenger-Manifest nicht zerstoeren — es bleibt als Traeger
  bestehen), kein LesePFAD-Fakt. Prev-Ketten akkumulieren dadurch.
- **Kopien auf Knoten, die die committete Map nicht mehr nennt:** der Sweep
  faehrt nur Mitglieder an — ein vollstaendig entfernter Knoten ist keine
  Sweep-Route. Seine Chunk-Dateien sind Dekommisionierungs-Reststand
  (Betriebs-Route: Knoten aus dem Cluster nehmen und dessen Daten-Verzeichnis
  entfernen/loeschen ist Operatorsache — der GC erreicht den Knoten nicht).
- **Zeilen-Residuen der Klasse 4** (Log/SM-Spueren auf retired Knoten an
  lebenden Gruppen): group-GC-Parkstand, siehe oben.

### Chunk-GC frozen: das `gc_health`-Watchfeld (Plan 5, Task 5)

Der Chunk-GC bricht jeden Pass fail-closed ab, wenn er den Referenzsatz
nicht vollstaendig aufbauen kann: entweder scheitert der Register-Scan
einer Shard-Gruppe (kein erreichbarer Leader — Ursache `register_scan`)
oder das Manifest eines Registers liegt bei KEINEM Daten-Knoten
(Ursache `manifest_missing` — der FREEZER: alle Carrier tot). Abgebrochener
Pass = Null-Loeschungen (fail-closed), die Objekte bleiben. Vor Plan 5
Task 5 war das nur eine Warnung alle 10 s im Leader-Log sichtbar
(Plan-3-T7-M1); seitdem zaehlt der Sweep-Loop auf dem Config-Leader die
Abbrueche je Ursachen-Klasse und zeigt den Stand im Status — Feld
`gc_health` (nur auf dem Config-Leader gefuellt, sonst null — gleiches
Muster wie `meta_stats`; RAM-only: Node-Neustart oder Fuehrungswechsel
setzt die Zaehler zurueck):

| Feld | Bedeutung |
| --- | --- |
| `state` | `healthy` oder `frozen` — frozen = eine Ursachen-Klasse steht seit >= 3 aufeinanderfolgenden Abbruechen (beim 10-s-Takt: ~30 s Dauerfehlzustand). Ein einzelner transienter Ausreisser (Fuehrungswechsel) eskaliert nicht. |
| `consecutive_failures` | Aufeinanderfolgende Abbruch-Passe je Ursache seit dem letzten erfolgreichen Pass: `register_scan` oder `manifest_missing`. Ein erfolgreicher Pass resetiert alle Zaehler. |
| `last_error` | Fehlerstring des letzten Abbruchs (deutsch, wie im Log). Bleibt auch nach Erholung stehen — der Massstab ist `state` + Zaehler. |
| `last_success_ms` | Epoch-ms des letzten erfolgreichen Passes (null = seit Start keiner). |

**Watch-Pflicht statt Auto-Alerting** (Non-Goal des Plans): `gc_health`
bei langsamem GC nachpruefen oder `state` pollen — es gibt keinen
automatischen Alarm.

**Hinweis nach Fuehrungswechsel:** die Zaehler sind RAM-only — ein neuer
Config-Leader startet bei null, `state` liest also direkt nach dem
Fuehrungswechsel kurzfristig `healthy`. Ein PERSISTENTER Freezer (z. B.
dauerhaft verlore Carrier) friert auf dem neuen Leader in ~30 s erneut ein
(3 × 10-s-Takt). Ein `healthy`-Bild unmittelbar nach dem Fuehrungswechsel
ist deshalb keine Entwarnung: der Stand muss ~30 s lang `healthy` bleiben,
bevor die Ursache als behoben gilt.

**Operator-Aktion bei `state: frozen`:**

1. `last_error` lesen: `manifest_missing` nennt den Hash des fehlenden
   Manifests — dasselbe Datenverlust-Symptom wie «Grenze: Manifest ohne
   Carrier» oben (das Objekt ist ohnehin unlesbar; der GC kann es nicht
   ersetzen, er friert nur ein).
2. `register_scan`: die genannte Gruppe pruefen — ein downgegangener /
   unerreichbarer Replikat-Knoten ohne Leader ist die Ursache; Knoten
   wieder hochbringen, bei Dauerverlust der Replace-Weg oben.
3. `manifest_missing`, Carrier voruebergehend weg: den Knoten wieder
   hochbringen — traegt seine Platte das Manifest noch, holt ihn der
   naechste Sweep-Pass wieder ein und `state` faellt zurueck auf
   `healthy`.
4. `manifest_missing`, Carrier endgueltig verloren: betroffenen Member
   ersetzen (`nodaric replace`, Abschnitt oben), wenn die Mitgliedschaft
   repariert werden muss, und das Objekt aus dem Backup wiederherstellen —
   ein verlorenes Manifest kann der GC nicht neu erzeugen.
5. Nach Behebung: `state` muss auf `healthy` zurueckfallen und
   `consecutive_failures` leer werden (ein erfolgreicher Pass resetiert).
   Bleibt frozen: Leader-Log pruefen (`chunk-gc: ... Pass abgebrochen`).

## Admin-UI: Bedeutung des Rebuild-Rings

UI oeffnen: `http://127.0.0.1:8091` (node-1). Das Panel gibt es auf dem UI-
Port aller drei Nodes — auf Followern steht statt der Jobs ein Pointer auf
den Config-Leader. Tab **Rebuild**.

- **Ring:** die Cluster-Knoten auf einem Kreis (sortiert nach Node-ID, im
  Uhrzeigersinn ab oben; Label = erste 8 Hex-Zeichen der Node-ID).
  Animierte Kanten = aktive Flüsse Quelle -> Ziel. Kanten gibt es nur fuer
  Jobs in `queued`/`running`; Endpunkte ausserhalb der Mitgliedschaft (z. B.
  ein bereits ersetzter Knoten) bekommen keine Kante — die Tabelle zeigt die
  Zeile trotzdem.
- **Job-States:** `queued` (wartend, grau), `running` (laeuft, gruen
  pulsierend), `done` (abgeschlossen, blau, blendet aus), `failed`
  (fehlgeschlagen, rot).
- **Fluss-Tabelle** unter dem Ring: von -> nach | Objekt | MB/s |
  Fortschritt | ETA | Status. Polling ~2 s, sequenziell (die naechste Abfrage
  startet erst nach der vorherigen).
- **Historie:** die letzten 20 `done`/`failed`-Jobs (neueste zuerst) mit
  Dauer. Dieselbe Job-ID kann nach einem `failed`-Historieeintrag wieder in
  der Aktiv-Liste auftauchen (Retry) — die Historie wird nicht geloescht.
- **Bandbreiten-Deckel:** `rebuild_max_mib_per_s` paced den Kopiestrom je
  Job; die MB/s-Spalte ist die gemessene Kopier-Rate.
- **ETA:** `eta_s` = Rest-Bytes / aktuelle Rate. Caveat: wechselt der Worker
  auf einen anderen Source zurueck (Fallback), kann die Rate kurz einbrechen
  (bytes_done konvergiert — Ledger T15-M4), und die ETA springt mit. Die ETA
  ist Schaetzung, nicht Zusage.
- **Retry-Verhalten:** ein failed-Job wird vom Worker retryt (erster Retry
  10 s nach dem ersten Fehlschlag, pro weiterem Fehlschlag verdoppelt,
  saettigt bei 10 s × 2^20; max. 3 Versuche). Die Erkennung reiht ihn waehrend
  seines Daseins in der Queue NICHT erneut ein (Dedupe ueber alle States) —
  Retries sind Worker-Politik. Nach Erschoepfung bleibt der Job `failed` +
  warn im Leader-Log; der Fehler (`last_error`) steht dort, die UI zeigt nur
  State und Versuche.
- **Operator-Aktion bei erschoepftem Job:** Ursache beheben (Ziel-Knoten
  erreichbar, Platz im data_dir), dann Queue-Reset: den koordinierenden Knoten
  stoppen, `data_dir/rebuild-queue.json` loeschen, neu starten. Die Erkennung
  leitet alle offenen Migrationen neu ab (die Queue ist re-ableitbar; Dedupe
  blockiert nur vorhandene Eintraege). Nebeneffekt: die Telemetrie-Historie
  startet leer.

## Admin-UI: Login, Tokens und Schreib-Fläche (Plan 4)

Die Web-UI ist seit Plan 4 eine Schreib-Fläche hinter einem Admin-Login
(Spec: `docs/design-plan4-admin-ui.md`, Amendement in `docs/design.md`). Der
öffentliche Statusbereich (Status-/Rebuild-Endpunkte) bleibt ohne Anmeldung
lesbar — schreibend sind nur die `/v1/ui/*`-Routen hinter dem Login.

### Login und Admin-Tokens

Admin-Tokens liegen clusterweit in der Config-SM (repliziert, nur der Hash —
der Klartext existiert serverseitig nirgends). Verwaltet werden sie per CLI
über die G1-Route; wie bei `s3-user` alle drei RPC-Adressen probieren, bis
eine funktioniert (Follower antworten mit 503 «not config leader»):

```bash
SECRET="$(cat .dev-cluster/raft.secret)"
for addr in 9101 9102 9103; do
  nodaric admin-token create --addr "127.0.0.1:$addr" --secret "$SECRET" && break
done
# Ausgabe: id: <16-hex>  token: <64-hex> — das Token erscheint NUR hier, einmalig.
```

- `nodaric admin-token list` zeigt nur Fingerprints (erste 8 Hex des Hashes),
  nie Klartext. `nodaric admin-token revoke --addr ... --secret ... --id <id>`
  widerruft ein Token (404, wenn die id fehlt oder schon revoked ist).
- Verlorenes Token: revoke + neu anlegen — das Klartext-Token lässt sich
  nicht wieder beschaffen (wie beim `s3-user`-Secret).
- UI öffnen: `http://127.0.0.1:8091` (node-1; die Schreib-Routen gibt es auf
  dem UI-Port aller drei Nodes). Tab **Buckets**, Token in das Login-Feld
  eingeben. Der Login (`POST /v1/ui/login`) setzt das Session-Cookie
  `nodaric_ui_session` (HttpOnly, SameSite=Strict, Path=/).

### Session-Semantik

- **TTL 12 h** mit gleitendem Refresh — jeder authentifizierte Request lädt
  die Session ab; Browser-Session-Cookie ohne Max-Age.
- **Revocation tötet laufende Sessions sofort** (Betreiber-Entscheid): die
  Middleware prüft den Token-Status bei JEDEM Request gegen die aktuelle
  Config-SM. Nach `admin-token revoke` liefert die alte Session ab dem
  nächsten Request 401 — nicht erst nach TTL-Ablauf.
- **Rate-Limit:** 10 Fehlversuche je IP in 60 s → 429 `rate_limited` für 60 s
  (RAM-Zähler; nach 60 s wieder frischer Versuch).
- **CSRF:** alle Nicht-GET/HEAD-Routen unter `/v1/ui/*` verlangen den Header
  `X-Nodar-UI: 1` (sonst 400 `csrf_guard`). Die UI setzt den Header zentral im
  Fetch-Helper — nie von Hand nachbauen; externe Skripte, die `/v1/ui/*`
  schreiben, müssen ihn selbst mitschicken.

### Seitenüberblick

- **Login-Gate:** bei 401 flippt die App aufs Login-Panel. Status- und
  Rebuild-Tab bleiben ohne Session sichtbar (ihre Endpunkte braucht keine
  Auth); das Gate kommt reaktiv, wenn eine UI-Route 401et.
- **Buckets:** Liste mit Name, Faktor und Owner. Aktionen: anlegen (Name +
  Faktor), Faktor/Owner patchen, löschen — leer sofort (Confirm), nicht leer
  rekursiv: Bestätigungsdialog zeigt zuerst die Dry-Run-Anzahl der Keys,
  dann läuft ein Lösch-Job mit Polling (`deleted_keys`/`total_keys`, Balken
  geklemmt, Rohezahlen ehrlich); Abbrechen zwischen den Batches möglich
  (State `cancelled`, Rest bleibt).
- **FileBrowser** (pro Bucket, über den «Browser»-Button in der Bucket-Zeile):
  Ordner-/Objekt-Listing mit Breadcrumbs und «Mehr laden» (Cursor-Pagination),
  Upload mit Fortschrittsbalken (XHR-Stream), Download (Blob), Datei löschen
  (Confirm, idempotent), Ordner anlegen (Directory-Marker via `?folder=1`),
  Ordner rekursiv löschen (Dry-Run-Count → Confirm → Job-Polling wie beim
  Bucket; inklusive der Keys unter dem Präfix und des Markers selbst).

### Grenzen (dokumentierte Wahl, keine Bugs)

- **Kein Inhalts-Editing** im Browser (bestätigte Betreiber-Grenze) und kein
  Rename von Dateien/Ordnern (copy+delete bleibt API-Sache).
- **Lösch-Jobs sind flüchtig:** RAM-Registry ohne Persistenz — nach einem
  Node-Neustart liefert `GET /v1/ui/deletes/{id}` 404. Ein Node-Neustart
  während eines Jobs bricht ihn ab; der Ist-Stand geht verloren.
- **LAN-Trust:** kein TLS; das Token steht im Klartext nur in der einmaligen
  CLI-Ausgabe (dieselbe Vertrauensdomäne wie `s3-user`-Secrets und das
  raft-secret — Betreiber-Entscheid). Vor Nicht-LAN-Exposure gilt die
  Backlog-Wartepunkt-LAN-Trust-Revalidierung.
- **Zähl-Abweichung:** Dry-Run-Count und Job-`total_keys` können unter Apply-Lag
  um eine Zeile divergieren — die UI zeigt beide Zahlen ehrlich.

### Umgebungshinweis Dev-Cluster

Port 8091 wurde früher vom ntfy-Container blockiert; der Container wurde
deaktiviert (Betreiber-Entscheid). Falls je gebraucht:
`docker start odysseus-ntfy-1` startet ihn wieder — dann blockiert er 8091
und der Dev-Cluster-UI-Port muss weichen (Container stoppen oder UI-Port
wählen).

### Manueller Admin-UI-Smoke (Browser gegen den Dev-Cluster)

Voraussetzung: Dev-Cluster läuft (`./scripts/dev-cluster.sh`, bis «Cluster
läuft»), `ui/dist` gebaut (`cd ui && npm install && npm run build`), Port
8091 frei (Umgebungshinweis oben). Erwartung pro Schritt steht dahinter.

1. **Token anlegen:** die `admin-token create`-Schleife oben ausführen —
   Erwartung: Ausgabe mit `id:` und `token:` (einmalig; Token sicher notieren).
2. **Login:** `http://127.0.0.1:8091` öffnen, Tab Buckets, Token eingeben —
   Erwartung: Login erfolgreich, Bucket-Liste sichtbar (anfangs leer).
   Gegenprobe: falscher Token → Fehlermeldung; 10x falsch → gesperrt; der 11.
   Versuch → 429 (60 s Sperre).
3. **Bucket anlegen:** Name `ui-smoke`, Faktor 3 — Erwartung: Zeile erscheint
   mit Owner `admin`; derselbe Name erneut → Fehler `already_exists` im Dialog.
4. **Datei hochladen:** «Browser» öffnen, eine kleine Datei (z. B.
   `/tmp/smoke.txt`) auswählen — Erwartung: Fortschrittsbalken läuft bis
   100 %, danach zeigt das Listing die Datei mit Grösse/Zeitstempel.
5. **Browser-Listing prüfen:** die Datei ist sichtbar (Eintrag, nicht
   Ordner); bei grossen Ordner-Inhalten erscheint «Mehr laden» und hängt
   die nächste Seite an.
6. **Herunterladen:** Download der Datei klicken — Erwartung: Browser
   speichert sie; `md5sum` der geladenen Datei == `md5sum` des Originals.
7. **Datei löschen:** «Löschen» klicken, Confirm — Erwartung: Datei
   verschwindet aus dem Listing (204, idempotent — ein zweiter Löschauftrag
   wäre ebenfalls ok).
8. **Ordner anlegen:** «Ordner anlegen» mit Name `smoke` — Erwartung:
   Ordner-Zeile `smoke/` im Listing (Directory-Marker, 0 Bytes).
9. **In den Ordner eine Datei legen:** per Breadcrumb in `smoke/`
   navigieren, dort eine Datei hochladen — Erwartung: Datei im Ordner-Listing.
10. **Ordner rekursiv löschen:** auf `smoke/` «Ordner löschen» — Erwartung:
    Confirm zeigt die Dry-Run-Anzahl (mind. 1 Key + Marker); nach Bestätigung
    pollt der Job bis `done`; Ordner, Marker und enthaltene Keys sind weg.
    Gegenprobe (optional): grossen Prefix wählen, während `running` abbrechen —
    Erwartung: State `cancelled`, ehrlicher Ist-Stand, Rest bleibt.
11. **Bucket löschen:** zurück zur Bucket-Liste, `ui-smoke` löschen —
    Erwartung: der Bucket ist leer (alles gelöscht) und verschwindet sofort;
    ist er doch nicht leer, zeigt der rekursive Weg den Dry-Run-Count und
    löscht per Job.
12. **Revocation-Check (optional):** Token per CLI revoke — Erwartung: der
    nächste authentifizierte UI-Request liefert 401 und die App flippt aufs
    Login-Panel (sofortiger Tod, keine TTL-Wartezeit); ein neu angelegtes
    Token funktioniert wieder.

## Manueller UI-Smoke (Rebuild-Ring gegen den echten Cluster)

Voraussetzung: `ui/dist` existiert (sonst einmalig `cd ui && npm install &&
npm run build`).

```bash
./scripts/dev-cluster.sh                        # Terminal 1, bis «Cluster laeuft»
```

Terminal 2 — Benutzer + Testobjekt (damit ueberhaupt Chunks im Cluster sind):

```bash
SECRET="$(cat .dev-cluster/raft.secret)"
for addr in 9101 9102 9103; do
  nodaric s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" \
    --access-key smoke && break
done
# secret aus der Ausgabe uebernehmen:
export AWS_ACCESS_KEY_ID=smoke AWS_SECRET_ACCESS_KEY=<secret>
export AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
printf '[default]\nregion = us-east-1\nsignature_version = s3v4\n' > aws.config
export AWS_CONFIG_FILE=aws.config
aws --endpoint-url http://127.0.0.1:9001 s3 mb s3://smoke
dd if=/dev/urandom of=/tmp/smoke.bin bs=1M count=20
aws --endpoint-url http://127.0.0.1:9001 s3 cp /tmp/smoke.bin s3://smoke/x.bin
```

1. **Endpoint am echten Node:**
   `curl -s http://127.0.0.1:8091/api/v1/rebuild | jq '{coordinator, jobs, history}'`
   — `coordinator` = RPC-Adresse des Config-Leaders (hier: 9102); auf
   Followern sind `jobs`/`history` leer (Pointer-Form).
2. **Panel:** den UI-Port des Koordinaten öffnen (Koordinaten-Port 910X ->
   UI-Port 809X, z. B. `http://127.0.0.1:8092`) -> Tab Rebuild ->
   Leer-Zustand «Kein Rebuild aktiv»; auf den beiden anderen UI-Ports
   (8091/8093) steht statt dem Ring die Info-Zeile «Koordinator: <rpc-addr>».
3. **Kill-Szenario (3 Knoten, r=3):** einen Knoten killen, der NICHT der
   Koordinat ist (Beispiel bei Koordinat 9102 — node-2):
   `pkill -f "nodaric-node node --config .dev-cluster/node-3/node.toml"` ->
   innerhalb ~20 s steht im Log des Koordinaten
   (`.dev-cluster/logs/node-2.log`) pro Erkennungs-Takt (10 s)
   `rebuild: N Eintraege ohne disjunktes Ziel` — kein Job (Grenze oben, kein
   Fehler; N = Anzahl Fragmente + Manifest des Testobjekts). Das Cluster
   bleibt schreibbar (Quorum 2/3).
4. **Live-Job:** bewiesen durch den e2e-Test mit r=2-Testnaht:
   `cargo test -p nodaric-node --test rebuild_e2e telemetry_visible_during_rebuild`
   (Kill -> queued -> running mit pct/MB/s -> done in der Historie). Am
   Dev-Cluster erscheint ein echter Job ueber den Replace-Weg (Ersatz-Knoten
   = Ziel).
5. **Raeumen:** Terminal 1 mit Strg-C beenden; node-3 zurueckbringen:
   `target/debug/nodaric-node node --config .dev-cluster/node-3/node.toml &`
   (Rejoin ueber Gossip + statische members-Liste).

## Bekannte Flake-Klassen und Watch-Items

- **Store-Lock beim In-Process-Re-Open (IM PRODUKT BEHOBEN, Task 18):** Ein
  Neustart derselben Rolle auf derselben Datei konnte unter CPU-Last mit
  `Database already open. Cannot acquire lock.` fehlschlagen — redb haelt die
  Sperre kurz laenger als die letzte Store-Referenz zaehlbar ist (straggeln-
  der Transaktions-Graph). Fix: `Store::open` (`crates/nodaric-store/src/lib.rs`)
  waehlt genau diesen Fehler bounded (5 s) nach; echte Dauerkollision meldet
  weiterhin denselben Fehler. Unit-Test: `open_wartet_bounded_auf_lockfreigabe`.
  Fuer den Betrieb heisst das: Restart auf denselben Dateien ist konkurrenz-
  sicher, der Node-Boot blockiert hoechstens kurz am Open.
- **Port-Race (Ledger E, harnessseitig behoben — Plan 5 Task 2):** Das
  fruehere bind-read-drop liess den reservierten Port zwischen Reservierung
  und Node-Bind stehlen (paralleles Test-Binary oder Ephemeral-Allokator) →
  AddrInUse. Die In-Process-Helfer halten den Listener jetzt bis kurz vor dem
  Node-Start (`plan_node` haelt, `raft_node_config` gibt frei — der letzte
  Helfer-Schritt vor `start()`); `ProcessCluster` folgt demselben Muster
  (halten bis kurz vor dem Spawn), die UI-Ports werden nicht mehr reserviert
  (`:0` im Kind). Neben dem gehaerteten In-Process-Pfad bleibt am
  `ProcessCluster` ein minimales Restfenster der gleichen Klasse: zwischen
  `drop(held)` und dem Bind im Kind liegen Spawn + Child-Boot (Zehntel-ms) —
  dokumentierte Rest-Risiko-Klasse (Task-2-Report), kein offener Befund. In
  der Crash-Matrix bleibt die Gegenmassnahme: feste Portbloecke
  19801+/19811+/19821+ (unter dem Ephemeral-Range 32768+, verschoben gegen
  die dev-cluster-Ports 9101–9103; bei Blockbelegung Sprung um 30 auf den
  naechsten freien Block). Evidenz (Task 2): meta_e2e, data_e2e,
  s3_bucket_e2e je 3× Volllauf, null AddrInUse; Workspace-Volllaufe seitdem
  ohne AddrInUse-Treffer — die Suite waechst, massgeblich ist die Klasse,
  nicht der Zaehlerstand (der einzige Ausreisser im Task-2-Lauf war der
  Out-of-Scope-Leader-Timing-Flake `ui_deletes_e2e::vollkette`, solo gruen).
  Ein AddrInUse-Fund ausserhalb der Crash-Matrix-Bloecke ist seitdem eine
  NEUE Klasse, nicht mehr diese hier.
- **Stats-Hunger:** `stats_flow_to_config_status` (meta_e2e) kann unter
  Volllast das Stats-Fenster verfehlen; solo dreimal gruen gemessen (Ledger
  T15). Die Crash-Matrix laeuft sequenziert und stoert diese Klasse nicht.
- **openraft `debug_assert` log_state_reader:37 (Watch-Item, T16/T17):** ein
  einmalig beobachteter Panic unter Volllast (committed-Prefix vs. Kandidat,
  nur Debug-Build; Release baut den Assert raus). Bei den vier Matrix-Laeufen
  (6–9 Boots + Restarts) nicht wieder aufgetreten. Meldung wuerde im
  Node-Log mit `log_state_reader` erscheinen — bei Sichtbarkeit: Ledgerzeile
  fuellen (pruefen, ob die akzeptierende Seite validiert).
- **Boot-Flake ohne Attribut im Roundtrip (T17, 1/3 Laeufe):** Die Matrix hat
  wiederholt echte dev-cluster-artige Boots durchgejagt (12 Prozesse + 6
  Restarts, alle gruen); der Roundtrip bleibt zusaetzlich als bash-Beweis im
  Loop (`scripts/tests/cli_meta_roundtrip.sh`).

## Kurzreferenz: Statusfelder

`GET /v1/status` (offen) liefert ueber die Plan-1-Felder hinaus: `shards`,
`shard_map_version` (STATE-Zaehler members+shards+buckets — KEIN Log-Index,
Ledger M2), `config_leader` (Hex-Node-ID des fuehrenden Config-Knotens,
ansonsten null), `meta_stats` (nur auf dem Config-Leader gefuellt —
Quelle des Planner-Auto-Splits, Groessen- und Schreibraten-Pins) und
`gc_health` (Chunk-GC-Health, ebenfalls nur auf dem Config-Leader:
`state` healthy/frozen + Abbruch-Zaehler je Ursache — Watch-Eintrag
«Chunk-GC frozen» oben).
