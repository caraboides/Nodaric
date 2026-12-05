# Runbook: Nodaric-Dev-Cluster

Betriebsanleitung für den lokalen 3-Node-Cluster aus `scripts/dev-cluster.sh`
(Metadaten-Ebene, Plan 2). Verfahren vor Prosa; alle Wege sind mit den
Crash-Matrix-Tests (`crates/nodaric-node/tests/meta_crash.rs`) grün gemessen.

## Schnellstart

```bash
./scripts/dev-cluster.sh          # starten; State liegt in .dev-cluster/ und bleibt erhalten
./scripts/dev-cluster.sh --reset  # State loeschen und neu starten
```

Das Skript uebernimmt den Ablauf selbst:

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
5. **Ausgabe:** Meta-API-Zeile `http://127.0.0.1:9101/v1/meta/list?prefix=`
   und der Hinweis, dass die S3-API erst in Plan 3 kommt (Ports 9001..9003
   vorbehalten).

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

### Meta-API direkt bedienen (AC6)

```bash
nodaric meta put   --addr 127.0.0.1:9101 --bucket demo --path a/b --data-file ./x.bin
nodaric meta get   --addr 127.0.0.1:9101 --bucket demo --path a/b
nodaric meta list  --addr 127.0.0.1:9101 --bucket demo [--prefix p/] [--delimiter] [--start-after CURSOR]
nodaric meta delete --addr 127.0.0.1:9101 --bucket demo --path a/b
```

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
- **Port-Race (Ledger E, praexistierend):** Bind-drop-rebind zwischen
  Reservierung und Start. Gegenmassnahme in der Matrix: feste Portbloecke
  19801+/19811+/19821+ (unter dem Ephemeral-Range 32768+, verschoben gegen
  die dev-cluster-Ports 9101–9103; bei Blockbelegung Sprung um 30 auf den
  nächsten freien Block) und Sequenzierung der Szenarien. Die
  In-Process-Suiten teilen sich weiterhin den Reservierungs-Allokator — dort
  bei Bedarf erneut laufen lassen, nicht als Produktfehler buchen.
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
ansonsten null) und `meta_stats` (nur auf dem Config-Leader gefuellt —
Quelle des Planner-Auto-Splits, Groessen- und Schreibraten-Pins).
