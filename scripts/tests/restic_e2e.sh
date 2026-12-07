#!/usr/bin/env bash
# restic-Akzeptanz (Plan 5, Task 1): ECHTES restic (apt 0.18.1) gegen einen
# frisch booteten Dev-Cluster — beide Datenklassen des Betreibers:
# Home-Baum (~50.000 kleine Dateien) + 300-MiB-Dump-Datei. backup, snapshots,
# restore, Byte-Vergleich (sha256-Listen), restic check und der
# Parallel-Lock-Versuch (Review Focus 1).
#
#   bash scripts/tests/restic_e2e.sh
#
# restic-Umgebung (empirisch verifiziert, Plan 5 Task 1):
#   RESTIC_REPOSITORY=s3:http://127.0.0.1:9001/<bucket>/
#     — Plain HTTP genuegt: das Projekt hat ueberall Kern-HTTP, restic
#       akzeptiert das Schema http ohne jedes TLS-Flag (kein
#       --no-check-certificate-Artiges noetig, es gibt kein Zertifikat).
#   RESTIC_PASSWORD=<Test-Passwort>  (Repo stirbt mit dem Cluster)
#   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY  (aus `nodaric s3-user create`)
#   AWS_REGION + AWS_DEFAULT_REGION = us-east-1, AWS_EC2_METADATA_DISABLED=true
#     (minio-go ohne IMDS-Probe; Config-Datei zeigt auf ein Temp-Profil —
#      nie das echte ~/.aws anfassen).
#   Path-Style: restic 0.18.1 nutzt minio-go v7.0.95; BucketLookupAuto waehlt
#   fuer eine IP-Endpoint-URL automatisch Path-Style — keine Client-Flag
#   noetig. KEINE Client-Flags als Workaround (Plan-3-Task-13-Disziplin):
#   das Skript faehrt restic unbearbeitet.
#
# Fixtures (mktemp, Cleanup ueber Trap):
#   home/…   50.000 Dateien x 4 KiB, gesester PRNG (deterministisch je
#            Seed+Index — reproduzierbar), 10 Benutzer x 5 Verzeichnisse x
#            1000 Dateien. Inkompressibel: restic packt + komprimiert
#            (auto/zstd) — echte ~200 MiB gehen ueber die S3-Oberflaeche.
#   dump.img 300 MiB aus /dev/urandom: HOHE ENTROPIE ist hier Pflicht —
#            restic packt + komprimiert; ein Kompressibles (Nullen, Text)
#            liessen den Dump als Mini-Pack herauskommen und das
#            Grosse-Datei-Objekt liefere nie.
#   locksrc  4096 Dateien x 128 KiB = 512 MiB, gesester PRNG
#            (inkompressibel) — nur fuer den Parallel-Lock-Versuch (gross
#            genug, damit der Holder-Backup laeuft, wenn der Zweite startet).
#
# Lock-Verhalten (Empirie Task 1, im Report dokumentiert): restic backup
# nimmt ein NON-EXKLUSIVES (append) Lock — zwei Backups koennen parallel
# laufen (restic-Intention). Ablehnung zeigt sich bei einer EXKLUSIVEN
# Anfrage (restic check/forget/prune): die muss einen laufenden Backup-Lock
# vorfinden und sich sauber ablehnen (so der Versuch hier).
#
# Begrenzte Wartezeiten ueberall; bei Fehler werden die Node-Logs gedumpt.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

BIN=target/debug/nodaric-node
RPC1=127.0.0.1:9101
S3_1=http://127.0.0.1:9001
BUCKET=restic-e2e

WORK=$(mktemp -d)
CLUSTER_PID=""

cleanup() {
  trap '' EXIT INT TERM
  set +e
  # Der Hintergrund-Backup aus dem Lock-Versuch darf einen roten Lauf nicht
  # ueberleben (sonst laeuft er bis zum 300-s-Timeout weiter).
  if [ -n "${LOCK_A:-}" ]; then
    kill "$LOCK_A" 2>/dev/null
    wait "$LOCK_A" 2>/dev/null
  fi
  if [ -n "$CLUSTER_PID" ]; then
    kill "$CLUSTER_PID" 2>/dev/null
    wait "$CLUSTER_PID" 2>/dev/null
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

# Fehler = Node-Logs mitteilen (Haus-Muster: Log-Dump statt stiller Rot).
fail() {
  echo
  echo "--- Node-Logs (letzte 15 Zeilen je Node) ---"
  for i in 1 2 3; do
    echo "-- node-$i --"
    tail -15 ".dev-cluster/logs/node-$i.log" 2>/dev/null || true
  done
  echo "FEHLER: $*" >&2
  exit 1
}
step() { echo; echo "== $*"; }

# ---------------------------------------------------------------------------
# 0. Voraussetzungen
# ---------------------------------------------------------------------------
command -v restic >/dev/null 2>&1 || fail "restic fehlt — apt-Paket 0.18.1 installiert? (docs/runbook-dev-cluster.md, Abschnitt restic)"
command -v python3 >/dev/null 2>&1 || fail "python3 fehlt (Fixture-Erzeugung)"
command -v jq >/dev/null 2>&1 || fail "jq fehlt (Snapshot-Auswertung)"

# ---------------------------------------------------------------------------
# 1. Frischer Cluster
# ---------------------------------------------------------------------------
step "frischer Dev-Cluster"
# Port-Check VOR dem rm (ein laufender Cluster mit geloeschtem State wuerde
# die Readiness-Pruefung beluegen) — inklusive UI-Ports (dev-cluster bindet
# auch 8091-8093).
for p in 9101 9102 9103 8091 8092 8093 9001 9002 9003; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    fail "Port $p belegt — laeuft schon ein Cluster? Erst beenden."
  fi
done
rm -rf .dev-cluster
[ -x "$BIN" ] || cargo build -p nodaric-node --quiet

bash scripts/dev-cluster.sh >"$WORK/cluster.log" 2>&1 &
CLUSTER_PID=$!

# Readiness wie s3_clients.sh: Config-Leader + Init-Shard + Prozess lebt +
# raft.secret existiert.
DEADLINE=$((SECONDS + 120))
until curl -fsS --max-time 2 "http://$RPC1/v1/status" 2>/dev/null \
  | jq -e 'select(.writable == true and .shards >= 1)' >/dev/null 2>&1 \
  && kill -0 "$CLUSTER_PID" 2>/dev/null \
  && [ -s .dev-cluster/raft.secret ]; do
  if (( SECONDS >= DEADLINE )); then
    echo "--- cluster.log (letzte 20) ---"; tail -20 "$WORK/cluster.log"
    fail "Cluster nicht bereit in 120 s"
  fi
  kill -0 "$CLUSTER_PID" 2>/dev/null || {
    echo "--- cluster.log (letzte 20) ---"; tail -20 "$WORK/cluster.log"
    fail "Cluster-Prozess gestorben"
  }
  sleep 1
done
echo "Cluster bereit (RPC 9101-9103, S3 9001-9003). restic $(restic version | head -1)"

# ---------------------------------------------------------------------------
# 2. Bucket + S3-Benutzer via CLI
# ---------------------------------------------------------------------------
step "Bucket + S3-Benutzer anlegen"
SECRET=$(cat .dev-cluster/raft.secret)
# Die G1-Config-Route lehnt Followern mit 503 ab — den Config-Leader kennen
# wir nicht vorab: alle drei Adressen probieren (wie s3_clients.sh).
BUCKET_OK=""
for addr in 9101 9102 9103; do
  if "$BIN" bucket create --addr "127.0.0.1:$addr" --secret "$SECRET" --name "$BUCKET" >/dev/null 2>&1; then
    BUCKET_OK=1
    break
  fi
done
[ -n "$BUCKET_OK" ] || fail "bucket create fehlgeschlagen an allen Nodes"
USER_OUT=""
for addr in 9101 9102 9103; do
  # Access-Key-Charset (Plan 5, Task 9): nur a-z A-Z 0-9 — der fruehere
  # Name "restic-e2e" (mit Bindestrich) faellt durch die neue Validierung.
  # Der Key-Name ist fuer diese Suite zufaellig; geprueft wird restic.
  if USER_OUT=$("$BIN" s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" --access-key restice2e 2>&1); then
    break
  fi
done
[ -n "$USER_OUT" ] || fail "s3-user create fehlgeschlagen an allen Nodes"
# Nie die rohe Ausgabe loggen — sie traegt das Secret.
printf '%s\n' "$USER_OUT" | grep -q "^access_key:" ||
  fail "s3-user create ohne access_key/secret: $(printf '%s\n' "$USER_OUT" | grep -v '^secret:' | tr '\n' ' ')"
AK=$(printf '%s\n' "$USER_OUT" | sed -n 's/^access_key: //p')
SEC=$(printf '%s\n' "$USER_OUT" | sed -n 's/^secret: //p')
echo "Bucket $BUCKET + Benutzer $AK angelegt."

# restic-Umgebung (siehe Kopf: empirisch verifizierte Form, keine Flags).
export RESTIC_REPOSITORY="s3:$S3_1/$BUCKET/"
export RESTIC_PASSWORD="restic-e2e-testpw"
export AWS_ACCESS_KEY_ID="$AK"
export AWS_SECRET_ACCESS_KEY="$SEC"
export AWS_REGION=us-east-1
export AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true
cat >"$WORK/aws.config" <<EOF
[default]
region = us-east-1
EOF
export AWS_CONFIG_FILE="$WORK/aws.config"

# ---------------------------------------------------------------------------
# 3. Fixtures (gemessen — Report braucht die Zeiten)
# ---------------------------------------------------------------------------
step "Fixtures erzeugen"
FIX_T0=$SECONDS
python3 - "$WORK/src" <<'PYEOF'
import os, random, sys
root = sys.argv[1]
seed = "nodaric-plan5-task1"
# Home-Baum: 10 Benutzer x 5 Verzeichnisse x 1000 Dateien = 50.000 x 4 KiB.
# Inhalt deterministisch (gesester PRNG ueber Seed+Index — reproduzierbar)
# und inkompressibel (restic packt + komprimiert: echte 200 MiB gehen ueber
# die S3-Oberflaeche, kein Mini-Pack).
base = os.path.join(root, "home")
i = 0
for u in range(1, 11):
    for d in range(1, 6):
        dirpath = os.path.join(base, f"u{u:02d}", f"d{d}")
        os.makedirs(dirpath, exist_ok=True)
        for f in range(1000):
            data = random.Random(f"{seed}:{i}").randbytes(4096)
            with open(os.path.join(dirpath, f"f{f:04d}.bin"), "wb") as fh:
                fh.write(data)
            i += 1
assert i == 50_000, i
print(f"home-Baum: {i} Dateien x 4 KiB (~200 MiB)")
PYEOF
dd if=/dev/urandom of="$WORK/src/dump.img" bs=1M count=300 status=none
python3 - "$WORK/src" <<'PYEOF'
import os, random, sys
root = sys.argv[1]
# locksrc: 4096 x 128 KiB = 512 MiB, gesester PRNG (deterministisch je
# Seed) und inkompressibel — der Holder-Backup muss lange genug laufen,
# damit der zweite (exklusive) Prozess den Lock vorfindet.
seed = "nodaric-plan5-task1-lock"
d = os.path.join(root, "locksrc")
os.makedirs(d, exist_ok=True)
for i in range(4096):
    data = random.Random(f"{seed}:{i}").randbytes(131072)
    with open(os.path.join(d, f"blob-{i:04d}.img"), "wb") as fh:
        fh.write(data)
print("locksrc: 4096 Dateien x 128 KiB (512 MiB)")
PYEOF
echo "Fixtures in $((SECONDS - FIX_T0)) s erzeugt."

# ---------------------------------------------------------------------------
# 4. restic init
# ---------------------------------------------------------------------------
step "restic init"
timeout 60 restic init >/dev/null || fail "restic init fehlgeschlagen"
echo "Repo initialisiert: $RESTIC_REPOSITORY"

# ---------------------------------------------------------------------------
# 5. backup: Home-Baum (50.000 Dateien) + Dump (300 MiB)
# ---------------------------------------------------------------------------
step "restic backup: home-Baum (50.000 Dateien)"
BK_T0=$SECONDS
( cd "$WORK/src" && timeout 420 restic backup home --tag home-fixture ) \
  || fail "restic backup home fehlgeschlagen/Timeout"
echo "home-Backup in $((SECONDS - BK_T0)) s."

step "restic backup: dump.img (300 MiB)"
BK_T0=$SECONDS
( cd "$WORK/src" && timeout 240 restic backup dump.img --tag dump-fixture ) \
  || fail "restic backup dump.img fehlgeschlagen/Timeout"
echo "dump-Backup in $((SECONDS - BK_T0)) s."

# ---------------------------------------------------------------------------
# 6. snapshots + Snapshot-IDs (per Tag)
# ---------------------------------------------------------------------------
step "restic snapshots"
timeout 60 restic snapshots || fail "restic snapshots fehlgeschlagen"
# || fail statt stiller Exit unter set -e (Haus-Muster: Log-Dump bei Rot).
SNAP_HOME=$(timeout 60 restic snapshots --json | jq -r '[.[] | select(.tags | index("home-fixture"))] | last | .id') \
  || fail "restic snapshots --json (home-fixture) fehlgeschlagen"
SNAP_DUMP=$(timeout 60 restic snapshots --json | jq -r '[.[] | select(.tags | index("dump-fixture"))] | last | .id') \
  || fail "restic snapshots --json (dump-fixture) fehlgeschlagen"
[ -n "$SNAP_HOME" ] && [ "$SNAP_HOME" != null ] || fail "Snapshot home-fixture nicht gefunden"
[ -n "$SNAP_DUMP" ] && [ "$SNAP_DUMP" != null ] || fail "Snapshot dump-fixture nicht gefunden"
echo "Snapshots: home=$SNAP_HOME dump=$SNAP_DUMP"

# ---------------------------------------------------------------------------
# 7. restore + Byte-Vergleich (sha256-Listen, beide Fixtures)
# ---------------------------------------------------------------------------
step "restic restore: home-Baum"
timeout 240 restic restore "$SNAP_HOME" --target "$WORK/restore-home" >/dev/null \
  || fail "restic restore home fehlgeschlagen/Timeout"
# Restored layout empirisch finden (restic stellt den Pfad unter --target
# nach — Form hier nicht hart verdrahtet).
RHOME=$(find "$WORK/restore-home" -type d -name home 2>/dev/null | head -1)
[ -n "$RHOME" ] || fail "restored home-Baum nicht gefunden in $WORK/restore-home"

step "restic restore: dump.img"
timeout 240 restic restore "$SNAP_DUMP" --target "$WORK/restore-dump" >/dev/null \
  || fail "restic restore dump fehlgeschlagen/Timeout"
RDUMP=$(find "$WORK/restore-dump" -type f -name dump.img 2>/dev/null | head -1)
[ -n "$RDUMP" ] || fail "restored dump.img nicht gefunden in $WORK/restore-dump"

step "Byte-Vergleich (sha256-Listen)"
sha_tree() { (cd "$1" && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum); }
sha_tree "$WORK/src/home" >"$WORK/sha-src-home.txt" || fail "sha256-Liste (src home) fehlgeschlagen"
sha_tree "$RHOME" >"$WORK/sha-rest-home.txt" || fail "sha256-Liste (restored home) fehlgeschlagen"
if ! diff -q "$WORK/sha-src-home.txt" "$WORK/sha-rest-home.txt" >"$WORK/home-diff.txt" 2>&1; then
  head -5 "$WORK/home-diff.txt"
  fail "home-Baum nach restore nicht byte-identisch"
fi
echo "home-Baum: $(wc -l <"$WORK/sha-src-home.txt") Dateien byte-identisch."
SHA_SRC=$(sha256sum "$WORK/src/dump.img" | cut -d' ' -f1)
SHA_REST=$(sha256sum "$RDUMP" | cut -d' ' -f1)
[ "$SHA_SRC" = "$SHA_REST" ] || fail "dump.img nach restore nicht byte-identisch ($SHA_SRC vs $SHA_REST)"
echo "dump.img: byte-identisch (sha256 $SHA_SRC)"

# ---------------------------------------------------------------------------
# 8. restic check (Integritaets-Nachweis, kein Produkt-Feature)
# ---------------------------------------------------------------------------
step "restic check"
timeout 420 restic check || fail "restic check fehlgeschlagen/Timeout"
echo "restic check: ok"

# ---------------------------------------------------------------------------
# 9. Parallel-Lock-Versuch (Review Focus 1)
#    Zwei restic-Prozesse gegen dasselbe Repo. Beobachtetes restic-Verhalten
#    (Task-1-Empirie, im Report dokumentiert): `restic backup` nimmt ein
#    NON-EXKLUSIVES (append) Lock (cmd/restic/lock.go: openWithAppendLock ->
#    exclusive=false) — zwei Backups duerfen parallel laufen (restic-
#    Intention). Die Ablehnung zeigt sich bei einer EXKLUSIVEN Anfrage:
#    Prozess A = backup locksrc (haelt den non-exclusiven Lock), Prozess B =
#    `restic check` (exklusiv) muss den Lock VORFINDET und sich sauber
#    ablehnen — kein Corrupt-State, kein beidseitiges Weiterlaufen. Danach:
#    der Holder laeuft durch, und ein check nachfolgt (Lock sauber freigegeben).
# ---------------------------------------------------------------------------
step "Parallel-Lock-Versuch (zwei restic-Prozesse, ein Repo)"
( cd "$WORK/src" && timeout 300 restic backup locksrc --tag lock-a ) >"$WORK/lock-a.log" 2>&1 &
LOCK_A=$!
sleep 1
# B laeuft aus demselben cwd wie A (restic prueft Quellen/Repo VOR dem Lock —
# ein falscher cwd liesse B mit Pfad-Fehler statt Lock-Ablehnung scheitern).
set +e
( cd "$WORK/src" && timeout 120 restic check ) >"$WORK/lock-b.log" 2>&1
LOCK_B_RC=$?
set -e
# Ablehnungs-Code festgepinnt: restic endet mit 11 bei IsAlreadyLocked
# (Kontrolle gegen restic main.go: exitCode 11; Suite ist auf restic
# 0.18.1/apt gepinnt — ein geaenderter Code in einem restic-Update soll
# von diesem Abnahme-Lauf genau markiert werden).
if [ "$LOCK_B_RC" -ne 11 ]; then
  echo "--- lock-a.log (letzte 10) ---"; tail -10 "$WORK/lock-a.log" || true
  echo "--- lock-b.log (letzte 10) ---"; tail -10 "$WORK/lock-b.log" || true
  fail "restic check nicht mit Exit 11 (IsAlreadyLocked) abgewiesen, stattdessen: $LOCK_B_RC"
fi
grep -qi "lock" "$WORK/lock-b.log" \
  || { echo "--- lock-b.log ---"; cat "$WORK/lock-b.log"; \
       fail "restic check scheiterte ohne Lock-Meldung (andere Ursache?)"; }
echo "Beobachtung: restic check (exklusiver Lock) mit Exit-Code $LOCK_B_RC abgewiesen:"
grep -i "lock" "$WORK/lock-b.log" | head -3 || true
# Holder muss erfolgreich durchgelaufen sein (der Lock-Test darf den
# Hauptpfad nicht gefaerdet haben).
if ! wait "$LOCK_A"; then
  tail -10 "$WORK/lock-a.log" || true
  fail "erster Lock-Holder-Backup fehlgeschlagen"
fi
echo "Holder-Backup (locksrc) erfolgreich abgeschlossen."

step "restic check nach dem Lock-Versuch (Lock freigegeben?)"
timeout 420 restic check || fail "restic check nach Lock-Versuch fehlgeschlagen (Lock nicht freigegeben?)"
echo "check nach dem Lock-Versuch: ok (Lock sauber freigegeben)."

# ---------------------------------------------------------------------------
# 10. Ende
# ---------------------------------------------------------------------------
step "ERFOLG"
echo "restic-Akzeptanz gruen: init, backup x2, snapshots, restore x2,"
echo "Byte-Vergleich (sha256), check, Parallel-Lock-Versuch."
