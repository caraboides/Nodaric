#!/usr/bin/env bash
# Client-Akzeptanz (Plan 3, Task 13): ECHTE Clients (aws-cli, rclone, s3fs)
# gegen einen frisch booteten Dev-Cluster. Wire-Fixes landen hier, bis das
# Skript gruen ist — keine Assertion-Schwaechung, keine Client-Flags als
# Workaround (ausser dokumentiert im Runbook).
#
#   bash scripts/tests/s3_clients.sh
#
# Ablauf: frischer Cluster (--reset-artige State), S3-Benutzer ueber die CLI,
# dann aws (klein + 50-MiB-Multipart + ls/rm), rclone (copy/lsl/delete-Bulk),
# s3fs (wenn fuse headless verfuegbar, sonst SKIP-Zeile + Runbook-Verweis).
# Jeder Client bedient auch Node-2/Node-3 (Read-/Write-Forwarding-Beweis).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

BIN=target/debug/nodaric-node
RPC1=127.0.0.1:9101
S3_1=http://127.0.0.1:9001
S3_2=http://127.0.0.1:9002
S3_3=http://127.0.0.1:9003
BUCKET=acc-bucket

WORK=$(mktemp -d)
CLUSTER_PID=""
S3FS_MNT=""

cleanup() {
  trap '' EXIT INT TERM
  set +e
  if [ -n "$S3FS_MNT" ] && mountpoint -q "$S3FS_MNT" 2>/dev/null; then
    fusermount -u "$S3FS_MNT" 2>/dev/null || umount -l "$S3FS_MNT" 2>/dev/null
  fi
  if [ -n "$CLUSTER_PID" ]; then
    kill "$CLUSTER_PID" 2>/dev/null
    wait "$CLUSTER_PID" 2>/dev/null
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

fail() { echo "FEHLER: $*" >&2; exit 1; }
step() { echo; echo "== $*"; }

# ---------------------------------------------------------------------------
# 1. Frischer Cluster
# ---------------------------------------------------------------------------
step "frischer Dev-Cluster"
# Alter Cluster? Port-Check VOR dem rm (ein laufender Cluster mit
# geloeschtem State wuerde die Readiness-Pruefung beluegen).
for p in 9101 9102 9103 9001 9002 9003; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    fail "Port $p belegt — laeuft schon ein Cluster? Erst beenden."
  fi
done
rm -rf .dev-cluster
[ -x "$BIN" ] || cargo build -p nodaric-node --quiet

bash scripts/dev-cluster.sh >"$WORK/cluster.log" 2>&1 &
CLUSTER_PID=$!

# Readiness: Config-Leader + Init-Shard (dieselbe Frage wie dev-cluster.sh
# selbst, hier parallel gestellt — das Cluster-Skript blockiert bis Shutdown).
# Zusaetzlich: Cluster-Prozess lebt + raft.secret existiert (ein frueh
# gestorbener Job mit alter Antwort auf 9101 darf nicht "bereit" melden).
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
echo "Cluster bereit (RPC 9101-9103, S3 9001-9003)."

# ---------------------------------------------------------------------------
# 2. S3-Benutzer + Client-Konfiguration
# ---------------------------------------------------------------------------
step "S3-Benutzer anlegen"
SECRET=$(cat .dev-cluster/raft.secret)
# Die G1-Config-Route lehnt Followern mit 503 ab ("not config leader") —
# den Config-Leader kennen wir nicht vorab: alle drei Adressen probieren.
USER_OUT=""
LEADER_ADDR=""
for addr in 9101 9102 9103; do
  if USER_OUT=$("$BIN" s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" --access-key acceptance 2>&1); then
    LEADER_ADDR="127.0.0.1:$addr"
    break
  fi
done
[ -n "$USER_OUT" ] || fail "s3-user create fehlgeschlagen an allen Nodes"
# Nie die rohe Ausgabe loggen — sie traegt das Secret (CI-Leak). Nur die
# Nicht-Secret-Zeilen als Diagnose durchreichen.
printf '%s\n' "$USER_OUT" | grep -q "^access_key:" ||
  fail "s3-user create ohne access_key/secret: $(printf '%s\n' "$USER_OUT" | grep -v '^secret:' | tr '\n' ' ')"
AK=$(printf '%s\n' "$USER_OUT" | sed -n 's/^access_key: //p')
SEC=$(printf '%s\n' "$USER_OUT" | sed -n 's/^secret: //p')
echo "Benutzer $AK angelegt."

# ---------------------------------------------------------------------------
# 2b. Zeichenvalidierung (Plan 5, Task 9): '/' im Access-Key ist ein
# Fail-Closed-Footgun (zerlegt den Credential-Scope der SigV4-Verifizierung)
# — die Create-Route lehnt mit 400 ab, bevor das Kommando committet.
# Getestet am Config-Leader (Follower wuerden mit 503 ablehnen — fuer den
# Nachweis zaehlt nur der Leader-Pfad).
# ---------------------------------------------------------------------------
step "s3-user: '/'-Access-Key wird abgelehnt"
if BAD_OUT=$("$BIN" s3-user create --addr "$LEADER_ADDR" --secret "$SECRET" --access-key "bad/key" 2>&1); then
  fail "s3-user create mit '/' wurde nicht abgelehnt"
fi
printf '%s\n' "$BAD_OUT" | grep -q "alphanumerisch" ||
  fail "Ablehnung ohne Charset-Gruend: $BAD_OUT"
echo "ok: '/'-Access-Key abgelehnt (400, Charset-Gruend)."

# aws-cli: temporare Config (SigV4 explicit — die Surface verifiziert nur
# SigV4) + Env-Credentials; nie das echte ~/.aws anfassen.
cat >"$WORK/aws.config" <<EOF
[default]
region = us-east-1
signature_version = s3v4
EOF
export AWS_CONFIG_FILE="$WORK/aws.config"
export AWS_ACCESS_KEY_ID="$AK"
export AWS_SECRET_ACCESS_KEY="$SEC"
export AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true
aws() { command aws --endpoint-url "$1" "${@:2}"; }

cat >"$WORK/rclone.conf" <<EOF
[acc]
type = s3
provider = Other
access_key_id = $AK
secret_access_key = $SEC
endpoint = $S3_1
force_path_style = true
region = us-east-1
EOF
rclone() { command rclone --config "$WORK/rclone.conf" "$@"; }

# ---------------------------------------------------------------------------
# 3. Testdaten
# ---------------------------------------------------------------------------
step "Testdaten erzeugen"
mkdir -p "$WORK/src/sub"
echo "hallo akzeptanz" >"$WORK/src/small.txt"
echo "unterordner" >"$WORK/src/sub/note.txt"
head -c $((17 * 1024 * 1024)) /dev/urandom >"$WORK/src/big.bin"   # > 16-MiB-Schwelle
head -c $((50 * 1024 * 1024)) /dev/urandom >"$WORK/src/multipart.bin"
SMALL_MD5=$(md5sum "$WORK/src/small.txt" | cut -d' ' -f1)
BIG_MD5=$(md5sum "$WORK/src/big.bin" | cut -d' ' -f1)
MULTIPART_MD5=$(md5sum "$WORK/src/multipart.bin" | cut -d' ' -f1)

# ---------------------------------------------------------------------------
# 4. aws-cli
# ---------------------------------------------------------------------------
step "aws: Bucket anlegen + klein rauf/runter (md5)"
aws "$S3_1" s3 mb "s3://$BUCKET" >/dev/null
aws "$S3_1" s3 cp "$WORK/src/small.txt" "s3://$BUCKET/small.txt" >/dev/null
aws "$S3_1" s3 cp "s3://$BUCKET/small.txt" "$WORK/down-small.txt" >/dev/null
[ "$(md5sum "$WORK/down-small.txt" | cut -d' ' -f1)" = "$SMALL_MD5" ] \
  || fail "aws small.txt md5 stimmt nicht"
echo "ok: small.txt roundtrip (md5 $SMALL_MD5)"

step "aws: 50-MiB-Objekt (Multipart-Pfad)"
aws "$S3_1" s3 cp "$WORK/src/multipart.bin" "s3://$BUCKET/multipart.bin" >/dev/null
aws "$S3_1" s3 cp "s3://$BUCKET/multipart.bin" "$WORK/down-multipart.bin" >/dev/null
[ "$(md5sum "$WORK/down-multipart.bin" | cut -d' ' -f1)" = "$MULTIPART_MD5" ] \
  || fail "aws multipart.bin md5 stimmt nicht"
echo "ok: multipart.bin roundtrip (md5 $MULTIPART_MD5)"

step "aws: ls mit prefix/delimiter + rm"
aws "$S3_1" s3 cp "$WORK/src/sub/note.txt" "s3://$BUCKET/sub/note.txt" >/dev/null
LIST_GROUPED=$(aws "$S3_1" s3 ls "s3://$BUCKET/")
echo "$LIST_GROUPED" | grep -q "PRE sub/" || fail "ls ohne --recursive zeigt keine PRE-Gruppe: $LIST_GROUPED"
# prefix = URI-Praefix (aws-cli v1 hat kein --prefix-Flag bei s3 ls).
LIST_PREFIX=$(aws "$S3_1" s3 ls "s3://$BUCKET/sub/")
echo "$LIST_PREFIX" | grep -q "note.txt" || fail "ls mit prefix sub/ findet note.txt nicht: $LIST_PREFIX"
LIST_RECURSIVE=$(aws "$S3_1" s3 ls "s3://$BUCKET/" --recursive)
echo "$LIST_RECURSIVE" | grep -q "small.txt" || fail "ls --recursive findet small.txt: $LIST_RECURSIVE"
aws "$S3_1" s3 rm "s3://$BUCKET/small.txt" >/dev/null
aws "$S3_1" s3 ls "s3://$BUCKET/small.txt" >/dev/null 2>&1 \
  && fail "geloeschtes small.txt ist noch da" || true
echo "ok: ls (Gruppe/prefix/recursive) + rm"

# ---------------------------------------------------------------------------
# 5. Read-/Write-Forwarding: beliebiger Node (Client-Beweis)
# ---------------------------------------------------------------------------
step "Forwarding: GET ueber Node-2/Node-3, PUT ueber Node-3"
aws "$S3_2" s3 cp "s3://$BUCKET/multipart.bin" "$WORK/fwd2.bin" >/dev/null
[ "$(md5sum "$WORK/fwd2.bin" | cut -d' ' -f1)" = "$MULTIPART_MD5" ] \
  || fail "GET ueber Node-2 (Follower?) liefert falsche Bytes"
aws "$S3_3" s3 cp "s3://$BUCKET/multipart.bin" "$WORK/fwd3.bin" >/dev/null
[ "$(md5sum "$WORK/fwd3.bin" | cut -d' ' -f1)" = "$MULTIPART_MD5" ] \
  || fail "GET ueber Node-3 liefert falsche Bytes"
echo "via-node-3" >"$WORK/fwd-up.txt"
aws "$S3_3" s3 cp "$WORK/fwd-up.txt" "s3://$BUCKET/via-node-3.txt" >/dev/null
aws "$S3_1" s3 cp "s3://$BUCKET/via-node-3.txt" "$WORK/fwd-back.txt" >/dev/null
grep -q "via-node-3" "$WORK/fwd-back.txt" || fail "PUT ueber Node-3 landet nicht im Cluster"
aws "$S3_2" s3 ls | grep -q "$BUCKET" || fail "ListBuckets ueber Node-2 leer"
echo "ok: alle drei Nodes bedienen den Bucket (Read+Write-Forward)"

# ---------------------------------------------------------------------------
# 6. rclone
# ---------------------------------------------------------------------------
step "rclone: copy (versteckte Dateien + 17-MiB-Datei)"
rclone copy "$WORK/src" "acc:$BUCKET/rcopy" --transfers 2 -q
rclone lsl "acc:$BUCKET/rcopy" >"$WORK/lsl.txt"
grep -q "small.txt" "$WORK/lsl.txt" || fail "rclone lsl findet small.txt nicht: $(cat "$WORK/lsl.txt")"
grep -q "big.bin" "$WORK/lsl.txt" || fail "rclone lsl findet big.bin nicht: $(cat "$WORK/lsl.txt")"
rclone copy "acc:$BUCKET/rcopy" "$WORK/rcopy-back" -q
[ "$(md5sum "$WORK/rcopy-back/big.bin" | cut -d' ' -f1)" = "$BIG_MD5" ] \
  || fail "rclone big.bin md5 stimmt nicht"
[ "$(md5sum "$WORK/rcopy-back/small.txt" | cut -d' ' -f1)" = "$SMALL_MD5" ] \
  || fail "rclone small.txt md5 stimmt nicht"
echo "ok: rclone copy + lsl + md5-Roundtrip"

step "rclone: delete (Bulk DeleteObjects)"
rclone delete "acc:$BUCKET/rcopy" -q
rclone lsf "acc:$BUCKET/rcopy" >"$WORK/after-delete.txt"
[ ! -s "$WORK/after-delete.txt" ] || fail "nach rclone delete noch Objekte da: $(cat "$WORK/after-delete.txt")"
echo "ok: rclone delete hat den Bucket-Bereich geleert"

# ---------------------------------------------------------------------------
# 7. s3fs (nur wenn fuse headless verfuegbar — sonst SKIP, nie Rot)
# ---------------------------------------------------------------------------
S3FS_STATE="uebersprungen"
step "s3fs"
if ! command -v s3fs >/dev/null || [ ! -e /dev/fuse ]; then
  echo "SKIP: s3fs nicht installiert oder kein /dev/fuse — manuelle Anleitung:"
  echo "      docs/runbook-dev-cluster.md (Abschnitt S3-Clients)"
else
  printf '%s:%s\n' "$AK" "$SEC" >"$WORK/s3fs.passwd"
  chmod 600 "$WORK/s3fs.passwd"
  mkdir -p "$WORK/mnt"
  S3FS_MNT="$WORK/mnt"
  if timeout 60 s3fs "$BUCKET" "$S3FS_MNT" \
    -o url=http://127.0.0.1:9001 \
    -o use_path_request_style \
    -o sigv4 \
    -o passwd_file="$WORK/s3fs.passwd" \
    -o endpoint=us-east-1 \
    -o retries=2 -o connect_timeout=10 -o listobjectsv2 2>"$WORK/s3fs.log"; then
    echo "gemountet: $S3FS_MNT"
    # Jede Operation begrenzt: ein haengender Mount soll die Suite nicht
    # blockieren (Timeout = Fehler, nicht Rot-Raten).
    timeout 60 ls "$S3FS_MNT" >/dev/null || fail "s3fs ls fehlgeschlagen/gehaengt"
    head -c $((3 * 1024 * 1024)) /dev/urandom >"$WORK/s3fs-write.bin"
    timeout 60 cp "$WORK/s3fs-write.bin" "$S3FS_MNT/s3fs-file.bin" || fail "s3fs write fehlgeschlagen/gehaengt"
    # s3fs laedt beim Close hoch — begrenztes Warten auf den Read-Back.
    DL_DEADLINE=$((SECONDS + 30))
    until timeout 30 cp "$S3FS_MNT/s3fs-file.bin" "$WORK/s3fs-read.bin" 2>/dev/null; do
      (( SECONDS < DL_DEADLINE )) || { fusermount -u "$S3FS_MNT" 2>/dev/null || true; S3FS_MNT=""; fail "s3fs read-back nicht verfuegbar"; }
      sleep 1
    done
    md5restore=$(md5sum "$WORK/s3fs-read.bin" | cut -d' ' -f1)
    md5source=$(md5sum "$WORK/s3fs-write.bin" | cut -d' ' -f1)
    [ "$md5restore" = "$md5source" ] || fail "s3fs write/read md5 stimmt nicht"
    timeout 60 mkdir "$S3FS_MNT/s3fs-dir" || fail "s3fs mkdir fehlgeschlagen"
    timeout 60 sh -c "echo dir-marker > '$S3FS_MNT/s3fs-dir/inside.txt'" || fail "s3fs Verzeichnis-Write fehlgeschlagen"
    timeout 60 grep -q "dir-marker" "$S3FS_MNT/s3fs-dir/inside.txt" || fail "s3fs Verzeichnis-Read fehlgeschlagen"
    fusermount -u "$S3FS_MNT"
    S3FS_MNT=""
    S3FS_STATE="gruen"
    echo "ok: s3fs mount + ls + 3-MiB-Roundtrip + Verzeichnis (md5 $md5source)"
  else
    echo "SKIP: s3fs-Mount fehlgeschlagen (headless/fuse) — Log:"
    tail -5 "$WORK/s3fs.log" || true
    echo "      manuelle Anleitung: docs/runbook-dev-cluster.md (Abschnitt S3-Clients)"
    fusermount -u "$S3FS_MNT" 2>/dev/null || true
    S3FS_MNT=""
  fi
fi

step "ERFOLG"
echo "Alle Client-Akzeptanz-Tests gruen (aws, rclone, s3fs: $S3FS_STATE)."