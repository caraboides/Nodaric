#!/usr/bin/env bash
# E2E-Roundtrip ohne Docker: echter 3-Node-dev-cluster + CLI `meta put/get/list/delete`.
#
#   bash scripts/tests/cli_meta_roundtrip.sh
#
# Laeuft mit hartem Gesamttimeout (300 s): Boot ~15-30 s, Planner-Init-Shard
# bis ~10 s nach Leader-Wahl. Bei Fehler werden Cluster-Ausgabe + Node-Logs
# gedumpt (Logs: .dev-cluster/logs/ seit T17).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

BIN="target/debug/nodaric-node"
DIR=".dev-cluster"
RUN_LOG="$DIR/test-cluster.log"
ADDR="127.0.0.1:9101"
BUCKET="cli-test"
CLUSTER_PID=""
WATCHDOG=""
TMP=""

fail() {
  echo "FAIL: $*"
  echo "--- dev-cluster-Ausgabe (letzte 40 Zeilen) ---"
  tail -40 "$RUN_LOG" 2>/dev/null || true
  for f in "$DIR"/logs/node-*.log; do
    [[ -e "$f" ]] || continue
    echo "--- $f (letzte 15 Zeilen) ---"
    tail -15 "$f" || true
  done
  exit 1
}

stop_cluster() {
  if [[ -n "$CLUSTER_PID" ]] && kill -0 "$CLUSTER_PID" 2>/dev/null; then
    kill "$CLUSTER_PID" 2>/dev/null || true
    wait "$CLUSTER_PID" 2>/dev/null || true
  fi
  CLUSTER_PID=""
}

cleanup() {
  stop_cluster
  # Erst die Kinder des Watchdogs toeten (deren sleep haelt die Pipe-Enden),
  # dann den Watchdog selbst; WATCHDOG ist vor dem trap initialisiert.
  pkill -P "$WATCHDOG" 2>/dev/null || true
  kill "$WATCHDOG" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT

# 1) Frischer State (Plan-1-Reset-Pfad wird mitgetestet).
./scripts/dev-cluster-reset.sh
[[ ! -d "$DIR" ]] || fail "dev-cluster-reset.sh hat .dev-cluster nicht geloescht"
mkdir -p "$DIR"
TMP=$(mktemp -d)

# Hartes Gesamttimeout: Notausgang, falls ein Schritt haengt; der EXIT-Trap
# raeumt ein, fail() liefert die Diagnose. Ausgabe fest in RUN_LOG umgeleitet:
# der geerbte stdout/err des Unter-Shells wuerde sonst die Schreibseite einer
# Test-Pipe (`... | tee`, `$(...)`, CI) bis zu 300 s offenhalten — der
# Konsument haengt nach Script-Ende. Laeuft NACH mkdir (RUN_LOG-Eltern-
# verzeichnis) und nutzt das praezise Muster "$DIR/node-" (kein System-kill).
(
  sleep 300
  echo "TIMEOUT nach 300 s — killere Cluster-Prozesse"
  pkill -f "$DIR/node-" 2>/dev/null || true
  stop_cluster
) > "$RUN_LOG" 2>&1 &
WATCHDOG=$!

# 2) Cluster starten (Hintergrund; dev-cluster.sh wartet intern auf Bereitschaft).
command -v curl >/dev/null || fail "curl fehlt"
command -v jq >/dev/null || fail "jq fehlt"
./scripts/dev-cluster.sh > "$RUN_LOG" 2>&1 &
CLUSTER_PID=$!

# 3) Bereit = dev-cluster hat "Cluster läuft." ausgegeben (nach Readiness-Poll).
deadline=$((SECONDS + 150))
while ! grep -q "Cluster läuft" "$RUN_LOG" 2>/dev/null; do
  kill -0 "$CLUSTER_PID" 2>/dev/null || fail "dev-cluster.sh vor Bereitschaft beendet"
  ((SECONDS < deadline)) || fail "Cluster nicht bereit in 150 s"
  sleep 1
done

# 4) Verpflichende Summary-Zeile (T17-Deliverable).
grep -qF 'Meta-API: http://127.0.0.1:9101/v1/meta/list?prefix=' "$RUN_LOG" \
  || fail "Meta-API-Zeile fehlt in der dev-cluster-Ausgabe"

# 5) put x2: eine Wurzel-Key, einer unter "dir/" (fixe Bytes fuer etag/size).
printf 'root-inhalt-0123' > "$TMP/root.bin"
printf 'verschachtelt-42' > "$TMP/inner.bin"
timeout 20 "$BIN" meta put --addr "$ADDR" --bucket "$BUCKET" --path hello.txt \
  --data-file "$TMP/root.bin" || fail "meta put hello.txt fehlgeschlagen"
timeout 20 "$BIN" meta put --addr "$ADDR" --bucket "$BUCKET" --path dir/inner.txt \
  --data-file "$TMP/inner.bin" || fail "meta put dir/inner.txt fehlgeschlagen"

# 6) list: beide Keys ohne delimiter; mit --delimiter klappt "dir/" zum Common-Prefix.
OUT=$(timeout 20 "$BIN" meta list --addr "$ADDR" --bucket "$BUCKET") || fail "meta list fehlgeschlagen"
grep -q "hello.txt" <<<"$OUT" || fail "list: hello.txt fehlt: $OUT"
grep -q "dir/inner.txt" <<<"$OUT" || fail "list: dir/inner.txt fehlt: $OUT"
OUT=$(timeout 20 "$BIN" meta list --addr "$ADDR" --bucket "$BUCKET" --delimiter) \
  || fail "meta list --delimiter fehlgeschlagen"
# Genau eine Common-Prefix-Zeile (kein Doppel-Collaps, kein verlorener Zweig).
(( $(grep -c 'dir/  (praefix)' <<<"$OUT") == 1 )) \
  || fail "list --delimiter: Common-Prefix dir/ nicht genau einmal: $OUT"
if grep -q "dir/inner.txt" <<<"$OUT"; then
  fail "list --delimiter: Key trotz Collaps einzeln: $OUT"
fi

# 7) get: Roundtrip von etag (BLAKE3 der Bytes) + size (Bytezahl).
timeout 20 "$BIN" meta get --addr "$ADDR" --bucket "$BUCKET" --path hello.txt > "$TMP/get.json" \
  || fail "meta get fehlgeschlagen"
ETAG=$(jq -r .etag "$TMP/get.json")
SIZE=$(jq -r .size "$TMP/get.json")
[[ ${#ETAG} -eq 64 ]] || fail "get: etag kein 64-Hex (BLAKE3): $ETAG"
((SIZE == $(stat -c%s "$TMP/root.bin"))) || fail "get: size $SIZE != $(stat -c%s "$TMP/root.bin")"

# 8) delete beide Keys, list ist leer.
timeout 20 "$BIN" meta delete --addr "$ADDR" --bucket "$BUCKET" --path hello.txt \
  || fail "meta delete hello.txt fehlgeschlagen"
timeout 20 "$BIN" meta delete --addr "$ADDR" --bucket "$BUCKET" --path dir/inner.txt \
  || fail "meta delete dir/inner.txt fehlgeschlagen"
OUT=$(timeout 20 "$BIN" meta list --addr "$ADDR" --bucket "$BUCKET") || fail "meta list nach delete fehlgeschlagen"
if grep -qE "hello.txt|dir/inner.txt" <<<"$OUT"; then
  fail "list nach delete: Eintrag noch da: $OUT"
fi

# 9) Cluster stoppen, keine Node-Prozesse duerfen ueberleben.
stop_cluster
if pgrep -f "$DIR/node-" >/dev/null 2>&1; then
  fail "nach Stop laufen noch Node-Prozesse"
fi

# 10) Reset-Pfad hinterlaesst sauberen Zustand.
./scripts/dev-cluster-reset.sh
[[ ! -d "$DIR" ]] || fail "Reset nach Test hat .dev-cluster nicht geloescht"

echo "OK cli_meta_roundtrip (3 Nodes, put/list/get/delete ueber echte Raft-Meta-Gruppe)"
