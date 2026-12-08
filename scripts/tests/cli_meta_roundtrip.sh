#!/usr/bin/env bash
# E2E roundtrip without Docker: real 3-node dev cluster + CLI `meta put/get/list/delete`.
#
#   bash scripts/tests/cli_meta_roundtrip.sh
#
# Runs with a hard total timeout (300 s): boot ~15-30 s, planner init shard
# up to ~10 s after leader election. On error the cluster output + node logs
# are dumped (logs: .dev-cluster/logs/ since T17).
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
  echo "--- dev cluster output (last 40 lines) ---"
  tail -40 "$RUN_LOG" 2>/dev/null || true
  for f in "$DIR"/logs/node-*.log; do
    [[ -e "$f" ]] || continue
    echo "--- $f (last 15 lines) ---"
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
  # First kill the watchdog's children (their sleep holds the pipe ends),
  # then the watchdog itself; WATCHDOG is initialized before the trap.
  pkill -P "$WATCHDOG" 2>/dev/null || true
  kill "$WATCHDOG" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT

# 1) Fresh state (Plan-1 reset path is tested along).
./scripts/dev-cluster-reset.sh
[[ ! -d "$DIR" ]] || fail "dev-cluster-reset.sh did not delete .dev-cluster"
mkdir -p "$DIR"
TMP=$(mktemp -d)

# Hard total timeout: emergency exit if a step hangs; the EXIT trap
# cleans up, fail() provides the diagnosis. Output redirected fixed into RUN_LOG:
# the inherited stdout/err of the subshell would otherwise keep the write side of a
# test pipe (`... | tee`, `$(...)`, CI) open for up to 300 s — the
# consumer would hang after script end. Runs AFTER mkdir (RUN_LOG parent
# directory) and uses the precise pattern "$DIR/node-" (no system kill).
(
  sleep 300
  echo "TIMEOUT after 300 s — killing cluster processes"
  pkill -f "$DIR/node-" 2>/dev/null || true
  stop_cluster
) > "$RUN_LOG" 2>&1 &
WATCHDOG=$!

# 2) Start cluster (background; dev-cluster.sh waits internally for readiness).
command -v curl >/dev/null || fail "curl missing"
command -v jq >/dev/null || fail "jq missing"
./scripts/dev-cluster.sh > "$RUN_LOG" 2>&1 &
CLUSTER_PID=$!

# 3) Ready = dev cluster printed "Cluster is running." (after readiness poll).
deadline=$((SECONDS + 150))
while ! grep -q "Cluster is running" "$RUN_LOG" 2>/dev/null; do
  kill -0 "$CLUSTER_PID" 2>/dev/null || fail "dev-cluster.sh ended before readiness"
  ((SECONDS < deadline)) || fail "cluster not ready in 150 s"
  sleep 1
done

# 4) Required summary line (T17 deliverable).
grep -qF 'Meta-API: http://127.0.0.1:9101/v1/meta/list?prefix=' "$RUN_LOG" \
  || fail "Meta-API line missing in the dev cluster output"

# 5) put x2: one root key, one under "dir/" (fixed bytes for etag/size).
printf 'root-content-0123' > "$TMP/root.bin"
printf 'verschachtelt-42' > "$TMP/inner.bin"
timeout 20 "$BIN" meta put --addr "$ADDR" --bucket "$BUCKET" --path hello.txt \
  --data-file "$TMP/root.bin" || fail "meta put hello.txt failed"
timeout 20 "$BIN" meta put --addr "$ADDR" --bucket "$BUCKET" --path dir/inner.txt \
  --data-file "$TMP/inner.bin" || fail "meta put dir/inner.txt failed"

# 6) list: both keys without delimiter; with --delimiter "dir/" collapses to a common prefix.
OUT=$(timeout 20 "$BIN" meta list --addr "$ADDR" --bucket "$BUCKET") || fail "meta list failed"
grep -q "hello.txt" <<<"$OUT" || fail "list: hello.txt missing: $OUT"
grep -q "dir/inner.txt" <<<"$OUT" || fail "list: dir/inner.txt missing: $OUT"
OUT=$(timeout 20 "$BIN" meta list --addr "$ADDR" --bucket "$BUCKET" --delimiter) \
  || fail "meta list --delimiter failed"
# Exactly one common-prefix line (no double collapse, no lost branch).
(( $(grep -c 'dir/  (prefix)' <<<"$OUT") == 1 )) \
  || fail "list --delimiter: common prefix dir/ not exactly once: $OUT"
if grep -q "dir/inner.txt" <<<"$OUT"; then
  fail "list --delimiter: key listed individually despite collapse: $OUT"
fi

# 7) get: roundtrip of etag (BLAKE3 of the bytes) + size (byte count).
timeout 20 "$BIN" meta get --addr "$ADDR" --bucket "$BUCKET" --path hello.txt > "$TMP/get.json" \
  || fail "meta get failed"
ETAG=$(jq -r .etag "$TMP/get.json")
SIZE=$(jq -r .size "$TMP/get.json")
[[ ${#ETAG} -eq 64 ]] || fail "get: etag not 64 hex (BLAKE3): $ETAG"
((SIZE == $(stat -c%s "$TMP/root.bin"))) || fail "get: size $SIZE != $(stat -c%s "$TMP/root.bin")"

# 8) delete both keys, list is empty.
timeout 20 "$BIN" meta delete --addr "$ADDR" --bucket "$BUCKET" --path hello.txt \
  || fail "meta delete hello.txt failed"
timeout 20 "$BIN" meta delete --addr "$ADDR" --bucket "$BUCKET" --path dir/inner.txt \
  || fail "meta delete dir/inner.txt failed"
OUT=$(timeout 20 "$BIN" meta list --addr "$ADDR" --bucket "$BUCKET") || fail "meta list after delete failed"
if grep -qE "hello.txt|dir/inner.txt" <<<"$OUT"; then
  fail "list after delete: entry still there: $OUT"
fi

# 9) Stop cluster, no node processes may survive.
stop_cluster
if pgrep -f "$DIR/node-" >/dev/null 2>&1; then
  fail "node processes still running after stop"
fi

# 10) reset path leaves clean state.
./scripts/dev-cluster-reset.sh
[[ ! -d "$DIR" ]] || fail "reset after test did not delete .dev-cluster"

echo "OK cli_meta_roundtrip (3 nodes, put/list/get/delete over a real raft meta group)"
