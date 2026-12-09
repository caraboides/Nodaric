#!/usr/bin/env bash
# Starts a local Nodaric cluster (3 nodes) for testing and playing around.
#
#   ./scripts/dev-cluster.sh          # start (state in .dev-cluster/, reused)
#   ./scripts/dev-cluster.sh --reset  # delete state and start fresh
#
# Ctrl-C stops the cluster; existing state (identities, raft stores)
# stays kept. Node logs live in .dev-cluster/logs/node-<i>.log.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

DIR=".dev-cluster"
BIN="target/debug/nodaric-node"
TTL=2592000  # 30 days, so tokens stay valid after restarts

if [[ "${1:-}" == "--reset" ]]; then
  rm -rf "$DIR"
fi

# Always run cargo build: it is a fast no-op when nothing changed, but after a
# pull of backend changes it rebuilds instead of silently reusing a stale binary
# (which would serve outdated routes/endpoints — e.g. a new UI tab calling an API
# route the old binary never had). Cargo's own fingerprinting is the authority on
# staleness, so there is no manual mtime check here (unlike the UI below).
echo "Building nodaric-node (debug)…"
cargo build -p nodaric-node --quiet

# The node serves the built UI from ui/dist (gitignored — it never arrives via
# a pull), so rebuild it when it is missing or older than the frontend sources.
# Otherwise a fresh checkout, or a pull of UI changes, keeps serving the stale
# bundle (e.g. a tab that is in the source but never appears) until someone
# rebuilds by hand. Fast restarts with no source change skip this entirely.
if [[ ! -f ui/dist/index.html ]] \
  || find ui/src ui/index.html ui/package.json ui/vite.config.ts \
       -newer ui/dist/index.html -print -quit 2>/dev/null | grep -q .; then
  if command -v npm >/dev/null 2>&1; then
    echo "Building web UI (ui/dist)…"
    ( cd ui && { [[ -d node_modules ]] || npm ci --no-audit --no-fund; } && npm run build ) \
      || echo "Warning: web UI build failed — serving the existing ui/dist (may be stale)."
  else
    echo "Warning: npm not found — skipped the UI rebuild. Run: cd ui && npm ci && npm run build"
  fi
fi
mkdir -p "$DIR/logs"

# Cluster key: keygen is idempotent (existing seed is kept).
PUB=$("$BIN" cluster keygen --out "$DIR/cluster.key")

# Raft secret (G1) for all nodes: create once, reuse on restarts
# — identical on all nodes is required (header comparison).
if [[ ! -s "$DIR/raft.secret" ]]; then
  od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > "$DIR/raft.secret"
fi
RAFT_SECRET=$(cat "$DIR/raft.secret")

PIDS=()
cleanup() {
  trap '' INT TERM EXIT
  echo
  echo "Stopping cluster…"
  pkill -P $$ 2>/dev/null || true
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  sleep 0.5
}
trap cleanup EXIT INT TERM

# Collect identities, tokens and node ids BEFORE start: the [raft]
# members list needs all three node ids (the runtime would fail-fast otherwise).
# Identity files persist per node — with reused state the
# node ids stay stable (seed/bootstrap never runs twice thanks to the
# is_initialized guard); reissuing tokens per start is deliberately OK.
IDS=()
TOKENS=()
for i in 1 2 3; do
  d="$DIR/node-$i"
  mkdir -p "$d"
  TOKENS+=("$("$BIN" token create --cluster-key "$DIR/cluster.key" \
    --identity "$d/identity.key" --ttl "$TTL" --cluster-id dev)")
  IDS+=("$("$BIN" cluster node-id --identity "$d/identity.key")")
done

start_node() {
  local i="$1" seed="$2"
  local d="$DIR/node-$i" rpc=$((9100 + i)) ui=$((8090 + i)) s3=$((9000 + i))

  cat > "$d/node.toml" <<EOF
[node]
name = "node-$i"
listen = "127.0.0.1:$rpc"
ui_listen = "127.0.0.1:$ui"
s3_listen = "127.0.0.1:$s3"
advertise_addr = "127.0.0.1:$rpc"
data_dir = "$d"
ui_dir = "ui/dist"
identity_path = "$d/identity.key"

[cluster]
id = "dev"
public_key = "$PUB"
seed = [$seed]
join_token = "${TOKENS[$((i - 1))]}"

[weights]
metadata = 5000
data = 5000

# [data] fine-tuning (Plan 3, Task 18) — all fields optional, without an entry
# the runtime defaults apply. Keep values IDENTICAL on all nodes (the
# rebuild coordinator reads its local configuration):
# [data]
# orphan_grace_s = 3600          # grace for orphaned chunks (s)
# upload_sweep_age_s = 86400     # deadline for abandoned upload sessions (s)
# rebuild_max_mib_per_s = 200    # bandwidth cap of the rebuild (MiB/s)
# rebuild_max_parallel = 2       # parallel rebuild jobs
# rebuild_interval_s = 10        # rebuild detection tick (s)

[raft]
secret = "$RAFT_SECRET"
members = ["${IDS[0]}:127.0.0.1:9101", "${IDS[1]}:127.0.0.1:9102", "${IDS[2]}:127.0.0.1:9103"]
# Auto-split thresholds (T16): only the value of the node that is
# currently config leader is read — so set them IDENTICAL on all three here,
# otherwise the planner configuration changes with leadership. Values = defaults
# from nodaric-core (64 MiB / 500 writes/s), written out explicitly.
meta_split_size_bytes = 67108864
meta_split_writes_per_s = 500
EOF

  "$BIN" node --config "$d/node.toml" > "$DIR/logs/node-$i.log" 2>&1 &
  PIDS+=($!)
  echo "  node-$i  RPC 127.0.0.1:$rpc  UI http://127.0.0.1:$ui  S3 http://127.0.0.1:$s3  Log: $DIR/logs/node-$i.log"
}

for p in 9101 9102 9103 8091 8092 8093 9001 9002 9003; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    echo "Port $p in use — is a dev cluster already running? Stop it there first (Ctrl-C)."
    exit 1
  fi
done

echo "Starting Nodaric dev cluster (state: $DIR)…"
start_node 1 ""
start_node 2 "\"127.0.0.1:9101\""
start_node 3 "\"127.0.0.1:9101\""

# Wait for readiness: config leader elected + init shard committed
# (planner creates it within ~10 s after leader election, watcher <= 2 s behind).
# Bounded; on timeout the node logs are dumped in .dev-cluster/logs/.
command -v curl >/dev/null || { echo "curl missing (readiness check)"; exit 1; }
command -v jq >/dev/null || { echo "jq missing (readiness check)"; exit 1; }
echo "Waiting for raft readiness (config group + init shard)…"
DEADLINE=$((SECONDS + 90))
until curl -fsS --max-time 2 "http://127.0.0.1:9101/v1/status" 2>/dev/null \
  | jq -e 'select(.writable == true and .shards >= 1)' >/dev/null 2>&1; do
  if (( SECONDS >= DEADLINE )); then
    echo "Timeout: cluster not ready in 90 s (writable + shards>=1 on node-1)."
    for i in 1 2 3; do
      echo "--- node-$i (last 10 log lines) ---"
      tail -10 "$DIR/logs/node-$i.log" 2>/dev/null || true
    done
    exit 1
  fi
  # Watch children: if a node dies immediately (e.g. config error), do not wait 90 s pointlessly.
  for pid in "${PIDS[@]}"; do
    kill -0 "$pid" 2>/dev/null || { echo "Node process $pid exited early — log below."; tail -10 "$DIR"/logs/node-*.log; exit 1; }
  done
  sleep 1
done

for i in 1 2 3; do
  "$BIN" status --addr "127.0.0.1:$((9100 + i))" || true
done

echo
echo "Web-UI:     http://127.0.0.1:8091  (node-1)"
echo "Node-RPC:   127.0.0.1:9101..9103"
echo "Meta-API: http://127.0.0.1:9101/v1/meta/list?prefix="
echo "S3-API:     http://127.0.0.1:9001/  (SigV4, root mount or /v1/s3/; user: nodaric s3-user create)"

# Admin token for the UI login. The 64-hex plaintext is printed exactly once
# (the config SM stores only the hash), so every start issues a fresh token;
# older ones stay valid until revoked (admin-token list / admin-token revoke).
echo
echo "Admin-UI login token (paste into the Buckets-tab login at http://127.0.0.1:8091; shown once):"
admin_ok=0
for addr in 9101 9102 9103; do
  # A follower answers 503 (not the config leader); try each until one creates.
  if admin_out=$("$BIN" admin-token create --addr "127.0.0.1:$addr" --secret "$RAFT_SECRET" 2>/dev/null); then
    echo "$admin_out"
    admin_ok=1
    break
  fi
done
if [[ "$admin_ok" -ne 1 ]]; then
  echo "  Warning: no config leader answered; create a token later with:"
  echo "    $BIN admin-token create --addr 127.0.0.1:9101 --secret \"\$(cat $DIR/raft.secret)\""
fi

echo
echo "Cluster is running. Ctrl-C to stop (state is kept)."
while kill -0 "${PIDS[0]}" 2>/dev/null; do
  sleep 1
done
cleanup
exit 0
