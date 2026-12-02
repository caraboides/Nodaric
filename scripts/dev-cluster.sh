#!/usr/bin/env bash
# Startet einen lokalen Nodaric-Cluster (3 Nodes) zum Testen und Rumspielen.
#
#   ./scripts/dev-cluster.sh          # starten (State in .dev-cluster/, wird wiederverwendet)
#   ./scripts/dev-cluster.sh --reset  # State löschen und neu starten
#
# Ctrl-C beendet den Cluster; bestehender State (Identitäten) bleibt erhalten.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

DIR=".dev-cluster"
BIN="target/debug/nodaric-node"
TTL=2592000  # 30 Tage, damit Tokens nach Neustarts gültig bleiben

if [[ "${1:-}" == "--reset" ]]; then
  rm -rf "$DIR"
fi

if [[ ! -x "$BIN" ]]; then
  echo "Baue nodaric-node (debug)…"
  cargo build -p nodaric-node --quiet
fi
mkdir -p "$DIR"

# Cluster-Schlüssel: keygen ist idempotent (bestehender Seed wird erhalten).
PUB=$("$BIN" cluster keygen --out "$DIR/cluster.key")

PIDS=()
cleanup() {
  trap '' INT TERM EXIT
  echo
  echo "Stoppe Cluster…"
  pkill -P $$ 2>/dev/null || true
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  sleep 0.5
}
trap cleanup EXIT INT TERM

start_node() {
  local i="$1" seed="$2"
  local d="$DIR/node-$i" rpc=$((9100 + i)) ui=$((8090 + i)) s3=$((9000 + i))
  mkdir -p "$d"

  # Identität anlegen, falls neu (Nebeneffekt von token create --identity).
  local token
  token=$("$BIN" token create --cluster-key "$DIR/cluster.key" \
    --identity "$d/identity.key" --ttl "$TTL" --cluster-id dev)

  cat > "$d/node.toml" <<EOF
[node]
name = "node-$i"
listen = "127.0.0.1:$rpc"
ui_listen = "127.0.0.1:$ui"
advertise_addr = "127.0.0.1:$rpc"
data_dir = "$d"
ui_dir = "ui/dist"
identity_path = "$d/identity.key"

[cluster]
id = "dev"
public_key = "$PUB"
seed = [$seed]
join_token = "$token"

[weights]
metadata = 5000
data = 5000
EOF

  "$BIN" node --config "$d/node.toml" &
  PIDS+=($!)
  echo "  node-$i  RPC 127.0.0.1:$rpc  UI http://127.0.0.1:$ui  (S3 geplant: $s3)"
}

for p in 9101 9102 9103 8091 8092 8093; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    echo "Port $p belegt — läuft bereits ein Dev-Cluster? Erst dort beenden (Strg-C)."
    exit 1
  fi
done

echo "Starte Nodaric-Dev-Cluster (State: $DIR)…"
start_node 1 ""
start_node 2 "\"127.0.0.1:9101\""
start_node 3 "\"127.0.0.1:9101\""

# Kurz warten, dann Status zeigen.
sleep 2
echo
for i in 1 2 3; do
  "$BIN" status --addr "127.0.0.1:$((9100 + i))" || true
done

echo
echo "Web-UI:     http://127.0.0.1:8091  (node-1)"
echo "Node-RPC:   127.0.0.1:9101..9103"
echo "S3-API:     noch nicht in diesem Stand (Plan 3), Ports 9001..9003 vorbehalten"
echo
echo "Cluster läuft. Strg-C zum Beenden (State bleibt erhalten)."
while kill -0 "${PIDS[0]}" 2>/dev/null; do
  sleep 1
done
cleanup
exit 0
