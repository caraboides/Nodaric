#!/usr/bin/env bash
# Startet einen lokalen Nodaric-Cluster (3 Nodes) zum Testen und Rumspielen.
#
#   ./scripts/dev-cluster.sh          # starten (State in .dev-cluster/, wird wiederverwendet)
#   ./scripts/dev-cluster.sh --reset  # State löschen und neu starten
#
# Ctrl-C beendet den Cluster; bestehender State (Identitäten, Raft-Stores)
# bleibt erhalten. Node-Logs liegen in .dev-cluster/logs/node-<i>.log.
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
mkdir -p "$DIR/logs"

# Cluster-Schlüssel: keygen ist idempotent (bestehender Seed wird erhalten).
PUB=$("$BIN" cluster keygen --out "$DIR/cluster.key")

# Raft-Secret (G1) für alle Nodes: einmal erzeugen, bei Neustarts
# wiederverwenden — identisch auf allen Nodes Pflicht (Header-Vergleich).
if [[ ! -s "$DIR/raft.secret" ]]; then
  od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > "$DIR/raft.secret"
fi
RAFT_SECRET=$(cat "$DIR/raft.secret")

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

# Identitäten, Tokens und Node-Ids VOR dem Start einsammeln: die [raft]
# members-Liste braucht alle drei Node-Ids (der Runtime fail-fast sonst).
# Identity-Dateien persistieren pro Node — bei wiederverwendetem State bleiben
# die Node-Ids stabil (Seed/Bootstrap läuft dank is_initialized-Guard nie
# doppelt); Token-Neuausstellung pro Start ist bewusst OK.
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

# [data]-Feinjustierung (Plan 3, Task 18) — alle Felder optional, ohne Eintrag
# gelten die Runtime-Defaults. Werte auf allen Nodes IDENTISCH halten (der
# Rebuild-Koordinator liest seine lokale Konfiguration):
# [data]
# orphan_grace_s = 3600          # Karenz fuer verwaiste Chunks (s)
# upload_sweep_age_s = 86400     # Frist fuer verlassene Upload-Sessions (s)
# rebuild_max_mib_per_s = 200    # Bandbreiten-Deckel des Rebuilds (MiB/s)
# rebuild_max_parallel = 2       # parallele Rebuild-Jobs
# rebuild_interval_s = 10        # Rebuild-Erkennungs-Takt (s)

[raft]
secret = "$RAFT_SECRET"
members = ["${IDS[0]}:127.0.0.1:9101", "${IDS[1]}:127.0.0.1:9102", "${IDS[2]}:127.0.0.1:9103"]
# Auto-Split-Schwellen (T16): gelesen wird nur der Wert des Knotens, der
# gerade Config-Leader ist — deshalb hier auf allen drei IDENTISCH setzen,
# sonst wechselt die Planner-Konfiguration mit der Führung. Werte = Defaults
# aus nodaric-core (64 MiB / 500 Writes/s), explizit ausgeschrieben.
meta_split_size_bytes = 67108864
meta_split_writes_per_s = 500
EOF

  "$BIN" node --config "$d/node.toml" > "$DIR/logs/node-$i.log" 2>&1 &
  PIDS+=($!)
  echo "  node-$i  RPC 127.0.0.1:$rpc  UI http://127.0.0.1:$ui  S3 http://127.0.0.1:$s3  Log: $DIR/logs/node-$i.log"
}

for p in 9101 9102 9103 8091 8092 8093 9001 9002 9003; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    echo "Port $p belegt — läuft bereits ein Dev-Cluster? Erst dort beenden (Strg-C)."
    exit 1
  fi
done

echo "Starte Nodaric-Dev-Cluster (State: $DIR)…"
start_node 1 ""
start_node 2 "\"127.0.0.1:9101\""
start_node 3 "\"127.0.0.1:9101\""

# Bereitschaft abwarten: Config-Leader gewählt + Init-Shard committet
# (Planner legt ihn bis ~10 s nach Leader-Wahl, Watcher <= 2 s dahinter).
# Begrenzt; bei Timeout dumpen die Node-Logs in .dev-cluster/logs/.
command -v curl >/dev/null || { echo "curl fehlt (Readiness-Prüfung)"; exit 1; }
command -v jq >/dev/null || { echo "jq fehlt (Readiness-Prüfung)"; exit 1; }
echo "Warte auf Raft-Bereitschaft (Config-Gruppe + Init-Shard)…"
DEADLINE=$((SECONDS + 90))
until curl -fsS --max-time 2 "http://127.0.0.1:9101/v1/status" 2>/dev/null \
  | jq -e 'select(.writable == true and .shards >= 1)' >/dev/null 2>&1; do
  if (( SECONDS >= DEADLINE )); then
    echo "Timeout: Cluster nicht bereit in 90 s (writable + shards>=1 auf node-1)."
    for i in 1 2 3; do
      echo "--- node-$i (letzte 10 Log-Zeilen) ---"
      tail -10 "$DIR/logs/node-$i.log" 2>/dev/null || true
    done
    exit 1
  fi
  # Kinder überwachen: stirbt ein Node sofort (z.B. Konfigfehler), nicht 90 s dämlich warten.
  for pid in "${PIDS[@]}"; do
    kill -0 "$pid" 2>/dev/null || { echo "Node-Prozess $pid exited früh — Log unten."; tail -10 "$DIR"/logs/node-*.log; exit 1; }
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
echo "S3-API:     http://127.0.0.1:9001/  (SigV4, Root-Mount oder /v1/s3/; Benutzer: nodaric s3-user create)"
echo
echo "Cluster läuft. Strg-C zum Beenden (State bleibt erhalten)."
while kill -0 "${PIDS[0]}" 2>/dev/null; do
  sleep 1
done
cleanup
exit 0
