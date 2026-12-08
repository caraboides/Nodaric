#!/usr/bin/env bash
# restic acceptance (Plan 5, Task 1): REAL restic (apt 0.18.1) against a
# freshly booted dev cluster — both data classes of the operator:
# Home tree (~50,000 small files) + 300-MiB dump file. backup, snapshots,
# restore, byte comparison (sha256 lists), restic check and the
# Parallel lock attempt (Review Focus 1).
#
#   bash scripts/tests/restic_e2e.sh
#
# restic environment (empirically verified, Plan 5 Task 1):
#   RESTIC_REPOSITORY=s3:http://127.0.0.1:9001/<bucket>/
#     — plain HTTP is enough: the project has core HTTP everywhere, restic
#       accepts the http scheme without any TLS flag (no
#       --no-check-certificate-like needed, there is no certificate).
#   RESTIC_PASSWORD=<test password>  (repo dies with the cluster)
#   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY  (from `nodaric s3-user create`)
#   AWS_REGION + AWS_DEFAULT_REGION = us-east-1, AWS_EC2_METADATA_DISABLED=true
#     (minio-go without IMDS probe; config file points to a temp profile —
#      never touch the real ~/.aws).
#   Path-Style: restic 0.18.1 nutzt minio-go v7.0.95; BucketLookupAuto waehlt
#   for an IP endpoint URL automatically path style — no client flag
#   needed. NO client flags as workaround (Plan-3-Task-13 discipline):
#   the script runs restic unmodified.
#
# Fixtures (mktemp, cleanup via trap):
#   home/…   50,000 files x 4 KiB, seeded PRNG (deterministic per
#            Seed+Index — reproducible), 10 users x 5 directories x
#            1000 files. Incompressible: restic packs + compresses
#            (auto/zstd) — real ~200 MiB go over the S3 surface.
#   dump.img 300 MiB from /dev/urandom: HIGH ENTROPY is required here —
#            restic packs + compresses; something compressible (zeros, text)
#            would let the dump come out as a mini-pack and the
#            large-file object never deliver.
#   locksrc  4096 files x 128 KiB = 512 MiB, seeded PRNG
#            (incompressible) — only for the parallel lock attempt (large
#            enough so the holder backup is still running when the second starts).
#
# Lock behavior (Task 1 empirics, documented in the report): restic backup
# takes a NON-EXCLUSIVE (append) lock — two backups can run in parallel
# (restic intention). Rejection shows on an EXCLUSIVE
# request (restic check/forget/prune): it must find a running backup lock
# and reject cleanly (as the attempt here does).
#
# Bounded wait times everywhere; on error the node logs are dumped.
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
  # The background backup from the lock attempt must not survive a red run
  # (otherwise it keeps running until the 300 s timeout).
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

# Error = share node logs (house pattern: log dump instead of silent red).
fail() {
  echo
  echo "--- node logs (last 15 lines per node) ---"
  for i in 1 2 3; do
    echo "-- node-$i --"
    tail -15 ".dev-cluster/logs/node-$i.log" 2>/dev/null || true
  done
  echo "ERROR: $*" >&2
  exit 1
}
step() { echo; echo "== $*"; }

# ---------------------------------------------------------------------------
# 0. Voraussetzungen
# ---------------------------------------------------------------------------
command -v restic >/dev/null 2>&1 || fail "restic missing — apt package 0.18.1 installed? (docs/runbook-dev-cluster.md, section restic)"
command -v python3 >/dev/null 2>&1 || fail "python3 missing (fixture generation)"
command -v jq >/dev/null 2>&1 || fail "jq missing (snapshot evaluation)"

# ---------------------------------------------------------------------------
# 1. Fresh cluster
# ---------------------------------------------------------------------------
step "fresh dev cluster"
# Port check BEFORE the rm (a running cluster with deleted state would
# lie about the readiness check) — including UI ports (dev-cluster binds
# also 8091-8093).
for p in 9101 9102 9103 8091 8092 8093 9001 9002 9003; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    fail "port $p in use — is a cluster already running? Stop it first."
  fi
done
rm -rf .dev-cluster
[ -x "$BIN" ] || cargo build -p nodaric-node --quiet

bash scripts/dev-cluster.sh >"$WORK/cluster.log" 2>&1 &
CLUSTER_PID=$!

# Readiness like s3_clients.sh: config leader + init shard + process alive +
# raft.secret exists.
DEADLINE=$((SECONDS + 120))
until curl -fsS --max-time 2 "http://$RPC1/v1/status" 2>/dev/null \
  | jq -e 'select(.writable == true and .shards >= 1)' >/dev/null 2>&1 \
  && kill -0 "$CLUSTER_PID" 2>/dev/null \
  && [ -s .dev-cluster/raft.secret ]; do
  if (( SECONDS >= DEADLINE )); then
    echo "--- cluster.log (last 20) ---"; tail -20 "$WORK/cluster.log"
    fail "cluster not ready in 120 s"
  fi
  kill -0 "$CLUSTER_PID" 2>/dev/null || {
    echo "--- cluster.log (last 20) ---"; tail -20 "$WORK/cluster.log"
    fail "cluster process died"
  }
  sleep 1
done
echo "Cluster ready (RPC 9101-9103, S3 9001-9003). restic $(restic version | head -1)"

# ---------------------------------------------------------------------------
# 2. bucket + S3 user via CLI
# ---------------------------------------------------------------------------
step "create bucket + S3 user"
SECRET=$(cat .dev-cluster/raft.secret)
# The G1 config route rejects followers with 503 — we do not know the
# config leader in advance: try all three addresses (like s3_clients.sh).
BUCKET_OK=""
for addr in 9101 9102 9103; do
  if "$BIN" bucket create --addr "127.0.0.1:$addr" --secret "$SECRET" --name "$BUCKET" >/dev/null 2>&1; then
    BUCKET_OK=1
    break
  fi
done
[ -n "$BUCKET_OK" ] || fail "bucket create failed on all nodes"
USER_OUT=""
for addr in 9101 9102 9103; do
  # Access-key charset (Plan 5, Task 9): only a-z A-Z 0-9 — the former
  # name "restic-e2e" (with hyphen) falls through the new validation.
  # The key name is random for this suite; restic is what is checked.
  if USER_OUT=$("$BIN" s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" --access-key restice2e 2>&1); then
    break
  fi
done
[ -n "$USER_OUT" ] || fail "s3-user create failed on all nodes"
# Never log the raw output — it carries the secret.
printf '%s\n' "$USER_OUT" | grep -q "^access_key:" ||
  fail "s3-user create without access_key/secret: $(printf '%s\n' "$USER_OUT" | grep -v '^secret:' | tr '\n' ' ')"
AK=$(printf '%s\n' "$USER_OUT" | sed -n 's/^access_key: //p')
SEC=$(printf '%s\n' "$USER_OUT" | sed -n 's/^secret: //p')
echo "bucket $BUCKET + user $AK created."

# restic environment (see header: empirically verified form, no flags).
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
# 3. Fixtures (measured — the report needs the times)
# ---------------------------------------------------------------------------
step "create fixtures"
FIX_T0=$SECONDS
python3 - "$WORK/src" <<'PYEOF'
import os, random, sys
root = sys.argv[1]
seed = "nodaric-plan5-task1"
# home tree: 10 users x 5 directories x 1000 files = 50,000 x 4 KiB.
# Content deterministic (seeded PRNG over seed+index — reproducible)
# and incompressible (restic packs + compresses: real 200 MiB go over
# the S3 surface, no mini-pack).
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
print(f"home tree: {i} files x 4 KiB (~200 MiB)")
PYEOF
dd if=/dev/urandom of="$WORK/src/dump.img" bs=1M count=300 status=none
python3 - "$WORK/src" <<'PYEOF'
import os, random, sys
root = sys.argv[1]
# locksrc: 4096 x 128 KiB = 512 MiB, seeded PRNG (deterministic per
# seed) and incompressible — the holder backup must run long enough,
# so the second (exclusive) process finds the lock.
seed = "nodaric-plan5-task1-lock"
d = os.path.join(root, "locksrc")
os.makedirs(d, exist_ok=True)
for i in range(4096):
    data = random.Random(f"{seed}:{i}").randbytes(131072)
    with open(os.path.join(d, f"blob-{i:04d}.img"), "wb") as fh:
        fh.write(data)
print("locksrc: 4096 files x 128 KiB (512 MiB)")
PYEOF
echo "fixtures created in $((SECONDS - FIX_T0)) s."

# ---------------------------------------------------------------------------
# 4. restic init
# ---------------------------------------------------------------------------
step "restic init"
timeout 60 restic init >/dev/null || fail "restic init failed"
echo "Repo initialisiert: $RESTIC_REPOSITORY"

# ---------------------------------------------------------------------------
# 5. backup: home tree (50,000 files) + dump (300 MiB)
# ---------------------------------------------------------------------------
step "restic backup: home tree (50,000 files)"
BK_T0=$SECONDS
( cd "$WORK/src" && timeout 420 restic backup home --tag home-fixture ) \
  || fail "restic backup home failed/timeout"
echo "home-Backup in $((SECONDS - BK_T0)) s."

step "restic backup: dump.img (300 MiB)"
BK_T0=$SECONDS
( cd "$WORK/src" && timeout 240 restic backup dump.img --tag dump-fixture ) \
  || fail "restic backup dump.img failed/timeout"
echo "dump-Backup in $((SECONDS - BK_T0)) s."

# ---------------------------------------------------------------------------
# 6. snapshots + Snapshot-IDs (per Tag)
# ---------------------------------------------------------------------------
step "restic snapshots"
timeout 60 restic snapshots || fail "restic snapshots failed"
# || fail instead of silent exit under set -e (house pattern: log dump on red).
SNAP_HOME=$(timeout 60 restic snapshots --json | jq -r '[.[] | select(.tags | index("home-fixture"))] | last | .id') \
  || fail "restic snapshots --json (home fixture) failed"
SNAP_DUMP=$(timeout 60 restic snapshots --json | jq -r '[.[] | select(.tags | index("dump-fixture"))] | last | .id') \
  || fail "restic snapshots --json (dump fixture) failed"
[ -n "$SNAP_HOME" ] && [ "$SNAP_HOME" != null ] || fail "snapshot home fixture not found"
[ -n "$SNAP_DUMP" ] && [ "$SNAP_DUMP" != null ] || fail "snapshot dump fixture not found"
echo "Snapshots: home=$SNAP_HOME dump=$SNAP_DUMP"

# ---------------------------------------------------------------------------
# 7. restore + byte comparison (sha256 lists, both fixtures)
# ---------------------------------------------------------------------------
step "restic restore: home tree"
timeout 240 restic restore "$SNAP_HOME" --target "$WORK/restore-home" >/dev/null \
  || fail "restic restore home failed/timeout"
# Find the restored layout empirically (restic puts the path under --target
# — shape not hardwired here).
RHOME=$(find "$WORK/restore-home" -type d -name home 2>/dev/null | head -1)
[ -n "$RHOME" ] || fail "restored home tree not found in $WORK/restore-home"

step "restic restore: dump.img"
timeout 240 restic restore "$SNAP_DUMP" --target "$WORK/restore-dump" >/dev/null \
  || fail "restic restore dump failed/timeout"
RDUMP=$(find "$WORK/restore-dump" -type f -name dump.img 2>/dev/null | head -1)
[ -n "$RDUMP" ] || fail "restored dump.img not found in $WORK/restore-dump"

step "byte comparison (sha256 lists)"
sha_tree() { (cd "$1" && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum); }
sha_tree "$WORK/src/home" >"$WORK/sha-src-home.txt" || fail "sha256 list (src home) failed"
sha_tree "$RHOME" >"$WORK/sha-rest-home.txt" || fail "sha256 list (restored home) failed"
if ! diff -q "$WORK/sha-src-home.txt" "$WORK/sha-rest-home.txt" >"$WORK/home-diff.txt" 2>&1; then
  head -5 "$WORK/home-diff.txt"
  fail "home tree not byte-identical after restore"
fi
echo "home tree: $(wc -l <"$WORK/sha-src-home.txt") files byte-identical."
SHA_SRC=$(sha256sum "$WORK/src/dump.img" | cut -d' ' -f1)
SHA_REST=$(sha256sum "$RDUMP" | cut -d' ' -f1)
[ "$SHA_SRC" = "$SHA_REST" ] || fail "dump.img not byte-identical after restore ($SHA_SRC vs $SHA_REST)"
echo "dump.img: byte-identisch (sha256 $SHA_SRC)"

# ---------------------------------------------------------------------------
# 8. restic check (integrity proof, not a product feature)
# ---------------------------------------------------------------------------
step "restic check"
timeout 420 restic check || fail "restic check failed/timeout"
echo "restic check: ok"

# ---------------------------------------------------------------------------
# 9. parallel lock attempt (Review Focus 1)
#    Two restic processes against the same repo. Observed restic behavior
#    (Task-1 empirics, documented in the report): `restic backup` takes a
#    NON-EXKLUSIVES (append) Lock (cmd/restic/lock.go: openWithAppendLock ->
#    exclusive=false) — two backups may run in parallel (restic-
#    intention). The rejection shows on an EXCLUSIVE request:
#    process A = backup locksrc (holds the non-exclusive lock), process B =
#    `restic check` (exclusive) must FIND the lock and reject cleanly
#    — no corrupt state, no both-sides keep-running. After that:
#    the holder runs through, and a check follows (lock cleanly released).
# ---------------------------------------------------------------------------
step "Parallel lock attempt (two restic processes, one repo)"
( cd "$WORK/src" && timeout 300 restic backup locksrc --tag lock-a ) >"$WORK/lock-a.log" 2>&1 &
LOCK_A=$!
sleep 1
# B runs from the same cwd as A (restic checks sources/repo BEFORE the lock —
# a wrong cwd would make B fail with a path error instead of lock rejection).
set +e
( cd "$WORK/src" && timeout 120 restic check ) >"$WORK/lock-b.log" 2>&1
LOCK_B_RC=$?
set -e
# Rejection code pinned: restic ends with 11 on IsAlreadyLocked
# (checked against restic main.go: exitCode 11; the suite is pinned to restic
# 0.18.1/apt — a changed code in a restic update should
# be marked exactly by this acceptance run).
if [ "$LOCK_B_RC" -ne 11 ]; then
  echo "--- lock-a.log (last 10) ---"; tail -10 "$WORK/lock-a.log" || true
  echo "--- lock-b.log (last 10) ---"; tail -10 "$WORK/lock-b.log" || true
  fail "restic check not rejected with exit 11 (IsAlreadyLocked), instead: $LOCK_B_RC"
fi
grep -qi "lock" "$WORK/lock-b.log" \
  || { echo "--- lock-b.log ---"; cat "$WORK/lock-b.log"; \
       fail "restic check failed without lock message (other cause?)"; }
echo "Observation: restic check (exclusive lock) rejected with exit code $LOCK_B_RC:"
grep -i "lock" "$WORK/lock-b.log" | head -3 || true
# Holder must have run successfully (the lock test must not have
# harmed the main path).
if ! wait "$LOCK_A"; then
  tail -10 "$WORK/lock-a.log" || true
  fail "first lock holder backup failed"
fi
echo "holder backup (locksrc) completed successfully."

step "restic check after the lock attempt (lock released?)"
timeout 420 restic check || fail "restic check after lock attempt failed (lock not released?)"
echo "check after the lock attempt: ok (lock cleanly released)."

# ---------------------------------------------------------------------------
# 10. Ende
# ---------------------------------------------------------------------------
step "SUCCESS"
echo "restic acceptance green: init, backup x2, snapshots, restore x2,"
echo "byte comparison (sha256), check, parallel lock attempt."
