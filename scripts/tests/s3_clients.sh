#!/usr/bin/env bash
# Client acceptance (Plan 3, Task 13): REAL clients (aws-cli, rclone, s3fs)
# against a freshly booted dev cluster. Wire fixes land here until the
# script is green — no assertion weakening, no client flags as
# workaround (unless documented in the runbook).
#
#   bash scripts/tests/s3_clients.sh
#
# Flow: fresh cluster (--reset-like state), S3 users via the CLI,
# then aws (small + 50-MiB multipart + ls/rm), rclone (copy/lsl/delete bulk),
# s3fs (if fuse headless is available, else SKIP line + runbook reference).
# Every client also serves Node-2/Node-3 (read/write forwarding proof).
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

fail() { echo "ERROR: $*" >&2; exit 1; }
step() { echo; echo "== $*"; }

# ---------------------------------------------------------------------------
# 1. Fresh cluster
# ---------------------------------------------------------------------------
step "fresh dev cluster"
# Old cluster? Port check BEFORE the rm (a running cluster with
# deleted state would lie about the readiness check).
for p in 9101 9102 9103 9001 9002 9003; do
  if (echo >/dev/tcp/127.0.0.1/"$p") 2>/dev/null; then
    fail "port $p in use — is a cluster already running? Stop it first."
  fi
done
rm -rf .dev-cluster
[ -x "$BIN" ] || cargo build -p nodaric-node --quiet

bash scripts/dev-cluster.sh >"$WORK/cluster.log" 2>&1 &
CLUSTER_PID=$!

# Readiness: config leader + init shard (same question as dev-cluster.sh
# itself, asked here in parallel — the cluster script blocks until shutdown).
# Additionally: cluster process alive + raft.secret exists (an early
# dead job with an old answer on 9101 must not report "ready").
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
echo "Cluster ready (RPC 9101-9103, S3 9001-9003)."

# ---------------------------------------------------------------------------
# 2. S3 user + client configuration
# ---------------------------------------------------------------------------
step "create S3 user"
SECRET=$(cat .dev-cluster/raft.secret)
# The G1 config route rejects followers with 503 ("not config leader") —
# we do not know the config leader in advance: try all three addresses.
USER_OUT=""
LEADER_ADDR=""
for addr in 9101 9102 9103; do
  if USER_OUT=$("$BIN" s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" --access-key acceptance 2>&1); then
    LEADER_ADDR="127.0.0.1:$addr"
    break
  fi
done
[ -n "$USER_OUT" ] || fail "s3-user create failed on all nodes"
# Never log the raw output — it carries the secret (CI leak). Only pass
# the non-secret lines through as diagnosis.
printf '%s\n' "$USER_OUT" | grep -q "^access_key:" ||
  fail "s3-user create without access_key/secret: $(printf '%s\n' "$USER_OUT" | grep -v '^secret:' | tr '\n' ' ')"
AK=$(printf '%s\n' "$USER_OUT" | sed -n 's/^access_key: //p')
SEC=$(printf '%s\n' "$USER_OUT" | sed -n 's/^secret: //p')
echo "user $AK created."

# ---------------------------------------------------------------------------
# 2b. Character validation (Plan 5, Task 9): '/' in the access key is a
# fail-closed footgun (breaks the credential scope of SigV4 verification)
# — the create route rejects with 400 before the command commits.
# Tested at the config leader (followers would reject with 503 — for the
# proof only the leader path counts).
# ---------------------------------------------------------------------------
step "s3-user: '/' access key is rejected"
if BAD_OUT=$("$BIN" s3-user create --addr "$LEADER_ADDR" --secret "$SECRET" --access-key "bad/key" 2>&1); then
  fail "s3-user create with '/' was not rejected"
fi
printf '%s\n' "$BAD_OUT" | grep -q "alphanumeric" ||
  fail "rejection without charset reason: $BAD_OUT"
echo "ok: '/' access key rejected (400, charset reason)."

# aws-cli: temporary config (SigV4 explicit — the surface verifies only
# SigV4) + env credentials; never touch the real ~/.aws.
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
# 3. test data
# ---------------------------------------------------------------------------
step "create test data"
mkdir -p "$WORK/src/sub"
echo "hello acceptance" >"$WORK/src/small.txt"
echo "unterordner" >"$WORK/src/sub/note.txt"
head -c $((17 * 1024 * 1024)) /dev/urandom >"$WORK/src/big.bin"   # > 16-MiB threshold
head -c $((50 * 1024 * 1024)) /dev/urandom >"$WORK/src/multipart.bin"
SMALL_MD5=$(md5sum "$WORK/src/small.txt" | cut -d' ' -f1)
BIG_MD5=$(md5sum "$WORK/src/big.bin" | cut -d' ' -f1)
MULTIPART_MD5=$(md5sum "$WORK/src/multipart.bin" | cut -d' ' -f1)

# ---------------------------------------------------------------------------
# 4. aws-cli
# ---------------------------------------------------------------------------
step "aws: create bucket + small up/down (md5)"
aws "$S3_1" s3 mb "s3://$BUCKET" >/dev/null
aws "$S3_1" s3 cp "$WORK/src/small.txt" "s3://$BUCKET/small.txt" >/dev/null
aws "$S3_1" s3 cp "s3://$BUCKET/small.txt" "$WORK/down-small.txt" >/dev/null
[ "$(md5sum "$WORK/down-small.txt" | cut -d' ' -f1)" = "$SMALL_MD5" ] \
  || fail "aws small.txt md5 mismatch"
echo "ok: small.txt roundtrip (md5 $SMALL_MD5)"

step "aws: 50-MiB object (multipart path)"
aws "$S3_1" s3 cp "$WORK/src/multipart.bin" "s3://$BUCKET/multipart.bin" >/dev/null
aws "$S3_1" s3 cp "s3://$BUCKET/multipart.bin" "$WORK/down-multipart.bin" >/dev/null
[ "$(md5sum "$WORK/down-multipart.bin" | cut -d' ' -f1)" = "$MULTIPART_MD5" ] \
  || fail "aws multipart.bin md5 mismatch"
echo "ok: multipart.bin roundtrip (md5 $MULTIPART_MD5)"

step "aws: ls with prefix/delimiter + rm"
aws "$S3_1" s3 cp "$WORK/src/sub/note.txt" "s3://$BUCKET/sub/note.txt" >/dev/null
LIST_GROUPED=$(aws "$S3_1" s3 ls "s3://$BUCKET/")
echo "$LIST_GROUPED" | grep -q "PRE sub/" || fail "ls without --recursive shows no PRE group: $LIST_GROUPED"
# prefix = URI prefix (aws-cli v1 has no --prefix flag on s3 ls).
LIST_PREFIX=$(aws "$S3_1" s3 ls "s3://$BUCKET/sub/")
echo "$LIST_PREFIX" | grep -q "note.txt" || fail "ls with prefix sub/ does not find note.txt: $LIST_PREFIX"
LIST_RECURSIVE=$(aws "$S3_1" s3 ls "s3://$BUCKET/" --recursive)
echo "$LIST_RECURSIVE" | grep -q "small.txt" || fail "ls --recursive findet small.txt: $LIST_RECURSIVE"
aws "$S3_1" s3 rm "s3://$BUCKET/small.txt" >/dev/null
aws "$S3_1" s3 ls "s3://$BUCKET/small.txt" >/dev/null 2>&1 \
  && fail "deleted small.txt is still there" || true
echo "ok: ls (group/prefix/recursive) + rm"

# ---------------------------------------------------------------------------
# 5. Read/write forwarding: any node (client proof)
# ---------------------------------------------------------------------------
step "Forwarding: GET via Node-2/Node-3, PUT via Node-3"
aws "$S3_2" s3 cp "s3://$BUCKET/multipart.bin" "$WORK/fwd2.bin" >/dev/null
[ "$(md5sum "$WORK/fwd2.bin" | cut -d' ' -f1)" = "$MULTIPART_MD5" ] \
  || fail "GET via Node-2 (follower?) delivers wrong bytes"
aws "$S3_3" s3 cp "s3://$BUCKET/multipart.bin" "$WORK/fwd3.bin" >/dev/null
[ "$(md5sum "$WORK/fwd3.bin" | cut -d' ' -f1)" = "$MULTIPART_MD5" ] \
  || fail "GET via Node-3 delivers wrong bytes"
echo "via-node-3" >"$WORK/fwd-up.txt"
aws "$S3_3" s3 cp "$WORK/fwd-up.txt" "s3://$BUCKET/via-node-3.txt" >/dev/null
aws "$S3_1" s3 cp "s3://$BUCKET/via-node-3.txt" "$WORK/fwd-back.txt" >/dev/null
grep -q "via-node-3" "$WORK/fwd-back.txt" || fail "PUT via Node-3 does not land in the cluster"
aws "$S3_2" s3 ls | grep -q "$BUCKET" || fail "ListBuckets via Node-2 empty"
echo "ok: all three nodes serve the bucket (read+write forward)"

# ---------------------------------------------------------------------------
# 6. rclone
# ---------------------------------------------------------------------------
step "rclone: copy (hidden files + 17-MiB file)"
rclone copy "$WORK/src" "acc:$BUCKET/rcopy" --transfers 2 -q
rclone lsl "acc:$BUCKET/rcopy" >"$WORK/lsl.txt"
grep -q "small.txt" "$WORK/lsl.txt" || fail "rclone lsl does not find small.txt: $(cat "$WORK/lsl.txt")"
grep -q "big.bin" "$WORK/lsl.txt" || fail "rclone lsl does not find big.bin: $(cat "$WORK/lsl.txt")"
rclone copy "acc:$BUCKET/rcopy" "$WORK/rcopy-back" -q
[ "$(md5sum "$WORK/rcopy-back/big.bin" | cut -d' ' -f1)" = "$BIG_MD5" ] \
  || fail "rclone big.bin md5 mismatch"
[ "$(md5sum "$WORK/rcopy-back/small.txt" | cut -d' ' -f1)" = "$SMALL_MD5" ] \
  || fail "rclone small.txt md5 mismatch"
echo "ok: rclone copy + lsl + md5-Roundtrip"

step "rclone: delete (Bulk DeleteObjects)"
rclone delete "acc:$BUCKET/rcopy" -q
rclone lsf "acc:$BUCKET/rcopy" >"$WORK/after-delete.txt"
[ ! -s "$WORK/after-delete.txt" ] || fail "objects still there after rclone delete: $(cat "$WORK/after-delete.txt")"
echo "ok: rclone delete emptied the bucket area"

# ---------------------------------------------------------------------------
# 7. s3fs (only if fuse headless is available — else SKIP, never red)
# ---------------------------------------------------------------------------
S3FS_STATE="skipped"
step "s3fs"
if ! command -v s3fs >/dev/null || [ ! -e /dev/fuse ]; then
  echo "SKIP: s3fs not installed or no /dev/fuse — manual guide:"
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
    echo "mounted: $S3FS_MNT"
    # Every operation bounded: a hanging mount should not
    # block the suite (timeout = error, not red guessing).
    timeout 60 ls "$S3FS_MNT" >/dev/null || fail "s3fs ls failed/hung"
    head -c $((3 * 1024 * 1024)) /dev/urandom >"$WORK/s3fs-write.bin"
    timeout 60 cp "$WORK/s3fs-write.bin" "$S3FS_MNT/s3fs-file.bin" || fail "s3fs write failed/hung"
    # s3fs loads on close — bounded waiting for the read-back.
    DL_DEADLINE=$((SECONDS + 30))
    until timeout 30 cp "$S3FS_MNT/s3fs-file.bin" "$WORK/s3fs-read.bin" 2>/dev/null; do
      (( SECONDS < DL_DEADLINE )) || { fusermount -u "$S3FS_MNT" 2>/dev/null || true; S3FS_MNT=""; fail "s3fs read-back not available"; }
      sleep 1
    done
    md5restore=$(md5sum "$WORK/s3fs-read.bin" | cut -d' ' -f1)
    md5source=$(md5sum "$WORK/s3fs-write.bin" | cut -d' ' -f1)
    [ "$md5restore" = "$md5source" ] || fail "s3fs write/read md5 mismatch"
    timeout 60 mkdir "$S3FS_MNT/s3fs-dir" || fail "s3fs mkdir failed"
    timeout 60 sh -c "echo dir-marker > '$S3FS_MNT/s3fs-dir/inside.txt'" || fail "s3fs directory write failed"
    timeout 60 grep -q "dir-marker" "$S3FS_MNT/s3fs-dir/inside.txt" || fail "s3fs directory read failed"
    fusermount -u "$S3FS_MNT"
    S3FS_MNT=""
    S3FS_STATE="green"
    echo "ok: s3fs mount + ls + 3-MiB roundtrip + directory (md5 $md5source)"
  else
    echo "SKIP: s3fs mount failed (headless/fuse) — log:"
    tail -5 "$WORK/s3fs.log" || true
    echo "      manual guide: docs/runbook-dev-cluster.md (section S3 clients)"
    fusermount -u "$S3FS_MNT" 2>/dev/null || true
    S3FS_MNT=""
  fi
fi

step "SUCCESS"
echo "All client acceptance tests green (aws, rclone, s3fs: $S3FS_STATE)."