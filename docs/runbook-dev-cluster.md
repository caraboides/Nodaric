# Runbook: Nodaric Dev Cluster

Operations guide for the local 3-node cluster from `scripts/dev-cluster.sh`
(metadata plane from Plan 2, object/S3/rebuild layer from Plan 3).
Procedure before prose; all paths are measured green with the crash-matrix tests
(`crates/nodaric-node/tests/meta_crash.rs`).

## Quickstart

```bash
./scripts/dev-cluster.sh          # start; state lives in .dev-cluster/ and is kept
./scripts/dev-cluster.sh --reset  # delete state and start fresh
```

The script drives the sequence itself. Note on the commands in this
runbook: `nodaric ...` stands for the build artifact
`target/debug/nodaric-node ...` (built with `cargo build -p nodaric-node`).

1. **Cluster key:** `nodaric cluster keygen --out .dev-cluster/cluster.key`
   (idempotent — an existing seed is not overwritten).
2. **Raft secret (G1):** lives in `.dev-cluster/raft.secret`, generated from
   `/dev/urandom` at first start and reused at all later starts.
   It MUST be identical on all nodes (header comparison of the
   `/raft/*` routes); without a secret in the config directory the script holds
   one, so restarts use the same trail.
3. **Identities and tokens:** per node `identity.key` (persistent in the
   node folder, hence stable node IDs) plus `nodaric token create
   --ttl 2592000`. The script collects the node IDs with `nodaric cluster
   node-id` BEFORE the start, because the `[raft]` members list needs all three
   (the runtime would otherwise fail fast).
4. **Start:** nodes on RPC `127.0.0.1:9101..9103`, UI
   `http://127.0.0.1:8091..8093`. Readiness: config leader elected and
   init shard committed (`writable == true`, `shards >= 1` on node-1,
   deadline 90 s; on timeout the last log lines of all nodes are dumped).
5. **Output:** meta-API line `http://127.0.0.1:9101/v1/meta/list?prefix=`,
   S3-API line `http://127.0.0.1:9001/` (SigV4; ports 9001..9003), and
   web-UI line.

### The `[raft]` section in `node.toml`

```toml
[raft]
secret = "<64 hex chars>"             # required, identical on all nodes
members = ["<id1>:127.0.0.1:9101", ...] # all three members (node-ID:RPC)
meta_split_size_bytes = 67108864        # auto-split size threshold (default 64 MiB)
meta_split_writes_per_s = 500           # auto-split write rate (default)
```

Only the node that currently is config leader reads the two `meta_split_*`
fields (Task 16) — they must be IDENTICAL on all three nodes, otherwise the
planner configuration changes with leadership.

### The `[data]` section in `node.toml` (Plan 3, Task 18)

Fine-tuning of the data plane. All fields are optional — if the section
or a field is missing, the runtime constant applies. Order: **config value >
constant > test seam** (tests fill the deps structures directly and bypass
both). Set values IDENTICAL on all three nodes: chunk GC and the rebuild
coordinator read their local configuration.

```toml
[data]
orphan_grace_s = 3600        # grace for orphaned chunks (seconds)
upload_sweep_age_s = 86400   # deadline until session expiry (seconds)
rebuild_max_mib_per_s = 200  # rebuild bandwidth cap (MiB/s per job)
rebuild_max_parallel = 2     # parallel rebuild jobs
rebuild_interval_s = 10      # rebuild detection/worker tick (seconds)
```

| Field | Default | Effect |
| --- | --- | --- |
| `orphan_grace_s` | 3600 | Chunks younger than the grace are never collected (protection against in-flight writes). The chunk GC runs every 10 s on the config leader. |
| `upload_sweep_age_s` | 86400 | Abandoned multipart sessions expire after this deadline; their part chunks are collected by the chunk GC. |
| `rebuild_max_mib_per_s` | 200 | Pacing cap of the rebuild read stream (per job). The foreground pipelines (put/get) are never throttled — priority writes > reads > rebuild. |
| `rebuild_max_parallel` | 2 | The scheduler never issues more jobs than this number. |
| `rebuild_interval_s` | 10 | Tick of detection + worker pass on the config leader (default = planner tick). |

All thresholds must be strictly > 0 — a `0` value is rejected by the node at
start (parse error, like the `[raft]` split thresholds). NOT
configurable (constants in `nodaric-data::rebuild`): retry backoff
(`base × 2^(attempt−1)`, saturates at `2^20`: first retry 10 s after the
first failure, doubling per further failure) and maximum attempts
(3).

### Serve the meta API directly (AC6)

```bash
nodaric meta put   --addr 127.0.0.1:9101 --bucket demo --path a/b --data-file ./x.bin
nodaric meta get   --addr 127.0.0.1:9101 --bucket demo --path a/b
nodaric meta list  --addr 127.0.0.1:9101 --bucket demo [--prefix p/] [--delimiter] [--start-after CURSOR]
nodaric meta delete --addr 127.0.0.1:9101 --bucket demo --path a/b
```

Caveat (LAN trust): this RPC-port API shares the keyspace of the object register —
manipulation of meta rows (e.g. register clobber) can create GC-relevant
states (chunks become orphan candidates). Code-level separation
of meta API and object register is a Plan-4 candidate.

## Start/stop a node (workaround, because no `stop-node` subcommand exists)

The watch loop of `dev-cluster.sh` hangs on the PID of node-1: killing
node-1 brings down the whole cluster (the trap cleans up all children). To end
a single node precisely:

```bash
pkill -f "nodaric-node node --config .dev-cluster/node-2/node.toml"   # node-2 only
pkill -f "nodaric-node node --config .dev-cluster/"                   # all three (cluster stop)
```

Node restart after kill: start the same `node.toml` again —
`nodaric-node node --config .dev-cluster/node-2/node.toml &`. Identity,
raft log, and `meta.redb` live in the node's folder; the rejoin runs
over gossip and the static members list. For crash tests of single
nodes the pattern of the e2e process suites
(`crates/nodaric-node/tests/support/process_cluster.rs`) is the safe way —
the dev-cluster loop is not built for that (ledger T17 note 1).

## Logs

- Dev cluster: `.dev-cluster/logs/node-<i>.log` (deleted on `--reset`).
- Crash-matrix tests: `/tmp/opencode/nodaric-crash/<tag>-<pid>/node-<i>.log`
  — these logs deliberately live OUTSIDE the test's temp directory,
  so a later assert case does not dispose of the boot trail together with the
  TempDir.

## Reset

```bash
./scripts/dev-cluster-reset.sh   # deletes .dev-cluster/ completely (stop the cluster first!)
```

Attention: afterwards the cluster key, raft secret, identities, and all
raft logs are gone — the next start is a virgin cluster. A running
cluster with the same files restarts loss-free instead (AC5).

## Replace crash window (i): all writes 503 after change_membership

Symptom: a replace was started, the driver died (or crashed) AFTER
`change_membership` but BEFORE `UpdateShardReplicas` was committed. The
group then has the new membership, but the committed map still names
the old set — the all-applied ack polls the removed node and can never be
confirmed. Consequence: **every write on the shard answers 503**,
reads keep running. There is no automatic reconcile loop in Plan 2
(deliberate — a map-write route without leader consensus would be a crack in
the config authority; source: `crates/nodaric-meta/src/replace.rs`, module doc
«Crash window (i)»).

**Recovery = run the replace again. The driver is idempotent:**

```bash
nodaric replace --addr <config-leader>:9101 --group <gid> \
  --old <old-node> --new <new-node> --secret "$(cat .dev-cluster/raft.secret)"
```

Rationale (replace.rs): the repeated `add_learner` on an existing
voter is a well-formed re-add without role change; the repeated
`change_membership` on the same target set commits an unchanged
membership entry; only afterwards does `UpdateShardReplicas` take effect and the
ack loop stops asking the dead one. Check: `GET /v1/status` (shards field),
`GET /raft/{group}/owns?key_b64=…` (authoritative_owner = map truth), and
a test put that must turn 200.

## Bootstrap node down: group stays uninitialized, writes 503

Symptom: a shard does not accept writes — every write on this shard
answers 503, reads keep running, and the group never gets elected.
Cause (T11-M1, ops trap): the bootstrap rule from spec §4 carries over to
shards — only the node with the lowest replica ID founds the
group. If exactly this deepest replica node is down before the group
was initialized, it stays uninitialized; the remaining replicas wait
deliberately (a double bootstrap would disrupt the group).

**Recovery: bring the node back up** -> bootstrap happens with the next
watcher tick. **If the founder is gone for good, feed in a replacement** (the same
idempotent driver as in the replace window above):

```bash
nodaric replace --addr <config-leader>:9101 --group <gid> \
  --old <deepest-replica> --new <replacement> --secret "$(cat .dev-cluster/raft.secret)"
```

Affects only groups that are not yet initialized: an once-initialized
group survives leader loss via election and member loss via
replace — except for this case.

## Gate / stuck quiesce

A split quiescies the mother group. The gate is RAM state
(NOT persisted) and has a **TTL of 10 s** (`GATE_TTL` in
`crates/nodaric-meta/src/sm.rs`, Task-14 ruling): a process crash in
the split window reopens the mother automatically at restart (gate gone),
a forgotten gate on living nodes releases itself after the deadline.
Data continuity is proven by the crash matrix (test (b) below).

Manual levers (G1 header `x-nodar-raft: <secret>`):

```bash
# Set/open state/watermark per replica and gate:
curl -s -X POST -H "x-nodar-raft: $(cat .dev-cluster/raft.secret)" \
  -d '{"gated": false}' http://127.0.0.1:9101/raft/meta-<gid>/quiesce
# Applied pointer:
curl -s -H "x-nodar-raft: $(cat .dev-cluster/raft.secret)" \
  http://127.0.0.1:9101/raft/meta-<gid>/applied
```

A stuck gate (driver dead, TTL not yet expired) is cleared
with `{"gated": false}` on EVERY replica of the group — the route acts per
node. The normal case is the TTL; the route is the
safety anchor for operators.

## Orphan GC: what is collected — and what is not

The group GC (Task 15, `crates/nodaric-meta/src/group_gc.rs`) runs on the
planner tick and additionally on demand:

```bash
curl -s -X POST -H "x-nodar-raft: $(cat .dev-cluster/raft.secret)" \
  http://127.0.0.1:9101/v1/config/gc
```

It collects (grace 60 s against drivers in flight, `ORPHAN_GRACE`):

1. **Mother residue rows** after a split (right-key rows of the mother) —
   only meta rows, never object-level data (ledger rule A: object GC
   hangs on the LIVE-MAP owner shard).
2. **Orphaned right groups** (instances + rows) that the committed map
   does not name.
3. **Stuck split learners** after grace (note the voter guard: a
   learner must have stayed un-promoted across >= 2 epochs).

NOT collected (deliberately parked, Plan 3): **residual class 4** — rows
of REMOVED nodes on LIVING groups (e.g. after member replace: the dead
node keeps hosting its log/SM traces while the group runs without it).
The map names the group, so the scan is blind — harmless,
but physically present. Expectation in operation: a returning node
cleans its own traces only when the map does not name the group AT ALL
anymore. The rows of this class stay parked; the CHUNK copies of the same class
(leftovers on retired nodes) are collected since Plan 5 Task 4 by the chunk GC
— see «Stale chunks» in the rebuild section below.

## Crash matrix: what is proven on real processes

`crates/nodaric-node/tests/meta_crash.rs` (three real
`nodaric-node` processes per scenario, SIGKILL, restart on the same files;
port blocks 19801+/19811+/19821+, sequenced via a test mutex;
total run ~3 min debug):

| Test | Scenario | Proof |
| --- | --- | --- |
| `kill_9_during_writes_recovers_no_loss` | 500-put flight, SIGKILL of a random node mid-flight + second kill mid restart cycle | All acknowledged values readable on all nodes with exactly the same version/etag; no phantom values (keyspace tour against the manifest); version uniqueness; the 503 window DURING the failure expected and asserted (design.md 126–128: reads continue, writes 503, no under-replicated ack); rejoin restores full writability |
| `kill_during_split` | split prepare, SIGKILL of the mother leader between prepare and commit, restart, commit; additionally kill of a non-leader mid-ship + GC passes | Binary map state: unchanged OR fully split (both children served) — «no middle ground» via `owns`/authoritative map and serving probes; mother gate valid (open or TTL-released), writes flow; all pre-kill values readable |
| `leader_transfer_stability` | 100 puts over ~60 s with leadership change every ~6 s (`/raft/{group}/transfer-leader`, 10 effective flips measured) | No double version (response index set = 100 unique), no rollback (phase probes on all three nodes, a once-seen version never smaller), response↔SM congruent; retry idempotency after 503 documented (new index legal, etag stays) |

Not directly e2e'd (ledger): the letter case «TTL expiry EXACTLY mid
commit-RPC» (the matrix crosses the TTL window realistically in the kill cycle,
the witness re-prepare path is proven unit/in-process in Task 14);
snapshot-install-mid-crash on the right group is covered via the ship variant,
a kill between `split-start` and the last verify step hits statistically,
not deterministically.

## Manage S3 users (`s3-user`)

S3 authentication is SigV4 with local users (no IAM —
documented non-goal). Users live in the config SM (replicated).
All three subcommands run against the G1 config route, which rejects followers with
503 («not config leader») — try all three RPC addresses until one
works (exactly how `scripts/tests/s3_clients.sh` does it):

```bash
SECRET="$(cat .dev-cluster/raft.secret)"

# Create (without --access-key the server generates the access key):
for addr in 9101 9102 9103; do
  nodaric s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" && break
done
# Output: access_key: ... / secret: ... — the secret appears ONLY here.

# List (secrets masked):
for addr in 9101 9102 9103; do
  nodaric s3-user list --addr "127.0.0.1:$addr" --secret "$SECRET" && break
done

# Delete:
for addr in 9101 9102 9103; do
  nodaric s3-user delete --addr "127.0.0.1:$addr" --secret "$SECRET" \
    --access-key <ak> && break
done
```

Secret handling:

- The secret is printed **once** at creation and can no longer be retrieved
  later (`list` shows only the mask). Lost
  secret: delete the user and create a new one.
- Users and secrets live in plaintext in the config SM — the same
  trust domain as the raft secret (LAN trust, no TLS:
  operator decision).
- Never write secrets into the repo or status outputs; in the dev cluster
  they live only in the shell output of the creation step.

## S3 clients: aws-cli / rclone / s3fs (Plan 3, Task 13)

The acceptance suite `scripts/tests/s3_clients.sh` boots a fresh
dev cluster, creates an S3 user via the CLI, and runs real
clients against the S3 ports 9001-9003 (aws: small + 50-MiB multipart +
ls/rm, rclone: copy/lsl/bulk-delete, s3fs: mount + roundtrip — over all
three nodes, read/write forwarding included). Runtime < ~3 min; the
script is the operations proof — on wire changes run it long here first.

### aws-cli (v1)

```bash
export AWS_ACCESS_KEY_ID=<ak> AWS_SECRET_ACCESS_KEY=<secret>
export AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
# SigV4 explicit (the surface verifies SigV4 only):
printf '[default]\nregion = us-east-1\nsignature_version = s3v4\n' > aws.config
export AWS_CONFIG_FILE=aws.config
aws --endpoint-url http://127.0.0.1:9001 s3 mb s3://bucket
aws --endpoint-url http://127.0.0.1:9001 s3 cp file.txt s3://bucket/file.txt
```

Path style is automatic for IP endpoints (botocore). `s3 ls` uses
ListObjectsV2 with delimiter; `--prefix` does not exist on `s3 ls` — the
prefix belongs in the URI (`s3://bucket/sub/`).

### rclone

```ini
; rclone.conf
[acc]
type = s3
provider = Other
access_key_id = <ak>
secret_access_key = <secret>
endpoint = http://127.0.0.1:9001
force_path_style = true
region = us-east-1
```

```bash
rclone --config rclone.conf copy ./dir acc:bucket/prefix
rclone --config rclone.conf lsl acc:bucket/prefix
rclone --config rclone.conf delete acc:bucket/prefix   # bulk DeleteObjects
```

rclone lists with ListObjects **V1** by default (`marker`/`prefix`/
`delimiter`) — the surface serves both list forms (V1 since Task 13).

### s3fs (FUSE only — headless/CI: SKIP is ok)

Manual guide (the script mounts, ls's, writes 3 MiB, and reads it back
as soon as `/dev/fuse` + `s3fs` + `fusermount` exist):

```bash
printf '%s:%s\n' <ak> <secret> > passwd-s3fs && chmod 600 passwd-s3fs
mkdir -p /mnt/nodaric
s3fs <bucket> /mnt/nodaric \
  -o url=http://127.0.0.1:9001 \
  -o use_path_request_style \
  -o sigv4 \
  -o passwd_file=passwd-s3fs \
  -o endpoint=us-east-1 \
  -o listobjectsv2
ls /mnt/nodaric                      # bucket content (V2 list)
dd if=/dev/urandom of=/tmp/x bs=1M count=3
cp /tmp/x /mnt/nodaric/x.bin         # PUT on close
cat /mnt/nodaric/x.bin | md5sum      # == md5sum /tmp/x
mkdir /mnt/nodaric/sub               # directory marker ("sub/", 0 bytes)
fusermount -u /mnt/nodaric
```

Expected behaviour: mount takes 1-2 s (CheckBucket list); `ls` shows
objects + directories; `cp` uploads on close (check the roundtrip only after
close). Without `-o listobjectsv2` s3fs lists with V1 — both work.

### Wire contract the clients see (Task-13 fixes)

- **Root mount**: `GET /` = ListBuckets, `/{bucket}`, `/{bucket}/`
  (trailing slash — s3fs CheckBucket), `/{bucket}/{*key}`; the old
  `/v1/s3` prefix stays in parallel. SigV4 is verified against the REAL wire
  path.
- **Query canonicalization** (SigV4): decode + re-encode per component —
  serves botocore (encoded wire query) AND s3fs (raw wire query, encoded
  signature, e.g. `delimiter=/` vs `delimiter=%2F`).
- **aws-chunked**: decoded at the body stream (chunk framing + trailers);
  `chunk-signature` values and trailer checksums are NOT verified
  (integrity comes from BLAKE3/manifest — Task-8 rule). The former
  501 guard is gone.
- **Read/write forwarding**: every node service — GET/HEAD on a
  meta follower forwards the register row to the meta-shard leader (G1);
  multipart part adds run atomically on the leader (parallel parts, as
  aws-cli/s3transfer send them, lose no updates).
- **ListMultipartUploads**: stays 501 — no target client needed it
  (aws/rclone complete from their own part list; documented choice).
- **CompleteMultipartUpload**: demands the exact part set of the session
  (stricter than S3 — correct behaviour for aws/rclone, documented).
- **Directory marker** (`dir/`, 0 bytes): full objects (PUT/HEAD/
  GET); with delimiter the merge engine folds them into the common-prefix
  group (clients see the directory).
- **CopyObject**: `?versionId=` is dropped on the RAW header (before
  percent-decoding); versioning is not a Plan-3 topic.
- **Multi-range**: served as the whole content (200) (documented
  shortcut since Task 11; none of the target senders needs multi-range).

## restic as backup client (Plan 5, Task 1)

The acceptance suite `scripts/tests/restic_e2e.sh` drives real restic (apt
0.18.1) against a freshly booted dev cluster: home tree (50,000 files)
+ 300-MiB dump, backup/restore with byte comparison (sha256 lists),
`restic check`, and the parallel-lock attempt (review focus 1). The script
is the operations proof — on S3-surface changes run it long here in addition
to `s3_clients.sh`.

### Repo setup (manual)

```bash
# Boot cluster (quickstart), then bucket + user:
nodaric bucket create --addr 127.0.0.1:9101 \
  --secret "$(cat .dev-cluster/raft.secret)" --name restic
nodaric s3-user create --addr 127.0.0.1:9101 \
  --secret "$(cat .dev-cluster/raft.secret)" --access-key restic

export RESTIC_REPOSITORY="s3:http://127.0.0.1:9001/restic/"
export RESTIC_PASSWORD=<test-password>
export AWS_ACCESS_KEY_ID=<ak> AWS_SECRET_ACCESS_KEY=<secret>
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true

restic init
restic backup /path/to/data
restic snapshots
restic restore <snapshot-id> --target /tmp/restore
restic check
```

Plain HTTP runs without any TLS flag (the project is core-HTTP everywhere;
restic/minio-go accept the `s3:http://` scheme unchanged). Path style
is automatic for IP endpoints (minio-go `BucketLookupAuto`). No client flag
is needed — documented workarounds: none
(Plan-3-Task-13 discipline).

### Fixtures for meaningful runs

restic packs + compresses (auto/zstd): compressible test data (zeros,
text, repeated digests) collapses into mini packs — the data path
then never really runs. Use high-entropy fixtures (`/dev/urandom`, seeded
PRNG) — the suite generates seeded fixtures (50,000 × 4-KiB home tree +
300-MiB dump + 512-MiB lock source), generation in seconds.

### Wire contract restic sees (Plan 5, Task 1)

- **aws-chunked, both forms**: the header form (`Content-Encoding:
  aws-chunked`, botocore) and the header-less streaming form (minio-go/
  restic: `x-amz-content-sha256: STREAMING-AWS4-HMAC-SHA256-PAYLOAD[-
  TRAILER]`, no content encoding on the wire — Go does not serialize its
  `TransferEncoding` field). Both are decoded at the body stream;
  `chunk-signature` values and trailers are NOT verified (Task-8
  rule — integrity from BLAKE3/manifest).
- **No multipart from restic**: restic packs into 16-MiB packs
  (`DefaultPackSize`), minio-go multiparts only above its 200-MiB
  `PartSize` → all restic objects are simple PutObjects. The
  multipart contract (md5-N ETag, 5-MiB minimum, session codec) stays anchored via
  `s3_clients.sh` (aws-cli 50-MiB multipart) + `s3_multipart_e2e`.
- **Lock semantics**: `restic backup` takes a non-exclusive (append)
  lock — parallel backups are restic intent (`openWithAppendLock`,
  exclusive=false). Exclusive commands (`check`, `forget`, `prune`,
  `repair`, …) are rejected while a lock exists («repository
  is already locked"); `restic unlock` removes stale locks. Lock
  objects live under `locks/<id>` and run the full PUT/GET/LIST/
  DELETE cycle.

### Known observations (no gaps)

- The restic lock check repeats on load failures
  (backend settle retry, `checkForOtherLocks`): a listed,
  momentarily unloadable lock can appear as `Load(<locks/…>) failed: …` in the
  log — restic's retry logic catches it; after the retry the list
  state counts.

## SigV4: skew window, replay boundary, and legacy keys (Plan 5, Task 9)

Since Plan 5 Task 9 the SigV4 surface has the operational boundaries below
(LAN trust stays: no TLS, no IAM — they are documented choices, no
bugs):

- **Skew window ±15 min:** `x-amz-date` outside the window relative to the
  server clock is rejected with 403 `RequestTimeTooSkewed` (the bound is
  INCLUSIVE: exactly ±15 min is still accepted). Malformed stamps fail
  earlier with 400 `Malformed`. The signature logic itself is
  unchanged — aws/rclone/s3fs sign with current time and run
  unchanged (anchor: `s3_clients.sh`).
- **NTP is now operationally relevant:** a node with clock drift > 15 min
  rejects ALL S3 requests with 403 `RequestTimeTooSkewed` — not individual
  ones. Ensure time sync on the cluster hosts (chrony/ntp); after a
  correction S3 clients keep running without countermeasures.
- **Legacy keys with `/` (not migrated):** an existing access key with
  `/` stays in the register but can NEVER authenticate —
  `parse_authorization` splits the credential scope at `/` and demands
  exactly 5 parts; such a key could not authenticate before either
  (fail-closed, as always). The delete path has no charset check:
  old `/` keys stay deletable. Rotation path:
  `nodaric s3-user delete` + `nodaric s3-user create` — newly created keys
  must be alphanumeric (`a-z A-Z 0-9`, enforced at the route and
  at config apply).
- **Replay protection (honest boundary):** within ±15 min an
  intercepted request is reusable — there is no nonce/replay cache.
  The skew window bounds the replay window to 15 min; it is NOT
  replay protection. That is the LAN-trust boundary (documented operator
  decision; revalidate before exposure outside the LAN).

## Data protection: EC(2,1) default (erasure coding)

Every bucket carries a data-protection mode. **New buckets default to
EC(2,1)** (`Erasure { k: 2, m: 1 }`): each fragment is split into 2 data +
1 parity shard (XOR single-parity) on 3 disjoint nodes — 1.5x storage overhead,
doubling usable capacity vs replication's 3x. **Replication is the explicit
opt-in**: creating a bucket with an explicit factor (>= 3) makes it
`Replication { factor }`. The mode is visible per bucket in the UI (Buckets
view, «Protection» column: `EC 2+1` or `Replication {factor}`). Writes are
all-confirm: all k+m shards fsync before the 200, so a write that answers 200
is readable afterwards (`design.md` §"Data protection per bucket",
`design-ec-hybrid.md`).

**Reading the «Erasure coding» card (Status view).** It reads two endpoints:
`/api/v1/rebuild` for health, `/api/v1/status` for the rest. Health:
`healthy` (all stripes intact), `repairing` (shards are rebuilding), or a red
risk state ("{n} stripes are degraded — one more node failure loses data").
Read tolerance: "EC(2,1): survives 1 node loss". Storage efficiency: "1.5x
storage — saves 50% vs 3 copies" plus the physical bytes on this node
(`chunk_bytes`).

**The m=1 cliff — the one boundary operators must know.** One parity shard
survives the loss of ONE node. A SECOND failure inside the degraded window
loses data when no disjoint rebuild target exists: on a 3-node cluster a dead
node leaves the two survivors both as sources, so there is no target until that
node returns with its data intact, or a further node joins. The rebuild surface
reports this as `degraded_ec_no_target` in `/api/v1/rebuild` (the card shows the
red risk state). What to do: wait for the dead node to return (its data is
intact) or add a 4th node — a disjoint target then always exists. See «Node
death: the window until the rebuild» below for the no-target detection and the
replace path.

## Node death: the window until the rebuild

Sequence (constants in `crates/nodaric-node/src/runtime.rs`, failure model in
`nodaric-membership::failure`):

1. **Ping** runs every 1 s against all peers (`GET /v1/status`).
2. First failure -> **Suspect**; if the failures persist 3 s, the
   peer becomes **Dead** (failure timeout 3 s). Dead nodes move into the
   dead-node cache and are rechecked every 10 s — a reachable
   node comes back to life automatically.
3. **Rebuild detection** runs every 10 s on the config leader and counts
   only **Dead** peers (Suspect is a single ping failure — too
   aggressive for a rebuild).
4. Enqueueing and the worker pass run on the same tick.

Result: from node death to job start typically **~5–20 s** (dead
detection ~3–4 s + detection tick up to 10 s). The UI polls at ~2 s and shows
the job directly afterwards.

**Boundary: manifest without carrier (data-loss class).** If the
manifest disappears on ALL surviving data nodes (all r owners dead), the
object is unreadable (503) and no rebuild job can be formed (no replica as
source — task-14-report §2): recovery only via backup/restore. The
read path has been drift-tolerant since fix wave B1 (manifest fetch content-
addressed from all data nodes); open remains solely this
«manifest gone everywhere» case.

**Boundary: 3 nodes, no disjoint rebuild target.** A bucket's data sits on
three nodes — EC(2,1) default (2 data + 1 parity shard) or replication r=3
(the explicit opt-in, three copies). If one node falls out, the remaining two
hold the data, but there is no fourth, disjoint target node to rebuild onto.
Detection then logs `entries without a disjoint target` (no_target) and
enqueues NOTHING: the data is only recoverable once that node returns (data
intact) or a further node joins. An EC stripe degraded with no target raises
the m=1-cliff alarm (`design.md` §"Data protection per bucket"). In the
3-node cluster the rebuild job appears via the **replace path** (section
«Replace crash window»): the replacement node is a candidate, but not an owner —
it becomes the target, and the worker fills it.

What admins must NOT do:

- **Never delete chunk files (`<data_dir>/chunks/`) manually:** the chunk GC
  owns deletion. Chunks are content-addressed; only its
  reference scan knows which chunks are still referenced (manifests over
  all groups, including in-flight writes behind the grace). Manual deletion
  destroys living data.
- Do not edit `rebuild-queue.json` by hand while the coordinator runs:
  the coordinator is the only writer and overwrites on the next
  save.
- Do not clean up stale chunks of returning/replaced nodes manually:
  the ownership evaluation of the chunk GC (Plan 5 Task 4, class 4) collects
  them automatically — see below.

### Ownership evaluation (class 4, Plan 5 Task 4): what the chunk GC collects

The chunk GC (`gc_chunks.rs`, config leader, planner tick) no longer
blindly keeps all copies of referenced chunks. A copy on a data node
drops (after grace + `?max_age_ms=` at the delete site) when the
safety rule is fulfilled:

1. the chunk is referenced by a living register/manifest
   (reference scan stays first priority — ledger H1; unreferenced chunks run
   on via the orphan path),
2. the node is not an owner of the entry (its address is not in the
   owner address set of the referencing manifest entries or
   part owners of living upload sessions),
3. at least one owner is a committed member AND carries the chunk
   in the same sweep pass (verified carrier: its inventory reported the hash
   — that proves the copy is not the last reachable one).

That way residues of replaced/removed nodes are collected once the
rebuild migration is complete: after the V2 commit no
living manifest names the old owner anymore, committed owners carry on — the
old-owner copy drops in a later tick. Running rebuilds are
covered by the grace (the worker's target copy is fresh) and by
the rule «owner until commit».

**Deliberately NOT collected (parked):**

- **Owner-less manifest copies** (parked, for two different
  reasons): a register's `manifest_hash` — the READ path loads it
  content-addressed over ALL data nodes, every copy is a living
  carrier, never the last one. A V2 chain's `prev` — the READ path never
  loads it (it loads only the current manifest); the `prev` park is a
  deliberate conservative decision (V2-chain invariant: a V2 commit
  must not destroy the predecessor manifest — it persists as a carrier),
  no READ-path fact. Prev chains accumulate thereby.
- **Copies on nodes the committed map no longer names:** the sweep
  contacts members only — a completely removed node is no
  sweep route. Its chunk files are decommissioning leftovers
  (ops route: taking a node out of the cluster and removing/deleting its data
  directory is the operator's business — the GC does not reach the node).
- **Class-4 row residues** (log/SM traces on retired nodes on
  living groups): group-GC parking lot, see above.

### Chunk GC frozen: the `gc_health` watch field (Plan 5, Task 5)

The chunk GC aborts every pass fail-closed when it cannot build the
reference set completely: either the register scan
of a shard group fails (no reachable leader — cause `register_scan`)
or a register's manifest lies on NO data node
(cause `manifest_missing` — the FREEZER: all carriers dead). An aborted
pass = zero deletions (fail-closed), the objects stay. Before Plan 5
Task 5 this was only a warning visible every 10 s in the leader log
(Plan-3-T7-M1); since then the sweep loop on the config leader counts the
aborts per cause class and shows the state in the status — field
`gc_health` (populated only on the config leader, otherwise null — same
pattern as `meta_stats`; RAM-only: node restart or leadership change
resets the counters):

| Field | Meaning |
| --- | --- |
| `state` | `healthy` or `frozen` — frozen = one cause class has stood for >= 3 consecutive aborts (at the 10-s tick: ~30 s persistent fault state). A single transient outlier (leadership change) does not escalate. |
| `consecutive_failures` | Consecutive aborted passes per cause since the last successful pass: `register_scan` or `manifest_missing`. A successful pass resets all counters. |
| `last_error` | Error string of the last abort (same text as in the log). Persists after recovery — the measure is `state` + counters. |
| `last_success_ms` | Epoch-ms of the last successful pass (null = none since start). |

**Watch duty instead of auto-alerting** (non-goal of the plan): check
`gc_health` on slow GC or poll `state` — there is no
automatic alarm.

**Note after leadership change:** the counters are RAM-only — a new
config leader starts at zero, so `state` reads briefly `healthy` directly
after the leadership change. A PERSISTENT freezer (e.g.
permanently lost carriers) freezes again on the new leader in ~30 s
(3 × 10-s tick). A `healthy` picture immediately after the leadership
change is therefore no all-clear: the state must stay `healthy` for ~30 s
before the cause counts as fixed.

**Operator action on `state: frozen`:**

1. Read `last_error`: `manifest_missing` names the hash of the missing
   manifest — the same data-loss symptom as «Boundary: manifest without
   carrier» above (the object is unreadable anyway; the GC cannot
   replace it, it only freezes).
2. `register_scan`: check the named group — a down/unreachable
   replica node without leader is the cause; bring the node
   back up, on permanent loss the replace path above.
3. `manifest_missing`, carrier temporarily away: bring the node
   back — if its disk still carries the manifest, the
   next sweep pass picks it up again and `state` falls back to
   `healthy`.
4. `manifest_missing`, carrier permanently lost: replace the affected
   member (`nodaric replace`, section above) if the membership
   must be repaired, and restore the object from backup —
   a lost manifest cannot be recreated by the GC.
5. After the fix: `state` must fall back to `healthy` and
   `consecutive_failures` clear (a successful pass resets).
   If it stays frozen: check the leader log (`chunk-gc: ...`).

## Admin UI: meaning of the rebuild ring

Open the UI: `http://127.0.0.1:8091` (node-1). The panel exists on the UI
port of all three nodes — on followers a pointer to the config leader stands
instead of the jobs. Tab **Rebuild**.

- **Ring:** the cluster nodes on a circle (sorted by node ID, clockwise
  from the top; label = first 8 hex characters of the node ID).
  Animated edges = active flows source -> target. Edges exist only for
  jobs in `queued`/`running`; endpoints outside the membership (e.g.
  an already replaced node) get no edge — the table shows the
  row anyway.
- **Job states:** `queued` (waiting, grey), `running` (running, green
  pulsing), `done` (finished, blue, fading out), `failed`
  (failed, red).
- **Flow table** below the ring: from -> to | object | MB/s |
  progress | ETA | status. Polling ~2 s, sequential (the next query
  starts only after the previous one).
- **History:** the last 20 `done`/`failed` jobs (newest first) with
  duration. The same job ID can reappear in the active list after a
  `failed` history entry (retry) — the history is not deleted.
- **Bandwidth cap:** `rebuild_max_mib_per_s` paces the copy stream per
  job; the MB/s column is the measured copy rate.
- **ETA:** `eta_s` = remaining bytes / current rate. Caveat: if the worker
  falls back to another source, the rate can dip briefly
  (bytes_done converges — ledger T15-M4), and the ETA jumps along. The ETA
  is an estimate, not a promise.
- **Retry behaviour:** a failed job is retried by the worker (first retry
  10 s after the first failure, doubling per further failure,
  saturating at 10 s × 2^20; max. 3 attempts). Detection does NOT enqueue it again while
  it exists in the queue (dedupe over all states) —
  retries are worker policy. After exhaustion the job stays `failed` +
  warn in the leader log; the error (`last_error`) sits there, the UI shows only
  state and attempts.
- **Operator action on an exhausted job:** fix the cause (target node
  reachable, space in the data_dir), then queue reset: stop the coordinating
  node, delete `data_dir/rebuild-queue.json`, restart. Detection
  re-derives all open migrations (the queue is re-derivable; dedupe
  blocks only existing entries). Side effect: the telemetry history
  starts empty.

## Admin UI: login, tokens, and write surface (Plan 4)

Since Plan 4 the web UI is a write surface behind an admin login
(spec: `docs/design-plan4-admin-ui.md`; see `docs/design.md` §Operations surface). The
public status area (status/rebuild endpoints) stays readable
without login — only the `/v1/ui/*` routes are write-side behind the login.

### Login and admin tokens

Admin tokens live cluster-wide in the config SM (replicated, only the hash —
the plaintext exists nowhere server-side). They are managed via CLI
over the G1 route; like `s3-user` try all three RPC addresses until
one works (followers answer 503 «not config leader»):

```bash
SECRET="$(cat .dev-cluster/raft.secret)"
for addr in 9101 9102 9103; do
  nodaric admin-token create --addr "127.0.0.1:$addr" --secret "$SECRET" && break
done
# Output: id: <16-hex>  token: <64-hex> — the token appears ONLY here, once.
```

- `nodaric admin-token list` shows only fingerprints (first 8 hex of the hash),
  never plaintext. `nodaric admin-token revoke --addr ... --secret ... --id <id>`
  revokes a token (404 if the id is missing or already revoked).
- Lost token: revoke + create anew — the plaintext token cannot be
  retrieved (like the `s3-user` secret).
- Open the UI: `http://127.0.0.1:8091` (node-1; the write routes exist on
  the UI port of all three nodes). Tab **Buckets**, enter the token in the
  login field. The login (`POST /v1/ui/login`) sets the session cookie
  `nodaric_ui_session` (HttpOnly, SameSite=Strict, Path=/).

### Session semantics

- **TTL 12 h** with sliding refresh — every authenticated request reloads
  the session; browser session cookie without Max-Age.
- **Revocation kills running sessions at once** (operator decision): the
  middleware checks the token status on EVERY request against the current
  config SM. After `admin-token revoke` the old session delivers 401 from
  the next request on — not only after TTL expiry.
- **Rate limit:** 10 failed attempts per IP in 60 s → 429 `rate_limited` for 60 s
  (RAM counters; after 60 s a fresh attempt again).
- **CSRF:** all non-GET/HEAD routes under `/v1/ui/*` demand the header
  `X-Nodar-UI: 1` (otherwise 400 `csrf_guard`). The UI sets the header centrally in
  the fetch helper — never rebuild it by hand; external scripts that write
  to `/v1/ui/*` must send it themselves.

### Page overview

- **Login gate:** on 401 the app flips to the login panel. Status and
  rebuild tabs stay visible without a session (their endpoints need no
  auth); the gate comes reactively when a UI route returns 401.
- **Buckets:** list with name, data protection (EC or replication badge), and
  owner. Actions: create (name + optional factor — empty creates the EC(2,1)
  default), patch factor/owner, delete — empty immediately (confirm), not empty
  recursively: the confirmation dialog first shows the dry-run key count,
  then a delete job runs with polling (`deleted_keys`/`total_keys`, bar
  clamped, raw numbers honest); cancel between the batches is possible
  (state `cancelled`, rest stays).
- **FileBrowser** (per bucket, via the «Browser» button in the bucket row):
  folder/object listing with breadcrumbs and «Load more» (cursor pagination),
  upload with progress bar (XHR stream), download (blob), delete file
  (confirm, idempotent), create folder (directory marker via `?folder=1`),
  delete folder recursively (dry-run count → confirm → job polling like the
  bucket; including the keys under the prefix and the marker itself).

### Limits (documented choice, no bugs)

- **No content editing** in the browser (confirmed operator limit) and no
  renaming of files/folders (copy+delete stays an API matter).
- **Delete jobs are ephemeral:** RAM registry without persistence — after a
  node restart `GET /v1/ui/deletes/{id}` delivers 404. A node restart
  during a job aborts it; the actual state is lost.
- **LAN trust:** no TLS; the token stands in plaintext only in the one-time
  CLI output (same trust domain as `s3-user` secrets and the
  raft secret — operator decision). Before non-LAN exposure the
  backlog maintenance point LAN-trust revalidation applies.
- **Count deviation:** dry-run count and job `total_keys` can diverge by one
  row under apply lag — the UI shows both numbers honestly.

### Environment note dev cluster

Port 8091 was once blocked by the ntfy container; the container was
deactivated (operator decision). If ever needed:
`docker start odysseus-ntfy-1` restarts it — then it blocks 8091
and the dev-cluster UI port must give way (stop the container or pick a
different UI port).

### Manual admin-UI smoke (browser against the dev cluster)

Prerequisite: dev cluster running (`./scripts/dev-cluster.sh`, until «Cluster
is running»), `ui/dist` built (`cd ui && npm install && npm run build`), port
8091 free (environment note above). The expectation per step follows it.

1. **Create token:** run the `admin-token create` loop above —
   expectation: output with `id:` and `token:` (once; note the token down safely).
2. **Login:** open `http://127.0.0.1:8091`, tab Buckets, enter token —
   expectation: login succeeds, bucket list visible (empty initially).
   Counter-check: wrong token → error message; 10× wrong → locked out; the 11th
   attempt → 429 (60 s lock).
3. **Create bucket:** name `ui-smoke`, leave the factor field empty —
   expectation: row appears with owner `admin` and protection `EC 2+1` (empty =
   EC default); the same name again → error `already_exists` in the dialog.
4. **Upload file:** open «Browser», pick a small file (e.g.
   `/tmp/smoke.txt`) — expectation: progress bar runs to
   100 %, then the listing shows the file with size/timestamp.
5. **Check browser listing:** the file is visible (entry, not
   folder); for large folder contents «Load more» appears and appends
   the next page.
6. **Download:** click download of the file — expectation: browser
   saves it; `md5sum` of the downloaded file == `md5sum` of the original.
7. **Delete file:** click «Delete», confirm — expectation: file
   disappears from the listing (204, idempotent — a second delete request
   would also be ok).
8. **Create folder:** «Create folder» with name `smoke` — expectation:
   folder row `smoke/` in the listing (directory marker, 0 bytes).
9. **Put a file into the folder:** navigate via breadcrumb into `smoke/`,
   upload a file there — expectation: file in the folder listing.
10. **Delete folder recursively:** on `smoke/` click «Delete» (folder row) —
    expectation: confirm shows the dry-run count (at least 1 key + marker); after confirmation
    the job polls until `done`; folder, marker, and contained keys are gone.
    Counter-check (optional): pick a large prefix, cancel while `running` —
    expectation: state `cancelled`, honest actual state, rest stays.
11. **Delete bucket:** back to the bucket list, delete `ui-smoke` —
    expectation: the bucket is empty (everything deleted) and disappears immediately;
    if it is not empty, the recursive path shows the dry-run count and
    deletes via job.
12. **Revocation check (optional):** revoke the token via CLI — expectation: the
    next authenticated UI request delivers 401 and the app flips to the
    login panel (immediate death, no TTL wait); a newly created
    token works again.

## Manual UI smoke (rebuild ring against the real cluster)

Prerequisite: `ui/dist` exists (otherwise once `cd ui && npm install &&
npm run build`).

```bash
./scripts/dev-cluster.sh                        # terminal 1, until «Cluster is running»
```

Terminal 2 — user + test object (so there are chunks in the cluster at all):

```bash
SECRET="$(cat .dev-cluster/raft.secret)"
for addr in 9101 9102 9103; do
  nodaric s3-user create --addr "127.0.0.1:$addr" --secret "$SECRET" \
    --access-key smoke && break
done
# take the secret from the output:
export AWS_ACCESS_KEY_ID=smoke AWS_SECRET_ACCESS_KEY=<secret>
export AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
printf '[default]\nregion = us-east-1\nsignature_version = s3v4\n' > aws.config
export AWS_CONFIG_FILE=aws.config
aws --endpoint-url http://127.0.0.1:9001 s3 mb s3://smoke
dd if=/dev/urandom of=/tmp/smoke.bin bs=1M count=20
aws --endpoint-url http://127.0.0.1:9001 s3 cp /tmp/smoke.bin s3://smoke/x.bin
```

1. **Endpoint on the real node:**
   `curl -s http://127.0.0.1:8091/api/v1/rebuild | jq '{coordinator, jobs, history}'`
   — `coordinator` = RPC address of the config leader (here: 9102); on
   followers `jobs`/`history` are empty (pointer form).
2. **Panel:** open the UI port of the coordinator (coordinator port 910X ->
   UI port 809X, e.g. `http://127.0.0.1:8092`) -> tab Rebuild ->
   empty state «No rebuild active»; on the two other UI ports
   (8091/8093) an info line stands instead of the ring: «Coordinator: <rpc-addr>».
3. **Kill scenario (3 nodes, r=3):** kill a node that is NOT the
   coordinator (example with coordinator 9102 — node-2):
   `pkill -f "nodaric-node node --config .dev-cluster/node-3/node.toml"` ->
   within ~20 s the coordinator's log
   (`.dev-cluster/logs/node-2.log`) shows per detection tick (10 s)
   `rebuild: N entries without a disjoint target` — no job (boundary above, no
   error; N = number of fragments + manifest of the test object). The cluster
   stays writable (quorum 2/3).
4. **Live job:** proven by the e2e test with the r=2 test seam:
   `cargo test -p nodaric-node --test rebuild_e2e telemetry_visible_during_rebuild`
   (kill -> queued -> running with pct/MB/s -> done in the history). On the
   dev cluster a real job appears via the replace path (replacement node
   = target).
5. **Cleanup:** stop terminal 1 with Ctrl-C; bring node-3 back:
   `target/debug/nodaric-node node --config .dev-cluster/node-3/node.toml &`
   (rejoin via gossip + static members list).

## Known flake classes and watch items

- **Store lock on in-process re-open (FIXED IN PRODUCT, Task 18):** A
  restart of the same role on the same file could fail under CPU load with
  `Database already open. Cannot acquire lock.` — redb holds the
  lock slightly longer than the last store reference is countable (straggling
  transaction graph). Fix: `Store::open` (`crates/nodaric-store/src/lib.rs`)
  waits for exactly this error bounded (5 s); a real permanent collision still reports
  the same error. Unit test: `open_waits_bounded_for_lock_release`.
  For operation this means: restart on the same files is concurrency-
  safe, the node boot blocks at most briefly on the open.
- **Port race (ledger E, fixed harness-side — Plan 5 Task 2):** The
  former bind-read-drop let the reserved port be stolen between reservation
  and node bind (parallel test binary or ephemeral allocator) →
  AddrInUse. The in-process helpers now hold the listener until just before the
  node start (`plan_node` holds, `raft_node_config` releases — the last
  helper step before `start()`); `ProcessCluster` follows the same pattern
  (hold until just before spawn), the UI ports are no longer reserved
  (`:0` in the child). Next to the hardened in-process path a minimal residual window of the
  same class remains on `ProcessCluster`: between
  `drop(held)` and the bind in the child lie spawn + child boot (tenths of ms) —
  documented residual-risk class (task-2 report), no open finding. In
  the crash matrix the countermeasure stays: fixed port blocks
  19801+/19811+/19821+ (below the ephemeral range 32768+, shifted against
  the dev-cluster ports 9101–9103; on block occupation jump by 30 to the
  next free block). Evidence (Task 2): meta_e2e, data_e2e,
  s3_bucket_e2e each 3× full run, zero AddrInUse; workspace full runs since then
  without an AddrInUse hit — the suite grows, decisive is the class,
  not the counter state (the only outlier in the task-2 run was the
  out-of-scope leader-timing flake `ui_deletes_e2e::full_chain_login_to_bucket_gone`, solo green).
  An AddrInUse finding outside the crash-matrix blocks is since then a
  NEW class, no longer this one here.
- **Stats hunger:** `stats_flow_to_config_status` (meta_e2e) can miss the stats
  window under full load; measured solo three times green (ledger
  T15). The crash matrix runs sequenced and does not disturb this class.
- **openraft `debug_assert` log_state_reader:37 (watch item, T16/T17):** a
  once-observed panic under full load (committed prefix vs. candidate,
  debug build only; release builds the assert out). In the four matrix runs
  (6–9 boots + restarts) it did not reappear. The message would appear in the
  node log with `log_state_reader` — if seen: fill a ledger line
  (check whether the accepting side validates).
- **Boot flake without attribute in the roundtrip (T17, 1/3 runs):** The matrix has
  repeatedly driven real dev-cluster-like boots through (12 processes + 6
  restarts, all green); the roundtrip stays additionally as bash proof in the
  loop (`scripts/tests/cli_meta_roundtrip.sh`).

## Quick reference: status fields

`GET /v1/status` (open) delivers beyond the Plan-1 fields: `shards`,
`shard_map_version` (STATE counter members+shards+buckets — NOT a log index,
ledger M2), `config_leader` (hex node ID of the leading config node,
otherwise null), `meta_stats` (populated only on the config leader —
source of the planner auto-split, size and write-rate pins), and
`gc_health` (chunk-GC health, likewise only on the config leader:
`state` healthy/frozen + abort counters per cause — watch entry
«Chunk-GC frozen» above).
