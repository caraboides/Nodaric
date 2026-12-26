# Nodaric — Design Plan 2: Metadata Plane

- **Status:** Implemented (approved + landed; see `docs/plans/2026-12-02-metadata-plane.md`)
- **Date:** 2026-12-02
- **Template:** `docs/design.md` (system design), built on Plan 1 (`main`)

## Purpose

The metadata plane makes the design promise true: objects
(bucket + path + metadata) live consensus-replicated in an **ordered
keyspace with range shards and multi-Raft** — shard-capable from the start, so
prefix lists, write load, and store size are spread over the whole cluster size
(3–1000 nodes) instead of hanging on one group.

## Acceptance criteria (Plan 2 done = all met)

1. Three real node processes form 2+ range shards; a write on key X lands in the group whose range contains X; the `ShardMap` in the config group is the single source for range→replicas.
2. Prefix `list(prefix, delimiter?, cursor?)` delivers sorted entries across
   all affected shards, snapshot-consistent per shard, globally
   not snapshot-consistent (like S3).
3. Linearizable point reads. The write reply follows the spec (`design.md`
   decisions 3/14): commit on majority, **reply only after apply+fsync on
   all three replicas** (timeout 2 s → 503). Dependent on AC3: killing one
   node leaves writes on shards **without** its replica running unaffected
   (leader change automatic); shards **with** the affected replica answer 503
   until rejoin — no data loss, no commit in the
   under-replicated state. Rejoin after restart restores full
   writability.
4. Shard split: a range is split on size/write pressure; during the
   split, writes to the area are blocked briefly (ms), reads stay possible;
   afterwards both shards run on (overlap allowed) replicas.
5. Persistent Raft log + state machine: kill -9 of a node, restart, no
   committed writes lost, no manual recovery needed.
6. `scripts/dev-cluster.sh` shows the metadata services as well; a debug CLI (`nodaric meta put/get/list`) serves the plane directly.

## Non-goals in Plan 2

- No S3 HTTP frontend, no chunks/data path (Plan 3).
- No learner-based rebalancing across node boundaries (only the split/merge basic path).
- No encryption at rest, no TLS (as before).

## Building blocks

### 1. Keyspace and key form

`MetaKey = bucket + \0 + path` (byte-wise sorted; `\0` separates, since paths
may contain it per the S3 rule but bucket names never contain `\0`). Range boundaries are
`MetaKey` byte rings. Shard ID = u64 from BLAKE3 of the range start boundary (at
initial time).

### 2. Multi-Raft groups

- Crate split: `nodaric-meta` (new crate) with shard-group logic;
  `nodaric-config` holds the `ShardMap`.
- One `openraft::Raft` group per shard; shared HTTP connections per
  node pair via the pattern from `openraft-multi` (factory shares the client pool).
  Raft node ID = our `NodeId` (u128 → `C::NodeId = [u8;16]` with Ord/Display;
  or avoid u64-prefix collisions: full 16 bytes).
- Write path: client → any node → node resolves the shard via ShardMap →
  forward to leader → commit on majority (3 replicas, r=3 fixed in Plan 2).
- Read path: point read via leader lease (`ReadPolicy::ReadIndex` on the
  known leader, fallback: majority read); snapshot list from the local
  apply pipeline of the leader (iterable KV scan).
- `NodeInfo` contains the node's RPC address (only 1 port for everything: raft routes
  hang on the existing axum app, `/raft/<group>/...`).

### 3. Storage (decision)

- Engine: **redb** (pure Rust, sorted `MultimapTable`, transactional).
  Rationale: RocksDB = C build burden; sled discontinued.
- One `meta.redb` per node: tables `raft_log(<group, index>, entry)`,
  `raft_sm(<group>, key) → MetaValue`, `raft_meta(<group>, committed/vote/applied)`.
- Snapshot: serialized range clone of the SM part via `openraft::Snapshot`
  streaming (chunk upload like in the `raft-kv-rocksdb` example).

### 4. Config group: bring-up, persistence, config membership

The config group leaves the in-memory state of Plan 1:

- **Persistence:** same `meta.redb` schema as the shard groups (table
  prefix `cfg`). That way the group survives node kills and restarts (AC5).
- **Initial members:** the first three nodes that join the cluster.
  The bootstrapper is the one with the lowest `NodeId` (deterministic); it
  calls `initialize()` exactly once when `is_initialized()` is false.
  Double bootstrap is thereby excluded; partitions lose the group
  only on loss of the majority.
- **Join order:** config commit first (`AddMember`), then gossip view merge.
  A node counts as a member only after the commit.
- **Failure:** death of a config member does not stop the group (majority 2/3);
  replace is manual via CLI in Plan 2, no automatic replacement planner.

### 5. Split: left child = mother group

- The **mother group keeps its shard ID** and narrows to the left range; the right
  range gets a **new** group/ID. That way stacking is needed for only one side
  and the ShardMap stays stably referenced.
- **Right group:** learner → snapshot from the mother → `add_learner` →
  `change_membership`; log starts empty (standard raft learner behaviour).
- **Fencing after commit:** every group carries an `epoch` (monotonic, committed
  with every map entry in the config). Write requests check their own
  range against the local ShardMap copy; if the key lies outside (because it was
  split and own range narrowed) or the `epoch` does not match, the group answers
  `570 NotShardOwner` with the target shard — clients refetch the map and
  reroute. No "loose contact": the mother rejects the right range permanently
  after the narrowing commit.
- **Crash points:**
  - Snapshot done, config commit not reached → mother keeps writing
    (commit never committed); the orphaned right learner group is collected
    as an orphan on the next planner run (GC after TTL).
  - Abort mid-quiesce (timeout) → mother unquiesces, no config entry.
  - Config commit reached, node crashes before apply → raft log + redb secure
    the committed entry; after rejoin fencing kicks in automatically.

### 6. Initial shards and planner

- **Initial mapping:** on the first write to a shard-less keyspace segment
  the config group creates exactly **one** initial group (whole keyspace,
  replicas = 3 best metadata nodes). AC1 ("2+ shards") is fulfilled by a
  forced split, not by pre-cutting.
- **Planner** (runs on the leader of the config group): polls shard statistics
  (`size_bytes`, `writes_total`, `epoch`) in the existing ping/status path and
  triggers a split when `size_bytes > 64 MB` or writes/s over threshold.
  The split triggers are thus a real, tested component: one task for
  statistics reporting, one for the planner loop, one for orphan GC.

### 7. Scope: merge and bucket register

- **Merge is NOT in Plan 2.** No `ConfigCmd::MergeShard`, no protocol,
  no acceptance criterion. Merge is deferred to Plan 3 or later; the
  split reversibility is not part of acceptance. (Decision, so the
  second quiesce/fencing path does not creep into the scope hidden.)
- **Bucket register IS in Plan 2** (not Plan 3), because AC2 (`list`) and AC6
  (`meta put/get/list`) need bucket boundaries and `design.md` locates the register in
  the config area. `ConfigCmd::{AddBucket, RemoveBucket}` + status API;
  empty-bucket rule for delete like S3 (409 when not empty).

### 8. Node API (internal, JSON)

`POST /v1/meta/put {key, value}` · `GET /v1/meta/get?key=` ·
`GET /v1/meta/list?prefix=&start_after=&limit=` (cursor = start_after) ·
`DELETE /v1/meta/delete {key}`. Errors: 503 `not_leader` with leader hint,
404, 409. S3 Plan 3 maps onto it.

## Tested risks / open points

- Multi-Raft connection count: 1000 nodes × many groups → connection pool per
  node pair (openraft-multi pattern), one HTTP listener.
- Split during node kill: the quiesce window must have timeout + abort
  (abort → no commit, mother keeps writing).
- redb concurrent writers vs. apply pipeline: one writer task per group,
  queue in front.
- Gossip vs. config group: join order — commit config first, then
  view merge (Plan-1 behaviour stays, the config group gets wired in).

## My stand on the decisions

1. **redb** as engine — my choice, justified above.
2. **One HTTP listener** for raft+gossip+meta (port: rpc 9001) — keeps ops simple.
3. **r=3 fixed for metadata** in Plan 2; bucket factor only for data (Plan 3).
4. **NodeId = 16 bytes as openraft NodeId** — no collision hack paths.

Time picture: roughly 1.5–2 weeks of agent time at Plan-1 pace (14 → ~16–18 tasks).

Operation: the dev cluster incl. its crash windows (replace, bootstrap trap,
quiesce gate) is documented in [Runbook: Nodaric dev cluster](runbook-dev-cluster.md).
