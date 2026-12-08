# Nodaric — Plan 2: Metadata Plane (Multi-Raft, Range-Shards, Split)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Metadata (bucket register + object entries) runs over range shards with one OpenRaft group each across real node processes; persistent log + state machine (redb); split including fencing; internal JSON API `/v1/meta/*`.

**Architecture:** New crate `nodaric-store` (redb access), `nodaric-raftbase` (persistent log store, HTTP transport, type helpers), `nodaric-meta` (shard groups + meta service). `nodaric-config` is switched to HTTP transport + redb and receives shard map/bucket register. Nodes run a single HTTP listener (RPC 9001) for gossip, meta API, and raft routes.

**Tech Stack:** rust 2021 (≥1.88), openraft 0.10, openraft-multi NOT as a dependency (pattern only), redb 2, axum 0.8, reqwest 0.13, tokio 1, serde/serde_json, thiserror 1. Test fixtures: tempfile.

**Spec:** `docs/design-plan2-metadata.md` (governing: `docs/design.md`)

## Global Constraints

- Write reply only after apply+fsync on all 3 replicas; timeout 2 s → 503. Commit needs majority; never commit in the under-replicated state.
- `NodeId` everywhere 16 bytes (wrapper with Ord/Hash/Display/Serde); no u64 derivations.
- Config group and every shard group: 3 replicas; initial config members = the first three nodes, bootstrapper = lowest node ID, `initialize()` exactly once (is_initialized check).
- Join order: config commit first, then gossip merge.
- One redb writer per file; apply pipelines run in one writer task with a queue in front.
- Raft routes under `/raft/{group_id}/...` on the RPC listener; meta API under `/v1/meta/...`.
- E2E without Docker (processes in the test or real processes); comments/docs German, identifiers English. *(House language rule at the time of this plan; since Plan 6 all project text is simple English.)*
- Fencing: shard entries carry `epoch` (monotonic); a group answers 570 `not_shard_owner` for a key outside its own range or a wrong epoch version.

## Review Focus

- **503 after timeout is a possible failed commit:** the client may not safely conclude "not written"; test: all-applied timeout → 503, but the value is visible after rejoin → document the behaviour and test the PUT as idempotent (same key/value).
- **Stale ShardMap at the client:** a write against a narrowed mother range must deliver 570 and land correctly right after refetch (no duplicate/silently lost write).
- **Split abort:** timeout/node kill during quiesce leaves no half map (config contains only the unsplit shard; orphan is GC'd away).
- **Snapshot retry:** an aborted snapshot transfer must not corrupt the target group (staging file per transfer).
- **Read-your-writes via redirect:** put at a follower → forward to leader → get at the same node must see the value.

---

### Task 1: Crate nodaric-store (redb access)

**Files:**
- Create: `crates/nodaric-store/Cargo.toml`, `crates/nodaric-store/src/lib.rs`
- Modify: root `Cargo.toml` (members, workspace dep `redb = "2"`)

**Interfaces:**
- Produces: `Store { db: redb::Database }`; `Store::open(path: &Path) -> Result<Store, store::Error>`; `Store::writer(&self) -> Result<redb::WriteTransaction, Error>`; `Store::reader(&self) -> Result<redb::ReadTransaction, Error>`; table definitions as `redb::TableDefinition<u128, ...>` typealiases `LOG_TABLE: TableDefinition<&[u8], &[u8]>` (key = group(8B)+index(8B)), `SM_TABLE`, `META_TABLE(name: &str)` dynamic via prefix in the key.
- All raft tables prefixed: `key = group_id(8) ++ inner`.

- [x] **Step 1:** Unit test `roundtrip_log_rows`: open(tempfile), write 3 rows (group 1), range-scan group 1 delivers 3, group 2 delivers 0.
- [x] **Step 2:** `cargo test -p nodaric-store` → FAIL.
- [x] **Step 3:** Implement; fsync via `tx.commit()`; no extra WAL (redb).
- [x] **Step 4:** Test green.
- [x] **Step 5:** Commit `feat(store): add redb access layer`.

---

### Task 2: NodeId/type base in nodaric-raftbase

**Files:**
- Create: `crates/nodaric-raftbase/Cargo.toml`, `src/lib.rs`, `src/types.rs`
- Modify: root `Cargo.toml` (member, deps `openraft = "0.10"`)

**Interfaces:**
- Produces: `NodeId(pub [u8;16])` with `Ord/Hash/Display(hex)/FromStr/Serde`; `NodeInfo { addr: String }` (serde, Clone); `GroupId(pub u64)` = u64 BE from BLAKE3(range-start-bytes)[..8]; `fn group_id_for_range(start: &[u8]) -> GroupId`; `fn openraft_node_id(n: &NodeId) -> u64` only for display/stats (documented, not for identity).
- `C::NodeId = NodeId`, `C::Node = NodeInfo` as convention comment.

- [x] **Step 1:** Tests `node_id_roundtrip_hex`, `group_id_is_stable_and_range_order` (start A<B ⇒ group_ids differ; determinism).
- [x] **Step 2–5:** RED → implement → GREEN → commit `feat(raftbase): add node and group identity types`.

---

### Task 3: Persistent RaftLogStore on nodaric-store

**Files:**
- Create: `crates/nodaric-raftbase/src/log_store.rs`
- Modify: `src/lib.rs`

**Interfaces:**
- Produces: `LogStore<C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>> { store: Arc<Store> }` implements `RaftLogStorage<C>` + `RaftLogReader<C>`; `type LogReader = LogStore<C>`; serialization: entry per `serde_json` (feature `serde` of openraft active).
- Tables: `LOG(group, index)`, `STATE(group) -> {last_purged, committed, vote}`.

- [x] **Step 1:** Test `suite_passes`: `openraft::testing::log::Suite::test_all(StoreBuilder)` with temporary redb (suite test from the docs).
- [x] **Step 2:** RED (no store yet).
- [x] **Step 3:** Implement; all mutations in ONE `writer()` per call; `append` calls `callback.io_completed(Ok(()))` only after `tx.commit()` (fsync priority: flush-before-reply as the docs demand).
- [x] **Step 4:** Suite green.
- [x] **Step 5:** Commit `feat(raftbase): persistent raft log store on redb`.

---

### Task 4: HTTP transport (RaftNetworkV2) + routes

**Files:**
- Create: `crates/nodaric-raftbase/src/network.rs`, `src/handlers.rs`

**Interfaces:**
- Produces: `HttpFactory { client: reqwest::Client }` (outgoing) … target address comes from `C::Node.addr`; POST paths `POST /raft/{group}/vote|pre_vote|append|snapshot|transfer_leader` with **group path segment as string key** (`"config"`, `"meta-<u64>"`), body = JSON of the open RPC types, response analogous; `full_snapshot` streams in chunks `snapshot_chunk_size` as its own route with `X-Nodal-Offset` header (staging: receiver writes into a temporary file per transfer ID, syncs, then `install_full_snapshot`).
- `pub fn raft_router(...) -> axum::Router` — mounts the routes for a (group→raft) map: `RaftHttpState { groups: Arc<RwLock<BTreeMap<String, Arc<RaftHandle>>>> }` with `trait RaftHandle` (vote/append/pre_vote/install/transfer as dyn-capable async trait, implemented by `openraft::Raft` via wrapper `RaftInstance<C, SM>`).
- Errors: unreachable host → `RPCError::Unreachable`; 4xx/5xx remote → `Unreachable` (docs 0.10).

- [x] **Step 1:** In-process integration test `two_rafts_over_loopback_tcp`: two real axum listeners on :0, one 2-node… NO: the 3-node test comes in Task 5. Here: `handler_vote_roundtrip` (HTTP request against the router with mock raft, response JSON identical deserialization of the real raft type). *(The test landed under the shorter name shown.)*
- [x] **Step 2:** RED.
- [x] **Step 3:** Implement; `RPCOption.timeouts` → reqwest `timeout`.
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(raftbase): http transport for openraft v2`.

---

### Task 5: Switch config group to real processes + persistence

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs` (NodeId, LogStore, Factory), `crates/nodaric-config/Cargo.toml`
- Test: `crates/nodaric-config/tests/cluster_http.rs`

**Interfaces:**
- Produces: `ConfigGroup::start_role(node: NodeId, self_addr: SocketAddr, members: BTreeMap<NodeId, NodeInfo>, store_dir: &Path) -> ConfigRole` — starts raft with HttpFactory + `LogStore<ConfigTypeConfig>` + SM; `ConfigRole::maybe_bootstrap(leader_candidate: bool)` = `is_initialized()` false && own ID minimal → `initialize(members)`.
- `ConfigRole::join(entry)`, `ConfigRole::shard_map()` as before (via leader redirect: no leader here → error `ConfigError::ForwardToLeader(leader_id)`).
- Config SM: stays JSON state, now with `LogStore` persistence; `Raft<CfgTypeConfig, ...>` uses `C::NodeId = raftbase::NodeId`.

- [x] **Step 1:** Test `three_roles_form_group_and_survive_restart`: three roles in one Tokio runtime with their own store file + HTTP router each, join→map visible; kill role 3 (Drop + router off), restart with the same file, map still visible.
- [x] **Step 2:** RED.
- [x] **Step 3:** Switch; bootstrap rule; pass through the redirect error.
- [x] **Step 4:** GREEN (max. 30 s).
- [x] **Step 5:** Commit `refactor(config): persistent multi-process config group`.

---

### Task 6: ConfigCmd extension: shard map + bucket register

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs`

**Interfaces:**
- Produces: `ShardWire { id: GroupId, start: Vec<u8>, end: Vec<u8>, replicas: [NodeId; 3], epoch: u64 }`; `ConfigCmd::{AddShard{shard}, SplitShard{ old: GroupId, left: ShardWire, right: ShardWire }, DropShard{ id }, AddBucket{name, owner}, RemoveBucket{name}, Leave{node_id} }`; `ShardMap { members, shards: BTreeMap<GroupId, ShardWire>, buckets: BTreeMap<String, BucketInfo> }`; SM apply rules: split replaces the old entry with left(right range removed)+right, epoch from old + 1; `BucketInfo { created_at: u64, owner: String }`.
- Lookup helper: `ShardMap::shard_for(key: &[u8]) -> Option<&ShardWire>` (BTreeMap range_by_suffix).

- [x] **Step 1:** Unit tests: `add_shard_visible_after_commit`, `split_replaces_entry_and_bumps_epoch`, `bucket_add_remove`, `shard_for_picks_correct_range` (boundaries half-open [start,end)).
- [x] **Step 2–5:** RED → impl (apply branches) → GREEN → commit `feat(config): shard map and bucket register`.

---

### Task 7: Crate nodaric-meta: TypeConfig + state machine

**Files:**
- Create: `crates/nodaric-meta/Cargo.toml`, `src/lib.rs`, `src/sm.rs`

**Interfaces:**
- Produces: `MetaCmd::{ Put { key: Vec<u8>, value: Vec<u8> }, Delete { key: Vec<u8> } }`; `MetaResp { version: u64 }`; `MetaStateMachine { store: Arc<Store>, group: GroupId }` implements `RaftStateMachine` + `RaftSnapshotBuilder`: SM in `SM_TABLE(group, key) -> (version, value)`; applied pointer in STATE; snapshot = sequence of (key,value,version) pairs + trailer `last_applied`, as cursor/Vec for v1, streaming builder via iterator.
- `MetaTypeConfig` via `declare_raft_types!` with `NodeId/NodeInfo` from raftbase.

- [x] **Step 1:** Tests: `apply_put_delete_order`, `build_then_install_snapshot_matches_state`, `restart_replays_committed_entries` (log store + SM on one store file; second SM object reads).
- [x] **Step 2:** RED.
- [x] **Step 3:** Implement (snapshot transfer uses Task-4 staging).
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(meta): raft state machine over redb`.

---

### Task 8: MetaService — group lifecycle in the node

**Files:**
- Create: `crates/nodaric-meta/src/service.rs`
- Modify: `crates/nodaric-node/src/runtime.rs`, `crates/nodaric-node/src/http.rs`, `crates/nodaric-node/Cargo.toml`

**Interfaces:**
- Produces: `MetaService::new(node_id: NodeId, self_addr, store: Arc<Store>)`; `MetaService::sync_from(map: &ShardMap)` — starts/shuts down a `RaftInstance` per shard in which this node stands in `replicas` (watcher task after config read); `MetaService::route(key) -> Option<GroupId>`; the service's raft routes are hung on the node app under `/raft/meta/{group}/...`; config routes under `/raft/config/...`.
- Node runtime: owns `ConfigRole` (Task 5) + `MetaService`; status reports `shard_map_version`.
- Config bootstrap in the runtime: after the gossip join the own entry is additionally committed via `ConfigRole::join`; the first three members bootstrap automatically (rule from Task 5).

- [x] **Step 1:** e2e `dev_three_nodes_register_config_group`: processes via process helper (extend support/mod.rs) → after join the config SM contains all three members; kill+restart: entry holds (AC5 basis).
- [x] **Step 2:** RED.
- [x] **Step 3:** Implement; watcher polls the config map every 2 s (ruling: no push in Plan 2).
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(node): wire config group and meta service into runtime`.

---

### Task 9: Meta API put/get/delete + leader routing + all-applied ack

**Files:**
- Create: `crates/nodaric-meta/src/api.rs` (router factory)
- Modify: `crates/nodaric-node/src/http.rs` (mount), `crates/nodaric-node/tests/meta_e2e.rs` (new)

**Interfaces:**
- Produces: `POST /v1/meta/put {bucket, path, etag, size, meta_json}` → 200/503; `GET /v1/meta/get?bucket=&path=` → 200|404; `DELETE /v1/meta/delete?bucket=&path=` → 204.
- `MetaKey::encode(bucket, path) -> Vec<u8>` = `bucket ++ [0] ++ path` (bucket without NUL).
- Flow: route→GroupId→raft; no local leader → `ensure_linearizable` locally, on `ForwardToLeader` one HTTP forward to the leader address (max 2 hops, else 503); ack: `client_write` → `wait().applied_index_at_least(target, ALL replicas)` via explicit apply report (route `/raft/meta/{group}/applied?node=` delivers the local applied index) → 2 s timeout → 503 (review focus #1: PUT with same key/value is idempotent afterwards).

- [x] **Step 1:** e2e `put_then_get_on_all_three_nodes` (process suite): put at node1, get at node2==value, node3==value after applied ack.
- [x] **Step 2:** RED.
- [x] **Step 3:** Implement.
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(meta): linearizable put/get/delete with all-applied ack`.

---

### Task 10: List with prefix/cursor/delimiter

**Files:**
- Modify: `crates/nodaric-meta/src/{sm.rs,api.rs}`

**Interfaces:**
- Produces: SM method `list(prefix, start_after, limit)` reads from redb `SM_TABLE(group)` range; API `GET /v1/meta/list?prefix=&start_after=&delimiter=&max_keys=` → `ListResponse { entries: Vec<Entry>, truncated: bool, next_start_after: Option<String> }`; merge over shards in the node handler (K-way merge of the shard results, sorted; per shard snapshot read at the leader via `/raft/meta/{group}/list` route); delimiter='/' → common prefixes (like S3).

- [x] **Step 1:** Unit `list_prefix_and_delimiter` (SM level), e2e `list_spans_shard_boundary_after_split` (split from Task 14) — until then the one-shard variant `list_order_and_cursor`.
- [x] **Step 2–5:** RED → impl → GREEN → commit `feat(meta): prefix list with cursor and delimiter`.

---

### Task 11: Create init shard (config leader)

**Files:**
- Modify: `crates/nodaric-config/src/planner.rs` (new), `crates/nodaric-node/src/runtime.rs`

**Interfaces:**
- Produces: `Planner::tick(config: &ConfigRole, stats: &[ShardStats])` (on the config leader, every 10 s): no shards && ≥3 nodes with metadata weight>0 → `AddShard { 0..FF, best 3 nodes }`; `ShardStats { group, size_bytes, writes_1s }`.

- [x] **Step 1:** e2e: dev cluster 3 nodes → `GET /v1/status` shows `shards: 1`; afterwards meta put/get flies without a manual step.
- [x] **Step 2–5:** RED → impl → GREEN → commit `feat(config): auto-initial shard creation`.

---

### Task 12: Stats reporting of the shard leaders

**Files:**
- Modify: `crates/nodaric-meta/src/service.rs`, config status route

- [x] **Step 1:** Test `stats_flow_to_config_status`: after 100 puts the status reports `writes_1s > 0` and `size_bytes > 0` for the group.
- [x] **Step 2–5:** RED → impl (counter in the SM, config polls `/v1/meta/stats` per known leader, report as query parameter to planner tick) → GREEN → commit `feat(meta): shard statistics for planner`.

---

### Task 13: Split protocol A — quiesce + learner + snapshot

**Files:**
- Modify: `crates/nodaric-meta/src/service.rs`, `src/split.rs` (new)

**Interfaces:**
- Produces: `SplitDriver::start(old: GroupId, split_key: Vec<u8>, replicas_l: [NodeId;3], replicas_r: [NodeId;3]) -> Result<SplitPlan, SplitError>` (runs on the config leader): create the right group as learner, snapshot pull (existing install mechanism), then `wait_applied(mother >= watermark)`; mother `quiesce(): PauseApply` (SM gate flag, writes hang ≤ 500 ms, reads continue), timeout → `Abort` (un-quiesce, discard learner).
- `SplitPlan { left: ShardWire, right: ShardWire }` (IDs: left=old with end=split_key, right=new).

- [x] **Step 1:** e2e `split_prepare_and_abort`: split with simulated feed error → mother keeps writing after abort, map unchanged.
- [x] **Step 2–5:** RED → impl → GREEN → commit `feat(meta): split preparation with quiesce`.

---

### Task 14: Split protocol B — commit + fencing (570)

**Files:**
- Modify: `crates/nodaric-meta/{split.rs,api.rs,service.rs}`, `nodaric-config` (apply already from Task 6)

**Interfaces:**
- Produces: after the `SplitShard` commit: map refresh at all nodes (watcher interval); `check_ownership(key, epoch) -> Result<GroupId, Redirect>` in the route logic; 570 body `{ "shard": GroupId, "epoch": u64 }`; clients refetch the map and repeat the request exactly once (then 570 → error 503).

- [x] **Step 1:** e2e `split_routes_writes_correctly`: put before split; force split (CLI hook Task 16); put left+right after split; get at the stale client → one retry lands correctly; values consistent.
- [x] **Step 2–5:** RED → impl → GREEN → commit `feat(meta): split commit and fencing`.

---

### Task 15: Orphan GC + replace CLI

**Files:**
- Modify: `crates/nodaric-config/src/planner.rs`, `src/group_gc.rs` (new), `nodaric-node/src/cli.rs`

- [x] **Step 1:** Tests: `orphan_group_gc_after_ttl` (right group without map entry > 60 s → group shutdown + log compaction); `cli replace-member` swaps a defective replica (change_membership) and writes stay all-applied.
- [x] **Step 2–5:** RED → impl → GREEN → commit `feat(config): orphan gc and member replace cli`.

---

### Task 16: Auto-split (planner threshold) + test hook

**Files:**
- Modify: `crates/nodaric-config/src/planner.rs`, node config (TOML fields `meta_split_size_bytes`, `meta_split_writes_per_s`, default 64 MB / 500)

- [x] **Step 1:** e2e: threshold to 1 KB, write 200 KB → `shards: 2`, writes run, keys distributed correctly.
- [x] **Step 2–5:** RED → impl (split_key = median query `meta split-key <group>`) → GREEN → commit `feat(config): automatic split planner`.

---

### Task 17: CLI `meta put/get/list` + dev-cluster integration

**Files:**
- Modify: `nodaric-node/src/cli.rs`, `scripts/dev-cluster.sh`

- [x] **Step 1:** Script output contains the line `Meta-API: http://127.0.0.1:9101/v1/meta/list?prefix=`; CLI `nodaric meta put|get|list --addr --bucket --path [--data-file]` (put reads bytes, writes test metadata), roundtrip in the bash test `scripts/tests/cli_meta_roundtrip.sh` (3 nodes, put, list, delete).
- [x] **Step 2–5:** RED → impl → GREEN → commit `feat(cli): meta commands and dev cluster output`.

---

### Task 18: Crash-matrix E2E + docs

**Files:**
- Create: `crates/nodaric-node/tests/meta_crash.rs`; `docs/runbook-dev-cluster.md`

**Interfaces/tests (all on real processes):**
- `kill_9_during_writes_recovers_no_loss`: 500 puts, random node SIGKILL meanwhile → all committed values visible (manifest of the puts), 503 window tolerated.
- `kill_during_split`: trigger split, kill mother node → map unchanged or fully split, no middle ground.
- `leader_transfer_stability`: 100 puts over 60 s with random `transfer_leader` → no double version, linear ordering per key.
- **Runbook task (T15 handoff):** `docs/runbook-dev-cluster.md` must name the replace crash point (i) — `change_membership` committed, `UpdateShardReplicas` lost → all writes 503; **recovery = run `nodaric replace` again** (idempotent, see `nodaric-meta/src/replace.rs` crash window (i)).

- [x] **Step 1:** Write tests, missing robustness should fail.
- [x] **Step 2–5:** RED → fixes/adaptations → GREEN → runbook + commit `test(meta): crash matrix and runbook`.

---

## Completion criteria

Plan 2 counts as fulfilled when the 6 acceptance criteria from `docs/design-plan2-metadata.md` are evidenced by the tests (Tasks 5, 8, 9, 10, 14, 16, 18) and `cargo test` + `scripts/tests/cli_meta_roundtrip.sh` are green. The S3 API follows in Plan 3.

## Notes for executors

- Generic jungle in Tasks 4/7: make each trait impl concrete; no dyn-raft across crate boundaries, but a wrapper trait only for the registry.
- Where this plan names numbers (timeouts, intervals, thresholds), they stand as-is — changes only with a ledger ruling.
- Keep Plan 1 tests green; the ConfigGroup API change in Task 5 must not break the existing core tests (rewrite unit tests with in-process roles).
