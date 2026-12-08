# Nodaric — Plan 1: Cluster Foundation

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A startable Nodaric node with identity, join token, gossip membership (Cyclon + T-Man), failure detection, write-admission status, and a React status surface.

**Architecture:** Rust workspace with four crates (`nodaric-core`, `nodaric-membership`, `nodaric-config`, `nodaric-node`). Services are wired via Shaku. Nodes speak HTTP/JSON on port 9001; the surface runs on 8090 and is a React SPA with CoreUI. Shard map and bucket register live in one OpenRaft group.

**Tech Stack:** Rust 2021 (min. 1.88), tokio 1, axum 0.8, tower-http 0.7, reqwest 0.12, serde 1, ed25519-dalek 3, jsonwebtoken 12 with `rust_crypto`, rand 0.8, sha2 0.10, shaku 0.6, shaku_axum 0.6, clap 4, tracing 0.1, thiserror 1. Frontend: React 18, CoreUI React, Vite, Vitest. No Docker, no testcontainers.

**Spec:** `docs/design.md`

## Global Constraints

- Minimum cluster size: 3 nodes. Fewer is rejected, not supported.
- All nodes trust each other; access only via a valid join token.
- Join token: JWT, Ed25519-signed, with expiry.
- Weights: `metadata + data == 10000` (basis points), both `0..=10000`.
- Write only when all replicas are reachable; reads need a majority.
  With 2 reachable nodes write paths answer `503`, read paths keep working.
- Node RPC on port 9001, web interface on 8090, S3 later on 9000.
- Dependencies are composed via Shaku, not as global singletons.
- E2E runs without Docker: three node instances in the same process, plus a process runner for the CLI.
- Operation in the LAN; no NAT traversal.
- Shard boundaries live in the keyspace, not in the ring of node IDs.
- Documentation and comments in German, identifiers in code in English. *(House language rule at the time of this plan; since Plan 6 all project text is simple English.)*

## Review Focus

- An **expired token** must not allow a join, even with small clock drift.
- A **forged token** (signature, payload, cluster ID) must be rejected with 403.
- A **duplicate node ID with a different key** must not overwrite the existing entry.
- A **taken port** must produce a clear error message at start, no panic.
- **Two reachable nodes** must report `writable = false` while `GET /v1/status` and
  later read accesses keep running.

---

### Task 1: Workspace and configuration

**Files:**
- Create: `Cargo.toml`
- Create: `crates/nodaric-core/Cargo.toml`
- Create: `crates/nodaric-core/src/lib.rs`
- Create: `crates/nodaric-core/src/config.rs`
- Test: `crates/nodaric-core/src/config.rs`

**Interfaces:**
- Produces: `NodeConfig`, `NodeSection`, `ClusterSection`, `Weights`, `ConfigError`; `NodeConfig::from_toml_str(&str) -> Result<NodeConfig, ConfigError>`; `Weights::validate(&self) -> Result<(), ConfigError>`.
- `ClusterSection { id: String, public_key: String, seed: Vec<SocketAddr>, join_token: Option<String> }`.
- `NodeSection { name: String, listen: SocketAddr, ui_listen: SocketAddr, advertise_addr: SocketAddr, data_dir: PathBuf, ui_dir: PathBuf, identity_path: PathBuf }`.
- `advertise_addr` is the address under which other nodes reach this node; the peer port is set to it after binding.

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn rejects_weights_that_do_not_sum_to_10000() {
    let toml = r#"
[node]
name = "a"
listen = "127.0.0.1:9001"
ui_listen = "127.0.0.1:8090"
advertise_addr = "127.0.0.1:0"
data_dir = "/tmp/nodaric"
ui_dir = "ui/dist"
identity_path = "/tmp/nodaric/identity.key"

[cluster]
id = "test"
public_key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
seed = []

[weights]
metadata = 3000
data = 6000
"#;
    assert!(matches!(NodeConfig::from_toml_str(toml), Err(ConfigError::InvalidWeights { .. })));
}
```

- [ ] **Step 2: Run the test, confirm the failure**

Run: `cargo test -p nodaric-core config::tests::rejects_weights_that_do_not_sum_to_10000`
Expected: FAIL, `NodeConfig` not defined.

- [ ] **Step 3: Implement**

`Weights { metadata: u16, data: u16 }`, `validate` checks sum 10000 and range. `NodeConfig` with `serde::Deserialize`, `from_toml_str` uses `toml`. `ConfigError` as a `thiserror` enum with `InvalidWeights { metadata, data }` and `Parse(String)`. Defaults: `ui_dir = "ui/dist"`.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-core`
Expected: PASS, 2 tests.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/nodaric-core
git commit -m "feat(core): add node configuration"
```

---

### Task 2: Node identity and join token

**Files:**
- Create: `crates/nodaric-core/src/identity.rs`
- Create: `crates/nodaric-core/src/join.rs`
- Modify: `crates/nodaric-core/src/lib.rs`
- Test: `crates/nodaric-core/src/join.rs`

**Interfaces:**
- Produces: `NodeId`, `NodeIdentity`, `ClusterKey`, `JoinClaims`, `JoinToken`.
- `NodeIdentity::generate() -> Self`; `NodeIdentity::public_key(&self) -> VerifyingKey`; `NodeIdentity::node_id(&self) -> NodeId`.
- `NodeIdentity::load_or_create(path: &Path) -> Result<Self, IdentityError>` reads a 32-byte seed and creates it with `0600` if the file is missing.
- `NodeId::from_public_key(&VerifyingKey) -> NodeId`; `Display`/`FromStr` as 32 hex characters.
- `JoinToken::issue(&ClusterKey, JoinClaims) -> Result<String, JoinError>`; `JoinToken::verify(token: &str, key: &VerifyingKey, cluster_id: &str) -> Result<JoinClaims, JoinError>`.
- `JoinClaims { cluster_id: String, node_id: NodeId, public_key: String, weights: Weights, exp: u64 }`.
- `verify` additionally checks `claims.node_id == NodeId::from_public_key(claims.public_key)`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn roundtrip_preserves_claims() { /* issue + verify == claims */ }

#[test]
fn rejects_expired_token() {
    let claims = JoinClaims { exp: 1, ..valid_claims() };
    assert!(matches!(JoinToken::verify(&token, &key, "test"), Err(JoinError::Expired)));
}

#[test]
fn rejects_tampered_payload() {
    let bad = flip_last_char(&token);
    assert!(matches!(JoinToken::verify(&bad, &key, "test"), Err(JoinError::InvalidSignature)));
}

#[test]
fn rejects_foreign_cluster_id() {
    assert!(matches!(JoinToken::verify(&token, &key, "other"), Err(JoinError::WrongCluster)));
}

#[test]
fn identity_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.key");
    let a = NodeIdentity::load_or_create(&path).unwrap();
    let b = NodeIdentity::load_or_create(&path).unwrap();
    assert_eq!(a.node_id(), b.node_id());
    assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o600);
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-core join::tests`
Expected: FAIL.

- [ ] **Step 3: Implement**

`NodeId` as `[u8; 16]` from the first 16 bytes of SHA-256 over the public key. `ClusterKey` wraps `SigningKey`. JWT with `jsonwebtoken` 12 and the `rust_crypto` feature, algorithm `EdDSA`, `exp` as a mandatory claim. Expiry check with 5 s tolerance against `SystemTime`, not `Instant`. `cluster_id` is compared after the signature check. `load_or_create` writes the seed atomically with `OpenOptions::mode(0o600)` (temporary file + rename).

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-core`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-core
git commit -m "feat(core): add node identity and join tokens"
```

---

### Task 3: Peer view with Cyclon shuffle

**Files:**
- Create: `crates/nodaric-membership/Cargo.toml`
- Create: `crates/nodaric-membership/src/lib.rs`
- Create: `crates/nodaric-membership/src/view.rs`
- Test: `crates/nodaric-membership/src/view.rs`

**Interfaces:**
- Produces: `PeerEntry { node_id: NodeId, public_key: String, addr: SocketAddr, weights: Weights, generation: u64 }`, `PeerView`, `ShuffleRequest`, `ShuffleResponse`.
- `PeerView::new(k: usize) -> Self`; `merge(&mut self, incoming: Vec<PeerEntry>)`; `len()`; `entries()`; `random_peer(&mut self, rng: &mut impl Rng) -> Option<PeerEntry>`; `shuffle_out(&mut self, rng) -> (PeerEntry, Vec<PeerEntry>)`; `shuffle_in(&mut self, sender: PeerEntry, incoming: Vec<PeerEntry>)`.
- `merge` drops entries with an invalid `node_id` or empty `public_key`; on the same ID with a different key the incoming entry is dropped, never replaces.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn merge_keeps_view_size_and_deduplicates() {
    // insert 12 peers, k = 8
    assert_eq!(view.len(), 8);
    assert_eq!(unique_ids(&view), 8);
}

#[test]
fn newer_generation_wins() {
    // same node, generation 1 and 5
    assert_eq!(view.entries()[0].generation, 5);
}

#[test]
fn same_id_with_new_key_is_rejected() {
    // incoming entry with identical NodeId, different PublicKey
    assert_eq!(view.entries()[0].public_key, old_key);
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-membership`
Expected: FAIL.

- [ ] **Step 3: Implement**

`merge` sorts by `generation` descending and keeps the first `k`. `shuffle_out` picks a random peer, removes it, and returns it plus half of the remaining entries. `shuffle_in` adds sender and entries via `merge`.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-membership`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-membership
git commit -m "feat(membership): add cyclon peer view"
```

---

### Task 4: T-Man ring ordering

**Files:**
- Create: `crates/nodaric-membership/src/topology.rs`
- Modify: `crates/nodaric-membership/src/lib.rs`
- Test: `crates/nodaric-membership/src/topology.rs`

**Interfaces:**
- Produces: `ring_pos(id: &NodeId) -> u64`; `ring_distance(a: u64, b: u64) -> u64`; `tman_select(self_id: &NodeId, peers: &[PeerEntry], k: usize) -> Vec<PeerEntry>`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn selects_half_predecessors_and_half_successors() {
    // 9 peers, k = 8: 4 preds, 4 succs, sorted by distance
    let selected = tman_select(&me, &peers, 8);
    assert_eq!(selected.len(), 8);
    assert!(is_half_split(&me, &selected));
}

#[test]
fn distance_wraps_around_the_ring() {
    assert_eq!(ring_distance(0, u64::MAX), 1);
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-membership topology::tests`
Expected: FAIL.

- [ ] **Step 3: Implement**

`ring_pos` = first 8-byte big-endian prefix of the node ID. `ring_distance = min(d, 2^64 - d)`. `tman_select` takes the `k/2` nearest predecessors and `k/2` nearest successors; with odd `k` the successor gets the remainder.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-membership`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-membership
git commit -m "feat(membership): add t-man ring selection"
```

---

### Task 5: Failure detector and dead-node cache

**Files:**
- Create: `crates/nodaric-membership/src/failure.rs`
- Modify: `crates/nodaric-membership/src/lib.rs`
- Test: `crates/nodaric-membership/src/failure.rs`

**Interfaces:**
- Produces: `PeerState`, `FailureDetector`, `DeadNodeCache`.
- `FailureDetector::new(timeout: Duration)`; `state(&self, id: &NodeId) -> PeerState`; `record_success(&mut self, id: &NodeId)`; `record_failure(&mut self, id: &NodeId, now: Instant) -> bool` (true = marked as dead).
- `DeadNodeCache::new(capacity: usize)`; `push(&mut self, id: NodeId, now: Instant)`; `due(&mut self, now: Instant, interval: Duration) -> Vec<NodeId>`; `remove(&mut self, id: &NodeId)`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn marks_peer_dead_after_timeout() {
    let mut fd = FailureDetector::new(Duration::from_secs(3));
    let t0 = Instant::now();
    fd.record_failure(&id, t0);
    assert_eq!(fd.state(&id), PeerState::Suspect);
    assert!(fd.record_failure(&id, t0 + Duration::from_secs(4)));
    assert_eq!(fd.state(&id), PeerState::Dead);
}

#[test]
fn dead_node_cache_is_fifo_and_bounded() {
    // 12 entries at capacity 10
    assert_eq!(cache.len(), 10);
    assert_eq!(cache.due(now, Duration::ZERO).len(), 10);
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-membership failure::tests`
Expected: FAIL.

- [ ] **Step 3: Implement**

State per peer: `Alive`, `Suspect { since }`, `Dead`. `record_failure` sets `Suspect` on the first failure; if `now - since >= timeout`, `Dead` is returned. `DeadNodeCache` as a `VecDeque` with fixed capacity, FIFO eviction.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-membership`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-membership
git commit -m "feat(membership): add failure detection and dead node cache"
```

---

### Task 6: Service composition with Shaku

**Files:**
- Create: `crates/nodaric-node/Cargo.toml`
- Create: `crates/nodaric-node/src/main.rs`
- Create: `crates/nodaric-node/src/composition.rs`
- Test: `crates/nodaric-node/src/composition.rs`

**Interfaces:**
- Produces: `Clock`, `ViewStore`, `SystemClock`, `SharedView`, `AppModule`.
- `Clock: Interface { fn now(&self) -> SystemTime }`; `ViewStore: Interface { fn snapshot(&self) -> Vec<PeerEntry>; fn merge(&self, incoming: Vec<PeerEntry>); fn writable(&self) -> bool }`.
- `AppModule` via `shaku::module!` with `SystemClock` and `SharedView`; `AppModule::builder().build()`.
- `SharedView::new(k: usize, self_entry: PeerEntry) -> Self`.
- Axum holds `Arc<AppModule>` in the state; components are injected as `Arc<dyn Clock>` and `Arc<dyn ViewStore>`. `FixedClock` is registered via `with_component_override::<dyn Clock>(Box::new(FixedClock::provide))`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn resolves_clock_from_module() {
    let module = AppModule::builder().build();
    assert!(module.resolve_ref::<dyn Clock>().now() <= SystemTime::now());
}

#[test]
fn component_override_replaces_clock() {
    let module = AppModule::builder()
        .with_component_override::<dyn Clock>(Box::new(FixedClock::provide))
        .build();
    assert_eq!(module.resolve_ref::<dyn Clock>().now(), fixed_system_time());
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node composition::tests`
Expected: FAIL.

- [ ] **Step 3: Implement**

`#[derive(Component)] #[shaku(interface = Clock)]` for `SystemClock`; `SharedView` holds `Arc<RwLock<PeerView>>` with `#[shaku(default)]`. `shaku::module!` declares both components. `writable()` returns `snapshot().len() >= 3` (in Plan 1; later replaced by replica health). `Clock::now()` returns `SystemTime::now()`, so JWT expiry and logs use the same time base.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): compose services with shaku"
```

---

### Task 7: Gossip HTTP API

**Files:**
- Create: `crates/nodaric-node/src/http.rs`
- Test: `crates/nodaric-node/src/http.rs`

**Interfaces:**
- Produces: `router(state: Arc<AppModule>) -> axum::Router`; `AppState { config: NodeConfig, identity: NodeIdentity, view: Arc<dyn ViewStore>, clock: Arc<dyn Clock> }`.
- `StatusResponse { node_id: String, cluster_id: String, version: String, uptime_s: u64, writable: bool, buckets: Option<u64>, objects: Option<u64>, capacity: Option<Capacity>, members: Vec<MemberInfo> }`.
- `Capacity { used_bytes: u64, free_bytes: u64 }`; `buckets`, `objects`, and `capacity` are `null` in Plan 1 because the data paths do not exist yet.
- `MemberInfo { node_id: String, addr: String, state: String, metadata_weight: u16, data_weight: u16 }`.
- Endpoints: `POST /v1/gossip/shuffle`, `GET /v1/status`, `GET /api/v1/status`, `POST /v1/join`.

- [ ] **Step 1: Write the failing tests**

```rust
#[tokio::test]
async fn status_lists_self_and_members() {
    let app = router(test_state());
    let res = app.oneshot(Request::get("/v1/status").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(body_json(res).await["members"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn join_with_invalid_token_is_forbidden() {
    // POST /v1/join {"token":"garbage"}
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node`
Expected: FAIL.

- [ ] **Step 3: Implement**

Four routes in `axum::Router`, `tower::ServiceExt` as a dev dependency. Join checks the token against `cluster.public_key` and answers with 403 and `{"error":"invalid_token"}` on error. The sender address comes from `axum::extract::ConnectInfo<SocketAddr>` resp. `into_make_service_with_connect_info`, not from the request body. The body delivers only the token. `writable` comes from `view.writable()`. `capacity` is filled via `statvfs` on `data_dir` if available; `buckets` and `objects` stay `null`.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): add gossip http api"
```

---

### Task 8: Node runtime with intervals

**Files:**
- Create: `crates/nodaric-node/src/runtime.rs`
- Modify: `crates/nodaric-node/src/main.rs`
- Test: `crates/nodaric-node/tests/two_nodes.rs`

**Interfaces:**
- Produces: `NodeHandle { node_id: NodeId, rpc_addr: SocketAddr, ui_addr: SocketAddr }`, `NodeHandle::shutdown(self)`.
- `pub async fn start(config: NodeConfig) -> Result<NodeHandle, NodeError>` reads the identity via `identity_path` itself.
- `pub async fn run(config: NodeConfig) -> Result<(), NodeError>` runs until SIGTERM/SIGINT; `start` uses the same setup and returns an abort handle.
- Intervals: Cyclon 4.9 s, T-Man 10 s, failure timeout 3 s.

- [ ] **Step 1: Write the failing test**

```rust
#[tokio::test]
async fn two_nodes_exchange_views() {
    let a = start(test_config("a", 0)).await.unwrap();
    let mut cfg_b = test_config("b", 0);
    cfg_b.cluster.seed = vec![a.rpc_addr];
    cfg_b.cluster.join_token = Some(valid_token_for("b"));
    let b = start(cfg_b).await.unwrap();
    wait_until(Duration::from_secs(15), || async {
        status(&b).await.members.len() == 2
    }).await;
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node --test two_nodes`
Expected: FAIL.

- [ ] **Step 3: Implement**

`start` binds both listeners (port 0 allowed), resolves `AppModule`, starts three `tokio::spawn` tasks with `tokio::time::interval`, and returns the real addresses. The peer entry uses `advertise_addr` with the actually bound port, not the remote address of the client. At start, a join with the configured `join_token` is attempted per seed. If the token is missing with seeds set, the start breaks off with `NodeError::MissingJoinToken`. `shutdown` cancels all tasks.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-node --test two_nodes`
Expected: PASS in under 20 s.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): add runtime with gossip intervals"
```

---

### Task 9: Three-node cluster and token mandate

**Files:**
- Test: `crates/nodaric-node/tests/three_nodes.rs`
- Modify: `crates/nodaric-node/src/http.rs`

- [ ] **Step 1: Write the failing test**

```rust
#[tokio::test]
async fn three_nodes_form_one_cluster() {
    // a starts, b and c join with a valid token
    // wait until all three see 3 members and writable == true
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node --test three_nodes`
Expected: FAIL.

- [ ] **Step 3: Implement**

The join handler adds the node to the view only after the token check and returns the current view. The new node takes over the view from the response. Joins with a foreign `cluster_id` are rejected.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-node --test three_nodes`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): require join token for cluster membership"
```

---

### Task 10: Failure, rejoin, and write lock

**Files:**
- Test: `crates/nodaric-node/tests/failure.rs`

- [ ] **Step 1: Write the failing test**

```rust
#[tokio::test]
async fn two_nodes_are_read_only_and_rejoin_restores_writes() {
    // 3 nodes, c.shutdown()
    // wait until a and b see only 2 (max 10 s)
    // assert status(a).writable == false
    // assert GET /v1/status still delivers 200
    // restart c with the same identity and a new token
    // wait until 3 are visible again and writable == true
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node --test failure`
Expected: FAIL.

- [ ] **Step 3: Implement**

After `record_failure` yields `Dead`, remove the peer from the view and put it into the dead-node cache; the cache checks every 10 s via `GET /v1/status`. Successful contact removes the entry and re-adds the peer. `writable` follows the member count.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-node --test failure`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): read-only degradation and rejoin"
```

---

### Task 11: React status page with CoreUI

**Files:**
- Create: `ui/package.json`, `ui/vite.config.ts`, `ui/index.html`
- Create: `ui/src/main.tsx`, `ui/src/App.tsx`, `ui/src/StatusTable.tsx`
- Create: `ui/src/StatusTable.test.tsx`
- Modify: `crates/nodaric-node/src/http.rs` (static delivery)

**Interfaces:**
- Produces: `StatusTable({ status }: { status: StatusResponse }) => JSX.Element`; `App` loads `/api/v1/status` every 5 s.
- The node serves `ui_dir` via `tower_http::services::ServeDir` with `.fallback(ServeFile::new(ui_dir.join("index.html")))`; `ServeFile` comes from tower-http 0.7.
- If `ui/dist/index.html` is missing, `/` answers `503` with the hint `npm run build`, not with a panic.

- [ ] **Step 1: Write the failing test**

```tsx
it("renders one row per member and the writable state", () => {
  render(<StatusTable status={sampleStatus} />);
  expect(screen.getAllByRole("row")).toHaveLength(4); // header + 3 nodes
  expect(screen.getByText("Writing locked")).toBeInTheDocument();
});
```

- [ ] **Step 2: Confirm the failure**

Run: `cd ui && npm install && npm test -- --run`
Expected: FAIL, component missing.

- [ ] **Step 3: Implement**

Vite project with React and `@coreui/react`. `StatusTable` uses `CTable`, `CTableHead`, `CTableRow`, `CTableHeaderCell`, `CTableBody`, `CTableDataCell`. `App` polls every 5 s and shows a `CBadge` for `writable`. `npm run build` produces `ui/dist`.

*(The asserted label was translated with the UI batch; the current UI text is the anchor.)*

- [ ] **Step 4: Tests green**

Run: `cd ui && npm test -- --run && npm run build`
Expected: PASS, `ui/dist/index.html` exists.

- [ ] **Step 5: Commit**

```bash
git add ui crates/nodaric-node
git commit -m "feat(ui): add react and coreui status page"
```

---

### Task 12: CLI

**Files:**
- Create: `crates/nodaric-node/src/cli.rs`
- Modify: `crates/nodaric-node/src/main.rs`
- Test: `crates/nodaric-node/src/cli.rs`

**Interfaces:**
- Produces: `Cli::parse()` with subcommands `node --config <path>`, `token create --cluster-key <path> --public-key <base64> --metadata <bps> --data <bps> --ttl <secs>`, `status --addr <socket>`. `token create` derives the node ID from the public key.

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn parses_node_subcommand() {
    let cli = Cli::try_parse_from(["nodaric", "node", "--config", "node.toml"]).unwrap();
    assert!(matches!(cli.command, Command::Node { .. }));
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node cli::tests`
Expected: FAIL.

- [ ] **Step 3: Implement**

Clap derive. `token create` reads the cluster key from a file and prints the JWT on stdout. `status` calls `GET /v1/status` and prints a table. `node` calls `run(config)`.

- [ ] **Step 4: Tests green**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): add cli for node, token and status"
```

---

### Task 13: Process E2E without Docker

**Files:**
- Create: `crates/nodaric-node/tests/e2e_process.rs`
- Create: `crates/nodaric-node/tests/support/process_cluster.rs`

**Interfaces:**
- Produces: `ProcessCluster::start(n: usize) -> Result<Self, Error>`; `stop_node(&mut self, index: usize)`; `status(index) -> StatusResponse`; `kill_all(&mut self)` via Drop.

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn three_processes_form_cluster_and_survive_restart() {
    let mut cluster = ProcessCluster::start(3).unwrap();
    cluster.wait_for_members(3, Duration::from_secs(20)).unwrap();
    cluster.stop_node(2);
    cluster.wait_for_writable(false, Duration::from_secs(10)).unwrap();
    cluster.restart_node(2);
    cluster.wait_for_writable(true, Duration::from_secs(20)).unwrap();
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-node --test e2e_process`
Expected: FAIL, test support missing.

- [ ] **Step 3: Implement**

The runner uses `env!("CARGO_BIN_EXE_nodaric-node")`, creates temporary data directories and TOML files with free ports (via `TcpListener::bind("127.0.0.1:0")`), starts `std::process::Command`, and polls `GET /v1/status`. `stop_node` sends `kill()`; `restart_node` uses the same data directory and thus the same identity. No Docker, no Compose.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-node --test e2e_process`
Expected: PASS in under 60 s.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "test: add process e2e without docker"
```

---

### Task 14: Consensus group for configuration

**Files:**
- Create: `crates/nodaric-config/Cargo.toml`
- Create: `crates/nodaric-config/src/lib.rs`
- Test: `crates/nodaric-config/src/lib.rs`

**Interfaces:**
- Produces: `ConfigGroup::bootstrap(members: [NodeId; 3]) -> Result<Self, ConfigError>`; `ConfigGroup::shard_map(&self) -> ShardMap`; `ConfigGroup::join(&mut self, entry: PeerEntry) -> Result<(), ConfigError>`.
- Uses `openraft 0.10`; `openraft-multi 0.10` comes with the shard groups in the metadata plan. The config group is the single source for shard map and bucket register.
- `ShardMap = BTreeMap<Vec<u8>, ShardAssignment>` with `ShardAssignment { shard_id: u64, replicas: [NodeId; 3] }`. Entry keys are range start keys in the object keyspace, never node IDs.

- [ ] **Step 1: Write the failing test**

```rust
#[tokio::test]
async fn join_is_only_visible_after_commit() {
    let group = ConfigGroup::bootstrap([a, b, c]).await.unwrap();
    assert!(!group.shard_map().contains(&new_node));
    group.join(new_entry).await.unwrap();
    assert!(group.shard_map().contains(&new_node));
}
```

- [ ] **Step 2: Confirm the failure**

Run: `cargo test -p nodaric-config`
Expected: FAIL.

- [ ] **Step 3: Implement**

One Raft group over three nodes, in-memory log and state machine first; persistent storage comes in the metadata plan. `ShardMap` is a sorted list of range boundaries over the keyspace (not over node IDs). `join` writes an entry and returns only after commit.

- [ ] **Step 4: Tests green**

Run: `cargo test -p nodaric-config`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-config
git commit -m "feat(config): add raft-backed shard map"
```

---

## Completion criteria

After Task 14, Plan 1 counts as fulfilled when:

1. `cargo test` in the workspace is green and `cd ui && npm install && npm test -- --run` is green.
2. Three node instances on one machine form a cluster and the status page shows three members.
3. A hard-killed process disappears from the perspective of the others within at most 10 s;
   the remaining two report `writable = false`, reads keep working.
4. A restart with a valid token results in three members and `writable = true` again.
5. A join with an expired or forged token fails with 403.
6. `cargo test --test e2e_process` starts, stops, and restarts three real processes.
7. The shard map comes from the Raft group, not from gossip.

Next plans: metadata (ordered keyspace, shard splits, snapshots) and S3/chunks.

## E2E without Docker

The integration tests in Tasks 8–10 start three node instances in the same process with real
HTTP calls. The process E2E in Task 13 uses real binaries and real data directories.
Both run without Docker Compose and without testcontainers. The decision is deliberate:
no container setup as long as the tests check the same states.
