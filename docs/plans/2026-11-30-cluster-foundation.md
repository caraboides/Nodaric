# Nodaric — Plan 1: Cluster Foundation

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ein startbarer Nodaric-Node mit Identität, Join-Token, Gossip-Mitgliedschaft (Cyclon + T-Man), Failure Detection, Schreibfreigabe-Status und React-Statusoberfläche.

**Architecture:** Rust-Workspace mit vier Crates (`nodaric-core`, `nodaric-membership`, `nodaric-config`, `nodaric-node`). Services werden über Shaku verdrahtet. Knoten sprechen HTTP/JSON auf Port 9001; die Oberfläche läuft auf 8090 und ist eine React-SPA mit CoreUI. Shard-Map und Bucket-Register liegen in einer OpenRaft-Gruppe.

**Tech Stack:** Rust 2021 (min. 1.88), tokio 1, axum 0.8, tower-http 0.7, reqwest 0.12, serde 1, ed25519-dalek 3, jsonwebtoken 12 mit `rust_crypto`, rand 0.8, sha2 0.10, shaku 0.6, shaku_axum 0.6, clap 4, tracing 0.1, thiserror 1. Frontend: React 18, CoreUI React, Vite, Vitest. Kein Docker, keine testcontainers.

**Spec:** `docs/design.md`

## Global Constraints

- Mindestgrösse des Clusters: 3 Nodes. Weniger wird abgelehnt, nicht unterstützt.
- Alle Nodes vertrauen einander; Zugang nur über gültiges Join-Token.
- Join-Token: JWT, Ed25519-signiert, mit Ablaufzeit.
- Gewichte: `metadata + data == 10000` (Basispunkte), beide `0..=10000`.
- Schreiben nur, wenn alle Replikate erreichbar sind; Lesen braucht eine Mehrheit.
  Bei 2 erreichbaren Nodes antworten Schreibpfade mit `503`, Lesepfade funktionieren.
- Node-RPC auf Port 9001, Webinterface auf 8090, S3 später auf 9000.
- Abhängigkeiten werden über Shaku komponiert, nicht als globale Singletons.
- E2E läuft ohne Docker: drei Node-Instanzen im selben Prozess, plus ein Prozess-Runner für die CLI.
- Betrieb im LAN; keine NAT-Traversierung.
- Shard-Grenzen liegen im Keyspace, nicht im Ring der Node-IDs.
- Dokumentation und Kommentare auf Deutsch, Bezeichner im Code auf Englisch.

## Review Focus

- **Abgelaufenes Token** darf keinen Beitritt erlauben, auch nicht bei kleiner Uhrabweichung.
- **Gefälschtes Token** (Signatur, Payload, Cluster-ID) muss mit 403 abgelehnt werden.
- **Doppelte Node-ID mit anderem Schlüssel** darf den bestehenden Eintrag nicht überschreiben.
- **Port belegt** muss beim Start eine klare Fehlermeldung erzeugen, keinen Panic.
- **Zwei erreichbare Nodes** müssen `writable = false` melden, während `GET /v1/status` und
  spätere Lesezugriffe weiterlaufen.

---

### Task 1: Workspace und Konfiguration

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
- `advertise_addr` ist die Adresse, unter der andere Nodes diesen Node erreichen; der Peer-Port wird nach dem Binden darauf gesetzt.

- [ ] **Step 1: Failing test schreiben**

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

- [ ] **Step 2: Test laufen lassen, Fehlschlag bestätigen**

Run: `cargo test -p nodaric-core config::tests::rejects_weights_that_do_not_sum_to_10000`
Expected: FAIL, `NodeConfig` nicht definiert.

- [ ] **Step 3: Implementieren**

`Weights { metadata: u16, data: u16 }`, `validate` prüft Summe 10000 und Bereich. `NodeConfig` mit `serde::Deserialize`, `from_toml_str` nutzt `toml`. `ConfigError` als `thiserror`-Enum mit `InvalidWeights { metadata, data }` und `Parse(String)`. Defaults: `ui_dir = "ui/dist"`.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-core`
Expected: PASS, 2 Tests.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml crates/nodaric-core
git commit -m "feat(core): add node configuration"
```

---

### Task 2: Node-Identität und Join-Token

**Files:**
- Create: `crates/nodaric-core/src/identity.rs`
- Create: `crates/nodaric-core/src/join.rs`
- Modify: `crates/nodaric-core/src/lib.rs`
- Test: `crates/nodaric-core/src/join.rs`

**Interfaces:**
- Produces: `NodeId`, `NodeIdentity`, `ClusterKey`, `JoinClaims`, `JoinToken`.
- `NodeIdentity::generate() -> Self`; `NodeIdentity::public_key(&self) -> VerifyingKey`; `NodeIdentity::node_id(&self) -> NodeId`.
- `NodeIdentity::load_or_create(path: &Path) -> Result<Self, IdentityError>` liest einen 32-Byte-Seed und legt ihn mit `0600` an, falls die Datei fehlt.
- `NodeId::from_public_key(&VerifyingKey) -> NodeId`; `Display`/`FromStr` als 32 Hex-Zeichen.
- `JoinToken::issue(&ClusterKey, JoinClaims) -> Result<String, JoinError>`; `JoinToken::verify(token: &str, key: &VerifyingKey, cluster_id: &str) -> Result<JoinClaims, JoinError>`.
- `JoinClaims { cluster_id: String, node_id: NodeId, public_key: String, weights: Weights, exp: u64 }`.
- `verify` prüft zusätzlich `claims.node_id == NodeId::from_public_key(claims.public_key)`.

- [ ] **Step 1: Failing tests schreiben**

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

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-core join::tests`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

`NodeId` als `[u8; 16]` aus den ersten 16 Bytes von SHA-256 über den Public Key. `ClusterKey` umschliesst `SigningKey`. JWT mit `jsonwebtoken` 12 und `rust_crypto`-Feature, Algorithmus `EdDSA`, `exp` als Pflicht-Claim. Ablaufprüfung mit 5 s Toleranz gegen `SystemTime`, nicht `Instant`. `cluster_id` wird nach der Signaturprüfung verglichen. `load_or_create` schreibt den Seed mit `OpenOptions::mode(0o600)` atomar (temporäre Datei + rename).

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-core`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-core
git commit -m "feat(core): add node identity and join tokens"
```

---

### Task 3: Peer-View mit Cyclon-Shuffle

**Files:**
- Create: `crates/nodaric-membership/Cargo.toml`
- Create: `crates/nodaric-membership/src/lib.rs`
- Create: `crates/nodaric-membership/src/view.rs`
- Test: `crates/nodaric-membership/src/view.rs`

**Interfaces:**
- Produces: `PeerEntry { node_id: NodeId, public_key: String, addr: SocketAddr, weights: Weights, generation: u64 }`, `PeerView`, `ShuffleRequest`, `ShuffleResponse`.
- `PeerView::new(k: usize) -> Self`; `merge(&mut self, incoming: Vec<PeerEntry>)`; `len()`; `entries()`; `random_peer(&mut self, rng: &mut impl Rng) -> Option<PeerEntry>`; `shuffle_out(&mut self, rng) -> (PeerEntry, Vec<PeerEntry>)`; `shuffle_in(&mut self, sender: PeerEntry, incoming: Vec<PeerEntry>)`.
- `merge` verwirft Einträge mit ungültigem `node_id` oder leerem `public_key`; bei gleicher ID und anderem Schlüssel wird der eingehende Eintrag verworfen, nie ersetzt.

- [ ] **Step 1: Failing tests schreiben**

```rust
#[test]
fn merge_keeps_view_size_and_deduplicates() {
    // 12 Peers einfügen, k = 8
    assert_eq!(view.len(), 8);
    assert_eq!(unique_ids(&view), 8);
}

#[test]
fn newer_generation_wins() {
    // gleicher Node, generation 1 und 5
    assert_eq!(view.entries()[0].generation, 5);
}

#[test]
fn same_id_with_new_key_is_rejected() {
    // eingehender Eintrag mit identischer NodeId, anderem PublicKey
    assert_eq!(view.entries()[0].public_key, old_key);
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-membership`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

`merge` sortiert nach `generation` absteigend und behält die ersten `k`. `shuffle_out` wählt einen zufälligen Peer, entfernt ihn, gibt ihn plus die Hälfte der restlichen Einträge zurück. `shuffle_in` fügt Sender und Einträge über `merge` ein.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-membership`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-membership
git commit -m "feat(membership): add cyclon peer view"
```

---

### Task 4: T-Man-Ringordnung

**Files:**
- Create: `crates/nodaric-membership/src/topology.rs`
- Modify: `crates/nodaric-membership/src/lib.rs`
- Test: `crates/nodaric-membership/src/topology.rs`

**Interfaces:**
- Produces: `ring_pos(id: &NodeId) -> u64`; `ring_distance(a: u64, b: u64) -> u64`; `tman_select(self_id: &NodeId, peers: &[PeerEntry], k: usize) -> Vec<PeerEntry>`.

- [ ] **Step 1: Failing tests schreiben**

```rust
#[test]
fn selects_half_predecessors_and_half_successors() {
    // 9 Peers, k = 8: 4 preds, 4 succs, sortiert nach Distanz
    let selected = tman_select(&me, &peers, 8);
    assert_eq!(selected.len(), 8);
    assert!(is_half_split(&me, &selected));
}

#[test]
fn distance_wraps_around_the_ring() {
    assert_eq!(ring_distance(0, u64::MAX), 1);
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-membership topology::tests`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

`ring_pos` = erstes 8-Byte-Big-Endian-Prefix der Node-ID. `ring_distance = min(d, 2^64 - d)`. `tman_select` nimmt die `k/2` nächsten Vorgänger und `k/2` nächsten Nachfolger; bei ungeradem `k` bekommt der Successor den Rest.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-membership`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-membership
git commit -m "feat(membership): add t-man ring selection"
```

---

### Task 5: Failure Detector und Dead-Node-Cache

**Files:**
- Create: `crates/nodaric-membership/src/failure.rs`
- Modify: `crates/nodaric-membership/src/lib.rs`
- Test: `crates/nodaric-membership/src/failure.rs`

**Interfaces:**
- Produces: `PeerState`, `FailureDetector`, `DeadNodeCache`.
- `FailureDetector::new(timeout: Duration)`; `state(&self, id: &NodeId) -> PeerState`; `record_success(&mut self, id: &NodeId)`; `record_failure(&mut self, id: &NodeId, now: Instant) -> bool` (true = als tot markiert).
- `DeadNodeCache::new(capacity: usize)`; `push(&mut self, id: NodeId, now: Instant)`; `due(&mut self, now: Instant, interval: Duration) -> Vec<NodeId>`; `remove(&mut self, id: &NodeId)`.

- [ ] **Step 1: Failing tests schreiben**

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
    // 12 Einträge bei capacity 10
    assert_eq!(cache.len(), 10);
    assert_eq!(cache.due(now, Duration::ZERO).len(), 10);
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-membership failure::tests`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

Zustand pro Peer: `Alive`, `Suspect { since }`, `Dead`. `record_failure` setzt beim ersten Fehlschlag `Suspect`; liegt `now - since >= timeout`, wird `Dead` zurückgegeben. `DeadNodeCache` als `VecDeque` mit fester Kapazität, FIFO-Verdrängung.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-membership`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-membership
git commit -m "feat(membership): add failure detection and dead node cache"
```

---

### Task 6: Service-Komposition mit Shaku

**Files:**
- Create: `crates/nodaric-node/Cargo.toml`
- Create: `crates/nodaric-node/src/main.rs`
- Create: `crates/nodaric-node/src/composition.rs`
- Test: `crates/nodaric-node/src/composition.rs`

**Interfaces:**
- Produces: `Clock`, `ViewStore`, `SystemClock`, `SharedView`, `AppModule`.
- `Clock: Interface { fn now(&self) -> SystemTime }`; `ViewStore: Interface { fn snapshot(&self) -> Vec<PeerEntry>; fn merge(&self, incoming: Vec<PeerEntry>); fn writable(&self) -> bool }`.
- `AppModule` per `shaku::module!` mit `SystemClock` und `SharedView`; `AppModule::builder().build()`.
- `SharedView::new(k: usize, self_entry: PeerEntry) -> Self`.
- Axum hält `Arc<AppModule>` im State; Komponenten werden als `Arc<dyn Clock>` bzw. `Arc<dyn ViewStore>` injiziert. `FixedClock` wird per `with_component_override::<dyn Clock>(Box::new(FixedClock::provide))` registriert.

- [ ] **Step 1: Failing tests schreiben**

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

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node composition::tests`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

`#[derive(Component)] #[shaku(interface = Clock)]` für `SystemClock`; `SharedView` hält `Arc<RwLock<PeerView>>` mit `#[shaku(default)]`. `shaku::module!` deklariert beide Komponenten. `writable()` liefert `snapshot().len() >= 3` (in Plan 1; später ersetzt durch Replikat-Health). `Clock::now()` liefert `SystemTime::now()`, damit JWT-Ablauf und Logs dieselbe Zeitbasis nutzen.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): compose services with shaku"
```

---

### Task 7: Gossip-HTTP-API

**Files:**
- Create: `crates/nodaric-node/src/http.rs`
- Test: `crates/nodaric-node/src/http.rs`

**Interfaces:**
- Produces: `router(state: Arc<AppModule>) -> axum::Router`; `AppState { config: NodeConfig, identity: NodeIdentity, view: Arc<dyn ViewStore>, clock: Arc<dyn Clock> }`.
- `StatusResponse { node_id: String, cluster_id: String, version: String, uptime_s: u64, writable: bool, buckets: Option<u64>, objects: Option<u64>, capacity: Option<Capacity>, members: Vec<MemberInfo> }`.
- `Capacity { used_bytes: u64, free_bytes: u64 }`; `buckets`, `objects` und `capacity` sind in Plan 1 `null`, weil die Datenpfade noch fehlen.
- `MemberInfo { node_id: String, addr: String, state: String, metadata_weight: u16, data_weight: u16 }`.
- Endpunkte: `POST /v1/gossip/shuffle`, `GET /v1/status`, `GET /api/v1/status`, `POST /v1/join`.

- [ ] **Step 1: Failing tests schreiben**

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

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

Vier Routen in `axum::Router`, `tower::ServiceExt` als Dev-Dependency. Join prüft Token gegen `cluster.public_key` und antwortet bei Fehler mit 403 und `{"error":"invalid_token"}`. Die Absender-Adresse kommt aus `axum::extract::ConnectInfo<SocketAddr>` bzw. `into_make_service_with_connect_info`, nicht aus dem Request-Body. Der Body liefert nur den Token. `writable` kommt aus `view.writable()`. `capacity` wird über `statvfs` auf `data_dir` gefüllt, falls verfügbar; `buckets` und `objects` bleiben `null`.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-node`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): add gossip http api"
```

---

### Task 8: Node-Runtime mit Intervallen

**Files:**
- Create: `crates/nodaric-node/src/runtime.rs`
- Modify: `crates/nodaric-node/src/main.rs`
- Test: `crates/nodaric-node/tests/two_nodes.rs`

**Interfaces:**
- Produces: `NodeHandle { node_id: NodeId, rpc_addr: SocketAddr, ui_addr: SocketAddr }`, `NodeHandle::shutdown(self)`.
- `pub async fn start(config: NodeConfig) -> Result<NodeHandle, NodeError>` liest die Identität über `identity_path` selbst.
- `pub async fn run(config: NodeConfig) -> Result<(), NodeError>` läuft bis SIGTERM/SIGINT; `start` nutzt denselben Aufbau und gibt einen Abbruch-Handle zurück.
- Intervalle: Cyclon 4,9 s, T-Man 10 s, Failure-Timeout 3 s.

- [ ] **Step 1: Failing test schreiben**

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

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node --test two_nodes`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

`start` bindet beide Listener (Port 0 erlaubt), löst `AppModule` auf, startet drei `tokio::spawn`-Tasks mit `tokio::time::interval` und gibt echte Adressen zurück. Der Peer-Eintrag nutzt `advertise_addr` mit dem tatsächlich gebundenen Port, nicht die Remote-Adresse des Clients. Beim Start wird pro Seed ein Join mit dem konfigurierten `join_token` versucht. Fehlt das Token bei gesetzten Seeds, bricht der Start mit `NodeError::MissingJoinToken` ab. `shutdown` bricht alle Tasks ab.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-node --test two_nodes`
Expected: PASS in unter 20 s.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): add runtime with gossip intervals"
```

---

### Task 9: Dreier-Cluster und Token-Pflicht

**Files:**
- Test: `crates/nodaric-node/tests/three_nodes.rs`
- Modify: `crates/nodaric-node/src/http.rs`

- [ ] **Step 1: Failing test schreiben**

```rust
#[tokio::test]
async fn three_nodes_form_one_cluster() {
    // a startet, b und c joinen mit gültigem Token
    // warte bis alle drei 3 Mitglieder sehen und writable == true
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node --test three_nodes`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

Join-Handler fügt den Node erst nach Token-Prüfung zur View hinzu und gibt die aktuelle View zurück. Der neue Node übernimmt die View aus der Antwort. Beitritte mit fremder `cluster_id` werden abgelehnt.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-node --test three_nodes`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): require join token for cluster membership"
```

---

### Task 10: Ausfall, Wiedereintritt und Schreibsperre

**Files:**
- Test: `crates/nodaric-node/tests/failure.rs`

- [ ] **Step 1: Failing test schreiben**

```rust
#[tokio::test]
async fn two_nodes_are_read_only_and_rejoin_restores_writes() {
    // 3 Nodes, c.shutdown()
    // warte bis a und b nur 2 sehen (max 10 s)
    // assert status(a).writable == false
    // assert GET /v1/status weiterhin 200 liefert
    // c mit gleicher Identität und neuem Token neu starten
    // warte bis wieder 3 sichtbar sind und writable == true
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node --test failure`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

Nach `record_failure` mit `Dead` den Peer aus der View entfernen und in den Dead-Node-Cache legen; der Cache prüft alle 10 s per `GET /v1/status`. Erfolgreicher Kontakt entfernt den Eintrag und fügt den Peer wieder ein. `writable` folgt der Mitgliederzahl.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-node --test failure`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): read-only degradation and rejoin"
```

---

### Task 11: React-Statusseite mit CoreUI

**Files:**
- Create: `ui/package.json`, `ui/vite.config.ts`, `ui/index.html`
- Create: `ui/src/main.tsx`, `ui/src/App.tsx`, `ui/src/StatusTable.tsx`
- Create: `ui/src/StatusTable.test.tsx`
- Modify: `crates/nodaric-node/src/http.rs` (statische Auslieferung)

**Interfaces:**
- Produces: `StatusTable({ status }: { status: StatusResponse }) => JSX.Element`; `App` lädt `/api/v1/status` alle 5 s.
- Node liefert `ui_dir` über `tower_http::services::ServeDir` mit `.fallback(ServeFile::new(ui_dir.join("index.html")))` aus; `ServeFile` kommt aus tower-http 0.7.
- Fehlt `ui/dist/index.html`, antwortet `/` mit `503` und dem Hinweis `npm run build`, nicht mit einem Panic.

- [ ] **Step 1: Failing test schreiben**

```tsx
it("renders one row per member and the writable state", () => {
  render(<StatusTable status={sampleStatus} />);
  expect(screen.getAllByRole("row")).toHaveLength(4); // Header + 3 Nodes
  expect(screen.getByText("Schreiben gesperrt")).toBeInTheDocument();
});
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cd ui && npm install && npm test -- --run`
Expected: FAIL, Komponente fehlt.

- [ ] **Step 3: Implementieren**

Vite-Projekt mit React und `@coreui/react`. `StatusTable` nutzt `CTable`, `CTableHead`, `CTableRow`, `CTableHeaderCell`, `CTableBody`, `CTableDataCell`. `App` pollt alle 5 s und zeigt `CBadge` für `writable`. `npm run build` erzeugt `ui/dist`.

- [ ] **Step 4: Tests grün**

Run: `cd ui && npm test -- --run && npm run build`
Expected: PASS, `ui/dist/index.html` existiert.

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
- Produces: `Cli::parse()` mit Subcommands `node --config <path>`, `token create --cluster-key <path> --public-key <base64> --metadata <bps> --data <bps> --ttl <secs>`, `status --addr <socket>`. `token create` leitet die Node-ID aus dem Public Key ab.

- [ ] **Step 1: Failing test schreiben**

```rust
#[test]
fn parses_node_subcommand() {
    let cli = Cli::try_parse_from(["nodaric", "node", "--config", "node.toml"]).unwrap();
    assert!(matches!(cli.command, Command::Node { .. }));
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node cli::tests`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

Clap-Derive. `token create` liest den Cluster-Schlüssel aus einer Datei, gibt das JWT auf stdout aus. `status` ruft `GET /v1/status` und druckt eine Tabelle. `node` ruft `run(config)` auf.

- [ ] **Step 4: Tests grün**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "feat(node): add cli for node, token and status"
```

---

### Task 13: Prozess-E2E ohne Docker

**Files:**
- Create: `crates/nodaric-node/tests/e2e_process.rs`
- Create: `crates/nodaric-node/tests/support/process_cluster.rs`

**Interfaces:**
- Produces: `ProcessCluster::start(n: usize) -> Result<Self, Error>`; `stop_node(&mut self, index: usize)`; `status(index) -> StatusResponse`; `kill_all(&mut self)` via Drop.

- [ ] **Step 1: Failing test schreiben**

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

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-node --test e2e_process`
Expected: FAIL, Test-Support fehlt.

- [ ] **Step 3: Implementieren**

Der Runner nutzt `env!("CARGO_BIN_EXE_nodaric-node")`, erzeugt temporäre Datenverzeichnisse und TOML-Dateien mit freien Ports (per `TcpListener::bind("127.0.0.1:0")`), startet `std::process::Command` und pollt `GET /v1/status`. `stop_node` sendet `kill()`; `restart_node` nutzt dasselbe Datenverzeichnis und damit dieselbe Identität. Kein Docker, kein Compose.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-node --test e2e_process`
Expected: PASS in unter 60 s.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-node
git commit -m "test: add process e2e without docker"
```

---

### Task 14: Konsens-Gruppe für Konfiguration

**Files:**
- Create: `crates/nodaric-config/Cargo.toml`
- Create: `crates/nodaric-config/src/lib.rs`
- Test: `crates/nodaric-config/src/lib.rs`

**Interfaces:**
- Produces: `ConfigGroup::bootstrap(members: [NodeId; 3]) -> Result<Self, ConfigError>`; `ConfigGroup::shard_map(&self) -> ShardMap`; `ConfigGroup::join(&mut self, entry: PeerEntry) -> Result<(), ConfigError>`.
- Verwendet `openraft 0.10`; `openraft-multi 0.10` kommt mit den Shard-Gruppen im Metadaten-Plan. Die Config-Gruppe ist die einzige Quelle für Shard-Map und Bucket-Register.
- `ShardMap = BTreeMap<Vec<u8>, ShardAssignment>` mit `ShardAssignment { shard_id: u64, replicas: [NodeId; 3] }`. Eintragsschlüssel sind Range-Start-Keys im Objekt-Keyspace, nie Node-IDs.

- [ ] **Step 1: Failing test schreiben**

```rust
#[tokio::test]
async fn join_is_only_visible_after_commit() {
    let group = ConfigGroup::bootstrap([a, b, c]).await.unwrap();
    assert!(!group.shard_map().contains(&new_node));
    group.join(new_entry).await.unwrap();
    assert!(group.shard_map().contains(&new_node));
}
```

- [ ] **Step 2: Fehlschlag bestätigen**

Run: `cargo test -p nodaric-config`
Expected: FAIL.

- [ ] **Step 3: Implementieren**

Eine Raft-Gruppe über drei Nodes, In-Memory-Log und -State-Machine zunächst; persistente Speicherung kommt im Metadaten-Plan. `ShardMap` ist eine sortierte Liste von Range-Grenzen über den Keyspace (nicht über Node-IDs). `join` schreibt einen Eintrag und kehrt erst nach Commit zurück.

- [ ] **Step 4: Tests grün**

Run: `cargo test -p nodaric-config`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/nodaric-config
git commit -m "feat(config): add raft-backed shard map"
```

---

## Abschluss

Nach Task 14 gilt Plan 1 als erfüllt, wenn:

1. `cargo test` im Workspace grün ist und `cd ui && npm install && npm test -- --run` grün ist.
2. Drei Node-Instanzen auf einem Rechner bilden einen Cluster und die Statusseite zeigt drei Mitglieder.
3. Ein hart beendeter Prozess nach spätestens 10 s aus der Sicht der anderen verschwindet;
   die verbleibenden zwei melden `writable = false`, Lesen funktioniert weiter.
4. Ein Neustart mit gültigem Token wieder drei Mitglieder und `writable = true` ergibt.
5. Ein Join mit abgelaufenem oder gefälschtem Token mit 403 scheitert.
6. `cargo test --test e2e_process` drei echte Prozesse startet, stoppt und neu startet.
7. Die Shard-Map kommt aus der Raft-Gruppe, nicht aus dem Gossip.

Nächste Pläne: Metadaten (geordneter Keyspace, Shard-Splits, Snapshots) und S3/Chunks.

## E2E ohne Docker

Die Integrationstests in Task 8–10 starten drei Node-Instanzen im selben Prozess mit echten
HTTP-Aufrufen. Der Prozess-E2E in Task 13 nutzt echte Binaries und echte Datenverzeichnisse.
Beides läuft ohne Docker-Compose und ohne testcontainers. Die Entscheidung ist bewusst:
kein Container-Setup, solange die Tests dieselben Zustände prüfen.