# Nodaric — Plan 2: Metadaten-Ebene (Multi-Raft, Range-Shards, Split)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Metadaten (Bucket-Register + Objekt-Einträge) laufen über Range-Shards mit je einer OpenRaft-Gruppe über echte Node-Prozesse; persistenter Log+State-Machine (redb); Split inklusive Fencing; interne JSON-API `/v1/meta/*`.

**Architecture:** Neues Crate `nodaric-store` (redb-Zugriff), `nodaric-raftbase` (persistenter LogStore, HTTP-Transport, Typ-Helfer), `nodaric-meta` (Shard-Gruppen + MetaService). `nodaric-config` wird auf HTTP-Transport + redb umgestellt und erhält ShardMap/Bucket-Register. Nodes betreiben einen einzigen HTTP-Listener (RPC 9001) für Gossip, Meta-API und Raft-Routes.

**Tech Stack:** rust 2021 (≥1.88), openraft 0.10, openraft-multi NICHT als Dependency (nur Muster), redb 2, axum 0.8, reqwest 0.13, tokio 1, serde/serde_json, thiserror 1. Test-Fixtures: tempfile.

**Spec:** `docs/design-plan2-metadata.md` (Regien: `docs/design.md`)

## Global Constraints

- Schreib-Antwort erst nach apply+fsync auf allen 3 Replikaten; Timeout 2 s → 503. Commit braucht Mehrheit; niemals im unterreplizierten Zustand committen.
- `NodeId` überall 16 Bytes (Wrapper mit Ord/Hash/Display/Serde); keine u64-Ableitungen.
- Config-Gruppe und jede Shard-Gruppe: 3 Replikate; initiale Config-Mitglieder = die ersten drei Nodes, Bootstrapper = niedrigste Node-ID, `initialize()` genau einmal (is_initialized-Check).
- Join-Reihenfolge: erst Config-Commit, dann Gossip-Merge.
- Ein redb-Writer pro Datei; Apply-Pipelines laufen in einem Writer-Task mit Queue davor.
- Raft-Routes unter `/raft/{group_id}/...` auf dem RPC-Listener; Meta-API unter `/v1/meta/...`.
- E2E ohne Docker (Prozesse im Test bzw. echte Prozesse); Kommentare/Docs Deutsch, Bezeichner Englisch.
- Fencing: Shard-Einträge tragen `epoch` (monoton); Gruppe antwortet 570 `not_shard_owner` bei Key ausserhalb der eigenen Range oder falscher epoch-Version.

## Review Focus

- **503 nach Timeout ist ein möglicher Fehlschlag-Commit:** Client darf nicht sicher „nicht geschrieben" ableiten; Test: alle-applied-Timeout → 503, Wert ist aber nach Rejoin sichtbar → Verhalten dokumentieren und PUT als idempotent (gleicher Key/Wert) testen.
- **Stale ShardMap beim Client:** Write gegen verengte Mutter-Range muss 570 liefern und nach Refetch korrekt rechts landen (kein doppelter/silent verlorener Write).
- **Split-Abbruch:** Timeout/Node-Kill während Quiesce hinterlässt keine halbe Map (Config enthält nur ungeteilten Shard; Orphan wird weg-GC't).
- **Snapshot-Retry:** abgebrochener Snapshot-Transfer darf die Ziel-Gruppe nicht korrumpieren (Staging-Datei pro Transfer).
- **Read-your-writes über Redirect:** put an Follow → Forward an Leader → get am selben Node muss den Wert sehen.

---

### Task 1: Crate nodaric-store (redb-Zugriff)

**Files:**
- Create: `crates/nodaric-store/Cargo.toml`, `crates/nodaric-store/src/lib.rs`
- Modify: root `Cargo.toml` (members, workspace dep `redb = "2"`)

**Interfaces:**
- Produces: `Store { db: redb::Database }`; `Store::open(path: &Path) -> Result<Store, store::Error>`; `Store::writer(&self) -> Result<redb::WriteTransaction, Error>`; `Store::reader(&self) -> Result<redb::ReadTransaction, Error>`; Table-Definitionen als `redb::TableDefinition<u128, ...>`-Typalias `LOG_TABLE: TableDefinition<&[u8], &[u8]>` (Schlüssel = group(8B)+index(8B)), `SM_TABLE`, `META_TABLE(name: &str)` dynamisch via Präfix im Schlüssel.
- Alle Raft-Tabellen präfixiert: `key = group_id(8) ++ inner`.

- [x] **Step 1:** Unit-Test `roundtrip_log_rows`: open(tempfile), 3 Zeilen schreiben (group 1), range-scan group 1 liefert 3, group 2 liefert 0.
- [x] **Step 2:** `cargo test -p nodaric-store` → FAIL.
- [x] **Step 3:** Implementieren; fsync über `tx.commit()`; kein WAL extra (redb).
- [x] **Step 4:** Test grün.
- [x] **Step 5:** Commit `feat(store): add redb access layer`.

---

### Task 2: NodeId/Typ-Basis in nodaric-raftbase

**Files:**
- Create: `crates/nodaric-raftbase/Cargo.toml`, `src/lib.rs`, `src/types.rs`
- Modify: root `Cargo.toml` (member, deps `openraft = "0.10"`)

**Interfaces:**
- Produces: `NodeId(pub [u8;16])` mit `Ord/Hash/Display(hex)/FromStr/Serde`; `NodeInfo { addr: String }` (serde, Clone); `GroupId(pub u64)` = u64 BE aus BLAKE3(range-start-Bytes)[..8]; `fn group_id_for_range(start: &[u8]) -> GroupId`; `fn openraft_node_id(n: &NodeId) -> u64` nur für Anzeige/Stats (dokumentiert, nicht für Identität).
- `C::NodeId = NodeId`, `C::Node = NodeInfo` als Konventions-Kommentar.

- [x] **Step 1:** Test `node_id_roundtrip_hex`, `group_id_is_stable_and_range_order` (start A<B ⇒ group_ids unterschiedlich; Determinismus).
- [x] **Step 2–5:** RED → implementieren → GREEN → Commit `feat(raftbase): add node and group identity types`.

---

### Task 3: Persistenter RaftLogStore auf nodaric-store

**Files:**
- Create: `crates/nodaric-raftbase/src/log_store.rs`
- Modify: `src/lib.rs`

**Interfaces:**
- Produces: `LogStore<C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>> { store: Arc<Store> }` implementiert `RaftLogStorage<C>` + `RaftLogReader<C>`; `type LogReader = LogStore<C>`; Serialisierung: Entry per `serde_json` (Feature `serde` von openraft aktiv).
- Tabellen: `LOG(group, index)`, `STATE(group) -> {last_purged, committed, vote}`.

- [x] **Step 1:** Test `suite_passes`: `openraft::testing::log::Suite::test_all(StoreBuilder)` mit temporärer redb (Suite-Test aus der Doku).
- [x] **Step 2:** RED (noch kein Store).
- [x] **Step 3:** Implementieren; alle Mutationen in EINEM `writer()` pro Aufruf; `append` ruft `callback.io_completed(Ok(()))` erst nach `tx.commit()` (fsync-priorität: flush-before-reply wie Doku verlangt).
- [x] **Step 4:** Suite grün.
- [x] **Step 5:** Commit `feat(raftbase): persistent raft log store on redb`.

---

### Task 4: HTTP-Transport (RaftNetworkV2) + Routes

**Files:**
- Create: `crates/nodaric-raftbase/src/network.rs`, `src/handlers.rs`

**Interfaces:**
- Produces: `HttpFactory { client: reqwest::Client }` ( outgoing ) … Ziel-Adresse kommt aus `C::Node.addr`; Post-Pfade `POST /raft/{group}/vote|pre_vote|append|snapshot|transfer_leader` mit **Gruppen-Pfadsegment als String-Schlüssel** (`"config"`, `"meta-<u64>"`), Body = JSON der offenen RPC-Typen, Response analog; `full_snapshot` streamt in Chunks `snapshot_chunk_size` als eigene Route mit `X-Nodal-Offset`-Header (Staging: Empfänger schreibt in temporäre Datei je Transfer-ID, sync, dann `install_full_snapshot`).
- `pub fn raft_router(...) -> axum::Router` — mountet die Routes für eine (Gruppe→Raft)-Map: `RaftHttpState { groups: Arc<RwLock<BTreeMap<String, Arc<RaftHandle>>>> }` mit `trait RaftHandle` (vote/append/pre_vote/install/transfer als dyn-fähige Async-Trait, von `openraft::Raft` implementiert via Wrapper `RaftInstance<C, SM>`).
- Fehler: nicht erreichbarer Host → `RPCError::Unreachable`; 4xx/5xx remote → `Unreachable` (Doku 0.10).

- [x] **Step 1:** In-Process-Integrationstest `two_rafts_over_loopback_tcp`: zwei echte axum-Listener auf :0, eine 2er… NEIN: 3-node test kommt in Task 5. Hier: `handler_decodes_vote_roundtrip` (HTTP-Request gegen Router mit Mock-Raft, Response-JSON gleich Deserialisierung des echten Raft-Typs).
- [x] **Step 2:** RED.
- [x] **Step 3:** Implementieren; `RPCOption.timeouts` → reqwest `timeout`.
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(raftbase): http transport for openraft v2`.

---

### Task 5: Config-Gruppe auf echte Prozesse + Persistenz umstellen

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs` (NodeId, LogStore, Factory), `crates/nodaric-config/Cargo.toml`
- Test: `crates/nodaric-config/tests/cluster_http.rs`

**Interfaces:**
- Produces: `ConfigGroup::start_role(node: NodeId, self_addr: SocketAddr, members: BTreeMap<NodeId, NodeInfo>, store_dir: &Path) -> ConfigRole` — startet Raft mit HttpFactory + `LogStore<ConfigTypeConfig>` + SM; `ConfigRole::maybe_bootstrap(leader_candidate: bool)` = `is_initialized()` false && eigene ID minimal → `initialize(members)`.
- `ConfigRole::join(entry)`, `ConfigRole::shard_map()` wie bisher (über Leader-Redirect: kein Leader hier → Fehler `ConfigError::ForwardToLeader(leader_id)`).
- Config SM: bleibt JSON-State, jetzt mit `LogStore`-Persistenz; `Raft<CfgTypeConfig, ...>` nutzt `C::NodeId = raftbase::NodeId`.

- [x] **Step 1:** Test `three_roles_form_group_and_survive_restart`: drei Rollen in einem Tokio-Runtime mit je eigener Store-Datei + HTTP-Router, join→map sichtbar; Rolle 3 killen (Drop+Router aus), Neustart mit derselben Datei, map weiterhin sichtbar.
- [x] **Step 2:** RED.
- [x] **Step 3:** Umstellen; Bootstrap-Regel; Redirect-Fehler durchreichen.
- [x] **Step 4:** GREEN (max. 30 s).
- [x] **Step 5:** Commit `refactor(config): persistent multi-process config group`.

---

### Task 6: ConfigCmd扩展: ShardMap + Bucket-Register

**Files:**
- Modify: `crates/nodaric-config/src/lib.rs`

**Interfaces:**
- Produces: `ShardWire { id: GroupId, start: Vec<u8>, end: Vec<u8>, replicas: [NodeId; 3], epoch: u64 }`; `ConfigCmd::{AddShard{shard}, SplitShard{ old: GroupId, left: ShardWire, right: ShardWire }, DropShard{ id }, AddBucket{name, owner}, RemoveBucket{name}, Leave{node_id} }`; `ShardMap { members, shards: BTreeMap<GroupId, ShardWire>, buckets: BTreeMap<String, BucketInfo> }`; SM-Apply-Regeln: Split ersetzt old-Eintrag durch left(rechte Range entfernt)+right, epoch von old + 1; `BucketInfo { created_at: u64, owner: String }`.
- Lookup-Helfer: `ShardMap::shard_for(key: &[u8]) -> Option<&ShardWire>` (BTreeMap range_by_suffix).

- [x] **Step 1:** Unit-Tests: `add_shard_visible_after_commit`, `split_replaces_entry_and_bumps_epoch`, `bucket_add_remove`, `shard_for_picks_correct_range` (Grenzen halboffen [start,end)).
- [x] **Step 2–5:** RED → impl (Apply-Aste) → GREEN → Commit `feat(config): shard map and bucket register`.

---

### Task 7: Crate nodaric-meta: TypeConfig + State-Machine

**Files:**
- Create: `crates/nodaric-meta/Cargo.toml`, `src/lib.rs`, `src/sm.rs`

**Interfaces:**
- Produces: `MetaCmd::{ Put { key: Vec<u8>, value: Vec<u8> }, Delete { key: Vec<u8> } }`; `MetaResp { version: u64 }`; `MetaStateMachine { store: Arc<Store>, group: GroupId }` implementiert `RaftStateMachine` + `RaftSnapshotBuilder`: SM in `SM_TABLE(group, key) -> (version, value)`; applied-pointer in STATE; Snapshot = Sequenz (key,value,version)-Paare + trailer `last_applied`, als Cursor/Vec für v1, Streaming-Builder via Iterator.
- `MetaTypeConfig` via `declare_raft_types!` mit `NodeId/NodeInfo` aus raftbase.

- [x] **Step 1:** Tests: `apply_put_delete_order`, `build_then_install_snapshot_matches_state`, `restart_replays_committed_entries` (LogStore+SM auf einer Store-Datei; zweites SM-Objekt liest).
- [x] **Step 2:** RED.
- [x] **Step 3:** Implementieren (Snapshot-Transfer nutzt Task-4-Staging).
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(meta): raft state machine over redb`.

---

### Task 8: MetaService — Gruppen-Lebenszyklus im Node

**Files:**
- Create: `crates/nodaric-meta/src/service.rs`
- Modify: `crates/nodaric-node/src/runtime.rs`, `crates/nodaric-node/src/http.rs`, `crates/nodaric-node/Cargo.toml`

**Interfaces:**
- Produces: `MetaService::new(node_id: NodeId, self_addr, store: Arc<Store>)`; `MetaService::sync_from(map: &ShardMap)` — startet/shutted `RaftInstance` pro Shard, in dem dieser Node in `replicas` steht (Watcher-Task nach Config-Read); `MetaService::route(key) -> Option<GroupId>`; Raft-Routes des Services werden unter `/raft/meta/{group}/...` an die Node-App gehängt; Config-Routes unter `/raft/config/...`.
- Node-Runtime: besitzt `ConfigRole` (Task 5) + `MetaService`; Status meldet `shard_map_version`.
- Config-Bootstrap im Runtime: nach Gossip-Join wird der eigene Eintrag zusätzlich über `ConfigRole::join` committet; die ersten drei Mitglieder bootstrappen automatisch (Regel aus Task 5).

- [x] **Step 1:** e2e `dev_three_nodes_register_config_group`: Prozesse via Prozess-Helfer (support/mod.rs erweitern) → nach Join enthält Config-SM alle drei Mitglieder; kill+restart: Eintrag hält (AC5-Grundlage).
- [x] **Step 2:** RED.
- [x] **Step 3:** Implementieren; Watcher pollt Config-Map alle 2 s (Ruling: kein Push in Plan 2).
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(node): wire config group and meta service into runtime`.

---

### Task 9: Meta-API put/get/delete + Leader-Routing + all-applied-Ack

**Files:**
- Create: `crates/nodaric-meta/src/api.rs` (Router-Factory)
- Modify: `crates/nodaric-node/src/http.rs` (mount), `crates/nodaric-node/tests/meta_e2e.rs` (neu)

**Interfaces:**
- Produces: `POST /v1/meta/put {bucket, path, etag, size, meta_json}` → 200/503; `GET /v1/meta/get?bucket=&path=` → 200|404; `DELETE /v1/meta/delete?bucket=&path=` → 204.
- `MetaKey::encode(bucket, path) -> Vec<u8>` = `bucket ++ [0] ++ path` (Bucket ohne NUL).
- Ablauf: Route→GroupId→Raft; kein lokaler Leader → `ensure_linearizable` am lokalen, bei `ForwardToLeader` einmal HTTP-Forward zur Leader-Addresse (max 2 Hops, sonst 503); Ack: `client_write` → `wait().applied_index_at_least(target, ALL replicas)` via expliziten Apply-Report (Route `/raft/meta/{group}/applied?node=` liefert lokale applied-index) → 2 s Timeout → 503 (Review-Focus #1: PUT gleicher Key/Wert ist danach idempotent).

- [x] **Step 1:** e2e `put_then_get_on_all_three_nodes` (Prozess-Suite): put an node1, get an node2==wert, node3==wert nach applied-Ack.
- [x] **Step 2:** RED.
- [x] **Step 3:** Implementieren.
- [x] **Step 4:** GREEN.
- [x] **Step 5:** Commit `feat(meta): linearizable put/get/delete with all-applied ack`.

---

### Task 10: List mit Prefix/Cursor/Delimiter

**Files:**
- Modify: `crates/nodaric-meta/src/{sm.rs,api.rs}`

**Interfaces:**
- Produces: SM-Methode `list(prefix, start_after, limit)` liest aus redb `SM_TABLE(group)` range; API `GET /v1/meta/list?prefix=&start_after=&delimiter=&max_keys=` → `ListResponse { entries: Vec<Entry>, truncated: bool, next_start_after: Option<String> }`; Merge über Shards im Node-Handler (K-way-Merge der Shard-Ergebnisse, sortiert; pro Shard Snapshot-Read am Leader via `/raft/meta/{group}/list` Route); delimiter='/' → common prefixes (like S3).

- [x] **Step 1:** Unit `list_prefix_and_delimiter` (SM-Ebene), e2e `list_spans_shard_boundary_after_split` (Split aus Task 14) — bis dahin ein-Shard-Variante `list_order_and_cursor`.
- [x] **Step 2–5:** RED → impl → GREEN → Commit `feat(meta): prefix list with cursor and delimiter`.

---

### Task 11: Init-Shard anlegen (Config-Leader)

**Files:**
- Modify: `crates/nodaric-config/src/planner.rs` (neu), `crates/nodaric-node/src/runtime.rs`

**Interfaces:**
- Produces: `Planner::tick(config: &ConfigRole, stats: &[ShardStats])` (auf dem Config-Leader, alle 10 s): keine shards && ≥3 Nodes mit metadata-Weight>0 → `AddShard { 0..FF, beste 3 Nodes }`; `ShardStats { group, size_bytes, writes_1s }`.

- [x] **Step 1:** e2e: dev-cluster 3 Nodes → `GET /v1/status` zeigt `shards: 1`; danach meta put/get fliegt ohne manuellen Schritt.
- [x] **Step 2–5:** RED → impl → GREEN → Commit `feat(config): auto-initial shard creation`.

---

### Task 12: Stats-Reporting der Shard-Leader

**Files:**
- Modify: `crates/nodaric-meta/src/service.rs`, config status route

- [x] **Step 1:** Test `stats_flow_to_config_status`: nach 100 puts meldet Status `writes_1s > 0` und `size_bytes > 0` für die Gruppe.
- [x] **Step 2–5:** RED → impl (Counter im SM, config pollt `/v1/meta/stats` je bekanntem Leader, Report als Query-Parameter an planner tick) → GREEN → Commit `feat(meta): shard statistics for planner`.

---

### Task 13: Split-Protokoll A — Quiesce + Learner + Snapshot

**Files:**
- Modify: `crates/nodaric-meta/src/service.rs`, `src/split.rs` (neu)

**Interfaces:**
- Produces: `SplitDriver::start(old: GroupId, split_key: Vec<u8>, replicas_l: [NodeId;3], replicas_r: [NodeId;3]) -> Result<SplitPlan, SplitError>` (läuft auf Config-Leader): rechte Gruppe als Learner anlegen, Snapshot-Sog (bestehender install-Mechanismus), dann `wait_applied(mother >= watermark)`; Mutter-`quiesce(): PauseApply` (SM-Gate-Flag, Writes hängen ≤ 500 ms, Reads weiter), Timeout → `Abort` (un-quiesce, Learner verwerfen).
- `SplitPlan { left: ShardWire, right: ShardWire }` (IDs: left=old mit end=split_key, right=neu).

- [x] **Step 1:** e2e `split_prepare_and_abort`: Split mit simuliertem Feed-Fehler → Mutter schreibt nach Abort weiter, Map unverändert.
- [x] **Step 2–5:** RED → impl → GREEN → Commit `feat(meta): split preparation with quiesce`.

---

### Task 14: Split-Protokoll B — Commit + Fencing (570)

**Files:**
- Modify: `crates/nodaric-meta/{split.rs,api.rs,service.rs}`, `nodaric-config` (Apply schon aus Task 6)

**Interfaces:**
- Produces: Nach `SplitShard`-Commit: Mapperneuerung bei allen Nodes (Watcher-Interval); `check_ownership(key, epoch) -> Result<GroupId, Redirect>` in Route-Logik; 570-Body `{ "shard": GroupId, "epoch": u64 }`; Clients refetchen Map und wiederholen den Request genau einmal (dann 570 → Fehler 503).

- [x] **Step 1:** e2e `split_routes_writes_correctly`: put vor Split; Split erzwingen (CLI-Hook Task 16); put links+rechts nach Split; get am veralteten Client → einmal Retry landet richtig; Werte konsistent.
- [x] **Step 2–5:** RED → impl → GREEN → Commit `feat(meta): split commit and fencing`.

---

### Task 15: Orphan-GC + Replace-CLI

**Files:**
- Modify: `crates/nodaric-config/src/planner.rs`, `src/group_gc.rs` (neu), `nodaric-node/src/cli.rs`

- [x] **Step 1:** Tests: `orphan_group_gc_after_ttl` (rechte Gruppe ohne Map-Eintrag > 60 s → Gruppen-Shutdown + Log-Compaction); `cli replace-member` tauscht defektes Replikat (change_membership) und writes bleiben all-applied.
- [x] **Step 2–5:** RED → impl → GREEN → Commit `feat(config): orphan gc and member replace cli`.

---

### Task 16: Auto-Split (Planner-Schwelle) + Test-Hook

**Files:**
- Modify: `crates/nodaric-config/src/planner.rs`, node config (TOML-Felder `meta_split_size_bytes`, `meta_split_writes_per_s`, Default 64 MB / 500)

- [x] **Step 1:** e2e: Schwelle auf 1 KB, 200 KB schreiben → `shards: 2`, writes laufen, keys korrekt verteilt.
- [x] **Step 2–5:** RED → impl (split_key = Median-Query `meta split-key <group>`) → GREEN → Commit `feat(config): automatic split planner`.

---

### Task 17: CLI `meta put/get/list` + dev-cluster-Integration

**Files:**
- Modify: `nodaric-node/src/cli.rs`, `scripts/dev-cluster.sh`

- [x] **Step 1:** Script-Ausgabe enthält Zeile `Meta-API: http://127.0.0.1:9101/v1/meta/list?prefix=`; CLI `nodaric meta put|get|list --addr --bucket --path [--data-file]` (Put liest Bytes, schreibt Test-Metadaten), Roundtrip im bash-Test `scripts/tests/cli_meta_roundtrip.sh` (3 Nodes, put, list, delete).
- [x] **Step 2–5:** RED → impl → GREEN → Commit `feat(cli): meta commands and dev cluster output`.

---

### Task 18: Crash-Matrix-E2E + Doku

**Files:**
- Create: `crates/nodaric-node/tests/meta_crash.rs`; `docs/runbook-dev-cluster.md`

**Interfaces/Tests (alle auf echten Prozessen):**
- `kill_9_during_writes_recovers_no_loss`: 500 puts, dabei random node SIGKILL → alle committeten values sichtbar (Manifest der puts), 503-Fenster toleriert.
- `kill_during_split`: Split anstossen, Mutter-Node killen → Map unverändert oder vollständig gesplittet, kein Mittelding.
- `leader_transfer_stability`: 100 puts über 60 s mit zufälligem `transfer_leader` → keine Doppelversion, linear ordering pro key.
- **Runbook-Aufgabe (T15-Handoff):** `docs/runbook-dev-cluster.md` muss den Replace-Crash-Punkt (i) nennen — `change_membership` committet, `UpdateShardReplicas` verloren → alle Writes 503; **Recovery = `nodaric replace` erneut ausführen** (idempotent, siehe `nodaric-meta/src/replace.rs` Crash-Fenster (i)).

- [x] **Step 1:** Tests schreiben, fehlende Robustheit soll failen.
- [x] **Step 2–5:** RED → Fixes/Anpassungen → GREEN → Runbook + Commit `test(meta): crash matrix and runbook`.

---

## Abschluss

Plan 2 gilt als erfüllt, wenn die 6 Akzeptanzkriterien aus `docs/design-plan2-metadata.md` durch die Tests (Task 5, 8, 9, 10, 14, 16, 18) belegt und `cargo test` + `scripts/tests/cli_meta_roundtrip.sh` grün sind. S3-API folgt in Plan 3.

## Hinweise für Executors

- Generic-Dschungel in Task 4/7: pro Trait-Impl konkret werden lassen; kein dyn-Raft über Crate-Grenzen, sondern Wrapper-Trait nur für die Registry.
- Wo dieser Plan Zahlen nennt (Timeouts, Intervalle, Schwellen), stehen sie so — Änderungen nur mit Ledger-Ruling.
- Plan 1 Tests bleiben grün zu halten; ConfigGroup-API-Wechsel in Task 5 darf die bestehenden Core-Tests nicht brechen (Unit-Tests mit in-Process-Rollen umschreiben).
