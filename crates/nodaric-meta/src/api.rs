//! The client-side meta API (spec §8): `/v1/meta/put|get|delete` as
//! router factory, hung by the node on the RPC listener under `/v1/meta`.
//!
//! Deliberately NOT behind G1 — this is the client surface, no raft-RPC
//! surface; per spec the internal network applies (no token check until
//! further notice). Whoever exposes the API to the outside must put
//! authentication in front of this router or add it here.
//!
//! Flow per request:
//! 1. `MetaKey::encode` — bucket and path must not contain a NUL byte
//!    (otherwise buckets merge in the prefix space) -> 400 at the
//!    border.
//! 2. Route via the committed ShardMap (watcher view, <= 2 s old): no
//!    matching shard or group not locally replicated -> 503.
//! 3. Local execution: `client_write` (Put/Delete) or
//!    `ensure_linearizable` + SM read (Get) at the local raft. On
//!    ForwardToLeader EXACTLY ONE HTTP forward to the leader address,
//!    marked with `X-Nodar-Meta-Hop` — a forwarded request is never
//!    forwarded again (max 2 request executions in total), otherwise
//!    503. A CLIENT-set hop header deliberately falls closed: at
//!    followers the node answers 503 instead of forwarding — the
//!    marking closes self-exclusion, no privilege.
//! 4. Write ack: 200 only when ALL replicas report `applied >= write
//!    index` (route `/raft/{group}/applied` from raftbase, G1-header
//!    carrying); deadline per phase 2 s each — client_write (commit
//!    wait) and applied poll — together worst case ≈ 4 s; then 503 with
//!    idempotency note — the entry may already be committed, a retry
//!    with the same key/value is safe. Contract for that: `version` is
//!    the raft log index and changes on every identical retry — object
//!    identity the client checks via etag, not via version. The 204 of
//!    a DELETE carries the delete index in the header
//!    `x-nodar-meta-version` (204 stays bodyless).
//! 5. List (Task 10): `GET /v1/meta/list?bucket=&prefix=&start_after=&
//!    delimiter=&max_keys=` — encoded scan area is `bucket ++ [0] ++
//!    prefix`; the node handler finds ALL shards whose range intersects
//!    the prefix area [P, upper(P)), reads each via leader-local raw
//!    scan over the G1 route `GET /raft/{group}/list` (MetaService
//!    router, mounted next to `raft_router` in the node) and does
//!    K-way merge + delimiter collapse + page cut AFTER the merge (see
//!    `merge_list`). No hop forward needed: every node serves the list
//!    itself by addressing the shard leaders directly.
//! 6. Linearizability of the list reads: the leader route runs
//!    `ensure_linearizable(ReadIndex)` before the SM read (like GET from
//!    T9); the caller (the node handler) only asks at a handle recognized
//!    as leader — followers answer 503 on the route, no retry.
//!    Cross-section limit documented: the single reads are linearized,
//!    the MERGE over several shards is NOT a global snapshot read —
//!    parallel running writes can become visible within one page or be
//!    missing (S3 offers the same atom limit per key).
//! 7. Fencing (Task 14, spec §5B): split-affected requests carry their
//!    guess as headers — `X-Nodar-Meta-Group` (group the caller routed
//!    to) and optionally `X-Nodar-Meta-Epoch` (epoch of this group in
//!    the caller map). The handlers check them against the locally
//!    committed map (`check_ownership`): if the fresh map names a
//!    different child or the epoch deviates, the node answers `570`
//!    JSON `{ "shard": <GroupId>, "epoch": <u64> }` — the public
//!    surface AND node-to-node. The internal forward path does not eat
//!    the 570: the calling node refetches exactly once (its watcher is
//!    up to <= 2 s old — mostly mere reroute) and repeats exactly once;
//!    second 570 -> 503 with idempotency note (never a third blind
//!    flight). Without pin/epoch headers every node already self-heals,
//!    because `route(key)` goes via the fresh map — the 570 carries the
//!    correction to callers that pin a group (internal forward, later
//!    S3 map cache). Residues: the mother group keeps right-key rows in
//!    its redb after the split (superset, no drop mechanism in the SM);
//!    the list paths filter per shard on its map range, point reads
//!    route per fresh map — residues are invisible outside and junk for
//!    T15-GC.
//! 8. Keyspace lock (Plan 5 Task 3, closes the Plan-3-S2 finding): the
//!    public API and the object register share the keyspace — register
//!    rows are `bucket\0path` like meta rows (identical encoding) and
//!    lie in the same meta SM. The lock runs VALUE-level: a row whose
//!    value parses strict as `ObjectRegister` (`object::parse_register`
//!    — same codec as in the data path) belongs to the data path, not
//!    this API. PUT/DELETE on such a row -> 400 `register_keyspace`;
//!    GET on it -> 404 (not existing for the meta API — no leak,
//!    fail-closed); LIST leaves it out. NO key migration: old rows are
//!    register-shaped already and thus fenced immediately. The data path
//!    (S3 put/get/delete -> commit_register/client_write) bypasses these
//!    handlers completely. The TOCTOU window (fence read -> racing
//!    data-plane write -> meta commit) is closed by the conditional
//!    apply (Plan 6 Task 7): the meta write carries the row version of
//!    its fence read; the SM apply rejects the write if the row changed
//!    in between (-> 409 `row_conflict`). A fresh register row is never
//!    clobbered. The LIST filter runs in the scan itself (Plan 6 Task
//!    8): register rows never enter the page merge, so the cursor
//!    (`next_start_after`) never names one either.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete as delete_method, get as get_method, post};
use axum::Router;
use serde::{Deserialize, Serialize};
use serde_json::json;

use futures::future::join_all;
use nodaric_config::{ConfigRole, ShardWire};
use nodaric_raftbase::http::{BoxFuture, RAFT_AUTH_HEADER};
use nodaric_raftbase::{AppliedReport, NodeInfo, SnapshotEnvelope};
use openraft::async_runtime::WatchReceiver;
use openraft::errors::ForwardToLeader;
use openraft::impls::ChangeMembers;
use openraft::{LinearizerOption, ReadPolicy};

use crate::object::parse_register;
use crate::service::{meta_group_key, GroupHandle, MetaService, StatsResp};
use crate::sm::{ListEntry, MetaCmd, MetaRaft, MetaTypeConfig, MetaValue, GATE_TTL};
use nodaric_raftbase::GroupId;

/// Canonical NUL separator between bucket and path (spec §1).
pub struct MetaKey;

impl MetaKey {
    /// `bucket ++ [0x00] ++ path`. If bucket or path itself contains a
    /// NUL byte, the encoding is not unique (two buckets/keys could
    /// yield the same byte string) -> None; the API answers 400.
    pub fn encode(bucket: &str, path: &str) -> Option<Vec<u8>> {
        if bucket.contains('\0') || path.contains('\0') {
            return None;
        }
        let mut out = Vec::with_capacity(bucket.len() + 1 + path.len());
        out.extend_from_slice(bucket.as_bytes());
        out.push(0u8);
        out.extend_from_slice(path.as_bytes());
        Some(out)
    }
}

/// Marker header: a request was already forwarded once. A second
/// forward is forbidden (max 2 executions; loop and latency protection
/// against the 2-s ack budget).
pub const META_HOP_HEADER: &str = "x-nodar-meta-hop";

/// Fencing pin (Task 14): the group the caller routes to per ITS map
/// (u64 decimal). Internally the forward path always sets it; external
/// clients (S3 layer with map cache) set it when they have a guess. If
/// the locally committed map deviates -> 570 (see module docs 7).
pub const META_GROUP_HEADER: &str = "x-nodar-meta-group";

/// Fencing epoch (Task 14, optional): the epoch the caller knows for
/// the pinned group. Deviation against the local map -> 570 (spec §5
/// "or the epoch does not match").
pub const META_EPOCH_HEADER: &str = "x-nodar-meta-epoch";

/// Status of the fencing redirect (spec §5B `570 NotShardOwner`).
pub const FENCED_STATUS: u16 = 570;

/// Text of the 503 after exhausted 570 refetch (contract: exactly one
/// attempt).
const FENCE_EXHAUSTED: &str = "fencing: 570 twice — shard map still stale after refetch";

/// Header of the 204 response: log index of the delete entry. A 204
/// carries no body otherwise; the index is the only number with which a
/// client (and the e2e) can verify the all-applied ack of the delete
/// operation.
pub const META_VERSION_HEADER: &str = "x-nodar-meta-version";

/// Deadline for a single forward to the leader: shorter than the 2-s
/// ack budget, so a dead leader does not stall the caller.
const FORWARD_TIMEOUT: Duration = Duration::from_millis(1500);
/// Total deadline of the all-applied ack (plan requirement: 2 s -> 503).
const ACK_TIMEOUT: Duration = Duration::from_secs(2);
/// Poll distance per round and single-request timeout of the applied
/// query.
const POLL_INTERVAL: Duration = Duration::from_millis(30);
const POLL_REQ_TIMEOUT: Duration = Duration::from_millis(300);

/// Text of the 503 body after ack timeout (review focus #1): the client
/// must not derive "not written" from the 503 — the entry may be
/// committed; PUT with the same key/value is idempotent.
const RETRY_NOTE: &str = "write may be committed - retry same key/value is idempotent";

/// S3 limit of the listing: `max_keys` is clamped to [1, 1000] (empty/
/// invalid argument -> default 1000; a 0 counts as 1, never as "all").
const LIST_DEFAULT_MAX_KEYS: usize = 1000;
const LIST_MAX_KEYS_CAP: usize = 1000;

/// Router factory; the node nests it under `/v1/meta` on the RPC
/// listener.
pub fn router(meta: Arc<MetaService>) -> Router {
    let client = reqwest::Client::builder()
        .timeout(FORWARD_TIMEOUT)
        .build()
        .expect("reqwest client builds");
    Router::new()
        .route("/put", post(put_h))
        .route("/get", get_method(get_h))
        .route("/delete", delete_method(delete_h))
        .route("/list", get_method(list_h))
        .route("/stats", get_method(stats_h))
        .with_state(MetaApi {
            service: meta,
            forward_client: client,
        })
}

/// Router factory for the G1-protected internal routes on the group:
/// `/raft/{group}/list` (Task 10), `split-key` (Task 16, median for the
/// auto-split planner) plus the split verbs from Task 13
/// (`quiesce`, `snapshot`, `add-learner`, `remove-learner`, `split-start`,
/// `split-drop`, `split-reset`, `owns`). They live in the meta crate
/// (not in raftbase's generic `raft_router`), because only here the
/// typed `MetaStateMachine` access is needed; the node mounts them next
/// to `raft_router` on the same RPC listener. G1 mandatory like there:
/// without the correct `X-Nodar-Raft` header the router answers 401
/// before a handle is touched (RaftHttpState::verify_secret). The
/// snapshot POST (install) is already in raftbase's `raft_router` — the
/// split driver uses it unchanged.
pub fn leader_router(meta: Arc<MetaService>, config: Arc<ConfigRole>) -> Router {
    let admin = AdminState {
        meta: meta.clone(),
        config,
    };
    Router::new()
        .route("/raft/{group_key}/list", get_method(leader_list_h))
        .route("/raft/{group_key}/quiesce", post(quiesce_h))
        .route("/raft/{group_key}/snapshot", get_method(snapshot_h))
        .route("/raft/{group_key}/split-key", get_method(split_key_h))
        .route("/raft/{group_key}/add-learner", post(add_learner_h))
        .route("/raft/{group_key}/remove-learner", post(remove_learner_h))
        .route("/raft/{group_key}/change-voters", post(change_voters_h))
        .route("/raft/{group_key}/transfer-leader", post(transfer_leader_h))
        .route("/raft/{group_key}/split-start", post(split_start_h))
        .with_state(meta)
        .merge(
            Router::new()
                .route("/raft/{group_key}/split-drop", post(split_drop_h))
                .route("/raft/{group_key}/split-reset", post(split_reset_h))
                .route("/raft/{group_key}/owns", get_method(owns_h))
                .with_state(admin),
        )
}

/// State of the map-decisive admin routes (split-drop, split-reset,
/// owns): next to the group handle (MetaService) the local config role.
/// The map guard reads the COMMITTED config state machine (apply lag
/// milliseconds), NOT the <= 2 s old watcher copy of the MetaService —
/// only that makes "map-active groups are inviolable" true for every
/// call time (T14-review C1: a second prepare inside the watcher window
/// would otherwise see the right group as "not in the map" and purge
/// living data).
#[derive(Clone)]
struct AdminState {
    meta: Arc<MetaService>,
    config: Arc<ConfigRole>,
}

/// G1 mandatory for all internal meta routes outside the raft_router —
/// identical rule as there: the header is compared constantly before
/// every handle contact; 401 never reaches a raft handle.
fn g1_denied(meta: &MetaService, headers: &HeaderMap) -> bool {
    let given = headers
        .get(RAFT_AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !meta.http_state().verify_secret(given)
}

#[derive(Clone)]
struct MetaApi {
    service: Arc<MetaService>,
    /// Client for redirects: no raft secret needed (the leader side
    /// serves the same public `/v1/meta` surface), instead a fixed
    /// 1.5-s timeout against a dead leader.
    forward_client: reqwest::Client,
}

// ---------------------------------------------------------------------------
// Request/response formats
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct PutReq {
    bucket: String,
    path: String,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    size: Option<u64>,
    #[serde(default)]
    meta_json: Option<serde_json::Value>,
}

/// The record stored in the SM (JSON bytes under the MetaKey).
#[derive(Debug, Serialize, Deserialize)]
struct MetaRecord {
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    size: Option<u64>,
    #[serde(default)]
    meta_json: Option<serde_json::Value>,
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn put_h(State(api): State<MetaApi>, headers: HeaderMap, uri: Uri, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<PutReq>(&body) else {
        return err400("body must be {bucket, path, etag?, size?, meta_json?}");
    };
    let Some(key) = MetaKey::encode(&req.bucket, &req.path) else {
        return err400("bucket and path must not contain a NUL byte");
    };
    let record = MetaRecord {
        etag: req.etag,
        size: req.size,
        meta_json: req.meta_json,
    };
    let value = serde_json::to_vec(&record).expect("MetaRecord is serializable");
    // Fence (Plan 5 Task 3): the public API never writes a row that
    // parses as ObjectRegister. Via the MetaRecord serialization
    // currently unreachable (key set {etag, size, meta_json} —
    // `manifest_hash`/`mtime_ms` always missing): the check is the
    // contract, not decoration — if the record form changes once, it
    // catches the collision at the border, before it commits.
    if register_shaped(&value) {
        return err_register_keyspace();
    }
    let cmd = MetaCmd::Put {
        key: key.clone(),
        value,
    };
    api.local_write(
        &headers,
        &key,
        cmd,
        /*is_delete=*/ false,
        reqwest::Method::POST,
        "/v1/meta/put",
        uri.query(),
        body.to_vec(),
    )
    .await
}

async fn get_h(State(api): State<MetaApi>, headers: HeaderMap, uri: Uri) -> Response {
    let (bucket, path) = match strict_key_params(uri.query()) {
        Ok(v) => v,
        Err(e) => return err400(e),
    };
    // Task 4 (Plan 3): reserved `!` prefix (upload sessions) is blocked
    // for the public API — 400 at the border, before encoding/routing.
    if is_reserved_prefix(&path) {
        return err400("Blocked prefix: path must not start with !");
    }
    let Some(key) = MetaKey::encode(&bucket, &path) else {
        return err400("bucket and path must not contain a NUL byte");
    };
    // 570 consumer loop like the write (module docs 7): exactly one
    // refetch/retry; the second 570 -> 503. Reads never execute
    // anything — a retry is always safe.
    let mut refetched = false;
    loop {
        let gid = match api.fence(&headers, &key) {
            Fence::Reply(r) => return r,
            Fence::Serve(g) => g,
        };
        let Some(handle) = api.service.pinned_handle(gid).await else {
            return err503("meta-shard is not locally replicated");
        };
        // Linearizability: ReadIndex confirms the leadership via quorum
        // round trip at the leader (spec §2: point reads only via the
        // leader, no stale-read fallback). Cost per GET: one majority
        // round trip — for that it is guaranteed: what was committed
        // (and acked) before this GET is in the read state. Task 13
        // (quiesce): barrier = relaxed ReadIndex — the quorum round
        // trip runs as before, but only the office noop is waited for,
        // not every committed re-gate entry; their write is never acked
        // and does not need to be visible. The read itself goes at the
        // SM clone DIRECTLY (the `with_state_machine` trench hangs
        // behind the parked apply batch), and the direct redb state
        // carries exactly the fsynced applied point — identical to the
        // trench read.
        match handle.raft.ensure_linearizable(relaxed_read_index()).await {
            Ok(_) => {
                let read = handle.sm.get(&key);
                return match read {
                    // Fence (Plan 5 Task 3): a row that parses as
                    // ObjectRegister belongs to the data path — 404
                    // instead of the row: for the meta API it does not
                    // exist (fail-closed; not distinguishable from a
                    // missing meta row, no leak of the row).
                    Ok(Some(v)) if register_shaped(&v.value) => err404(),
                    Ok(Some(v)) => value_response(&bucket, &path, v),
                    Ok(None) => err404(),
                    Err(e) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("state-machine: {e}"),
                    )
                        .into_response(),
                };
            }
            Err(e) => match e.forward_to_leader() {
                Some(fwd) => {
                    let Some(raft) = api.service.pinned_group(gid).await else {
                        return err503("meta-shard is not locally replicated");
                    };
                    match api
                        .forward(
                            &headers,
                            &raft,
                            fwd,
                            gid,
                            reqwest::Method::GET,
                            "/v1/meta/get",
                            uri.query(),
                            Vec::new(),
                            /*retry_note=*/ false,
                        )
                        .await
                    {
                        ForwardOutcome::Done(r) => return r,
                        ForwardOutcome::Redirect570 => {
                            if refetched {
                                return err503(FENCE_EXHAUSTED);
                            }
                            refetched = true;
                            continue;
                        }
                    }
                }
                None => return err503(format!("linearizable read: {e}")),
            },
        }
    }
}

async fn delete_h(State(api): State<MetaApi>, headers: HeaderMap, uri: Uri) -> Response {
    let (bucket, path) = match strict_key_params(uri.query()) {
        Ok(v) => v,
        Err(e) => return err400(e),
    };
    let Some(key) = MetaKey::encode(&bucket, &path) else {
        return err400("bucket and path must not contain a NUL byte");
    };
    let cmd = MetaCmd::Delete { key: key.clone() };
    api.local_write(
        &headers,
        &key,
        cmd,
        /*is_delete=*/ true,
        reqwest::Method::DELETE,
        "/v1/meta/delete",
        uri.query(),
        Vec::new(),
    )
    .await
}

/// `GET /v1/meta/stats[?group=<u64>]` (Task 12): counters per LOCALLY
/// replicated group from the SM (marker row from disk) plus `is_leader`
/// per local raft metric. No consensus, no forward — every replica
/// answers; the config poller filters the leader entries itself out.
/// Unknown/numerically broken filters: 400 on junk, empty list on
/// unknown ID (the route is a read surface, no authority). group
/// parameter strictly decoded (rule 5 like the list).
async fn stats_h(State(api): State<MetaApi>, uri: Uri) -> Response {
    let filter = match strict_query_string(uri.query(), "group") {
        Ok(None) => None,
        Ok(Some(s)) => match s.parse::<u64>() {
            Ok(n) => Some(GroupId(n)),
            Err(_) => return err400("group must be a u64 number"),
        },
        Err(()) => return err400("group must be valid UTF-8"),
    };
    let stats = api.service.stats(filter).await;
    (StatusCode::OK, axum::Json(StatsResp { stats })).into_response()
}

// ---------------------------------------------------------------------------
// List (Task 10): parameters, merge, public and leader route
// ---------------------------------------------------------------------------

/// Axum-side form only for the well-formed remaining parameters
/// (delimiter/max_keys — validated numerically resp. against fixed
/// values, lossy decoding cannot create a silent miss here). All STRING
/// parameters of the search space (bucket/prefix/start_after) are read
/// strictly by `list_h` via `strict_query_string` from the raw query
/// string.
#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    delimiter: String,
    #[serde(default)]
    max_keys: Option<usize>,
}

/// Strict string read from the raw query string (rule 5, generalized):
/// percent-decoded and checked for valid UTF-8 — axum's `Query<String>`
/// decodes lossily (broken bytes -> U+FFFD, instead of 400), and a
/// falsified bucket/prefix would be a silent miss: the page would come
/// back empty with truncated=false. First parameter occurrence counts.
/// Form rule as usual: raw `'+'` = space, encoded `%2B` = plus; NUL
/// (`%00`) decodes cleanly and falls afterwards at the T9 NUL border
/// (400).
fn strict_query_string(raw_query: Option<&str>, want: &str) -> Result<Option<String>, ()> {
    let Some(qs) = raw_query else {
        return Ok(None);
    };
    for pair in qs.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != want {
            continue;
        }
        let plus_free = v.replace('+', " ");
        let decoded = percent_encoding::percent_decode(plus_free.as_bytes())
            .decode_utf8()
            .map_err(|_| ())?;
        return Ok(Some(decoded.into_owned()));
    }
    Ok(None)
}

/// GET/DELETE mandatory parameters strict (T10 pattern from `list_h`,
/// rule 5): bucket and path from the raw query string — broken percent
/// bytes (e.g. bucket=%ff) are 400 instead of U+FFFD, missing mandatory
/// parameters also 400. PUT is always strict via the JSON body.
fn strict_key_params(raw_query: Option<&str>) -> Result<(String, String), &'static str> {
    let bucket = match strict_query_string(raw_query, "bucket") {
        Ok(Some(s)) => s,
        Ok(None) => return Err("bucket is a required parameter"),
        Err(()) => return Err("bucket must be valid UTF-8"),
    };
    let path = match strict_query_string(raw_query, "path") {
        Ok(Some(s)) => s,
        Ok(None) => return Err("path is a required parameter"),
        Err(()) => return Err("path must be valid UTF-8"),
    };
    Ok((bucket, path))
}

/// Block the reserved prefix (Plan 3 Task 4; session registry Task 12):
/// internal meta SM rows under `!uploads/` must neither be listed nor
/// addressed by the public API — a leading `!` in prefix (list) or path
/// (get) -> 400 at the border, before a key is encoded, routed or a scan
/// started. bucket stays free: encoded register keys carry a NUL
/// directly behind the bucket and can thus never reach a `!uploads/`
/// row (NUL separation, T9 rule).
fn is_reserved_prefix(s: &str) -> bool {
    s.starts_with('!')
}

/// Value-level fence (Plan 5 Task 3, closes the Plan-3-S2 finding): the
/// public meta API and the object register share the keyspace —
/// register rows are `bucket\0path` like meta rows (identical
/// encoding: `object::object_key` = `MetaKey::encode`). The border runs
/// over the value, not the key: a row whose value parses strict as
/// `ObjectRegister` belongs to the data path — the public API does not
/// write it, not read it, not delete it, not list it. Parsed with the
/// same strict codec as in the data path (`object::parse_register`, T7
/// strictness: trailing/truncated -> Err) — never a second format
/// implementation. A MetaRecord serialization NEVER parses as register
/// (fixed key set {etag, size, meta_json}; `manifest_hash`/`mtime_ms`
/// always missing) — legitimate meta usage on `bucket\0path` stays
/// unaffected (the lock is value-based, not key-based). Old rows are
/// register-shaped already and fenced immediately — no key migration
/// needed.
fn register_shaped(value: &[u8]) -> bool {
    parse_register(value).is_ok()
}

/// 400 body of the keyspace lock: machine-readable code (pattern: the
/// 570 body) — the row belongs to the data path, not the public meta
/// API.
fn err_register_keyspace() -> Response {
    (
        StatusCode::BAD_REQUEST,
        axum::Json(json!({ "error": "register_keyspace" })),
    )
        .into_response()
}

/// 409 body of the conditional apply (Plan 6 Task 7): the target row
/// changed since the fence read — a racing write (e.g. a data-plane
/// register commit) landed in between, the meta write was rejected at
/// apply and the row is untouched. Machine-readable code like
/// `register_keyspace`; a retry is safe (the write is idempotent).
fn err_row_conflict() -> Response {
    (
        StatusCode::CONFLICT,
        axum::Json(json!({ "error": "row_conflict" })),
    )
        .into_response()
}

/// Validated list parameters in encoded form (raw byte strings).
#[derive(Debug, PartialEq, Eq)]
struct ListParams {
    prefix: Vec<u8>,
    start_after: Option<Vec<u8>>,
    delimiter: Option<u8>,
    max_keys: usize,
}

/// Border rules of the listing (pure, testable): NUL in
/// bucket/path-like parts -> 400 (T9 rule, extended here to
/// prefix/start_after); delimiter only `'/'` or empty (S3 half-widows
/// like `?` outside here deliberately 400 — docs in the task report);
/// max_keys clamped to [1, 1000]; cursor and prefix are encoded with
/// `bucket ++ [0]` (no cross-bucket leak, path form outside).
/// bucket/prefix/start_after come pre-layered from the strict raw
/// decoding (`strict_query_string`), broken UTF-8 bytes are already 400
/// there.
fn validate_list(
    q: &ListQuery,
    bucket: &str,
    prefix: &str,
    start_after: Option<&str>,
) -> Result<ListParams, &'static str> {
    if bucket.contains('\0') || prefix.contains('\0') {
        return Err("bucket and prefix must not contain a NUL byte");
    }
    if start_after.is_some_and(|s| s.contains('\0')) {
        return Err("start_after must not contain a NUL byte");
    }
    let delimiter = match q.delimiter.as_str() {
        "" => None,
        "/" => Some(b'/'),
        _ => return Err("delimiter supports only '/' or empty"),
    };
    let encoded = MetaKey::encode(bucket, prefix).ok_or("bucket/prefix malformed")?;
    let start_after = match start_after {
        None => None,
        Some(s) => Some(MetaKey::encode(bucket, s).ok_or("start_after malformed")?),
    };
    let max_keys = q
        .max_keys
        .unwrap_or(LIST_DEFAULT_MAX_KEYS)
        .clamp(1, LIST_MAX_KEYS_CAP);
    Ok(ListParams {
        prefix: encoded,
        start_after,
        delimiter,
        max_keys,
    })
}

/// Exclusive upper bound of the prefix window: smallest byte string >
/// all keys starting with `p` (increase last byte < 0xFF, cut trailing
/// 0xFF chains); None = up to keyspace end. It exists for all prefixes
/// encoded by the API, since valid UTF-8 contains no 0-xFF byte
/// (shortcut: 0xFF prefix key bodies written directly into the SM fall
/// on infinite upper bound — listing stays correct, only wider).
fn prefix_upper(p: &[u8]) -> Option<Vec<u8>> {
    let mut u = p.to_vec();
    while let Some(last) = u.last_mut() {
        if *last < 0xFF {
            *last += 1;
            return Some(u);
        }
        u.pop();
    }
    None
}

/// Common prefix of a raw key under `prefix`: first delimiter position
/// AFTER the prefix start -> `key[..=pos]` (complete incl. trailing
/// delimiter); None = content entry (S3 rule).
fn common_prefix(key: &[u8], prefix: &[u8], delimiter: Option<u8>) -> Option<Vec<u8>> {
    let d = delimiter?;
    let rest = key.get(prefix.len()..)?;
    let i = rest.iter().position(|b| *b == d)?;
    Some(key[..prefix.len() + i + 1].to_vec())
}

/// One logical merge entry at raw byte level (before API encoding).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawLogical {
    Content(ListEntry),
    CommonPrefix(Vec<u8>),
}

/// Result of a `merge_list`/`merged_prefix_scan` run.
#[derive(Debug, PartialEq, Eq)]
pub struct MergeOutcome {
    /// Page: contents AND common prefixes in sort order.
    pub entries: Vec<RawLogical>,
    /// Exactly when the limit was reached AND a peek shows real rest
    /// (rule d).
    pub truncated: bool,
    /// Cursor of the next page = the LAST READ raw key (never the
    /// emitted cp); only on truncated.
    pub next_raw: Option<Vec<u8>>,
}

/// Read state of a shard scan during the merge.
#[derive(Default)]
struct ShardState {
    pending: VecDeque<ListEntry>,
    /// Exclusive raw key cursor of this shard (last FETCHED key).
    after: Option<Vec<u8>>,
    exhausted: bool,
}

/// Fetches supply until the shard has a buffer head or its range is
/// reported empty (fetch < batch). Errors from the fetch (transport,
/// leader-503) are passed through — the caller breaks the page off.
async fn ensure_head<F, Fut>(
    st: &mut ShardState,
    shard: usize,
    fetch: &mut F,
    start_after: &Option<Vec<u8>>,
    batch: usize,
) -> Result<(), String>
where
    F: FnMut(usize, Option<Vec<u8>>, usize) -> Fut,
    Fut: Future<Output = Result<Vec<ListEntry>, String>>,
{
    while st.pending.is_empty() && !st.exhausted {
        let start = st.after.clone().or_else(|| start_after.clone());
        let batch_out = fetch(shard, start, batch).await?;
        if batch_out.len() < batch {
            st.exhausted = true;
        }
        if let Some(k) = batch_out.last() {
            st.after = Some(k.key.clone());
        }
        st.pending.extend(batch_out);
    }
    Ok(())
}

/// K-way merge of the shard scans into one S3-like page (pure
/// aggregate, synthetically testable via the `fetch` closure — e2e
/// proves the HTTP path):
///
/// - Raw hits are consumed globally sorted; `max_keys` counts contents
///   AND common-prefix entries TOGETHER.
/// - A group (same common prefix) is NEVER cut in half: if the raw scan
///   of a shard reached its batch limit inside the group, it is
///   fetched ahead (fetch-ahead) until every shard has its head outside
///   the group or is exhausted; only then the cp entry appears.
/// - `next_raw` (cursor of the next page) = the LAST READ raw key —
///   never the emitted cp: a cursor `dir/` would list the group again
///   on paging (`dir/x` > `dir/`).
/// - `truncated` exactly when the limit was reached AND a peek shows
///   real rest; `next_raw` only then Some.
///
/// Public since Task 11: the S3 backend side (ListObjectsV2) builds on
/// the same merge engine (via `merged_prefix_scan`).
pub async fn merge_list<F, Fut>(
    shard_count: usize,
    prefix: &[u8],
    delimiter: Option<u8>,
    start_after: Option<&[u8]>,
    max_keys: usize,
    mut fetch: F,
) -> Result<MergeOutcome, String>
where
    F: FnMut(usize, Option<Vec<u8>>, usize) -> Fut,
    Fut: Future<Output = Result<Vec<ListEntry>, String>>,
{
    let batch = max_keys.max(1);
    let start = start_after.map(<[u8]>::to_vec);
    let mut shards: Vec<ShardState> = (0..shard_count).map(|_| ShardState::default()).collect();
    let mut out: Vec<RawLogical> = Vec::new();
    let mut last: Option<Vec<u8>> = None;
    let mut drained = false;
    while out.len() < max_keys {
        for (i, st) in shards.iter_mut().enumerate() {
            ensure_head(st, i, &mut fetch, &start, batch).await?;
        }
        // Smallest head over all shard buffers — before every emit
        // every non-exhausted shard is filled, so no global next key is
        // invisible (no skipping at shard borders).
        let mut best: Option<usize> = None;
        for i in 0..shard_count {
            if let Some(h) = shards[i].pending.front() {
                // shortcut: strict '<' — duplicated keys across shards
                // (split residual, T14 fencing makes it impossible)
                // emit twice; equal-ranked heads stay stable at the
                // smaller index.
                let smaller = match best {
                    None => true,
                    Some(b) => h.key < shards[b].pending.front().unwrap().key,
                };
                if smaller {
                    best = Some(i);
                }
            }
        }
        let Some(si) = best else {
            drained = true;
            break; // all shards exhausted and empty
        };
        let head = shards[si].pending.pop_front().unwrap();
        match common_prefix(&head.key, prefix, delimiter) {
            None => {
                last = Some(max_key(last, head.key.clone()));
                out.push(RawLogical::Content(head));
            }
            Some(cp) => {
                // Group closure: consume all hits with this prefix over
                // all shards (incl. fetch-ahead over the batch limit)
                // and only then set the cp entry.
                let mut consumed = vec![head];
                for (i, st) in shards.iter_mut().enumerate() {
                    loop {
                        while st.pending.front().is_some_and(|h| h.key.starts_with(&cp)) {
                            consumed.push(st.pending.pop_front().unwrap());
                        }
                        if st.pending.is_empty() && !st.exhausted {
                            ensure_head(st, i, &mut fetch, &start, batch).await?;
                            if st.pending.is_empty() {
                                break; // exhausted: nothing more here in the group
                            }
                            continue;
                        }
                        break; // head stands outside the group (sorted: final)
                    }
                }
                for e in consumed {
                    last = Some(max_key(last, e.key));
                }
                out.push(RawLogical::CommonPrefix(cp));
            }
        }
    }
    // truncated only on real rest (rule d): after the limit break run
    // one peek round — head present = more data behind the cursor.
    let mut truncated = false;
    if !drained {
        for (i, st) in shards.iter_mut().enumerate() {
            ensure_head(st, i, &mut fetch, &start, batch).await?;
        }
        truncated = shards.iter().any(|st| !st.pending.is_empty());
    }
    Ok(MergeOutcome {
        entries: out,
        truncated,
        next_raw: truncated.then(|| last.clone()).flatten(),
    })
}

/// Cross-shard prefix scan with k-way merge (T10 list engine — shared
/// with the S3 backend side, Task 11): all shards whose range
/// `[prefix, upper)` intersects are read each via their leader route
/// (`/raft/{group}/list`, G1) and merged into one page
/// (`merge_list`). Errors (no shard, no leader, unreachable) as
/// String — the caller maps to its error code (meta API: 503;
/// S3 backend: S3Error).
///
/// `skip_register` (Plan 6 Task 8): drop register-shaped rows from the
/// fetched batches BEFORE the merge — the public meta API scans with
/// `true` (register rows belong to the data path: never listed, and the
/// cursor never names one; the S3 backend and the node UI pass `false`,
/// because for them the register rows ARE the listed objects). The
/// filter runs here and not in `merge_list`: the merge engine is shared,
/// and a pre-merge filter keeps its "cursor = last read key" contract —
/// for this scan that key is by construction a listable row.
pub async fn merged_prefix_scan(
    service: &MetaService,
    prefix: &[u8],
    upper: Option<&[u8]>,
    delimiter: Option<u8>,
    start_after: Option<&[u8]>,
    max_keys: usize,
    skip_register: bool,
) -> Result<MergeOutcome, String> {
    let shards = service.shards_intersecting(prefix, upper);
    if shards.is_empty() {
        return Err("no shard intersects the prefix range (map gappy?)".into());
    }
    // Leader per shard: from local handle (current_leader) + committed
    // membership address — same source as T9 forwards. Missing
    // locality/leadership/address -> Err (no proof, no half list).
    // Task 14: the range of the map entry is taken along — the fetch
    // filters the hits on [start, end) of the shard. The mother group
    // keeps right-key rows as RESIDUES in its redb after a split (SM
    // has no drop mechanism); without this filter such a key would
    // appear twice (left filtered out, right correct) or as a shadow —
    // with filter the union over the map children is exactly once.
    let mut leaders: Vec<(String, String, Vec<u8>, Vec<u8>)> = Vec::with_capacity(shards.len());
    for s in shards {
        let gid = s.id;
        let raft = match service.group(gid).await {
            Some(r) => r,
            None => return Err(format!("meta-shard {gid:?} is not locally replicated")),
        };
        let lid = match raft.current_leader().await {
            Some(l) => l,
            None => return Err(format!("meta-shard {gid:?}: no leader known")),
        };
        match service.member_addr(lid) {
            Some(a) if !a.is_empty() => leaders.push((meta_group_key(gid), a, s.start, s.end)),
            _ => return Err(format!("leader address unknown for shard {gid:?}")),
        }
    }
    let client = service.raft_client().clone();
    let shard_count = leaders.len();
    let prefix_param = String::from_utf8(prefix.to_vec()).expect("encoded prefix is UTF-8");
    let mut fetch = move |i: usize,
                          start: Option<Vec<u8>>,
                          lim: usize|
          -> BoxFuture<'static, Result<Vec<ListEntry>, String>> {
        let (gkey, addr, sstart, send) = leaders[i].clone();
        let client = client.clone();
        // Clone out of the closure environment before the `async move`
        // takes it — otherwise the closure is FnOnce, not FnMut.
        let prefix_param = prefix_param.clone();
        let start_str = match start.map(String::from_utf8) {
            None => None,
            Some(Err(_)) => {
                return Box::pin(async move { Err("shard-cursor is not valid UTF-8".to_string()) })
            }
            Some(Ok(s)) => Some(s),
        };
        Box::pin(async move {
            // Task 8 (skip_register): a filtered page can be short while
            // rows remain — the exhaustion decision stays with the RAW
            // page of the leader, so the loop fetches on until enough
            // rows are collected or the leader reports a short page.
            // Without skip_register the loop runs exactly once (the old
            // one-shot behavior).
            let mut acc: Vec<ListEntry> = Vec::new();
            let mut cursor = start_str;
            loop {
                let mut params: Vec<(String, String)> = vec![
                    ("prefix".into(), prefix_param.clone()),
                    ("limit".into(), lim.to_string()),
                ];
                if let Some(s) = &cursor {
                    params.push(("start_after".into(), s.clone()));
                }
                let url = format!("http://{addr}/raft/{gkey}/list");
                let res = match client.get(url).query(&params).send().await {
                    Ok(res) if res.status().is_success() => res,
                    Ok(res) => {
                        return Err(format!(
                            "leader list {gkey}@{addr}: HTTP {}",
                            res.status().as_u16()
                        ))
                    }
                    Err(e) => return Err(format!("leader list {gkey}@{addr}: {e}")),
                };
                let r: LeaderListResp = res
                    .json()
                    .await
                    .map_err(|e| format!("body of the leader list {gkey}: {e}"))?;
                let raw_count = r.entries.len();
                let last_raw = r.entries.last().map(|h| h.key.clone());
                for h in r.entries {
                    // Range fence (Task 14): hits outside the map
                    // range of this shard are residues (e.g. right-
                    // key rows of the mother after split) and are
                    // discarded here — the neighbor shard delivers
                    // them correctly.
                    let k = h.key.as_bytes();
                    if !(k >= sstart.as_slice() && (send.is_empty() || k < send.as_slice())) {
                        continue;
                    }
                    // Register filter (Task 8, skip_register only):
                    // register rows are data-path rows — the public
                    // meta scan never sees them, so the merge cursor
                    // (last read key) never names one.
                    if skip_register && register_shaped(h.value.as_bytes()) {
                        continue;
                    }
                    acc.push(ListEntry {
                        key: h.key.into_bytes(),
                        version: h.version,
                        value: h.value.into_bytes(),
                    });
                }
                if raw_count < lim || !skip_register || acc.len() >= lim {
                    break;
                }
                cursor = last_raw;
            }
            Ok(acc)
        })
    };
    merge_list(
        shard_count,
        prefix,
        delimiter,
        start_after,
        max_keys,
        &mut fetch,
    )
    .await
}

fn max_key(prev: Option<Vec<u8>>, k: Vec<u8>) -> Vec<u8> {
    match prev {
        Some(p) if p >= k => p,
        _ => k,
    }
}

/// Raw hit of the leader route (JSON wire form; keys/values are valid
/// UTF-8 per put contract — broken rows fail at the server, not
/// lossily at the client).
#[derive(Debug, Serialize, Deserialize)]
struct RawHit {
    key: String,
    version: u64,
    value: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct LeaderListResp {
    entries: Vec<RawHit>,
}

/// `GET /v1/meta/list` — see module head points 5/6. No hop forward:
/// every node reads the shard leaders directly (G1 route) and merges
/// here.
async fn list_h(State(api): State<MetaApi>, uri: Uri, Query(q): Query<ListQuery>) -> Response {
    // Rule 5 at the whole string border: bucket/prefix/start_after
    // strictly decoded — broken UTF-8 bytes (e.g. prefix=a%ff) must not
    // create a silent miss (empty page, truncated=false) from U+FFFD
    // replacement.
    let raw = uri.query();
    let bucket = match strict_query_string(raw, "bucket") {
        Ok(Some(s)) => s,
        Ok(None) => return err400("bucket is a required parameter"),
        Err(()) => return err400("bucket must be valid UTF-8"),
    };
    let prefix = match strict_query_string(raw, "prefix") {
        Ok(s) => s.unwrap_or_default(),
        Err(()) => return err400("prefix must be valid UTF-8"),
    };
    // Task 4 (Plan 3): reserved `!` prefix (upload sessions) is blocked
    // for the public API — 400 at the border, before scan/routing.
    if is_reserved_prefix(&prefix) {
        return err400("Blocked prefix: prefix must not start with !");
    }
    let start_after = match strict_query_string(raw, "start_after") {
        Ok(s) => s,
        Err(()) => return err400("start_after must be valid UTF-8"),
    };
    let p = match validate_list(&q, &bucket, &prefix, start_after.as_deref()) {
        Ok(v) => v,
        Err(e) => return err400(e),
    };
    let upper = prefix_upper(&p.prefix);
    // Task 11: the scan+merge itself is the shared engine
    // `merged_prefix_scan` (the same is used by the S3 backend side for
    // ListObjectsV2) — list_h stays the param validation + the API-view
    // mapping of the raw hits.
    let outcome = match merged_prefix_scan(
        &api.service,
        &p.prefix,
        upper.as_deref(),
        p.delimiter,
        p.start_after.as_deref(),
        p.max_keys,
        /*skip_register=*/ true,
    )
    .await
    {
        Ok(o) => o,
        Err(e) => return err503(e),
    };
    // Raw -> API view: cut off `bucket ++ [0]`, read record for etag/size.
    let strip = bucket.len() + 1;
    let mut entries: Vec<serde_json::Value> = Vec::with_capacity(outcome.entries.len());
    for e in outcome.entries {
        match e {
            RawLogical::Content(l) => {
                // Fence safety net (Plan 5 Task 3): the scan above
                // already leaves register-shaped rows out (skip_register,
                // Plan 6 Task 8 — so the cursor never names one and the
                // page counts listable keys only); the check stays at
                // the border so a later scan change cannot silently
                // list data-path rows.
                if register_shaped(&l.value) {
                    continue;
                }
                let path = match key_path(&l.key, strip) {
                    Ok(v) => v,
                    Err(msg) => return (StatusCode::INTERNAL_SERVER_ERROR, msg).into_response(),
                };
                let record: MetaRecord = match serde_json::from_slice(&l.value) {
                    Ok(r) => r,
                    Err(e) => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!("stored record {path} unreadable: {e}"),
                        )
                            .into_response()
                    }
                };
                entries.push(json!({
                    "key": path,
                    "version": l.version,
                    "etag": record.etag,
                    "size": record.size,
                }));
            }
            RawLogical::CommonPrefix(cp) => {
                let path = match key_path(&cp, strip) {
                    Ok(v) => v,
                    Err(msg) => return (StatusCode::INTERNAL_SERVER_ERROR, msg).into_response(),
                };
                entries.push(json!({ "prefix": path }));
            }
        }
    }
    let next = match outcome.next_raw.as_deref() {
        Some(r) => match key_path(r, strip) {
            Ok(v) => Some(v),
            Err(msg) => return (StatusCode::INTERNAL_SERVER_ERROR, msg).into_response(),
        },
        None => None,
    };
    (
        StatusCode::OK,
        axum::Json(json!({
            "entries": entries,
            "truncated": outcome.truncated,
            "next_start_after": next,
        })),
    )
        .into_response()
}

/// Raw key bytes -> path visible in the API (without `bucket ++ [0]`).
fn key_path(raw: &[u8], strip: usize) -> Result<String, String> {
    let inner = raw
        .get(strip..)
        .ok_or_else(|| format!("key shorter than bucket encoding: {raw:?}"))?;
    String::from_utf8(inner.to_vec()).map_err(|e| format!("key is not valid UTF-8: {e}"))
}

#[derive(Debug, Deserialize)]
struct LeaderListQuery {
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    start_after: Option<String>,
    limit: usize,
}

/// `GET /raft/{group}/list` — raw prefix scan of the leader of this
/// group (leader-local SM read, `ensure_linearizable(ReadIndex)` like
/// the GET; linearizability inherited, because the caller only sets the
/// handle at a node recognized as leader — followers here are a routing
/// error and answer 503). Parameters: percent-encoded UTF-8 strings;
/// `limit` in [1, 1000] (batch of the API merge, never larger than
/// max_keys). shortcut: the route decodes the cursor via axum's lossy
/// query layer (broken bytes from G1 hand become U+FFFD instead of 400)
/// — the public side keeps the strict rule, the internal caller sends
/// only self-generated cursors.
async fn leader_list_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    Query(q): Query<LeaderListQuery>,
) -> Response {
    // G1 first (pattern from raftbase::dispatch): 401 never reaches the
    // handler.
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let gid = match parse_meta_group_key(&group_key) {
        Some(g) => g,
        None => {
            return (
                StatusCode::NOT_FOUND,
                format!("unknown raft group: {group_key}"),
            )
                .into_response()
        }
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    if q.limit == 0 || q.limit > LIST_MAX_KEYS_CAP {
        return err400("limit between 1 and 1000");
    }
    if let Err(e) = handle.raft.ensure_linearizable(relaxed_read_index()).await {
        return err503(format!("linearizable leader read failed: {e}"));
    }
    let prefix = q.prefix.into_bytes();
    let after = q.start_after.map(String::into_bytes);
    let limit = q.limit;
    // Task 13: read at the SM clone DIRECTLY instead of via
    // `with_state_machine` — the trench channel hangs behind the parked
    // apply batch during quiesce; the direct read sees the same
    // fsynced state (acked => applied, before any request is answered —
    // all-applied ack from T9), and `relaxed_read_index` confirms the
    // leadership without waiting for re-gate entries (which are never
    // acked and therefore need not be visible).
    let read: Result<Vec<ListEntry>, std::io::Error> =
        handle.sm.list(&prefix, after.as_deref(), limit);
    match read {
        Ok(hits) => {
            let mut entries = Vec::with_capacity(hits.len());
            for h in hits {
                let key = match String::from_utf8(h.key) {
                    Ok(k) => k,
                    Err(e) => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!(" stored key is not UTF-8: {e}"),
                        )
                            .into_response()
                    }
                };
                let value = match String::from_utf8(h.value) {
                    Ok(v) => v,
                    Err(e) => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!(" stored value is not UTF-8: {e}"),
                        )
                            .into_response()
                    }
                };
                entries.push(RawHit {
                    key,
                    version: h.version,
                    value,
                });
            }
            (StatusCode::OK, axum::Json(LeaderListResp { entries })).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("state-machine: {e}"),
        )
            .into_response(),
    }
}

/// Group key `meta-<u64>` (format: `meta_group_key`) back to GroupId.
fn parse_meta_group_key(key: &str) -> Option<GroupId> {
    key.strip_prefix("meta-")
        .and_then(|n| n.parse::<u64>().ok())
        .map(GroupId)
}

/// GET `/raft/{group}/split-key` (Task 16): median split key of the
/// shard for the planner and the debug CLI (`nodaric meta split-key`).
/// G1 like the other internal group routes; leadership certificate like
/// `leader_list_h` (a non-leader answers 503 — the median should come
/// from the leader view, the shortest way to a fresh scan). The scan
/// runs against the COMMITTED shard range of the watcher: residues of
/// earlier splits (rows >= old split_key in the mother) stay out of
/// consideration. Answers: 200 `{split_key_b64}`; 409 = degenerate
/// (under two different keys in the range — a split would be a child
/// with zero rows, and the range no longer names the group). 409
/// instead of 400, because the request is well-formed and the GROUP
/// STATE forbids the split; the planner treats both as "no decision for
/// this tick". The scan reads the fsynced SM state directly (T13 read
/// pattern) and would also work at a quiesced group — the planner
/// flight asks BEFORE every quiesce, the route stays unaffected.
async fn split_key_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    if let Err(e) = handle.raft.ensure_linearizable(relaxed_read_index()).await {
        return err503(format!("linearizable leader read failed: {e}"));
    }
    let range = meta.shard(gid);
    let (start, end) = match &range {
        Some(shard) => (
            shard.start.as_slice(),
            if shard.end.is_empty() {
                None
            } else {
                Some(shard.end.as_slice())
            },
        ),
        // Group without map entry (genesis before commit, manual CLI
        // diagnosis): full group as range — compute_plan checks the
        // real border.
        None => (&[][..], None),
    };
    use base64::Engine as _;
    match handle.sm.median_key(start, end) {
        Ok(Some(key)) => (
            StatusCode::OK,
            axum::Json(json!({ "split_key_b64": base64::prelude::BASE64_STANDARD.encode(&key) })),
        )
            .into_response(),
        Ok(None) => (
            StatusCode::CONFLICT,
            axum::Json(json!({"error": "under two different keys in the shard range — a split would be an empty child"})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("state-machine: {e}"),
        )
            .into_response(),
    }
}

/// ReadIndex with relaxed applied barrier (Task 13): the quorum round
/// trip confirms the leadership as usual; waited for is the office noop
/// instead of every committed entry. Rationale: a write that never
/// passed the quiesce gate is never acked — linearizable reads do not
/// need to see it, but all acked (which were applied on ALL replicas
/// before their ack, all-applied ack from T9). Without relaxed every
/// re-gate write in the log would block the reads until the release.
fn relaxed_read_index() -> LinearizerOption {
    LinearizerOption::from(ReadPolicy::ReadIndex).with_relaxed(true)
}

/// Fence read (Plan 5 Task 3): the current row under `key` from the SM
/// clone of the handle, linearizable (relaxed ReadIndex like the GET
/// path — a quiesce gate must not cripple the lock). `Err` = the read
/// did not run locally (follower/SM error): the caller leaves the check
/// to the executing leader — the write is forwarded there or fails, a
/// successful write presupposes a leader that checks after (see caller
/// comment in `local_write`).
async fn fence_read(handle: &GroupHandle, key: &[u8]) -> Result<Option<MetaValue>, ()> {
    handle
        .raft
        .ensure_linearizable(relaxed_read_index())
        .await
        .map_err(|_| ())?;
    handle.sm.get(key).map_err(|_| ())
}

// ---------------------------------------------------------------------------
// Task 13 (split part A): G1 verbs on the group — quiesce, snapshot
// fetch, learner rudiment, right genesis instance. Only for the
// SplitDriver of the config leader intended; same secret as the
// raft_router (G1).
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct QuiesceReq {
    gated: bool,
    /// Optional, explicit gate deadline in ms (Task 14 backstop test);
    /// without field the standard TTL applies (sm.rs `GATE_TTL`).
    /// Clamp [1, 3600000].
    #[serde(default)]
    ttl_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct LearnerReq {
    /// NodeId in canonical hex form.
    node: nodaric_raftbase::NodeId,
    /// RPC address for the membership (addr only needed on add).
    #[serde(default)]
    addr: String,
}

#[derive(Debug, Deserialize)]
struct ChangeVotersReq {
    /// The full new voter set (hex node IDs).
    voters: Vec<nodaric_raftbase::NodeId>,
}

/// POST `/raft/{group}/quiesce {gated}`: close the gate of the local SM
/// (answers with the watermark = local committed AT CLOSING) or open
/// it. Read and stats paths stay serviceable (sm.rs gate docs).
async fn quiesce_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    axum::Json(req): axum::Json<QuiesceReq>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    if !req.gated {
        handle.sm.gate().resume();
        return (StatusCode::OK, axum::Json(json!({ "gated": false }))).into_response();
    }
    // Read watermark, THEN set gate: entries that commit between read
    // and gate set do not move the watermark down — the batch that
    // contains the watermark runs safely through (start <= watermark),
    // so in the end applied >= watermark always holds.
    let watermark = match handle
        .raft
        .with_raft_state(|st| st.local_committed().map(|id| id.index()).unwrap_or(0))
        .await
    {
        Ok(w) => w,
        Err(fatal) => return err503(format!("raft-state: {fatal}")),
    };
    handle.sm.gate().quiesce_ttl(
        watermark,
        Duration::from_millis(
            req.ttl_ms
                .unwrap_or(GATE_TTL.as_millis() as u64)
                .clamp(1, 3_600_000),
        ),
    );
    (
        StatusCode::OK,
        axum::Json(json!({ "gated": true, "watermark": watermark })),
    )
        .into_response()
}

/// GET `/raft/{group}/snapshot`: fresh snapshot of the local group as
/// T5 envelope (vote + meta + base64 data). Built at the SM clone — the
/// apply worker can be parked (quiesce window), the
/// `with_state_machine`-/get-snapshot channel would hang behind it.
async fn snapshot_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    let (sm_meta, data) = match handle.sm.snapshot_now().await {
        Ok(v) => v,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("snapshot: {e}")).into_response()
        }
    };
    let vote = match handle.raft.with_raft_state(|st| *st.vote_ref()).await {
        Ok(v) => v,
        Err(fatal) => return err503(format!("raft-state: {fatal}")),
    };
    use base64::Engine as _;
    let envelope = SnapshotEnvelope::<MetaTypeConfig> {
        vote,
        meta: sm_meta,
        data_base64: base64::prelude::BASE64_STANDARD.encode(&data),
    };
    (StatusCode::OK, axum::Json(envelope)).into_response()
}

/// POST `/raft/{group}/add-learner {node, addr}`: take node in as
/// learner of the group (openraft `add_learner`, non-blocking — the
/// driver runs with request deadline). A leadership/timeout error comes
/// back as 503; the driver thus breaks the prepare off.
async fn add_learner_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    axum::Json(req): axum::Json<LearnerReq>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    match handle
        .raft
        .add_learner(req.node, NodeInfo { addr: req.addr }, false)
        .await
    {
        Ok(resp) => (
            StatusCode::OK,
            axum::Json(json!({ "ok": true, "index": resp.log_id.index() })),
        )
            .into_response(),
        Err(e) => err503(format!("add-learner {gid:?} <- {}: {e}", req.node)),
    }
}

/// POST `/raft/{group}/remove-learner {node}`: pull the learner entry
/// back (abort cleanup). Guard: only a node that is no voter is removed
/// — removing a (re-)drop on a voter would be a membership
/// disturbance, so the route answers 200 noop.
async fn remove_learner_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    axum::Json(req): axum::Json<LearnerReq>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    let metrics = handle.raft.metrics().borrow_watched().clone();
    let mem = metrics.membership_config.membership();
    let is_voter = mem.voter_ids().any(|v| v == req.node);
    if is_voter || mem.get_node(&req.node).is_none() {
        return (StatusCode::OK, axum::Json(json!({ "noop": true }))).into_response();
    }
    let mut victims = std::collections::BTreeSet::new();
    victims.insert(req.node);
    match handle
        .raft
        .change_membership(ChangeMembers::RemoveNodes(victims), true)
        .await
    {
        Ok(_) => (StatusCode::OK, axum::Json(json!({ "removed": true }))).into_response(),
        Err(e) => err503(format!("remove-learner {gid:?} <- {}: {e}", req.node)),
    }
}

/// POST `/raft/{group}/change-voters {voters:[hex-node-id]}`: set the
/// full voter set (member replace, Task 15). At the SAME node as
/// `add/remove-learner` (group leader, G1). `retain=false`: the no
/// longer named (dead) node falls entirely out of the membership, is
/// not kept back as learner. openraft commits the membership entry
/// against the live majority — the REMOVED node does not need to be
/// reachable for that (replace.rs docs, source 0.10.2
/// `change_membership`).
async fn change_voters_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    axum::Json(req): axum::Json<ChangeVotersReq>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    let voters: std::collections::BTreeSet<_> = req.voters.into_iter().collect();
    match handle
        .raft
        .change_membership(ChangeMembers::ReplaceAllVoters(voters), false)
        .await
    {
        Ok(resp) => (
            StatusCode::OK,
            axum::Json(json!({ "ok": true, "index": resp.log_id.index() })),
        )
            .into_response(),
        Err(e) => err503(format!("change-voters {gid:?}: {e}")),
    }
}

#[derive(Debug, Deserialize)]
struct TransferReq {
    /// Target voter in canonical hex form.
    node: nodaric_raftbase::NodeId,
}

/// POST `/raft/{group}/transfer-leader {node}` (Task 18): take the
/// leadership from the running leader and transfer it to the target
/// voter — the thin admin seam for the crash matrix (`Raft::trigger()
/// .transfer_leader`, openraft 0.10.2). If a follower is called, the
/// trigger fails (no leader core) and the route answers 503; the caller
/// picks the leader like at all leader routes (hop-rule pattern).
async fn transfer_leader_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    axum::Json(req): axum::Json<TransferReq>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta group {gid:?} not locally replicated"),
        )
            .into_response();
    };
    match handle.raft.trigger().transfer_leader(req.node).await {
        Ok(()) => (
            StatusCode::OK,
            axum::Json(json!({ "transferred": req.node.to_string() })),
        )
            .into_response(),
        Err(e) => err503(format!("transfer-leader {gid:?} -> {}: {e}", req.node)),
    }
}

/// POST `/raft/{group}/split-start`: bring up the instance of the
/// (right) group locally WITHOUT `initialize` — the genesis comes from
/// the snapshot install (its meta row carries membership and applied
/// point). Idempotent.
async fn split_start_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
) -> Response {
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    match meta.start_group_local(gid).await {
        Ok(started) => (StatusCode::OK, axum::Json(json!({ "started": started }))).into_response(),
        Err(e) => err503(format!("split-start {gid:?}: {e}")),
    }
}

/// POST `/raft/{group}/split-drop`: end the local instance of the group
/// (abort cleanup). Log/rows stay in the `meta.redb` — GC is Task 15.
/// `split-drop` carries the same guard as `split-reset`: a group the
/// committed config map names is not ended (409) — otherwise a rollback
/// with stale view could take a living shard group out of service
/// (plausibility class to C1).
async fn split_drop_h(
    State(admin): State<AdminState>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
) -> Response {
    if g1_denied(&admin.meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    if admin
        .config
        .local_shard_map()
        .await
        .shards
        .contains_key(&gid)
    {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({ "error": format!("group {gid:?} is in the committed map — drop forbidden") })),
        )
            .into_response();
    }
    let stopped = admin.meta.stop_group(gid).await;
    (StatusCode::OK, axum::Json(json!({ "stopped": stopped }))).into_response()
}

/// POST `/raft/{group}/split-reset` (Task 14): end the instance AND
/// delete the redb traces of the group (log, log state, SM rows,
/// marker) — for the rollback funnel of the split driver and as pre-run
/// of every genesis ship, so the install meets a PRISTINE group again.
/// Why needed (openraft-0.10.2, following_handler::install_full_snapshot):
/// a snapshot with `last_log_id <= local_committed` is SILENTLY
/// discarded, and LogId compares the leader term FIRST — the right
/// genesis group elected itself after the first inoculation (term 2),
/// the mother snapshot carries term 1: the second install would be
/// ignored as "already covered" and the group left with old applied
/// pointer. Guard against the COMMITTED config map
/// (`ConfigRole::local_shard_map`, apply lag milliseconds): groups it
/// names are inviolable (409 — never delete map-active data; the driver
/// side breaks HARD on 409, split.rs ship pre-run). Missing instance is
/// purged anyway (the disk remainder is exactly the poisoning source —
/// on empty DB the purge is a no-op).
async fn split_reset_h(
    State(admin): State<AdminState>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
) -> Response {
    if g1_denied(&admin.meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    if admin
        .config
        .local_shard_map()
        .await
        .shards
        .contains_key(&gid)
    {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({ "error": format!("group {gid:?} is in the committed map — reset forbidden") })),
        )
            .into_response();
    }
    let stopped = admin.meta.stop_group(gid).await;
    match admin.meta.purge_group(gid).await {
        Ok(()) => (
            StatusCode::OK,
            axum::Json(json!({ "stopped": stopped, "purged": true })),
        )
            .into_response(),
        Err(e) => err503(format!("split-reset {gid:?}: {e}")),
    }
}

#[derive(Debug, Deserialize)]
struct OwnsQuery {
    key_b64: String,
}

/// GET `/raft/{group}/owns?key_b64=` (Task 14): map certificate without
/// consensus, from BOTH maps: `in_range`/`owner`/`epoch` come from the
/// watcher-synced ROUTING view of the MetaService — exactly the one the
/// handlers decide by (the split driver waits for its turning over
/// before it unquiesces: split.rs step 5); `authoritative_owner`/
/// `authoritative_epoch` from the COMMITTED config state machine (apply
/// lag ms) — the binding map. The two differ at most by the watcher
/// tick (2 s); diagnosis and driver read what they need.
async fn owns_h(
    State(admin): State<AdminState>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    Query(q): Query<OwnsQuery>,
) -> Response {
    if g1_denied(&admin.meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(gid) = parse_meta_group_key(&group_key) else {
        return (
            StatusCode::NOT_FOUND,
            format!("unknown raft group: {group_key}"),
        )
            .into_response();
    };
    use base64::Engine as _;
    let Ok(key) = base64::prelude::BASE64_STANDARD.decode(&q.key_b64) else {
        return err400("key_b64 is not valid base64");
    };
    let owner = admin.meta.shard_for(&key);
    let auth_map = admin.config.local_shard_map().await;
    let auth = auth_map.shard_for(&key);
    (
        StatusCode::OK,
        axum::Json(json!({
            "in_range": owner.as_ref().is_some_and(|o| o.id == gid),
            "owner": owner.as_ref().map(|o| o.id.0),
            "epoch": owner.as_ref().map(|o| o.epoch),
            "authoritative_owner": auth.as_ref().map(|o| o.id.0),
            "authoritative_epoch": auth.as_ref().map(|o| o.epoch),
        })),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Core: local execution, forward, all-applied ack
// ---------------------------------------------------------------------------

impl MetaApi {
    /// Fencing admission (Task 14): determine the target group of the
    /// request and check the pin guess of the caller against the locally
    /// committed map. `Fence::Reply` = done (570/503 — the caller is
    /// provably stale resp. the map is empty); `Fence::Serve(gid)` =
    /// execute: without pin routed via the own map (self-heal), with
    /// known pin per pin (same group, otherwise it would be redirect),
    /// with unknown pin per pin — here the caller map is presumed
    /// FRESHER than mine (right genesis before map commit); the write
    /// pad takes the group only with genesis reservation
    /// (`pinned_group`).
    fn fence(&self, headers: &HeaderMap, key: &[u8]) -> Fence {
        let pin = header_u64(headers, META_GROUP_HEADER).map(GroupId);
        let epoch = header_u64(headers, META_EPOCH_HEADER);
        let owner = self.service.shard_for(key);
        let pin_entry = pin.and_then(|p| self.service.shard(p));
        match check_ownership(pin, epoch, pin_entry.as_ref(), owner.as_ref()) {
            Ownership::Serve => match pin.or_else(|| owner.as_ref().map(|o| o.id)) {
                Some(gid) => Fence::Serve(gid),
                None => Fence::Reply(err503("no shard for key (shard map without match)")),
            },
            Ownership::Redirect { shard, epoch } => Fence::Reply(fence570(shard, epoch)),
            Ownership::NoShard => {
                Fence::Reply(err503("fencing: key without shard in the local map"))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn local_write(
        &self,
        headers: &HeaderMap,
        key: &[u8],
        cmd: MetaCmd,
        is_delete: bool,
        method: reqwest::Method,
        path: &'static str,
        query: Option<&str>,
        body: Vec<u8>,
    ) -> Response {
        // 570 consumer loop (module docs 7): exactly ONE refetch — the
        // watcher is <= 2 s old, mostly mere rerouting via the now
        // fresh map suffices. Second 570 -> 503 with idempotency note.
        let mut refetched = false;
        loop {
            let gid = match self.fence(headers, key) {
                Fence::Reply(r) => return r,
                Fence::Serve(g) => g,
            };
            // Get target group locally (Task 14): map-known groups as
            // before; an unknown pin target only with genesis
            // reservation of the driver (`pinned_group`/`pinned_handle`)
            // — never a blind flight into foreign log prefixes.
            let handle = match self.service.pinned_handle(gid).await {
                Some(h) => h,
                None => return err503("meta-shard is not locally replicated"),
            };
            // Fence (Plan 5 Task 3): a target row that parses as
            // ObjectRegister belongs to the data path — overwriting
            // (Put) and deleting (Delete) are 400 `register_keyspace`
            // at the border, BEFORE the commit. If the read does not
            // run locally (follower: the write is forwarded to the
            // leader, whose handler runs the same fence again; other
            // errors: the write failed the same way), the check is
            // skipped — no silent detour: a successful write presupposes
            // a healthy executing leader, and it checks after.
            //
            // Conditional apply (Plan 6 Task 7, closes the fence TOCTOU
            // window): when the fence read ran, the write carries the
            // row version it saw (`expected_version`, `None` = row
            // absent). The SM apply rejects the write if the row
            // changed since the fence read (a racing data-plane
            // register commit in between) — the fresh register row is
            // never clobbered, and the racing write gets 409
            // `row_conflict` instead of the old silent clobber.
            let expected_version = match fence_read(&handle, key).await {
                Ok(Some(v)) if register_shaped(&v.value) => return err_register_keyspace(),
                Ok(v) => Some(v.map(|v| v.version)),
                // The check did not run locally: plain write (the
                // leader runs the fence again on the forward path).
                Err(_) => None,
            };
            let write_cmd = match expected_version {
                Some(expected) => match &cmd {
                    MetaCmd::Put { key, value } => MetaCmd::PutConditional {
                        key: key.clone(),
                        value: value.clone(),
                        expected_version: expected,
                    },
                    MetaCmd::Delete { key } => MetaCmd::DeleteConditional {
                        key: key.clone(),
                        expected_version: expected,
                    },
                    other => other.clone(),
                },
                None => cmd.clone(),
            };
            // Ack deadline on the client_write itself (Task 13): a
            // parked quiesce gate never lets apply run through — without
            // this deadline the handler would hang indefinitely, instead
            // of answering 503 with idempotency note on time (the entry
            // may be committed; identical semantics to the error branch
            // below).
            match tokio::time::timeout(ACK_TIMEOUT, handle.raft.client_write(write_cmd)).await {
                Err(_elapsed) => return err503(format!("write ack timeout: {RETRY_NOTE}")),
                Ok(Ok(resp)) => {
                    let target = resp.log_id.index();
                    if !self.wait_all_applied(gid, &handle.raft, target).await {
                        return err503(format!("all-applied ack timeout: {RETRY_NOTE}"));
                    }
                    // Conditional apply (Task 7): the target row
                    // changed since the fence read — the write was
                    // rejected at apply and the row is untouched (the
                    // write that changed it wins).
                    if resp.data.rejected {
                        return err_row_conflict();
                    }
                    return if is_delete {
                        if resp.data.existed {
                            (
                                StatusCode::NO_CONTENT,
                                [(META_VERSION_HEADER, resp.data.version.to_string())],
                            )
                                .into_response()
                        } else {
                            err404()
                        }
                    } else {
                        (
                            StatusCode::OK,
                            axum::Json(json!({"version": resp.data.version})),
                        )
                            .into_response()
                    };
                }
                Ok(Err(e)) => match e.forward_to_leader() {
                    Some(fwd) => {
                        match self
                            .forward(
                                headers,
                                &handle.raft,
                                fwd,
                                gid,
                                method.clone(),
                                path,
                                query,
                                body.clone(),
                                /*retry_note=*/ true,
                            )
                            .await
                        {
                            ForwardOutcome::Done(r) => return r,
                            ForwardOutcome::Redirect570 => {
                                if refetched {
                                    return err503(format!("{FENCE_EXHAUSTED}; {RETRY_NOTE}"));
                                }
                                refetched = true;
                                continue;
                            }
                        }
                    }
                    // Every failed write attempt CAN be committed
                    // (e.g. leader change after log append) — note only
                    // for writes, never for reads.
                    None => return err503(format!("write: {e}; {RETRY_NOTE}")),
                },
            }
        }
    }

    /// After ForwardToLeader: exactly one forward attempt to the
    /// leader. If the incoming request already carries the hop header,
    /// it is over (503). `retry_note` only for writes: their failed
    /// forward may have masked an entry executed at the leader — a GET
    /// never says "write may be committed". Task 14: the forward pins
    /// its group (`X-Nodar-Meta-Group`) — if the target per its
    /// (fresher) map sees a different child, 570 comes back, which the
    /// caller consumes as `Redirect570` (refetch exactly once); the 570
    /// is never relayed outside.
    #[allow(clippy::too_many_arguments)] // pin + hop + relay semantics require the full request form
    async fn forward(
        &self,
        headers: &HeaderMap,
        raft: &MetaRaft,
        fwd: &ForwardToLeader<MetaTypeConfig>,
        pin: GroupId,
        method: reqwest::Method,
        path: &'static str,
        query: Option<&str>,
        body: Vec<u8>,
        retry_note: bool,
    ) -> ForwardOutcome {
        match hop_action(headers.contains_key(META_HOP_HEADER)) {
            HopAction::TooManyHops => {
                return ForwardOutcome::Done(err503(
                    "hop limit reached: request was already forwarded",
                ))
            }
            HopAction::ForwardOnce => {}
        }
        let Some(addr) = self.leader_addr(raft, fwd).await else {
            return ForwardOutcome::Done(err503("leader address unknown"));
        };
        let mut url = format!("http://{addr}{path}");
        if let Some(q) = query {
            url.push('?');
            url.push_str(q);
        }
        let mut req = self
            .forward_client
            .request(method, url)
            .header(META_HOP_HEADER, "1")
            .header(META_GROUP_HEADER, pin.0.to_string());
        if !body.is_empty() {
            req = req.body(body);
        }
        match req.send().await {
            // 570 non-relay clause: the pinning caller decides over
            // refetch/503, the body never goes through.
            Ok(res) if res.status().as_u16() == FENCED_STATUS => ForwardOutcome::Redirect570,
            Ok(res) => ForwardOutcome::Done(relay(res).await),
            // Timeout/connection refused: the leader is possibly dead —
            // for the client not distinguishable from a later 503.
            // The idempotency promise applies only to writes (retry_note).
            Err(e) if retry_note => ForwardOutcome::Done(err503(format!(
                "forward to leader failed: {e}; {RETRY_NOTE}"
            ))),
            Err(e) => ForwardOutcome::Done(err503(format!("forward to leader failed: {e}"))),
        }
    }

    /// Leading node address: ID from the ForwardToLeader error
    /// (fallback: local metric), address from the config-committed
    /// membership (`member_addr` = watcher view of
    /// `ConfigRole::nodes()`); the NodeInfo hint in the error only as
    /// fallback.
    async fn leader_addr(
        &self,
        raft: &MetaRaft,
        fwd: &ForwardToLeader<MetaTypeConfig>,
    ) -> Option<String> {
        let id = fwd.leader_id.or(raft.current_leader().await)?;
        if let Some(addr) = self.service.member_addr(id) {
            if !addr.is_empty() {
                return Some(addr);
            }
        }
        fwd.leader_node
            .as_ref()
            .map(|n| n.addr.clone())
            .filter(|a| !a.is_empty())
    }

    /// Ack path: all replicas of the group must report applied >=
    /// target. Normal source: the committed map. Missing map entry
    /// (Task 14: pinned genesis group on a node with still old map) ->
    /// the committed membership of the RAFT group itself is decisive —
    /// its nodes carry the same addresses (split.rs meta row).
    async fn wait_all_applied(&self, gid: GroupId, raft: &MetaRaft, target: u64) -> bool {
        let addrs: Vec<String> = match self.service.shard(gid) {
            Some(shard) => shard
                .replicas
                .iter()
                .map(|r| self.service.member_addr(*r).unwrap_or_default())
                .collect(),
            None => raft
                .metrics()
                .borrow_watched()
                .committed_membership_config
                .nodes()
                .map(|(_id, node)| node.addr.clone())
                .collect(),
        };
        // Unknown member address -> empty string -> request fails
        // -> timeout (deliberately conservative: no proof, no 200).
        wait_all_applied(
            self.service.raft_client(),
            &meta_group_key(gid),
            &addrs,
            target,
            ACK_TIMEOUT,
        )
        .await
    }
}

/// Hop rule (pure, testable): ForwardToLeader on a FIRST request ->
/// forward once; on an already forwarded request -> 503.
#[derive(Debug, PartialEq, Eq)]
enum HopAction {
    ForwardOnce,
    TooManyHops,
}

fn hop_action(hop_seen: bool) -> HopAction {
    if hop_seen {
        HopAction::TooManyHops
    } else {
        HopAction::ForwardOnce
    }
}

// ---------------------------------------------------------------------------
// Task 14 (fencing, spec §5B): 570 not_shard_owner — decision, body
// and refetch rule. The forward path is internal consumer; on the
// public surface the same 570 body answers pinning clients.
// ---------------------------------------------------------------------------

/// Result of the ownership check against the locally committed map.
#[derive(Debug, PartialEq, Eq)]
pub enum Ownership {
    /// This map names the pinned group (and, if given, the known
    /// epoch matches) — serve locally resp. self-heal-route.
    Serve,
    /// The key belongs per fresh map to an OTHER child: 570 with target
    /// shard and its epoch (client refetches the map, retries once).
    Redirect { shard: GroupId, epoch: u64 },
    /// Map hole: no shard claims the key (after pin request) — 503.
    NoShard,
}

/// Certificate of the locally committed map for a pinned request (pure,
/// unit-testable). `pin_entry` = `map.shard(pinned)`, `owner` =
/// `map.shard_for(key)`; `pinned`/`epoch_known` = the guess of the
/// caller. Rules (spec §5B):
///
/// * Pin unknown (`pin_entry = None`) -> Serve: MY map can be poorer
///   than the caller's (right genesis before map commit, own watcher
///   lag) — a node that does not know the pinned group must not deny
///   the caller the ownership; it serves per pin (write path only with
///   genesis reservation, service.rs `pinned_group`).
/// * Pin known, owner != pin -> Redirect — the range of the pinned
///   group has left the key: caller stale, target = owner with ITS
///   epoch.
/// * Pin known, owner == pin, deviating known epoch -> Redirect to
///   the same group (spec: "or the epoch does not match").
/// * Pin known, no owner at all -> NoShard (map hole) — 503.
/// * Without pin: epoch-only against the owner check; without both
///   headers nothing to check — the handler routes via `owner` and thus
///   already self-heals against the fresh map.
pub fn check_ownership(
    pinned: Option<GroupId>,
    epoch_known: Option<u64>,
    pin_entry: Option<&ShardWire>,
    owner: Option<&ShardWire>,
) -> Ownership {
    if pinned.is_none() {
        return match owner {
            Some(o) if epoch_known.is_some_and(|e| e != o.epoch) => Ownership::Redirect {
                shard: o.id,
                epoch: o.epoch,
            },
            _ => Ownership::Serve,
        };
    };
    let Some(pe) = pin_entry else {
        return Ownership::Serve;
    };
    match owner {
        Some(o) if o.id != pe.id => Ownership::Redirect {
            shard: o.id,
            epoch: o.epoch,
        },
        Some(_) => {
            if epoch_known.is_some_and(|e| e != pe.epoch) {
                Ownership::Redirect {
                    shard: pe.id,
                    epoch: pe.epoch,
                }
            } else {
                Ownership::Serve
            }
        }
        None => Ownership::NoShard,
    }
}

/// 570 response body (contract of both surfaces): `{ "shard": <u64>, "epoch": <u64> }`.
fn fence570(shard: GroupId, epoch: u64) -> Response {
    let status = StatusCode::from_u16(FENCED_STATUS).expect("570 is a valid status");
    (
        status,
        axum::Json(json!({ "shard": shard.0, "epoch": epoch })),
    )
        .into_response()
}

/// Read u64 header (pin formats are decimal); junk value -> None.
fn header_u64(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

/// Target decision of the fencing admission: execute on `gid` (own map
/// or known/unknown pin target) or already answered (570/503).
enum Fence {
    Serve(GroupId),
    Reply(Response),
}

/// Outcome of a forward: finished answer OR consumable 570 (the caller
/// refetches exactly once and repeats; never relayed as 570 outside —
/// that is only admission check, when the client itself pins).
enum ForwardOutcome {
    Done(Response),
    Redirect570,
}

/// Polls the applied indices of ALL replicas (route
/// `/raft/{group}/applied`, G1-authenticated) until every reports
/// `applied >= target`. Per round all open replicas are queried
/// PARALLEL (`join_all`), so a slow or dead peer does not inflate the
/// round by a multiple of its single timeout; the total deadline stays
/// hard upper bound. `false` on deadline expiry or permanently
/// unreachable replica — caller then answers 503 with `RETRY_NOTE`. No
/// commit/match index: only the fsynced SM pointer counts (documented
/// in raftbase `handle_applied`).
pub async fn wait_all_applied(
    client: &reqwest::Client,
    group_key: &str,
    replicas: &[String],
    target: u64,
    timeout: Duration,
) -> bool {
    if replicas.is_empty() {
        return false;
    }
    let deadline = Instant::now() + timeout;
    let mut pending: Vec<&String> = replicas.iter().collect();
    while Instant::now() < deadline {
        let round = pending.into_iter().map(|addr| async move {
            (addr, applied_reached(client, addr, group_key, target).await)
        });
        pending = join_all(round)
            .await
            .into_iter()
            .filter_map(|(addr, ok)| (!ok).then_some(addr))
            .collect();
        if pending.is_empty() {
            return true;
        }
        // Never sleep beyond the total deadline.
        let rest = deadline.saturating_duration_since(Instant::now());
        tokio::time::sleep(std::cmp::min(POLL_INTERVAL, rest)).await;
    }
    false
}

/// Single query of a replica: does it already report `applied >=
/// target`?
async fn applied_reached(
    client: &reqwest::Client,
    addr: &str,
    group_key: &str,
    target: u64,
) -> bool {
    match client
        .get(format!("http://{addr}/raft/{group_key}/applied"))
        .timeout(POLL_REQ_TIMEOUT)
        .send()
        .await
    {
        Ok(res) if res.status().is_success() => {
            matches!(res.json::<AppliedReport>().await, Ok(rep) if rep.applied_index >= target)
        }
        _ => false,
    }
}

/// Relay answer bodyless: status + content type + the metadata header
/// (`x-nodar-meta-version`); the leader has already produced the final
/// answer incl. ack logic.
async fn relay(res: reqwest::Response) -> Response {
    let status =
        StatusCode::from_u16(res.status().as_u16()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    let ct = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let version = res
        .headers()
        .get(META_VERSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = match res.bytes().await {
        Ok(b) => b,
        Err(e) => return err503(format!("forward body: {e}")),
    };
    let mut builder = Response::builder().status(status);
    if let Some(ct) = ct {
        builder = builder.header(axum::http::header::CONTENT_TYPE, ct);
    }
    if let Some(v) = version {
        builder = builder.header(META_VERSION_HEADER, v);
    }
    builder
        .body(bytes.into())
        .unwrap_or_else(|_| err503("forward response malformed"))
}

fn value_response(bucket: &str, path: &str, v: MetaValue) -> Response {
    let record: MetaRecord = match serde_json::from_slice(&v.value) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("stored record unreadable: {e}"),
            )
                .into_response()
        }
    };
    (
        StatusCode::OK,
        axum::Json(json!({
            "bucket": bucket,
            "path": path,
            "version": v.version,
            "etag": record.etag,
            "size": record.size,
            "meta_json": record.meta_json,
        })),
    )
        .into_response()
}

fn err400(msg: impl Into<String>) -> Response {
    (StatusCode::BAD_REQUEST, msg.into()).into_response()
}

fn err404() -> Response {
    (StatusCode::NOT_FOUND, "not_found").into_response()
}

fn err503(msg: impl Into<String>) -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, msg.into()).into_response()
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // --- Task-10 helper: synthetic shard scans (SM semantics rebuilt) ---

    fn keys(ks: &[&[u8]]) -> Vec<Vec<u8>> {
        ks.iter().map(|k| k.to_vec()).collect()
    }

    fn raw_hit(key: &[u8], version: u64) -> ListEntry {
        ListEntry {
            key: key.to_vec(),
            version,
            value: b"{}".to_vec(),
        }
    }

    /// Rebuilds `MetaStateMachine::list`: prefix window, exclusive
    /// (clamped) cursor, limit at the scan — sorted set input.
    fn fake_scan(
        set: &[Vec<u8>],
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Vec<ListEntry> {
        let after = start_after.filter(|a| *a >= prefix);
        set.iter()
            .filter(|k| k.starts_with(prefix))
            .filter(|k| after.is_none_or(|a| k.as_slice() > a))
            .take(limit)
            .map(|k| {
                let idx = set.iter().position(|x| x == k).unwrap() as u64 + 1;
                raw_hit(k, idx)
            })
            .collect()
    }

    type Calls = std::cell::RefCell<Vec<(usize, Option<Vec<u8>>, usize)>>;
    // Type complexity (clippy) resolved out of the signature.
    type PageFetch = futures::future::Ready<Result<Vec<ListEntry>, String>>;

    fn merge_over<'a>(
        sets: &'a [Vec<Vec<u8>>],
        prefix: &'a [u8],
        calls: &'a Calls,
    ) -> impl FnMut(usize, Option<Vec<u8>>, usize) -> PageFetch + 'a {
        move |i, start, lim| {
            calls.borrow_mut().push((i, start.clone(), lim));
            futures::future::ready(Ok(fake_scan(&sets[i], prefix, start.as_deref(), lim)))
        }
    }

    fn logical(o: &MergeOutcome) -> Vec<String> {
        o.entries
            .iter()
            .map(|e| match e {
                RawLogical::Content(l) => String::from_utf8_lossy(&l.key).into_owned(),
                RawLogical::CommonPrefix(c) => String::from_utf8_lossy(c).into_owned(),
            })
            .collect()
    }

    /// (a)+(b): collapse under prefix, deduplicated, sorted; contents
    /// and cp entries together in counted order; contents keep
    /// version/value.
    #[tokio::test]
    async fn merge_delimiter_collapses_sorts_and_dedupes() {
        let sets = vec![keys(&[
            b"b\x00dir/x",
            b"b\x00dir/y",
            b"b\x00other/p",
            b"b\x00top",
        ])];
        let calls = Calls::default();
        let o = merge_list(
            1,
            b"b\x00",
            Some(b'/'),
            None,
            10,
            merge_over(&sets, b"b\x00", &calls),
        )
        .await
        .unwrap();
        assert_eq!(
            logical(&o),
            vec!["b\0dir/", "b\0other/", "b\0top"],
            "cp twice dir/x,y -> exactly one dir/; order merged"
        );
        assert!(!o.truncated, "all read, no rest");
        assert_eq!(o.next_raw, None, "no cursor without truncation");
        let top = match o.entries.last().unwrap() {
            RawLogical::Content(l) => l.clone(),
            other => panic!("content expected, {other:?}"),
        };
        assert_eq!(
            (top.key.as_slice(), top.version, top.value.as_slice()),
            (&b"b\x00top"[..], 4, &b"{}"[..]),
            "content entry carries version + value"
        );
    }

    /// (c) Crux: page cut FALLS INTO the "a/" group — page 1 ends with
    /// finished cp "a/", cursor = last OPENED raw key (a/4), page 2
    /// runs behind the whole group; no double, no missing piece.
    #[tokio::test]
    async fn merge_cp_group_never_truncated_mid_group() {
        let sets = vec![keys(&[
            b"b\x00a/1",
            b"b\x00a/2",
            b"b\x00a/3",
            b"b\x00a/4",
            b"b\x00z",
        ])];
        let calls = Calls::default();
        let p1 = merge_list(
            1,
            b"b\x00",
            Some(b'/'),
            None,
            1,
            merge_over(&sets, b"b\x00", &calls),
        )
        .await
        .unwrap();
        assert_eq!(logical(&p1), vec!["b\0a/"], "cp group fully emitted");
        assert!(p1.truncated, "behind a/4 waits z");
        assert_eq!(
            p1.next_raw.as_deref(),
            Some(&b"b\x00a/4"[..]),
            "cursor = last scanned raw key, NEVER the emitted cp 'a/'"
        );
        assert!(
            calls.borrow().len() >= 3,
            "fetch-ahead over the batch limit (1) prove: {calls:?}"
        );
        // Page 2 from cursor: only z, no more a/-keys, no second cp.
        let p2 = merge_list(
            1,
            b"b\x00",
            Some(b'/'),
            p1.next_raw.as_deref(),
            1,
            merge_over(&sets, b"b\x00", &calls),
        )
        .await
        .unwrap();
        assert_eq!(logical(&p2), vec!["b\0z"]);
        assert!(!p2.truncated);
        assert_eq!(p2.next_raw, None);
    }

    /// (b): max_keys counts contents + common prefixes TOGETHER; page
    /// borders hold the cursor invariant.
    #[tokio::test]
    async fn merge_max_keys_counts_content_and_cp_together() {
        let sets = vec![keys(&[b"b\x00a/x", b"b\x00b/x", b"b\x00c"])];
        let calls = Calls::default();
        let p1 = merge_list(
            1,
            b"b\x00",
            Some(b'/'),
            None,
            2,
            merge_over(&sets, b"b\x00", &calls),
        )
        .await
        .unwrap();
        assert_eq!(logical(&p1), vec!["b\0a/", "b\0b/"], "two cp = full page");
        assert!(p1.truncated);
        assert_eq!(p1.next_raw.as_deref(), Some(&b"b\x00b/x"[..]));
        let p2 = merge_list(
            1,
            b"b\x00",
            Some(b'/'),
            p1.next_raw.as_deref(),
            2,
            merge_over(&sets, b"b\x00", &calls),
        )
        .await
        .unwrap();
        assert_eq!(logical(&p2), vec!["b\0c"]);
        assert!(!p2.truncated);
        assert_eq!(p2.next_raw, None);
    }

    /// (e): two shards, group "a/" spans the shard border — the global
    /// cursor is the largest consumed raw key; pages over the border
    /// duplicate/skip nothing.
    #[tokio::test]
    async fn merge_multi_shard_page_spans_boundary_without_dupes() {
        let sets = vec![
            keys(&[b"b\x00a/1", b"b\x00b"]),
            keys(&[b"b\x00a/2", b"b\x00c"]),
        ];
        let calls = Calls::default();
        let p1 = merge_list(
            2,
            b"b\x00",
            Some(b'/'),
            None,
            1,
            merge_over(&sets, b"b\x00", &calls),
        )
        .await
        .unwrap();
        assert_eq!(logical(&p1), vec!["b\0a/"], "group closed over both shards");
        assert_eq!(
            p1.next_raw.as_deref(),
            Some(&b"b\x00a/2"[..]),
            "global cursor = largest consumed raw key (a/2 > a/1)"
        );
        assert!(p1.truncated);
        let mut all = logical(&p1);
        let mut cursor = p1.next_raw;
        loop {
            let p = merge_list(
                2,
                b"b\x00",
                Some(b'/'),
                cursor.as_deref(),
                1,
                merge_over(&sets, b"b\x00", &calls),
            )
            .await
            .unwrap();
            all.extend(logical(&p));
            if !p.truncated {
                assert_eq!(p.next_raw, None);
                break;
            }
            cursor = p.next_raw;
        }
        assert_eq!(
            all,
            vec!["b\0a/", "b\0b", "b\0c"],
            "union exactly once, sorted"
        );
    }

    /// (d)+(e-raw): without delimiter = raw sort list; cursor loop over
    /// all pages without double/missing; last page truncated=false,
    /// cursor None.
    #[tokio::test]
    async fn merge_without_delimiter_pages_raw_sorted() {
        let sets = vec![keys(&[b"k1", b"k2", b"k3", b"k4", b"k5"])];
        let calls = Calls::default();
        let mut all: Vec<String> = Vec::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let p = merge_list(
                1,
                b"",
                None,
                cursor.as_deref(),
                2,
                merge_over(&sets, b"", &calls),
            )
            .await
            .unwrap();
            assert_eq!(p.truncated, p.next_raw.is_some(), "iff rule on every step");
            all.extend(logical(&p));
            if !p.truncated {
                break;
            }
            cursor = p.next_raw;
        }
        assert_eq!(all, vec!["k1", "k2", "k3", "k4", "k5"]);
    }

    /// (d): full page count WITHOUT real rest -> no truncated, no
    /// cursor (last peek proves the exhaustion; no phantom cursor).
    #[tokio::test]
    async fn merge_exact_fill_is_not_truncated() {
        let sets = vec![keys(&[b"k1", b"k2"])];
        let calls = Calls::default();
        let o = merge_list(1, b"", None, None, 2, merge_over(&sets, b"", &calls))
            .await
            .unwrap();
        assert_eq!(logical(&o), vec!["k1", "k2"]);
        assert!(!o.truncated);
        assert_eq!(o.next_raw, None);
    }

    /// (a-edge): delimiter counts only AFTER the prefix — nested group
    /// under prefix="dir/" stays its own cp.
    #[tokio::test]
    async fn merge_delimiter_counts_only_after_prefix() {
        let sets = vec![keys(&[b"d\x00dir/sub/a", b"d\x00dir/x"])];
        let calls = Calls::default();
        let o = merge_list(
            1,
            b"d\x00dir/",
            Some(b'/'),
            None,
            10,
            merge_over(&sets, b"d\x00dir/", &calls),
        )
        .await
        .unwrap();
        assert_eq!(logical(&o), vec!["d\0dir/sub/", "d\0dir/x"]);
    }

    #[test]
    fn prefix_upper_and_group_key_parse() {
        assert_eq!(prefix_upper(b"b\x00").as_deref(), Some(&b"b\x01"[..]));
        assert_eq!(prefix_upper(b"a\xff").as_deref(), Some(&b"b"[..]));
        assert_eq!(prefix_upper(&[0xff, 0xff]), None, "only keyspace end");
        assert_eq!(parse_meta_group_key("meta-7"), Some(GroupId(7)));
        assert_eq!(parse_meta_group_key("config"), None);
        assert_eq!(parse_meta_group_key("meta-x"), None);
        assert_eq!(parse_meta_group_key("meta-"), None);
    }

    fn lq(delim: &str, max: Option<usize>) -> ListQuery {
        ListQuery {
            delimiter: delim.into(),
            max_keys: max,
        }
    }

    #[test]
    fn strict_boundary_params_utf8_required() {
        // Rule 5 at the whole string border: broken percent bytes in
        // start_after, prefix AND bucket -> Err (handler: 400), not
        // U+FFFD.
        assert!(strict_query_string(Some("bucket=b&start_after=%ff"), "start_after").is_err());
        assert!(
            strict_query_string(Some("bucket=b&prefix=a%ff"), "prefix").is_err(),
            "prefix=%ff must not deliver a silent miss (empty page)"
        );
        assert!(strict_query_string(Some("bucket=%ff&prefix=x"), "bucket").is_err());
        // GET/DELETE wrapper: bucket/path mandatory — broken percent or
        // missing -> Err (handler: 400), else (bucket, path).
        assert!(strict_key_params(Some("bucket=%ff&path=p")).is_err());
        assert!(strict_key_params(Some("bucket=b&path=%ff")).is_err());
        assert!(strict_key_params(Some("bucket=b")).is_err());
        assert_eq!(
            strict_key_params(Some("bucket=b&path=p")).unwrap(),
            ("b".to_string(), "p".to_string())
        );
        // Missing parameter -> None (handler: 400 on bucket-mandatory);
        // missing query string -> None.
        assert_eq!(
            strict_query_string(Some("bucket=b"), "start_after").unwrap(),
            None
        );
        assert_eq!(strict_query_string(None, "start_after").unwrap(), None);
        assert_eq!(
            strict_query_string(Some("bucket=b"), "bucket")
                .unwrap()
                .as_deref(),
            Some("b")
        );
        // Form rules: raw '+' = space, %2B = plus, %00 = NUL (validly
        // decoded; the NUL rejection is taken over by validate_list).
        assert_eq!(
            strict_query_string(Some("start_after=a+b%2Bc"), "start_after")
                .unwrap()
                .as_deref(),
            Some("a b+c"),
            "raw '+' = space, %2B = real plus (form canon)"
        );
        assert_eq!(
            strict_query_string(Some("start_after=a%2Bb"), "start_after")
                .unwrap()
                .as_deref(),
            Some("a+b"),
            "key with real plus round-trips via %2B"
        );
        assert_eq!(
            strict_query_string(Some("start_after=x%00y"), "start_after")
                .unwrap()
                .as_deref(),
            Some("x\0y")
        );
        // Among other parameters the wanted one is hit.
        assert_eq!(
            strict_query_string(Some("delimiter=&start_after=k&limit=3"), "start_after")
                .unwrap()
                .as_deref(),
            Some("k")
        );
    }

    #[test]
    fn validate_list_boundary_rules() {
        // Encoding: bucket ++ [0] ++ path; cursor also bucket-local.
        let ok = validate_list(&lq("/", Some(5)), "b", "dir/", Some("dir/y")).unwrap();
        assert_eq!(ok.prefix, b"b\x00dir/");
        assert_eq!(ok.start_after.as_deref(), Some(&b"b\x00dir/y"[..]));
        assert_eq!(ok.delimiter, Some(b'/'));
        assert_eq!(ok.max_keys, 5);
        // NUL everywhere 400 (T9 rule, extended to prefix/start_after).
        assert!(validate_list(&lq("", None), "b\0", "", None).is_err());
        assert!(validate_list(&lq("", None), "b", "p\0q", None).is_err());
        assert!(validate_list(&lq("", None), "b", "", Some("x\0")).is_err());
        // Delimiter: only '/' or empty.
        assert_eq!(
            validate_list(&lq("", None), "b", "", None)
                .unwrap()
                .delimiter,
            None
        );
        assert!(validate_list(&lq("?", None), "b", "", None).is_err());
        // max_keys: default 1000, clamp [1, 1000].
        assert_eq!(
            validate_list(&lq("", None), "b", "", None)
                .unwrap()
                .max_keys,
            1000
        );
        assert_eq!(
            validate_list(&lq("", Some(0)), "b", "", None)
                .unwrap()
                .max_keys,
            1
        );
        assert_eq!(
            validate_list(&lq("", Some(9999)), "b", "", None)
                .unwrap()
                .max_keys,
            1000
        );
    }

    #[test]
    fn meta_key_encode_and_nul_rejection() {
        assert_eq!(MetaKey::encode("b", "p"), Some(b"b\0p".to_vec()));
        assert_eq!(MetaKey::encode("", ""), Some(vec![0u8]));
        // Upper/lower case and path slashes stay byte-faithful.
        assert_eq!(
            MetaKey::encode("Bucket", "a//b.txt"),
            Some(b"Bucket\0a//b.txt".to_vec())
        );
        // Prefix uniqueness: "b" ++ "p" != "bp" ++ "" ... the NUL
        // separation makes (b, p) distinguishable from (bp, "").
        assert_ne!(MetaKey::encode("b", "p"), MetaKey::encode("bp", ""));
        // NUL in any part -> None (API answer: 400).
        assert_eq!(MetaKey::encode("b\0", "p"), None);
        assert_eq!(MetaKey::encode("b", "p\0q"), None);
        assert_eq!(MetaKey::encode("\0", ""), None);
    }

    #[test]
    fn hop_rule_only_one_forward() {
        assert_eq!(hop_action(false), HopAction::ForwardOnce);
        assert_eq!(hop_action(true), HopAction::TooManyHops);
        // Header name consistently lowercased (HTTP/2 canon).
        assert_eq!(META_HOP_HEADER, META_HOP_HEADER.to_lowercase());
    }

    // --- Task 14 (fencing): ownership, 570 body, pin parsing ---

    fn wire(id_start: &[u8], start: &[u8], end: &[u8], epoch: u64) -> ShardWire {
        ShardWire {
            id: nodaric_raftbase::group_id_for_range(id_start),
            start: start.to_vec(),
            end: end.to_vec(),
            replicas: [nodaric_raftbase::NodeId([1; 16]); 3],
            epoch,
        }
    }

    #[test]
    fn check_ownership_matrix() {
        let left = wire(b"b", b"b", b"m", 2);
        let right = wire(b"m", b"m", b"", 2);
        // Unpinned (normal client): nothing to check, Serve on route().
        assert_eq!(
            check_ownership(None, None, None, Some(&left)),
            Ownership::Serve
        );
        // Pin matches (left key at left): Serve.
        assert_eq!(
            check_ownership(Some(left.id), None, Some(&left), Some(&left)),
            Ownership::Serve
        );
        // Pin stale (right key, caller pins the mother): Redirect to
        // the right child WITH ITS epoch — exactly the 570 case.
        assert_eq!(
            check_ownership(Some(left.id), None, Some(&left), Some(&right)),
            Ownership::Redirect {
                shard: right.id,
                epoch: 2
            }
        );
        // UNKNOWN PIN (fresh caller, own map still poorer — right
        // genesis before map commit): NEVER deny, serve per pin.
        assert_eq!(
            check_ownership(Some(right.id), None, None, Some(&left)),
            Ownership::Serve
        );
        // Same group, foreign epoch (spec §5 "or the epoch does not
        // match"): Redirect — the caller refetches the map.
        assert_eq!(
            check_ownership(Some(left.id), Some(1), Some(&left), Some(&left)),
            Ownership::Redirect {
                shard: left.id,
                epoch: 2
            }
        );
        // Epoch-only pin without group (pure version guess): against
        // the owner check — deviating -> Redirect, matching -> Serve.
        assert_eq!(
            check_ownership(None, Some(2), None, Some(&left)),
            Ownership::Serve
        );
        assert_eq!(
            check_ownership(None, Some(7), None, Some(&left)),
            Ownership::Redirect {
                shard: left.id,
                epoch: 2
            }
        );
        // Pin known, but no owner at all: map hole -> NoShard (503).
        assert_eq!(
            check_ownership(Some(left.id), None, Some(&left), None),
            Ownership::NoShard
        );
    }

    #[test]
    fn fenced_body_and_header_canon() {
        // Contract (interfaces line of the brief): 570 body { shard, epoch }.
        let right = wire(b"m", b"m", b"", 9);
        let resp = fence570(right.id, right.epoch);
        assert_eq!(resp.status().as_u16(), FENCED_STATUS, "570 not_shard_owner");
        // Header names lowercased (HTTP/2 canon, like META_HOP_HEADER).
        assert_eq!(META_GROUP_HEADER, META_GROUP_HEADER.to_lowercase());
        assert_eq!(META_EPOCH_HEADER, META_EPOCH_HEADER.to_lowercase());
    }

    #[tokio::test]
    async fn fenced_body_json_form() {
        let gid = nodaric_raftbase::group_id_for_range(b"m");
        let resp = fence570(gid, 9);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["shard"], json!(gid.0), "shard as u64 decimal");
        assert_eq!(body["epoch"], json!(9));
    }

    /// Task 7 (conditional apply): the rejection answer of a racing
    /// meta write — 409 with the machine-readable code `row_conflict`
    /// (pattern: the `register_keyspace` body). The row is untouched;
    /// the write that changed it since the fence read wins.
    #[tokio::test]
    async fn err_row_conflict_body() {
        let resp = err_row_conflict();
        assert_eq!(resp.status(), StatusCode::CONFLICT, "409 conflict");
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], json!("row_conflict"));
    }

    #[test]
    fn header_u64_decimal_and_junk_quiet() {
        let mut h = HeaderMap::new();
        h.insert(META_GROUP_HEADER, "42".parse().unwrap());
        assert_eq!(header_u64(&h, META_GROUP_HEADER), Some(42));
        assert_eq!(header_u64(&h, META_EPOCH_HEADER), None, "missing = None");
        h.insert(META_EPOCH_HEADER, "junk".parse().unwrap());
        assert_eq!(header_u64(&h, META_EPOCH_HEADER), None, "junk = None");
        h.insert(META_EPOCH_HEADER, " 7 ".parse().unwrap());
        assert_eq!(
            header_u64(&h, META_EPOCH_HEADER),
            Some(7),
            "whitespace-tolerant"
        );
    }

    #[tokio::test]
    async fn wait_all_applied_true_when_all_report() {
        // Stub server: applied = 5.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let app = Router::new().route(
                "/raft/meta-1/applied",
                get_method(|| async {
                    axum::Json(AppliedReport {
                        node: nodaric_raftbase::NodeId([1; 16]),
                        applied_index: 5,
                    })
                }),
            );
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::new();
        assert!(
            wait_all_applied(
                &client,
                "meta-1",
                &[addr.clone(), addr],
                5,
                Duration::from_secs(2)
            )
            .await,
            "both replicas report >= target"
        );
    }

    #[tokio::test]
    async fn wait_all_applied_dead_replica_gives_false_after_deadline() {
        // Dead port: bind, remember address, drop listener.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead = l.local_addr().unwrap().to_string();
        drop(l);
        let client = reqwest::Client::new();
        let start = Instant::now();
        let ok = wait_all_applied(
            &client,
            "meta-9",
            &[dead.clone(), dead],
            1,
            Duration::from_secs(2),
        )
        .await;
        let elapsed = start.elapsed();
        assert!(!ok, "unreachable replica can never prove applied");
        assert!(
            elapsed >= Duration::from_millis(1800),
            "deadline must be exhausted, was {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(4),
            "without overshoot {elapsed:?}"
        );
    }

    /// Deterministic proof that the ack queries ALL replicas and not
    /// only the first (e.g. the leader): the first address reports live
    /// >= target, the second is dead — a leader-only poll would deliver
    /// TRUE here, correct is FALSE after deadline.
    #[tokio::test]
    async fn wait_all_applied_never_skips_a_replica() {
        let live_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live = live_listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let app = Router::new().route(
                "/raft/meta-2/applied",
                get_method(|| async {
                    axum::Json(AppliedReport {
                        node: nodaric_raftbase::NodeId([1; 16]),
                        applied_index: 7,
                    })
                }),
            );
            axum::serve(live_listener, app).await.unwrap();
        });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead = l.local_addr().unwrap().to_string();
        drop(l);

        let client = reqwest::Client::new();
        let start = Instant::now();
        assert!(
            !wait_all_applied(&client, "meta-2", &[live, dead], 7, Duration::from_secs(2)).await,
            "a missing replica never counts as all-applied"
        );
        assert!(start.elapsed() >= Duration::from_millis(1800));
    }

    #[tokio::test]
    async fn wait_all_applied_without_replicas_is_false() {
        let client = reqwest::Client::new();
        assert!(
            !wait_all_applied(&client, "meta-1", &[], 1, Duration::from_millis(50)).await,
            "no proofs -> no ack"
        );
    }

    /// Task 16: `GET /raft/{group}/split-key` at the real node
    /// (leader_router behind G1). Proves: 401 without secret, 409 at
    /// degenerate group (0/1 keys), 200 with median at odd AND even
    /// count (n=5 -> index 2 = "c"; n=6 -> index 3 = "d") — answer
    /// base64.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn split_key_route_g1_median_and_degenerate() {
        use nodaric_config::{PeerWire, ShardMap};
        use std::collections::BTreeMap;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap());
        let me = nodaric_raftbase::NodeId([1u8; 16]);
        let meta = Arc::new(MetaService::new(
            me,
            "127.0.0.1:0".parse().unwrap(),
            store.clone(),
            [9u8; 32],
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv = listener.local_addr().unwrap().to_string();
        let mut map = ShardMap::default();
        map.members.insert(
            me.to_string(),
            PeerWire {
                node_id: me.to_string(),
                public_key: "k".into(),
                addr: srv.clone(),
                metadata_weight: 5,
                data_weight: 5,
                generation: 1,
            },
        );
        let shard = ShardWire {
            id: GroupId(4242),
            start: vec![],
            end: vec![],
            replicas: [me, me, me],
            epoch: 1,
        };
        map.shards.insert(shard.id, shard.clone());
        meta.sync_from(&map).await.unwrap();
        let role = Arc::new(
            nodaric_config::ConfigRole::start(
                nodaric_raftbase::NodeId([9u8; 16]),
                "127.0.0.1:0".parse().unwrap(),
                BTreeMap::new(),
                &dir.path().join("cfg"),
                [9u8; 32],
            )
            .await
            .unwrap(),
        );
        let router = leader_router(meta.clone(), role.clone());
        tokio::spawn(async move {
            axum::serve(listener, router).await.ok();
        });
        let handle = meta.handle(GroupId(4242)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while handle.raft.current_leader().await != Some(me) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(handle.raft.current_leader().await, Some(me));

        let client = nodaric_raftbase::authenticated_client([9u8; 32]);
        let url = format!("http://{srv}/raft/meta-4242/split-key");

        // (1) G1: without secret 401 — never a handle contact.
        let res = reqwest::Client::new().get(&url).send().await.unwrap();
        assert_eq!(res.status(), 401, "G1 mandatory");

        // (2) Degenerate: empty group -> 409 (no split key possible).
        let res = client.get(&url).send().await.unwrap();
        assert_eq!(res.status(), 409, "empty group: {url}");
        // One key stays degenerate (one child would be empty).
        handle
            .raft
            .client_write(MetaCmd::Put {
                key: b"a".to_vec(),
                value: b"v".to_vec(),
            })
            .await
            .unwrap();
        let res = client.get(&url).send().await.unwrap();
        assert_eq!(res.status(), 409, "one key: no split");

        // (3) Odd: a..e -> n=5, index 2 = "c".
        for k in [b"b", b"c", b"d", b"e"] {
            handle
                .raft
                .client_write(MetaCmd::Put {
                    key: k.to_vec(),
                    value: b"v".to_vec(),
                })
                .await
                .unwrap();
        }
        let body: serde_json::Value = client.get(&url).send().await.unwrap().json().await.unwrap();
        use base64::Engine as _;
        let got = base64::prelude::BASE64_STANDARD
            .decode(body["split_key_b64"].as_str().unwrap())
            .unwrap();
        assert_eq!(got, b"c", "odd median = middle key");

        // (4) Even: + f -> n=6, index 3 = "d".
        handle
            .raft
            .client_write(MetaCmd::Put {
                key: b"f".to_vec(),
                value: b"v".to_vec(),
            })
            .await
            .unwrap();
        let body: serde_json::Value = client.get(&url).send().await.unwrap().json().await.unwrap();
        let got = base64::prelude::BASE64_STANDARD
            .decode(body["split_key_b64"].as_str().unwrap())
            .unwrap();
        assert_eq!(got, b"d", "even median = index n/2");
        meta.shutdown().await;
    }

    /// Task 4 (Plan 3): the public meta API blocks the reserved `!`
    /// prefix (upload session rows under `!uploads/`, Task 12) with 400
    /// — list AND get, before a key is encoded, routed or a scan
    /// started. Control without `!` runs through the lock (empty map ->
    /// 503).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reserved_prefix_blocked() {
        use crate::object::UPLOADS_PREFIX;

        // The rule (pure): only a leading '!' blocks.
        assert!(is_reserved_prefix("!uploads/"));
        assert!(is_reserved_prefix("!"));
        assert!(!is_reserved_prefix("uploads/"));
        assert!(!is_reserved_prefix(""));
        assert!(
            !is_reserved_prefix("dir/!x"),
            "only the prefix counts, not the whole key"
        );
        assert!(
            UPLOADS_PREFIX.starts_with(b"!"),
            "reserved prefix starts with !"
        );

        // At the real router (empty map, no groups): '!' -> 400 with the
        // brief text; the control request without '!' does not reach the
        // lock.
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(nodaric_store::Store::open(&dir.path().join("meta.redb")).unwrap());
        let meta = Arc::new(MetaService::new(
            nodaric_raftbase::NodeId([1u8; 16]),
            "127.0.0.1:0".parse().unwrap(),
            store,
            [9u8; 32],
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // The node hangs the meta API under /v1/meta (http.rs) —
            // same mount in the test.
            axum::serve(listener, Router::new().nest("/v1/meta", router(meta)))
                .await
                .ok();
        });
        let client = reqwest::Client::new();
        let url = |path: &str, query: &str| format!("http://{srv}{path}?{query}");

        // GET: path with '!' (raw AND percent-encoded) -> 400.
        for p in ["!uploads/x", "%21uploads%2Fx"] {
            let res = client
                .get(url("/v1/meta/get", &format!("bucket=b&path={p}")))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 400, "get path={p}");
            let body = res.text().await.unwrap();
            assert!(body.contains("Blocked prefix"), "body: {body}");
        }
        // LIST: prefix with '!' -> 400.
        for p in ["!uploads/", "%21uploads%2F"] {
            let res = client
                .get(url("/v1/meta/list", &format!("bucket=b&prefix={p}")))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 400, "list prefix={p}");
            let body = res.text().await.unwrap();
            assert!(body.contains("Blocked prefix"), "body: {body}");
        }
        // Control: without '!' the lock is run through (empty map -> 503,
        // never 400) — the lock only hits the reserved prefix.
        let res = client
            .get(url("/v1/meta/get", "bucket=b&path=uploads/x"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 503, "control GET without !: no lock");
        let res = client
            .get(url("/v1/meta/list", "bucket=b&prefix=uploads/"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 503, "control LIST without !: no lock");
    }

    // --- Plan 5 Task 3: keyspace lock (value level, Plan-3-S2 finding) ---

    /// The lock reads the value, not the key: register-shaped values
    /// are fenced; MetaRecord serializations on the same key form
    /// (`bucket\0path`) are NEVER (fixed key set, manifest_hash/
    /// mtime_ms missing) — legitimate meta usage stays unaffected.
    /// Strictness like the data path (T7): trailing/truncated are not
    /// register-shaped.
    #[test]
    fn fence_value_layer_register_vs_metarecord() {
        use crate::object::{register_bytes, ObjectRegister};

        let reg = ObjectRegister {
            size: 7,
            etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            manifest_hash: [0xAB; 32],
            mtime_ms: 1_764_979_200_000,
            content_type: None,
        };
        // Register form (with and without content_type): fenced.
        assert!(register_shaped(&register_bytes(&reg)));
        let mut v = serde_json::to_value(&reg).unwrap();
        v.as_object_mut().unwrap().remove("content_type");
        assert!(
            register_shaped(&serde_json::to_vec(&v).unwrap()),
            "missing content_type = serde default, stays register form"
        );

        // MetaRecord serialization (every field combination — the API
        // serializes ALWAYS all three keys, even null): never register
        // form. The lock is value-based, not key-based.
        for record in [
            json!({ "etag": "\"e1\"", "size": 42, "meta_json": { "x": 1 } }),
            json!({ "etag": null, "size": null, "meta_json": null }),
            json!({ "etag": "\"e1\"", "size": 0, "meta_json": [] }),
            // Nested register content in meta_json does not leak
            // outside: the checking layer is the topmost.
            json!({
                "etag": "\"e1\"",
                "size": 42,
                "meta_json": serde_json::to_value(&reg).unwrap(),
            }),
        ] {
            assert!(
                !register_shaped(&serde_json::to_vec(&record).unwrap()),
                "MetaRecord form is never register form: {record}"
            );
        }

        // Strictness like the data path: truncated, trailing,
        // non-object are not register-shaped (they would be junk rows —
        // the data path 500s anyway; the lock only protects the
        // well-formed register rows).
        let bytes = register_bytes(&reg);
        assert!(!register_shaped(&bytes[..bytes.len() - 1]), "truncated");
        let mut garbage = bytes.clone();
        garbage.push(b'}');
        assert!(!register_shaped(&garbage), "trailing");
        assert!(!register_shaped(b"{}"));
        assert!(!register_shaped(b"null"));
        assert!(!register_shaped(b"[]"));
    }

    /// The 400 body of the lock carries the machine-readable code
    /// `register_keyspace` (pattern: 570 body) — status 400 at the
    /// border, before encoding/routing/commit.
    #[tokio::test]
    async fn fence_body_register_keyspace() {
        let resp = err_register_keyspace();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "register_keyspace");
    }
}
