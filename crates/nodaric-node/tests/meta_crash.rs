//! Task 18 — crash matrix on REAL node processes (SIGKILL, restart on
//! the same files). Three scenarios:
//!
//! a) `kill_9_during_writes_recovers_no_loss`: 500 put flight, SIGKILL of a
//!    random node in the middle of the flight (and again in the middle of the restart cycle)
//!    — all acked values afterwards on all nodes with the same version
//!    readable, no phantom, no phantom values.
//! b) `kill_during_split`: split prepare, SIGKILL of the MOTHER leader between
//!    prepare and commit, restart, commit — afterwards BINARY state: map
//!    unchanged OR fully split (no middle ground); additionally
//!    the mid-ship variant (kill of a non-leader during the ship).
//! c) `leader_transfer_stability`: 100 puts over ~60 s with random
//!    Fuehrungswechsel (G1-Route `/raft/{group}/transfer-leader`) —
//!    linear order per key, no double version, Response↔SM identical.
//!
//! Process authenticity: `CrashCluster` (support/process_cluster) starts the
//! built `nodaric-node` binaries; `child.kill()` is SIGKILL. Port blocks
//! 19801/19811/19821 instead of ephemeral (ledger E — port race), shifted against
//! dev-cluster (9101–9103) and the OS allocator (32768+). The three tests
//! run SERIALIZED over a static mutex — the 2 s all-applied ack-
//! deadline (P4) does not carry three simultaneous nine-process clusters;
//! Laufzeit budgetiert < 6 min.
//!
//! Spec anchor (test a): design.md 126–128 — "If only two nodes are reachable,
//! read access stays possible, write access answers with 503 Service
//! Unavailable. The cluster deliberately does not go into an under-replicated
//! write mode.” (decision table #24). With r=3 and one dead
//! replica the raft majority is reachable, but the all-applied ack
//! (decisions 3/14, Plan-2-P4) fails on the missing answer
//! of the dead one → 503 is the PRESCRIBED answer, not an error.

mod support;

use std::collections::{BTreeSet, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nodaric_meta::meta_group_key;
use nodaric_raftbase::group_id_for_range;
use serde_json::{json, Value};
use support::process_cluster::CrashCluster;
use support::{wait_until, SECRET};

/// Serialization across the three scenarios (one process slot after the
/// other; prevents port hunger AND CPU hunger for the ack deadlines).
static SER: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
async fn serialize() -> tokio::sync::MutexGuard<'static, ()> {
    SER.get_or_init(|| tokio::sync::Mutex::new(())).lock().await
}

// ---------------------------------------------------------------------------
// HTTP helpers (address-based — the nodes are processes, no handles)
// ---------------------------------------------------------------------------

fn http(addr: SocketAddr) -> String {
    format!("http://{addr}")
}

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

/// One-time PUT without retry; `None` = connection failed (node dead —
/// the request may never have reached the server OR reached it and the
/// answer path broke; per spec "MAY committed", so treated like 503).
async fn put_once(
    client: &reqwest::Client,
    addr: SocketAddr,
    bucket: &str,
    path: &str,
    etag: &str,
) -> (Option<u16>, Value) {
    let res = client
        .post(format!("{}/v1/meta/put", http(addr)))
        .json(&json!({ "bucket": bucket, "path": path, "etag": etag, "size": 42 }))
        .send()
        .await;
    match res {
        Ok(r) => {
            let code = r.status().as_u16();
            let text = r.text().await.unwrap_or_default();
            (
                Some(code),
                serde_json::from_str(&text).unwrap_or(json!({"raw": text})),
            )
        }
        Err(e) => (None, json!({"conn": e.to_string()})),
    }
}

async fn get_once(
    client: &reqwest::Client,
    addr: SocketAddr,
    bucket: &str,
    path: &str,
) -> (u16, Value) {
    let res = client
        .get(format!("{}/v1/meta/get", http(addr)))
        .query(&[("bucket", bucket), ("path", path)])
        .send()
        .await
        .expect("node answers");
    let code = res.status().as_u16();
    let text = res.text().await.unwrap_or_default();
    (
        code,
        if text.is_empty() {
            json!({})
        } else {
            serde_json::from_str(&text).unwrap_or(json!({"raw": text}))
        },
    )
}

/// GET with retry ONLY on 503 (leadership-change window); other codes are
/// a statement of the system and are returned as they are.
async fn get_retry(
    client: &reqwest::Client,
    addr: SocketAddr,
    bucket: &str,
    path: &str,
) -> (u16, Value) {
    let mut last = (0u16, json!({}));
    for _ in 0..8 {
        last = get_once(client, addr, bucket, path).await;
        if last.0 != 503 {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    last
}

async fn g1_post(
    client: &reqwest::Client,
    addr: SocketAddr,
    path: &str,
    body: &Value,
) -> (u16, Value) {
    let res = client
        .post(format!("{}{path}", http(addr)))
        .header("x-nodar-raft", SECRET)
        .json(body)
        .send()
        .await;
    match res {
        Ok(r) => {
            let code = r.status().as_u16();
            let text = r.text().await.unwrap_or_default();
            (
                code,
                serde_json::from_str(&text).unwrap_or(json!({"raw": text})),
            )
        }
        Err(e) => (0, json!({"conn": e.to_string()})),
    }
}

async fn g1_get(
    client: &reqwest::Client,
    addr: SocketAddr,
    path: &str,
    query: &[(&str, String)],
) -> (u16, Value) {
    let mut req = client
        .get(format!("{}{path}", http(addr)))
        .header("x-nodar-raft", SECRET);
    if !query.is_empty() {
        req = req.query(query);
    }
    let res = req.send().await.expect("node answers");
    let code = res.status().as_u16();
    let text = res.text().await.unwrap_or_default();
    (
        code,
        serde_json::from_str(&text).unwrap_or(json!({"raw": text})),
    )
}

async fn try_status(client: &reqwest::Client, addr: SocketAddr) -> Option<Value> {
    client
        .get(format!("{}/v1/status", http(addr)))
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()
}

/// Leading index of the meta group via the hop rule (hop-marked put
/// serves only at the leader with 200; followers answer 503). `None` if
/// currently no leader serves at all (election).
async fn meta_leader(
    client: &reqwest::Client,
    addrs: &[SocketAddr],
    bucket: &str,
    path: &str,
) -> Option<usize> {
    let mut leader: Option<usize> = None;
    for (i, a) in addrs.iter().enumerate() {
        let res = client
            .post(format!("{}/v1/meta/put", http(*a)))
            .header("x-nodar-meta-hop", "1")
            .json(&json!({ "bucket": bucket, "path": path, "etag": "\"probe\"" }))
            .send()
            .await;
        // Err = node not reachable right now (dead in the crash window) — no leader candidate.
        if let Ok(r) = res {
            match r.status().as_u16() {
                200 => leader = Some(i),
                503 => {}
                s => panic!("hop-put at {a}: unexpected status {s}"),
            }
        }
    }
    leader
}

async fn config_leader(client: &reqwest::Client, c: &CrashCluster) -> usize {
    let deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < deadline {
        for i in 0..c.len() {
            if let Some(s) = try_status(client, c.rpc(i)).await {
                if s["config_leader"] == json!(c.id_hex(i)) {
                    return i;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("no config leader within 45 s");
}

/// PUT until 200 (budgeted) — evidence "writes flow again";
/// returns the acked version. 503 and conn errors are legal in the crash window
/// and keep being tried.
async fn put_until_ok(
    client: &reqwest::Client,
    addr: SocketAddr,
    bucket: &str,
    path: &str,
    etag: &str,
    budget: Duration,
) -> u64 {
    let deadline = Instant::now() + budget;
    loop {
        let (code, body) = put_once(client, addr, bucket, path, etag).await;
        if code == Some(200) {
            return body["version"].as_u64().expect("version in the ack");
        }
        assert!(
            code == Some(503) || code.is_none(),
            "put {bucket}/{path}: unerwarteter status {code:?} — {body}"
        );
        if Instant::now() >= deadline {
            panic!("put {bucket}/{path}: no 200 within {budget:?} (last {code:?} {body})");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Cursor walk over a bucket; returns the logical paths.
async fn list_paths(client: &reqwest::Client, addr: SocketAddr, bucket: &str) -> Vec<String> {
    let mut start: Option<String> = None;
    let mut out = Vec::new();
    loop {
        let mut params: Vec<(&str, String)> = vec![
            ("bucket", bucket.to_string()),
            ("prefix", String::new()),
            ("delimiter", String::new()),
            ("max_keys", "1000".into()),
        ];
        if let Some(s) = &start {
            params.push(("start_after", s.clone()));
        }
        // Like the GET retries of this suite: 503 in the leadership-change window
        // (leader re-election, spec-cheap) is polled bounded; other
        // statuses are a statement of the system and stay assert.
        let mut res = None;
        for attempt in 0..8 {
            let r = client
                .get(format!("{}/v1/meta/list", http(addr)))
                .query(&params)
                .send()
                .await
                .expect("list answers");
            if r.status() != 503 || attempt == 7 {
                res = Some(r);
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let res = res.unwrap();
        assert_eq!(res.status(), 200, "list page (start {start:?})");
        let body: Value = res.json().await.unwrap();
        for e in body["entries"].as_array().unwrap() {
            out.push(
                e["key"]
                    .as_str()
                    .expect("list entry has key (without delimiter)")
                    .to_string(),
            );
        }
        if !body["truncated"].as_bool().unwrap() {
            return out;
        }
        start = body["next_start_after"].as_str().map(str::to_string);
        assert!(out.len() < 2000, "endlosschutz list-walk");
    }
}

fn random_seed() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos()
}

// ---------------------------------------------------------------------------
// (a) SIGKILL under write load — no loss, no phantoms
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Ack {
    path: String,
    version: u64,
    etag: String,
}

#[derive(Default)]
struct Manifest {
    acked: Vec<Ack>,
    /// Not acked (503/conn error) — per spec MAY committed; readable
    /// then exactly with the sent etag, else 404.
    maybe: Vec<(String, String)>,
    attempted: BTreeSet<String>,
    /// Unexpected status codes (except 200/503) — must stay empty.
    odd: Vec<(String, u16)>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_9_during_writes_recovers_no_loss() {
    let _serial = serialize().await;
    let mut c = CrashCluster::start("kill9", 3, 19801).await.unwrap();
    let client = reqwest::Client::new();

    // (1) Planner auto-shard (10 s tick): one shard, first ack.
    wait_until(Duration::from_secs(45), || async {
        for i in 0..c.len() {
            match try_status(&client, c.rpc(i)).await {
                Some(s) if s["shards"] == json!(1) => {}
                _ => return false,
            }
        }
        true
    })
    .await;
    let warm = put_until_ok(
        &client,
        c.rpc(0),
        "crash",
        "warm",
        "\"w\"",
        Duration::from_secs(30),
    )
    .await;

    // (2) Background writer: 500 puts exactly ONE request per key — each
    // 200 is thus unambiguously assigned to one logical write (the
    // retry idempotency is checked separately in (c)).
    let man = Arc::new(Mutex::new(Manifest::default()));
    {
        let mut m = man.lock().unwrap();
        m.attempted.insert("warm".into());
        m.acked.push(Ack {
            path: "warm".into(),
            version: warm,
            etag: "\"w\"".into(),
        });
    }
    let writer = {
        let man = man.clone();
        let addrs = [c.rpc(0), c.rpc(1), c.rpc(2)];
        let client = client.clone();
        tokio::spawn(async move {
            for i in 0..500usize {
                let path = format!("w{i:04}");
                let etag = format!("\"e{i}\"");
                let (code, body) = put_once(&client, addrs[i % 3], "crash", &path, &etag).await;
                {
                    let mut m = man.lock().unwrap();
                    m.attempted.insert(path.clone());
                    match code {
                        Some(200) => m.acked.push(Ack {
                            path,
                            version: body["version"].as_u64().expect("version in the ack"),
                            etag,
                        }),
                        Some(503) | None => m.maybe.push((path, etag)),
                        Some(other) => m.odd.push((path, other)),
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
    };

    // (3) SIGKILL in the middle of the flight: random node from ~200 attempts.
    wait_until(Duration::from_secs(60), || async {
        man.lock().unwrap().attempted.len() >= 200
    })
    .await;
    let victim = (random_seed() as usize) % 3;
    c.kill(victim);

    // (4) Spec window: design.md 126–128 (#24) — a dead replica lets
    // READS keep running, WRITES must answer 503 (all-applied ack over
    // all three, P4; no commit in the under-replicated state). A 200 here
    // would be a product error, not a test error.
    let live = (victim + 1) % 3;
    wait_until(Duration::from_secs(20), || async {
        let (_code, body) = get_once(&client, c.rpc(live), "crash", "warm").await;
        body["etag"] == json!("\"w\"")
    })
    .await;
    let (pc, pbody) = put_once(&client, c.rpc(live), "crash", "window-probe", "\"x\"").await;
    assert_eq!(
        pc,
        Some(503),
        "write ack with dead replica (design.md 126–128) — body: {pbody}"
    );
    {
        let mut m = man.lock().unwrap();
        m.attempted.insert("window-probe".into());
        m.maybe.push(("window-probe".into(), "\"x\"".into()));
    }

    // (5) Restart, and ANYWAY also a kill in the middle of the restart cycle
    // (AC5 hardening: a crash during boot must not damage the store).
    tokio::time::sleep(Duration::from_secs(4)).await;
    c.restart(victim).await.unwrap();
    c.kill(victim);
    tokio::time::sleep(Duration::from_secs(1)).await;
    c.restart(victim).await.unwrap();

    // (6) Rejoin: full writability back (plan2 AC3 last sentence).
    let back = (victim + 2) % 3;
    let rec_deadline = Instant::now() + Duration::from_secs(90);
    let rv = loop {
        let (code, body) = put_once(&client, c.rpc(back), "crash", "recovery-probe", "\"r\"").await;
        if code == Some(200) {
            break body["version"].as_u64().unwrap();
        }
        assert!(
            code == Some(503) || code.is_none(),
            "recovery probe: unerwarteter status {code:?} — {body}"
        );
        if Instant::now() > rec_deadline {
            panic!("writes not restored after rejoin (90 s) — last: {code:?} {body}");
        }
        tokio::time::sleep(Duration::from_millis(700)).await;
    };
    {
        let mut m = man.lock().unwrap();
        m.attempted.insert("recovery-probe".into());
        m.acked.push(Ack {
            path: "recovery-probe".into(),
            version: rv,
            etag: "\"r\"".into(),
        });
    }

    // (7) Let the writer run out; pull a manifest copy (no guard over
    // awaits — the test future must stay Send).
    writer.await.unwrap();
    let (acked, maybe, attempted, odd) = {
        let m = man.lock().unwrap();
        (
            m.acked.clone(),
            m.maybe.clone(),
            m.attempted.clone(),
            m.odd.clone(),
        )
    };
    assert!(odd.is_empty(), "unerwartete statuscodes: {:?}", odd);
    assert!(
        acked.len() >= 300,
        "with ~20 s window >>300 acks remain — otherwise the cluster does not write"
    );
    eprintln!(
        "crash-kill9: victim {victim}, acks {}, maybes {}, attempts {}",
        acked.len(),
        maybe.len(),
        attempted.len()
    );

    // (8) No loss: every acked value on EVERY node with exactly
    // the same version and the sent etag.
    for a in &acked {
        for i in 0..c.len() {
            let (code, body) = get_retry(&client, c.rpc(i), "crash", &a.path).await;
            assert_eq!(code, 200, "lost: {} at {}: {body}", a.path, c.rpc(i));
            assert_eq!(body["etag"], json!(a.etag), "etag drift: {}", a.path);
            assert_eq!(
                body["version"].as_u64(),
                Some(a.version),
                "version drift (doppelversion): {}",
                a.path
            );
        }
    }
    // (9) No phantom: a maybe value that is visible carries exactly the
    // sent etag (503 means MAY committed — PUT is idempotent).
    for (path, etag) in &maybe {
        for i in 0..c.len() {
            let (code, body) = get_retry(&client, c.rpc(i), "crash", path).await;
            assert!(
                code == 404 || (code == 200 && body["etag"] == json!(etag)),
                "phantom/forged: {path} at {}: {code} {body}",
                c.rpc(i)
            );
        }
    }
    // (10) Keyspace walk: nothing in the SM that the writer did not send.
    let listed: HashSet<String> = list_paths(&client, c.rpc(live), "crash")
        .await
        .into_iter()
        .collect();
    for p in &listed {
        assert!(attempted.contains(p), "phantom key in the keyspace: {p}");
    }
    for a in &acked {
        assert!(listed.contains(&a.path), "acked but not listed: {}", a.path);
    }
    // (11) Version uniqueness: one index per logical write (one per request).
    let vs: HashSet<u64> = acked.iter().map(|a| a.version).collect();
    assert_eq!(vs.len(), acked.len(), "double version in the manifest");

    c.shutdown();
}

// ---------------------------------------------------------------------------
// (b) SIGKILL in the split window — binary state, no middle ground
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_during_split() {
    let _serial = serialize().await;
    let mut c = CrashCluster::start("split", 3, 19811).await.unwrap();
    let client = reqwest::Client::new();
    wait_until(Duration::from_secs(45), || async {
        for i in 0..c.len() {
            match try_status(&client, c.rpc(i)).await {
                Some(s) if s["shards"] == json!(1) => {}
                _ => return false,
            }
        }
        true
    })
    .await;

    let gid0 = group_id_for_range(b"");
    let gkey = meta_group_key(gid0);
    let split_key: Vec<u8> = b"b\x00m".to_vec();
    let gid_r = group_id_for_range(&split_key);

    // Data before the window: 5 keys each below/above the later boundary.
    let mut seeds: Vec<(String, String)> = Vec::new();
    for i in 0..5 {
        for (p, tag) in [
            (format!("a{i}"), format!("\"lo{i}\"")),
            (format!("n{i}"), format!("\"hi{i}\"")),
        ] {
            put_until_ok(&client, c.rpc(0), "b", &p, &tag, Duration::from_secs(30)).await;
            seeds.push((p, tag));
        }
    }

    // (1) Detect the mother leader BEFORE prepare: the probe is a hop-
    // marked PUT, and a QUIESCED mother parks writes (per design,
    // 503 after ack deadline) — after prepare the leader is no longer queryable via
    // this path.
    let addrs = [c.rpc(0), c.rpc(1), c.rpc(2)];
    let ml = wait_until_leader(&client, &addrs, "b", "a9").await;

    // (2) Prepare runs, plan in the test's hand — NOT YET committed.
    let li = config_leader(&client, &c).await;
    let (code, plan) = g1_post(
        &client,
        c.rpc(li),
        "/v1/config/split-prepare",
        &json!({ "group": gid0.0, "split_key_b64": b64(&split_key) }),
    )
    .await;
    assert_eq!(code, 200, "prepare must have run through: {plan}");
    let hi_key = b"b\x00n9".to_vec();

    // (3) MOTHER-LEADER SIGKILL between prepare and commit, restart.
    c.kill(ml);
    tokio::time::sleep(Duration::from_secs(2)).await;
    c.restart(ml).await.unwrap();
    // group servable again (election + rejoin), then commit — the
    // T14 witness check holds: acked writes above the inoculation point may
    // not have originated in the window (gate + all-applied ack).
    wait_until(Duration::from_secs(60), || async {
        meta_leader(&client, &addrs, "b", "a9").await.is_some()
    })
    .await;
    let li2 = config_leader(&client, &c).await;
    let (cc, cbody) = g1_post(
        &client,
        c.rpc(li2),
        "/v1/config/split-commit",
        &json!({ "plan": plan }),
    )
    .await;
    // 200 = split, 5xx = cleanly aborted; BOTH allowed — the
    // claim is the afterwards BINARY map state, not the return code.
    assert!(
        cc == 200 || cc >= 500,
        "unexpected commit status {cc}: {cbody}"
    );

    // (4) Binary probe: is the right group in the COMMITTED map?
    let li3 = config_leader(&client, &c).await;
    let (_oc, owns_hi) = g1_get(
        &client,
        c.rpc(li3),
        &format!("/raft/{gkey}/owns"),
        &[("key_b64", b64(&hi_key))],
    )
    .await;
    let right_in_map = owns_hi["authoritative_owner"].as_u64() == Some(gid_r.0);
    if cc == 200 {
        assert!(
            right_in_map,
            "split-commit reported 200, but the committed map does not name the right group: {owns_hi}"
        );
    }
    let shards = try_status(&client, c.rpc(li3)).await.unwrap()["shards"]
        .as_u64()
        .unwrap();
    let live = if ml == 0 { 1 } else { 0 };
    eprintln!(
        "crash-split: commit-status {cc}, right_in_map {right_in_map}, shards {shards} — binar: {}",
        if right_in_map {
            "fully split"
        } else {
            "unchanged (pre-split)"
        }
    );

    if right_in_map {
        // FULLY split: both children present AND both serving
        // (initialized — the forbidden middle ground would be map-live-without-serve).
        assert_eq!(shards, 2, "map fully split ⇒ two children");
        put_until_ok(
            &client,
            c.rpc(live),
            "b",
            "new-lo",
            "\"nl\"",
            Duration::from_secs(30),
        )
        .await;
        put_until_ok(
            &client,
            c.rpc(live),
            "b",
            "new-hi",
            "\"nh\"",
            Duration::from_secs(30),
        )
        .await;
        for i in 0..c.len() {
            for (p, want) in [("new-lo", "\"nl\""), ("new-hi", "\"nh\"")] {
                let (gc, gb) = get_retry(&client, c.rpc(i), "b", p).await;
                assert_eq!(
                    (gc, &gb["etag"]),
                    (200, &json!(want)),
                    "child does not serve at {}: {}",
                    c.rpc(i),
                    gb
                );
            }
        }
    } else {
        // UNCHANGED: one mother, whole range, gate open or TTL-released
        // (forbidden middle ground: gate stuck OR map-listed-without-init).
        assert_eq!(
            shards, 1,
            "commit not effective ⇒ map like before the split"
        );
        put_until_ok(
            &client,
            c.rpc(live),
            "b",
            "new-hi",
            "\"nh\"",
            Duration::from_secs(30),
        )
        .await;
        let (_c2, o2) = g1_get(
            &client,
            c.rpc(li3),
            &format!("/raft/{gkey}/owns"),
            &[("key_b64", b64(&hi_key))],
        )
        .await;
        assert_eq!(
            o2["authoritative_owner"].as_u64(),
            Some(gid0.0),
            "right group map-listed without commit: {o2}"
        );
    }

    // (5) Data continuity in BOTH branches: every pre-kill value readable,
    // everywhere, with the original etag.
    for (path, etag) in &seeds {
        for i in 0..c.len() {
            let (gc, gb) = get_retry(&client, c.rpc(i), "b", path).await;
            assert_eq!(
                (gc, &gb["etag"]),
                (200, &json!(etag)),
                "seed {path} at {}",
                c.rpc(i)
            );
        }
    }
    let shards_after_p1 = if right_in_map { 2 } else { 1 };

    // (5) Mid-ship variant: prepare on the left range, SIGKILL of a
    // NON-leader 1 s after tick (ship window), restart. Prepare never commits
    // itself — the map must stay unchanged, the mother must write again after
    // gate TTL, and the GC seam must be able to deal with the orphan right
    // group (no data/map damage from a GC pass).
    let split_key2: Vec<u8> = b"b\x00f".to_vec();
    let gid_r2 = group_id_for_range(&split_key2);
    let addrs = [c.rpc(0), c.rpc(1), c.rpc(2)];
    let ml2 = wait_until_leader(&client, &addrs, "b", "a8").await;
    let victim2 = {
        let s = random_seed();
        ml2 + 1 + (s % 2) as usize
    } % c.len();
    let li4 = config_leader(&client, &c).await;
    let prepare = {
        let client = client.clone();
        let addr = c.rpc(li4);
        let body = json!({ "group": gid0.0, "split_key_b64": b64(&split_key2) });
        tokio::spawn(async move { g1_post(&client, addr, "/v1/config/split-prepare", &body).await })
    };
    tokio::time::sleep(Duration::from_millis(1200)).await;
    c.kill(victim2);
    let (_p2code, _p2body) = prepare.await.unwrap();
    c.restart(victim2).await.unwrap();

    // Map unchanged: gid_r2 does not appear anywhere as owner.
    let ok_after = put_until_ok(
        &client,
        c.rpc(if victim2 == 0 { 1 } else { 0 }),
        "b",
        "mid2-probe",
        "\"m2\"",
        Duration::from_secs(45),
    )
    .await;
    assert!(ok_after > 0, "writes flow after mid-ship-crash");
    let li5 = config_leader(&client, &c).await;
    let (_c3, o3) = g1_get(
        &client,
        c.rpc(li5),
        &format!("/raft/{gkey}/owns"),
        &[("key_b64", b64(b"b\x00fx"))],
    )
    .await;
    assert_ne!(
        o3["authoritative_owner"].as_u64(),
        Some(gid_r2.0),
        "mid-ship-crash changed the map: {o3}"
    );
    assert_eq!(
        try_status(&client, c.rpc(li5)).await.unwrap()["shards"].as_u64(),
        Some(shards_after_p1),
        "shards count unchanged after mid-ship-crash"
    );

    // GC pass on all nodes (runbook proof): deletes orphans of this group,
    // without touching map/data.
    for i in 0..c.len() {
        let (gc, gb) = g1_post(&client, c.rpc(i), "/v1/config/gc", &json!({})).await;
        assert_eq!(gc, 200, "gc at {}: {gb}", c.rpc(i));
    }
    for (path, etag) in &seeds {
        let (gc, gb) = get_retry(&client, c.rpc(li5), "b", path).await;
        assert_eq!(
            (gc, &gb["etag"]),
            (200, &json!(etag)),
            "seed after gc: {path}"
        );
    }
    let (_c4, o4) = g1_get(
        &client,
        c.rpc(li5),
        &format!("/raft/{gkey}/owns"),
        &[("key_b64", b64(b"b\x00fx"))],
    )
    .await;
    assert_ne!(
        o4["authoritative_owner"].as_u64(),
        Some(gid_r2.0),
        "gc touched the map"
    );

    c.shutdown();
}

async fn wait_until_leader(
    client: &reqwest::Client,
    addrs: &[SocketAddr],
    bucket: &str,
    path: &str,
) -> usize {
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(i) = meta_leader(client, addrs, bucket, path).await {
            return i;
        }
        assert!(Instant::now() < until, "no meta leader within 60 s");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

// ---------------------------------------------------------------------------
// (c) Leadership change under write flow — linear per key, no double version
// ---------------------------------------------------------------------------

#[derive(Default)]
struct XferManifest {
    acked: Vec<Ack>,
    retried: usize,
    maybe: Vec<(String, String)>,
    attempted: BTreeSet<String>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_transfer_stability() {
    let _serial = serialize().await;
    let c = CrashCluster::start("xfer", 3, 19821).await.unwrap();
    let client = reqwest::Client::new();
    wait_until(Duration::from_secs(45), || async {
        for i in 0..c.len() {
            match try_status(&client, c.rpc(i)).await {
                Some(s) if s["shards"] == json!(1) => {}
                _ => return false,
            }
        }
        true
    })
    .await;
    put_until_ok(
        &client,
        c.rpc(0),
        "t",
        "warm",
        "\"w\"",
        Duration::from_secs(30),
    )
    .await;

    let addrs = [c.rpc(0), c.rpc(1), c.rpc(2)];
    let ids: Vec<String> = (0..3).map(|i| c.id_hex(i).to_string()).collect();
    let man = Arc::new(Mutex::new(XferManifest::default()));

    // Writer: 100 puts over ~60 s; retry on 503/conn WITH the same
    // key/value (idempotency rule) — a retry may legitimately create a new version
    // but gets must still show the last ack.
    let writer = {
        let man = man.clone();
        let client = client.clone();
        tokio::spawn(async move {
            for i in 0..100usize {
                let path = format!("x{i:03}");
                let etag = format!("\"t{i}\"");
                let mut acked: Option<Ack> = None;
                let mut tried = 0;
                while tried < 8 {
                    let (code, body) = put_once(&client, addrs[i % 3], "t", &path, &etag).await;
                    if code == Some(200) {
                        acked = Some(Ack {
                            path: path.clone(),
                            version: body["version"].as_u64().expect("version in the ack"),
                            etag: etag.clone(),
                        });
                        break;
                    }
                    assert!(
                        code == Some(503) || code.is_none(),
                        "put {path}: unerwarteter status {code:?} — {body}"
                    );
                    tried += 1;
                    tokio::time::sleep(Duration::from_millis(400)).await;
                }
                {
                    let mut m = man.lock().unwrap();
                    m.attempted.insert(path.clone());
                    match acked {
                        Some(a) => {
                            if tried > 0 {
                                m.retried += 1;
                            }
                            m.acked.push(a);
                        }
                        None => m.maybe.push((path, etag)),
                    }
                }
                tokio::time::sleep(Duration::from_millis(450)).await;
            }
        })
    };

    // Driver: every ~6 s leadership change to a random other voter;
    // counts observed leader switches and checks after each tick the
    // no-rollback invariant on the most recently acked keys.
    let gkey = meta_group_key(group_id_for_range(b""));
    let driver = {
        let man = man.clone();
        let client = client.clone();
        async move {
            let mut last_leader: Option<usize> = None;
            let mut flips = 0usize;
            for round in 0..11 {
                if let Some(l) = meta_leader(&client, &addrs, "t", "probe").await {
                    if last_leader.is_some_and(|p| p != l) {
                        flips += 1;
                    }
                    last_leader = Some(l);
                    let target = (l + 1 + (round % 2)) % 3;
                    let (tc, tbody) = g1_post(
                        &client,
                        addrs[l],
                        &format!("/raft/{gkey}/transfer-leader"),
                        &json!({ "node": ids[target] }),
                    )
                    .await;
                    // The route exists from now on; trigger errors (target lags
                    // behind) may come and are 503 — counting is on the
                    // observed result (flips), not on the return code.
                    assert!(
                        tc == 200 || tc == 503,
                        "transfer-leader route broken: {tc} {tbody}"
                    );
                }
                // Phase probe: the three most recently acked keys on all
                // nodes — seen once, never older.
                let snapshot: Vec<Ack> = {
                    let m = man.lock().unwrap();
                    let n = m.acked.len();
                    m.acked[n.saturating_sub(3)..].to_vec()
                };
                for a in &snapshot {
                    for addr in addrs {
                        let (gc, gb) = get_retry(&client, addr, "t", &a.path).await;
                        assert_eq!(
                            (gc, gb["version"].as_u64(), gb["etag"].clone()),
                            (200, Some(a.version), json!(a.etag.clone())),
                            "rollback/version drift: {} @ {addr} (ack was {})",
                            a.path,
                            a.version
                        );
                    }
                }
                tokio::time::sleep(Duration::from_millis(5400)).await;
            }
            flips
        }
    };
    let flips = driver.await;

    writer.await.unwrap();
    let (acked, maybe, attempted, retried) = {
        let m = man.lock().unwrap();
        (
            m.acked.clone(),
            m.maybe.clone(),
            m.attempted.clone(),
            m.retried,
        )
    };
    assert_eq!(maybe.len(), 0, "no put was lost: {:?}", maybe);
    assert_eq!(acked.len(), 100);
    assert!(flips >= 1, "leadership never changed — seam dead?");

    // Response↔SM identical on all three nodes, etag and version.
    for a in &acked {
        for i in 0..c.len() {
            let (gc, gb) = get_retry(&client, c.rpc(i), "t", &a.path).await;
            assert_eq!(
                (gc, gb["version"].as_u64(), gb["etag"].clone()),
                (200, Some(a.version), json!(a.etag.clone())),
                "double version/rollback: {} at {}: {gb}",
                a.path,
                c.rpc(i)
            );
        }
    }
    // One index per write — also across retries (retry = new,
    // different index; NEVER the same one twice as answer).
    let vs: HashSet<u64> = acked.iter().map(|a| a.version).collect();
    assert_eq!(
        vs.len(),
        acked.len(),
        "double version: two acks shared one index"
    );
    eprintln!(
        "crash-xfer: flips {flips}, retries {retried}, acks {}",
        acked.len()
    );
    let listed: HashSet<String> = list_paths(&client, c.rpc(0), "t")
        .await
        .into_iter()
        .collect();
    for p in &listed {
        assert!(
            attempted.contains(p) || p == "warm" || p == "probe",
            "phantom key: {p}"
        );
    }
    assert!(
        retried < 100,
        "purely informative: {retried} retries during the transfers"
    );
    // (The cluster is stopped via drop — no graceful shutdown needed.)
}
