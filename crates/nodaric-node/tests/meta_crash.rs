//! Task 18 — Crash-Matrix auf ECHTEN Node-Prozessen (SIGKILL, Restart auf
//! denselben Dateien). Drei Szenarien:
//!
//! a) `kill_9_during_writes_recovers_no_loss`: 500 Put-flug, SIGKILL eines
//!    zufaellig Nodes mitten im Flug (und erneut mitten im Restart-Zyklus)
//!    — alle quittierten Werte hinterher auf allen Nodes mit gleicher Version
//!    lesbar, kein Phantom, keine Phantomwerte.
//! b) `kill_during_split`: Split-prepare, SIGKILL des MOTHER-Leaders zwischen
//!    prepare und commit, Restart, commit — danach BINÄRER Zustand: Map
//!    unveraendert ODER voellig gespalten (kein Mittelding); zusaetzlich
//!    die Mid-Ship-Variante (Kill eines Nicht-Leaders waehrend des Schiffs).
//! c) `leader_transfer_stability`: 100 Put-ueber ~60 s bei zufaellig
//!    Fuehrungswechsel (G1-Route `/raft/{group}/transfer-leader`) —
//!    lineare Ordnung pro Key, keine Doppelversion, Response↔SM deckungsgleich.
//!
//! Prozessechtheit: `CrashCluster` (support/process_cluster) startet die
//! gebaute `nodaric-node`-Binaries; `child.kill()` ist SIGKILL. Portbloecke
//! 19801/19811/19821 statt Ephemeral (Ledger E — Port-Race), verschoben gegen
//! dev-cluster (9101–9103) und den OS-Allokator (32768+). Die drei Tests
//! laufen über ein statisches Mutex SERIALISIERT — die 2-s-All-applied-Ack-
//! Frist (P4) traegt keine drei gleichzeitigen Neun-Prozess-Cluster;
//! Laufzeit budgetiert < 6 min.
//!
//! Spec-Anker (Test a): design.md 126–128 — „Sind nur zwei Nodes erreichbar,
//! bleiben Lesezugriffe möglich, Schreibzugriffe antworten mit 503 Service
//! Unavailable. Der Cluster geht bewusst nicht in einen unterreplizierten
//! Schreibbetrieb.“ (Entscheidungstabelle #24). Mit r=3 und einem toten
//! Replikat ist die Raft-Mehrheit zwar erreichbar, der all-applied-Ack
//! (Entscheidungen 3/14, Plan-2-P4) scheitert aber an der fehlenden Antwort
//! des Toten → 503 ist die VORGESCHRIEBENE Antwort, nicht ein Fehler.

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

/// Serialisierung ueber die drei Szenarien hinweg (ein Prozess-Slot nach dem
/// anderen; verhindert Port-Hunger UND CPU-Hunger fuer die Ack-Fristen).
static SER: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
async fn serialize() -> tokio::sync::MutexGuard<'static, ()> {
    SER.get_or_init(|| tokio::sync::Mutex::new(())).lock().await
}

// ---------------------------------------------------------------------------
// HTTP-Helfer (Adress-basiert — die Knoten sind Prozesse, keine Handles)
// ---------------------------------------------------------------------------

fn http(addr: SocketAddr) -> String {
    format!("http://{addr}")
}

fn b64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

/// Einmaliger PUT ohne Retry; `None` = Verbindung scheiterte (Node tot —
/// die Anfrage kann den Server nie erreicht haben ODER erreichte und der
/// Antwortweg brach; nach Spec "MAY committed", also like 503 behandelt).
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
        .expect("node antwortet");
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

/// GET mit Retry NUR auf 503 (Fuhrungswechsel-Fenster); andere Codes sind
/// Aussage des Systems und werden zurueckgegeben wie sie sind.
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
    let res = req.send().await.expect("node antwortet");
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

/// Fuehrender Index der Meta-Gruppe ueber die Hop-Regel (hop-markierter PUT
/// dient nur am Leader mit 200; Followers antworten 503). `None` wenn
/// momentan gar kein Leader bedient (election).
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
        // Err = Node grad nicht erreichbar (tot im Crash-Fenster) — kein Leader-Kandidat.
        if let Ok(r) = res {
            match r.status().as_u16() {
                200 => leader = Some(i),
                503 => {}
                s => panic!("hop-put an {a}: unerwarteter status {s}"),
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
    panic!("kein config-leader innerhalb von 45 s");
}

/// PUT bis 200 (budgetiert) — Beweismittel „Writes fliessen wieder“;
/// liefert die quittierte Version. 503 und Conn-Fehler sind im Crash-Fenster
/// legal und werden weiter versucht.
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
            return body["version"].as_u64().expect("version im ack");
        }
        assert!(
            code == Some(503) || code.is_none(),
            "put {bucket}/{path}: unerwarteter status {code:?} — {body}"
        );
        if Instant::now() >= deadline {
            panic!("put {bucket}/{path}: kein 200 innerhalb {budget:?} (zuletzt {code:?} {body})");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Cursor-Walk ueber ein Bucket; liefert die logischen Pfade.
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
        // Wie die GET-Retries dieser Suite: 503 im Fuehrungswechsel-Fenster
        // (leader re-election, spec-billig) wird bounded nachgefragt; andere
        // Status sind die Aussage des Systems und bleiben Assert.
        let mut res = None;
        for attempt in 0..8 {
            let r = client
                .get(format!("{}/v1/meta/list", http(addr)))
                .query(&params)
                .send()
                .await
                .expect("list antwortet");
            if r.status() != 503 || attempt == 7 {
                res = Some(r);
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let res = res.unwrap();
        assert_eq!(res.status(), 200, "list-seite (start {start:?})");
        let body: Value = res.json().await.unwrap();
        for e in body["entries"].as_array().unwrap() {
            out.push(
                e["key"]
                    .as_str()
                    .expect("listeintrag hat key (ohne delimiter)")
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
// (a) SIGKILL unter Schreiblast — kein Verlust, keine Phantome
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
    /// Nicht quittiert (503/Conn-Fehler) — nach Spec MAY committet; readable
    /// dann exakt mit dem gesendeten etag, sonst 404.
    maybe: Vec<(String, String)>,
    attempted: BTreeSet<String>,
    /// Unerwartete Statuscodes (ausser 200/503) — muessen leer bleiben.
    odd: Vec<(String, u16)>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_9_during_writes_recovers_no_loss() {
    let _serial = serialize().await;
    let mut c = CrashCluster::start("kill9", 3, 19801).await.unwrap();
    let client = reqwest::Client::new();

    // (1) Planner auto-shard (10-s-Takt): ein Shard, erste Quittierung.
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

    // (2) Hintergrund-Schreiber: 500 Put-genau EIN Request pro Key — jedes
    // 200 ist damit unverdaechtig einem logischen Write zugeordnet (die
    // Retry-Idempotenz wird in (c) eigens geprüft).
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
                            version: body["version"].as_u64().expect("version im ack"),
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

    // (3) SIGKILL mitten im Flug: zufaellig Node ab ~200 Versuchen.
    wait_until(Duration::from_secs(60), || async {
        man.lock().unwrap().attempted.len() >= 200
    })
    .await;
    let victim = (random_seed() as usize) % 3;
    c.kill(victim);

    // (4) Spec-Fenster: design.md 126–128 (#24) — ein totes Replikat laesst
    // LESEN weiterlaufen, SCHREIBEN muss 503 antworten (all-applied-Ack über
    // alle drei, P4; kein Commit im unterreplizierten Zustand). Ein 200 hier
    // waere ein Produktfehler, kein Testfehler.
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
        "Write-Ack bei totem Replikat (design.md 126–128) — body: {pbody}"
    );
    {
        let mut m = man.lock().unwrap();
        m.attempted.insert("window-probe".into());
        m.maybe.push(("window-probe".into(), "\"x\"".into()));
    }

    // (5) Restart, und SOWIESO noch ein Kill mitten im Restart-Zyklus
    // (AC5-Haertung: Ein Crash beim Booten darf den Store nicht beschadigen).
    tokio::time::sleep(Duration::from_secs(4)).await;
    c.restart(victim).await.unwrap();
    c.kill(victim);
    tokio::time::sleep(Duration::from_secs(1)).await;
    c.restart(victim).await.unwrap();

    // (6) Rejoin: volle Schreibbarkeit zurueck (plan2 AC3 letzter Satz).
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
            panic!("writes nicht wiederhergestellt nach rejoin (90 s) — letzter: {code:?} {body}");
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

    // (7) Schreiber auslaufen lassen; Manifest-Kopie ziehen (kein Guard ueber
    // Awaits — der Test-Future muss Send bleiben).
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
        "bei ~20 s Fenster bleiben >>300 Quittierungen uebrig — sonst schreibt der Cluster nicht"
    );
    eprintln!(
        "crash-kill9: victim {victim}, acks {}, maybes {}, attempts {}",
        acked.len(),
        maybe.len(),
        attempted.len()
    );

    // (8) Kein verlust: jeder quittierte Wert auf JEDEM Knoten mit exakt
    // derselben Version und dem gesendeten etag.
    for a in &acked {
        for i in 0..c.len() {
            let (code, body) = get_retry(&client, c.rpc(i), "crash", &a.path).await;
            assert_eq!(code, 200, "verloren: {} an {}: {body}", a.path, c.rpc(i));
            assert_eq!(body["etag"], json!(a.etag), "etag drift: {}", a.path);
            assert_eq!(
                body["version"].as_u64(),
                Some(a.version),
                "version drift (doppelversion): {}",
                a.path
            );
        }
    }
    // (9) Kein Phantom: ein maybe-Wert, der sichtbar ist, traegt genau den
    // gesendeten etag (503 heisst MAY committed — PUT ist idempotent).
    for (path, etag) in &maybe {
        for i in 0..c.len() {
            let (code, body) = get_retry(&client, c.rpc(i), "crash", path).await;
            assert!(
                code == 404 || (code == 200 && body["etag"] == json!(etag)),
                "phantom/verfälscht: {path} an {}: {code} {body}",
                c.rpc(i)
            );
        }
    }
    // (10) Keyspace-Rundgang: nichts im SM, was der Schreiber nicht sandte.
    let listed: HashSet<String> = list_paths(&client, c.rpc(live), "crash")
        .await
        .into_iter()
        .collect();
    for p in &listed {
        assert!(attempted.contains(p), "phantom key im keyspace: {p}");
    }
    for a in &acked {
        assert!(
            listed.contains(&a.path),
            "acked aber nicht gelistet: {}",
            a.path
        );
    }
    // (11) Version uniqueness: ein Index pro logischem Write (einer pro Request).
    let vs: HashSet<u64> = acked.iter().map(|a| a.version).collect();
    assert_eq!(vs.len(), acked.len(), "doppelversion im manifest");

    c.shutdown();
}

// ---------------------------------------------------------------------------
// (b) SIGKILL im Split-Fenster — binärer Zustand, kein Mittelding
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

    // Daten vor dem Fenster: je 5 Keys unter/ueber der spaeteren Grenze.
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

    // (1) Mutter-Leader VOR dem prepare erkennen: der Probe ist ein hop-
    // markierter PUT, und eine QUIESCED-Mutter parkt Writes (design-gemaess,
    // 503 nach Ack-Frist) — nach dem prepare ist der Leader ueber diesen
    // Weg nicht mehr fragbar.
    let addrs = [c.rpc(0), c.rpc(1), c.rpc(2)];
    let ml = wait_until_leader(&client, &addrs, "b", "a9").await;

    // (2) Prepare laeuft, Plan in der Hand des Tests — NOCH NICHT committet.
    let li = config_leader(&client, &c).await;
    let (code, plan) = g1_post(
        &client,
        c.rpc(li),
        "/v1/config/split-prepare",
        &json!({ "group": gid0.0, "split_key_b64": b64(&split_key) }),
    )
    .await;
    assert_eq!(code, 200, "prepare musste durchlaufen: {plan}");
    let hi_key = b"b\x00n9".to_vec();

    // (3) MOTHER-LEADER SIGKILL zwischen prepare und commit, Restart.
    c.kill(ml);
    tokio::time::sleep(Duration::from_secs(2)).await;
    c.restart(ml).await.unwrap();
    // Gruppe wieder bedienbar (election + rejoin), dann commit — der
    // Witness-Check des T14 haelt: geackte Writes ueber dem Impfpunkt koennen
    // im Fenster nicht entstanden sein (Gate + all-applied-Ack).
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
    // 200 = gespalten, 5xx = sauber abgebrochen; BEIDES zulaessig — die
    // Behauptung ist der danach BINÄRE Map-Zustand, nicht der Returncode.
    assert!(
        cc == 200 || cc >= 500,
        "unexpected commit status {cc}: {cbody}"
    );

    // (4) Binaerprobe: ist die rechte Gruppe in der COMMITTETEN Map?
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
            "split-commit meldete 200, aber die committete Map nennt die rechte Gruppe nicht: {owns_hi}"
        );
    }
    let shards = try_status(&client, c.rpc(li3)).await.unwrap()["shards"]
        .as_u64()
        .unwrap();
    let live = if ml == 0 { 1 } else { 0 };
    eprintln!(
        "crash-split: commit-status {cc}, right_in_map {right_in_map}, shards {shards} — binar: {}",
        if right_in_map {
            "voll gespalten"
        } else {
            "unveraendert (pre-split)"
        }
    );

    if right_in_map {
        // VOLLSTÄNDIG gespalten: beide Kinder vorhanden UND beide dienen
        // (initialisiert — das verbotene Mittelding waere map-live-ohne-serve).
        assert_eq!(shards, 2, "map-voellig gespalten ⇒ zwei kinder");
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
                    "kind dient nicht an {}: {}",
                    c.rpc(i),
                    gb
                );
            }
        }
    } else {
        // UNVERÄNDERT: eine Mutter, ganze Range, Gate offen oder TTL-entlassen
        // (verbotenes Mittelding: Gate fest zu ODER map-listed-ohne-init).
        assert_eq!(shards, 1, "commit nicht wirksam ⇒ map wie vor dem split");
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
            "rechte gruppe map-listed ohne commit: {o2}"
        );
    }

    // (5) Datenkontinuitaet in BEIDEN Zweigen: jeder Vor-Kill-Wert lesbar,
    // ueberall, mit urspruenglichem etag.
    for (path, etag) in &seeds {
        for i in 0..c.len() {
            let (gc, gb) = get_retry(&client, c.rpc(i), "b", path).await;
            assert_eq!(
                (gc, &gb["etag"]),
                (200, &json!(etag)),
                "seed {path} an {}",
                c.rpc(i)
            );
        }
    }
    let shards_after_p1 = if right_in_map { 2 } else { 1 };

    // (5) Mid-Ship-Variante: prepare auf der linken Range, SIGKILL eines
    // NICHT-Leaders 1 s nach Takt (Ship-Fenster), Restart. Prepare committet
    // nie selbst — die Map muss unveraendert bleiben, die Mutter muss nach
    // Gate-TTL wieder schreiben, und die GC-Seam muss mit dem Waisen-Right
    // umgehen koennen (kein Daten-/Map-Schaden durch einen GC-Pass).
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

    // Map unveraendert: gid_r2 taucht nirgends als owner auf.
    let ok_after = put_until_ok(
        &client,
        c.rpc(if victim2 == 0 { 1 } else { 0 }),
        "b",
        "mid2-probe",
        "\"m2\"",
        Duration::from_secs(45),
    )
    .await;
    assert!(ok_after > 0, "writes fliessen nach mid-ship-crash");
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
        "mid-ship-crash hat die map gerändert: {o3}"
    );
    assert_eq!(
        try_status(&client, c.rpc(li5)).await.unwrap()["shards"].as_u64(),
        Some(shards_after_p1),
        "shards-zahl nach mid-ship-crash unveraendert"
    );

    // GC-Pass auf allen Nodes (Runbook-Beweis): tilgt Waisen dieser Gruppe,
    // ohne Map/Daten anzufassen.
    for i in 0..c.len() {
        let (gc, gb) = g1_post(&client, c.rpc(i), "/v1/config/gc", &json!({})).await;
        assert_eq!(gc, 200, "gc an {}: {gb}", c.rpc(i));
    }
    for (path, etag) in &seeds {
        let (gc, gb) = get_retry(&client, c.rpc(li5), "b", path).await;
        assert_eq!(
            (gc, &gb["etag"]),
            (200, &json!(etag)),
            "seed nach gc: {path}"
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
        "gc hat map angefasst"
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
        assert!(
            Instant::now() < until,
            "kein meta-leader innerhalb von 60 s"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

// ---------------------------------------------------------------------------
// (c) Fuehrungswechsel unter Schreibfluss — linear pro key, keine Doppelversion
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

    // Schreiber: 100 Put-ueber ~60 s; Retry bei 503/Conn MIT gleichem
    // Key/Wert (Idempotenzregel) — ein Retry darf legitim eine neue Version
    // erzeugen, gets mussen trotzdem den letzten Ack zeigen.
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
                            version: body["version"].as_u64().expect("version im ack"),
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

    // Treiber: alle ~6 s Fuehrungswechsel auf einen zufaellig anderen Voter;
    // zaehlt beobachtete Leader-Umschaege und prueft nach jedem Takt die
    // Nicht-Rollback-Invariante an zuletzt quittierten Keys.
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
                    // Die Route existiert ab jetzt; Trigger-Fehler (Ziel hinkt
                    // nach) duerfen kommen und sind 503 — geaehlt wird am
                    // beobachteten Ergebnis (flips), nicht am Returncode.
                    assert!(
                        tc == 200 || tc == 503,
                        "transfer-leader route kaputt: {tc} {tbody}"
                    );
                }
                // Phasenprobe: die drei zuletzt quittierten Keys auf allen
                // Knoten — einmal gesehen, nie mehr aelter.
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
                            "rollback/version drift: {} @ {addr} (ack war {})",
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
    assert_eq!(maybe.len(), 0, "kein put ging verloren: {:?}", maybe);
    assert_eq!(acked.len(), 100);
    assert!(flips >= 1, "leadership wechselte nie — seam tot?");

    // Response↔SM deckungsgleich auf allen drei Knoten, etag und version.
    for a in &acked {
        for i in 0..c.len() {
            let (gc, gb) = get_retry(&client, c.rpc(i), "t", &a.path).await;
            assert_eq!(
                (gc, gb["version"].as_u64(), gb["etag"].clone()),
                (200, Some(a.version), json!(a.etag.clone())),
                "doppelversion/rollback: {} an {}: {gb}",
                a.path,
                c.rpc(i)
            );
        }
    }
    // Ein Index pro Write — auch über Retries hinweg (retry = neuer,
    // anderer Index; NIE derselbe zweimal als Antwort).
    let vs: HashSet<u64> = acked.iter().map(|a| a.version).collect();
    assert_eq!(
        vs.len(),
        acked.len(),
        "doppelversion: zwei acks teilten einen index"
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
        "rein informativ: {retried} retries waehrend der transfers"
    );
    // (Der Cluster wird per Drop beendet — kein graceful shutdown noetig.)
}
