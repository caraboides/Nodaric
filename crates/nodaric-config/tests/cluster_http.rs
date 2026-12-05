//! Task 5 / Gate G2: die Config-Gruppe über echte HTTP-Wege.
//!
//! Drei Rollen teilen sich kein Gedächtnis: je eigene redb-Datei, je eigener
//! axum-Listener auf Loopback, Kommunikation nur über `HttpFactory` ->
//! `/raft/config/...`. Abgedeckt sind die split-brain-sensitiven Drahtpfade:
//!
//! - `three_roles_form_group_and_survive_restart`: Join nach Commit auf allen
//!   drei sichtbar; Router-Kill + Mehrheit-Commit + Catch-up; danach
//!   Volllrestart auf denselben Dateien ohne erneuten Bootstrap (AC5).
//! - `conflicting_log_is_truncated_on_catchup`: echtes Append-Conflict — der
//!   getrennte Alt-Leader hat ein uncommittetes, divergierendes Entry; der
//!   neue Leader schneidet es über HTTP weg (`truncate_after`) und rekapituliert.
//! - `lagging_follower_receives_snapshot_over_http`: Rückstand hinter die
//!   Leader-Purge-Marke -> `install_full_snapshot` über HTTP, Peer wendet an.
//! - `non_leader_write_redirects_to_leader`: Redirect-Fehler (`ForwardToLeader`)
//!   aus Follow-Sicht.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use nodaric_config::{ConfigCmd, ConfigError, ConfigRole, PeerWire, ShardMap, ShardWire};
use nodaric_raftbase::{group_id_for_range, NodeId, NodeInfo};
use tempfile::TempDir;
use tokio::net::TcpListener;

/// Cluster-Secret dieser Testgruppe (G1-Header).
const SECRET: [u8; 32] = [3u8; 32];

fn nid(n: u8) -> NodeId {
    let mut b = [0u8; 16];
    b[15] = n;
    NodeId(b)
}

fn peer(tag: &str) -> PeerWire {
    PeerWire {
        node_id: tag.into(),
        public_key: "k".into(),
        addr: "127.0.0.1:9001".into(),
        metadata_weight: 5000,
        data_weight: 5000,
        generation: 1,
    }
}

struct Cluster {
    ids: [NodeId; 3],
    dirs: [TempDir; 3],
    addrs: [SocketAddr; 3],
    members: BTreeMap<NodeId, NodeInfo>,
    roles: Vec<Option<ConfigRole>>,
    /// Hält die Port-Reservierung, während eine Rolle tot ist (kein
    /// Verfalls-Rennen bei :0 zwischen Shutdown und Rebind).
    keepers: Vec<Option<TcpListener>>,
}

impl Cluster {
    /// Drei Rollen in EINER Runtime, je mit eigenem Store-Verzeichnis und
    /// Router; Bootstrap-Regel von allen drei aufgerufen (nur die niedrigste
    /// ID initiiert).
    async fn start() -> Self {
        let ids = [nid(1), nid(2), nid(3)];
        let dirs = [
            TempDir::new().expect("tempdir"),
            TempDir::new().expect("tempdir"),
            TempDir::new().expect("tempdir"),
        ];
        let mut listeners = Vec::new();
        for _ in 0..3 {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
        let members: BTreeMap<NodeId, NodeInfo> = ids
            .iter()
            .zip(addrs.iter())
            .map(|(id, a)| {
                (
                    *id,
                    NodeInfo {
                        addr: a.to_string(),
                    },
                )
            })
            .collect();

        let mut roles = Vec::new();
        for i in 0..3 {
            let role = ConfigRole::start_with_listener(
                ids[i],
                listeners.remove(0),
                members.clone(),
                dirs[i].path(),
                SECRET,
            )
            .await
            .expect("Rolle startet");
            // Alle drei rufen die Bring-up-Regel; exakt einer bootstrapped.
            let bootstrapped = role.maybe_bootstrap(true).await.expect("Bootstrap-Regel");
            assert_eq!(bootstrapped, i == 0, "nur die niedrigste ID initiiert");
            roles.push(Some(role));
        }
        Self {
            ids,
            dirs,
            addrs: addrs.try_into().unwrap(),
            members,
            roles,
            keepers: vec![None, None, None],
        }
    }

    fn role(&self, i: usize) -> &ConfigRole {
        self.roles[i].as_ref().expect("Rolle lebt")
    }

    async fn kill_router(&mut self, i: usize) {
        self.roles[i].as_mut().expect("Rolle lebt").kill_router();
    }

    async fn restart_router(&mut self, i: usize) {
        self.roles[i]
            .as_mut()
            .expect("Rolle lebt")
            .restart_router()
            .await
            .expect("Router restartet");
    }

    /// Rolle ganz beenden (Raft-Core + Router) und Port reservieren halten.
    async fn kill(&mut self, i: usize) {
        let role = self.roles[i].take().expect("Rolle lebt");
        role.shutdown().await.expect("sauberer Shutdown");
        self.keepers[i] = Some(
            TcpListener::bind(self.addrs[i])
                .await
                .expect("Port reserviert"),
        );
    }

    /// Frische Rolle auf derselben Store-Datei und Adresse; die
    /// Bootstrap-Regel muss hier ins Leere laufen (already initialized).
    async fn revive(&mut self, i: usize) {
        self.keepers[i] = None;
        let listener = TcpListener::bind(self.addrs[i]).await.expect("Rebind");
        let role = ConfigRole::start_with_listener(
            self.ids[i],
            listener,
            self.members.clone(),
            self.dirs[i].path(),
            SECRET,
        )
        .await
        .expect("Rolle revives");
        let bootstrapped = role.maybe_bootstrap(true).await.expect("Bootstrap-Regel");
        assert!(!bootstrapped, "Gruppe ist bereits initiiert");
        self.roles[i] = Some(role);
    }

    /// Index des Rollen-Leaders (wartet, bis irgendein Knoten Leader ist).
    async fn wait_leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            for (i, r) in self.roles.iter().enumerate() {
                if let Some(r) = r {
                    if r.is_leader().await && r.leader_id().await == Some(r.id()) {
                        return i;
                    }
                }
            }
            assert!(Instant::now() < deadline, "kein Leader in 15s");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Ein Index ungleich `l`.
    fn follower_of(&self, l: usize) -> usize {
        (0..3).find(|i| *i != l).expect("Follower existiert")
    }

    /// Wartet, bis Rolle `i` Leader MIT committeter Leaderschaft ist
    /// (current_leader gesetzt) — erst dann akzeptiert sie client_write.
    async fn wait_self_leader(&self, i: usize, timeout: Duration) -> bool {
        let until = Instant::now() + timeout;
        while Instant::now() < until {
            let r = self.role(i);
            if r.is_leader().await && r.leader_id().await == Some(r.id()) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// Join mit Klein-Retry für das kurze Fenster zwischen "state=Leader" und
    /// committeter own-Leaderschaft (ForwardToLeader(None)).
    async fn join_ok(&self, i: usize, p: PeerWire) {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            match self.role(i).join(p.clone()).await {
                Ok(()) => return,
                Err(ConfigError::ForwardToLeader(None)) if Instant::now() < until => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("join an Rolle {i} fehlgeschlagen: {e}"),
            }
        }
    }

    /// Wartet, bis `tag` auf Rolle `i` in der lokal angewandten Sicht
    /// (vorhanden/abwesend) ist.
    async fn wait_tag(&self, i: usize, tag: &str, present: bool) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let has = self
                .role(i)
                .local_shard_map()
                .await
                .members
                .contains_key(tag);
            if has == present {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "Rolle {i}: tag {tag} present={present} nie erreicht"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wartet, bis die lokal angewandte Sicht von Rolle `i` dem Prädikat
    /// genügt (für Shard-/Bucket-Einträge nach Commits).
    async fn wait_map(&self, i: usize, msg: &str, pred: impl Fn(&ShardMap) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if pred(&self.role(i).local_shard_map().await) {
                return;
            }
            assert!(Instant::now() < deadline, "Rolle {i}: {msg} nie erreicht");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Alle lokalen Shard-Maps gleich (und nicht leer).
    async fn wait_equal(&self) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let mut maps = Vec::new();
            for r in self.roles.iter().flatten() {
                maps.push(r.local_shard_map().await);
            }
            assert_eq!(maps.len(), 3, "wait_equal nur bei drei lebenden Rollen");
            if !maps[0].members.is_empty() && maps[0] == maps[1] && maps[1] == maps[2] {
                return;
            }
            assert!(Instant::now() < deadline, "Maps werden nie gleich");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn three_roles_form_group_and_survive_restart() {
    let mut c = Cluster::start().await;
    let l = c.wait_leader().await;

    // (a) join() kehrt nach Commit zurück und ist auf allen drei sichtbar.
    assert!(!c
        .role(l)
        .local_shard_map()
        .await
        .members
        .contains_key("dddd"));
    c.role(l).join(peer("dddd")).await.expect("join am Leader");
    assert!(c
        .role(l)
        .local_shard_map()
        .await
        .members
        .contains_key("dddd"));
    for i in 0..3 {
        c.wait_tag(i, "dddd", true).await;
    }

    // Router eines Followers killen, Mehrheit schreibt weiter, Rejoin holt auf.
    let f = c.follower_of(l);
    c.kill_router(f).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    c.role(l)
        .join(peer("unten"))
        .await
        .expect("Mehrheit-commit");
    c.restart_router(f).await;
    for i in 0..3 {
        c.wait_tag(i, "unten", true).await;
    }

    // AC5: alle Rollen weg, frische Objekte auf denselben Dateien — ohne
    // Bootstrap-Aufruf, die Shard-Map bleibt inklusive aller Joins intakt.
    for i in 0..3 {
        c.kill(i).await;
    }
    for i in 0..3 {
        c.revive(i).await;
    }
    let l2 = c.wait_leader().await;
    for i in 0..3 {
        c.wait_tag(i, "dddd", true).await;
        c.wait_tag(i, "unten", true).await;
    }
    // Und die Gruppe schreibt weiter.
    c.role(l2)
        .join(peer("nach-restart"))
        .await
        .expect("join nach restart");
    for i in 0..3 {
        c.wait_tag(i, "nach-restart", true).await;
    }
    c.wait_equal().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conflicting_log_is_truncated_on_catchup() {
    // G2(b): echtes Append-Conflict über den HTTP-Weg. Ein 3er-Quorum kann
    // divergierende Entries nur erzeugen, wenn der Schreiber selbst eine
    // (uncommittete) Leader-Phase hat: Alt-Leader A wird abgeschnitten, das
    // verbleibende Paar {X,Y} wählt X, X schreibt uncommitted — nach dem
    // Rejoin muss die Mehrheit (höherer Term) Xs Ghost weg-trunkieren.
    let mut c = Cluster::start().await;
    let a = c.wait_leader().await;
    c.role(a).join(peer("base")).await.expect("join base");
    c.wait_equal().await;

    // A abgeschnitten; die restlichen zwei wählen sich selbst (normale
    // Pre-Vote-Election, braucht As Stimme nicht — Mehrheit 2/3).
    let b = c.follower_of(a);
    let cc = (0..3).find(|i| *i != a && *i != b).unwrap();
    c.kill(a).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    let x = loop {
        if c.wait_self_leader(b, Duration::from_millis(200)).await {
            break b;
        }
        if c.wait_self_leader(cc, Duration::from_millis(200)).await {
            break cc;
        }
        assert!(Instant::now() < deadline, "kein neuer Leader nach A-Kill");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let y = if x == b { cc } else { b };
    // base2 committet auf {X, Y} — A hat es verpasst.
    c.join_ok(x, peer("base2")).await;
    c.wait_tag(y, "base2", true).await;

    // Jetzt steht X allein (Y geht komplett weg): Xs Writes bleiben
    // uncommitted in Xs persistiertem Log — Geister-Eintrag.
    c.kill(y).await;
    let before = c.role(x).last_log_index().await.expect("log-index");
    tokio::spawn({
        let raft = c.role(x).raft().clone();
        async move {
            // Blockt (keine Mehrheit) — der Entry steht vorher im lokalen Log.
            let _ = raft.client_write(ConfigCmd::Join(peer("ghost-777"))).await;
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.role(x).last_log_index().await == Some(before) {
        assert!(Instant::now() < deadline, "ghost landet nicht in Xs Log");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    c.kill(x).await;

    // {A, Y} bilden wieder die Mehrheit: Y hat das längere (committete) Log
    // und wird Leader; der neue Entry landet auf derselben Index-Stelle, die
    // bei X der Ghost besetzt — mit höherem Term.
    c.revive(a).await;
    c.revive(y).await;
    c.role(y).raft().trigger().elect(true).await.unwrap();
    let l2 = c.wait_leader().await;
    assert_ne!(l2, x, "X ist tot und kann nicht Leader sein");
    c.join_ok(l2, peer("neuer-term")).await;

    // X zurück: sein Log divergiert -> des Leaders Append scheitert am
    // Conflict-Check, schneidet Xs Ghost per truncate_after über den echten
    // HTTP-Weg weg und hängt seine Kette an.
    c.revive(x).await;
    for i in 0..3 {
        c.wait_tag(i, "neuer-term", true).await;
        c.wait_tag(i, "ghost-777", false).await;
    }
    c.wait_equal().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lagging_follower_receives_snapshot_over_http() {
    // G2(c): Rückstand JENSEITS der Purge-Marke des Leaders — die Lücke kann
    // der Leader nicht mehr mit Appends schliessen; nur install_full_snapshot
    // über HTTP bringt den Peer auf Stand.
    let mut c = Cluster::start().await;
    let l = c.wait_leader().await;
    c.role(l).join(peer("base")).await.expect("join base");
    c.wait_equal().await;

    let v = c.follower_of(l);
    c.kill_router(v).await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    // 12 Joins, die der Victim verpasst (Commit jeweils 2/3).
    for k in 0..12 {
        c.role(l)
            .join(peer(&format!("bulk-{k}")))
            .await
            .expect("bulk-join");
    }
    // Snapshot auf dem Leader bauen und das Log bis dorthin leeren.
    let upto = c.role(l).last_log_index().await.expect("last index");
    c.role(l).raft().trigger().snapshot().await.unwrap();
    c.role(l).raft().trigger().purge_log(upto).await.unwrap();
    // Purge abwarten: erst wenn die Leader-Log-Marke über dem Rückstand des
    // Victim liegt, ist der Snapshot-Weg alternativlos.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if c.role(l)
            .purged_log_index()
            .await
            .is_some_and(|p| p >= upto)
        {
            break;
        }
        assert!(Instant::now() < deadline, "Leader purged sein Log nicht");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Rejoin: der Peer wendet den gelieferten Snapshot an (alle 12 sichtbar)
    // und schreibt weiter mit.
    c.restart_router(v).await;
    c.wait_tag(v, "bulk-0", true).await;
    c.wait_tag(v, "bulk-11", true).await;
    c.wait_equal().await;
    c.role(l)
        .join(peer("danach"))
        .await
        .expect("weiterer Commit");
    c.wait_tag(v, "danach", true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn non_leader_write_redirects_to_leader() {
    let c = Cluster::start().await;
    let l = c.wait_leader().await;
    let f = c.follower_of(l);

    // Follow-Sicht: Leader bekannt?
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.role(f).leader_id().await != Some(c.ids[l]) {
        assert!(Instant::now() < deadline, "Follower erkennt Leader nicht");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let err = c
        .role(f)
        .join(peer("x"))
        .await
        .expect_err("Follow schreibt nicht");
    assert!(
        matches!(&err, ConfigError::ForwardToLeader(Some(id)) if *id == c.ids[l]),
        "erwarte ForwardToLeader({:?}), bekam {err:?}",
        c.ids[l]
    );
    let err = c
        .role(f)
        .shard_map()
        .await
        .expect_err("Follow liest linearisierbar ab");
    assert!(
        matches!(&err, ConfigError::ForwardToLeader(Some(id)) if *id == c.ids[l]),
        "shard_map: {err:?}"
    );
    // Leader selbst: Ok.
    assert!(c.role(l).shard_map().await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn shard_and_bucket_writes_replicate_over_http() {
    // Task 6: die neuen Kommandos und Typen uberleben den echten Draht
    // (Serde in beide Richtungen) und sind nach Commit auf allen drei
    // Rollen sichtbar.
    let c = Cluster::start().await;
    let l = c.wait_leader().await;

    let whole = ShardWire {
        id: group_id_for_range(b""),
        start: vec![],
        end: vec![],
        replicas: [c.ids[0], c.ids[1], c.ids[2]],
        epoch: 1,
    };
    let resp = c
        .role(l)
        .execute(ConfigCmd::AddShard {
            shard: whole.clone(),
        })
        .await
        .expect("add shard am Leader");
    assert!(resp.ok, "erster AddShard: {resp:?}");

    // Ueberlappende Range -> abgelehntes Flag, Map enthaelt nur den Ganzen.
    let resp = c
        .role(l)
        .execute(ConfigCmd::AddShard {
            shard: ShardWire {
                id: group_id_for_range(b"a"),
                start: b"a".to_vec(),
                end: b"z".to_vec(),
                replicas: whole.replicas,
                epoch: 1,
            },
        })
        .await
        .expect("overlap write");
    assert!(!resp.ok, "overlap muss abgelehnt sein: {resp:?}");

    let resp = c
        .role(l)
        .execute(ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "alice".into(),
            created_at: 7,
        })
        .await
        .expect("add bucket");
    assert!(resp.ok);
    let resp = c
        .role(l)
        .execute(ConfigCmd::AddBucket {
            name: "medien".into(),
            owner: "bob".into(),
            created_at: 9,
        })
        .await
        .expect("dup bucket");
    assert!(!resp.ok, "Duplikat muss abgelehnt sein: {resp:?}");

    for i in 0..3 {
        let id = whole.id;
        c.wait_map(i, "shard sichtbar", |m| {
            m.shards.len() == 1 && m.shards.contains_key(&id)
        })
        .await;
        c.wait_map(i, "bucket sichtbar", |m| m.contains_bucket("medien"))
            .await;
    }
    // Lokale Sicht auch auf Followers routingt nach Range.
    let f = c.follower_of(l);
    let map = c.role(f).local_shard_map().await;
    assert_eq!(map.shard_for(b"irgendein-key").unwrap().id, whole.id);
    assert_eq!(map.buckets["medien"].owner, "alice");

    // Split durch den Leader: Mutter verengt, rechtes Kind mit neuer ID.
    let resp = c
        .role(l)
        .execute(ConfigCmd::SplitShard {
            old: whole.id,
            split_key: b"m".to_vec(),
            right_replicas: [c.ids[2], c.ids[0], c.ids[1]],
        })
        .await
        .expect("split am Leader");
    assert!(resp.ok, "Split: {resp:?}");
    let right_id = group_id_for_range(b"m");
    for i in 0..3 {
        c.wait_map(i, "split angewandt", |m| {
            m.shards.len() == 2
                && m.shard_for(b"az")
                    .is_some_and(|s| s.id == whole.id && s.epoch == 2)
                && m.shard_for(b"mz")
                    .is_some_and(|s| s.id == right_id && s.epoch == 2)
        })
        .await;
    }
}
