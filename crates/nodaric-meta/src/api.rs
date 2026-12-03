//! Die client-seitige Meta-API (Spec §8): `/v1/meta/put|get|delete` als
//! Router-Fabrik, vom Node auf dem RPC-Listener unter `/v1/meta` eingehaengt.
//!
//! Bewusst NICHT hinter G1 — das hier ist die Client-Flaeche, keine Raft-RPC-
//! Flaeche; laut Spec gilt internes Netzwerk (keine Token-Pruefung bis auf
//! Weiteres). Wer die API je nach aussen stellt, muss Authentifizierung vor
//! diesen Router setzen oder hier ergaenzen.
//!
//! Ablauf pro Request:
//! 1. `MetaKey::encode` — Bucket und Pfad duerfen kein NUL-Byte enthalten
//!    (sonst verschmelzen Buckets im Prafix-Raum) -> 400 an der Grenze.
//! 2. Route ueber die committete ShardMap (Watcher-Sicht, <= 2 s alt): kein
//!    passender Shard oder Gruppe nicht lokal repliziert -> 503.
//! 3. Lokale Ausfuehrung: `client_write` (Put/Delete) bzw.
//!    `ensure_linearizable` + SM-Lesung (Get) am lokalen Raft. Bei
//!    ForwardToLeader GENAU EINMAL HTTP-Forward zur Leader-Adresse, markiert
//!    mit `X-Nodar-Meta-Hop` — ein weitergeleiteter Request wird nie erneut
//!    weitergeleitet (max. 2 Request-Ausfuehrungen insgesamt), sonst 503.
//!    Ein CLIENT-seitlich gesetzter Hop-Header faellt bewusst closed: an
//!    Followern antwortet der Node 503 statt weiterzuleiten — die Markierung
//!    schliesst den Selbst-Ausschluss ein, kein Privileg.
//! 4. Write-Ack: 200 erst, wenn ALLE Replikate `applied >= Schreib-Index`
//!    melden (Route `/raft/{group}/applied` aus raftbase, G1-headertragend);
//!    2 s Gesamtfrist, danach 503 mit Idempotenz-Hinweis — der Eintrag kann
//!    bereits committet sein, ein Retry mit gleichem Key/Wert ist sicher.
//!    Vertrag dazu: `version` ist der Raft-Log-Index und aendert sich bei
//!    jedem identischen Retry — Objekt-Identitaet prueft der Client ueber
//!    etag, nicht ueber version. Der 204 einer DELETE traegt den Loesch-Index
//!    im Header `x-nodar-meta-version` (204 bleibt koerperlos).

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete as delete_method, get as get_method, post};
use axum::Router;
use serde::{Deserialize, Serialize};
use serde_json::json;

use futures::future::join_all;
use nodaric_raftbase::AppliedReport;
use openraft::errors::ForwardToLeader;
use openraft::ReadPolicy;

use crate::service::{meta_group_key, MetaService};
use crate::sm::{MetaCmd, MetaRaft, MetaTypeConfig, MetaValue};
use nodaric_raftbase::GroupId;

/// Kanonischer NUL-Trenner zwischen Bucket und Pfad (Spec §1).
pub struct MetaKey;

impl MetaKey {
    /// `bucket ++ [0x00] ++ path`. Enthaelt Bucket oder Pfad selbst ein
    /// NUL-Byte, ist die Kodierung nicht eindeutig (zwei Buckets/Schluessel
    /// koennten dieselbe Bytestring ergeben) -> None; die API antwortet 400.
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

/// Marker-Header: ein Requests wurde bereits einmal weitergeleitet. Ein
/// zweiter Forward ist verboten (max. 2 Ausfuehrungen; Schleifen- und
/// Latenz-Schutz gegenueber dem 2-s-Ack-Budget).
pub const META_HOP_HEADER: &str = "x-nodar-meta-hop";

/// Header des 204-Responses: Log-Index des Loesch-Eintrags. Ueber ein 204
/// laesst sich sonst kein Body unterbringen; der Index ist die einzige
/// Nummer, mit der ein Client (und das e2e) den all-applied-Ack der
/// Delete-Operation nachpruefen kann.
pub const META_VERSION_HEADER: &str = "x-nodar-meta-version";

/// Frist fuer einen Einzel-Forward zum Leader: kurzer als das 2-s-Ack-Budget,
/// damit ein toter Leader den Anrufer nicht darueberhaengt.
const FORWARD_TIMEOUT: Duration = Duration::from_millis(1500);
/// Gesamtfrist des all-applied-Acks (Plan-Vorgabe: 2 s -> 503).
const ACK_TIMEOUT: Duration = Duration::from_secs(2);
/// Poll-Abstand pro Runde und Einzel-Request-Timeout der Applied-Abfrage.
const POLL_INTERVAL: Duration = Duration::from_millis(30);
const POLL_REQ_TIMEOUT: Duration = Duration::from_millis(300);

/// Text des 503-Koerpers nach Ack-Timeout (Review-Focus #1): der Client darf
/// aus dem 503 nicht „nicht geschrieben" ableiten — der Eintrag kann
/// committet sein; PUT mit gleichem Key/Wert ist idempotent.
const RETRY_NOTE: &str = "write may be committed - retry same key/value is idempotent";

/// Router-Fabrik; der Node nestet sie unter `/v1/meta` auf dem RPC-Listener.
pub fn router(meta: Arc<MetaService>) -> Router {
    let client = reqwest::Client::builder()
        .timeout(FORWARD_TIMEOUT)
        .build()
        .expect("reqwest-Client baut");
    Router::new()
        .route("/put", post(put_h))
        .route("/get", get_method(get_h))
        .route("/delete", delete_method(delete_h))
        .with_state(MetaApi {
            service: meta,
            forward_client: client,
        })
}

#[derive(Clone)]
struct MetaApi {
    service: Arc<MetaService>,
    /// Client fuer Weiterleitungen: kein Raft-Secret noetig (die Leader-Seite
    /// bedient dieselbe oeffentliche `/v1/meta`-Flaeche), dafuer fester
    /// 1,5-s-Timeout gegen einen toten Leader.
    forward_client: reqwest::Client,
}

// ---------------------------------------------------------------------------
// Request-/Response-Formate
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

#[derive(Debug, Deserialize)]
struct KeyQuery {
    bucket: String,
    path: String,
}

/// Der in der SM abgelegte Datensatz (JSON-Bytes unter dem MetaKey).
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
        return err400("body muss {bucket, path, etag?, size?, meta_json?} sein");
    };
    let Some(key) = MetaKey::encode(&req.bucket, &req.path) else {
        return err400("bucket und path duerfen kein NUL-Byte enthalten");
    };
    let record = MetaRecord {
        etag: req.etag,
        size: req.size,
        meta_json: req.meta_json,
    };
    let value = serde_json::to_vec(&record).expect("MetaRecord ist serialisierbar");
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

async fn get_h(
    State(api): State<MetaApi>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<KeyQuery>,
) -> Response {
    let Some(key) = MetaKey::encode(&q.bucket, &q.path) else {
        return err400("bucket und path duerfen kein NUL-Byte enthalten");
    };
    let (_gid, raft) = match api.local_group(&key).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    // Linearisierbarkeit: ReadIndex bestaetigt die Fuehrung per Quorum-Rundflug
    // am Leader (Spec §2: Point-Reads nur ueber den Leader, kein stale-Read-
    // Fallback). Kostenpunkt pro GET: ein Majoritaets-Roundtrip — dafuer gilt
    // garantiert: was vor diesem GET committet wurde, ist im Lesestand.
    match raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
        Ok(_) => {
            let read = raft
                .with_state_machine(move |sm| Box::pin(async move { sm.get(&key) }))
                .await;
            match read {
                Ok(Ok(Some(v))) => value_response(&q.bucket, &q.path, v),
                Ok(Ok(None)) => err404(),
                Ok(Err(e)) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("state-machine: {e}"),
                )
                    .into_response(),
                Err(fatal) => err503(format!("read: {fatal}")),
            }
        }
        Err(e) => match e.forward_to_leader() {
            Some(fwd) => {
                api.forward(
                    &headers,
                    &raft,
                    fwd,
                    reqwest::Method::GET,
                    "/v1/meta/get",
                    uri.query(),
                    Vec::new(),
                    /*retry_note=*/ false,
                )
                .await
            }
            None => err503(format!("linearisierbare lesung: {e}")),
        },
    }
}

async fn delete_h(
    State(api): State<MetaApi>,
    headers: HeaderMap,
    uri: Uri,
    Query(q): Query<KeyQuery>,
) -> Response {
    let Some(key) = MetaKey::encode(&q.bucket, &q.path) else {
        return err400("bucket und path duerfen kein NUL-Byte enthalten");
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

// ---------------------------------------------------------------------------
// Kern: lokale Ausführung, Forward, all-applied-Ack
// ---------------------------------------------------------------------------

impl MetaApi {
    /// Shard fuer den Key bestimmen und lokal laufende Gruppe holen;
    /// beides als 503 beantwortbar (Map ohne Match / Node repliziert nicht).
    async fn local_group(&self, key: &[u8]) -> Result<(GroupId, Arc<MetaRaft>), Response> {
        let gid = self
            .service
            .route(key)
            .ok_or_else(|| err503("kein shard fuer key (shard map ohne match)"))?;
        let raft = self
            .service
            .group(gid)
            .await
            .ok_or_else(|| err503("meta-shard wird nicht lokal repliziert"))?;
        Ok((gid, raft))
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
        let (gid, raft) = match self.local_group(key).await {
            Ok(v) => v,
            Err(r) => return r,
        };
        match raft.client_write(cmd).await {
            Ok(resp) => {
                let target = resp.log_id.index();
                if !self.wait_all_applied(gid, target).await {
                    return err503(format!("all-applied ack timeout: {RETRY_NOTE}"));
                }
                if is_delete {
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
                }
            }
            Err(e) => match e.forward_to_leader() {
                Some(fwd) => {
                    self.forward(
                        headers, &raft, fwd, method, path, query, body, /*retry_note=*/ true,
                    )
                    .await
                }
                // Jeder fehlgeschlagene Schreib-Versuch KANN committet sein
                // (z. B. Leader-Wechsel nach Log-Append) — Note nur fuer
                // Writes, nie fuer Reads.
                None => err503(format!("write: {e}; {RETRY_NOTE}")),
            },
        }
    }

    /// Nach ForwardToLeader: genau ein Weiterleitungsversuch an den Leader.
    /// Traegt der eingehende Request bereits den Hop-Header, ist Schluss (503).
    /// `retry_note` nur fuer Writes: deren fehlgeschlagener Forward kann einen
    /// am Leader ausgefuehrten Eintrag verdeckt haben — ein GET sagt niemals
    /// „write may be committed".
    async fn forward(
        &self,
        headers: &HeaderMap,
        raft: &MetaRaft,
        fwd: &ForwardToLeader<MetaTypeConfig>,
        method: reqwest::Method,
        path: &'static str,
        query: Option<&str>,
        body: Vec<u8>,
        retry_note: bool,
    ) -> Response {
        match hop_action(headers.contains_key(META_HOP_HEADER)) {
            HopAction::TooManyHops => {
                return err503("hop limit reached: request was already forwarded")
            }
            HopAction::ForwardOnce => {}
        }
        let Some(addr) = self.leader_addr(raft, fwd).await else {
            return err503("leader address unknown");
        };
        let mut url = format!("http://{addr}{path}");
        if let Some(q) = query {
            url.push('?');
            url.push_str(q);
        }
        let mut req = self
            .forward_client
            .request(method, url)
            .header(META_HOP_HEADER, "1");
        if !body.is_empty() {
            req = req.body(body);
        }
        match req.send().await {
            Ok(res) => relay(res).await,
            // Timeout/Connection-Refused: der Leader ist moeglicherweise tot —
            // fuer den Client nicht von einem spaeteren 503 zu unterscheiden.
            // Die Idempotenzzusage gilt nur fuer Writes (retry_note).
            Err(e) if retry_note => err503(format!("forward to leader failed: {e}; {RETRY_NOTE}")),
            Err(e) => err503(format!("forward to leader failed: {e}")),
        }
    }

    /// Fuehrende Node-Adresse: ID aus dem ForwardToLeader-Fehler (Fallback:
    /// lokale Metrik), Adresse aus der config-committeten Membership
    /// (`member_addr` = Watcher-Sicht von `ConfigRole::nodes()`); der
    /// NodeInfo-Hinweis im Fehler nur als Rueckfall.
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

    /// Ack-Pfad: alle Replikate der Gruppe müssen applied >= target melden.
    async fn wait_all_applied(&self, gid: GroupId, target: u64) -> bool {
        let Some(shard) = self.service.shard(gid) else {
            return false;
        };
        // Unbekannte Mitgliederadresse -> leerer String -> Request scheitert
        // -> Timeout (bewusst konservativ: ohne Beweis kein 200).
        let addrs: Vec<String> = shard
            .replicas
            .iter()
            .map(|r| self.service.member_addr(*r).unwrap_or_default())
            .collect();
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

/// Hop-Regel (pur, testbar): ForwardToLeader auf einem ERSTEN Request ->
/// einmal weiterleiten; auf einem bereits weitergeleiteten Request -> 503.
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

/// Pollt die Applied-Indizes ALLER Replikate (Route `/raft/{group}/applied`,
/// G1-authentifiziert) bis jeder `applied >= target` meldet. Pro Runde werden
/// alle offenen Replikate PARALLEL abgefragt (`join_all`), damit ein langsamer
/// oder toter Peer die Runde nicht um ein Vielfaches seiner Einzeltimeout
/// aufblaeht; die Gesamtfrist bleibt harte Obergrenze. `false` bei
/// Fristablauf oder dauerhaft unerreichbarem Replikat — Aufrufer antwortet
/// dann 503 mit `RETRY_NOTE`. Kein Commit-/Match-Index: nur der fsyncierte
/// SM-Zeiger zaehlt (dokumentiert in raftbase `handle_applied`).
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
        // Nie ueber die Gesamtfrist hinaus schlafen.
        let rest = deadline.saturating_duration_since(Instant::now());
        tokio::time::sleep(std::cmp::min(POLL_INTERVAL, rest)).await;
    }
    false
}

/// Einzel-Abfrage eines Replikats: meldet es schon `applied >= target`?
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

/// Antwort koerperlos weiterreichen: Status + Content-Type + der
/// Metadaten-Header (`x-nodar-meta-version`); der Leader hat die endgueltige
/// Antwort inklusive Ack-Logik schon erzeugt.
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
                format!("gespeicherter record unlesbar: {e}"),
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
// Unit-Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_key_encode_und_nul_ablehnung() {
        assert_eq!(MetaKey::encode("b", "p"), Some(b"b\0p".to_vec()));
        assert_eq!(MetaKey::encode("", ""), Some(vec![0u8]));
        // Gross-/Kleinschreibung und Pfad-Slashen bleiben byte-getreu.
        assert_eq!(
            MetaKey::encode("Bucket", "a//b.txt"),
            Some(b"Bucket\0a//b.txt".to_vec())
        );
        // Prafix-Eindeutigkeit: "b" ++ "p" != "bp" ++ "" ... die NUL-Trennung
        // macht (b, p) von (bp, "") unterscheidbar.
        assert_ne!(MetaKey::encode("b", "p"), MetaKey::encode("bp", ""));
        // NUL in irgendeinem Teil -> None (API-Antwort: 400).
        assert_eq!(MetaKey::encode("b\0", "p"), None);
        assert_eq!(MetaKey::encode("b", "p\0q"), None);
        assert_eq!(MetaKey::encode("\0", ""), None);
    }

    #[test]
    fn hop_regel_nur_ein_forward() {
        assert_eq!(hop_action(false), HopAction::ForwardOnce);
        assert_eq!(hop_action(true), HopAction::TooManyHops);
        // Header-Name konsistent kleingeschrieben (HTTP/2-Kanonik).
        assert_eq!(META_HOP_HEADER, META_HOP_HEADER.to_lowercase());
    }

    #[tokio::test]
    async fn wait_all_applied_true_wenn_alle_melden() {
        // Stub-Server: applied = 5.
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
            "beide Replikate melden >= target"
        );
    }

    #[tokio::test]
    async fn wait_all_applied_dead_replica_gibt_false_nach_frist() {
        // Toter Port: binden, Adresse merken, Listener fallen lassen.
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
        assert!(!ok, "unerreichbares Replikat kann nie applied beweisen");
        assert!(
            elapsed >= Duration::from_millis(1800),
            "Frist muss ausgereizt werden, war {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(4),
            "ohne Ueberraeume {elapsed:?}"
        );
    }

    /// Deterministischer Nachweis, dass der Ack ALLE Replikate befragt und
    /// nicht nur das erste (z. B. den Leader): die erste Adresse meldet live
    /// >= target, die zweite ist tot — ein Leader-only-Poll wuerde hier TRUE
    /// liefern, korrekt ist FALSE nach Frist.
    #[tokio::test]
    async fn wait_all_applied_uebergeht_kein_replikat() {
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
            "ein fehlendes Replikat zaehlt nie als all-applied"
        );
        assert!(start.elapsed() >= Duration::from_millis(1800));
    }

    #[tokio::test]
    async fn wait_all_applied_ohne_replikate_ist_false() {
        let client = reqwest::Client::new();
        assert!(
            !wait_all_applied(&client, "meta-1", &[], 1, Duration::from_millis(50)).await,
            "keine Beweiser -> kein Ack"
        );
    }
}
