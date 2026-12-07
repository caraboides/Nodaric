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
//!    Frist pro Phase je 2 s — client_write (Commit-Abwarten) und
//!    Applied-Poll — zusammen schlechtestenfalls ≈ 4 s; danach 503 mit
//!    Idempotenz-Hinweis — der Eintrag kann
//!    bereits committet sein, ein Retry mit gleichem Key/Wert ist sicher.
//!    Vertrag dazu: `version` ist der Raft-Log-Index und aendert sich bei
//!    jedem identischen Retry — Objekt-Identitaet prueft der Client ueber
//!    etag, nicht ueber version. Der 204 einer DELETE traegt den Loesch-Index
//!    im Header `x-nodar-meta-version` (204 bleibt koerperlos).
//! 5. List (Task 10): `GET /v1/meta/list?bucket=&prefix=&start_after=&
//!    delimiter=&max_keys=` — kodierter Scan-Bereich ist `bucket ++ [0] ++
//!    prefix`; der Node-Handler findet ALLE Shards, deren Range den praefix-
//!    Bereich [P, upper(P)) schneidet, liest jeden per leader-lokalem Raw-Scan
//!    ueber die G1-Route `GET /raft/{group}/list` (MetaService-Router, im Node
//!    neben `raft_router` gemountet) und fuehrt K-way-Merge + Delimiter-
//!    Collaps + page-Schnitt NACH dem Merge (siehe `merge_list`). Kein Hop-
//!    Forward noetig: jeder Node bedient die Liste selbst, indem er die
//!    Shard-Leader direkt anspricht.
//! 6. Linearisierbarkeit der list-Lesungen: die Leader-Route laeuft
//!    `ensure_linearizable(ReadIndex)` vor dem SM-Les (wie GET aus T9); die
//!    Aufruferin (der Node-Handler) fragt nur an einem als Leader erkannten
//!    Handle — Follower antworten auf der Route mit 503, kein Retry.
//!    Querschnitt-Grenze dokumentiert: die Einzellesungen sind linearisiert,
//!    der MERGE ueber mehrere Shards ist KEIN globales Snapshot-lesen —
//!    parallel laufende Schreibungen koennen binnen einer Seite sichtbar
//!    werden oder fehlen (S3 bietet dieselbe Atome-Grenze pro Key).
//! 7. Fencing (Task 14, Spec §5B): Split-versoergelte Requests tragen ihre
//!    Vermutung als Header — `X-Nodar-Meta-Group` (Gruppe, an die der Anrufer
//!    routete) und optional `X-Nodar-Meta-Epoch` (Epoch dieser Gruppe im
//!    Anrufer-Map). Die Handlers pruefen sie gegen die lokal committete Map
//!    (`check_ownership`): nennt die frische Map ein anderes Kind oder weicht
//!    die Epoch, antwortet der Node `570` JSON `{ "shard": <GroupId>,
//!    "epoch": <u64> }` — die oeffentliche Flaeche UND node-to-node. Der
//!    interne Forward-Pfad frisst die 570 nicht: der aufrufende Node refetcht
//!    genau einmal (sein Watcher ist bis <= 2 s alt — zumeist bloss
//!    umroute) und wiederholt genau einmal; zweite 570 -> 503 mit
//!    Idempotenz-Hinweis (nie ein dritter Blindflug). Ohne Pin-/Epoch-Header
//!    self-healt jeder Node bereits, weil `route(key)` ueber die frische Map
//!    geht — die 570 traegt die Korrektur zu Anrufern, die eine Gruppe
//!    pinnen (interner Forward, spaeter S3-Map-Cache). Residuen: die
//!    Mutter-Gruppe laesst nach dem Split Rechts-Key-Zeilen in ihrer redb
//!    (Superset, kein Drop-Mechanismus im SM); die list-Pfade filtern je
//!    Shard auf dessen Map-Range, Point-Reads routen per frischer Map —
//!    Residuen sind nach aussen unsichtbar und Muell fuer T15-GC.
//! 8. Keyspace-Sperre (Plan 5 Task 3, schliesst den Plan-3-S2-Fund): die
//!    oeffentliche API und das Objekt-Register teilen sich den Keyspace —
//!    Register-Zeilen sind `bucket\0path` wie Meta-Zeilen (identische
//!    Kodierung) und liegen in derselben Meta-SM. Die Sperre laeuft VALUE-
//!    Ebene: eine Zeile, deren Wert strict als `ObjectRegister` parst
//!    (`object::parse_register` — derselbe Codec wie im Datenpfad),
//!    gehoert dem Datenpfad, nicht dieser API. PUT/DELETE auf eine solche
//!    Zeile -> 400 `register_keyspace`; GET darauf -> 404 (fuer die Meta-
//!    API nicht existierend — kein Leak, fail-closed); LIST laesst sie
//!    weg. KEINE Key-Migration: Alt-Zeilen sind Register-foermig bereits
//!    und damit sofort gefenced. Der Datenpfad (S3 put/get/delete ->
//!    commit_register/client_write) umgeht diese Handler komplett.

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

/// Fencing-Pin (Task 14): die Gruppe, an die der Anrufer laut SEINER Map
/// routet (u64-Dezimal). Intern setzt der Forward-Pfad ihn immer; externe
/// Clients (S3-Ebene mit Map-Cache) setzen ihn, wenn sie eine Vermutung
/// haben. Weicht die lokal committete Map ab -> 570 (siehe Modul-Doku 7).
pub const META_GROUP_HEADER: &str = "x-nodar-meta-group";

/// Fencing-Epoch (Task 14, optional): die Epoch, die der Anrufer fuer die
/// gepinnte Gruppe kennt. Abweichung gegen die lokale Map -> 570 (Spec §5
/// "oder stimmt die epoch nicht").
pub const META_EPOCH_HEADER: &str = "x-nodar-meta-epoch";

/// Status des Fencing-Redirects (Spec §5B `570 NotShardOwner`).
pub const FENCED_STATUS: u16 = 570;

/// Text des 503 nach erschöpftem 570-Refetch (Kontrakt: genau ein Versuch).
const FENCE_EXHAUSTED: &str = "fencing: 570 twice — shard map still stale after refetch";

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

/// S3-Grenze des Listens: `max_keys` wird auf [1, 1000] geklemmt (leeres/
/// ungueltiges Argument -> Standard 1000; ein 0 zaehlt als 1, nie als „alles").
const LIST_DEFAULT_MAX_KEYS: usize = 1000;
const LIST_MAX_KEYS_CAP: usize = 1000;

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
        .route("/list", get_method(list_h))
        .route("/stats", get_method(stats_h))
        .with_state(MetaApi {
            service: meta,
            forward_client: client,
        })
}

/// Router-Fabrik fuer die G1-geschuetzten internen Routes auf der Gruppe:
/// `/raft/{group}/list` (Task 10), `split-key` (Task 16, Median fuer den
/// Auto-Split-Planner) plus die Split-Verben aus Task 13
/// (`quiesce`, `snapshot`, `add-learner`, `remove-learner`, `split-start`,
/// `split-drop`, `split-reset`, `owns`). Sie leben im Meta-Crate (nicht in raftbases generischem
/// `raft_router`), weil nur hier der typisierte `MetaStateMachine`-Zugriff
/// noetig ist; der Node mountet sie neben `raft_router` auf demselben
/// RPC-Listener. G1-Pflicht wie dort: ohne korrekten `X-Nodar-Raft`-Header
/// antwortet der Router 401, bevor ein Handle angefasst wird
/// (RaftHttpState::verify_secret). Der Snapshot-POST (Install) ist bereits
/// in raftbases `raft_router` — der Split-Driver nutzt ihn unveraendert.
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

/// State der kartenmassgeblichen Verwaltungs-Routes (split-drop, split-reset,
/// owns): neben dem Gruppen-Handle (MetaService) die lokale Config-Rolle. Der
/// Map-Guard liest die COMMITTETE Config-State-Machine (Apply-Lag
/// Millisekunden), NICHT die <= 2 s alte Watcher-Kopie des MetaService —
/// nur das macht "map-aktive Gruppen sind unverletzlich" fuer jeden
/// Anrufzeitpunkt wahr (T14-Review C1: ein zweiter Prepare innerhalb des
/// Watcher-Fensters sah sonst die rechte Gruppe als "nicht in der Map" und
/// purged lebende Daten).
#[derive(Clone)]
struct AdminState {
    meta: Arc<MetaService>,
    config: Arc<ConfigRole>,
}

/// G1-Pflicht fuer alle internen Meta-Routes ausserhalb des raft_router —
/// identische Regel wie dort: der Header wird vor jedem Handle-Kontakt
/// konstant verglichen; 401 erreicht nie einen Raft-Handle.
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
    // Fence (Plan 5 Task 3): die oeffentliche API schreibt nie eine Zeile,
    // die als ObjectRegister parst. Ueber die MetaRecord-Serialisierung
    // aktuell unerreichbar (Schluesselset {etag, size, meta_json} —
    // `manifest_hash`/`mtime_ms` fehlen immer): die Pruefung ist der
    // Vertrag, nicht Deko — aendert sich die Record-Form einmal, faengt
    // sie die Kollision an der Grenze, ehe sie committet.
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
    // Task 4 (Plan 3): reserviertes `!`-Praefix (Upload-Sessions) ist fuer die
    // oeffentliche API gesperrt — 400 an der Grenze, vor Kodierung/Routing.
    if is_reserved_prefix(&path) {
        return err400("Gesperrtes Präfix: path darf nicht mit ! beginnen");
    }
    let Some(key) = MetaKey::encode(&bucket, &path) else {
        return err400("bucket und path duerfen kein NUL-Byte enthalten");
    };
    // 570-Verbraucherschleife wie beim Write (Modul-Doku 7): genau ein
    // Refetch/Retry; die zweite 570 -> 503. Reads fuehren nie etwas aus —
    // ein Retry ist immer sicher.
    let mut refetched = false;
    loop {
        let gid = match api.fence(&headers, &key) {
            Fence::Reply(r) => return r,
            Fence::Serve(g) => g,
        };
        let Some(handle) = api.service.pinned_handle(gid).await else {
            return err503("meta-shard wird nicht lokal repliziert");
        };
        // Linearisierbarkeit: ReadIndex bestaetigt die Fuehrung per Quorum-Rundflug
        // am Leader (Spec §2: Point-Reads nur ueber den Leader, kein stale-Read-
        // Fallback). Kostenpunkt pro GET: ein Majoritaets-Roundtrip — dafuer gilt
        // garantiert: was vor diesem GET committet (und geacked) wurde, ist im
        // Lesestand. Task 13 (Quiesce): barrier = relaxter ReadIndex — der
        // Quorum-Rundflug laeuft wie bisher, aber gewartet wird nur der
        // Amts-Noop, nicht jeder committede Nachgate-Eintrag; deren Schreibung
        // ist nie geacked und muss nicht sichtbar sein. Die Lesung selbst geht
        // am SM-Klon DIREKT (der `with_state_machine`-Graben haengt hinter dem
        // parkenden Apply-Batch), und der direkte redb-Stand traegt genau den
        // fsyncierten applied-Punkt — identisch zum Graben-Les.
        match handle.raft.ensure_linearizable(relaxed_read_index()).await {
            Ok(_) => {
                let read = handle.sm.get(&key);
                return match read {
                    // Fence (Plan 5 Task 3): eine Zeile, die als
                    // ObjectRegister parst, gehoert dem Datenpfad — 404
                    // statt der Zeile: fuer die Meta-API existiert sie
                    // nicht (fail-closed; nicht unterscheidbar von einer
                    // fehlenden Meta-Zeile, kein Leak der Zeile).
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
                        return err503("meta-shard wird nicht lokal repliziert");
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
                None => return err503(format!("linearisierbare lesung: {e}")),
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

/// `GET /v1/meta/stats[?group=<u64>]` (Task 12): Zaehler je LOKAL replizierter
/// Gruppe aus der SM (Marker-Zeile von Platte) plus `is_leader` nach lokaler
/// Raft-Metrik. Kein Konsens, kein Forward — jeder Replikant antwortet; der
/// Config-Poller filtert die Leader-Eintraege selbst heraus. Unbekannte/
/// numerisch defekte Filter: 400 auf Muell, leere Liste auf unbekannte ID
/// (die Route ist eine Leseoberflaeche, keine Autoritaet). group-Parameter
/// streng dekodiert (Regel 5 wie beim List).
async fn stats_h(State(api): State<MetaApi>, uri: Uri) -> Response {
    let filter = match strict_query_string(uri.query(), "group") {
        Ok(None) => None,
        Ok(Some(s)) => match s.parse::<u64>() {
            Ok(n) => Some(GroupId(n)),
            Err(_) => return err400("group muss eine u64-Zahl sein"),
        },
        Err(()) => return err400("group muss gueltiges UTF-8 sein"),
    };
    let stats = api.service.stats(filter).await;
    (StatusCode::OK, axum::Json(StatsResp { stats })).into_response()
}

// ---------------------------------------------------------------------------
// List (Task 10): Parameter, Merge, oeffentliche und Leader-Route
// ---------------------------------------------------------------------------

/// Axum-seitige Form nur fuer die wohlgeformten Rest-Parameter (delimiter/
/// max_keys — numerisch bzw. gegen feste Werte validiert, verlustbehaftetes
/// Decoding kann hier keinen Silent-Miss erzeugen). Alle STRING-Parameter des
/// Suchraums (bucket/prefix/start_after) liest `list_h` streng ueber
/// `strict_query_string` aus dem rohen Query-String.
#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default)]
    delimiter: String,
    #[serde(default)]
    max_keys: Option<usize>,
}

/// Strenge String-Lesung aus dem rohen Query-String (Regel 5, generalisiert):
/// PERCENT-dekodiert und auf gueltiges UTF-8 gepueft — axums `Query<String>`
/// dekodiert verlustBEHAFTET (defekte Bytes -> U+FFFD, statt 400), und ein
/// verfaelschter bucket/praefix waere ein Silent-Miss: die Seite kaeme leer
/// mit truncated=false zurueck. Erste Parameter-Stelle zaehlt. Form-Regel wie
/// ueblich: rohes `'+'` = Leerzeichen, kodiertes `%2B` = Plus; NUL (`%00`)
/// dekodiert sauber und faellt danach an der T9-NUL-Grenze (400).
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

/// GET/DELETE-Pflichtparameter streng (T10-Muster aus `list_h`, Regel 5):
/// bucket und path aus dem rohen Query-String — defekte Prozent-Bytes
/// (z. B. bucket=%ff) sind 400 statt U+FFFD, fehlende Pflicht-Parameter
/// ebenfalls 400. PUT ist ueber den JSON-Body schon immer streng.
fn strict_key_params(raw_query: Option<&str>) -> Result<(String, String), &'static str> {
    let bucket = match strict_query_string(raw_query, "bucket") {
        Ok(Some(s)) => s,
        Ok(None) => return Err("bucket ist Pflicht-Parameter"),
        Err(()) => return Err("bucket muss gueltiges UTF-8 sein"),
    };
    let path = match strict_query_string(raw_query, "path") {
        Ok(Some(s)) => s,
        Ok(None) => return Err("path ist Pflicht-Parameter"),
        Err(()) => return Err("path muss gueltiges UTF-8 sein"),
    };
    Ok((bucket, path))
}

/// Reserviertes Präfix sperren (Plan 3 Task 4; Session-Registry Task 12):
/// interne Meta-SM-Zeilen unter `!uploads/` darf die oeffentliche API weder
/// listen noch adressieren — ein fuehrendes `!` in prefix (list) bzw. path
/// (get) -> 400 an der Grenze, ehe ein Key kodiert, geroutet oder ein Scan
/// gestartet wird. bucket bleibt frei: kodierte Register-Keys tragen ein NUL
/// direkt hinter dem bucket und koennen so nie eine `!uploads/`-Zeile
/// erreichen (NUL-Separation, T9-Regel).
fn is_reserved_prefix(s: &str) -> bool {
    s.starts_with('!')
}

/// Value-Level-Fence (Plan 5 Task 3, schliesst den Plan-3-S2-Fund): die
/// oeffentliche Meta-API und das Objekt-Register teilen sich den Keyspace —
/// Register-Zeilen sind `bucket\0path` wie Meta-Zeilen (identische
/// Kodierung: `object::object_key` = `MetaKey::encode`). Die Grenze laeuft
/// ueber den Wert, nicht ueber den Key: eine Zeile, deren Wert strict als
/// `ObjectRegister` parst, gehoert dem Datenpfad — die oeffentliche API
/// schreibt sie nicht, liest sie nicht, loescht sie nicht, listet sie
/// nicht. Geparst wird mit demselben strengen Codec wie im Datenpfad
/// (`object::parse_register`, T7-Strenge: Anhang/Abbruch -> Err) — nie
/// eine zweite Format-Implementierung. Eine MetaRecord-Serialisierung
/// parst NIEMALS als Register (festes Schluesselset {etag, size,
/// meta_json}; `manifest_hash`/`mtime_ms` fehlen immer) — legitime Meta-
/// Nutzung auf `bucket\0path` bleibt unbetroffen (die Sperre ist wert-
/// basierend, nicht key-basiert). Alt-Zeilen sind Register-foermig
/// bereits und sofort gefenced — keine Key-Migration noetig.
fn register_shaped(value: &[u8]) -> bool {
    parse_register(value).is_ok()
}

/// 400-Koerper der Keyspace-Sperre: maschinenlesbarer Code (Muster: der
/// 570-Koerper) — die Zeile gehoert dem Datenpfad, nicht der oeffentlichen
/// Meta-API.
fn err_register_keyspace() -> Response {
    (
        StatusCode::BAD_REQUEST,
        axum::Json(json!({ "error": "register_keyspace" })),
    )
        .into_response()
}

/// Validierte List-Parameter in kodierter Form (rohe Bytestrings).
#[derive(Debug, PartialEq, Eq)]
struct ListParams {
    prefix: Vec<u8>,
    start_after: Option<Vec<u8>>,
    delimiter: Option<u8>,
    max_keys: usize,
}

/// Grenzregeln des Listens (pur, testbar): NUL in bucket/pfad-artigen Teilen
/// -> 400 (T9-Regel, hier auf prefix/start_after erweitert); delimiter nur
/// `'/'` oder leer (S3-Halbwaisen wie `?` abseits hier bewusst 400 — Doku im
/// Task-Report); max_keys auf [1, 1000] geklemmt; Cursor und Praefix werden
/// mit `bucket ++ [0]` kodiert (kein Cross-Bucket-Leak, path-Form nach aussen).
/// bucket/prefix/start_after kommen vorgelaagert aus der strengen
/// Roheits-Dekodierung (`strict_query_string`), defekte UTF-8-Bytes sind dort
/// bereits 400.
fn validate_list(
    q: &ListQuery,
    bucket: &str,
    prefix: &str,
    start_after: Option<&str>,
) -> Result<ListParams, &'static str> {
    if bucket.contains('\0') || prefix.contains('\0') {
        return Err("bucket und prefix duerfen kein NUL-Byte enthalten");
    }
    if start_after.is_some_and(|s| s.contains('\0')) {
        return Err("start_after darf kein NUL-Byte enthalten");
    }
    let delimiter = match q.delimiter.as_str() {
        "" => None,
        "/" => Some(b'/'),
        _ => return Err("delimiter unterstuetzt nur '/' oder leer"),
    };
    let encoded = MetaKey::encode(bucket, prefix).ok_or("bucket/prefix fehlerhaft")?;
    let start_after = match start_after {
        None => None,
        Some(s) => Some(MetaKey::encode(bucket, s).ok_or("start_after fehlerhaft")?),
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

/// Exklusive Obergrenze des Praefix-Fensters: kleinster Bytestring > allen
/// mit `p` beginnenden Schluesseln (letztes Byte < 0xFF erhoehen, hintere
/// 0xFF-Ketten abschneiden); None = bis Keyspace-Ende. fuer alle von der API
/// kodierten Praefixe existiert sie, da gueltiges UTF-8 kein 0-xFF-Byte
/// enthaelt (shortcut: direkt in die SM geschriebene 0xFF-Praefix-Keykoerper
/// fallen auf unendliche Obergrenze — Listing bleibt korrekt, nur weiter).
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

/// Common-Prefix eines rohen Schluessels unter `prefix`: erste Delimiter-
/// Stellung NACH dem Praefix-Anfang -> `key[..=pos]` (komplett inkl.
/// trailing delimiter); None = Inhalts-Eintrag (S3-Regel).
fn common_prefix(key: &[u8], prefix: &[u8], delimiter: Option<u8>) -> Option<Vec<u8>> {
    let d = delimiter?;
    let rest = key.get(prefix.len()..)?;
    let i = rest.iter().position(|b| *b == d)?;
    Some(key[..prefix.len() + i + 1].to_vec())
}

/// Ein logischer Merge-Eintrag auf Rohbyte-Ebene (vor API-Kodierung).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawLogical {
    Content(ListEntry),
    CommonPrefix(Vec<u8>),
}

/// Ergebnis eines `merge_list`/`merged_prefix_scan`-Laufs.
#[derive(Debug, PartialEq, Eq)]
pub struct MergeOutcome {
    /// Seite: Contents UND Common-Prefixe in Sortierreihenfolge.
    pub entries: Vec<RawLogical>,
    /// Genau dann, wenn das Limit erreicht wurde UND ein Peek echten Rest
    /// zeigt (Regel d).
    pub truncated: bool,
    /// Cursor der naechsten Seite = der ZULETZT GELESENE rohe Schluessel
    /// (nie der emittierte cp); nur bei truncated.
    pub next_raw: Option<Vec<u8>>,
}

/// Lese-Zustand eines Shard-Scans waehrend des Merges.
#[derive(Default)]
struct ShardState {
    pending: VecDeque<ListEntry>,
    /// Exclusiver Roh-Key-Cursor dieses Shards (zuletzt GEHOLTER Schluessel).
    after: Option<Vec<u8>>,
    exhausted: bool,
}

/// Holt Nachschub, bis der Shard einen Pufferkopf hat oder sein Range
/// leer gemeldet ist (Fetch < Batch). Fehler aus dem Fetch (Transport,
/// Leader-503) werden durchgereicht — der Aufrufer bricht die Seite ab.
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

/// K-way-Merge der Shard-Scans zu einer S3-artigen Seite (reines Aggregat,
/// ueber den `fetch`-Closure synthetisch testbar — e2e beweist den HTTP-Pfad):
///
/// - Rohe Treffer werden global sortiert konsumiert; `max_keys` zaehlt
///   Contents- UND Common-Prefix-Einträge GEMEINSAM.
/// - Eine Gruppe (gleicher Common-Prefix) wird NIE mitten entzweigeschnitten:
///   erreichte der Rohscan eines Shards sein Batch-Limit innerhalb der Gruppe,
///   wird nachgeholt (fetch-ahead), bis jedes Shard seinen Kopf ausserhalb der
///   Gruppe hat oder erschöpft ist; erst dann erscheint der cp-Eintrag.
/// - `next_raw` (Cursor der naechsten Seite) = der ZULETZT GELESENE rohe
///   Schluessel — nie der emittierte cp: ein Cursor `dir/` wuerde die
///   Gruppe beim Nachblättern erneut listen (`dir/x` > `dir/`).
/// - `truncated` genau dann, wenn das Limit erreicht wurde UND ein Peek
///   echten Rest zeigt; `next_raw` nur dann Some.
///
/// Oeffentlich seit Task 11: die S3-Backend-Seite (ListObjectsV2) baut auf
/// derselben Merge-Engine auf (via `merged_prefix_scan`).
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
        // Kleinster Kopf ueber alle Shard-Puffer — vor jedememit ist jeder
        // nicht-erschöpfte Shard gefuellt, also kein global naechster Schluessel
        // unsichtbar (kein Ueberspringen an Shard-Grenzen).
        let mut best: Option<usize> = None;
        for i in 0..shard_count {
            if let Some(h) = shards[i].pending.front() {
                // shortcut: strikt-es '<' — duplizierte Keys ueber Shards
                // hinweg (Split-Residual, T14-Fencing macht es unmoeglich)
                // emittieren zweimal; gleichrangige Koepfe bleiben stabil am
                // kleineren Index.
                let kleiner = match best {
                    None => true,
                    Some(b) => h.key < shards[b].pending.front().unwrap().key,
                };
                if kleiner {
                    best = Some(i);
                }
            }
        }
        let Some(si) = best else {
            drained = true;
            break; // alle Shards erschöpft und leer
        };
        let head = shards[si].pending.pop_front().unwrap();
        match common_prefix(&head.key, prefix, delimiter) {
            None => {
                last = Some(max_key(last, head.key.clone()));
                out.push(RawLogical::Content(head));
            }
            Some(cp) => {
                // Gruppenverschluss: alle Treffer mit diesem Praefix ueber
                // alle Shards hinweg konsumieren (inkl. Nachholen ueber das
                // Batch-Limit) und erst dann den cp-Eintrag setzen.
                let mut consumed = vec![head];
                for (i, st) in shards.iter_mut().enumerate() {
                    loop {
                        while st.pending.front().is_some_and(|h| h.key.starts_with(&cp)) {
                            consumed.push(st.pending.pop_front().unwrap());
                        }
                        if st.pending.is_empty() && !st.exhausted {
                            ensure_head(st, i, &mut fetch, &start, batch).await?;
                            if st.pending.is_empty() {
                                break; // erschöpft: hier nichts Weiteres in der Gruppe
                            }
                            continue;
                        }
                        break; // Kopf steht ausserhalb der Gruppe (sortiert: endgueltig)
                    }
                }
                for e in consumed {
                    last = Some(max_key(last, e.key));
                }
                out.push(RawLogical::CommonPrefix(cp));
            }
        }
    }
    // truncated nur bei echtem Rest (Regel d): Nach dem Limit-Abbruch einen
    // Peek-Rundlauf fahren — Kopf vorhanden = mehr Daten hinter dem Cursor.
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

/// Cross-Shard-Prefix-Scan mit k-way-Merge (T10-List-Engine — geteilt mit
/// der S3-Backend-Seite, Task 11): alle Shards, deren Range
/// `[prefix, upper)` schneidet, werden je ueber ihre Leader-Route
/// (`/raft/{group}/list`, G1) gelesen und zu einer Seite gemergt
/// (`merge_list`). Fehler (kein Shard, kein Leader, unerreichbar) als
/// String — der Aufrufer mappt auf seinen Fehlercode (Meta-API: 503;
/// S3-Backend: S3Error).
pub async fn merged_prefix_scan(
    service: &MetaService,
    prefix: &[u8],
    upper: Option<&[u8]>,
    delimiter: Option<u8>,
    start_after: Option<&[u8]>,
    max_keys: usize,
) -> Result<MergeOutcome, String> {
    let shards = service.shards_intersecting(prefix, upper);
    if shards.is_empty() {
        return Err("kein shard ueberschneidet den praefix-bereich (map luckenhaft?)".into());
    }
    // Leader je Shard: aus lokalem Handle (current_leader) + committeter
    // Membership-Adresse — dieselbe Quelle wie T9-Forwards. Fehlende
    // Lokalitaet/Fuehrung/Adresse -> Err (kein Beweis, keine halbe Liste).
    // Task 14: die Range des Map-Eintrags wird mitgenommen — der Fetch filtert
    // die Treffer auf [start, end) des Shards. Die Mutter-Gruppe laesst nach
    // einem Split Rechts-Key-Zeilen als RESIDUEN in ihrer redb (SM hat keinen
    // Drop-Mechanismus); ohne diesen Filter erschiene solch ein Key zweimal
    // (links gefiltert aus, rechts korrekt) bzw. als Schatten — mit Filter ist
    // die Union ueber die Map-Kinder exakt einmal.
    let mut leaders: Vec<(String, String, Vec<u8>, Vec<u8>)> = Vec::with_capacity(shards.len());
    for s in shards {
        let gid = s.id;
        let raft = match service.group(gid).await {
            Some(r) => r,
            None => return Err(format!("meta-shard {gid:?} wird nicht lokal repliziert")),
        };
        let lid = match raft.current_leader().await {
            Some(l) => l,
            None => return Err(format!("meta-shard {gid:?}: kein leader bekannt")),
        };
        match service.member_addr(lid) {
            Some(a) if !a.is_empty() => leaders.push((meta_group_key(gid), a, s.start, s.end)),
            _ => return Err(format!("leader-adresse unbekannt fuer shard {gid:?}")),
        }
    }
    let client = service.raft_client().clone();
    let shard_count = leaders.len();
    let prefix_param = String::from_utf8(prefix.to_vec()).expect("kodierter praefix ist UTF-8");
    let mut fetch = move |i: usize,
                          start: Option<Vec<u8>>,
                          lim: usize|
          -> BoxFuture<'static, Result<Vec<ListEntry>, String>> {
        let (gkey, addr, sstart, send) = leaders[i].clone();
        let client = client.clone();
        let mut params: Vec<(String, String)> = vec![
            ("prefix".into(), prefix_param.clone()),
            ("limit".into(), lim.to_string()),
        ];
        let start_str = match start.map(String::from_utf8) {
            None => None,
            Some(Err(_)) => {
                return Box::pin(
                    async move { Err("shard-cursor ist kein gueltiges UTF-8".to_string()) },
                )
            }
            Some(Ok(s)) => Some(s),
        };
        if let Some(s) = &start_str {
            params.push(("start_after".into(), s.clone()));
        }
        Box::pin(async move {
            let url = format!("http://{addr}/raft/{gkey}/list");
            match client.get(url).query(&params).send().await {
                Ok(res) if res.status().is_success() => res
                    .json::<LeaderListResp>()
                    .await
                    .map(|r| {
                        // Range-Fence (Task 14): Treffer ausserhalb der
                        // Map-Range dieses Shards sind Residuen (z. B.
                        // Rechts-Key-Zeilen der Mutter nach Split) und werden
                        // hier verworfen — der Nachbar-Shard liefert sie
                        // korrekt. Nach dem Filter bleibt der Rest sortiert
                        // und luckenlos: Residuen liegen geschlossen jenseits
                        // der Grenze, die Exhaustions-Heuristik (Seite <
                        // Batch) bleibt korrekt.
                        r.entries
                            .into_iter()
                            .filter(|h| {
                                let k = h.key.as_bytes();
                                k >= sstart.as_slice() && (send.is_empty() || k < send.as_slice())
                            })
                            .map(|h| ListEntry {
                                key: h.key.into_bytes(),
                                version: h.version,
                                value: h.value.into_bytes(),
                            })
                            .collect()
                    })
                    .map_err(|e| format!("body der leader-liste {gkey}: {e}")),
                Ok(res) => Err(format!(
                    "leader-liste {gkey}@{addr}: HTTP {}",
                    res.status().as_u16()
                )),
                Err(e) => Err(format!("leader-liste {gkey}@{addr}: {e}")),
            }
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

/// Rohtreffer der Leader-Route (JSON-Drahtform; Keys/Werte sind per
/// Put-Contract gueltiges UTF-8 — defekte Zeilen scheitern am Server, nicht
/// verlustig am Client).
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

/// `GET /v1/meta/list` — siehe Modul-Kopf Punkte 5/6. Kein Hop-Forward:
/// jeder Node liest die Shard-Leader direkt (G1-Route) und merged hier.
async fn list_h(State(api): State<MetaApi>, uri: Uri, Query(q): Query<ListQuery>) -> Response {
    // Regel 5 an der ganzen String-Grenze: bucket/prefix/start_after streng
    // dekodiert — defekte UTF-8-Bytes (z. B. prefix=a%ff) duerfen keinen
    // Silent-Miss (leere Seite, truncated=false) aus U+FFFD-Ersatz erzeugen.
    let raw = uri.query();
    let bucket = match strict_query_string(raw, "bucket") {
        Ok(Some(s)) => s,
        Ok(None) => return err400("bucket ist Pflicht-Parameter"),
        Err(()) => return err400("bucket muss gueltiges UTF-8 sein"),
    };
    let prefix = match strict_query_string(raw, "prefix") {
        Ok(s) => s.unwrap_or_default(),
        Err(()) => return err400("prefix muss gueltiges UTF-8 sein"),
    };
    // Task 4 (Plan 3): reserviertes `!`-Praefix (Upload-Sessions) ist fuer die
    // oeffentliche API gesperrt — 400 an der Grenze, vor Scan/Routing.
    if is_reserved_prefix(&prefix) {
        return err400("Gesperrtes Präfix: prefix darf nicht mit ! beginnen");
    }
    let start_after = match strict_query_string(raw, "start_after") {
        Ok(s) => s,
        Err(()) => return err400("start_after muss gueltiges UTF-8 sein"),
    };
    let p = match validate_list(&q, &bucket, &prefix, start_after.as_deref()) {
        Ok(v) => v,
        Err(e) => return err400(e),
    };
    let upper = prefix_upper(&p.prefix);
    // Task 11: der Scan+Merge selbst ist die geteilte Engine
    // `merged_prefix_scan` (dieselbe nutzt die S3-Backend-Seite fuer
    // ListObjectsV2) — list_h bleibt die Param-Validierung + das
    // API-Sicht-Mapping der Roh-Treffer.
    let outcome = match merged_prefix_scan(
        &api.service,
        &p.prefix,
        upper.as_deref(),
        p.delimiter,
        p.start_after.as_deref(),
        p.max_keys,
    )
    .await
    {
        Ok(o) => o,
        Err(e) => return err503(e),
    };
    // Roh -> API-Sicht: `bucket ++ [0]` absneiden, Record fuer etag/size lesen.
    let strip = bucket.len() + 1;
    let mut entries: Vec<serde_json::Value> = Vec::with_capacity(outcome.entries.len());
    for e in outcome.entries {
        match e {
            RawLogical::Content(l) => {
                // Fence (Plan 5 Task 3): Register-foermige Zeilen listet die
                // oeffentliche API nicht — ihr Wert liesse sich als
                // MetaRecord lesen nur wegen der Feldueberschneidung
                // etag/size; die strenge parse_register-Pruefung ist die
                // Grenze. Der Filter laesst Cursor (next_raw = letzter
                // gescannter Rohkey) und die truncated-Regel unangetastet.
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
                            format!("gespeicherter record {path} unlesbar: {e}"),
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

/// Rohe Schluesselbyte -> im API sichtbarer Pfad (ohne `bucket ++ [0]`).
fn key_path(raw: &[u8], strip: usize) -> Result<String, String> {
    let inner = raw
        .get(strip..)
        .ok_or_else(|| format!("key kuerzer als bucket-kodierung: {raw:?}"))?;
    String::from_utf8(inner.to_vec()).map_err(|e| format!("key ist kein gueltiges UTF-8: {e}"))
}

#[derive(Debug, Deserialize)]
struct LeaderListQuery {
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    start_after: Option<String>,
    limit: usize,
}

/// `GET /raft/{group}/list` — roher Praefix-Scan des Leaders dieser Gruppe
/// (leader-lokale SM-Lesung, `ensure_linearizable(ReadIndex)` wie beim GET;
/// linearisierbar geerbt, weil der Aufrufer den Handle nur an einem als
/// Leader erkannten Node ansetzt — Follower hier sind ein Routing-Fehler und
/// antworten 503). Parameter: percent-kodierte UTF-8-Strings; `limit` in
/// [1, 1000] (Batch des API-Merges, nie groesser als max_keys). shortcut:
/// die Route dekodiert den Cursor ueber axums verlustbehaftete Query-Schicht
/// (defekte Bytes aus G1-Hand werden zu U+FFFD statt 400) — die oeffentliche
/// Seite haelt die strenge Regel, der interne Aufrufer sendet nur selbst
/// erzeugte Cursor.
async fn leader_list_h(
    State(meta): State<Arc<MetaService>>,
    headers: HeaderMap,
    Path(group_key): Path<String>,
    Query(q): Query<LeaderListQuery>,
) -> Response {
    // G1 zuerst (Muster aus raftbase::dispatch): 401 erreicht nie den Handler.
    if g1_denied(&meta, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let gid = match parse_meta_group_key(&group_key) {
        Some(g) => g,
        None => {
            return (
                StatusCode::NOT_FOUND,
                format!("unbekannte Raft-Gruppe: {group_key}"),
            )
                .into_response()
        }
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
        )
            .into_response();
    };
    if q.limit == 0 || q.limit > LIST_MAX_KEYS_CAP {
        return err400("limit zwischen 1 und 1000");
    }
    if let Err(e) = handle.raft.ensure_linearizable(relaxed_read_index()).await {
        return err503(format!("linearisierbare leader-lesung fehlgeschlagen: {e}"));
    }
    let prefix = q.prefix.into_bytes();
    let after = q.start_after.map(String::into_bytes);
    let limit = q.limit;
    // Task 13: Lesung am SM-Klon DIREKT statt ueber `with_state_machine` —
    // der Graben-Kanal haengt beim Quiesce hinter dem geparkten Apply-Batch
    // fest; die Direktlesung sieht denselben fsyncierten Stand (acked =>
    // angewandt, ehe irgend ein Request geantwortet wird — all-applied-Ack
    // aus T9), und `relaxed_read_index` bestaetigt die Fuehrung ohne auf
    // Nachgate-Eintraege zu warten (die nie geacked sind und deshalb nicht
    // sichtbar sein muessen).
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
                            format!(" gespeicherter key ist kein UTF-8: {e}"),
                        )
                            .into_response()
                    }
                };
                let value = match String::from_utf8(h.value) {
                    Ok(v) => v,
                    Err(e) => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!(" gespeicherter wert ist kein UTF-8: {e}"),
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

/// Gruppen-Key `meta-<u64>` (Format: `meta_group_key`) zurueck zum GroupId.
fn parse_meta_group_key(key: &str) -> Option<GroupId> {
    key.strip_prefix("meta-")
        .and_then(|n| n.parse::<u64>().ok())
        .map(GroupId)
}

/// GET `/raft/{group}/split-key` (Task 16): Median-Split-Key des Shards fuer
/// den Planner und das Debug-CLI (`nodaric meta split-key`). G1 wie die
/// ubrigen internen Gruppen-Routes; Fuehrungszeugnis wie `leader_list_h`
/// (ein Nicht-Leader antwortet 503 — der Median soll aus der Leader-Sicht
/// kommen, der kuerzeste Weg zu einem frischen Scan). Der Scan laeuft gegen
/// die COMMITTETE Shard-Range des Watchers: Residuen frueherer Splits
/// (Zeilen >= alter split_key in der Mutter) bleiben ausser Betracht.
/// Antworten: 200 `{split_key_b64}`; 409 = degeneriert (unter zwei
/// verschiedenen Schluesseln in der Range — ein Split waere ein Kind mit
/// null Zeilen, und die Range nennt die Gruppe nicht mehr). 409 statt 400,
/// weil die Anforderung wohlgeformt ist und der GRUPPEN-ZUSTAND den Split
/// verbietet; der Planner behandelt beides als "kein Beschluss fuer diesen
/// Takt". Der Scan liest den fsyncierten SM-Stand direkt (T13-Lesemuster)
/// und waere auch an einer gequiescten Gruppe moeglich — der Planner-Flug
/// fragt aber VOR jedem Quiesce an, die Route bleibt davon unberuehrt.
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
        )
            .into_response();
    };
    if let Err(e) = handle.raft.ensure_linearizable(relaxed_read_index()).await {
        return err503(format!("linearisierbare leader-lesung fehlgeschlagen: {e}"));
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
        // Gruppe ohne Map-Eintrag (Genesis vor Commit, manuelle CLI-Diagnose):
        // volle Gruppe als Range — compute_plan prueft die echte Grenze.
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
            axum::Json(json!({"error": "unter zwei verschiedene schluessel in der shard-range — ein split waere ein leeres kind"})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("state-machine: {e}"),
        )
            .into_response(),
    }
}

/// ReadIndex mit relaxter applied-Barriere (Task 13): der Quorum-Rundflug
/// bestaetigt die Fuehrung wie ueblich; gewartet wird auf den Amts-Noop
/// statt auf jeden committeden Eintrag. Begruendung: eine Schreibung, die
/// das Quiesce-Gate nie passiert, wird nie geacked — linearisierbare Reads
/// muessen sie nicht sehen, wohl aber alle acked (die vor ihrem Ack auf
/// ALLEN Replikaten angewandt waren, all-applied-Ack aus T9). Ohne relaxed
/// wuerde jede Nachgate-Schreibung im Log die Reads bis zum Release blockieren.
fn relaxed_read_index() -> LinearizerOption {
    LinearizerOption::from(ReadPolicy::ReadIndex).with_relaxed(true)
}

/// Fence-Lesung (Plan 5 Task 3): die aktuelle Zeile unter `key` aus dem
/// SM-Klon des Handles, linearisierbar (relaxed ReadIndex wie der GET-Pfad
/// — ein Quiesce-Gate darf die Sperre nicht lahmlegen). `Err` = die Lesung
/// lief lokal nicht (Follower/SM-Fehler): der Aufrufer ueberlaesst die
/// Pruefung dem ausfuehrenden Leader — der Write wird dorthin forwardt oder
/// scheitert, ein erfolgreicher Write setzt einen Leader voraus, der nach
/// prueft (siehe Aufrufer-Kommentar in `local_write`).
async fn fence_read(handle: &GroupHandle, key: &[u8]) -> Result<Option<MetaValue>, ()> {
    handle
        .raft
        .ensure_linearizable(relaxed_read_index())
        .await
        .map_err(|_| ())?;
    handle.sm.get(key).map_err(|_| ())
}

// ---------------------------------------------------------------------------
// Task 13 (Split Teil A): G1-Verben auf der Gruppe — Quiesce, Snapshot-Fetch,
// Learner-Rudiment, rechte Genesis-Instanz. Nur fuer den SplitDriver des
// Config-Leaders bestimmt; dasselbe Secret wie der raft_router (G1).
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct QuiesceReq {
    gated: bool,
    /// Optionale, ausdrueckliche Gate-Frist in ms (Task 14 Backstop-Test);
    /// ohne Feld gilt die Standard-TTL (sm.rs `GATE_TTL`). Klemme [1, 3600000].
    #[serde(default)]
    ttl_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct LearnerReq {
    /// NodeId in kanonischer Hex-Form.
    node: nodaric_raftbase::NodeId,
    /// RPC-Adresse fuer die Mitgliedschaft (Addr nur bei add noetig).
    #[serde(default)]
    addr: String,
}

#[derive(Debug, Deserialize)]
struct ChangeVotersReq {
    /// Die volle neue Voter-Menge (Hex-NodeIds).
    voters: Vec<nodaric_raftbase::NodeId>,
}

/// POST `/raft/{group}/quiesce {gated}`: Gate der lokalen SM schliessen
/// (antwortet mit dem Watermark = local committed BEIM Schliessen) oder
/// oeffnen. Read- und Stats-Pfade bleiben bedienbar (sm.rs-Gate-Doku).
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
        )
            .into_response();
    };
    if !req.gated {
        handle.sm.gate().resume();
        return (StatusCode::OK, axum::Json(json!({ "gated": false }))).into_response();
    }
    // Watermark lesen, DANN gate setzen: Eintraege, die zwischen Lesung und
    // Gate-Setzung committen, ruecken den Watermark nicht nach unten — der
    // Batch, der den Watermark enthaelt, laeuft sicher durch (Start <=
    // Watermark), also gilt am Ende immer applied >= watermark.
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

/// GET `/raft/{group}/snapshot`: frischen Snapshot der lokalen Gruppe als
/// T5-Envelope (vote + meta + base64-Daten). Gebaut am SM-Klon — der
/// Apply-Worker kann geparkt sein (Quiesce-Fenster), der
/// `with_state_machine`-/GetSnapshot-Kanal wuerde hinter ihm haengen.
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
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

/// POST `/raft/{group}/add-learner {node, addr}`: Node als Learner der
/// Gruppe aufnehmen (openraft `add_learner`, nicht-blockierend — der
/// Driver laeuft mit Request-Frist). Ein Fuehrungs-/Timeout-Fehler kommt
/// als 503 zurueck; der Driver bricht damit den Prepare ab.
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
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

/// POST `/raft/{group}/remove-learner {node}`: Learner-Eintrag zurueckziehen
/// (Abort-Raeumen). Guard: nur ein Knoten, der kein Voter ist, wird entfernt —
/// ein Entfernen eines (Wieder-)Tropfs auf einen Voter waere eine
/// Mitgliedschaftsbeschaeligung, also antwortet die Route 200 noop.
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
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

/// POST `/raft/{group}/change-voters {voters:[hex-node-id]}`: die volle
/// Voter-Menge setzen (Member-Replace, Task 15). Am GLEICHEN Knoten wie
/// `add/remove-learner` (Gruppen-Leader, G1). `retain=false`: der nicht mehr
/// genannte (tote) Knoten faellt ganz aus der Mitgliedschaft, wird nicht als
/// Learner zurueckbehalten. openraft committet den Membership-Eintrag gegen die
/// Live-Mehrheit — der ENTFERNTE Knoten muss dafuer nicht erreichbar sein
/// (replace.rs Doku, Quelle 0.10.2 `change_membership`).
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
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
    /// Ziel-Voter in kanonischer Hex-Form.
    node: nodaric_raftbase::NodeId,
}

/// POST `/raft/{group}/transfer-leader {node}` (Task 18): dem laufenden
/// Leader die Fuhrung entziehen und dem Ziel-Voter uebertragen — die
/// duenne Admin-Seam fuer die Crash-Matrix (`Raft::trigger()
/// .transfer_leader`, openraft 0.10.2). Ruft ein Follow an, scheitert der
/// Trigger (kein Leader-Core) und die Route antwortet 503; der Aufrufer
/// waehlt wie bei allen Leader-Routes den Fuehrenden (Hop-Regel-Muster).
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    let Some(handle) = meta.handle(gid).await else {
        return (
            StatusCode::NOT_FOUND,
            format!("meta-gruppe {gid:?} nicht lokal repliziert"),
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

/// POST `/raft/{group}/split-start`: Instanz der (rechten) Gruppe lokal
/// hochziehen OHNE `initialize` — die Genesis kommt aus dem
/// Snapshot-Install (seine Metazeile traegt Mitgliedschaft und
/// applied-Punkt). Idempotent.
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    match meta.start_group_local(gid).await {
        Ok(started) => (StatusCode::OK, axum::Json(json!({ "started": started }))).into_response(),
        Err(e) => err503(format!("split-start {gid:?}: {e}")),
    }
}

/// POST `/raft/{group}/split-drop`: lokale Instanz der Gruppe beenden
/// (Abort-Raeumen). Log/Zeilen bleiben in der `meta.redb` — GC ist Task 15.
/// `split-drop` traegt denselben Guard wie `split-reset`: eine Gruppe, die die
/// committete Config-Map nennt, wird nicht beendet (409) — sonst konnte ein
/// Rollback mit veralteter Sicht eine lebende Shard-Gruppe aus dem Dienst
/// nehmen (Verueglichkeits-Klasse zu C1).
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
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
            axum::Json(json!({ "error": format!("gruppe {gid:?} ist in der committeten map — drop verboten") })),
        )
            .into_response();
    }
    let stopped = admin.meta.stop_group(gid).await;
    (StatusCode::OK, axum::Json(json!({ "stopped": stopped }))).into_response()
}

/// POST `/raft/{group}/split-reset` (Task 14): Instanz beenden UND redb-Spuren
/// der Gruppe loeschen (Log, Log-Zustand, SM-Zeilen, Marker) — fuer den
/// Rollback-Trichter des Splitdrivers und als Vorlauf jedes Genesis-Ships,
/// damit der Install wieder eine PRISTINE-Gruppe trifft. Warum noetig
/// (openraft-0.10.2, following_handler::install_full_snapshot): ein Snapshot
/// mit `last_log_id <= local_committed` wird STILL verworfen, und LogId
/// vergleicht ZUERST den Fuehrer-Term — die rechte Genesis-Gruppe hat nach
/// der ersten Impfung selbst gewaehlt (Term 2), die Mutter-Snapshot traegt
/// Term 1: der zweite Install waere als "schon abgedeckt" ignoriert und die
/// Gruppe mit altem applied-Zeiger zurueckgelassen.
/// Guard gegen die COMMITTETE Config-Map (`ConfigRole::local_shard_map`,
/// Apply-Lag Millisekunden): Gruppen, die sie nennt, sind unverletzlich
/// (409 — nie map-aktive Daten loeschen; die Treiber-Seite bricht bei 409
/// HART ab, split.rs Ship-Vorlauf). Fehlende Instanz wird trotzdem gepurged
/// (der Plattenrest ist genau die Vergiftungsquelle — auf leerer DB ist der
/// Purge ein No-op).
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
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
            axum::Json(json!({ "error": format!("gruppe {gid:?} ist in der committeten map — reset verboten") })),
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

/// GET `/raft/{group}/owns?key_b64=` (Task 14): Map-Zeugnis ohne Konsens,
/// aus BEIDEN Karten: `in_range`/`owner`/`epoch` stammen aus der
/// watcher-synced ROUTING-Sicht des MetaService — genau die, nach der die
/// Handlers entscheiden (der Split-Treiber wartet auf ihr Umblättern, bevor
/// er unquiesct: split.rs Schritt 5); `authoritative_owner`/
/// `authoritative_epoch` aus der COMMITTETEN Config-State-Machine
/// (Apply-Lag ms) — die verbindliche Karte. Die beiden differieren maximal
/// um den Watcher-Takt (2 s); Diagnoese und Treiber lesen, was sie brauchen.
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
            format!("unbekannte Raft-Gruppe: {group_key}"),
        )
            .into_response();
    };
    use base64::Engine as _;
    let Ok(key) = base64::prelude::BASE64_STANDARD.decode(&q.key_b64) else {
        return err400("key_b64 ist kein gueltiges base64");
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
// Kern: lokale Ausführung, Forward, all-applied-Ack
// ---------------------------------------------------------------------------

impl MetaApi {
    /// Fencing-Einlass (Task 14): Zielgruppe des Requests bestimmen und die
    /// Pin-Vermutung des Anrufers gegen die lokal committete Map pruefen.
    /// `Fence::Reply` = fertig (570/503 — der Anrufer ist nachweislich
    /// veraltet bzw. die Map loechrig); `Fence::Serve(gid)` = ausfuehren:
    /// ohne Pin ueber die eigene Map geroutet (self-heal), mit bekanntem Pin
    /// nach Pin (gleiche Gruppe, sonst waere es Redirect), mit unbekanntem
    /// Pin nach Pin — hier ist die Anrufer-Map mutmasslich FRISCHER als die
    /// meine (rechte Genesis vor Map-Commit); der Write-Pad holt sich die
    /// Gruppe nur mit Genesis-Vormerkung (`pinned_group`).
    fn fence(&self, headers: &HeaderMap, key: &[u8]) -> Fence {
        let pin = header_u64(headers, META_GROUP_HEADER).map(GroupId);
        let epoch = header_u64(headers, META_EPOCH_HEADER);
        let owner = self.service.shard_for(key);
        let pin_entry = pin.and_then(|p| self.service.shard(p));
        match check_ownership(pin, epoch, pin_entry.as_ref(), owner.as_ref()) {
            Ownership::Serve => match pin.or_else(|| owner.as_ref().map(|o| o.id)) {
                Some(gid) => Fence::Serve(gid),
                None => Fence::Reply(err503("kein shard fuer key (shard map ohne match)")),
            },
            Ownership::Redirect { shard, epoch } => Fence::Reply(fence570(shard, epoch)),
            Ownership::NoShard => {
                Fence::Reply(err503("fencing: key ohne shard in der lokalen map"))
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
        // 570-Verbraucherschleife (Modul-Doku 7): genau EIN Refetch — der
        // Watcher ist <= 2 s alt, meist genuegt bloesses Umleiten ueber die
        // nun frische Map. Zweite 570 -> 503 mit Idempotenz-Hinweis.
        let mut refetched = false;
        loop {
            let gid = match self.fence(headers, key) {
                Fence::Reply(r) => return r,
                Fence::Serve(g) => g,
            };
            // Zielgruppe lokal holen (Task 14): map-bekannte Gruppen wie
            // bisher; ein Unbekanntes Pin-Ziel nur mit Genesis-Vormerkung des
            // Treibers (`pinned_group`/`pinned_handle`) — nie ein Blindflug
            // in fremde Logpraefixe.
            let handle = match self.service.pinned_handle(gid).await {
                Some(h) => h,
                None => return err503("meta-shard wird nicht lokal repliziert"),
            };
            // Fence (Plan 5 Task 3): eine Ziel-Zeile, die als ObjectRegister
            // parst, gehoert dem Datenpfad — Ueberschreiben (Put) und
            // Loeschen (Delete) sind 400 `register_keyspace` an der Grenze,
            // VOR dem Commit. Laeuft die Lesung lokal nicht (Follow: der
            // Write wird zum Leader forwardt, dessen Handler dieselbe
            // Fence erneut laeuft; uebrige Fehler: der Write scheiterte
            // genauso), wird die Pruefung uebersprungen — kein stiller
            // Umweg: ein erfolgreicher Write setzt einen gesunden
            // ausfuehrenden Leader voraus, und der prueft nach.
            match fence_read(&handle, key).await {
                Ok(Some(v)) if register_shaped(&v.value) => return err_register_keyspace(),
                _ => {}
            }
            // Ack-Frist auf dem client_write selbst (Task 13): ein geparktes
            // Quiesce-Gate laesst den Apply nie durchlaufen — ohne diese Frist
            // wuerde der Handler unbegrenzt haengen, statt fristgerecht 503 mit
            // Idempotenz-Hinweis zu antworten (der Eintrag kann committet sein;
            // identische Semantik zum Fehlerzweig unten).
            match tokio::time::timeout(ACK_TIMEOUT, handle.raft.client_write(cmd.clone())).await {
                Err(_elapsed) => return err503(format!("write ack timeout: {RETRY_NOTE}")),
                Ok(Ok(resp)) => {
                    let target = resp.log_id.index();
                    if !self.wait_all_applied(gid, &handle.raft, target).await {
                        return err503(format!("all-applied ack timeout: {RETRY_NOTE}"));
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
                    // Jeder fehlgeschlagene Schreib-Versuch KANN committet sein
                    // (z. B. Leader-Wechsel nach Log-Append) — Note nur fuer
                    // Writes, nie fuer Reads.
                    None => return err503(format!("write: {e}; {RETRY_NOTE}")),
                },
            }
        }
    }

    /// Nach ForwardToLeader: genau ein Weiterleitungsversuch an den Leader.
    /// Traegt der eingehende Request bereits den Hop-Header, ist Schluss (503).
    /// `retry_note` nur fuer Writes: deren fehlgeschlagener Forward kann einen
    /// am Leader ausgefuehrten Eintrag verdeckt haben — ein GET sagt niemals
    /// „write may be committed". Task 14: der Forward pinnt seine Gruppe
    /// (`X-Nodar-Meta-Group`) — sieht das Ziel laut seiner (frischeren) Map ein
    /// anderes Kind, kommt 570 zurueck, die der Aufrufer als `Redirect570`
    /// verbraucht (Refetch genau einmal); die 570 wird nie nach aussen relae.
    #[allow(clippy::too_many_arguments)] // pin + hop + relay-Semantik verlangen die volle Request-Form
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
            // 570 nicht-relay-Klausel: der pinntreibende Aufrufer entscheidet
            // ueber Refetch/503, der Koenper geht nie durch.
            Ok(res) if res.status().as_u16() == FENCED_STATUS => ForwardOutcome::Redirect570,
            Ok(res) => ForwardOutcome::Done(relay(res).await),
            // Timeout/Connection-Refused: der Leader ist moeglicherweise tot —
            // fuer den Client nicht von einem spaeteren 503 zu unterscheiden.
            // Die Idempotenzzusage gilt nur fuer Writes (retry_note).
            Err(e) if retry_note => ForwardOutcome::Done(err503(format!(
                "forward to leader failed: {e}; {RETRY_NOTE}"
            ))),
            Err(e) => ForwardOutcome::Done(err503(format!("forward to leader failed: {e}"))),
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
    /// Normale Quelle: die committete Map. Fehlender Map-Eintrag (Task 14:
    /// gepinnte Genesis-Gruppe auf einem Knoten mit noch alter Map) -> die
    /// committete Mitgliedschaft der RAFT-Gruppe selbst ist massgebend — ihre
    /// Nodes traegen dieselben Adressen (split.rs Metazeile).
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
        // Unbekannte Mitgliederadresse -> leerer String -> Request scheitert
        // -> Timeout (bewusst konservativ: ohne Beweis kein 200).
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

// ---------------------------------------------------------------------------
// Task 14 (Fencing, Spec §5B): 570 not_shard_owner — Entscheidung, Koerper
// und Refetch-Regel. Der Forward-Pfad ist interner Verbraucher; auf der
// oeffentlichen Flaeche antwortet derselbe 570-Koerper an pinnende Clients.
// ---------------------------------------------------------------------------

/// Ergebnis des Ownership-Checks gegen die lokal committete Map.
#[derive(Debug, PartialEq, Eq)]
pub enum Ownership {
    /// Diese Map nennt die gepinnte Gruppe (und, wenn gegeben, die bekannte
    /// Epoch stimmt) — lokal bedienen bzw. self-heal-routen.
    Serve,
    /// Der Key gehoert laut frischer Map zu einem ANDEREN Kind: 570 mit
    /// Ziel-Shard und dessen Epoch (Client refetcht die Map, retryt einmal).
    Redirect { shard: GroupId, epoch: u64 },
    /// Map-Loch: kein Shard beansprucht den Key (nach Pin-Request) — 503.
    NoShard,
}

/// Zeugnis der lokal committeten Map fuer einen gepinnten Request (pur,
/// unit-testbar). `pin_entry` = `map.shard(pinned)`, `owner` =
/// `map.shard_for(key)`; `pinned`/`epoch_known` = die Vermutung des Anrufers.
/// Regeln (Spec §5B):
///
/// * Pin unbekannt (`pin_entry = None`) -> Serve: MEINE Map kann aermer sein
///   als die des Anrufers (rechte Genesis vor Map-Commit, eigener Watcher-Lag)
///   — ein Knoten, der die gepinnte Gruppe nicht kennt, darf dem Anrufer die
///   Inhaberschaft nicht aberkennen; er bedient nach Pin (Schreibpfad nur mit
///   Genesis-Vormerkung, service.rs `pinned_group`).
/// * Pin bekannt, Owner != Pin -> Redirect — die Range der gepinnten Gruppe
///   hat den Schluessel verlassen: Anrufer veraltet, Ziel = Owner mit DESSEN
///   epoch.
/// * Pin bekannt, Owner == Pin, abweichende bekannte Epoch -> Redirect auf
///   dieselbe Gruppe (Spec: "oder stimmt die epoch nicht").
/// * Pin bekannt, kein Owner ueberhaupt -> NoShard (Map-Loch) — 503.
/// * Ohne Pin: epoch-only gegen den Owner pruefen; ohne beide Header nichts
///   zu pruefen — der Handler routet ueber `owner` und self-healt damit
///   bereits gegen die frische Map.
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

/// 570-Antwortkoerper (Kontrakt beider Flaechen): `{ "shard": <u64>, "epoch": <u64> }`.
fn fence570(shard: GroupId, epoch: u64) -> Response {
    let status = StatusCode::from_u16(FENCED_STATUS).expect("570 ist gueltiger Status");
    (
        status,
        axum::Json(json!({ "shard": shard.0, "epoch": epoch })),
    )
        .into_response()
}

/// u64-Header lesen (Pin-Formate sind dezimal); muellhafter Wert -> None.
fn header_u64(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

/// Zielentscheidung des Fencing-Einlasses: ausfuehren auf `gid` (eigene Map
/// oder bekanntes/unbekanntes Pin-Ziel) oder fertig geantwortet (570/503).
enum Fence {
    Serve(GroupId),
    Reply(Response),
}

/// Outcome eines Forwards: fertige Antwort ODER verbrauchbare 570 (der
/// Aufrufer refetcht genau einmal und wiederholt; nie als 570 nach aussen
/// relae — das ist nur Einlass-Check, wenn der Client selbst pinnt).
enum ForwardOutcome {
    Done(Response),
    Redirect570,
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

    // --- Task-10-Helfer: synthetische Shard-Scans (SM-Semantik nachgebaut) ---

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

    /// Baut `MetaStateMachine::list` nach: Praefix-Fenster, exklusiver
    /// (geklemmter) Cursor, Limit am Scan — sortierte Set-Vorgabe.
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
    // Typ-Komplexitaet (clippy) aus der Signatur herausgeloesst.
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

    /// (a)+(b): Collapse unter Praefix, dedupliziert, sortiert; Contents und
    /// cp-Eintraege zusammen in einsgezaehlter Reihenfolge; Contents behalten
    /// Version/Wert.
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
            "cp zweimal dir/x,y -> genau ein dir/; Reihenfolge gemerged"
        );
        assert!(!o.truncated, "alles gelesen, kein Rest");
        assert_eq!(o.next_raw, None, "kein Cursor ohne Truncation");
        let top = match o.entries.last().unwrap() {
            RawLogical::Content(l) => l.clone(),
            other => panic!("inhalt erwartet, {other:?}"),
        };
        assert_eq!(
            (top.key.as_slice(), top.version, top.value.as_slice()),
            (&b"b\x00top"[..], 4, &b"{}"[..]),
            "Contents-Eintrag traegt Version + Wert"
        );
    }

    /// (c) Crux: Seitenschnitt FAELLT IN die "a/"-Gruppe — Seite 1 endet mit
    /// fertigem cp "a/", Cursor = letzter GEOEFFNETER Rohkey (a/4), Seite 2
    /// laeuft hinter der ganzen Gruppe weiter; kein Doppel, kein Fehlstueck.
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
        assert_eq!(
            logical(&p1),
            vec!["b\0a/"],
            "cp-Gruppe vollständig emittiert"
        );
        assert!(p1.truncated, "hinter a/4 wartet z");
        assert_eq!(
            p1.next_raw.as_deref(),
            Some(&b"b\x00a/4"[..]),
            "Cursor = letzter gescannter Rohkey, NIE der emittierte cp 'a/'"
        );
        assert!(
            calls.borrow().len() >= 3,
            "fetch-ahead ueber das Batch-Limit (1) beweisen: {calls:?}"
        );
        // Seite 2 ab Cursor: nur z, keine a/-Key mehr, kein zweites cp.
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

    /// (b): max_keys zaehlt Contents + Common-Prefixes GEMEINSAM; Seitenränder
    /// halten die Cursor-Invariante.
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
        assert_eq!(
            logical(&p1),
            vec!["b\0a/", "b\0b/"],
            "zwei cp = volle Seite"
        );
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

    /// (e): Zwei Shards, Gruppe "a/" spannt die Shard-Grenze — der globale
    /// Cursor ist der groesste konsumierte Rohkey; Seiten ueber die Grenze
    /// duplizieren/ueberspringen nichts.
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
        assert_eq!(
            logical(&p1),
            vec!["b\0a/"],
            "Gruppe ueber beide Shards geschlossen"
        );
        assert_eq!(
            p1.next_raw.as_deref(),
            Some(&b"b\x00a/2"[..]),
            "globaler Cursor = groesster konsumierter Rohkey (a/2 > a/1)"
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
            "Union exakt einmal, sortiert"
        );
    }

    /// (d)+(e-Roh): ohne Delimiter = rohe Sortierliste; Cursor-Schleife ueber
    /// alle Seiten ohne Doppel/Fehl; letzte Seite truncated=false, Cursor None.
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
            assert_eq!(
                p.truncated,
                p.next_raw.is_some(),
                "iff-Regel auf jedem Schritt"
            );
            all.extend(logical(&p));
            if !p.truncated {
                break;
            }
            cursor = p.next_raw;
        }
        assert_eq!(all, vec!["k1", "k2", "k3", "k4", "k5"]);
    }

    /// (d): volle Seitenzahl OHNE echten Rest -> kein truncated, kein Cursor
    /// (letzter Peek beweist die Erdopfung; kein Phantom-Cursor).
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

    /// (a-Rand): Delimiter erst NACH dem Praefix zaehlt — verschachtelte
    /// Gruppe unter prefix="dir/" bleibt eigenener cp.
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
    fn prefix_upper_und_gruppen_key_parse() {
        assert_eq!(prefix_upper(b"b\x00").as_deref(), Some(&b"b\x01"[..]));
        assert_eq!(prefix_upper(b"a\xff").as_deref(), Some(&b"b"[..]));
        assert_eq!(prefix_upper(&[0xff, 0xff]), None, "nur Keyspace-Ende");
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
    fn strict_grenzparameter_utf8_pflicht() {
        // Regel 5 an der ganzen String-Grenze: defekte Prozent-Bytes in
        // start_after, prefix UND bucket -> Err (Handler: 400), nicht U+FFFD.
        assert!(strict_query_string(Some("bucket=b&start_after=%ff"), "start_after").is_err());
        assert!(
            strict_query_string(Some("bucket=b&prefix=a%ff"), "prefix").is_err(),
            "prefix=%ff darf keinen Silent-Miss (leere Seite) liefern"
        );
        assert!(strict_query_string(Some("bucket=%ff&prefix=x"), "bucket").is_err());
        // GET/DELETE-Wrapper: bucket/path als Pflicht — defektes Prozent oder
        // Fehlen -> Err (Handler: 400), sonst (bucket, path).
        assert!(strict_key_params(Some("bucket=%ff&path=p")).is_err());
        assert!(strict_key_params(Some("bucket=b&path=%ff")).is_err());
        assert!(strict_key_params(Some("bucket=b")).is_err());
        assert_eq!(
            strict_key_params(Some("bucket=b&path=p")).unwrap(),
            ("b".to_string(), "p".to_string())
        );
        // Fehlender Parameter -> None (Handler: 400 bei bucket-Pflicht);
        // fehlender Query-String -> None.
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
        // Form-Regeln: rohes '+' = Leerzeichen, %2B = Plus, %00 = NUL (gueltig
        // dekodiert; die NUL-Verwerfung uebernimmt validate_list).
        assert_eq!(
            strict_query_string(Some("start_after=a+b%2Bc"), "start_after")
                .unwrap()
                .as_deref(),
            Some("a b+c"),
            "rohes '+' = Leerzeichen, %2B = echtes Plus (form-Kanonik)"
        );
        assert_eq!(
            strict_query_string(Some("start_after=a%2Bb"), "start_after")
                .unwrap()
                .as_deref(),
            Some("a+b"),
            "Key mit echtem Plus round-tript ueber %2B"
        );
        assert_eq!(
            strict_query_string(Some("start_after=x%00y"), "start_after")
                .unwrap()
                .as_deref(),
            Some("x\0y")
        );
        // Zwischen anderen Parametern wird der gesuchte getroffen.
        assert_eq!(
            strict_query_string(Some("delimiter=&start_after=k&limit=3"), "start_after")
                .unwrap()
                .as_deref(),
            Some("k")
        );
    }

    #[test]
    fn validate_list_grenzregeln() {
        // Kodierung: bucket ++ [0] ++ pfad; Cursor ebenfalls bucket-lokal.
        let ok = validate_list(&lq("/", Some(5)), "b", "dir/", Some("dir/y")).unwrap();
        assert_eq!(ok.prefix, b"b\x00dir/");
        assert_eq!(ok.start_after.as_deref(), Some(&b"b\x00dir/y"[..]));
        assert_eq!(ok.delimiter, Some(b'/'));
        assert_eq!(ok.max_keys, 5);
        // NUL ueberall 400 (T9-Regel, auf prefix/start_after erweitert).
        assert!(validate_list(&lq("", None), "b\0", "", None).is_err());
        assert!(validate_list(&lq("", None), "b", "p\0q", None).is_err());
        assert!(validate_list(&lq("", None), "b", "", Some("x\0")).is_err());
        // Delimiter: nur '/' oder leer.
        assert_eq!(
            validate_list(&lq("", None), "b", "", None)
                .unwrap()
                .delimiter,
            None
        );
        assert!(validate_list(&lq("?", None), "b", "", None).is_err());
        // max_keys: Default 1000, Klemme [1, 1000].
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

    // --- Task 14 (Fencing): Ownership, 570-Koerper, Pin-Parsing ---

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
        // Unpinned (normaler Client): nichts zu pruefen, Serve auf route().
        assert_eq!(
            check_ownership(None, None, None, Some(&left)),
            Ownership::Serve
        );
        // Pin passt (linker Key bei links): Serve.
        assert_eq!(
            check_ownership(Some(left.id), None, Some(&left), Some(&left)),
            Ownership::Serve
        );
        // Pin veraltet (rechter Key, Caller pinnt die Mutter): Redirect auf
        // das rechte Kind MIT DESSEN epoch — exakt der 570-Fall.
        assert_eq!(
            check_ownership(Some(left.id), None, Some(&left), Some(&right)),
            Ownership::Redirect {
                shard: right.id,
                epoch: 2
            }
        );
        // UNKNOWN PIN (frischer Anrufer, eigene Map noch aermer — rechte
        // Genesis vor Map-Commit): NIE ablehnen, nach Pin bedienen.
        assert_eq!(
            check_ownership(Some(right.id), None, None, Some(&left)),
            Ownership::Serve
        );
        // Gleiche Gruppe, fremde epoch (Spec §5 "oder stimmt die epoch
        // nicht"): Redirect — der Caller refetcht die Map.
        assert_eq!(
            check_ownership(Some(left.id), Some(1), Some(&left), Some(&left)),
            Ownership::Redirect {
                shard: left.id,
                epoch: 2
            }
        );
        // Epoch-only-Pin ohne Gruppe (reine Versionsvermutung): gegen den
        // Owner pruefen — abweichend -> Redirect, passend -> Serve.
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
        // Pin bekannt, aber kein Owner ueberhaupt: Map-Loch -> NoShard (503).
        assert_eq!(
            check_ownership(Some(left.id), None, Some(&left), None),
            Ownership::NoShard
        );
    }

    #[test]
    fn fenced_koerper_und_header_kanonik() {
        // Kontrakt (Interfaces-Zeile des Briefs): 570-Body { shard, epoch }.
        let right = wire(b"m", b"m", b"", 9);
        let resp = fence570(right.id, right.epoch);
        assert_eq!(resp.status().as_u16(), FENCED_STATUS, "570 not_shard_owner");
        // Header-Namen kleingeschrieben (HTTP/2-Kanonik, wie META_HOP_HEADER).
        assert_eq!(META_GROUP_HEADER, META_GROUP_HEADER.to_lowercase());
        assert_eq!(META_EPOCH_HEADER, META_EPOCH_HEADER.to_lowercase());
    }

    #[tokio::test]
    async fn fenced_koerper_json_form() {
        let gid = nodaric_raftbase::group_id_for_range(b"m");
        let resp = fence570(gid, 9);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["shard"], json!(gid.0), "shard als u64-Dezimal");
        assert_eq!(body["epoch"], json!(9));
    }

    #[test]
    fn header_u64_dezimal_und_muellstill() {
        let mut h = HeaderMap::new();
        h.insert(META_GROUP_HEADER, "42".parse().unwrap());
        assert_eq!(header_u64(&h, META_GROUP_HEADER), Some(42));
        assert_eq!(header_u64(&h, META_EPOCH_HEADER), None, "fehlend = None");
        h.insert(META_EPOCH_HEADER, "nicht".parse().unwrap());
        assert_eq!(header_u64(&h, META_EPOCH_HEADER), None, "muell = None");
        h.insert(META_EPOCH_HEADER, " 7 ".parse().unwrap());
        assert_eq!(
            header_u64(&h, META_EPOCH_HEADER),
            Some(7),
            "whitespace-tolerant"
        );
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

    /// Task 16: `GET /raft/{group}/split-key` am echten Knoten (leader_router
    /// hinter G1). Beweist: 401 ohne Secret, 409 bei degenerierter Gruppe
    /// (0/1 Schluessel), 200 mit Median bei ungerader UND gerader Anzahl
    /// (n=5 -> Index 2 = "c"; n=6 -> Index 3 = "d") — Antwort base64.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn split_key_route_g1_median_und_degeneriert() {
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

        // (1) G1: ohne Secret 401 — nie ein Handle-Kontakt.
        let res = reqwest::Client::new().get(&url).send().await.unwrap();
        assert_eq!(res.status(), 401, "G1-Pflicht");

        // (2) Degeneriert: leere Gruppe -> 409 (kein Split-Key moeglich).
        let res = client.get(&url).send().await.unwrap();
        assert_eq!(res.status(), 409, "leere Gruppe: {url}");
        // Ein Schluessel bleibt degeneriert (ein Kind waere leer).
        handle
            .raft
            .client_write(MetaCmd::Put {
                key: b"a".to_vec(),
                value: b"v".to_vec(),
            })
            .await
            .unwrap();
        let res = client.get(&url).send().await.unwrap();
        assert_eq!(res.status(), 409, "ein Schluessel: kein split");

        // (3) Ungerade: a..e -> n=5, Index 2 = "c".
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
        assert_eq!(got, b"c", "ungerader Median = mittlerer Schluessel");

        // (4) Gerade: + f -> n=6, Index 3 = "d".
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
        assert_eq!(got, b"d", "gerader Median = Index n/2");
        meta.shutdown().await;
    }

    /// Task 4 (Plan 3): die oeffentliche Meta-API sperrt das reservierte
    /// `!`-Praefix (Upload-Session-Zeilen unter `!uploads/`, Task 12) mit 400
    /// — list UND get, ehe ein Key kodiert, geroutet oder ein Scan gestartet
    /// wird. Control ohne `!` durchlaeuft die Sperre (leere Map -> 503).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reserved_prefix_blocked() {
        use crate::object::UPLOADS_PREFIX;

        // Die Regel (pur): nur ein fuehrendes '!' sperrt.
        assert!(is_reserved_prefix("!uploads/"));
        assert!(is_reserved_prefix("!"));
        assert!(!is_reserved_prefix("uploads/"));
        assert!(!is_reserved_prefix(""));
        assert!(
            !is_reserved_prefix("dir/!x"),
            "nur das Praefix zaehlt, nicht das Whole-Key"
        );
        assert!(
            UPLOADS_PREFIX.starts_with(b"!"),
            "reserviertes Praefix beginnt mit !"
        );

        // Am echten Router (leere Map, keine Gruppen): '!' -> 400 mit dem
        // Brief-Text; die Control-Anfrage ohne '!' erreicht die Sperre nicht.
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
            // Der Node haengt die Meta-API unter /v1/meta ein (http.rs) —
            // derselbe Mount im Test.
            axum::serve(listener, Router::new().nest("/v1/meta", router(meta)))
                .await
                .ok();
        });
        let client = reqwest::Client::new();
        let url = |path: &str, query: &str| format!("http://{srv}{path}?{query}");

        // GET: path mit '!' (roh UND percent-kodiert) -> 400.
        for p in ["!uploads/x", "%21uploads%2Fx"] {
            let res = client
                .get(url("/v1/meta/get", &format!("bucket=b&path={p}")))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 400, "get path={p}");
            let body = res.text().await.unwrap();
            assert!(body.contains("Gesperrtes Präfix"), "Body: {body}");
        }
        // LIST: prefix mit '!' -> 400.
        for p in ["!uploads/", "%21uploads%2F"] {
            let res = client
                .get(url("/v1/meta/list", &format!("bucket=b&prefix={p}")))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 400, "list prefix={p}");
            let body = res.text().await.unwrap();
            assert!(body.contains("Gesperrtes Präfix"), "Body: {body}");
        }
        // Control: ohne '!' wird die Sperre durchlaufen (leere Map -> 503,
        // nie 400) — die Sperre trifft nur das reservierte Praefix.
        let res = client
            .get(url("/v1/meta/get", "bucket=b&path=uploads/x"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 503, "Control GET ohne !: keine Sperre");
        let res = client
            .get(url("/v1/meta/list", "bucket=b&prefix=uploads/"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 503, "Control LIST ohne !: keine Sperre");
    }

    // --- Plan 5 Task 3: Keyspace-Sperre (wert-Ebene, Plan-3-S2-Fund) ---

    /// Die Sperre liest den Wert, nicht den Key: Register-foermige Werte
    /// sind gefenced; MetaRecord-Serialisierungen auf derselben Key-Form
    /// (`bucket\0path`) sind es NIEMALS (festes Schluesselset,
    /// manifest_hash/mtime_ms fehlen) — legitime Meta-Nutzung bleibt
    // unbetroffen. Strictness wie der Datenpfad (T7): Anhang/Abbruch sind
    /// nicht Register-foermig.
    #[test]
    fn fence_wert_ebene_register_gegen_metarecord() {
        use crate::object::{register_bytes, ObjectRegister};

        let reg = ObjectRegister {
            size: 7,
            etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            manifest_hash: [0xAB; 32],
            mtime_ms: 1_764_979_200_000,
            content_type: None,
        };
        // Register-Form (mit und ohne content_type): gefenced.
        assert!(register_shaped(&register_bytes(&reg)));
        let mut v = serde_json::to_value(&reg).unwrap();
        v.as_object_mut().unwrap().remove("content_type");
        assert!(
            register_shaped(&serde_json::to_vec(&v).unwrap()),
            "fehlendes content_type = serde-default, bleibt Register-Form"
        );

        // MetaRecord-Serialisierung (jede Feldkombination — die API
        // serialisiert IMMER alle drei Schluessel, auch null): niemals
        // Register-Form. Die Sperre ist wert-basiert, nicht key-basiert.
        for record in [
            json!({ "etag": "\"e1\"", "size": 42, "meta_json": { "x": 1 } }),
            json!({ "etag": null, "size": null, "meta_json": null }),
            json!({ "etag": "\"e1\"", "size": 0, "meta_json": [] }),
            // Verschachtelter Register-Inhalt in meta_json leakt nicht
            // nach aussen: die pruefende Ebene ist die oberste.
            json!({
                "etag": "\"e1\"",
                "size": 42,
                "meta_json": serde_json::to_value(&reg).unwrap(),
            }),
        ] {
            assert!(
                !register_shaped(&serde_json::to_vec(&record).unwrap()),
                "MetaRecord-Form ist nie Register-Form: {record}"
            );
        }

        // Strictness wie der Datenpfad: abgeschnitten, Anhang, kein-Objekt
        // sind nicht Register-foermig (sie waeren dann Muell-Zeilen — der
        // Datenpfad 500t uebrigens ebenfalls; die Sperre schützt nur die
        // wohlgeformten Register-Zeilen).
        let bytes = register_bytes(&reg);
        assert!(!register_shaped(&bytes[..bytes.len() - 1]), "abgeschnitten");
        let mut garbage = bytes.clone();
        garbage.push(b'}');
        assert!(!register_shaped(&garbage), "Anhang");
        assert!(!register_shaped(b"{}"));
        assert!(!register_shaped(b"null"));
        assert!(!register_shaped(b"[]"));
    }

    /// Der 400-Koerper der Sperre traegt den maschinenlesbaren Code
    /// `register_keyspace` (Muster: 570-Koerper) — Status 400 an der
    /// Grenze, vor Kodierung/Routing/Commit.
    #[tokio::test]
    async fn fence_koerper_register_keyspace() {
        let resp = err_register_keyspace();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "register_keyspace");
    }
}
