//! Ausgehender HTTP-Transport für openraft 0.10 (`RaftNetworkV2`, reqwest).
//!
//! Ein `HttpFactory` gehört zu GENAU einer Raft-Gruppe (`group_key` wie
//! `"config"` oder `"meta-<u64>"`); er erzeugt pro Ziel-Node einen
//! `HttpNetwork`, der JSON-Envelopes nach
//! `http://{C::Node.addr}/raft/{group_key}/...` POSTet. Der `reqwest::Client`
//! poolt Verbindungen — Task 5/8 teilt einen Client über alle Gruppen (ein
//! Port pro Node, analog zum RPC-Listener-Plan).
//!
//! Fehlersemantic (openraft 0.10 Doku): JEDER Transport-, Status- oder
//! Decode-Fehler wird zu `RPCError::Unreachable` bzw.
//! `StreamingError::Unreachable`; nur die Protokollantworten selbst
//! (Vote/Append-Ergebnisse) erreichen den Aufrufer als `Ok`.

use std::future::Future;
use std::io::Read;
use std::marker::PhantomData;

use base64::prelude::BASE64_STANDARD;
use base64::Engine as _;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, SnapshotResponse, StreamAppendResult, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{OptionalSend, RaftTypeConfig};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::http::{raft_secret_hex, RAFT_AUTH_HEADER};
use crate::types::{NodeId, NodeInfo};

/// Bündelt alle Serde-Schranken, die der HTTP-Transport an einen Typ-Config
/// stellt (JSON ist das Drahtformat; die RPC-Nachrichten selbst derivieren
/// `bound = ""`, entscheidend sind die Bausteine).
pub trait WireConfig: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>
where
    Self::Entry: Serialize + DeserializeOwned,
    LogIdOf<Self>: Serialize + DeserializeOwned,
    VoteOf<Self>: Serialize + DeserializeOwned,
    SnapshotMetaOf<Self>: Serialize + DeserializeOwned,
{
}

impl<T> WireConfig for T
where
    T: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    T::Entry: Serialize + DeserializeOwned,
    LogIdOf<T>: Serialize + DeserializeOwned,
    VoteOf<T>: Serialize + DeserializeOwned,
    SnapshotMetaOf<T>: Serialize + DeserializeOwned,
{
}

/// Snapshot-Drahtformat: EIN POST pro Transfer, Daten base64-im-JSON.
/// Der Empfänger dekodiert erst vollständig und installed erst dann — ein
/// abgebrochener Transfer korruptiert die Ziel-Gruppe nicht (kein Staging).
/// Chunked Streaming ist aufgeschoben, bis Snapshots nicht mehr in den RAM
/// passen (dann eigene Route mit Offset-Headern).
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct SnapshotEnvelope<C: WireConfig> {
    /// Leader-Vote für die Install-Prüfung (`install_full_snapshot(vote, ..)`).
    pub vote: VoteOf<C>,
    /// Snapshot-Metadaten (last_log_id + last_membership).
    pub meta: SnapshotMetaOf<C>,
    /// Vollständiger Snapshot-Inhalt.
    pub data_base64: String,
}

impl<C: WireConfig> SnapshotEnvelope<C> {
    /// Dekodiert die Snapshot-Bytes; `Err`-Text ist 400-würdig (Body defekt).
    pub fn decode_data(&self) -> Result<Vec<u8>, String> {
        BASE64_STANDARD
            .decode(&self.data_base64)
            .map_err(|e| format!("data_base64: {e}"))
    }
}

/// Factory für eine Gruppe; `SD` = `SM::SnapshotData` des zugehörigen
/// State-Machine-Typs (`Raft::new` verlangt Übereinstimmung).
pub struct HttpFactory<C: WireConfig, SD> {
    client: reqwest::Client,
    group_key: String,
    _p: PhantomData<fn() -> (C, SD)>,
}

impl<C: WireConfig, SD> HttpFactory<C, SD> {
    pub fn new(group_key: impl Into<String>, client: reqwest::Client) -> Self {
        Self {
            client,
            group_key: group_key.into(),
            _p: PhantomData,
        }
    }
}

/// Reqwest-Client, der das G1-Secret als `X-Nodar-Raft`-Header auf jedem
/// Request mitschickt — Gegenstück zu `RaftHttpState::new`. Task 5/8 bauen
/// damit ihre HttpFactory-Clients; ohne Header antwortet der Peer mit 401.
pub fn authenticated_client(secret: [u8; 32]) -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::HeaderName::from_static(RAFT_AUTH_HEADER),
        reqwest::header::HeaderValue::from_str(&raft_secret_hex(&secret))
            .expect("Hex ist header-sicher"),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .expect("reqwest-Client baut")
}

impl<C: WireConfig, SD> Clone for HttpFactory<C, SD> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            group_key: self.group_key.clone(),
            _p: PhantomData,
        }
    }
}

impl<C, SD> RaftNetworkFactory<C> for HttpFactory<C, SD>
where
    C: WireConfig,
    SD: OptionalSend + 'static + Read,
{
    type Network = HttpNetwork<C, SD>;

    async fn new_client(&mut self, _target: NodeId, node: &NodeInfo) -> Self::Network {
        HttpNetwork {
            client: self.client.clone(),
            base: format!("http://{}/raft/{}", node.addr, self.group_key),
            _p: PhantomData,
        }
    }
}

/// Ein RPC-Pfad zu einem Ziel-Node für eine Gruppe.
pub struct HttpNetwork<C: WireConfig, SD> {
    client: reqwest::Client,
    base: String,
    _p: PhantomData<fn() -> (C, SD)>,
}

impl<C: WireConfig, SD> HttpNetwork<C, SD> {
    /// POST `req` als JSON nach `{base}/{route}` und dekodiere `R`.
    /// Jeder Fehlschlag (Connect, Timeout, !=2xx, Decode) wird zum
    /// String-Briefing für `Unreachable`.
    async fn call<R>(
        &self,
        route: &str,
        req: &impl Serialize,
        option: RPCOption,
    ) -> Result<R, String>
    where
        R: DeserializeOwned,
    {
        let url = format!("{}/{route}", self.base);
        let res = self
            .client
            .post(&url)
            .timeout(option.soft_ttl())
            .json(req)
            .send()
            .await
            .map_err(|e| format!("{url}: {e}"))?;
        if !res.status().is_success() {
            return Err(format!(
                "{url}: ferne Seite antwortete HTTP {}",
                res.status()
            ));
        }
        let bytes = res
            .bytes()
            .await
            .map_err(|e| format!("{url}: Body-Read: {e}"))?;
        serde_json::from_slice(&bytes).map_err(|e| format!("{url}: Antwort-JSON: {e}"))
    }
}

impl<C, SD> RaftNetworkV2<C> for HttpNetwork<C, SD>
where
    C: WireConfig,
    SD: OptionalSend + 'static + Read,
{
    type SnapshotData = SD;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        option: RPCOption,
    ) -> Result<openraft::raft::AppendResult<C>, RPCError<C>> {
        let wire: StreamAppendResult<C> = self
            .call("append", &rpc, option)
            .await
            .map_err(unreachable_err)?;
        Ok(wire.map_err(AppendError::from))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        option: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call("vote", &rpc, option)
            .await
            .map_err(unreachable_err)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<C>,
        option: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call("pre_vote", &rpc, option)
            .await
            .map_err(unreachable_err)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, SD>,
        // cancel wird ignoriert: der eine POST (mit soft_ttl-Timeout) ist
        // atomisch; ein später eintreffender, abbestellter Snapshot wird vom
        // Empfänger wie jeder Leadervote-Wechsel behandelt.
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let mut data = Vec::new();
        let mut reader = snapshot.snapshot;
        reader.read_to_end(&mut data).map_err(|e| {
            StreamingError::Unreachable(Unreachable::from_string(format!(
                "Snapshot-Daten lesen: {e}"
            )))
        })?;
        let envelope = SnapshotEnvelope::<C> {
            vote,
            meta: snapshot.meta,
            data_base64: BASE64_STANDARD.encode(&data),
        };
        self.call("snapshot", &envelope, option)
            .await
            .map_err(|m| StreamingError::Unreachable(Unreachable::from_string(m)))
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<C>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.call("transfer_leader", &req, option)
            .await
            .map_err(unreachable_err)
    }
}

/// Jedem Transport-/Status-/Decode-Fehlschlag folgt Unreachable (openraft 0.10
/// Doku: ein nicht erreichbarer Node soll Backoff auslösen, kein Protokoll-
/// fehler sein) — identische Semantik zum In-Process-Netz in nodaric-config.
fn unreachable_err<C: WireConfig>(msg: String) -> RPCError<C> {
    RPCError::Unreachable(Unreachable::from_string(msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::time::Duration;

    use openraft::Vote;

    use crate::types::{NodeId, NodeInfo};

    openraft::declare_raft_types!(
        TestConfig:
            NodeId = NodeId,
            Node = NodeInfo,
    );

    fn nid(n: u8) -> NodeId {
        let mut b = [0u8; 16];
        b[15] = n;
        NodeId(b)
    }

    #[tokio::test]
    async fn factory_maps_transport_errors_to_unreachable() {
        // Toter Port: binden, Adresse merken, Listener fallen lassen.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        drop(l);

        let mut factory =
            HttpFactory::<TestConfig, Cursor<Vec<u8>>>::new("config", reqwest::Client::new());
        let node = NodeInfo {
            addr: addr.to_string(),
        };
        let mut net = factory.new_client(nid(2), &node).await;

        let rpc = VoteRequest::new(Vote::new(1, nid(1)), None);
        let err = net
            .vote(rpc, RPCOption::new(Duration::from_secs(2)))
            .await
            .expect_err("toter Port muss Fehler liefern");
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "erwarte Unreachable, bekam {err:?}"
        );
    }
}
