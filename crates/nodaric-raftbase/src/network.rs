//! Outgoing HTTP transport for openraft 0.10 (`RaftNetworkV2`, reqwest).
//!
//! An `HttpFactory` belongs to EXACTLY one Raft group (`group_key` like
//! `"config"` or `"meta-<u64>"`); it creates one `HttpNetwork` per target
//! node, which POSTs JSON envelopes to
//! `http://{C::Node.addr}/raft/{group_key}/...`. The `reqwest::Client`
//! pools connections — Task 5/8 shares one client over all groups (one
//! port per node, like the RPC listener plan).
//!
//! Error semantics (openraft 0.10 docs): EVERY transport, status, or
//! decode error becomes `RPCError::Unreachable` resp.
//! `StreamingError::Unreachable`; only the protocol answers themselves
//! (vote/append results) reach the caller as `Ok`.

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

/// Bundles all serde bounds the HTTP transport puts on a type config
/// (JSON is the wire format; the RPC messages themselves derive
/// `bound = ""`, the building blocks are what matter).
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

/// Snapshot wire format: ONE POST per transfer, data base64-in-JSON.
/// The receiver decodes fully and installs only then — an aborted transfer
/// does not corrupt the target group (no staging).
/// Chunked streaming is postponed until snapshots no longer fit in RAM
/// (then a own route with offset headers).
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
pub struct SnapshotEnvelope<C: WireConfig> {
    /// Leader vote for the install check (`install_full_snapshot(vote, ..)`).
    pub vote: VoteOf<C>,
    /// Snapshot metadata (last_log_id + last_membership).
    pub meta: SnapshotMetaOf<C>,
    /// Full snapshot content.
    pub data_base64: String,
}

impl<C: WireConfig> SnapshotEnvelope<C> {
    /// Decodes the snapshot bytes; the `Err` text is 400-worthy (body corrupt).
    pub fn decode_data(&self) -> Result<Vec<u8>, String> {
        BASE64_STANDARD
            .decode(&self.data_base64)
            .map_err(|e| format!("data_base64: {e}"))
    }
}

/// Factory for one group; `SD` = `SM::SnapshotData` of the associated
/// state machine type (`Raft::new` requires them to match).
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

/// Reqwest client that sends the G1 secret as an `X-Nodar-Raft` header on
/// every request — counterpart to `RaftHttpState::new`. Task 5/8 build
/// their HttpFactory clients with it; without the header the peer answers 401.
pub fn authenticated_client(secret: [u8; 32]) -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::HeaderName::from_static(RAFT_AUTH_HEADER),
        reqwest::header::HeaderValue::from_str(&raft_secret_hex(&secret))
            .expect("hex is header-safe"),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .expect("reqwest client builds")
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

/// One RPC path to a target node for one group.
pub struct HttpNetwork<C: WireConfig, SD> {
    client: reqwest::Client,
    base: String,
    _p: PhantomData<fn() -> (C, SD)>,
}

impl<C: WireConfig, SD> HttpNetwork<C, SD> {
    /// POST `req` as JSON to `{base}/{route}` and decode `R`.
    /// Every failure (connect, timeout, !=2xx, decode) becomes a
    /// string briefing for `Unreachable`.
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
            return Err(format!("{url}: remote side answered HTTP {}", res.status()));
        }
        let bytes = res
            .bytes()
            .await
            .map_err(|e| format!("{url}: body read: {e}"))?;
        serde_json::from_slice(&bytes).map_err(|e| format!("{url}: answer JSON: {e}"))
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
        // cancel is ignored: the one POST (with soft_ttl timeout) is
        // atomic; a late-arriving, cancelled snapshot is treated by the
        // receiver like any leader-vote change.
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let mut data = Vec::new();
        let mut reader = snapshot.snapshot;
        reader.read_to_end(&mut data).map_err(|e| {
            StreamingError::Unreachable(Unreachable::from_string(format!(
                "snapshot data read: {e}"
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

/// Every transport/status/decode failure follows Unreachable (openraft 0.10
/// docs: an unreachable node should trigger backoff, not be a protocol
/// error) — identical semantics to the in-process network in nodaric-config.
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
        // Dead port: bind, remember the address, drop the listener.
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
            .expect_err("dead port must deliver an error");
        assert!(
            matches!(err, RPCError::Unreachable(_)),
            "expected Unreachable, got {err:?}"
        );
    }
}
