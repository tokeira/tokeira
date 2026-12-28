//! A Nexus completion on its way to the node that owns the caller's shard.
//!
//! The completion of an operation can reach any node of a fleet, and only the owner
//! of the caller's shard can record it. The node that it reached tries itself first.
//! If it isn't the owner, it asks the owner once, as v1.32.0's frontend asks the
//! history service (`service/frontend/nexus_completion_http_handler.go:236 @ v1.32.0`),
//! and gives the sender the owner's answer.
//!
//! Whatever isn't an answer of the owner becomes a 503, on which the sender tries
//! again: a shard on its way to another node, a node of an earlier release that
//! lacks this service, a lost connection, too long a wait. A 404 would end the
//! callback for good, so a node never makes one up.
//!
//! An answer can get lost after the owner has recorded the completion. The sender
//! then tries again and gets the owner's 404, which v1.32.0 gives for an operation
//! that is already complete (`components/nexusoperations/completion.go:226-229
//! @ v1.32.0`).

use std::{fmt, sync::Arc, time::Duration};

use anyhow::{Context as _, Result, bail, ensure};
use tokeira_proto::{
    conversions::common::to_opt_proto_timestamp,
    internal::runtime::{
        self as wire,
        nexus_completion_delivery_client::NexusCompletionDeliveryClient,
        nexus_completion_delivery_server::{
            NexusCompletionDelivery, NexusCompletionDeliveryServer,
        },
    },
};
use tokeira_runtime::{NexusCompletionToken, NexusContentHeaders, TokeiraRuntime};
use tokeira_storage::RunRepository;
use tokeira_types::{IncarnationId, NamespaceId, RunKey, ShardId, WorkflowId};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{
    peer_transport::{PeerChannels, PeerConnector},
    runtime_adapter::RuntimeAdapter,
    translate::{kernel_link_to_proto, link_to_edge, proto_timestamp_to_offset},
    workflow_offer::{MAX_OFFER_RESPONSE_BYTES, OfferGate, OfferResponseLimit, PeerOfferEndpoint},
};
use crate::{
    CallbackResponse, CallbackStart, RoutingCache, nexus_callback::resolve_callback,
    nexus_http::MAX_NEXUS_PAYLOAD_BYTES, translate::to_internal::link_to_kernel,
    workflow_service::WorkflowRuntimeApi,
};

pub(super) const PATH: &str =
    "/tokeira.internal.runtime.v1.NexusCompletionDelivery/CompleteNexusOperation";

/// How many completions of other nodes a node handles at once. Each holds up to
/// [`MAX_REQUEST`] in memory. One more is refused, and its sender tries again.
pub(super) const COMPLETIONS_AT_ONCE: usize = 64;

/// How long the owner has to answer, and how long the other node waits for it. A
/// v1.32.0 server that sends a callback gives up after ten seconds
/// (`components/callbacks/config.go:18-22 @ v1.32.0`), and should get its answer.
pub(super) const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// The largest body that a callback address accepts, and room for what came in the
/// callback's headers, which HTTP servers limit to less than this.
const MAX_REQUEST: usize = MAX_NEXUS_PAYLOAD_BYTES + 1024 * 1024;

#[cfg(test)]
#[path = "nexus_completion_tests.rs"]
pub(super) mod tests;

/// Asks the owner of a caller's shard to record a completion.
#[derive(Debug)]
pub struct RemoteNexusCompletions {
    node: IncarnationId,
    routing: Arc<RoutingCache>,
    peer: Arc<PeerOfferEndpoint>,
    channels: PeerChannels,
}

impl RemoteNexusCompletions {
    /// Ask on behalf of `node`, by the routes that it subscribes to and with its
    /// credential as a peer.
    pub fn new(
        node: IncarnationId,
        routing: Arc<RoutingCache>,
        peer: Arc<PeerOfferEndpoint>,
    ) -> Self {
        Self {
            node,
            routing,
            peer,
            channels: PeerChannels::default(),
        }
    }

    /// Reach the owners through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: PeerConnector) -> Self {
        self.channels = PeerChannels::with_connector(connector);
        self
    }

    /// The answer of the node that owns `home`, or `None` if it gave none. It is
    /// asked once: the sender's next try reads the routes afresh.
    pub(crate) async fn complete(
        &self,
        home: ShardId,
        completion: wire::CompleteNexusOperationRequest,
    ) -> Option<CallbackResponse> {
        self.ask(home, completion)
            .await
            .inspect_err(|error| {
                tracing::warn!(
                    home = home.0,
                    error = %format_args!("{error:#}"),
                    "the owner of the caller's shard didn't answer a Nexus completion"
                );
            })
            .ok()
    }

    async fn ask(
        &self,
        home: ShardId,
        completion: wire::CompleteNexusOperationRequest,
    ) -> Result<CallbackResponse> {
        let routes = self.routing.snapshot();
        let owner = routes
            .lookup_bundle_owner(home)
            .context("no node has the shard")?;
        // The shard is on its way here, and this node would only refuse again.
        ensure!(owner.node_id != self.node, "this node doesn't serve it yet");
        let endpoint = routes
            .lookup_node_endpoint(owner.node_id)
            .context("the shard's owner has no address")?;
        let channel = self.channels.get(&endpoint.as_authority())?;
        let now = self.peer.unix_seconds()?;
        let credential = self.peer.signer().nexus_completion_token_at(now)?;
        let mut request = Request::new(completion);
        request.set_timeout(ANSWER_TIMEOUT);
        request
            .metadata_mut()
            .insert("authorization", credential.authorization().parse()?);
        let mut owner = NexusCompletionDeliveryClient::new(OfferResponseLimit::new(channel))
            .max_decoding_message_size(MAX_OFFER_RESPONSE_BYTES)
            .max_encoding_message_size(MAX_REQUEST);
        let answer =
            tokio::time::timeout(ANSWER_TIMEOUT, owner.complete_nexus_operation(request)).await??;
        callback_response(answer.into_inner())
    }
}

fn callback_response(answer: wire::CompleteNexusOperationResponse) -> Result<CallbackResponse> {
    Ok(match answer.outcome() {
        wire::NexusCompletionOutcome::Recorded => CallbackResponse::accepted(),
        wire::NexusCompletionOutcome::NotFound => CallbackResponse::not_found(),
        wire::NexusCompletionOutcome::BadRequest => CallbackResponse::bad_request(answer.detail),
        // Also what an outcome reads as that this release doesn't know.
        wire::NexusCompletionOutcome::Unspecified => bail!("its answer has no known outcome"),
    })
}

/// A completion as this node was given it.
pub(crate) fn completion_request(
    token: &NexusCompletionToken,
    operation_token: &str,
    operation_state: &str,
    content_headers: &NexusContentHeaders,
    body: &[u8],
    start: &CallbackStart,
) -> wire::CompleteNexusOperationRequest {
    wire::CompleteNexusOperationRequest {
        caller_run_key: token.originator_run_key.0.as_bytes().to_vec(),
        operation_id: token.operation_id.clone(),
        scheduled_event_id: token.scheduled_event_id,
        namespace_id: token.namespace_id.map(|id| id.0.as_bytes().to_vec()),
        workflow_id: token.workflow_id.as_ref().map(|id| id.0.clone()),
        operation_token: operation_token.to_owned(),
        operation_state: operation_state.to_owned(),
        content_headers: content_headers.clone(),
        body: body.to_vec(),
        start_links: start.links.iter().map(kernel_link_to_proto).collect(),
        start_time: to_opt_proto_timestamp(start.time),
    }
}

/// The other node's fault, not that of the completion's sender, who gets a 503.
fn malformed<E>(_: E) -> Status {
    Status::invalid_argument("malformed Nexus completion")
}

/// The callback token and the start of a completion from another node.
fn callback_parts(
    request: &wire::CompleteNexusOperationRequest,
) -> Result<(NexusCompletionToken, CallbackStart), Status> {
    let token = NexusCompletionToken {
        namespace_id: request
            .namespace_id
            .as_deref()
            .map(Uuid::from_slice)
            .transpose()
            .map_err(malformed)?
            .map(NamespaceId),
        workflow_id: request.workflow_id.clone().map(WorkflowId),
        originator_run_key: RunKey(Uuid::from_slice(&request.caller_run_key).map_err(malformed)?),
        operation_id: request.operation_id.clone(),
        scheduled_event_id: request.scheduled_event_id,
        // The first node has checked that the token's request is the operation's.
        request_id: request.operation_id.clone(),
        // The caller's history has these, and no completion is judged by them.
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    };
    let start = CallbackStart {
        links: request
            .start_links
            .iter()
            .map(|link| link_to_edge(link).map(link_to_kernel))
            .collect::<Result<_, _>>()
            .map_err(malformed)?,
        time: request
            .start_time
            .as_ref()
            .map(proto_timestamp_to_offset)
            .transpose()
            .map_err(malformed)?,
    };
    Ok((token, start))
}

/// Answers completions that reached another node of the fleet.
pub struct NexusCompletionGrpc {
    runtime: Arc<dyn WorkflowRuntimeApi>,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl fmt::Debug for NexusCompletionGrpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NexusCompletionGrpc")
            .finish_non_exhaustive()
    }
}

impl NexusCompletionGrpc {
    /// Serve from `runtime`. Without a `peer` the node has no fleet, and the service
    /// answers as if it didn't exist.
    pub fn new<R: RunRepository + 'static>(
        runtime: Arc<TokeiraRuntime<R>>,
        peer: Option<Arc<PeerOfferEndpoint>>,
    ) -> Self {
        Self {
            // This adapter has nobody to ask, so a completion that has come from
            // another node goes no further.
            runtime: Arc::new(RuntimeAdapter::new(runtime)),
            peer,
        }
    }

    /// Admit peers only, and limit a call's size and time before its body is read.
    pub fn into_service(self) -> OfferGate<NexusCompletionDeliveryServer<Self>> {
        let peer = self.peer.clone();
        OfferGate::new(
            NexusCompletionDeliveryServer::new(self)
                .max_decoding_message_size(MAX_REQUEST)
                .max_encoding_message_size(MAX_OFFER_RESPONSE_BYTES),
            peer,
        )
    }
}

#[tonic::async_trait]
impl NexusCompletionDelivery for NexusCompletionGrpc {
    async fn complete_nexus_operation(
        &self,
        request: Request<wire::CompleteNexusOperationRequest>,
    ) -> Result<Response<wire::CompleteNexusOperationResponse>, Status> {
        let request = request.into_inner();
        let (token, start) = callback_parts(&request)?;
        let answer = resolve_callback(
            self.runtime.as_ref(),
            token,
            Some(&request.operation_token),
            Some(&request.operation_state),
            &request.content_headers,
            &request.body,
            start,
        )
        .await;
        let outcome = match answer.status {
            200 => wire::NexusCompletionOutcome::Recorded,
            400 => wire::NexusCompletionOutcome::BadRequest,
            404 => wire::NexusCompletionOutcome::NotFound,
            _ => return Err(Status::unavailable("this node can't record it now")),
        };
        let detail = match outcome {
            wire::NexusCompletionOutcome::BadRequest => answer.body.unwrap_or_default(),
            _ => Vec::new(),
        };
        Ok(Response::new(wire::CompleteNexusOperationResponse {
            outcome: outcome.into(),
            detail: String::from_utf8_lossy(&detail).into_owned(),
        }))
    }
}
