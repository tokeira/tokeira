//! Starts, cancels and terminates of schedules, on the node that owns the workflow's home.
//!
//! The node that drives a schedule keeps its decisions, its retries and its outcomes. A
//! call names one thing that the schedule has in flight. The owner reads the schedule from
//! the store, builds the request with the code that it uses for its own schedules, and
//! answers what became of it.
//!
//! A schedule waits for one call at a time. An owner that is busy lets calls wait for a
//! free slot, because a refusal would use up an attempt, and an automatic start whose
//! catchup window is over has only one. The caller's deadline ends the wait.

use std::{fmt, sync::Arc, time::Duration};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use tokeira_proto::internal::runtime::{
    self as wire, schedule_delivery_client::ScheduleDeliveryClient,
    schedule_delivery_server::ScheduleDeliveryServer,
};
use tokeira_runtime::{
    SCHEDULE_ATTEMPT_LIMIT, ScheduleActionForwarder, ScheduleActionOutcome, ScheduleActionRef,
    ScheduleId, ScheduleStore, TokeiraRuntime,
};
use tokeira_storage::RunRepository;
use tokeira_types::{NamespaceId, RequestId, RunId, ShardId};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{
    peer_transport::{PeerChannels, PeerConnector},
    status_limit::limited_message,
    workflow_offer::{OfferGate, OfferResponseLimit, PeerOfferEndpoint},
};
use crate::RoutingCache;

/// The path of the only method. It has a credential purpose and handler slots of its own.
pub(super) const SCHEDULE_PATH: &str =
    "/tokeira.internal.runtime.v1.ScheduleDelivery/SendScheduleAction";

/// The longest a call is worked on, waiting included: one attempt.
pub(super) const SCHEDULE_TIMEOUT: Duration = SCHEDULE_ATTEMPT_LIMIT;

/// Room for a schedule ID, a request ID and the rest. v1.32.0 allows an ID 1,000 bytes
/// (`common/dynamicconfig/constants.go:494-496 @ v1.32.0`).
const MAX_REQUEST_BYTES: usize = 8 * 1024;

#[cfg(test)]
#[path = "schedule_delivery_tests.rs"]
pub(crate) mod tests;

/// The owner's end. A node without peer credentials answers as if it had no such method.
pub struct ScheduleDeliveryGrpc<R> {
    schedules: Arc<ScheduleStore>,
    runtime: Arc<TokeiraRuntime<R>>,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl<R> fmt::Debug for ScheduleDeliveryGrpc<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScheduleDeliveryGrpc")
            .finish_non_exhaustive()
    }
}

impl<R: RunRepository + 'static> ScheduleDeliveryGrpc<R> {
    /// Send what `schedules` has in flight through `runtime`, for callers that `peer`
    /// admits.
    pub fn new(
        schedules: Arc<ScheduleStore>,
        runtime: Arc<TokeiraRuntime<R>>,
        peer: Option<Arc<PeerOfferEndpoint>>,
    ) -> Self {
        Self {
            schedules,
            runtime,
            peer,
        }
    }

    /// The service behind its gate, which authenticates a call before it is decoded.
    pub fn into_service(self) -> OfferGate<ScheduleDeliveryServer<Self>> {
        let peer = self.peer.clone();
        OfferGate::new(server(self), peer)
    }
}

fn server<S>(service: S) -> ScheduleDeliveryServer<S> {
    ScheduleDeliveryServer::new(service).max_decoding_message_size(MAX_REQUEST_BYTES)
}

#[tonic::async_trait]
impl<R: RunRepository + 'static> wire::schedule_delivery_server::ScheduleDelivery
    for ScheduleDeliveryGrpc<R>
{
    async fn send_schedule_action(
        &self,
        request: Request<wire::SendScheduleActionRequest>,
    ) -> Result<Response<wire::SendScheduleActionResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        let action = decode_request(request.into_inner())
            .map_err(|_| Status::invalid_argument("malformed schedule action"))?;
        let outcome = self.schedules.apply_forwarded(&self.runtime, &action).await;
        Ok(Response::new(encode_response(outcome)))
    }
}

/// The caller's end.
#[derive(Debug)]
pub struct RemoteScheduleActions {
    routing: Arc<RoutingCache>,
    peer: Arc<PeerOfferEndpoint>,
    channels: PeerChannels,
}

impl RemoteScheduleActions {
    /// Find owners through `routing`, and sign calls with `peer`'s credentials.
    pub fn new(routing: Arc<RoutingCache>, peer: Arc<PeerOfferEndpoint>) -> Self {
        Self {
            routing,
            peer,
            channels: PeerChannels::default(),
        }
    }

    /// Reach owners through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: PeerConnector) -> Self {
        self.channels = PeerChannels::with_connector(connector);
        self
    }
}

#[async_trait]
impl ScheduleActionForwarder for RemoteScheduleActions {
    // Whatever goes wrong here is worth another attempt: the home has no owner yet, the
    // owner has moved or can't be reached, or it runs a release without this method.
    async fn send(
        &self,
        action: &ScheduleActionRef,
        limit: Duration,
    ) -> Result<ScheduleActionOutcome> {
        let snapshot = self.routing.snapshot();
        let owner = snapshot
            .lookup_bundle_owner(action.home)
            .context("no node owns the workflow's home")?;
        let endpoint = snapshot
            .lookup_node_endpoint(owner.node_id)
            .context("the owner of the workflow's home has no address")?;
        let channel = self.channels.get(&endpoint.as_authority())?;
        let signer = self.peer.signer();
        let token = signer.schedule_token_at(self.peer.unix_seconds()?)?;
        let mut request = Request::new(encode_request(action));
        request.set_timeout(limit);
        request
            .metadata_mut()
            .insert("authorization", token.authorization().parse()?);
        let mut client = ScheduleDeliveryClient::new(OfferResponseLimit::new(channel))
            .max_encoding_message_size(MAX_REQUEST_BYTES);
        let call = client.send_schedule_action(request);
        let response = tokio::time::timeout(limit, call).await??;
        decode_response(action, response.into_inner())
    }
}

fn encode_request(action: &ScheduleActionRef) -> wire::SendScheduleActionRequest {
    let run_id = action.target_run.map(|run| run.0.as_bytes().to_vec());
    wire::SendScheduleActionRequest {
        namespace_id: action.namespace_id.0.as_bytes().to_vec(),
        schedule_id: action.schedule_id.0.clone(),
        schedule_key: action.key.as_bytes().to_vec(),
        request_id: action.request_id.0.clone(),
        home: action.home.0,
        target_run_id: run_id,
    }
}

fn decode_request(request: wire::SendScheduleActionRequest) -> Result<ScheduleActionRef> {
    ensure!(!request.request_id.is_empty(), "an action has a request ID");
    let target_run = request.target_run_id.as_deref().map(Uuid::from_slice);
    Ok(ScheduleActionRef {
        namespace_id: NamespaceId(Uuid::from_slice(&request.namespace_id)?),
        schedule_id: ScheduleId(request.schedule_id),
        key: Uuid::from_slice(&request.schedule_key)?,
        request_id: RequestId(request.request_id),
        home: ShardId(request.home),
        target_run: target_run.transpose()?.map(RunId),
    })
}

fn encode_response(outcome: ScheduleActionOutcome) -> wire::SendScheduleActionResponse {
    use wire::ScheduleActionOutcome as Wire;
    let short = |reason: String| limited_message(&reason).unwrap_or(reason);
    let (outcome, run_id, reason) = match outcome {
        ScheduleActionOutcome::Done(run) => (Wire::Done, run, String::new()),
        ScheduleActionOutcome::Refused(reason) => (Wire::Refused, None, short(reason)),
        ScheduleActionOutcome::Retry(reason) => (Wire::Retry, None, short(reason)),
        ScheduleActionOutcome::Gone => (Wire::Gone, None, String::new()),
    };
    wire::SendScheduleActionResponse {
        outcome: outcome as i32,
        run_id: run_id.map(|run| run.0.as_bytes().to_vec()),
        reason,
    }
}

fn decode_response(
    action: &ScheduleActionRef,
    response: wire::SendScheduleActionResponse,
) -> Result<ScheduleActionOutcome> {
    use wire::ScheduleActionOutcome as Wire;
    Ok(match Wire::try_from(response.outcome) {
        Ok(Wire::Done) => {
            let run = response.run_id.as_deref().map(Uuid::from_slice);
            let run = run.transpose()?.map(RunId);
            // A start without its run couldn't be recorded, and a stop starts none.
            if run.is_some() == action.target_run.is_some() {
                bail!("the answer doesn't fit what was asked for");
            }
            ScheduleActionOutcome::Done(run)
        }
        Ok(Wire::Refused) => ScheduleActionOutcome::Refused(response.reason),
        Ok(Wire::Retry) => ScheduleActionOutcome::Retry(response.reason),
        Ok(Wire::Gone) => ScheduleActionOutcome::Gone,
        // A later release may know another outcome.
        Ok(Wire::Unspecified) | Err(_) => return Err(anyhow!("an unknown outcome")),
    })
}
