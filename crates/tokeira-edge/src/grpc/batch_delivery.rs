//! One attempt at one target of a batch, on the node that owns the target's workflow.
//!
//! The node that works a batch keeps its pace, its counts and its retries. The owner
//! of a workflow only applies the operation, through the code it uses for its own
//! batches. A call names the batch, the lease it is worked under and the target. The
//! owner reads the operation from the store, and checks there that the batch is running
//! under that lease. It doesn't check that the target belongs to the batch: which
//! targets those are is the working node's choice, and the owner trusts it with that as
//! it trusts any peer of the cluster.
//!
//! An owner that is busy lets calls wait for a free slot, because a refusal would use
//! up one of the target's attempts. The caller's deadline ends the wait, and the
//! batch is looked up after it.

use std::{fmt, sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use tokeira_proto::internal::runtime::{
    self as wire, batch_delivery_client::BatchDeliveryClient,
    batch_delivery_server::BatchDeliveryServer,
};
use tokeira_runtime::WorkflowExecutionRef;
use tokeira_storage::{BatchOperationId, BatchOperationKey};
use tokeira_types::NamespaceId;
use tonic::{Code, Request, Response, Status};
use uuid::Uuid;

use super::{
    peer_transport::{PeerChannels, PeerConnector},
    status_limit::limited_message,
    workflow_offer::{OfferGate, OfferResponseLimit, PeerOfferEndpoint},
};
use crate::{
    batch_engine::{
        BatchTargetError, BatchTargetForwarder, ForwardedBatchTarget, ITEM_ATTEMPT_TIMEOUT,
    },
    errors::{EdgeError, EdgeResult},
    workflow_service::WorkflowService,
};

/// The path of the only method. It has a credential purpose and handler slots of its
/// own.
pub(super) const BATCH_PATH: &str = "/tokeira.internal.runtime.v1.BatchDelivery/ApplyBatchTarget";

/// The longest a call is worked on, waiting included: one attempt.
pub(super) const BATCH_TIMEOUT: Duration = ITEM_ATTEMPT_TIMEOUT;

/// Room for the IDs of one target. v1.32.0 allows 1,000 bytes for each
/// (`common/dynamicconfig/constants.go:494-496 @ v1.32.0`).
const MAX_REQUEST_BYTES: usize = 16 * 1024;

#[cfg(test)]
#[path = "batch_delivery_tests.rs"]
mod tests;

/// The owner's end. A node without peer credentials answers as if it had no such
/// method.
pub struct BatchDeliveryGrpc {
    service: WorkflowService,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl fmt::Debug for BatchDeliveryGrpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchDeliveryGrpc").finish_non_exhaustive()
    }
}

impl BatchDeliveryGrpc {
    /// Apply targets through `service`, for callers that `peer` admits.
    pub fn new(service: WorkflowService, peer: Option<Arc<PeerOfferEndpoint>>) -> Self {
        Self { service, peer }
    }

    /// The service behind its gate, which authenticates a call before it is decoded.
    pub fn into_service(self) -> OfferGate<BatchDeliveryServer<Self>> {
        let peer = self.peer.clone();
        OfferGate::new(
            BatchDeliveryServer::new(self).max_decoding_message_size(MAX_REQUEST_BYTES),
            peer,
        )
    }
}

#[tonic::async_trait]
impl wire::batch_delivery_server::BatchDelivery for BatchDeliveryGrpc {
    async fn apply_batch_target(
        &self,
        request: Request<wire::ApplyBatchTargetRequest>,
    ) -> Result<Response<wire::ApplyBatchTargetResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        let target = decode_request(request.into_inner())
            .map_err(|_| Status::invalid_argument("malformed batch target"))?;
        let applied = self
            .service
            .batches()
            .apply_forwarded(&self.service, &target)
            .await?;
        Ok(Response::new(encode_response(applied)))
    }
}

/// The caller's end.
#[derive(Debug)]
pub struct RemoteBatchTargets {
    peer: Arc<PeerOfferEndpoint>,
    channels: PeerChannels,
}

impl RemoteBatchTargets {
    /// Sign calls with `peer`'s credentials.
    pub fn new(peer: Arc<PeerOfferEndpoint>) -> Self {
        Self {
            peer,
            channels: PeerChannels::default(),
        }
    }

    /// Reach owners through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: PeerConnector) -> Self {
        self.channels = PeerChannels::with_connector(connector);
        self
    }

    async fn call(
        &self,
        owner: &str,
        target: &ForwardedBatchTarget,
        limit: Duration,
    ) -> Result<wire::ApplyBatchTargetResponse> {
        let channel = self.channels.get(owner)?;
        let token = self
            .peer
            .signer()
            .batch_token_at(self.peer.unix_seconds()?)?;
        let mut request = Request::new(encode_request(target));
        request.set_timeout(limit);
        request
            .metadata_mut()
            .insert("authorization", token.authorization().parse()?);
        let mut client = BatchDeliveryClient::new(OfferResponseLimit::new(channel))
            .max_encoding_message_size(MAX_REQUEST_BYTES);
        let response = tokio::time::timeout(limit, client.apply_batch_target(request)).await??;
        Ok(response.into_inner())
    }
}

#[async_trait]
impl BatchTargetForwarder for RemoteBatchTargets {
    async fn apply(
        &self,
        owner: &str,
        target: &ForwardedBatchTarget,
        limit: Duration,
    ) -> Result<(), BatchTargetError> {
        let error = match self.call(owner, target, limit.min(BATCH_TIMEOUT)).await {
            Ok(response) => return Ok(decode_response(owner, response)?),
            Err(error) => error,
        };
        // A refusal of the operation arrives inside a response, whatever its code. These
        // are therefore the server's own: it has no such method, or it refuses the token.
        if let Some(status) = error.downcast_ref::<Status>() {
            match status.code() {
                Code::Unimplemented => return Err(BatchTargetError::UnknownCall),
                Code::Unauthenticated | Code::PermissionDenied => {
                    let reason = status.message().to_owned();
                    return Err(BatchTargetError::CredentialRefused(reason));
                }
                _ => {}
            }
        }
        tracing::debug!(%error, owner, "a batch target did not reach its workflow's owner");
        Err(without_owner(owner).into())
    }
}

fn encode_request(target: &ForwardedBatchTarget) -> wire::ApplyBatchTargetRequest {
    wire::ApplyBatchTargetRequest {
        namespace_id: target.batch.key.namespace_id.0.as_bytes().to_vec(),
        job_id: target.batch.key.job_id.clone(),
        incarnation: target.batch.incarnation.as_bytes().to_vec(),
        lease_epoch: target.epoch,
        workflow_id: target.target.workflow_id.clone(),
        run_id: target.target.run_id.clone(),
    }
}

fn decode_request(request: wire::ApplyBatchTargetRequest) -> Result<ForwardedBatchTarget> {
    ensure!(!request.job_id.is_empty(), "a target names its batch");
    Ok(ForwardedBatchTarget {
        batch: BatchOperationId {
            key: BatchOperationKey {
                namespace_id: NamespaceId(Uuid::from_slice(&request.namespace_id)?),
                job_id: request.job_id,
            },
            incarnation: Uuid::from_slice(&request.incarnation)?,
        },
        epoch: request.lease_epoch,
        target: WorkflowExecutionRef {
            workflow_id: request.workflow_id,
            run_id: request.run_id,
        },
    })
}

/// `None` is a batch that the caller doesn't work.
fn encode_response(applied: Option<EdgeResult<()>>) -> wire::ApplyBatchTargetResponse {
    let (outcome, refusal) = match applied {
        None => (wire::BatchTargetOutcome::NotWorked, None),
        Some(Ok(())) => (wire::BatchTargetOutcome::Applied, None),
        // The batch waits for the database as it waits for an owner, so that answer serves
        // both.
        Some(Err(error)) if error.is_passing_outage() => (wire::BatchTargetOutcome::NotOwner, None),
        Some(Err(error)) => {
            let node_overloaded = matches!(
                error,
                EdgeError::LaneOverloaded(_) | EdgeError::PersistenceLimitExceeded
            );
            let status = Status::from(error);
            let message =
                limited_message(status.message()).unwrap_or_else(|| status.message().to_owned());
            let refusal = wire::BatchTargetRefusal {
                code: status.code() as i32,
                message,
                node_overloaded,
            };
            (wire::BatchTargetOutcome::Refused, Some(refusal))
        }
    };
    wire::ApplyBatchTargetResponse {
        outcome: outcome as i32,
        refusal,
    }
}

/// The node at `owner` didn't answer as the owner of the target's workflow.
fn without_owner(owner: &str) -> EdgeError {
    EdgeError::RemoteRouteUnsupported {
        target: owner.to_owned(),
    }
}

/// Turn the answer of `owner` back into what the operation would have answered here, so
/// that the same rules decide on another attempt.
fn decode_response(owner: &str, response: wire::ApplyBatchTargetResponse) -> EdgeResult<()> {
    let outcome = wire::BatchTargetOutcome::try_from(response.outcome);
    match (outcome, response.refusal) {
        (Ok(wire::BatchTargetOutcome::Applied), None) => Ok(()),
        (Ok(wire::BatchTargetOutcome::Refused), Some(refusal)) => Err(refused(refusal)),
        // The batch looks for the owner again. If it is the batch that moved, the lease
        // stops the work here.
        _ => Err(without_owner(owner)),
    }
}

fn refused(refusal: wire::BatchTargetRefusal) -> EdgeError {
    if refusal.node_overloaded {
        return EdgeError::LaneOverloaded(refusal.message);
    }
    match Code::from_i32(refusal.code) {
        // A target that is gone is reported as done. What is missing here is something
        // else, and that doesn't end the target.
        Code::NotFound => EdgeError::NamespaceNotFound(refusal.message),
        code => EdgeError::ForwardedStatus(Box::new(Status::new(code, refusal.message))),
    }
}
