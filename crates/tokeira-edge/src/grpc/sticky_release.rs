//! Telling a sticky queue's home that its worker is stopping.
//!
//! Only the home of a sticky queue sees its polls, and a task goes to the queue for
//! as long as the last poll is recent. The node that serves a worker's shutdown is
//! usually another one. Unless the home hears of it, workflow tasks keep going to a
//! worker that has gone, and each of them waits out its schedule-to-start timeout.

use tokeira_proto::internal::runtime::ReleaseStickyQueueRequest;
use tokeira_runtime::InMemoryBroker;
use tokeira_types::{NamespaceId, TaskQueueName, WorkerIdentity};
use tonic::{Code, Request, Status, metadata::MetadataValue};
use uuid::Uuid;

use super::{
    deadline::DEADLINE_EXCEEDED_MESSAGE,
    version_pollers::{ANSWER_TIMEOUT, RemotePollRecords},
    workflow_offer::offer_client,
};

#[cfg(test)]
#[path = "sticky_release_tests.rs"]
mod tests;

/// Exact route of the release, behind the offer gate.
pub(super) const RELEASE_PATH: &str =
    "/tokeira.internal.runtime.v1.WorkflowTaskDispatch/ReleaseStickyQueue";

impl RemotePollRecords {
    /// Tell the home of `queue`, unless it is this node, that `worker` polls it no
    /// longer. Takes at most [`ANSWER_TIMEOUT`].
    ///
    /// The error is for the caller of `ShutdownWorker`, who gets matching's own
    /// (service/frontend/workflow_handler.go:3051-3066 @ v1.32.0). How nodes reach
    /// each other is not the caller's business, so the reason is only logged.
    pub(super) async fn release_sticky_queue(
        &self,
        namespace_id: NamespaceId,
        queue: &TaskQueueName,
        worker: &WorkerIdentity,
    ) -> Result<(), Status> {
        let Some(home) = self.remote_home(namespace_id, &queue.0)? else {
            return Ok(());
        };
        let release = async {
            let (channel, authorization) = self.call(&home)?;
            let mut request = Request::new(ReleaseStickyQueueRequest {
                namespace_id: namespace_id.0.as_bytes().to_vec(),
                task_queue: queue.0.clone(),
                worker_identity: worker.0.clone(),
            });
            let authorization: MetadataValue<_> = authorization
                .parse()
                .map_err(|_| Status::internal("invalid peer token"))?;
            request
                .metadata_mut()
                .insert("authorization", authorization);
            offer_client(channel).release_sticky_queue(request).await
        };
        let status = match tokio::time::timeout(ANSWER_TIMEOUT, release).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(status)) => status,
            Err(_) => Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE),
        };
        tracing::warn!(%home, %status, "a stopping worker's sticky queue was not released");
        match status.code() {
            // A home of an earlier release. Its tasks wait out their timeout, as
            // they always did there, and the worker can do nothing about it.
            Code::Unimplemented => Ok(()),
            Code::DeadlineExceeded => Err(Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE)),
            _ => Err(Status::unavailable(
                "the node that serves the sticky task queue did not answer",
            )),
        }
    }
}

/// Offer the queue's tasks to the worker no longer.
///
/// This doesn't ask whether this node is still the home. A former home offers the
/// queue nothing, and a new one has seen none of the worker's polls.
pub(super) async fn accept(
    broker: &InMemoryBroker,
    request: ReleaseStickyQueueRequest,
) -> Result<(), Status> {
    let namespace_id = Uuid::from_slice(&request.namespace_id)
        .map(NamespaceId)
        .map_err(|_| Status::invalid_argument("malformed release of a sticky queue"))?;
    broker
        .deny_worker(
            namespace_id,
            TaskQueueName(request.task_queue),
            WorkerIdentity(request.worker_identity),
        )
        .await;
    Ok(())
}
