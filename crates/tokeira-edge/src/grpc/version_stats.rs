//! Asking other nodes how fast the tasks of a version arrive and leave.
//!
//! A queue's home counts that, in memory, so the node that describes a version asks
//! each home of the version's queues, as in [`super::version_pollers`]. Tasks that
//! are stored aren't part of the answer: every node can read those, and reading them
//! at the home could take longer than a peer may wait.

use std::time::Duration;

use tokeira_proto::internal::runtime::{
    PriorityBand, ReadVersionQueuesRequest, ReadVersionQueuesResponse, TaskQueueMemory,
    VersionQueueMemory,
};
use tokeira_runtime::{BrokerBacklogStats, HeldQueueStats, TokeiraRuntime};
use tokeira_storage::{
    BuildId, DeploymentName, RunRepository, VersionTaskQueue, WorkerDeploymentVersionKey,
};
use tokeira_types::NamespaceId;
use tonic::{Request, Status};
use uuid::Uuid;

use super::{
    version_pollers::{Peer, by_type, requests, typed},
    workflow_offer::offer_client,
};

#[cfg(test)]
#[path = "version_stats_tests.rs"]
mod tests;

/// Exact route of the question, behind the offer gate.
pub(super) const READ_PATH: &str =
    "/tokeira.internal.runtime.v1.WorkflowTaskDispatch/ReadVersionQueues";

/// The usual limit of a gRPC message. A queue has a band for each priority that its
/// tasks were given, and callers can give any, so an answer has no fixed size.
pub(super) const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Ask one home for what it holds of its queues: for each, the statistics of the
/// work that is bound to no version, then the version's.
pub(super) async fn read(
    (channel, authorization): Peer,
    question: ReadVersionQueuesRequest,
    queues: Vec<VersionTaskQueue>,
) -> Result<Vec<(VersionTaskQueue, [HeldQueueStats; 2])>, Status> {
    let mut client = offer_client(channel).max_decoding_message_size(MAX_RESPONSE_BYTES);
    let mut held = Vec::with_capacity(queues.len());
    for queues in requests(&queues) {
        let names = by_type(queues);
        let [
            workflow_task_queues,
            activity_task_queues,
            nexus_task_queues,
        ] = names.clone();
        let mut request = Request::new(ReadVersionQueuesRequest {
            workflow_task_queues,
            activity_task_queues,
            nexus_task_queues,
            ..question.clone()
        });
        request
            .metadata_mut()
            .insert("authorization", authorization.clone());
        let answers = client
            .read_version_queues(request)
            .await?
            .into_inner()
            .queues;
        let asked: Vec<_> = typed(names).collect();
        if answers.len() != asked.len() {
            return Err(malformed());
        }
        for (queue, answer) in asked.into_iter().zip(answers) {
            let unversioned = from_wire(answer.unversioned.unwrap_or_default())?;
            let version = from_wire(answer.version.unwrap_or_default())?;
            held.push((queue, [unversioned, version]));
        }
    }
    Ok(held)
}

/// Answer another node's question from this node's memory.
pub(super) async fn answer<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    request: ReadVersionQueuesRequest,
) -> Result<ReadVersionQueuesResponse, Status> {
    let namespace_id = Uuid::from_slice(&request.namespace_id)
        .map(NamespaceId)
        .map_err(|_| Status::invalid_argument("malformed question about task queues"))?;
    let version = WorkerDeploymentVersionKey {
        deployment_name: DeploymentName(request.deployment_name),
        build_id: BuildId(request.build_id),
    };
    let queues: Vec<_> = typed([
        request.workflow_task_queues,
        request.activity_task_queues,
        request.nexus_task_queues,
    ])
    .collect();
    let held = runtime
        .version_stats_held_here(namespace_id, &version, &queues)
        .await
        .ok_or_else(|| Status::unavailable("not the home of every task queue"))?;
    Ok(ReadVersionQueuesResponse {
        queues: held
            .into_iter()
            .map(|[unversioned, version]| VersionQueueMemory {
                unversioned: Some(to_wire(unversioned)),
                version: Some(to_wire(version)),
            })
            .collect(),
    })
}

fn malformed() -> Status {
    Status::internal("malformed peer response")
}

fn to_wire(held: HeldQueueStats) -> TaskQueueMemory {
    let bands = held.bands.into_iter().map(|(priority_key, band)| {
        let count = u64::try_from(band.count).unwrap_or(u64::MAX);
        PriorityBand {
            priority_key,
            count,
            // An age is absent only if it exceeds what the field holds, which is
            // longer than any clock has run.
            oldest_age: band.oldest_age.try_into().ok(),
            tasks_add_rate: band.add_rate,
            tasks_dispatch_rate: band.dispatch_rate,
        }
    });
    TaskQueueMemory {
        bands: bands.collect(),
        rate_limiting_active: held.rate_limited,
    }
}

fn from_wire(held: TaskQueueMemory) -> Result<HeldQueueStats, Status> {
    let rate_limited = held.rate_limiting_active;
    let bands = held.bands.into_iter().map(|band| {
        let stats = BrokerBacklogStats {
            count: usize::try_from(band.count).map_err(|_| malformed())?,
            oldest_age: Duration::try_from(band.oldest_age.unwrap_or_default())
                .map_err(|_| malformed())?,
            add_rate: band.tasks_add_rate,
            dispatch_rate: band.tasks_dispatch_rate,
            rate_limiting_active: rate_limited,
        };
        Ok((band.priority_key, stats))
    });
    Ok(HeldQueueStats {
        bands: bands.collect::<Result<_, Status>>()?,
        rate_limited,
    })
}
