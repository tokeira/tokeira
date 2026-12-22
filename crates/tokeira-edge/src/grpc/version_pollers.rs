//! Asking other nodes which versions their workers still poll.
//!
//! A task queue's polls are recorded only on its home, so the node that deletes a
//! version asks each home of the version's queues, all at the same time. The
//! question goes over the offer service: it has the same peers, credentials and
//! limits, and it changes nothing at the receiver.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use tokeira_proto::internal::runtime::{FindPolledBuildsRequest, FindPolledBuildsResponse};
use tokeira_runtime::{PeerPollRecords, PeerPolls, TokeiraRuntime};
use tokeira_storage::{
    BuildId, DeploymentName, DeploymentTaskQueueType, RunRepository, VersionTaskQueue,
};
use tokeira_types::{IncarnationId, NamespaceId, bundle_for_partition, workflow_queue_partition};
use tokio::task::JoinSet;
use tonic::{Request, Status};
use uuid::Uuid;

use super::{
    peer_transport::{PeerChannel, PeerChannels, PeerConnector},
    workflow_offer::{PeerOfferEndpoint, offer_client},
};
use crate::RoutingCache;

#[cfg(test)]
#[path = "version_pollers_tests.rs"]
pub(super) mod tests;

/// Exact route of the question, behind the offer gate.
pub(super) const FIND_PATH: &str =
    "/tokeira.internal.runtime.v1.WorkflowTaskDispatch/FindPolledBuilds";

/// How long all homes together have to answer. A healthy one answers from memory
/// in a few milliseconds, so this mostly allows for a new connection.
pub(super) const ANSWER_TIMEOUT: Duration = Duration::from_secs(2);

/// The queue names in one request. A deployment has at most 100 builds with names
/// of up to about 480 bytes, and the receiver takes 64 KiB
/// (common/dynamicconfig/constants.go:1523-1527 and
/// common/worker_versioning/worker_versioning.go:52-61,617-621 @ v1.32.0).
const MAX_QUEUE_BYTES: usize = 12 * 1024;

/// Reaches the poll records of the other nodes of a controller's placement.
#[derive(Debug)]
pub struct RemotePollRecords {
    routing: Arc<RoutingCache>,
    local_node_id: IncarnationId,
    peer: Arc<PeerOfferEndpoint>,
    channels: PeerChannels,
}

impl RemotePollRecords {
    /// Use the placement that also decides which node accepts a poll.
    pub fn new(
        routing: Arc<RoutingCache>,
        local_node_id: IncarnationId,
        peer: Arc<PeerOfferEndpoint>,
    ) -> Self {
        Self {
            routing,
            local_node_id,
            peer,
            channels: PeerChannels::default(),
        }
    }

    /// Reach the homes through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: PeerConnector) -> Self {
        self.channels = PeerChannels::with_connector(connector);
        self
    }

    /// The address of the node that is home to `queue`, or `None` if that is this
    /// node. It is an error if no node is known to be the home.
    pub(super) fn remote_home(
        &self,
        namespace_id: NamespaceId,
        queue: &str,
    ) -> Result<Option<String>, Status> {
        let snapshot = self.routing.snapshot();
        let placement = &snapshot.placement_config;
        let partition = workflow_queue_partition(namespace_id, queue, placement.partition_count);
        let owner =
            snapshot.lookup_bundle_owner(bundle_for_partition(partition, placement.bundle_count));
        if owner.is_some_and(|owner| owner.node_id == self.local_node_id) {
            return Ok(None);
        }
        owner
            .and_then(|owner| snapshot.lookup_node_endpoint(owner.node_id))
            .map(|home| Some(home.as_authority()))
            // common/membership/interfaces.go:18 @ v1.32.0.
            .ok_or_else(|| Status::unavailable("Not enough hosts to serve the request"))
    }

    pub(super) fn call(&self, authority: &str) -> Result<(PeerChannel, String), Status> {
        let channel = self.channels.get(authority)?;
        let now = self
            .peer
            .unix_seconds()
            .map_err(|_| Status::unavailable("peer clock unavailable"))?;
        let token = self
            .peer
            .signer()
            .token_at(now)
            .map_err(|error| Status::unavailable(error.to_string()))?;
        Ok((channel, token.authorization().to_owned()))
    }
}

#[async_trait]
impl PeerPollRecords for RemotePollRecords {
    async fn recently_polled(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        builds: &BTreeSet<BuildId>,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> PeerPolls {
        let mut answer = PeerPolls::default();
        let mut homes: BTreeMap<String, Vec<VersionTaskQueue>> = BTreeMap::new();
        for queue in queues {
            match self.remote_home(namespace_id, &queue.name) {
                Ok(None) => {}
                Ok(Some(home)) => homes.entry(home).or_default().push(queue.clone()),
                Err(_) => {
                    answer.unanswered.insert(queue.clone());
                }
            }
        }

        let build_ids: Vec<String> = builds.iter().map(|build| build.0.clone()).collect();
        let deadline = tokio::time::Instant::now() + ANSWER_TIMEOUT;
        let mut calls = JoinSet::new();
        for (home, queues) in homes {
            let call = self.call(&home);
            let request = FindPolledBuildsRequest {
                namespace_id: namespace_id.0.as_bytes().to_vec(),
                deployment_name: deployment.0.clone(),
                build_ids: build_ids.clone(),
                ..Default::default()
            };
            calls.spawn(async move {
                let result = match call {
                    Ok(call) => tokio::time::timeout_at(deadline, ask(call, &request, &queues))
                        .await
                        .unwrap_or_else(|_| Err(Status::deadline_exceeded("no answer in time"))),
                    Err(status) => Err(status),
                };
                (home, queues, result)
            });
        }
        while let Some(done) = calls.join_next().await {
            let (home, queues, result) = done.expect("asking a home neither panics nor is aborted");
            match result {
                Ok(polled) => answer.polled.extend(polled),
                Err(status) => {
                    tracing::warn!(
                        %home,
                        %status,
                        deployment = %deployment.0,
                        "a node did not say whether workers poll its task queues"
                    );
                    answer.unanswered.extend(queues);
                }
            }
        }
        answer
    }
}

/// Ask one home about its queues, in as few requests as fit.
async fn ask(
    (channel, authorization): (PeerChannel, String),
    question: &FindPolledBuildsRequest,
    queues: &[VersionTaskQueue],
) -> Result<BTreeSet<BuildId>, Status> {
    let authorization: tonic::metadata::MetadataValue<_> = authorization
        .parse()
        .map_err(|_| Status::internal("invalid peer token"))?;
    let mut client = offer_client(channel);
    let build_ids = &question.build_ids;
    let mut polled = BTreeSet::new();
    let mut rest = queues;
    while !rest.is_empty() {
        let mut bytes = 0;
        let fit = rest
            .iter()
            .take_while(|queue| {
                bytes += queue.name.len();
                bytes <= MAX_QUEUE_BYTES
            })
            .count();
        let (now, later) = rest.split_at(fit.max(1));
        rest = later;
        let mut question = question.clone();
        for queue in now {
            match queue.task_queue_type {
                DeploymentTaskQueueType::Workflow => &mut question.workflow_task_queues,
                DeploymentTaskQueueType::Activity => &mut question.activity_task_queues,
                DeploymentTaskQueueType::Nexus => &mut question.nexus_task_queues,
                // A version registers no queue without a type.
                DeploymentTaskQueueType::Unspecified => continue,
            }
            .push(queue.name.clone());
        }
        let mut request = Request::new(question);
        request
            .metadata_mut()
            .insert("authorization", authorization.clone());
        for position in client
            .find_polled_builds(request)
            .await?
            .into_inner()
            .polled
        {
            let build = build_ids
                .get(position as usize)
                .ok_or_else(|| Status::internal("malformed peer response"))?;
            polled.insert(BuildId(build.clone()));
        }
    }
    Ok(polled)
}

/// Answer another node's question from this node's record.
pub(super) fn answer<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    request: FindPolledBuildsRequest,
) -> Result<FindPolledBuildsResponse, Status> {
    let namespace_id = Uuid::from_slice(&request.namespace_id)
        .map(NamespaceId)
        .map_err(|_| Status::invalid_argument("malformed question about pollers"))?;
    let build_ids: Vec<_> = request.build_ids.into_iter().map(BuildId).collect();
    let queues = [
        (
            request.workflow_task_queues,
            DeploymentTaskQueueType::Workflow,
        ),
        (
            request.activity_task_queues,
            DeploymentTaskQueueType::Activity,
        ),
        (request.nexus_task_queues, DeploymentTaskQueueType::Nexus),
    ]
    .into_iter()
    .flat_map(|(names, task_queue_type)| {
        names.into_iter().map(move |name| VersionTaskQueue {
            name,
            task_queue_type,
        })
    })
    .collect();
    let polled = runtime
        .builds_polled_here(
            namespace_id,
            &DeploymentName(request.deployment_name),
            &build_ids.iter().cloned().collect(),
            &queues,
        )
        .ok_or_else(|| Status::unavailable("not the home of every task queue"))?;
    let positions = (0..)
        .zip(&build_ids)
        .filter(|(_, build)| polled.contains(build));
    Ok(FindPolledBuildsResponse {
        polled: positions.map(|(position, _)| position).collect(),
    })
}
