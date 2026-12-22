//! Reaching the nodes that are home to task queues, and asking them which
//! versions their workers still poll.
//!
//! A task queue's polls are recorded only on its home, so the node that deletes a
//! version asks each home of the version's queues, all at the same time. The
//! question goes over the offer service: it has the same peers, credentials and
//! limits, and it changes nothing at the receiver.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use tokeira_proto::internal::runtime::{
    FindPolledBuildsRequest, FindPolledBuildsResponse, ReadVersionQueuesRequest,
};
use tokeira_runtime::{HeldQueueStats, PeerPollRecords, PeerPolls, TokeiraRuntime};
use tokeira_storage::{
    BuildId, DeploymentName, DeploymentTaskQueueType, RunRepository, VersionTaskQueue,
    WorkerDeploymentVersionKey,
};
use tokeira_types::{IncarnationId, NamespaceId, bundle_for_partition, workflow_queue_partition};
use tokio::task::JoinSet;
use tonic::{
    Request, Status,
    metadata::{Ascii, MetadataValue},
};
use uuid::Uuid;

use super::{
    peer_transport::{PeerChannel, PeerChannels, PeerConnector},
    version_stats,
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

/// The queues in one request, however short their names are. A home looks each of
/// them up, and it has 500 milliseconds for a request.
const MAX_QUEUES: usize = 100;

/// A connection to a home, with the credentials of one question.
pub(super) type Peer = (PeerChannel, MetadataValue<Ascii>);

/// Reaches what the other nodes of a controller's placement know as the homes of
/// task queues.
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

    /// Every other node that owns a part of the placement, with its address if one
    /// is known. A node that owns nothing holds no tasks and starts none.
    pub(super) fn other_nodes(&self) -> HashMap<IncarnationId, Result<String, Status>> {
        let snapshot = self.routing.snapshot();
        snapshot
            .bundle_owners()
            .map(|(_, owner)| owner.node_id)
            .filter(|node_id| *node_id != self.local_node_id)
            .collect::<HashSet<_>>()
            .into_iter()
            .map(|node_id| {
                let address = snapshot
                    .lookup_node_endpoint(node_id)
                    .map(|node| node.as_authority())
                    .ok_or_else(|| Status::unavailable("the node has no known address"));
                (node_id, address)
            })
            .collect()
    }

    /// A connection to a node, and the credentials that it asks for.
    pub(super) fn call(&self, authority: &str) -> Result<Peer, Status> {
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
        let authorization = token
            .authorization()
            .parse()
            .map_err(|_| Status::internal("invalid peer token"))?;
        Ok((channel, authorization))
    }

    /// Put a question to the homes of `queues`, except this node, all at the same
    /// time. Returns their answers and the queues that have none.
    pub(super) async fn ask_homes<T, F>(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        queues: &BTreeSet<VersionTaskQueue>,
        ask: impl Fn(Peer, Vec<VersionTaskQueue>) -> F,
    ) -> (Vec<T>, BTreeSet<VersionTaskQueue>)
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Status>> + Send + 'static,
    {
        let mut unanswered = BTreeSet::new();
        let mut homes: BTreeMap<String, Vec<VersionTaskQueue>> = BTreeMap::new();
        for queue in queues {
            match self.remote_home(namespace_id, &queue.name) {
                Ok(None) => {}
                Ok(Some(home)) => homes.entry(home).or_default().push(queue.clone()),
                Err(_) => {
                    unanswered.insert(queue.clone());
                }
            }
        }

        let deadline = tokio::time::Instant::now() + ANSWER_TIMEOUT;
        let mut calls = JoinSet::new();
        for (home, queues) in homes {
            let answer = self.call(&home).map(|peer| ask(peer, queues.clone()));
            calls.spawn(async move {
                let result = match answer {
                    Ok(answer) => tokio::time::timeout_at(deadline, answer)
                        .await
                        .unwrap_or_else(|_| Err(Status::deadline_exceeded("no answer in time"))),
                    Err(status) => Err(status),
                };
                (home, queues, result)
            });
        }
        let mut answers = Vec::new();
        while let Some(done) = calls.join_next().await {
            let (home, queues, result) = done.expect("asking a home neither panics nor is aborted");
            match result {
                Ok(answer) => answers.push(answer),
                Err(status) => {
                    tracing::warn!(
                        %home,
                        %status,
                        deployment = %deployment.0,
                        "a node did not answer for the task queues of a version"
                    );
                    unanswered.extend(queues);
                }
            }
        }
        (answers, unanswered)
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
        let question = FindPolledBuildsRequest {
            namespace_id: namespace_id.0.as_bytes().to_vec(),
            deployment_name: deployment.0.clone(),
            build_ids: builds.iter().map(|build| build.0.clone()).collect(),
            ..Default::default()
        };
        let (polled, unanswered) = self
            .ask_homes(namespace_id, deployment, queues, |peer, queues| {
                find_polled(peer, question.clone(), queues)
            })
            .await;
        PeerPolls {
            polled: polled.into_iter().flatten().collect(),
            unanswered,
        }
    }

    async fn held_stats(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> BTreeMap<VersionTaskQueue, [HeldQueueStats; 2]> {
        let question = ReadVersionQueuesRequest {
            namespace_id: namespace_id.0.as_bytes().to_vec(),
            deployment_name: version.deployment_name.0.clone(),
            build_id: version.build_id.0.clone(),
            ..Default::default()
        };
        let (held, _) = self
            .ask_homes(
                namespace_id,
                &version.deployment_name,
                queues,
                |peer, queues| version_stats::read(peer, question.clone(), queues),
            )
            .await;
        held.into_iter().flatten().collect()
    }

    async fn routing_changed(&self, namespace_id: NamespaceId) {
        self.tell_routing_changed(namespace_id).await;
    }
}

/// The types of task that a request lists its queues by, in the order of its lists.
const TYPES: [DeploymentTaskQueueType; 3] = [
    DeploymentTaskQueueType::Workflow,
    DeploymentTaskQueueType::Activity,
    DeploymentTaskQueueType::Nexus,
];

/// The three lists of a request. A version registers no queue without a type.
pub(super) fn by_type(queues: &[VersionTaskQueue]) -> [Vec<String>; 3] {
    TYPES.map(|task_queue_type| {
        queues
            .iter()
            .filter(|queue| queue.task_queue_type == task_queue_type)
            .map(|queue| queue.name.clone())
            .collect()
    })
}

/// The queues that a request names, list by list.
pub(super) fn typed(names: [Vec<String>; 3]) -> impl Iterator<Item = VersionTaskQueue> {
    TYPES
        .into_iter()
        .zip(names)
        .flat_map(|(task_queue_type, names)| {
            names.into_iter().map(move |name| VersionTaskQueue {
                name,
                task_queue_type,
            })
        })
}

/// Split a home's queues into as few requests as fit.
pub(super) fn requests(
    mut rest: &[VersionTaskQueue],
) -> impl Iterator<Item = &[VersionTaskQueue]> + Send {
    std::iter::from_fn(move || {
        let mut bytes = 0;
        let fit = rest
            .iter()
            .take(MAX_QUEUES)
            .take_while(|queue| {
                bytes += queue.name.len();
                bytes <= MAX_QUEUE_BYTES
            })
            .count();
        let (now, later) = rest.split_at_checked(fit.max(1))?;
        rest = later;
        Some(now)
    })
}

/// Ask one home which builds were polled on its queues.
async fn find_polled(
    (channel, authorization): Peer,
    question: FindPolledBuildsRequest,
    queues: Vec<VersionTaskQueue>,
) -> Result<BTreeSet<BuildId>, Status> {
    let mut client = offer_client(channel);
    let mut polled = BTreeSet::new();
    for queues in requests(&queues) {
        let [
            workflow_task_queues,
            activity_task_queues,
            nexus_task_queues,
        ] = by_type(queues);
        let mut request = Request::new(FindPolledBuildsRequest {
            workflow_task_queues,
            activity_task_queues,
            nexus_task_queues,
            ..question.clone()
        });
        request
            .metadata_mut()
            .insert("authorization", authorization.clone());
        for position in client
            .find_polled_builds(request)
            .await?
            .into_inner()
            .polled
        {
            let build = question
                .build_ids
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
    let queues = typed([
        request.workflow_task_queues,
        request.activity_task_queues,
        request.nexus_task_queues,
    ])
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
