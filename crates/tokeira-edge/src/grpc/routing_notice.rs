//! Telling the other nodes that the routing of a namespace's task queues changed.
//!
//! Any node can store such a change, but the tasks that it concerns wait on the
//! homes of their queues. A home that isn't told keeps them for the old version
//! until a worker polls, or until it lets go of them and finds them again. A run's
//! owner that isn't told goes by the old routing for as long as it keeps what it
//! read. So every node hears of it. The notice names only the namespace: each node
//! reads the stored routing itself, and one that comes late or twice does no harm.
//!
//! In Temporal the deployment's workflow hands the change to each task queue's root
//! partition and tries again until that succeeds, and the other partitions wait for
//! it there (service/matching/matching_engine.go:2200-2350 and
//! service/matching/user_data_manager.go:294-350,579-663 @ v1.32.0). Here the change is
//! stored before anyone is told, and a node that can't be reached goes by it at its
//! next read. That is why the sender gives up after a few attempts.

use std::{collections::HashSet, sync::Arc, time::Duration};

use tokeira_proto::internal::runtime::FollowRoutingRequest;
use tokeira_runtime::TokeiraRuntime;
use tokeira_storage::RunRepository;
use tokeira_types::NamespaceId;
use tokio::task::JoinSet;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use super::{
    version_pollers::{ANSWER_TIMEOUT, Peer, RemotePollRecords},
    workflow_offer::offer_client,
};

#[cfg(test)]
#[path = "routing_notice_tests.rs"]
mod tests;

/// Exact route of the notice, behind the offer gate.
pub(super) const FOLLOW_PATH: &str =
    "/tokeira.internal.runtime.v1.WorkflowTaskDispatch/FollowRouting";

/// How often one node is told. A node that restarts between two attempts holds
/// nothing to correct.
const ATTEMPTS: usize = 3;

/// The pause before nodes that didn't answer, or couldn't read the routing, are told
/// again. It gives their database or the connection time to recover.
const RETRY_DELAY: Duration = Duration::from_secs(1);

impl RemotePollRecords {
    /// Tell every other node of the placement, all at the same time, and tell those
    /// that don't answer or can't read the routing again. Each attempt goes by the
    /// placement of its time.
    pub(super) async fn tell_routing_changed(&self, namespace_id: NamespaceId) {
        let mut told = HashSet::new();
        for attempt in 1..=ATTEMPTS {
            let mut calls = JoinSet::new();
            let mut missed = false;
            for (node_id, address) in self.other_nodes() {
                if told.contains(&node_id) {
                    continue;
                }
                let peer = address.and_then(|address| self.call(&address));
                calls.spawn(async move {
                    let answer = match peer {
                        Ok(peer) => tokio::time::timeout(ANSWER_TIMEOUT, tell(peer, namespace_id))
                            .await
                            .unwrap_or_else(|_| {
                                Err(Status::deadline_exceeded("no answer in time"))
                            }),
                        Err(status) => Err(status),
                    };
                    (node_id, answer)
                });
            }
            while let Some(done) = calls.join_next().await {
                let (node_id, answer) = done.expect("telling a node neither panics nor is aborted");
                match answer {
                    Ok(()) => {
                        told.insert(node_id);
                    }
                    Err(status) => {
                        missed = true;
                        tracing::warn!(
                            node = %node_id.0,
                            %status,
                            attempt,
                            "a node was not told that a namespace's routing changed"
                        );
                    }
                }
            }
            if !missed {
                return;
            }
            if attempt < ATTEMPTS {
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }
}

async fn tell((channel, authorization): Peer, namespace_id: NamespaceId) -> Result<(), Status> {
    let mut request = Request::new(FollowRoutingRequest {
        namespace_id: namespace_id.0.as_bytes().to_vec(),
    });
    request
        .metadata_mut()
        .insert("authorization", authorization);
    match offer_client(channel).follow_routing(request).await {
        // A node of an earlier release. It follows as it always did, by its own reads.
        Err(status) if status.code() == Code::Unimplemented => Ok(()),
        // The node's own gate ended the call, but not what the notice began there.
        // Another notice would only have it read the routing once more. A node that
        // says nothing at all is the caller's to give up on.
        Err(status) if status.code() == Code::DeadlineExceeded => Ok(()),
        answer => answer.map(|_| ()),
    }
}

/// Follow a change that another node stored. The sender tells this node again if
/// the routing can't be read now.
///
/// The runtime owns the work, because the offer gate drops this call after half a
/// second. The sender then takes the node as told, so the tasks that wait here must
/// still move once a slow read has ended.
pub(super) async fn accept<R: RunRepository + 'static>(
    runtime: &Arc<TokeiraRuntime<R>>,
    request: FollowRoutingRequest,
) -> Result<(), Status> {
    let namespace_id = Uuid::from_slice(&request.namespace_id)
        .map(NamespaceId)
        .map_err(|_| Status::invalid_argument("malformed notice of a routing change"))?;
    let runtime = runtime.clone();
    let shutdown = runtime.shutdown_handle();
    let cancel = shutdown.cancellation_token();
    let stopping = || Status::unavailable("this node is stopping");
    let following = shutdown.spawn(async move {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(stopping()),
            followed = runtime.follow_new_routing(namespace_id) => followed.map_err(|error| {
                tracing::warn!(?error, "failed to follow a routing change of another node");
                Status::unavailable("the new routing can't be read")
            }),
        }
    });
    following.await.unwrap_or_else(|_| Err(stopping()))
}
