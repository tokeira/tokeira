//! Route admitted observations and reads to one volatile registry per namespace.
//! Every peer reauthenticates the caller. Only the selected node touches its
//! store, including when a poll or shutdown carries the heartbeat.

use std::{
    collections::HashSet,
    future::Future,
    sync::{Arc, RwLock},
};

use http::HeaderMap;
use tokeira_proto::{
    enums::WorkerStatus,
    public::temporal::api::worker::v1::WorkerHeartbeat as WireHeartbeat,
    workflowservice::{
        RecordWorkerHeartbeatRequest, workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_types::{HeartbeatStore, NamespaceId, WorkerHeartbeat, WorkerInstanceKey};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};
use tonic::{Code, Request, Response, Status, codec::CompressionEncoding};

use super::{
    deadline::{DEADLINE_EXCEEDED_MESSAGE, call_deadline, grpc_timeout},
    peer_transport::{PeerChannel, PeerChannels, peer_metadata},
    workflow_offer::{MAX_OFFER_HANDLERS, OUTBOUND_TIMEOUT},
};
use crate::{
    EdgeRouter, RouteTarget,
    errors::{EdgeError, EdgeResult},
    grpc::errors::namespace_not_found_status,
    translate::nexus,
};

const FORWARDED: &str = "x-tokeira-worker-registry-forwarded";

/// A forwarded heartbeat must not repeat shutdown effects. The marker
/// conveys no authority because clients can supply it too.
pub(crate) fn observation_only(headers: &HeaderMap) -> bool {
    headers.contains_key(FORWARDED)
}

fn peer_deadline(headers: &HeaderMap) -> Instant {
    let now = Instant::now();
    let limit = now + OUTBOUND_TIMEOUT;
    call_deadline()
        .or_else(|| grpc_timeout(headers).and_then(|timeout| now.checked_add(timeout)))
        .map_or(limit, |caller| caller.min(limit))
}

/// Local observations and the placement view shared by all worker RPCs.
#[derive(Clone)]
pub(crate) struct Registry {
    router: Arc<dyn EdgeRouter>,
    /// Use the same channel pool as forwarded workflow replies.
    pub(crate) channels: Arc<PeerChannels>,
    store: Arc<dyn HeartbeatStore>,
    nexus_forwards: Arc<Semaphore>,
    // Matching retains a namespace bucket after the last worker leaves. An
    // empty bucket and a new owner that has seen no heartbeat give different
    // typed errors (service/matching/workers/registry_impl.go:98-115,169-181,202-205 @ v1.32.0).
    seen: Arc<RwLock<HashSet<NamespaceId>>>,
}

impl Registry {
    /// Namespace presence has the same lifetime as this node's store.
    pub(crate) fn new(router: Arc<dyn EdgeRouter>, store: Arc<dyn HeartbeatStore>) -> Self {
        Self {
            router,
            channels: Arc::default(),
            store,
            seen: Arc::default(),
            // One poll can start one unary peer call. Limit detached work to
            // the same concurrency as peer offers, independently of poll permits
            // (which can be unlimited or released as soon as a task arrives).
            nexus_forwards: Arc::new(Semaphore::new(MAX_OFFER_HANDLERS)),
        }
    }

    #[cfg(test)]
    pub(super) fn nexus_forward_slots(&self) -> &Semaphore {
        &self.nexus_forwards
    }

    /// Direct access is for local maintenance and fixtures only.
    pub(crate) fn store(&self) -> Arc<dyn HeartbeatStore> {
        self.store.clone()
    }

    /// Only a locally owned namespace can be answered without a peer.
    pub(crate) async fn peer(
        &self,
        namespace: NamespaceId,
        headers: &HeaderMap,
    ) -> Result<Option<RegistryPeer>, Status> {
        self.peer_until(namespace, headers, peer_deadline(headers))
            .await
    }

    async fn peer_until(
        &self,
        namespace: NamespaceId,
        headers: &HeaderMap,
        deadline: Instant,
    ) -> Result<Option<RegistryPeer>, Status> {
        let route = timeout_at(deadline, self.router.route_worker_registry(namespace))
            .await
            .map_err(|_| Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE))??;
        let RouteTarget::Remote { target } = route else {
            return Ok(None);
        };
        // Conflicting snapshots must never loop or silently read the old map.
        if headers.contains_key(FORWARDED) {
            return Err(Status::unavailable("worker registry owner changed"));
        }
        let client = WorkflowServiceClient::new(self.channels.get(&target)?)
            .max_decoding_message_size(usize::MAX)
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip);
        Ok(Some(RegistryPeer {
            client,
            metadata: peer_metadata(headers.clone()),
            deadline,
        }))
    }

    /// An observation forwarded through its original RPC cannot start a
    /// second poll, cancel a worker here or be forwarded a second time.
    pub(crate) async fn accept_forwarded(
        &self,
        namespace: NamespaceId,
        name: &str,
        wire: impl IntoIterator<Item = WireHeartbeat>,
        observations: Vec<WorkerHeartbeat>,
    ) -> EdgeResult<()> {
        if !matches!(
            self.router.route_worker_registry(namespace).await?,
            RouteTarget::Local
        ) {
            return Err(EdgeError::ServiceUnavailable(
                "worker registry owner changed".into(),
            ));
        }
        self.insert(namespace, name, wire, observations)
    }

    /// Publish only on the selected owner, after the whole batch passed admission.
    pub(crate) fn insert(
        &self,
        namespace: NamespaceId,
        name: &str,
        wire: impl IntoIterator<Item = WireHeartbeat>,
        observations: Vec<WorkerHeartbeat>,
    ) -> EdgeResult<()> {
        // A rejection by a peer (including permission denied) says nothing
        // about store health. Count only failures of the actual insertion.
        self.store.insert_batch(observations).map_err(|error| {
            tokeira_runtime::metrics::record_worker_heartbeat_rejected(name, "store_error");
            EdgeError::Internal(error.to_string())
        })?;
        self.seen
            .write()
            .expect("worker namespace map poisoned")
            .insert(namespace);
        for heartbeat in wire {
            let active = heartbeat.status != WorkerStatus::Shutdown as i32;
            let key = WorkerInstanceKey(heartbeat.worker_instance_key);
            tokeira_runtime::metrics::record_worker_heartbeat_accepted(namespace, &key);
            tokeira_runtime::metrics::record_worker_heartbeat_active(namespace, &key, active);
        }
        Ok(())
    }

    /// A Nexus heartbeat is independent of the poll, even when the owner
    /// cannot answer (service/frontend/workflow_handler.go:6306-6329 @ v1.32.0).
    pub(crate) fn observe_nexus(
        &self,
        headers: &HeaderMap,
        namespace: NamespaceId,
        poll: &mut nexus::PollNexusTaskQueueRequest,
        observations: Vec<WorkerHeartbeat>,
    ) {
        let wire = std::mem::take(&mut poll.worker_heartbeats);
        if self.router.routes_locally() {
            if let Err(error) = self.insert(namespace, &poll.namespace, wire, observations) {
                tracing::warn!(?error, "failed to record Nexus worker heartbeats");
            }
            return;
        }
        // Capture the absolute caller deadline before losing task-local state.
        // Reserve before spawning so even immediately rejected polls cannot
        // queue an unbounded number of futures behind a silent owner.
        let mut deadline = peer_deadline(headers);
        if let Some(caller) = poll.caller_deadline {
            deadline = deadline.min(caller);
        }
        let Ok(permit) = self.nexus_forwards.clone().try_acquire_owned() else {
            tracing::warn!(?namespace, "Nexus worker heartbeat forwarding at capacity");
            return;
        };
        // An owner that ignores the marker would treat a second poll as a
        // consumer and return a task to this detached sender. Use the insert
        // RPC even during rolling upgrades, as matching receives only the
        // observations (service/frontend/workflow_handler.go:6305-6326 @ v1.32.0).
        let request = RecordWorkerHeartbeatRequest {
            namespace: poll.namespace.clone(),
            identity: poll.worker_identity.clone(),
            worker_heartbeat: wire,
            ..Default::default()
        };
        let registry = self.clone();
        let headers = headers.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let record = async {
                if Instant::now() >= deadline {
                    return Err(Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE));
                }
                if let Some(peer) = registry.peer_until(namespace, &headers, deadline).await? {
                    peer.call(request, |mut client, request| async move {
                        client.record_worker_heartbeat(request).await
                    })
                    .await?;
                } else {
                    registry.insert(
                        namespace,
                        &request.namespace,
                        request.worker_heartbeat,
                        observations,
                    )?;
                }
                Ok::<_, Status>(())
            };
            if let Err(error) = record.await {
                tracing::warn!(
                    ?error,
                    ?namespace,
                    "failed to record Nexus worker heartbeats"
                );
            }
        });
    }

    /// Look up a key on the selected node, including a newly assigned owner.
    pub(crate) fn get(
        &self,
        namespace: NamespaceId,
        key: &WorkerInstanceKey,
    ) -> Result<WorkerHeartbeat, Status> {
        self.store
            .get_worker(&namespace, key)
            .map_err(|error| Status::internal(error.to_string()))?
            .ok_or_else(|| {
                if self
                    .seen
                    .read()
                    .expect("worker namespace map poisoned")
                    .contains(&namespace)
                {
                    Status::not_found(format!("Worker {} not found", key.0))
                } else {
                    namespace_not_found_status(namespace.0.to_string())
                }
            })
    }
}

/// A single authenticated hop. It cannot outlive the caller's remaining budget.
pub(crate) struct RegistryPeer {
    client: WorkflowServiceClient<PeerChannel>,
    metadata: tonic::metadata::MetadataMap,
    deadline: Instant,
}

impl RegistryPeer {
    /// Return the owner's response or error without consulting another registry
    /// (service/frontend/workflow_handler.go:7394-7413,7419-7436,7522-7540 @ v1.32.0).
    pub(crate) async fn call<T, R, F>(
        self,
        message: T,
        send: impl FnOnce(WorkflowServiceClient<PeerChannel>, Request<T>) -> F,
    ) -> Result<Response<R>, Status>
    where
        F: Future<Output = Result<Response<R>, Status>>,
    {
        if Instant::now() >= self.deadline {
            return Err(Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE));
        }
        let mut request = Request::new(message);
        *request.metadata_mut() = self.metadata;
        request
            .metadata_mut()
            .insert(FORWARDED, tonic::metadata::MetadataValue::from_static("1"));
        request.set_timeout(self.deadline.saturating_duration_since(Instant::now()));
        let response = tokio::time::timeout_at(self.deadline, send(self.client, request))
            .await
            .map_err(|_| Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE))?
            .map_err(|status| {
                // A reused channel can finish an earlier dial while this call
                // still has time. Distinguish transport failure from a query
                // that matching itself rejected with UNKNOWN.
                if std::error::Error::source(&status).is_some() {
                    if Instant::now() >= self.deadline {
                        return Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE);
                    }
                    if status.code() == Code::Unknown {
                        return Status::unavailable("worker registry owner unreachable");
                    }
                }
                super::workflow_service::WorkflowServiceGrpc::forwarded_peer_error(status)
            })?;
        // The public listener negotiates its own compression and framing.
        Ok(Response::new(response.into_inner()))
    }
}
