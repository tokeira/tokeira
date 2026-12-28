//! Authenticated internal forwarding of a matched workflow-task incarnation.
//!
//! The queue owner forwards the admitted poll's credentials and exact worker
//! target. The execution owner authenticates and authorizes them again before
//! entering its serving gate. No endpoint accepts arbitrary kernel commands.

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use http::HeaderMap;
use prost::Message as _;
use tokeira_proto::{
    internal::runtime::{
        FindPolledBuildsRequest, FindPolledBuildsResponse, FollowRoutingRequest,
        FollowRoutingResponse, OfferWorkflowTaskRequest, OfferWorkflowTaskResponse,
        ReadVersionQueuesRequest, ReadVersionQueuesResponse, ReleaseStickyQueueRequest,
        ReleaseStickyQueueResponse, StartWorkflowTaskRequest, StartWorkflowTaskResponse,
        workflow_task_dispatch_client::WorkflowTaskDispatchClient,
        workflow_task_dispatch_server::{WorkflowTaskDispatch, WorkflowTaskDispatchServer},
    },
    public::temporal::api::{
        protocol::v1::{Message as WireProtocolMessage, message::SequencingId},
        query::v1::WorkflowQuery,
    },
};
use tokeira_runtime::{
    StartedWorkflowTask, TokeiraRuntime, WorkflowOfferMoved, WorkflowOfferRejected,
    WorkflowTaskStarter,
};
use tokeira_storage::{DispatchableWorkflowTask, RunRepository};
use tokeira_types::{
    BuildId, DeploymentId, LogicalTaskSeq, QueueKey, RunKey, ShardId, TaskKind, TaskQueueName,
    WorkerIdentity, WorkerTaskClass,
};
use tonic::{Code, Request, Response, Status, metadata::MetadataValue};

use crate::{
    Action, EdgeInterceptors, ProtocolMessageDto, RoutingCache, WorkflowQueryDto,
    grpc::metadata::metadata_to_header_map, interceptors::normalize_worker_poll_target,
    workflow_service::resolved_namespace_id,
};

const MAX_START_REQUEST_BYTES: usize = 64 * 1024;
// common/rpc/grpc.go @ v1.31.0 uses 128 MiB for internode receives.
const MAX_START_RESPONSE_BYTES: usize = 128 * 1024 * 1024;
// Start metadata contains bounded identifiers and scalar coordinates, never
// history or payloads. Reserve ample room beyond the 64 KiB admitted request.
const START_METADATA_RESERVE: usize = 4 * 1024 * 1024;

/// Only transport payloads cross homes; completion channels remain on the
/// execution owner, where public workflow-task reply forwarding returns the
/// worker's response.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct WorkflowTaskDecorations {
    pub(crate) queries: HashMap<String, WorkflowQueryDto>,
    pub(crate) messages: Vec<ProtocolMessageDto>,
}

/// The run's waiting queries that a workflow task carries, by ID: those that ask for
/// no event after `barrier`, the last one that the task's worker sees.
///
/// The worker gets copies. The queries stay with the runtime until the task ends, so
/// a lost task or a lost reply takes none of them along.
pub(crate) fn queries_for_task(
    queries: Vec<tokeira_runtime::BufferedQueryTransport>,
    barrier: i64,
) -> HashMap<String, WorkflowQueryDto> {
    queries
        .into_iter()
        .filter(|query| query.required_barrier <= barrier)
        .map(|query| {
            (
                query.query_id,
                WorkflowQueryDto {
                    query_type: query.query_type,
                    query_args: query.query_args,
                },
            )
        })
        .collect()
}

impl WorkflowTaskDecorations {
    fn encode_proto(&self) -> Vec<u8> {
        tokeira_proto::workflowservice::PollWorkflowTaskQueueResponse {
            queries: self
                .queries
                .iter()
                .map(|(id, query)| {
                    (
                        id.clone(),
                        WorkflowQuery {
                            query_type: query.query_type.clone(),
                            query_args: Some(
                                tokeira_proto::conversions::common::payloads_from_domain(
                                    &query.query_args,
                                ),
                            ),
                            ..Default::default()
                        },
                    )
                })
                .collect(),
            messages: self
                .messages
                .iter()
                .map(|message| WireProtocolMessage {
                    id: message.id.clone(),
                    protocol_instance_id: message.protocol_instance_id.clone(),
                    body: Some(
                        prost_types::Any::decode(message.body.as_slice())
                            .expect("server-authored update Any"),
                    ),
                    sequencing_id: message.sequencing_event_id.map(SequencingId::EventId),
                })
                .collect(),
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn decode_proto(bytes: &[u8]) -> Result<Self> {
        let wire = tokeira_proto::workflowservice::PollWorkflowTaskQueueResponse::decode(bytes)?;
        Ok(Self {
            queries: wire
                .queries
                .into_iter()
                .map(|(id, query)| {
                    (
                        id,
                        WorkflowQueryDto {
                            query_type: query.query_type,
                            query_args: query
                                .query_args
                                .as_ref()
                                .map(tokeira_proto::conversions::common::payloads_to_domain)
                                .unwrap_or_default(),
                        },
                    )
                })
                .collect(),
            messages: wire
                .messages
                .into_iter()
                .map(|message| ProtocolMessageDto {
                    id: message.id,
                    protocol_instance_id: message.protocol_instance_id,
                    body: message
                        .body
                        .map(|body| body.encode_to_vec())
                        .unwrap_or_default(),
                    sequencing_event_id: match message.sequencing_id {
                        Some(SequencingId::EventId(id)) => Some(id),
                        _ => None,
                    },
                })
                .collect(),
        })
    }
}

/// The protocol message that delivers an update's request to the worker,
/// sequenced at `event_id`. v1.32.0 keeps the request it admitted whole and
/// sends that request as the message body (`Update.Admit` and `Update.Send`,
/// `service/history/workflow/update/update.go:320-352, 563-591 @ v1.32.0`).
/// The body is the rendering the accepted event's `accepted_request` uses, so
/// the worker receives the request an SDK later rebuilds from history.
pub(crate) fn update_message(
    update: &tokeira_runtime::AdmittedUpdateRequest,
    event_id: i64,
) -> ProtocolMessageDto {
    let request = crate::translate::history_serializer::update_request_to_proto(update);
    ProtocolMessageDto {
        id: format!("{}/request", update.update_id),
        protocol_instance_id: update.update_id.clone(),
        body: prost_types::Any {
            type_url: "type.googleapis.com/temporal.api.update.v1.Request".into(),
            value: request.encode_to_vec(),
        }
        .encode_to_vec(),
        sequencing_event_id: Some(event_id),
    }
}

/// Request-local authorization material; never stored with offers or run state.
#[derive(Clone)]
pub(crate) struct ForwardedPoll {
    pub(crate) headers: HeaderMap,
    pub(crate) namespace: String,
    pub(crate) sticky: bool,
    pub(crate) normal_task_queue: Option<String>,
    pub(crate) scoped_versioned: bool,
    pub(crate) decorations: Arc<Mutex<Option<WorkflowTaskDecorations>>>,
}

tokio::task_local! {
    pub(crate) static FORWARDED_POLL: ForwardedPoll;
}

/// Uses the same controller snapshot as edge routing to locate the execution
/// owner. A stale route retries within the original poll deadline while the
/// shared subscription obtains a fresh route.
#[derive(Debug)]
pub struct RemoteWorkflowTaskStarter {
    cache: Arc<RoutingCache>,
    channels: super::peer_transport::PeerChannels,
}

impl RemoteWorkflowTaskStarter {
    /// Construct from the engine's shared, continuously refreshed routing cache.
    pub fn new(cache: Arc<RoutingCache>) -> Self {
        Self {
            cache,
            channels: Default::default(),
        }
    }

    /// Reach execution owners through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: super::peer_transport::PeerConnector) -> Self {
        self.channels = super::peer_transport::PeerChannels::with_connector(connector);
        self
    }
}

#[async_trait]
impl WorkflowTaskStarter for RemoteWorkflowTaskStarter {
    async fn start(
        &self,
        home: ShardId,
        offered: DispatchableWorkflowTask,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        let context = FORWARDED_POLL
            .try_with(Clone::clone)
            .map_err(|_| anyhow!("remote workflow start requires an authorized poll context"))?;
        let snapshot = self.cache.snapshot();
        let owner = snapshot.lookup_bundle_owner(home).ok_or_else(|| {
            tokeira_runtime::RetryableWorkflowTaskStart(
                "workflow execution home has no route".into(),
            )
        })?;
        let endpoint = snapshot
            .lookup_node_endpoint(owner.node_id)
            .ok_or_else(|| {
                tokeira_runtime::RetryableWorkflowTaskStart(
                    "workflow execution owner has no endpoint".into(),
                )
            })?;
        let channel = self.channels.get(&endpoint.as_authority())?;
        let mut client = WorkflowTaskDispatchClient::new(channel)
            .max_decoding_message_size(MAX_START_RESPONSE_BYTES)
            .max_encoding_message_size(MAX_START_REQUEST_BYTES);
        let mut request = Request::new(StartWorkflowTaskRequest {
            run_key: offered.run_key.0.as_bytes().to_vec(),
            logical_seq: offered.logical_seq.0,
            namespace: context.namespace,
            task_queue: offered.queue.task_queue.0,
            deployment: offered.queue.deployment.map(|value| value.0),
            build_id: offered.queue.build_id.map(|value| value.0),
            worker_identity: worker.0,
            sticky: context.sticky,
            normal_task_queue: context.normal_task_queue,
            scoped_versioned: context.scoped_versioned,
        });
        if request.get_ref().encoded_len() > MAX_START_REQUEST_BYTES {
            return Err(Status::resource_exhausted(
                "internal workflow-start request exceeds 64 KiB",
            )
            .into());
        }
        *request.metadata_mut() = super::peer_transport::start_metadata(context.headers);
        let response = receive_start_response(client.start_workflow_task(request)).await?;
        let started = serde_json::from_slice(&response.started_task_json)?;
        let decorations = WorkflowTaskDecorations::decode_proto(&response.decorations_proto)?;
        *context
            .decorations
            .lock()
            .expect("forwarded decorations lock poisoned") = Some(decorations);
        Ok(started)
    }
}

async fn receive_start_response(
    call: impl std::future::Future<
        Output = std::result::Result<Response<StartWorkflowTaskResponse>, Status>,
    >,
) -> Result<StartWorkflowTaskResponse> {
    // Keep the peer-attempt timeout distinct from a caller's cancellation.
    // Forwarding grpc-timeout can collapse both to Cancelled in tonic. The
    // runtime owns the original long-poll deadline around all attempts.
    let result = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .map_err(|_| {
            tokeira_runtime::RetryableWorkflowTaskStart("owner attempt timed out".into())
        })?;
    match result {
        Ok(response) => Ok(response.into_inner()),
        Err(status)
            if status.code() == Code::NotFound
                && status.metadata().contains_key(STALE_OFFER_HEADER) =>
        {
            // The poller's queue home keeps the obsolete-build refusal so its
            // discovery stops admitting the task there again.
            if status
                .metadata()
                .get(STALE_OFFER_HEADER)
                .is_some_and(|value| value == OBSOLETE_BUILD_OFFER)
            {
                return Err(tokeira_runtime::KernelRejected(
                    tokeira_kernel::Reject::ObsoleteDispatchBuildId,
                )
                .into());
            }
            if status
                .metadata()
                .get(STALE_OFFER_HEADER)
                .is_some_and(|value| value == MOVED_OFFER)
            {
                return Err(WorkflowOfferMoved.into());
            }
            Err(WorkflowOfferRejected.into())
        }
        Err(status)
            if matches!(
                status.code(),
                Code::Unavailable
                    | Code::DeadlineExceeded
                    | Code::NotFound
                    | Code::Internal
                    | Code::Unknown
                    | Code::DataLoss
            ) =>
        {
            Err(tokeira_runtime::RetryableWorkflowTaskStart(status.to_string()).into())
        }
        Err(status) => Err(status.into()),
    }
}

fn forwarded_start_error(error: anyhow::Error) -> Status {
    if error.is::<WorkflowOfferRejected>() {
        return stale_offer_status();
    }
    if error.is::<WorkflowOfferMoved>() {
        return refused_offer_status(MOVED_OFFER);
    }
    if let Some(rejected) = error.downcast_ref::<tokeira_runtime::KernelRejected>() {
        match rejected.0 {
            tokeira_kernel::Reject::MissingRun
            | tokeira_kernel::Reject::RunClosed(_)
            | tokeira_kernel::Reject::NoPendingWorkflowTask
            | tokeira_kernel::Reject::WorkflowPaused
            | tokeira_kernel::Reject::WorkflowTaskSeqMismatch { .. }
            | tokeira_kernel::Reject::WorkflowTaskAlreadyStarted { .. } => {
                return stale_offer_status();
            }
            // The forwarding matcher drops it like any superseded offer
            // (service/matching/matching_engine.go:809-819 @ v1.32.0).
            tokeira_kernel::Reject::ObsoleteDispatchBuildId => {
                return refused_offer_status(OBSOLETE_BUILD_OFFER);
            }
            // service/history/workflow/mutable_state_impl.go:9756-9759 @ v1.32.0
            tokeira_kernel::Reject::DeploymentAlreadyEffective => {
                return Status::internal(rejected.0.to_string());
            }
            _ => {}
        }
    }
    Status::unavailable(error.to_string())
}

/// Marks a forwarded start the owner refused for good. Any value means a
/// stale offer, so a receiver that knows only presence still drops the task.
const STALE_OFFER_HEADER: &str = "x-tokeira-stale-workflow-offer";

/// The header's value for a start refused because the queue's build is not
/// the run's build.
const OBSOLETE_BUILD_OFFER: &str = "obsolete-build";

/// The header's value for a start refused because the task belongs to another
/// version by now. The queue's home offers it there.
const MOVED_OFFER: &str = "moved";

fn stale_offer_status() -> Status {
    refused_offer_status("1")
}

fn refused_offer_status(reason: &'static str) -> Status {
    let mut status = Status::not_found("workflow offer is no longer startable");
    status
        .metadata_mut()
        .insert(STALE_OFFER_HEADER, MetadataValue::from_static(reason));
    status
}

/// The internal service retains the public poll's authorization contract while
/// committing only on a locally serving execution home.
pub struct WorkflowTaskDispatchGrpc<R> {
    runtime: Arc<TokeiraRuntime<R>>,
    interceptors: Arc<EdgeInterceptors>,
    attachment_limit: usize,
    peer: Option<Arc<super::workflow_offer::PeerOfferEndpoint>>,
}

impl<R> fmt::Debug for WorkflowTaskDispatchGrpc<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkflowTaskDispatchGrpc")
            .finish_non_exhaustive()
    }
}
impl<R> Clone for WorkflowTaskDispatchGrpc<R> {
    fn clone(&self) -> Self {
        Self {
            runtime: self.runtime.clone(),
            interceptors: self.interceptors.clone(),
            attachment_limit: self.attachment_limit,
            peer: self.peer.clone(),
        }
    }
}
impl<R: RunRepository + 'static> WorkflowTaskDispatchGrpc<R> {
    /// Construct around the public edge's runtime and interceptors.
    pub fn new(runtime: Arc<TokeiraRuntime<R>>, interceptors: Arc<EdgeInterceptors>) -> Self {
        Self {
            runtime,
            interceptors,
            attachment_limit: MAX_START_RESPONSE_BYTES - START_METADATA_RESERVE,
            peer: None,
        }
    }
    /// Bound the input envelope before protobuf decoding; no history is accepted.
    pub fn into_service(
        self,
    ) -> super::workflow_offer::OfferGate<WorkflowTaskDispatchServer<Self>> {
        let peer = self.peer.clone();
        super::workflow_offer::OfferGate::new(
            WorkflowTaskDispatchServer::new(self)
                .max_decoding_message_size(MAX_START_REQUEST_BYTES)
                .max_encoding_message_size(MAX_START_RESPONSE_BYTES),
            peer,
        )
    }

    /// Install only after peer-capable startup has validated protected material.
    pub fn with_peer(
        mut self,
        peer: Option<Arc<super::workflow_offer::PeerOfferEndpoint>>,
    ) -> Self {
        self.peer = peer;
        self
    }
}

#[tonic::async_trait]
impl<R: RunRepository + 'static> WorkflowTaskDispatch for WorkflowTaskDispatchGrpc<R> {
    async fn offer_workflow_task(
        &self,
        request: Request<OfferWorkflowTaskRequest>,
    ) -> std::result::Result<Response<OfferWorkflowTaskResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        let deadline = tokio::time::Instant::now() + super::workflow_offer::OFFER_TIMEOUT;
        let destination = ShardId(request.get_ref().destination_home);
        let offer = super::workflow_offer::delivery::decode(request.get_ref())?;
        let outcome = tokio::time::timeout_at(
            deadline,
            self.runtime
                .admit_pushed_workflow_offer(&offer, destination),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("workflow offer deadline exceeded"))?
        .map_err(super::workflow_offer::delivery::status)?;
        Ok(Response::new(super::workflow_offer::delivery::response(
            outcome,
        )))
    }

    async fn find_polled_builds(
        &self,
        request: Request<FindPolledBuildsRequest>,
    ) -> std::result::Result<Response<FindPolledBuildsResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        super::version_pollers::answer(&self.runtime, request.into_inner()).map(Response::new)
    }

    async fn read_version_queues(
        &self,
        request: Request<ReadVersionQueuesRequest>,
    ) -> std::result::Result<Response<ReadVersionQueuesResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        super::version_stats::answer(&self.runtime, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn release_sticky_queue(
        &self,
        request: Request<ReleaseStickyQueueRequest>,
    ) -> std::result::Result<Response<ReleaseStickyQueueResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        super::sticky_release::accept(&self.runtime.broker(), request.into_inner()).await?;
        Ok(Response::new(ReleaseStickyQueueResponse {}))
    }

    async fn follow_routing(
        &self,
        request: Request<FollowRoutingRequest>,
    ) -> std::result::Result<Response<FollowRoutingResponse>, Status> {
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        super::routing_notice::accept(&self.runtime, request.into_inner()).await?;
        Ok(Response::new(FollowRoutingResponse {}))
    }

    async fn start_workflow_task(
        &self,
        request: Request<StartWorkflowTaskRequest>,
    ) -> std::result::Result<Response<StartWorkflowTaskResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let body = request.get_ref();
        let context = self
            .interceptors
            .begin_worker_preflight(
                &headers,
                Some(&body.namespace),
                Action::PollWorkflowTaskQueue,
                false,
            )
            .await?;
        self.interceptors
            .authorize_worker_target(
                &context,
                Action::PollWorkflowTaskQueue,
                normalize_worker_poll_target(
                    &body.task_queue,
                    body.normal_task_queue.as_deref(),
                    body.sticky,
                    body.scoped_versioned,
                    body.deployment.as_deref(),
                    body.build_id.as_deref(),
                    WorkerTaskClass::Workflow,
                ),
            )
            .await?;
        let stamp = super::peer_transport::poll_stamp(request.metadata())?;
        let request = request.into_inner();
        let namespace_id = resolved_namespace_id(&context, &request.namespace)?;
        let run_key = RunKey(
            uuid::Uuid::from_slice(&request.run_key)
                .map_err(|_| Status::invalid_argument("run_key must be a UUID"))?,
        );
        let prepared = self
            .runtime
            .prepare_workflow_start(run_key)
            .await
            .map_err(|error| {
                if error.is::<tokeira_runtime::KernelRejected>() {
                    stale_offer_status()
                } else {
                    Status::unavailable("workflow state could not be loaded")
                }
            })?;
        let state = prepared.state();
        if state.namespace_id != namespace_id {
            return Err(stale_offer_status());
        }
        if request.sticky {
            // Sticky policy uses the supplied normal queue. Bind that coordinate
            // to authority before trusting the authorization decision above.
            if request
                .normal_task_queue
                .as_deref()
                .is_some_and(|normal| normal != state.task_queue.0)
            {
                return Err(stale_offer_status());
            }
            self.interceptors
                .authorize_worker_target(
                    &context,
                    Action::PollWorkflowTaskQueue,
                    normalize_worker_poll_target(
                        &request.task_queue,
                        Some(&state.task_queue.0),
                        true,
                        request.scoped_versioned,
                        request.deployment.as_deref(),
                        request.build_id.as_deref(),
                        WorkerTaskClass::Workflow,
                    ),
                )
                .await?;
        }
        // Freeze transport payloads before the commit. New admissions cannot
        // enlarge this response; they remain unsent for a later task. Queries
        // retain their sender and payload until a worker actually answers.
        let updates = prepared.updates();
        let queries = self.runtime.buffered_queries().snapshot(run_key);
        // The only variable metadata comes from immutable run coordinates and
        // this request. Six bytes per source byte bounds JSON escaping, with
        // repeated queue fields included. Refuse even malformed restored state
        // before starting, rather than trusting only public admission limits.
        let metadata_bound = request
            .encoded_len()
            .saturating_mul(6)
            .saturating_add(state.workflow_id.0.len().saturating_mul(6))
            .saturating_add(state.task_queue.0.len().saturating_mul(12))
            .saturating_add(16 * 1024);
        if metadata_bound > START_METADATA_RESERVE {
            return Err(Status::resource_exhausted(
                "internal workflow-start metadata exceeds reserved envelope space",
            ));
        }
        let mut decorations = WorkflowTaskDecorations {
            queries: queries_for_task(queries.clone(), i64::MAX),
            messages: updates
                .iter()
                .map(|update| update_message(update, i64::MAX))
                .collect(),
        };
        let attachment_bytes = decorations.encode_proto().len();
        // Account for both protobuf byte fields and their length prefixes too.
        // The metadata bound includes all JSON escaping and start-only fields.
        if attachment_bytes > self.attachment_limit
            || metadata_bound
                .saturating_add(attachment_bytes)
                .saturating_add(20)
                > MAX_START_RESPONSE_BYTES
        {
            return Err(Status::resource_exhausted(
                "internal workflow-start attachments exceed the 128 MiB envelope",
            ));
        }
        let worker = WorkerIdentity(request.worker_identity);
        let task = DispatchableWorkflowTask {
            run_key,
            logical_seq: LogicalTaskSeq(request.logical_seq),
            queue: QueueKey {
                namespace_id,
                task_queue: TaskQueueName(request.task_queue),
                task_kind: TaskKind::Workflow,
                deployment: request.deployment.map(DeploymentId),
                build_id: request.build_id.map(BuildId),
            },
            sticky_preferred: request.sticky.then(|| worker.clone()),
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        let started = tokeira_runtime::scope_worker_stamp(
            stamp,
            self.runtime
                .start_prepared_workflow_task(prepared, task, worker),
        )
        .await
        .map_err(forwarded_start_error)?;
        // Match the immutable poll-history boundary, including a transient or
        // speculative suffix. Later events must not release queries early.
        let barrier = started
            .last_event_id_at_start
            .max(started.token.started_event_id);
        let delivered = self
            .runtime
            .update_registry()
            .take_task_updates(&started.token);
        decorations.messages.retain(|message| {
            delivered
                .iter()
                .any(|update| update.update_id == message.protocol_instance_id)
        });
        for message in &mut decorations.messages {
            message.sequencing_event_id = Some(started.token.started_event_id - 1);
        }
        decorations.queries = queries_for_task(queries, barrier);
        let response = StartWorkflowTaskResponse {
            started_task_json: serde_json::to_vec(&started)
                .map_err(|_| Status::internal("failed to encode workflow start"))?,
            decorations_proto: decorations.encode_proto(),
        };
        Ok(Response::new(response))
    }
}

#[cfg(test)]
#[path = "workflow_dispatch_read_baseline.rs"]
mod read_baseline;

#[cfg(test)]
#[path = "workflow_dispatch_prepared_tests.rs"]
mod prepared_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EdgeContext, EdgeError, EdgeResult, InMemoryNamespaceCache, NamespaceCache,
        ResolvedNamespace, WorkflowService, interceptors::Authenticator,
    };
    use std::{
        collections::BTreeMap,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tokeira_auth::{AuthPrincipal, Claims};
    use tokeira_proto::{
        enums::{CommandType, QueryResultType, WorkflowTaskFailedCause},
        public::temporal::api::{
            command::v1::{Command, ProtocolMessageCommandAttributes, command::Attributes},
            protocol::v1::Message as ProtocolMessage,
            query::v1::WorkflowQueryResult,
            update::v1::{Acceptance, Outcome, Response as UpdateResponse, outcome},
        },
        workflowservice::{
            RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskFailedRequest,
            workflow_service_server::WorkflowService as PublicWorkflowService,
        },
    };
    use tokeira_runtime::{LaneConfig, TimerScannerConfig, WorkflowTimeoutScannerConfig};
    use tokeira_storage::InMemoryStore;
    use tokeira_types::{
        BundleOwner, IncarnationId, NodeEndpoint, PlacementConfig, RoutingSnapshot, ShardEpoch,
    };
    use tokio_stream::wrappers::ReceiverStream;
    use tokio_util::sync::CancellationToken;

    #[derive(Default)]
    pub(super) struct WorkerAuth {
        authenticated: AtomicUsize,
        replies: Mutex<Vec<Action>>,
    }

    impl WorkerAuth {
        fn assert_reply(&self, expected: Action) {
            assert_eq!(
                std::mem::take(&mut *self.replies.lock().unwrap()),
                [expected]
            );
        }
    }
    #[async_trait]
    impl Authenticator for WorkerAuth {
        async fn authenticate(&self, headers: &HeaderMap) -> EdgeResult<Option<Claims>> {
            if headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                != Some("Bearer synthetic-worker")
            {
                return Err(EdgeError::Unauthorized("worker credential required".into()));
            }
            self.authenticated.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
        async fn authorize(
            &self,
            _claims: Option<&Claims>,
            action: Action,
            namespace: Option<&str>,
        ) -> EdgeResult<Option<AuthPrincipal>> {
            assert!(matches!(
                action,
                Action::PollWorkflowTaskQueue
                    | Action::RespondWorkflowTaskCompleted
                    | Action::RespondWorkflowTaskFailed
            ));
            assert_eq!(namespace, Some("default"));
            if action != Action::PollWorkflowTaskQueue {
                self.replies.lock().unwrap().push(action);
            }
            Ok(None)
        }
    }

    #[test]
    fn equal_transition_target_is_internal_on_both_start_paths() {
        let rejection =
            || tokeira_runtime::KernelRejected(tokeira_kernel::Reject::DeploymentAlreadyEffective);
        let forwarded = forwarded_start_error(anyhow::Error::new(rejection()));
        assert_eq!(forwarded.code(), tonic::Code::Internal);
        let local = Status::from(EdgeError::from(anyhow!(rejection().to_string())));
        assert_eq!(local.code(), tonic::Code::Internal);
    }

    // Matching drops a task on an obsolete build instead of retrying it, and
    // the poller's queue home must learn why
    // (service/matching/matching_engine.go:809-819 @ v1.32.0).
    #[tokio::test]
    async fn forwarded_obsolete_build_refusal_is_dropped_not_retried() {
        let status = forwarded_start_error(anyhow::Error::new(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::ObsoleteDispatchBuildId,
        )));
        assert_eq!(status.code(), Code::NotFound);
        let received = receive_start_response(std::future::ready(Err(status)))
            .await
            .unwrap_err();
        assert!(!received.is::<tokeira_runtime::RetryableWorkflowTaskStart>());
        assert_eq!(
            received
                .downcast_ref::<tokeira_runtime::KernelRejected>()
                .map(|rejected| &rejected.0),
            Some(&tokeira_kernel::Reject::ObsoleteDispatchBuildId)
        );
        let superseded = forwarded_start_error(anyhow::Error::new(
            tokeira_runtime::KernelRejected(tokeira_kernel::Reject::NoPendingWorkflowTask),
        ));
        let received = receive_start_response(std::future::ready(Err(superseded)))
            .await
            .unwrap_err();
        assert!(received.is::<WorkflowOfferRejected>());
        let moved = forwarded_start_error(WorkflowOfferMoved.into());
        // A home of 0.9.1 asks only whether a header of this name is there. It must
        // take the task for gone and not send the start again.
        assert_eq!(moved.code(), Code::NotFound);
        let known = moved.metadata().get("x-tokeira-stale-workflow-offer");
        assert!(known.is_some());
        let received = receive_start_response(std::future::ready(Err(moved)))
            .await
            .unwrap_err();
        assert!(received.is::<WorkflowOfferMoved>());
    }

    // The owner has let the shard go since the poll chose it. The poll has to
    // try again at the next owner instead of losing the task.
    #[tokio::test]
    async fn a_start_that_meets_a_moved_shard_is_retried() {
        let status = forwarded_start_error(anyhow::Error::new(tokeira_runtime::NotShardOwner {
            bundle_id: tokeira_types::ShardId(4),
            current_epoch: tokeira_types::ShardEpoch(9),
            current_owner_node_id: None,
        }));
        assert_eq!(status.code(), Code::Unavailable);
        let received = receive_start_response(std::future::ready(Err(status)))
            .await
            .unwrap_err();
        assert!(received.is::<tokeira_runtime::RetryableWorkflowTaskStart>());
    }

    /// Keeps each call waiting for its authorization, and tells when a call is there and
    /// when it is dropped.
    #[derive(Default)]
    struct StandsStill {
        entered: tokio::sync::Notify,
        dropped: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Authenticator for StandsStill {
        async fn authenticate(&self, _: &HeaderMap) -> EdgeResult<Option<Claims>> {
            Ok(None)
        }

        async fn authorize(
            &self,
            _: Option<&Claims>,
            _: Action,
            _: Option<&str>,
        ) -> EdgeResult<Option<AuthPrincipal>> {
            struct TellsWhenDropped(Arc<tokio::sync::Notify>);
            impl Drop for TellsWhenDropped {
                fn drop(&mut self) {
                    self.0.notify_one();
                }
            }
            let _call = TellsWhenDropped(self.dropped.clone());
            self.entered.notify_one();
            std::future::pending().await
        }
    }

    // A poll that goes away drops its call to the owner of the run. The owner's lane commits
    // no start that nobody waits for, but it sees only whether the handler of the call still
    // waits. So the handler has to end with the call.
    #[tokio::test]
    async fn a_start_ends_at_the_owner_with_the_call_that_asked_for_it() {
        // Less than the ten seconds after which a call that nobody drops ends by itself.
        const PATIENCE: Duration = Duration::from_secs(5);
        let owner = read_baseline::runtime(Arc::new(InMemoryStore::default()), "owner");
        let auth = Arc::new(StandsStill::default());
        let service = read_baseline::owner_service(owner.clone(), auth.clone()).await;
        let bound = "127.0.0.1:0".parse().unwrap();
        let incoming = tonic::transport::server::TcpIncoming::bind(bound).unwrap();
        let address = incoming.local_addr().unwrap();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service.into_service())
                .serve_with_incoming(incoming),
        );
        let placement = PlacementConfig {
            shard_count: 1,
            bundle_count: 1,
            partition_count: 1,
            hash_version: 1,
        };
        let node_id = IncarnationId(uuid::Uuid::new_v4());
        let epoch = ShardEpoch::ZERO;
        let mut routes = RoutingSnapshot::new(placement);
        let owners = &mut routes.execution_bundle_owners;
        owners.insert(ShardId(0), BundleOwner { node_id, epoch });
        let endpoint = NodeEndpoint {
            host: address.ip().to_string(),
            port: address.port(),
        };
        routes.node_endpoints.insert(node_id, endpoint);
        let cache = Arc::new(RoutingCache::new(placement));
        cache.replace_snapshot(routes);

        let offered = DispatchableWorkflowTask {
            run_key: RunKey(uuid::Uuid::new_v4()),
            logical_seq: LogicalTaskSeq::ONE,
            queue: QueueKey {
                namespace_id: ResolvedNamespace::default().namespace_id,
                task_queue: TaskQueueName("queue".into()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        let poll = ForwardedPoll {
            headers: HeaderMap::new(),
            namespace: "default".into(),
            sticky: false,
            normal_task_queue: None,
            scoped_versioned: false,
            decorations: Arc::new(Mutex::new(None)),
        };
        let call = tokio::spawn(FORWARDED_POLL.scope(poll, async move {
            let worker = WorkerIdentity("worker".into());
            let starter = RemoteWorkflowTaskStarter::new(cache);
            starter.start(ShardId(0), offered, worker).await
        }));
        let entered = tokio::time::timeout(PATIENCE, auth.entered.notified()).await;
        entered.expect("the call doesn't reach the owner");
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
        let dropped = tokio::time::timeout(PATIENCE, auth.dropped.notified()).await;
        dropped.expect("the owner goes on with the call");
        server.abort();
        read_baseline::stop(&owner).await;
    }

    #[tokio::test(start_paused = true)]
    async fn owner_attempt_timeout_and_namespace_miss_are_retryable_but_stale_offer_is_not() {
        let timeout = receive_start_response(std::future::pending())
            .await
            .unwrap_err();
        assert!(timeout.is::<tokeira_runtime::RetryableWorkflowTaskStart>());
        let missing_namespace = receive_start_response(std::future::ready(Err(Status::not_found(
            "namespace unavailable",
        ))))
        .await
        .unwrap_err();
        assert!(missing_namespace.is::<tokeira_runtime::RetryableWorkflowTaskStart>());
        let stale = receive_start_response(std::future::ready(Err(stale_offer_status())))
            .await
            .unwrap_err();
        assert!(stale.is::<WorkflowOfferRejected>());
        let cancelled = receive_start_response(std::future::ready(Err(Status::cancelled(
            "caller cancelled",
        ))))
        .await
        .unwrap_err();
        assert_eq!(
            cancelled.downcast_ref::<Status>().unwrap().code(),
            Code::Cancelled
        );
    }

    #[test]
    fn forwarded_poll_preserves_authentication_cancellation_and_capacity_statuses() {
        for code in [
            Code::Unauthenticated,
            Code::PermissionDenied,
            Code::Cancelled,
            Code::ResourceExhausted,
        ] {
            let original = Status::new(code, "owner decision");
            let public: Status = crate::EdgeError::from(anyhow::Error::from(original)).into();
            assert_eq!(public.code(), code);
            assert_eq!(public.message(), "owner decision");
        }
    }

    #[test]
    fn protobuf_attachments_carry_the_default_inflight_update_budget_and_query() {
        let updates: Vec<_> = (0..10)
            .map(|index| tokeira_runtime::AdmittedUpdateRequest {
                update_id: format!("update-{index}"),
                update_name: "handler".into(),
                identity: "worker".into(),
                input: Some(tokeira_types::Payloads(vec![tokeira_types::Payload::new(
                    vec![255; 2 * 1024 * 1024 - 1024],
                )])),
                ..Default::default()
            })
            .collect();
        let decorations = WorkflowTaskDecorations {
            messages: updates
                .iter()
                .map(|update| update_message(update, i64::MAX))
                .collect(),
            queries: HashMap::from([(
                "query".into(),
                WorkflowQueryDto {
                    query_type: "read".into(),
                    query_args: tokeira_types::Payloads(vec![tokeira_types::Payload::new(
                        vec![255; 2 * 1024 * 1024 - 1024],
                    )]),
                },
            )]),
        };
        let wire = decorations.encode_proto();
        assert!(wire.len() > 20 * 1024 * 1024);
        assert!(wire.len() < MAX_START_RESPONSE_BYTES - START_METADATA_RESERVE);
        let decoded = WorkflowTaskDecorations::decode_proto(&wire).unwrap();
        assert_eq!(decoded.messages, decorations.messages);
        assert_eq!(decoded.queries, decorations.queries);
    }

    #[derive(Debug)]
    struct AttachmentClock(time::OffsetDateTime);
    impl tokeira_clock::Clock for AttachmentClock {
        fn now(&self) -> time::OffsetDateTime {
            self.0
        }
    }

    #[tokio::test]
    async fn forwarded_start_and_replies_use_owner_waiters_and_reauthenticate() {
        forwarded_start_and_replies_case(2 * 1024 * 1024 - 1024, b"query-input".to_vec()).await;
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(100))]
        // Feature: queue-home-delivery, Property 9: binary query/update attachments retain owner waiters and completion/failure forwarding semantics.
        #[test]
        fn property_9_query_update_and_reply_routing(update_bytes in 0usize..4096, query_bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..256)) {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
                .block_on(forwarded_start_and_replies_case(update_bytes, query_bytes));
        }
    }

    async fn forwarded_start_and_replies_case(update_bytes: usize, query_bytes: Vec<u8>) {
        let clock: Arc<dyn tokeira_clock::Clock> = Arc::new(AttachmentClock(
            time::OffsetDateTime::from_unix_timestamp(2_000_000_000).unwrap(),
        ));
        let store = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
        let runtime = Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            store.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            Default::default(),
            1,
            "attachment-owner".into(),
            "127.0.0.1:0".into(),
            true,
            None,
            clock.clone(),
        ));
        let context = EdgeContext {
            request_id: crate::request_id::RequestId::new("forwarded-start"),
            claims: None,
            auth_principal: None,
            namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
            received_at: clock.now(),
            is_long_poll: false,
        };
        let request =
            crate::translate::to_internal::start_request(start_dto(), &context, clock.now())
                .unwrap();
        let key = request.run_key;
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let execution = tokeira_types::ExecutionRef {
            namespace_id: request.namespace_id,
            workflow_id: request.workflow_id.clone(),
            run_id: Some(request.run_id),
        };
        runtime.start_workflow(request).await.unwrap();
        runtime
            .update_workflow(
                execution.clone(),
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "owner-update".to_string(),
                    "update-handler".to_string(),
                    tokeira_types::Payloads(vec![tokeira_types::Payload::new(vec![
                        255;
                        update_bytes
                    ])]),
                ),
                tokeira_types::RequestContext::unattributed(clock.now()),
                time::Duration::seconds(30),
                tokeira_runtime::UpdateWaitPolicy::Admitted,
                64,
                false,
            )
            .await
            .unwrap();
        let update_reply = runtime.poll_workflow_update(
            execution,
            "owner-update".into(),
            tokeira_runtime::UpdateWaitPolicy::Completed,
            time::Duration::seconds(30),
        );
        tokio::pin!(update_reply);
        tokio::select! {
            biased;
            result = &mut update_reply => panic!("update completed before the worker replied: {result:?}"),
            () = std::future::ready(()) => {},
        }
        let query_reply = buffer_query(&runtime, key, 0, query_bytes.clone());
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        let auth = Arc::new(WorkerAuth::default());
        let interceptors = Arc::new(
            EdgeInterceptors::configured(namespaces.clone(), auth.clone(), false)
                .with_clock(clock.clone()),
        );
        let pending = crate::PendingQueryStore::default();
        let workflow_service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
            Arc::new(crate::grpc::runtime_adapter::RuntimeAdapter::new(
                runtime.clone(),
            )),
            Arc::new(crate::InMemoryExecutionResolver::new()),
            Arc::new(crate::EmptyVisibilityApi),
            store.clone(),
            Arc::new(crate::InMemoryOperatorApi::new("test", "test")),
            namespaces.clone(),
            interceptors.clone(),
            crate::PollerRegistry::default(),
            pending.clone(),
            runtime.buffered_queries(),
            runtime.broker(),
            crate::LongPollGate::new(None),
            Arc::new(crate::LocalOnlyRouter),
            crate::HistoryWaitRegistry::default(),
        );
        let public_service =
            crate::grpc::workflow_service::WorkflowServiceGrpc::new(workflow_service);
        let owner_reply_service = public_service.clone();
        let service = WorkflowTaskDispatchGrpc::new(runtime.clone(), interceptors.clone());
        let mut small_envelope_service = service.clone();
        small_envelope_service.attachment_limit = 1024;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let accepting = stop.clone();
        let (sockets, incoming) = tokio::sync::mpsc::channel(4);
        let accept = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accepting.cancelled() => break,
                    socket = listener.accept() => { if sockets.send(socket.map(|(socket, _)| socket)).await.is_err() { break; } }
                }
            }
        });
        let shutdown = stop.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service.into_service())
                .add_service(public_service.into_service())
                .serve_with_incoming_shutdown(ReceiverStream::new(incoming), shutdown.cancelled())
                .await
                .unwrap();
        });
        let placement = PlacementConfig {
            shard_count: 1,
            bundle_count: 1,
            partition_count: 1,
            hash_version: 1,
        };
        let cache = Arc::new(RoutingCache::new(placement));
        let node = IncarnationId(uuid::Uuid::new_v4());
        let mut snapshot = RoutingSnapshot::new(placement);
        snapshot.execution_bundle_owners.insert(
            ShardId(0),
            BundleOwner {
                node_id: node,
                epoch: ShardEpoch::ZERO,
            },
        );
        snapshot.node_endpoints.insert(
            node,
            NodeEndpoint {
                host: address.ip().to_string(),
                port: address.port(),
            },
        );
        cache.replace_snapshot(snapshot);
        let starter = RemoteWorkflowTaskStarter::new(cache.clone());
        let offer = DispatchableWorkflowTask {
            run_key: key,
            logical_seq: LogicalTaskSeq::ONE,
            queue,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        let mut forwarding = ForwardedPoll {
            headers: HeaderMap::new(),
            namespace: "default".into(),
            sticky: false,
            normal_task_queue: None,
            scoped_versioned: false,
            decorations: Arc::new(Mutex::new(None)),
        };
        let before = store.snapshot().await.unwrap();
        let rejected = FORWARDED_POLL
            .scope(
                forwarding.clone(),
                starter.start(ShardId(0), offer.clone(), WorkerIdentity("worker".into())),
            )
            .await
            .unwrap_err();
        assert_eq!(
            rejected.downcast_ref::<Status>().unwrap().code(),
            Code::Unauthenticated
        );
        assert_eq!(store.snapshot().await.unwrap(), before);
        forwarding.headers.insert(
            "authorization",
            http::HeaderValue::from_static("Bearer synthetic-worker"),
        );
        forwarding
            .headers
            .insert("grpc-encoding", "gzip".parse().unwrap());
        forwarding
            .headers
            .insert("grpc-accept-encoding", "gzip".parse().unwrap());
        let oversized_request = FORWARDED_POLL
            .scope(
                forwarding.clone(),
                starter.start(
                    ShardId(0),
                    offer.clone(),
                    WorkerIdentity("w".repeat(MAX_START_REQUEST_BYTES)),
                ),
            )
            .await
            .unwrap_err();
        let oversized_status = oversized_request.downcast_ref::<Status>().unwrap();
        assert_eq!(oversized_status.code(), Code::ResourceExhausted);
        let public_status: Status = crate::EdgeError::from(oversized_request).into();
        assert_eq!(public_status.code(), Code::ResourceExhausted);
        assert!(public_status.message().contains("64 KiB"));
        assert_eq!(store.snapshot().await.unwrap(), before);
        for mutate in 0..3 {
            let mut forged = offer.clone();
            let mut context = forwarding.clone();
            match mutate {
                0 => forged.queue.task_queue.0 = "another-authorized-queue".into(),
                1 => forged.queue.deployment = Some(DeploymentId("other-version".into())),
                _ => {
                    context.sticky = true;
                    context.normal_task_queue = Some("another-authorized-queue".into());
                }
            }
            let error = FORWARDED_POLL
                .scope(
                    context,
                    starter.start(ShardId(0), forged, WorkerIdentity("worker".into())),
                )
                .await
                .unwrap_err();
            assert!(error.is::<WorkflowOfferRejected>());
            assert_eq!(store.snapshot().await.unwrap(), before);
        }
        let started = FORWARDED_POLL
            .scope(
                forwarding.clone(),
                starter.start(ShardId(0), offer.clone(), WorkerIdentity("worker".into())),
            )
            .await
            .unwrap();
        assert_eq!(started.run_key, key);
        assert_eq!(started.token.shard_epoch, ShardEpoch::ZERO);
        let decorations = forwarding.decorations.lock().unwrap().take().unwrap();
        assert_eq!(decorations.messages.len(), 1);
        assert_eq!(decorations.messages[0].protocol_instance_id, "owner-update");
        let update_any = prost_types::Any::decode(decorations.messages[0].body.as_slice()).unwrap();
        let update_wire = tokeira_proto::public::temporal::api::update::v1::Request::decode(
            update_any.value.as_slice(),
        )
        .unwrap();
        assert_eq!(
            update_wire.input.unwrap().args.unwrap().payloads[0].data,
            vec![255; update_bytes]
        );
        assert!(runtime.pending_update_transports(key, false).is_empty());
        assert!(
            runtime
                .update_registry()
                .contains_registered_update(key, "owner-update")
        );
        assert_eq!(decorations.queries.len(), 1);
        let (query_id, query) = decorations.queries.into_iter().next().unwrap();
        assert_eq!(query.query_args.0[0].data, query_bytes);
        assert!(
            runtime.buffered_queries().has_buffered(key),
            "delivery must retain the query until answered"
        );
        // The bytes the forwarded start delivers, to which it bound the query.
        let token = crate::task_token::encode_workflow(
            started.token.clone(),
            offer.queue.namespace_id,
            &started.workflow_id.0,
            &started.run_id.0.to_string(),
        )
        .unwrap();
        let committed = store.snapshot().await.unwrap();
        let stale = FORWARDED_POLL
            .scope(
                forwarding.clone(),
                starter.start(ShardId(0), offer.clone(), WorkerIdentity("worker".into())),
            )
            .await
            .unwrap_err();
        assert!(stale.is::<WorkflowOfferRejected>());
        assert_eq!(store.snapshot().await.unwrap(), committed);
        assert_eq!(auth.authenticated.load(Ordering::SeqCst), 5);
        let queue_runtime = Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            store.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            Default::default(),
            1,
            "queue-owner".into(),
            "127.0.0.1:0".into(),
            false,
            None,
            clock.clone(),
        ));
        let ingress = Arc::new(WorkerAuth::default());
        let queue_service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
            Arc::new(crate::grpc::runtime_adapter::RuntimeAdapter::new(
                queue_runtime.clone(),
            )),
            Arc::new(crate::InMemoryExecutionResolver::new()),
            Arc::new(crate::EmptyVisibilityApi),
            store.clone(),
            Arc::new(crate::InMemoryOperatorApi::new("test", "test")),
            namespaces.clone(),
            Arc::new(
                EdgeInterceptors::configured(namespaces, ingress.clone(), false)
                    .with_clock(clock.clone()),
            ),
            crate::PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            queue_runtime.buffered_queries(),
            queue_runtime.broker(),
            crate::LongPollGate::new(None),
            Arc::new(crate::CacheBackedRouter::new(
                cache,
                IncarnationId::new(),
                |_| false,
            )),
            crate::HistoryWaitRegistry::default(),
        );
        let queue_service = crate::grpc::workflow_service::WorkflowServiceGrpc::new(queue_service);
        let completion = owner_completion(token, query_id, started.token.started_event_id - 1);
        let unanswered = completion.clone();
        let error = queue_service
            .respond_workflow_task_completed(Request::new(completion.clone()))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unauthenticated);
        assert_eq!(store.snapshot().await.unwrap(), committed);
        let mut looping = authorized_reply(completion.clone());
        looping
            .metadata_mut()
            .insert("x-tokeira-workflow-reply-forwarded", "1".parse().unwrap());
        let error = queue_service
            .respond_workflow_task_completed(looping)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(store.snapshot().await.unwrap(), committed);
        ingress.assert_reply(Action::RespondWorkflowTaskCompleted);
        assert!(auth.replies.lock().unwrap().is_empty());
        let response = queue_service
            .respond_workflow_task_completed(authorized_reply(completion.clone()))
            .await
            .unwrap();
        ingress.assert_reply(Action::RespondWorkflowTaskCompleted);
        auth.assert_reply(Action::RespondWorkflowTaskCompleted);
        assert!(!response.metadata().contains_key("grpc-encoding"));
        assert!(!response.metadata().contains_key("content-length"));
        let local_stale = owner_reply_service
            .respond_workflow_task_completed(authorized_reply(completion.clone()))
            .await
            .unwrap_err();
        auth.assert_reply(Action::RespondWorkflowTaskCompleted);
        let stale = queue_service
            .respond_workflow_task_completed(authorized_reply(completion))
            .await
            .unwrap_err();
        ingress.assert_reply(Action::RespondWorkflowTaskCompleted);
        auth.assert_reply(Action::RespondWorkflowTaskCompleted);
        assert_eq!(stale.code(), Code::NotFound);
        assert_eq!(stale.code(), local_stale.code());
        assert_eq!(stale.message(), local_stale.message());
        assert_eq!(stale.message(), "Workflow task not found.");
        assert!(!stale.metadata().contains_key("grpc-encoding"));
        assert!(matches!(
            query_reply.await.unwrap().unwrap(),
            tokeira_runtime::QueryResult::Completed { .. }
        ));
        let update = update_reply.await.unwrap();
        assert_eq!(
            update.stage,
            tokeira_runtime::UpdateLifecycleStage::Completed
        );
        assert!(matches!(
            update.outcome,
            Some(tokeira_runtime::UpdateOutcome::Completed { .. })
        ));
        let history = store.read_history_to_end(key, 0).await.unwrap();
        assert!(
            history.iter().any(|event| matches!(
                event.kind,
                tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. }
            )),
            "owner history: {history:#?}"
        );
        let mut future_dto = start_dto();
        future_dto.workflow_id = "future-query-barrier".into();
        let future_request =
            crate::translate::to_internal::start_request(future_dto, &context, clock.now())
                .unwrap();
        let future_key = future_request.run_key;
        runtime.start_workflow(future_request).await.unwrap();
        let _future_reply = buffer_query(&runtime, future_key, i64::MAX, Vec::new());
        let mut future_offer = offer.clone();
        future_offer.run_key = future_key;
        let future_started = FORWARDED_POLL
            .scope(
                forwarding.clone(),
                starter.start(ShardId(0), future_offer, WorkerIdentity("worker".into())),
            )
            .await
            .unwrap();
        assert!(
            forwarding
                .decorations
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .queries
                .is_empty()
        );
        assert!(
            runtime.buffered_queries().has_buffered(future_key),
            "future barrier stays on owner"
        );
        queue_service
            .respond_workflow_task_failed(authorized_reply(RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                task_token: crate::task_token::encode_workflow(
                    future_started.token,
                    offer.queue.namespace_id,
                    &future_started.workflow_id.0,
                    &future_started.run_id.0.to_string(),
                )
                .unwrap(),
                cause: WorkflowTaskFailedCause::UnhandledCommand as i32,
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap();
        ingress.assert_reply(Action::RespondWorkflowTaskFailed);
        auth.assert_reply(Action::RespondWorkflowTaskFailed);
        let history = store.read_history_to_end(future_key, 0).await.unwrap();
        assert!(history.iter().any(|event| matches!(
            event.kind,
            tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { .. }
        )));
        let mut large_dto = start_dto();
        large_dto.workflow_id = "oversized-attachments".into();
        let large_request =
            crate::translate::to_internal::start_request(large_dto, &context, clock.now()).unwrap();
        let large_key = large_request.run_key;
        runtime.start_workflow(large_request).await.unwrap();
        let _large_reply = buffer_query(&runtime, large_key, 0, vec![255; 1_100_000]);
        let mut large_offer = offer;
        large_offer.run_key = large_key;
        let before_refusal = store.snapshot().await.unwrap();
        let refused = small_envelope_service
            .start_workflow_task(authorized_reply(StartWorkflowTaskRequest {
                run_key: large_key.0.as_bytes().to_vec(),
                logical_seq: 1,
                namespace: "default".into(),
                task_queue: large_offer.queue.task_queue.0.clone(),
                worker_identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::ResourceExhausted);
        assert_eq!(
            before_refusal,
            store.snapshot().await.unwrap(),
            "size rejection must precede durable start"
        );
        assert!(runtime.buffered_queries().has_buffered(large_key));
        let large_started = FORWARDED_POLL
            .scope(
                forwarding.clone(),
                starter.start(ShardId(0), large_offer, WorkerIdentity("worker".into())),
            )
            .await
            .unwrap();
        assert_eq!(large_started.run_key, large_key);
        let large_decorations = forwarding.decorations.lock().unwrap().take().unwrap();
        assert_eq!(
            large_decorations
                .queries
                .values()
                .next()
                .unwrap()
                .query_args
                .0[0]
                .data,
            vec![255; 1_100_000]
        );
        assert!(
            runtime.buffered_queries().has_buffered(large_key),
            "a dropped start reply must not consume the query"
        );
        stop.cancel();
        server.await.unwrap();
        accept.await.unwrap();
        // With the owner gone no node answers the forward, so the forwarding
        // node counts it once.
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let guard = metrics::set_default_local_recorder(&recorder);
        let lost = queue_service
            .respond_workflow_task_completed(authorized_reply(unanswered))
            .await
            .unwrap_err();
        drop(guard);
        assert!(std::error::Error::source(&lost).is_some(), "{lost:?}");
        for name in [
            crate::metrics::GRPC_REQUEST_TOTAL,
            crate::metrics::GRPC_ERROR_TOTAL,
        ] {
            let counted: u64 = snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| key.key().name() == name)
                .map(|(.., value)| match value {
                    metrics_util::debugging::DebugValue::Counter(count) => count,
                    other => panic!("{name} is not a counter: {other:?}"),
                })
                .sum();
            assert_eq!(counted, 1, "{name}");
        }
        queue_runtime.shutdown_handle().begin_shutdown();
        queue_runtime
            .shutdown_handle()
            .wait(std::time::Instant::now() + Duration::from_secs(10))
            .await
            .unwrap();
        runtime.shutdown_handle().begin_shutdown();
        runtime
            .shutdown_handle()
            .wait(std::time::Instant::now() + Duration::from_secs(10))
            .await
            .unwrap();
    }

    pub(super) fn authorized_reply<T>(value: T) -> Request<T> {
        let mut request = Request::new(value);
        request
            .metadata_mut()
            .insert("authorization", "Bearer synthetic-worker".parse().unwrap());
        request
    }

    fn owner_completion(
        token: Vec<u8>,
        query_id: String,
        sequencing: i64,
    ) -> RespondWorkflowTaskCompletedRequest {
        let bodies = [
            (
                "acceptance",
                "Acceptance",
                Acceptance {
                    accepted_request_message_id: "owner-update/request".into(),
                    accepted_request_sequencing_event_id: sequencing,
                    accepted_request: None,
                }
                .encode_to_vec(),
            ),
            (
                "response",
                "Response",
                UpdateResponse {
                    meta: Some(tokeira_proto::public::temporal::api::update::v1::Meta {
                        update_id: "owner-update".into(),
                        identity: String::new(),
                    }),
                    outcome: Some(Outcome {
                        value: Some(outcome::Value::Success(Default::default())),
                    }),
                }
                .encode_to_vec(),
            ),
        ];
        let commands = bodies
            .iter()
            .map(|(suffix, _, _)| Command {
                command_type: CommandType::ProtocolMessage as i32,
                attributes: Some(Attributes::ProtocolMessageCommandAttributes(
                    ProtocolMessageCommandAttributes {
                        message_id: format!("owner-update/{suffix}"),
                    },
                )),
                ..Default::default()
            })
            .collect();
        let messages = bodies
            .into_iter()
            .map(|(suffix, kind, value)| ProtocolMessage {
                id: format!("owner-update/{suffix}"),
                protocol_instance_id: "owner-update".into(),
                body: Some(prost_types::Any {
                    type_url: format!("type.googleapis.com/temporal.api.update.v1.{kind}"),
                    value,
                }),
                sequencing_id: None,
            })
            .collect();
        RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: token,
            identity: "worker".into(),
            commands,
            messages,
            query_results: BTreeMap::from([(
                query_id,
                WorkflowQueryResult {
                    result_type: QueryResultType::Answered as i32,
                    answer: Some(Default::default()),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    pub(super) fn buffer_query(
        runtime: &TokeiraRuntime<InMemoryStore>,
        key: RunKey,
        barrier: i64,
        data: Vec<u8>,
    ) -> tokio::sync::oneshot::Receiver<anyhow::Result<tokeira_runtime::QueryResult>> {
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        runtime
            .buffered_queries()
            .buffer(
                key,
                tokeira_runtime::BufferedQuery {
                    query_id: uuid::Uuid::new_v4().to_string(),
                    query_type: "query-handler".into(),
                    query_args: tokeira_types::Payloads(vec![tokeira_types::Payload::new(data)]),
                    required_barrier: barrier,
                    enqueued_at: std::time::Instant::now(),
                    deadline: runtime.clock().now() + time::Duration::minutes(1),
                    response_tx,
                },
            )
            .unwrap();
        response_rx
    }

    pub(super) fn start_dto() -> crate::translate::StartWorkflowExecutionRequest {
        crate::translate::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "workflow-a".to_string(),
            workflow_type: "workflow-type".to_string(),
            task_queue: "queue".to_string(),
            input: tokeira_types::Payloads::default(),
            request_id: None,
            memo: tokeira_types::Memo::default(),
            search_attributes: tokeira_types::SearchAttributes::default(),
            search_attribute_admission: None,
            identity: None,
            request_eager_execution: false,
            workflow_start_delay: None,
            completion_callbacks: Vec::new(),
            completion_callback_limit: usize::MAX,
            user_metadata: None,
            links: Vec::new(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: None,
            retry_policy: None,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            header: None,
            versioning_override: None,
            on_conflict_options: None,
            priority: None,
            cron_schedule: None,
            continued_failure: None,
            last_completion_result: None,
            own_refusal: None,
            run_key: None,
            run_id: None,
            now: None,
        }
    }
}
