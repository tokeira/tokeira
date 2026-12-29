//! gRPC transport adapter for the Temporal `WorkflowService` API.
//!
//! This module is a thin tonic shim: it deserialises proto requests into
//! edge-layer DTOs, delegates to [`WorkflowService`], and serialises the
//! response back to proto. No business logic lives here — the translate
//! layer owns field mapping and the edge `WorkflowService` owns
//! orchestration.

use tokeira_kernel::deadline_after;

use std::{collections::BTreeMap, sync::Arc};

use prost::Message as _;
use tokeira_proto::public::temporal::api::update::v1 as update;
use tonic::{Request, Response, Status, codec::CompressionEncoding};
use tracing::debug;

use time::OffsetDateTime;
use tokeira_projection::{STANDARD_SEARCH_ATTRIBUTES, SearchAttrType};
use tokeira_proto::{
    enums::{IndexedValueType, TaskQueueType},
    payload_size::GoSize,
    workflowservice::{
        self,
        workflow_service_client::WorkflowServiceClient,
        workflow_service_server::{
            WorkflowService as WorkflowServiceGrpcApi, WorkflowServiceServer,
        },
    },
};
use tokeira_runtime::{
    ScheduleError, TaskQueueConfigFieldPatch, TaskQueueConfigKey, TaskQueueConfigKind,
    TaskQueueConfigMetadata, TaskQueueConfigPatch, list_schedule_matching_times,
};
use tokeira_types::{NamespaceId, TaskQueueName, WorkerIdentity, WorkerTaskClass};

use tokeira_chasm_activity::ActivityStatus;
use tokeira_proto::public::temporal::api::{activity::v1 as activity_v1, worker::v1 as worker_v1};

use crate::{
    Action, EdgeContext, EdgeError, EdgeResult, RouteTarget,
    chasm_activity::{ActivityDescription, defaulted_retry_policy, retry_policy_fields},
    grpc::{
        errors::{
            proto_conversion_status, worker_versioning_v1_disabled_status,
            worker_versioning_v2_disabled_status, workflow_already_started_status,
        },
        metadata::metadata_to_header_map,
        payload_limits,
        peer_transport::PeerChannel,
        translate,
        worker_registry::observation_only,
    },
    text_admission::check_text,
    translate::{batch, nexus, schedule, worker_heartbeat},
    workflow_service::{ActivityReplyToken, WorkerReply, WorkflowService, proto_conversion_error},
};

const DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED: &str =
    "Deployments are deprecated and no longer supported, use Worker Deployments instead";

// The default of frontend.visibilityArchivalQueryMaxPageSize
// (common/dynamicconfig/constants.go:904-908 @ v1.32.0).
const VISIBILITY_ARCHIVAL_QUERY_MAX_PAGE_SIZE: i32 = 10_000;

fn standalone_provenance_expiry(
    served_at: OffsetDateTime,
    start_to_close_nanos: i64,
) -> Option<OffsetDateTime> {
    let expires_at = deadline_after(served_at, time::Duration::nanoseconds(start_to_close_nanos));
    (expires_at > served_at).then_some(expires_at)
}

fn shutdown_worker_task_classes(task_queue_types: &[i32]) -> Vec<WorkerTaskClass> {
    if task_queue_types.is_empty() {
        return vec![WorkerTaskClass::Workflow, WorkerTaskClass::Activity];
    }
    task_queue_types
        .iter()
        .filter_map(
            |task_type| match TaskQueueType::try_from(*task_type).ok()? {
                TaskQueueType::Workflow => Some(WorkerTaskClass::Workflow),
                TaskQueueType::Activity => Some(WorkerTaskClass::Activity),
                TaskQueueType::Nexus => Some(WorkerTaskClass::Nexus),
                TaskQueueType::Unspecified => None,
            },
        )
        .collect()
}

fn standard_search_attributes() -> BTreeMap<String, i32> {
    // Temporal returns `NameTypeMap.All()` from WorkflowService
    // `GetSearchAttributes`, which includes `sadefs.System()` and
    // `sadefs.Predefined()` before custom attributes
    // (`service/frontend/workflow_handler.go:2897` and
    // `common/searchattribute/name_type_map.go @ v1.32.0`).
    STANDARD_SEARCH_ATTRIBUTES
        .iter()
        .map(|attr| {
            (
                attr.name.to_owned(),
                indexed_value_type_from_projection(attr.attr_type) as i32,
            )
        })
        .collect()
}

fn indexed_value_type_from_projection(value: SearchAttrType) -> IndexedValueType {
    match value {
        SearchAttrType::Keyword => IndexedValueType::Keyword,
        SearchAttrType::KeywordList => IndexedValueType::KeywordList,
        SearchAttrType::Int => IndexedValueType::Int,
        SearchAttrType::Bool => IndexedValueType::Bool,
        SearchAttrType::Double => IndexedValueType::Double,
        SearchAttrType::Datetime => IndexedValueType::Datetime,
        SearchAttrType::Text => IndexedValueType::Text,
    }
}

fn indexed_value_type_from_edge(value: &str) -> Result<IndexedValueType, Status> {
    match value {
        "keyword" | "INDEXED_VALUE_TYPE_KEYWORD" => Ok(IndexedValueType::Keyword),
        "keyword_list" | "INDEXED_VALUE_TYPE_KEYWORD_LIST" => Ok(IndexedValueType::KeywordList),
        "int" | "INDEXED_VALUE_TYPE_INT" => Ok(IndexedValueType::Int),
        "bool" | "INDEXED_VALUE_TYPE_BOOL" => Ok(IndexedValueType::Bool),
        "double" | "INDEXED_VALUE_TYPE_DOUBLE" => Ok(IndexedValueType::Double),
        "datetime" | "INDEXED_VALUE_TYPE_DATETIME" => Ok(IndexedValueType::Datetime),
        "text" | "INDEXED_VALUE_TYPE_TEXT" => Ok(IndexedValueType::Text),
        other => Err(Status::internal(format!(
            "unsupported search attribute type `{other}`"
        ))),
    }
}

/// Marks a worker's answer to a Nexus task that another node has sent on. It goes no
/// further, so two nodes whose routes disagree can't send it to and fro.
const NEXUS_REPLY_FORWARDED: &str = "x-tokeira-nexus-reply-forwarded";

/// Tonic service implementation that bridges proto ↔ edge DTOs.
///
/// Each handler follows the same pattern: extract headers, translate the
/// request, delegate to `WorkflowService`, translate the response. Keeping
/// this layer mechanical makes it easy to audit proto field coverage.
#[derive(Clone, Debug)]
pub struct WorkflowServiceGrpc {
    inner: WorkflowService,
    /// Optional standalone-activity bridge. Present only once `tokeirad` has
    /// constructed a CHASM engine and attached it via [`Self::with_chasm_activity`].
    /// Workflow-scoped operator requests are independent of this bridge.
    chasm_activity: Option<Arc<crate::chasm_activity::ActivityBridge>>,
    peer_channels: Arc<super::peer_transport::PeerChannels>,
}

impl WorkflowServiceGrpc {
    pub fn new(inner: WorkflowService) -> Self {
        Self {
            peer_channels: inner.inventory.channels.clone(),
            inner,
            chasm_activity: None,
        }
    }

    /// Attach the standalone-activity bridge. Builder form so `tokeirad` wires the
    /// CHASM engine in at bootstrap without threading it through every call site.
    pub fn with_chasm_activity(
        mut self,
        bridge: Arc<crate::chasm_activity::ActivityBridge>,
    ) -> Self {
        self.chasm_activity = Some(bridge);
        self
    }

    /// Forward workflow-task replies and worker registry calls through `connector`
    /// instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: super::peer_transport::PeerConnector) -> Self {
        self.peer_channels = Arc::new(super::peer_transport::PeerChannels::with_connector(
            connector,
        ));
        self.inner.inventory.channels = self.peer_channels.clone();
        self
    }

    // Both callers have already admitted the namespace. Only its registry
    // owner parses the query (service/frontend/workflow_handler.go:7394-7435 @ v1.32.0).
    fn matching_workers(
        &self,
        namespace: NamespaceId,
        query: &str,
        include_system: bool,
    ) -> Result<Vec<worker_v1::WorkerHeartbeat>, Status> {
        let heartbeats = self
            .inner
            .heartbeat_store()
            .list_workers(&namespace)
            .map_err(|error| Status::internal(error.to_string()))?;
        crate::worker_inventory::select_workers(heartbeats, query, include_system)
    }

    async fn workflow_reply_client(
        &self,
        headers: &http::HeaderMap,
        reply: &WorkerReply<tokeira_types::WorkflowTaskToken>,
    ) -> Result<Option<WorkflowServiceClient<PeerChannel>>, Status> {
        self.reply_owner_client(headers, self.inner.workflow_task_reply_route(reply).await?)
    }

    /// The owner of an activity reply by task token, or `None` when this node
    /// answers it. Only the node that holds the run's home can record a reply,
    /// and a load balancer gives a worker any node, so the reply is passed on,
    /// as v1.32.0's history client follows a shard to its owner
    /// (client/history/caching_redirector.go:123 @ v1.32.0).
    ///
    /// A route that cannot be followed is counted here, since neither node's
    /// handler sees the call.
    async fn activity_reply_client(
        &self,
        method: &'static str,
        started: std::time::Instant,
        headers: &http::HeaderMap,
        reply: &WorkerReply<ActivityReplyToken<'_>>,
    ) -> Result<Option<WorkflowServiceClient<PeerChannel>>, Status> {
        let client = match self.inner.activity_reply_route(reply).await {
            Ok(route) => self.reply_owner_client(headers, route),
            Err(error) => Err(error.into()),
        };
        client.inspect_err(|status| {
            crate::workflow_service::record_unobserved_edge_error(
                method,
                started,
                crate::workflow_service::status_error_code(status.code()),
            );
        })
    }

    /// The owner of an activity reply by ID, or `None` when this node answers
    /// it, as [`Self::activity_reply_client`]. The call is already observed.
    async fn activity_reply_by_id_client(
        &self,
        headers: &http::HeaderMap,
        context: &EdgeContext,
        workflow_id: &str,
    ) -> EdgeResult<Option<WorkflowServiceClient<PeerChannel>>> {
        let route = self
            .inner
            .activity_reply_by_id_route(context, workflow_id)
            .await?;
        self.reply_owner_client(headers, route)
            .map_err(Self::forwarded_status)
    }

    fn reply_owner_client(
        &self,
        headers: &http::HeaderMap,
        route: RouteTarget,
    ) -> Result<Option<WorkflowServiceClient<PeerChannel>>, Status> {
        let RouteTarget::Remote { target } = route else {
            return Ok(None);
        };
        // A changing routing snapshot may point back to the forwarding node.
        // One hop is enough; a stale route must fail and let the caller retry.
        if headers.contains_key("x-tokeira-workflow-reply-forwarded") {
            return Err(Status::unavailable("the run's owner route changed"));
        }
        let channel = self.peer_channels.get(&target)?;
        Ok(Some(
            WorkflowServiceClient::new(channel)
                // Match the public server's response encoding limit. A local
                // completion can return inline history; forwarding must not
                // impose the unrelated internal-start envelope's size cap.
                .max_decoding_message_size(usize::MAX)
                .accept_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Gzip),
        ))
    }

    fn clear_peer_framing(metadata: &mut tonic::metadata::MetadataMap) {
        // Tonic rebuilds framing for each socket but retains grpc-encoding in
        // metadata. Neither request nor response may inherit the other hop's
        // compression: the worker and the owner can negotiate different codecs.
        for name in [
            "host",
            "content-length",
            "content-type",
            "connection",
            "te",
            "grpc-encoding",
            "grpc-accept-encoding",
        ] {
            metadata.remove(name);
        }
    }

    fn forwarded_workflow_reply_response<T>(mut response: Response<T>) -> Response<T> {
        Self::clear_peer_framing(response.metadata_mut());
        response
    }

    /// Reuse the owner's error details without its transport negotiation.
    pub(super) fn forwarded_peer_error(mut status: Status) -> Status {
        Self::clear_peer_framing(status.metadata_mut());
        status
    }

    /// The owner's answer to a call that [`WorkflowService::observe_namespace_call`]
    /// already counts.
    fn forwarded_status(status: Status) -> EdgeError {
        EdgeError::ForwardedStatus(Box::new(Self::forwarded_peer_error(status)))
    }

    /// The owner's refusal of a forwarded reply, counted here only when no
    /// answer arrived.
    ///
    /// The owner counts every call it answers. A status the
    /// client built from a transport error carries that error
    /// as its source and means no answer arrived, so this node
    /// counts the call. If the owner did handle it and only its
    /// answer was lost, both count it: the two cannot be told
    /// apart here, and a call nobody counts would hide the
    /// failure from operators.
    fn forwarded_reply_error(
        method: &'static str,
        started: std::time::Instant,
        status: Status,
    ) -> Status {
        if std::error::Error::source(&status).is_some() {
            crate::workflow_service::record_unobserved_edge_error(
                method,
                started,
                crate::workflow_service::status_error_code(status.code()),
            );
        }
        Self::forwarded_peer_error(status)
    }

    fn forwarded_workflow_reply<T>(request: Request<T>) -> Request<T> {
        Self::forwarded_reply(request, "x-tokeira-workflow-reply-forwarded")
    }

    fn forwarded_reply<T>(mut request: Request<T>, mark: &'static str) -> Request<T> {
        Self::clear_peer_framing(request.metadata_mut());
        request
            .metadata_mut()
            .insert(mark, tonic::metadata::MetadataValue::from_static("1"));
        request
    }

    /// A reply forwarded once must finish here even when routes disagree.
    /// A local waiter also takes precedence over a subsequent queue move.
    async fn matching_reply_client(
        &self,
        method: &'static str,
        headers: &http::HeaderMap,
        namespace: &str,
        task_token: &[u8],
        action: Action,
    ) -> Result<Option<WorkflowServiceClient<PeerChannel>>, Status> {
        if headers.contains_key(NEXUS_REPLY_FORWARDED) {
            return Ok(None);
        }
        let started = std::time::Instant::now();
        let client = async {
            let home = self
                .inner
                .matching_reply_home(headers, namespace, task_token, action)
                .await?;
            let Some(home) = home else {
                return Ok(None);
            };
            let client = WorkflowServiceClient::new(self.peer_channels.get(&home)?)
                .accept_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Gzip);
            Ok(Some(client))
        };
        client.await.inspect_err(|status: &Status| {
            crate::workflow_service::record_unobserved_edge_error(
                method,
                started,
                crate::workflow_service::status_error_code(status.code()),
            );
        })
    }

    /// Send a worker's answer on to its queue's home, and give the worker the home's
    /// answer. The home counts every call that it answers.
    async fn send_matching_reply_on<T, R>(
        method: &'static str,
        request: Request<T>,
        send: impl AsyncFnOnce(Request<T>) -> Result<Response<R>, Status>,
    ) -> Result<Response<R>, Status> {
        let started = std::time::Instant::now();
        send(Self::forwarded_reply(request, NEXUS_REPLY_FORWARDED))
            .await
            .map(Self::forwarded_workflow_reply_response)
            .map_err(|status| {
                // Only a status that this side made for a transport error has a source.
                // The worker tries again on `Unavailable`. If the home did get the first
                // answer, the second one is unknown to it, as at v1.32.0.
                let status = if std::error::Error::source(&status).is_some() {
                    Status::unavailable("the task queue's home didn't answer")
                } else {
                    return Self::forwarded_peer_error(status);
                };
                crate::workflow_service::record_unobserved_edge_error(
                    method,
                    started,
                    crate::workflow_service::status_error_code(status.code()),
                );
                status
            })
    }

    pub fn into_service(
        self,
    ) -> super::status_limit::StatusMessageLimit<WorkflowServiceServer<Self>> {
        // Accept (and send) gzip: the Temporal SDKs compress requests by default —
        // the Python SDK defaults to GrpcCompression.GZIP — so a server that does not
        // negotiate gzip rejects unmodified SDK traffic with "Content is compressed
        // with 'gzip' which isn't supported". `send_compressed` only compresses a
        // response when the caller advertises `grpc-accept-encoding`, matching
        // Temporal's behaviour. Identity (uncompressed) callers are unaffected.
        super::status_limit::StatusMessageLimit::new(
            WorkflowServiceServer::new(self)
                .accept_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Gzip),
        )
    }

    /// Whether standalone activities are available on this server (the
    /// server-uniform `standalone_activities` namespace capability, Req 13.4): the
    /// bridge is wired and its `enableStandalone` gate is on.
    fn standalone_activities_enabled(&self) -> bool {
        self.chasm_activity
            .as_ref()
            .is_some_and(|bridge| bridge.is_enabled())
    }

    // Namespace admission precedes the two standalone gates. Only a workflow
    // target can reach validation, even when the bridge is absent
    // (chasm/lib/activity/frontend.go:41-43,454-461,489-496,519-526,549-556 @ v1.32.0).
    async fn admit_activity_operator(
        &self,
        headers: &http::HeaderMap,
        namespace: &str,
        workflow_id: &str,
        action: Action,
    ) -> Result<crate::interceptors::EdgeContext, Status> {
        let ctx = self
            .inner
            .admit_request(headers, Some(namespace), action, false)
            .await?;
        if workflow_id.is_empty() {
            return Err(Status::unimplemented(
                if self.standalone_activities_enabled() {
                    "Standalone activity operator commands are disabled"
                } else {
                    "Standalone activity is disabled"
                },
            ));
        }
        check_text("WorkflowId", workflow_id).map_err(Status::invalid_argument)?;
        Ok(ctx)
    }

    // Empty ids are generated here only. The legacy pause must preserve an
    // empty wire id, independent of the request context used for tracing
    // (chasm/lib/activity/validator.go:508-531,723-742,760-780,788-821 @ v1.32.0).
    fn validate_activity_execution_request(
        &self,
        request_id: &mut String,
        activity_id: &str,
        identity: &str,
        run_id: &str,
    ) -> Result<(), Status> {
        if request_id.is_empty() {
            *request_id = self.inner.identities().next_uuid().to_string();
        }
        let limit = translate::MAX_ID_LENGTH_LIMIT;
        validate_sa_request_metadata(limit, request_id, "")?;
        validate_sa_activity_id(activity_id, limit)?;
        validate_sa_request_metadata(limit, "", identity)?;
        validate_sa_run_id(run_id)
    }

    /// The checks that cancelling and terminating a standalone activity share.
    /// They make an ID for a request without one, so that two such requests are
    /// never taken for one, and the refusal of the second can name the first
    /// (chasm/lib/activity/validator.go:434-463,669-698,812-821 @ v1.32.0).
    fn validate_sa_close_request(
        &self,
        bridge: &crate::chasm_activity::ActivityBridge,
        activity_id: &str,
        request_id: &mut String,
        identity: &str,
        run_id: &str,
    ) -> Result<(), Status> {
        if !bridge.is_enabled() {
            return Ok(());
        }
        let limit = bridge.max_id_length();
        validate_sa_activity_id(activity_id, limit)?;
        if request_id.is_empty() {
            *request_id = self.inner.identities().next_uuid().to_string();
        }
        validate_sa_request_metadata(limit, request_id, identity)?;
        validate_sa_run_id(run_id)
    }

    /// Missing IDs and an overlong identity precede activity lookup after namespace admission.
    /// The response identity belongs to the event, so only its length matters
    /// (service/frontend/workflow_handler.go:1712-1731 @ v1.32.0).
    fn validate_activity_by_id(
        &self,
        activity_id: &str,
        identity: Option<&str>,
        workflow_id: &str,
    ) -> EdgeResult<()> {
        if activity_id.is_empty() {
            return Err(EdgeError::BadRequest(
                "ActivityId is not set on request.".into(),
            ));
        }
        if let Some(identity) = identity {
            translate::validate_identity_length(identity).map_err(proto_conversion_error)?;
        }
        if workflow_id.is_empty() && !self.standalone_activities_enabled() {
            return Err(EdgeError::BadRequest(
                "WorkflowId is not set on request.".into(),
            ));
        }
        check_text("WorkflowId", workflow_id).map_err(EdgeError::BadRequest)?;
        check_text("ActivityId", activity_id).map_err(EdgeError::BadRequest)?;
        Ok(())
    }

    /// Handlers that access namespace stores directly need only the admitted ID.
    async fn admit_namespace_call(
        &self,
        headers: &http::HeaderMap,
        namespace: &str,
        action: Action,
    ) -> Result<NamespaceId, Status> {
        let context = self
            .admit_namespace_request(headers, namespace, action, false)
            .await?;
        Ok(context.namespace_id()?)
    }

    /// A denial must hide namespace existence, and a namespace error must
    /// precede even a malformed request. Both interceptors run before the
    /// handler (`service/frontend/fx.go:294-305`,
    /// `common/authorization/interceptor.go:160-184`,
    /// `common/rpc/interceptor/namespace_validator.go:202-217 @ v1.32.0`).
    async fn admit_namespace_request(
        &self,
        headers: &http::HeaderMap,
        namespace: &str,
        action: Action,
        is_long_poll: bool,
    ) -> Result<EdgeContext, Status> {
        self.inner
            .admit_request(headers, Some(namespace), action, is_long_poll)
            .await
            .map_err(Status::from)
    }

    /// Return the translated request, or its fault once the caller is admitted.
    /// The success path belongs to the edge method. Repeating admission there
    /// would verify credentials twice. A fault needs neither routing nor a poll permit.
    async fn translated<T>(
        &self,
        headers: &http::HeaderMap,
        namespace: &str,
        action: Action,
        result: Result<T, Status>,
    ) -> Result<T, Status> {
        let Err(fault) = result else { return result };
        if action.worker_operation().is_some() {
            self.inner
                .admit_worker_request(headers, Some(namespace), action, false)
                .await?;
        } else {
            self.inner
                .admit_request(headers, Some(namespace), action, false)
                .await?;
        }
        Err(fault)
    }

    // Even an unconditional handler refusal follows namespace admission
    // (service/frontend/fx.go:294-305 and service/frontend/workflow_handler.go:3982-4009,7542-7544 @ v1.32.0).
    async fn refuse_after_admission<T>(
        &self,
        headers: &http::HeaderMap,
        namespace: &str,
        action: Action,
        refusal: Status,
    ) -> Result<Response<T>, Status> {
        self.admit_namespace_call(headers, namespace, action)
            .await?;
        Err(refusal)
    }

    // The disabled gate runs inside each handler, after authorization and
    // namespace validation but before any operation-specific checks
    // (service/frontend/fx.go:294-305 and chasm/lib/nexusoperation/frontend.go:34,
    // 62-68,93-99,118-124,142-148,204-210,234-240,262-268,290-296 @ v1.32.0).
    async fn refuse_standalone_nexus<T>(
        &self,
        headers: &http::HeaderMap,
        namespace: &str,
        action: Action,
    ) -> Result<Response<T>, Status> {
        self.admit_namespace_call(headers, namespace, action)
            .await?;
        Err(Status::unimplemented(
            "Standalone Nexus operation is disabled",
        ))
    }

    async fn resolve_namespace_id(&self, namespace: &str) -> Result<NamespaceId, Status> {
        self.inner
            .resolve_namespace_id(namespace)
            .await
            .map_err(namespace_resolution_status)
    }

    // A size violation changes the outcome recorded by history, never the API
    // authorized on entry (service/frontend/workflow_handler.go:1463-1485,
    // 1663-1686,2079-2102 @ v1.32.0). The synthetic failure needs no wire token.
    async fn fail_activity_task(
        &self,
        reply: WorkerReply<ActivityReplyToken<'_>>,
        headers: &http::HeaderMap,
        mut req: workflowservice::RespondActivityTaskFailedRequest,
        non_application_failure: bool,
    ) -> Result<(), Status> {
        if let Some((bridge, token, namespace_id)) = reply.standalone()? {
            bridge.admit_failure_token(token, &namespace_id)?;
            if non_application_failure {
                return Err(Status::invalid_argument(
                    translate::FAILURE_MUST_HAVE_APPLICATION_FAILURE_INFO,
                ));
            }
            translate::validate_identity_length(&req.identity).map_err(proto_conversion_status)?;
            let failure = req
                .failure
                .as_ref()
                .map(|f| f.message.clone())
                .unwrap_or_default();
            // Carry the full structured Failure (e.g. ApplicationFailureInfo) so the
            // describe outcome round-trips it, not just the message (Req 5).
            let failure_payload = req
                .failure
                .as_ref()
                .map(|f| f.encode_to_vec())
                .unwrap_or_default();
            let heartbeat_details = req.last_heartbeat_details.map(|p| p.encode_to_vec());
            bridge
                .respond_activity_task_failed_decoded(
                    token,
                    &namespace_id,
                    failure,
                    failure_payload,
                    heartbeat_details,
                    req.identity,
                )
                .await?;
            self.inner.finish_standalone_reply(reply).await;
            return Ok(());
        }
        // Deferred starts use the terminal request's stamp, including an
        // explicitly empty message (service/history/workflow/mutable_state_impl.go:4312-4338,4495,4544 @ v1.32.0).
        #[allow(deprecated)]
        let stamp = req.worker_version.take().map(translate::worker_stamp);
        let mut edge_req =
            translate::respond_activity_failed_to_edge(req).map_err(proto_conversion_status)?;
        edge_req.non_application_failure = non_application_failure;
        let _edge_resp = tokeira_runtime::scope_worker_stamp(
            stamp,
            self.inner
                .respond_activity_task_failed_admitted(headers, reply, edge_req),
        )
        .await?;
        Ok(())
    }

    /// An oversized reply becomes a failure under the original admission.
    /// Reauthorizing the converted request would ask about the wrong API.
    async fn fail_activity_task_by_id(
        &self,
        context: EdgeContext,
        req: workflowservice::RespondActivityTaskFailedByIdRequest,
    ) -> EdgeResult<()> {
        if let Some(bridge) = &self.chasm_activity
            && req.workflow_id.is_empty()
        {
            let namespace_id = context.namespace_id()?;
            let failure = req
                .failure
                .as_ref()
                .map(|f| f.message.clone())
                .unwrap_or_default();
            // Carry the full structured Failure so the describe outcome round-trips
            // it, not just the message (Req 5), matching the by-token path.
            let failure_payload = req
                .failure
                .as_ref()
                .map(|f| f.encode_to_vec())
                .unwrap_or_default();
            let heartbeat_details = req.last_heartbeat_details.map(|p| p.encode_to_vec());
            bridge
                .fail_by_id(
                    &namespace_id.0.to_string(),
                    &req.activity_id,
                    &req.run_id,
                    failure,
                    failure_payload,
                    heartbeat_details,
                    req.identity,
                )
                .await?;
            return Ok(());
        }
        let edge_req = translate::respond_activity_failed_by_id_to_edge(req)
            .map_err(proto_conversion_error)?;
        let _edge_resp = self
            .inner
            .respond_activity_task_failed_by_id_admitted(context, edge_req)
            .await?;
        Ok(())
    }

    /// An explicit run ID always targets that execution. With no run ID, use the
    /// authoritative pointer, which can still name a closed run until reuse or
    /// deletion (`service/history/api/consistency_checker.go:187-198,236-269 @ v1.32.0`).
    async fn activity_execution_key(
        &self,
        bridge: &crate::chasm_activity::ActivityBridge,
        namespace: &str,
        activity_id: String,
        run_id: String,
    ) -> Result<tokeira_chasm::ExecutionKey, Status> {
        // Even a bare id with no matching execution must observe an explicit
        // opt-out before lookup (chasm/lib/activity/frontend.go:126-134,155-163 @ v1.32.0).
        bridge.ensure_enabled()?;
        let namespace_id = self.resolve_namespace_id(namespace).await?;
        let resolved_run_id = if run_id.is_empty() {
            // No component lookup follows a missing pointer, so preserve the same
            // ID-specific error here (service/history/chasm_engine.go:1342-1355 @ v1.32.0).
            match bridge
                .current_run(&namespace_id.0.to_string(), &activity_id)
                .await?
            {
                Some(run) => run,
                None => {
                    return Err(Status::not_found(format!(
                        "activity not found for ID: {activity_id}"
                    )));
                }
            }
        } else {
            // The activity validators parsed the ID on admission; history
            // validates it more strictly as it loads the execution.
            crate::chasm_activity::standalone_run_id(&run_id)?
        };
        Ok(tokeira_chasm::ExecutionKey::new(
            namespace_id.0.to_string(),
            activity_id,
            resolved_run_id,
        ))
    }

    /// Give `answer` the time that a call may wait for an activity, and `None` when
    /// that time is up or the node stops. The handler then sends its empty response: a
    /// success that names no run and asks the caller to poll again.
    ///
    /// `answer` holds every read of the call, also those before the wait, and changes
    /// nothing, so it can be cut off anywhere. v1.32.0 gives one deadline to the whole
    /// call and answers any error empty once that has passed
    /// (`chasm/lib/activity/handler.go:209-244,267-293 @ v1.32.0`). A caller that leaves
    /// no time beyond the buffer therefore gets the empty answer whatever the activity
    /// does.
    async fn activity_long_poll<T>(
        &self,
        bridge: &crate::chasm_activity::ActivityBridge,
        caller_deadline: Option<tokio::time::Instant>,
        answer: impl Future<Output = Result<T, Status>>,
    ) -> Result<Option<T>, Status> {
        // The frontend's check, which no deadline answers for
        // (`chasm/lib/activity/frontend.go:126-128,155-157 @ v1.32.0`).
        bridge.ensure_enabled()?;
        self.inner.long_polls().admit_wait()?;
        let remaining = caller_deadline
            .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
        let budget = crate::long_poll::long_poll_budget(
            remaining,
            bridge.long_poll_timeout(),
            bridge.long_poll_buffer(),
        );
        if budget.is_zero() {
            return Ok(None);
        }
        tokio::select! {
            biased;
            answered = tokio::time::timeout(budget, answer) => answered.ok().transpose(),
            () = self.inner.long_polls().stopped() => Ok(None),
        }
    }
}

fn schedule_error_status(error: ScheduleError) -> Status {
    match error {
        ScheduleError::AlreadyExists => Status::already_exists(error.to_string()),
        ScheduleError::NotFound => Status::not_found(error.to_string()),
        ScheduleError::StaleConflictToken => Status::failed_precondition(error.to_string()),
        ScheduleError::InvalidArgument(message) => Status::invalid_argument(message),
        ScheduleError::Unavailable(message) => Status::unavailable(message),
        ScheduleError::Unimplemented(message) => Status::unimplemented(message),
    }
}

pub(super) fn batch_translate_error_status(error: batch::BatchTranslateError) -> Status {
    match error {
        batch::BatchTranslateError::MissingField(_)
        | batch::BatchTranslateError::InvalidArgument(_) => {
            Status::invalid_argument(error.to_string())
        }
        batch::BatchTranslateError::Frontend(source) => proto_conversion_status(source),
        batch::BatchTranslateError::Unsupported(_) => Status::invalid_argument(error.to_string()),
    }
}

fn nexus_translate_error_status(error: nexus::NexusTranslateError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn namespace_resolution_status(error: crate::errors::EdgeError) -> Status {
    match error {
        // Mirror v1.32.0's `serviceerror.NamespaceNotFound`: "Namespace %s is not
        // found." carrying the requested name (`go.temporal.io/api/serviceerror/
        // namespace_not_found.go @ v1.32.0`; `activity_standalone_test.go:4231`).
        crate::errors::EdgeError::NamespaceNotFound(name) => {
            crate::grpc::errors::namespace_not_found_status(name)
        }
        other => Status::from(other),
    }
}

fn proto_timestamp_to_time(value: &prost_types::Timestamp) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp(value.seconds)
        .ok()
        .map(|time| deadline_after(time, time::Duration::nanoseconds(i64::from(value.nanos))))
}

// The proposed run id is discarded on reuse (chasm/lib/activity/handler.go:166-179 @ v1.32.0).
fn activity_start_response(
    namespace: String,
    outcome: crate::chasm_activity::StartActivityOutcome,
) -> workflowservice::StartActivityExecutionResponse {
    let key = outcome.reference.execution_key;
    workflowservice::StartActivityExecutionResponse {
        link: Some(tokeira_proto::common::Link {
            variant: Some(tokeira_proto::common::link::Variant::Activity(
                tokeira_proto::common::link::Activity {
                    namespace,
                    activity_id: key.business_id,
                    run_id: key.run_id.clone(),
                },
            )),
        }),
        run_id: key.run_id,
        started: outcome.started,
    }
}

/// Build a `PollActivityTaskQueueResponse` for a standalone-activity task served
/// from the CHASM bridge. Only the fields meaningful for a standalone activity are
/// populated; `activity_run_id` carries the run id (field 20, "only set for
/// standalone activities"), and the stored input is decoded back into the
/// `Payloads` envelope the start request carried.
fn chasm_activity_poll_response(
    namespace: &str,
    task: crate::chasm_activity::PolledActivityTask,
) -> workflowservice::PollActivityTaskQueueResponse {
    workflowservice::PollActivityTaskQueueResponse {
        task_token: task.task_token,
        workflow_namespace: namespace.to_owned(),
        activity_type: Some(tokeira_proto::common::ActivityType {
            name: task.activity_type,
        }),
        activity_id: task.activity_id,
        input: tokeira_proto::common::Payloads::decode(task.input.as_slice()).ok(),
        attempt: task.attempt,
        activity_run_id: task.run_id,
        // Poll echoes the effective policy, including defaults fixed at start
        // (chasm/lib/activity/activity.go:331-339 and service/frontend/workflow_handler.go:1428 @ v1.32.0).
        retry_policy: decode_echo(&task.retry_policy),
        // Timeouts / priority / header / times the worker needs to honor the task,
        // echoed verbatim from the started activity (`activity_standalone_test.go:524-531`).
        schedule_to_close_timeout: nanos_to_proto_duration(task.schedule_to_close_nanos),
        start_to_close_timeout: nanos_to_proto_duration(task.start_to_close_nanos),
        heartbeat_timeout: nanos_to_proto_duration(task.heartbeat_nanos),
        scheduled_time: nanos_to_proto_timestamp(task.scheduled_time_nanos),
        started_time: nanos_to_proto_timestamp(task.started_time_nanos),
        // Retry attempts are scheduled from the prior completion plus backoff, while
        // `scheduled_time` remains the original execution schedule.
        current_attempt_scheduled_time: nanos_to_proto_timestamp(task.attempt_scheduled_time_nanos),
        priority: decode_echo(&task.priority),
        header: decode_echo(&task.header),
        heartbeat_details: (!task.heartbeat_details.is_empty())
            .then(|| {
                tokeira_proto::common::Payloads::decode(task.heartbeat_details.as_slice()).ok()
            })
            .flatten(),
        ..Default::default()
    }
}

/// Map an internal activity status to the public `ActivityExecutionStatus`
/// (`enums/v1/activity.proto @ v1.32.0`): the three running sub-states collapse to
/// `RUNNING` (their breakdown rides `run_state`), and each terminal maps to its
/// matching status.
fn activity_execution_status(
    status: ActivityStatus,
) -> tokeira_proto::enums::ActivityExecutionStatus {
    use tokeira_proto::enums::ActivityExecutionStatus as Status;
    match status {
        ActivityStatus::Unspecified => Status::Unspecified,
        ActivityStatus::Scheduled | ActivityStatus::Started | ActivityStatus::CancelRequested => {
            Status::Running
        }
        ActivityStatus::Completed => Status::Completed,
        ActivityStatus::Failed => Status::Failed,
        ActivityStatus::Canceled => Status::Canceled,
        ActivityStatus::Terminated => Status::Terminated,
        ActivityStatus::TimedOut => Status::TimedOut,
    }
}

/// The `RUNNING` breakdown (`PendingActivityState`) for a non-terminal activity;
/// `Unspecified` for the terminal and pre-scheduled states.
fn pending_activity_state(status: ActivityStatus) -> tokeira_proto::enums::PendingActivityState {
    use tokeira_proto::enums::PendingActivityState as State;
    match status {
        ActivityStatus::Scheduled => State::Scheduled,
        ActivityStatus::Started => State::Started,
        ActivityStatus::CancelRequested => State::CancelRequested,
        _ => State::Unspecified,
    }
}

/// Convert whole nanoseconds to an optional proto `Duration`; `None` for unset
/// (`<= 0`).
fn nanos_to_proto_duration(nanos: i64) -> Option<prost_types::Duration> {
    (nanos > 0).then_some(prost_types::Duration {
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    })
}

/// Convert a normalized timeout to a proto duration while retaining an explicit
/// zero. Standalone Describe always populates its timeout messages, including
/// unset values normalized to zero (`chasm/lib/activity/activity.go @ v1.32.0`).
fn timeout_to_proto_duration(nanos: i64) -> Option<prost_types::Duration> {
    let nanos = nanos.max(0);
    Some(prost_types::Duration {
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    })
}

/// Convert whole nanoseconds to an optional proto `Timestamp`; `None` for unset
/// (`<= 0`).
fn nanos_to_proto_timestamp(nanos: i64) -> Option<prost_types::Timestamp> {
    (nanos > 0).then_some(prost_types::Timestamp {
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    })
}

/// Decode an optional describe-echo proto from the bytes the activity component
/// stored (empty → `None`). The stored bytes were encoded from the same proto type
/// the `ActivityExecutionInfo` field expects, so a non-empty buffer round-trips; a
/// corrupt buffer degrades to `None` rather than failing the read (the field is
/// observational, not on the correctness path).
fn decode_echo<T: prost::Message + Default>(bytes: &[u8]) -> Option<T> {
    if bytes.is_empty() {
        return None;
    }
    T::decode(bytes).ok()
}

/// Describe and Poll share the terminal outcome. An explicit schedule timeout
/// wins over the attempt failure. Pending retries have no outcome
/// (chasm/lib/activity/activity.go:2002-2022 @ v1.32.0).
fn chasm_activity_outcome(
    description: &crate::chasm_activity::ActivityDescription,
) -> Option<activity_v1::ActivityExecutionOutcome> {
    use activity_v1::activity_execution_outcome::Value;
    use tokeira_proto::failure::{
        CanceledFailureInfo, Failure, TerminatedFailureInfo, failure::FailureInfo,
    };
    let value = match description.status {
        ActivityStatus::Completed => Value::Result(
            tokeira_proto::common::Payloads::decode(description.result.as_slice())
                .unwrap_or_default(),
        ),
        ActivityStatus::Failed | ActivityStatus::TimedOut => Value::Failure(
            decode_echo(&description.failure_payload)
                .or_else(|| chasm_last_failure(description))
                .unwrap_or_else(|| Failure {
                    message: description.failure.clone(),
                    ..Default::default()
                }),
        ),
        ActivityStatus::Terminated => Value::Failure(Failure {
            message: description.failure.clone(),
            failure_info: Some(FailureInfo::TerminatedFailureInfo(TerminatedFailureInfo {
                identity: description.terminate_identity.clone(),
            })),
            ..Default::default()
        }),
        ActivityStatus::Canceled => Value::Failure(Failure {
            message: description.failure.clone(),
            failure_info: Some(FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
                details: decode_echo(&description.canceled_details),
                identity: description.cancel_identity.clone(),
            })),
            ..Default::default()
        }),
        _ => return None,
    };
    Some(activity_v1::ActivityExecutionOutcome {
        // Both Describe and Poll use the decision made at close, even when
        // read after the deadline (chasm/lib/activity/activity.go:2002-2007 @ v1.32.0).
        retry_state: description.retry_state,
        value: Some(value),
    })
}

/// Only the failed attempt is visible here, even when expiration changes
/// the outcome type (chasm/lib/activity/activity.go:1882-1884 @ v1.32.0).
fn chasm_last_failure(
    description: &crate::chasm_activity::ActivityDescription,
) -> Option<tokeira_proto::failure::Failure> {
    if let Some(bytes) = &description.attempt_failure_payload {
        return decode_echo(bytes);
    }
    // In legacy records, the only message on cancellation or termination
    // describes the close reason and cannot identify a failed attempt.
    if matches!(
        description.status,
        ActivityStatus::Terminated | ActivityStatus::Canceled
    ) {
        return None;
    }
    if !description.failure_payload.is_empty()
        && let Ok(failure) =
            tokeira_proto::failure::Failure::decode(description.failure_payload.as_slice())
    {
        return Some(failure);
    }
    (!description.failure.is_empty()).then(|| tokeira_proto::failure::Failure {
        message: description.failure.clone(),
        ..Default::default()
    })
}

/// Build the `ActivityExecutionInfo` projection of an activity description.
fn chasm_activity_info(
    request: &workflowservice::DescribeActivityExecutionRequest,
    run_id: String,
    description: &crate::chasm_activity::ActivityDescription,
    now: i64,
) -> activity_v1::ActivityExecutionInfo {
    // Only a future dispatch has a next schedule time. Its interval is
    // populated for retries alone (chasm/lib/activity/activity.go:396-418 @ v1.32.0).
    let waiting = description.status == ActivityStatus::Scheduled
        && description.attempt_scheduled_time_nanos > now;
    activity_v1::ActivityExecutionInfo {
        activity_id: request.activity_id.clone(),
        run_id,
        activity_type: Some(tokeira_proto::common::ActivityType {
            name: description.activity_type.clone(),
        }),
        status: activity_execution_status(description.status) as i32,
        run_state: pending_activity_state(description.status) as i32,
        task_queue: description.task_queue.clone(),
        schedule_to_close_timeout: timeout_to_proto_duration(description.schedule_to_close_nanos),
        schedule_to_start_timeout: timeout_to_proto_duration(description.schedule_to_start_nanos),
        start_to_close_timeout: timeout_to_proto_duration(description.start_to_close_nanos),
        heartbeat_timeout: timeout_to_proto_duration(description.heartbeat_nanos),
        attempt: description.attempt,
        schedule_time: nanos_to_proto_timestamp(description.scheduled_time_nanos),
        // Expiration stays anchored to the first dispatch even during backoff
        // (chasm/lib/activity/activity.go:1669-1675,1849-1870 @ v1.32.0).
        start_delay: description
            .start_delay_nanos
            .and_then(timeout_to_proto_duration),
        execution_time: nanos_to_proto_timestamp(description.execution_time_nanos),
        expiration_time: (description.schedule_to_close_nanos > 0)
            .then(|| {
                nanos_to_proto_timestamp(
                    description
                        .execution_time_nanos
                        .saturating_add(description.schedule_to_close_nanos),
                )
            })
            .flatten(),
        sdk_name: description.sdk_name.clone(),
        sdk_version: description.sdk_version.clone(),
        last_started_time: nanos_to_proto_timestamp(description.started_time_nanos),
        close_time: nanos_to_proto_timestamp(description.close_time_nanos),
        // Populated only when the activity is closed: close − schedule, including all
        // attempts and backoff (`chasm/lib/activity/activity.go:1826-1829 @ v1.32.0` —
        // `CloseTime.Sub(ScheduleTime)`, set only when LifecycleState != Running).
        // While running, close_time_nanos is 0, so the saturating subtraction yields
        // 0 and `nanos_to_proto_duration` returns None — matching the "closed only"
        // proto contract (activity/v1/message.proto field 16).
        execution_duration: nanos_to_proto_duration(
            description
                .close_time_nanos
                .saturating_sub(description.scheduled_time_nanos),
        ),
        // The two opt-ins are independent of outcome disclosure
        // (chasm/lib/activity/activity.go:1879-1884 @ v1.32.0).
        last_failure: request
            .include_last_failure
            .then(|| chasm_last_failure(description))
            .flatten(),
        heartbeat_details: request
            .include_heartbeat_details
            .then(|| decode_echo(&description.heartbeat_details))
            .flatten(),
        // The reason recorded on the cancel request (`ActivityCancelState.reason`),
        // echoed on a CANCEL_REQUESTED describe (`activity_standalone_test.go:2038`).
        canceled_reason: description.cancel_reason.clone(),
        state_transition_count: description.execution_vt.transition_count,
        // None of these fields depends on the payload opt-ins
        // (chasm/lib/activity/activity.go:1853-1854,1872-1873 @ v1.32.0).
        state_size_bytes: description.state_size_bytes,
        total_heartbeat_count: description.total_heartbeat_count,
        links: description
            .links
            .iter()
            .filter_map(|bytes| decode_echo(bytes))
            .collect(),
        last_worker_identity: description.worker_identity.clone(),
        current_retry_interval: waiting
            .then(|| nanos_to_proto_duration(description.current_retry_interval_nanos))
            .flatten(),
        last_attempt_complete_time: nanos_to_proto_timestamp(
            description.last_attempt_complete_time_nanos,
        ),
        next_attempt_schedule_time: waiting
            .then(|| nanos_to_proto_timestamp(description.attempt_scheduled_time_nanos))
            .flatten(),
        // Describe-echo fields stored opaque at Start and returned verbatim (Req 5).
        retry_policy: decode_echo(&description.retry_policy)
            .or_else(|| Some(defaulted_retry_policy(None))),
        priority: decode_echo(&description.priority),
        // v1.32.0 always allocates SearchAttributes for the visibility projection,
        // even when its indexed-fields map is empty (`activity.go @ v1.32.0`).
        search_attributes: decode_echo(&description.search_attributes)
            .or_else(|| Some(tokeira_proto::common::SearchAttributes::default())),
        header: decode_echo(&description.header),
        user_metadata: decode_echo(&description.user_metadata),
        ..Default::default()
    }
}

/// Validate the activity id on a standalone-activity request, mirroring v1.32.0's
/// per-RPC admission validators (`chasm/lib/activity/validator.go @ v1.32.0`). The
/// Describe/Poll/Delete/Cancel/Terminate paths use the spaced "activity ID" message
/// form (the Start path uses a distinct "activityId" message and is validated on its
/// own path). Length is compared in bytes, matching the Go `len(string)` check.
fn validate_sa_activity_id(activity_id: &str, max_id_length: usize) -> Result<(), Status> {
    if activity_id.is_empty() {
        return Err(Status::invalid_argument("activity ID is required"));
    }
    if activity_id.len() > max_id_length {
        return Err(Status::invalid_argument(format!(
            "activity ID exceeds length limit. Length={} Limit={}",
            activity_id.len(),
            max_id_length
        )));
    }
    check_text("ActivityId", activity_id).map_err(Status::invalid_argument)?;
    Ok(())
}

/// Validate an optional run id on a standalone-activity request: empty is allowed
/// (the server resolves the activity's current run), but a non-empty run id must be
/// one google/uuid parses (`chasm/lib/activity/validator.go:339-342,359-362 @ v1.32.0`).
fn validate_sa_run_id(run_id: &str) -> Result<(), Status> {
    if !run_id.is_empty() && translate::go_uuid(run_id, translate::GoUuid::Parse).is_none() {
        return Err(Status::invalid_argument(
            "invalid run id: must be a valid UUID",
        ));
    }
    Ok(())
}

/// An activity operator call that names a workflow goes on to that workflow's
/// history, which loads the run and validates its ID as sent, more strictly
/// than the activity validator's parse
/// (chasm/lib/activity/handler.go:377-398, service/history/workflow/cache/cache.go:435-437 @ v1.32.0).
fn validate_workflow_activity_run_id(run_id: &str) -> Result<(), Status> {
    if !run_id.is_empty() && translate::go_uuid(run_id, translate::GoUuid::Validate).is_none() {
        return Err(Status::invalid_argument(
            crate::workflow_service::HISTORY_INVALID_RUN_ID,
        ));
    }
    Ok(())
}

/// Validate the optional `request_id` and `identity` fields on a standalone-activity
/// mutating request against the id-length limit, with v1.32.0's messages
/// (`chasm/lib/activity/validator.go:448-455,812-821 @ v1.32.0`). Length is
/// compared in bytes (Go `len(string)`). (`reason` is bound by
/// `BlobSizeLimitError`, which `validate_sa_reason` checks.)
fn validate_sa_request_metadata(
    max_id_length: usize,
    request_id: &str,
    identity: &str,
) -> Result<(), Status> {
    if request_id.len() > max_id_length {
        return Err(Status::invalid_argument(format!(
            "request ID exceeds length limit. Length={} Limit={}",
            request_id.len(),
            max_id_length
        )));
    }
    if identity.len() > max_id_length {
        return Err(Status::invalid_argument(format!(
            "identity exceeds length limit. Length={} Limit={}",
            identity.len(),
            max_id_length
        )));
    }
    check_text("RequestId", request_id).map_err(Status::invalid_argument)?;
    Ok(())
}

/// Validate a standalone-activity cancellation or termination reason against
/// the blob size limit, by its length in bytes, with v1.32.0's message
/// (`chasm/lib/activity/validator.go:466-476, 701-711 @ v1.32.0`;
/// `payload-admission-limits` criterion 2.9). Skipped when standalone
/// activities are disabled, as the request metadata check is.
fn validate_sa_reason(enabled: bool, reason: &str, operation: &str) -> Result<(), Status> {
    if enabled && payload_limits::standalone_blob_exceeds_limit(reason.len(), operation) {
        return Err(Status::invalid_argument("reason exceeds length limit"));
    }
    Ok(())
}

// Jitter is capped before history chooses a dispatch time
// (chasm/lib/activity/validator.go:823-828 @ v1.32.0).
fn operator_jitter(
    jitter: Option<prost_types::Duration>,
) -> Result<Option<prost_types::Duration>, Status> {
    jitter
        .map(|value| {
            translate::validate_and_cap_proto_duration(Some(&value))
                .map(|d| prost_types::Duration {
                    seconds: d.whole_seconds(),
                    nanos: d.subsec_nanoseconds(),
                })
                .map_err(|error| Status::invalid_argument(format!("invalid jitter: {error}")))
        })
        .transpose()
}

/// Run the shared activity-id + run-id validators for a standalone-activity request,
/// but only when the feature is enabled. A present-but-disabled bridge must answer
/// `UNIMPLEMENTED` (the v1.32.0 baseline) regardless of request shape, so admission
/// validation deliberately does not run ahead of the enable gate.
fn validate_sa_ids(
    enabled: bool,
    max_id_length: usize,
    activity_id: &str,
    run_id: &str,
) -> Result<(), Status> {
    if enabled {
        validate_sa_activity_id(activity_id, max_id_length)?;
        validate_sa_run_id(run_id)?;
    }
    Ok(())
}

/// The activity handler checks identifiers only after namespace admission
/// and the feature gate (service/frontend/fx.go:294-305 and
/// chasm/lib/activity/frontend.go:122-138 @ v1.32.0).
fn validate_describe_activity_execution_admission(
    request: &workflowservice::DescribeActivityExecutionRequest,
    max_id_length: usize,
) -> Result<(), Status> {
    validate_sa_activity_id(&request.activity_id, max_id_length)?;
    validate_sa_run_id(&request.run_id)?;
    if !request.long_poll_token.is_empty() && request.run_id.is_empty() {
        return Err(Status::invalid_argument(
            "run id is required when long poll token is provided",
        ));
    }
    Ok(())
}

/// Polling uses the same admission order as description
/// (chasm/lib/activity/frontend.go:151-166 @ v1.32.0).
fn validate_poll_activity_execution_admission(
    request: &workflowservice::PollActivityExecutionRequest,
    max_id_length: usize,
) -> Result<(), Status> {
    validate_sa_activity_id(&request.activity_id, max_id_length)?;
    validate_sa_run_id(&request.run_id)?;
    Ok(())
}

/// Parse the caller's `grpc-timeout` header into a wait budget, if present. gRPC wire
/// format is `<value><unit>` with unit ∈ {H,M,S,m,u,n}
/// (grpc HTTP/2 protocol: hours/minutes/seconds/millis/micros/nanos). Absent or
/// malformed → `None` (the long-poll then uses the full server timeout).
fn parse_grpc_timeout(metadata: &tonic::metadata::MetadataMap) -> Option<std::time::Duration> {
    let raw = metadata.get("grpc-timeout")?.to_str().ok()?;
    let split = raw.len().checked_sub(1)?;
    let (digits, unit) = raw.split_at(split);
    let value: u64 = digits.parse().ok()?;
    let nanos = match unit {
        "H" => value.checked_mul(3_600_000_000_000)?,
        "M" => value.checked_mul(60_000_000_000)?,
        "S" => value.checked_mul(1_000_000_000)?,
        "m" => value.checked_mul(1_000_000)?,
        "u" => value.checked_mul(1_000)?,
        "n" => value,
        _ => return None,
    };
    Some(std::time::Duration::from_nanos(nanos))
}

/// The caller's `grpc-timeout` as an instant on tokio's clock, which the poll waits and
/// the runtime's start budgets run on. Read at handler entry so admission time counts
/// against it, as v1.32.0's handler context deadline does. A timeout too large to
/// represent behaves as no deadline.
fn parse_grpc_deadline(metadata: &tonic::metadata::MetadataMap) -> Option<tokio::time::Instant> {
    parse_grpc_timeout(metadata)
        .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout))
}

/// Build a `DescribeActivityExecutionResponse`. `long_poll_token` is the caller-
/// supplied serialized `ComponentRef` (execution key + VT) the follow-on long-poll
/// resumes from; it is always present, even for a terminal activity (v1.32.0 sets
/// `ctx.Ref(a)` unconditionally — `chasm/lib/activity/activity.go:1916`; the suite
/// asserts a non-nil token on a completed describe, `activity_standalone_test.go:9837`).
/// `run_id` is the resolved run (a bare-id describe echoes the current run id).
/// `input`/`outcome` are populated only when the request asked for them.
fn chasm_describe_response(
    request: &workflowservice::DescribeActivityExecutionRequest,
    run_id: String,
    now: i64,
    description: crate::chasm_activity::ActivityDescription,
    long_poll_token: Vec<u8>,
    callbacks_enabled: bool,
) -> workflowservice::DescribeActivityExecutionResponse {
    let input = request
        .include_input
        .then(|| tokeira_proto::common::Payloads::decode(description.input.as_slice()).ok())
        .flatten();
    let outcome = if request.include_outcome {
        chasm_activity_outcome(&description)
    } else {
        None
    };
    let info = chasm_activity_info(request, run_id.clone(), &description, now);
    workflowservice::DescribeActivityExecutionResponse {
        run_id,
        info: Some(info),
        input,
        outcome,
        long_poll_token,
        callbacks: if callbacks_enabled {
            activity_callback_infos(&description.callbacks)
        } else {
            Vec::new()
        },
    }
}

fn activity_callback_infos(
    callbacks: &[tokeira_chasm_activity::ActivityCallback],
) -> Vec<activity_v1::CallbackInfo> {
    // buildCallbackInfos (`chasm/lib/activity/activity.go:1929–1975 @ v1.32.0`).
    // Internal return addresses are not a public callback variant (decision D2).
    callbacks
        .iter()
        .filter_map(|callback| {
            let Some(tokeira_chasm_activity::activity_callback::Target::Nexus(target)) =
                &callback.target
            else {
                return None;
            };
            Some(activity_v1::CallbackInfo {
                trigger: Some(activity_v1::callback_info::Trigger {
                    variant: Some(
                        activity_v1::callback_info::trigger::Variant::ActivityClosed(
                            activity_v1::callback_info::ActivityClosed {},
                        ),
                    ),
                }),
                info: Some(
                    tokeira_proto::public::temporal::api::callback::v1::CallbackInfo {
                        callback: Some(tokeira_proto::common::Callback {
                            variant: Some(tokeira_proto::common::callback::Variant::Nexus(
                                tokeira_proto::common::callback::Nexus {
                                    url: target.url.clone(),
                                    header: target.header.clone().into_iter().collect(),
                                },
                            )),
                            links: callback
                                .links
                                .iter()
                                .filter_map(|bytes| {
                                    tokeira_proto::common::Link::decode(bytes.as_slice()).ok()
                                })
                                .collect(),
                        }),
                        registration_time: nanos_to_proto_timestamp(
                            callback.registration_time_nanos,
                        ),
                        state: callback.state,
                        attempt: callback.attempt,
                        last_attempt_complete_time: nanos_to_proto_timestamp(
                            callback.last_attempt_complete_time_nanos,
                        ),
                        next_attempt_schedule_time: nanos_to_proto_timestamp(
                            callback.next_attempt_time_nanos,
                        ),
                        last_attempt_failure: (!callback.last_attempt_failure.is_empty())
                            .then(|| {
                                tokeira_proto::failure::Failure::decode(
                                    callback.last_attempt_failure.as_slice(),
                                )
                                .ok()
                            })
                            .flatten(),
                        blocked_reason: String::new(),
                    },
                ),
            })
        })
        .collect()
}

fn activity_callback_specs(
    callbacks: &[tokeira_proto::common::Callback],
) -> Result<Vec<tokeira_chasm_activity::CallbackSpec>, Status> {
    translate::validate_callback_specs(callbacks).map_err(proto_conversion_status)?;
    callbacks
        .iter()
        .map(|callback| {
            match &callback.variant {
                Some(tokeira_proto::common::callback::Variant::Nexus(nexus)) => {
                    Ok(tokeira_chasm_activity::CallbackSpec {
                        // The activity path copies headers verbatim, unlike workflow starts
                        // (`chasm/lib/activity/activity.go:462–465 @ v1.32.0`).
                        target: tokeira_chasm_activity::CallbackTarget::Nexus {
                            url: nexus.url.clone(),
                            header: nexus.header.clone().into_iter().collect(),
                        },
                        links: callback
                            .links
                            .iter()
                            .map(prost::Message::encode_to_vec)
                            .collect(),
                    })
                }
                Some(tokeira_proto::common::callback::Variant::Internal(_)) => {
                    Err(Status::invalid_argument(
                        "unsupported callback variant: *common.Callback_Internal_",
                    ))
                }
                None => Err(Status::invalid_argument(
                    "unsupported callback variant: <nil>",
                )),
            }
        })
        .collect()
}

/// Build a `PollActivityExecutionResponse` from the description of a closed activity.
fn chasm_poll_response(
    run_id: String,
    description: ActivityDescription,
) -> workflowservice::PollActivityExecutionResponse {
    workflowservice::PollActivityExecutionResponse {
        run_id,
        outcome: chasm_activity_outcome(&description),
    }
}

#[tonic::async_trait]
impl WorkflowServiceGrpcApi for WorkflowServiceGrpc {
    async fn start_workflow_execution(
        &self,
        request: Request<workflowservice::StartWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::StartWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::StartWorkflowExecution,
                translate::start_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        debug!(workflow_id = %edge_req.workflow_id, workflow_type = %edge_req.workflow_type, "start_workflow_execution");
        // Retained for the response self-link (the request is consumed by the call below).
        let workflow_id = edge_req.workflow_id.clone();
        let edge_resp = self
            .inner
            .start_workflow_execution(&headers, edge_req)
            .await?;
        debug!(run_id = ?edge_resp.run_id, "start_workflow_execution success");
        Ok(Response::new(translate::start_response_to_proto(
            edge_resp,
            namespace,
            workflow_id,
        )))
    }

    async fn signal_workflow_execution(
        &self,
        request: Request<workflowservice::SignalWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::SignalWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::SignalWorkflowExecution,
                translate::signal_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let workflow_id = edge_req.workflow_id.clone();
        let edge_resp = self
            .inner
            .signal_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::signal_response_to_proto(
            edge_resp,
            namespace,
            workflow_id,
        )))
    }

    async fn poll_workflow_task_queue(
        &self,
        request: Request<workflowservice::PollWorkflowTaskQueueRequest>,
    ) -> Result<Response<workflowservice::PollWorkflowTaskQueueResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let caller_deadline = parse_grpc_deadline(request.metadata());
        let req = request.into_inner();
        // An opted-out poll can still report a build for start history.
        #[allow(deprecated)]
        let stamp = translate::unversioned_poll_stamp(
            req.worker_version_capabilities.as_ref(),
            req.deployment_options.as_ref().is_some_and(|opts| {
                opts.worker_versioning_mode
                    == tokeira_proto::enums::WorkerVersioningMode::Versioned as i32
            }),
        );
        let namespace = req.namespace.clone();
        let mut edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::PollWorkflowTaskQueue,
                translate::poll_request_to_edge(req).map_err(proto_conversion_status),
            )
            .await?;
        edge_req.caller_deadline = caller_deadline;
        debug!(task_queue = %edge_req.task_queue, "poll_workflow_task_queue");
        let edge_resp = tokeira_runtime::scope_worker_stamp(
            stamp,
            self.inner.poll_workflow_task_queue(&headers, edge_req),
        )
        .await?;

        let has_task = edge_resp.is_some();
        let num_queries = edge_resp.as_ref().map(|r| r.queries.len()).unwrap_or(0);
        let num_messages = edge_resp.as_ref().map(|r| r.messages.len()).unwrap_or(0);
        debug!(
            has_task,
            num_queries, num_messages, "poll_workflow_task_queue response"
        );
        Ok(Response::new(match edge_resp {
            Some(resp) => translate::poll_response_to_proto(resp),
            None => workflowservice::PollWorkflowTaskQueueResponse::default(),
        }))
    }

    async fn respond_workflow_task_completed(
        &self,
        mut request: Request<workflowservice::RespondWorkflowTaskCompletedRequest>,
    ) -> Result<Response<workflowservice::RespondWorkflowTaskCompletedResponse>, Status> {
        const METHOD: &str = "respond_workflow_task_completed";
        let started = std::time::Instant::now();
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_mut();
        let reply = self
            .inner
            .admit_workflow_reply(
                &headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondWorkflowTaskCompleted,
            )
            .await
            .inspect_err(|error| {
                crate::workflow_service::record_unobserved_edge_error(
                    METHOD,
                    started,
                    crate::workflow_service::grpc_error_code(error),
                );
            })?;
        // Routing can load the run. Identity and versioning errors must win
        // first, even on a page (service/frontend/workflow_handler.go:1218-1244
        // @ v1.32.0). Count local refusals in the observed call below. The
        // owner of the queries and updates counts each forwarded reply it
        // answers; a forward that gets no answer is counted here.
        let versioned_options = translate::completion_deployment_options(req);
        if versioned_options.is_ok()
            && let Some(mut client) = self
                .workflow_reply_client(&headers, &reply)
                .await
                .inspect_err(|status| {
                    crate::workflow_service::record_unobserved_edge_error(
                        METHOD,
                        started,
                        crate::workflow_service::status_error_code(status.code()),
                    );
                })?
        {
            request.get_mut().task_token = reply.into_task_token();
            return client
                .respond_workflow_task_completed(Self::forwarded_workflow_reply(request))
                .await
                .map(Self::forwarded_workflow_reply_response)
                .map_err(|status| Self::forwarded_reply_error(METHOD, started, status));
        }
        let request = request.into_inner();
        debug!(
            num_commands = request.commands.len(),
            num_query_results = request.query_results.len(),
            num_messages = request.messages.len(),
            "respond_workflow_task_completed"
        );
        let edge_resp = self
            .inner
            .respond_wire_workflow_task_completed(&headers, reply, request, versioned_options)
            .await?;
        debug!("respond_workflow_task_completed success");
        Ok(Response::new(translate::completed_response_to_proto(
            edge_resp,
        )))
    }

    async fn describe_workflow_execution(
        &self,
        request: Request<workflowservice::DescribeWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::DescribeWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::DescribeWorkflowExecution,
                translate::describe_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        debug!(workflow_id = %edge_req.workflow_id, "describe_workflow_execution");
        let edge_resp = self
            .inner
            .describe_workflow_execution_with_types(&headers, edge_req)
            .await;
        match edge_resp {
            Ok((resp, types)) => {
                debug!("describe_workflow_execution success");
                let mut response =
                    translate::describe_response_to_proto_at(resp, self.inner.clock().now());
                if let Some(attrs) = response
                    .workflow_execution_info
                    .as_mut()
                    .and_then(|info| info.search_attributes.as_mut())
                {
                    // Domain conversion infers metadata from the stored variant.
                    // A registry answer replaces that inference without parsing
                    // the data (common/searchattribute/search_attirbute.go:31-43 @ v1.32.0).
                    for (name, kind) in types {
                        if let Some(value) = attrs.indexed_fields.get_mut(&name) {
                            value.metadata.insert(
                                "type".into(),
                                crate::search_attribute_admission::type_name(kind)
                                    .as_bytes()
                                    .to_vec(),
                            );
                        }
                    }
                }
                Ok(Response::new(response))
            }
            Err(e) => {
                debug!(error = %e, "describe_workflow_execution failed");
                Err(e.into())
            }
        }
    }

    async fn list_workflow_executions(
        &self,
        request: Request<workflowservice::ListWorkflowExecutionsRequest>,
    ) -> Result<Response<workflowservice::ListWorkflowExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = translate::list_request_to_edge(request.into_inner())
            .map_err(proto_conversion_status)?;
        let edge_resp = self
            .inner
            .list_workflow_executions(&headers, Action::ListWorkflowExecutions, edge_req)
            .await?;
        Ok(Response::new(translate::list_response_to_proto(edge_resp)))
    }

    async fn count_workflow_executions(
        &self,
        request: Request<workflowservice::CountWorkflowExecutionsRequest>,
    ) -> Result<Response<workflowservice::CountWorkflowExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = translate::count_request_to_edge(request.into_inner())
            .map_err(proto_conversion_status)?;
        let edge_resp = self
            .inner
            .count_workflow_executions(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::count_response_to_proto(edge_resp)))
    }

    async fn poll_activity_task_queue(
        &self,
        request: Request<workflowservice::PollActivityTaskQueueRequest>,
    ) -> Result<Response<workflowservice::PollActivityTaskQueueResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let caller_deadline = parse_grpc_deadline(request.metadata());
        let req = request.into_inner();
        // Retain the complete poll target before the standalone-activity fast
        // path. The edge then authenticates and authorizes the final target
        // before either CHASM or workflow-backed delivery can claim work.
        let mut edge_req = self
            .translated(
                &headers,
                &req.namespace,
                Action::PollActivityTaskQueue,
                translate::poll_activity_request_to_edge(req.clone())
                    .map_err(proto_conversion_status),
            )
            .await?;
        edge_req.caller_deadline = caller_deadline;
        // The permit holds the poll's place under the emergency poll cap until this
        // handler returns, across the standalone pickup and the workflow-activity wait.
        let (context, _permit) = self
            .inner
            .admit_activity_task_queue_poll(&headers, &edge_req)
            .await?;
        // Answer empty at once when the caller's deadline leaves no more than the tail
        // room, after admission (service/frontend/workflow_handler.go:1367-1369
        // @ v1.32.0). With standalone activities on, standalone availability and
        // workflow offers share this deadline, so the poll's first jitter is drawn
        // here (`pollTask`, `service/matching/matching_engine.go:3036-3050 @ v1.32.0`).
        // With them off, this deadline decides only the answer below, and the
        // workflow-activity poll draws again for its own wait. Either way, a task the
        // poll is handed and then discards draws again for the wait that follows.
        let entered = tokio::time::Instant::now();
        let poll_cap = crate::long_poll::activity_poll_cap(&edge_req);
        let Some(poll_deadline) = crate::long_poll::task_poll_deadline(
            edge_req.caller_deadline,
            entered,
            self.inner.long_polls().task_poll_timeout(poll_cap()),
        ) else {
            return Ok(Response::new(
                workflowservice::PollActivityTaskQueueResponse::default(),
            ));
        };
        let task_queue = edge_req.task_queue.clone();
        // Activity and workflow starts take the same capability stamp.
        #[allow(deprecated)]
        let stamp = translate::unversioned_poll_stamp(
            req.worker_version_capabilities.as_ref(),
            edge_req.scoped_versioned,
        );
        let edge_resp = tokeira_runtime::scope_worker_stamp(
            stamp,
            self.inner.poll_activity_task_queue_admitted(
                &headers,
                edge_req,
                context.clone(),
                self.chasm_activity
                    .as_deref()
                    .filter(|bridge| bridge.is_enabled()),
                poll_deadline,
            ),
        )
        .await?;
        let edge_resp = match edge_resp {
            crate::workflow_service::ActivityPollResult::Workflow(response) => response,
            crate::workflow_service::ActivityPollResult::Standalone(task) => {
                if let Some(target) = &task.version_target {
                    let namespace_id = self.resolve_namespace_id(&req.namespace).await?;
                    // Provenance is a storage lifetime judged on the node's clock: get()
                    // in crates/tokeira-storage/src/memory.rs and
                    // crates/tokeira-storage/src/dsql/worker_task_provenance.rs filters
                    // expiry; DSQL's delete_expired also purges it. Sample after pickup:
                    // neither a CHASM start, which reads an embedder's own CHASM clock
                    // when one is set, nor admission before a waiting poll can anchor the
                    // lifetime of the task just served to this worker.
                    let expires_at = standalone_provenance_expiry(
                        self.inner.clock().now(),
                        task.start_to_close_nanos,
                    )
                    // Invalid/overflowing durations reach the common expired-provenance
                    // guard, preserving its standard denial and authorization metric.
                    .unwrap_or(context.received_at);
                    self.inner
                        .register_standalone_task_provenance(
                            &context,
                            &task.task_token,
                            &tokeira_types::WorkerTaskOrigin {
                                namespace_id,
                                normal_task_queue: TaskQueueName(task_queue.clone()),
                                task_class: WorkerTaskClass::Activity,
                                deployment: tokeira_types::DeploymentId(
                                    target.deployment_name.clone(),
                                ),
                                build_id: tokeira_types::BuildId(target.build_id.clone()),
                            },
                            expires_at,
                        )
                        .await?;
                }
                debug!(%task_queue, "poll_activity_task_queue served standalone activity");
                return Ok(Response::new(chasm_activity_poll_response(
                    &req.namespace,
                    task,
                )));
            }
        };

        // Matching can replay an already committed start. Only an original
        // start contributes a sample (service/history/api/recordactivitytaskstarted/api.go:261-282 @ v1.32.0).
        if let Some(task) = &edge_resp
            && !task.replayed
            && let (Some(started), Some(dispatch)) = (
                task.started_time,
                task.current_attempt_scheduled_time.or(task.scheduled_time),
            )
        {
            tokeira_runtime::record_activity_pickup(
                &req.namespace,
                &task_queue,
                (started - dispatch).try_into().unwrap_or_default(),
            );
        }
        let has_task = edge_resp.is_some();
        debug!(has_task, "poll_activity_task_queue response");
        Ok(Response::new(match edge_resp {
            Some(resp) => translate::poll_activity_response_to_proto(resp),
            None => workflowservice::PollActivityTaskQueueResponse::default(),
        }))
    }

    async fn respond_activity_task_completed(
        &self,
        mut request: Request<workflowservice::RespondActivityTaskCompletedRequest>,
    ) -> Result<Response<workflowservice::RespondActivityTaskCompletedResponse>, Status> {
        const METHOD: &str = "respond_activity_task_completed";
        let started = std::time::Instant::now();
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_mut();
        let reply = self
            .inner
            .admit_activity_reply(
                &headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondActivityTaskCompleted,
                self.chasm_activity.as_deref(),
            )
            .await?;
        // Forwarded before any limit below changes it, so the run's owner judges
        // what the worker sent.
        if let Some(mut client) = self
            .activity_reply_client(METHOD, started, &headers, &reply)
            .await?
        {
            request.get_mut().task_token = reply.into_task_token();
            return client
                .respond_activity_task_completed(Self::forwarded_workflow_reply(request))
                .await
                .map(Self::forwarded_workflow_reply_response)
                .map_err(|status| Self::forwarded_reply_error(METHOD, started, status));
        }
        let mut req = request.into_inner();
        // `payload-admission-limits` criterion 2.5.
        if payload_limits::blob_exceeds_limit(
            payload_limits::encoded_size(req.result.as_ref()),
            "RespondActivityTaskCompleted",
        ) {
            self.fail_activity_task(
                reply,
                &headers,
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: req.namespace,
                    failure: Some(payload_limits::server_failure(
                        payload_limits::COMPLETE_RESULT_EXCEEDS_LIMIT,
                    )),
                    identity: req.identity,
                    ..Default::default()
                },
                false,
            )
            .await?;
            return Ok(Response::new(
                translate::respond_activity_completed_to_proto(),
            ));
        }
        if let Some((bridge, token, namespace_id)) = reply.standalone()? {
            // service/frontend/workflow_handler.go:1656-1658 @ v1.32.0.
            translate::validate_identity_length(&req.identity).map_err(proto_conversion_status)?;
            let result = req.result.map(|p| p.encode_to_vec()).unwrap_or_default();
            bridge
                .respond_activity_task_completed_decoded(token, &namespace_id, result, req.identity)
                .await?;
            debug!("respond_activity_task_completed (standalone) success");
            self.inner.finish_standalone_reply(reply).await;
            return Ok(Response::new(
                translate::respond_activity_completed_to_proto(),
            ));
        }
        // Deferred starts use the terminal request's stamp, including an
        // explicitly empty message (service/history/workflow/mutable_state_impl.go:4312-4338,4495,4544 @ v1.32.0).
        #[allow(deprecated)]
        let stamp = req.worker_version.take().map(translate::worker_stamp);
        let edge_req =
            translate::respond_activity_completed_to_edge(req).map_err(proto_conversion_status)?;
        debug!("respond_activity_task_completed");
        let _edge_resp = tokeira_runtime::scope_worker_stamp(
            stamp,
            self.inner
                .respond_activity_task_completed_admitted(&headers, reply, edge_req),
        )
        .await?;
        debug!("respond_activity_task_completed success");
        Ok(Response::new(
            translate::respond_activity_completed_to_proto(),
        ))
    }

    async fn respond_activity_task_failed(
        &self,
        mut request: Request<workflowservice::RespondActivityTaskFailedRequest>,
    ) -> Result<Response<workflowservice::RespondActivityTaskFailedResponse>, Status> {
        const METHOD: &str = "respond_activity_task_failed";
        let started = std::time::Instant::now();
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_mut();
        let reply = self
            .inner
            .admit_activity_reply(
                &headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondActivityTaskFailed,
                self.chasm_activity.as_deref(),
            )
            .await?;
        // Forwarded before any limit below changes it, so the run's owner judges
        // what the worker sent.
        if let Some(mut client) = self
            .activity_reply_client(METHOD, started, &headers, &reply)
            .await?
        {
            request.get_mut().task_token = reply.into_task_token();
            return client
                .respond_activity_task_failed(Self::forwarded_workflow_reply(request))
                .await
                .map(Self::forwarded_workflow_reply_response)
                .map_err(|status| Self::forwarded_reply_error(METHOD, started, status));
        }
        let mut req = request.into_inner();
        // Judged on the failure the worker sent, before an oversized one is
        // replaced below by a server failure
        // (`service/frontend/workflow_handler.go:1851-1867 @ v1.32.0`).
        let non_application_failure = translate::is_non_application_failure(req.failure.as_ref());
        // `payload-admission-limits` criteria 2.6 and 2.8.
        let failures = payload_limits::limit_activity_failure(
            &mut req.last_heartbeat_details,
            &mut req.failure,
            "RespondActivityTaskFailed",
        );
        let checkpoint = req
            .last_heartbeat_details
            .as_ref()
            .map(|details| (req.namespace.clone(), details.go_size()));
        self.fail_activity_task(reply, &headers, req, non_application_failure)
            .await?;
        if let Some((namespace, size)) = checkpoint {
            tokeira_runtime::record_activity_heartbeat(&namespace, size);
        }
        Ok(Response::new(
            workflowservice::RespondActivityTaskFailedResponse { failures },
        ))
    }

    async fn record_activity_task_heartbeat(
        &self,
        mut request: Request<workflowservice::RecordActivityTaskHeartbeatRequest>,
    ) -> Result<Response<workflowservice::RecordActivityTaskHeartbeatResponse>, Status> {
        const METHOD: &str = "record_activity_task_heartbeat";
        let started = std::time::Instant::now();
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_mut();
        let reply = self
            .inner
            .admit_activity_reply(
                &headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RecordActivityTaskHeartbeat,
                self.chasm_activity.as_deref(),
            )
            .await?;
        // Forwarded before any limit below changes it, so the run's owner judges
        // what the worker sent.
        if let Some(mut client) = self
            .activity_reply_client(METHOD, started, &headers, &reply)
            .await?
        {
            request.get_mut().task_token = reply.into_task_token();
            return client
                .record_activity_task_heartbeat(Self::forwarded_workflow_reply(request))
                .await
                .map(Self::forwarded_workflow_reply_response)
                .map_err(|status| Self::forwarded_reply_error(METHOD, started, status));
        }
        let req = request.into_inner();
        // `payload-admission-limits` criterion 2.7.
        if payload_limits::blob_exceeds_limit(
            payload_limits::encoded_size(req.details.as_ref()),
            "RecordActivityTaskHeartbeat",
        ) {
            self.fail_activity_task(
                reply,
                &headers,
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: req.namespace,
                    failure: Some(payload_limits::server_failure(
                        payload_limits::HEARTBEAT_DETAILS_EXCEED_LIMIT,
                    )),
                    identity: req.identity,
                    ..Default::default()
                },
                false,
            )
            .await?;
            return Ok(Response::new(
                workflowservice::RecordActivityTaskHeartbeatResponse {
                    cancel_requested: true,
                    ..Default::default()
                },
            ));
        }
        let size = payload_limits::encoded_size(req.details.as_ref());
        if let Some((bridge, token, namespace_id)) = reply.standalone()? {
            let details = req.details.map(|p| p.encode_to_vec()).unwrap_or_default();
            let cancel_requested = bridge
                .record_heartbeat_decoded(token, &namespace_id, details)
                .await?;
            tokeira_runtime::record_activity_heartbeat(&req.namespace, size);
            return Ok(Response::new(
                workflowservice::RecordActivityTaskHeartbeatResponse {
                    cancel_requested,
                    ..Default::default()
                },
            ));
        }
        let namespace = req.namespace.clone();
        let edge_req = translate::record_heartbeat_to_edge(req).map_err(proto_conversion_status)?;
        let edge_resp = self
            .inner
            .record_activity_task_heartbeat_admitted(&headers, reply, edge_req)
            .await?;
        tokeira_runtime::record_activity_heartbeat(&namespace, size);
        Ok(Response::new(translate::record_heartbeat_to_proto(
            edge_resp,
        )))
    }

    async fn terminate_workflow_execution(
        &self,
        request: Request<workflowservice::TerminateWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::TerminateWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::TerminateWorkflowExecution,
                translate::terminate_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let _edge_resp = self
            .inner
            .terminate_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::terminate_response_to_proto()))
    }

    async fn request_cancel_workflow_execution(
        &self,
        request: Request<workflowservice::RequestCancelWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::RequestCancelWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::RequestCancelWorkflowExecution,
                translate::cancel_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let _edge_resp = self
            .inner
            .request_cancel_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::cancel_response_to_proto()))
    }

    async fn query_workflow(
        &self,
        request: Request<workflowservice::QueryWorkflowRequest>,
    ) -> Result<Response<workflowservice::QueryWorkflowResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let caller_deadline = parse_grpc_deadline(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let mut edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::QueryWorkflow,
                translate::query_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        // Keep resolution, retries and matching on one clock. History's
        // timeout can shorten the caller's deadline but never extend it
        // (service/frontend/workflow_handler.go:3280-3291,
        // client/history/client_gen.go:747-756 @ v1.32.0).
        let now = tokio::time::Instant::now();
        if let Some(deadline) = caller_deadline {
            edge_req.timeout = edge_req
                .timeout
                .min(deadline.saturating_duration_since(now));
        }
        let edge_resp = tokio::time::timeout_at(
            now + edge_req.timeout,
            self.inner.query_workflow(&headers, edge_req),
        )
        .await
        .map_err(|_| EdgeError::QueryTimedOut)??;
        Ok(Response::new(translate::query_response_to_proto(edge_resp)))
    }

    async fn update_workflow_execution(
        &self,
        request: Request<workflowservice::UpdateWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::UpdateWorkflowExecution,
                translate::update_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        debug!(
            update_id = %edge_req.update_id,
            update_name = %edge_req.update_name,
            "update_workflow_execution"
        );
        let request_id = edge_req.request_id.clone();
        let edge_resp = self
            .inner
            .update_workflow_execution(&headers, edge_req)
            .await?;
        debug!(
            stage = ?edge_resp.stage,
            has_outcome = edge_resp.outcome.is_some(),
            "update_workflow_execution success"
        );
        Ok(Response::new(translate::update_response_to_proto(
            edge_resp,
            &namespace,
            &request_id,
        )))
    }

    async fn get_workflow_execution_history(
        &self,
        request: Request<workflowservice::GetWorkflowExecutionHistoryRequest>,
    ) -> Result<Response<workflowservice::GetWorkflowExecutionHistoryResponse>, Status> {
        let caller_deadline = parse_grpc_deadline(request.metadata());
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let mut edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::GetWorkflowExecutionHistory,
                translate::get_history_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        edge_req.caller_deadline = caller_deadline;
        let filter_type = edge_req.history_event_filter_type;
        debug!(
            workflow_id = %edge_req.workflow_id,
            filter_type,
            wait_new_event = edge_req.wait_new_event,
            "get_workflow_execution_history"
        );
        let edge_resp = self
            .inner
            .get_workflow_execution_history(&headers, edge_req)
            .await?;
        let num_events = edge_resp.history.len();
        // `ClientSupportsFeature(FeatureFollowsNextRunID)` is purely header-driven:
        // the comma-delimited `supported-features` metadata must contain
        // "follows-next-run-id" (`version_checker.go:152` + headers.go:17 @ v1.32.0).
        // Legacy clients lacking it get the FixFollowEvents close-event rewrite.
        let client_follows_next_run_id = headers
            .get("supported-features")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|features| features.split(',').any(|f| f == "follows-next-run-id"));
        let resp = translate::get_history_response_to_proto(
            edge_resp,
            filter_type,
            client_follows_next_run_id,
        );
        let filtered_events = resp.history.as_ref().map(|h| h.events.len()).unwrap_or(0);
        debug!(
            num_events,
            filtered_events, "get_workflow_execution_history response"
        );
        Ok(Response::new(resp))
    }

    async fn register_namespace(
        &self,
        request: Request<workflowservice::RegisterNamespaceRequest>,
    ) -> Result<Response<workflowservice::RegisterNamespaceResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = translate::register_namespace_request_to_edge(request.into_inner())
            .map_err(proto_conversion_status)?;
        self.inner.register_namespace(&headers, edge_req).await?;
        Ok(Response::new(workflowservice::RegisterNamespaceResponse {}))
    }
    async fn describe_namespace(
        &self,
        request: Request<workflowservice::DescribeNamespaceRequest>,
    ) -> Result<Response<workflowservice::DescribeNamespaceResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let edge_resp = self
            .inner
            .describe_namespace_in_view(&headers, &req.namespace, &req.id, req.weak_consistency)
            .await?;
        Ok(Response::new(translate::namespace_to_proto(
            edge_resp,
            self.standalone_activities_enabled(),
            self.inner.workflow_pause_enabled(),
        )))
    }
    async fn list_namespaces(
        &self,
        request: Request<workflowservice::ListNamespacesRequest>,
    ) -> Result<Response<workflowservice::ListNamespacesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_resp = self.inner.list_namespaces(&headers).await?;
        Ok(Response::new(translate::list_namespaces_to_proto(
            edge_resp,
            self.standalone_activities_enabled(),
            self.inner.workflow_pause_enabled(),
        )))
    }
    async fn update_namespace(
        &self,
        request: Request<workflowservice::UpdateNamespaceRequest>,
    ) -> Result<Response<workflowservice::UpdateNamespaceResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::UpdateNamespace,
                translate::update_namespace_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self.inner.update_namespace(&headers, edge_req).await?;
        Ok(Response::new(
            translate::update_namespace_response_to_proto(
                edge_resp,
                self.standalone_activities_enabled(),
                self.inner.workflow_pause_enabled(),
            ),
        ))
    }
    async fn deprecate_namespace(
        &self,
        request: Request<workflowservice::DeprecateNamespaceRequest>,
    ) -> Result<Response<workflowservice::DeprecateNamespaceResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        self.inner
            .deprecate_namespace(&headers, &req.namespace)
            .await?;
        Ok(Response::new(
            workflowservice::DeprecateNamespaceResponse {},
        ))
    }
    async fn execute_multi_operation(
        &self,
        request: Request<workflowservice::ExecuteMultiOperationRequest>,
    ) -> Result<Response<workflowservice::ExecuteMultiOperationResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        // Policy names the outer call even when a start fails translation.
        // Its namespace must resolve before either operation can supply a fault
        // (common/authorization/interceptor.go:160-184 and
        // service/frontend/workflow_handler.go:764-783,817-839,857-864 @ v1.32.0).
        let context = self
            .admit_namespace_request(
                &headers,
                &req.namespace,
                Action::ExecuteMultiOperation,
                false,
            )
            .await?;
        let edge_req = match translate::multi_operation_request_to_edge_with_identities(
            req,
            self.inner.identities().as_ref(),
        ) {
            Ok(edge_req) => edge_req,
            // A refused update still needs the start's own fault in the detail
            // (service/frontend/workflow_handler.go:817-839 @ v1.32.0).
            Err(translate::MultiOperationRequestError::StartUnsettled {
                namespace,
                admission,
                update,
            }) => {
                let start_fault = self
                    .inner
                    .multi_operation_start_refusal_admitted(
                        &headers,
                        &namespace,
                        (*admission).clone(),
                        context,
                    )
                    .await?;
                return Err(translate::multi_operation_request_error_to_status(
                    translate::MultiOperationRequestError::StartUnsettled {
                        namespace,
                        admission,
                        update,
                    }
                    .settle_start(start_fault),
                ));
            }
            Err(error) => return Err(translate::multi_operation_request_error_to_status(error)),
        };
        debug!(
            workflow_id = %edge_req.start.workflow_id,
            update_id = %edge_req.update.update_id,
            update_name = %edge_req.update.update_name,
            "execute_multi_operation"
        );
        let namespace = edge_req.namespace.clone();
        let request_id = edge_req.update.request_id.clone();
        match self
            .inner
            .execute_multi_operation_admitted(&headers, edge_req, context)
            .await?
        {
            crate::translate::ExecuteMultiOperationOutcome::Completed(edge_resp) => {
                debug!(
                    run_id = %edge_resp.run_id.0,
                    started = edge_resp.started,
                    "execute_multi_operation success"
                );
                Ok(Response::new(translate::multi_operation_response_to_proto(
                    edge_resp,
                    &namespace,
                    &request_id,
                )))
            }
            // A post-validation leg failure: top-level code = the failing
            // op's code, message "Update-with-Start could not be executed.",
            // per-op statuses (failing op's own error + Aborted/OK sibling)
            // in the MultiOperationExecutionFailure detail (Req 4).
            crate::translate::ExecuteMultiOperationOutcome::Failed(failure) => {
                Err(translate::multi_operation_failure_to_status(failure))
            }
        }
    }
    async fn get_workflow_execution_history_reverse(
        &self,
        request: Request<workflowservice::GetWorkflowExecutionHistoryReverseRequest>,
    ) -> Result<Response<workflowservice::GetWorkflowExecutionHistoryReverseResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::GetWorkflowExecutionHistoryReverse,
                translate::get_history_reverse_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .get_workflow_execution_history_reverse(&headers, edge_req)
            .await?;
        Ok(Response::new(
            translate::get_history_reverse_response_to_proto(edge_resp),
        ))
    }
    async fn respond_workflow_task_failed(
        &self,
        mut request: Request<workflowservice::RespondWorkflowTaskFailedRequest>,
    ) -> Result<Response<workflowservice::RespondWorkflowTaskFailedResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_mut();
        let reply = self
            .inner
            .admit_workflow_reply(
                &headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondWorkflowTaskFailed,
            )
            .await?;
        // Owner-local queries and updates must see the original wire request.
        if let Some(mut client) = self.workflow_reply_client(&headers, &reply).await? {
            request.get_mut().task_token = reply.into_task_token();
            return client
                .respond_workflow_task_failed(Self::forwarded_workflow_reply(request))
                .await
                .map(Self::forwarded_workflow_reply_response)
                .map_err(Self::forwarded_peer_error);
        }
        let mut req = request.into_inner();
        // `payload-admission-limits` criterion 2.6.
        if let Some(replacement) =
            payload_limits::oversized_replacement(req.failure.as_ref(), "RespondWorkflowTaskFailed")
        {
            req.failure = Some(replacement);
        }
        let failure_cause = translate::wft_failed_cause_from_proto(req.cause);
        let failure_details = req
            .failure
            .as_ref()
            .map(tokeira_proto::conversions::common::failure_to_payload);
        debug!(cause = req.cause, "respond_workflow_task_failed");
        // A speculative failure can materialize a start from this report
        // (service/history/api/respondworkflowtaskfailed/api.go:103-118 @ v1.32.0).
        #[allow(deprecated)]
        let stamp = req.worker_version.map(translate::worker_stamp);
        tokeira_runtime::scope_worker_stamp(
            stamp,
            self.inner.respond_workflow_task_failed_admitted(
                &headers,
                reply,
                failure_cause,
                failure_details,
                req.identity,
            ),
        )
        .await?;
        Ok(Response::new(
            workflowservice::RespondWorkflowTaskFailedResponse {},
        ))
    }
    async fn record_activity_task_heartbeat_by_id(
        &self,
        request: Request<workflowservice::RecordActivityTaskHeartbeatByIdRequest>,
    ) -> Result<Response<workflowservice::RecordActivityTaskHeartbeatByIdResponse>, Status> {
        let headers = &metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                headers,
                &namespace,
                Action::RecordActivityTaskHeartbeatById,
                |context| async move {
                    if let Some(mut client) = self
                        .activity_reply_by_id_client(
                            headers,
                            &context,
                            &request.get_ref().workflow_id,
                        )
                        .await?
                    {
                        return client
                            .record_activity_task_heartbeat_by_id(Self::forwarded_workflow_reply(
                                request,
                            ))
                            .await
                            .map(Self::forwarded_workflow_reply_response)
                            .map_err(Self::forwarded_status);
                    }
                    let req = request.into_inner();
                    // The heartbeat has no identity check
                    // (service/frontend/workflow_handler.go:1510-1537 @ v1.32.0).
                    self.validate_activity_by_id(&req.activity_id, None, &req.workflow_id)?;
                    if payload_limits::blob_exceeds_limit(
                        payload_limits::encoded_size(req.details.as_ref()),
                        "RecordActivityTaskHeartbeatById",
                    ) {
                        self.fail_activity_task_by_id(
                            context,
                            workflowservice::RespondActivityTaskFailedByIdRequest {
                                namespace: req.namespace,
                                workflow_id: req.workflow_id,
                                run_id: req.run_id,
                                activity_id: req.activity_id,
                                failure: Some(payload_limits::server_failure(
                                    payload_limits::HEARTBEAT_DETAILS_EXCEED_LIMIT,
                                )),
                                identity: req.identity,
                                ..Default::default()
                            },
                        )
                        .await?;
                        return Ok(Response::new(
                            workflowservice::RecordActivityTaskHeartbeatByIdResponse {
                                cancel_requested: true,
                                ..Default::default()
                            },
                        ));
                    }
                    // Empty workflow id discriminates a standalone activity, as on the other
                    // by-id RPCs (`service/frontend/workflow_handler.go:1530-1539 @ v1.32.0`).
                    let size = payload_limits::encoded_size(req.details.as_ref());
                    if let Some(bridge) = &self.chasm_activity
                        && req.workflow_id.is_empty()
                    {
                        let namespace_id = context.namespace_id()?;
                        let details = req.details.map(|p| p.encode_to_vec()).unwrap_or_default();
                        let cancel_requested = bridge
                            .heartbeat_by_id(
                                &namespace_id.0.to_string(),
                                &req.activity_id,
                                &req.run_id,
                                details,
                            )
                            .await?;
                        tokeira_runtime::record_activity_heartbeat(&req.namespace, size);
                        return Ok(Response::new(
                            workflowservice::RecordActivityTaskHeartbeatByIdResponse {
                                cancel_requested,
                                ..Default::default()
                            },
                        ));
                    }
                    let namespace = req.namespace.clone();
                    let edge_req = translate::record_activity_heartbeat_by_id_to_edge(req)
                        .map_err(proto_conversion_error)?;
                    let edge_resp = self
                        .inner
                        .record_activity_task_heartbeat_by_id_admitted(context, edge_req)
                        .await?;
                    tokeira_runtime::record_activity_heartbeat(&namespace, size);
                    Ok(Response::new(
                        translate::record_activity_heartbeat_by_id_to_proto(edge_resp),
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }
    async fn respond_activity_task_completed_by_id(
        &self,
        request: Request<workflowservice::RespondActivityTaskCompletedByIdRequest>,
    ) -> Result<Response<workflowservice::RespondActivityTaskCompletedByIdResponse>, Status> {
        let headers = &metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                headers,
                &namespace,
                Action::RespondActivityTaskCompletedById,
                |context| async move {
                    if let Some(mut client) = self
                        .activity_reply_by_id_client(
                            headers,
                            &context,
                            &request.get_ref().workflow_id,
                        )
                        .await?
                    {
                        return client
                            .respond_activity_task_completed_by_id(Self::forwarded_workflow_reply(
                                request,
                            ))
                            .await
                            .map(Self::forwarded_workflow_reply_response)
                            .map_err(Self::forwarded_status);
                    }
                    let req = request.into_inner();
                    self.validate_activity_by_id(
                        &req.activity_id,
                        Some(&req.identity),
                        &req.workflow_id,
                    )?;
                    if payload_limits::blob_exceeds_limit(
                        payload_limits::encoded_size(req.result.as_ref()),
                        "RespondActivityTaskCompletedById",
                    ) {
                        self.fail_activity_task_by_id(
                            context,
                            workflowservice::RespondActivityTaskFailedByIdRequest {
                                namespace: req.namespace,
                                workflow_id: req.workflow_id,
                                run_id: req.run_id,
                                activity_id: req.activity_id,
                                failure: Some(payload_limits::server_failure(
                                    payload_limits::COMPLETE_RESULT_EXCEEDS_LIMIT,
                                )),
                                identity: req.identity,
                                ..Default::default()
                            },
                        )
                        .await?;
                        return Ok(Response::new(
                            translate::respond_activity_completed_by_id_to_proto(),
                        ));
                    }
                    // An empty workflow id on a by-id respond is v1.32.0's discriminator for a
                    // standalone activity (`service/frontend/workflow_handler.go:1587-1596 @ v1.32.0` — empty
                    // workflow_id ⇒ build a component-ref token). A present workflow id is a
                    // workflow activity and falls through to the inner path unchanged.
                    if let Some(bridge) = &self.chasm_activity
                        && req.workflow_id.is_empty()
                    {
                        let namespace_id = context.namespace_id()?;
                        let result = req.result.map(|p| p.encode_to_vec()).unwrap_or_default();
                        bridge
                            .complete_by_id(
                                &namespace_id.0.to_string(),
                                &req.activity_id,
                                &req.run_id,
                                result,
                                req.identity,
                            )
                            .await?;
                        return Ok(Response::new(
                            translate::respond_activity_completed_by_id_to_proto(),
                        ));
                    }
                    let edge_req = translate::respond_activity_completed_by_id_to_edge(req)
                        .map_err(proto_conversion_error)?;
                    let _edge_resp = self
                        .inner
                        .respond_activity_task_completed_by_id_admitted(context, edge_req)
                        .await?;
                    Ok(Response::new(
                        translate::respond_activity_completed_by_id_to_proto(),
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }
    async fn respond_activity_task_failed_by_id(
        &self,
        request: Request<workflowservice::RespondActivityTaskFailedByIdRequest>,
    ) -> Result<Response<workflowservice::RespondActivityTaskFailedByIdResponse>, Status> {
        let headers = &metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                headers,
                &namespace,
                Action::RespondActivityTaskFailedById,
                |context| async move {
                    if let Some(mut client) = self
                        .activity_reply_by_id_client(
                            headers,
                            &context,
                            &request.get_ref().workflow_id,
                        )
                        .await?
                    {
                        return client
                            .respond_activity_task_failed_by_id(Self::forwarded_workflow_reply(
                                request,
                            ))
                            .await
                            .map(Self::forwarded_workflow_reply_response)
                            .map_err(Self::forwarded_status);
                    }
                    let mut req = request.into_inner();
                    // The call by ID accepts any kind of failure: only the call by task
                    // token requires an application failure
                    // (service/frontend/workflow_handler.go:1851-1853,1917-1961 @ v1.32.0).
                    self.validate_activity_by_id(
                        &req.activity_id,
                        Some(&req.identity),
                        &req.workflow_id,
                    )?;
                    let failures = payload_limits::limit_activity_failure(
                        &mut req.last_heartbeat_details,
                        &mut req.failure,
                        "RespondActivityTaskFailedById",
                    );
                    let checkpoint = req
                        .last_heartbeat_details
                        .as_ref()
                        .map(|details| (req.namespace.clone(), details.go_size()));
                    self.fail_activity_task_by_id(context, req).await?;
                    if let Some((namespace, size)) = checkpoint {
                        tokeira_runtime::record_activity_heartbeat(&namespace, size);
                    }
                    Ok(Response::new(
                        workflowservice::RespondActivityTaskFailedByIdResponse { failures },
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }
    async fn respond_activity_task_canceled(
        &self,
        mut request: Request<workflowservice::RespondActivityTaskCanceledRequest>,
    ) -> Result<Response<workflowservice::RespondActivityTaskCanceledResponse>, Status> {
        const METHOD: &str = "respond_activity_task_canceled";
        let started = std::time::Instant::now();
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_mut();
        let reply = self
            .inner
            .admit_activity_reply(
                &headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondActivityTaskCanceled,
                self.chasm_activity.as_deref(),
            )
            .await?;
        // Forwarded before any limit below changes it, so the run's owner judges
        // what the worker sent.
        if let Some(mut client) = self
            .activity_reply_client(METHOD, started, &headers, &reply)
            .await?
        {
            request.get_mut().task_token = reply.into_task_token();
            return client
                .respond_activity_task_canceled(Self::forwarded_workflow_reply(request))
                .await
                .map(Self::forwarded_workflow_reply_response)
                .map_err(|status| Self::forwarded_reply_error(METHOD, started, status));
        }
        let req = request.into_inner();
        // `payload-admission-limits` criterion 2.5.
        if payload_limits::blob_exceeds_limit(
            payload_limits::encoded_size(req.details.as_ref()),
            "RespondActivityTaskCanceled",
        ) {
            self.fail_activity_task(
                reply,
                &headers,
                workflowservice::RespondActivityTaskFailedRequest {
                    namespace: req.namespace,
                    failure: Some(payload_limits::server_failure(
                        payload_limits::CANCEL_DETAILS_EXCEED_LIMIT,
                    )),
                    identity: req.identity,
                    ..Default::default()
                },
                false,
            )
            .await?;
            return Ok(Response::new(
                translate::respond_activity_canceled_to_proto(),
            ));
        }
        if let Some((bridge, token, namespace_id)) = reply.standalone()? {
            // service/frontend/workflow_handler.go:2072-2074 @ v1.32.0.
            translate::validate_identity_length(&req.identity).map_err(proto_conversion_status)?;
            let details = req.details.map(|p| p.encode_to_vec()).unwrap_or_default();
            bridge
                .respond_activity_task_canceled_decoded(token, &namespace_id, details)
                .await?;
            self.inner.finish_standalone_reply(reply).await;
            return Ok(Response::new(
                translate::respond_activity_canceled_to_proto(),
            ));
        }
        let edge_req =
            translate::respond_activity_canceled_to_edge(req).map_err(proto_conversion_status)?;
        let _edge_resp = self
            .inner
            .respond_activity_task_canceled_admitted(&headers, reply, edge_req)
            .await?;
        Ok(Response::new(
            translate::respond_activity_canceled_to_proto(),
        ))
    }
    async fn respond_activity_task_canceled_by_id(
        &self,
        request: Request<workflowservice::RespondActivityTaskCanceledByIdRequest>,
    ) -> Result<Response<workflowservice::RespondActivityTaskCanceledByIdResponse>, Status> {
        let headers = &metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                headers,
                &namespace,
                Action::RespondActivityTaskCanceledById,
                |context| async move {
                    if let Some(mut client) = self
                        .activity_reply_by_id_client(
                            headers,
                            &context,
                            &request.get_ref().workflow_id,
                        )
                        .await?
                    {
                        return client
                            .respond_activity_task_canceled_by_id(Self::forwarded_workflow_reply(
                                request,
                            ))
                            .await
                            .map(Self::forwarded_workflow_reply_response)
                            .map_err(Self::forwarded_status);
                    }
                    let req = request.into_inner();
                    self.validate_activity_by_id(
                        &req.activity_id,
                        Some(&req.identity),
                        &req.workflow_id,
                    )?;
                    if payload_limits::blob_exceeds_limit(
                        payload_limits::encoded_size(req.details.as_ref()),
                        "RespondActivityTaskCanceledById",
                    ) {
                        self.fail_activity_task_by_id(
                            context,
                            workflowservice::RespondActivityTaskFailedByIdRequest {
                                namespace: req.namespace,
                                workflow_id: req.workflow_id,
                                run_id: req.run_id,
                                activity_id: req.activity_id,
                                failure: Some(payload_limits::server_failure(
                                    payload_limits::CANCEL_DETAILS_EXCEED_LIMIT,
                                )),
                                identity: req.identity,
                                ..Default::default()
                            },
                        )
                        .await?;
                        return Ok(Response::new(
                            translate::respond_activity_canceled_by_id_to_proto(),
                        ));
                    }
                    if let Some(bridge) = &self.chasm_activity
                        && req.workflow_id.is_empty()
                    {
                        let namespace_id = context.namespace_id()?;
                        let details = req.details.map(|p| p.encode_to_vec()).unwrap_or_default();
                        bridge
                            .cancel_by_id(
                                &namespace_id.0.to_string(),
                                &req.activity_id,
                                &req.run_id,
                                details,
                            )
                            .await?;
                        return Ok(Response::new(
                            translate::respond_activity_canceled_by_id_to_proto(),
                        ));
                    }
                    let edge_req = translate::respond_activity_canceled_by_id_to_edge(req)
                        .map_err(proto_conversion_error)?;
                    let _edge_resp = self
                        .inner
                        .respond_activity_task_canceled_by_id_admitted(context, edge_req)
                        .await?;
                    Ok(Response::new(
                        translate::respond_activity_canceled_by_id_to_proto(),
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }
    async fn signal_with_start_workflow_execution(
        &self,
        request: Request<workflowservice::SignalWithStartWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::SignalWithStartWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::SignalWithStartWorkflowExecution,
                translate::signal_with_start_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let workflow_id = edge_req.workflow_id.clone();
        let edge_resp = self
            .inner
            .signal_with_start_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(
            translate::signal_with_start_response_to_proto(edge_resp, namespace, workflow_id),
        ))
    }
    async fn reset_workflow_execution(
        &self,
        request: Request<workflowservice::ResetWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::ResetWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::ResetWorkflowExecution,
                translate::reset_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .reset_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::reset_response_to_proto(edge_resp)))
    }
    async fn delete_workflow_execution(
        &self,
        request: Request<workflowservice::DeleteWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::DeleteWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::DeleteWorkflowExecution,
                translate::delete_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        self.inner
            .delete_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::DeleteWorkflowExecutionResponse {},
        ))
    }
    async fn list_open_workflow_executions(
        &self,
        request: Request<workflowservice::ListOpenWorkflowExecutionsRequest>,
    ) -> Result<Response<workflowservice::ListOpenWorkflowExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::ListOpenWorkflowExecutions,
                translate::list_open_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .list_workflow_executions(&headers, Action::ListOpenWorkflowExecutions, edge_req)
            .await?;
        Ok(Response::new(translate::list_open_response_to_proto(
            edge_resp,
        )))
    }
    async fn list_closed_workflow_executions(
        &self,
        request: Request<workflowservice::ListClosedWorkflowExecutionsRequest>,
    ) -> Result<Response<workflowservice::ListClosedWorkflowExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::ListClosedWorkflowExecutions,
                translate::list_closed_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .list_workflow_executions(&headers, Action::ListClosedWorkflowExecutions, edge_req)
            .await?;
        Ok(Response::new(translate::list_closed_response_to_proto(
            edge_resp,
        )))
    }
    async fn list_archived_workflow_executions(
        &self,
        request: Request<workflowservice::ListArchivedWorkflowExecutionsRequest>,
    ) -> Result<Response<workflowservice::ListArchivedWorkflowExecutionsResponse>, Status> {
        // Tokeira has no archive, so it answers as a cluster without visibility
        // archival. Rows of the visibility store would pass live records off as
        // archived ones. The page size is still checked first
        // (service/frontend/workflow_handler.go:2768-2784 and
        // service/frontend/errors.go:35,80 @ v1.32.0).
        let refusal = if request.get_ref().page_size > VISIBILITY_ARCHIVAL_QUERY_MAX_PAGE_SIZE {
            Status::invalid_argument(format!(
                "PageSize is larger than allowed {VISIBILITY_ARCHIVAL_QUERY_MAX_PAGE_SIZE}."
            ))
        } else {
            Status::invalid_argument("Cluster is not configured for visibility archival.")
        };
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::ListArchivedWorkflowExecutions,
            refusal,
        )
        .await
    }
    async fn scan_workflow_executions(
        &self,
        request: Request<workflowservice::ScanWorkflowExecutionsRequest>,
    ) -> Result<Response<workflowservice::ScanWorkflowExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = translate::scan_request_to_edge(request.into_inner())
            .map_err(proto_conversion_status)?;
        let edge_resp = self
            .inner
            .list_workflow_executions(&headers, Action::ScanWorkflowExecutions, edge_req)
            .await?;
        Ok(Response::new(translate::scan_response_to_proto(edge_resp)))
    }
    async fn get_search_attributes(
        &self,
        request: Request<workflowservice::GetSearchAttributesRequest>,
    ) -> Result<Response<workflowservice::GetSearchAttributesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let attrs = self.inner.get_search_attributes(&headers).await?;
        let mut keys = standard_search_attributes();
        for attr in attrs {
            keys.insert(
                attr.name,
                indexed_value_type_from_edge(&attr.attr_type)? as i32,
            );
        }
        Ok(Response::new(
            workflowservice::GetSearchAttributesResponse { keys },
        ))
    }
    async fn respond_query_task_completed(
        &self,
        request: Request<workflowservice::RespondQueryTaskCompletedRequest>,
    ) -> Result<Response<workflowservice::RespondQueryTaskCompletedResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        const METHOD: &str = "respond_query_task_completed";
        let req = request.get_ref();
        if let Some(mut home) = self
            .matching_reply_client(
                METHOD,
                &headers,
                &req.namespace,
                &req.task_token,
                Action::RespondQueryTaskCompleted,
            )
            .await?
        {
            return Self::send_matching_reply_on(METHOD, request, async |request| {
                home.respond_query_task_completed(request).await
            })
            .await;
        }
        let req = request.into_inner();
        let reply = self
            .inner
            .admit_query_reply(&headers, &req.namespace, req.task_token)
            .await?;
        // A result over the blob size limit is delivered as a failed result
        // and the call succeeds (`workflow_handler.go:2937-2957 @ v1.32.0`;
        // `workflow-task-command-limits` criterion 2.11).
        let oversized = payload_limits::blob_exceeds_limit(
            payload_limits::encoded_size(req.query_result.as_ref()),
            "RespondQueryTaskCompleted",
        );
        let result = match tokeira_proto::enums::QueryResultType::try_from(req.completed_type)
            .unwrap_or(tokeira_proto::enums::QueryResultType::Failed)
        {
            _ if oversized => tokeira_runtime::QueryResult::Failed {
                message: payload_limits::BLOB_SIZE_EXCEEDS_LIMIT.to_owned(),
                failure: None,
            },
            tokeira_proto::enums::QueryResultType::Answered => {
                tokeira_runtime::QueryResult::Completed {
                    result: req
                        .query_result
                        .as_ref()
                        .map(tokeira_proto::conversions::common::payloads_to_domain)
                        .unwrap_or_default(),
                }
            }
            tokeira_proto::enums::QueryResultType::Failed
            | tokeira_proto::enums::QueryResultType::Unspecified => {
                tokeira_runtime::QueryResult::Failed {
                    message: req.error_message,
                    failure: req
                        .failure
                        .as_ref()
                        .map(tokeira_proto::conversions::common::failure_to_payload),
                }
            }
        };
        self.inner
            .respond_query_task_completed_admitted(&headers, reply, result)
            .await?;
        Ok(Response::new(
            workflowservice::RespondQueryTaskCompletedResponse {},
        ))
    }
    async fn reset_sticky_task_queue(
        &self,
        request: Request<workflowservice::ResetStickyTaskQueueRequest>,
    ) -> Result<Response<workflowservice::ResetStickyTaskQueueResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        // service/frontend/workflow_handler.go:2987-2989 @ v1.32.0.
        let (workflow_id, run_id) = self
            .translated(
                &headers,
                &req.namespace,
                Action::ResetStickyTaskQueue,
                translate::execution_to_edge(req.execution.as_ref())
                    .map_err(proto_conversion_status),
            )
            .await?;
        self.inner
            .reset_sticky_task_queue(&headers, req.namespace, workflow_id, run_id)
            .await?;
        Ok(Response::new(
            workflowservice::ResetStickyTaskQueueResponse {},
        ))
    }
    async fn record_worker_heartbeat(
        &self,
        request: Request<workflowservice::RecordWorkerHeartbeatRequest>,
    ) -> Result<Response<workflowservice::RecordWorkerHeartbeatResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let context = self
            .inner
            .admit_worker_request(
                &headers,
                Some(&req.namespace),
                Action::RecordWorkerHeartbeat,
                false,
            )
            .await?;
        let namespace_id = context
            .namespace
            .as_ref()
            .map(|namespace| namespace.namespace_id)
            .ok_or_else(|| Status::internal("worker heartbeat admitted without namespace"))?;
        let heartbeat_count = req.worker_heartbeat.len();
        let heartbeats = req
            .worker_heartbeat
            .iter()
            .cloned()
            .map(|proto| {
                worker_heartbeat::worker_heartbeat_from_proto(
                    namespace_id,
                    proto,
                    context.received_at,
                    context.auth_principal.as_ref(),
                )
            })
            .collect::<Vec<_>>();
        for heartbeat in &heartbeats {
            self.inner
                .authorize_worker_heartbeat(&context, Action::RecordWorkerHeartbeat, heartbeat)
                .await?;
        }
        let namespace = req.namespace.clone();
        if let Some(peer) = self.inner.inventory.peer(namespace_id, &headers).await? {
            return peer
                .call(req, |mut client, request| async move {
                    client.record_worker_heartbeat(request).await
                })
                .await;
        }
        self.inner
            .inventory
            .insert(namespace_id, &namespace, req.worker_heartbeat, heartbeats)?;
        debug!(
            rpc = "RecordWorkerHeartbeat",
            namespace = %namespace,
            heartbeat_count,
            "record_worker_heartbeat"
        );
        Ok(Response::new(
            workflowservice::RecordWorkerHeartbeatResponse {},
        ))
    }
    async fn shutdown_worker(
        &self,
        request: Request<workflowservice::ShutdownWorkerRequest>,
    ) -> Result<Response<workflowservice::ShutdownWorkerResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let context = self
            .inner
            .admit_worker_request(
                &headers,
                Some(&req.namespace),
                Action::ShutdownWorker,
                false,
            )
            .await?;
        let namespace_id = context
            .namespace
            .as_ref()
            .map(|namespace| namespace.namespace_id)
            .ok_or_else(|| Status::internal("worker shutdown admitted without namespace"))?;
        check_text("TaskQueue", &req.task_queue).map_err(Status::invalid_argument)?;
        check_text("TaskQueue", &req.sticky_task_queue).map_err(Status::invalid_argument)?;
        let shutdown_heartbeat = req.worker_heartbeat.clone().map(|proto| {
            worker_heartbeat::worker_heartbeat_from_proto(
                namespace_id,
                proto,
                context.received_at,
                context.auth_principal.as_ref(),
            )
        });
        if let Some(heartbeat) = shutdown_heartbeat.as_ref() {
            self.inner
                .authorize_worker_heartbeat(&context, Action::ShutdownWorker, heartbeat)
                .await?;
        }
        let forwarded = observation_only(&headers);
        self.inner
            .authorize_scoped_worker_shutdown(&context, &req, forwarded)
            .await?;
        if forwarded {
            if let Some(heartbeat) = shutdown_heartbeat {
                self.inner
                    .inventory
                    .accept_forwarded(
                        namespace_id,
                        &req.namespace,
                        req.worker_heartbeat,
                        vec![heartbeat],
                    )
                    .await?;
            }
            return Ok(Response::new(workflowservice::ShutdownWorkerResponse {}));
        }

        // A slow final heartbeat must not leave the worker eligible for tasks.
        // Wait for all three operations before replying, including a failed
        // observation (service/frontend/workflow_handler.go:3017-3064 @ v1.32.0).
        let unload = async {
            // Workers that never cached a workflow can omit the sticky queue
            // (service/frontend/workflow_handler.go:3051-3059 @ v1.32.0).
            if req.sticky_task_queue.is_empty() {
                return Ok(());
            }
            let queue = TaskQueueName(req.sticky_task_queue.clone());
            let worker = WorkerIdentity(req.identity.clone());
            // Also on this node when it isn't the queue's home. A worker that has
            // said that it is stopping gets nothing more, although v1.32.0 lets it
            // poll by default (common/dynamicconfig/constants.go:3597).
            self.inner
                .broker()
                .deny_worker(namespace_id, queue.clone(), worker.clone())
                .await;
            // A runtime that matches a namespace's tasks past the broker above
            // unloads the queue there.
            self.inner
                .unload_sticky_task_queue(namespace_id, queue.clone())
                .await;
            match &self.inner.poll_records {
                Some(homes) => {
                    homes
                        .release_sticky_queue(namespace_id, &queue, &worker)
                        .await
                }
                None => Ok(()),
            }
        };
        let cancel = async {
            if !req.task_queue.is_empty() {
                // Nexus requires explicit selection. Older SDKs omit the list
                // (service/frontend/workflow_handler.go:3083-3089 @ v1.32.0).
                let task_classes = shutdown_worker_task_classes(&req.task_queue_types);
                self.inner
                    .cancel_outstanding_worker_polls(
                        namespace_id,
                        TaskQueueName(req.task_queue.clone()),
                        WorkerIdentity(req.identity.clone()),
                        &task_classes,
                    )
                    .await;
            }
        };
        let record = async {
            if let Some(heartbeat) = shutdown_heartbeat {
                if let Some(peer) = self.inner.inventory.peer(namespace_id, &headers).await? {
                    peer.call(req.clone(), |mut client, request| async move {
                        client.shutdown_worker(request).await
                    })
                    .await?;
                } else {
                    self.inner.inventory.insert(
                        namespace_id,
                        &req.namespace,
                        req.worker_heartbeat.clone(),
                        vec![heartbeat],
                    )?;
                }
            }
            Ok::<_, Status>(())
        };
        let (released, (), recorded) = tokio::join!(unload, cancel, record);
        if let Err(error) = recorded {
            tracing::warn!(?error, "failed to store shutdown worker heartbeat");
        }
        // Of the three, only the sticky queue's error reaches the caller
        // (service/frontend/workflow_handler.go:3030-3066 @ v1.32.0).
        released.map(|()| Response::new(workflowservice::ShutdownWorkerResponse {}))
    }
    async fn describe_task_queue(
        &self,
        request: Request<workflowservice::DescribeTaskQueueRequest>,
    ) -> Result<Response<workflowservice::DescribeTaskQueueResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::DescribeTaskQueue,
                translate::describe_task_queue_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self.inner.describe_task_queue(&headers, edge_req).await?;
        Ok(Response::new(
            translate::describe_task_queue_response_to_proto(edge_resp),
        ))
    }
    async fn get_cluster_info(
        &self,
        request: Request<workflowservice::GetClusterInfoRequest>,
    ) -> Result<Response<workflowservice::GetClusterInfoResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_resp = self.inner.get_cluster_info(&headers).await?;
        Ok(Response::new(translate::cluster_info_to_proto(edge_resp)))
    }
    async fn get_system_info(
        &self,
        request: Request<workflowservice::GetSystemInfoRequest>,
    ) -> Result<Response<workflowservice::GetSystemInfoResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_resp = self.inner.get_system_info(&headers).await?;
        Ok(Response::new(translate::system_info_to_proto(edge_resp)))
    }
    async fn list_task_queue_partitions(
        &self,
        request: Request<workflowservice::ListTaskQueuePartitionsRequest>,
    ) -> Result<Response<workflowservice::ListTaskQueuePartitionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::ListTaskQueuePartitions,
                translate::list_task_queue_partitions_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .list_task_queue_partitions(&headers, edge_req)
            .await?;
        Ok(Response::new(
            translate::list_task_queue_partitions_response_to_proto(edge_resp),
        ))
    }
    async fn create_schedule(
        &self,
        request: Request<workflowservice::CreateScheduleRequest>,
    ) -> Result<Response<workflowservice::CreateScheduleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let mut request = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &request.namespace, Action::CreateSchedule)
            .await?;
        let attributes = schedule::admit_create_schedule_request(
            self.inner.visibility(),
            namespace_id,
            &mut request,
        )
        .await?;
        let store = self.inner.schedule_store();
        let now = self.inner.clock().now();
        let memo = schedule::InitialMemoSize::of(&request);
        let request_id = request.request_id.clone();
        let (_, schedule_id, entry, initial_patch) = schedule::create_schedule_with_attributes(
            request,
            namespace_id,
            now,
            Some(attributes),
        )?;
        schedule::validate_create_schedule_memo(&store, &memo, &entry).await?;
        let created = self
            .inner
            .create_schedule(entry, initial_patch, &request_id)
            .await;
        let conflict_token = match created {
            Ok(token) => token,
            Err(ScheduleError::AlreadyExists) => {
                // V1 schedules are backed by a scheduler workflow in Temporal,
                // so duplicate creation deliberately preserves the typed
                // WorkflowExecutionAlreadyStarted detail that SDKs translate to
                // ErrScheduleAlreadyRunning (`workflow_handler.go:3723-3729 @
                // v1.32.0`).
                return Err(workflow_already_started_status(
                    format!("schedule {:?} is already registered", schedule_id.0),
                    String::new(),
                    String::new(),
                    String::new(),
                ));
            }
            Err(error) => return Err(schedule_error_status(error)),
        };
        Ok(Response::new(workflowservice::CreateScheduleResponse {
            conflict_token,
        }))
    }

    async fn describe_schedule(
        &self,
        request: Request<workflowservice::DescribeScheduleRequest>,
    ) -> Result<Response<workflowservice::DescribeScheduleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::DescribeSchedule)
            .await?;
        check_text("ScheduleId", &req.schedule_id).map_err(Status::invalid_argument)?;
        let schedule_id = tokeira_runtime::ScheduleId(req.schedule_id);
        let store = self.inner.schedule_store();
        let mut entry = store
            .describe(namespace_id, &schedule_id)
            .await
            .map_err(schedule_error_status)?;
        entry.info.future_action_times =
            schedule::describe_future_action_times(&store, &entry).await?;
        let running = self
            .inner
            .schedule_running_workflows(&req.namespace, &entry.info.running_workflows)
            .await;
        let needs_refresh = running.len() < entry.info.running_workflows.len();
        entry.info.running_workflows = running;
        let mut response = schedule::describe_schedule_response_to_proto(&entry);
        if let Some(attributes) = schedule::start_workflow_action_mut(response.schedule.as_mut())
            .and_then(|start| start.search_attributes.as_mut())
        {
            self.inner
                .annotate_schedule_action_attributes(namespace_id, attributes)
                .await?;
        }
        // A failed annotation must not wake the schedule. A successful query
        // returns its snapshot without waiting for the refresh
        // (service/frontend/workflow_handler.go:4510-4551 @ v1.32.0).
        if needs_refresh {
            self.inner.request_schedule_refresh(&entry);
        }
        Ok(Response::new(response))
    }

    async fn update_schedule(
        &self,
        request: Request<workflowservice::UpdateScheduleRequest>,
    ) -> Result<Response<workflowservice::UpdateScheduleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let mut request = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &request.namespace, Action::UpdateSchedule)
            .await?;
        let attributes = schedule::admit_update_schedule_request(
            self.inner.visibility(),
            namespace_id,
            &mut request,
        )
        .await?;
        // Omission preserves the old values, while an explicit empty map clears
        // them (service/worker/scheduler/workflow.go:1223-1255 @ v1.32.0).
        let replace_search_attributes = request.search_attributes.is_some();
        let request_id = request.request_id.clone();
        let (_, _, _, replacement) = schedule::update_schedule_with_attributes(
            request,
            namespace_id,
            self.inner.clock().now(),
            Some(attributes),
        )?;
        let id = replacement.schedule_id.clone();
        self.inner
            .submit_schedule_change(
                namespace_id,
                &id,
                tokeira_runtime::ScheduleChange::Update {
                    replacement: Box::new(replacement),
                    replace_attributes: replace_search_attributes,
                },
                &request_id,
            )
            .await
            .map_err(schedule_error_status)?;
        Ok(Response::new(workflowservice::UpdateScheduleResponse {}))
    }

    async fn patch_schedule(
        &self,
        request: Request<workflowservice::PatchScheduleRequest>,
    ) -> Result<Response<workflowservice::PatchScheduleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let request = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &request.namespace, Action::PatchSchedule)
            .await?;
        let now = self.inner.clock().now();
        schedule::validate_patch_schedule_request(&request, now)?;
        let request_id = request.request_id.clone();
        let (namespace_id, schedule_id, mut patch) =
            schedule::patch_schedule_request_to_edge(request, namespace_id)?;
        // PatchSchedule stamps an omitted trigger at receipt. CreateSchedule
        // forwards its initial patch unchanged, so an omitted timestamp
        // there belongs to the first wake
        // (service/frontend/workflow_handler.go:3669,4806-4808 @ v1.32.0).
        if let Some(trigger) = &mut patch.trigger_immediately {
            trigger.scheduled_time.get_or_insert(now);
        }
        self.inner
            .apply_schedule_patch(namespace_id, &schedule_id, patch, &request_id)
            .await
            .map_err(schedule_error_status)?;
        Ok(Response::new(workflowservice::PatchScheduleResponse {}))
    }

    async fn list_schedule_matching_times(
        &self,
        request: Request<workflowservice::ListScheduleMatchingTimesRequest>,
    ) -> Result<Response<workflowservice::ListScheduleMatchingTimesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::ListScheduleMatchingTimes)
            .await?;
        check_text("ScheduleId", &req.schedule_id).map_err(Status::invalid_argument)?;
        let schedule_id = tokeira_runtime::ScheduleId(req.schedule_id);
        let store = self.inner.schedule_store();
        let entry = store
            .describe(namespace_id, &schedule_id)
            .await
            .map_err(schedule_error_status)?;
        let start = req
            .start_time
            .as_ref()
            .and_then(proto_timestamp_to_time)
            .unwrap_or_else(OffsetDateTime::now_utc);
        let end = req
            .end_time
            .as_ref()
            .and_then(proto_timestamp_to_time)
            .unwrap_or(start);
        // The search may walk toward 2100 when the spec has exclusions.
        let times = schedule::search_off_worker(&store, move || {
            list_schedule_matching_times(&entry, start, end)
        })
        .await?
        .map_err(schedule_error_status)?;
        Ok(Response::new(schedule::matching_times_response_to_proto(
            times,
        )))
    }

    async fn delete_schedule(
        &self,
        request: Request<workflowservice::DeleteScheduleRequest>,
    ) -> Result<Response<workflowservice::DeleteScheduleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::DeleteSchedule)
            .await?;
        check_text("ScheduleId", &req.schedule_id).map_err(Status::invalid_argument)?;
        let schedule_id = tokeira_runtime::ScheduleId(req.schedule_id);
        self.inner
            .schedule_store()
            .delete(namespace_id, &schedule_id)
            .await
            .map_err(schedule_error_status)?;
        Ok(Response::new(workflowservice::DeleteScheduleResponse {}))
    }

    async fn list_schedules(
        &self,
        request: Request<workflowservice::ListSchedulesRequest>,
    ) -> Result<Response<workflowservice::ListSchedulesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::ListSchedules)
            .await?;
        let page_size = schedule::schedule_list_page_size(req.maximum_page_size);
        let filter = self
            .inner
            .check_schedule_query(namespace_id, &req.query)
            .await?;
        let (page, next_page_token) = self
            .inner
            .schedule_store()
            .list_page(
                namespace_id,
                page_size,
                &req.next_page_token,
                filter.as_ref(),
            )
            .await
            .map_err(schedule_error_status)?;
        Ok(Response::new(schedule::list_schedules_response_to_proto(
            page,
            next_page_token,
        )))
    }
    // These gates run in the handler, after authorization and namespace
    // validation. Both default to off (service/frontend/fx.go:294-305,
    // service/frontend/workflow_handler.go:5522-5685 and
    // common/dynamicconfig/constants.go:1159-1173 @ v1.32.0).
    async fn update_worker_build_id_compatibility(
        &self,
        request: Request<workflowservice::UpdateWorkerBuildIdCompatibilityRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkerBuildIdCompatibilityResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::UpdateWorkerBuildIdCompatibility,
            worker_versioning_v1_disabled_status(),
        )
        .await
    }
    async fn get_worker_build_id_compatibility(
        &self,
        request: Request<workflowservice::GetWorkerBuildIdCompatibilityRequest>,
    ) -> Result<Response<workflowservice::GetWorkerBuildIdCompatibilityResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::GetWorkerBuildIdCompatibility,
            worker_versioning_v1_disabled_status(),
        )
        .await
    }
    async fn update_worker_versioning_rules(
        &self,
        request: Request<workflowservice::UpdateWorkerVersioningRulesRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkerVersioningRulesResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::UpdateWorkerVersioningRules,
            worker_versioning_v2_disabled_status(),
        )
        .await
    }
    async fn get_worker_versioning_rules(
        &self,
        request: Request<workflowservice::GetWorkerVersioningRulesRequest>,
    ) -> Result<Response<workflowservice::GetWorkerVersioningRulesResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::GetWorkerVersioningRules,
            worker_versioning_v2_disabled_status(),
        )
        .await
    }
    async fn get_worker_task_reachability(
        &self,
        request: Request<workflowservice::GetWorkerTaskReachabilityRequest>,
    ) -> Result<Response<workflowservice::GetWorkerTaskReachabilityResponse>, Status> {
        // Gated by the v0.1 data flag upstream but surfaces the v0.2 message
        // (service/frontend/workflow_handler.go:5683-5685 @ v1.32.0).
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::GetWorkerTaskReachability,
            worker_versioning_v2_disabled_status(),
        )
        .await
    }
    async fn describe_deployment(
        &self,
        request: Request<workflowservice::DescribeDeploymentRequest>,
    ) -> Result<Response<workflowservice::DescribeDeploymentResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::DescribeDeployment,
            Status::unimplemented(DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED),
        )
        .await
    }
    async fn list_deployments(
        &self,
        request: Request<workflowservice::ListDeploymentsRequest>,
    ) -> Result<Response<workflowservice::ListDeploymentsResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::ListDeployments,
            Status::unimplemented(DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED),
        )
        .await
    }
    async fn get_deployment_reachability(
        &self,
        request: Request<workflowservice::GetDeploymentReachabilityRequest>,
    ) -> Result<Response<workflowservice::GetDeploymentReachabilityResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::GetDeploymentReachability,
            Status::unimplemented(DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED),
        )
        .await
    }
    async fn get_current_deployment(
        &self,
        request: Request<workflowservice::GetCurrentDeploymentRequest>,
    ) -> Result<Response<workflowservice::GetCurrentDeploymentResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::GetCurrentDeployment,
            Status::unimplemented(DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED),
        )
        .await
    }
    async fn set_current_deployment(
        &self,
        request: Request<workflowservice::SetCurrentDeploymentRequest>,
    ) -> Result<Response<workflowservice::SetCurrentDeploymentResponse>, Status> {
        self.refuse_after_admission(
            &metadata_to_header_map(request.metadata()),
            &request.get_ref().namespace,
            Action::SetCurrentDeployment,
            Status::unimplemented(DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED),
        )
        .await
    }
    async fn poll_workflow_execution_update(
        &self,
        request: Request<workflowservice::PollWorkflowExecutionUpdateRequest>,
    ) -> Result<Response<workflowservice::PollWorkflowExecutionUpdateResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace = &req.namespace;
        let result = self
            .inner
            .observe_namespace_call(
                &headers,
                namespace,
                Action::PollWorkflowExecutionUpdate,
                |context| async move {
                    // A missing reference precedes the wait policy check
                    // (service/frontend/workflow_handler.go:5489-5491 and
                    // service/frontend/errors.go:75 @ v1.32.0).
                    let update_ref = req.update_ref.ok_or_else(|| {
                        EdgeError::BadRequest("UpdateRef is not set on request.".into())
                    })?;
                    let execution = update_ref.workflow_execution.ok_or_else(|| {
                        EdgeError::BadRequest("update_ref.workflow_execution is required".into())
                    })?;
                    let update_id = update_ref.update_id;
                    if update_id.is_empty() {
                        return Err(EdgeError::BadRequest(
                            "update_ref.update_id is required".into(),
                        ));
                    }

                    check_text("WorkflowId", &execution.workflow_id)
                        .map_err(EdgeError::BadRequest)?;
                    check_text("RunId", &execution.run_id).map_err(EdgeError::BadRequest)?;
                    let wait_policy = match req
                        .wait_policy
                        .as_ref()
                        .map(|policy| policy.lifecycle_stage)
                    {
                        None | Some(0) => tokeira_runtime::UpdateWaitPolicy::Unspecified,
                        Some(1) => tokeira_runtime::UpdateWaitPolicy::Admitted,
                        Some(2) => tokeira_runtime::UpdateWaitPolicy::Accepted,
                        Some(3) => tokeira_runtime::UpdateWaitPolicy::Completed,
                        Some(_) => {
                            return Err(EdgeError::BadRequest(
                                "invalid update wait lifecycle_stage".into(),
                            ));
                        }
                    };

                    self.inner
                        .poll_workflow_execution_update_admitted(
                            context,
                            namespace,
                            execution.workflow_id,
                            execution.run_id,
                            update_id,
                            wait_policy,
                        )
                        .await
                },
            )
            .await?;

        let (proto_outcome, stage) = match result.outcome {
            Some(tokeira_runtime::UpdateOutcome::Completed { result, .. }) => (
                Some(update::Outcome {
                    value: Some(update::outcome::Value::Success(
                        tokeira_proto::conversions::common::payloads_from_domain(&result),
                    )),
                }),
                tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            ),
            Some(tokeira_runtime::UpdateOutcome::Rejected { failure, .. }) => (
                Some(update::Outcome {
                    value: Some(update::outcome::Value::Failure(
                        tokeira_proto::conversions::common::payload_to_failure(&failure),
                    )),
                }),
                tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            ),
            Some(tokeira_runtime::UpdateOutcome::AcceptedRunClosed) => (
                Some(update::Outcome {
                    value: Some(update::outcome::Value::Failure(
                        crate::grpc::translate::accepted_update_completed_workflow_failure(),
                    )),
                }),
                tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            ),
            Some(tokeira_runtime::UpdateOutcome::RejectedUnprocessed) => (
                Some(update::Outcome {
                    value: Some(update::outcome::Value::Failure(
                        crate::grpc::translate::unprocessed_update_failure(),
                    )),
                }),
                tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            ),
            // The update has completed with an outcome that holds no value. An
            // absent outcome, below, means that it has not completed.
            Some(tokeira_runtime::UpdateOutcome::CompletedEmpty { .. }) => (
                Some(update::Outcome { value: None }),
                tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            ),
            None => (None, update_lifecycle_stage_to_proto(result.stage)),
        };

        Ok(Response::new(
            workflowservice::PollWorkflowExecutionUpdateResponse {
                outcome: proto_outcome,
                stage,
                update_ref: Some(update::UpdateRef {
                    workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: result.workflow_execution.workflow_id.0,
                        run_id: result
                            .workflow_execution
                            .run_id
                            .map(|run_id| run_id.0.to_string())
                            .unwrap_or_default(),
                    }),
                    update_id: result.update_id,
                }),
            },
        ))
    }
    async fn start_batch_operation(
        &self,
        request: Request<workflowservice::StartBatchOperationRequest>,
    ) -> Result<Response<workflowservice::StartBatchOperationResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let context = self
            .admit_namespace_request(&headers, &req.namespace, Action::StartBatchOperation, false)
            .await?;
        // Kept as it arrived, for whichever node has to read it again.
        let start_request = req.encode_to_vec();
        let edge_req =
            batch::start_batch_request_to_edge(req).map_err(batch_translate_error_status)?;
        self.inner
            .start_batch_operation_admitted(&headers, start_request, edge_req, context)
            .await?;
        Ok(Response::new(
            workflowservice::StartBatchOperationResponse::default(),
        ))
    }
    async fn stop_batch_operation(
        &self,
        request: Request<workflowservice::StopBatchOperationRequest>,
    ) -> Result<Response<workflowservice::StopBatchOperationResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::StopBatchOperation,
                batch::stop_batch_request_to_edge(request.into_inner())
                    .map_err(batch_translate_error_status),
            )
            .await?;
        self.inner.stop_batch_operation(&headers, edge_req).await?;
        Ok(Response::new(
            workflowservice::StopBatchOperationResponse::default(),
        ))
    }
    async fn describe_batch_operation(
        &self,
        request: Request<workflowservice::DescribeBatchOperationRequest>,
    ) -> Result<Response<workflowservice::DescribeBatchOperationResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::DescribeBatchOperation,
                batch::describe_batch_request_to_edge(request.into_inner())
                    .map_err(batch_translate_error_status),
            )
            .await?;
        let snapshot = self
            .inner
            .describe_batch_operation(&headers, edge_req)
            .await?;
        Ok(Response::new(batch::describe_batch_response_to_proto(
            snapshot,
        )))
    }
    async fn list_batch_operations(
        &self,
        request: Request<workflowservice::ListBatchOperationsRequest>,
    ) -> Result<Response<workflowservice::ListBatchOperationsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = batch::list_batch_request_to_edge(request.into_inner())
            .map_err(batch_translate_error_status)?;
        let (entries, next_page_token) =
            self.inner.list_batch_operations(&headers, edge_req).await?;
        Ok(Response::new(batch::list_batch_response_to_proto(
            entries,
            next_page_token,
        )))
    }
    async fn poll_nexus_task_queue(
        &self,
        request: Request<workflowservice::PollNexusTaskQueueRequest>,
    ) -> Result<Response<workflowservice::PollNexusTaskQueueResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let caller_deadline = parse_grpc_deadline(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let mut edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::PollNexusTaskQueue,
                nexus::poll_request_to_edge(request.into_inner())
                    .map_err(nexus_translate_error_status),
            )
            .await?;
        edge_req.caller_deadline = caller_deadline;
        let edge_resp = self.inner.poll_nexus_task_queue(&headers, edge_req).await?;
        Ok(Response::new(match edge_resp {
            Some(resp) => {
                nexus::poll_response_to_proto(resp).map_err(nexus_translate_error_status)?
            }
            None => workflowservice::PollNexusTaskQueueResponse::default(),
        }))
    }
    async fn respond_nexus_task_completed(
        &self,
        request: Request<workflowservice::RespondNexusTaskCompletedRequest>,
    ) -> Result<Response<workflowservice::RespondNexusTaskCompletedResponse>, Status> {
        const METHOD: &str = "respond_nexus_task_completed";
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_ref();
        if let Some(mut home) = self
            .matching_reply_client(
                METHOD,
                &headers,
                &req.namespace,
                &req.task_token,
                Action::RespondNexusTaskCompleted,
            )
            .await?
        {
            return Self::send_matching_reply_on(METHOD, request, async |request| {
                home.respond_nexus_task_completed(request).await
            })
            .await;
        }
        let edge_req = nexus::completed_request_to_edge(request.into_inner())
            .map_err(nexus_translate_error_status)?;
        self.inner
            .respond_nexus_task_completed(&headers, edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::RespondNexusTaskCompletedResponse::default(),
        ))
    }
    async fn respond_nexus_task_failed(
        &self,
        request: Request<workflowservice::RespondNexusTaskFailedRequest>,
    ) -> Result<Response<workflowservice::RespondNexusTaskFailedResponse>, Status> {
        const METHOD: &str = "respond_nexus_task_failed";
        let headers = metadata_to_header_map(request.metadata());
        let req = request.get_ref();
        if let Some(mut home) = self
            .matching_reply_client(
                METHOD,
                &headers,
                &req.namespace,
                &req.task_token,
                Action::RespondNexusTaskFailed,
            )
            .await?
        {
            return Self::send_matching_reply_on(METHOD, request, async |request| {
                home.respond_nexus_task_failed(request).await
            })
            .await;
        }
        let edge_req = nexus::failed_request_to_edge(request.into_inner())
            .map_err(nexus_translate_error_status)?;
        self.inner
            .respond_nexus_task_failed(&headers, edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::RespondNexusTaskFailedResponse::default(),
        ))
    }
    async fn count_schedules(
        &self,
        request: Request<workflowservice::CountSchedulesRequest>,
    ) -> Result<Response<workflowservice::CountSchedulesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::CountSchedules)
            .await?;
        let filter = self
            .inner
            .check_schedule_query(namespace_id, &req.query)
            .await?;
        let count = self
            .inner
            .schedule_store()
            .count(namespace_id, filter.as_ref())
            .await
            .map_err(schedule_error_status)?;
        Ok(Response::new(workflowservice::CountSchedulesResponse {
            count: count as i64,
            groups: Vec::new(),
        }))
    }
    // === Worker Deployments ===
    async fn describe_worker_deployment_version(
        &self,
        request: Request<workflowservice::DescribeWorkerDeploymentVersionRequest>,
    ) -> Result<Response<workflowservice::DescribeWorkerDeploymentVersionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::DescribeWorkerDeploymentVersion,
            )
            .await?;
        let edge_req = translate::describe_worker_deployment_version_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let view = self
            .inner
            .worker_deployment_runtime()?
            .describe_worker_deployment_version(edge_req)
            .await?;
        Ok(Response::new(
            translate::describe_worker_deployment_version_response_from_edge(&view),
        ))
    }

    async fn set_worker_deployment_current_version(
        &self,
        request: Request<workflowservice::SetWorkerDeploymentCurrentVersionRequest>,
    ) -> Result<Response<workflowservice::SetWorkerDeploymentCurrentVersionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::SetWorkerDeploymentCurrentVersion,
            )
            .await?;
        let edge_req = translate::set_worker_deployment_current_version_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let outcome = self
            .inner
            .worker_deployment_runtime()?
            .set_worker_deployment_current_version(edge_req)
            .await?;
        Ok(Response::new(
            translate::set_worker_deployment_current_version_response_from_edge(&outcome.view),
        ))
    }

    async fn describe_worker_deployment(
        &self,
        request: Request<workflowservice::DescribeWorkerDeploymentRequest>,
    ) -> Result<Response<workflowservice::DescribeWorkerDeploymentResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::DescribeWorkerDeployment)
            .await?;
        let edge_req = translate::describe_worker_deployment_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let view = self
            .inner
            .worker_deployment_runtime()?
            .describe_worker_deployment(edge_req)
            .await?;
        Ok(Response::new(
            translate::describe_worker_deployment_response_from_edge(&view),
        ))
    }

    async fn delete_worker_deployment(
        &self,
        request: Request<workflowservice::DeleteWorkerDeploymentRequest>,
    ) -> Result<Response<workflowservice::DeleteWorkerDeploymentResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::DeleteWorkerDeployment)
            .await?;
        let edge_req = translate::delete_worker_deployment_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        self.inner
            .worker_deployment_runtime()?
            .delete_worker_deployment(edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::DeleteWorkerDeploymentResponse::default(),
        ))
    }

    async fn delete_worker_deployment_version(
        &self,
        request: Request<workflowservice::DeleteWorkerDeploymentVersionRequest>,
    ) -> Result<Response<workflowservice::DeleteWorkerDeploymentVersionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::DeleteWorkerDeploymentVersion,
            )
            .await?;
        let edge_req = translate::delete_worker_deployment_version_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        self.inner
            .worker_deployment_runtime()?
            .delete_worker_deployment_version(edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::DeleteWorkerDeploymentVersionResponse::default(),
        ))
    }

    async fn set_worker_deployment_ramping_version(
        &self,
        request: Request<workflowservice::SetWorkerDeploymentRampingVersionRequest>,
    ) -> Result<Response<workflowservice::SetWorkerDeploymentRampingVersionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::SetWorkerDeploymentRampingVersion,
            )
            .await?;
        let edge_req = translate::set_worker_deployment_ramping_version_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let outcome = self
            .inner
            .worker_deployment_runtime()?
            .set_worker_deployment_ramping_version(edge_req)
            .await?;
        Ok(Response::new(
            translate::set_worker_deployment_ramping_version_response_from_edge(&outcome.view),
        ))
    }

    async fn list_worker_deployments(
        &self,
        request: Request<workflowservice::ListWorkerDeploymentsRequest>,
    ) -> Result<Response<workflowservice::ListWorkerDeploymentsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::ListWorkerDeployments)
            .await?;
        let edge_req = translate::list_worker_deployments_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let page = self
            .inner
            .worker_deployment_runtime()?
            .list_worker_deployments(edge_req)
            .await?;
        Ok(Response::new(
            translate::list_worker_deployments_response_from_edge(&page),
        ))
    }

    async fn create_worker_deployment(
        &self,
        request: Request<workflowservice::CreateWorkerDeploymentRequest>,
    ) -> Result<Response<workflowservice::CreateWorkerDeploymentResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::CreateWorkerDeployment)
            .await?;
        let edge_req = translate::create_worker_deployment_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let outcome = self
            .inner
            .worker_deployment_runtime()?
            .create_worker_deployment(edge_req)
            .await?;
        Ok(Response::new(
            translate::create_worker_deployment_response_from_edge(outcome.conflict_token),
        ))
    }

    async fn create_worker_deployment_version(
        &self,
        request: Request<workflowservice::CreateWorkerDeploymentVersionRequest>,
    ) -> Result<Response<workflowservice::CreateWorkerDeploymentVersionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::CreateWorkerDeploymentVersion,
            )
            .await?;
        let edge_req = translate::create_worker_deployment_version_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        self.inner
            .worker_deployment_runtime()?
            .create_worker_deployment_version(edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::CreateWorkerDeploymentVersionResponse::default(),
        ))
    }

    async fn update_worker_deployment_version_compute_config(
        &self,
        request: Request<workflowservice::UpdateWorkerDeploymentVersionComputeConfigRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkerDeploymentVersionComputeConfigResponse>, Status>
    {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::UpdateWorkerDeploymentVersionComputeConfig,
            )
            .await?;
        let edge_req =
            translate::update_worker_deployment_version_compute_config_to_edge(req, namespace_id)
                .map_err(proto_conversion_status)?;
        self.inner
            .worker_deployment_runtime()?
            .update_worker_deployment_version_compute_config(edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::UpdateWorkerDeploymentVersionComputeConfigResponse::default(),
        ))
    }

    async fn validate_worker_deployment_version_compute_config(
        &self,
        request: Request<workflowservice::ValidateWorkerDeploymentVersionComputeConfigRequest>,
    ) -> Result<
        Response<workflowservice::ValidateWorkerDeploymentVersionComputeConfigResponse>,
        Status,
    > {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::ValidateWorkerDeploymentVersionComputeConfig,
            )
            .await?;
        let edge_req =
            translate::validate_worker_deployment_version_compute_config_to_edge(req, namespace_id)
                .map_err(proto_conversion_status)?;
        self.inner
            .worker_deployment_runtime()?
            .validate_worker_deployment_version_compute_config(edge_req)
            .await?;
        Ok(Response::new(
            workflowservice::ValidateWorkerDeploymentVersionComputeConfigResponse::default(),
        ))
    }

    async fn update_worker_deployment_version_metadata(
        &self,
        request: Request<workflowservice::UpdateWorkerDeploymentVersionMetadataRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkerDeploymentVersionMetadataResponse>, Status>
    {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(
                &headers,
                &req.namespace,
                Action::UpdateWorkerDeploymentVersionMetadata,
            )
            .await?;
        let edge_req =
            translate::update_worker_deployment_version_metadata_to_edge(req, namespace_id)
                .map_err(proto_conversion_status)?;
        let metadata = self
            .inner
            .worker_deployment_runtime()?
            .update_worker_deployment_version_metadata(edge_req)
            .await?;
        Ok(Response::new(
            translate::update_worker_deployment_version_metadata_response_from_edge(&metadata),
        ))
    }

    async fn set_worker_deployment_manager(
        &self,
        request: Request<workflowservice::SetWorkerDeploymentManagerRequest>,
    ) -> Result<Response<workflowservice::SetWorkerDeploymentManagerResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::SetWorkerDeploymentManager)
            .await?;
        let edge_req = translate::set_worker_deployment_manager_to_edge(req, namespace_id)
            .map_err(proto_conversion_status)?;
        let outcome = self
            .inner
            .worker_deployment_runtime()?
            .set_worker_deployment_manager(edge_req)
            .await?;
        Ok(Response::new(
            translate::set_worker_deployment_manager_response_from_edge(&outcome.view),
        ))
    }
    async fn describe_worker(
        &self,
        request: Request<workflowservice::DescribeWorkerRequest>,
    ) -> Result<Response<workflowservice::DescribeWorkerResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let context = self
            .inner
            .admit_request(
                &headers,
                Some(&req.namespace),
                Action::DescribeWorker,
                false,
            )
            .await?;
        let namespace_id = context
            .namespace
            .as_ref()
            .map(|namespace| namespace.namespace_id)
            .ok_or_else(|| Status::internal("worker describe admitted without namespace"))?;
        if let Some(peer) = self.inner.inventory.peer(namespace_id, &headers).await? {
            return peer
                .call(req, |mut client, request| async move {
                    client.describe_worker(request).await
                })
                .await;
        }
        let key = tokeira_types::WorkerInstanceKey(req.worker_instance_key);
        let heartbeat = self.inner.inventory.get(namespace_id, &key)?;
        let heartbeat =
            worker_heartbeat::worker_heartbeat_to_proto(&heartbeat).map_err(|error| {
                Status::internal(format!("stored worker heartbeat is invalid: {error}"))
            })?;
        Ok(Response::new(workflowservice::DescribeWorkerResponse {
            worker_info: Some(worker_v1::WorkerInfo {
                worker_heartbeat: Some(heartbeat),
            }),
        }))
    }

    // Both list representations are populated in service/matching/handler.go:629-642 @ v1.32.0.
    #[allow(deprecated)]
    async fn list_workers(
        &self,
        request: Request<workflowservice::ListWorkersRequest>,
    ) -> Result<Response<workflowservice::ListWorkersResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let context = self
            .inner
            .admit_request(&headers, Some(&req.namespace), Action::ListWorkers, false)
            .await?;
        let namespace_id = context.namespace_id()?;
        if let Some(peer) = self.inner.inventory.peer(namespace_id, &headers).await? {
            return peer
                .call(req, |mut client, request| async move {
                    client.list_workers(request).await
                })
                .await;
        }
        let heartbeats =
            self.matching_workers(namespace_id, &req.query, req.include_system_workers)?;
        let (heartbeats, next_page_token) = crate::worker_inventory::paginate_workers(
            heartbeats,
            req.page_size,
            &req.next_page_token,
        )?;
        let workers_info = heartbeats
            .iter()
            .cloned()
            .map(|heartbeat| worker_v1::WorkerInfo {
                worker_heartbeat: Some(heartbeat),
            })
            .collect();
        let workers = heartbeats
            .iter()
            .map(crate::worker_inventory::worker_list_info)
            .collect();
        Ok(Response::new(workflowservice::ListWorkersResponse {
            workers_info,
            workers,
            next_page_token,
        }))
    }

    async fn count_workers(
        &self,
        request: Request<workflowservice::CountWorkersRequest>,
    ) -> Result<Response<workflowservice::CountWorkersResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let context = self
            .inner
            .admit_request(&headers, Some(&req.namespace), Action::CountWorkers, false)
            .await?;
        let namespace_id = context.namespace_id()?;
        if let Some(peer) = self.inner.inventory.peer(namespace_id, &headers).await? {
            return peer
                .call(req, |mut client, request| async move {
                    client.count_workers(request).await
                })
                .await;
        }
        let workers =
            self.matching_workers(namespace_id, &req.query, req.include_system_workers)?;
        Ok(Response::new(workflowservice::CountWorkersResponse {
            count: workers.len() as i64,
        }))
    }
    // === End Worker Deployments block ===

    // === Workflow Rules ===
    async fn create_workflow_rule(
        &self,
        request: Request<workflowservice::CreateWorkflowRuleRequest>,
    ) -> Result<Response<workflowservice::CreateWorkflowRuleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                &headers,
                &namespace,
                Action::CreateWorkflowRule,
                |context| async move {
                    if !crate::workflow_service::workflow_rule_crud_admitted(
                        crate::workflow_service::workflow_rules_enabled(),
                    ) {
                        return Err(EdgeError::Unimplemented(
                            "method CreateWorkflowRule not supported".into(),
                        ));
                    }
                    let req = request.into_inner();
                    let spec = req.spec.ok_or_else(|| {
                        EdgeError::BadRequest("Rule Specification is not set.".into())
                    })?;
                    check_text("Workflow Rule Id", &spec.id).map_err(EdgeError::BadRequest)?;
                    if spec.id.is_empty() {
                        return Err(EdgeError::BadRequest("Workflow Rule ID is not set.".into()));
                    }
                    // Only the spec, identity, description and namespace reach creation
                    // (service/frontend/workflow_handler.go:7278-7282 @ v1.32.0).
                    let rule = self
                        .inner
                        .create_workflow_rule_admitted(context, spec, req.identity, req.description)
                        .await?;
                    Ok(Response::new(workflowservice::CreateWorkflowRuleResponse {
                        rule: Some(rule),
                        job_id: String::new(),
                    }))
                },
            )
            .await
            .map_err(Status::from)
    }

    async fn describe_workflow_rule(
        &self,
        request: Request<workflowservice::DescribeWorkflowRuleRequest>,
    ) -> Result<Response<workflowservice::DescribeWorkflowRuleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                &headers,
                &namespace,
                Action::DescribeWorkflowRule,
                |context| async move {
                    if !crate::workflow_service::workflow_rule_crud_admitted(
                        crate::workflow_service::workflow_rules_enabled(),
                    ) {
                        return Err(EdgeError::Unimplemented(
                            "method DescribeWorkflowRule not supported".into(),
                        ));
                    }
                    let req = request.into_inner();
                    check_text("Workflow Rule Id", &req.rule_id).map_err(EdgeError::BadRequest)?;
                    if req.rule_id.is_empty() {
                        return Err(EdgeError::BadRequest("Workflow Rule ID is not set.".into()));
                    }
                    let rule = self
                        .inner
                        .describe_workflow_rule_admitted(context, req.rule_id)
                        .await?;
                    Ok(Response::new(
                        workflowservice::DescribeWorkflowRuleResponse { rule: Some(rule) },
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }

    async fn delete_workflow_rule(
        &self,
        request: Request<workflowservice::DeleteWorkflowRuleRequest>,
    ) -> Result<Response<workflowservice::DeleteWorkflowRuleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        self.inner
            .observe_namespace_call(
                &headers,
                &namespace,
                Action::DeleteWorkflowRule,
                |context| async move {
                    if !crate::workflow_service::workflow_rule_crud_admitted(
                        crate::workflow_service::workflow_rules_enabled(),
                    ) {
                        return Err(EdgeError::Unimplemented(
                            "method DeleteWorkflowRule not supported".into(),
                        ));
                    }
                    let req = request.into_inner();
                    check_text("Workflow Rule Id", &req.rule_id).map_err(EdgeError::BadRequest)?;
                    if req.rule_id.is_empty() {
                        return Err(EdgeError::BadRequest("Workflow Rule ID is not set.".into()));
                    }
                    self.inner
                        .delete_workflow_rule_admitted(context, req.rule_id)
                        .await?;
                    Ok(Response::new(
                        workflowservice::DeleteWorkflowRuleResponse {},
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }

    async fn list_workflow_rules(
        &self,
        request: Request<workflowservice::ListWorkflowRulesRequest>,
    ) -> Result<Response<workflowservice::ListWorkflowRulesResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .observe_namespace_call(
                &headers,
                &request.get_ref().namespace,
                Action::ListWorkflowRules,
                |context| async move {
                    if !crate::workflow_service::workflow_rule_crud_admitted(
                        crate::workflow_service::workflow_rules_enabled(),
                    ) {
                        return Err(EdgeError::Unimplemented(
                            "method ListWorkflowRules not supported".into(),
                        ));
                    }
                    let rules = self.inner.list_workflow_rules_admitted(context).await?;
                    Ok(Response::new(workflowservice::ListWorkflowRulesResponse {
                        rules,
                        next_page_token: Vec::new(),
                    }))
                },
            )
            .await
            .map_err(Status::from)
    }

    async fn trigger_workflow_rule(
        &self,
        request: Request<workflowservice::TriggerWorkflowRuleRequest>,
    ) -> Result<Response<workflowservice::TriggerWorkflowRuleResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .observe_namespace_call(
                &headers,
                &request.get_ref().namespace,
                Action::TriggerWorkflowRule,
                |_| async move {
                    Err(EdgeError::Unimplemented(
                        "method TriggerWorkflowRule not supported".into(),
                    ))
                },
            )
            .await
            .map_err(Status::from)
    }
    // === End Workflow Rules block ===

    async fn update_task_queue_config(
        &self,
        request: Request<workflowservice::UpdateTaskQueueConfigRequest>,
    ) -> Result<Response<workflowservice::UpdateTaskQueueConfigResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        let namespace_id = self
            .admit_namespace_call(&headers, &req.namespace, Action::UpdateTaskQueueConfig)
            .await?;
        check_text("TaskQueue", &req.task_queue).map_err(Status::invalid_argument)?;
        if req.task_queue.trim().is_empty() {
            return Err(Status::invalid_argument("task queue is required"));
        }
        let kind = match TaskQueueType::try_from(req.task_queue_type)
            .unwrap_or(TaskQueueType::Unspecified)
        {
            TaskQueueType::Workflow => TaskQueueConfigKind::Workflow,
            TaskQueueType::Activity => TaskQueueConfigKind::Activity,
            TaskQueueType::Nexus => TaskQueueConfigKind::Nexus,
            TaskQueueType::Unspecified => {
                return Err(Status::invalid_argument("task queue type is required"));
            }
        };
        let now = self.inner.clock().now();
        let metadata = |reason: String| TaskQueueConfigMetadata {
            reason,
            update_identity: req.identity.clone(),
            update_time: now,
        };
        let queue_rate_limit = req.update_queue_rate_limit.as_ref().map_or(
            TaskQueueConfigFieldPatch::Unchanged,
            |update| {
                TaskQueueConfigFieldPatch::Set((
                    update
                        .rate_limit
                        .as_ref()
                        .map(|rate| rate.requests_per_second),
                    metadata(update.reason.clone()),
                ))
            },
        );
        let fairness_key_rate_limit_default = req
            .update_fairness_key_rate_limit_default
            .as_ref()
            .map_or(TaskQueueConfigFieldPatch::Unchanged, |update| {
                TaskQueueConfigFieldPatch::Set((
                    update
                        .rate_limit
                        .as_ref()
                        .map(|rate| rate.requests_per_second),
                    metadata(update.reason.clone()),
                ))
            });
        let updated = self
            .inner
            .task_queue_config_store()
            .apply(
                TaskQueueConfigKey {
                    namespace_id,
                    task_queue: TaskQueueName(req.task_queue),
                    kind,
                },
                TaskQueueConfigPatch {
                    queue_rate_limit,
                    fairness_key_rate_limit_default,
                    set_fairness_weight_overrides: req.set_fairness_weight_overrides,
                    unset_fairness_weight_overrides: req.unset_fairness_weight_overrides,
                },
                tokeira_runtime::max_fairness_weight_overrides(),
            )
            .await
            .map_err(|error| match error {
                tokeira_runtime::TaskQueueConfigStoreError::Validation(error) => {
                    Status::invalid_argument(error.to_string())
                }
                tokeira_runtime::TaskQueueConfigStoreError::Storage { .. }
                | tokeira_runtime::TaskQueueConfigStoreError::ConflictExhausted => {
                    Status::unavailable(error.to_string())
                }
            })?;
        let config = crate::workflow_service::task_queue_config_to_edge(updated);
        Ok(Response::new(
            workflowservice::UpdateTaskQueueConfigResponse {
                config: Some(translate::task_queue_config_to_proto(config)),
            },
        ))
    }
    // Only pause forwards a request id. Unpause forwards neither reset flag
    // (chasm/lib/activity/handler.go:377-398,413-433,449-472,492-520 @ v1.32.0).
    async fn pause_activity_execution(
        &self,
        request: Request<workflowservice::PauseActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::PauseActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let mut req = request.into_inner();
        let ctx = self
            .admit_activity_operator(
                &headers,
                &req.namespace,
                &req.workflow_id,
                Action::PauseActivityExecution,
            )
            .await?;
        self.validate_activity_execution_request(
            &mut req.request_id,
            &req.activity_id,
            &req.identity,
            &req.run_id,
        )?;
        validate_sa_reason(true, &req.reason, "PauseActivityExecution")?;
        validate_workflow_activity_run_id(&req.run_id)?;
        let legacy = workflowservice::PauseActivityRequest {
            namespace: req.namespace,
            identity: req.identity,
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: req.workflow_id,
                run_id: req.run_id,
            }),
            activity: Some(workflowservice::pause_activity_request::Activity::Id(
                req.activity_id,
            )),
            reason: req.reason,
            request_id: req.request_id,
        };
        let edge = translate::pause_activity_to_edge(legacy).map_err(proto_conversion_status)?;
        super::deadline::within_deadline(&headers, self.inner.pause_activity_admitted(ctx, edge))
            .await?;
        Ok(Response::new(
            workflowservice::PauseActivityExecutionResponse {},
        ))
    }

    async fn unpause_activity_execution(
        &self,
        request: Request<workflowservice::UnpauseActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::UnpauseActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let mut req = request.into_inner();
        let ctx = self
            .admit_activity_operator(
                &headers,
                &req.namespace,
                &req.workflow_id,
                Action::UnpauseActivityExecution,
            )
            .await?;
        self.validate_activity_execution_request(
            &mut req.request_id,
            &req.activity_id,
            &req.identity,
            &req.run_id,
        )?;

        validate_workflow_activity_run_id(&req.run_id)?;
        let legacy = workflowservice::UnpauseActivityRequest {
            namespace: req.namespace,
            identity: req.identity,
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: req.workflow_id,
                run_id: req.run_id,
            }),
            activity: Some(workflowservice::unpause_activity_request::Activity::Id(
                req.activity_id,
            )),
            jitter: operator_jitter(req.jitter)?,
            reset_attempts: false,
            reset_heartbeat: false,
        };
        let edge = translate::unpause_activity_to_edge(legacy).map_err(proto_conversion_status)?;
        super::deadline::within_deadline(&headers, self.inner.unpause_activity_admitted(ctx, edge))
            .await?;
        Ok(Response::new(
            workflowservice::UnpauseActivityExecutionResponse {},
        ))
    }

    async fn reset_activity_execution(
        &self,
        request: Request<workflowservice::ResetActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::ResetActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let mut req = request.into_inner();
        let ctx = self
            .admit_activity_operator(
                &headers,
                &req.namespace,
                &req.workflow_id,
                Action::ResetActivityExecution,
            )
            .await?;
        self.validate_activity_execution_request(
            &mut req.request_id,
            &req.activity_id,
            &req.identity,
            &req.run_id,
        )?;

        validate_workflow_activity_run_id(&req.run_id)?;
        let legacy = workflowservice::ResetActivityRequest {
            namespace: req.namespace,
            identity: req.identity,
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: req.workflow_id,
                run_id: req.run_id,
            }),
            activity: Some(workflowservice::reset_activity_request::Activity::Id(
                req.activity_id,
            )),
            jitter: operator_jitter(req.jitter)?,
            reset_heartbeat: req.reset_heartbeat,
            keep_paused: req.keep_paused,
            restore_original_options: req.restore_original_options,
        };
        let edge = translate::reset_activity_to_edge(legacy).map_err(proto_conversion_status)?;
        super::deadline::within_deadline(&headers, self.inner.reset_activity_admitted(ctx, edge))
            .await?;
        Ok(Response::new(
            workflowservice::ResetActivityExecutionResponse {},
        ))
    }

    async fn update_activity_execution_options(
        &self,
        request: Request<workflowservice::UpdateActivityExecutionOptionsRequest>,
    ) -> Result<Response<workflowservice::UpdateActivityExecutionOptionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let mut req = request.into_inner();
        let ctx = self
            .admit_activity_operator(
                &headers,
                &req.namespace,
                &req.workflow_id,
                Action::UpdateActivityExecutionOptions,
            )
            .await?;
        self.validate_activity_execution_request(
            &mut req.request_id,
            &req.activity_id,
            &req.identity,
            &req.run_id,
        )?;
        translate::validate_activity_execution_options(&mut req)
            .map_err(proto_conversion_status)?;
        validate_workflow_activity_run_id(&req.run_id)?;
        let legacy = workflowservice::UpdateActivityOptionsRequest {
            namespace: req.namespace,
            identity: req.identity,
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: req.workflow_id,
                run_id: req.run_id,
            }),
            activity: Some(
                workflowservice::update_activity_options_request::Activity::Id(req.activity_id),
            ),
            activity_options: req.activity_options,
            update_mask: req.update_mask,
            restore_original: req.restore_original,
        };
        let edge =
            translate::update_activity_options_to_edge(legacy).map_err(proto_conversion_status)?;
        let result = super::deadline::within_deadline(
            &headers,
            self.inner.update_activity_options_admitted(ctx, edge),
        )
        .await?;
        Ok(Response::new(
            workflowservice::UpdateActivityExecutionOptionsResponse {
                activity_options: translate::update_activity_options_to_proto(result)
                    .activity_options,
            },
        ))
    }

    async fn poll_workflow_execution_time_skipping(
        &self,
        request: Request<workflowservice::PollWorkflowExecutionTimeSkippingRequest>,
    ) -> Result<Response<workflowservice::PollWorkflowExecutionTimeSkippingResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let req = request.into_inner();
        self.admit_namespace_request(
            &headers,
            &req.namespace,
            Action::PollWorkflowExecutionTimeSkipping,
            true,
        )
        .await?;
        // Once admitted, only execution validation can precede the disabled
        // response. The handler never reaches fast_forward_id or a run lookup
        // (service/frontend/workflow_handler.go:7608-7625 @ v1.32.0).
        translate::execution_to_edge(req.workflow_execution.as_ref())
            .map_err(proto_conversion_status)?;
        Err(Status::unimplemented(translate::TIME_SKIPPING_NOT_ENABLED))
    }

    // Both commands reach the disabled gate only after namespace admission
    // (service/frontend/fx.go:294-305, service/frontend/workflow_handler.go:7491-7503
    // and common/dynamicconfig/constants.go:3622-3626 @ v1.32.0).
    async fn fetch_worker_config(
        &self,
        request: Request<workflowservice::FetchWorkerConfigRequest>,
    ) -> Result<Response<workflowservice::FetchWorkerConfigResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.admit_namespace_request(
            &headers,
            &request.get_ref().namespace,
            Action::FetchWorkerConfig,
            false,
        )
        .await?;
        Err(Status::unimplemented(
            "FetchWorkerConfig command is not enabled.",
        ))
    }

    async fn update_worker_config(
        &self,
        request: Request<workflowservice::UpdateWorkerConfigRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkerConfigResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.admit_namespace_request(
            &headers,
            &request.get_ref().namespace,
            Action::UpdateWorkerConfig,
            false,
        )
        .await?;
        // A missing worker_config matters only when commands are enabled
        // (service/frontend/workflow_handler.go:7501-7510 @ v1.32.0).
        Err(Status::unimplemented(
            "UpdateWorkerConfig command is not enabled.",
        ))
    }

    // === Pause/Unpause Workflow ===
    async fn pause_workflow_execution(
        &self,
        request: Request<workflowservice::PauseWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::PauseWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = translate::pause_request_to_edge(request.into_inner())
            .map_err(proto_conversion_status)?;
        let _edge_resp = self
            .inner
            .pause_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::pause_response_to_proto()))
    }

    async fn unpause_workflow_execution(
        &self,
        request: Request<workflowservice::UnpauseWorkflowExecutionRequest>,
    ) -> Result<Response<workflowservice::UnpauseWorkflowExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let edge_req = translate::unpause_request_to_edge(request.into_inner())
            .map_err(proto_conversion_status)?;
        let _edge_resp = self
            .inner
            .unpause_workflow_execution(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::unpause_response_to_proto()))
    }
    // === End Pause/Unpause Workflow block ===

    // === Activity Executions (standalone) ===
    //
    // All standalone-activity handlers enter the shared edge admission seam
    // before their feature gate or field validation. This mirrors the frontend
    // authorization interceptor running before handlers in v1.32.0 while keeping
    // CHASM execution in Tokeira's existing component bridge.
    async fn start_activity_execution(
        &self,
        request: Request<workflowservice::StartActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::StartActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .admit_request(
                &headers,
                Some(&request.get_ref().namespace),
                Action::StartActivityExecution,
                false,
            )
            .await?;
        let Some(bridge) = &self.chasm_activity else {
            return Err(Status::unimplemented(
                "standalone activity service is unavailable",
            ));
        };
        // The effective switch precedes namespace resolution. Within a namespace
        // the delay and queue win over every other option, including an invalid id
        // (chasm/lib/activity/frontend.go:97-108,383-419 and
        // chasm/lib/activity/validator.go:28-50,91-129,367-415 @ v1.32.0).
        bridge.ensure_enabled()?;
        let req = request.into_inner();
        let namespace_id = self.resolve_namespace_id(&req.namespace).await?;
        let start_delay_nanos = translate::standalone_start_delay(req.start_delay.as_ref())
            .map_err(proto_conversion_status)?;
        translate::validate_user_task_queue(req.task_queue.as_ref())
            .map_err(proto_conversion_status)?;
        let (
            [
                schedule_to_close_nanos,
                schedule_to_start_nanos,
                start_to_close_nanos,
                heartbeat_nanos,
            ],
            retry_policy,
        ) = translate::standalone_activity_options(&req, bridge.max_id_length())
            .map_err(proto_conversion_status)?;
        validate_sa_request_metadata(bridge.max_id_length(), &req.request_id, &req.identity)?;
        // Default the policies here. Unknown enum values fail only after frontend
        // validation (chasm/lib/activity/validator.go:233-242 and
        // chasm/lib/activity/handler.go:67-75 @ v1.32.0).
        let policy =
            translate::activity_id_policy_to_chasm(req.id_reuse_policy, req.id_conflict_policy);
        if payload_limits::standalone_blob_exceeds_limit(
            payload_limits::encoded_size(req.input.as_ref()),
            "StartActivityExecution",
        ) {
            return Err(Status::invalid_argument("input exceeds length limit"));
        }
        if let Some(metadata) = &req.user_metadata {
            payload_limits::check_activity_user_metadata(metadata)
                .map_err(Status::invalid_argument)?;
        }
        self.inner
            .validate_request_search_attributes(
                namespace_id,
                &req.namespace,
                req.search_attributes.as_ref(),
            )
            .await?;
        if !bridge.callbacks_enabled() && !req.completion_callbacks.is_empty() {
            return Err(Status::invalid_argument(
                "completion callbacks are not enabled for this namespace",
            ));
        }
        let callbacks = activity_callback_specs(&req.completion_callbacks)?;
        // Link shape is validated even when a conflict will drop these links
        // (chasm/lib/activity/frontend.go:417-432 and chasm/lib/activity/validator.go:252-267 @ v1.32.0).
        translate::validate_links(&req.links).map_err(proto_conversion_status)?;
        let conflict = req.on_conflict_options.unwrap_or_default();
        if conflict.attach_completion_callbacks && !conflict.attach_request_id {
            return Err(Status::invalid_argument(
                "on_conflict_options: attach_completion_callbacks requires attach_request_id to be set",
            ));
        }
        if conflict.attach_request_id && callbacks.is_empty() && req.links.is_empty() {
            return Err(Status::invalid_argument(
                "on_conflict_options: attach_request_id requires at least one completion callback or link",
            ));
        }
        let policy = policy.map_err(proto_conversion_status)?;
        let run_id = self.inner.identities().next_uuid().to_string();
        let (retry_initial, retry_coefficient, retry_maximum, retry_max_attempts) =
            retry_policy_fields(&retry_policy);
        let start = crate::chasm_activity::StartActivity {
            links: req.links.iter().map(|link| link.encode_to_vec()).collect(),
            attach_links: conflict.attach_links,
            attach_callbacks: conflict.attach_completion_callbacks,
            start_delay_nanos,
            callbacks,
            version_target: None,
            namespace_id: namespace_id.0.to_string(),
            activity_id: req.activity_id,
            run_id,
            activity_type: req.activity_type.map(|t| t.name).unwrap_or_default(),
            task_queue: req.task_queue.map(|q| q.name).unwrap_or_default(),
            // The activity input is opaque to the edge; carry the encoded
            // `Payloads` envelope through to the component verbatim.
            input: req.input.map(|p| p.encode_to_vec()).unwrap_or_default(),
            schedule_to_start_nanos,
            schedule_to_close_nanos,
            start_to_close_nanos,
            heartbeat_nanos,
            // Standalone activities have no enclosing run; schedule-to-close is the
            // outer cap, applied during normalization.
            run_timeout_nanos: 0,
            request_id: (!req.request_id.is_empty()).then_some(req.request_id),
            policy,
            // Describe-echo fields: stored opaque and returned verbatim by
            // DescribeActivityExecution (Req 5). Encoded here at the edge boundary so
            // the component holds only bytes.
            header: req.header.map(|h| h.encode_to_vec()).unwrap_or_default(),
            retry_policy: retry_policy.encode_to_vec(),
            // Fold the (defaulted) retry policy into scalar fields so the pure retry
            // decision needs no proto. Defaults match v1.32.0's `EnsureDefaults`.
            retry_initial_interval_nanos: retry_initial,
            retry_backoff_coefficient: retry_coefficient,
            retry_maximum_interval_nanos: retry_maximum,
            maximum_attempts: retry_max_attempts,
            priority: req.priority.map(|p| p.encode_to_vec()).unwrap_or_default(),
            search_attributes: req
                .search_attributes
                .map(|s| s.encode_to_vec())
                .unwrap_or_default(),
            user_metadata: req
                .user_metadata
                .map(|u| u.encode_to_vec())
                .unwrap_or_default(),
        };
        let outcome = bridge.start(start).await?;
        Ok(Response::new(activity_start_response(
            req.namespace,
            outcome,
        )))
    }
    async fn describe_activity_execution(
        &self,
        request: Request<workflowservice::DescribeActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::DescribeActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let caller_deadline = parse_grpc_deadline(request.metadata());
        self.inner
            .admit_request(
                &headers,
                Some(&request.get_ref().namespace),
                Action::DescribeActivityExecution,
                !request.get_ref().long_poll_token.is_empty(),
            )
            .await?;
        if let Some(bridge) = &self.chasm_activity
            && bridge.is_enabled()
        {
            validate_describe_activity_execution_admission(
                request.get_ref(),
                bridge.max_id_length(),
            )?;
        }
        let Some(bridge) = &self.chasm_activity else {
            return Err(Status::unimplemented(
                "describe_activity_execution is not implemented; tracked in spec activity-executions-first-class",
            ));
        };
        let req = request.into_inner();
        // A bare activity ID means the current run, and the response names that run.
        let find = || {
            self.activity_execution_key(
                bridge,
                &req.namespace,
                req.activity_id.clone(),
                req.run_id.clone(),
            )
        };
        let respond = |key: tokeira_chasm::ExecutionKey, description: ActivityDescription| {
            let token = bridge.encode_describe_token(&key, description.execution_vt);
            chasm_describe_response(
                &req,
                key.run_id,
                bridge.now(),
                description,
                token,
                bridge.callbacks_enabled(),
            )
        };
        // Absent a token, return the current state immediately. With a token, this is a
        // long-poll for any state change (`chasm/lib/activity/handler.go:200-207 @ v1.32.0`).
        if req.long_poll_token.is_empty() {
            let key = find().await?;
            let description = bridge.describe(key.clone()).await?;
            return Ok(Response::new(respond(key, description)));
        }
        let answer = self.activity_long_poll(bridge, caller_deadline, async {
            let key = find().await?;
            // v1.32.0 loads the activity before it looks at the token, so a missing
            // activity is NotFound whatever the token is; a token that is malformed or
            // belongs to another execution is refused before the wait
            // (`chasm/lib/activity/handler.go:218-231 @ v1.32.0`).
            bridge.describe(key.clone()).await?;
            let since = bridge.decode_describe_token(&req.long_poll_token, &key)?;
            let description = bridge.poll(key.clone(), since).await?;
            Ok(respond(key, description))
        });
        Ok(Response::new(answer.await?.unwrap_or_default()))
    }
    async fn poll_activity_execution(
        &self,
        request: Request<workflowservice::PollActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::PollActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let caller_deadline = parse_grpc_deadline(request.metadata());
        self.inner
            .admit_request(
                &headers,
                Some(&request.get_ref().namespace),
                Action::PollActivityExecution,
                true,
            )
            .await?;
        if let Some(bridge) = &self.chasm_activity
            && bridge.is_enabled()
        {
            validate_poll_activity_execution_admission(request.get_ref(), bridge.max_id_length())?;
        }
        let Some(bridge) = &self.chasm_activity else {
            return Err(Status::unimplemented(
                "poll_activity_execution is not implemented; tracked in spec activity-executions-first-class",
            ));
        };
        let req = request.into_inner();
        let answer = self.activity_long_poll(bridge, caller_deadline, async {
            let key = self
                .activity_execution_key(bridge, &req.namespace, req.activity_id, req.run_id)
                .await?;
            // A bare activity ID means the current run, and the response names that run.
            let run_id = key.run_id.clone();
            let closed = bridge.poll_outcome(key).await?;
            Ok(chasm_poll_response(run_id, closed))
        });
        Ok(Response::new(answer.await?.unwrap_or_default()))
    }
    async fn list_activity_executions(
        &self,
        request: Request<workflowservice::ListActivityExecutionsRequest>,
    ) -> Result<Response<workflowservice::ListActivityExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_resp = self
            .inner
            .observe_namespace_call(
                &headers,
                &namespace,
                Action::ListActivityExecutions,
                |context| async move {
                    let Some(bridge) = &self.chasm_activity else {
                        return Err(EdgeError::Unimplemented(
                            "list_activity_executions is not implemented; \
                             tracked in spec activity-executions-first-class"
                                .into(),
                        ));
                    };
                    let edge_req = translate::list_activity_request_to_edge(request.into_inner())
                        .map_err(proto_conversion_error)?;
                    self.inner
                        .list_activity_executions_admitted(context, bridge, edge_req)
                        .await
                },
            )
            .await?;
        Ok(Response::new(translate::list_activity_response_to_proto(
            edge_resp,
        )))
    }

    async fn count_activity_executions(
        &self,
        request: Request<workflowservice::CountActivityExecutionsRequest>,
    ) -> Result<Response<workflowservice::CountActivityExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_resp = self
            .inner
            .observe_namespace_call(
                &headers,
                &namespace,
                Action::CountActivityExecutions,
                |context| async move {
                    let Some(bridge) = &self.chasm_activity else {
                        return Err(EdgeError::Unimplemented(
                            "count_activity_executions is not implemented; \
                             tracked in spec activity-executions-first-class"
                                .into(),
                        ));
                    };
                    self.inner
                        .count_activity_executions_admitted(context, bridge, request.into_inner())
                        .await
                },
            )
            .await?;
        Ok(Response::new(translate::count_activity_response_to_proto(
            edge_resp,
        )))
    }
    async fn request_cancel_activity_execution(
        &self,
        request: Request<workflowservice::RequestCancelActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::RequestCancelActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .admit_request(
                &headers,
                Some(&request.get_ref().namespace),
                Action::RequestCancelActivityExecution,
                false,
            )
            .await?;
        let Some(bridge) = &self.chasm_activity else {
            return Err(Status::unimplemented(
                "request_cancel_activity_execution is not implemented; tracked in spec activity-executions-first-class",
            ));
        };
        let mut req = request.into_inner();
        self.validate_sa_close_request(
            bridge,
            &req.activity_id,
            &mut req.request_id,
            &req.identity,
            &req.run_id,
        )?;
        validate_sa_reason(
            bridge.is_enabled(),
            &req.reason,
            "RequestCancelActivityExecution",
        )?;
        let key = self
            .activity_execution_key(bridge, &req.namespace, req.activity_id, req.run_id)
            .await?;
        bridge
            .request_cancel(key, req.identity, req.request_id, req.reason)
            .await?;
        Ok(Response::new(
            workflowservice::RequestCancelActivityExecutionResponse {},
        ))
    }
    async fn terminate_activity_execution(
        &self,
        request: Request<workflowservice::TerminateActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::TerminateActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .admit_request(
                &headers,
                Some(&request.get_ref().namespace),
                Action::TerminateActivityExecution,
                false,
            )
            .await?;
        let Some(bridge) = &self.chasm_activity else {
            return Err(Status::unimplemented(
                "terminate_activity_execution is not implemented; tracked in spec activity-executions-first-class",
            ));
        };
        let mut req = request.into_inner();
        self.validate_sa_close_request(
            bridge,
            &req.activity_id,
            &mut req.request_id,
            &req.identity,
            &req.run_id,
        )?;
        validate_sa_reason(
            bridge.is_enabled(),
            &req.reason,
            "TerminateActivityExecution",
        )?;
        let key = self
            .activity_execution_key(bridge, &req.namespace, req.activity_id, req.run_id)
            .await?;
        bridge
            .terminate(key, req.reason, req.request_id, req.identity)
            .await?;
        Ok(Response::new(
            workflowservice::TerminateActivityExecutionResponse {},
        ))
    }
    async fn delete_activity_execution(
        &self,
        request: Request<workflowservice::DeleteActivityExecutionRequest>,
    ) -> Result<Response<workflowservice::DeleteActivityExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.inner
            .admit_request(
                &headers,
                Some(&request.get_ref().namespace),
                Action::DeleteActivityExecution,
                false,
            )
            .await?;
        let Some(bridge) = &self.chasm_activity else {
            return Err(Status::unimplemented(
                "delete_activity_execution is not implemented; tracked in spec activity-executions-first-class",
            ));
        };
        let req = request.into_inner();
        validate_sa_ids(
            bridge.is_enabled(),
            bridge.max_id_length(),
            &req.activity_id,
            &req.run_id,
        )?;
        let key = self
            .activity_execution_key(bridge, &req.namespace, req.activity_id, req.run_id)
            .await?;
        bridge.delete(key).await?;
        Ok(Response::new(
            workflowservice::DeleteActivityExecutionResponse {},
        ))
    }
    // === End Activity Executions block ===

    async fn start_nexus_operation_execution(
        &self,
        request: Request<workflowservice::StartNexusOperationExecutionRequest>,
    ) -> Result<Response<workflowservice::StartNexusOperationExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::StartNexusOperationExecution,
        )
        .await
    }

    async fn describe_nexus_operation_execution(
        &self,
        request: Request<workflowservice::DescribeNexusOperationExecutionRequest>,
    ) -> Result<Response<workflowservice::DescribeNexusOperationExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::DescribeNexusOperationExecution,
        )
        .await
    }

    async fn poll_nexus_operation_execution(
        &self,
        request: Request<workflowservice::PollNexusOperationExecutionRequest>,
    ) -> Result<Response<workflowservice::PollNexusOperationExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::PollNexusOperationExecution,
        )
        .await
    }

    async fn list_nexus_operation_executions(
        &self,
        request: Request<workflowservice::ListNexusOperationExecutionsRequest>,
    ) -> Result<Response<workflowservice::ListNexusOperationExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::ListNexusOperationExecutions,
        )
        .await
    }

    async fn count_nexus_operation_executions(
        &self,
        request: Request<workflowservice::CountNexusOperationExecutionsRequest>,
    ) -> Result<Response<workflowservice::CountNexusOperationExecutionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::CountNexusOperationExecutions,
        )
        .await
    }

    async fn request_cancel_nexus_operation_execution(
        &self,
        request: Request<workflowservice::RequestCancelNexusOperationExecutionRequest>,
    ) -> Result<Response<workflowservice::RequestCancelNexusOperationExecutionResponse>, Status>
    {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::RequestCancelNexusOperationExecution,
        )
        .await
    }

    async fn terminate_nexus_operation_execution(
        &self,
        request: Request<workflowservice::TerminateNexusOperationExecutionRequest>,
    ) -> Result<Response<workflowservice::TerminateNexusOperationExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::TerminateNexusOperationExecution,
        )
        .await
    }

    async fn delete_nexus_operation_execution(
        &self,
        request: Request<workflowservice::DeleteNexusOperationExecutionRequest>,
    ) -> Result<Response<workflowservice::DeleteNexusOperationExecutionResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        self.refuse_standalone_nexus(
            &headers,
            &request.get_ref().namespace,
            Action::DeleteNexusOperationExecution,
        )
        .await
    }

    async fn update_activity_options(
        &self,
        request: Request<workflowservice::UpdateActivityOptionsRequest>,
    ) -> Result<Response<workflowservice::UpdateActivityOptionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::UpdateActivityOptions,
                translate::update_activity_options_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .update_activity_options(&headers, edge_req)
            .await?;
        Ok(Response::new(translate::update_activity_options_to_proto(
            edge_resp,
        )))
    }
    async fn update_workflow_execution_options(
        &self,
        request: Request<workflowservice::UpdateWorkflowExecutionOptionsRequest>,
    ) -> Result<Response<workflowservice::UpdateWorkflowExecutionOptionsResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let requested_override = translate::requested_versioning_override(request.get_ref());
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::UpdateWorkflowExecutionOptions,
                translate::update_workflow_execution_options_request_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        let edge_resp = self
            .inner
            .update_workflow_execution_options(&headers, edge_req)
            .await?;
        Ok(Response::new(
            translate::update_workflow_execution_options_response_to_proto(
                edge_resp,
                requested_override,
            ),
        ))
    }
    async fn pause_activity(
        &self,
        request: Request<workflowservice::PauseActivityRequest>,
    ) -> Result<Response<workflowservice::PauseActivityResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::PauseActivity,
                translate::pause_activity_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        self.inner.pause_activity(&headers, edge_req).await?;
        Ok(Response::new(translate::pause_activity_to_proto()))
    }
    async fn unpause_activity(
        &self,
        request: Request<workflowservice::UnpauseActivityRequest>,
    ) -> Result<Response<workflowservice::UnpauseActivityResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::UnpauseActivity,
                translate::unpause_activity_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        self.inner.unpause_activity(&headers, edge_req).await?;
        Ok(Response::new(translate::unpause_activity_to_proto()))
    }
    async fn reset_activity(
        &self,
        request: Request<workflowservice::ResetActivityRequest>,
    ) -> Result<Response<workflowservice::ResetActivityResponse>, Status> {
        let headers = metadata_to_header_map(request.metadata());
        let namespace = request.get_ref().namespace.clone();
        let edge_req = self
            .translated(
                &headers,
                &namespace,
                Action::ResetActivity,
                translate::reset_activity_to_edge(request.into_inner())
                    .map_err(proto_conversion_status),
            )
            .await?;
        self.inner.reset_activity(&headers, edge_req).await?;
        Ok(Response::new(translate::reset_activity_to_proto()))
    }
}

fn update_lifecycle_stage_to_proto(stage: tokeira_runtime::UpdateLifecycleStage) -> i32 {
    match stage {
        tokeira_runtime::UpdateLifecycleStage::Unspecified => {
            tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Unspecified as i32
        }
        tokeira_runtime::UpdateLifecycleStage::Admitted => {
            tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Admitted as i32
        }
        tokeira_runtime::UpdateLifecycleStage::Accepted => {
            tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Accepted as i32
        }
        tokeira_runtime::UpdateLifecycleStage::Completed => {
            tokeira_proto::enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32
        }
    }
}

#[cfg(test)]
mod tests {
    // Several tests construct/inspect proto messages with fields Temporal has
    // deprecated but still ships on the wire (DescribeTaskQueue status,
    // RespondNexusTaskFailed error); exercising them is required for v1.32.0.
    #![allow(deprecated)]

    mod schedule_search;
    mod standalone;
    mod task_reachability;
    mod visibility;
    mod worker_inventory;

    use tokeira_storage::WriteFence;

    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    use anyhow::Result;
    use async_trait::async_trait;
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;
    use tonic::Request;
    use uuid::Uuid;

    use super::*;
    use crate::{
        grpc::operator_service::OperatorServiceGrpc,
        history_wait::{HistoryNotifyingRepository, HistoryWaitRegistry},
        interceptors::{EdgeInterceptors, PolicyAuthenticator},
        long_poll::LongPollGate,
        namespace_cache::{InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace},
        operator_service::{InMemoryOperatorApi, NamespaceDeletionApi, OperatorService},
        poller_registry::PollerRegistry,
        routing::LocalOnlyRouter,
        scoped_worker_session::{
            ScopedWorkerSessionError, ScopedWorkerSessionKey, ScopedWorkerSessionRegistry,
        },
        workflow_service::{
            EmptyVisibilityApi, ExecutionResolver, WorkflowMutationOutcome, WorkflowRuntimeApi,
        },
    };
    use tokeira_auth::{AuthError, ClaimMapper, Claims, DefaultAuthorizer, Role, WorkerScope};
    use tokeira_kernel::{
        BasicKernel, Command, Kernel, LoadedRun, NexusResolution, SignalRequest, StartRequest,
    };
    use tokeira_proto::public::temporal::api::{
        deployment::v1::{WorkerDeploymentOptions, WorkerDeploymentVersion},
        enums::v1::{TaskQueueKind, WorkerVersioningMode},
        namespace::v1::{NamespaceInfo, UpdateNamespaceInfo},
        nexus::v1 as nexus_v1,
        operatorservice::v1::{
            self as operatorservice, operator_service_server::OperatorService as _,
        },
        worker::v1 as worker_v1,
    };
    use tokeira_runtime::{
        NexusHttpTaskRequest, NexusHttpTaskRequestVariant, NexusQueueKey, NexusTask,
        NexusTaskBroker, NexusTaskRequest, NexusTaskToken, TaskQueueConfigStore as _, TaskSource,
        WorkerRegistry,
    };
    use tokeira_storage::{CommitResult, DispatchableWorkflowTask, RunRepository};
    use tokeira_types::{
        EventPrincipal, EvictionReport, HeartbeatStore, HeartbeatStoreError, LogicalTaskSeq, Memo,
        Payloads, QueueKey, RequestContext, RequestId, RunId, RunKey, SearchAttributes, TaskKind,
        TaskQueueName, WorkerHeartbeat as HeartbeatObservation, WorkerIdentity, WorkerInstanceKey,
        WorkflowId, WorkflowType,
    };

    #[test]
    fn a_schedule_that_cannot_run_in_its_namespace_is_unimplemented() {
        let message = "no schedule starts workflows of this namespace";
        let status = schedule_error_status(ScheduleError::Unimplemented(message.to_owned()));
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(status.message(), message);
    }

    #[test]
    fn chasm_activity_outcome_terminated_carries_terminated_failure_info() {
        // TransitionTerminated yields a Failure with TerminatedFailureInfo
        // (statemachine.go:355 @ v1.32.0); the describe outcome must carry non-nil
        // TerminatedFailureInfo (activity_standalone_test.go:4042).
        use tokeira_proto::failure::failure::FailureInfo;
        let description = crate::chasm_activity::ActivityDescription {
            status: ActivityStatus::Terminated,
            failure: "test termination".to_owned(),
            terminate_identity: "terminator".to_owned(),
            ..Default::default()
        };
        let outcome = chasm_activity_outcome(&description).expect("terminal outcome");
        match outcome.value {
            Some(activity_v1::activity_execution_outcome::Value::Failure(failure)) => {
                assert_eq!(failure.message, "test termination");
                let Some(FailureInfo::TerminatedFailureInfo(info)) = failure.failure_info else {
                    panic!("expected terminated failure info");
                };
                assert_eq!(info.identity, "terminator");
                assert!(chasm_last_failure(&description).is_none());
            }
            other => panic!("expected failure outcome, got {other:?}"),
        }
    }

    #[test]
    fn chasm_activity_outcome_failed_round_trips_structured_failure() {
        // A worker's full Failure (here ApplicationFailureInfo) round-trips through
        // the stored failure_payload to the describe outcome, not just the message
        // (activity_standalone_test.go:4024 asserts ProtoEqual on the failure).
        use tokeira_proto::failure::{ApplicationFailureInfo, Failure, failure::FailureInfo};
        let original = Failure {
            message: "Failed Activity".to_owned(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: "Test".to_owned(),
                    non_retryable: true,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let description = crate::chasm_activity::ActivityDescription {
            status: ActivityStatus::Failed,
            failure: original.message.clone(),
            failure_payload: original.encode_to_vec(),
            ..Default::default()
        };
        let outcome = chasm_activity_outcome(&description).expect("terminal outcome");
        match outcome.value {
            Some(activity_v1::activity_execution_outcome::Value::Failure(failure)) => {
                assert_eq!(failure, original);
            }
            other => panic!("expected failure outcome, got {other:?}"),
        }
    }

    #[test]
    fn chasm_describe_response_sets_token_and_execution_duration_when_terminal() {
        // A completed describe must carry a non-nil long-poll token and a positive
        // execution_duration: the suite asserts both in validateCompletion via
        // validateBaseActivityResponse (activity_standalone_test.go:9837 — NotNil
        // token; the completion path also asserts ExecutionDuration > 0). Temporal
        // sets the token unconditionally (ctx.Ref, activity.go:1916) and the duration
        // as close − schedule only when closed (activity.go:1826-1829 @ v1.32.0).
        let scheduled = 1_700_000_000_000_000_000;
        let description = crate::chasm_activity::ActivityDescription {
            status: ActivityStatus::Completed,
            scheduled_time_nanos: scheduled,
            close_time_nanos: scheduled + 250_000_000,
            execution_vt: tokeira_chasm::VersionedTransition::new(1, 5),
            ..Default::default()
        };
        let response = chasm_describe_response(
            &Default::default(),
            "run-1".to_owned(),
            0,
            description,
            vec![7, 7, 7],
            false,
        );
        assert_eq!(
            response.long_poll_token,
            vec![7, 7, 7],
            "the caller-supplied long-poll token is echoed verbatim"
        );
        let duration = response
            .info
            .expect("info present")
            .execution_duration
            .expect("execution_duration set when closed");
        assert_eq!(duration.seconds, 0);
        assert_eq!(duration.nanos, 250_000_000);
    }

    #[test]
    fn chasm_describe_response_omits_execution_duration_while_running() {
        // While running (close_time_nanos == 0) the field is absent — the proto
        // contract is "populated only if the activity is closed" (activity/v1/
        // message.proto field 16; activity.go:1826-1829 @ v1.32.0).
        let description = crate::chasm_activity::ActivityDescription {
            status: ActivityStatus::Started,
            scheduled_time_nanos: 1_700_000_000_000_000_000,
            execution_vt: tokeira_chasm::VersionedTransition::new(1, 2),
            ..Default::default()
        };
        let response = chasm_describe_response(
            &Default::default(),
            "run-1".to_owned(),
            0,
            description,
            vec![9],
            false,
        );
        assert!(
            !response.long_poll_token.is_empty(),
            "running describe carries a long-poll token to block on"
        );
        assert!(
            response
                .info
                .expect("info present")
                .execution_duration
                .is_none(),
            "execution_duration must be unset while running"
        );
    }

    #[test]
    fn chasm_describe_defaults_match_normalized_start_request() {
        // validateAndPopulateStartRequest materializes retry defaults before CHASM
        // persists the request, and buildActivityExecutionInfo returns explicit zero
        // timeout/search-attribute messages (`frontend.go` and `activity.go @ v1.32.0`).
        let info = chasm_activity_info(
            &Default::default(),
            "run-1".to_owned(),
            &crate::chasm_activity::ActivityDescription::default(),
            0,
        );

        for timeout in [
            info.schedule_to_close_timeout,
            info.schedule_to_start_timeout,
            info.start_to_close_timeout,
            info.heartbeat_timeout,
        ] {
            assert_eq!(timeout, Some(prost_types::Duration::default()));
        }
        let retry = info.retry_policy.expect("normalized retry policy");
        assert_eq!(retry.initial_interval.expect("initial").seconds, 1);
        assert_eq!(retry.backoff_coefficient, 2.0);
        assert_eq!(retry.maximum_interval.expect("maximum").seconds, 100);
        assert_eq!(retry.maximum_attempts, 0);
        assert_eq!(
            info.search_attributes,
            Some(tokeira_proto::common::SearchAttributes::default())
        );
    }

    struct PollNoneRuntime;

    tokio::task_local! {
        /// Set around a test whose idle polls should wait their whole budget out
        /// on the paused clock, as a poll of an idle queue does. Elsewhere
        /// [`PollNoneRuntime`] answers a poll at once.
        static IDLE_POLLS_WAIT: ();
    }

    /// Wait `timeout` out when the calling test asked idle polls to wait.
    async fn idle_poll_wait(timeout: std::time::Duration) {
        if IDLE_POLLS_WAIT.try_with(|()| ()).is_ok() {
            tokio::time::sleep(timeout).await;
        }
    }

    #[derive(Default)]
    struct BlockingPollRuntime {
        ready: Arc<Notify>,
        release: Arc<Notify>,
        unloaded: Mutex<Vec<(NamespaceId, TaskQueueName)>>,
    }

    struct NexusRecordingRuntime {
        applied: bool,
        resolutions: Mutex<Vec<(RunKey, String, i64, NexusResolution)>>,
    }

    fn test_worker_heartbeat(key: &str) -> worker_v1::WorkerHeartbeat {
        worker_v1::WorkerHeartbeat {
            environment: None,
            worker_instance_key: key.to_string(),
            worker_identity: format!("identity-{key}"),
            host_info: None,
            task_queue: "queue".to_string(),
            deployment_version: Some(WorkerDeploymentVersion {
                build_id: "build-a".to_string(),
                deployment_name: "deployment-a".to_string(),
            }),
            sdk_name: String::new(),
            sdk_version: "rust-0.4".to_string(),
            status: 1,
            start_time: None,
            heartbeat_time: None,
            elapsed_since_last_heartbeat: None,
            workflow_task_slots_info: None,
            activity_task_slots_info: None,
            nexus_task_slots_info: None,
            local_activity_slots_info: None,
            workflow_poller_info: None,
            workflow_sticky_poller_info: None,
            activity_poller_info: None,
            nexus_poller_info: None,
            total_sticky_cache_hit: 0,
            total_sticky_cache_miss: 0,
            current_sticky_cache_size: 0,
            plugins: Vec::new(),
            drivers: Vec::new(),
        }
    }

    impl NexusRecordingRuntime {
        fn new(applied: bool) -> Self {
            Self {
                applied,
                resolutions: Mutex::new(Vec::new()),
            }
        }

        fn recorded(&self) -> Vec<(RunKey, String, i64, NexusResolution)> {
            self.resolutions.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl WorkflowRuntimeApi for PollNoneRuntime {
        async fn start_workflow(
            &self,
            _req: tokeira_kernel::StartRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn start_workflow_with_policy(
            &self,
            _req: tokeira_kernel::StartRequest,
        ) -> Result<tokeira_runtime::StartWorkflowResult> {
            unreachable!()
        }

        async fn start_workflow_with_policy_and_callback_limit(
            &self,
            _req: tokeira_kernel::StartRequest,
            _completion_callback_limit: usize,
        ) -> Result<tokeira_runtime::StartWorkflowResult> {
            unreachable!()
        }

        async fn signal_with_start_workflow(
            &self,
            _req: tokeira_kernel::SignalWithStartRequest,
        ) -> Result<tokeira_runtime::SignalWithStartResult> {
            unreachable!()
        }

        async fn signal_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::SignalRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn poll_workflow_task(
            &self,
            _queue: tokeira_types::QueueKey,
            _worker_identity: tokeira_types::WorkerIdentity,
            timeout: std::time::Duration,
        ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
            idle_poll_wait(timeout).await;
            Ok(None)
        }

        async fn complete_workflow_task(
            &self,
            _req: tokeira_kernel::WorkflowTaskCompletedRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn poll_activity_task(
            &self,
            _queue: tokeira_types::QueueKey,
            _worker_identity: tokeira_types::WorkerIdentity,
            timeout: std::time::Duration,
        ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
            idle_poll_wait(timeout).await;
            Ok(None)
        }

        async fn complete_activity_task(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _result: tokeira_types::Payloads,
            _worker_identity: Option<tokeira_types::WorkerIdentity>,
            _request: tokeira_types::RequestContext,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn fail_activity_task(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _failure: tokeira_types::Payload,
            _failure_classification: tokeira_runtime::retry::ActivityFailure,
            _last_heartbeat_details: Option<tokeira_types::Payloads>,
            _worker_identity: Option<tokeira_types::WorkerIdentity>,
            _request: tokeira_types::RequestContext,
        ) -> Result<()> {
            unreachable!()
        }

        async fn record_activity_heartbeat(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _details: Option<tokeira_types::Payloads>,
            _identity: Option<tokeira_types::WorkerIdentity>,
        ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
            unreachable!()
        }

        async fn terminate_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::TerminateRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn cancel_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::CancelRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn reset_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _req: tokeira_kernel::ResetRequest,
        ) -> Result<tokeira_runtime::ResetWorkflowResult> {
            unreachable!()
        }

        async fn query_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _query_type: String,
            _query_args: tokeira_types::Payloads,
            _reject_condition: tokeira_proto::enums::QueryRejectCondition,
            _timeout: std::time::Duration,
        ) -> Result<tokeira_runtime::QueryResult> {
            unreachable!()
        }

        async fn update_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _update: tokeira_runtime::AdmittedUpdateRequest,
            _request: tokeira_types::RequestContext,
            _timeout: std::time::Duration,
            _wait_policy: tokeira_runtime::UpdateWaitPolicy,
            _request_bytes: u64,
            _callbacks_without_request_id: bool,
        ) -> Result<tokeira_runtime::UpdateLifecycleSnapshot> {
            unreachable!()
        }

        async fn pending_update_transports(
            &self,
            _run_key: tokeira_types::RunKey,
            _include_sent: bool,
        ) -> Result<Vec<tokeira_runtime::AdmittedUpdateRequest>> {
            Ok(Vec::new())
        }

        async fn resolve_update_transport(
            &self,
            _run_key: tokeira_types::RunKey,
            _update_id: String,
            _resolution: tokeira_runtime::UpdateTransportResolution,
        ) -> Result<bool> {
            Ok(false)
        }
        async fn peek_update_info(
            &self,
            _run_key: tokeira_types::RunKey,
            _update_id: String,
        ) -> Result<Option<tokeira_runtime::AdmittedUpdateRequest>> {
            Ok(None)
        }

        async fn resolve_nexus_operation(
            &self,
            _run_key: tokeira_types::RunKey,
            _operation_id: String,
            _scheduled_event_id: i64,
            __expected_attempt: Option<u32>,
            _resolution: NexusResolution,
        ) -> Result<bool> {
            Ok(false)
        }

        async fn record_nexus_cancellation_attempt(
            &self,
            _run_key: tokeira_types::RunKey,
            _operation_id: String,
            _scheduled_event_id: i64,
            _requested_event_id: i64,
            _expected_attempt: u32,
            _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
        ) -> Result<bool> {
            Ok(false)
        }
    }

    #[async_trait]
    impl WorkflowRuntimeApi for BlockingPollRuntime {
        async fn start_workflow(
            &self,
            _req: tokeira_kernel::StartRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn start_workflow_with_policy(
            &self,
            _req: tokeira_kernel::StartRequest,
        ) -> Result<tokeira_runtime::StartWorkflowResult> {
            unreachable!()
        }

        async fn start_workflow_with_policy_and_callback_limit(
            &self,
            _req: tokeira_kernel::StartRequest,
            _completion_callback_limit: usize,
        ) -> Result<tokeira_runtime::StartWorkflowResult> {
            unreachable!()
        }

        async fn signal_with_start_workflow(
            &self,
            _req: tokeira_kernel::SignalWithStartRequest,
        ) -> Result<tokeira_runtime::SignalWithStartResult> {
            unreachable!()
        }

        async fn signal_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::SignalRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn poll_workflow_task(
            &self,
            _queue: tokeira_types::QueueKey,
            _worker_identity: tokeira_types::WorkerIdentity,
            _timeout: std::time::Duration,
        ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
            self.ready.notify_waiters();
            self.release.notified().await;
            Ok(None)
        }

        async fn cancel_outstanding_worker_polls(
            &self,
            _namespace: tokeira_types::NamespaceId,
            _queue: TaskQueueName,
            _worker: WorkerIdentity,
            classes: &[WorkerTaskClass],
        ) -> bool {
            if classes.contains(&WorkerTaskClass::Workflow) {
                self.release.notify_waiters();
                return true;
            }
            false
        }

        async fn unload_sticky_task_queue(
            &self,
            namespace: tokeira_types::NamespaceId,
            queue: TaskQueueName,
        ) {
            self.unloaded.lock().unwrap().push((namespace, queue));
        }

        async fn complete_workflow_task(
            &self,
            _req: tokeira_kernel::WorkflowTaskCompletedRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn poll_activity_task(
            &self,
            _queue: tokeira_types::QueueKey,
            _worker_identity: tokeira_types::WorkerIdentity,
            _timeout: std::time::Duration,
        ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
            unreachable!()
        }

        async fn complete_activity_task(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _result: tokeira_types::Payloads,
            _worker_identity: Option<tokeira_types::WorkerIdentity>,
            _request: tokeira_types::RequestContext,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn fail_activity_task(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _failure: tokeira_types::Payload,
            _failure_classification: tokeira_runtime::retry::ActivityFailure,
            _last_heartbeat_details: Option<tokeira_types::Payloads>,
            _worker_identity: Option<tokeira_types::WorkerIdentity>,
            _request: tokeira_types::RequestContext,
        ) -> Result<()> {
            unreachable!()
        }

        async fn record_activity_heartbeat(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _details: Option<tokeira_types::Payloads>,
            _identity: Option<tokeira_types::WorkerIdentity>,
        ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
            unreachable!()
        }

        async fn terminate_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::TerminateRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn cancel_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::CancelRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn reset_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _req: tokeira_kernel::ResetRequest,
        ) -> Result<tokeira_runtime::ResetWorkflowResult> {
            unreachable!()
        }

        async fn query_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _query_type: String,
            _query_args: tokeira_types::Payloads,
            _reject_condition: tokeira_proto::enums::QueryRejectCondition,
            _timeout: std::time::Duration,
        ) -> Result<tokeira_runtime::QueryResult> {
            unreachable!()
        }

        async fn update_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _update: tokeira_runtime::AdmittedUpdateRequest,
            _request: tokeira_types::RequestContext,
            _timeout: std::time::Duration,
            _wait_policy: tokeira_runtime::UpdateWaitPolicy,
            _request_bytes: u64,
            _callbacks_without_request_id: bool,
        ) -> Result<tokeira_runtime::UpdateLifecycleSnapshot> {
            unreachable!()
        }

        async fn pending_update_transports(
            &self,
            _run_key: tokeira_types::RunKey,
            _include_sent: bool,
        ) -> Result<Vec<tokeira_runtime::AdmittedUpdateRequest>> {
            Ok(Vec::new())
        }

        async fn resolve_update_transport(
            &self,
            _run_key: tokeira_types::RunKey,
            _update_id: String,
            _resolution: tokeira_runtime::UpdateTransportResolution,
        ) -> Result<bool> {
            Ok(false)
        }
        async fn peek_update_info(
            &self,
            _run_key: tokeira_types::RunKey,
            _update_id: String,
        ) -> Result<Option<tokeira_runtime::AdmittedUpdateRequest>> {
            Ok(None)
        }

        async fn resolve_nexus_operation(
            &self,
            _run_key: tokeira_types::RunKey,
            _operation_id: String,
            _scheduled_event_id: i64,
            __expected_attempt: Option<u32>,
            _resolution: NexusResolution,
        ) -> Result<bool> {
            Ok(false)
        }

        async fn record_nexus_cancellation_attempt(
            &self,
            _run_key: tokeira_types::RunKey,
            _operation_id: String,
            _scheduled_event_id: i64,
            _requested_event_id: i64,
            _expected_attempt: u32,
            _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
        ) -> Result<bool> {
            Ok(false)
        }
    }

    #[async_trait]
    impl WorkflowRuntimeApi for NexusRecordingRuntime {
        async fn start_workflow(
            &self,
            _req: tokeira_kernel::StartRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn start_workflow_with_policy(
            &self,
            _req: tokeira_kernel::StartRequest,
        ) -> Result<tokeira_runtime::StartWorkflowResult> {
            unreachable!()
        }

        async fn start_workflow_with_policy_and_callback_limit(
            &self,
            _req: tokeira_kernel::StartRequest,
            _completion_callback_limit: usize,
        ) -> Result<tokeira_runtime::StartWorkflowResult> {
            unreachable!()
        }

        async fn signal_with_start_workflow(
            &self,
            _req: tokeira_kernel::SignalWithStartRequest,
        ) -> Result<tokeira_runtime::SignalWithStartResult> {
            unreachable!()
        }

        async fn signal_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::SignalRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn poll_workflow_task(
            &self,
            _queue: tokeira_types::QueueKey,
            _worker_identity: tokeira_types::WorkerIdentity,
            _timeout: std::time::Duration,
        ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
            Ok(None)
        }

        async fn complete_workflow_task(
            &self,
            _req: tokeira_kernel::WorkflowTaskCompletedRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn poll_activity_task(
            &self,
            _queue: tokeira_types::QueueKey,
            _worker_identity: tokeira_types::WorkerIdentity,
            _timeout: std::time::Duration,
        ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
            Ok(None)
        }

        async fn complete_activity_task(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _result: tokeira_types::Payloads,
            _worker_identity: Option<tokeira_types::WorkerIdentity>,
            _request: tokeira_types::RequestContext,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn fail_activity_task(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _failure: tokeira_types::Payload,
            _failure_classification: tokeira_runtime::retry::ActivityFailure,
            _last_heartbeat_details: Option<tokeira_types::Payloads>,
            _worker_identity: Option<tokeira_types::WorkerIdentity>,
            _request: tokeira_types::RequestContext,
        ) -> Result<()> {
            unreachable!()
        }

        async fn record_activity_heartbeat(
            &self,
            _token: tokeira_types::ActivityTaskToken,
            _details: Option<tokeira_types::Payloads>,
            _identity: Option<tokeira_types::WorkerIdentity>,
        ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
            unreachable!()
        }

        async fn terminate_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::TerminateRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn cancel_workflow(
            &self,
            _run_key: tokeira_types::RunKey,
            _req: tokeira_kernel::CancelRequest,
        ) -> Result<WorkflowMutationOutcome> {
            unreachable!()
        }

        async fn reset_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _req: tokeira_kernel::ResetRequest,
        ) -> Result<tokeira_runtime::ResetWorkflowResult> {
            unreachable!()
        }

        async fn query_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _query_type: String,
            _query_args: tokeira_types::Payloads,
            _reject_condition: tokeira_proto::enums::QueryRejectCondition,
            _timeout: std::time::Duration,
        ) -> Result<tokeira_runtime::QueryResult> {
            unreachable!()
        }

        async fn update_workflow(
            &self,
            _execution: tokeira_types::ExecutionRef,
            _update: tokeira_runtime::AdmittedUpdateRequest,
            _request: tokeira_types::RequestContext,
            _timeout: std::time::Duration,
            _wait_policy: tokeira_runtime::UpdateWaitPolicy,
            _request_bytes: u64,
            _callbacks_without_request_id: bool,
        ) -> Result<tokeira_runtime::UpdateLifecycleSnapshot> {
            unreachable!()
        }

        async fn pending_update_transports(
            &self,
            _run_key: tokeira_types::RunKey,
            _include_sent: bool,
        ) -> Result<Vec<tokeira_runtime::AdmittedUpdateRequest>> {
            Ok(Vec::new())
        }

        async fn resolve_update_transport(
            &self,
            _run_key: tokeira_types::RunKey,
            _update_id: String,
            _resolution: tokeira_runtime::UpdateTransportResolution,
        ) -> Result<bool> {
            Ok(false)
        }

        async fn peek_update_info(
            &self,
            _run_key: tokeira_types::RunKey,
            _update_id: String,
        ) -> Result<Option<tokeira_runtime::AdmittedUpdateRequest>> {
            Ok(None)
        }

        async fn resolve_nexus_operation(
            &self,
            run_key: tokeira_types::RunKey,
            operation_id: String,
            scheduled_event_id: i64,
            _expected_attempt: Option<u32>,
            resolution: NexusResolution,
        ) -> Result<bool> {
            self.resolutions.lock().unwrap().push((
                run_key,
                operation_id,
                scheduled_event_id,
                resolution,
            ));
            Ok(self.applied)
        }

        async fn record_nexus_cancellation_attempt(
            &self,
            _run_key: tokeira_types::RunKey,
            _operation_id: String,
            _scheduled_event_id: i64,
            _requested_event_id: i64,
            _expected_attempt: u32,
            _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
        ) -> Result<bool> {
            Ok(false)
        }
    }

    #[derive(Default)]
    struct NoopResolver;

    #[derive(Default)]
    struct StaticNamespaceCache;

    struct FailingHeartbeatStore;

    #[derive(Clone, Debug)]
    struct FixedClaimsMapper(Claims);

    #[async_trait]
    impl ClaimMapper for FixedClaimsMapper {
        async fn get_claims(&self, _token: &str, _extra: &str) -> Result<Claims, AuthError> {
            Ok(self.0.clone())
        }
    }

    impl HeartbeatStore for FailingHeartbeatStore {
        fn insert(&self, _heartbeat: HeartbeatObservation) -> Result<(), HeartbeatStoreError> {
            Err(HeartbeatStoreError::Backend("injected failure".to_owned()))
        }

        fn insert_batch(
            &self,
            _heartbeats: Vec<HeartbeatObservation>,
        ) -> Result<(), HeartbeatStoreError> {
            Err(HeartbeatStoreError::Backend("injected failure".to_owned()))
        }

        fn get_worker(
            &self,
            _namespace: &NamespaceId,
            _worker_instance_key: &WorkerInstanceKey,
        ) -> Result<Option<HeartbeatObservation>, HeartbeatStoreError> {
            Err(HeartbeatStoreError::Backend("injected failure".to_owned()))
        }

        fn list_workers(
            &self,
            _namespace: &NamespaceId,
        ) -> Result<Vec<HeartbeatObservation>, HeartbeatStoreError> {
            Err(HeartbeatStoreError::Backend("injected failure".to_owned()))
        }

        fn maintain(
            &self,
            _now: OffsetDateTime,
            _ttl: time::Duration,
            _min_evict_age: time::Duration,
            _max_entries: usize,
        ) -> Result<EvictionReport, HeartbeatStoreError> {
            Err(HeartbeatStoreError::Backend("injected failure".to_owned()))
        }
    }

    #[async_trait]
    impl ExecutionResolver for NoopResolver {
        async fn current_run_key(
            &self,
            _namespace: &str,
            _workflow_id: &str,
        ) -> Result<Option<tokeira_types::RunKey>> {
            Ok(None)
        }

        async fn describe_execution(
            &self,
            _namespace: &str,
            _workflow_id: &str,
            _run_id: Option<tokeira_types::RunId>,
        ) -> Result<Option<crate::WorkflowExecutionDescription>> {
            Ok(None)
        }
    }

    #[async_trait]
    impl NamespaceCache for StaticNamespaceCache {
        async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
            let namespace_id = match name {
                "default" => tokeira_types::DEFAULT_NAMESPACE_ID,
                "external" => NamespaceId(uuid::uuid!("0b4b398a-4a9e-4d9b-9c5a-f6ae8cdc4671")),
                _ => return Ok(None),
            };
            Ok(Some(ResolvedNamespace {
                name: name.to_owned(),
                namespace_id,
                ..ResolvedNamespace::default()
            }))
        }

        async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
            Ok(vec![ResolvedNamespace::default()])
        }

        async fn insert(&self, _ns: ResolvedNamespace) -> Result<()> {
            Ok(())
        }
    }

    fn versioning_test_service() -> (WorkflowServiceGrpc, tokeira_runtime::InMemoryBroker) {
        let cache = Arc::new(StaticNamespaceCache);
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let broker = tokeira_runtime::InMemoryBroker::default();
        let service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            operator_api,
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::BufferedQueryRegistry::default(),
            broker.clone(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
            HistoryWaitRegistry::default(),
        );
        (WorkflowServiceGrpc::new(service), broker)
    }

    async fn worker_heartbeat_test_service()
    -> (WorkflowServiceGrpc, tokeira_runtime::InMemoryBroker) {
        worker_heartbeat_service_with_claims(None).await
    }

    async fn worker_heartbeat_service_with_claims(
        claims: Option<Claims>,
    ) -> (WorkflowServiceGrpc, tokeira_runtime::InMemoryBroker) {
        worker_service_with_router(claims, Arc::new(LocalOnlyRouter)).await
    }

    async fn worker_service_with_router(
        claims: Option<Claims>,
        router: Arc<dyn crate::EdgeRouter>,
    ) -> (WorkflowServiceGrpc, tokeira_runtime::InMemoryBroker) {
        worker_service_with_parts(
            claims.map(|claims| {
                (
                    claims,
                    Arc::new(DefaultAuthorizer) as Arc<dyn tokeira_auth::Authorizer>,
                )
            }),
            router,
            Arc::new(PollNoneRuntime),
            PollerRegistry::default(),
        )
        .await
    }

    async fn worker_service_with_parts(
        policy: Option<(Claims, Arc<dyn tokeira_auth::Authorizer>)>,
        router: Arc<dyn crate::EdgeRouter>,
        runtime: Arc<dyn WorkflowRuntimeApi>,
        pollers: PollerRegistry,
    ) -> (WorkflowServiceGrpc, tokeira_runtime::InMemoryBroker) {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache
            .insert(ResolvedNamespace::default())
            .await
            .expect("default namespace should seed");
        let interceptors = match policy {
            None => EdgeInterceptors::permissive(cache.clone()),
            Some((claims, authorizer)) => EdgeInterceptors::configured(
                cache.clone(),
                Arc::new(PolicyAuthenticator::new(
                    Arc::new(FixedClaimsMapper(claims)),
                    authorizer,
                    false,
                )),
                true,
            ),
        };
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let broker = tokeira_runtime::InMemoryBroker::default();
        let service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
            runtime,
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            operator_api,
            cache,
            Arc::new(interceptors),
            pollers,
            crate::PendingQueryStore::default(),
            tokeira_runtime::BufferedQueryRegistry::default(),
            broker.clone(),
            LongPollGate::new(None),
            router,
            HistoryWaitRegistry::default(),
        );
        (WorkflowServiceGrpc::new(service), broker)
    }

    const DESCRIBE_NAMESPACE_ID: &str = "11111111-1111-1111-1111-111111111111";
    const UNKNOWN_NAMESPACE_ID: &str = "22222222-2222-2222-2222-222222222222";

    fn scoped_describe_claims() -> Claims {
        Claims {
            subject: "scoped-worker".to_owned(),
            auth_type: "jwt".to_owned(),
            worker_scope: Some(
                WorkerScope::try_new(
                    "default".to_owned(),
                    vec!["queue".to_owned()],
                    "deployment-a".to_owned(),
                    "build-a".to_owned(),
                )
                .expect("fixed scoped Worker fixture"),
            ),
            ..Claims::default()
        }
    }

    /// Minimal service whose authenticator yields `claims` for every request
    /// (permissive when `None`); `deleted` seeds `default` as a tombstone.
    async fn describe_namespace_service(
        claims: Option<Claims>,
        deleted: bool,
    ) -> WorkflowServiceGrpc {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        let namespace = ResolvedNamespace {
            namespace_id: NamespaceId(Uuid::parse_str(DESCRIBE_NAMESPACE_ID).unwrap()),
            state: if deleted {
                crate::namespace_cache::NamespaceState::Deleted
            } else {
                crate::namespace_cache::NamespaceState::Registered
            },
            ..ResolvedNamespace::default()
        };
        cache
            .insert(namespace)
            .await
            .expect("default namespace should seed");
        describe_service_for_cache(cache, claims)
    }

    fn describe_service_for_cache(
        cache: Arc<dyn NamespaceCache>,
        claims: Option<Claims>,
    ) -> WorkflowServiceGrpc {
        let interceptors = match claims {
            Some(claims) => EdgeInterceptors::configured(
                cache.clone(),
                Arc::new(PolicyAuthenticator::new(
                    Arc::new(FixedClaimsMapper(claims)),
                    Arc::new(DefaultAuthorizer),
                    false,
                )),
                false,
            ),
            None => EdgeInterceptors::permissive(cache.clone()),
        };
        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache,
            Arc::new(interceptors),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        WorkflowServiceGrpc::new(service)
    }

    fn describe_by_name(namespace: &str) -> Request<workflowservice::DescribeNamespaceRequest> {
        Request::new(workflowservice::DescribeNamespaceRequest {
            namespace: namespace.to_owned(),
            ..Default::default()
        })
    }

    fn describe_by_id(id: &str) -> Request<workflowservice::DescribeNamespaceRequest> {
        Request::new(workflowservice::DescribeNamespaceRequest {
            id: id.to_owned(),
            ..Default::default()
        })
    }

    async fn register_namespace_info(grpc: &WorkflowServiceGrpc, data: BTreeMap<String, String>) {
        grpc.register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
            namespace: "metadata".to_owned(),
            description: " namespace description \n".to_owned(),
            owner_email: "owner (primary)".to_owned(),
            data,
            workflow_execution_retention_period: Some(prost_types::Duration {
                seconds: 86_400,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("register namespace metadata");
    }

    async fn describe_namespace_info(grpc: &WorkflowServiceGrpc) -> NamespaceInfo {
        grpc.describe_namespace(describe_by_name("metadata"))
            .await
            .expect("describe namespace metadata")
            .into_inner()
            .namespace_info
            .expect("namespace info")
    }

    async fn update_namespace_info(
        grpc: &WorkflowServiceGrpc,
        update_info: Option<UpdateNamespaceInfo>,
    ) -> NamespaceInfo {
        grpc.update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
            namespace: "metadata".to_owned(),
            update_info,
            ..Default::default()
        }))
        .await
        .expect("update namespace metadata")
        .into_inner()
        .namespace_info
        .expect("updated namespace info")
    }

    #[tokio::test]
    async fn namespace_info_register_is_returned_by_name_id_and_list() {
        let grpc = describe_namespace_service(None, false).await;
        let data = BTreeMap::from([("k".to_owned(), "v".to_owned())]);
        register_namespace_info(&grpc, data.clone()).await;

        let by_name = describe_namespace_info(&grpc).await;
        assert_eq!(by_name.description, " namespace description \n");
        assert_eq!(by_name.owner_email, "owner (primary)");
        assert_eq!(by_name.data, data);
        assert!(!by_name.id.is_empty());

        let by_id = grpc
            .describe_namespace(describe_by_id(&by_name.id))
            .await
            .expect("describe by stable ID")
            .into_inner()
            .namespace_info
            .expect("namespace info by ID");
        assert_eq!(by_id, by_name);

        let listed = grpc
            .list_namespaces(Request::new(
                workflowservice::ListNamespacesRequest::default(),
            ))
            .await
            .expect("list namespaces")
            .into_inner()
            .namespaces
            .into_iter()
            .filter_map(|namespace| namespace.namespace_info)
            .find(|info| info.name == "metadata")
            .expect("registered namespace in list");
        assert_eq!(listed, by_name);
    }

    #[tokio::test]
    async fn namespace_info_update_merges_data_and_empty_updates_preserve_it() {
        let grpc = describe_namespace_service(None, false).await;
        register_namespace_info(
            &grpc,
            BTreeMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), "2".to_owned()),
            ]),
        )
        .await;
        let original = describe_namespace_info(&grpc).await;
        let updated = update_namespace_info(
            &grpc,
            Some(UpdateNamespaceInfo {
                data: BTreeMap::from([
                    ("b".to_owned(), "3".to_owned()),
                    ("c".to_owned(), "4".to_owned()),
                ]),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(
            updated.data,
            BTreeMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), "3".to_owned()),
                ("c".to_owned(), "4".to_owned()),
            ])
        );
        assert_eq!(updated.description, original.description);
        assert_eq!(updated.owner_email, original.owner_email);
        assert_eq!(describe_namespace_info(&grpc).await, updated);

        for update in [Some(UpdateNamespaceInfo::default()), None] {
            assert_eq!(update_namespace_info(&grpc, update).await, updated);
            assert_eq!(describe_namespace_info(&grpc).await, updated);
        }

        let empty_value = update_namespace_info(
            &grpc,
            Some(UpdateNamespaceInfo {
                data: BTreeMap::from([("b".to_owned(), String::new())]),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(
            empty_value.data,
            BTreeMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), String::new()),
                ("c".to_owned(), "4".to_owned()),
            ])
        );
        assert_eq!(describe_namespace_info(&grpc).await, empty_value);
    }

    #[tokio::test]
    async fn namespace_info_update_replaces_only_non_empty_strings() {
        let grpc = describe_namespace_service(None, false).await;
        let data = BTreeMap::from([("k".to_owned(), "v".to_owned())]);
        register_namespace_info(&grpc, data.clone()).await;
        let mut expected = describe_namespace_info(&grpc).await;
        for (description, owner_email) in [
            ("", ""),
            ("new description", ""),
            ("", "new-owner@example.com"),
            (" ", " "),
            ("", ""),
        ] {
            if !description.is_empty() {
                expected.description = description.to_owned();
            }
            if !owner_email.is_empty() {
                expected.owner_email = owner_email.to_owned();
            }
            let updated = update_namespace_info(
                &grpc,
                Some(UpdateNamespaceInfo {
                    description: description.to_owned(),
                    owner_email: owner_email.to_owned(),
                    ..Default::default()
                }),
            )
            .await;
            assert_eq!(updated, expected);
            assert_eq!(updated.data, data);
            assert_eq!(describe_namespace_info(&grpc).await, expected);
        }
    }

    /// The `NamespaceInvalidStateFailure` a refused call carries.
    fn namespace_invalid_state_detail(
        status: &Status,
    ) -> tokeira_proto::public::temporal::api::errordetails::v1::NamespaceInvalidStateFailure {
        let details = crate::grpc::errors::status_details(status);
        assert_eq!(details.len(), 1);
        assert_eq!(
            details[0].0,
            "type.googleapis.com/temporal.api.errordetails.v1.NamespaceInvalidStateFailure"
        );
        prost::Message::decode(details[0].1.as_slice())
            .expect("decode namespace-invalid-state detail")
    }

    fn state_update(state: tokeira_proto::enums::NamespaceState) -> Option<UpdateNamespaceInfo> {
        Some(UpdateNamespaceInfo {
            state: state as i32,
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn namespace_info_state_updates_preserve_metadata_and_validate_before_mutation() {
        let grpc = describe_namespace_service(None, false).await;
        register_namespace_info(&grpc, BTreeMap::from([("k".to_owned(), "v".to_owned())])).await;
        let mut expected = describe_namespace_info(&grpc).await;

        // Registered to Deprecated is stored and reported.
        expected.state = tokeira_proto::enums::NamespaceState::Deprecated as i32;
        let deprecated = update_namespace_info(
            &grpc,
            state_update(tokeira_proto::enums::NamespaceState::Deprecated),
        )
        .await;
        assert_eq!(deprecated, expected);
        assert_eq!(describe_namespace_info(&grpc).await, expected);

        // An unspecified or unchanged state is no change.
        for state in [
            tokeira_proto::enums::NamespaceState::Unspecified,
            tokeira_proto::enums::NamespaceState::Deprecated,
        ] {
            assert_eq!(
                update_namespace_info(&grpc, state_update(state)).await,
                expected
            );
        }

        // Deprecated back to Registered is refused before anything is stored.
        let error = grpc
            .update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
                namespace: "metadata".to_owned(),
                update_info: Some(UpdateNamespaceInfo {
                    state: tokeira_proto::enums::NamespaceState::Registered as i32,
                    description: "rejected description".to_owned(),
                    owner_email: "rejected owner".to_owned(),
                    data: BTreeMap::from([("k".to_owned(), "rejected value".to_owned())]),
                }),
                ..Default::default()
            }))
            .await
            .expect_err("a deprecated namespace cannot become registered");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Invalid namespace state update.");
        assert_eq!(describe_namespace_info(&grpc).await, expected);

        // Deprecated to Deleted is stored.
        expected.state = tokeira_proto::enums::NamespaceState::Deleted as i32;
        let deleted = update_namespace_info(
            &grpc,
            state_update(tokeira_proto::enums::NamespaceState::Deleted),
        )
        .await;
        assert_eq!(deleted, expected);
        assert_eq!(describe_namespace_info(&grpc).await, expected);

        // A deleted namespace takes no update at all: admission refuses it
        // (`common/rpc/interceptor/namespace_validator.go:42-57 @ v1.32.0`).
        for update_info in [
            state_update(tokeira_proto::enums::NamespaceState::Registered),
            state_update(tokeira_proto::enums::NamespaceState::Deleted),
            Some(UpdateNamespaceInfo {
                description: "rejected description".to_owned(),
                ..Default::default()
            }),
            None,
        ] {
            let error = grpc
                .update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
                    namespace: "metadata".to_owned(),
                    update_info,
                    ..Default::default()
                }))
                .await
                .expect_err("a deleted namespace takes no update");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(
                error.message(),
                "Namespace has invalid state: Deleted. Must be Registered or Deprecated."
            );
            let detail = namespace_invalid_state_detail(&error);
            assert_eq!(detail.namespace, "metadata");
            assert_eq!(
                detail.state,
                tokeira_proto::enums::NamespaceState::Deleted as i32
            );
            assert_eq!(
                detail.allowed_states,
                vec![
                    tokeira_proto::enums::NamespaceState::Registered as i32,
                    tokeira_proto::enums::NamespaceState::Deprecated as i32,
                ]
            );
        }
        assert_eq!(describe_namespace_info(&grpc).await, expected);
    }

    #[tokio::test]
    async fn deprecate_namespace_stores_the_state_and_a_repeat_changes_nothing() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let grpc = blocking_poll_grpc(namespaces.clone());
        register_namespace_info(&grpc, BTreeMap::from([("k".to_owned(), "v".to_owned())])).await;
        let mut expected = describe_namespace_info(&grpc).await;
        let deprecate = || {
            Request::new(workflowservice::DeprecateNamespaceRequest {
                namespace: "metadata".to_owned(),
                ..Default::default()
            })
        };

        assert_eq!(
            grpc.deprecate_namespace(deprecate())
                .await
                .expect("deprecate namespace")
                .into_inner(),
            workflowservice::DeprecateNamespaceResponse {}
        );
        expected.state = tokeira_proto::enums::NamespaceState::Deprecated as i32;
        assert_eq!(describe_namespace_info(&grpc).await, expected);
        let stored = namespaces
            .get("metadata")
            .await
            .expect("lookup")
            .expect("namespace record");
        assert_eq!(stored.deletion, None);

        grpc.deprecate_namespace(deprecate())
            .await
            .expect("a repeat is no change");
        assert_eq!(
            namespaces.get("metadata").await.expect("lookup"),
            Some(stored)
        );

        // A deprecated namespace starts nothing new and keeps serving the rest.
        let error = grpc
            .start_workflow_execution(Request::new(
                workflowservice::StartWorkflowExecutionRequest {
                    namespace: "metadata".to_owned(),
                    workflow_id: "workflow".to_owned(),
                    workflow_type: Some(tokeira_proto::common::WorkflowType {
                        name: "type".to_owned(),
                    }),
                    task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                        name: "queue".to_owned(),
                        ..Default::default()
                    }),
                    request_id: "request".to_owned(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("a deprecated namespace starts no workflow");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            "Namespace has invalid state: Deprecated. Must be Registered."
        );
        let malformed = grpc
            .start_workflow_execution(Request::new(
                workflowservice::StartWorkflowExecutionRequest {
                    namespace: "metadata".to_owned(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(malformed.code(), error.code());
        assert_eq!(malformed.message(), error.message());
        let detail = namespace_invalid_state_detail(&error);
        assert_eq!(detail.namespace, "metadata");
        assert_eq!(
            detail.state,
            tokeira_proto::enums::NamespaceState::Deprecated as i32
        );
        assert_eq!(
            detail.allowed_states,
            vec![tokeira_proto::enums::NamespaceState::Registered as i32]
        );
        update_namespace_info(
            &grpc,
            Some(UpdateNamespaceInfo {
                description: "still updatable".to_owned(),
                ..Default::default()
            }),
        )
        .await;

        // Deprecating a deleted namespace is refused like any other call.
        update_namespace_info(
            &grpc,
            state_update(tokeira_proto::enums::NamespaceState::Deleted),
        )
        .await;
        let error = grpc
            .deprecate_namespace(deprecate())
            .await
            .expect_err("a deleted namespace cannot be deprecated");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            "Namespace has invalid state: Deleted. Must be Registered or Deprecated."
        );

        let error = grpc
            .deprecate_namespace(Request::new(workflowservice::DeprecateNamespaceRequest {
                namespace: "missing".to_owned(),
                ..Default::default()
            }))
            .await
            .expect_err("a missing namespace cannot be deprecated");
        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn nul_namespace_is_absent_and_only_registration_checks_storage_text() {
        let grpc = describe_namespace_service(None, false).await;
        for (global, seconds, message) in [
            (true, 0, "Cannot register global namespace when not enabled"),
            (false, 0, "A valid retention period is not set on request."),
            (
                false,
                86_400,
                "Namespace must not contain the NUL character (U+0000).",
            ),
        ] {
            let error = grpc
                .register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
                    namespace: "ns\0".into(),
                    is_global_namespace: global,
                    workflow_execution_retention_period: Some(prost_types::Duration {
                        seconds,
                        nanos: 0,
                    }),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), message);
        }
        let status = grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "ns\0".into(),
                    execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "id".into(),
                        ..Default::default()
                    }),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound);
        assert_eq!(status.message(), "Namespace ns\0 is not found.");
        assert!(
            crate::grpc::errors::status_details(&status)[0]
                .0
                .ends_with("NamespaceNotFoundFailure")
        );
    }

    #[tokio::test]
    async fn duplicate_register_names_the_namespace_with_a_typed_detail() {
        let grpc = describe_namespace_service(None, false).await;
        for name in ["metadata", "my \"quoted\" (name)"] {
            let register = || {
                Request::new(workflowservice::RegisterNamespaceRequest {
                    namespace: name.to_owned(),
                    workflow_execution_retention_period: Some(prost_types::Duration {
                        seconds: 86_400,
                        nanos: 0,
                    }),
                    ..Default::default()
                })
            };
            grpc.register_namespace(register())
                .await
                .expect("register namespace");
            let error = grpc
                .register_namespace(register())
                .await
                .expect_err("the name is taken");
            assert_eq!(error.code(), tonic::Code::AlreadyExists);
            assert_eq!(
                error.message(),
                format!(
                    "Namespace {} already exists",
                    tokeira_runtime::go_quote::go_quote(name)
                )
            );
            let details = crate::grpc::errors::status_details(&error);
            assert_eq!(details.len(), 1);
            assert_eq!(
                details[0].0,
                "type.googleapis.com/temporal.api.errordetails.v1.NamespaceAlreadyExistsFailure"
            );
            assert!(details[0].1.is_empty());
        }
        let error = grpc
            .register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
                namespace: "metadata".to_owned(),
                workflow_execution_retention_period: Some(prost_types::Duration {
                    seconds: 86_400,
                    nanos: 0,
                }),
                ..Default::default()
            }))
            .await
            .expect_err("the name is taken");
        assert_eq!(error.message(), r#"Namespace "metadata" already exists"#);
    }

    #[derive(Debug, Default)]
    struct NamespaceReclaimGate {
        started: Notify,
        release: Notify,
    }

    #[async_trait]
    impl NamespaceDeletionApi for NamespaceReclaimGate {
        async fn reclaim_namespace_runs(
            &self,
            _namespace_id: NamespaceId,
            _stopping: &CancellationToken,
        ) -> Result<()> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn namespace_info_delete_rename_preserves_metadata() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let grpc = blocking_poll_grpc(namespaces.clone());
        let deletion = Arc::new(NamespaceReclaimGate::default());
        let operator = OperatorServiceGrpc::new(
            OperatorService::new(
                Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
                Arc::new(EdgeInterceptors::permissive(namespaces.clone())),
            )
            .with_namespace_deletion(namespaces.clone(), deletion.clone()),
        );
        register_namespace_info(&grpc, BTreeMap::from([("k".to_owned(), "v".to_owned())])).await;
        let mut expected = describe_namespace_info(&grpc).await;

        let deleted = operator
            .delete_namespace(Request::new(operatorservice::DeleteNamespaceRequest {
                namespace: "metadata".to_owned(),
                ..Default::default()
            }))
            .await
            .expect("delete namespace")
            .into_inner();
        deletion.started.notified().await;
        expected.name = deleted.deleted_namespace;
        expected.state = tokeira_proto::enums::NamespaceState::Deleted as i32;
        for request in [
            describe_by_id(&expected.id),
            describe_by_name(&expected.name),
        ] {
            let actual = grpc
                .describe_namespace(request)
                .await
                .expect("describe tombstone")
                .into_inner()
                .namespace_info
                .expect("tombstone info");
            assert_eq!(actual, expected);
        }
        assert!(
            namespaces
                .get("metadata")
                .await
                .expect("lookup original name")
                .is_none()
        );
        deletion.release.notify_one();
    }

    #[tokio::test]
    async fn describe_namespace_reads_only_the_selected_view() {
        let store = Arc::new(tokeira_storage::InMemoryStore::default());
        let writer = crate::RepositoryBackedNamespaceCache::new(store.clone());
        let reader = Arc::new(crate::RepositoryBackedNamespaceCache::new(store));
        reader.hydrate().await.unwrap();
        let grpc = describe_service_for_cache(reader.clone(), None);
        let namespace = ResolvedNamespace::active("remote");
        let id = namespace.namespace_id.0.to_string();
        writer.create(namespace).await.unwrap();
        for cached in [false, true] {
            if cached {
                reader.refresh_once().await.unwrap();
            }
            for weak in [false, true] {
                for mut request in [describe_by_name("remote"), describe_by_id(&id)] {
                    request.get_mut().weak_consistency = weak;
                    let result = grpc.describe_namespace(request).await;
                    if weak && !cached {
                        assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
                    } else {
                        let info = result.unwrap().into_inner().namespace_info.unwrap();
                        assert_eq!(
                            (info.name.as_str(), info.id.as_str()),
                            ("remote", id.as_str())
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn describe_namespace_checks_both_keys_after_authorization() {
        let grpc = describe_namespace_service(None, false).await;
        let scoped = describe_namespace_service(Some(scoped_describe_claims()), false).await;
        for weak in [false, true] {
            for mut denied in [
                describe_by_name("other"),
                describe_by_name(""),
                describe_by_id(DESCRIBE_NAMESPACE_ID),
                describe_by_id(UNKNOWN_NAMESPACE_ID),
            ] {
                denied.get_mut().weak_consistency = weak;
                if !denied.get_ref().namespace.is_empty() {
                    denied.get_mut().id = DESCRIBE_NAMESPACE_ID.into();
                }
                assert_eq!(
                    scoped.describe_namespace(denied).await.unwrap_err().code(),
                    tonic::Code::PermissionDenied
                );
            }
            let mut empty = describe_by_name("");
            empty.get_mut().weak_consistency = weak;
            let error = grpc.describe_namespace(empty).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), "Namespace not set on request.");
            let mut both = describe_by_name("default");
            both.get_mut().id = DESCRIBE_NAMESPACE_ID.into();
            both.get_mut().weak_consistency = weak;
            let error = grpc.describe_namespace(both).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                error.message(),
                if weak {
                    "GetNamespace operation failed. Both ID and Name specified in request."
                } else {
                    "GetNamespace operation failed.  Both ID and Name specified in request."
                }
            );
        }
    }

    #[tokio::test]
    async fn scoped_describe_namespace_by_name_returns_the_ordinary_response() {
        let scoped = describe_namespace_service(Some(scoped_describe_claims()), false).await;
        let ordinary = describe_namespace_service(None, false).await;

        let scoped_response = scoped
            .describe_namespace(describe_by_name("default"))
            .await
            .expect("the scope's own namespace by name is within scope")
            .into_inner();
        let ordinary_response = ordinary
            .describe_namespace(describe_by_name("default"))
            .await
            .expect("ordinary describe")
            .into_inner();

        assert_eq!(scoped_response, ordinary_response);
        let info = scoped_response
            .namespace_info
            .expect("namespace info is present");
        assert_eq!(info.name, "default");
        assert_eq!(info.id, DESCRIBE_NAMESPACE_ID);
        assert!(
            info.capabilities.is_some(),
            "SDK Workers act on the advertised capabilities, so they are not filtered"
        );
        assert!(scoped_response.config.is_some());
    }

    #[tokio::test]
    async fn scoped_describe_namespace_observes_its_own_deletion_tombstone() {
        let scoped = describe_namespace_service(Some(scoped_describe_claims()), true).await;
        let response = scoped
            .describe_namespace(describe_by_name("default"))
            .await
            .expect("a deletion tombstone stays observable by name")
            .into_inner();
        assert_eq!(
            response.namespace_info.map(|info| info.state),
            Some(tokeira_proto::enums::NamespaceState::Deleted as i32)
        );
    }

    #[tokio::test]
    async fn scoped_describe_namespace_denies_other_names_and_every_id_before_lookup() {
        let scoped = describe_namespace_service(Some(scoped_describe_claims()), false).await;

        // "other" is not registered at all: a denial rather than NOT_FOUND
        // proves the scope decision precedes the namespace lookup.
        let other = scoped
            .describe_namespace(describe_by_name("other"))
            .await
            .expect_err("another namespace is outside the scope");
        assert_eq!(other.code(), tonic::Code::PermissionDenied);

        // The scope's own ID and an unknown ID must be indistinguishable.
        let own = scoped
            .describe_namespace(describe_by_id(DESCRIBE_NAMESPACE_ID))
            .await
            .expect_err("a by-ID description is outside the scope");
        let unknown = scoped
            .describe_namespace(describe_by_id(UNKNOWN_NAMESPACE_ID))
            .await
            .expect_err("an unknown ID is denied identically");
        assert_eq!(own.code(), tonic::Code::PermissionDenied);
        assert_eq!(unknown.code(), tonic::Code::PermissionDenied);
        assert_eq!(own.message(), unknown.message());

        let listed = scoped
            .list_namespaces(Request::new(
                workflowservice::ListNamespacesRequest::default(),
            ))
            .await
            .expect_err("listing namespaces is outside the scope");
        assert_eq!(listed.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn ordinary_describe_namespace_by_id_requires_cluster_read_access() {
        let limited = describe_namespace_service(
            Some(Claims {
                namespaces: [("default".into(), Role::READER)].into(),
                ..Claims::default()
            }),
            false,
        )
        .await;
        limited
            .describe_namespace(describe_by_name("default"))
            .await
            .unwrap();
        for id in [DESCRIBE_NAMESPACE_ID, UNKNOWN_NAMESPACE_ID] {
            let status = limited
                .describe_namespace(describe_by_id(id))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
            assert_eq!(status.message(), "Request unauthorized.");
        }
        let ordinary = describe_namespace_service(
            Some(Claims {
                system: Role::READER,
                ..Claims::default()
            }),
            false,
        )
        .await;

        let found = ordinary
            .describe_namespace(describe_by_id(DESCRIBE_NAMESPACE_ID))
            .await
            .expect("ordinary by-ID describe")
            .into_inner();
        assert_eq!(
            found.namespace_info.map(|info| info.name),
            Some("default".to_owned())
        );

        let missing = ordinary
            .describe_namespace(describe_by_id(UNKNOWN_NAMESPACE_ID))
            .await
            .expect_err("an unknown ID is not found for an ordinary identity");
        assert_eq!(missing.code(), tonic::Code::NotFound);
    }

    async fn scoped_worker_test_service() -> (
        WorkflowServiceGrpc,
        tokeira_runtime::InMemoryBroker,
        Arc<tokeira_runtime::InMemoryHeartbeatStore>,
        ScopedWorkerSessionRegistry,
        WorkerScope,
    ) {
        scoped_worker_test_service_over(tokeira_runtime::NexusTaskBroker::default()).await
    }

    async fn scoped_worker_test_service_over(
        nexus_broker: tokeira_runtime::NexusTaskBroker,
    ) -> (
        WorkflowServiceGrpc,
        tokeira_runtime::InMemoryBroker,
        Arc<tokeira_runtime::InMemoryHeartbeatStore>,
        ScopedWorkerSessionRegistry,
        WorkerScope,
    ) {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache
            .insert(ResolvedNamespace::default())
            .await
            .expect("default namespace should seed");
        let scope = WorkerScope::try_new(
            "default".to_owned(),
            vec!["queue".to_owned()],
            "deployment-a".to_owned(),
            "build-a".to_owned(),
        )
        .expect("fixed scoped Worker fixture");
        let authenticator = Arc::new(PolicyAuthenticator::new(
            Arc::new(FixedClaimsMapper(Claims {
                subject: "scoped-worker".to_owned(),
                auth_type: "jwt".to_owned(),
                worker_scope: Some(scope.clone()),
                ..Claims::default()
            })),
            Arc::new(DefaultAuthorizer),
            false,
        ));
        let broker = tokeira_runtime::InMemoryBroker::default();
        let heartbeat_store = Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default());
        let sessions = ScopedWorkerSessionRegistry::default();
        let service =
            WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
                Arc::new(PollNoneRuntime),
                Arc::new(NoopResolver),
                Arc::new(EmptyVisibilityApi),
                Arc::new(tokeira_storage::InMemoryStore::default()),
                Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
                cache.clone(),
                Arc::new(EdgeInterceptors::configured(cache, authenticator, false)),
                PollerRegistry::default(),
                crate::PendingQueryStore::default(),
                tokeira_runtime::BufferedQueryRegistry::default(),
                broker.clone(),
                nexus_broker,
                LongPollGate::new(None),
                Arc::new(LocalOnlyRouter),
                HistoryWaitRegistry::default(),
                WorkerRegistry::default(),
                heartbeat_store.clone(),
                Arc::new(tokeira_runtime::ScheduleStore::default()),
                Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
                Arc::new(crate::batch_engine::BatchHost::default()),
            )
            .with_scoped_worker_sessions(sessions.clone());
        (
            WorkflowServiceGrpc::new(service),
            broker,
            heartbeat_store,
            sessions,
            scope,
        )
    }

    fn scoped_deployment_options() -> WorkerDeploymentOptions {
        WorkerDeploymentOptions {
            worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
            deployment_name: "deployment-a".to_owned(),
            build_id: "build-a".to_owned(),
            ..Default::default()
        }
    }

    fn worker_deployment_test_service() -> WorkflowServiceGrpc {
        let cache: Arc<dyn NamespaceCache> = Arc::new(StaticNamespaceCache);
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let service =
            WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
                Arc::new(PollNoneRuntime),
                Arc::new(NoopResolver),
                Arc::new(EmptyVisibilityApi),
                Arc::new(tokeira_storage::InMemoryStore::default()),
                operator_api,
                cache.clone(),
                Arc::new(EdgeInterceptors::permissive(cache)),
                PollerRegistry::default(),
                crate::PendingQueryStore::default(),
                tokeira_runtime::BufferedQueryRegistry::default(),
                tokeira_runtime::InMemoryBroker::default(),
                tokeira_runtime::NexusTaskBroker::default(),
                LongPollGate::new(None),
                Arc::new(LocalOnlyRouter),
                HistoryWaitRegistry::default(),
                WorkerRegistry::default(),
                Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
                Arc::new(tokeira_runtime::ScheduleStore::default()),
                Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
                Arc::new(crate::batch_engine::BatchHost::default()),
            );
        WorkflowServiceGrpc::new(service)
    }

    #[tokio::test]
    async fn standalone_namespace_errors_precede_activity_id_checks() {
        let grpc = standalone::visibility_service(Arc::new(EmptyVisibilityApi));
        for status in [
            grpc.describe_activity_execution(Request::new(Default::default()))
                .await
                .unwrap_err(),
            grpc.poll_activity_execution(Request::new(Default::default()))
                .await
                .unwrap_err(),
        ] {
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert_eq!(status.message(), "Namespace is empty.");
        }
    }

    fn task_queue_config_test_service(
        store: Arc<dyn tokeira_runtime::TaskQueueConfigStore>,
    ) -> WorkflowServiceGrpc {
        let cache: Arc<dyn NamespaceCache> = Arc::new(StaticNamespaceCache);
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let service =
            WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
                Arc::new(PollNoneRuntime),
                Arc::new(NoopResolver),
                Arc::new(EmptyVisibilityApi),
                Arc::new(tokeira_storage::InMemoryStore::default()),
                operator_api,
                cache.clone(),
                Arc::new(EdgeInterceptors::permissive(cache)),
                PollerRegistry::default(),
                crate::PendingQueryStore::default(),
                tokeira_runtime::BufferedQueryRegistry::default(),
                tokeira_runtime::InMemoryBroker::default(),
                tokeira_runtime::NexusTaskBroker::default(),
                LongPollGate::new(None),
                Arc::new(LocalOnlyRouter),
                HistoryWaitRegistry::default(),
                WorkerRegistry::default(),
                Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
                Arc::new(tokeira_runtime::ScheduleStore::default()),
                store,
                Arc::new(crate::batch_engine::BatchHost::default()),
            );
        WorkflowServiceGrpc::new(service)
    }

    #[derive(Debug, Default)]
    struct UnavailableTaskQueueConfigStore;

    #[async_trait]
    impl tokeira_runtime::TaskQueueConfigStore for UnavailableTaskQueueConfigStore {
        async fn get(
            &self,
            _key: &tokeira_runtime::TaskQueueConfigKey,
        ) -> Result<
            Option<tokeira_runtime::TaskQueueConfigEntry>,
            tokeira_runtime::TaskQueueConfigStoreError,
        > {
            Err(tokeira_runtime::TaskQueueConfigStoreError::Storage {
                message: "injected failure".to_owned(),
            })
        }

        async fn apply(
            &self,
            _key: tokeira_runtime::TaskQueueConfigKey,
            _patch: tokeira_runtime::TaskQueueConfigPatch,
            _max_overrides: usize,
        ) -> Result<tokeira_runtime::TaskQueueConfigEntry, tokeira_runtime::TaskQueueConfigStoreError>
        {
            Err(tokeira_runtime::TaskQueueConfigStoreError::Storage {
                message: "injected failure".to_owned(),
            })
        }

        async fn list(
            &self,
            _namespace_id: &NamespaceId,
        ) -> Result<
            Vec<tokeira_runtime::TaskQueueConfigEntry>,
            tokeira_runtime::TaskQueueConfigStoreError,
        > {
            Err(tokeira_runtime::TaskQueueConfigStoreError::Storage {
                message: "injected failure".to_owned(),
            })
        }

        fn changed(&self, _key: &tokeira_runtime::TaskQueueConfigKey) -> Arc<Notify> {
            Arc::new(Notify::new())
        }
    }

    fn task_queue_config_request(
        weights: BTreeMap<String, f32>,
    ) -> workflowservice::UpdateTaskQueueConfigRequest {
        workflowservice::UpdateTaskQueueConfigRequest {
            namespace: "default".to_owned(),
            identity: "operator".to_owned(),
            task_queue: "queue".to_owned(),
            task_queue_type: TaskQueueType::Activity as i32,
            set_fairness_weight_overrides: weights,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn update_task_queue_config_returns_only_committed_state_and_preserves_on_rejection() {
        let store = Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default());
        let grpc = task_queue_config_test_service(store.clone());
        let response =
            grpc.update_task_queue_config(Request::new(task_queue_config_request(BTreeMap::from(
                [("tenant".to_owned(), 2.0)],
            ))))
            .await
            .expect("valid update")
            .into_inner();
        assert_eq!(
            response
                .config
                .as_ref()
                .expect("committed config")
                .fairness_weight_overrides
                .get("tenant"),
            Some(&2.0)
        );

        let rejected =
            grpc.update_task_queue_config(Request::new(task_queue_config_request(BTreeMap::from(
                [("tenant".to_owned(), -1.0)],
            ))))
            .await
            .expect_err("invalid weight");
        assert_eq!(rejected.code(), tonic::Code::InvalidArgument);
        let stored = store
            .get(&tokeira_runtime::TaskQueueConfigKey {
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                task_queue: TaskQueueName("queue".to_owned()),
                kind: tokeira_runtime::TaskQueueConfigKind::Activity,
            })
            .await
            .expect("store read")
            .expect("committed record");
        assert_eq!(stored.fairness_weight_overrides.get("tenant"), Some(&2.0));
    }

    #[tokio::test]
    async fn update_task_queue_config_maps_storage_failure_to_unavailable() {
        let grpc = task_queue_config_test_service(Arc::new(UnavailableTaskQueueConfigStore));
        let error =
            grpc.update_task_queue_config(Request::new(task_queue_config_request(BTreeMap::from(
                [("tenant".to_owned(), 2.0)],
            ))))
            .await
            .expect_err("storage failure");
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("injected failure"));
    }

    /// api-conformance-task-queue Property 1 (Single-Partition Compatibility): with
    /// tokeira's single-partition model, `ListTaskQueuePartitions` returns exactly one
    /// root partition per task type, keyed by the bare task-queue name — no invented
    /// extra partitions.
    #[tokio::test]
    async fn list_task_queue_partitions_returns_one_root_partition_per_type() {
        let grpc = worker_deployment_test_service();
        let resp = grpc
            .list_task_queue_partitions(Request::new(
                workflowservice::ListTaskQueuePartitionsRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "queue".to_string(),
                            kind: tokeira_proto::enums::TaskQueueKind::Normal as i32,
                            ..Default::default()
                        },
                    ),
                },
            ))
            .await
            .expect("list partitions should succeed")
            .into_inner();

        assert_eq!(resp.activity_task_queue_partitions.len(), 1);
        assert_eq!(resp.workflow_task_queue_partitions.len(), 1);
        assert_eq!(resp.activity_task_queue_partitions[0].key, "queue");
        assert_eq!(resp.workflow_task_queue_partitions[0].key, "queue");
    }

    /// api-conformance-workflow-options Property 3 (Expected Error Mapping): a malformed
    /// run id is `INVALID_ARGUMENT` and a missing execution is `NOT_FOUND`. An empty
    /// `update_mask` is a no-op only after the target execution has resolved, so an empty
    /// store still returns `NOT_FOUND` (`updateworkflowoptions/api.go @ v1.32.0`).
    #[tokio::test]
    async fn update_workflow_execution_options_maps_expected_errors() {
        use tokeira_proto::public::temporal::api::{
            common::v1 as common, workflow::v1 as workflow,
        };
        let grpc = worker_deployment_test_service();
        fn request(run_id: &str) -> workflowservice::UpdateWorkflowExecutionOptionsRequest {
            workflowservice::UpdateWorkflowExecutionOptionsRequest {
                namespace: "default".to_string(),
                workflow_execution: Some(common::WorkflowExecution {
                    workflow_id: "wf".to_string(),
                    run_id: run_id.to_string(),
                }),
                workflow_execution_options: Some(workflow::WorkflowExecutionOptions::default()),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["versioning_override".to_string()],
                }),
                identity: String::new(),
            }
        }

        // Missing execution (empty store) → NOT_FOUND.
        let not_found = grpc
            .update_workflow_execution_options(Request::new(request("")))
            .await
            .unwrap_err();
        assert_eq!(not_found.code(), tonic::Code::NotFound);

        // Malformed run id → INVALID_ARGUMENT with history's text, before the
        // lookup (service/history/workflow/cache/cache.go:435-437 @ v1.32.0).
        // google/uuid validates a braced form but not other brackets.
        for run_id in ["not-a-uuid", "[0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9]"] {
            let bad_run = grpc
                .update_workflow_execution_options(Request::new(request(run_id)))
                .await
                .unwrap_err();
            assert_eq!(bad_run.code(), tonic::Code::InvalidArgument);
            assert_eq!(bad_run.message(), "RunId is not valid UUID.");
        }
        for run_id in [
            "URN:UUID:0A1B2C3D-4E5F-6071-8293-A4B5C6D7E8F9",
            "{0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9}",
        ] {
            let missing = grpc
                .update_workflow_execution_options(Request::new(request(run_id)))
                .await
                .unwrap_err();
            assert_eq!(missing.code(), tonic::Code::NotFound, "{run_id}");
        }

        // An absent mask, then absent options, are refused before the lookup
        // (service/frontend/workflow_handler.go:7082-7088 @ v1.32.0).
        let partial = |workflow_execution_options, update_mask| {
            workflowservice::UpdateWorkflowExecutionOptionsRequest {
                namespace: "default".to_string(),
                workflow_execution: Some(common::WorkflowExecution {
                    workflow_id: "wf".to_string(),
                    run_id: String::new(),
                }),
                workflow_execution_options,
                update_mask,
                identity: String::new(),
            }
        };
        for (request, text) in [
            (partial(None, None), "UpdateMask is required"),
            (
                partial(Some(workflow::WorkflowExecutionOptions::default()), None),
                "UpdateMask is required",
            ),
            (
                partial(None, Some(prost_types::FieldMask::default())),
                "WorkflowExecutionOptions is required",
            ),
        ] {
            let refused = grpc
                .update_workflow_execution_options(Request::new(request))
                .await
                .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert_eq!(refused.message(), text);
        }

        // A mask that is present and empty still resolves the execution before
        // returning the unchanged options.
        let empty_mask = grpc
            .update_workflow_execution_options(Request::new(partial(
                Some(workflow::WorkflowExecutionOptions::default()),
                Some(prost_types::FieldMask::default()),
            )))
            .await
            .unwrap_err();
        assert_eq!(empty_mask.code(), tonic::Code::NotFound);
    }

    #[test]
    fn nul_does_not_mask_activity_or_namespace_validation() {
        let (grpc, _) = versioning_test_service();
        let error = grpc.validate_activity_by_id("", None, "w\0").unwrap_err();
        assert_eq!(
            Status::from(error).message(),
            "ActivityId is not set on request."
        );
        grpc.validate_activity_by_id("a", Some("worker\0"), "w")
            .unwrap();
        assert_eq!(
            validate_sa_activity_id("a\0", 1).unwrap_err().message(),
            "activity ID exceeds length limit. Length=2 Limit=1"
        );
        assert_eq!(
            validate_sa_request_metadata(1, "r\0", "")
                .unwrap_err()
                .message(),
            "request ID exceeds length limit. Length=2 Limit=1"
        );
        assert_eq!(
            validate_sa_request_metadata(1, "", "i\0")
                .unwrap_err()
                .message(),
            "identity exceeds length limit. Length=2 Limit=1"
        );
        let name = format!(
            "{}\0",
            "x".repeat(crate::namespace_cache::MAX_NAMESPACE_NAME_LENGTH)
        );
        let status =
            Status::from(crate::interceptors::check_namespace_name_length(&name).unwrap_err());
        assert_eq!(status.message(), "Namespace length exceeds limit.");
    }

    #[test]
    fn standalone_activity_id_validation_matches_v131_messages() {
        // Mirrors `chasm/lib/activity/validator.go @ v1.32.0` and the conformance
        // `TestStandaloneActivityTestSuite/TestDelete/RequestValidations` expectations.
        let empty = validate_sa_activity_id("", 1000).unwrap_err();
        assert_eq!(empty.code(), tonic::Code::InvalidArgument);
        assert_eq!(empty.message(), "activity ID is required");

        let long = "x".repeat(1001);
        let too_long = validate_sa_activity_id(&long, 1000).unwrap_err();
        assert_eq!(too_long.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            too_long.message(),
            "activity ID exceeds length limit. Length=1001 Limit=1000"
        );
        assert!(validate_sa_activity_id("act-1", 1000).is_ok());

        // Run id: empty is allowed; a non-empty run id must be a valid UUID.
        assert!(validate_sa_run_id("").is_ok());
        assert!(validate_sa_run_id(&Uuid::new_v4().to_string()).is_ok());
        let bad_run = validate_sa_run_id("invalid-run-id").unwrap_err();
        assert_eq!(bad_run.code(), tonic::Code::InvalidArgument);
        assert_eq!(bad_run.message(), "invalid run id: must be a valid UUID");
        // google/uuid's parse takes any form its validation does, and ignores
        // the characters around a 38-character one. A workflow's history then
        // validates the ID as sent, so only it refuses that form.
        let canonical = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9";
        let upper_urn = format!("URN:UUID:{}", canonical.to_uppercase());
        let unbraced = format!("x{canonical}y");
        for run_id in [upper_urn.as_str(), unbraced.as_str()] {
            assert!(validate_sa_run_id(run_id).is_ok(), "{run_id}");
        }
        assert!(validate_workflow_activity_run_id("").is_ok());
        assert!(validate_workflow_activity_run_id(&upper_urn).is_ok());
        let unbraced = validate_workflow_activity_run_id(&unbraced).unwrap_err();
        assert_eq!(unbraced.code(), tonic::Code::InvalidArgument);
        assert_eq!(unbraced.message(), "RunId is not valid UUID.");

        // The enable gate: validation is skipped when disabled so a present-but-off
        // bridge still answers UNIMPLEMENTED (baseline) rather than InvalidArgument.
        assert!(validate_sa_ids(false, 1000, "", "invalid-run-id").is_ok());
        assert!(validate_sa_ids(true, 1000, "act-1", "").is_ok());
    }

    #[tokio::test]
    async fn get_search_attributes_exposes_system_visibility_keys() {
        let (grpc, _broker) = versioning_test_service();

        let response = grpc
            .get_search_attributes(Request::new(workflowservice::GetSearchAttributesRequest {}))
            .await
            .expect("get search attributes")
            .into_inner();

        assert_eq!(
            response.keys.get("ExecutionStatus").copied(),
            Some(IndexedValueType::Keyword as i32)
        );
        assert_eq!(
            response.keys.get("ParentWorkflowId").copied(),
            Some(IndexedValueType::Keyword as i32)
        );
        assert_eq!(
            response.keys.get("RootRunId").copied(),
            Some(IndexedValueType::Keyword as i32)
        );
        assert_eq!(
            response.keys.get("ExecutionDuration").copied(),
            Some(IndexedValueType::Int as i32)
        );
        assert_eq!(
            response.keys.get("TemporalExternalPayloadCount").copied(),
            Some(IndexedValueType::Int as i32)
        );
        assert_eq!(
            response
                .keys
                .get("TemporalUsedWorkerDeploymentVersions")
                .copied(),
            Some(IndexedValueType::KeywordList as i32)
        );
    }

    #[tokio::test]
    async fn trigger_workflow_rule_returns_unimplemented() {
        let (grpc, _broker) = versioning_test_service();

        let status = grpc
            .trigger_workflow_rule(Request::new(workflowservice::TriggerWorkflowRuleRequest {
                namespace: "default".into(),
                ..Default::default()
            }))
            .await
            .expect_err("service/frontend/workflow_handler.go:7542-7544 @ v1.32.0");
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(status.message(), "method TriggerWorkflowRule not supported");
    }

    fn nexus_test_service(
        runtime: Arc<dyn WorkflowRuntimeApi>,
    ) -> (WorkflowServiceGrpc, NexusTaskBroker) {
        nexus_test_service_with_waiters(
            runtime,
            crate::nexus_http::NexusHttpWaiterRegistry::default(),
        )
    }

    fn nexus_test_service_with_waiters(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        nexus_http_waiters: crate::nexus_http::NexusHttpWaiterRegistry,
    ) -> (WorkflowServiceGrpc, NexusTaskBroker) {
        nexus_test_service_with_router(runtime, nexus_http_waiters, Arc::new(LocalOnlyRouter))
    }

    fn nexus_test_service_with_router(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        nexus_http_waiters: crate::nexus_http::NexusHttpWaiterRegistry,
        router: Arc<dyn crate::routing::EdgeRouter>,
    ) -> (WorkflowServiceGrpc, NexusTaskBroker) {
        nexus_test_service_with_gate(runtime, nexus_http_waiters, router, LongPollGate::new(None))
    }

    fn nexus_test_service_with_gate(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        nexus_http_waiters: crate::nexus_http::NexusHttpWaiterRegistry,
        router: Arc<dyn crate::routing::EdgeRouter>,
        long_polls: LongPollGate,
    ) -> (WorkflowServiceGrpc, NexusTaskBroker) {
        let cache = Arc::new(StaticNamespaceCache);
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
        let broker = tokeira_runtime::InMemoryBroker::default();
        let nexus_broker = NexusTaskBroker::default();
        let service =
            WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
                runtime,
                Arc::new(NoopResolver),
                Arc::new(EmptyVisibilityApi),
                Arc::new(tokeira_storage::InMemoryStore::default()),
                operator_api,
                cache.clone(),
                Arc::new(EdgeInterceptors::permissive(cache)),
                PollerRegistry::default(),
                crate::PendingQueryStore::default(),
                tokeira_runtime::BufferedQueryRegistry::default(),
                broker,
                nexus_broker.clone(),
                long_polls,
                router,
                HistoryWaitRegistry::default(),
                WorkerRegistry::default(),
                Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
                Arc::new(tokeira_runtime::ScheduleStore::default()),
                Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
                Arc::new(crate::batch_engine::BatchHost::default()),
            )
            .with_nexus_http_waiters(nexus_http_waiters);
        (WorkflowServiceGrpc::new(service), nexus_broker)
    }

    /// An admitted call to a deprecated Worker Versioning API gets the fixed
    /// "disabled on this namespace" messages, emitted before any request-field
    /// validation — the requests below name a registered namespace but omit
    /// the required task queue on purpose; upstream's gate check precedes
    /// field validation inside the handler (service/frontend/workflow_handler.go:5522-5685,
    /// service/frontend/errors.go:112-113 @ v1.32.0). The trailer carries exactly one
    /// `PermissionDeniedFailure{reason:""}` detail inside a `google.rpc.Status`
    /// wrapper, matching `serviceerror.NewPermissionDenied(message, "")`, and
    /// `GetWorkerTaskReachability` surfaces the v0.2 message (the upstream
    /// v0.1-gate/v0.2-message quirk).
    #[tokio::test]
    async fn worker_versioning_v1_v2_rpcs_are_rejected_like_stock_default_config() {
        const V1_MESSAGE: &str =
            "Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.";
        const V2_MESSAGE: &str =
            "Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace.";

        // Local mirrors of `google.rpc.Status` / `google.protobuf.Any` to
        // decode the `grpc-status-details-bin` trailer bytes.
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct RpcStatusMirror {
            #[prost(int32, tag = "1")]
            code: i32,
            #[prost(string, tag = "2")]
            message: String,
            #[prost(message, repeated, tag = "3")]
            details: Vec<ProtoAnyMirror>,
        }
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct ProtoAnyMirror {
            #[prost(string, tag = "1")]
            type_url: String,
            #[prost(bytes = "vec", tag = "2")]
            value: Vec<u8>,
        }

        fn assert_versioning_disabled(status: &Status, expected_message: &str) {
            use prost::Message as _;
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
            assert_eq!(status.message(), expected_message);
            let trailer = RpcStatusMirror::decode(status.details())
                .expect("grpc-status-details-bin must decode as google.rpc.Status");
            assert_eq!(trailer.code, tonic::Code::PermissionDenied as i32);
            assert_eq!(trailer.message, expected_message);
            assert_eq!(trailer.details.len(), 1, "exactly one status detail");
            assert_eq!(
                trailer.details[0].type_url,
                "type.googleapis.com/temporal.api.errordetails.v1.PermissionDeniedFailure"
            );
            assert!(
                trailer.details[0].value.is_empty(),
                "PermissionDeniedFailure.reason must be empty, as stock encodes it"
            );
        }

        let (grpc, _broker) = versioning_test_service();

        // Cloud Run has its own capability bit and defaults to false when
        // omitted. Neither deprecated API is enabled by default.
        // service/frontend/workflow_handler.go:3486-3499,5529-5531,5571-5573,
        // 5604-5606,5644-5646,5683-5685 and common/dynamicconfig/constants.go:1159-1173 @ v1.32.0
        let capabilities = grpc
            .get_system_info(Request::new(Default::default()))
            .await
            .unwrap()
            .into_inner()
            .capabilities
            .unwrap();
        assert!(!capabilities.server_scaled_provider_cloud_run);

        let update_v1 = grpc
            .update_worker_build_id_compatibility(Request::new(
                workflowservice::UpdateWorkerBuildIdCompatibilityRequest {
                    namespace: "default".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("v1 update is gated off");
        assert_versioning_disabled(&update_v1, V1_MESSAGE);

        let get_v1 = grpc
            .get_worker_build_id_compatibility(Request::new(
                workflowservice::GetWorkerBuildIdCompatibilityRequest {
                    namespace: "default".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("v1 get is gated off");
        assert_versioning_disabled(&get_v1, V1_MESSAGE);

        let update_v2 = grpc
            .update_worker_versioning_rules(Request::new(
                workflowservice::UpdateWorkerVersioningRulesRequest {
                    namespace: "default".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("v2 update is gated off");
        assert_versioning_disabled(&update_v2, V2_MESSAGE);

        let get_v2 = grpc
            .get_worker_versioning_rules(Request::new(
                workflowservice::GetWorkerVersioningRulesRequest {
                    namespace: "default".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("v2 get is gated off");
        assert_versioning_disabled(&get_v2, V2_MESSAGE);

        let reachability = grpc
            .get_worker_task_reachability(Request::new(
                workflowservice::GetWorkerTaskReachabilityRequest {
                    namespace: "default".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("reachability is gated off");
        assert_versioning_disabled(&reachability, V2_MESSAGE);
    }

    #[tokio::test]
    async fn deployment_handlers_return_unimplemented_messages() {
        let (grpc, _broker) = versioning_test_service();

        let describe = grpc
            .describe_deployment(Request::new(workflowservice::DescribeDeploymentRequest {
                namespace: "default".into(),
                ..Default::default()
            }))
            .await
            .expect_err("deployment describe should be unsupported");
        assert_eq!(describe.code(), tonic::Code::Unimplemented);
        assert_eq!(describe.message(), DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED);

        let list = grpc
            .list_deployments(Request::new(workflowservice::ListDeploymentsRequest {
                namespace: "default".into(),
                ..Default::default()
            }))
            .await
            .expect_err("deployment list should be unsupported");
        assert_eq!(list.code(), tonic::Code::Unimplemented);
        assert_eq!(list.message(), DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED);

        let reachability = grpc
            .get_deployment_reachability(Request::new(
                workflowservice::GetDeploymentReachabilityRequest {
                    namespace: "default".into(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("deployment reachability should be unsupported");
        assert_eq!(reachability.code(), tonic::Code::Unimplemented);
        assert_eq!(reachability.message(), DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED);

        let current = grpc
            .get_current_deployment(Request::new(workflowservice::GetCurrentDeploymentRequest {
                namespace: "default".into(),
                ..Default::default()
            }))
            .await
            .expect_err("current deployment should be unsupported");
        assert_eq!(current.code(), tonic::Code::Unimplemented);
        assert_eq!(current.message(), DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED);

        let set = grpc
            .set_current_deployment(Request::new(workflowservice::SetCurrentDeploymentRequest {
                namespace: "default".into(),
                ..Default::default()
            }))
            .await
            .expect_err("set current deployment should be unsupported");
        assert_eq!(set.code(), tonic::Code::Unimplemented);
        assert_eq!(set.message(), DEPRECATED_DEPLOYMENTS_UNIMPLEMENTED);
    }

    #[tokio::test]
    async fn worker_deployment_handlers_validate_input_before_registry_access() {
        let grpc = worker_deployment_test_service();

        let create = grpc
            .create_worker_deployment(Request::new(
                workflowservice::CreateWorkerDeploymentRequest {
                    namespace: "default".to_string(),
                    deployment_name: String::new(),
                    identity: "operator".to_string(),
                    request_id: "request-1".to_string(),
                },
            ))
            .await
            .expect_err("empty deployment name should be invalid");
        assert_eq!(create.code(), tonic::Code::InvalidArgument);

        let create_version = grpc
            .create_worker_deployment_version(Request::new(
                workflowservice::CreateWorkerDeploymentVersionRequest {
                    namespace: "default".to_string(),
                    deployment_version: None,
                    compute_config: None,
                    identity: "operator".to_string(),
                    request_id: "request-1".to_string(),
                },
            ))
            .await
            .expect_err("missing deployment version should be invalid");
        assert_eq!(create_version.code(), tonic::Code::InvalidArgument);

        let ramping = grpc
            .set_worker_deployment_ramping_version(Request::new(
                workflowservice::SetWorkerDeploymentRampingVersionRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    build_id: "build-a".to_string(),
                    percentage: 101.0,
                    identity: "operator".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("out-of-range percentage should be invalid");
        assert_eq!(ramping.code(), tonic::Code::InvalidArgument);

        let manager = grpc
            .set_worker_deployment_manager(Request::new(
                workflowservice::SetWorkerDeploymentManagerRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    identity: "operator".to_string(),
                    new_manager_identity: None,
                    conflict_token: Vec::new(),
                },
            ))
            .await
            .expect_err("unset manager identity oneof should be invalid");
        assert_eq!(manager.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn worker_deployment_handlers_are_no_longer_deferred() {
        let grpc = worker_deployment_test_service();
        let version = || WorkerDeploymentVersion {
            deployment_name: "deployment-a".to_string(),
            build_id: "build-a".to_string(),
        };

        assert_worker_deployment_registry_missing(
            grpc.describe_worker_deployment_version(Request::new(
                workflowservice::DescribeWorkerDeploymentVersionRequest {
                    namespace: "default".to_string(),
                    deployment_version: Some(version()),
                    report_task_queue_stats: false,
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.set_worker_deployment_current_version(Request::new(
                workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    build_id: "build-a".to_string(),
                    identity: "operator".to_string(),
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.describe_worker_deployment(Request::new(
                workflowservice::DescribeWorkerDeploymentRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.delete_worker_deployment(Request::new(
                workflowservice::DeleteWorkerDeploymentRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    identity: "operator".to_string(),
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.delete_worker_deployment_version(Request::new(
                workflowservice::DeleteWorkerDeploymentVersionRequest {
                    namespace: "default".to_string(),
                    deployment_version: Some(version()),
                    identity: "operator".to_string(),
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.set_worker_deployment_ramping_version(Request::new(
                workflowservice::SetWorkerDeploymentRampingVersionRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    build_id: "build-a".to_string(),
                    percentage: 10.0,
                    identity: "operator".to_string(),
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.list_worker_deployments(Request::new(
                workflowservice::ListWorkerDeploymentsRequest {
                    namespace: "default".to_string(),
                    page_size: 10,
                    next_page_token: Vec::new(),
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.create_worker_deployment(Request::new(
                workflowservice::CreateWorkerDeploymentRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    identity: "operator".to_string(),
                    request_id: "request-1".to_string(),
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.create_worker_deployment_version(Request::new(
                workflowservice::CreateWorkerDeploymentVersionRequest {
                    namespace: "default".to_string(),
                    deployment_version: Some(version()),
                    compute_config: None,
                    identity: "operator".to_string(),
                    request_id: "request-1".to_string(),
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.update_worker_deployment_version_compute_config(Request::new(
                workflowservice::UpdateWorkerDeploymentVersionComputeConfigRequest {
                    namespace: "default".to_string(),
                    deployment_version: Some(version()),
                    identity: "operator".to_string(),
                    request_id: "request-1".to_string(),
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.validate_worker_deployment_version_compute_config(Request::new(
                workflowservice::ValidateWorkerDeploymentVersionComputeConfigRequest {
                    namespace: "default".to_string(),
                    deployment_version: Some(version()),
                    identity: "operator".to_string(),
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.update_worker_deployment_version_metadata(Request::new(
                workflowservice::UpdateWorkerDeploymentVersionMetadataRequest {
                    namespace: "default".to_string(),
                    deployment_version: Some(version()),
                    identity: "operator".to_string(),
                    ..Default::default()
                },
            ))
            .await,
        );
        assert_worker_deployment_registry_missing(
            grpc.set_worker_deployment_manager(Request::new(
                workflowservice::SetWorkerDeploymentManagerRequest {
                    namespace: "default".to_string(),
                    deployment_name: "deployment-a".to_string(),
                    identity: "operator".to_string(),
                    new_manager_identity: Some(
                        workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::ManagerIdentity(
                            "manager-a".to_string(),
                        ),
                    ),
                    conflict_token: Vec::new(),
                },
            ))
            .await,
        );
    }

    fn assert_worker_deployment_registry_missing<T>(result: Result<Response<T>, Status>) {
        let status = match result {
            Ok(_) => panic!("service should stop at missing registry"),
            Err(status) => status,
        };
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(status.message().contains("worker deployment registry"));
    }

    #[tokio::test]
    async fn shutdown_worker_is_idempotent_and_blocks_workflow_delivery() {
        let (grpc, broker) = worker_heartbeat_test_service().await;
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let queue = QueueKey {
            namespace_id,
            task_queue: TaskQueueName("sticky-queue".to_string()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };

        for _ in 0..2 {
            grpc.shutdown_worker(Request::new(workflowservice::ShutdownWorkerRequest {
                namespace: "default".to_string(),
                sticky_task_queue: "sticky-queue".to_string(),
                identity: "worker-a".to_string(),
                reason: "test".to_string(),
                worker_heartbeat: None,
                worker_instance_key: String::new(),
                task_queue: "sticky-queue".to_string(),
                task_queue_types: Vec::new(),
            }))
            .await
            .expect("shutdown should be idempotent");
        }

        broker
            .publish_workflow_task_at_home(
                DispatchableWorkflowTask {
                    run_key: RunKey::new(),
                    queue: queue.clone(),
                    logical_seq: LogicalTaskSeq(1),
                    sticky_preferred: None,
                    normal_queue: None,
                    sticky_deadline: None,
                    priority: None,
                    order: None,
                },
                TaskSource::Default,
                None,
                None,
            )
            .await;

        let denied = broker
            .poll_workflow_task(
                &queue,
                &WorkerIdentity("worker-a".to_string()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();
        let allowed = broker
            .poll_workflow_task(
                &queue,
                &WorkerIdentity("worker-b".to_string()),
                std::time::Duration::from_millis(5),
            )
            .await
            .unwrap();

        assert!(denied.is_none());
        assert!(allowed.is_some());
    }

    // A runtime that matches tasks itself hears of the stopping worker's sticky
    // queue, and of nothing when the worker names none
    // (service/frontend/workflow_handler.go:3051-3061 @ v1.32.0).
    #[tokio::test]
    async fn shutdown_worker_unloads_the_sticky_queue_in_the_runtime() {
        let runtime = Arc::new(BlockingPollRuntime::default());
        let (grpc, _broker) = worker_service_with_parts(
            None,
            Arc::new(LocalOnlyRouter),
            runtime.clone(),
            PollerRegistry::default(),
        )
        .await;
        for sticky_task_queue in ["", "sticky-queue"] {
            grpc.shutdown_worker(Request::new(workflowservice::ShutdownWorkerRequest {
                namespace: "default".to_owned(),
                sticky_task_queue: sticky_task_queue.to_owned(),
                identity: "worker-a".to_owned(),
                task_queue: "queue".to_owned(),
                ..Default::default()
            }))
            .await
            .expect("a stopping worker is answered");
        }
        assert_eq!(
            *runtime.unloaded.lock().unwrap(),
            [(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                TaskQueueName("sticky-queue".to_owned())
            )]
        );
    }

    #[tokio::test]
    async fn record_worker_heartbeat_stores_lossless_heartbeat() {
        let (grpc, _broker) = worker_heartbeat_test_service().await;
        let store = grpc.inner.heartbeat_store();

        let mut heartbeat = test_worker_heartbeat("worker-a");
        heartbeat.task_queue.push('\0');
        grpc.record_worker_heartbeat(Request::new(
            workflowservice::RecordWorkerHeartbeatRequest {
                namespace: "default".to_string(),
                identity: "client".to_string(),
                worker_heartbeat: vec![heartbeat.clone()],
                resource_id: String::new(),
            },
        ))
        .await
        .expect("heartbeat should be accepted");

        let stored = store
            .get_worker(
                &tokeira_types::DEFAULT_NAMESPACE_ID,
                &WorkerInstanceKey("worker-a".to_string()),
            )
            .expect("store read should succeed")
            .expect("heartbeat should be stored");
        assert_eq!(stored.build_id.as_deref(), Some("build-a"));
        assert_eq!(stored.deployment_name.as_deref(), Some("deployment-a"));
        assert_eq!(stored.sdk_name, None);
        assert_eq!(stored.sdk_version.as_deref(), Some("rust-0.4"));
        assert_eq!(
            worker_heartbeat::worker_heartbeat_to_proto(&stored)
                .expect("encoded heartbeat should decode"),
            heartbeat
        );
    }

    #[tokio::test]
    async fn worker_inventory_round_trips_complete_heartbeats() {
        // Feature: worker-heartbeat-observability, Property 8: lossless
        // observation-backed worker inventory.
        let (grpc, _broker) = worker_heartbeat_test_service().await;
        let mut heartbeat = test_worker_heartbeat("worker-a");
        heartbeat.total_sticky_cache_hit = 41;
        heartbeat.total_sticky_cache_miss = 7;
        heartbeat.current_sticky_cache_size = 3;
        heartbeat.host_info = Some(worker_v1::WorkerHostInfo {
            host_name: "host-a".to_owned(),
            worker_grouping_key: "group-a".to_owned(),
            process_id: "123".to_owned(),
            current_host_cpu_usage: 0.25,
            current_host_mem_usage: 0.5,
        });
        heartbeat.plugins = vec![worker_v1::PluginInfo {
            name: "plugin-a".to_owned(),
            version: "1.2.3".to_owned(),
        }];

        grpc.record_worker_heartbeat(Request::new(
            workflowservice::RecordWorkerHeartbeatRequest {
                namespace: "default".to_owned(),
                identity: "client".to_owned(),
                worker_heartbeat: vec![heartbeat.clone()],
                resource_id: String::new(),
            },
        ))
        .await
        .expect("heartbeat should be admitted");

        let described = grpc
            .describe_worker(Request::new(workflowservice::DescribeWorkerRequest {
                namespace: "default".to_owned(),
                worker_instance_key: "worker-a".to_owned(),
            }))
            .await
            .expect("existing worker should be described")
            .into_inner();
        assert_eq!(
            described.worker_info.and_then(|info| info.worker_heartbeat),
            Some(heartbeat.clone())
        );

        let listed = grpc
            .list_workers(Request::new(workflowservice::ListWorkersRequest {
                include_system_workers: false,
                namespace: "default".to_owned(),
                query: "WorkerInstanceKey='worker-a'".to_owned(),
                page_size: 1,
                next_page_token: Vec::new(),
            }))
            .await
            .expect("worker query should succeed")
            .into_inner();
        assert_eq!(listed.workers_info.len(), 1);
        assert_eq!(
            listed.workers_info[0].worker_heartbeat,
            Some(heartbeat.clone())
        );
        assert_eq!(listed.workers.len(), 1);
        assert_eq!(listed.workers[0].worker_instance_key, "worker-a");
        assert_eq!(listed.workers[0].host_name, "host-a");
        assert_eq!(listed.workers[0].plugins, heartbeat.plugins);
        assert!(listed.next_page_token.is_empty());

        let missing = grpc
            .describe_worker(Request::new(workflowservice::DescribeWorkerRequest {
                namespace: "default".to_owned(),
                worker_instance_key: "missing".to_owned(),
            }))
            .await
            .expect_err("missing worker should return NotFound");
        assert_eq!(missing.code(), tonic::Code::NotFound);

        let unknown_namespace = grpc
            .describe_worker(Request::new(workflowservice::DescribeWorkerRequest {
                namespace: "unknown".to_owned(),
                worker_instance_key: "worker-a".to_owned(),
            }))
            .await
            .expect_err("unknown namespace should return NamespaceNotFound");
        assert_eq!(unknown_namespace.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn shutdown_worker_removes_final_shutdown_heartbeat() {
        let (grpc, _broker) = worker_heartbeat_test_service().await;
        let store = grpc.inner.heartbeat_store();

        grpc.record_worker_heartbeat(Request::new(
            workflowservice::RecordWorkerHeartbeatRequest {
                namespace: "default".to_string(),
                identity: "client".to_string(),
                worker_heartbeat: vec![test_worker_heartbeat("worker-a")],
                resource_id: String::new(),
            },
        ))
        .await
        .expect("running heartbeat should be accepted");

        let mut final_heartbeat = test_worker_heartbeat("worker-a");
        final_heartbeat.status = 3;

        grpc.shutdown_worker(Request::new(workflowservice::ShutdownWorkerRequest {
            namespace: "default".to_string(),
            sticky_task_queue: "sticky".to_string(),
            identity: "worker-a".to_string(),
            reason: "test".to_string(),
            worker_heartbeat: Some(final_heartbeat),
            worker_instance_key: "worker-a".to_string(),
            task_queue: "queue".to_string(),
            task_queue_types: Vec::new(),
        }))
        .await
        .expect("shutdown should succeed");

        let stored = store
            .get_worker(
                &tokeira_types::DEFAULT_NAMESPACE_ID,
                &WorkerInstanceKey("worker-a".to_string()),
            )
            .expect("store read should succeed");
        assert!(stored.is_none(), "shutdown is removal, not a tombstone");
    }

    #[test]
    fn shutdown_worker_task_types_match_v1_31_defaults_and_explicit_nexus() {
        assert_eq!(
            shutdown_worker_task_classes(&[]),
            vec![WorkerTaskClass::Workflow, WorkerTaskClass::Activity]
        );
        assert_eq!(
            shutdown_worker_task_classes(&[
                TaskQueueType::Nexus as i32,
                TaskQueueType::Workflow as i32,
            ]),
            vec![WorkerTaskClass::Nexus, WorkerTaskClass::Workflow]
        );
        assert!(shutdown_worker_task_classes(&[TaskQueueType::Unspecified as i32]).is_empty());
    }

    #[tokio::test]
    async fn scoped_shutdown_rejects_mismatched_heartbeat_before_lifecycle_effects() {
        let (grpc, broker, heartbeat_store, _sessions, _scope) = scoped_worker_test_service().await;
        grpc.poll_workflow_task_queue(with_grpc_timeout(
            workflowservice::PollWorkflowTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: Some(
                    tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                        name: "sticky-a".to_owned(),
                        kind: tokeira_proto::enums::TaskQueueKind::Sticky as i32,
                        normal_name: "queue".to_owned(),
                        ..Default::default()
                    },
                ),
                identity: "worker-a".to_owned(),
                worker_instance_key: "instance-a".to_owned(),
                deployment_options: Some(scoped_deployment_options()),
                ..Default::default()
            },
            "70S",
        ))
        .await
        .expect("authorized sticky poll establishes the scoped session");

        let mut mismatched = test_worker_heartbeat("instance-a");
        mismatched
            .deployment_version
            .as_mut()
            .expect("fixture version")
            .build_id = "other-build".to_owned();
        let denied = grpc
            .shutdown_worker(Request::new(workflowservice::ShutdownWorkerRequest {
                namespace: "default".to_owned(),
                sticky_task_queue: "sticky-a".to_owned(),
                identity: "worker-a".to_owned(),
                worker_heartbeat: Some(mismatched),
                worker_instance_key: "instance-a".to_owned(),
                task_queue: "queue".to_owned(),
                ..Default::default()
            }))
            .await
            .expect_err("mismatched shutdown heartbeat must deny");
        assert_eq!(denied.code(), tonic::Code::PermissionDenied);
        assert!(
            heartbeat_store
                .get_worker(
                    &tokeira_types::DEFAULT_NAMESPACE_ID,
                    &WorkerInstanceKey("instance-a".to_owned()),
                )
                .expect("heartbeat lookup")
                .is_none(),
            "denial must not insert the shutdown heartbeat"
        );

        let queue = QueueKey {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            task_queue: TaskQueueName("sticky-a".to_owned()),
            task_kind: TaskKind::Workflow,
            deployment: Some(tokeira_types::DeploymentId("deployment-a".to_owned())),
            build_id: Some(tokeira_types::BuildId("build-a".to_owned())),
        };
        broker
            .publish_workflow_task_at_home(
                DispatchableWorkflowTask {
                    run_key: RunKey::new(),
                    queue: queue.clone(),
                    logical_seq: LogicalTaskSeq(1),
                    sticky_preferred: None,
                    normal_queue: Some(QueueKey {
                        task_queue: TaskQueueName("queue".to_owned()),
                        ..queue.clone()
                    }),
                    sticky_deadline: None,
                    priority: None,
                    order: None,
                },
                TaskSource::Default,
                None,
                None,
            )
            .await;
        assert!(
            broker
                .poll_workflow_task(
                    &queue,
                    &WorkerIdentity("worker-a".to_owned()),
                    std::time::Duration::ZERO,
                )
                .await
                .expect("broker poll")
                .is_some(),
            "denial must not install the sticky-worker block"
        );
    }

    #[tokio::test]
    async fn scoped_nexus_heartbeat_mismatch_precedes_session_and_store_mutation() {
        let (grpc, _broker, heartbeat_store, sessions, scope) = scoped_worker_test_service().await;
        let mut mismatched = test_worker_heartbeat("instance-nexus");
        mismatched.task_queue = "other-queue".to_owned();

        let denied = grpc
            .poll_nexus_task_queue(with_grpc_timeout(
                workflowservice::PollNexusTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "queue".to_owned(),
                            ..Default::default()
                        },
                    ),
                    identity: "worker-nexus".to_owned(),
                    worker_instance_key: "instance-nexus".to_owned(),
                    deployment_options: Some(scoped_deployment_options()),
                    worker_heartbeat: vec![mismatched],
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .expect_err("mismatched piggyback heartbeat must deny");
        assert_eq!(denied.code(), tonic::Code::PermissionDenied);
        assert!(
            heartbeat_store
                .get_worker(
                    &tokeira_types::DEFAULT_NAMESPACE_ID,
                    &WorkerInstanceKey("instance-nexus".to_owned()),
                )
                .expect("heartbeat lookup")
                .is_none()
        );
        assert_eq!(
            sessions.authorize_shutdown(
                &ScopedWorkerSessionKey {
                    namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                    subject: "scoped-worker".to_owned(),
                    worker_instance_key: WorkerInstanceKey("instance-nexus".to_owned()),
                },
                &scope,
                &WorkerIdentity("worker-nexus".to_owned()),
                &TaskQueueName("queue".to_owned()),
                None,
                None,
                OffsetDateTime::now_utc(),
            ),
            Err(ScopedWorkerSessionError::MissingSession),
            "denied piggyback heartbeat must not establish a poll session"
        );
    }

    #[tokio::test]
    async fn scoped_explicit_namespace_rejects_malformed_task_token() {
        let (grpc, _broker, _heartbeat_store, _sessions, _scope) =
            scoped_worker_test_service().await;
        let malformed = grpc
            .respond_activity_task_completed(Request::new(
                workflowservice::RespondActivityTaskCompletedRequest {
                    namespace: "default".to_owned(),
                    task_token: b"not-a-task-token".to_vec(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("malformed token must fail before scoped provenance lookup");
        assert_eq!(malformed.code(), tonic::Code::InvalidArgument);
        assert_eq!(malformed.message(), "Error deserializing task token.");
    }

    #[tokio::test]
    async fn poll_none_returns_default_proto_response() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            operator_api,
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let grpc = WorkflowServiceGrpc::new(service);

        let response = grpc
            .poll_workflow_task_queue(with_grpc_timeout(
                workflowservice::PollWorkflowTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "queue".to_string(),
                            ..Default::default()
                        },
                    ),
                    identity: "worker".to_string(),
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .expect("poll should succeed")
            .into_inner();

        assert_eq!(
            response,
            workflowservice::PollWorkflowTaskQueueResponse::default()
        );
    }

    #[tokio::test]
    async fn activity_poll_none_returns_default_response() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            operator_api,
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let grpc = WorkflowServiceGrpc::new(service);

        let response = grpc
            .poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "queue".to_string(),
                            ..Default::default()
                        },
                    ),
                    identity: "worker".to_string(),
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .expect("poll should succeed")
            .into_inner();

        assert_eq!(
            response,
            workflowservice::PollActivityTaskQueueResponse::default()
        );
    }

    #[tokio::test]
    async fn activity_poll_shares_long_poll_gate() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));

        let gate = LongPollGate::new(std::num::NonZeroU32::new(1));
        // A workflow poll holds the only place under the cap.
        let permit = gate.try_acquire().unwrap();

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            operator_api,
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            gate,
            Arc::new(LocalOnlyRouter),
        );

        // The activity poll counts against the same cap, so it is refused at once.
        let headers = http::HeaderMap::new();
        let req = crate::translate::PollActivityTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: "queue".to_string(),
            task_queue_present: true,
            normal_task_queue: None,
            is_sticky: false,
            worker_identity: "w2".to_string(),
            worker_instance_key: String::new(),
            worker_control_task_queue: String::new(),
            scoped_versioned: false,
            versioning: Default::default(),
            deployment: None,
            build_id: None,
            worker_rate_limit: None,
            timeout: std::time::Duration::from_millis(50),
            caller_deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_secs(70)),
        };
        let result = service.poll_activity_task_queue(&headers, req).await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err, crate::errors::EdgeError::TooManyLongPolls),
            "{err:?}"
        );
        let status: tonic::Status = err.into();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);

        drop(permit);
    }

    fn blocking_poll_grpc(cache: Arc<InMemoryNamespaceCache>) -> WorkflowServiceGrpc {
        blocking_poll_grpc_with_router(cache, Arc::new(LocalOnlyRouter))
    }

    fn blocking_poll_grpc_with_router(
        cache: Arc<InMemoryNamespaceCache>,
        router: Arc<dyn crate::routing::EdgeRouter>,
    ) -> WorkflowServiceGrpc {
        blocking_poll_grpc_with_gate(cache, router, LongPollGate::new(None))
    }

    fn blocking_poll_grpc_with_gate(
        cache: Arc<InMemoryNamespaceCache>,
        router: Arc<dyn crate::routing::EdgeRouter>,
        long_polls: LongPollGate,
    ) -> WorkflowServiceGrpc {
        let service = WorkflowService::new(
            Arc::new(BlockingPollRuntime::default()),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            long_polls,
            router,
        );
        WorkflowServiceGrpc::new(service)
    }

    /// Routes everything locally, each task queue after `delay`, so a poll's deadline
    /// runs down between its admission and its wait.
    #[derive(Debug)]
    struct SlowTaskQueueRouter {
        delay: std::time::Duration,
    }

    #[async_trait]
    impl crate::routing::EdgeRouter for SlowTaskQueueRouter {
        fn routes_locally(&self) -> bool {
            true
        }

        async fn route_workflow(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _workflow_id: &str,
        ) -> crate::errors::EdgeResult<crate::routing::RouteTarget> {
            Ok(crate::routing::RouteTarget::Local)
        }

        async fn route_task_queue(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _task_queue: &str,
            _task_kind: TaskKind,
        ) -> crate::errors::EdgeResult<crate::routing::RouteTarget> {
            tokio::time::sleep(self.delay).await;
            Ok(crate::routing::RouteTarget::Local)
        }
    }

    fn with_grpc_timeout<T>(message: T, timeout: &str) -> Request<T> {
        let mut request = Request::new(message);
        request
            .metadata_mut()
            .insert("grpc-timeout", timeout.parse().unwrap());
        request
    }

    // A caller deadline under two seconds refuses both task polls before they record
    // a poller (`common/util.go:638-659 @ v1.32.0`), so neither reaches the runtime,
    // whose polls here block or panic, and the queue lists no poller afterwards.
    #[tokio::test(start_paused = true)]
    async fn task_polls_with_under_two_seconds_left_are_refused() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let grpc = blocking_poll_grpc(cache);
        let task_queue = Some(
            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            },
        );
        for timeout in ["1999m", "1S", "250000u", "0n"] {
            let workflow = grpc
                .poll_workflow_task_queue(with_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".to_string(),
                        task_queue: task_queue.clone(),
                        identity: "worker-1".to_string(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect_err("a workflow poll with under two seconds left is refused");
            assert_eq!(
                workflow.code(),
                tonic::Code::FailedPrecondition,
                "{timeout}"
            );
            assert_eq!(
                workflow.message(),
                "Context timeout is too short.",
                "{timeout}"
            );
            let activity = grpc
                .poll_activity_task_queue(with_grpc_timeout(
                    workflowservice::PollActivityTaskQueueRequest {
                        namespace: "default".to_string(),
                        task_queue: task_queue.clone(),
                        identity: "worker-1".to_string(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect_err("an activity poll with under two seconds left is refused");
            assert_eq!(
                activity.code(),
                tonic::Code::FailedPrecondition,
                "{timeout}"
            );
            assert_eq!(
                activity.message(),
                "Context timeout is too short.",
                "{timeout}"
            );
        }
        for task_queue_type in [
            tokeira_proto::enums::TaskQueueType::Workflow,
            tokeira_proto::enums::TaskQueueType::Activity,
        ] {
            let describe = grpc
                .describe_task_queue(Request::new(workflowservice::DescribeTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: task_queue.clone(),
                    task_queue_type: task_queue_type as i32,
                    ..Default::default()
                }))
                .await
                .expect("describe should succeed")
                .into_inner();
            assert!(describe.pollers.is_empty(), "{task_queue_type:?}");
        }
    }

    fn named_task_queue(
        name: Option<&str>,
    ) -> Option<tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue> {
        name.map(
            |name| tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                name: name.to_owned(),
                ..Default::default()
            },
        )
    }

    fn with_optional_grpc_timeout<T>(message: T, timeout: Option<&str>) -> Request<T> {
        match timeout {
            Some(timeout) => with_grpc_timeout(message, timeout),
            None => Request::new(message),
        }
    }

    /// The three task polls' errors for one task queue and `grpc-timeout`, labelled.
    async fn task_poll_errors(
        task_queue: Option<&str>,
        timeout: Option<&str>,
    ) -> Vec<(&'static str, tonic::Status)> {
        task_poll_errors_under(
            LongPollGate::new(None),
            named_task_queue(task_queue),
            timeout,
        )
        .await
    }

    /// [`task_poll_errors`], with every poll counted against `long_polls`.
    async fn task_poll_errors_under(
        long_polls: LongPollGate,
        task_queue: Option<tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue>,
        timeout: Option<&str>,
    ) -> Vec<(&'static str, tonic::Status)> {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let grpc =
            blocking_poll_grpc_with_gate(cache, Arc::new(LocalOnlyRouter), long_polls.clone());
        let (nexus, _broker) = nexus_test_service_with_gate(
            Arc::new(PollNoneRuntime),
            crate::nexus_http::NexusHttpWaiterRegistry::default(),
            Arc::new(LocalOnlyRouter),
            long_polls,
        );
        vec![
            (
                "workflow",
                grpc.poll_workflow_task_queue(with_optional_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: task_queue.clone(),
                        identity: "worker-1".to_owned(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect_err("the workflow poll is refused"),
            ),
            (
                "activity",
                grpc.poll_activity_task_queue(with_optional_grpc_timeout(
                    workflowservice::PollActivityTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: task_queue.clone(),
                        identity: "worker-1".to_owned(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect_err("the activity poll is refused"),
            ),
            (
                "nexus",
                nexus
                    .poll_nexus_task_queue(with_optional_grpc_timeout(
                        workflowservice::PollNexusTaskQueueRequest {
                            namespace: "default".to_owned(),
                            task_queue,
                            identity: "worker-1".to_owned(),
                            ..Default::default()
                        },
                        timeout,
                    ))
                    .await
                    .expect_err("the Nexus poll is refused"),
            ),
        ]
    }

    // The legacy capability is validated even when modern options supply the route.
    #[allow(deprecated)]
    #[tokio::test(start_paused = true)]
    async fn worker_versioning_poll_errors_follow_frontend_order() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let missing_queue = "taskQueue is not set";
        let identity_error = "Identity length exceeds limit.";
        let missing_build = "WorkerVersionStamp must be present if UseVersioning is true.";
        let long_build =
            "Build ID exceeds configured limit.workerBuildIdSize, use a shorter build ID.";
        let sticky_error = "NormalName must be set on sticky queue when UseVersioning is true or DeploymentOptions are set.";
        let invalid_name = "worker deployment name cannot contain '.'";
        let long_identity = "x".repeat(1001);
        let over_limit = "é".repeat(128);
        let at_limit = "b".repeat(255);
        let queue = named_task_queue(Some("queue"));
        let mut sticky = queue.clone();
        sticky.as_mut().unwrap().kind = tokeira_proto::enums::TaskQueueKind::Sticky as i32;
        let mut options = scoped_deployment_options();
        options.deployment_name = "__a:b.c".into();
        let invalid = Some(&options);
        for (task_queue, identity, legacy, build, deployment, expected) in [
            (
                None,
                long_identity.as_str(),
                true,
                "",
                invalid,
                [identity_error, missing_queue, missing_queue],
            ),
            (
                None,
                "worker",
                true,
                "",
                invalid,
                [missing_build, missing_queue, missing_queue],
            ),
            (
                queue.clone(),
                &long_identity,
                true,
                "",
                invalid,
                [identity_error; 3],
            ),
            (sticky.clone(), "worker", true, "", None, [sticky_error; 3]),
            (sticky, "worker", false, "", invalid, [sticky_error; 3]),
            (
                queue.clone(),
                "worker",
                true,
                "",
                invalid,
                [missing_build; 3],
            ),
            (
                queue.clone(),
                "worker",
                false,
                &over_limit,
                None,
                [long_build; 3],
            ),
            (
                queue.clone(),
                "worker",
                false,
                &over_limit,
                invalid,
                [long_build; 3],
            ),
            (
                queue,
                "worker",
                false,
                &at_limit,
                invalid,
                [invalid_name; 3],
            ),
        ] {
            let capabilities =
                tokeira_proto::public::temporal::api::common::v1::WorkerVersionCapabilities {
                    use_versioning: legacy,
                    build_id: build.into(),
                    ..Default::default()
                };
            let workflow = grpc
                .poll_workflow_task_queue(with_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".into(),
                        task_queue: task_queue.clone(),
                        identity: identity.into(),
                        worker_version_capabilities: Some(capabilities.clone()),
                        deployment_options: deployment.cloned(),
                        ..Default::default()
                    },
                    "70S",
                ))
                .await
                .unwrap_err();
            let activity = grpc
                .poll_activity_task_queue(with_grpc_timeout(
                    workflowservice::PollActivityTaskQueueRequest {
                        namespace: "default".into(),
                        task_queue: task_queue.clone(),
                        identity: identity.into(),
                        worker_version_capabilities: Some(capabilities.clone()),
                        deployment_options: deployment.cloned(),
                        ..Default::default()
                    },
                    "70S",
                ))
                .await
                .unwrap_err();
            let nexus = grpc
                .poll_nexus_task_queue(with_grpc_timeout(
                    workflowservice::PollNexusTaskQueueRequest {
                        namespace: "default".into(),
                        task_queue,
                        identity: identity.into(),
                        worker_version_capabilities: Some(capabilities),
                        deployment_options: deployment.cloned(),
                        ..Default::default()
                    },
                    "70S",
                ))
                .await
                .unwrap_err();
            for (status, message) in [workflow, activity, nexus].iter().zip(expected) {
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert_eq!(status.message(), message);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn nexus_heartbeat_precedes_worker_versioning_validation() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let mut options = scoped_deployment_options();
        options.build_id = "__reserved".into();
        let error = grpc
            .poll_nexus_task_queue(with_grpc_timeout(
                workflowservice::PollNexusTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: named_task_queue(Some("queue")),
                    identity: "worker".into(),
                    worker_heartbeat: vec![test_worker_heartbeat("nexus-worker")],
                    deployment_options: Some(options),
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "BuildID cannot start with '__'");
        let stored = grpc
            .inner
            .heartbeat_store()
            .get_worker(
                &tokeira_types::DEFAULT_NAMESPACE_ID,
                &WorkerInstanceKey("nexus-worker".to_owned()),
            )
            .unwrap();
        assert!(stored.is_some());
    }

    // Each task poll checks its deadline before its task queue, as v1.32.0's handlers do
    // (`service/frontend/workflow_handler.go:1071,1341,6287 @ v1.32.0`), so a poll with
    // neither hears about its deadline.
    #[tokio::test(start_paused = true)]
    async fn task_polls_check_their_deadline_before_their_task_queue() {
        for task_queue in [None, Some("")] {
            for (poll, error) in task_poll_errors(task_queue, Some("1S")).await {
                assert_eq!(
                    error.code(),
                    tonic::Code::FailedPrecondition,
                    "{poll} {task_queue:?}"
                );
                assert_eq!(
                    error.message(),
                    "Context timeout is too short.",
                    "{poll} {task_queue:?}"
                );
            }
        }
    }

    // A missing queue and an empty name have distinct errors before the
    // root partition checks (common/tqid/task_queue_validator.go:87-120,136-148 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn task_polls_without_a_task_queue_name_are_refused() {
        let oversized = "é".repeat(501);
        for (task_queue, message) in [
            (None, "taskQueue is not set"),
            (Some(""), "missing task queue name"),
            (Some(oversized.as_str()), "taskQueue length exceeds limit"),
            (
                Some("/_sys/base/1"),
                "task queue name cannot start with reserved prefix /_sys/",
            ),
        ] {
            for (poll, error) in task_poll_errors(task_queue, Some("5S")).await {
                assert_eq!(error.code(), tonic::Code::InvalidArgument, "{poll}");
                assert_eq!(error.message(), message, "{poll}");
            }
        }

        let mut sticky = named_task_queue(Some("sticky")).unwrap();
        sticky.kind = tokeira_proto::enums::TaskQueueKind::Sticky as i32;
        sticky.normal_name = oversized;
        for (poll, error) in
            task_poll_errors_under(LongPollGate::new(None), Some(sticky), Some("5S")).await
        {
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{poll}");
            assert_eq!(error.message(), "taskQueue length exceeds limit", "{poll}");
        }
    }

    // With the emergency poll cap full, each task poll is refused with the concurrent-limit
    // refusal before any check of its own, where v1.32.0 counts a poll: after
    // authorization, ahead of the handler (`service/frontend/fx.go:294-306 @ v1.32.0`).
    // A missing or short deadline and a missing task queue therefore go unreported, and a
    // refused poll keeps no place, so once the held place is freed a poll is admitted.
    #[tokio::test(start_paused = true)]
    async fn task_polls_over_the_emergency_cap_are_refused_before_their_own_checks() {
        let gate = LongPollGate::new(std::num::NonZeroU32::new(1));
        let held = gate.try_acquire().expect("the cap's one place is free");
        for (task_queue, timeout) in [
            (Some("queue"), None),
            (Some("queue"), Some("1S")),
            (None, Some("5S")),
            (Some(""), Some("5S")),
        ] {
            for (poll, error) in
                task_poll_errors_under(gate.clone(), named_task_queue(task_queue), timeout).await
            {
                assert_eq!(
                    error.code(),
                    tonic::Code::ResourceExhausted,
                    "{poll} {task_queue:?} {timeout:?}"
                );
                assert_eq!(
                    error.message(),
                    "too many concurrent long polls",
                    "{poll} {task_queue:?} {timeout:?}"
                );
            }
        }

        drop(held);
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            gate,
            Arc::new(LocalOnlyRouter),
        );
        let response = WorkflowServiceGrpc::new(service)
            .poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: named_task_queue(Some("queue")),
                    identity: "worker-1".to_owned(),
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .expect("with the place freed the poll is admitted")
            .into_inner();
        assert_eq!(
            response,
            workflowservice::PollActivityTaskQueueResponse::default()
        );
    }

    // A task poll without a deadline is refused, as v1.32.0 refuses it, where a deadline
    // that is too short is: before the task-queue check, and before the poll records a
    // poller or the worker heartbeats it carries (`ValidateLongPollContextTimeoutIsSet`,
    // `common/util.go:663-677`; `service/frontend/workflow_handler.go:1071,1341,6287
    // @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn task_polls_without_a_deadline_are_refused() {
        for task_queue in [Some("queue"), None] {
            for (poll, error) in task_poll_errors(task_queue, None).await {
                assert_eq!(
                    error.code(),
                    tonic::Code::InvalidArgument,
                    "{poll} {task_queue:?}"
                );
                assert_eq!(
                    error.message(),
                    "Context timeout is not set.",
                    "{poll} {task_queue:?}"
                );
            }
        }

        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let grpc = blocking_poll_grpc(cache);
        grpc.poll_workflow_task_queue(Request::new(
            workflowservice::PollWorkflowTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: named_task_queue(Some("queue")),
                identity: "worker-1".to_owned(),
                ..Default::default()
            },
        ))
        .await
        .expect_err("a workflow poll without a deadline is refused");
        grpc.poll_activity_task_queue(Request::new(
            workflowservice::PollActivityTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: named_task_queue(Some("queue")),
                identity: "worker-1".to_owned(),
                ..Default::default()
            },
        ))
        .await
        .expect_err("an activity poll without a deadline is refused");
        for task_queue_type in [
            tokeira_proto::enums::TaskQueueType::Workflow,
            tokeira_proto::enums::TaskQueueType::Activity,
        ] {
            let describe = grpc
                .describe_task_queue(Request::new(workflowservice::DescribeTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: named_task_queue(Some("queue")),
                    task_queue_type: task_queue_type as i32,
                    ..Default::default()
                }))
                .await
                .expect("describe should succeed")
                .into_inner();
            assert!(describe.pollers.is_empty(), "{task_queue_type:?}");
        }

        let (nexus, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        nexus
            .poll_nexus_task_queue(Request::new(workflowservice::PollNexusTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: named_task_queue(Some("nexus-q")),
                identity: "worker".to_owned(),
                worker_heartbeat: vec![test_worker_heartbeat("nexus-worker")],
                ..Default::default()
            }))
            .await
            .expect_err("a Nexus poll without a deadline is refused");
        let stored = nexus
            .inner
            .heartbeat_store()
            .get_worker(
                &tokeira_types::DEFAULT_NAMESPACE_ID,
                &WorkerInstanceKey("nexus-worker".to_owned()),
            )
            .expect("heartbeat store read should succeed");
        assert!(stored.is_none(), "a refused poll records no heartbeat");
    }

    // A poll admitted with two seconds or more can still near its deadline before it
    // waits. With no more than the one-second tail room left it answers empty at once
    // rather than reaching the runtime, whose poll here blocks until released.
    #[tokio::test(start_paused = true)]
    async fn workflow_poll_near_its_deadline_after_admission_answers_empty_at_once() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let grpc = blocking_poll_grpc_with_router(
            cache,
            Arc::new(SlowTaskQueueRouter {
                delay: std::time::Duration::from_secs(2),
            }),
        );
        let response = tokio::time::timeout(
            std::time::Duration::from_millis(2_500),
            grpc.poll_workflow_task_queue(with_grpc_timeout(
                workflowservice::PollWorkflowTaskQueueRequest {
                    namespace: "default".to_string(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "queue".to_string(),
                            ..Default::default()
                        },
                    ),
                    identity: "worker-1".to_string(),
                    ..Default::default()
                },
                "3S",
            )),
        )
        .await
        .expect("the poll answers as soon as routing leaves it the tail room")
        .expect("an empty answer is a success, not a deadline error");
        assert_eq!(
            response.into_inner(),
            workflowservice::PollWorkflowTaskQueueResponse::default()
        );
    }

    // Two seconds left is enough: the poll is admitted and waits for work.
    #[tokio::test(start_paused = true)]
    async fn workflow_poll_with_time_to_spare_waits_for_work() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let grpc = blocking_poll_grpc(cache);
        for timeout in ["2S", "5S"] {
            let waiting = tokio::time::timeout(
                std::time::Duration::from_millis(500),
                grpc.poll_workflow_task_queue(with_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".to_string(),
                        task_queue: Some(
                            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                                name: "queue".to_string(),
                                ..Default::default()
                            },
                        ),
                        identity: "worker-1".to_string(),
                        ..Default::default()
                    },
                    timeout,
                )),
            )
            .await;
            assert!(
                waiting.is_err(),
                "the poll reached the runtime and waited: {timeout}"
            );
        }
    }

    #[tokio::test]
    async fn describe_sticky_task_queue_keeps_the_pollers_deployment_options() {
        let grpc = worker_deployment_test_service();
        let queue = tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
            name: "sticky-a".into(),
            kind: tokeira_proto::enums::TaskQueueKind::Sticky as i32,
            normal_name: "queue".into(),
            ..Default::default()
        };
        let options = scoped_deployment_options();
        grpc.poll_workflow_task_queue(with_grpc_timeout(
            workflowservice::PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: Some(queue.clone()),
                identity: "worker-a".into(),
                deployment_options: Some(options.clone()),
                ..Default::default()
            },
            "70S",
        ))
        .await
        .expect("versioned sticky poll");

        let workflow = tokeira_proto::enums::TaskQueueType::Workflow as i32;
        let request = workflowservice::DescribeTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(queue),
            task_queue_type: workflow,
            report_pollers: true,
            ..Default::default()
        };
        let describe = grpc
            .describe_task_queue(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(describe.pollers.len(), 1);
        assert_eq!(describe.pollers[0].identity, "worker-a");
        assert_eq!(
            describe.pollers[0].deployment_options.as_ref(),
            Some(&options)
        );

        let enhanced = grpc
            .describe_task_queue(Request::new(workflowservice::DescribeTaskQueueRequest {
                api_mode: tokeira_proto::enums::DescribeTaskQueueMode::Enhanced as i32,
                ..request
            }))
            .await
            .unwrap_err();
        assert_eq!(enhanced.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            enhanced.message(),
            "Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue."
        );
    }

    // A worker is listed with the version fields of its latest poll, as sent,
    // even when they choose no version
    // (service/matching/poller_history.go:60-71 and
    // service/matching/matching_engine.go:705-712,981-989,2748-2754 @ v1.32.0).
    #[allow(deprecated)]
    #[tokio::test(start_paused = true)]
    async fn describe_returns_the_version_fields_each_worker_sent() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let options = |mode: WorkerVersioningMode, deployment: &str, build: &str| {
            Some(WorkerDeploymentOptions {
                worker_versioning_mode: mode as i32,
                deployment_name: deployment.to_owned(),
                build_id: build.to_owned(),
            })
        };
        let capabilities = |build: &str, use_versioning| {
            Some(
                tokeira_proto::public::temporal::api::common::v1::WorkerVersionCapabilities {
                    build_id: build.to_owned(),
                    use_versioning,
                    ..Default::default()
                },
            )
        };
        let sent = [
            (
                "both",
                options(WorkerVersioningMode::Versioned, "orders", "blue"),
                capabilities("blue", false),
            ),
            ("legacy", None, capabilities("build-1", true)),
            ("no-version", None, None),
            ("opted-out", None, capabilities("build-1", false)),
            (
                "unspecified",
                options(WorkerVersioningMode::Unspecified, "", "green"),
                None,
            ),
            (
                "unversioned",
                options(WorkerVersioningMode::Unversioned, "orders", "blue"),
                None,
            ),
        ];
        // The first round sends no fields at all, and the second replaces it.
        for round in 0..2 {
            for (identity, options, capabilities) in &sent {
                let (options, capabilities) = if round == 0 {
                    (None, None)
                } else {
                    (options.clone(), capabilities.clone())
                };
                let mut nexus = nexus_poll_request("5S");
                nexus.get_mut().identity = (*identity).to_owned();
                nexus.get_mut().deployment_options = options.clone();
                nexus.get_mut().worker_version_capabilities = capabilities.clone();
                grpc.poll_nexus_task_queue(nexus)
                    .await
                    .expect("an idle queue answers empty");
                grpc.poll_activity_task_queue(with_grpc_timeout(
                    workflowservice::PollActivityTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: named_task_queue(Some("nexus-q")),
                        identity: (*identity).to_owned(),
                        deployment_options: options.clone(),
                        worker_version_capabilities: capabilities.clone(),
                        ..Default::default()
                    },
                    "5S",
                ))
                .await
                .expect("an idle queue answers empty");
                grpc.poll_workflow_task_queue(with_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: named_task_queue(Some("nexus-q")),
                        identity: (*identity).to_owned(),
                        deployment_options: options,
                        worker_version_capabilities: capabilities,
                        ..Default::default()
                    },
                    "5S",
                ))
                .await
                .expect("an idle queue answers empty");
            }
            tokio::time::advance(std::time::Duration::from_secs(1)).await;
        }

        let expected: Vec<_> = sent
            .into_iter()
            .map(|(identity, options, capabilities)| (identity.to_owned(), options, capabilities))
            .collect();
        for task_queue_type in [
            tokeira_proto::enums::TaskQueueType::Workflow,
            tokeira_proto::enums::TaskQueueType::Activity,
            tokeira_proto::enums::TaskQueueType::Nexus,
        ] {
            let request = workflowservice::DescribeTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: named_task_queue(Some("nexus-q")),
                task_queue_type: task_queue_type as i32,
                ..Default::default()
            };
            let mut listed: Vec<_> = described_task_queue(&grpc, request)
                .await
                .pollers
                .into_iter()
                // A worker that moved to a version's queue stays listed on the
                // default queue as it was there, with nothing sent.
                .filter(|poller| {
                    poller.identity == "no-version"
                        || poller.deployment_options.is_some()
                        || poller.worker_version_capabilities.is_some()
                })
                .map(|poller| {
                    (
                        poller.identity,
                        poller.deployment_options,
                        poller.worker_version_capabilities,
                    )
                })
                .collect();
            listed.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(listed, expected, "{task_queue_type:?}");
        }
    }

    async fn described_task_queue(
        grpc: &WorkflowServiceGrpc,
        request: workflowservice::DescribeTaskQueueRequest,
    ) -> workflowservice::DescribeTaskQueueResponse {
        grpc.describe_task_queue(Request::new(request))
            .await
            .expect("describe should succeed")
            .into_inner()
    }

    // A Nexus queue shares its name with a workflow and an activity queue, and
    // each type lists its own pollers in both describe modes
    // (service/matching/matching_engine.go:1438-1589,2742-2755 @ v1.32.0).
    #[allow(deprecated)]
    #[tokio::test(start_paused = true)]
    async fn describe_lists_nexus_pollers_by_version_apart_from_the_other_types() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let options = scoped_deployment_options();
        for (identity, deployment_options) in
            [("versioned", Some(options.clone())), ("unversioned", None)]
        {
            let mut poll = nexus_poll_request("5S");
            poll.get_mut().identity = identity.to_owned();
            poll.get_mut().deployment_options = deployment_options;
            grpc.poll_nexus_task_queue(poll)
                .await
                .expect("an idle queue answers empty");
        }
        let nexus = tokeira_proto::enums::TaskQueueType::Nexus as i32;
        let of_type = |task_queue_type| workflowservice::DescribeTaskQueueRequest {
            namespace: "default".to_owned(),
            task_queue: named_task_queue(Some("nexus-q")),
            task_queue_type,
            ..Default::default()
        };

        let pollers = described_task_queue(&grpc, of_type(nexus)).await.pollers;
        let listed: Vec<_> = pollers
            .iter()
            .map(|poller| (poller.identity.as_str(), poller.deployment_options.as_ref()))
            .collect();
        // Listed by worker identity, not by version.
        assert_eq!(
            listed,
            [("unversioned", None), ("versioned", Some(&options))]
        );
        for poller in &pollers {
            assert!(poller.last_access_time.is_some());
            assert_eq!(poller.rate_per_second, 100_000.0);
        }
        for other in [
            tokeira_proto::enums::TaskQueueType::Workflow,
            tokeira_proto::enums::TaskQueueType::Activity,
        ] {
            let described = described_task_queue(&grpc, of_type(other as i32)).await;
            assert!(described.pollers.is_empty(), "{other:?}");
        }

        let enhanced = |report_pollers, task_queue_types| {
            let request = workflowservice::DescribeTaskQueueRequest {
                api_mode: tokeira_proto::enums::DescribeTaskQueueMode::Enhanced as i32,
                versions: Some(
                    tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueueVersionSelection {
                        build_ids: vec!["deployment-a:build-a".into(), "deployment-a:idle".into()],
                        unversioned: true,
                        ..Default::default()
                    },
                ),
                report_pollers,
                task_queue_types,
                ..of_type(0)
            };
            described_task_queue(&grpc, request)
        };
        let versions = enhanced(true, vec![nexus]).await.versions_info;
        assert_eq!(versions.len(), 3);
        for (version, expected) in [
            ("", &pollers[..1]),
            ("deployment-a:build-a", &pollers[1..]),
            ("deployment-a:idle", &[]),
        ] {
            assert_eq!(versions[version].types_info.len(), 1);
            assert_eq!(versions[version].types_info[&nexus].pollers, expected);
        }
        let unasked = enhanced(false, vec![nexus]).await.versions_info;
        assert_eq!(unasked.len(), 3);
        assert!(
            unasked
                .values()
                .all(|version| version.types_info[&nexus].pollers.is_empty())
        );
        let default_types = enhanced(true, Vec::new()).await.versions_info;
        assert!(
            default_types
                .values()
                .all(|version| !version.types_info.contains_key(&nexus))
        );
    }

    // Only an activity poll can send a rate. A sent 0 is kept, and a missing one
    // reads as the default (service/matching/poller_history.go:73-78 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn describe_reports_the_rate_each_poller_sent() {
        let grpc = worker_deployment_test_service();
        for (identity, rate) in [
            ("limited", Some(2.5)),
            ("paused", Some(0.0)),
            ("silent", None),
        ] {
            grpc.poll_activity_task_queue(with_grpc_timeout(
                workflowservice::PollActivityTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: named_task_queue(Some("rates")),
                    identity: identity.to_owned(),
                    task_queue_metadata: rate.map(|rate| {
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueueMetadata {
                            max_tasks_per_second: Some(rate),
                        }
                    }),
                    ..Default::default()
                },
                "5S",
            ))
            .await
            .expect("an idle queue answers empty");
        }
        grpc.poll_workflow_task_queue(with_grpc_timeout(
            workflowservice::PollWorkflowTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: named_task_queue(Some("rates")),
                identity: "workflow".to_owned(),
                ..Default::default()
            },
            "5S",
        ))
        .await
        .expect("an idle queue answers empty");

        for (task_queue_type, expected) in [
            (
                tokeira_proto::enums::TaskQueueType::Activity,
                &[("limited", 2.5), ("paused", 0.0), ("silent", 100_000.0)][..],
            ),
            (
                tokeira_proto::enums::TaskQueueType::Workflow,
                &[("workflow", 100_000.0)][..],
            ),
        ] {
            let request = workflowservice::DescribeTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: named_task_queue(Some("rates")),
                task_queue_type: task_queue_type as i32,
                ..Default::default()
            };
            let pollers = described_task_queue(&grpc, request).await.pollers;
            let rates: Vec<_> = pollers
                .iter()
                .map(|poller| (poller.identity.as_str(), poller.rate_per_second))
                .collect();
            assert_eq!(rates, expected);
        }
    }

    #[tokio::test]
    async fn describe_task_queue_lists_active_pollers() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let ready = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let service = WorkflowService::new(
            Arc::new(BlockingPollRuntime {
                ready: ready.clone(),
                release: release.clone(),
                ..Default::default()
            }),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let grpc = WorkflowServiceGrpc::new(service);

        let poll = tokio::spawn({
            let grpc = grpc.clone();
            async move {
                grpc.poll_workflow_task_queue(with_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".to_string(),
                        task_queue: Some(
                            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                                name: "queue".to_string(),
                                ..Default::default()
                            },
                        ),
                        identity: "worker-1".to_string(),
                        ..Default::default()
                    },
                    "70S",
                ))
                .await
            }
        });

        tokio::time::timeout(std::time::Duration::from_secs(1), ready.notified())
            .await
            .expect("poll should register before describe");

        let describe = grpc
            .describe_task_queue(Request::new(workflowservice::DescribeTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(
                    tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                        name: "queue".to_string(),
                        ..Default::default()
                    },
                ),
                task_queue_type: tokeira_proto::enums::TaskQueueType::Workflow as i32,
                include_task_queue_status: true,
                ..Default::default()
            }))
            .await
            .expect("describe should succeed")
            .into_inner();

        assert_eq!(describe.pollers.len(), 1);
        assert_eq!(describe.pollers[0].identity, "worker-1");
        assert!(describe.pollers[0].last_access_time.is_some());
        assert_eq!(
            describe
                .task_queue_status
                .as_ref()
                .map(|status| status.backlog_count_hint),
            Some(0)
        );

        release.notify_waiters();
        let response = poll.await.unwrap().unwrap().into_inner();
        assert_eq!(
            response,
            workflowservice::PollWorkflowTaskQueueResponse::default()
        );
    }

    #[tokio::test]
    async fn delete_workflow_execution_missing_returns_not_found() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let grpc = WorkflowServiceGrpc::new(service);

        let error = grpc
            .delete_workflow_execution(Request::new(
                workflowservice::DeleteWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "missing".to_string(),
                        run_id: String::new(),
                    }),
                },
            ))
            .await
            .expect_err("missing workflow should fail");

        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn rejected_delete_requests_leave_authoritative_run_unchanged() {
        let (grpc, repo, run_key, _run_id) = history_test_service().await;
        let cases = [
            (
                workflowservice::DeleteWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    workflow_execution: None,
                },
                "Execution is not set on request.",
            ),
            (
                workflowservice::DeleteWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: String::new(),
                        run_id: String::new(),
                    }),
                },
                "WorkflowId is not set on request.",
            ),
            (
                workflowservice::DeleteWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "wf".to_string(),
                        run_id: "not-a-run-id".to_string(),
                    }),
                },
                "Invalid RunId.",
            ),
        ];

        for (request, expected_message) in cases {
            let error = grpc
                .delete_workflow_execution(Request::new(request))
                .await
                .expect_err("invalid delete request should fail before mutation");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), expected_message);
            assert!(matches!(
                repo.load_run(run_key).await.unwrap(),
                LoadedRun::Existing(_)
            ));
        }
    }

    #[tokio::test]
    async fn reset_workflow_execution_invalid_event_returns_invalid_argument() {
        let (grpc, _repo, _run_key, run_id) = history_test_service().await;

        let error = grpc
            .reset_workflow_execution(Request::new(
                workflowservice::ResetWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "wf".to_string(),
                        run_id: run_id.0.to_string(),
                    }),
                    reason: "operator reset".to_string(),
                    workflow_task_finish_event_id: 2,
                    request_id: "reset-1".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("invalid reset target should fail");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn reset_workflow_execution_missing_returns_not_found() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let grpc = WorkflowServiceGrpc::new(service);

        let error = grpc
            .reset_workflow_execution(Request::new(
                workflowservice::ResetWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "missing".to_string(),
                        run_id: String::new(),
                    }),
                    reason: "operator reset".to_string(),
                    workflow_task_finish_event_id: 1,
                    request_id: "reset-missing".to_string(),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("missing workflow should fail");

        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn respond_query_task_completed_without_waiter_returns_not_found() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let grpc = WorkflowServiceGrpc::new(service);

        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let response = grpc
            .respond_query_task_completed(Request::new(
                workflowservice::RespondQueryTaskCompletedRequest {
                    task_token: format!(
                        "query-task:{}:queue:with:colons:{}",
                        namespace_id.0,
                        uuid::Uuid::nil()
                    )
                    .into_bytes(),
                    completed_type: tokeira_proto::enums::QueryResultType::Answered as i32,
                    query_result: Some(tokeira_proto::common::Payloads::default()),
                    error_message: String::new(),
                    namespace: "default".to_string(),
                    failure: None,
                    cause: 0,
                    poller_group_id: String::new(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(response.code(), tonic::Code::NotFound);
        assert_eq!(
            response.message(),
            "query task not found, or already expired"
        );
    }

    #[tokio::test]
    async fn respond_query_task_completed_routes_legacy_result() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();

        let service = WorkflowService::new(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let task_token = format!(
            "query-task:{}:queue:with:colons:{}",
            namespace_id.0,
            uuid::Uuid::nil()
        )
        .into_bytes();
        service
            .insert_legacy_query_waiter(task_token.clone(), tx)
            .await;
        let grpc = WorkflowServiceGrpc::new(service);

        grpc.respond_query_task_completed(Request::new(
            workflowservice::RespondQueryTaskCompletedRequest {
                task_token,
                completed_type: tokeira_proto::enums::QueryResultType::Answered as i32,
                query_result: Some(tokeira_proto::common::Payloads {
                    payloads: vec![tokeira_proto::common::Payload::default()],
                }),
                error_message: String::new(),
                namespace: "default".to_string(),
                failure: None,
                cause: 0,
                poller_group_id: String::new(),
            },
        ))
        .await
        .expect("legacy query completion should route");

        let result = rx.await.expect("legacy waiter should receive result");
        match result {
            tokeira_runtime::QueryResult::Completed { result } => {
                assert_eq!(result.0.len(), 1);
            }
            other => panic!("unexpected query result: {other:?}"),
        }
    }

    async fn history_test_service() -> (
        WorkflowServiceGrpc,
        Arc<HistoryNotifyingRepository<tokeira_storage::InMemoryStore>>,
        RunKey,
        RunId,
    ) {
        history_test_service_with_principal(None).await
    }

    async fn history_test_service_with_principal(
        principal: Option<EventPrincipal>,
    ) -> (
        WorkflowServiceGrpc,
        Arc<HistoryNotifyingRepository<tokeira_storage::InMemoryStore>>,
        RunKey,
        RunId,
    ) {
        history_test_service_with_registry(principal, HistoryWaitRegistry::default()).await
    }

    async fn history_test_service_with_registry(
        principal: Option<EventPrincipal>,
        waits: HistoryWaitRegistry,
    ) -> (
        WorkflowServiceGrpc,
        Arc<HistoryNotifyingRepository<tokeira_storage::InMemoryStore>>,
        RunKey,
        RunId,
    ) {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();

        let store = Arc::new(tokeira_storage::InMemoryStore::default());
        let repo = Arc::new(HistoryNotifyingRepository::new(store, waits.clone()));

        let run_key = RunKey::new();
        let run_id = RunId(Uuid::new_v4());
        seed_started_run(repo.as_ref(), run_key, run_id, principal).await;

        let service = WorkflowService::new_with_history_wait_registry(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            repo.clone(),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
            waits,
        );
        (WorkflowServiceGrpc::new(service), repo, run_key, run_id)
    }

    async fn seed_started_run(
        repo: &HistoryNotifyingRepository<tokeira_storage::InMemoryStore>,
        run_key: RunKey,
        run_id: RunId,
        principal: Option<EventPrincipal>,
    ) {
        let start = StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key,
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId("wf".to_string()),
            run_id,
            workflow_type: WorkflowType("wf-type".to_string()),
            task_queue: TaskQueueName("q".to_string()),
            deployment: None,
            build_id: None,
            versioning_override: None,
            workflow_start_delay: None,
            client_cron_schedule: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: time::Duration::seconds(10),
            retry_policy: None,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            attempt: 1,
            continued_execution_run_id: None,
            first_execution_run_id: Some(run_id),
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            original_execution_run_id: Some(run_id),
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: RequestContext {
                request_id: RequestId("seed-start".to_string()),
                caller_identity: None,
                principal,
                received_at: OffsetDateTime::now_utc(),
            },
            now: OffsetDateTime::now_utc(),
            cron_schedule: None,
            reserved_poller_identity: None,
            eager_execution_accepted: false,
            inherited_versioning_info: None,
        };

        let transition = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .expect("start transition");
        let result = repo
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .expect("commit start");
        assert!(matches!(result, CommitResult::Applied { .. }));
    }

    async fn append_signal_event(
        repo: Arc<HistoryNotifyingRepository<tokeira_storage::InMemoryStore>>,
        run_key: RunKey,
    ) {
        let loaded = repo.load_run(run_key).await.expect("load run");
        let transition = BasicKernel
            .apply(
                loaded,
                Command::Signal(SignalRequest {
                    signal_name: "sig".to_string(),
                    input: Payloads::default(),
                    header: None,
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId("sig-1".to_string()),
                        caller_identity: None,
                        principal: None,
                        received_at: OffsetDateTime::now_utc(),
                    },
                    now: OffsetDateTime::now_utc(),
                }),
            )
            .expect("signal transition");
        let result = repo
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .expect("commit signal");
        assert!(matches!(result, CommitResult::Applied { .. }));
    }

    /// The forward page token a read of `run_id` returns after `event_id`.
    fn history_token_after(run_id: RunId, event_id: i64) -> Vec<u8> {
        crate::workflow_service::encode_history_page_token(
            crate::workflow_service::HistoryPageDirection::Forward,
            run_id,
            event_id,
        )
    }

    fn history_request(
        run_id: RunId,
        wait_new_event: bool,
        next_page_token: Vec<u8>,
    ) -> workflowservice::GetWorkflowExecutionHistoryRequest {
        workflowservice::GetWorkflowExecutionHistoryRequest {
            namespace: "default".to_string(),
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wf".to_string(),
                run_id: run_id.0.to_string(),
                ..Default::default()
            }),
            wait_new_event,
            history_event_filter_type: 1,
            next_page_token,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn history_immediate_return_when_wait_disabled() {
        let (grpc, _repo, _run_key, run_id) = history_test_service().await;

        let response = grpc
            .get_workflow_execution_history(Request::new(history_request(
                run_id,
                false,
                Vec::new(),
            )))
            .await
            .expect("history call should succeed")
            .into_inner();

        let history = response.history.expect("history");
        assert_eq!(history.events.len(), 2);
        // v1.32.0: a non-long-poll read that returns all currently-available events emits an
        // empty next_page_token ("you have everything") so the client's paginate-until-empty
        // loop terminates. (getworkflowexecutionhistory/api.go:501)
        assert!(
            response.next_page_token.is_empty(),
            "snapshot read of a caught-up workflow must return an empty page token"
        );
    }

    #[tokio::test]
    async fn history_rpc_reads_back_half_empty_durable_principal() {
        // Feature: authorization-foundation, Property 5: the public history
        // RPC returns the batch-aligned sidecar verbatim; an authenticated
        // empty subject remains present rather than collapsing to anonymous.
        let expected = tokeira_proto::common::Principal {
            r#type: "jwt".to_owned(),
            name: String::new(),
        };
        let (grpc, _repo, _run_key, run_id) =
            history_test_service_with_principal(Some(EventPrincipal {
                principal_type: expected.r#type.clone(),
                name: expected.name.clone(),
            }))
            .await;

        let response = grpc
            .get_workflow_execution_history(Request::new(history_request(
                run_id,
                false,
                Vec::new(),
            )))
            .await
            .expect("history call should succeed")
            .into_inner();
        let events = response.history.expect("history").events;

        assert!(!events.is_empty());
        let committed_principals = events
            .iter()
            .filter(|event| event.event_id <= 2)
            .map(|event| event.principal.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            committed_principals,
            vec![Some(expected.clone()), Some(expected)]
        );
    }

    #[tokio::test]
    async fn history_long_poll_wakes_when_event_arrives() {
        let (grpc, repo, run_key, run_id) = history_test_service().await;
        // A long-poll (wait=true) read retains a continuation token even when caught up, so the
        // follow client can resume; a non-long-poll baseline would now (correctly) return an empty
        // token. v1.32.0: getworkflowexecutionhistory/api.go:501.
        let baseline = grpc
            .get_workflow_execution_history(Request::new(history_request(run_id, true, Vec::new())))
            .await
            .expect("baseline history call should succeed")
            .into_inner();
        assert_eq!(baseline.next_page_token, history_token_after(run_id, 2));

        let task = tokio::spawn({
            let grpc = grpc.clone();
            let next_page_token = baseline.next_page_token.clone();
            async move {
                grpc.get_workflow_execution_history(Request::new(history_request(
                    run_id,
                    true,
                    next_page_token,
                )))
                .await
                .expect("history call should succeed")
                .into_inner()
            }
        });

        tokio::task::yield_now().await;
        append_signal_event(repo, run_key).await;

        let response = task.await.expect("join");
        let history = response.history.expect("history");
        assert_eq!(history.events.len(), 1);
        assert_eq!(response.next_page_token, history_token_after(run_id, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn history_long_poll_times_out_without_new_event() {
        let (grpc, _repo, _run_key, run_id) = history_test_service().await;
        // Long-poll baseline (wait=true) yields a retained continuation token; the follow-up call
        // then blocks for new events and times out. v1.32.0: api.go:501.
        let baseline = grpc
            .get_workflow_execution_history(Request::new(history_request(run_id, true, Vec::new())))
            .await
            .expect("baseline history call should succeed")
            .into_inner();

        let task = tokio::spawn({
            let grpc = grpc.clone();
            let next_page_token = baseline.next_page_token.clone();
            async move {
                grpc.get_workflow_execution_history(Request::new(history_request(
                    run_id,
                    true,
                    next_page_token,
                )))
                .await
                .expect("history call should succeed")
                .into_inner()
            }
        });

        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_secs(61)).await;

        let response = task.await.expect("join");
        let history = response.history.expect("history");
        assert!(history.events.is_empty());
        assert_eq!(response.next_page_token, baseline.next_page_token);
    }

    #[tokio::test(start_paused = true)]
    async fn history_long_poll_rereads_after_subscribing() {
        let waits = HistoryWaitRegistry::default();
        let (grpc, repo, run_key, run_id) =
            history_test_service_with_registry(None, waits.clone()).await;
        let (mut entered, resume) = waits.pause_before_next_subscription();
        let started = tokio::time::Instant::now();
        let mut poll = std::pin::pin!(grpc.get_workflow_execution_history(Request::new(
            history_request(run_id, true, history_token_after(run_id, 2)),
        )));

        assert_history_poll_pending(poll.as_mut());
        entered
            .try_recv()
            .expect("poll reached the subscription gap");
        append_signal_event(repo, run_key).await;
        resume.send(()).expect("release subscription");

        let response = poll.await.expect("history call succeeds").into_inner();
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        let events = response.history.expect("history").events;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id, 3);
        assert_eq!(response.next_page_token, history_token_after(run_id, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn history_long_poll_keeps_one_deadline_after_non_close_event() {
        let (grpc, repo, run_key, run_id) = history_test_service().await;
        let mut request = history_request(run_id, true, Vec::new());
        request.history_event_filter_type = 2;
        let started = tokio::time::Instant::now();
        let mut poll = std::pin::pin!(grpc.get_workflow_execution_history(Request::new(request)));

        assert_history_poll_pending(poll.as_mut());
        tokio::time::advance(std::time::Duration::from_secs(15)).await;
        append_signal_event(repo, run_key).await;
        assert_history_poll_pending(poll.as_mut());

        let response = poll.await.expect("history call succeeds").into_inner();
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(20));
        assert!(response.history.expect("history").events.is_empty());
        assert_eq!(response.next_page_token, history_token_after(run_id, 3));
    }

    fn assert_history_poll_pending(future: std::pin::Pin<&mut impl std::future::Future>) {
        assert!(
            future
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn history_long_poll_answers_before_the_caller_deadline() {
        let (grpc, _repo, _run_key, run_id) = history_test_service().await;
        let started = tokio::time::Instant::now();
        let response = grpc
            .get_workflow_execution_history(with_grpc_timeout(
                history_request(run_id, true, history_token_after(run_id, 2)),
                "5S",
            ))
            .await
            .expect("expiry is a success")
            .into_inner();

        assert_eq!(started.elapsed(), std::time::Duration::from_secs(4));
        assert!(response.history.expect("history").events.is_empty());
        assert_eq!(response.next_page_token, history_token_after(run_id, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn history_long_poll_near_the_caller_deadline_answers_empty_at_once() {
        let (grpc, _repo, _run_key, run_id) = history_test_service().await;
        for timeout in ["1S", "999m", "250000u", "0S"] {
            let started = tokio::time::Instant::now();
            let response = grpc
                .get_workflow_execution_history(with_grpc_timeout(
                    history_request(run_id, true, history_token_after(run_id, 2)),
                    timeout,
                ))
                .await
                .expect("expiry is a success")
                .into_inner();

            assert_eq!(started.elapsed(), std::time::Duration::ZERO, "{timeout}");
            assert!(response.history.expect("history").events.is_empty());
            assert_eq!(response.next_page_token, history_token_after(run_id, 2));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn history_long_poll_counts_time_before_subscription_against_caller_deadline() {
        let waits = HistoryWaitRegistry::default();
        let (grpc, _repo, _run_key, run_id) =
            history_test_service_with_registry(None, waits.clone()).await;
        let (mut entered, resume) = waits.pause_before_next_subscription();
        let started = tokio::time::Instant::now();
        let mut poll = std::pin::pin!(grpc.get_workflow_execution_history(with_grpc_timeout(
            history_request(run_id, true, history_token_after(run_id, 2)),
            "5S",
        )));
        assert_history_poll_pending(poll.as_mut());
        entered
            .try_recv()
            .expect("poll reached the subscription gap");
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        resume.send(()).expect("release subscription");

        let response = poll.await.expect("expiry is a success").into_inner();
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(4));
        assert!(response.history.expect("history").events.is_empty());
        assert_eq!(response.next_page_token, history_token_after(run_id, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn history_first_read_returns_without_subscribing() {
        let waits = HistoryWaitRegistry::default();
        let (grpc, _repo, _run_key, run_id) =
            history_test_service_with_registry(None, waits.clone()).await;
        let (mut entered, _resume) = waits.pause_before_next_subscription();
        for wait_new_event in [true, false] {
            let started = tokio::time::Instant::now();
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                grpc.get_workflow_execution_history(Request::new(history_request(
                    run_id,
                    wait_new_event,
                    Vec::new(),
                ))),
            )
            .await
            .expect("first read must not reach the paused subscription")
            .expect("history call succeeds")
            .into_inner();
            assert_eq!(started.elapsed(), std::time::Duration::ZERO);
            assert_eq!(response.history.expect("history").events.len(), 2);
            assert_eq!(
                entered.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            );
        }
    }

    #[tokio::test]
    async fn history_next_page_token_tracks_position_across_pages() {
        let (grpc, repo, run_key, run_id) = history_test_service().await;
        append_signal_event(repo, run_key).await; // history now has 3 events (1, 2, 3)

        // Genuine pagination: MaximumPageSize=2 over a 3-event history. A full page means more
        // events remain (non-empty token); a partial final page means the client has everything
        // (empty token), matching v1.32.0's continuation contract.
        let paged = |token: Vec<u8>| {
            let mut req = history_request(run_id, false, token);
            req.maximum_page_size = 2;
            req
        };

        let first = grpc
            .get_workflow_execution_history(Request::new(paged(Vec::new())))
            .await
            .expect("first history call should succeed")
            .into_inner();
        let first_history = first.history.expect("history");
        assert_eq!(first_history.events.len(), 2);
        assert_eq!(first.next_page_token, history_token_after(run_id, 2));

        let second = grpc
            .get_workflow_execution_history(Request::new(paged(first.next_page_token)))
            .await
            .expect("second history call should succeed")
            .into_inner();
        let second_history = second.history.expect("history");
        assert_eq!(second_history.events.len(), 1);
        assert!(
            second.next_page_token.is_empty(),
            "final page must return an empty token so the client stops paginating"
        );
    }

    #[tokio::test]
    async fn reverse_history_paginates_in_descending_event_order() {
        let (grpc, repo, run_key, run_id) = history_test_service().await;
        append_signal_event(repo, run_key).await;

        let first = grpc
            .get_workflow_execution_history_reverse(Request::new(
                workflowservice::GetWorkflowExecutionHistoryReverseRequest {
                    namespace: "default".to_string(),
                    execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "wf".to_string(),
                        run_id: run_id.0.to_string(),
                        ..Default::default()
                    }),
                    maximum_page_size: 1,
                    next_page_token: Vec::new(),
                },
            ))
            .await
            .expect("reverse history should succeed")
            .into_inner();
        let first_history = first.history.expect("history");
        assert_eq!(first_history.events.len(), 1);
        let newest_event_id = first_history.events[0].event_id;
        assert_eq!(
            first.next_page_token,
            crate::workflow_service::encode_history_page_token(
                crate::workflow_service::HistoryPageDirection::Reverse,
                run_id,
                newest_event_id,
            )
        );

        let second = grpc
            .get_workflow_execution_history_reverse(Request::new(
                workflowservice::GetWorkflowExecutionHistoryReverseRequest {
                    namespace: "default".to_string(),
                    execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "wf".to_string(),
                        run_id: run_id.0.to_string(),
                        ..Default::default()
                    }),
                    maximum_page_size: 10,
                    next_page_token: first.next_page_token,
                },
            ))
            .await
            .expect("reverse history second page should succeed")
            .into_inner();
        let second_history = second.history.expect("history");
        assert!(!second_history.events.is_empty());
        assert!(
            second_history
                .events
                .iter()
                .all(|event| event.event_id < newest_event_id)
        );
        for pair in second_history.events.windows(2) {
            assert!(pair[0].event_id > pair[1].event_id);
        }
    }

    /// Put unversioned Nexus work on a queue and poll it for a versioned worker.
    async fn versioned_nexus_poll(
        grpc: &WorkflowServiceGrpc,
        broker: &NexusTaskBroker,
        kind: TaskQueueKind,
        normal_name: &str,
    ) -> Option<tokeira_proto::public::temporal::api::nexus::v1::Request> {
        let queue = TaskQueueName("own".into());
        let work = tokeira_runtime::NexusTaskRequest::CancelOperation {
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "cancel".into(),
            operation_id: "operation".into(),
            operation_token: "token".into(),
        };
        let _waiting = broker
            .publish_http(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                queue.clone(),
                "waiter".into(),
                work,
            )
            .await
            .unwrap();
        let mut request = nexus_poll_request("5S");
        let message = request.get_mut();
        message.task_queue = Some(
            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                name: queue.0,
                kind: kind as i32,
                normal_name: normal_name.into(),
            },
        );
        message.worker_instance_key = "instance".into();
        message.deployment_options = Some(scoped_deployment_options());
        let answer = grpc.poll_nexus_task_queue(request).await.unwrap();
        answer.into_inner().request
    }

    // Only a normal task queue keeps a queue for each version
    // (service/matching/task_queue_partition_manager.go:747-763 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn a_versioned_nexus_poll_on_a_workers_own_queue_takes_unversioned_work() {
        for (kind, normal_name, takes) in [
            (TaskQueueKind::Sticky, "queue", true),
            (TaskQueueKind::WorkerCommands, "", true),
            (TaskQueueKind::Normal, "", false),
        ] {
            let (grpc, broker) = nexus_test_service(Arc::new(PollNoneRuntime));
            let task = versioned_nexus_poll(&grpc, &broker, kind, normal_name).await;
            assert_eq!(task.is_some(), takes, "{kind:?}");
        }
    }

    // The label follows the queue's kind and never its name
    // (service/matching/handler.go:162-174, common/primitives/task_queues.go:25-38 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn only_a_workers_command_queue_counts_as_internal_in_nexus_task_requests() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        // The operation and the label of each count.
        let counted = |recorder: &DebuggingRecorder| {
            let mut counted: Vec<_> = recorder
                .snapshotter()
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| key.key().name() == crate::metrics::NEXUS_TASK_REQUESTS_TOTAL)
                .map(|(key, _, _, value)| {
                    let label = |name: &str| {
                        let mut labels = key.key().labels();
                        let label = labels.find(|label| label.key() == name).unwrap();
                        label.value().to_owned()
                    };
                    assert_eq!(value, DebugValue::Counter(1));
                    format!("{} {}", label("operation"), label("is_internal"))
                })
                .collect();
            counted.sort();
            counted
        };
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let named_like_internal = "/temporal-sys/queue";
        // Each poll has its own recorder, so two swapped labels can't look right.
        for (name, kind, expected) in [
            (
                "temporal-sys/worker-commands/key",
                TaskQueueKind::WorkerCommands,
                "PollNexusTaskQueue true",
            ),
            (
                named_like_internal,
                TaskQueueKind::Normal,
                "PollNexusTaskQueue false",
            ),
        ] {
            let mut request = nexus_poll_request("5S");
            let queue = request.get_mut().task_queue.as_mut().unwrap();
            queue.name = name.into();
            queue.kind = kind as i32;
            let recorder = DebuggingRecorder::new();
            let _guard = ::metrics::set_default_local_recorder(&recorder);
            grpc.poll_nexus_task_queue(request).await.unwrap();
            assert_eq!(counted(&recorder), [expected]);
        }
        let recorder = DebuggingRecorder::new();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        // The count comes before the task is looked up.
        let task_token = NexusTaskToken {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
            task_queue: named_like_internal.into(),
            task_id: Uuid::new_v4().to_string(),
        }
        .encode()
        .unwrap();
        let completed = workflowservice::RespondNexusTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task_token.clone(),
            response: Some(nexus_v1::Response::default()),
            ..Default::default()
        };
        let failed = workflowservice::RespondNexusTaskFailedRequest {
            namespace: "default".into(),
            task_token,
            error: Some(nexus_v1::HandlerError::default()),
            ..Default::default()
        };
        let errors = [
            grpc.respond_nexus_task_completed(Request::new(completed))
                .await
                .unwrap_err(),
            grpc.respond_nexus_task_failed(Request::new(failed))
                .await
                .unwrap_err(),
        ];
        assert_eq!(errors.map(|error| error.code()), [tonic::Code::NotFound; 2]);

        assert_eq!(
            counted(&recorder),
            [
                "RespondNexusTaskCompleted false",
                "RespondNexusTaskFailed false"
            ]
        );
    }

    // The worker's credentials name the normal task queue. They don't cover what
    // others put on a queue that the worker calls its sticky one.
    #[tokio::test(start_paused = true)]
    async fn a_worker_limited_to_a_version_takes_no_unversioned_work_from_a_sticky_queue() {
        let broker = NexusTaskBroker::default();
        let (grpc, ..) = scoped_worker_test_service_over(broker.clone()).await;
        let sticky = TaskQueueKind::Sticky;
        let task = versioned_nexus_poll(&grpc, &broker, sticky, "queue").await;
        assert_eq!(task, None);
    }

    #[tokio::test(start_paused = true)]
    async fn marked_nexus_poll_still_needs_a_deadline() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let mut request = Request::new(workflowservice::PollNexusTaskQueueRequest {
            namespace: "default".into(),
            task_queue: named_task_queue(Some("nexus-q")),
            identity: "worker".into(),
            worker_heartbeat: vec![test_worker_heartbeat("nexus-worker")],
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("x-tokeira-worker-registry-forwarded", "1".parse().unwrap());
        let error = grpc.poll_nexus_task_queue(request).await.unwrap_err();
        assert_eq!(error.message(), "Context timeout is not set.");
        assert!(
            grpc.inner
                .heartbeat_store()
                .get_worker(
                    &tokeira_types::DEFAULT_NAMESPACE_ID,
                    &WorkerInstanceKey("nexus-worker".into())
                )
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn poll_nexus_task_queue_rejects_empty_namespace() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));

        let error = grpc
            .poll_nexus_task_queue(Request::new(workflowservice::PollNexusTaskQueueRequest {
                namespace: String::new(),
                task_queue: Some(
                    tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                        name: "nexus-q".to_string(),
                        ..Default::default()
                    },
                ),
                identity: "worker".to_string(),
                ..Default::default()
            }))
            .await
            .expect_err("empty namespace should fail");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Namespace is empty.");
    }

    // v1.32.0 refuses only an empty name, so a Nexus poll on a queue named with spaces
    // is admitted and waits (`common/tqid/task_queue_validator.go @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn poll_nexus_task_queue_admits_a_name_of_spaces() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let mut request = nexus_poll_request("5S");
        request.get_mut().task_queue = named_task_queue(Some("  "));

        let response = grpc
            .poll_nexus_task_queue(request)
            .await
            .expect("a name of spaces is admitted")
            .into_inner();

        assert_eq!(
            response,
            workflowservice::PollNexusTaskQueueResponse::default()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn poll_nexus_task_queue_timeout_returns_default_response() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));

        let task = tokio::spawn({
            let grpc = grpc.clone();
            async move {
                grpc.poll_nexus_task_queue(with_grpc_timeout(
                    workflowservice::PollNexusTaskQueueRequest {
                        namespace: "default".to_string(),
                        task_queue: Some(
                            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                                name: "nexus-q".to_string(),
                                ..Default::default()
                            },
                        ),
                        identity: "worker".to_string(),
                        ..Default::default()
                    },
                    "70S",
                ))
                .await
                .expect("poll should succeed")
                .into_inner()
            }
        });

        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_secs(61)).await;

        let response = task.await.expect("join");
        assert!(response.task_token.is_empty());
        assert!(response.request.is_none());
    }

    // An idle task poll ends at the minute less its jitter draw times ten seconds, or a
    // second before the caller's deadline when that is sooner
    // (`service/matching/matching_engine.go:3036-3050 @ v1.32.0`). The draw is pinned, so
    // the wait is exact: half the jitter ends a 70-second poll at 55 seconds.
    #[tokio::test(start_paused = true)]
    async fn idle_task_polls_end_at_the_jittered_cap() {
        IDLE_POLLS_WAIT
            .scope(
                (),
                assert_idle_task_polls(&[
                    (0.0, "70S", 60),
                    (0.5, "70S", 55),
                    (0.9, "70S", 51),
                    (0.5, "30S", 29),
                ]),
            )
            .await;
    }

    #[cfg(feature = "conformance")]
    #[tokio::test(start_paused = true)]
    async fn matching_long_poll_override_applies_before_jitter() {
        crate::conformance::overrides::install_registry_reads();
        let registry = tokeira_conformance::overrides();
        let key = "matching.longpollexpirationinterval";
        IDLE_POLLS_WAIT
            .scope((), async {
                for (seconds, waited) in [(10, 10), (3, 3), (24, 22)] {
                    registry
                        .set(
                            key,
                            tokeira_conformance::OverrideValue::Duration(
                                std::time::Duration::from_secs(seconds),
                            ),
                        )
                        .unwrap();
                    assert_idle_task_polls(&[(0.5, "90S", waited)]).await;
                }
                assert_idle_task_polls(&[(0.5, "15S", 14)]).await;
                let scoped = r#"[{"Constraints":{"Namespace":"other"},"Value":1000000000},
                              {"Constraints":{"Namespace":"default"},"Value":10000000000}]"#;
                registry
                    .set(key, tokeira_conformance::OverrideValue::Json(scoped.into()))
                    .unwrap();
                assert_idle_task_polls(&[(0.9, "90S", 10)]).await;
                registry.clear(key);
                assert_idle_task_polls(&[(0.5, "90S", 55)]).await;
            })
            .await;
    }

    async fn assert_idle_task_polls(cases: &[(f64, &str, u64)]) {
        for &(draw, timeout, waited) in cases {
            let (grpc, _broker) = nexus_test_service_with_gate(
                Arc::new(PollNoneRuntime),
                crate::nexus_http::NexusHttpWaiterRegistry::default(),
                Arc::new(LocalOnlyRouter),
                LongPollGate::new(None).with_pinned_poll_jitter(draw),
            );
            let waited = std::time::Duration::from_secs(waited);

            let started = tokio::time::Instant::now();
            let workflow = grpc
                .poll_workflow_task_queue(with_grpc_timeout(
                    workflowservice::PollWorkflowTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: named_task_queue(Some("queue")),
                        identity: "worker".to_owned(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect("an idle workflow poll answers empty")
                .into_inner();
            assert!(workflow.task_token.is_empty());
            assert_eq!(started.elapsed(), waited, "workflow {draw} {timeout}");

            let started = tokio::time::Instant::now();
            let activity = grpc
                .poll_activity_task_queue(with_grpc_timeout(
                    workflowservice::PollActivityTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: named_task_queue(Some("queue")),
                        identity: "worker".to_owned(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect("an idle activity poll answers empty")
                .into_inner();
            assert!(activity.task_token.is_empty());
            assert_eq!(started.elapsed(), waited, "activity {draw} {timeout}");

            let started = tokio::time::Instant::now();
            let nexus = grpc
                .poll_nexus_task_queue(with_grpc_timeout(
                    workflowservice::PollNexusTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: named_task_queue(Some("queue")),
                        identity: "worker".to_owned(),
                        ..Default::default()
                    },
                    timeout,
                ))
                .await
                .expect("an idle Nexus poll answers empty")
                .into_inner();
            assert!(nexus.task_token.is_empty());
            assert_eq!(started.elapsed(), waited, "nexus {draw} {timeout}");
        }
    }

    // Without a pinned draw, an idle 70-second poll ends within the ten seconds before
    // the minute (`service/matching/matching_engine.go:75-82, 3036-3049 @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn an_idle_task_poll_ends_between_fifty_and_sixty_seconds() {
        IDLE_POLLS_WAIT
            .scope((), async {
                let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
                for _ in 0..16 {
                    let started = tokio::time::Instant::now();
                    grpc.poll_workflow_task_queue(with_grpc_timeout(
                        workflowservice::PollWorkflowTaskQueueRequest {
                            namespace: "default".to_owned(),
                            task_queue: named_task_queue(Some("queue")),
                            identity: "worker".to_owned(),
                            ..Default::default()
                        },
                        "70S",
                    ))
                    .await
                    .expect("an idle workflow poll answers empty");
                    let waited = started.elapsed();
                    assert!(
                        waited > std::time::Duration::from_secs(50)
                            && waited <= std::time::Duration::from_secs(60),
                        "{waited:?}"
                    );
                }
            })
            .await;
    }

    // A Nexus poll with under two seconds left is refused before it records the worker
    // heartbeats it carries (`service/frontend/workflow_handler.go:6287 @ v1.32.0`).
    #[tokio::test(start_paused = true)]
    async fn poll_nexus_task_queue_with_under_two_seconds_left_is_refused() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));

        let error = grpc
            .poll_nexus_task_queue(with_grpc_timeout(
                workflowservice::PollNexusTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "nexus-q".to_owned(),
                            ..Default::default()
                        },
                    ),
                    identity: "worker".to_owned(),
                    worker_heartbeat: vec![test_worker_heartbeat("nexus-worker")],
                    ..Default::default()
                },
                "1999m",
            ))
            .await
            .expect_err("a Nexus poll with under two seconds left is refused");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(error.message(), "Context timeout is too short.");
        let stored = grpc
            .inner
            .heartbeat_store()
            .get_worker(
                &tokeira_types::DEFAULT_NAMESPACE_ID,
                &WorkerInstanceKey("nexus-worker".to_owned()),
            )
            .expect("heartbeat store read should succeed");
        assert!(stored.is_none(), "a refused poll records no heartbeat");
    }

    fn nexus_poll_request(timeout: &str) -> Request<workflowservice::PollNexusTaskQueueRequest> {
        with_grpc_timeout(
            workflowservice::PollNexusTaskQueueRequest {
                namespace: "default".to_owned(),
                task_queue: Some(
                    tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                        name: "nexus-q".to_owned(),
                        ..Default::default()
                    },
                ),
                identity: "worker".to_owned(),
                ..Default::default()
            },
            timeout,
        )
    }

    // A Nexus poll waits until a second before its caller's deadline, like every task
    // poll (`pollTask`, `service/matching/matching_engine.go:3021-3050 @ v1.32.0`), so an
    // idle queue answers it empty before the caller gives up on it.
    #[tokio::test(start_paused = true)]
    async fn poll_nexus_task_queue_answers_empty_a_second_before_the_callers_deadline() {
        let (grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let started = tokio::time::Instant::now();

        let response = grpc
            .poll_nexus_task_queue(nexus_poll_request("5S"))
            .await
            .expect("an idle queue answers empty")
            .into_inner();

        assert_eq!(started.elapsed(), std::time::Duration::from_secs(4));
        assert_eq!(
            response,
            workflowservice::PollNexusTaskQueueResponse::default()
        );
    }

    // Routing can leave an admitted Nexus poll with no more than the tail room. It then
    // answers empty without taking queued work (`contextNearDeadline`,
    // `service/frontend/workflow_handler.go:6333 @ v1.32.0`), and the task waits for a
    // poll with time to spare.
    #[tokio::test(start_paused = true)]
    async fn poll_nexus_task_queue_near_its_deadline_after_admission_answers_empty_at_once() {
        let (grpc, broker) = nexus_test_service_with_router(
            Arc::new(PollNoneRuntime),
            crate::nexus_http::NexusHttpWaiterRegistry::default(),
            Arc::new(SlowTaskQueueRouter {
                delay: std::time::Duration::from_secs(2),
            }),
        );
        broker
            .publish(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                TaskQueueName("nexus-q".to_owned()),
                NexusTask {
                    header: Default::default(),
                    token: NexusTaskToken {
                        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
                        task_queue: "nexus-q".to_owned(),
                        task_id: Uuid::from_u128(11).to_string(),
                    },
                    request: NexusTaskRequest::StartOperation {
                        endpoint: "endpoint".to_owned(),
                        service: "svc".to_owned(),
                        operation: "op".to_owned(),
                        request_id: "req-1".to_owned(),
                        payload: None,
                        scheduled_time: Some(OffsetDateTime::UNIX_EPOCH),
                        callback_url: None,
                        callback_token: None,
                    },
                    origin: tokeira_runtime::NexusQueueKey::unversioned(
                        tokeira_types::DEFAULT_NAMESPACE_ID,
                        TaskQueueName("nexus-q".to_owned()),
                    )
                    .worker_task_origin(),
                },
            )
            .await;
        let started = tokio::time::Instant::now();

        let near = grpc
            .poll_nexus_task_queue(nexus_poll_request("3S"))
            .await
            .expect("an empty answer is a success, not a deadline error")
            .into_inner();

        assert_eq!(started.elapsed(), std::time::Duration::from_secs(2));
        assert_eq!(near, workflowservice::PollNexusTaskQueueResponse::default());
        let spare = grpc
            .poll_nexus_task_queue(nexus_poll_request("10S"))
            .await
            .expect("a poll with time to spare takes the queued task")
            .into_inner();
        assert!(!spare.task_token.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn poll_nexus_task_queue_ignores_piggyback_store_failure() {
        // Feature: worker-heartbeat-observability, Property 13: observation
        // failure cannot fail the Nexus delivery long poll.
        let (mut grpc, _broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        grpc.inner = grpc
            .inner
            .clone()
            .with_heartbeat_store(Arc::new(FailingHeartbeatStore));

        let task = tokio::spawn(async move {
            grpc.poll_nexus_task_queue(with_grpc_timeout(
                workflowservice::PollNexusTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: "nexus-q".to_owned(),
                            ..Default::default()
                        },
                    ),
                    identity: "worker".to_owned(),
                    worker_heartbeat: vec![test_worker_heartbeat("nexus-worker")],
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .expect("heartbeat-store failure must not fail the poll")
            .into_inner()
        });

        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        let response = task.await.expect("poll task should join");
        assert!(response.task_token.is_empty());
        assert!(response.request.is_none());
    }

    #[tokio::test]
    async fn poll_nexus_task_queue_wakes_on_publish() {
        let (grpc, broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let mut heartbeat = test_worker_heartbeat("nexus-worker");
        heartbeat.task_queue = "temporal-sys-nexus".to_owned();
        heartbeat.total_sticky_cache_hit = 55;

        let task = tokio::spawn({
            let grpc = grpc.clone();
            let heartbeat = heartbeat.clone();
            async move {
                grpc.poll_nexus_task_queue(with_grpc_timeout(
                    workflowservice::PollNexusTaskQueueRequest {
                        namespace: "default".to_string(),
                        task_queue: Some(
                            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                                name: "nexus-q".to_string(),
                                ..Default::default()
                            },
                        ),
                        identity: "worker".to_string(),
                        worker_heartbeat: vec![heartbeat],
                        ..Default::default()
                    },
                    "70S",
                ))
                .await
                .expect("poll should succeed")
                .into_inner()
            }
        });

        tokio::task::yield_now().await;
        broker
            .publish(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                TaskQueueName("nexus-q".to_string()),
                NexusTask {
                    header: [
                        ("x-tenant".into(), "acme".into()),
                        ("operation-timeout".into(), "2500ms".into()),
                        ("request-timeout".into(), "1.5s".into()),
                    ]
                    .into(),
                    token: NexusTaskToken {
                        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
                        task_queue: "nexus-q".to_string(),
                        task_id: Uuid::from_u128(7).to_string(),
                    },
                    request: NexusTaskRequest::StartOperation {
                        endpoint: "endpoint".to_string(),
                        service: "svc".to_string(),
                        operation: "op".to_string(),
                        request_id: "req-1".to_string(),
                        payload: None,
                        scheduled_time: Some(OffsetDateTime::UNIX_EPOCH),
                        callback_url: None,
                        callback_token: None,
                    },
                    origin: tokeira_runtime::NexusQueueKey::unversioned(
                        tokeira_types::DEFAULT_NAMESPACE_ID,
                        TaskQueueName("nexus-q".to_string()),
                    )
                    .worker_task_origin(),
                },
            )
            .await;

        let response = task.await.expect("join");
        assert!(!response.task_token.is_empty());
        let request = response.request.expect("request");
        assert_eq!(request.header["x-tenant"], "acme");
        assert_eq!(request.header["operation-timeout"], "2500ms");
        assert_eq!(request.header["request-timeout"], "1.5s");
        match request.variant.expect("variant") {
            nexus_v1::request::Variant::StartOperation(start) => {
                assert_eq!(start.service, "svc");
                assert_eq!(start.operation, "op");
                assert_eq!(start.request_id, "req-1");
            }
            other => panic!("unexpected nexus request variant: {other:?}"),
        }
        let stored = grpc
            .inner
            .heartbeat_store()
            .get_worker(
                &tokeira_types::DEFAULT_NAMESPACE_ID,
                &WorkerInstanceKey("nexus-worker".to_owned()),
            )
            .expect("heartbeat store read should succeed")
            .expect("Nexus poll should record its piggyback heartbeat");
        assert!(stored.system_worker);
        assert_eq!(
            worker_heartbeat::worker_heartbeat_to_proto(&stored)
                .expect("stored Nexus heartbeat should decode")
                .total_sticky_cache_hit,
            55
        );
    }

    #[tokio::test]
    async fn respond_nexus_task_completed_rejects_empty_task_token() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));

        let error = grpc
            .respond_nexus_task_completed(Request::new(
                workflowservice::RespondNexusTaskCompletedRequest {
                    namespace: "default".to_string(),
                    task_token: Vec::new(),
                    response: Some(nexus_v1::Response {
                        variant: Some(nexus_v1::response::Variant::CancelOperation(
                            nexus_v1::CancelOperationResponse {},
                        )),
                    }),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("empty token should fail");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Task token not set on request.");
    }

    #[tokio::test]
    async fn respond_nexus_task_completed_does_not_invent_missing_response_validation() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));

        let token = NexusTaskToken {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
            task_queue: "nexus-q".to_string(),
            task_id: Uuid::new_v4().to_string(),
        }
        .encode()
        .expect("token");
        let error = grpc
            .respond_nexus_task_completed(Request::new(
                workflowservice::RespondNexusTaskCompletedRequest {
                    namespace: "default".to_string(),
                    task_token: token,
                    response: None,
                    ..Default::default()
                },
            ))
            .await
            .expect_err("unknown delivery should fail after response admission");
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(error.message(), "Nexus task not found or already expired");
    }

    #[tokio::test]
    async fn respond_nexus_task_completed_rejects_malformed_task_token() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));

        let error = grpc
            .respond_nexus_task_completed(Request::new(
                workflowservice::RespondNexusTaskCompletedRequest {
                    namespace: "default".to_string(),
                    task_token: b"not-json".to_vec(),
                    response: Some(nexus_v1::Response {
                        variant: Some(nexus_v1::response::Variant::CancelOperation(
                            nexus_v1::CancelOperationResponse {},
                        )),
                    }),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("malformed token should fail");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Error deserializing task token.");
    }

    #[tokio::test]
    async fn respond_nexus_task_completed_rejects_invalid_token_fields_exactly() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));

        for (token, expected) in [
            (
                NexusTaskToken {
                    namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
                    task_queue: String::new(),
                    task_id: Uuid::new_v4().to_string(),
                },
                "Invalid TaskToken.",
            ),
            (
                NexusTaskToken {
                    namespace_id: String::new(),
                    task_queue: "nexus-q".to_string(),
                    task_id: Uuid::new_v4().to_string(),
                },
                "Namespace not set on request.",
            ),
        ] {
            let error = grpc
                .respond_nexus_task_completed(Request::new(
                    workflowservice::RespondNexusTaskCompletedRequest {
                        namespace: "default".to_string(),
                        task_token: token.encode().expect("token"),
                        response: Some(nexus_v1::Response::default()),
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("invalid token fields must fail");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), expected);
        }
    }

    #[tokio::test]
    async fn poll_nexus_task_queue_routes_by_exact_deployment_version() {
        let (grpc, broker) = nexus_test_service(Arc::new(PollNoneRuntime));
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let task_queue = TaskQueueName("versioned-nexus".to_owned());
        let queue_key = NexusQueueKey {
            namespace_id,
            task_queue: task_queue.clone(),
            deployment: Some(tokeira_types::DeploymentId("payments".to_owned())),
            build_id: Some(tokeira_types::BuildId("build-a".to_owned())),
        };
        broker
            .publish_workflow_versioned(
                queue_key,
                RunKey::new(),
                "operation".to_owned(),
                7,
                Default::default(),
                NexusTaskRequest::CancelOperation {
                    endpoint: "endpoint".to_owned(),
                    service: "service".to_owned(),
                    operation: "cancel".to_owned(),
                    operation_id: "operation".to_owned(),
                    operation_token: "token".to_owned(),
                },
            )
            .await;

        assert!(
            broker
                .poll(namespace_id, task_queue.clone(), std::time::Duration::ZERO)
                .await
                .is_none(),
            "unversioned poll must not consume exact-version work"
        );
        let response = grpc
            .poll_nexus_task_queue(with_grpc_timeout(
                workflowservice::PollNexusTaskQueueRequest {
                    namespace: "default".to_owned(),
                    task_queue: Some(
                        tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueue {
                            name: task_queue.0,
                            ..Default::default()
                        },
                    ),
                    identity: "worker".to_owned(),
                    deployment_options: Some(WorkerDeploymentOptions {
                        worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
                        deployment_name: "payments".to_owned(),
                        build_id: "build-a".to_owned(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "70S",
            ))
            .await
            .expect("versioned Nexus poll")
            .into_inner();
        assert!(!response.task_token.is_empty());
        assert!(response.request.is_some());
    }

    #[tokio::test]
    async fn respond_nexus_task_methods_reject_token_namespace_mismatch_before_delivery_lookup() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));
        let token = NexusTaskToken {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
            task_queue: "nexus-q".to_string(),
            task_id: Uuid::new_v4().to_string(),
        }
        .encode()
        .expect("token");

        let completed = grpc
            .respond_nexus_task_completed(Request::new(
                workflowservice::RespondNexusTaskCompletedRequest {
                    namespace: "external".to_string(),
                    task_token: token.clone(),
                    response: Some(nexus_v1::Response::default()),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("token namespace must win");
        assert_eq!(completed.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            completed.message(),
            "Operation requested with a token from a different namespace."
        );

        let failed = grpc
            .respond_nexus_task_failed(Request::new(
                workflowservice::RespondNexusTaskFailedRequest {
                    namespace: "external".to_string(),
                    task_token: token,
                    error: Some(nexus_v1::HandlerError::default()),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("token namespace must win");
        assert_eq!(failed.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            failed.message(),
            "Operation requested with a token from a different namespace."
        );
    }

    #[tokio::test]
    async fn nexus_operation_token_follows_decoding_and_precedes_task_field_checks() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));
        let readable = NexusTaskToken {
            task_queue: String::new(),
            task_id: "task".into(),
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
        }
        .encode()
        .unwrap();
        for (task_token, expected) in [
            (b"not-protobuf".to_vec(), "Error deserializing task token."),
            (
                readable,
                "operation token length exceeds allowed limit (8000/4096)",
            ),
        ] {
            let operation_token = "long".repeat(2_000);
            let error = grpc
                .respond_nexus_task_completed(Request::new(
                    workflowservice::RespondNexusTaskCompletedRequest {
                        namespace: "default".to_string(),
                        task_token,
                        response: Some(nexus_v1::Response {
                            variant: Some(nexus_v1::response::Variant::StartOperation(
                                nexus_v1::StartOperationResponse {
                                    variant: Some(
                                        nexus_v1::start_operation_response::Variant::AsyncSuccess(
                                            nexus_v1::start_operation_response::Async {
                                                operation_token,
                                                ..Default::default()
                                            },
                                        ),
                                    ),
                                },
                            )),
                        }),
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("combined invalid task and operation tokens");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(error.message(), expected);
        }
    }

    #[tokio::test]
    async fn respond_nexus_task_methods_validate_failure_shapes_before_consumption() {
        let (grpc, broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));
        let token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
        let decoded = NexusTaskToken::decode(&token).expect("token");

        let completed = grpc
            .respond_nexus_task_completed(Request::new(
                workflowservice::RespondNexusTaskCompletedRequest {
                    namespace: "default".to_string(),
                    task_token: token.clone(),
                    response: Some(nexus_v1::Response {
                        variant: Some(nexus_v1::response::Variant::StartOperation(
                            nexus_v1::StartOperationResponse {
                                variant: Some(
                                    nexus_v1::start_operation_response::Variant::OperationError(
                                        nexus_v1::UnsuccessfulOperationError {
                                            operation_state: "failed".to_string(),
                                            failure: Some(nexus_v1::Failure {
                                                details: b"not valid JSON".to_vec(),
                                                ..Default::default()
                                            }),
                                        },
                                    ),
                                ),
                            },
                        )),
                    }),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("invalid operation failure details must fail");
        assert_eq!(completed.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            completed.message(),
            "failure details must be JSON serializable"
        );
        assert!(
            broker.consume(&decoded.task_id).await.is_some(),
            "frontend validation must leave the private delivery route outstanding"
        );

        let failed_token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
        let failed = grpc
            .respond_nexus_task_failed(Request::new(
                workflowservice::RespondNexusTaskFailedRequest {
                    namespace: "default".to_string(),
                    task_token: failed_token,
                    error: Some(nexus_v1::HandlerError {
                        failure: Some(nexus_v1::Failure {
                            details: b"not valid JSON".to_vec(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("invalid handler failure details must fail");
        assert_eq!(failed.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            failed.message(),
            "failure details must be JSON serializable"
        );

        let modern_token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
        let modern = grpc
            .respond_nexus_task_failed(Request::new(
                workflowservice::RespondNexusTaskFailedRequest {
                    namespace: "default".to_string(),
                    task_token: modern_token,
                    failure: Some(tokeira_proto::failure::Failure::default()),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("modern failures require NexusHandlerFailureInfo");
        assert_eq!(modern.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            modern.message(),
            "request Failure must contain error or failure with NexusHandlerFailureInfo"
        );
    }

    // Feature: edge-nexus-task-transport, Property 5: any invalid JSON failure
    // is rejected before the worker's private delivery correlation is consumed.
    proptest! {
        // Feature: v132-nexus, Property 9: standalone refusal
        // After authorization, namespace errors precede the gate even for malformed operations.
        #[test]
        fn standalone_nexus_refusal(
            namespace in prop_oneof![Just("default"), Just("external"), Just(""), Just("unknown")],
            input in ".{0,64}",
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async move {
                let (grpc, _) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));
                let errors = [
                    grpc.start_nexus_operation_execution(Request::new(workflowservice::StartNexusOperationExecutionRequest {
                        namespace: namespace.into(), operation_id: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                    grpc.describe_nexus_operation_execution(Request::new(workflowservice::DescribeNexusOperationExecutionRequest {
                        namespace: namespace.into(), operation_id: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                    grpc.poll_nexus_operation_execution(Request::new(workflowservice::PollNexusOperationExecutionRequest {
                        namespace: namespace.into(), operation_id: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                    grpc.list_nexus_operation_executions(Request::new(workflowservice::ListNexusOperationExecutionsRequest {
                        namespace: namespace.into(), query: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                    grpc.count_nexus_operation_executions(Request::new(workflowservice::CountNexusOperationExecutionsRequest {
                        namespace: namespace.into(), query: input.clone(),
                    })).await.unwrap_err(),
                    grpc.request_cancel_nexus_operation_execution(Request::new(workflowservice::RequestCancelNexusOperationExecutionRequest {
                        namespace: namespace.into(), operation_id: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                    grpc.terminate_nexus_operation_execution(Request::new(workflowservice::TerminateNexusOperationExecutionRequest {
                        namespace: namespace.into(), operation_id: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                    grpc.delete_nexus_operation_execution(Request::new(workflowservice::DeleteNexusOperationExecutionRequest {
                        namespace: namespace.into(), operation_id: input.clone(), ..Default::default()
                    })).await.unwrap_err(),
                ];
                for error in errors {
                    match namespace {
                        "" => {
                            prop_assert_eq!(error.code(), tonic::Code::InvalidArgument);
                            prop_assert_eq!(error.message(), "Namespace is empty.");
                        }
                        "unknown" => {
                            prop_assert_eq!(error.code(), tonic::Code::NotFound);
                            prop_assert_eq!(error.message(), "Namespace unknown is not found.");
                        }
                        _ => {
                            prop_assert_eq!(error.code(), tonic::Code::Unimplemented);
                            prop_assert_eq!(error.message(), "Standalone Nexus operation is disabled");
                        }
                    }
                }
                Ok(())
            })?;
        }

        #[test]
        fn property_nexus_validation_precedes_correlation_consumption(
            details in proptest::collection::vec(any::<u8>(), 1..64)
                .prop_filter("details must not be valid JSON", |value| {
                    serde_json::from_slice::<serde_json::Value>(value).is_err()
                }),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime");
            runtime.block_on(async move {
                let (grpc, broker) =
                    nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));
                let token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
                let decoded = NexusTaskToken::decode(&token).expect("token");
                let error = grpc
                    .respond_nexus_task_completed(Request::new(
                        workflowservice::RespondNexusTaskCompletedRequest {
                            namespace: "default".to_string(),
                            task_token: token,
                            response: Some(nexus_v1::Response {
                                variant: Some(nexus_v1::response::Variant::StartOperation(
                                    nexus_v1::StartOperationResponse {
                                        variant: Some(
                                            nexus_v1::start_operation_response::Variant::OperationError(
                                                nexus_v1::UnsuccessfulOperationError {
                                                    operation_state: "failed".to_string(),
                                                    failure: Some(nexus_v1::Failure {
                                                        details,
                                                        ..Default::default()
                                                    }),
                                                },
                                            ),
                                        ),
                                    },
                                )),
                            }),
                            ..Default::default()
                        },
                    ))
                    .await
                    .expect_err("invalid details must fail");
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
                assert_eq!(
                    error.message(),
                    "failure details must be JSON serializable"
                );
                assert!(broker.consume(&decoded.task_id).await.is_some());
            });
        }
    }

    #[tokio::test]
    async fn nexus_worker_errors_record_only_frontend_and_client_attempts() {
        for handler in [false, true] {
            for (kind, details, message) in [
                (
                    "nexus.HandlerError",
                    r#"{"type":1}"#,
                    Some(
                        "failed to deserialize HandlerError: json: cannot unmarshal number into Go struct field serializedHandlerError.type of type string",
                    ),
                ),
                (
                    "nexus.OperationError",
                    "[]",
                    Some(
                        "failed to deserialize OperationError: json: cannot unmarshal array into Go value of type nexusrpc.serializedOperationError",
                    ),
                ),
                ("other", "not-json", Some("")),
                ("nexus.HandlerError", r#"{"encodedAttributes":"!"}"#, None),
                ("temporal.api.failure.v1.Failure", r#"{"message":1}"#, None),
            ] {
                let runtime = Arc::new(NexusRecordingRuntime::new(true));
                let (grpc, broker) = nexus_test_service(runtime.clone());
                let token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
                let failure = Some(nexus_v1::Failure {
                    cause: Some(Box::new(nexus_v1::Failure {
                        metadata: [("type".into(), kind.into())].into(),
                        details: details.as_bytes().to_vec(),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
                if handler {
                    grpc.respond_nexus_task_failed(Request::new(
                        workflowservice::RespondNexusTaskFailedRequest {
                            namespace: "default".into(),
                            task_token: token,
                            error: Some(nexus_v1::HandlerError {
                                error_type: "BAD_REQUEST".into(),
                                failure,
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    ))
                    .await
                    .unwrap();
                } else {
                    let error = nexus_v1::UnsuccessfulOperationError {
                        operation_state: "failed".into(),
                        failure,
                    };
                    let start = nexus_v1::StartOperationResponse {
                        variant: Some(nexus_v1::start_operation_response::Variant::OperationError(
                            error,
                        )),
                    };
                    grpc.respond_nexus_task_completed(Request::new(
                        workflowservice::RespondNexusTaskCompletedRequest {
                            namespace: "default".into(),
                            task_token: token,
                            response: Some(nexus_v1::Response {
                                variant: Some(nexus_v1::response::Variant::StartOperation(start)),
                            }),
                            ..Default::default()
                        },
                    ))
                    .await
                    .unwrap();
                }
                let recorded = runtime.recorded();
                let Some(message) = message else {
                    assert!(recorded.is_empty());
                    continue;
                };
                let NexusResolution::AttemptFailed {
                    failure,
                    completed_at,
                    next_attempt_at,
                } = &recorded[0].3
                else {
                    panic!()
                };
                assert!((*next_attempt_at - *completed_at).whole_milliseconds() >= 800);
                let failure = tokeira_proto::conversions::common::payload_to_failure(failure);
                assert!(failure.cause.is_none());
                if message.is_empty() {
                    assert!(failure.message.is_empty());
                    assert!(
                        matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::NexusHandlerFailureInfo(info)) if info.r#type == "INTERNAL" && info.retry_behavior == 0)
                    );
                } else {
                    let prefix = if handler {
                        "failed to convert Failure to error: "
                    } else {
                        ""
                    };
                    assert_eq!(failure.message, format!("{prefix}{message}"));
                    assert!(
                        matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "CallError" && !info.non_retryable)
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn nexus_worker_replies_acknowledge_conversion_errors_and_keep_sdk_bytes_at_limit() {
        for handler_error in [false, true] {
            let runtime = Arc::new(NexusRecordingRuntime::new(true));
            let (grpc, broker) = nexus_test_service(runtime.clone());
            for depth in [91, 90] {
                let mut cause = nexus_v1::Failure {
                    metadata: [("type".into(), "other".into())].into(),
                    details: br#"{"z": 1.00, "a": "<>&\"&"}"#.to_vec(),
                    cause: Some(Box::new(nexus_v1::Failure {
                        message: "inner<&>".into(),
                        details: b"null".to_vec(),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                for _ in 2..depth {
                    cause = nexus_v1::Failure {
                        cause: Some(Box::new(cause)),
                        ..Default::default()
                    };
                }
                let token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
                let decoded = NexusTaskToken::decode(&token).unwrap();
                if handler_error {
                    grpc.respond_nexus_task_failed(Request::new(
                        workflowservice::RespondNexusTaskFailedRequest {
                            namespace: "default".into(),
                            task_token: token,
                            error: Some(nexus_v1::HandlerError {
                                error_type: "BAD_REQUEST".into(),
                                failure: Some(cause),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    ))
                    .await
                    .unwrap();
                } else {
                    let error = nexus_v1::UnsuccessfulOperationError {
                        operation_state: "failed".into(),
                        failure: Some(cause),
                    };
                    let start = nexus_v1::StartOperationResponse {
                        variant: Some(nexus_v1::start_operation_response::Variant::OperationError(
                            error,
                        )),
                    };
                    grpc.respond_nexus_task_completed(Request::new(
                        workflowservice::RespondNexusTaskCompletedRequest {
                            namespace: "default".into(),
                            task_token: token,
                            response: Some(nexus_v1::Response {
                                variant: Some(nexus_v1::response::Variant::StartOperation(start)),
                            }),
                            ..Default::default()
                        },
                    ))
                    .await
                    .unwrap();
                }
                assert!(broker.consume(&decoded.task_id).await.is_none());
                let recorded = runtime.recorded();
                if depth > 90 {
                    assert!(recorded.is_empty());
                    continue;
                }
                let NexusResolution::Failed { failure } = &recorded[0].3 else {
                    panic!()
                };
                let operation = tokeira_proto::conversions::common::payload_to_failure(failure);
                let mut chain =
                    std::iter::successors(operation.cause.as_deref(), |f| f.cause.as_deref())
                        .skip(usize::from(handler_error));
                assert_eq!(chain.clone().count(), depth);
                let opaque = chain.nth(depth - 2).unwrap();
                let Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(
                    info,
                )) = &opaque.failure_info
                else {
                    panic!()
                };
                assert_eq!(info.details.as_ref().unwrap().payloads[0].data,
                    br#"{"metadata":{"type":"other"},"details":{"z":1.00,"a":"\u003c\u003e\u0026\"\u0026"},"cause":{"message":"inner\u003c\u0026\u003e","details":null}}"#);
            }
        }
    }

    #[tokio::test]
    async fn respond_nexus_task_completed_routes_workflow_correlation_once() {
        let runtime = Arc::new(NexusRecordingRuntime::new(true));
        let (grpc, broker) = nexus_test_service(runtime.clone());
        let run_key = RunKey::new();
        let token = publish_test_workflow_nexus_task(&broker, run_key).await;
        let request = workflowservice::RespondNexusTaskCompletedRequest {
            namespace: "default".to_string(),
            task_token: token.clone(),
            response: Some(nexus_v1::Response {
                variant: Some(nexus_v1::response::Variant::StartOperation(
                    nexus_v1::StartOperationResponse {
                        variant: Some(nexus_v1::start_operation_response::Variant::SyncSuccess(
                            nexus_v1::start_operation_response::Sync::default(),
                        )),
                    },
                )),
            }),
            ..Default::default()
        };

        grpc.respond_nexus_task_completed(Request::new(request.clone()))
            .await
            .expect("known workflow correlation must route");
        let recorded = runtime.recorded();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, run_key);
        assert_eq!(recorded[0].1, "op-1");
        assert_eq!(recorded[0].2, 1);
        assert!(matches!(recorded[0].3, NexusResolution::Completed { .. }));

        let repeated = grpc
            .respond_nexus_task_completed(Request::new(request))
            .await
            .expect_err("delivery correlation is single-use");
        assert_eq!(repeated.code(), tonic::Code::NotFound);
        assert_eq!(
            repeated.message(),
            "Nexus task not found or already expired"
        );
    }

    #[tokio::test]
    async fn respond_nexus_task_completed_routes_http_correlation_only_to_edge_waiter() {
        let waiters = crate::nexus_http::NexusHttpWaiterRegistry::default();
        let mut waiter = waiters.register();
        let runtime = Arc::new(NexusRecordingRuntime::new(true));
        let (grpc, broker) = nexus_test_service_with_waiters(runtime.clone(), waiters);
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let task_queue = TaskQueueName("nexus-q".to_string());
        let _lease = broker
            .publish_http(
                namespace_id,
                task_queue.clone(),
                waiter.id().to_string(),
                NexusTaskRequest::Http(NexusHttpTaskRequest {
                    header: BTreeMap::new(),
                    scheduled_time: OffsetDateTime::UNIX_EPOCH,
                    temporal_failure_responses: false,
                    endpoint: String::new(),
                    dispatch_deadline: OffsetDateTime::UNIX_EPOCH,
                    variant: NexusHttpTaskRequestVariant::CancelOperation {
                        service: "svc".to_string(),
                        operation: "op".to_string(),
                        operation_id: "worker-token".to_string(),
                        operation_token: "worker-token".to_string(),
                    },
                }),
            )
            .await
            .unwrap();
        let task = broker
            .poll(namespace_id, task_queue, std::time::Duration::ZERO)
            .await
            .expect("published HTTP task");
        let response = nexus_v1::Response {
            variant: Some(nexus_v1::response::Variant::CancelOperation(
                nexus_v1::CancelOperationResponse {},
            )),
        };

        grpc.respond_nexus_task_completed(Request::new(
            workflowservice::RespondNexusTaskCompletedRequest {
                namespace: "default".to_string(),
                task_token: task.token.encode().expect("token"),
                response: Some(response.clone()),
                ..Default::default()
            },
        ))
        .await
        .expect("HTTP correlation must be acknowledged");

        assert_eq!(
            waiter.outcome().await.expect("waiter outcome"),
            crate::nexus_http::NexusHttpWorkerOutcome::Completed(response)
        );
        assert!(
            runtime.recorded().is_empty(),
            "caller-facing delivery must not touch workflow state"
        );
    }

    #[tokio::test]
    async fn missing_start_outcome_records_internal_attempt_without_resolving() {
        for variant in [
            None,
            Some(nexus_v1::response::Variant::StartOperation(
                Default::default(),
            )),
            Some(nexus_v1::response::Variant::CancelOperation(
                Default::default(),
            )),
        ] {
            let runtime = Arc::new(NexusRecordingRuntime::new(true));
            let (grpc, broker) = nexus_test_service(runtime.clone());
            let token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
            grpc.respond_nexus_task_completed(Request::new(
                workflowservice::RespondNexusTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token: token,
                    response: Some(nexus_v1::Response { variant }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
            let NexusResolution::AttemptFailed { failure, .. } = &runtime.recorded()[0].3 else {
                panic!()
            };
            let failure = tokeira_proto::conversions::common::payload_to_failure(failure);
            assert_eq!(failure.message, "empty outcome");
            assert!(
                matches!(failure.failure_info, Some(tokeira_proto::failure::failure::FailureInfo::NexusHandlerFailureInfo(info)) if info.r#type == "INTERNAL")
            );
        }
    }

    #[tokio::test]
    async fn respond_nexus_task_failed_rejects_empty_task_token() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));

        let error = grpc
            .respond_nexus_task_failed(Request::new(
                workflowservice::RespondNexusTaskFailedRequest {
                    namespace: "default".to_string(),
                    task_token: Vec::new(),
                    error: Some(nexus_v1::HandlerError {
                        error_type: "Handler".to_string(),
                        failure: None,
                        retry_behavior: 0,
                    }),
                    ..Default::default()
                },
            ))
            .await
            .expect_err("empty token should fail");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Task token not set on request.");
    }

    #[tokio::test]
    async fn respond_nexus_task_failed_rejects_missing_error() {
        let (grpc, _broker) = nexus_test_service(Arc::new(NexusRecordingRuntime::new(true)));

        let token = NexusTaskToken {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
            task_queue: "nexus-q".to_string(),
            task_id: Uuid::new_v4().to_string(),
        }
        .encode()
        .expect("token");
        let error = grpc
            .respond_nexus_task_failed(Request::new(
                workflowservice::RespondNexusTaskFailedRequest {
                    namespace: "default".to_string(),
                    task_token: token,
                    error: None,
                    ..Default::default()
                },
            ))
            .await
            .expect_err("missing error should fail");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn respond_nexus_task_failed_kernel_rejection_returns_success() {
        let runtime = Arc::new(NexusRecordingRuntime::new(false));
        let (grpc, broker) = nexus_test_service(runtime.clone());

        let token = publish_test_workflow_nexus_task(&broker, RunKey::new()).await;
        grpc.respond_nexus_task_failed(Request::new(
            workflowservice::RespondNexusTaskFailedRequest {
                namespace: "default".to_string(),
                task_token: token,
                error: Some(nexus_v1::HandlerError {
                    error_type: "Handler".to_string(),
                    failure: None,
                    retry_behavior: 0,
                }),
                ..Default::default()
            },
        ))
        .await
        .expect("kernel rejection should be swallowed");

        assert_eq!(runtime.recorded().len(), 1);
    }

    async fn enqueue_test_workflow_nexus_task(broker: &NexusTaskBroker, run_key: RunKey) {
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let task_queue = TaskQueueName("nexus-q".to_string());
        broker
            .publish_workflow(
                namespace_id,
                task_queue,
                run_key,
                "op-1".to_string(),
                1,
                Default::default(),
                NexusTaskRequest::StartOperation {
                    endpoint: "endpoint".to_string(),
                    service: "svc".to_string(),
                    operation: "op".to_string(),
                    request_id: "op-1".to_string(),
                    payload: None,
                    scheduled_time: Some(OffsetDateTime::UNIX_EPOCH),
                    callback_url: None,
                    callback_token: None,
                },
            )
            .await;
    }

    async fn publish_test_workflow_nexus_task(
        broker: &NexusTaskBroker,
        run_key: RunKey,
    ) -> Vec<u8> {
        enqueue_test_workflow_nexus_task(broker, run_key).await;
        broker
            .poll(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                TaskQueueName("nexus-q".into()),
                std::time::Duration::ZERO,
            )
            .await
            .expect("published task")
            .token
            .encode()
            .expect("token")
    }
}
