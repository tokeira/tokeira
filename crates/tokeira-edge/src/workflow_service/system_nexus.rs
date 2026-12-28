//! Admission and typed translation for the reserved Nexus endpoint. The
//! workflow task owns a bad command. A disabled operation instead refuses the
//! RPC before there is a transition to commit.

use std::collections::BTreeMap;

use async_trait::async_trait;
use prost::Message;
use tokeira_kernel::{
    Link, NexusCommandRefusal, NexusResolution, PendingNexusOperation,
    limits::SYSTEM_NEXUS_ENDPOINT,
};
use tokeira_proto::{
    common::Payload,
    conversions::common::payload_from_domain,
    failure::{Failure, ServerFailureInfo, failure::FailureInfo},
    public::temporal::api::command::v1::{
        Command, ScheduleNexusOperationCommandAttributes as Schedule, command::Attributes,
    },
    workflowservice::SignalWithStartWorkflowExecutionRequest as Request,
};
use tokeira_runtime::{
    NexusEndpointRegistry, OutboundDeliveryOutcome, SystemNexusDelivery, SystemNexusFailure,
    SystemNexusHandler, go_quote::go_quote,
};
use tokeira_types::{NamespaceId, Payloads, RunId, WorkflowTaskToken};
use tonic::{Code, Status};

use super::{WorkerReply, WorkflowService};
use crate::{
    EdgeContext, EdgeError, EdgeResult, RequestId,
    grpc::{
        errors::proto_conversion_status,
        resource_exhausted::{SCOPE_HEADER, SYSTEM_SCOPE},
        translate,
    },
    http_api::decode_nexus_json,
    translate::{nexus::wrap_handler_failure_as_resolution, to_internal::link_to_kernel},
};

const SERVICE: &str = "temporal.api.workflowservice.v1.WorkflowService";
const OPERATION: &str = "SignalWithStartWorkflowExecution";
const DISABLED: &str = "SignalWithStart operation is disabled";

fn enabled() -> bool {
    #[cfg(feature = "conformance")]
    if let Some(value) =
        crate::conformance::overrides::reads().get_bool("history.enableSignalWithStartFromWorkflow")
    {
        return value;
    }
    false
}

// The converter dispatches by encoding, independent of messageType. Nil
// payloads reach the gate before the empty-request check
// (common/sdk/converter.go:11-17, chasm/nexus_operation_processor.go:81-87,
// chasm/lib/workflow/nexus_service.go:79-85 @ v1.32.0).
fn decode(input: Option<&Payload>) -> Result<Option<Request>, String> {
    let Some(payload) = input else {
        return Ok(None);
    };
    let data = payload.data.as_slice();
    match payload.metadata.get("encoding").map(Vec::as_slice) {
        Some(b"binary/null") => Ok(None),
        Some(b"binary/protobuf") => Request::decode(data)
            .map(Some)
            .map_err(|_| "unable to decode: proto: cannot parse invalid wire-format data".into()),
        Some(b"json/plain") => crate::http_api::decode_nexus_plain(
            "temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest",
            data,
        ),
        Some(b"json/protobuf") => {
            if data == b"null" {
                return Ok(None);
            }
            decode_nexus_json(
                "temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest",
                data,
            )
            .map(Some)
        }
        Some(b"binary/plain") => Err(
            "type **workflowservice.SignalWithStartWorkflowExecutionRequest: type is not *[]byte"
                .into(),
        ),
        Some(other) => Err(format!(
            "encoding {}: payload encoding is not supported",
            String::from_utf8_lossy(other)
        )),
        None if payload.metadata.is_empty() => Err("metadata is not set".into()),
        None => Err("payload encoding metadata is not set".into()),
    }
}

fn system_request(attrs: &Schedule, namespace: &str, gate: bool) -> EdgeResult<Request> {
    // Lookup and decoding precede the gate. Only the gate error escapes
    // RespondWorkflowTaskCompleted without a task failure
    // (components/nexusoperations/workflow/commands.go:55-89 and
    // chasm/nexus_operation_processor.go:81-87,151-157,195-200 @ v1.32.0).
    if !attrs.nexus_header.is_empty() {
        return Err(EdgeError::BadRequest("ScheduleNexusOperationCommandAttributes.NexusHeader must be empty when using __temporal_system endpoint".into()));
    }
    if attrs.service != SERVICE {
        return Err(EdgeError::BadRequest(format!(
            "service {} not found",
            go_quote(&attrs.service)
        )));
    }
    if attrs.operation != OPERATION {
        return Err(EdgeError::BadRequest(format!(
            "operation {} not found",
            go_quote(&attrs.operation)
        )));
    }
    let request = decode(attrs.input.as_ref()).map_err(|err| {
        EdgeError::BadRequest(format!(
            "failed to decode input payload: payload item 0: {err}"
        ))
    })?;
    if !gate {
        return Err(EdgeError::Unimplemented(DISABLED.into()));
    }
    let mut request = request.ok_or_else(|| EdgeError::BadRequest("Request is empty".into()))?;
    if !request.namespace.is_empty() && request.namespace != namespace {
        return Err(EdgeError::BadRequest(format!(
            "Namespace in request {} does not match namespace in context {}",
            go_quote(&request.namespace),
            go_quote(namespace)
        )));
    }
    request.namespace = namespace.to_owned();
    if !request.request_id.is_empty() {
        return Err(EdgeError::BadRequest(
            "RequestID should not be set on the request".into(),
        ));
    }
    if !request.links.is_empty() {
        return Err(EdgeError::BadRequest(
            "Links should not be set on the request".into(),
        ));
    }
    translate::validate_signal_with_start_fields(&request)
        .map_err(|err| EdgeError::BadRequest(err.to_string()))?;
    Ok(request)
}

/// The ID of the endpoint that a command names, or why it can't name it. Only an
/// answer from the store that it doesn't exist fails the workflow task. If the store
/// doesn't answer, the call fails and the worker sends its completion again
/// (components/nexusoperations/workflow/commands.go:92-107 @ v1.32.0).
async fn command_endpoint(
    registry: &NexusEndpointRegistry,
    name: &str,
) -> EdgeResult<Result<String, String>> {
    Ok(registry
        .resolve(name)
        .await?
        .map(|endpoint| endpoint.id)
        .ok_or_else(|| format!("endpoint {} not found", go_quote(name))))
}

// The two name limits match the existing frontend ID bound. Header keys
// are measured after lowercasing (components/nexusoperations/config.go:45-59,70-103,
// components/nexusoperations/workflow/commands.go:110-181 @ v1.32.0).
fn shared_refusal(attrs: &Schedule) -> Option<String> {
    for (field, name) in [("Service", &attrs.service), ("Operation", &attrs.operation)] {
        if name.len() > translate::MAX_ID_LENGTH_LIMIT {
            return Some(format!(
                "ScheduleNexusOperationCommandAttributes.{field} exceeds length limit of {}",
                translate::MAX_ID_LENGTH_LIMIT
            ));
        }
    }
    translate::invalid_nexus_duration(attrs)
}

fn header_refusal(attrs: &Schedule) -> Option<String> {
    let mut bytes = 0;
    for (key, value) in &attrs.nexus_header {
        let lower = key.to_lowercase();
        if matches!(
            lower.as_str(),
            "request-timeout"
                | "xdc-redirection"
                | "xdc-redirection-api"
                | "xdc-redirection-source-cell"
                | "caller-name"
                | "caller-type"
                | "call-initiation"
                | "temporal-principal-type"
                | "temporal-principal-name"
        ) {
            return Some(format!(
                "ScheduleNexusOperationCommandAttributes.NexusHeader contains a disallowed header key: {}",
                go_quote(key)
            ));
        }
        bytes += lower.len() + value.len();
    }
    (bytes > translate::CALLBACK_HEADER_MAX_SIZE).then(|| {
        "ScheduleNexusOperationCommandAttributes.NexusHeader exceeds size limit".to_owned()
    })
}

impl WorkflowService {
    pub(crate) fn callback_runtime(&self) -> &dyn super::WorkflowRuntimeApi {
        self.runtime.as_ref()
    }

    /// Admit workflow commands against the node's one registry, so that an endpoint
    /// made or deleted through this node counts for the next completion.
    pub fn with_nexus_registry(mut self, registry: NexusEndpointRegistry) -> Self {
        self.nexus_registry = registry;
        self
    }

    /// The first Nexus command that history refuses. `endpoint_ids` gets the IDs of the
    /// endpoints that the commands before it name, each at its command's index.
    pub(crate) async fn command_registry_refusal(
        &self,
        reply: &WorkerReply<WorkflowTaskToken>,
        commands: &[Command],
        endpoint_ids: &mut BTreeMap<usize, String>,
    ) -> EdgeResult<Option<(usize, NexusCommandRefusal)>> {
        for (index, command) in commands.iter().enumerate() {
            let Some(Attributes::ScheduleNexusOperationCommandAttributes(attrs)) =
                &command.attributes
            else {
                continue;
            };
            if attrs.endpoint == SYSTEM_NEXUS_ENDPOINT {
                let result = async {
                    let request = system_request(attrs, &reply.namespace, enabled())?;
                    if request.search_attributes.is_some() {
                        crate::search_attribute_admission::admit(
                            self.visibility.as_ref(),
                            reply.context.namespace_id()?,
                            &reply.namespace,
                            request.search_attributes.as_ref(),
                        )
                        .await?;
                    }
                    translate::priority_to_edge(request.priority.as_ref())
                        .map_err(|e| EdgeError::BadRequest(e.to_string()))?;
                    // v1.32.0 checks search attributes, priority and links
                    // here, never the override
                    // (chasm/lib/workflow/validator.go:210-219 @ v1.32.0).
                    // Refusing override text that dispatch cannot store is
                    // Tokeira's storage check, so it follows them.
                    translate::versioning_override_to_edge(request.versioning_override)
                        .map_err(|error| EdgeError::BadRequest(error.to_string()))?;
                    Ok(())
                }
                .await;
                match result {
                    Err(EdgeError::BadRequest(message)) => {
                        return Ok(Some((index, NexusCommandRefusal::Attributes(message))));
                    }
                    Err(EdgeError::Unimplemented(message)) => {
                        return Ok(Some((index, NexusCommandRefusal::Disabled(message))));
                    }
                    Err(error) => return Err(error),
                    Ok(()) => {}
                }
            } else {
                match command_endpoint(&self.nexus_registry, &attrs.endpoint).await? {
                    Ok(id) => {
                        endpoint_ids.insert(index, id);
                    }
                    Err(message) => {
                        return Ok(Some((index, NexusCommandRefusal::Attributes(message))));
                    }
                }
            }
            if let Some(message) = shared_refusal(attrs) {
                return Ok(Some((index, NexusCommandRefusal::Attributes(message))));
            }
            if let Some(message) = header_refusal(attrs) {
                return Ok(Some((index, NexusCommandRefusal::Header(message))));
            }
        }
        Ok(None)
    }
}

// History service errors are operation outcomes. Propagating a retryable status
// to the driver would skip attempt accounting and the operation's backoff
// (common/util.go:766-790, components/nexusoperations/executors.go:530-575,1050-1061 @ v1.32.0).
fn service_error(error: EdgeError) -> SystemNexusFailure {
    // Typed service errors can share a status code. Keep the specific name
    // in the failure message (serviceerror/convert.go:108-160 @ API v1.63.5).
    let kind = match &error {
        EdgeError::WorkflowStartRejected { .. } | EdgeError::WorkflowAlreadyStarted { .. } => {
            Some("WorkflowExecutionAlreadyStarted")
        }
        EdgeError::NamespaceInvalidState { .. } => Some("NamespaceInvalidState"),
        EdgeError::NamespaceNotFound(_) => Some("NamespaceNotFound"),
        EdgeError::NamespaceAlreadyExists(_) => Some("NamespaceAlreadyExists"),
        EdgeError::WorkflowNotReady(_) => Some("WorkflowNotReady"),
        _ => None,
    };
    let status = Status::from(error);
    let kind = kind
        .map(str::to_owned)
        .unwrap_or_else(|| match status.code() {
            Code::Cancelled => "Canceled".to_owned(),
            code => format!("{code:?}"),
        });
    // History bounds the error before the executor prefixes its type.
    // This also keeps the typed reply within the peer's 4 KiB response cap
    // (service/history/fx.go:248-257, common/dynamicconfig/constants.go:3561-3564,
    // common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0).
    let limited = crate::grpc::status_limit::limited_message(status.message());
    let text = limited.as_deref().unwrap_or(status.message());
    SystemNexusFailure {
        // The status code alone cannot distinguish system overload from a
        // busy workflow (common/util.go:204-209,338-345 @ v1.32.0).
        system_resource_exhausted: status.code() == Code::ResourceExhausted
            && status
                .metadata()
                .get(SCOPE_HEADER)
                .is_some_and(|scope| scope == SYSTEM_SCOPE),
        code: status.code(),
        message: format!("{kind}: {text}"),
    }
}

fn service_failure(
    identities: &dyn tokeira_types::IdentitySource,
    pending: &PendingNexusOperation,
    error: SystemNexusFailure,
    now: time::OffsetDateTime,
) -> NexusResolution {
    let next = error
        .retryable()
        .then(|| tokeira_runtime::nexus_backoff_at(identities, pending.attempt, now));
    let failure = Failure {
        message: error.message,
        failure_info: Some(FailureInfo::ServerFailureInfo(ServerFailureInfo {
            non_retryable: next.is_none(),
        })),
        ..Default::default()
    };
    if let Some(next_attempt_at) = next {
        return NexusResolution::AttemptFailed {
            completed_at: now,
            failure: tokeira_proto::conversions::common::failure_to_payload(&failure),
            next_attempt_at,
        };
    }
    wrap_handler_failure_as_resolution(
        failure,
        pending.endpoint.clone(),
        pending.service.clone(),
        pending.operation.clone(),
        pending.scheduled_event_id,
    )
}

fn scheduled_request(
    namespace: &str,
    pending: &PendingNexusOperation,
    gate: bool,
) -> EdgeResult<Request> {
    system_request(
        &Schedule {
            service: pending.service.clone(),
            operation: pending.operation.clone(),
            input: pending.input.0.first().map(payload_from_domain),
            ..Default::default()
        },
        namespace,
        gate,
    )
}

fn delivery_refusal(error: EdgeError) -> OutboundDeliveryOutcome {
    match error {
        EdgeError::NotShardOwner { .. } => OutboundDeliveryOutcome::NotOwner,
        // A service Internal remains Internal in the recorded attempt.
        // Only an unavailable owner or transport lacks a service answer
        // (components/nexusoperations/executors.go:529-540,1050-1061 @ v1.32.0).
        error => OutboundDeliveryOutcome::SystemFailure(service_error(error)),
    }
}

#[async_trait]
impl SystemNexusHandler for WorkflowService {
    fn target(
        &self,
        namespace: &str,
        pending: &PendingNexusOperation,
    ) -> Result<tokeira_types::WorkflowId, SystemNexusFailure> {
        scheduled_request(namespace, pending, enabled())
            .map(|req| tokeira_types::WorkflowId(req.workflow_id))
            .map_err(service_error)
    }

    async fn execute(
        &self,
        namespace_id: NamespaceId,
        caller: Link,
        pending: &PendingNexusOperation,
        delivery: SystemNexusDelivery,
    ) -> Result<(RunId, bool), OutboundDeliveryOutcome> {
        self.apply_system_operation(namespace_id, caller, pending, enabled(), delivery)
            .await
    }

    fn resolve(
        &self,
        namespace: &str,
        pending: &PendingNexusOperation,
        answer: Result<(tokeira_types::WorkflowId, RunId, bool), SystemNexusFailure>,
    ) -> anyhow::Result<NexusResolution> {
        let (workflow, run, started) = match answer {
            Ok(answer) => answer,
            Err(error) => {
                return Ok(service_failure(
                    self.identities().as_ref(),
                    pending,
                    error,
                    self.clock().now(),
                ));
            }
        };
        // Forward the outcome of this invocation, including a deduplicated
        // signal (chasm/lib/workflow/nexus_service.go:47-57 @ v1.32.0).
        let run_id = run.0.to_string();
        let signal = translate::request_id_ref_link(
            namespace,
            &workflow.0,
            &run_id,
            &pending.operation_id,
            tokeira_proto::enums::EventType::WorkflowExecutionSignaled as i32,
        );
        let link = link_to_kernel(translate::link_to_edge(&signal)?);
        let response = tokeira_proto::workflowservice::SignalWithStartWorkflowExecutionResponse {
            started,
            run_id,
            signal_link: Some(signal),
            ..Default::default()
        };
        Ok(NexusResolution::Completed {
            result: Payloads(vec![tokeira_types::Payload {
                metadata: BTreeMap::from([
                    ("encoding".into(), b"binary/protobuf".to_vec()),
                    (
                        "messageType".into(),
                        b"temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionResponse"
                            .to_vec(),
                    ),
                ]),
                data: response.encode_to_vec(),
                external_payloads: Vec::new(),
            }]),
            links: vec![link],
        })
    }
}

impl WorkflowService {
    async fn apply_system_operation(
        &self,
        namespace_id: NamespaceId,
        caller: Link,
        pending: &PendingNexusOperation,
        gate: bool,
        delivery: SystemNexusDelivery,
    ) -> Result<(RunId, bool), OutboundDeliveryOutcome> {
        let (ctx, mut request) = self
            .system_request_context(namespace_id, caller, pending, gate)
            .await
            .map_err(delivery_refusal)?;
        // The receiver already selected the active target acquisition. The
        // public router could redirect us on a stale placement snapshot.
        let (internal, pinned) = self
            .prepare_signal_with_start(&ctx, &mut request)
            .await
            .map_err(delivery_refusal)?;
        let signal_request_id = internal.request.request_id.0.clone();
        let result = self
            .runtime
            .signal_with_start_for_system(internal, delivery)
            .await;
        // Preserve the commit guard's typed refusal before public error
        // translation turns an obsolete delivery into an internal status.
        let outcome = result.map_err(|error| {
            if matches!(
                error.downcast_ref::<tokeira_storage::RecoveryError>(),
                Some(tokeira_storage::RecoveryError::Obsolete)
            ) {
                OutboundDeliveryOutcome::Obsolete
            } else if error.is::<tokeira_storage::LeaseFenceLost>() {
                OutboundDeliveryOutcome::NotOwner
            } else {
                delivery_refusal(EdgeError::from(error))
            }
        })?;
        self.finish_signal_with_start(&ctx, &request, pinned, signal_request_id, outcome)
            .await
            .map(|response| (response.run_id, response.started))
            .map_err(delivery_refusal)
    }

    async fn system_request_context(
        &self,
        namespace_id: NamespaceId,
        caller: Link,
        pending: &PendingNexusOperation,
        gate: bool,
    ) -> EdgeResult<(EdgeContext, super::SignalWithStartWorkflowExecutionRequest)> {
        let namespace = self
            .namespaces
            .get_by_id(&namespace_id.0.to_string())
            .await?
            .ok_or_else(|| {
                EdgeError::ServiceUnavailable("system Nexus caller namespace is unavailable".into())
            })?;
        let mut request = scheduled_request(&namespace.name, pending, gate)?;
        request.request_id = pending.operation_id.clone();
        request.links.push(translate::kernel_link_to_proto(&caller));
        let request = translate::signal_with_start_history_request(request)
            .map_err(|err| EdgeError::ForwardedStatus(Box::new(proto_conversion_status(err))))?;
        let ctx = EdgeContext {
            request_id: RequestId::new(&pending.operation_id),
            claims: None,
            auth_principal: None,
            received_at: self.clock().now(),
            is_long_poll: false,
            namespace: Some(namespace),
        };
        Ok((ctx, request))
    }

    #[cfg(test)]
    async fn run_system_operation(
        &self,
        namespace_id: NamespaceId,
        caller: Link,
        pending: &PendingNexusOperation,
        gate: bool,
    ) -> anyhow::Result<NexusResolution> {
        let namespace = self
            .namespaces
            .get_by_id(&namespace_id.0.to_string())
            .await?
            .unwrap()
            .name;
        let answer = async {
            let (_, request) = self
                .system_request_context(namespace_id, caller, pending, gate)
                .await?;
            let workflow = tokeira_types::WorkflowId(request.workflow_id.clone());
            let response = self
                .signal_with_start_workflow_execution(&Default::default(), request)
                .await?;
            Ok((workflow, response.run_id, response.started))
        }
        .await
        .map_err(service_error);
        self.resolve(&namespace, pending, answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::Arc;
    use tokeira_kernel::{HistoryEventKind, Kernel as _, WorkflowTaskFailedCause};
    use tokeira_proto::{
        common::WorkflowType,
        enums::CommandType,
        history::history_event::Attributes::NexusOperationCanceledEventAttributes,
        public::temporal::api::{
            command::v1::RequestCancelNexusOperationCommandAttributes, nexus::v1 as nexus_v1,
        },
        taskqueue::TaskQueue,
        workflowservice::{
            PollWorkflowTaskQueueRequest, RespondWorkflowTaskCompletedRequest,
            workflow_service_server::WorkflowService as _,
        },
    };
    use tokeira_runtime::{NexusEndpointSpec, NexusEndpointSpecTarget};
    use tokeira_types::{
        ExecutionRef, QueueKey, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId,
    };

    use super::super::tests::{terminate_run, update_test_service, update_test_service_with_nexus};
    use crate::{
        grpc::workflow_service::WorkflowServiceGrpc,
        nexus_http::{
            NexusAuthorizationDecision, NexusAuthorizationTarget, NexusHttpAuthorizer,
            NexusHttpHandler, NexusHttpRequest, PermissiveNexusHttpAuthorizer,
        },
    };
    use tokeira_storage::read_probe::ReadProbe;
    use tracing_subscriber::layer::SubscriberExt as _;

    #[cfg(feature = "test-support")]
    use tokeira_kernel::LinkWorkflowEventReference;
    #[cfg(feature = "test-support")]
    use tokeira_proto::{
        enums::EventType, workflowservice::SignalWithStartWorkflowExecutionResponse,
    };

    #[cfg(feature = "test-support")]
    mod remote;

    fn valid() -> Request {
        Request {
            workflow_id: "target".into(),
            signal_name: "signal".into(),
            workflow_type: Some(WorkflowType {
                name: "workflow".into(),
            }),
            task_queue: Some(TaskQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn schedule(request: &Request) -> Schedule {
        Schedule {
            endpoint: SYSTEM_NEXUS_ENDPOINT.into(),
            service: SERVICE.into(),
            operation: OPERATION.into(),
            input: Some(Payload {
                data: request.encode_to_vec(),
                metadata: BTreeMap::from([("encoding".into(), b"binary/protobuf".to_vec())]),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn pending(request: &Request) -> PendingNexusOperation {
        let attrs = schedule(request);
        PendingNexusOperation {
            delivery_stopped: false,
            operation_id: RunId::new().0.to_string(),
            scheduled_event_id: 5,
            endpoint: attrs.endpoint,
            service: attrs.service,
            operation: attrs.operation,
            input: Payloads(vec![tokeira_proto::conversions::common::payload_to_domain(
                attrs.input.as_ref().unwrap(),
            )]),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            scheduled_at: time::OffsetDateTime::UNIX_EPOCH,
            started: false,
            started_at: None,
            attempt: 0,
            last_attempt_complete_time: None,
            last_attempt_failure: None,
            next_attempt_at: None,
            operation_token: String::new(),
            cancellation: None,
        }
    }

    #[test]
    fn nexus_json_converter_uses_generated_go_tags_only_for_plain_json() {
        let mut payload = Payload::default();
        for encoding in ["json/plain", "json/protobuf"] {
            payload
                .metadata
                .insert("encoding".into(), encoding.as_bytes().to_vec());
            payload.data = br#"{"workflow_id":"target","signal_name":"signal","workflow_type":{"name":"workflow"},"task_queue":{"name":"queue"}}"#.to_vec();
            assert_eq!(decode(Some(&payload)).unwrap(), Some(valid()));
            payload.data = br#"{"workflowId":"target","signalName":"signal","workflowType":{"name":"workflow"},"taskQueue":{"name":"queue"}}"#.to_vec();
            let expected = if encoding == "json/plain" {
                Request::default()
            } else {
                valid()
            };
            assert_eq!(decode(Some(&payload)).unwrap(), Some(expected));
        }
        payload
            .metadata
            .insert("encoding".into(), b"json/plain".to_vec());
        payload.data =
            br#"{"workflow_run_timeout":{"seconds":15},"workflow_id_reuse_policy":1}"#.to_vec();
        let decoded = decode(Some(&payload)).unwrap().unwrap();
        assert_eq!(decoded.workflow_run_timeout.unwrap().seconds, 15);
        assert_eq!(decoded.workflow_id_reuse_policy, 1);
    }

    #[test]
    fn proto_json_uses_wire_names_and_ignores_unknown_fields() {
        let mut attrs = schedule(&valid());
        let payload = attrs.input.as_mut().unwrap();
        payload
            .metadata
            .insert("encoding".into(), b"json/protobuf".to_vec());
        payload.data = br#"{"workflowId":"target","signalName":"signal","workflowType":{"name":"workflow"},"taskQueue":{"name":"queue"},"unknown":true}"#.to_vec();
        assert_eq!(decode(Some(payload)).unwrap(), Some(valid()));
        attrs.input = None;
        assert!(matches!(
            system_request(&attrs, "default", false),
            Err(EdgeError::Unimplemented(_))
        ));
        assert!(
            matches!(system_request(&attrs,"default",true), Err(EdgeError::BadRequest(message)) if message=="Request is empty")
        );
    }

    fn external(name: &str) -> NexusEndpointSpec {
        NexusEndpointSpec {
            name: name.into(),
            description: vec![],
            target: NexusEndpointSpecTarget::External {
                url: "https://handler".into(),
            },
        }
    }

    async fn complete(attrs: Schedule) -> (tonic::Status, Vec<tokeira_kernel::HistoryEvent>) {
        complete_case(attrs, false, false, false).await
    }

    async fn complete_case(
        attrs: Schedule,
        register: bool,
        stale: bool,
        invalid_first: bool,
    ) -> (Status, Vec<tokeira_kernel::HistoryEvent>) {
        let endpoints = NexusEndpointRegistry::default();
        if register {
            endpoints
                .create(external(&attrs.endpoint), 0)
                .await
                .unwrap();
        }
        let (service, run_key, mut request) = started_completion(endpoints, attrs, stale).await;
        let before = service.repo.read_history_to_end(run_key, 0).await.unwrap();
        if invalid_first {
            request.commands.insert(
                0,
                Command {
                    command_type: CommandType::RecordMarker as i32,
                    attributes: Some(Attributes::RecordMarkerCommandAttributes(Default::default())),
                    ..Default::default()
                },
            );
        }
        let status = WorkflowServiceGrpc::new(service.clone())
            .respond_workflow_task_completed(tonic::Request::new(request))
            .await
            .unwrap_err();
        let mut after = service.repo.read_history_to_end(run_key, 0).await.unwrap();
        assert!(after.starts_with(&before));
        let tokeira_kernel::LoadedRun::Existing(state) =
            service.repo.load_run(run_key).await.unwrap()
        else {
            panic!("caller run")
        };
        if !state.status.is_open() {
            assert!(state.pending_workflow_task.is_none());
            return (status, after.split_off(before.len()));
        }
        let pending = state.pending_workflow_task.unwrap();
        if status.code() == tonic::Code::InvalidArgument {
            assert_eq!(pending.attempt, 2);
            assert!(pending.started_event_id.is_none());
        } else {
            assert!(pending.started_event_id.is_some());
        }
        (status, after.split_off(before.len()))
    }

    async fn started_completion(
        registry: NexusEndpointRegistry,
        attrs: Schedule,
        stale: bool,
    ) -> (
        WorkflowService,
        tokeira_types::RunKey,
        RespondWorkflowTaskCompletedRequest,
    ) {
        let (service, runtime, namespace_id, _, _) =
            update_test_service_with_nexus(registry).await.unwrap();
        let mut task = runtime
            .poll_workflow_task(
                QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap()
            .unwrap();
        if stale {
            task.token.started_event_id += 1;
        }
        let request = RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token: crate::task_token::encode(task.token, namespace_id).unwrap(),
            commands: vec![Command {
                command_type: CommandType::ScheduleNexusOperation as i32,
                attributes: Some(Attributes::ScheduleNexusOperationCommandAttributes(attrs)),
                ..Default::default()
            }],
            ..Default::default()
        };
        (service, task.run_key, request)
    }

    #[cfg(feature = "test-support")]
    mod completion_pages {
        //! Refused pages must leave both registries and the started task untouched.

        use super::*;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokeira_projection::{
            InMemoryVisibilityStore, VisibilityQueryService, test_hooks::HookedVisibility,
        };
        use tokeira_runtime::nexus_store_hooks::HookedNexusEndpoints;
        use tokeira_storage::{
            InMemoryStore,
            test_hooks::{
                StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
            },
        };

        #[derive(Debug, Default)]
        struct RegistryReads {
            count: AtomicUsize,
            no_endpoints: AtomicBool,
        }

        #[async_trait]
        impl StoreHook for RegistryReads {
            async fn before(&self, call: &StoreCall) -> StoreDecision {
                self.count.fetch_add(1, Ordering::Relaxed);
                match call.method.as_str() {
                    "find_by_name" if !self.no_endpoints.load(Ordering::Relaxed) => {
                        StoreDecision::Apply
                    }
                    "find_by_name" | "resolve_attr" => {
                        StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
                    }
                    other => panic!("unexpected call of a registry: {other}"),
                }
            }

            fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

            fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
        }

        /// Nobody can say whether the endpoint exists, so the task stays with its
        /// worker, whose next completion goes through once the store answers.
        #[tokio::test]
        async fn an_endpoint_lookup_without_an_answer_leaves_the_task_started() {
            let reads = Arc::new(RegistryReads::default());
            reads.no_endpoints.store(true, Ordering::Relaxed);
            let store = Arc::new(InMemoryStore::default());
            NexusEndpointRegistry::new(store.clone())
                .create(external("remote"), 0)
                .await
                .unwrap();
            let mut attrs = schedule(&valid());
            attrs.endpoint = "remote".into();
            attrs.input = None;
            let (service, key, request) = started_completion(
                NexusEndpointRegistry::new(Arc::new(HookedNexusEndpoints::new(
                    store,
                    reads.clone(),
                ))),
                attrs,
                false,
            )
            .await;
            let before = service.repo.load_run(key).await.unwrap();
            let history = service.repo.read_history_to_end(key, 0).await.unwrap();
            let grpc = WorkflowServiceGrpc::new(service.clone());
            let send = || {
                in_task(
                    TaskKey::root("completion"),
                    grpc.respond_workflow_task_completed(tonic::Request::new(request.clone())),
                )
            };

            let status = send().await.unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status}");
            assert!(
                status.message().starts_with("Nexus endpoint lookup failed"),
                "{status}"
            );
            assert_eq!(service.repo.load_run(key).await.unwrap(), before);
            assert_eq!(
                service.repo.read_history_to_end(key, 0).await.unwrap(),
                history
            );

            reads.no_endpoints.store(false, Ordering::Relaxed);
            send().await.unwrap();
            assert!(
                service
                    .repo
                    .read_history_to_end(key, 0)
                    .await
                    .unwrap()
                    .iter()
                    .any(|event| matches!(
                        event.kind,
                        HistoryEventKind::NexusOperationScheduled { .. }
                    ))
            );
        }

        async fn retry_without_pagination(attrs: Schedule, page_number: i32) -> Status {
            let reads = Arc::new(RegistryReads::default());
            let endpoints =
                HookedNexusEndpoints::new(Arc::new(InMemoryStore::default()), reads.clone());
            let (mut service, key, mut request) = started_completion(
                NexusEndpointRegistry::new(Arc::new(endpoints)),
                attrs,
                false,
            )
            .await;
            service.visibility = Arc::new(VisibilityQueryService::new(HookedVisibility::new(
                InMemoryVisibilityStore::default(),
                reads.clone(),
            )));
            let before = service.repo.load_run(key).await.unwrap();
            let history = service.repo.read_history_to_end(key, 0).await.unwrap();
            let grpc = WorkflowServiceGrpc::new(service.clone());
            let send = |reply| {
                in_task(
                    TaskKey::root("completion"),
                    grpc.respond_workflow_task_completed(tonic::Request::new(reply)),
                )
            };
            for (number, intermediate) in [(0, true), (1, false)] {
                request.page_number = number;
                request.intermediate_page = intermediate;
                let status = send(request.clone()).await.unwrap_err();
                assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
                assert_eq!(
                    status.message(),
                    "workflow task completion pagination is disabled for this namespace default"
                );
                assert_eq!(reads.count.load(Ordering::Relaxed), 0);
                assert_eq!(service.repo.load_run(key).await.unwrap(), before);
                assert_eq!(
                    service.repo.read_history_to_end(key, 0).await.unwrap(),
                    history
                );
            }
            request.page_number = page_number;
            request.intermediate_page = false;
            let status = send(request).await.unwrap_err();
            assert_eq!(reads.count.load(Ordering::Relaxed), 1);
            status
        }

        #[tokio::test]
        async fn disabled_page_skips_nexus_endpoint_lookup() {
            let mut attrs = schedule(&valid());
            attrs.endpoint = "missing".into();
            let status = retry_without_pagination(attrs, -1).await;
            assert_eq!(status.code(), Code::InvalidArgument);
            assert!(
                status.message().ends_with("endpoint \"missing\" not found"),
                "{status}"
            );
        }

        #[cfg(feature = "conformance")]
        #[tokio::test]
        async fn disabled_page_precedes_nexus_registry_timeout() {
            crate::conformance::overrides::install_registry_reads();
            let key = "history.enableSignalWithStartFromWorkflow";
            let registry = tokeira_conformance::overrides();
            registry
                .set(key, tokeira_conformance::OverrideValue::Bool(true))
                .unwrap();
            let mut request = valid();
            request.search_attributes = Some(tokeira_proto::common::SearchAttributes {
                indexed_fields: [("CustomKeyword".into(), Payload::default())].into(),
            });
            let status = retry_without_pagination(schedule(&request), 0).await;
            registry.clear(key);
            assert_eq!(status.code(), Code::Internal);
            assert!(
                status.message().contains("store operation timed out"),
                "{status}"
            );
        }
    }

    #[tokio::test]
    async fn scheduled_nexus_history_serializes_bounded_timeouts_and_caller_header() {
        let endpoints = NexusEndpointRegistry::default();
        endpoints.create(external("ordinary"), 0).await.unwrap();
        let duration = |seconds| Some(prost_types::Duration { seconds, nanos: 0 });
        let attrs = Schedule {
            endpoint: "ordinary".into(),
            service: "service".into(),
            operation: "work".into(),
            schedule_to_close_timeout: duration(4),
            schedule_to_start_timeout: duration(5),
            start_to_close_timeout: duration(6),
            nexus_header: [
                ("Operation-Timeout".into(), "3s".into()),
                ("X-Tenant".into(), "ACME".into()),
                ("X-Invalid".into(), "a\nb".into()),
            ]
            .into(),
            ..Default::default()
        };
        let (service, run, request) = started_completion(endpoints, attrs, false).await;
        WorkflowServiceGrpc::new(service.clone())
            .respond_workflow_task_completed(tonic::Request::new(request))
            .await
            .unwrap();
        let events = service.repo.read_history_to_end(run, 0).await.unwrap();
        let scheduled = events
            .iter()
            .find(|e| matches!(e.kind, HistoryEventKind::NexusOperationScheduled { .. }))
            .unwrap();
        let wire = crate::translate::history_serializer::history_event_to_proto(scheduled);
        let Some(tokeira_proto::history::history_event::Attributes::NexusOperationScheduledEventAttributes(attrs)) = wire.attributes else {
            panic!("missing scheduled attributes")
        };
        assert_eq!(attrs.schedule_to_close_timeout, duration(4));
        assert_eq!(attrs.schedule_to_start_timeout, duration(4));
        assert_eq!(attrs.start_to_close_timeout, duration(4));
        assert_eq!(attrs.nexus_header["operation-timeout"], "3s");
        assert_eq!(attrs.nexus_header["x-tenant"], "ACME");
        assert_eq!(attrs.nexus_header["x-invalid"], "a\nb");
    }

    #[tokio::test]
    async fn a_scheduled_event_has_the_id_of_its_endpoint() {
        let endpoints = NexusEndpointRegistry::default();
        let (mut commands, mut expected) = (Vec::new(), Vec::new());
        for name in ["payments", "refunds"] {
            let made = endpoints.create(external(name), 0).await.unwrap();
            let mut attrs = schedule(&valid());
            attrs.endpoint = name.into();
            commands.push(attrs);
            expected.push((name.to_owned(), made.id));
        }
        let (service, run, mut request) =
            started_completion(endpoints, commands[0].clone(), false).await;
        let mut second = request.commands[0].clone();
        second.attributes = Some(Attributes::ScheduleNexusOperationCommandAttributes(
            commands[1].clone(),
        ));
        request.commands.push(second);
        WorkflowServiceGrpc::new(service.clone())
            .respond_workflow_task_completed(tonic::Request::new(request))
            .await
            .unwrap();
        let events = service.repo.read_history_to_end(run, 0).await.unwrap();
        let ids: Vec<_> = events
            .into_iter()
            .filter_map(|event| match event.kind {
                HistoryEventKind::NexusOperationScheduled {
                    endpoint,
                    endpoint_id,
                    ..
                } => Some((endpoint, endpoint_id)),
                _ => None,
            })
            .collect();
        assert_eq!(ids, expected);
    }

    #[tokio::test]
    async fn ordinary_oversize_input_terminates_before_header_refusal() {
        let mut attrs = schedule(&valid());
        attrs.endpoint = "ordinary".into();
        attrs.input.as_mut().unwrap().data =
            vec![0; tokeira_kernel::limits::BLOB_SIZE_LIMIT_ERROR + 1];
        attrs
            .nexus_header
            .insert("Caller-Name".into(), "worker".into());
        let (status, events) = complete_case(attrs, true, false, false).await;
        assert_eq!(status.code(), Code::InvalidArgument);
        assert!(
            status.message().contains("Input exceeds size limit"),
            "{status}"
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e.kind, HistoryEventKind::WorkflowExecutionTerminated { .. }))
        );
    }

    #[tokio::test]
    async fn stale_task_and_earlier_command_precede_disabled_operation() {
        let (stale, events) = complete_case(schedule(&valid()), false, true, false).await;
        assert_eq!(stale.code(), Code::NotFound);
        assert!(events.is_empty());
        let (earlier, events) = complete_case(schedule(&valid()), false, false, true).await;
        assert_eq!(earlier.code(), Code::InvalidArgument);
        assert!(earlier.message().contains("MarkerName"), "{earlier}");
        assert!(matches!(
            &events[0].kind,
            HistoryEventKind::WorkflowTaskFailed {
                failure_cause: WorkflowTaskFailedCause::BadRecordMarkerAttributes,
                ..
            }
        ));
    }

    #[cfg(feature = "conformance")]
    #[tokio::test]
    async fn system_override_nul_follows_search_attributes_and_priority() {
        crate::conformance::overrides::install_registry_reads();
        let key = "history.enableSignalWithStartFromWorkflow";
        let registry = tokeira_conformance::overrides();
        registry
            .set(key, tokeira_conformance::OverrideValue::Bool(true))
            .unwrap();
        let mut request = valid();
        request.versioning_override = Some(tokeira_proto::workflow::VersioningOverride {
            r#override: Some(tokeira_proto::workflow::versioning_override::Override::Pinned(
                tokeira_proto::workflow::versioning_override::PinnedOverride {
                    behavior: tokeira_proto::workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
                    version: Some(tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentVersion {
                        deployment_name: "deployment".into(),
                        build_id: "build\0".into(),
                    }),
                }
            )),
            ..Default::default()
        });
        request.priority = Some(tokeira_proto::common::Priority {
            priority_key: -1,
            ..Default::default()
        });
        request.search_attributes = Some(tokeira_proto::common::SearchAttributes {
            indexed_fields: [("tag\0".into(), Payload::default())].into(),
        });
        for expected in [
            "Namespace default has no mapping defined for search attribute tag\0",
            "priority key can't be negative",
            "BuildId must not contain the NUL character",
        ] {
            let (status, _) = complete(schedule(&request)).await;
            assert_eq!(status.code(), Code::InvalidArgument, "{status}");
            assert!(status.message().contains(expected), "{status}");
            if request.search_attributes.take().is_none() {
                request.priority = None;
            }
        }
        registry.clear(key);
    }

    #[cfg(feature = "conformance")]
    #[test]
    fn execution_rechecks_the_gate_after_admission() {
        crate::conformance::overrides::install_registry_reads();
        let key = "history.enableSignalWithStartFromWorkflow";
        let registry = tokeira_conformance::overrides();
        registry
            .set(key, tokeira_conformance::OverrideValue::Bool(true))
            .unwrap();
        let attrs = schedule(&valid());
        assert!(system_request(&attrs, "default", enabled()).is_ok());
        registry.clear(key);
        assert!(matches!(
            system_request(&attrs, "default", enabled()),
            Err(EdgeError::Unimplemented(_))
        ));
    }

    struct StartDuringAdmission(
        Arc<tokeira_runtime::TokeiraRuntime<tokeira_storage::InMemoryStore>>,
    );

    #[async_trait]
    impl NexusHttpAuthorizer for StartDuringAdmission {
        async fn authorize(
            &self,
            _: &NexusAuthorizationTarget,
            headers: &[(String, String)],
        ) -> NexusAuthorizationDecision {
            let token = tokeira_runtime::NexusCompletionToken::decode(&headers[0].1).unwrap();
            if token.operation == "late" {
                self.0
                    .resolve_nexus_operation(
                        token.originator_run_key,
                        token.operation_id,
                        token.scheduled_event_id,
                        None,
                        NexusResolution::Started {
                            operation_token: "accepted".into(),
                            links: vec![],
                        },
                    )
                    .await
                    .unwrap();
            }
            NexusAuthorizationDecision::Allow
        }
    }

    struct DenyCallback;

    #[async_trait]
    impl NexusHttpAuthorizer for DenyCallback {
        async fn authorize(
            &self,
            target: &NexusAuthorizationTarget,
            _: &[(String, String)],
        ) -> NexusAuthorizationDecision {
            assert_eq!(target.namespace, "default");
            NexusAuthorizationDecision::Deny { reason: None }
        }
    }

    async fn complete_nexus_commands(
        service: &WorkflowService,
        runtime: &tokeira_runtime::TokeiraRuntime<tokeira_storage::InMemoryStore>,
        commands: Vec<Command>,
    ) -> tokeira_types::RunKey {
        let ns = tokeira_types::DEFAULT_NAMESPACE_ID;
        let task = runtime
            .poll_workflow_task(
                QueueKey {
                    namespace_id: ns,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap()
            .unwrap();
        WorkflowServiceGrpc::new(service.clone())
            .respond_workflow_task_completed(tonic::Request::new(
                RespondWorkflowTaskCompletedRequest {
                    namespace: "default".into(),
                    identity: "worker".into(),
                    task_token: crate::task_token::encode(task.token, ns).unwrap(),
                    commands,
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        task.run_key
    }

    async fn schedule_worker_operations(
        names: &[&str],
    ) -> (
        WorkflowService,
        Arc<tokeira_runtime::TokeiraRuntime<tokeira_storage::InMemoryStore>>,
        NexusHttpHandler,
        tokeira_types::RunKey,
    ) {
        let endpoints = NexusEndpointRegistry::default();
        let endpoint = "handler";
        endpoints
            .create(
                NexusEndpointSpec {
                    name: endpoint.into(),
                    description: vec![],
                    target: NexusEndpointSpecTarget::Worker {
                        namespace_name: "default".into(),
                        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID.0.to_string(),
                        task_queue: "handler-queue".into(),
                    },
                },
                0,
            )
            .await
            .unwrap();
        let (mut service, runtime, _, _, _) = update_test_service_with_nexus(endpoints.clone())
            .await
            .unwrap();
        service.nexus_broker = runtime.nexus_task_broker();
        let schedule = |name: &str| Command {
            command_type: CommandType::ScheduleNexusOperation as i32,
            attributes: Some(Attributes::ScheduleNexusOperationCommandAttributes(
                Schedule {
                    endpoint: endpoint.into(),
                    service: "service".into(),
                    operation: name.into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let run_key = complete_nexus_commands(
            &service,
            &runtime,
            names.iter().map(|name| schedule(name)).collect(),
        )
        .await;
        let handler = NexusHttpHandler::new(
            service.namespaces.clone(),
            endpoints,
            Default::default(),
            Default::default(),
            Arc::new(StartDuringAdmission(runtime.clone())),
        )
        .with_completion_service(Arc::new(service.clone()));
        (service, runtime, handler, run_key)
    }

    struct StopErrors(tokio::sync::mpsc::UnboundedSender<String>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for StopErrors {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event
                .fields()
                .any(|field| field.name() == "unexpected_error_attempts")
            {
                event.record(
                    &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                        if field.name() == "error" {
                            self.0.send(format!("{value:?}")).unwrap();
                        }
                    },
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn worker_conversion_error_reaches_the_delivery_stop_log() {
        let (tx, mut errors) = tokio::sync::mpsc::unbounded_channel();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(StopErrors(tx)));
        let (service, runtime, _, _) = schedule_worker_operations(&["bad-reply"]).await;
        let broker = runtime.nexus_task_broker();
        for attempt in 1..=70 {
            if attempt > 10 {
                tokio::time::advance(std::time::Duration::from_secs(181)).await;
            }
            let delivery = broker
                .poll(
                    tokeira_types::DEFAULT_NAMESPACE_ID,
                    TaskQueueName("handler-queue".into()),
                    std::time::Duration::from_secs(2),
                )
                .await
                .unwrap_or_else(|| panic!("missing delivery {attempt}"));
            let details = if attempt == 70 {
                r#"{"applicationFailureInfo":1}"#
            } else {
                r#"{"message":1}"#
            };
            assert!(errors.is_empty());
            service
                .respond_nexus_task_failed(
                    &Default::default(),
                    crate::translate::nexus::RespondNexusTaskFailedRequest {
                        namespace: "default".into(),
                        identity: "worker".into(),
                        task_token: delivery.token.encode().unwrap(),
                        error: Some(nexus_v1::HandlerError {
                            error_type: "BAD_REQUEST".into(),
                            failure: Some(nexus_v1::Failure {
                                metadata: [(
                                    "type".into(),
                                    "temporal.api.failure.v1.Failure".into(),
                                )]
                                .into(),
                                details: details.as_bytes().to_vec(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        failure: None,
                    },
                )
                .await
                .unwrap();
        }
        assert_eq!(errors.try_recv().unwrap(), r#""invalid failure oneof""#);
        assert!(errors.is_empty());
    }

    fn async_start_reply(
        token: tokeira_runtime::NexusTaskToken,
    ) -> tokeira_proto::workflowservice::RespondNexusTaskCompletedRequest {
        tokeira_proto::workflowservice::RespondNexusTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token: token.encode().unwrap(),
            response: Some(nexus_v1::Response {
                variant: Some(nexus_v1::response::Variant::StartOperation(
                    nexus_v1::StartOperationResponse {
                        variant: Some(nexus_v1::start_operation_response::Variant::AsyncSuccess(
                            nexus_v1::start_operation_response::Async {
                                operation_token: "ignored".into(),
                                ..Default::default()
                            },
                        )),
                    },
                )),
            }),
            ..Default::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_task_accepts_a_start_response_and_completes_once() {
        let (service, runtime, _, run_key) = schedule_worker_operations(&["cancel-me"]).await;
        let ns = tokeira_types::DEFAULT_NAMESPACE_ID;
        let grpc = WorkflowServiceGrpc::new(service.clone());
        let broker = runtime.nexus_task_broker();
        let poll = || {
            broker.poll(
                ns,
                TaskQueueName("handler-queue".into()),
                std::time::Duration::from_secs(2),
            )
        };
        let start = poll().await.unwrap();
        let tokeira_runtime::NexusTaskRequest::StartOperation {
            callback_token: Some(encoded),
            ..
        } = start.request
        else {
            panic!()
        };
        let scheduled_event_id = tokeira_runtime::NexusCompletionToken::decode(&encoded)
            .unwrap()
            .scheduled_event_id;
        grpc.respond_nexus_task_completed(tonic::Request::new(async_start_reply(start.token)))
            .await
            .unwrap();
        let command = Command {
            command_type: CommandType::RequestCancelNexusOperation as i32,
            attributes: Some(Attributes::RequestCancelNexusOperationCommandAttributes(
                RequestCancelNexusOperationCommandAttributes { scheduled_event_id },
            )),
            ..Default::default()
        };
        complete_nexus_commands(&service, &runtime, vec![command]).await;
        let cancel = poll().await.unwrap();
        assert!(matches!(
            cancel.request,
            tokeira_runtime::NexusTaskRequest::CancelOperation { .. }
        ));
        let reply = async_start_reply(cancel.token);
        grpc.respond_nexus_task_completed(tonic::Request::new(reply.clone()))
            .await
            .unwrap();
        let repeated = grpc
            .respond_nexus_task_completed(tonic::Request::new(reply))
            .await
            .unwrap_err();
        assert_eq!(repeated.code(), Code::NotFound);
        let history = service.repo.read_history_to_end(run_key, 0).await.unwrap();
        let completed = history.iter().filter(|event| {
            matches!(event.kind, HistoryEventKind::NexusOperationCancelRequestCompleted {
                scheduled_event_id: id, ..
            } if id == scheduled_event_id)
        });
        assert_eq!(completed.count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn caller_workflow_task_receives_the_recorded_cancellation_chain() {
        let (service, runtime, handler, run_key) = schedule_worker_operations(&["cancel"]).await;
        let grpc = WorkflowServiceGrpc::new(service.clone());
        let delivery = runtime
            .nexus_task_broker()
            .poll(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                TaskQueueName("handler-queue".into()),
                std::time::Duration::from_secs(2),
            )
            .await
            .unwrap();
        let tokeira_runtime::NexusTaskRequest::StartOperation {
            callback_token: Some(encoded),
            ..
        } = delivery.request
        else {
            panic!("expected start")
        };
        let token = tokeira_runtime::NexusCompletionToken::decode(&encoded).unwrap();
        grpc.respond_nexus_task_completed(tonic::Request::new(async_start_reply(delivery.token)))
            .await
            .unwrap();
        let response = handler.handle(NexusHttpRequest {
            method: "POST".into(),
            path: "/namespaces/default/nexus/callback".into(),
            query: None,
            content_headers: tokeira_runtime::nexus_content_type_header(Some("application/json")),
            headers: vec![
                ("Temporal-Callback-Token".into(), encoded),
                ("Nexus-Operation-State".into(), "canceled".into()),
                ("Nexus-Operation-Token".into(), "different".into()),
            ],
            body: br#"{
                "metadata":{"type":"nexus.OperationError","unwrap-error":"true"},
                "details":{"state":"canceled"},
                "cause":{
                    "message":"handler canceled","stackTrace":"handler frame",
                    "metadata":{"type":"temporal.api.failure.v1.Failure"},
                    "details":{"source":"sdk","canceledFailureInfo":{
                        "identity":"operator","details":{"payloads":[{"data":"AQI="}]}
                    }},
                    "cause":{"message":"reason","metadata":{"type":"temporal.api.failure.v1.Failure"},
                        "details":{"applicationFailureInfo":{"type":"Rejected"}}}
                }
            }"#.to_vec(),
            body_too_large: false,
            body_read_failed: false,
        }).await;
        assert_eq!(response.status, 200, "{response:?}");

        let events = service.repo.read_history_to_end(run_key, 0).await.unwrap();
        let bytes = tokeira_storage::codec::encode_history_events(&events).unwrap();
        let restored = tokeira_storage::codec::decode_history_events(run_key, &bytes).unwrap();
        let recorded = restored
            .iter()
            .find_map(|event| match &event.kind {
                HistoryEventKind::NexusOperationCanceledWithFailure { failure, .. } => Some(
                    tokeira_proto::conversions::common::payload_to_failure(failure),
                ),
                _ => None,
            })
            .unwrap();
        let mut request = tonic::Request::new(PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(TaskQueue {
                name: "queue-a".into(),
                ..Default::default()
            }),
            identity: "caller".into(),
            ..Default::default()
        });
        request.set_timeout(std::time::Duration::from_secs(60));
        let task = grpc
            .poll_workflow_task_queue(request)
            .await
            .unwrap()
            .into_inner();
        let attrs = task
            .history
            .unwrap()
            .events
            .into_iter()
            .find_map(|event| match event.attributes {
                Some(NexusOperationCanceledEventAttributes(attrs)) => Some(attrs),
                _ => None,
            })
            .unwrap();
        assert_eq!(attrs.request_id, token.request_id);
        assert_eq!(attrs.scheduled_event_id, token.scheduled_event_id);
        let failure = attrs.failure.unwrap();
        assert_eq!(failure, recorded);
        let Some(FailureInfo::NexusOperationExecutionFailureInfo(info)) = failure.failure_info
        else {
            panic!("expected operation failure")
        };
        assert_eq!(info.operation_token, "ignored");
        assert_eq!(info.scheduled_event_id, token.scheduled_event_id);
        let cause = failure.cause.unwrap();
        assert_eq!(cause.message, "handler canceled");
        assert_eq!(cause.stack_trace, "handler frame");
        assert_eq!(cause.source, "sdk");
        let Some(FailureInfo::CanceledFailureInfo(canceled)) = cause.failure_info else {
            panic!("expected cancellation")
        };
        assert_eq!(canceled.identity, "operator");
        assert_eq!(canceled.details.unwrap().payloads[0].data, [1, 2]);
        let reason = cause.cause.unwrap();
        assert_eq!(reason.message, "reason");
        assert!(
            matches!(reason.failure_info, Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "Rejected")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn async_completion_before_start_accepts_the_reply_only_until_its_deadline() {
        let (service, runtime, handler, run_key) =
            schedule_worker_operations(&["early", "late", "cancel", "closed"]).await;
        let ns = tokeira_types::DEFAULT_NAMESPACE_ID;
        let mut late_reply = None;
        let grpc = WorkflowServiceGrpc::new(service.clone());
        let mut closed = None;
        for _ in 0..4 {
            let delivery = runtime
                .nexus_task_broker()
                .poll(
                    ns,
                    TaskQueueName("handler-queue".into()),
                    std::time::Duration::from_secs(2),
                )
                .await
                .unwrap();
            let tokeira_runtime::NexusTaskRequest::StartOperation {
                operation,
                callback_token: Some(encoded),
                ..
            } = delivery.request
            else {
                panic!("expected start")
            };
            let token = tokeira_runtime::NexusCompletionToken::decode(&encoded).unwrap();
            assert_eq!(token.namespace_id, Some(ns));
            assert_eq!(
                token.workflow_id,
                Some(WorkflowId("update-edge-workflow".into()))
            );
            let mut post = NexusHttpRequest {
                method: "POST".into(),
                path: "/namespaces/default/nexus/callback".into(),
                query: None,
                content_headers: tokeira_runtime::nexus_content_type_header(Some(
                    "application/json",
                )),
                headers: vec![("Temporal-Callback-Token".into(), encoded)],
                body: vec![],
                body_too_large: false,
                body_read_failed: false,
            };
            let invalid = br#"{"metadata":{"type":"nexus.HandlerError"},"details":{"encodedAttributes":"!"}}"#;
            if operation == "closed" {
                post.headers
                    .push(("Nexus-Operation-State".into(), "failed".into()));
                post.body = invalid.to_vec();
                closed = Some(post);
                continue;
            }
            if operation == "early" {
                post.headers.extend([
                    ("Nexus-Operation-Token".into(), "activity".into()),
                    ("Nexus-Operation-State".into(), "succeeded".into()),
                    ("Nexus-Operation-Start-Time".into(), "Thu, 01 Jan 1970 00:00:01 GMT".into()),
                    ("Nexus-Link".into(), r#"<temporal:///namespaces/default/activities/activity/run/details>; type="temporal.api.common.v1.Link.Activity""#.into()),
                ]);
                let mut malformed = post.clone();
                malformed.content_headers = tokeira_runtime::nexus_content_type_header(Some(
                    "application/x-temporal-payload",
                ));
                malformed.body = vec![0xff];
                let rejected = handler.handle(malformed).await;
                assert_eq!(rejected.status, 400);
                let failure: serde_json::Value = serde_json::from_slice(&rejected.body).unwrap();
                assert_eq!(failure["message"], "invalid result content");
                assert_eq!(failure["details"]["type"], "BAD_REQUEST");
                post.body = br#""ok""#.to_vec();
            } else if operation == "cancel" {
                post.headers
                    .push(("Nexus-Operation-Token".into(), "canceled-token".into()));
                post.headers
                    .push(("Nexus-Operation-State".into(), "canceled".into()));
                post.body = invalid.to_vec();
                let mut stale = post.clone();
                let mut wrong = token.clone();
                wrong.operation_id = "other".into();
                wrong.request_id = wrong.operation_id.clone();
                stale.headers[0].1 = wrong.encode().unwrap();
                assert_eq!(handler.handle(stale.clone()).await.status, 404);
                wrong = token.clone();
                wrong.scheduled_event_id += 1;
                stale.headers[0].1 = wrong.encode().unwrap();
                assert_eq!(handler.handle(stale).await.status, 404);
                let rejected = handler.handle(post.clone()).await;
                assert_eq!(rejected.status, 400);
                let error: serde_json::Value = serde_json::from_slice(&rejected.body).unwrap();
                assert_eq!(error["message"], "bad request");
                assert_eq!(error["details"]["type"], "BAD_REQUEST");
                post.body = br#"{"message":"stop","stackTrace":"handler","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{"applicationFailureInfo":{"type":"legacy"}},"cause":{"message":"inner"}}"#.to_vec();
            } else {
                post.headers
                    .push(("Nexus-Operation-Token".into(), "supplied".into()));
                post.headers
                    .push(("Nexus-Operation-State".into(), "failed".into()));
                post.body = br#"{"message":"test operation failed","metadata":{"type":"nexus.OperationError"},"details":{"state":"failed"}}"#.to_vec();
            }
            let response = handler.handle(post.clone()).await;
            assert_eq!(response.status, 200, "{response:?}");
            assert_eq!(handler.handle(post.clone()).await.status, 404);
            if operation == "cancel" {
                post.body = invalid.to_vec();
                assert_eq!(handler.handle(post).await.status, 404);
            }
            let reply = async_start_reply(delivery.token);
            if operation == "early" {
                let before = service.repo.read_history_to_end(run_key, 0).await.unwrap();
                assert!(before.iter().any(|event| matches!(
                    event.kind,
                    HistoryEventKind::NexusOperationCompleted { .. }
                )));
                let state = service.repo.load_run(run_key).await.unwrap();
                grpc.respond_nexus_task_completed(tonic::Request::new(reply))
                    .await
                    .unwrap();
                assert_eq!(
                    service.repo.read_history_to_end(run_key, 0).await.unwrap(),
                    before
                );
                assert_eq!(service.repo.load_run(run_key).await.unwrap(), state);
            } else if operation == "late" {
                late_reply = Some(reply);
            }
        }
        tokio::time::advance(std::time::Duration::from_secs(9)).await;
        let status = grpc
            .respond_nexus_task_completed(tonic::Request::new(late_reply.unwrap()))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), "Nexus task not found or already expired");
        let history = service.repo.read_history_to_end(run_key, 0).await.unwrap();
        let encoded = tokeira_storage::codec::encode_history_events(&history).unwrap();
        let history = tokeira_storage::codec::decode_history_events(run_key, &encoded).unwrap();
        let canceled = history
            .iter()
            .find(|event| {
                matches!(
                    event.kind,
                    HistoryEventKind::NexusOperationCanceledWithFailure { .. }
                )
            })
            .unwrap();
        let wire = crate::translate::history_serializer::history_event_to_proto(canceled);
        let Some(NexusOperationCanceledEventAttributes(attrs)) = wire.attributes else {
            panic!("expected canceled event")
        };
        let wrapper = attrs.failure.unwrap();
        assert!(
            matches!(wrapper.failure_info,Some(FailureInfo::NexusOperationExecutionFailureInfo(info)) if info.operation_token=="canceled-token")
        );
        let cause = wrapper.cause.unwrap();
        assert!(matches!(
            cause.failure_info,
            Some(FailureInfo::CanceledFailureInfo(_))
        ));
        assert_eq!(cause.message, "stop");
        assert_eq!(cause.stack_trace, "handler");
        assert_eq!(cause.cause.unwrap().message, "inner");
        let early = history.iter().position(|event| matches!(&event.kind,
            HistoryEventKind::NexusOperationStarted { operation_token, .. } if operation_token == "activity")).unwrap();
        let start = &history[early];
        assert_eq!(start.happened_at.unix_timestamp(), 1);
        assert!(
            matches!(&start.kind, HistoryEventKind::NexusOperationStarted { links, .. }
            if links == &[Link::Activity { namespace: "default".into(), activity_id: "activity".into(), run_id: "run".into() }])
        );
        assert!(
            matches!(&history[early + 1].kind, HistoryEventKind::NexusOperationCompleted { links, .. } if links.is_empty())
        );
        let failed = history
            .iter()
            .find_map(|event| match &event.kind {
                HistoryEventKind::NexusOperationFailed { failure, .. } => Some(
                    tokeira_proto::conversions::common::payload_to_failure(failure),
                ),
                _ => None,
            })
            .unwrap();
        assert_eq!(failed.cause.unwrap().message, "test operation failed");
        assert!(
            matches!(failed.failure_info, Some(FailureInfo::NexusOperationExecutionFailureInfo(info))
            if info.operation_token == "accepted")
        );

        let closed = closed.unwrap();
        assert_eq!(handler.handle(closed.clone()).await.status, 400);
        terminate_run(
            &runtime,
            &ExecutionRef {
                namespace_id: ns,
                workflow_id: WorkflowId("update-edge-workflow".into()),
                run_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(handler.handle(closed).await.status, 404);
    }

    #[tokio::test]
    async fn namespaced_callback_checks_ownership_before_resolving_a_stale_operation() {
        let (service, runtime, id, workflow, run) = update_test_service().await.unwrap();
        let key = service
            .repo
            .resolve_execution(&ExecutionRef {
                namespace_id: id,
                workflow_id: workflow.clone(),
                run_id: Some(run),
            })
            .await
            .unwrap()
            .unwrap();
        let handler = NexusHttpHandler::new(
            service.namespaces.clone(),
            NexusEndpointRegistry::default(),
            Default::default(),
            Default::default(),
            Arc::new(PermissiveNexusHttpAuthorizer),
        )
        .with_completion_service(Arc::new(service.clone()));
        let denied = NexusHttpHandler::new(
            service.namespaces.clone(),
            NexusEndpointRegistry::default(),
            Default::default(),
            Default::default(),
            Arc::new(DenyCallback),
        )
        .with_completion_service(Arc::new(service));
        let token = tokeira_runtime::NexusCompletionToken {
            namespace_id: Some(id),
            workflow_id: Some(workflow),
            originator_run_key: key,
            operation_id: "stale".into(),
            request_id: "stale".into(),
            scheduled_event_id: 5,
            endpoint: "external".into(),
            service: "service".into(),
            operation: "operation".into(),
        }
        .encode()
        .unwrap();
        let post = |namespace: &str| NexusHttpRequest {
            method: "POST".into(),
            path: format!("/namespaces/{namespace}/nexus/callback"),
            query: None,
            content_headers: Default::default(),
            headers: vec![
                ("temporal-callback-token".into(), token.clone()),
                ("nexus-operation-state".into(), "succeeded".into()),
            ],
            body: vec![],
            body_too_large: false,
            body_read_failed: false,
        };
        assert_eq!(handler.handle(post("payments")).await.status, 400);
        assert_eq!(handler.handle(post("unknown")).await.status, 400);
        // A completion that can't be read finds nothing out about the operation
        // (common/nexus/nexusrpc/completion.go:236-267 @ v1.32.0).
        for (header, unread, message) in [
            (
                ("nexus-operation-start-time", "soon"),
                false,
                "failed to parse operation start time header",
            ),
            (
                ("nexus-operation-close-time", "2026-01-02"),
                false,
                "failed to parse operation close time header",
            ),
            (
                ("nexus-link", "mine"),
                false,
                "failed to decode links from request headers",
            ),
            (("x-tenant", "a"), true, "invalid result content"),
        ] {
            let mut request = post("default");
            request.headers.push((header.0.into(), header.1.into()));
            request.body_too_large = unread;
            let response = handler.handle(request).await;
            assert_eq!(response.status, 400);
            let failure: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(failure["message"], message);
        }
        // A failure that is too large can come in a smaller form after an upgrade.
        for (unfinished, too_large, status) in
            [(true, true, 413), (true, false, 400), (false, true, 400)]
        {
            runtime
                .unmoved_shards()
                .set(unfinished.then(Default::default));
            let mut request = post("default");
            request.headers[1].1 = "failed".into();
            request.body_too_large = too_large;
            request.body_read_failed = !too_large;
            assert_eq!(handler.handle(request).await.status, status);
        }
        let mut unknown = post("default");
        let mut decoded = tokeira_runtime::NexusCompletionToken::decode(&token).unwrap();
        decoded.namespace_id = Some(NamespaceId::new());
        unknown.headers[0].1 = decoded.encode().unwrap();
        assert_eq!(handler.handle(unknown).await.status, 404);
        for run in [key, tokeira_types::RunKey::new()] {
            let probe = ReadProbe::start(run, "unauthorized");
            let mut decoded = tokeira_runtime::NexusCompletionToken::decode(&token).unwrap();
            decoded.originator_run_key = run;
            for legacy in [false, true] {
                if legacy {
                    decoded.namespace_id = None;
                    decoded.workflow_id = None;
                }
                let mut request = post("default");
                request.headers[0].1 = decoded.encode().unwrap();
                assert_eq!(denied.handle(request.clone()).await.status, 403);
                request
                    .headers
                    .push(("nexus-operation-token".into(), "x".repeat(4097)));
                assert_eq!(denied.handle(request.clone()).await.status, 403);
                let response = handler.handle(request.clone()).await;
                assert_eq!(response.status, 400);
                assert!(
                    String::from_utf8(response.body)
                        .unwrap()
                        .contains("operation token length exceeds allowed limit (4097/4096)")
                );
                // The client's version stands between access and the token's length
                // (service/frontend/nexus_completion_http_handler.go:201-210,668-671 @ v1.32.0).
                request
                    .headers
                    .push(("User-Agent".into(), "Nexus-go-sdk/v2.0.0".into()));
                assert_eq!(denied.handle(request.clone()).await.status, 403);
                let response = handler.handle(request).await;
                assert_eq!(response.status, 400);
                assert!(String::from_utf8(response.body).unwrap().contains(
                    "Client version 2.0.0 is not supported. Server supports Nexus-go-sdk \
                     versions: <2.0.0"
                ));
            }
            assert!(probe.report().counts.is_empty(), "{:?}", probe.report());
        }
        let mut at_limit = post("default");
        at_limit
            .headers
            .push(("nexus-operation-token".into(), "é".repeat(2048)));
        assert_eq!(handler.handle(at_limit).await.status, 404);
        assert_eq!(handler.handle(post("default")).await.status, 404);
        for date in [
            "",
            "Thu, 01 Jan 1970 00:00:00 GMT",
            "Thursday, 01-Jan-70 00:00:00 GMT",
            "Thu Jan  1 00:00:00 1970",
            "malformed",
        ] {
            let mut request = post("default");
            request
                .headers
                .push(("nexus-operation-start-time".into(), date.into()));
            assert_eq!(
                handler.handle(request).await.status,
                if date == "malformed" { 400 } else { 404 },
                "{date}"
            );
        }
    }

    #[tokio::test]
    async fn public_signal_with_start_resubmission_returns_the_existing_run() {
        let (service, _, id, _, _) = update_test_service().await.unwrap();
        let mut req = valid();
        req.namespace = "default".into();
        req.request_id = "retry".into();
        let call = || async {
            let request = translate::signal_with_start_request_to_edge(req.clone()).unwrap();
            service
                .signal_with_start_workflow_execution(&Default::default(), request)
                .await
                .unwrap()
        };
        let first = call().await;
        assert!(first.started);
        let key =
            tokeira_types::RunKey::derive(id, &WorkflowId(req.workflow_id.clone()), first.run_id);
        let before = service.repo.read_history_to_end(key, 0).await.unwrap();
        assert!(!before.is_empty());
        let second = call().await;
        assert_eq!(
            service.repo.read_history_to_end(key, 0).await.unwrap(),
            before
        );
        assert!(!second.started);
        assert_eq!(first.run_id, second.run_id);
        assert_eq!(first.first_execution_run_id, second.first_execution_run_id);
        assert_eq!(first.request_id, second.request_id);
    }

    #[test]
    fn system_signal_with_start_refuses_fail_before_history() {
        // The Nexus validator runs before history applies conflict policy
        // (chasm/lib/workflow/nexus_service.go:113-115 and
        // chasm/lib/workflow/validator.go:197-208 @ v1.32.0).
        let mut req = valid();
        req.workflow_id_conflict_policy =
            tokeira_proto::enums::WorkflowIdConflictPolicy::Fail as i32;
        assert!(matches!(system_request(&schedule(&req), "default", true),
            Err(EdgeError::BadRequest(message)) if message.contains("WORKFLOW_ID_CONFLICT_POLICY_FAIL")));
    }

    #[test]
    fn system_service_failure_preserves_local_error_class() {
        let op = pending(&valid());
        for (error, expected) in [
            (
                EdgeError::Internal("service error".into()),
                "Internal: service error",
            ),
            (
                EdgeError::ServiceUnavailable("offline".into()),
                "Unavailable: offline",
            ),
        ] {
            let OutboundDeliveryOutcome::SystemFailure(error) = delivery_refusal(error) else {
                panic!("service failure")
            };
            let NexusResolution::AttemptFailed { failure, .. } = service_failure(
                &tokeira_types::RandomIdentities,
                &op,
                error,
                op.scheduled_at,
            ) else {
                panic!("retryable")
            };
            assert_eq!(
                tokeira_proto::conversions::common::payload_to_failure(&failure).message,
                expected
            );
        }
    }

    #[tokio::test]
    async fn system_service_errors_record_retryable_attempts_or_fail_terminally() {
        let (service, _, ns, wf, run) = update_test_service().await.unwrap();
        let key = service
            .repo
            .resolve_execution(&ExecutionRef {
                namespace_id: ns,
                workflow_id: wf,
                run_id: Some(run),
            })
            .await
            .unwrap()
            .unwrap();
        let tokeira_kernel::LoadedRun::Existing(mut state) =
            service.repo.load_run(key).await.unwrap()
        else {
            panic!("missing workflow")
        };
        let mut op = pending(&valid());
        op.attempt = 2;
        op.schedule_to_close_timeout = Some(time::Duration::seconds(3));
        let now = op.scheduled_at;
        state
            .pending_nexus_operations
            .insert(op.operation_id.clone(), op.clone());
        let remote: Status = EdgeError::RemoteRouteUnsupported {
            target: "other".into(),
        }
        .into();
        assert_eq!(remote.code(), Code::Unavailable);
        for status in [
            Status::cancelled("canceled"),
            Status::unknown("unknown"),
            remote,
            Status::deadline_exceeded("late"),
            Status::resource_exhausted("full"),
            Status::aborted("conflict"),
            Status::internal("internal"),
        ] {
            let resolution = service_failure(
                &tokeira_types::RandomIdentities,
                &op,
                service_error(EdgeError::ForwardedStatus(Box::new(status))),
                now,
            );
            let transition = tokeira_kernel::BasicKernel
                .apply(
                    tokeira_kernel::LoadedRun::Existing(state.clone()),
                    tokeira_kernel::Command::NexusOperationResolved(
                        tokeira_kernel::NexusOperationResolvedRequest {
                            operation_id: op.operation_id.clone(),
                            scheduled_event_id: op.scheduled_event_id,
                            expected_attempt: Some(op.attempt),
                            resolution,
                            now,
                        },
                    ),
                )
                .unwrap();
            assert!(transition.history_events.is_empty());
            let saved = &transition.next_state.pending_nexus_operations[&op.operation_id];
            assert_eq!(saved.attempt, 3);
            assert_eq!(saved.last_attempt_complete_time, Some(now));
            assert!(
                (time::Duration::milliseconds(3200)..time::Duration::seconds(4))
                    .contains(&(saved.next_attempt_at.unwrap() - now))
            );
            let failure = tokeira_proto::conversions::common::payload_to_failure(
                saved.last_attempt_failure.as_ref().unwrap(),
            );
            assert!(
                matches!(failure.failure_info,Some(FailureInfo::ServerFailureInfo(info)) if !info.non_retryable)
            );
            assert!(failure.cause.is_none());
        }
        for status in [
            Status::failed_precondition("closed"),
            Status::permission_denied("denied"),
            Status::already_exists("exists"),
        ] {
            let NexusResolution::Failed { failure } = service_failure(
                &tokeira_types::RandomIdentities,
                &op,
                service_error(EdgeError::ForwardedStatus(Box::new(status))),
                now,
            ) else {
                panic!("expected terminal failure")
            };
            let wrapped = tokeira_proto::conversions::common::payload_to_failure(&failure);
            assert!(
                matches!(wrapped.cause.unwrap().failure_info, Some(FailureInfo::ServerFailureInfo(info)) if info.non_retryable)
            );
        }
    }

    #[tokio::test]
    async fn system_cron_ignores_malformed_schedule_and_delays_valid_schedule() {
        for (cron, delayed) in [("bad cron", false), ("0 * * * *", true)] {
            let (service, _, id, _, run) = update_test_service().await.unwrap();
            let mut req = valid();
            req.cron_schedule = cron.into();
            assert_eq!(
                translate::signal_with_start_request_to_edge(req.clone()).is_ok(),
                delayed
            );
            let caller = Link::WorkflowEvent {
                namespace: "default".into(),
                workflow_id: "caller".into(),
                run_id: run.0.to_string(),
                reference: None,
            };
            let res = service
                .run_system_operation(id, caller, &pending(&req), true)
                .await
                .unwrap();
            assert!(matches!(res, NexusResolution::Completed { .. }), "{res:?}");
            let key = service
                .repo
                .resolve_execution(&ExecutionRef {
                    namespace_id: id,
                    workflow_id: WorkflowId(req.workflow_id),
                    run_id: None,
                })
                .await
                .unwrap()
                .unwrap();
            let history = service.repo.read_history_to_end(key, 0).await.unwrap();
            let HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_start_delay,
                cron_schedule,
                ..
            } = &history[0].kind
            else {
                panic!("expected start")
            };
            assert_eq!(cron_schedule.as_deref(), Some(cron));
            assert_eq!(
                workflow_start_delay
                    .is_some_and(|d| d.is_positive() && d <= time::Duration::hours(1)),
                delayed
            );
        }
    }

    #[tokio::test]
    async fn disabled_at_execution_is_a_terminal_service_failure() {
        let (service, _, id, _, run_id) = update_test_service().await.unwrap();
        let caller = Link::WorkflowEvent {
            namespace: "default".into(),
            workflow_id: "caller".into(),
            run_id: run_id.0.to_string(),
            reference: None,
        };
        let resolution = service
            .run_system_operation(id, caller, &pending(&valid()), false)
            .await
            .unwrap();
        let NexusResolution::Failed { failure } = resolution else {
            panic!("expected terminal failure")
        };
        let failure = tokeira_proto::conversions::common::payload_to_failure(&failure);
        let cause = failure.cause.unwrap();
        assert_eq!(cause.message, format!("Unimplemented: {DISABLED}"));
        assert!(
            matches!(cause.failure_info, Some(FailureInfo::ServerFailureInfo(info)) if info.non_retryable)
        );
    }

    #[tokio::test]
    async fn disabled_operation_leaves_the_workflow_task_started() {
        let (status, events) = complete(schedule(&valid())).await;
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(status.message(), DISABLED);
        assert!(events.is_empty());
    }

    proptest! {
        // Feature: v132-nexus, Property 6: system-endpoint command refusal order
        // The first invalid field decides even if every subsequent field is also invalid.
        #[test]
        fn system_endpoint_command_refusal_order(faults in 0u16..512) {
            let mut request = valid();
            if faults & 32 != 0 { request.namespace = "elsewhere".into(); }
            if faults & 64 != 0 { request.request_id = "client".into(); }
            if faults & 128 != 0 { request.links.push(Default::default()); }
            if faults & 256 != 0 { request.signal_name.clear(); }
            let mut attrs = schedule(&request);
            if faults & 1 != 0 { attrs.nexus_header.insert("key".into(), "value".into()); }
            if faults & 2 != 0 { attrs.service = "TestService".into(); }
            if faults & 4 != 0 { attrs.operation = "unknown".into(); }
            if faults & 8 != 0 { attrs.input = Some(Payload::default()); }
            let outcome = system_request(&attrs, "default", faults & 16 == 0);
            let actual = match outcome {
                Err(EdgeError::BadRequest(message)) => message,
                Err(EdgeError::Unimplemented(message)) if faults.trailing_zeros() == 4 => message,
                Ok(req) if req.namespace == "default" => String::new(),
                other => panic!("unexpected result {other:?}"),
            };
            let expected = match faults.trailing_zeros() {
                0 => "ScheduleNexusOperationCommandAttributes.NexusHeader must be empty when using __temporal_system endpoint",
                1 => r#"service "TestService" not found"#,
                2 => r#"operation "unknown" not found"#,
                3 => "failed to decode input payload: payload item 0: metadata is not set",
                4 => DISABLED,
                5 => r#"Namespace in request "elsewhere" does not match namespace in context "default""#,
                6 => "RequestID should not be set on the request",
                7 => "Links should not be set on the request",
                8 => "signal not set",
                _ => "",
            };
            prop_assert_eq!(actual, expected);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        // Feature: v132-nexus, Property 7: unregistered endpoint at command time
        // Only a missing name fails the task and discards the tentative completion.
        #[test]
        fn unregistered_endpoint_at_command_time(
            names in proptest::collection::btree_set("ep[0-5]", 0..7),
            name in prop_oneof!["ep[0-5]", Just("ep\0".to_owned())]
        ) {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let refusal = runtime.block_on(async {
                let endpoints = NexusEndpointRegistry::default();
                for key in &names {
                    endpoints.create(external(key), 0).await.unwrap();
                }
                command_endpoint(&endpoints, &name).await.unwrap().err()
            });
            prop_assert_eq!(refusal.is_none(), names.contains(&name));
            if let Some(message) = refusal {
                prop_assert_eq!(&message, &format!("endpoint {} not found", go_quote(&name)));
                let mut attrs = schedule(&valid());
                attrs.endpoint = name;
                let (status, events) = runtime.block_on(complete(attrs));
                prop_assert_eq!(status.code(), tonic::Code::InvalidArgument);
                prop_assert!(status.message().ends_with(&message), "{}", status.message());
                assert!(matches!(&events[0].kind, HistoryEventKind::WorkflowTaskFailed {
                    failure_cause: WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes, ..
                }));
                // With no buffered events the retry is transient
                // (service/history/workflow/workflow_task_state_machine.go:320-334 @ v1.32.0).
                prop_assert_eq!(events.len(), 1);
            }
        }

    }
}
