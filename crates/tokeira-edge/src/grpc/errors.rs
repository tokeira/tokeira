use prost::Message as _;
use tokeira_build_info::TEMPORAL_SERVER_COMPAT;
use tokeira_proto::{
    conversions::ProtoConversionError,
    public::temporal::api::{
        enums::v1::{
            NamespaceState as ProtoNamespaceState, ResourceExhaustedCause, ResourceExhaustedScope,
        },
        errordetails::v1::{
            ClientVersionNotSupportedFailure, NamespaceAlreadyExistsFailure,
            NamespaceInvalidStateFailure, PermissionDeniedFailure, ResourceExhaustedFailure,
            ServerVersionNotSupportedFailure,
        },
    },
};
use tonic::{
    Code, Status,
    metadata::{MetadataMap, MetadataValue},
};

use tokeira_storage::NamespaceState;

use super::resource_exhausted::{CAUSE_HEADER, SCOPE_HEADER, SYSTEM_SCOPE};
use crate::{
    errors::{EdgeError, namespace_invalid_state_message},
    routing::SHARD_UNAVAILABLE,
};

impl From<EdgeError> for Status {
    fn from(err: EdgeError) -> Self {
        match err {
            EdgeError::BadRequest(message) => Status::invalid_argument(message),
            EdgeError::Unimplemented(message) => Status::unimplemented(message),
            EdgeError::NotFound(message) => Status::not_found(message),
            EdgeError::AlreadyExists(message) => Status::already_exists(message),
            EdgeError::ResourceExhausted(message) => Status::resource_exhausted(message),
            EdgeError::ConcurrentLimitExceeded(message) => resource_exhausted_status(
                ResourceExhaustedCause::ConcurrentLimit,
                ResourceExhaustedScope::Namespace,
                message,
            ),
            EdgeError::Aborted(message) => Status::aborted(message),
            EdgeError::WorkflowClosing => workflow_closing_status(),
            error @ EdgeError::WorkflowBusy => {
                busy_workflow_resource_exhausted_status(error.to_string())
            }
            EdgeError::LaneOverloaded(message) | EdgeError::StartRefusedForLoad(message) => {
                resource_exhausted_status(
                    ResourceExhaustedCause::SystemOverloaded,
                    ResourceExhaustedScope::System,
                    message,
                )
            }
            error @ EdgeError::PersistenceLimitExceeded => resource_exhausted_status(
                ResourceExhaustedCause::PersistenceLimit,
                ResourceExhaustedScope::System,
                error.to_string(),
            ),
            EdgeError::ConsistentQueryBufferExceeded => busy_workflow_resource_exhausted_status(
                "consistent query buffer is full, this may be caused by too many queries and \
                 workflow not able to process query fast enough"
                    .to_owned(),
            ),
            EdgeError::WorkflowNotReady(message) => workflow_not_ready_status(message),
            EdgeError::QueryFailed { message, failure } => query_failed_status(message, failure),
            EdgeError::QueryTimedOut => Status::deadline_exceeded(err_static(
                "query timed out before a worker could process it",
            )),
            EdgeError::Unauthorized(message) => Status::unauthenticated(message),
            EdgeError::PermissionDenied { message, reason } => {
                permission_denied_status(message, reason.unwrap_or_default())
            }
            EdgeError::Forbidden { action, namespace } => {
                let message = match namespace {
                    Some(namespace) => {
                        format!("forbidden action `{action}` for namespace `{namespace}`")
                    }
                    None => format!("forbidden action `{action}`"),
                };
                Status::permission_denied(message)
            }
            EdgeError::NamespaceNotFound(namespace) => namespace_not_found_status(namespace),
            EdgeError::NamespaceInvalidState {
                namespace,
                state,
                allowed,
            } => namespace_invalid_state_status(namespace, state, allowed),
            error @ (EdgeError::ClientVersionNotSupported { .. }
            | EdgeError::ServerVersionNotSupported { .. }) => version_not_supported_status(error),
            error @ EdgeError::NamespaceAlreadyExists(_) => {
                namespace_already_exists_status(error.to_string())
            }
            EdgeError::WorkflowNotFound {
                namespace: _,
                workflow_id,
            } => {
                // v1.32.0's current-execution lookup rewrites any missing-
                // workflow NotFound to this exact message — workflow id only,
                // no namespace, no run id (`GetCurrentExecution`,
                // common/persistence/execution_manager.go:897-901 @ v1.32.0).
                Status::not_found(format!("workflow not found for ID: {workflow_id}"))
            }
            EdgeError::ActivityNotFound {
                namespace,
                workflow_id,
                activity_id,
            } => Status::not_found(format!("{namespace}/{workflow_id}/{activity_id}")),
            EdgeError::WorkflowAlreadyStarted {
                namespace,
                workflow_id,
                run_id,
            } => workflow_already_started_status(
                format!("{namespace}/{workflow_id} already started as {run_id}"),
                run_id,
                String::new(),
                String::new(),
            ),
            EdgeError::WorkflowStartRejected {
                message,
                run_id,
                first_execution_run_id,
                start_request_id,
            } => workflow_already_started_status(
                message,
                run_id,
                first_execution_run_id,
                start_request_id,
            ),
            EdgeError::BatchOperationAlreadyExists { namespace, job_id } => {
                Status::already_exists(format!("{namespace}/{job_id}"))
            }
            // A batch is a workflow in v1.32.0, and this is what looking for one that
            // isn't there answers
            // (common/persistence/execution_manager.go:898-901 @ v1.32.0).
            EdgeError::BatchOperationNotFound { job_id, .. } => {
                Status::not_found(format!("workflow not found for ID: {job_id}"))
            }
            // The shape of `ErrNamespaceCountLimitServerBusy`
            // (`common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`, the same at
            // v1.31.0), so an SDK backs off as it does from v1.32.0's poll limit. The
            // message stays Tokeira's: v1.32.0's names a per-namespace poller limit, while
            // the emergency cap counts every task poll in the process together.
            error @ EdgeError::TooManyLongPolls => resource_exhausted_status(
                ResourceExhaustedCause::ConcurrentLimit,
                ResourceExhaustedScope::Namespace,
                error.to_string(),
            ),
            // The caller retries, and reaches the owner by its own route. The
            // owner's address stays in this process.
            EdgeError::RemoteRouteUnsupported { .. } => Status::unavailable(SHARD_UNAVAILABLE),
            EdgeError::ServiceUnavailable(message) | EdgeError::StoreUnavailable(message) => {
                Status::unavailable(message)
            }
            EdgeError::NotShardOwner {
                bundle_id,
                current_epoch,
                current_owner_node_id,
            } => {
                // History answers its frontend with ABORTED here, and v1.32.0's
                // frontend turns that into UNAVAILABLE for the client
                // (common/rpc/interceptor/frontend_service_error.go:39-44
                // @ v1.32.0). The metadata names the home for an operator.
                let mut status = Status::unavailable(SHARD_UNAVAILABLE);
                insert_metadata_value(
                    &mut status,
                    "tokeira-bundle-id",
                    bundle_id.0.to_string().as_str(),
                );
                insert_metadata_value(
                    &mut status,
                    "tokeira-current-epoch",
                    current_epoch.0.to_string().as_str(),
                );
                if let Some(owner) = current_owner_node_id {
                    insert_metadata_value(
                        &mut status,
                        "tokeira-current-owner",
                        owner.to_string().as_str(),
                    );
                }
                status
            }
            EdgeError::ActivityExecutionAlreadyStarted {
                message,
                run_id,
                start_request_id,
            } => activity_already_started_status(message, run_id, start_request_id),
            EdgeError::FailedPrecondition(message) => Status::failed_precondition(message),
            EdgeError::ForwardedStatus(status) => *status,
            EdgeError::Internal(message) => Status::internal(message),
        }
    }
}

/// Build the typed `serviceerror.NamespaceNotFound` status expected by Temporal
/// clients. A bare gRPC `NOT_FOUND` is reconstructed as a generic service error;
/// the `NamespaceNotFoundFailure` detail is what makes `errors.As` succeed
/// (`serviceerror/namespace_not_found.go @ go.temporal.io/api v1.62`).
pub(crate) fn namespace_not_found_status(namespace: String) -> Status {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::errordetails::v1::NamespaceNotFoundFailure;

    let message = format!("Namespace {namespace} is not found.");
    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure"
            .to_owned(),
        value: NamespaceNotFoundFailure {
            namespace: namespace.clone(),
        }
        .encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::NotFound as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::NotFound,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// The wire value of a namespace state (`temporal/api/enums/v1/namespace.proto`).
fn namespace_state_to_proto(state: NamespaceState) -> i32 {
    (match state {
        NamespaceState::Registered => ProtoNamespaceState::Registered,
        NamespaceState::Deprecated => ProtoNamespaceState::Deprecated,
        NamespaceState::Deleted => ProtoNamespaceState::Deleted,
    }) as i32
}

/// Build v1.32.0's refusal of a call the namespace's state does not accept:
/// `FailedPrecondition` with the state, the allowed states, and a typed
/// `NamespaceInvalidStateFailure` naming all three
/// (`common/rpc/interceptor/namespace_validator.go:366-386 @ v1.32.0`;
/// `serviceerror/namespace_invalid_state.go:25-62 @ go.temporal.io/api v1.63.5`).
pub(crate) fn namespace_invalid_state_status(
    namespace: String,
    state: NamespaceState,
    allowed: &[NamespaceState],
) -> Status {
    let message = namespace_invalid_state_message(state, allowed);
    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.NamespaceInvalidStateFailure"
            .to_owned(),
        value: NamespaceInvalidStateFailure {
            namespace,
            state: namespace_state_to_proto(state),
            allowed_states: allowed
                .iter()
                .map(|state| namespace_state_to_proto(*state))
                .collect(),
        }
        .encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::FailedPrecondition as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::FailedPrecondition,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build v1.32.0's refusal of a client or server version: `FailedPrecondition` with
/// a typed detail that repeats the versions
/// (`serviceerror/client_version_not_supported.go:46-62`,
/// `serviceerror/server_version_not_supported.go:37-50 @ go.temporal.io/api v1.63.5`).
fn version_not_supported_status(error: EdgeError) -> Status {
    let message = error.to_string();
    let (kind, value) = match error {
        EdgeError::ClientVersionNotSupported {
            version,
            name,
            supported,
        } => (
            "ClientVersionNotSupportedFailure",
            ClientVersionNotSupportedFailure {
                client_version: version,
                client_name: name,
                supported_versions: supported.to_owned(),
            }
            .encode_to_vec(),
        ),
        EdgeError::ServerVersionNotSupported { supported } => (
            "ServerVersionNotSupportedFailure",
            ServerVersionNotSupportedFailure {
                server_version: TEMPORAL_SERVER_COMPAT.to_owned(),
                client_supported_server_versions: supported,
            }
            .encode_to_vec(),
        ),
        _ => return Status::failed_precondition(message),
    };
    let rpc_status = RpcStatus {
        code: Code::FailedPrecondition as i32,
        message: message.clone(),
        details: vec![ProtoAny {
            type_url: format!("type.googleapis.com/temporal.api.errordetails.v1.{kind}"),
            value,
        }],
    };
    Status::with_details_and_metadata(
        Code::FailedPrecondition,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build v1.32.0's refusal of a registration that names an existing namespace:
/// `AlreadyExists` with a typed, empty `NamespaceAlreadyExistsFailure`
/// (`service/frontend/namespace_handler.go:121-127 @ v1.32.0`;
/// `serviceerror/namespace_already_exists.go:28-49 @ go.temporal.io/api v1.63.5`).
pub(crate) fn namespace_already_exists_status(message: String) -> Status {
    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.NamespaceAlreadyExistsFailure"
            .to_owned(),
        value: NamespaceAlreadyExistsFailure {}.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::AlreadyExists as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::AlreadyExists,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build v1.32.0's `serviceerror.WorkflowNotReady` status: FAILED_PRECONDITION
/// with an empty `WorkflowNotReadyFailure` detail so the SDK reconstructs the
/// typed error (`serviceerror/workflow_not_ready.go` @ go.temporal.io/api v1.63.5).
fn workflow_not_ready_status(message: String) -> Status {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::errordetails::v1::WorkflowNotReadyFailure;

    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.WorkflowNotReadyFailure"
            .to_owned(),
        value: WorkflowNotReadyFailure {}.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::FailedPrecondition as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::FailedPrecondition,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build v1.32.0's `serviceerror.QueryFailed` status: INVALID_ARGUMENT with a
/// `QueryFailedFailure` detail carrying the worker's structured failure
/// (`serviceerror/query_failed.go` @ go.temporal.io/api v1.63.5).
fn query_failed_status(message: String, failure: Option<tokeira_types::Payload>) -> Status {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::errordetails::v1::QueryFailedFailure;

    let failure_proto = failure
        .as_ref()
        .map(tokeira_proto::conversions::common::payload_to_failure);
    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.QueryFailedFailure".to_owned(),
        value: QueryFailedFailure {
            failure: failure_proto,
        }
        .encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::InvalidArgument as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::InvalidArgument,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build v1.32.0's `consts.ErrWorkflowClosing` gRPC status: code
/// RESOURCE_EXHAUSTED carrying a `ResourceExhaustedFailure` detail with cause
/// BUSY_WORKFLOW and scope NAMESPACE (consts/const.go:62-67 @ v1.32.0). The Go
/// SDK reconstructs `serviceerror.ResourceExhausted` — including the Cause the
/// corpus asserts — from the `google.rpc.Status` detail in the trailer.
fn workflow_closing_status() -> Status {
    busy_workflow_resource_exhausted_status(
        "workflow operation can not be applied because workflow is closing".to_owned(),
    )
}

/// Build a RESOURCE_EXHAUSTED status carrying a `ResourceExhaustedFailure`
/// detail with cause BUSY_WORKFLOW and scope NAMESPACE — the shape shared by
/// v1.32.0's `ErrWorkflowClosing` and `ErrConsistentQueryBufferExceeded`
/// (consts/const.go:62-77 @ v1.32.0).
fn busy_workflow_resource_exhausted_status(message: String) -> Status {
    resource_exhausted_status(
        ResourceExhaustedCause::BusyWorkflow,
        ResourceExhaustedScope::Namespace,
        message,
    )
}

/// The answer to a worker deployment call that can succeed later, whatever kept it from
/// succeeding now (`ErrTooManyRequests`, service/worker/workerdeployment/util.go:106 and
/// client.go:1649-1664 @ v1.32.0).
pub(super) fn deployment_busy_status(deployment_name: &str) -> Status {
    busy_workflow_resource_exhausted_status(format!(
        "too many requests issued to Worker Deployment '{deployment_name}'. Please try again later"
    ))
}

/// Deployment, version and task queue limits all have namespace scope.
/// service/worker/workerdeployment/client.go:383-404,1531-1534 @ v1.32.0
pub(super) fn deployment_limit_status(message: String) -> Status {
    resource_exhausted_status(
        ResourceExhaustedCause::WorkerDeploymentLimits,
        ResourceExhaustedScope::Namespace,
        message,
    )
}

/// Build a RESOURCE_EXHAUSTED status carrying a `ResourceExhaustedFailure`
/// detail with `cause` and `scope`. The Go SDK reconstructs
/// `serviceerror.ResourceExhausted` — including the Cause and Scope the corpus
/// asserts — from the `google.rpc.Status` detail in the trailer.
fn resource_exhausted_status(
    cause: ResourceExhaustedCause,
    scope: ResourceExhaustedScope,
    message: String,
) -> Status {
    let failure = ResourceExhaustedFailure {
        cause: cause as i32,
        scope: scope as i32,
    };
    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
            .to_owned(),
        value: failure.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::ResourceExhausted as i32,
        message: message.clone(),
        details: vec![detail],
    };
    // The frontend calls Go's String() on both enums. Prost's as_str_name()
    // gives the longer proto identifiers. Keep the mapping exhaustive so a
    // new cause requires checking its public spelling.
    // common/rpc/interceptor/frontend_service_error.go:16-20,45-49 @ v1.32.0
    // enums/v1/failed_cause.pb.go:566-596,644-656 in go.temporal.io/api v1.63.5
    let cause = match cause {
        ResourceExhaustedCause::Unspecified => "Unspecified",
        ResourceExhaustedCause::RpsLimit => "RpsLimit",
        ResourceExhaustedCause::ConcurrentLimit => "ConcurrentLimit",
        ResourceExhaustedCause::SystemOverloaded => "SystemOverloaded",
        ResourceExhaustedCause::PersistenceLimit => "PersistenceLimit",
        ResourceExhaustedCause::BusyWorkflow => "BusyWorkflow",
        ResourceExhaustedCause::ApsLimit => "ApsLimit",
        ResourceExhaustedCause::PersistenceStorageLimit => "PersistenceStorageLimit",
        ResourceExhaustedCause::CircuitBreakerOpen => "CircuitBreakerOpen",
        ResourceExhaustedCause::OpsLimit => "OpsLimit",
        ResourceExhaustedCause::WorkerDeploymentLimits => "WorkerDeploymentLimits",
    };
    let scope = match scope {
        ResourceExhaustedScope::Unspecified => "Unspecified",
        ResourceExhaustedScope::Namespace => "Namespace",
        ResourceExhaustedScope::System => SYSTEM_SCOPE,
    };
    let mut metadata = MetadataMap::new();
    metadata.insert(CAUSE_HEADER, MetadataValue::from_static(cause));
    metadata.insert(SCOPE_HEADER, MetadataValue::from_static(scope));
    Status::with_details_and_metadata(
        Code::ResourceExhausted,
        message,
        rpc_status.encode_to_vec().into(),
        metadata,
    )
}

/// Build the typed `WorkflowExecutionAlreadyStarted` gRPC status.
///
/// v1.32.0 returns an id-conflict (`WORKFLOW_ID_CONFLICT_POLICY_FAIL` / a non-reusable
/// id-reuse policy) as code `AlreadyExists` carrying a `WorkflowExecutionAlreadyStartedFailure`
/// detail (`go.temporal.io/api serviceerror/workflow_execution_already_started.go`). The
/// client reconstructs the typed `serviceerror.WorkflowExecutionAlreadyStarted` by reading the
/// `google.rpc.Status` from the `grpc-status-details-bin` trailer and matching code ==
/// AlreadyExists AND the first detail's type (`serviceerror/convert.go`). That typed error is
/// what lets a Nexus `WorkflowRunOperation` handler surface a `WorkflowExecutionAlreadyStarted`
/// application error to the caller (`TestNexusAsyncOperationWithMultipleCallers`); a bare
/// `AlreadyExists` would reconstruct as a generic error and lose the type. See
/// [`activity_already_started_status`] for the hand-encoded `Status`/`Any` wrapper rationale.
pub(crate) fn workflow_already_started_status(
    message: String,
    run_id: String,
    first_execution_run_id: String,
    start_request_id: String,
) -> Status {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::errordetails::v1::WorkflowExecutionAlreadyStartedFailure;

    let failure = WorkflowExecutionAlreadyStartedFailure {
        first_execution_run_id,
        start_request_id,
        run_id,
    };
    let detail = ProtoAny {
        type_url:
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure"
                .to_owned(),
        value: failure.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::AlreadyExists as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::AlreadyExists,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build the typed `ActivityExecutionAlreadyStarted` gRPC status.
///
/// The targeted release returns this as code `AlreadyExists` carrying an
/// `ActivityExecutionAlreadyStartedFailure` detail (`StartRequestId`/`RunId`)
/// (`go.temporal.io/api serviceerror/activity_execution_already_started.go`). The
/// client recovers the typed error by reading the `google.rpc.Status` from the
/// `grpc-status-details-bin` trailer and matching code == AlreadyExists AND the
/// first detail's type (`serviceerror/convert.go`). tonic 0.11 has no Temporal
/// detail support, so we encode the `google.rpc.Status` wrapper by hand: the detail
/// is wrapped in a protobuf `Any` whose `type_url` is the fully-qualified message
/// name Go's `anypb.New` emits.
fn activity_already_started_status(
    message: String,
    run_id: String,
    start_request_id: String,
) -> Status {
    use prost::Message as _;
    use tokeira_proto::public::temporal::api::errordetails::v1::ActivityExecutionAlreadyStartedFailure;

    let failure = ActivityExecutionAlreadyStartedFailure {
        start_request_id,
        run_id,
    };
    let detail = ProtoAny {
        type_url:
            "type.googleapis.com/temporal.api.errordetails.v1.ActivityExecutionAlreadyStartedFailure"
                .to_owned(),
        value: failure.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::AlreadyExists as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::AlreadyExists,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Build v1.32.0's stock-default rejection for the deprecated Worker
/// Versioning v0.1 (Version Set-based) data APIs. The gate
/// (`frontend.workerVersioningDataAPIs`) defaults to **false**
/// (`common/dynamicconfig/constants.go:1159-1163` @ v1.32.0), so an
/// out-of-the-box server refuses `UpdateWorkerBuildIdCompatibility` and
/// `GetWorkerBuildIdCompatibility` with this exact PermissionDenied — checked
/// first within the handler, before any request-field validation
/// (`service/frontend/workflow_handler.go:5522-5583`,
/// `service/frontend/errors.go:112`; upstream's namespace-validator
/// interceptor still runs ahead of the handler, a layer tokeira does not
/// model). tokeira has no dynamic config, so the gate is permanently off and
/// this rejection *is* the conformant behaviour.
pub(crate) fn worker_versioning_v1_disabled_status() -> Status {
    worker_versioning_disabled_status(
        "Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.",
    )
}

/// Build v1.32.0's stock-default rejection for the deprecated Worker
/// Versioning v0.2 (Rules-based) APIs. The rules gate
/// (`frontend.workerVersioningRuleAPIs`) defaults to **false**
/// (`common/dynamicconfig/constants.go:1169-1173` @ v1.32.0), refusing
/// `UpdateWorkerVersioningRules` / `GetWorkerVersioningRules` with this exact
/// PermissionDenied before any request-field validation.
/// `GetWorkerTaskReachability` is gated by the **v0.1 data flag** but returns
/// this **v0.2 message** — a deliberate upstream cross-wiring
/// (`service/frontend/workflow_handler.go:5683-5685`); with both gates
/// permanently off in tokeira the observable result is this same status.
pub(crate) fn worker_versioning_v2_disabled_status() -> Status {
    worker_versioning_disabled_status(
        "Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace.",
    )
}

/// PERMISSION_DENIED carrying a `PermissionDeniedFailure` detail with an empty
/// `reason`, matching `serviceerror.NewPermissionDenied(message, "")`
/// (`go.temporal.io/api serviceerror/permission_denied.go` @ v1.63.5) so SDK
/// clients reconstruct the typed `serviceerror.PermissionDenied` from the
/// `grpc-status-details-bin` trailer.
fn worker_versioning_disabled_status(message: &'static str) -> Status {
    permission_denied_status(message.to_owned(), String::new())
}

/// Build Temporal's typed authorization denial.
fn permission_denied_status(message: String, reason: String) -> Status {
    let detail = ProtoAny {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.PermissionDeniedFailure"
            .to_owned(),
        value: PermissionDeniedFailure { reason }.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: Code::PermissionDenied as i32,
        message: message.clone(),
        details: vec![detail],
    };
    Status::with_details_and_metadata(
        Code::PermissionDenied,
        message,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Minimal `google.rpc.Status` mirror for the `grpc-status-details-bin` trailer.
/// Not generated (no temporal proto pulls `google/rpc/status.proto` into our
/// build), so it is hand-defined to the stable field numbers.
#[derive(Clone, PartialEq, ::prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<ProtoAny>,
}

/// Minimal `google.protobuf.Any` mirror (hand-defined to avoid a `prost-types`
/// dependency for this single call site).
#[derive(Clone, PartialEq, ::prost::Message)]
struct ProtoAny {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

/// The typed details a status carries, as type URL and encoded message pairs.
#[cfg(test)]
pub(crate) fn status_details(status: &Status) -> Vec<(String, Vec<u8>)> {
    RpcStatus::decode(status.details())
        .expect("decode google.rpc.Status")
        .details
        .into_iter()
        .map(|detail| (detail.type_url, detail.value))
        .collect()
}

fn err_static(message: &'static str) -> &'static str {
    message
}

fn insert_metadata_value(status: &mut Status, key: &'static str, value: &str) {
    if let Ok(value) = MetadataValue::try_from(value) {
        status.metadata_mut().insert(key, value);
    }
}

/// Preserve the status of frontend checks even when translation delays a
/// refusal until earlier checks have run.
pub fn proto_conversion_status(err: ProtoConversionError) -> Status {
    match err {
        ProtoConversionError::Unimplemented(message) => Status::unimplemented(message),
        ProtoConversionError::Internal(message) => Status::internal(message),
        other => Status::invalid_argument(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc::runtime_adapter::registry_error_to_edge;
    use tokeira_runtime::RegistryError;
    use tonic::Code;

    #[test]
    fn deployment_limit_reports_namespace_scope_and_worker_deployment_cause() {
        let status: Status =
            registry_error_to_edge(RegistryError::DeploymentLimitReached(100)).into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(
            status.message(),
            "reached maximum deployments in namespace (100)"
        );
        let rpc = RpcStatus::decode(status.details()).unwrap();
        assert_eq!(rpc.message, status.message());
        assert_eq!(rpc.details.len(), 1);
        let detail = &rpc.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
        );
        let failure = ResourceExhaustedFailure::decode(detail.value.as_slice()).unwrap();
        assert_eq!(
            failure.cause,
            ResourceExhaustedCause::WorkerDeploymentLimits as i32
        );
        assert_eq!(failure.scope, ResourceExhaustedScope::Namespace as i32);
        assert_eq!(
            status.metadata().get(CAUSE_HEADER).unwrap(),
            "WorkerDeploymentLimits"
        );
        assert_eq!(status.metadata().get(SCOPE_HEADER).unwrap(), "Namespace");
    }

    #[test]
    fn edge_errors_map_to_expected_grpc_codes() {
        let cases = [
            (
                EdgeError::BadRequest("bad".to_string()),
                Code::InvalidArgument,
            ),
            (
                EdgeError::Unimplemented("todo".to_string()),
                Code::Unimplemented,
            ),
            (EdgeError::NotFound("missing".to_string()), Code::NotFound),
            (
                EdgeError::AlreadyExists("duplicate".to_string()),
                Code::AlreadyExists,
            ),
            (
                EdgeError::ResourceExhausted("full".to_string()),
                Code::ResourceExhausted,
            ),
            (
                EdgeError::Unauthorized("nope".to_string()),
                Code::Unauthenticated,
            ),
            (
                EdgeError::PermissionDenied {
                    message: "Request unauthorized.".to_owned(),
                    reason: None,
                },
                Code::PermissionDenied,
            ),
            (
                EdgeError::Forbidden {
                    action: "operator_read",
                    namespace: Some("default".to_string()),
                },
                Code::PermissionDenied,
            ),
            (
                EdgeError::NamespaceNotFound("missing".to_string()),
                Code::NotFound,
            ),
            (
                EdgeError::WorkflowNotFound {
                    namespace: "default".to_string(),
                    workflow_id: "wf".to_string(),
                },
                Code::NotFound,
            ),
            (
                EdgeError::ActivityNotFound {
                    namespace: "default".to_string(),
                    workflow_id: "wf".to_string(),
                    activity_id: "act".to_string(),
                },
                Code::NotFound,
            ),
            (
                EdgeError::WorkflowAlreadyStarted {
                    namespace: "default".to_string(),
                    workflow_id: "wf".to_string(),
                    run_id: "run".to_string(),
                },
                Code::AlreadyExists,
            ),
            (
                EdgeError::NamespaceInvalidState {
                    namespace: "default".to_string(),
                    state: NamespaceState::Deleted,
                    allowed: crate::errors::NAMESPACE_STATES_DEFAULT,
                },
                Code::FailedPrecondition,
            ),
            (
                EdgeError::NamespaceAlreadyExists("default".to_string()),
                Code::AlreadyExists,
            ),
            (EdgeError::TooManyLongPolls, Code::ResourceExhausted),
            (
                EdgeError::RemoteRouteUnsupported {
                    target: "other".to_string(),
                },
                Code::Unavailable,
            ),
            (
                EdgeError::NotShardOwner {
                    bundle_id: tokeira_types::ShardId(3),
                    current_epoch: tokeira_types::ShardEpoch(7),
                    current_owner_node_id: None,
                },
                Code::Unavailable,
            ),
            (
                EdgeError::FailedPrecondition("workflow is already paused".to_string()),
                Code::FailedPrecondition,
            ),
            (EdgeError::Internal("boom".to_string()), Code::Internal),
        ];

        for (err, code) in cases {
            let status: Status = err.into();
            assert_eq!(status.code(), code);
        }
    }

    /// An update to a paused workflow answers v1.32.0's plain FailedPrecondition,
    /// and one to a workflow whose task keeps failing its WorkflowNotReady, with
    /// the typed detail (`updateworkflow/api.go:128-143 @ v1.32.0`).
    #[test]
    fn update_refusals_answer_as_v1_31_0_does() {
        let paused = Status::from(EdgeError::from(anyhow::Error::from(
            tokeira_runtime::UpdatePaused,
        )));
        assert_eq!(paused.code(), Code::FailedPrecondition);
        assert_eq!(
            paused.message(),
            "Workflow is paused. Cannot update the workflow."
        );
        assert!(
            RpcStatus::decode(paused.details())
                .map(|rpc| rpc.details.is_empty())
                .unwrap_or(true),
            "a paused workflow's refusal carries no typed detail"
        );

        let failing = Status::from(EdgeError::from(anyhow::Error::from(
            tokeira_runtime::WorkflowNotReady {
                message: tokeira_runtime::UPDATE_WORKFLOW_TASK_FAILING,
            },
        )));
        assert_eq!(failing.code(), Code::FailedPrecondition);
        assert_eq!(
            failing.message(),
            "Unable to perform workflow execution update due to Workflow Task in failed state."
        );
        let rpc = RpcStatus::decode(failing.details()).expect("google.rpc.Status");
        assert_eq!(
            rpc.details[0].type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowNotReadyFailure"
        );
    }

    #[test]
    fn authorization_denial_has_exact_message_and_typed_reason() {
        for (reason, expected) in [
            (None, ""),
            (Some("namespace policy".to_owned()), "namespace policy"),
        ] {
            let status = Status::from(EdgeError::PermissionDenied {
                message: "Request unauthorized.".to_owned(),
                reason,
            });
            assert_eq!(status.code(), Code::PermissionDenied);
            assert_eq!(status.message(), "Request unauthorized.");
            let rpc = RpcStatus::decode(status.details()).expect("google.rpc.Status");
            let detail = PermissionDeniedFailure::decode(rpc.details[0].value.as_slice())
                .expect("PermissionDeniedFailure");
            assert_eq!(detail.reason, expected);
        }
    }

    /// A lost shard, a run routed elsewhere and a run with no known owner get one
    /// answer, and it names no node.
    #[test]
    fn every_unavailable_shard_gives_one_retryable_answer() {
        for error in [
            EdgeError::NotShardOwner {
                bundle_id: tokeira_types::ShardId(4),
                current_epoch: tokeira_types::ShardEpoch(11),
                current_owner_node_id: Some(tokeira_types::IncarnationId::new()),
            },
            EdgeError::RemoteRouteUnsupported {
                target: "10.0.0.7:7233".to_string(),
            },
            EdgeError::ServiceUnavailable(SHARD_UNAVAILABLE.to_string()),
        ] {
            assert_eq!(
                error.status_code(),
                http::StatusCode::SERVICE_UNAVAILABLE,
                "{error}"
            );
            assert_eq!(
                crate::workflow_service::grpc_error_code(&error),
                "unavailable",
                "{error}"
            );
            let status = Status::from(error);
            assert_eq!(status.code(), Code::Unavailable);
            assert_eq!(
                status.message(),
                "shard unavailable, please backoff and retry"
            );
        }
    }

    #[test]
    fn not_shard_owner_status_carries_routing_hints() {
        let status: Status = EdgeError::NotShardOwner {
            bundle_id: tokeira_types::ShardId(4),
            current_epoch: tokeira_types::ShardEpoch(11),
            current_owner_node_id: None,
        }
        .into();

        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(
            status.message(),
            "shard unavailable, please backoff and retry"
        );
        assert_eq!(status.metadata().get("tokeira-bundle-id").unwrap(), "4");
        assert_eq!(
            status.metadata().get("tokeira-current-epoch").unwrap(),
            "11"
        );
    }

    #[test]
    fn callers_waiting_while_the_shard_leaves_are_told_to_ask_again() {
        for (error, message) in [
            (
                anyhow::Error::new(tokeira_runtime::UpdateAbortedByServer),
                "workflow update was aborted",
            ),
            (
                anyhow::Error::new(tokeira_runtime::BufferedQueryCleared),
                "buffered query cleared, please retry",
            ),
        ] {
            let status: Status = EdgeError::from(error).into();
            assert_eq!(status.code(), Code::Unavailable, "{message}");
            assert_eq!(status.message(), message);
        }
    }

    #[test]
    fn activity_already_started_status_carries_typed_detail() {
        use prost::Message as _;
        use tokeira_proto::public::temporal::api::errordetails::v1::ActivityExecutionAlreadyStartedFailure;

        // The SDK's serviceerror decode (convert.go) keys off code == AlreadyExists
        // AND the first google.rpc.Status detail being an
        // ActivityExecutionAlreadyStartedFailure. Assert both round-trip on the wire.
        let status: Status = EdgeError::ActivityExecutionAlreadyStarted {
            message: "activity execution already started".to_string(),
            run_id: "run-123".to_string(),
            start_request_id: "req-abc".to_string(),
        }
        .into();

        assert_eq!(status.code(), Code::AlreadyExists);
        assert_eq!(status.message(), "activity execution already started");

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        assert_eq!(rpc_status.code, Code::AlreadyExists as i32);
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ActivityExecutionAlreadyStartedFailure"
        );
        let failure = ActivityExecutionAlreadyStartedFailure::decode(detail.value.as_slice())
            .expect("decode failure detail");
        assert_eq!(failure.run_id, "run-123");
        assert_eq!(failure.start_request_id, "req-abc");
    }

    #[test]
    fn concurrent_limit_status_carries_its_cause_and_scope() {
        use tokeira_proto::public::temporal::api::{
            enums::v1::ResourceExhaustedScope, errordetails::v1::ResourceExhaustedFailure,
        };

        // `TestReturnUpdateInFlightLimitError` asserts the reconstructed
        // `serviceerror.ResourceExhausted`'s Cause and Scope
        // (`tests/update_workflow_test.go:5818-5870 @ v1.32.0`).
        let message = "limit on number of concurrent in-flight updates has been reached (1)";
        let status: Status = EdgeError::ConcurrentLimitExceeded(message.to_owned()).into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), message);
        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
        );
        let failure =
            ResourceExhaustedFailure::decode(detail.value.as_slice()).expect("decode detail");
        assert_eq!(
            failure.cause,
            ResourceExhaustedCause::ConcurrentLimit as i32
        );
        assert_eq!(failure.scope, ResourceExhaustedScope::Namespace as i32);
        // The same cause and scope by name, for the response headers
        // (`common/rpc/interceptor/frontend_service_error.go:45-49 @ v1.32.0`).
        assert_eq!(
            status.metadata().get(CAUSE_HEADER).unwrap(),
            "ConcurrentLimit"
        );
        assert_eq!(status.metadata().get(SCOPE_HEADER).unwrap(), "Namespace");
    }

    #[test]
    fn a_poll_over_the_emergency_cap_answers_the_concurrent_limit_shape() {
        // `ErrNamespaceCountLimitServerBusy`
        // (`common/rpc/interceptor/concurrent_request_limit.go @ v1.32.0`).
        let status: Status = EdgeError::TooManyLongPolls.into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "too many concurrent long polls");
        assert_eq!(
            decode_resource_exhausted(&status),
            (
                ResourceExhaustedCause::ConcurrentLimit as i32,
                ResourceExhaustedScope::Namespace as i32
            )
        );
    }

    fn decode_resource_exhausted(status: &Status) -> (i32, i32) {
        use tokeira_proto::public::temporal::api::errordetails::v1::ResourceExhaustedFailure;

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
        );
        let failure =
            ResourceExhaustedFailure::decode(detail.value.as_slice()).expect("decode detail");
        (failure.cause, failure.scope)
    }

    #[test]
    fn a_busy_run_answers_v1_31_0s_busy_workflow() {
        // `ErrResourceExhaustedBusyWorkflow` (`service/history/consts/const.go @ v1.32.0`).
        let error = EdgeError::from(anyhow::Error::new(tokeira_runtime::WorkflowBusy));
        assert_eq!(error.status_code(), http::StatusCode::TOO_MANY_REQUESTS);
        let status: Status = error.into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "Workflow is busy.");
        assert_eq!(
            decode_resource_exhausted(&status),
            (
                ResourceExhaustedCause::BusyWorkflow as i32,
                ResourceExhaustedScope::Namespace as i32
            )
        );
    }

    #[test]
    fn an_overloaded_lane_answers_the_system_overloaded_shape() {
        // The shape of `ErrCacheFull` (`common/cache/lru.go @ v1.32.0`).
        let error = EdgeError::from(anyhow::Error::new(tokeira_runtime::LaneOverloaded));
        assert_eq!(error.status_code(), http::StatusCode::TOO_MANY_REQUESTS);
        let status: Status = error.into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(
            status.message(),
            tokeira_runtime::LaneOverloaded.to_string()
        );
        assert_eq!(
            decode_resource_exhausted(&status),
            (
                ResourceExhaustedCause::SystemOverloaded as i32,
                ResourceExhaustedScope::System as i32
            )
        );
    }

    #[test]
    fn a_start_refused_for_load_answers_the_system_overloaded_shape() {
        // The shape of `ErrCacheFull` (`common/cache/lru.go @ v1.32.0`).
        let error = EdgeError::from(anyhow::Error::new(tokeira_runtime::StartRefusedForLoad));
        assert!(matches!(error, EdgeError::StartRefusedForLoad(_)));
        assert_eq!(error.status_code(), http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.action_name(), "start_refused_for_load");
        let status: Status = error.into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(
            status.message(),
            "The server is at capacity; retry the start after a backoff."
        );
        assert_eq!(
            decode_resource_exhausted(&status),
            (
                ResourceExhaustedCause::SystemOverloaded as i32,
                ResourceExhaustedScope::System as i32
            )
        );
    }

    #[test]
    fn persistence_limit_status_matches_v1_31_0s_system_limit() {
        use tokeira_proto::public::temporal::api::{
            enums::v1::ResourceExhaustedScope, errordetails::v1::ResourceExhaustedFailure,
        };

        // `ErrPersistenceSystemLimitExceeded`
        // (`common/persistence/persistence_rate_limited_clients.go:23-28 @ v1.32.0`).
        let status: Status = EdgeError::PersistenceLimitExceeded.into();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "System Persistence Max QPS Reached.");
        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = ResourceExhaustedFailure::decode(rpc_status.details[0].value.as_slice())
            .expect("decode detail");
        assert_eq!(
            failure.cause,
            ResourceExhaustedCause::PersistenceLimit as i32
        );
        assert_eq!(failure.scope, ResourceExhaustedScope::System as i32);
    }

    #[test]
    fn namespace_invalid_state_status_carries_typed_detail() {
        let status: Status = EdgeError::NamespaceInvalidState {
            namespace: "orders".to_owned(),
            state: NamespaceState::Deprecated,
            allowed: crate::errors::NAMESPACE_STATES_REGISTERED,
        }
        .into();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            "Namespace has invalid state: Deprecated. Must be Registered."
        );

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        assert_eq!(rpc_status.code, Code::FailedPrecondition as i32);
        assert_eq!(rpc_status.message, status.message());
        assert_eq!(rpc_status.details.len(), 1);
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.NamespaceInvalidStateFailure"
        );
        let failure = NamespaceInvalidStateFailure::decode(detail.value.as_slice())
            .expect("decode namespace-invalid-state detail");
        assert_eq!(failure.namespace, "orders");
        assert_eq!(failure.state, ProtoNamespaceState::Deprecated as i32);
        assert_eq!(
            failure.allowed_states,
            vec![ProtoNamespaceState::Registered as i32]
        );

        let status: Status = EdgeError::NamespaceInvalidState {
            namespace: "orders".to_owned(),
            state: NamespaceState::Deleted,
            allowed: crate::errors::NAMESPACE_STATES_DEFAULT,
        }
        .into();
        assert_eq!(
            status.message(),
            "Namespace has invalid state: Deleted. Must be Registered or Deprecated."
        );
        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = NamespaceInvalidStateFailure::decode(rpc_status.details[0].value.as_slice())
            .expect("decode namespace-invalid-state detail");
        assert_eq!(failure.state, ProtoNamespaceState::Deleted as i32);
        assert_eq!(
            failure.allowed_states,
            vec![
                ProtoNamespaceState::Registered as i32,
                ProtoNamespaceState::Deprecated as i32
            ]
        );
    }

    #[test]
    fn namespace_already_exists_status_carries_typed_detail() {
        let status: Status = EdgeError::NamespaceAlreadyExists("my \"orders\"".to_owned()).into();
        assert_eq!(status.code(), Code::AlreadyExists);
        assert_eq!(
            status.message(),
            r#"Namespace "my \"orders\"" already exists"#
        );

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        assert_eq!(rpc_status.code, Code::AlreadyExists as i32);
        assert_eq!(rpc_status.message, status.message());
        assert_eq!(rpc_status.details.len(), 1);
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.NamespaceAlreadyExistsFailure"
        );
        assert!(detail.value.is_empty());
    }

    #[test]
    fn namespace_not_found_status_carries_typed_detail() {
        use prost::Message as _;
        use tokeira_proto::public::temporal::api::errordetails::v1::NamespaceNotFoundFailure;

        let status: Status = EdgeError::NamespaceNotFound("namespace-id".to_owned()).into();
        assert_eq!(status.code(), Code::NotFound);

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure"
        );
        let failure = NamespaceNotFoundFailure::decode(detail.value.as_slice())
            .expect("decode namespace-not-found detail");
        assert_eq!(failure.namespace, "namespace-id");
    }

    #[test]
    fn workflow_already_started_status_carries_typed_detail() {
        use prost::Message as _;
        use tokeira_proto::public::temporal::api::errordetails::v1::WorkflowExecutionAlreadyStartedFailure;

        // A Nexus `WorkflowRunOperation` handler relies on the SDK reconstructing
        // `serviceerror.WorkflowExecutionAlreadyStarted` from this status (code ==
        // AlreadyExists AND the first google.rpc.Status detail being a
        // WorkflowExecutionAlreadyStartedFailure) so the caller observes a
        // `WorkflowExecutionAlreadyStarted` application error. A bare AlreadyExists would
        // lose the type. Assert both round-trip on the wire.
        let status: Status = EdgeError::WorkflowAlreadyStarted {
            namespace: "ns".to_string(),
            workflow_id: "wf-1".to_string(),
            run_id: "run-xyz".to_string(),
        }
        .into();

        assert_eq!(status.code(), Code::AlreadyExists);

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        assert_eq!(rpc_status.code, Code::AlreadyExists as i32);
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure"
        );
        let failure = WorkflowExecutionAlreadyStartedFailure::decode(detail.value.as_slice())
            .expect("decode failure detail");
        assert_eq!(failure.run_id, "run-xyz");
    }
}
