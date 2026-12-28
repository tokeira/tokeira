//! Typed error surface for the edge crate.
//!
//! Every variant of [`EdgeError`] maps to a specific HTTP/gRPC status code so
//! that the gRPC translation layer can produce correct status responses without
//! inspecting error messages. Keeping the classification here (rather than in
//! the gRPC handlers) means the business-logic layer in `workflow_service`
//! can return rich, testable errors while the transport layer stays thin.

use http::StatusCode;
use thiserror::Error;
use tokeira_build_info::TEMPORAL_SERVER_COMPAT;
use tokeira_storage::{
    ConflictsExhausted, NamespaceState,
    codec::{UnknownStoredForm, is_undecodable},
};
use tokeira_types::{BundleId, IncarnationId, ShardEpoch};

/// The public answer to a call that needs a record in a form this node doesn't
/// know. It names neither the record nor the node.
const UNREADABLE_STORED_DATA: &str = "stored data is not readable by this node, please retry";

/// The public answer to a call that met a conflict in all of its tries. It
/// changed nothing, and v1.32.0 answers a failed write condition with
/// UNAVAILABLE as well (`service/history/handler.go:2291-2294 @ v1.32.0`).
///
/// The text says no more than what holds for every cause: another write to the
/// same data, or a change of the schema, after which DSQL refuses a read too.
pub(crate) const CONFLICTS_EXHAUSTED: &str = "other changes to the store came first, please retry";

/// The states every call accepts unless v1.32.0 names the call
/// (`common/rpc/interceptor/namespace_validator.go:54-57 @ v1.32.0`).
pub const NAMESPACE_STATES_DEFAULT: &[NamespaceState] =
    &[NamespaceState::Registered, NamespaceState::Deprecated];

/// The only state that accepts a call that starts new work
/// (`common/rpc/interceptor/namespace_validator.go:42-47 @ v1.32.0`).
pub const NAMESPACE_STATES_REGISTERED: &[NamespaceState] = &[NamespaceState::Registered];

/// A state as v1.32.0's enum prints it in an error message
/// (`enums/v1/namespace.pb.go:57-70 @ go.temporal.io/api v1.63.5`).
#[must_use]
fn namespace_state_name(state: NamespaceState) -> &'static str {
    match state {
        NamespaceState::Registered => "Registered",
        NamespaceState::Deprecated => "Deprecated",
        NamespaceState::Deleted => "Deleted",
    }
}

/// The refusal message for a namespace in a state the call does not accept
/// (`serviceerror/namespace_invalid_state.go:26-41 @ go.temporal.io/api v1.63.5`).
#[must_use]
pub(crate) fn namespace_invalid_state_message(
    state: NamespaceState,
    allowed: &[NamespaceState],
) -> String {
    let allowed = allowed
        .iter()
        .map(|state| namespace_state_name(*state))
        .collect::<Vec<_>>()
        .join(" or ");
    format!(
        "Namespace has invalid state: {}. Must be {allowed}.",
        namespace_state_name(state)
    )
}

/// Common error surface for edge handlers.
///
/// The edge should classify errors into request/protocol failures, admission/routing
/// failures, and internal failures. Doing this at the boundary gives callers a
/// stable contract even if the internal implementation changes.
#[derive(Debug, Error)]
pub enum EdgeError {
    /// Preserve the execution owner's protocol status, including authentication
    /// and cancellation, through the poll adapter without reclassifying it.
    #[error("{0}")]
    ForwardedStatus(Box<tonic::Status>),

    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("unimplemented: {0}")]
    Unimplemented(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),

    /// An update refused for the run's in-flight update count or in-flight
    /// payload limit. RESOURCE_EXHAUSTED with cause CONCURRENT_LIMIT, scope
    /// NAMESPACE and v1.32.0's message, which the corpus asserts
    /// (`update/registry.go:398-436`; `TestReturnUpdateInFlightLimitError`,
    /// `tests/update_workflow_test.go:5818-5870 @ v1.32.0`).
    #[error("{0}")]
    ConcurrentLimitExceeded(String),

    /// A retryable operation abort with its public message preserved.
    #[error("aborted: {0}")]
    Aborted(String),

    /// v1.32.0's `consts.ErrWorkflowClosing`: a signal (or update) arrived
    /// while the workflow has a close attempt bouncing off buffered events
    /// with a started WFT retrying it. RESOURCE_EXHAUSTED with cause
    /// BUSY_WORKFLOW, scope NAMESPACE, and this exact message — the corpus
    /// asserts cause and message verbatim (consts/const.go:62-67 @ v1.32.0).
    #[error("workflow operation can not be applied because workflow is closing")]
    WorkflowClosing,

    /// The run already holds its share of its lane's pending commands.
    /// v1.32.0's `consts.ErrResourceExhaustedBusyWorkflow`: RESOURCE_EXHAUSTED
    /// with cause BUSY_WORKFLOW, scope NAMESPACE, and this exact message
    /// (`service/history/consts/const.go @ v1.32.0`).
    #[error("Workflow is busy.")]
    WorkflowBusy,

    /// The run's lane holds its whole budget of pending commands. The shape of
    /// v1.32.0's `ErrCacheFull`: RESOURCE_EXHAUSTED with cause
    /// SYSTEM_OVERLOADED and scope SYSTEM (`common/cache/lru.go @ v1.32.0`);
    /// the message is the runtime's own.
    #[error("{0}")]
    LaneOverloaded(String),

    /// A client's start was about to create a run while the engine is
    /// overloaded, and the start limit had no place for it; nothing was
    /// written (`load-driven-admission`). The same shape as
    /// [`EdgeError::LaneOverloaded`], v1.32.0's `ErrCacheFull`:
    /// RESOURCE_EXHAUSTED, cause SYSTEM_OVERLOADED, scope SYSTEM
    /// (`common/cache/lru.go @ v1.32.0`, unchanged from v1.31.0), with the
    /// runtime's own message. A variant of its own keeps start refusals apart
    /// from lane refusals in metrics.
    #[error("{0}")]
    StartRefusedForLoad(String),

    /// Storage had no free database connection for the request, which did not
    /// run. v1.32.0's `ErrPersistenceSystemLimitExceeded`: RESOURCE_EXHAUSTED
    /// with cause PERSISTENCE_LIMIT, scope SYSTEM and this exact message
    /// (`common/persistence/persistence_rate_limited_clients.go:23-28
    /// @ v1.32.0`). Its frontend masks only INTERNAL and UNKNOWN errors, so
    /// clients see this status and retry it with backoff.
    #[error("System Persistence Max QPS Reached.")]
    PersistenceLimitExceeded,

    /// v1.32.0's `consts.ErrConsistentQueryBufferExceeded`: a query overflowed
    /// the run's consistent-query buffer (capacity 1). RESOURCE_EXHAUSTED with
    /// cause BUSY_WORKFLOW, scope NAMESPACE, and this exact message — the
    /// corpus asserts type and message (consts/const.go:72-77 +
    /// queryworkflow/api.go:191-194 @ v1.32.0).
    #[error(
        "consistent query buffer is full, this may be caused by too many queries and workflow \
         not able to process query fast enough"
    )]
    ConsistentQueryBufferExceeded,

    /// v1.32.0's `serviceerror.WorkflowNotReady`: a query arrived while the
    /// workflow cannot serve one (closed before any WFT started, first WFT
    /// still pending on backoff past the query deadline, or the WFT stuck
    /// failing). gRPC FAILED_PRECONDITION with a `WorkflowNotReadyFailure`
    /// detail; the guard messages come verbatim from
    /// queryworkflow/api.go:116-143 @ v1.32.0.
    #[error("{0}")]
    WorkflowNotReady(String),

    /// The worker answered a query with a failure: the typed `QueryFailed`
    /// serviceerror (gRPC INVALID_ARGUMENT + `QueryFailedFailure` detail
    /// carrying the worker's structured failure,
    /// serviceerror/query_failed.go @ go.temporal.io/api v1.62).
    #[error("{message}")]
    QueryFailed {
        message: String,
        failure: Option<tokeira_types::Payload>,
    },

    /// A query waited out its deadline with no worker answering — v1.32.0's
    /// frontend rewrite `DeadlineExceeded("query timed out before a worker
    /// could process it")` (workflow_handler.go:3286-3288).
    #[error("query timed out before a worker could process it")]
    QueryTimedOut,

    #[error("unauthorized: {0}")]
    Unauthorized(String),

    /// Temporal authorization denial. The transport always emits a typed
    /// `PermissionDeniedFailure`; `reason` is the authorizer-supplied detail.
    #[error("{message}")]
    PermissionDenied {
        message: String,
        reason: Option<String>,
    },

    #[error("forbidden action `{action}` for namespace {namespace:?}")]
    Forbidden {
        action: &'static str,
        namespace: Option<String>,
    },

    #[error("namespace not found: {0}")]
    NamespaceNotFound(String),

    /// The namespace is in a state the call does not accept. The transport emits
    /// v1.32.0's message and a typed `NamespaceInvalidStateFailure`
    /// (`common/rpc/interceptor/namespace_validator.go:366-386 @ v1.32.0`).
    #[error("{}", namespace_invalid_state_message(*.state, .allowed))]
    NamespaceInvalidState {
        namespace: String,
        state: NamespaceState,
        allowed: &'static [NamespaceState],
    },

    /// A registration named an existing namespace. The transport emits a typed
    /// `NamespaceAlreadyExistsFailure`
    /// (`service/frontend/namespace_handler.go:121-127 @ v1.32.0`).
    #[error("Namespace {} already exists", tokeira_runtime::go_quote::go_quote(.0))]
    NamespaceAlreadyExists(String),

    /// The caller is a client that the server knows, at a version outside the range
    /// that it supports. The transport adds a typed `ClientVersionNotSupportedFailure`
    /// (`serviceerror/client_version_not_supported.go:22-62
    /// @ go.temporal.io/api v1.63.5`).
    #[error(
        "Client version {version} is not supported. Server supports {name} versions: {supported}"
    )]
    ClientVersionNotSupported {
        version: String,
        name: String,
        supported: &'static str,
    },

    /// The caller works only with other server versions. The transport adds a typed
    /// `ServerVersionNotSupportedFailure`
    /// (`serviceerror/server_version_not_supported.go:21-50
    /// @ go.temporal.io/api v1.63.5`).
    #[error(
        "Server version {} is not supported. Client supports server versions: {supported}",
        TEMPORAL_SERVER_COMPAT
    )]
    ServerVersionNotSupported { supported: String },

    #[error("workflow not found: {namespace}/{workflow_id}")]
    WorkflowNotFound {
        namespace: String,
        workflow_id: String,
    },

    #[error("activity not found: {namespace}/{workflow_id}/{activity_id}")]
    ActivityNotFound {
        namespace: String,
        workflow_id: String,
        activity_id: String,
    },

    #[error("workflow already started: {namespace}/{workflow_id} ({run_id})")]
    WorkflowAlreadyStarted {
        namespace: String,
        workflow_id: String,
        run_id: String,
    },

    /// A start (or signal-with-start) rejected by the workflow-id conflict or
    /// reuse policy against the incumbent run. Carries v1.32.0's exact
    /// policy-specific message (`workflow_id_dedup.go:99-134 @ v1.32.0` —
    /// the corpus asserts the suffixes verbatim) and maps to the typed
    /// `WorkflowExecutionAlreadyStarted` serviceerror like
    /// [`EdgeError::WorkflowAlreadyStarted`].
    #[error("{message}")]
    WorkflowStartRejected {
        message: String,
        run_id: String,
        /// Chain head of the incumbent run.
        first_execution_run_id: String,
        /// Request that authored the incumbent start.
        start_request_id: String,
    },

    /// A standalone-activity Start was rejected by the id reuse/conflict policy
    /// against an existing run. Carries the current run's id and create request id
    /// so the gRPC layer can emit the typed `ActivityExecutionAlreadyStarted`
    /// serviceerror (code `AlreadyExists`, with an
    /// `ActivityExecutionAlreadyStartedFailure` detail) the SDK decodes via
    /// `ErrorAs` — `serviceerror/activity_execution_already_started.go` +
    /// `serviceerror/convert.go` (go.temporal.io/api @ v1.62.x).
    #[error("{message}")]
    ActivityExecutionAlreadyStarted {
        message: String,
        run_id: String,
        start_request_id: String,
    },

    #[error("batch operation already exists: {namespace}/{job_id}")]
    BatchOperationAlreadyExists { namespace: String, job_id: String },

    #[error("batch operation not found: {namespace}/{job_id}")]
    BatchOperationNotFound { namespace: String, job_id: String },

    /// A task poll arrived while every place under the emergency poll cap
    /// (`emergency.cap_poll_admission`) was taken. Without that cap no task poll is
    /// refused for the number already open.
    #[error("too many concurrent long polls")]
    TooManyLongPolls,

    /// Another node holds the run's shard. The public answer is that of
    /// [`EdgeError::NotShardOwner`]; `target` is for this process alone.
    #[error("request routed to remote target `{target}` but forwarding is not wired yet")]
    RemoteRouteUnsupported { target: String },

    /// A required internal service or control-plane repository is unavailable.
    #[error("service unavailable: {0}")]
    ServiceUnavailable(String),

    /// The database didn't answer, so whether the call took effect isn't known, or this node
    /// has closed its connection to it. UNAVAILABLE, as the stores of v1.32.0 turn a failed
    /// database call into that status
    /// (`common/persistence/sql/common.go:52-80, 128-137 @ v1.32.0`). A variant of its own
    /// lets a batch wait for the database as it waits for a workflow's owner.
    #[error("{0}")]
    StoreUnavailable(String),

    /// The runtime doesn't hold the run's shard, or lost it before the write.
    /// Clients see UNAVAILABLE with v1.32.0's text for it
    /// (common/rpc/interceptor/frontend_service_error.go:39-44 @ v1.32.0); this
    /// message and the fields are for the log and for routing metadata.
    #[error(
        "not shard owner for bundle {bundle_id:?}: current_epoch={current_epoch:?}, current_owner={current_owner_node_id:?}"
    )]
    NotShardOwner {
        bundle_id: BundleId,
        current_epoch: ShardEpoch,
        current_owner_node_id: Option<IncarnationId>,
    },

    #[error("failed precondition: {0}")]
    FailedPrecondition(String),

    #[error("internal error: {0}")]
    Internal(String),
}

pub type EdgeResult<T> = Result<T, EdgeError>;

impl EdgeError {
    /// History deserialization failures become DATA_LOSS inside the service.
    /// Only the log may identify the run, even when the request named another.
    /// See common/rpc/interceptor/service_error_interceptor.go:47-52 and
    /// common/rpc/interceptor/frontend_service_error.go:43-44 @ v1.32.0.
    pub(crate) fn history_data_loss(error: &impl std::fmt::Debug) -> Self {
        tracing::error!(?error, "cannot decode stored history or execution state");
        Self::ServiceUnavailable("internal history service error".to_owned())
    }

    /// The error for a failed database read.
    ///
    /// An unclassified failure or an outage becomes UNAVAILABLE, which the caller can
    /// retry, and takes the prefix that says what was read. Every other error keeps its
    /// status, as an admission limit keeps RESOURCE_EXHAUSTED.
    ///
    /// For a visibility read the prefix names the SQL operation. Search attribute
    /// lookups precede it and don't take the prefix, and admission limits keep
    /// their status even on grouped reads
    /// (common/persistence/visibility/store/sql/visibility_store.go:97-102,291-299,373-380,420-422,644-650,704-707,
    /// common/persistence/visibility/visibility_manager_rate_limited.go:110-147,
    /// common/persistence/persistence_rate_limited_clients.go:24-28 @ v1.32.0).
    pub(crate) fn failed_read(error: anyhow::Error, prefix: &str) -> Self {
        match Self::from(error) {
            Self::Internal(message) | Self::StoreUnavailable(message) => {
                Self::ServiceUnavailable(format!("{prefix}: {message}"))
            }
            classified => classified,
        }
    }

    /// Map edge errors to HTTP status codes.
    ///
    /// These status codes are also useful for gRPC translation later because they
    /// make the high-level class of failure explicit.
    pub fn status_code(&self) -> StatusCode {
        match self {
            EdgeError::BadRequest(_) => StatusCode::BAD_REQUEST,
            EdgeError::Unimplemented(_) => StatusCode::NOT_IMPLEMENTED,
            EdgeError::NotFound(_) => StatusCode::NOT_FOUND,
            EdgeError::AlreadyExists(_) => StatusCode::CONFLICT,
            EdgeError::Aborted(_) => StatusCode::CONFLICT,
            EdgeError::ResourceExhausted(_) => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::ConcurrentLimitExceeded(_) => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::WorkflowClosing => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::WorkflowBusy => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::LaneOverloaded(_) => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::StartRefusedForLoad(_) => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::PersistenceLimitExceeded => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::ConsistentQueryBufferExceeded => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::WorkflowNotReady(_) => StatusCode::PRECONDITION_FAILED,
            EdgeError::QueryFailed { .. } => StatusCode::BAD_REQUEST,
            EdgeError::QueryTimedOut => StatusCode::REQUEST_TIMEOUT,
            EdgeError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            EdgeError::PermissionDenied { .. } => StatusCode::FORBIDDEN,
            EdgeError::Forbidden { .. } => StatusCode::FORBIDDEN,
            EdgeError::NamespaceNotFound(_)
            | EdgeError::WorkflowNotFound { .. }
            | EdgeError::ActivityNotFound { .. }
            | EdgeError::BatchOperationNotFound { .. } => StatusCode::NOT_FOUND,
            EdgeError::WorkflowAlreadyStarted { .. }
            | EdgeError::WorkflowStartRejected { .. }
            | EdgeError::BatchOperationAlreadyExists { .. } => StatusCode::CONFLICT,
            EdgeError::ActivityExecutionAlreadyStarted { .. } => StatusCode::CONFLICT,
            EdgeError::NamespaceInvalidState { .. }
            | EdgeError::ClientVersionNotSupported { .. }
            | EdgeError::ServerVersionNotSupported { .. } => StatusCode::PRECONDITION_FAILED,
            EdgeError::NamespaceAlreadyExists(_) => StatusCode::CONFLICT,
            EdgeError::TooManyLongPolls => StatusCode::TOO_MANY_REQUESTS,
            EdgeError::RemoteRouteUnsupported { .. }
            | EdgeError::ServiceUnavailable(_)
            | EdgeError::StoreUnavailable(_)
            | EdgeError::NotShardOwner { .. } => StatusCode::SERVICE_UNAVAILABLE,
            EdgeError::FailedPrecondition(_) => StatusCode::PRECONDITION_FAILED,
            EdgeError::ForwardedStatus(status) => match status.code() {
                tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
                tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
                tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
                tonic::Code::Cancelled | tonic::Code::DeadlineExceeded => {
                    StatusCode::REQUEST_TIMEOUT
                }
                tonic::Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            },
            EdgeError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    pub fn action_name(&self) -> &'static str {
        match self {
            EdgeError::BadRequest(_) => "bad_request",
            EdgeError::Unimplemented(_) => "unimplemented",
            EdgeError::NotFound(_) => "not_found",
            EdgeError::AlreadyExists(_) => "already_exists",
            EdgeError::Aborted(_) => "aborted",
            EdgeError::ResourceExhausted(_) => "resource_exhausted",
            EdgeError::ConcurrentLimitExceeded(_) => "concurrent_limit_exceeded",
            EdgeError::WorkflowClosing => "workflow_closing",
            EdgeError::WorkflowBusy => "workflow_busy",
            EdgeError::LaneOverloaded(_) => "lane_overloaded",
            EdgeError::StartRefusedForLoad(_) => "start_refused_for_load",
            EdgeError::PersistenceLimitExceeded => "persistence_limit_exceeded",
            EdgeError::ConsistentQueryBufferExceeded => "consistent_query_buffer_exceeded",
            EdgeError::WorkflowNotReady(_) => "workflow_not_ready",
            EdgeError::QueryFailed { .. } => "query_failed",
            EdgeError::QueryTimedOut => "query_timed_out",
            EdgeError::Unauthorized(_) => "unauthorized",
            EdgeError::PermissionDenied { .. } => "permission_denied",
            EdgeError::Forbidden { .. } => "forbidden",
            EdgeError::NamespaceNotFound(_) => "namespace_not_found",
            EdgeError::NamespaceInvalidState { .. } => "namespace_invalid_state",
            EdgeError::ClientVersionNotSupported { .. } => "client_version_not_supported",
            EdgeError::ServerVersionNotSupported { .. } => "server_version_not_supported",
            EdgeError::NamespaceAlreadyExists(_) => "namespace_already_exists",
            EdgeError::WorkflowNotFound { .. } => "workflow_not_found",
            EdgeError::ActivityNotFound { .. } => "activity_not_found",
            EdgeError::WorkflowAlreadyStarted { .. } => "workflow_already_started",
            EdgeError::WorkflowStartRejected { .. } => "workflow_already_started",
            EdgeError::ActivityExecutionAlreadyStarted { .. } => {
                "activity_execution_already_started"
            }
            EdgeError::BatchOperationAlreadyExists { .. } => "batch_operation_already_exists",
            EdgeError::BatchOperationNotFound { .. } => "batch_operation_not_found",
            EdgeError::TooManyLongPolls => "too_many_long_polls",
            EdgeError::RemoteRouteUnsupported { .. } => "remote_route_unsupported",
            EdgeError::ServiceUnavailable(_) => "service_unavailable",
            EdgeError::StoreUnavailable(_) => "store_unavailable",
            EdgeError::NotShardOwner { .. } => "not_shard_owner",
            EdgeError::FailedPrecondition(_) => "failed_precondition",
            EdgeError::ForwardedStatus(_) => "forwarded_status",
            EdgeError::Internal(_) => "internal",
        }
    }
}

impl From<tokeira_storage::UpgradeNotFinished> for EdgeError {
    /// A change that nodes of the release before couldn't read. Clients retry
    /// UNAVAILABLE, and the call succeeds once the upgrade is finished.
    fn from(refused: tokeira_storage::UpgradeNotFinished) -> Self {
        Self::ServiceUnavailable(refused.to_string())
    }
}

impl From<tokeira_runtime::nexus::NexusEndpointLookupError> for EdgeError {
    /// Nobody knows whether the endpoint exists, so the caller has to try again.
    fn from(failed: tokeira_runtime::nexus::NexusEndpointLookupError) -> Self {
        if failed
            .cause()
            .is::<tokeira_storage::PersistenceCapacityExhausted>()
        {
            return Self::PersistenceLimitExceeded;
        }
        tracing::warn!(error = ?failed.cause(), "a Nexus endpoint lookup got no answer");
        Self::ServiceUnavailable(failed.to_string())
    }
}

impl From<anyhow::Error> for EdgeError {
    fn from(value: anyhow::Error) -> Self {
        // Batch dispatch also lists workflows. Unwrap here so typed causes
        // inside the provider's own anyhow chain reach every caller. A
        // registry outage precedes SQL execution and has no list/count prefix
        // (common/persistence/sql/cluster_metadata.go:62-70,
        // common/persistence/sql/common.go:128-137,
        // common/searchattribute/manager.go:123-144 and
        // common/persistence/visibility/store/sql/visibility_store.go:373-376 @ v1.32.0).
        let value = match value.downcast::<tokeira_projection::AttributeLookupError>() {
            Ok(provider) => {
                return match Self::from(provider.0) {
                    Self::Internal(message) | Self::StoreUnavailable(message) => {
                        Self::ServiceUnavailable(message)
                    }
                    classified => classified,
                };
            }
            Err(value) => value,
        };
        // The refusal stands next to the write, below whatever context the
        // layers above add. Its own text is what the caller gets.
        if let Some(refused) = value
            .chain()
            .find_map(|cause| cause.downcast_ref::<tokeira_storage::UpgradeNotFinished>())
        {
            return Self::from(*refused);
        }
        // Nodes of two releases share the store while a fleet is upgraded. This
        // one can't read what a newer one wrote, but the caller's next attempt
        // can reach a node that does. Which record it was stays in the log.
        if UnknownStoredForm::in_chain(&value).is_some() {
            tracing::warn!(error = ?value, "stored data has a form this release does not read");
            return Self::ServiceUnavailable(UNREADABLE_STORED_DATA.to_owned());
        }
        // Namespace metadata is decoded in the frontend. Its outer interceptor
        // converts the failure after the history error mask has run
        // (service/frontend/namespace_handler.go:330-337, service/frontend/fx.go:285-291
        // and common/rpc/interceptor/service_error_interceptor.go:47-52 @ v1.32.0).
        // Any other call that has to read a damaged namespace gets the same answer, such
        // as a start or a poll that finds it in no cache. v1.32.0 says NOT_FOUND there
        // for every failed read, with a note that it should return the actual error
        // (common/namespace/nsregistry/registry.go:848-862 @ v1.32.0).
        if let Some(error) = value.downcast_ref::<tokeira_storage::NamespaceDecodeError>() {
            tracing::error!(?value, "cannot decode stored namespace");
            return Self::ForwardedStatus(Box::new(tonic::Status::data_loss(error.to_string())));
        }
        // A valid envelope with a truncated body can fail directly in
        // postcard. Deployment failures have their own RegistryError path.
        if is_undecodable(&value) {
            return Self::history_data_loss(&value);
        }
        if let Some(error) = value.downcast_ref::<tokeira_storage::NamespaceWriteError>() {
            return match error {
                tokeira_storage::NamespaceWriteError::NameExists(name) => {
                    Self::NamespaceAlreadyExists(name.clone())
                }
                tokeira_storage::NamespaceWriteError::IdExists(_)
                | tokeira_storage::NamespaceWriteError::Conflict => {
                    Self::ServiceUnavailable(error.to_string())
                }
            };
        }
        if value.is::<tokeira_storage::PersistenceCapacityExhausted>() {
            return Self::PersistenceLimitExceeded;
        }
        if let Some(closed) = value.downcast_ref::<tokeira_storage::StorageClosed>() {
            // A node that stops may still hold a workflow's shard for a moment. A batch
            // that asks it then waits for the next owner.
            return Self::StoreUnavailable(closed.to_string());
        }
        if let Some(refused) = value.downcast_ref::<tokeira_runtime::NewRunRefused>() {
            return Self::BadRequest(refused.message.clone());
        }
        if let Some(error) = value.downcast_ref::<tokeira_runtime::ActivityDemandCapacity>() {
            return Self::ResourceExhausted(error.to_string());
        }
        if let Some(status) = value.downcast_ref::<tonic::Status>() {
            return Self::ForwardedStatus(Box::new(status.clone()));
        }
        if value.is::<tokeira_runtime::ActivityStartTooLarge>() {
            return Self::ResourceExhausted(value.to_string());
        }
        if value.is::<tokeira_runtime::InvalidActivityStart>() {
            return Self::BadRequest(value.to_string());
        }
        if value.is::<tokeira_runtime::RetryableActivityTaskStart>() {
            return Self::ServiceUnavailable(value.to_string());
        }
        if let Some(error) = value.downcast_ref::<tokeira_runtime::RetryableWorkflowTaskStart>() {
            return Self::ServiceUnavailable(error.to_string());
        }
        if value
            .downcast_ref::<tokeira_runtime::ResetPublicationConflict>()
            .is_some()
        {
            return Self::ServiceUnavailable(value.to_string());
        }
        // A committed close reserves the current pointer until its frozen
        // successor is published. This Tokeira recovery state is temporary;
        // callers must retry instead of treating the reservation as corruption
        // or attempting to replace the selected execution.
        if let Some(error @ tokeira_storage::RecoveryError::SuccessorReserved { .. }) =
            value.downcast_ref::<tokeira_storage::RecoveryError>()
        {
            return Self::ServiceUnavailable(error.to_string());
        }
        if let Some(timeout) =
            value.downcast_ref::<tokeira_runtime::WorkflowTaskHeartbeatTimedOut>()
        {
            return Self::NotFound(timeout.to_string());
        }
        if let Some(error) = value.downcast_ref::<tokeira_runtime::WorkflowTaskPageError>() {
            return match error {
                tokeira_runtime::WorkflowTaskPageError::Disabled(_) => {
                    Self::FailedPrecondition(error.to_string())
                }
                tokeira_runtime::WorkflowTaskPageError::WrongBuild { .. } => {
                    Self::NotFound(error.to_string())
                }
                tokeira_runtime::WorkflowTaskPageError::MissingDeployment
                | tokeira_runtime::WorkflowTaskPageError::VersioningRequired => {
                    Self::BadRequest(error.to_string())
                }
            };
        }
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::NexusOperationDisabled(message),
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::Unimplemented(message.clone());
        }
        // The registry's answer for a command target, returned when the
        // transition reached that command and committed nothing
        // (workflow_task_completed_handler.go:985-990,1161-1167,1274-1279 @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::TargetNamespaceRefused(refusal),
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return match refusal {
                tokeira_kernel::TargetNamespaceRefusal::NotFound(name) => {
                    Self::NamespaceNotFound(name.clone())
                }
            };
        }
        // An invalid command sequence or a NUL in a stored request field,
        // raised once the task matched. History returns it as the call's
        // error and records nothing
        // (workflow_task_completed_handler.go:168-175 @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::RefusedOnReceipt(
            message,
        ))) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::BadRequest(message.clone());
        }
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::ForcedWorkflowTaskWhilePaused,
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::FailedPrecondition(
                "Workflow is paused and force create new workflow task is not allowed.".into(),
            );
        }
        if let Some(exhausted) =
            value.downcast_ref::<tokeira_runtime::UpdateWithStartRetryExhausted>()
        {
            return Self::Aborted(exhausted.to_string());
        }
        // A failed activity-token revalidation surfaces as v1.32.0's
        // `ErrActivityTaskNotFound`: code NotFound with this exact message,
        // asserted verbatim by clients (`service/history/consts/const.go:44-45
        // @ v1.32.0`). The typed error's own reason is diagnostic only.
        if value
            .downcast_ref::<tokeira_runtime::ActivityTaskNotFound>()
            .is_some()
        {
            return Self::NotFound(
                "invalid activityID or activity already timed out or invoking workflow is completed"
                    .to_string(),
            );
        }
        // Preserve the public code and message after the kernel's fenced check
        // (service/history/consts/const.go:48-49 @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::ActivityCancelNotRequested,
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::BadRequest(
                "unable to mark activity as canceled without activity being request canceled first"
                    .into(),
            );
        }
        // The activity selectors share one pending-set refusal, including
        // an empty all-selection (service/history/consts/const.go:47 @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::UnknownActivity(_))) =
            value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::NotFound("Can't find pending activity with such ID. Invalid activityID or activity already completed".into());
        }
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::ActivityAlreadyPaused,
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::FailedPrecondition("activity is already paused".into());
        }
        // The workflow's two texts end in a full stop, the activity's doesn't
        // (service/history/api/pauseworkflow/api.go:69 and
        // service/history/api/unpauseworkflow/api.go:61 @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::AlreadyPaused)) =
            value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::FailedPrecondition("workflow is already paused.".into());
        }
        if let Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::NotPaused)) =
            value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::FailedPrecondition("workflow is not paused.".into());
        }
        if let Some(tokeira_runtime::KernelRejected(
            error @ tokeira_kernel::Reject::InconsistentResetChild(_),
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            // The mask hashes the gRPC status error, including its prefix
            // (service/frontend/fx.go:287-291, common/rpc/interceptor/service_error_interceptor.go:54-63,
            // common/rpc/interceptor/mask_internal_error.go:67-86 @ v1.32.0).
            return crate::workflow_service::masked_internal_error(
                &format!("rpc error: code = Internal desc = {error}"),
                "ResetWorkflowExecution",
            );
        }
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::ResetConstraintViolation { reason },
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::BadRequest(reason.clone());
        }
        // History returns the validator's text without a workflow or activity
        // prefix (service/history/api/updateactivityoptions/api.go:204-212 @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::InvalidActivityRetryPolicy(reason)
            | tokeira_kernel::Reject::InvalidActivityOptions(reason),
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::BadRequest(reason.clone());
        }
        // Membership and merge errors can arise on any lane attempt
        // (service/history/api/updateworkflowoptions/api.go:55-91 @ v1.32.0).
        if let Some(error) = value.downcast_ref::<tokeira_runtime::InvalidWorkflowOptions>() {
            return Self::BadRequest(error.to_string());
        }
        if let Some(tokeira_runtime::KernelRejected(
            reason @ tokeira_kernel::Reject::MissingPinnedVersion,
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::BadRequest(reason.to_string());
        }
        if let Some(error) = value.downcast_ref::<tokeira_runtime::RegistryError>() {
            return crate::grpc::runtime_adapter::registry_error_to_edge(error.clone());
        }
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::InvalidVersioningOverride(reason),
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::FailedPrecondition(reason.clone());
        }
        // UseExisting callback attachment is structurally valid at admission;
        // it fails only when the serialized total exceeds the configured cap.
        // Temporal returns FAILED_PRECONDITION from mutable state for this case
        // (`addCompletionCallbacksHsm`, mutable_state_impl.go:3418-3425
        // @ v1.32.0).
        if let Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::CompletionCallbackLimitExceeded { limit, existing },
        )) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::FailedPrecondition(format!(
                "cannot attach more than {limit} callbacks to a workflow ({existing} callbacks already attached)"
            ));
        }
        // An invalid workflow command fails the WFT server-side and errors the
        // completion with INVALID_ARGUMENT carrying the cause message — the
        // corpus asserts err.Error() == "UnhandledCommand" exactly
        // (respondworkflowtaskcompleted/api.go:776-779 @ v1.32.0).
        if let Some(invalid) = value.downcast_ref::<tokeira_runtime::InvalidWorkflowCommand>() {
            return Self::BadRequest(invalid.message.clone());
        }
        // A commit refused for one of a run's growth limits answers
        // INVALID_ARGUMENT with v1.32.0's message (`service/history/consts/
        // const.go:81-85`; `service/history/handler.go:2295-2296 @ v1.32.0`).
        if let Some(breach) = value.downcast_ref::<tokeira_kernel::limits::RunLimitExceeded>() {
            return Self::BadRequest(breach.message.clone());
        }
        // A signal to a run at the signal limit answers INVALID_ARGUMENT
        // (`consts.ErrSignalsLimitExceeded`, `service/history/consts/
        // const.go:60-61 @ v1.32.0`; `signal-update-limits` criterion 2.1).
        if let Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::SignalLimitExceeded)) =
            value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return Self::BadRequest(
                tokeira_kernel::limits::SIGNAL_LIMIT_EXCEEDED_MESSAGE.to_string(),
            );
        }
        // An update refused for a limit: RESOURCE_EXHAUSTED (CONCURRENT_LIMIT,
        // NAMESPACE) for the in-flight count and payload, FAILED_PRECONDITION
        // for the total (`update/registry.go:398-453 @ v1.32.0`;
        // `signal-update-limits` criteria 2.9-2.11, 2.13).
        if let Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::UpdateLimitExceeded(
            refusal,
        ))) = value.downcast_ref::<tokeira_runtime::KernelRejected>()
        {
            return match refusal.limit {
                tokeira_kernel::limits::UpdateLimit::Total => {
                    Self::FailedPrecondition(refusal.message.clone())
                }
                tokeira_kernel::limits::UpdateLimit::InFlight
                | tokeira_kernel::limits::UpdateLimit::InFlightPayloads => {
                    Self::ConcurrentLimitExceeded(refusal.message.clone())
                }
            };
        }
        // Query pre-dispatch guards, and an update to a workflow whose task keeps
        // failing, surface v1.32.0's WorkflowNotReady (queryworkflow/api.go:116-143;
        // updateworkflow/api.go:132-143).
        if let Some(not_ready) = value.downcast_ref::<tokeira_runtime::WorkflowNotReady>() {
            return Self::WorkflowNotReady(not_ready.message.to_string());
        }
        // An update carrying completion callbacks without a request id answers
        // INVALID_ARGUMENT with v1.32.0's message (`update/validation.go:47-54`,
        // `update/update.go:390-395 @ v1.32.0`).
        if let Some(refusal) =
            value.downcast_ref::<tokeira_runtime::UpdateCallbacksWithoutRequestId>()
        {
            return Self::BadRequest(refusal.to_string());
        }
        // An update to a paused workflow surfaces v1.32.0's plain
        // FailedPrecondition, with no typed failure detail
        // (updateworkflow/api.go:128-130).
        if let Some(paused) = value.downcast_ref::<tokeira_runtime::UpdatePaused>() {
            return Self::FailedPrecondition(paused.to_string());
        }
        // A closed pinned workflow whose drained version has no workflow
        // pollers fails before dispatch with an ordinary FAILED_PRECONDITION;
        // unlike WorkflowNotReady, v1.32.0 attaches no typed failure detail
        // (`checkQueryBlackholed`, task_queue_partition_manager.go @ v1.32.0).
        if let Some(blackholed) = value.downcast_ref::<tokeira_runtime::BlackholedQuery>() {
            return Self::FailedPrecondition(blackholed.to_string());
        }
        // Visibility syntax/type/unknown-attribute failures are client query
        // errors, not projection failures (`List/CountActivityExecutions @ v1.32.0`).
        if let Some(invalid) = value.downcast_ref::<tokeira_projection::InvalidVisibilityQuery>() {
            return Self::BadRequest(invalid.to_string());
        }
        if let Some(invalid) =
            value.downcast_ref::<tokeira_projection::InvalidVisibilityPageToken>()
        {
            return Self::BadRequest(invalid.to_string());
        }
        if value.is::<tokeira_runtime::NoRecentQueryPoller>() {
            return Self::FailedPrecondition(value.to_string());
        }
        // A query that outlived its deadline surfaces v1.32.0's frontend
        // rewrite (workflow_handler.go:3286-3288).
        if value
            .downcast_ref::<tokeira_runtime::QueryTimedOut>()
            .is_some()
        {
            return Self::QueryTimedOut;
        }
        // A query overflowing the run's consistent-query buffer surfaces
        // v1.32.0's `ErrConsistentQueryBufferExceeded` (queryworkflow/api.go:
        // 191-194 + consts/const.go:72-77).
        if value
            .downcast_ref::<tokeira_runtime::ConsistentQueryBufferExceeded>()
            .is_some()
        {
            return Self::ConsistentQueryBufferExceeded;
        }
        // A lane refusing a submit at its bounds answers at once with the
        // matching v1.32.0 overload shape instead of making the caller wait.
        if value.is::<tokeira_runtime::WorkflowBusy>() {
            return Self::WorkflowBusy;
        }
        if let Some(overloaded) = value.downcast_ref::<tokeira_runtime::LaneOverloaded>() {
            return Self::LaneOverloaded(overloaded.to_string());
        }
        if let Some(refused) = value.downcast_ref::<tokeira_runtime::StartRefusedForLoad>() {
            return Self::StartRefusedForLoad(refused.to_string());
        }
        // The close-attempted signal gate surfaces v1.32.0's
        // `ErrWorkflowClosing` (signal_workflow_util.go:63-70).
        if value
            .downcast_ref::<tokeira_runtime::WorkflowClosing>()
            .is_some()
        {
            return Self::WorkflowClosing;
        }
        // A pre-accepted update aborted by its run closing with no successor
        // surfaces v1.32.0's `update.AbortedByWorkflowClosingErr` — NotFound
        // with this exact message (errors_failures.go:10-35 @ v1.32.0).
        if value
            .downcast_ref::<tokeira_runtime::UpdateAbortedByClosingWorkflow>()
            .is_some()
        {
            return Self::NotFound("workflow update was aborted by closing workflow".to_string());
        }
        // The run's shard left this node while the caller waited, or a buffered
        // query found no route to a worker. v1.32.0 answers both waits UNAVAILABLE
        // when the shard leaves, with the texts these errors carry
        // (service/history/workflow/update/errors_failures.go:12,
        // service/history/consts/const.go:89 @ v1.32.0).
        if value.is::<tokeira_runtime::UpdateAbortedByServer>()
            || value.is::<tokeira_runtime::BufferedQueryCleared>()
        {
            return Self::ServiceUnavailable(value.to_string());
        }
        // A completion referencing an unknown update with no resurrect
        // payload already failed the WFT server-side; the call surfaces
        // NotFound "update {id} wasn't found on the server…"
        // (workflow_task_completed_handler.go:422 @ v1.32.0; spec
        // speculative-wft Req 6.2 / K5). Wrong-state siblings ride the
        // InvalidWorkflowCommand → BadRequest arm above.
        if let Some(not_found) = value.downcast_ref::<tokeira_runtime::UpdateMessageNotFound>() {
            return Self::NotFound(not_found.message.clone());
        }
        // Any mutation against an already-closed run surfaces v1.32.0's
        // `ErrWorkflowCompleted`: NOT_FOUND with this exact message
        // (`consts/const.go:51 @ v1.32.0`) — asserted by type on
        // signal-after-terminate (tests/signal_workflow_test.go:242).
        if value
            .downcast_ref::<tokeira_runtime::KernelRejected>()
            .is_some_and(|rejected| matches!(rejected.0, tokeira_kernel::Reject::RunClosed(_)))
        {
            return Self::NotFound("workflow execution already completed".to_string());
        }
        // A terminate or cancel whose first execution run ID names another
        // chain: `ErrWorkflowExecutionNotFound`
        // (service/history/consts/const.go:55 @ v1.32.0).
        if value
            .downcast_ref::<tokeira_runtime::KernelRejected>()
            .is_some_and(|rejected| {
                matches!(
                    rejected.0,
                    tokeira_kernel::Reject::FirstExecutionRunMismatch
                )
            })
        {
            return Self::NotFound("workflow execution not found".to_string());
        }
        // A workflow-task mutation whose token no longer matches the run's
        // current task — the task was completed, timed out, or superseded — is
        // v1.32.0's `ErrWorkflowTaskNotFound`: NOT_FOUND "Workflow task not
        // found." (consts/const.go @ v1.32.0). A missing pending task has the
        // same response (service/history/api/respondworkflowtaskcompleted/api.go
        // @ v1.32.0). The speculative start-to-close timeout leaf asserts this
        // verbatim when its late completion races the in-memory timeout
        // (`TestSpeculativeWorkflowTask_StartToCloseTimeout`).
        if value
            .downcast_ref::<tokeira_runtime::KernelRejected>()
            .is_some_and(|rejected| {
                matches!(
                    rejected.0,
                    tokeira_kernel::Reject::NoPendingWorkflowTask
                        | tokeira_kernel::Reject::WorkflowTaskSeqMismatch { .. }
                        | tokeira_kernel::Reject::WorkflowTaskTokenMismatch
                        | tokeira_kernel::Reject::WorkflowTaskNotStarted { .. }
                )
            })
        {
            return Self::NotFound("Workflow task not found.".to_string());
        }
        match value.downcast::<tokeira_runtime::NotShardOwner>() {
            Ok(not_owner) => Self::NotShardOwner {
                bundle_id: not_owner.bundle_id,
                current_epoch: not_owner.current_epoch,
                current_owner_node_id: not_owner.current_owner_node_id,
            },
            Err(value) => {
                // Grouped counts attach their SQL message as context.
                // Consult it last so no typed cause loses its status
                // (common/persistence/visibility/store/sql/visibility_store.go:97-102,704-707 @ v1.32.0).
                if let Some(failed) =
                    value.downcast_ref::<tokeira_projection::VisibilityQueryFailed>()
                {
                    return Self::ServiceUnavailable(failed.to_string());
                }
                // Consulted this late for the same reason. What gave up, and on
                // which run, stays in the log.
                if ConflictsExhausted::in_chain(&value) {
                    tracing::warn!(error = ?value, "a call met a conflict in all of its tries");
                    return Self::ServiceUnavailable(CONFLICTS_EXHAUSTED.to_owned());
                }
                let message = value.to_string();
                if tokeira_storage::is_store_outage(&value) {
                    Self::StoreUnavailable(message)
                } else {
                    Self::Internal(message)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_child_errors_mask_the_internal_grpc_status() {
        for (action, hash) in [
            ("initiation-failed", "c82dc671"),
            ("completed", "a53869a5"),
            ("failed", "5cde9b88"),
            ("canceled", "e0ac2139"),
            ("terminated", "cde87bf0"),
            ("timedout", "712505db"),
        ] {
            let error = tokeira_runtime::KernelRejected(
                tokeira_kernel::Reject::InconsistentResetChild(action),
            );
            let status = tonic::Status::from(EdgeError::from(anyhow::Error::new(error)));
            assert_eq!(status.code(), tonic::Code::Internal);
            assert_eq!(
                status.message(),
                format!("something went wrong, please retry ({hash})")
            );
        }
    }

    /// The layers between the refusal and the caller may add context.
    #[test]
    fn a_change_that_waits_for_an_upgrade_is_unavailable() {
        let refused = tokeira_storage::UpgradeNotFinished;
        for error in [
            EdgeError::from(refused),
            EdgeError::from(anyhow::Error::new(refused)),
            EdgeError::from(
                anyhow::Error::new(refused)
                    .context("encode the namespace")
                    .context("replace the namespace"),
            ),
            EdgeError::from(anyhow::Error::new(tokeira_runtime::RegistryError::from(
                refused,
            ))),
        ] {
            let status = tonic::Status::from(error);
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(
                status.message(),
                "the upgrade isn't finished, please retry later"
            );
        }
    }

    /// An SDK sends an UNAVAILABLE call again and takes INTERNAL as final.
    #[test]
    fn a_write_that_lost_every_try_is_unavailable() {
        let exhausted = ConflictsExhausted { write: "lane" };
        for error in [
            anyhow::Error::new(exhausted),
            anyhow::Error::new(exhausted).context("delete run-7: expected seq 4, found 5"),
        ] {
            let status = tonic::Status::from(EdgeError::from(error));
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(status.message(), CONFLICTS_EXHAUSTED);
        }
    }

    #[test]
    fn a_damaged_namespace_is_data_loss_at_the_frontend() {
        for bytes in [&[][..], &[0], &[1], &[2]] {
            let error = tokeira_storage::decode_namespace_document(bytes).unwrap_err();
            let status = tonic::Status::from(EdgeError::from(error.context("load namespace ns-7")));
            assert_eq!(status.code(), tonic::Code::DataLoss);
            assert!(!status.message().contains("ns-7"));
        }
        let future = tokeira_storage::decode_namespace_document(&[3]).unwrap_err();
        let status = tonic::Status::from(EdgeError::from(future));
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), UNREADABLE_STORED_DATA);
    }

    #[test]
    fn a_damaged_deployment_keeps_its_masked_internal_answer() {
        let error = tokeira_runtime::RegistryError::Internal("private record bytes".into());
        let status = tonic::Status::from(EdgeError::from(anyhow::Error::new(error)));
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(!status.message().contains("private record bytes"));
    }

    #[test]
    fn a_damaged_split_value_fails_the_call_without_naming_the_run() {
        let run = uuid::Uuid::new_v4().to_string();
        let damaged = tokeira_storage::value_parts::join(
            || format!("workflow_hot.state_data of run {run}"),
            vec![1],
            Some(2),
            Vec::new(),
        )
        .expect_err("a part is missing");
        assert!(damaged.to_string().contains(&run), "the log names the run");
        for error in [
            anyhow::Error::new(damaged.clone()),
            anyhow::Error::new(damaged).context(format!("loading run {run}")),
        ] {
            let status = tonic::Status::from(EdgeError::from(error));
            assert_eq!(status.code(), tonic::Code::Unavailable);
            assert_eq!(status.message(), "internal history service error");
            assert!(!status.message().contains(&run), "{status:?}");
            assert!(!status.message().contains("workflow_hot"), "{status:?}");
        }
    }

    #[test]
    fn namespace_errors_carry_the_v1_31_0_messages() {
        assert_eq!(
            EdgeError::NamespaceAlreadyExists("my \"ns\"".to_owned()).to_string(),
            r#"Namespace "my \"ns\"" already exists"#
        );
        assert_eq!(
            EdgeError::NamespaceInvalidState {
                namespace: "ns".to_owned(),
                state: NamespaceState::Deleted,
                allowed: NAMESPACE_STATES_DEFAULT,
            }
            .to_string(),
            "Namespace has invalid state: Deleted. Must be Registered or Deprecated."
        );
        assert_eq!(
            EdgeError::NamespaceInvalidState {
                namespace: "ns".to_owned(),
                state: NamespaceState::Deprecated,
                allowed: NAMESPACE_STATES_REGISTERED,
            }
            .to_string(),
            "Namespace has invalid state: Deprecated. Must be Registered."
        );
    }

    #[test]
    fn visibility_query_refusal_reaches_the_wire_with_the_invalid_query_prefix() {
        // `ConverterError.ToInvalidArgument`
        // (`common/persistence/visibility/store/query/errors.go:34-36 @ v1.32.0`).
        let error = anyhow::Error::new(tokeira_projection::InvalidVisibilityQuery(
            "invalid search attribute: Bogus".to_owned(),
        ));
        let status = tonic::Status::from(EdgeError::from(error));
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "invalid query: invalid search attribute: Bogus"
        );
    }

    #[test]
    fn visibility_sql_execution_failure_reaches_the_wire_unchanged() {
        let message = "ListWorkflowExecutions operation failed.: ERROR: operator does not exist: character varying = record (SQLSTATE 42883)";
        let error = anyhow::Error::new(tokeira_projection::VisibilityQueryFailed(message.into()));
        let status = tonic::Status::from(EdgeError::from(error));
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), message);
    }

    #[test]
    fn visibility_page_token_refusal_tells_the_client_to_restart() {
        let error = tokeira_projection::PageToken::decode("invalid").unwrap_err();
        let status = tonic::Status::from(EdgeError::from(anyhow::Error::new(error)));
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains("restart from its first page"));
    }

    #[test]
    fn pending_successor_publication_is_retryable() {
        let error = anyhow::Error::new(tokeira_storage::RecoveryError::SuccessorReserved {
            successor: tokeira_types::RunKey(uuid::Uuid::from_u128(71)),
        })
        .context("starting workflow");
        let status = tonic::Status::from(EdgeError::from(error));
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn callback_limit_rejection_is_a_failed_precondition() {
        let error = anyhow::Error::new(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::CompletionCallbackLimitExceeded {
                limit: 1,
                existing: 1,
            },
        ));

        let EdgeError::FailedPrecondition(message) = EdgeError::from(error) else {
            panic!("callback limit must map to failed precondition");
        };
        assert_eq!(
            message,
            "cannot attach more than 1 callbacks to a workflow (1 callbacks already attached)"
        );
    }

    #[test]
    fn a_growth_limit_breach_is_an_invalid_argument() {
        use tokeira_kernel::limits::{RunLimit, RunLimitExceeded};

        let error = anyhow::Error::new(RunLimitExceeded::of(RunLimit::HistorySize));
        let EdgeError::BadRequest(message) = EdgeError::from(error) else {
            panic!("a growth limit breach must map to a bad request");
        };
        assert_eq!(message, "Workflow history size exceeds limit.");

        let error = anyhow::Error::new(RunLimitExceeded::transaction_size(5, 4));
        let EdgeError::BadRequest(message) = EdgeError::from(error) else {
            panic!("a growth limit breach must map to a bad request");
        };
        assert_eq!(
            message,
            "transaction size of 5 bytes exceeds limit of 4 bytes"
        );
    }

    #[test]
    fn a_signal_at_the_limit_is_an_invalid_argument() {
        let error = anyhow::Error::new(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::SignalLimitExceeded,
        ));
        let EdgeError::BadRequest(message) = EdgeError::from(error) else {
            panic!("the signal limit must map to a bad request");
        };
        assert_eq!(
            message,
            "exceeded workflow execution limit for signal events"
        );
    }

    #[test]
    fn spent_connection_capacity_answers_the_persistence_limit() {
        // The reservoir attaches the typed context over its own error; any
        // further context an operation adds must not hide it.
        let error = anyhow::anyhow!("DSQL reservoir is empty")
            .context(tokeira_storage::PersistenceCapacityExhausted)
            .context("loading the run");
        assert!(matches!(
            EdgeError::from(error),
            EdgeError::PersistenceLimitExceeded
        ));
    }

    // The stores of v1.32.0 turn such an error into UNAVAILABLE
    // (common/persistence/sql/common.go:55,74,78,136 @ v1.32.0).
    #[test]
    fn a_store_that_doesnt_answer_is_unavailable() {
        use tokeira_storage::test_hooks::{StoreFault, repository::backend_fault};
        for fault in [
            StoreFault::SerializationConflict,
            StoreFault::TimeoutBeforeApply,
            StoreFault::AmbiguousAfterApply,
        ] {
            let error = backend_fault::<()>(fault).unwrap_err();
            let status = tonic::Status::from(EdgeError::from(error.context("loading the run")));
            assert_eq!(status.code(), tonic::Code::Unavailable, "{fault:?}");
        }
    }

    #[test]
    fn update_limits_answer_v1_31_0s_codes() {
        use tokeira_kernel::limits::UpdateLimitExceeded;

        let refused = |refusal: UpdateLimitExceeded| {
            EdgeError::from(anyhow::Error::new(tokeira_runtime::KernelRejected(
                tokeira_kernel::Reject::UpdateLimitExceeded(refusal),
            )))
        };
        let EdgeError::ConcurrentLimitExceeded(message) =
            refused(UpdateLimitExceeded::in_flight(10))
        else {
            panic!("the in-flight limit must map to a concurrent limit");
        };
        assert_eq!(
            message,
            "limit on number of concurrent in-flight updates has been reached (10)"
        );
        assert!(matches!(
            refused(UpdateLimitExceeded::in_flight_payloads(20)),
            EdgeError::ConcurrentLimitExceeded(_)
        ));
        let EdgeError::FailedPrecondition(message) = refused(UpdateLimitExceeded::total(2_000))
        else {
            panic!("the total limit must map to a failed precondition");
        };
        assert!(message.starts_with(
            "The limit on the total number of distinct updates in this workflow has been reached (2000)."
        ));
    }
}
