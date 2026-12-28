//! gRPC <-> edge DTO translation.
//!
//! This module is where we normalize the upstream Temporal proto surface into
//! the smaller edge-facing DTOs used by the rest of the crate. It is allowed to
//! carry compatibility policy: proto enums are migrated into kernel/runtime
//! policies here, missing transport fields receive edge defaults here, and
//! version-specific transport quirks are collapsed before they leak deeper into
//! the system.
//!
//! That also means defaults here must be treated carefully. A default is only
//! acceptable when the upstream API truly omits the concept and the edge needs
//! an internal policy value. If upstream already carries a field, translation
//! should preserve it rather than silently inventing a replacement.
//!
//! The update protocol is the most complex translation path: SDK completions
//! carry `ProtocolMessage` commands that reference entries in the `messages`
//! list by `message_id`. This module resolves those references and decodes
//! the `Any`-typed bodies into kernel `UpdateProtocolBody` variants before
//! the workflow service layer ever sees them.

// Translation mirrors fields Temporal has deprecated but still ships on the wire
// (e.g. `worker_version_capabilities`, `PendingNexusOperationInfo::operation_id`);
// reading/writing them is required for v1.32.0 wire compatibility.
#![allow(deprecated)]

use std::{collections::BTreeMap, time::Duration};

use prost::Message as _;
use time::OffsetDateTime;
use tokeira_kernel::{
    CommandAnnotations, CommandPayloadSizes, EventGroupMarker, FieldChange, MemoPatch, PayloadSize,
    ProtocolMessageSize, SearchAttributeSizes, SearchAttributesPatch, UpsertedFieldSizes,
    WorkerVersionStamp, WorkflowCommand, WorkflowTaskFailedCause, WorkflowTaskWorkerVersion,
    state::{
        ActivityBuildAssignment, CallbackSpec as KernelCallbackSpec,
        CallbackState as KernelCallbackState, CallbackTrigger as KernelCallbackTrigger,
        CompletionCallback as KernelCompletionCallback, ContinueAsNewVersioningBehavior,
        Link as KernelLink, LinkWorkflowEventReference as KernelLinkWorkflowEventReference,
        Priority as KernelPriority, VersionTarget, VersioningBehavior,
        VersioningOverride as KernelVersioningOverride, WorkerDeploymentVersionRef,
    },
};
use tokeira_proto::{
    conversions::{
        ProtoConversionError,
        common::{
            absent_failure_payload, failure_to_payload, headers_from_domain, headers_to_domain,
            is_temporal_nil_payload, memo_from_domain, memo_to_domain, payload_from_domain,
            payload_to_domain, payload_to_failure, payload_to_optional_failure,
            payloads_from_domain, payloads_to_domain, search_attr_payload_to_domain,
            search_attr_value_to_payload, search_attributes_from_domain,
            search_attributes_to_domain, search_attributes_without_nil_from_domain,
            task_queue_from_domain, task_queue_to_domain, to_proto_duration, to_proto_timestamp,
            workflow_execution_from_ids,
        },
    },
    enums,
    enums::WorkflowTaskFailedCause as ProtoTaskCause,
    payload_size::{GoSize, go_payload_map_size},
    public::temporal::api::{
        activity::v1 as activity_proto,
        command::v1 as command,
        common::v1 as proto_common,
        compute::v1 as compute_proto,
        deployment::v1 as deployment_proto,
        errordetails::v1 as errordetails_proto,
        failure::v1 as failure_proto,
        namespace::v1 as namespace_proto,
        protocol::v1 as protocol_proto,
        replication::v1 as replication_proto,
        sdk::{v1 as sdk_proto, v1::event_group_marker::Variant as MarkerVariant},
        taskqueue::v1 as taskqueue_proto,
        version::v1 as version_proto,
        workflow::v1 as workflow,
    },
    workflowservice,
};
pub(crate) use tokeira_runtime::MAX_ID_LENGTH_LIMIT;
use tokeira_runtime::{
    ComputeConfigScalingGroupUpdate, CreateDeployment, CreateVersion, DeleteDeployment,
    DeleteVersion, DeploymentPage, DeploymentView, DescribeVersion, ListDeployments,
    NewManagerIdentity, ResetReapplyExclusions, ScheduleError, SetCurrent, SetCurrentOutcome,
    SetManager, SetManagerOutcome, SetRamping, SetRampingOutcome, UpdateComputeConfig,
    UpdateMetadata, ValidateComputeConfig, VersionMetadataView, VersionView, cron_initial_backoff,
    go_quote::go_quote, retry::ActivityFailure,
};
use tokeira_storage::{
    BuildId as DeploymentBuildId, ComputeConfig, ComputeConfigScalingGroup, ComputeProvider,
    ComputeScaler, ConflictToken, DeploymentKey, DeploymentName, DeploymentTaskQueueType,
    DrainageInfo, RoutingConfigUpdateState, StoredRoutingConfig, VersionDrainageStatus,
    VersionMetadata, WorkerDeploymentVersionKey, WorkerDeploymentVersionStatus,
};
use tokeira_types::{
    ActivityTaskToken, BuildId, DeploymentId, ExecutionStatus, NamespaceId, Payloads, RetryPolicy,
    RunId, TaskQueueName, WorkflowId, WorkflowType,
};
use tonic::{Code, Status, metadata::MetadataMap};
use uuid::Uuid;
use workflow::{
    pending_activity_info::AssignedBuildId,
    versioning_override::{Override, PinnedOverrideBehavior},
};

use super::payload_limits;
use crate::{
    client_version::SUPPORTED_CLIENTS,
    namespace_cache::NamespaceState,
    operator_service::{FAILOVER_VERSION_INCREMENT, INITIAL_FAILOVER_VERSION},
    text_admission::{check_text, check_version},
    translate::{
        ActivityExecutionSummary, CommandAdmission, CompletionCallback as EdgeCompletionCallback,
        CountActivityExecutionsRequest, CountActivityExecutionsResponse,
        CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
        DeleteWorkflowExecutionRequest as EdgeDeleteWorkflowExecutionRequest,
        DescribeTaskQueueRequest as EdgeDescribeTaskQueueRequest,
        DescribeTaskQueueResponse as EdgeDescribeTaskQueueResponse,
        DescribeWorkflowExecutionRequest,
        ExecuteMultiOperationRequest as EdgeExecuteMultiOperationRequest,
        ExecuteMultiOperationResponse as EdgeExecuteMultiOperationResponse, ExternalCommandError,
        Link as EdgeLink, LinkWorkflowEventReference, ListActivityExecutionsRequest,
        ListActivityExecutionsResponse, ListNamespacesResponse as EdgeListNamespacesResponse,
        ListTaskQueuePartitionsRequest as EdgeListTaskQueuePartitionsRequest,
        ListTaskQueuePartitionsResponse as EdgeListTaskQueuePartitionsResponse,
        ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse, MultiOperationFailure,
        NamespaceDescription, NamespaceStateUpdate, OnConflictOptions as EdgeOnConflictOptions,
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse, Priority as EdgePriority,
        PriorityChange, ProtocolMessageDto, QueryResultDto,
        RegisterNamespaceRequest as EdgeRegisterNamespaceRequest, RequestedRetention,
        ResetWorkflowExecutionRequest as EdgeResetWorkflowExecutionRequest,
        ResetWorkflowExecutionResponse as EdgeResetWorkflowExecutionResponse,
        RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskCompletedResponse,
        SearchAttributeAdmission,
        SignalWithStartWorkflowExecutionRequest as EdgeSignalWithStartWorkflowExecutionRequest,
        SignalWithStartWorkflowExecutionResponse as EdgeSignalWithStartWorkflowExecutionResponse,
        SignalWorkflowExecutionRequest, SignalWorkflowExecutionResponse,
        StartWorkflowExecutionRequest, StartWorkflowExecutionResponse, SystemInfo, TaskQueueConfig,
        TaskQueuePartition as EdgeTaskQueuePartition,
        UpdateNamespaceRequest as EdgeUpdateNamespaceRequest,
        UpdateWorkflowExecutionOptionsRequest as EdgeUpdateWorkflowExecutionOptionsRequest,
        UpdateWorkflowExecutionOptionsResponse as EdgeUpdateWorkflowExecutionOptionsResponse,
        UserMetadata, VersioningOverride, VersioningOverrideChange, WorkerVersioningMetadata,
        WorkflowExecutionDescription, WorkflowExecutionSummary,
        history_serializer::search_attributes_patch_to_proto,
        to_internal::{self, versioning_override_to_kernel},
    },
};
use tokeira_kernel::state::ParentClosePolicy;
use tokeira_proto::public::temporal::api::{
    command::v1::command::Attributes, update::v1 as update,
};
use tokeira_runtime::SYSTEM_CALLBACK_URL;

const DEFAULT_STICKY_TTL: Duration = Duration::from_secs(30);
// Frontend admission defaults (common/dynamicconfig/constants.go:1085-1094
// and chasm/lib/callback/config.go:17-21 @ v1.32.0).
const CALLBACK_URL_MAX_LENGTH: usize = 1000;
pub(crate) const CALLBACK_HEADER_MAX_SIZE: usize = 8 * 1024;
const MAX_CALLBACKS_PER_EXECUTION: usize = 2000;
// Both list handlers read FrontendVisibilityMaxPageSize (common/dynamicconfig/constants.go:709-712,
// service/frontend/service.go:288 and chasm/lib/activity/config.go:86 @ v1.32.0).
pub(crate) const FRONTEND_VISIBILITY_MAX_PAGE_SIZE: usize = 1000;
#[cfg(feature = "conformance")]
const CALLBACK_URL_MAX_LENGTH_KEY: &str = "frontend.callbackURLMaxLength";
#[cfg(feature = "conformance")]
const CALLBACK_HEADER_MAX_SIZE_KEY: &str = "frontend.callbackHeaderMaxLength";
#[cfg(feature = "conformance")]
const MAX_CALLBACKS_PER_EXECUTION_KEY: &str = "callback.maxPerExecution";
#[cfg(feature = "conformance")]
const CALLBACK_ALLOWED_ADDRESSES_KEY: &str = "callback.allowedAddresses";
#[cfg(feature = "conformance")]
const FRONTEND_VISIBILITY_MAX_PAGE_SIZE_KEY: &str = "frontend.visibilityMaxPageSize";

const CHASM_INTERNAL_CALLBACK_URL: &str = "temporal://internal";
// `frontend.maxlinksPerRequest` / `frontend.linkMaxSize` defaults
// (`common/dynamicconfig/constants.go:1105,1110 @ v1.32.0`). Behavioural limits,
// so source-cited constants per the callback-validation decision note.
const MAX_LINKS_PER_REQUEST: usize = 10;
const LINK_MAX_SIZE: usize = 4000;

/// Validate before narrowing: even non-canonical nanos and i64 extremes are total.
/// The cap, sign precedence and nil semantics follow
/// common/primitives/timestamp/duration.go:67-88 @ v1.32.0.
pub(crate) fn validate_and_cap_proto_duration(
    value: Option<&prost_types::Duration>,
) -> Result<time::Duration, &'static str> {
    let Some(value) = value else {
        return Ok(time::Duration::ZERO);
    };
    if (value.seconds > 0 && value.nanos < 0) || (value.seconds < 0 && value.nanos > 0) {
        return Err("duration has seconds and nanos with different signs");
    }
    if value.seconds < 0 || value.nanos < 0 {
        return Err("negative duration");
    }
    let nanos = i128::from(value.seconds) * 1_000_000_000 + i128::from(value.nanos);
    let capped = nanos.min(3_153_600_000_000_000_000);
    Ok(time::Duration::nanoseconds(capped as i64))
}

pub(crate) fn proto_duration_to_time(
    value: Option<&prost_types::Duration>,
) -> Option<time::Duration> {
    value.and_then(|duration| validate_and_cap_proto_duration(Some(duration)).ok())
}

/// Total DurationValue conversion for fields that Temporal does not validate:
/// scheduler intervals/jitter, activity jitter and disabled retry policies.
/// AsDuration saturates at Go's signed nanosecond range; it does not apply the
/// 100-year validation cap (common/primitives/timestamp/duration.go:21-26;
/// service/worker/scheduler/spec.go:259-267 @ v1.32.0).
pub(crate) fn proto_duration_value(
    value: Option<&prost_types::Duration>,
) -> Option<time::Duration> {
    value.map(tokeira_proto::conversions::common::duration_value)
}

/// Frontend start validation is also used by schedule actions and multi-operation
/// starts (service/frontend/workflow_handler.go:3954,649-651;
/// chasm/lib/workflow/validator.go:69-85,97-110 @ v1.32.0).
pub(crate) fn validate_start_durations(
    execution: Option<&prost_types::Duration>,
    run: Option<&prost_types::Duration>,
    task: Option<&prost_types::Duration>,
    delay: Option<&prost_types::Duration>,
) -> Result<(), ProtoConversionError> {
    for (name, value) in [
        ("WorkflowExecutionTimeout", execution),
        ("WorkflowRunTimeout", run),
        ("WorkflowTaskTimeout", task),
        ("WorkflowStartDelay", delay),
    ] {
        validate_and_cap_proto_duration(value).map_err(|error| {
            ProtoConversionError::InvalidArgument(format!(
                "An invalid {name}Seconds is set on request. cause: {error}"
            ))
        })?;
    }
    Ok(())
}

/// A client start's three timeouts, in v1.32.0's order
/// (`ValidateWorkflowTimeouts`, chasm/lib/workflow/validator.go:69-85
/// @ v1.32.0).
fn validate_start_timeouts(
    execution: Option<&prost_types::Duration>,
    run: Option<&prost_types::Duration>,
    task: Option<&prost_types::Duration>,
) -> Result<(), ProtoConversionError> {
    validate_start_durations(execution, run, task, None)
}

/// A start's delay: never together with a cron schedule, then a valid duration.
/// v1.32.0 tests the delay's presence, so a zero delay with a cron schedule is
/// refused too (`ValidateWorkflowStartDelay`, chasm/lib/workflow/validator.go:29,97-110
/// @ v1.32.0).
fn validate_start_delay(
    cron_schedule: &str,
    delay: Option<&prost_types::Duration>,
) -> Result<(), ProtoConversionError> {
    if !cron_schedule.is_empty() && delay.is_some() {
        return Err(invalid_argument(
            "CronSchedule and WorkflowStartDelay may not be used together.",
        ));
    }
    validate_start_durations(None, None, None, delay)
}

/// The one-attempt exception precedes duration validation in
/// common/retrypolicy/retry_policy.go:109-121 @ v1.32.0.
pub(crate) fn validate_retry_durations(
    policy: Option<&proto_common::RetryPolicy>,
) -> Result<(), ProtoConversionError> {
    let Some(policy) = policy.filter(|policy| policy.maximum_attempts != 1) else {
        return Ok(());
    };
    for (name, value) in [
        ("InitialInterval", policy.initial_interval.as_ref()),
        ("MaximumInterval", policy.maximum_interval.as_ref()),
    ] {
        validate_and_cap_proto_duration(value).map_err(|error| {
            ProtoConversionError::InvalidArgument(format!(
                "invalid {name} set on retry policy: {error}"
            ))
        })?;
    }
    Ok(())
}

/// Shared by standalone starts, activity option updates and workflow commands
/// (chasm/lib/activity/validator.go:158-169 @ v1.32.0).
pub(crate) fn validate_activity_durations(
    close: Option<&prost_types::Duration>,
    start: Option<&prost_types::Duration>,
    execution: Option<&prost_types::Duration>,
    heartbeat: Option<&prost_types::Duration>,
) -> Result<(), ProtoConversionError> {
    for (name, value) in [
        ("ScheduleToCloseTimeout", close),
        ("ScheduleToStartTimeout", start),
        ("StartToCloseTimeout", execution),
        ("HeartbeatTimeout", heartbeat),
    ] {
        validate_and_cap_proto_duration(value).map_err(|error| {
            ProtoConversionError::InvalidArgument(format!("invalid {name}: {error}"))
        })?;
    }
    Ok(())
}

/// The original signs matter even when the sum would be positive
/// (chasm/lib/activity/validator.go:131-136 and common/primitives/timestamp/duration.go:67-85 @ v1.32.0).
pub(crate) fn standalone_start_delay(
    delay: Option<&prost_types::Duration>,
) -> Result<Option<i64>, ProtoConversionError> {
    delay
        .map(|value| {
            validate_and_cap_proto_duration(Some(value))
                .map(|duration| duration.whole_nanoseconds() as i64)
                .map_err(|error| {
                    ProtoConversionError::InvalidArgument(format!("invalid StartDelay: {error}"))
                })
        })
        .transpose()
}

/// The frontend checks options before any request metadata. A missing id or type
/// precedes retry validation, but a long one follows it
/// (chasm/lib/activity/validator.go:91-129,367-410 @ v1.32.0).
///
/// Returns the four durations of [`standalone_activity_durations`], and the retry policy
/// that the activity keeps and describes. That is the one that was checked, with what the
/// check filled in and cut, and never a second calculation of it
/// (chasm/lib/activity/frontend.go:379-404 @ v1.32.0).
pub(crate) fn standalone_activity_options(
    request: &workflowservice::StartActivityExecutionRequest,
    max_id_length: usize,
) -> Result<([i64; 4], proto_common::RetryPolicy), ProtoConversionError> {
    let activity_type = request
        .activity_type
        .as_ref()
        .map_or("", |value| value.name.as_str());
    let (checked, _) = validate_activity_attributes(
        &request.activity_id,
        activity_type,
        request.retry_policy.as_ref(),
        request.priority.as_ref(),
        max_id_length,
    )?;
    let retry_policy = if checked.maximum_attempts == 1 {
        // Nothing of it was judged, so describe returns even an odd duration as it was sent.
        activity_retry_policy_with_defaults(request.retry_policy.as_ref())
    } else {
        retry_policy_from_domain(&checked)
    };
    let durations = standalone_activity_durations(request)?;
    if durations[0] == 0 && durations[2] == 0 {
        return Err(ProtoConversionError::InvalidArgument(
            tokeira_chasm_activity::validator::missing_timeout_message(
                &request.activity_id,
                activity_type,
            ),
        ));
    }
    check_text("ActivityId", &request.activity_id)
        .map_err(ProtoConversionError::InvalidArgument)?;
    check_text("ActivityType", activity_type).map_err(ProtoConversionError::InvalidArgument)?;
    Ok((durations, retry_policy))
}

// Embedded and standalone activities share the same order between queue
// normalization and timeouts (chasm/lib/activity/validator.go:65-77,101-128 @ v1.32.0).
fn validate_activity_attributes(
    activity_id: &str,
    activity_type: &str,
    retry_policy: Option<&proto_common::RetryPolicy>,
    priority: Option<&proto_common::Priority>,
    max_id_length: usize,
) -> Result<(RetryPolicy, Option<KernelPriority>), ProtoConversionError> {
    if activity_id.is_empty() {
        return Err(invalid_argument("activityId is not set"));
    }
    if activity_type.is_empty() {
        return Err(invalid_argument("activityType is not set"));
    }
    let policy = validate_activity_retry_policy(activity_retry_policy_with_defaults(retry_policy))?;
    for (field, value) in [("activityId", activity_id), ("activityType", activity_type)] {
        if value.len() > max_id_length {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "{field} exceeds length limit. Length={} Limit={max_id_length}",
                value.len()
            )));
        }
    }
    let priority = priority.map(priority_to_kernel);
    if let Some(priority) = &priority {
        priority.validate().map_err(|error| {
            ProtoConversionError::InvalidArgument(format!("invalid priorities: {error}"))
        })?;
    }
    Ok((policy, priority))
}

/// Validate standalone activity timeouts before folding away the wire signs.
/// Returns schedule-to-close, schedule-to-start, start-to-close and heartbeat
/// nanoseconds for the durable CHASM fields and their Describe representation.
pub(crate) fn standalone_activity_durations(
    request: &workflowservice::StartActivityExecutionRequest,
) -> Result<[i64; 4], ProtoConversionError> {
    validate_retry_durations(request.retry_policy.as_ref())?;
    let values = [
        request.schedule_to_close_timeout.as_ref(),
        request.schedule_to_start_timeout.as_ref(),
        request.start_to_close_timeout.as_ref(),
        request.heartbeat_timeout.as_ref(),
    ];
    validate_activity_durations(values[0], values[1], values[2], values[3])?;
    Ok(values.map(|value| {
        validate_and_cap_proto_duration(value)
            .expect("duration validated before folding")
            .whole_nanoseconds() as i64
    }))
}

#[cfg(not(feature = "conformance"))]
fn frontend_visibility_max_page_size() -> usize {
    FRONTEND_VISIBILITY_MAX_PAGE_SIZE
}

#[cfg(feature = "conformance")]
fn frontend_visibility_max_page_size() -> usize {
    crate::conformance::overrides::reads()
        .get_i64(FRONTEND_VISIBILITY_MAX_PAGE_SIZE_KEY)
        .and_then(|value| usize::try_from(value).ok())
        .filter(|value| *value > 0)
        .unwrap_or(FRONTEND_VISIBILITY_MAX_PAGE_SIZE)
}

// Only continue-as-new takes zero as a request to inherit a run limit.
// Fresh starts preserve the distinction between zero and omission
// (service/history/api/command_attr_validator.go:435-445 and
// service/history/api/create_workflow_util.go:333-344 @ v1.32.0).
fn workflow_timeout_to_time(value: Option<&prost_types::Duration>) -> Option<time::Duration> {
    proto_duration_to_time(value).filter(|duration| !duration.is_zero())
}

// Signal-with-start and child commands share fresh start admission.
// Continue-as-new must first inherit its predecessor's run limit
// (service/history/api/signalwithstartworkflow/api.go:65 and
// service/history/api/command_attr_validator.go:435-445,551-553 @ v1.32.0).
fn start_timeouts(
    execution: Option<&prost_types::Duration>,
    run: Option<&prost_types::Duration>,
) -> (Option<time::Duration>, Option<time::Duration>) {
    tokeira_runtime::resolve_workflow_start_timeouts(
        proto_duration_to_time(execution),
        proto_duration_to_time(run),
    )
}

/// Translate an **activity** timeout with the same "zero means unset"
/// convention: the Go SDK always serializes all four activity timeouts, zero
/// when the user left them unset (`internal_event_handlers.go:616 @ sdk
/// v1.41.1`), and v1.32.0 creates a timer only for positive durations
/// (`timer_sequence.go:343-346 @ v1.32.0`). Mapping present-zero to
/// `Some(ZERO)` had the activity-timeout scanner reaping every activity as an
/// immediately-due ScheduleToClose.
fn activity_timeout_to_time(value: Option<&prost_types::Duration>) -> Option<time::Duration> {
    proto_duration_to_time(value).filter(|duration| duration.is_positive())
}

/// Translate the **workflow-task** timeout with the same "zero means unset"
/// convention so the 10s default applies downstream: the Go SDK serializes the
/// field as a present zero duration when the caller left it unset
/// (`durationpb.New(0)`), and v1.32.0 replaces any non-positive value with the
/// namespace default (`common.OverrideWorkflowTaskTimeout` @ v1.32.0). Mapping
/// present-zero to `Some(ZERO)` put a zero task timeout on the
/// WorkflowExecutionStarted event, which the SDK reads as its local-activity
/// heartbeat budget — `0 × 0.8 = fire immediately`, a busy loop of empty
/// force-created workflow tasks.
fn workflow_task_timeout_to_time(value: Option<&prost_types::Duration>) -> Option<time::Duration> {
    proto_duration_to_time(value).filter(|duration| duration.is_positive())
}

fn valid_non_negative_duration(
    value: Option<&prost_types::Duration>,
    field: &'static str,
) -> Result<Option<time::Duration>, ProtoConversionError> {
    value
        .map(|duration| {
            validate_and_cap_proto_duration(Some(duration))
                .map_err(|error| ProtoConversionError::InvalidArgument(format!("{field}: {error}")))
        })
        .transpose()
}

/// The namespace gate precedes even the fast-forward ID check on a poll
/// (service/frontend/errors.go:118, service/frontend/workflow_handler.go:7620-7625 @ v1.32.0).
pub(crate) const TIME_SKIPPING_NOT_ENABLED: &str =
    "The Time-Skipping feature is not enabled for namespace.";

/// With the default gate off, presence alone requests time skipping, even
/// for an empty message (common/dynamicconfig/constants.go:3639-3643,
/// service/frontend/workflow_handler.go:705-715 @ v1.32.0).
pub(crate) fn refuse_time_skipping(
    config: Option<&proto_common::TimeSkippingConfig>,
) -> Result<(), ProtoConversionError> {
    if config.is_some() {
        return Err(ProtoConversionError::Unimplemented(
            TIME_SKIPPING_NOT_ENABLED.into(),
        ));
    }
    Ok(())
}

fn validate_client_cron_schedule(cron_schedule: Option<&str>) -> Result<(), ProtoConversionError> {
    if let Some(cron_schedule) = cron_schedule {
        // With no space after a zone prefix robfig/cron v3.0.1 parser.go:95-102
        // indexes at -1 before it can return a parse error. Preserve the caught
        // panic's status without panicking (service/frontend/workflow_handler.go:
        // 544, 633, 2339, 2345 and common/log/panic.go:15-27 @ v1.32.0).
        if (cron_schedule.starts_with("TZ=") || cron_schedule.starts_with("CRON_TZ="))
            && !cron_schedule.contains(' ')
        {
            return Err(ProtoConversionError::Internal(
                "runtime error: slice bounds out of range [:-1]".into(),
            ));
        }
        // Clients can distinguish malformed input from an impossible date
        // by the validation text (common/backoff/cron.go:14-28 @ v1.32.0).
        cron_initial_backoff(cron_schedule, OffsetDateTime::now_utc()).map_err(
            |err| match err {
                ScheduleError::InvalidArgument(message) => {
                    ProtoConversionError::InvalidArgument(message)
                }
                other => ProtoConversionError::InvalidArgument(other.to_string()),
            },
        )?;
    }
    Ok(())
}

fn marker_to_domain(marker: sdk_proto::EventGroupMarker) -> EventGroupMarker {
    match marker.variant {
        None => EventGroupMarker::Unset,
        Some(MarkerVariant::Label(value)) => EventGroupMarker::Label {
            id: value.id,
            label: value.label.as_ref().map(payload_to_domain),
        },
        Some(MarkerVariant::InboundEvent(value)) => EventGroupMarker::InboundEvent {
            inbound_event_id: value.inbound_event_id,
        },
        Some(MarkerVariant::InboundUpdate(value)) => EventGroupMarker::InboundUpdate {
            inbound_update_id: value.inbound_update_id,
        },
    }
}

fn user_metadata_to_edge(
    metadata: Option<&tokeira_proto::public::temporal::api::sdk::v1::UserMetadata>,
) -> Option<UserMetadata> {
    metadata.map(|metadata| UserMetadata {
        summary: metadata.summary.as_ref().map(payload_to_domain),
        details: metadata.details.as_ref().map(payload_to_domain),
    })
}

/// Preserve link identities and references for admission and callback delivery;
/// a missing variant is invalid rather than silently discarded.
pub(crate) fn link_to_edge(link: &proto_common::Link) -> Result<EdgeLink, ProtoConversionError> {
    use proto_common::link::{Variant, workflow_event::Reference};

    match link.variant.as_ref() {
        Some(Variant::WorkflowEvent(event)) => {
            let reference = match event.reference.as_ref() {
                Some(Reference::EventRef(event_ref)) => Some(LinkWorkflowEventReference::Event {
                    event_id: event_ref.event_id,
                    event_type: event_ref.event_type,
                }),
                Some(Reference::RequestIdRef(request_ref)) => {
                    Some(LinkWorkflowEventReference::RequestId {
                        request_id: request_ref.request_id.clone(),
                        event_type: request_ref.event_type,
                    })
                }
                None => None,
            };
            Ok(EdgeLink::WorkflowEvent {
                namespace: event.namespace.clone(),
                workflow_id: event.workflow_id.clone(),
                run_id: event.run_id.clone(),
                reference,
            })
        }
        Some(Variant::BatchJob(job)) => Ok(EdgeLink::BatchJob {
            job_id: job.job_id.clone(),
        }),
        Some(Variant::Activity(activity)) => Ok(EdgeLink::Activity {
            namespace: activity.namespace.clone(),
            activity_id: activity.activity_id.clone(),
            run_id: activity.run_id.clone(),
        }),
        Some(Variant::NexusOperation(operation)) => Ok(EdgeLink::NexusOperation {
            namespace: operation.namespace.clone(),
            operation_id: operation.operation_id.clone(),
            run_id: operation.run_id.clone(),
        }),
        // v132-lifecycle-fidelity owns Workflow links. The old decoder treated
        // this new oneof tag as absent, so preserve the same missing-variant error.
        None | Some(Variant::Workflow(_)) => {
            Err(ProtoConversionError::MissingField("Link.variant"))
        }
    }
}

fn links_to_edge(links: &[proto_common::Link]) -> Result<Vec<EdgeLink>, ProtoConversionError> {
    links.iter().map(link_to_edge).collect()
}

fn callback_to_edge(
    callback: &proto_common::Callback,
) -> Result<EdgeCompletionCallback, ProtoConversionError> {
    use proto_common::callback::Variant;

    match callback.variant.as_ref() {
        Some(Variant::Nexus(nexus)) => Ok(EdgeCompletionCallback {
            url: nexus.url.clone(),
            header: nexus
                .header
                .iter()
                .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
                .collect(),
            links: links_to_edge(&callback.links)?,
        }),
        // Temporal exposes the internal callback variant for replication of
        // already-authored history, not for external start authorship
        // (`Callback.Internal` comment in common/v1/message.proto @ API v1.62.11).
        Some(Variant::Internal(_)) => Err(ProtoConversionError::MissingField(
            "StartWorkflowExecutionRequest.completion_callbacks.internal",
        )),
        None => Err(ProtoConversionError::MissingField(
            "StartWorkflowExecutionRequest.completion_callbacks.variant",
        )),
    }
}

fn validate_completion_callbacks(
    callbacks: &[proto_common::Callback],
    max_callbacks: usize,
) -> Result<usize, ProtoConversionError> {
    // An over-limit list fails even if the first URL is malformed
    // (chasm/lib/callback/validator.go:42-84 @ v1.32.0).
    if callbacks.len() > max_callbacks {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "cannot attach more than {max_callbacks} callbacks to an execution"
        )));
    }
    validate_callback_specs(callbacks)?;
    Ok(max_callbacks)
}

/// Shared callback address/header checks. Each component owns its attachment cap.
pub(crate) fn validate_callback_specs(
    callbacks: &[proto_common::Callback],
) -> Result<(), ProtoConversionError> {
    let url_max_length = callback_url_max_length();
    let header_max_size = callback_header_max_size();
    let address_rules = callback_address_rules();
    for callback in callbacks {
        if let Some(proto_common::callback::Variant::Nexus(nexus)) = callback.variant.as_ref() {
            validate_callback_url(&nexus.url, url_max_length, &address_rules)?;
            let header_size: usize = nexus
                .header
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum();
            if header_size > header_max_size {
                return Err(ProtoConversionError::InvalidArgument(format!(
                    "invalid header: header size longer than max allowed size of {header_max_size}"
                )));
            }
        }
    }
    Ok(())
}

/// Builds the link set v1.32.0 validates on admission: the request's own links
/// (with any that exactly match a Nexus-callback link removed) followed by every
/// callback's links. Mirrors `dedupLinksFromCallbacks` + the `allLinks`
/// assembly in `StartWorkflowExecution` (`service/frontend/workflow_handler.go:6565,688 @ v1.32.0`).
fn collect_admission_links(
    links: &[proto_common::Link],
    callbacks: &[proto_common::Callback],
) -> Vec<proto_common::Link> {
    let nexus_callback_links: Vec<&proto_common::Link> = callbacks
        .iter()
        .filter(|cb| {
            matches!(
                cb.variant.as_ref(),
                Some(proto_common::callback::Variant::Nexus(_))
            )
        })
        .flat_map(|cb| cb.links.iter())
        .collect();
    // Dedup is by proto equality, only against Nexus-callback links; prost types
    // derive structural `PartialEq`, which is the wire-equality v1.32.0 uses.
    let mut combined: Vec<proto_common::Link> = links
        .iter()
        .filter(|link| !nexus_callback_links.contains(link))
        .cloned()
        .collect();
    for callback in callbacks {
        combined.extend(callback.links.iter().cloned());
    }
    combined
}

pub(super) fn validate_links(links: &[proto_common::Link]) -> Result<(), ProtoConversionError> {
    // Mirror `links.Validate` (`common/links/validator.go:14-65 @ v1.32.0`), which
    // Start, signal-with-start, Signal, RequestCancel and Terminate all call
    // (`service/frontend/workflow_handler.go:695, 2250, 2295, 2359, 2454 @ v1.32.0`):
    // bound the link set by count and per-link serialized size, admit the
    // WorkflowEvent, BatchJob, NexusOperation and Activity variants, and require
    // their identity fields. Messages match v1.32.0 verbatim (the corpus asserts
    // on err text).
    if links.len() > MAX_LINKS_PER_REQUEST {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "cannot attach more than {MAX_LINKS_PER_REQUEST} links per request, got {}",
            links.len()
        )));
    }
    for link in links {
        let size = link.encoded_len();
        if size > LINK_MAX_SIZE {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "link exceeds allowed size of {LINK_MAX_SIZE}, got {size}"
            )));
        }
        match link.variant.as_ref() {
            Some(proto_common::link::Variant::WorkflowEvent(event)) => {
                if event.namespace.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "workflow event link must not have an empty namespace field".to_string(),
                    ));
                }
                if event.workflow_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "workflow event link must not have an empty workflow ID field".to_string(),
                    ));
                }
                if event.run_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "workflow event link must not have an empty run ID field".to_string(),
                    ));
                }
                // EVENT_TYPE_UNSPECIFIED == 0; an event ref that names an id but
                // not a type is rejected (`common/links/validator.go:33 @ v1.32.0`).
                if let Some(proto_common::link::workflow_event::Reference::EventRef(event_ref)) =
                    event.reference.as_ref()
                    && event_ref.event_type == 0
                    && event_ref.event_id != 0
                {
                    return Err(ProtoConversionError::InvalidArgument(
                        "workflow event link ref cannot have an unspecified event type and a non-zero event ID"
                            .to_string(),
                    ));
                }
            }
            Some(proto_common::link::Variant::BatchJob(job)) => {
                if job.job_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "batch job link must not have an empty job ID".to_string(),
                    ));
                }
            }
            Some(proto_common::link::Variant::NexusOperation(operation)) => {
                if operation.namespace.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "nexus operation link must not have an empty namespace field".to_string(),
                    ));
                }
                if operation.operation_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "nexus operation link must not have an empty operation ID field"
                            .to_string(),
                    ));
                }
                if operation.run_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "nexus operation link must not have an empty run ID field".to_string(),
                    ));
                }
            }
            Some(proto_common::link::Variant::Activity(activity)) => {
                if activity.namespace.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "activity link must not have an empty namespace field".to_string(),
                    ));
                }
                if activity.activity_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "activity link must not have an empty activity ID field".to_string(),
                    ));
                }
                if activity.run_id.is_empty() {
                    return Err(ProtoConversionError::InvalidArgument(
                        "activity link must not have an empty run ID field".to_string(),
                    ));
                }
            }
            // v1.32.0 admits no other variant on these paths: a Workflow link and
            // a link without a variant are refused (`validator.go:60-61 @ v1.32.0`).
            Some(proto_common::link::Variant::Workflow(_)) | None => {
                return Err(ProtoConversionError::InvalidArgument(
                    "unsupported link variant".to_string(),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(not(feature = "conformance"))]
fn callback_url_max_length() -> usize {
    CALLBACK_URL_MAX_LENGTH
}

#[cfg(feature = "conformance")]
fn callback_url_max_length() -> usize {
    crate::conformance::overrides::reads()
        .get_i64(CALLBACK_URL_MAX_LENGTH_KEY)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(CALLBACK_URL_MAX_LENGTH)
}

#[cfg(not(feature = "conformance"))]
fn callback_header_max_size() -> usize {
    CALLBACK_HEADER_MAX_SIZE
}

#[cfg(feature = "conformance")]
fn callback_header_max_size() -> usize {
    crate::conformance::overrides::reads()
        .get_i64(CALLBACK_HEADER_MAX_SIZE_KEY)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(CALLBACK_HEADER_MAX_SIZE)
}

#[cfg(not(feature = "conformance"))]
fn max_callbacks_per_execution() -> usize {
    MAX_CALLBACKS_PER_EXECUTION
}

#[cfg(feature = "conformance")]
fn max_callbacks_per_execution() -> usize {
    crate::conformance::overrides::reads()
        .get_i64(MAX_CALLBACKS_PER_EXECUTION_KEY)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(MAX_CALLBACKS_PER_EXECUTION)
}

#[derive(Debug)]
struct CallbackAddressRule {
    pattern: String,
    allow_insecure: bool,
}

#[cfg(not(feature = "conformance"))]
fn callback_address_rules() -> Vec<CallbackAddressRule> {
    // No address rules means only the two exact reserved URLs are admissible
    // (chasm/lib/callback/config.go:82-85,100-125 @ v1.32.0).
    Vec::new()
}

#[cfg(feature = "conformance")]
fn callback_address_rules() -> Vec<CallbackAddressRule> {
    let Some(json) =
        crate::conformance::overrides::reads().get_json(CALLBACK_ALLOWED_ADDRESSES_KEY)
    else {
        return Vec::new();
    };
    // A conversion failure discards the whole list, so a malformed restrictive
    // rule cannot expose a later wildcard (chasm/lib/callback/config.go:152-178
    // and common/dynamicconfig/collection.go:369-375 @ v1.32.0).
    parse_callback_rules(&json).unwrap_or_else(|| {
        tracing::warn!("invalid conformance callback-address override, using no rules");
        Vec::new()
    })
}

#[cfg(feature = "conformance")]
fn parse_callback_rules(json: &str) -> Option<Vec<CallbackAddressRule>> {
    // mapstructure decodes a struct from a map with case-insensitive field
    // lookup (common/dynamicconfig/collection.go:678-703 @ v1.32.0,
    // mapstructure.go:403-405,1222-1262,1363-1384 @ v1.5.0). A derived
    // struct deserializer would also accept a positional array like ["*",true].
    let entries: Vec<serde_json::Value> = serde_json::from_str(json).ok()?;
    entries
        .iter()
        .filter(|entry| !entry.is_null())
        .map(|entry| {
            let fields = entry.as_object()?;
            let field = |key: &str| {
                fields.get(key).or_else(|| {
                    fields
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(key))
                        .map(|(_, v)| v)
                })
            };
            let pattern = match field("Pattern") {
                None | Some(serde_json::Value::Null) => String::new(),
                Some(value) => value.as_str()?.to_owned(),
            };
            let allow_insecure = match field("AllowInsecure") {
                None | Some(serde_json::Value::Null) => false,
                Some(value) => value.as_bool()?,
            };
            Some(CallbackAddressRule {
                pattern,
                allow_insecure,
            })
        })
        .collect()
}

#[path = "callback_url.rs"]
pub(crate) mod callback_url;

fn wildcard_host_matches(pattern: &str, host: impl AsRef<[u8]>) -> bool {
    let pattern = pattern.as_bytes();
    let host = host.as_ref();
    let mut pattern_index = 0;
    let mut host_index = 0;
    let mut last_star = None;
    let mut star_host_index = 0;

    while host_index < host.len() {
        // A star always opens a wildcard, even when the host itself contains
        // a literal star (chasm/lib/callback/config.go:181-195 @ v1.32.0).
        if pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            last_star = Some(pattern_index);
            pattern_index += 1;
            star_host_index = host_index;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == host[host_index] {
            pattern_index += 1;
            host_index += 1;
        } else if let Some(star_index) = last_star {
            pattern_index = star_index + 1;
            star_host_index += 1;
            host_index = star_host_index;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

fn validate_callback_url(
    raw_url: &str,
    max_length: usize,
    address_rules: &[CallbackAddressRule],
) -> Result<(), ProtoConversionError> {
    if raw_url.len() > max_length {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "invalid url: url length longer than max length allowed of {max_length}"
        )));
    }
    if matches!(raw_url, SYSTEM_CALLBACK_URL | CHASM_INTERNAL_CALLBACK_URL) {
        return Ok(());
    }
    // Parsing precedes the scheme and host checks. In particular, a broken
    // authority on an unknown scheme still reports a parse error
    // (chasm/lib/callback/config.go:100-125,137-150 @ v1.32.0).
    let url = callback_url::parse(raw_url).map_err(|err| {
        ProtoConversionError::InvalidArgument(format!("invalid callback url: {err}"))
    })?;
    let insecure = match url.scheme.as_str() {
        "https" => false,
        "http" => true,
        _ => {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "invalid url: unknown scheme: {}",
                url.display
            )));
        }
    };
    if url.host.is_empty() {
        return Err(ProtoConversionError::InvalidArgument(
            "invalid url: missing host".to_string(),
        ));
    }
    for rule in address_rules.iter().filter(|rule| !rule.pattern.is_empty()) {
        if wildcard_host_matches(&rule.pattern, &url.host) {
            if insecure && !rule.allow_insecure {
                return Err(ProtoConversionError::InvalidArgument(format!(
                    "invalid url: callback address does not allow insecure connections: {}",
                    url.display
                )));
            }
            return Ok(());
        }
    }
    Err(ProtoConversionError::InvalidArgument(format!(
        "invalid url: url does not match any configured callback address: {}",
        url.display
    )))
}

fn callbacks_to_edge(
    callbacks: &[proto_common::Callback],
) -> Result<Vec<EdgeCompletionCallback>, ProtoConversionError> {
    callbacks.iter().map(callback_to_edge).collect()
}

pub(crate) fn priority_to_edge(
    priority: Option<&proto_common::Priority>,
) -> Result<Option<EdgePriority>, ProtoConversionError> {
    let Some(priority) = priority else {
        return Ok(None);
    };
    let priority = priority_to_kernel(priority);
    priority.validate().map_err(invalid_argument)?;
    Ok(Some(EdgePriority {
        priority_key: priority.priority_key,
        fairness_key: priority.fairness_key,
        fairness_weight: priority.fairness_weight,
    }))
}

// Command priorities have different validation points. In particular a
// child must reach the kernel's search-value check before its priority
// can fail the task (service/history/api/command_attr_validator.go:529-545 @ v1.32.0).
pub(crate) fn priority_to_kernel(priority: &proto_common::Priority) -> KernelPriority {
    KernelPriority {
        priority_key: priority.priority_key,
        fairness_key: priority.fairness_key.clone(),
        fairness_weight: priority.fairness_weight,
    }
}

pub(crate) fn priority_from_kernel(priority: &KernelPriority) -> proto_common::Priority {
    proto_common::Priority {
        priority_key: priority.priority_key,
        fairness_key: priority.fairness_key.clone(),
        fairness_weight: priority.fairness_weight,
    }
}

/// A start's on-conflict options, with v1.32.0's one refusal, made between
/// the ID policies and the search attributes
/// (`validateOnConflictOptions`, service/frontend/workflow_handler.go:663-665,
/// 6534-6542 @ v1.32.0).
fn on_conflict_options_to_edge(
    options: Option<&workflow::OnConflictOptions>,
) -> Result<Option<EdgeOnConflictOptions>, ProtoConversionError> {
    match options {
        Some(options) if options.attach_completion_callbacks && !options.attach_request_id => Err(
            invalid_argument("attaching request ID is required for attaching completion callbacks"),
        ),
        Some(options) => Ok(Some(EdgeOnConflictOptions {
            attach_request_id: options.attach_request_id,
            attach_completion_callbacks: options.attach_completion_callbacks,
            attach_links: options.attach_links,
        })),
        None => Ok(None),
    }
}

fn activity_retry_classification(failure: &failure_proto::Failure) -> ActivityFailure {
    // Only the outer failure is classified. Keep the exact application type and
    // requested delay, including zero/negative values; causes belong to history
    // (service/history/workflow/retry.go:55-67;
    // common/retrypolicy/retry_policy.go:27-64 @ v1.32.0).
    match &failure.failure_info {
        Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(info)) => {
            ActivityFailure::Application {
                error_type: info.r#type.clone(),
                non_retryable: info.non_retryable,
                next_retry_delay: proto_duration_value(info.next_retry_delay.as_ref()),
            }
        }
        Some(failure_proto::failure::FailureInfo::TimeoutFailureInfo(info)) => {
            ActivityFailure::Timeout(info.timeout_type)
        }
        Some(failure_proto::failure::FailureInfo::ServerFailureInfo(info)) => {
            ActivityFailure::Server {
                non_retryable: info.non_retryable,
            }
        }
        Some(failure_proto::failure::FailureInfo::CanceledFailureInfo(_)) => {
            ActivityFailure::Canceled
        }
        Some(failure_proto::failure::FailureInfo::TerminatedFailureInfo(_)) => {
            ActivityFailure::Terminated
        }
        _ => ActivityFailure::Other,
    }
}

// Legacy replacements bypass validation, and nested fields are
// validated against the target. Clamping a coefficient or a signed
// attempt count here would hide errors from that merge. Keep the
// int32 bits for the round trip through the unsigned domain field
// (service/history/api/updateactivityoptions/api.go:186-212,288-291,
// common/retrypolicy/retry_policy.go:109-128 @ v1.32.0). A schedule's
// action isn't validated either, and describe returns it as it was sent.
pub(crate) fn retry_policy_to_domain(value: &proto_common::RetryPolicy) -> RetryPolicy {
    RetryPolicy {
        initial_interval: proto_duration_value(value.initial_interval.as_ref()).unwrap_or_default(),
        maximum_interval: proto_duration_value(value.maximum_interval.as_ref()),
        backoff_coefficient: value.backoff_coefficient,
        maximum_attempts: value.maximum_attempts as u32,
        non_retryable_error_types: value.non_retryable_error_types.clone(),
    }
}

fn retry_policy_from_domain(value: &RetryPolicy) -> tokeira_proto::common::RetryPolicy {
    tokeira_proto::common::RetryPolicy {
        initial_interval: Some(to_proto_duration(value.initial_interval)),
        backoff_coefficient: value.backoff_coefficient,
        maximum_interval: value.maximum_interval.map(to_proto_duration),
        maximum_attempts: value.maximum_attempts as i32,
        non_retryable_error_types: value.non_retryable_error_types.clone(),
    }
}

/// Default the command's policy without validating or normalizing supplied wire fields.
/// An absent policy becomes empty before EnsureDefaults, and validation follows it
/// (service/history/api/command_attr_validator.go:99-115;
/// chasm/lib/activity/validator.go:138-149 @ v1.32.0).
fn activity_retry_policy_with_defaults(
    proto: Option<&proto_common::RetryPolicy>,
) -> proto_common::RetryPolicy {
    let mut policy = proto.cloned().unwrap_or_default();
    let mut initial = proto_duration_value(policy.initial_interval.as_ref()).unwrap_or_default();
    if initial.is_zero() {
        initial = time::Duration::seconds(1);
        policy.initial_interval = Some(to_proto_duration(initial));
    }
    if proto_duration_value(policy.maximum_interval.as_ref())
        .unwrap_or_default()
        .is_zero()
    {
        // EnsureDefaults multiplies in Go's signed nanosecond domain after the
        // saturating DurationValue conversion. Wrapping is observable both as a
        // validation error and as recorded history when retries are disabled
        // (common/retrypolicy/retry_policy.go:93-94,109-121 @ v1.32.0).
        let maximum = (initial.whole_nanoseconds() as i64).wrapping_mul(100);
        policy.maximum_interval = Some(to_proto_duration(time::Duration::nanoseconds(maximum)));
    }
    if policy.backoff_coefficient == 0.0 {
        policy.backoff_coefficient = 2.0;
    }
    policy
}

/// Validate a defaulted command policy and return the values history must record.
/// The order determines the first error and whether caps apply at all
/// (common/retrypolicy/retry_policy.go:103-140 @ v1.32.0).
fn validate_activity_retry_policy(
    policy: proto_common::RetryPolicy,
) -> Result<RetryPolicy, ProtoConversionError> {
    let (initial_interval, maximum_interval) = if policy.maximum_attempts == 1 {
        // Domain durations retain normalized nanoseconds, so raw mismatched-sign
        // fields cannot round-trip even though this upstream exception accepts them.
        (
            proto_duration_value(policy.initial_interval.as_ref()).unwrap_or_default(),
            proto_duration_value(policy.maximum_interval.as_ref()),
        )
    } else {
        let interval = |name, value| {
            validate_and_cap_proto_duration(value).map_err(|error| {
                ProtoConversionError::InvalidArgument(format!(
                    "invalid {name} set on retry policy: {error}"
                ))
            })
        };
        let initial = interval("InitialInterval", policy.initial_interval.as_ref())?;
        if policy.backoff_coefficient < 1.0 {
            return Err(ProtoConversionError::InvalidArgument(
                "BackoffCoefficient cannot be less than 1 on retry policy.".into(),
            ));
        }
        let maximum = interval("MaximumInterval", policy.maximum_interval.as_ref())?;
        if maximum.is_positive() && maximum < initial {
            return Err(ProtoConversionError::InvalidArgument(
                "MaximumInterval cannot be less than InitialInterval on retry policy.".into(),
            ));
        }
        if policy.maximum_attempts < 0 {
            return Err(ProtoConversionError::InvalidArgument(
                "MaximumAttempts cannot be negative on retry policy.".into(),
            ));
        }
        tokeira_kernel::validate_retry_timeout_types(&policy.non_retryable_error_types)
            .map_err(ProtoConversionError::InvalidArgument)?;
        (initial, policy.maximum_interval.map(|_| maximum))
    };
    Ok(RetryPolicy {
        initial_interval,
        backoff_coefficient: policy.backoff_coefficient,
        maximum_interval,
        maximum_attempts: policy.maximum_attempts as u32,
        non_retryable_error_types: policy.non_retryable_error_types,
    })
}

fn parent_close_policy_to_domain(value: i32) -> ParentClosePolicy {
    match value {
        2 => ParentClosePolicy::Abandon,
        3 => ParentClosePolicy::RequestCancel,
        _ => ParentClosePolicy::Terminate,
    }
}

fn parent_close_policy_from_domain(value: ParentClosePolicy) -> i32 {
    match value {
        ParentClosePolicy::Terminate => 1,
        ParentClosePolicy::Abandon => 2,
        ParentClosePolicy::RequestCancel => 3,
    }
}

/// The google/uuid v1.6.0 function a run ID check mirrors. v1.32.0 checks a
/// request's run ID with `Validate` (service/frontend/validators.go:23,
/// service/history/api/command_attr_validator.go:291,340,
/// service/history/workflow/cache/cache.go:436 @ v1.32.0) and a standalone
/// activity's with `Parse` (chasm/lib/activity/validator.go:339,359 @ v1.32.0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GoUuid {
    /// Takes a 38-character form only inside braces.
    Validate,
    /// Takes any first and last character around a 38-character form.
    Parse,
}

/// A run ID as google/uuid v1.6.0 reads it: 36 characters with hyphens, the
/// same after a `urn:uuid:` prefix in any case, 32 hex digits, or a
/// 38-character form as `rule` takes it. The `uuid` crate refuses an
/// uppercase prefix, so it cannot decide this. Tokeira keeps the parsed
/// UUID, so a run ID sent in another form reads back in the standard one.
pub(crate) fn go_uuid(value: &str, rule: GoUuid) -> Option<Uuid> {
    const PAIRS: [usize; 16] = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
    fn pair(text: &[u8], at: usize) -> Option<u8> {
        let digit = |byte: u8| char::from(byte).to_digit(16);
        u8::try_from(digit(text[at])? << 4 | digit(text[at + 1])?).ok()
    }
    let bytes = value.as_bytes();
    let mut out = [0u8; 16];
    let text = match bytes.len() {
        32 => {
            for (index, byte) in out.iter_mut().enumerate() {
                *byte = pair(bytes, 2 * index)?;
            }
            return Some(Uuid::from_bytes(out));
        }
        36 => bytes,
        38 if rule == GoUuid::Parse || (bytes[0] == b'{' && bytes[37] == b'}') => &bytes[1..37],
        45 if bytes[..9].eq_ignore_ascii_case(b"urn:uuid:") => &bytes[9..],
        _ => return None,
    };
    if [8, 13, 18, 23].into_iter().any(|at| text[at] != b'-') {
        return None;
    }
    for (byte, at) in out.iter_mut().zip(PAIRS) {
        *byte = pair(text, at)?;
    }
    Some(Uuid::from_bytes(out))
}

/// A command's target run ID, by the rule v1.32.0's validator applies.
fn command_run_id(value: &str) -> Option<RunId> {
    go_uuid(value, GoUuid::Validate).map(RunId)
}

fn extract_conflict_policy(value: i32) -> tokeira_kernel::WorkflowIdConflictPolicy {
    match enums::WorkflowIdConflictPolicy::try_from(value).ok() {
        Some(enums::WorkflowIdConflictPolicy::UseExisting) => {
            tokeira_kernel::WorkflowIdConflictPolicy::UseExisting
        }
        Some(enums::WorkflowIdConflictPolicy::TerminateExisting) => {
            tokeira_kernel::WorkflowIdConflictPolicy::TerminateExisting
        }
        _ => tokeira_kernel::WorkflowIdConflictPolicy::Fail,
    }
}

fn extract_reuse_policy(value: i32) -> tokeira_kernel::WorkflowIdReusePolicy {
    match enums::WorkflowIdReusePolicy::try_from(value).ok() {
        Some(enums::WorkflowIdReusePolicy::AllowDuplicateFailedOnly) => {
            tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        }
        Some(enums::WorkflowIdReusePolicy::RejectDuplicate) => {
            tokeira_kernel::WorkflowIdReusePolicy::RejectDuplicate
        }
        Some(enums::WorkflowIdReusePolicy::TerminateIfRunning) => {
            tokeira_kernel::WorkflowIdReusePolicy::TerminateIfRunning
        }
        _ => tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
    }
}

/// Map the activity `ActivityIdReusePolicy`/`ActivityIdConflictPolicy` request
/// fields onto the CHASM business-id policy, mirroring `businessIDReusePolicyMap`
/// / `businessIDConflictPolicyMap` (`chasm/lib/activity/handler.go:21-29 @
/// v1.32.0`). An unspecified policy is normalized to the v1.32.0 defaults
/// (`AllowDuplicate`/`Fail`, `validator.go:233 @ v1.32.0`); any value outside the
/// mapped set is rejected with `InvalidArgument`, matching the handler's
/// "unsupported ID … policy" error. `TerminateExisting` is deliberately absent
/// from the activity conflict map and so is rejected here.
pub fn activity_id_policy_to_chasm(
    reuse: i32,
    conflict: i32,
) -> Result<tokeira_chasm::BusinessIdPolicy, ProtoConversionError> {
    use enums::{ActivityIdConflictPolicy as Conflict, ActivityIdReusePolicy as Reuse};
    use tokeira_chasm::{BusinessIdConflictPolicy, BusinessIdPolicy, BusinessIdReusePolicy};

    let reuse_policy = match Reuse::try_from(reuse).ok() {
        Some(Reuse::Unspecified) | Some(Reuse::AllowDuplicate) => {
            BusinessIdReusePolicy::AllowDuplicate
        }
        Some(Reuse::AllowDuplicateFailedOnly) => BusinessIdReusePolicy::AllowDuplicateFailedOnly,
        Some(Reuse::RejectDuplicate) => BusinessIdReusePolicy::RejectDuplicate,
        _ => {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "unsupported ID reuse policy: {reuse}"
            )));
        }
    };
    let conflict_policy = match Conflict::try_from(conflict).ok() {
        Some(Conflict::Unspecified) | Some(Conflict::Fail) => BusinessIdConflictPolicy::Fail,
        Some(Conflict::UseExisting) => BusinessIdConflictPolicy::UseExisting,
        _ => {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "unsupported ID conflict policy: {conflict}"
            )));
        }
    };
    Ok(BusinessIdPolicy {
        reuse: reuse_policy,
        conflict: conflict_policy,
    })
}

fn validate_workflow_id_policies(reuse: i32, conflict: i32) -> Result<(), ProtoConversionError> {
    // The frontend validates raw values before history migrates legacy reuse;
    // otherwise migration silently discards an explicitly supplied conflict policy
    // (chasm/lib/workflow/validator.go:24-25,111-124 @ v1.32.0).
    if reuse == enums::WorkflowIdReusePolicy::TerminateIfRunning as i32
        && conflict != enums::WorkflowIdConflictPolicy::Unspecified as i32
    {
        return Err(ProtoConversionError::InvalidArgument(
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy".to_string(),
        ));
    }
    if reuse == enums::WorkflowIdReusePolicy::RejectDuplicate as i32
        && conflict == enums::WorkflowIdConflictPolicy::TerminateExisting as i32
    {
        return Err(ProtoConversionError::InvalidArgument(
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING".to_string(),
        ));
    }
    Ok(())
}

fn migrate_reuse_policy(
    reuse: &mut tokeira_kernel::WorkflowIdReusePolicy,
    conflict: &mut tokeira_kernel::WorkflowIdConflictPolicy,
    raw_reuse_value: i32,
) {
    if matches!(
        enums::WorkflowIdReusePolicy::try_from(raw_reuse_value).ok(),
        Some(enums::WorkflowIdReusePolicy::TerminateIfRunning)
    ) {
        *reuse = tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate;
        *conflict = tokeira_kernel::WorkflowIdConflictPolicy::TerminateExisting;
    }
}

/// Validate the oneof before considering deprecated fields. A modern version
/// only needs to be present here. Membership is checked against the run's
/// queue (common/worker_versioning/worker_versioning.go:751-840 @ v1.32.0).
pub(crate) fn versioning_override_to_edge(
    override_: Option<workflow::VersioningOverride>,
) -> Result<Option<VersioningOverride>, ProtoConversionError> {
    versioning_override_from_wire(override_, true)
}

/// A child command's override is checked where v1.32.0 checks it, but the
/// kernel refuses its stored text with the command's other text, after the
/// pending limit (service/history/api/respondworkflowtaskcompleted/
/// workflow_task_completed_handler.go:1188-1246 @ v1.32.0).
fn child_versioning_override_to_edge(
    override_: Option<workflow::VersioningOverride>,
) -> Result<Option<VersioningOverride>, ProtoConversionError> {
    versioning_override_from_wire(override_, false)
}

// Every stored version is checked for NUL only after its shape, so a
// structural refusal always wins.
#[allow(deprecated)]
fn versioning_override_from_wire(
    override_: Option<workflow::VersioningOverride>,
    check_stored_text: bool,
) -> Result<Option<VersioningOverride>, ProtoConversionError> {
    let check_stored_version = |deployment: &str, build: &str| {
        if check_stored_text {
            check_version(deployment, build).map_err(ProtoConversionError::InvalidArgument)
        } else {
            Ok(())
        }
    };
    let check_stored_version_string = |version: &str| {
        if check_stored_text {
            check_text("DeploymentVersion", version).map_err(ProtoConversionError::InvalidArgument)
        } else {
            Ok(())
        }
    };
    let Some(override_) = override_ else {
        return Ok(None);
    };
    match override_.r#override {
        Some(Override::AutoUpgrade(true)) => return Ok(Some(VersioningOverride::AutoUpgrade)),
        Some(Override::Pinned(pinned)) => {
            let version = pinned
                .version
                .ok_or_else(|| invalid_argument("must provide version if override is pinned."))?;
            if pinned.behavior == PinnedOverrideBehavior::Unspecified as i32 {
                return Err(invalid_argument(
                    "must specify pinned override behavior if override is pinned.",
                ));
            }
            // Only a structurally valid pin can supply a stored version. An
            // unrecognised nonzero behavior is stored too, so it is checked
            // the same way (common/worker_versioning/worker_versioning.go:751-803 @ v1.32.0).
            check_stored_version(&version.deployment_name, &version.build_id)?;
            if pinned.behavior != PinnedOverrideBehavior::Pinned as i32 {
                return Ok(Some(VersioningOverride::PinnedUnrecognised {
                    version: WorkerDeploymentVersionRef {
                        deployment_name: version.deployment_name,
                        build_id: version.build_id,
                    },
                    behavior: pinned.behavior,
                }));
            }
            return Ok(Some(VersioningOverride::Pinned {
                deployment_series: version.deployment_name,
                build_id: version.build_id,
            }));
        }
        Some(Override::AutoUpgrade(false)) => {
            return Err(invalid_argument("auto-upgrade override must be true"));
        }
        Some(Override::OneTime(one_time)) => {
            let target = one_time.target_deployment_version.ok_or_else(|| {
                invalid_argument("must provide target deployment version if override is one-time.")
            })?;
            // The target is the only text a one-time move stores. The
            // deprecated fields beside it are never read, so they are not
            // checked (common/worker_versioning/worker_versioning.go:772-777,827-828 @ v1.32.0).
            check_stored_version(&target.deployment_name, &target.build_id)?;
            return Ok(Some(VersioningOverride::OneTime {
                target: WorkerDeploymentVersionRef {
                    deployment_name: target.deployment_name,
                    build_id: target.build_id,
                },
            }));
        }
        None => {}
    }
    match override_.behavior {
        behavior if behavior == enums::VersioningBehavior::Pinned as i32 => {
            if let Some(deployment) = override_.deployment {
                // `ValidateDeployment`, worker_versioning.go:570-586.
                if deployment.series_name.is_empty() {
                    return Err(invalid_argument("deployment name cannot be empty"));
                }
                if deployment.series_name.contains(['.', ':']) {
                    return Err(invalid_argument(
                        "deployment name cannot contain '.' or ':'",
                    ));
                }
                if deployment.build_id.is_empty() {
                    return Err(invalid_argument("deployment build ID cannot be empty"));
                }
                // The deployment decides what is validated, but a pinned version beside it
                // is what gets stored (`ConvertOverrideToV32`, worker_versioning.go:1170-1176
                // @ v1.32.0). One that names no version is passed over, because v1.32.0
                // would store a pin without a version for it.
                let (deployment_series, build_id) =
                    match deprecated_version_string(&override_.pinned_version) {
                        Some(version) => {
                            check_stored_version_string(&override_.pinned_version)?;
                            version
                        }
                        None => {
                            check_stored_version(&deployment.series_name, &deployment.build_id)?;
                            (deployment.series_name, deployment.build_id)
                        }
                    };
                Ok(Some(VersioningOverride::PinnedDeployment {
                    deployment_series,
                    build_id,
                }))
            } else if !override_.pinned_version.is_empty() {
                let (deployment_series, build_id) =
                    deprecated_version_string(&override_.pinned_version).ok_or_else(|| {
                        // `ValidateDeploymentVersionStringV31`,
                        // worker_versioning.go:643-652.
                        ProtoConversionError::InvalidArgument(format!(
                            "invalid version string {}, expected format is \
                             \"<deployment_name>.<build_id>\"",
                            go_quote(&override_.pinned_version)
                        ))
                    })?;
                check_stored_version_string(&override_.pinned_version)?;
                Ok(Some(VersioningOverride::Pinned {
                    deployment_series,
                    build_id,
                }))
            } else {
                Err(invalid_argument(
                    "must provide deployment (deprecated) or pinned version if behavior is 'PINNED'",
                ))
            }
        }
        behavior if behavior == enums::VersioningBehavior::AutoUpgrade as i32 => {
            if override_.deployment.is_some() {
                return Err(invalid_argument(
                    "only provide deployment if behavior is 'PINNED'",
                ));
            }
            if !override_.pinned_version.is_empty() {
                return Err(invalid_argument(
                    "only provide pinned version if behavior is 'PINNED'",
                ));
            }
            Ok(Some(VersioningOverride::AutoUpgrade))
        }
        behavior if behavior == enums::VersioningBehavior::Unspecified as i32 => {
            Err(invalid_argument("override behavior is required"))
        }
        behavior => Err(ProtoConversionError::InvalidArgument(format!(
            "override behavior {behavior} not recognized"
        ))),
    }
}

/// Split a deprecated `<deployment_name>.<build_id>` version string at its
/// first `.`, or at its first `:` when a `.` is present and the `:` comes
/// first; both parts must be non-empty
/// (`WorkerDeploymentVersionFromStringV31`,
/// common/worker_versioning/worker_versioning.go:1231-1256 @ v1.32.0). A
/// string with a `:` and no `.` has no build ID by that reading.
///
/// `__unversioned__` names no version. v1.32.0 passes it on to the task queue
/// check as a nil version, which that check cannot read; Tokeira refuses it
/// here as a string that names no version.
fn deprecated_version_string(version: &str) -> Option<(String, String)> {
    if version == "__unversioned__" {
        return None;
    }
    let (mut name, mut build_id) = version.split_once('.').unwrap_or((version, ""));
    if let (true, Some((name32, build_id32))) = (version.contains('.'), version.split_once(':'))
        && name32.len() < name.len()
    {
        (name, build_id) = (name32, build_id32);
    }
    (!name.is_empty() && !build_id.is_empty()).then(|| (name.to_owned(), build_id.to_owned()))
}

/// A field of `WorkflowExecutionOptions`, or of a message beneath it, as a
/// field mask path sees it: its proto name, and the fields of its message
/// when it is a singular message field.
struct MaskField {
    name: &'static str,
    fields: &'static [MaskField],
}

const fn scalar(name: &'static str) -> MaskField {
    MaskField { name, fields: &[] }
}

const DURATION_FIELDS: &[MaskField] = &[scalar("seconds"), scalar("nanos")];

/// `temporal.api.workflow.v1.WorkflowExecutionOptions` at go.temporal.io/api
/// v1.63.5, the version v1.32.0 builds with and the frontend's mask check
/// reads (`service/frontend/workflow_handler.go:7089 @ v1.32.0`). v1.31.0
/// read v1.62.8's message, which had no one-time override and other
/// time-skipping fields, so the paths it accepted differ. No field beneath it
/// is a list or a map. A test compares this table with the message's
/// descriptor.
const WORKFLOW_EXECUTION_OPTIONS_FIELDS: &[MaskField] = &[
    MaskField {
        name: "versioning_override",
        fields: &[
            scalar("behavior"),
            MaskField {
                name: "deployment",
                fields: &[scalar("series_name"), scalar("build_id")],
            },
            scalar("pinned_version"),
            MaskField {
                name: "pinned",
                fields: &[
                    scalar("behavior"),
                    MaskField {
                        name: "version",
                        fields: &[scalar("build_id"), scalar("deployment_name")],
                    },
                ],
            },
            scalar("auto_upgrade"),
            MaskField {
                name: "one_time",
                fields: &[MaskField {
                    name: "target_deployment_version",
                    fields: &[scalar("build_id"), scalar("deployment_name")],
                }],
            },
        ],
    },
    MaskField {
        name: "priority",
        fields: &[
            scalar("priority_key"),
            scalar("fairness_key"),
            scalar("fairness_weight"),
        ],
    },
    MaskField {
        name: "time_skipping_config",
        fields: &[
            scalar("enabled"),
            MaskField {
                name: "fast_forward_config",
                fields: &[
                    scalar("id"),
                    MaskField {
                        name: "duration",
                        fields: DURATION_FIELDS,
                    },
                ],
            },
            scalar("disable_propagation"),
            scalar("max_session_skip_count"),
        ],
    },
];

/// Whether `path` names a field of `WorkflowExecutionOptions` as protobuf-go's
/// `fieldmaskpb` reads it: every dot-separated segment is the proto name of a
/// field of the message the segment before it named. An empty segment, a
/// lowerCamel name and a segment after a scalar field are all invalid
/// (`numValidPaths`, `rangeFields`,
/// google.golang.org/protobuf v1.36.11 types/known/fieldmaskpb).
fn is_workflow_execution_options_path(path: &str) -> bool {
    let mut fields = WORKFLOW_EXECUTION_OPTIONS_FIELDS;
    path.split('.').all(
        |segment| match fields.iter().find(|field| field.name == segment) {
            Some(field) => {
                fields = field.fields;
                true
            }
            None => false,
        },
    )
}

/// protobuf-go's error for the first path of `paths` that is not a path of
/// `WorkflowExecutionOptions`
/// (`FieldMask.Append`, google.golang.org/protobuf v1.36.11
/// types/known/fieldmaskpb). protobuf-go puts U+0020 or U+00A0 after
/// `proto:`, chosen by a hash of the server's binary so that no caller
/// compares the text (`internal/errors`, `internal/detrand`); Tokeira always
/// writes U+0020, one of the two a v1.32.0 build can write.
fn workflow_execution_options_mask_fault(paths: &[String]) -> Option<String> {
    let path = paths
        .iter()
        .find(|path| !is_workflow_execution_options_path(path))?;
    Some(format!(
        "proto: invalid path {} for message \"temporal.api.workflow.v1.WorkflowExecutionOptions\"",
        go_quote(path)
    ))
}

/// A workflow execution options change, with each of its faults kept apart:
/// the call, a batch operation and a reset's post-reset operation report them
/// in different places.
pub(crate) struct WorkflowExecutionOptionsChange {
    /// A direct update reports mask errors at the frontend. Post-reset
    /// operations encounter them during the merge
    /// (service/frontend/workflow_handler.go:7089-7092 and
    /// service/history/api/updateworkflowoptions/api.go:149-156,202-205 @ v1.32.0).
    pub(crate) mask_fault: Option<String>,
    /// Priority validation is independent of the mask
    /// (service/frontend/workflow_handler.go:7093-7095 @ v1.32.0).
    pub(crate) priority_fault: Option<ProtoConversionError>,
    /// Preserve every nonzero behavior until the run can supply the version
    /// (service/history/api/updateworkflowoptions/api.go:67-85 @ v1.32.0).
    pub(crate) implied_pinned: Option<i32>,
    /// The fault of the requested versioning override, checked whatever the
    /// mask names (service/history/api/updateworkflowoptions/api.go:84-89 @ v1.32.0).
    pub(crate) override_fault: Option<String>,
    /// The requested override, when it is sound and complete.
    pub(crate) checked_override: Option<VersioningOverride>,
    /// Only a running workflow reaches the merge, so a partial update must
    /// not hide a missing or closed execution
    /// (service/history/api/updateworkflowoptions/api.go:55-61,153-156,212-287 @ v1.32.0).
    pub(crate) merge_fault: Option<String>,
    pub(crate) versioning_override: VersioningOverrideChange,
    pub(crate) priority: PriorityChange,
}

/// Whether an update mask takes the versioning override of the request. The two older
/// fields take the whole override together, and a mask with only one of them is refused
/// (service/history/api/updateworkflowoptions/api.go:207-235 @ v1.32.0).
fn selects_versioning_override(paths: &[String]) -> bool {
    paths.iter().any(|path| {
        matches!(
            path.as_str(),
            "versioning_override"
                | "versioning_override.behavior"
                | "versioning_override.deployment"
        )
    })
}

/// Keep the requested value independent of the masked change so a path
/// that changes nothing cannot suppress a refusal
/// (service/history/api/updateworkflowoptions/api.go:66-89,202-235 @ v1.32.0).
pub(crate) fn workflow_execution_options_change(
    options: Option<workflow::WorkflowExecutionOptions>,
    mask: Option<prost_types::FieldMask>,
) -> WorkflowExecutionOptionsChange {
    let options = options.unwrap_or_default();
    let paths = mask.map(|mask| mask.paths).unwrap_or_default();
    let mask_fault = workflow_execution_options_mask_fault(&paths);
    let named = |path: &str| paths.iter().any(|named| named == path);

    // The change has the priority even if it is unsound: only a reset uses it then, and
    // v1.32.0 doesn't check a reset's (service/history/ndc/workflow_resetter.go:1393-1406
    // @ v1.32.0).
    let priority_fault = priority_to_edge(options.priority.as_ref()).err();
    let priority_value = options.priority.map(|priority| EdgePriority {
        priority_key: priority.priority_key,
        fairness_key: priority.fairness_key,
        fairness_weight: priority.fairness_weight,
    });
    // See `VersioningOverrideChange::SetAndRecord`.
    let in_older_fields = options.versioning_override.as_ref().is_some_and(|value| {
        value.behavior != 0 || value.deployment.is_some() || !value.pinned_version.is_empty()
    });

    let implied_pinned = match options
        .versioning_override
        .as_ref()
        .and_then(|value| value.r#override.as_ref())
    {
        Some(workflow::versioning_override::Override::Pinned(pin))
            if pin.behavior != 0 && pin.version.is_none() =>
        {
            Some(pin.behavior)
        }
        _ => None,
    };
    let (checked_override, override_fault) = if implied_pinned.is_some() {
        (None, None)
    } else {
        match versioning_override_to_edge(options.versioning_override) {
            Ok(override_) => (override_, None),
            Err(error) => (None, Some(error.to_string())),
        }
    };

    // The whole field, or both deprecated sub-fields together.
    let (behavior_named, deployment_named) = (
        named("versioning_override.behavior"),
        named("versioning_override.deployment"),
    );
    // The versioning_override partial-path check belongs between the
    // deprecated pair and time skipping, regardless of mask order
    // (service/history/api/updateworkflowoptions/api.go:212-235,282-287 @ v1.32.0).
    let merge_fault = if behavior_named != deployment_named {
        Some(
            "error applying update_options: versioning_override fields must be updated together"
                .to_owned(),
        )
    } else if paths.iter().any(|path| {
        path.starts_with("versioning_override.")
            && !matches!(
                path.as_str(),
                "versioning_override.behavior" | "versioning_override.deployment"
            )
    }) {
        Some(
            "error applying update_options: versioning_override doesn't support partial updates"
                .to_owned(),
        )
    } else if paths
        .iter()
        .any(|path| path.starts_with("time_skipping_config."))
    {
        Some(
            "error applying update_options: time_skipping_config doesn't support partial update"
                .to_owned(),
        )
    } else {
        None
    };
    let versioning_named = selects_versioning_override(&paths);
    let sound = mask_fault.is_none() && override_fault.is_none() && merge_fault.is_none();
    let versioning_override = if !versioning_named || !sound {
        VersioningOverrideChange::Unchanged
    } else if implied_pinned.is_some() {
        if in_older_fields {
            VersioningOverrideChange::SetImpliedPinnedAndRecord
        } else {
            VersioningOverrideChange::SetImpliedPinned
        }
    } else {
        match checked_override.clone() {
            Some(override_) if in_older_fields => VersioningOverrideChange::SetAndRecord(override_),
            Some(override_) => VersioningOverrideChange::Set(override_),
            None => VersioningOverrideChange::Clear,
        }
    };

    let (priority_key_named, fairness_key_named, fairness_weight_named) = (
        named("priority.priority_key"),
        named("priority.fairness_key"),
        named("priority.fairness_weight"),
    );
    let priority = if mask_fault.is_some() {
        PriorityChange::Unchanged
    } else if named("priority") {
        PriorityChange::Replace(priority_value)
    } else if priority_key_named || fairness_key_named || fairness_weight_named {
        let value = priority_value.unwrap_or(EdgePriority {
            priority_key: 0,
            fairness_key: String::new(),
            fairness_weight: 0.0,
        });
        PriorityChange::Patch {
            priority_key: priority_key_named.then_some(value.priority_key),
            fairness_key: fairness_key_named.then_some(value.fairness_key),
            fairness_weight: fairness_weight_named.then_some(value.fairness_weight),
        }
    } else {
        PriorityChange::Unchanged
    };

    WorkflowExecutionOptionsChange {
        mask_fault,
        priority_fault,
        implied_pinned,
        override_fault,
        checked_override,
        merge_fault,
        versioning_override,
        priority,
    }
}

/// The frontend checks the priority and time-skipping config whatever
/// the mask names (service/frontend/workflow_handler.go:7079-7098 @ v1.32.0).
/// Override and merge faults travel with the request because history checks
/// them only after finding a running workflow
/// (service/history/api/updateworkflowoptions/api.go:55-97,148-156 @ v1.32.0).
pub fn update_workflow_execution_options_request_to_edge(
    req: workflowservice::UpdateWorkflowExecutionOptionsRequest,
) -> Result<EdgeUpdateWorkflowExecutionOptionsRequest, ProtoConversionError> {
    // An absent execution reads as an empty ID, whitespace is an ID like any
    // other, and the run ID's form is left to history.
    let execution = req.workflow_execution.unwrap_or_default();
    if execution.workflow_id.is_empty() {
        return Err(invalid_argument("WorkflowId is not set on request."));
    }
    if req.update_mask.is_none() {
        return Err(invalid_argument("UpdateMask is required"));
    }
    let mut options = req
        .workflow_execution_options
        .ok_or_else(|| invalid_argument("WorkflowExecutionOptions is required"))?;
    let time_skipping = options.time_skipping_config.take();
    let change = workflow_execution_options_change(Some(options), req.update_mask);
    if let Some(fault) = change.mask_fault {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "error parsing UpdateMask: {fault}"
        )));
    }
    if let Some(fault) = change.priority_fault {
        return Err(fault);
    }
    // Presence matters even when the mask selects only other fields
    // (service/frontend/workflow_handler.go:7089-7098 @ v1.32.0).
    refuse_time_skipping(time_skipping.as_ref())?;
    check_text("WorkflowId", &execution.workflow_id)
        .map_err(ProtoConversionError::InvalidArgument)?;
    check_text("RunId", &execution.run_id).map_err(ProtoConversionError::InvalidArgument)?;
    Ok(EdgeUpdateWorkflowExecutionOptionsRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id,
        run_id: (!execution.run_id.is_empty()).then_some(execution.run_id),
        versioning_override: change.versioning_override,
        priority: change.priority,
        identity: req.identity,
        override_fault: change.override_fault,
        checked_override: change.checked_override,
        implied_pinned: change.implied_pinned,
        merge_fault: change.merge_fault,
    })
}

/// The override that an options update asks for, if its mask selects it. The call answers
/// with it.
pub(crate) fn requested_versioning_override(
    req: &workflowservice::UpdateWorkflowExecutionOptionsRequest,
) -> Option<workflow::VersioningOverride> {
    let mask = req.update_mask.as_ref()?;
    let options = req.workflow_execution_options.as_ref()?;
    selects_versioning_override(&mask.paths)
        .then(|| options.versioning_override.clone())
        .flatten()
}

/// Project the post-update execution options back onto the wire response.
///
/// v1.32.0 answers with the merged options, so an override that the update asked for comes
/// back as it was `requested`, with the older fields if it had them. A pin that named no
/// version has the one it was given (service/history/api/updateworkflowoptions/api.go:64-94,
/// 207-235 @ v1.32.0). The history event and Describe have the stored form instead.
pub fn update_workflow_execution_options_response_to_proto(
    resp: EdgeUpdateWorkflowExecutionOptionsResponse,
    requested: Option<workflow::VersioningOverride>,
) -> workflowservice::UpdateWorkflowExecutionOptionsResponse {
    use workflow::versioning_override::Override::Pinned;
    let stored = resp
        .versioning_override
        .map(|override_| versioning_override_from_edge(&versioning_override_to_kernel(&override_)));
    let versioning_override = match requested {
        Some(mut requested) => {
            if let Some(Pinned(pin)) = &mut requested.r#override
                && pin.version.is_none()
                && let Some(Pinned(kept)) = stored.and_then(|stored| stored.r#override)
            {
                pin.version = kept.version;
            }
            Some(requested)
        }
        None => stored,
    };
    workflowservice::UpdateWorkflowExecutionOptionsResponse {
        update_time: None,
        workflow_execution_options: Some(workflow::WorkflowExecutionOptions {
            versioning_override,
            priority: resp.priority.map(|priority| proto_common::Priority {
                priority_key: priority.priority_key,
                fairness_key: priority.fairness_key,
                fairness_weight: priority.fairness_weight,
            }),
            ..Default::default()
        }),
    }
}

/// Keep even unrecognized numbers. Only GrpcMessageTooLarge selects the
/// termination path (service/history/api/respondworkflowtaskfailed/api.go:88-113 @ v1.32.0).
pub fn wft_failed_cause_from_proto(value: i32) -> WorkflowTaskFailedCause {
    match ProtoTaskCause::try_from(value) {
        Ok(ProtoTaskCause::UnhandledCommand) => WorkflowTaskFailedCause::UnhandledCommand,
        Ok(ProtoTaskCause::BadScheduleActivityAttributes) => {
            WorkflowTaskFailedCause::BadScheduleActivityAttributes
        }
        Ok(ProtoTaskCause::BadRequestCancelActivityAttributes) => {
            WorkflowTaskFailedCause::BadRequestCancelActivityAttributes
        }
        Ok(ProtoTaskCause::BadStartTimerAttributes) => {
            WorkflowTaskFailedCause::BadStartTimerAttributes
        }
        Ok(ProtoTaskCause::BadCancelTimerAttributes) => {
            WorkflowTaskFailedCause::BadCancelTimerAttributes
        }
        Ok(ProtoTaskCause::BadRecordMarkerAttributes) => {
            WorkflowTaskFailedCause::BadRecordMarkerAttributes
        }
        Ok(ProtoTaskCause::BadSignalWorkflowExecutionAttributes) => {
            WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes
        }
        Ok(ProtoTaskCause::BadRequestCancelExternalWorkflowExecutionAttributes) => {
            WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes
        }
        Ok(ProtoTaskCause::ResetWorkflow) => WorkflowTaskFailedCause::ResetWorkflow,
        Ok(ProtoTaskCause::NonDeterministicError) => WorkflowTaskFailedCause::NonDeterminismError,
        Ok(ProtoTaskCause::ForceCloseCommand) => WorkflowTaskFailedCause::ForceCloseCommand,
        Ok(ProtoTaskCause::GrpcMessageTooLarge) => WorkflowTaskFailedCause::GrpcMessageTooLarge,
        // `WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE
        // = 30` (failed_cause.proto; spec speculative-wft K5).
        Ok(ProtoTaskCause::BadUpdateWorkflowExecutionMessage) => {
            WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage
        }
        Ok(ProtoTaskCause::PendingChildWorkflowsLimitExceeded) => {
            WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded
        }
        Ok(ProtoTaskCause::PendingActivitiesLimitExceeded) => {
            WorkflowTaskFailedCause::PendingActivitiesLimitExceeded
        }
        Ok(ProtoTaskCause::PendingSignalsLimitExceeded) => {
            WorkflowTaskFailedCause::PendingSignalsLimitExceeded
        }
        Ok(ProtoTaskCause::PendingRequestCancelLimitExceeded) => {
            WorkflowTaskFailedCause::PendingRequestCancelLimitExceeded
        }
        Ok(ProtoTaskCause::BadFailWorkflowExecutionAttributes) => {
            WorkflowTaskFailedCause::BadFailWorkflowExecutionAttributes
        }
        Ok(ProtoTaskCause::BadModifyWorkflowPropertiesAttributes) => {
            WorkflowTaskFailedCause::BadModifyWorkflowPropertiesAttributes
        }
        Ok(ProtoTaskCause::BadScheduleNexusOperationAttributes) => {
            WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes
        }
        Ok(ProtoTaskCause::PendingNexusOperationsLimitExceeded) => {
            WorkflowTaskFailedCause::PendingNexusOperationsLimitExceeded
        }
        Ok(ProtoTaskCause::WorkflowWorkerUnhandledFailure) => {
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
        }
        Ok(ProtoTaskCause::BadContinueAsNewAttributes) => {
            WorkflowTaskFailedCause::BadContinueAsNewAttributes
        }
        Ok(ProtoTaskCause::BadStartChildExecutionAttributes) => {
            WorkflowTaskFailedCause::BadStartChildExecutionAttributes
        }
        Ok(ProtoTaskCause::BadSearchAttributes) => WorkflowTaskFailedCause::BadSearchAttributes,
        _ => WorkflowTaskFailedCause::Reported(value),
    }
}

/// Reject a user-issued Start / SignalWithStart targeting a task queue reserved
/// for a per-namespace system worker: a name beginning `temporal-sys-per-ns-`,
/// or `temporal-sys-worker-controller-per-ns-tq`
/// ([`tokeira_kernel::is_internal_per_ns_task_queue`]). Mirrors
/// `CheckInternalPerNsTaskQueueAllowed`
/// (common/primitives/task_queues.go:57-72 @ v1.32.0): with no internal parent
/// component, scheduling onto such a queue is illegal and surfaces as
/// InvalidArgument with the verbatim message the SDK conformance suite asserts on.
fn reject_internal_per_ns_task_queue(task_queue: &str) -> Result<(), ProtoConversionError> {
    if tokeira_kernel::is_internal_per_ns_task_queue(task_queue) {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "cannot use internal per-namespace task queue:{task_queue}"
        )));
    }
    Ok(())
}

/// The search attribute registry is available only at admission. Carry the
/// first fault after that check so a bad attribute still takes precedence
/// over priority, callbacks, links and time skipping
/// (service/frontend/workflow_handler.go:667-701 @ v1.32.0).
pub fn start_request_to_edge(
    req: workflowservice::StartWorkflowExecutionRequest,
) -> Result<StartWorkflowExecutionRequest, ProtoConversionError> {
    stage_start_request(req, false)?.into_request()
}

/// A start that has passed the checks v1.32.0 makes before the search
/// attributes, with the first fault of each stage that follows them.
struct StagedStart {
    /// The translated request. The fields a faulty stage would have produced
    /// are left empty.
    request: StartWorkflowExecutionRequest,
    /// The composition's restrictions come after the time-skipping gate
    /// (service/frontend/workflow_handler.go:688-701,862-875 @ v1.32.0).
    frontend: Option<ProtoConversionError>,
    /// History's checks of a start it is about to make: the input and memo
    /// limits, then the versioning override
    /// (service/history/api/create_workflow_util.go:265-319;
    /// service/history/api/startworkflow/api.go:133-142 @ v1.32.0).
    history: Option<ProtoConversionError>,
}

impl StagedStart {
    /// The request of a start on its own. The first fault among v1.32.0's
    /// checks, in its order, waits behind the search attributes when the
    /// request sent any and is returned at once otherwise: history makes its
    /// checks of a start on every path of the call
    /// (service/history/api/startworkflow/api.go:119-142, 182-189 @ v1.32.0).
    fn into_request(self) -> Result<StartWorkflowExecutionRequest, ProtoConversionError> {
        let mut request = self.request;
        let Some(error) = self.frontend.or(self.history) else {
            return Ok(request);
        };
        match request
            .search_attribute_admission
            .as_mut()
            .filter(|admission| !admission.sent.indexed_fields.is_empty())
        {
            Some(admission) => {
                admission.later_refusal = Some(error);
                Ok(request)
            }
            None => Err(error),
        }
    }
}

/// Make a start's checks in v1.32.0's order. A fault before the search
/// attributes is returned; the later stages are each checked and their first
/// faults kept apart, because ExecuteMultiOperation treats them differently.
fn stage_start_request(
    mut req: workflowservice::StartWorkflowExecutionRequest,
    multi_operation: bool,
) -> Result<StagedStart, ProtoConversionError> {
    validate_workflow_id(&req.workflow_id)?;
    let retry_policy = workflow_retry_policy(req.retry_policy.as_ref())?;
    validate_start_delay(&req.cron_schedule, req.workflow_start_delay.as_ref())?;
    let cron_schedule = non_empty(std::mem::take(&mut req.cron_schedule));
    validate_client_cron_schedule(cron_schedule.as_deref())?;
    validate_workflow_type(req.workflow_type.as_ref())?;
    let task_queue = validate_user_task_queue(req.task_queue.as_ref())?;
    validate_start_timeouts(
        req.workflow_execution_timeout.as_ref(),
        req.workflow_run_timeout.as_ref(),
        req.workflow_task_timeout.as_ref(),
    )?;
    validate_request_id_length(&req.request_id)?;
    validate_workflow_id_policies(
        req.workflow_id_reuse_policy,
        req.workflow_id_conflict_policy,
    )?;
    let mut conflict_policy = extract_conflict_policy(req.workflow_id_conflict_policy);
    let mut reuse_policy = extract_reuse_policy(req.workflow_id_reuse_policy);
    migrate_reuse_policy(
        &mut reuse_policy,
        &mut conflict_policy,
        req.workflow_id_reuse_policy,
    );
    let on_conflict_options = on_conflict_options_to_edge(req.on_conflict_options.as_ref())?;
    let workflow_start_delay = valid_non_negative_duration(
        req.workflow_start_delay.as_ref(),
        "StartWorkflowExecutionRequest.workflow_start_delay",
    )?;

    // v1.32.0 checks the search attributes here. What follows them is checked
    // now, stage by stage.
    let frontend = (|| {
        let priority = priority_to_edge(req.priority.as_ref())?;
        // Keep the admitted cap on the request so attachment uses the same value
        // even if the override changes before the run is loaded (service/frontend/fx.go:906-912
        // and service/history/workflow/mutable_state_impl.go:3470-3471 @ v1.32.0).
        let completion_callback_limit = validate_completion_callbacks(
            &req.completion_callbacks,
            max_callbacks_per_execution(),
        )?;
        validate_links(&collect_admission_links(
            &req.links,
            &req.completion_callbacks,
        ))?;
        // prepareStartWorkflowRequest ends here, before the composition's
        // own restrictions (service/frontend/workflow_handler.go:688-701,862-875 @ v1.32.0).
        refuse_time_skipping(req.time_skipping_config.as_ref())?;
        if multi_operation {
            // The composition's own prohibitions close the frontend's checks
            // of its start (workflow_handler.go:864-873 @ v1.32.0).
            if cron_schedule.is_some() {
                return Err(invalid_argument(MULTI_OP_START_CRON));
            }
            if req.request_eager_execution {
                return Err(invalid_argument(MULTI_OP_START_EAGER));
            }
            if workflow_start_delay.is_some_and(|delay| delay.is_positive()) {
                return Err(invalid_argument(MULTI_OP_START_DELAY));
            }
        }
        Ok((
            priority,
            completion_callback_limit,
            callbacks_to_edge(&req.completion_callbacks)?,
            links_to_edge(&req.links)?,
        ))
    })();
    let history = (|| {
        // `payload-admission-limits` criteria 2.2, 2.3.
        payload_limits::check_start_input_and_memo(
            req.input.as_ref(),
            req.memo.as_ref(),
            "StartWorkflowExecution",
        )?;
        versioning_override_to_edge(req.versioning_override.take())
    })();
    let (frontend_fields, frontend) = split_stage(frontend);
    let (versioning_override, history) = split_stage(history);
    let (priority, completion_callback_limit, completion_callbacks, links) = frontend_fields;

    let (workflow_execution_timeout, workflow_run_timeout) = start_timeouts(
        req.workflow_execution_timeout.as_ref(),
        req.workflow_run_timeout.as_ref(),
    );
    let request = StartWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        workflow_type: req.workflow_type.map(|wt| wt.name).unwrap_or_default(),
        task_queue: task_queue.name.clone(),
        input: req
            .input
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        // Both ordinary and multi-operation starts move these messages to
        // event 1. Neither is part of the input or memo size check
        // (common/util.go:567-583, service/frontend/workflow_handler.go:857-884
        // and service/history/api/create_workflow_util.go:310-318 @ v1.32.0).
        continued_failure: req.continued_failure.as_ref().map(failure_to_payload),
        last_completion_result: req.last_completion_result.as_ref().map(payloads_to_domain),
        request_id: non_empty(req.request_id),
        memo: req.memo.as_ref().map(memo_to_domain).unwrap_or_default(),
        search_attributes: Default::default(),
        search_attribute_admission: req.search_attributes.take().map(|sent| {
            SearchAttributeAdmission {
                sent,
                later_refusal: None,
            }
        }),
        identity: non_empty(req.identity),
        request_eager_execution: req.request_eager_execution,
        workflow_start_delay,
        completion_callbacks,
        completion_callback_limit,
        user_metadata: user_metadata_to_edge(req.user_metadata.as_ref()),
        links,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout: workflow_task_timeout_to_time(req.workflow_task_timeout.as_ref()),
        retry_policy,
        conflict_policy,
        reuse_policy,
        header: req.header.as_ref().map(headers_to_domain),
        versioning_override,
        on_conflict_options,
        priority,
        cron_schedule,
        own_refusal: None,
        run_key: None,
        run_id: None,
        now: None,
    };
    Ok(StagedStart {
        request,
        frontend,
        history,
    })
}

/// A stage's fields and its fault: the fields are empty beside a fault.
fn split_stage<T: Default>(
    stage: Result<T, ProtoConversionError>,
) -> (T, Option<ProtoConversionError>) {
    match stage {
        Ok(fields) => (fields, None),
        Err(error) => (T::default(), Some(error)),
    }
}

pub fn signal_request_to_edge(
    req: workflowservice::SignalWorkflowExecutionRequest,
) -> Result<SignalWorkflowExecutionRequest, ProtoConversionError> {
    // The execution, the signal name, the request ID's length, then the links
    // (service/frontend/workflow_handler.go:2279-2295 @ v1.32.0).
    let (execution, run_id) = validate_execution(req.workflow_execution.as_ref())?;
    validate_signal_name(&req.signal_name)?;
    validate_request_id_length(&req.request_id)?;
    validate_links(&req.links)?;
    // `payload-admission-limits` criterion 2.1.
    payload_limits::check_blob(
        payload_limits::encoded_size(req.input.as_ref()),
        "SignalWorkflowExecution",
    )?;
    Ok(SignalWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
        signal_name: req.signal_name,
        input: req
            .input
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        header: req.header.as_ref().map(headers_to_domain),
        links: links_to_edge(&req.links)?,
        request_id: non_empty(req.request_id),
        identity: non_empty(req.identity),
        now: None,
    })
}

/// Matching parses a partition before checking the task type, and both
/// checks precede the stats restriction (common/tqid/task_queue_id.go:186-194,481-503
/// and service/matching/matching_engine.go:1593-1610 @ v1.32.0). Only recognize
/// non-root names here. Other queue names keep their existing admission rules.
pub(crate) fn validate_queue_partition(
    queue: &taskqueue_proto::TaskQueue,
    task_type: i32,
    report_stats: bool,
) -> Result<(), String> {
    let partition = queue
        .name
        .strip_prefix("/_sys/")
        .and_then(|name| name.rsplit_once('/'))
        .filter(|(base, id)| {
            !base.is_empty()
                && !base.starts_with("/_sys/")
                && id.parse::<i64>().is_ok_and(|n| n > 0)
        });
    if queue.kind == enums::TaskQueueKind::WorkerCommands as i32 {
        if let Some((base, _)) = partition {
            return Err(format!(
                "worker-commands partitions cannot have non-zero partition ID. base name: {base}"
            ));
        }
        if task_type != enums::TaskQueueType::Nexus as i32 {
            // Go prints the short name or the unknown enum number
            // (enums/v1/task_queue.pb.go:146-156 in go.temporal.io/api v1.63.5).
            let name = match enums::TaskQueueType::try_from(task_type) {
                Ok(enums::TaskQueueType::Workflow) => "Workflow".to_owned(),
                Ok(enums::TaskQueueType::Activity) => "Activity".to_owned(),
                _ => task_type.to_string(),
            };
            return Err(format!(
                "worker-commands partitions must have nexus task type, got: {name}. base name: {}",
                queue.name
            ));
        }
    }
    if report_stats && partition.is_some() {
        return Err("DescribeTaskQueue stats are only supported for the root partition".to_owned());
    }
    check_text("TaskQueue", &queue.name)?;
    check_text("TaskQueue", &queue.normal_name)?;
    Ok(())
}

// v1.62-sync: reads deprecated `PollWorkflowTaskQueueRequest.worker_version_capabilities`
// for wire-compat with v0.4-era SDK workers. v1.62 replaces it with
// `deployment_options`; migration is tracked under `runtime-worker-versioning`.
#[allow(deprecated)]
pub fn poll_request_to_edge(
    req: workflowservice::PollWorkflowTaskQueueRequest,
) -> Result<PollWorkflowTaskQueueRequest, ProtoConversionError> {
    let task_queue_present = req.task_queue.is_some();
    let task_queue = req.task_queue.clone().unwrap_or_default();
    validate_queue_partition(&task_queue, enums::TaskQueueType::Workflow as i32, false)
        .map_err(ProtoConversionError::InvalidArgument)?;

    let scoped_versioned = req.deployment_options.as_ref().is_some_and(|options| {
        enums::WorkerVersioningMode::try_from(options.worker_versioning_mode).ok()
            == Some(enums::WorkerVersioningMode::Versioned)
    });
    let (deployment, build_id) = req
        .deployment_options
        .as_ref()
        .and_then(|options| {
            // Only a versioned worker auto-registers and routes by deployment; an
            // unversioned `deployment_options` carries no `(deployment, build_id)`
            // identity (`worker_versioning.go` versioning-mode gate @ v1.32.0).
            let mode =
                enums::WorkerVersioningMode::try_from(options.worker_versioning_mode).ok()?;
            if mode != enums::WorkerVersioningMode::Versioned {
                return None;
            }
            let deployment = non_empty(options.deployment_name.clone()).map(DeploymentId);
            let build_id = non_empty(options.build_id.clone()).map(BuildId);
            Some((deployment, build_id))
        })
        .or_else(|| {
            // Fall back to the deprecated capabilities for v0.4-era SDK workers that
            // predate `deployment_options`.
            req.worker_version_capabilities
                .as_ref()
                .filter(|caps| caps.use_versioning)
                .map(|caps| {
                    let deployment =
                        non_empty(caps.deployment_series_name.clone()).map(DeploymentId);
                    let build_id = non_empty(caps.build_id.clone()).map(BuildId);
                    (deployment, build_id)
                })
        })
        .unwrap_or((None, None));

    let is_sticky =
        enums::TaskQueueKind::try_from(task_queue.kind).ok() == Some(enums::TaskQueueKind::Sticky);
    Ok(PollWorkflowTaskQueueRequest {
        namespace: req.namespace,
        task_queue: task_queue.name.clone(),
        task_queue_present,
        normal_task_queue: is_sticky
            .then(|| task_queue.normal_name.clone())
            .filter(|name| !name.is_empty()),
        is_sticky,
        worker_identity: req.identity,
        worker_instance_key: req.worker_instance_key,
        worker_control_task_queue: req.worker_control_task_queue,
        scoped_versioned,
        versioning: crate::translate::PollVersioning {
            deployment_options: req.deployment_options,
            worker_version_capabilities: req.worker_version_capabilities,
        },
        deployment,
        build_id,
        sticky_run: None,
        // The wait cap; the gRPC handler adds the caller's deadline, which
        // shortens the wait (`crate::long_poll::task_poll_deadline`).
        timeout: crate::long_poll::TASK_POLL_TIMEOUT,
        caller_deadline: None,
        sticky_ttl: DEFAULT_STICKY_TTL,
    })
}

fn versioning_behavior_from_proto(value: i32) -> Result<VersioningBehavior, ProtoConversionError> {
    Ok(
        match enums::VersioningBehavior::try_from(value).map_err(|_| {
            ProtoConversionError::MissingField(
                "RespondWorkflowTaskCompletedRequest.versioning_behavior",
            )
        })? {
            enums::VersioningBehavior::Pinned => VersioningBehavior::Pinned,
            enums::VersioningBehavior::AutoUpgrade => VersioningBehavior::AutoUpgrade,
            enums::VersioningBehavior::Unspecified => VersioningBehavior::Unspecified,
        },
    )
}

/// Poll admission must check the original capabilities even if VERSIONED
/// options take precedence for routing.
pub(crate) fn poll_versioning_metadata(
    versioning: &crate::translate::PollVersioning,
) -> WorkerVersioningMetadata {
    let capabilities = versioning.worker_version_capabilities.as_ref();
    WorkerVersioningMetadata {
        options_present: versioning.deployment_options.is_some(),
        use_versioning: capabilities.is_some_and(|caps| caps.use_versioning),
        legacy_build_id_len: capabilities.map_or(0, |caps| caps.build_id.len()),
    }
}

// An opted-out build cannot be recovered from the unversioned queue.
// Named deployment workers omit the stamp altogether
// (common/worker_versioning/worker_versioning.go:546-561 @ v1.32.0).
pub(super) fn unversioned_poll_stamp(
    caps: Option<&proto_common::WorkerVersionCapabilities>,
    scoped_versioned: bool,
) -> Option<WorkerVersionStamp> {
    caps.filter(|caps| !scoped_versioned && !caps.use_versioning && !caps.build_id.is_empty())
        .map(|caps| WorkerVersionStamp {
            build_id: caps.build_id.clone(),
            use_versioning: false,
        })
}

pub(super) fn worker_stamp(stamp: proto_common::WorkerVersionStamp) -> WorkerVersionStamp {
    WorkerVersionStamp {
        build_id: stamp.build_id,
        use_versioning: stamp.use_versioning,
    }
}

// Legacy stamps and capabilities have a separate limit.workerBuildIdSize
// budget (common/dynamicconfig/constants.go:500-506 @ v1.32.0).
pub(super) const WORKER_BUILD_ID_SIZE_LIMIT: usize = 255;

// limit.reachabilityQueryBuildIds (common/dynamicconfig/constants.go:581-586 @ v1.32.0).
const REACHABILITY_BUILD_ID_LIMIT: usize = 5;

/// The first fault wins even when options supersede the legacy route.
/// Pass the pair only for VERSIONED options, retaining empty fields
/// (service/frontend/workflow_handler.go:6600-6635 and
/// service/frontend/errors.go:54-57 @ v1.32.0).
pub(crate) fn validate_versioning_info(
    metadata: WorkerVersioningMetadata,
    sticky_without_normal_name: bool,
    versioned_pair: Option<(&str, &str)>,
) -> Result<(), ProtoConversionError> {
    // Omit the first check, errWorkerVersioningWorkflowAPIsNotAllowed.
    // It cannot fire with the fixed default of true for frontend.workerVersioningWorkflowAPIs
    // (service/frontend/workflow_handler.go:6602-6604 and common/dynamicconfig/constants.go:1164-1168 @ v1.32.0).
    if sticky_without_normal_name && (metadata.use_versioning || metadata.options_present) {
        return Err(invalid_argument(
            "NormalName must be set on sticky queue when UseVersioning is true or DeploymentOptions are set.",
        ));
    }
    if metadata.use_versioning && metadata.legacy_build_id_len == 0 {
        return Err(invalid_argument(
            "WorkerVersionStamp must be present if UseVersioning is true.",
        ));
    }
    if metadata.legacy_build_id_len > WORKER_BUILD_ID_SIZE_LIMIT {
        return Err(invalid_argument(
            "Build ID exceeds configured limit.workerBuildIdSize, use a shorter build ID.",
        ));
    }
    let Some((name, build)) = versioned_pair else {
        return Ok(());
    };
    // Either missing field wins over a malformed name. Only the name bans
    // delimiters (common/worker_versioning/worker_versioning.go:589-639 @ v1.32.0).
    if name.is_empty() || build.is_empty() {
        return Err(invalid_argument(
            "Deployment name and build id must be set together.",
        ));
    }
    validate_deployment_name(name)?;
    if build.len() > WORKER_DEPLOYMENT_FIELD_MAX_LEN {
        return Err(invalid_argument(
            "size of BuildID larger than the maximum allowed",
        ));
    }
    if build.starts_with("__") {
        return Err(invalid_argument("BuildID cannot start with '__'"));
    }
    Ok(())
}

/// Validate before forwarding or resolving commands, even on a partial page
/// (service/frontend/workflow_handler.go:1218-1235 @ v1.32.0).
pub(super) fn completion_deployment_options(
    req: &workflowservice::RespondWorkflowTaskCompletedRequest,
) -> Result<Option<WorkerDeploymentVersionRef>, ProtoConversionError> {
    validate_identity_length(&req.identity)?;
    let stamp = req.worker_version_stamp.as_ref();
    let sticky_without_normal_name = req
        .sticky_attributes
        .as_ref()
        .and_then(|attrs| attrs.worker_task_queue.as_ref())
        .is_some_and(|queue| {
            queue.kind == enums::TaskQueueKind::Sticky as i32 && queue.normal_name.is_empty()
        });
    let versioned = req.deployment_options.as_ref().filter(|options| {
        options.worker_versioning_mode == enums::WorkerVersioningMode::Versioned as i32
    });
    validate_versioning_info(
        WorkerVersioningMetadata {
            options_present: req.deployment_options.is_some(),
            use_versioning: stamp.is_some_and(|stamp| stamp.use_versioning),
            legacy_build_id_len: stamp.map_or(0, |stamp| stamp.build_id.len()),
        },
        sticky_without_normal_name,
        versioned.map(|options| (options.deployment_name.as_str(), options.build_id.as_str())),
    )?;
    // A NUL is a storage refusal, so completion_text_error checks it only
    // for a full reply, after the command sequence.
    Ok(versioned.map(|options| WorkerDeploymentVersionRef {
        deployment_name: options.deployment_name.clone(),
        build_id: options.build_id.clone(),
    }))
}

fn worker_deployment_version_from_deprecated_deployment(
    deployment: Option<&deployment_proto::Deployment>,
) -> Option<WorkerDeploymentVersionRef> {
    let deployment = deployment?;
    if deployment.series_name.is_empty() || deployment.build_id.is_empty() {
        return None;
    }
    Some(WorkerDeploymentVersionRef {
        deployment_name: deployment.series_name.clone(),
        build_id: deployment.build_id.clone(),
    })
}

fn worker_deployment_name_from_deprecated_deployment(
    deployment: Option<&deployment_proto::Deployment>,
) -> Option<String> {
    deployment
        .filter(|deployment| !deployment.series_name.is_empty())
        .map(|deployment| deployment.series_name.clone())
}

fn sticky_spec_from_attributes(
    legacy_deployment: bool,
    attrs: Option<&taskqueue_proto::StickyExecutionAttributes>,
) -> Result<Option<tokeira_kernel::StickySpec>, ProtoConversionError> {
    let Some(attrs) = attrs else {
        return Ok(None);
    };
    // v1.32.0 treats a missing `worker_task_queue` (or an empty queue name) as
    // "clear stickiness", NOT an error: `StickyAttributes.WorkerTaskQueue == nil`
    // → `ClearStickyTaskQueue`, and `SetStickyTaskQueue("")` leaves stickiness
    // unset (respondworkflowtaskcompleted/api.go:347-363 +
    // mutable_state_impl.go:1451-1462 @ v1.32.0). A worker completing a
    // speculative task without a sticky queue — e.g. a follow-up task delivered
    // inline in the completion response — simply drops its affinity, so this
    // must not fail the completion (`WorkerSkippedProcessing_RejectByServer`).
    let queue_name = match attrs.worker_task_queue.as_ref() {
        Some(queue) if !queue.name.is_empty() => queue.name.clone(),
        _ => return Ok(None),
    };
    // v1.32.0 defaults an unset sticky schedule-to-start timeout to 5s
    // (`stickyScheduleToStartTimeout` handling in matching); 30s was the old
    // tokeira TTL default and is kept — no corpus leaf pins the default.
    let schedule_to_start_timeout = valid_non_negative_duration(
        attrs.schedule_to_start_timeout.as_ref(),
        "RespondWorkflowTaskCompletedRequest.sticky_attributes.schedule_to_start_timeout",
    )?
    .unwrap_or(time::Duration::seconds(30));
    // The queue's text is checked where it would be stored, after the task
    // matches (`completion_request_fields`).
    Ok(Some(tokeira_kernel::StickySpec {
        legacy_deployment,
        queue: tokeira_types::TaskQueueName(queue_name),
        schedule_to_start_timeout,
    }))
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn create_worker_deployment_to_edge(
    req: workflowservice::CreateWorkerDeploymentRequest,
    namespace_id: NamespaceId,
) -> Result<CreateDeployment, ProtoConversionError> {
    validate_deployment_name(&req.deployment_name)?;
    check_text("DeploymentName", &req.deployment_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    Ok(CreateDeployment {
        namespace_id,
        deployment_name: DeploymentName(req.deployment_name),
        request_id: req.request_id,
        identity: req.identity,
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn describe_worker_deployment_to_edge(
    req: workflowservice::DescribeWorkerDeploymentRequest,
    namespace_id: NamespaceId,
) -> Result<DeploymentKey, ProtoConversionError> {
    check_text("DeploymentName", &req.deployment_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    require_non_empty(
        &req.deployment_name,
        "DescribeWorkerDeploymentRequest.deployment_name",
    )?;
    Ok(DeploymentKey {
        namespace_id,
        deployment_name: DeploymentName(req.deployment_name),
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn delete_worker_deployment_to_edge(
    req: workflowservice::DeleteWorkerDeploymentRequest,
    namespace_id: NamespaceId,
) -> Result<DeleteDeployment, ProtoConversionError> {
    check_text("DeploymentName", &req.deployment_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    require_non_empty(
        &req.deployment_name,
        "DeleteWorkerDeploymentRequest.deployment_name",
    )?;
    Ok(DeleteDeployment {
        namespace_id,
        deployment_name: DeploymentName(req.deployment_name),
        conflict_token: None,
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn list_worker_deployments_to_edge(
    req: workflowservice::ListWorkerDeploymentsRequest,
    namespace_id: NamespaceId,
) -> Result<ListDeployments, ProtoConversionError> {
    Ok(ListDeployments {
        namespace_id,
        page_size: req.page_size,
        next_page_token: String::from_utf8(req.next_page_token)
            .map_err(|_| ProtoConversionError::MissingField("next_page_token utf8"))?,
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn create_worker_deployment_version_to_edge(
    req: workflowservice::CreateWorkerDeploymentVersionRequest,
    namespace_id: NamespaceId,
) -> Result<CreateVersion, ProtoConversionError> {
    // Create exposes separate v1.32.0 validation errors for an empty deployment
    // name and build ID. Preserve the empty fields here so the registry can
    // produce those public messages; the shared selector translator remains
    // strict for RPCs whose contract treats an incomplete pair as one field.
    let version = req
        .deployment_version
        .as_ref()
        .ok_or(ProtoConversionError::MissingField(
            "WorkerDeploymentVersion",
        ))?;
    check_version(&version.deployment_name, &version.build_id)
        .map_err(ProtoConversionError::InvalidArgument)?;
    if let Some(config) = &req.compute_config {
        for (name, scaling) in &config.scaling_groups {
            check_scaling_group(name, Some(scaling))?;
        }
    }
    Ok(CreateVersion {
        namespace_id,
        deployment_name: DeploymentName(version.deployment_name.clone()),
        build_id: DeploymentBuildId(version.build_id.clone()),
        compute_config: compute_config_to_domain(req.compute_config.as_ref()),
        request_id: req.request_id,
        identity: req.identity,
    })
}

#[allow(deprecated)]
/// Translate deployment fields using the namespace ID resolved by admission.
pub fn describe_worker_deployment_version_to_edge(
    req: workflowservice::DescribeWorkerDeploymentVersionRequest,
    namespace_id: NamespaceId,
) -> Result<DescribeVersion, ProtoConversionError> {
    check_text("DeploymentVersion", &req.version).map_err(ProtoConversionError::InvalidArgument)?;
    let version = req
        .deployment_version
        .as_ref()
        .map(|version| worker_deployment_version_to_domain(Some(version)))
        .transpose()?;
    Ok(DescribeVersion {
        namespace_id,
        deployment_name: version
            .as_ref()
            .map(|version| version.deployment_name.clone())
            .unwrap_or_else(|| DeploymentName(String::new())),
        build_id: version.map(|version| version.build_id),
        version: req.version,
        report_task_queue_stats: req.report_task_queue_stats,
    })
}

#[allow(deprecated)]
/// Translate deployment fields using the namespace ID resolved by admission.
pub fn delete_worker_deployment_version_to_edge(
    req: workflowservice::DeleteWorkerDeploymentVersionRequest,
    namespace_id: NamespaceId,
) -> Result<DeleteVersion, ProtoConversionError> {
    check_text("DeploymentVersion", &req.version).map_err(ProtoConversionError::InvalidArgument)?;
    let version = req
        .deployment_version
        .as_ref()
        .map(|version| worker_deployment_version_to_domain(Some(version)))
        .transpose()?;
    Ok(DeleteVersion {
        namespace_id,
        deployment_name: version
            .as_ref()
            .map(|version| version.deployment_name.clone())
            .unwrap_or_else(|| DeploymentName(String::new())),
        build_id: version.map(|version| version.build_id),
        version: req.version,
        skip_drainage: req.skip_drainage,
        conflict_token: None,
        identity: req.identity,
    })
}

/// Resolve the target build id for `SetWorkerDeploymentCurrentVersion` /
/// `SetWorkerDeploymentRampingVersion` from the (deprecated) `version` string and
/// the `build_id` field, mirroring v1.32.0
/// (`workflow_handler.go:4084,4129 @ v1.32.0`): the deprecated `version` string
/// takes precedence, then `build_id`. `__unversioned__` or an empty result
/// resolves to unversioned (`None`). The V31 version string is
/// `<deployment_name>.<build_id>`; deployment names cannot contain '.', so the
/// first '.' splits the parts.
fn resolve_set_target_build_id(
    deployment_name: &str,
    version: &str,
    build_id: &str,
) -> Option<DeploymentBuildId> {
    let version_string = if !version.is_empty() {
        version.to_string()
    } else if !build_id.is_empty() {
        format!("{deployment_name}.{build_id}")
    } else {
        return None;
    };
    if version_string == UNVERSIONED_VERSION_ID {
        return None;
    }
    version_string
        .split_once('.')
        .map(|(_, build)| DeploymentBuildId(build.to_string()))
        .filter(|build| !build.0.is_empty())
}

#[allow(deprecated)]
/// Translate deployment fields using the namespace ID resolved by admission.
pub fn set_worker_deployment_current_version_to_edge(
    req: workflowservice::SetWorkerDeploymentCurrentVersionRequest,
    namespace_id: NamespaceId,
) -> Result<SetCurrent, ProtoConversionError> {
    check_text("DeploymentName", &req.deployment_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    require_non_empty(
        &req.deployment_name,
        "SetWorkerDeploymentCurrentVersionRequest.deployment_name",
    )?;
    check_text("DeploymentVersion", &req.version).map_err(ProtoConversionError::InvalidArgument)?;
    check_text("BuildId", &req.build_id).map_err(ProtoConversionError::InvalidArgument)?;
    let build_id = resolve_set_target_build_id(&req.deployment_name, &req.version, &req.build_id);
    Ok(SetCurrent {
        namespace_id,
        deployment_name: DeploymentName(req.deployment_name),
        build_id,
        conflict_token: conflict_token_from_proto(req.conflict_token)?,
        identity: req.identity,
        allow_no_pollers: req.allow_no_pollers,
        ignore_missing_task_queues: req.ignore_missing_task_queues,
    })
}

#[allow(deprecated)]
/// Translate deployment fields using the namespace ID resolved by admission.
pub fn set_worker_deployment_ramping_version_to_edge(
    req: workflowservice::SetWorkerDeploymentRampingVersionRequest,
    namespace_id: NamespaceId,
) -> Result<SetRamping, ProtoConversionError> {
    check_text("DeploymentName", &req.deployment_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    require_non_empty(
        &req.deployment_name,
        "SetWorkerDeploymentRampingVersionRequest.deployment_name",
    )?;
    if !(0.0..=100.0).contains(&req.percentage) {
        return Err(ProtoConversionError::MissingField(
            "SetWorkerDeploymentRampingVersionRequest.percentage",
        ));
    }
    check_text("DeploymentVersion", &req.version).map_err(ProtoConversionError::InvalidArgument)?;
    check_text("BuildId", &req.build_id).map_err(ProtoConversionError::InvalidArgument)?;
    let build_id = resolve_set_target_build_id(&req.deployment_name, &req.version, &req.build_id);
    Ok(SetRamping {
        namespace_id,
        deployment_name: DeploymentName(req.deployment_name),
        build_id,
        ramping_percentage: req.percentage,
        conflict_token: conflict_token_from_proto(req.conflict_token)?,
        identity: req.identity,
        allow_no_pollers: req.allow_no_pollers,
        ignore_missing_task_queues: req.ignore_missing_task_queues,
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn update_worker_deployment_version_compute_config_to_edge(
    req: workflowservice::UpdateWorkerDeploymentVersionComputeConfigRequest,
    namespace_id: NamespaceId,
) -> Result<UpdateComputeConfig, ProtoConversionError> {
    let version = worker_deployment_version_to_domain(req.deployment_version.as_ref())?;
    for (name, update) in &req.compute_config_scaling_groups {
        check_scaling_group(name, update.scaling_group.as_ref())?;
    }
    for name in &req.remove_compute_config_scaling_groups {
        check_text("ScalingGroup", name).map_err(ProtoConversionError::InvalidArgument)?;
    }
    Ok(UpdateComputeConfig {
        namespace_id,
        deployment_name: version.deployment_name,
        build_id: Some(version.build_id),
        updates: compute_config_scaling_group_updates_to_domain(req.compute_config_scaling_groups),
        removals: req
            .remove_compute_config_scaling_groups
            .into_iter()
            .collect(),
        request_id: req.request_id,
        identity: req.identity,
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn validate_worker_deployment_version_compute_config_to_edge(
    req: workflowservice::ValidateWorkerDeploymentVersionComputeConfigRequest,
    namespace_id: NamespaceId,
) -> Result<ValidateComputeConfig, ProtoConversionError> {
    let version = worker_deployment_version_to_domain(req.deployment_version.as_ref())?;
    for (name, update) in &req.compute_config_scaling_groups {
        check_scaling_group(name, update.scaling_group.as_ref())?;
    }
    for name in &req.remove_compute_config_scaling_groups {
        check_text("ScalingGroup", name).map_err(ProtoConversionError::InvalidArgument)?;
    }
    Ok(ValidateComputeConfig {
        namespace_id,
        namespace_name: req.namespace,
        deployment_name: version.deployment_name,
        build_id: Some(version.build_id),
        updates: compute_config_scaling_group_updates_to_domain(req.compute_config_scaling_groups),
        removals: req
            .remove_compute_config_scaling_groups
            .into_iter()
            .collect(),
        identity: req.identity,
    })
}

#[allow(deprecated)]
/// Translate deployment fields using the namespace ID resolved by admission.
pub fn update_worker_deployment_version_metadata_to_edge(
    req: workflowservice::UpdateWorkerDeploymentVersionMetadataRequest,
    namespace_id: NamespaceId,
) -> Result<UpdateMetadata, ProtoConversionError> {
    check_text("DeploymentVersion", &req.version).map_err(ProtoConversionError::InvalidArgument)?;
    let version = req
        .deployment_version
        .as_ref()
        .map(|version| worker_deployment_version_to_domain(Some(version)))
        .transpose()?;
    Ok(UpdateMetadata {
        namespace_id,
        deployment_name: version
            .as_ref()
            .map(|version| version.deployment_name.clone())
            .unwrap_or_else(|| DeploymentName(String::new())),
        build_id: version.map(|version| version.build_id),
        version: req.version,
        upsert_entries: req
            .upsert_entries
            .iter()
            .map(|(key, payload)| (key.clone(), payload_to_domain(payload)))
            .collect(),
        remove_entries: req.remove_entries.into_iter().collect(),
        identity: req.identity,
    })
}

/// Translate deployment fields using the namespace ID resolved by admission.
pub fn set_worker_deployment_manager_to_edge(
    req: workflowservice::SetWorkerDeploymentManagerRequest,
    namespace_id: NamespaceId,
) -> Result<SetManager, ProtoConversionError> {
    check_text("DeploymentName", &req.deployment_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    require_non_empty(
        &req.deployment_name,
        "SetWorkerDeploymentManagerRequest.deployment_name",
    )?;
    require_non_empty(&req.identity, "SetWorkerDeploymentManagerRequest.identity")?;
    let new_manager_identity = match req.new_manager_identity {
        Some(workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::ManagerIdentity(identity)) => {
            Some(NewManagerIdentity::ManagerIdentity(identity))
        }
        Some(workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::Self_(true)) => {
            Some(NewManagerIdentity::SelfIdentity)
        }
        Some(workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::Self_(false))
        | None => {
            return Err(ProtoConversionError::MissingField(
                "SetWorkerDeploymentManagerRequest.new_manager_identity",
            ));
        }
    };
    Ok(SetManager {
        namespace_id,
        deployment_name: DeploymentName(req.deployment_name),
        new_manager_identity,
        conflict_token: conflict_token_from_proto(req.conflict_token)?,
        identity: req.identity,
    })
}

pub fn create_worker_deployment_response_from_edge(
    conflict_token: ConflictToken,
) -> workflowservice::CreateWorkerDeploymentResponse {
    workflowservice::CreateWorkerDeploymentResponse {
        conflict_token: conflict_token_to_proto(conflict_token),
    }
}

pub fn describe_worker_deployment_response_from_edge(
    view: &DeploymentView,
) -> workflowservice::DescribeWorkerDeploymentResponse {
    workflowservice::DescribeWorkerDeploymentResponse {
        conflict_token: conflict_token_to_proto(view.conflict_token),
        worker_deployment_info: Some(worker_deployment_info_from_edge(view)),
    }
}

pub fn list_worker_deployments_response_from_edge(
    page: &DeploymentPage,
) -> workflowservice::ListWorkerDeploymentsResponse {
    workflowservice::ListWorkerDeploymentsResponse {
        next_page_token: page.next_page_token.as_bytes().to_vec(),
        worker_deployments: page
            .deployments
            .iter()
            .map(worker_deployment_summary_from_edge)
            .collect(),
    }
}

pub fn describe_worker_deployment_version_response_from_edge(
    view: &VersionView,
) -> workflowservice::DescribeWorkerDeploymentVersionResponse {
    workflowservice::DescribeWorkerDeploymentVersionResponse {
        worker_deployment_version_info: Some(worker_deployment_version_info_from_edge(view)),
        version_task_queues: view
            .task_queues
            .iter()
            .map(version_task_queue_from_edge)
            .collect(),
    }
}

#[allow(deprecated)]
pub fn set_worker_deployment_current_version_response_from_edge(
    outcome: &SetCurrentOutcome,
) -> workflowservice::SetWorkerDeploymentCurrentVersionResponse {
    workflowservice::SetWorkerDeploymentCurrentVersionResponse {
        conflict_token: conflict_token_to_proto(outcome.conflict_token),
        // The previous version string survives even a no-change response.
        // A nil current is the unversioned sentinel, while an unset ramp
        // below has an empty string and zero percentage.
        // service/frontend/workflow_handler.go:4084-4105,4129-4151,4162-4167 and
        // service/worker/workerdeployment/client.go:905-913,1022-1033 @ v1.32.0
        previous_version: outcome
            .previous_current_version
            .as_ref()
            .map(|build_id| version_string(&outcome.deployment.name, build_id))
            .unwrap_or_else(|| UNVERSIONED_VERSION_ID.to_string()),
        previous_deployment_version: outcome.previous_current_version.as_ref().map(|build_id| {
            worker_deployment_version_from_parts(&outcome.deployment.name, build_id)
        }),
    }
}

#[allow(deprecated)]
pub fn set_worker_deployment_ramping_version_response_from_edge(
    outcome: &SetRampingOutcome,
) -> workflowservice::SetWorkerDeploymentRampingVersionResponse {
    workflowservice::SetWorkerDeploymentRampingVersionResponse {
        conflict_token: conflict_token_to_proto(outcome.conflict_token),
        previous_version: outcome
            .previous_ramping_version
            .as_ref()
            .map(|build_id| version_string(&outcome.deployment.name, build_id))
            .unwrap_or_else(|| {
                if outcome.previous_ramping_percentage > 0.0 {
                    UNVERSIONED_VERSION_ID.to_string()
                } else {
                    String::new()
                }
            }),
        previous_percentage: outcome.previous_ramping_percentage,
        previous_deployment_version: outcome.previous_ramping_version.as_ref().map(|build_id| {
            worker_deployment_version_from_parts(&outcome.deployment.name, build_id)
        }),
    }
}

pub fn update_worker_deployment_version_metadata_response_from_edge(
    view: &VersionMetadataView,
) -> workflowservice::UpdateWorkerDeploymentVersionMetadataResponse {
    workflowservice::UpdateWorkerDeploymentVersionMetadataResponse {
        metadata: Some(version_metadata_from_edge(&view.metadata)),
    }
}

#[allow(deprecated)]
pub fn set_worker_deployment_manager_response_from_edge(
    outcome: &SetManagerOutcome,
) -> workflowservice::SetWorkerDeploymentManagerResponse {
    workflowservice::SetWorkerDeploymentManagerResponse {
        conflict_token: conflict_token_to_proto(outcome.conflict_token),
        previous_manager_identity: outcome
            .previous_manager_identity
            .clone()
            .unwrap_or_default(),
    }
}

pub fn worker_deployment_info_from_edge(
    view: &DeploymentView,
) -> deployment_proto::WorkerDeploymentInfo {
    deployment_proto::WorkerDeploymentInfo {
        name: view.name.0.clone(),
        version_summaries: {
            // DescribeWorkerDeployment returns version summaries sorted by
            // create_time descending (newest first), matching v1.32.0
            // `service/worker/workerdeployment/client.go:1851 @ v1.32.0`
            // (`sort.Slice(... CreateTime.After ...)`). The registry hands them
            // back in build-id order, so re-sort here on the source records (their
            // `OffsetDateTime` create_time is ordered; the proto timestamp is not)
            // before mapping.
            let mut ordered: Vec<_> = view.versions.iter().collect();
            ordered.sort_by(|left, right| {
                right
                    .record
                    .create_time
                    .cmp(&left.record.create_time)
                    .then_with(|| left.build_id.0.cmp(&right.build_id.0))
            });
            ordered
                .into_iter()
                .map(worker_deployment_version_summary_from_edge)
                .collect()
        },
        create_time: Some(to_proto_timestamp(view.create_time)),
        routing_config: Some(routing_config_from_edge(&view.routing_config)),
        last_modifier_identity: view.last_modifier_identity.clone(),
        manager_identity: view.manager_identity.clone().unwrap_or_default(),
        routing_config_update_state: routing_config_update_state_to_proto(
            view.routing_config_update_state,
        ),
    }
}

#[allow(deprecated)]
pub fn worker_deployment_version_info_from_edge(
    view: &VersionView,
) -> deployment_proto::WorkerDeploymentVersionInfo {
    let record = &view.record;
    deployment_proto::WorkerDeploymentVersionInfo {
        version: version_string(&view.deployment_name, &view.build_id),
        status: worker_deployment_version_status_to_proto(record.status),
        deployment_version: Some(worker_deployment_version_from_parts(
            &view.deployment_name,
            &view.build_id,
        )),
        deployment_name: view.deployment_name.0.clone(),
        create_time: Some(to_proto_timestamp(record.create_time)),
        routing_changed_time: record.routing_changed_time.map(to_proto_timestamp),
        current_since_time: record.current_since_time.map(to_proto_timestamp),
        ramping_since_time: record.ramping_since_time.map(to_proto_timestamp),
        ramp_percentage: record.ramp_percentage,
        task_queue_infos: view
            .task_queues
            .iter()
            .map(version_task_queue_info_from_edge)
            .collect(),
        drainage_info: record
            .drainage_info
            .as_ref()
            .map(version_drainage_info_from_edge),
        metadata: Some(version_metadata_from_edge(&record.metadata)),
        first_activation_time: record.first_activation_time.map(to_proto_timestamp),
        last_deactivation_time: record.last_deactivation_time.map(to_proto_timestamp),
        last_current_time: record.last_current_time.map(to_proto_timestamp),
        compute_config: (!record.compute_config.scaling_groups.is_empty())
            .then(|| compute_config_from_edge(&record.compute_config)),
        last_modifier_identity: record.last_modifier_identity.clone(),
    }
}

#[allow(deprecated)]
pub fn routing_config_from_edge(config: &StoredRoutingConfig) -> deployment_proto::RoutingConfig {
    deployment_proto::RoutingConfig {
        current_deployment_version: config
            .current_version
            .as_ref()
            .map(worker_deployment_version_key_from_edge),
        current_version: config
            .current_version
            .as_ref()
            .map(worker_deployment_version_string_from_key)
            .unwrap_or_else(|| UNVERSIONED_VERSION_ID.to_string()),
        ramping_deployment_version: config
            .ramping_version
            .as_ref()
            .map(worker_deployment_version_key_from_edge),
        ramping_version: if config.ramping_to_unversioned {
            // A ramp to unversioned workers carries a nil structured version but the
            // `__unversioned__` sentinel in the deprecated string field
            // (`ExternalWorkerDeploymentVersionToStringV31` of nil @ v1.32.0).
            UNVERSIONED_VERSION_ID.to_string()
        } else {
            config
                .ramping_version
                .as_ref()
                .map(worker_deployment_version_string_from_key)
                .unwrap_or_default()
        },
        ramping_version_percentage: config.ramping_version_percentage,
        current_version_changed_time: config.current_version_changed_time.map(to_proto_timestamp),
        ramping_version_changed_time: config.ramping_version_changed_time.map(to_proto_timestamp),
        ramping_version_percentage_changed_time: config
            .ramping_version_percentage_changed_time
            .map(to_proto_timestamp),
        revision_number: config.revision_number,
    }
}

pub fn version_metadata_from_edge(metadata: &VersionMetadata) -> deployment_proto::VersionMetadata {
    deployment_proto::VersionMetadata {
        entries: metadata
            .entries
            .iter()
            .map(|(key, payload)| (key.clone(), payload_from_domain(payload)))
            .collect(),
    }
}

pub fn compute_config_from_edge(config: &ComputeConfig) -> compute_proto::ComputeConfig {
    compute_proto::ComputeConfig {
        scaling_groups: config
            .scaling_groups
            .iter()
            .map(|(key, group)| (key.clone(), compute_scaling_group_from_edge(group)))
            .collect(),
    }
}

fn worker_deployment_version_to_domain(
    value: Option<&deployment_proto::WorkerDeploymentVersion>,
) -> Result<WorkerDeploymentVersionKey, ProtoConversionError> {
    let value = value.ok_or(ProtoConversionError::MissingField(
        "WorkerDeploymentVersion",
    ))?;
    if value.deployment_name.is_empty() || value.build_id.is_empty() {
        return Err(ProtoConversionError::MissingField(
            "WorkerDeploymentVersion.deployment_name/build_id",
        ));
    }
    check_version(&value.deployment_name, &value.build_id)
        .map_err(ProtoConversionError::InvalidArgument)?;
    Ok(WorkerDeploymentVersionKey {
        deployment_name: DeploymentName(value.deployment_name.clone()),
        build_id: DeploymentBuildId(value.build_id.clone()),
    })
}

fn require_non_empty(value: &str, field: &'static str) -> Result<(), ProtoConversionError> {
    if value.trim().is_empty() {
        return Err(ProtoConversionError::MissingField(field));
    }
    Ok(())
}

fn invalid_argument(text: &str) -> ProtoConversionError {
    ProtoConversionError::InvalidArgument(text.to_owned())
}

/// Whether `value` is over `limit.maxIDLength`. v1.32.0 compares Go's
/// `len(string)`, a byte count, and refuses only a longer value; `str::len` is
/// the same measure.
fn exceeds_id_length_limit(value: &str) -> bool {
    value.len() > MAX_ID_LENGTH_LIMIT
}

/// A start's workflow ID: set, and within the ID length limit. An over-long ID
/// is refused with its length and the limit, for example
/// `WorkflowId exceeds maximum allowed length (1001/1000)`
/// (`ValidateWorkflowID`, `chasm/lib/workflow/validator.go:51-61 @ v1.32.0`).
/// Start, update-with-start's start and signal-with-start all make this check
/// (`service/frontend/workflow_handler.go:620`;
/// `chasm/lib/workflow/validator.go:153 @ v1.32.0`).
fn validate_workflow_id(workflow_id: &str) -> Result<(), ProtoConversionError> {
    if workflow_id.is_empty() {
        return Err(invalid_argument("WorkflowId is not set on request."));
    }
    if exceeds_id_length_limit(workflow_id) {
        return Err(exceeds_maximum_allowed_length("WorkflowId", workflow_id));
    }
    check_text("WorkflowId", workflow_id).map_err(ProtoConversionError::InvalidArgument)?;
    Ok(())
}

/// The refusal of an over-long `value`, in the form v1.32.0's request validator
/// uses: what is too long, then its length in bytes and the limit
/// (`chasm/lib/workflow/validator.go:58, 162, 170, 182 @ v1.32.0`).
pub(crate) fn exceeds_maximum_allowed_length(what: &str, value: &str) -> ProtoConversionError {
    ProtoConversionError::InvalidArgument(format!(
        "{what} exceeds maximum allowed length ({}/{MAX_ID_LENGTH_LIMIT})",
        value.len()
    ))
}

/// Signal-with-start's signal name, workflow type and request ID, in that
/// order with the task queue between the last two, each with the text
/// v1.32.0's `ValidateSignalWithStartRequest` gives it
/// (`chasm/lib/workflow/validator.go:157-183 @ v1.32.0`). Signal and Start word
/// the same faults differently ([`validate_signal_name`],
/// [`validate_workflow_type`], [`validate_request_id_length`]), so
/// signal-with-start has its own checks.
fn validate_signal_with_start_names<'a>(
    signal_name: &str,
    workflow_type: Option<&proto_common::WorkflowType>,
    task_queue: Option<&'a taskqueue_proto::TaskQueue>,
    request_id: &str,
) -> Result<&'a taskqueue_proto::TaskQueue, ProtoConversionError> {
    if signal_name.is_empty() {
        return Err(invalid_argument("signal not set"));
    }
    if exceeds_id_length_limit(signal_name) {
        return Err(exceeds_maximum_allowed_length("signal name", signal_name));
    }
    let workflow_type = workflow_type.map_or("", |workflow_type| workflow_type.name.as_str());
    if workflow_type.is_empty() {
        return Err(invalid_argument("workflow type not set"));
    }
    if exceeds_id_length_limit(workflow_type) {
        return Err(exceeds_maximum_allowed_length(
            "workflow type name",
            workflow_type,
        ));
    }
    check_text("WorkflowType", workflow_type).map_err(ProtoConversionError::InvalidArgument)?;
    let task_queue = validate_user_task_queue(task_queue)?;
    if exceeds_id_length_limit(request_id) {
        return Err(exceeds_maximum_allowed_length("Request ID", request_id));
    }
    check_text("RequestId", request_id).map_err(ProtoConversionError::InvalidArgument)?;
    Ok(task_queue)
}

/// The execution a call names: present, with a workflow ID, and with a run ID
/// that is either empty or a UUID. A malformed run ID wins over a text
/// refusal (service/frontend/validators.go:15-28 @ v1.32.0). The run ID is
/// returned in the standard form, whichever form google/uuid accepted.
fn validate_execution(
    execution: Option<&proto_common::WorkflowExecution>,
) -> Result<(&proto_common::WorkflowExecution, Option<String>), ProtoConversionError> {
    let execution =
        execution.ok_or_else(|| invalid_argument("Execution is not set on request."))?;
    if execution.workflow_id.is_empty() {
        return Err(invalid_argument("WorkflowId is not set on request."));
    }
    let run_id = if execution.run_id.is_empty() {
        None
    } else {
        let run_id = go_uuid(&execution.run_id, GoUuid::Validate)
            .ok_or_else(|| invalid_argument("Invalid RunId."))?;
        Some(run_id.to_string())
    };
    check_text("WorkflowId", &execution.workflow_id)
        .map_err(ProtoConversionError::InvalidArgument)?;
    Ok((execution, run_id))
}

/// The workflow ID and run ID of the execution a call names, checked by
/// [`validate_execution`], for a handler that has no request translation.
pub(crate) fn execution_to_edge(
    execution: Option<&proto_common::WorkflowExecution>,
) -> Result<(String, Option<String>), ProtoConversionError> {
    let (execution, run_id) = validate_execution(execution)?;
    Ok((execution.workflow_id.clone(), run_id))
}

/// A workflow type on a start: set, and within the ID length limit
/// (service/frontend/workflow_handler.go:637-643; errors.go:20,27
/// @ v1.32.0).
fn validate_workflow_type(
    workflow_type: Option<&proto_common::WorkflowType>,
) -> Result<(), ProtoConversionError> {
    let name = workflow_type.map_or("", |workflow_type| workflow_type.name.as_str());
    if name.is_empty() {
        return Err(invalid_argument("WorkflowType is not set on request."));
    }
    if exceeds_id_length_limit(name) {
        return Err(invalid_argument("WorkflowType length exceeds limit."));
    }
    check_text("WorkflowType", name).map_err(ProtoConversionError::InvalidArgument)?;
    Ok(())
}

/// A signal's name: set, and within the ID length limit
/// (service/frontend/workflow_handler.go:2283-2289; errors.go:14,30
/// @ v1.32.0).
fn validate_signal_name(signal_name: &str) -> Result<(), ProtoConversionError> {
    if signal_name.is_empty() {
        return Err(invalid_argument("SignalName is not set on request."));
    }
    if exceeds_id_length_limit(signal_name) {
        return Err(invalid_argument("SignalName length exceeds limit."));
    }
    Ok(())
}

/// A start's request ID, which only has a length limit: an empty one is
/// replaced later by a generated ID (`validateRequestId`,
/// service/frontend/workflow_handler.go:6835-6850; errors.go:31 @ v1.32.0).
fn validate_request_id_length(request_id: &str) -> Result<(), ProtoConversionError> {
    if exceeds_id_length_limit(request_id) {
        return Err(invalid_argument("RequestId length exceeds limit."));
    }
    check_text("RequestId", request_id).map_err(ProtoConversionError::InvalidArgument)?;
    Ok(())
}

/// Polls and task responses share the identity limit
/// (service/frontend/errors.go:32 and common/dynamicconfig/constants.go:494-499 @ v1.32.0).
pub(crate) fn validate_identity_length(identity: &str) -> Result<(), ProtoConversionError> {
    if exceeds_id_length_limit(identity) {
        return Err(invalid_argument("Identity length exceeds limit."));
    }
    Ok(())
}

/// Workflow and standalone starts have no parent queue to authorize an
/// internal name. Check that restriction last so a malformed name wins
/// (common/tqid/task_queue_validator.go:74-149 and
/// common/primitives/task_queues.go:45-72 @ v1.32.0).
pub(crate) fn validate_user_task_queue(
    task_queue: Option<&taskqueue_proto::TaskQueue>,
) -> Result<&taskqueue_proto::TaskQueue, ProtoConversionError> {
    let task_queue = validate_named_task_queue(task_queue, true)?;
    reject_internal_per_ns_task_queue(&task_queue.name)?;
    Ok(task_queue)
}

/// Check the names of a queue argument. `root` also refuses the name of a
/// single partition (common/tqid/task_queue_validator.go:18-65,87-149 @ v1.32.0).
fn validate_named_task_queue(
    task_queue: Option<&taskqueue_proto::TaskQueue>,
    root: bool,
) -> Result<&taskqueue_proto::TaskQueue, ProtoConversionError> {
    let task_queue = task_queue.ok_or_else(|| invalid_argument("taskQueue is not set"))?;
    if task_queue.name.is_empty() {
        return Err(invalid_argument("missing task queue name"));
    }
    if root {
        crate::nexus_endpoint::validate_task_queue(&task_queue.name, MAX_ID_LENGTH_LIMIT)
            .map_err(ProtoConversionError::InvalidArgument)?;
    } else if exceeds_id_length_limit(&task_queue.name) {
        return Err(invalid_argument("taskQueue length exceeds limit"));
    }
    if task_queue.kind == enums::TaskQueueKind::Sticky as i32
        && !task_queue.normal_name.is_empty()
        && exceeds_id_length_limit(&task_queue.normal_name)
    {
        // A sticky queue's normal name gets the length check only: the
        // reserved prefix is checked on root partitions alone.
        return Err(invalid_argument("taskQueue length exceeds limit"));
    }
    check_text("TaskQueue", &task_queue.normal_name)
        .map_err(ProtoConversionError::InvalidArgument)?;
    Ok(task_queue)
}

/// Enhanced mode describes a whole queue, so it takes no sticky queue and no
/// single partition. The name check refuses every partition name first, and
/// v1.32.0's own text for one can't be reached
/// (service/frontend/workflow_handler.go:3364-3396,
/// common/tqid/task_queue_id.go:167-199 and service/frontend/errors.go:58-60 @ v1.32.0).
fn validate_enhanced_describe_queue(
    task_queue: &taskqueue_proto::TaskQueue,
) -> Result<(), ProtoConversionError> {
    if task_queue.kind == enums::TaskQueueKind::Sticky as i32 {
        return Err(invalid_argument(
            "Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.",
        ));
    }
    if task_queue.kind == enums::TaskQueueKind::WorkerCommands as i32
        || !task_queue.normal_name.is_empty()
    {
        return Err(invalid_argument(
            "Task Queue Partition invalid, use a different Task Queue or Task Queue Type",
        ));
    }
    Ok(())
}

/// Pair a start's search attributes with the outcome of the checks v1.32.0
/// makes after them (`service/frontend/workflow_handler.go:667-711, 2359-2368;
/// chasm/lib/workflow/validator.go:210-220 @ v1.32.0`).
///
/// A request without search attributes has nothing left to check at admission,
/// so a later fault is returned at once. With search attributes, the fault is
/// carried for the service to report after it has checked them, and the fields
/// those later checks would have produced are left empty: the request is
/// refused either way.
fn defer_past_search_attributes<T: Default>(
    sent: Option<proto_common::SearchAttributes>,
    later: Result<T, ProtoConversionError>,
) -> Result<(T, Option<SearchAttributeAdmission>), ProtoConversionError> {
    match later {
        Ok(fields) => Ok((
            fields,
            sent.map(|sent| SearchAttributeAdmission {
                sent,
                later_refusal: None,
            }),
        )),
        Err(error) => match sent.filter(|sent| !sent.indexed_fields.is_empty()) {
            Some(sent) => Ok((
                T::default(),
                Some(SearchAttributeAdmission {
                    sent,
                    later_refusal: Some(error),
                }),
            )),
            None => Err(error),
        },
    }
}

/// A client start's retry policy, defaulted and validated as v1.32.0's frontend
/// does it: an absent policy stays absent, and any other is defaulted in place
/// and then validated, so history records the defaulted, capped policy
/// (`ValidateRetryPolicy`, chasm/lib/workflow/validator.go:87-95;
/// common/retrypolicy/retry_policy.go:76-141 @ v1.32.0). Workflows and
/// activities share `EnsureDefaults` and `Validate`, and the default settings
/// are the same for both (common/retrypolicy/retry_policy.go:69-74 @ v1.32.0).
fn workflow_retry_policy(
    policy: Option<&proto_common::RetryPolicy>,
) -> Result<Option<RetryPolicy>, ProtoConversionError> {
    policy
        .map(|policy| {
            validate_activity_retry_policy(activity_retry_policy_with_defaults(Some(policy)))
        })
        .transpose()
}

/// Fixed overhead of a worker-deployment version workflow id
/// (`WorkerDeploymentVersionWorkflowIDInitialSize = 39`,
/// `common/worker_versioning/worker_versioning.go:59 @ v1.32.0`). The deployment
/// name and build id share the remaining budget, halved between them.
const WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_INITIAL_SIZE: usize = 39;

/// Sentinel version string Temporal returns for "no current version" / an
/// unversioned worker (`worker_versioning.UnversionedVersionId = "__unversioned__"`,
/// `common/worker_versioning/worker_versioning.go:42 @ v1.32.0`). The deprecated
/// `RoutingConfig.current_version` string carries this when no current version is
/// set, while the structured `current_deployment_version` stays nil
/// (`service/worker/workerdeployment/client.go:775` + `workflow.go:291 @ v1.32.0`).
const UNVERSIONED_VERSION_ID: &str = "__unversioned__";

/// Workflow-id prefix of the Worker Deployment Version entity workflow
/// (`GenerateVersionWorkflowID`, `service/worker/workerdeployment/util.go:161 @ v1.32.0`):
/// `temporal-sys-worker-deployment-version:<deployment_name>:<build_id>`. Note the
/// version string here uses the `:` `WorkerDeploymentVersionDelimiter`
/// (`ExternalWorkerDeploymentVersionToString`), not the V31 `.` delimiter.
const WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX: &str =
    "temporal-sys-worker-deployment-version:";

/// Workflow-id prefix of the Worker Deployment entity workflow
/// (`GenerateDeploymentWorkflowID`, `service/worker/workerdeployment/util.go:155 @ v1.32.0`):
/// `temporal-sys-worker-deployment:<deployment_name>`.
const WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX: &str = "temporal-sys-worker-deployment:";

/// Signal name the version entity workflow listens on for drainage updates
/// (`SyncDrainageSignalName`, `service/worker/workerdeployment/util.go:64 @ v1.32.0`).
pub const SYNC_DRAINAGE_SIGNAL_NAME: &str = "sync-drainage-status";

/// Signal name both the deployment and version entity workflows accept to force a
/// continue-as-new (`ForceCANSignalName`, `util.go:63 @ v1.32.0`). Tokeira backs
/// these entities with registry state, so a forced CAN has no durable effect and
/// is acknowledged as a no-op.
pub const FORCE_CAN_SIGNAL_NAME: &str = "force-continue-as-new";

/// Whether a workflow id addresses a Worker Deployment or Version entity workflow.
pub fn is_worker_deployment_entity_workflow_id(workflow_id: &str) -> bool {
    workflow_id.starts_with(WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX)
        || workflow_id.starts_with(WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX)
}

/// Parse a Worker Deployment Version entity-workflow id into its
/// `(deployment_name, build_id)`, or `None` if the id is not a version entity
/// workflow. The suffix after the prefix is `<name>:<build_id>` (the `:`
/// `WorkerDeploymentVersionDelimiter`); deployment names cannot contain ':'
/// (enforced by `validate_deployment_name`), so the first ':' splits the parts.
pub fn parse_worker_deployment_version_workflow_id(workflow_id: &str) -> Option<(String, String)> {
    let rest = workflow_id.strip_prefix(WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX)?;
    let (deployment_name, build_id) = rest.split_once(':')?;
    if deployment_name.is_empty() || build_id.is_empty() {
        return None;
    }
    Some((deployment_name.to_string(), build_id.to_string()))
}

/// Decode the `VersionDrainageStatus` carried by a `sync-drainage-status` signal
/// payload (a `binary/protobuf`-encoded `VersionDrainageInfo`,
/// `service/worker/workerdeployment/version_workflow.go:125 @ v1.32.0`).
pub fn decode_version_drainage_status(
    input: &Payloads,
) -> Result<VersionDrainageStatus, ProtoConversionError> {
    let payload = input.0.first().ok_or(ProtoConversionError::MissingField(
        "sync-drainage-status signal input",
    ))?;
    let info = deployment_proto::VersionDrainageInfo::decode(payload.data.as_slice())
        .map_err(|_| ProtoConversionError::MissingField("VersionDrainageInfo"))?;
    Ok(
        match enums::VersionDrainageStatus::try_from(info.status)
            .unwrap_or(enums::VersionDrainageStatus::Unspecified)
        {
            enums::VersionDrainageStatus::Draining => VersionDrainageStatus::Draining,
            enums::VersionDrainageStatus::Drained => VersionDrainageStatus::Drained,
            enums::VersionDrainageStatus::Unspecified => VersionDrainageStatus::Unspecified,
        },
    )
}

/// Both identifiers share the version workflow ID after its fixed prefix
/// (common/worker_versioning/worker_versioning.go:52-61,617-621 @ v1.32.0).
const WORKER_DEPLOYMENT_FIELD_MAX_LEN: usize =
    (MAX_ID_LENGTH_LIMIT - WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_INITIAL_SIZE) / 2;

/// Validate a worker-deployment name against the v1.32.0 contract.
///
/// Mirrors the effective `CreateWorkerDeployment` validation order: the handler
/// rejects an empty name with a bespoke message before the shared field validator
/// runs (`service/frontend/workflow_handler.go:4272-4274 @ v1.32.0`), then
/// `ValidateDeploymentVersionFields` checks length, the `.`/`:` version-string
/// delimiters, and the reserved `__` prefix
/// (`common/worker_versioning/worker_versioning.go:611 @ v1.32.0`). Messages are
/// reproduced verbatim because the corpus asserts on them
/// (`tests/worker_deployment_test.go` `TestCreateWorkerDeployment_InvalidDeploymentName`).
fn validate_deployment_name(name: &str) -> Result<(), ProtoConversionError> {
    if name.is_empty() {
        return Err(ProtoConversionError::InvalidArgument(
            "deployment name cannot be empty".to_string(),
        ));
    }
    if name.len() > WORKER_DEPLOYMENT_FIELD_MAX_LEN {
        return Err(ProtoConversionError::InvalidArgument(
            "size of WorkerDeploymentName larger than the maximum allowed".to_string(),
        ));
    }
    // `.` is the v3.1 version-id delimiter; a deployment name carrying it would be
    // ambiguous with a `<name>.<build_id>` version string.
    if name.contains('.') {
        return Err(ProtoConversionError::InvalidArgument(
            "worker deployment name cannot contain '.'".to_string(),
        ));
    }
    // `:` is the version delimiter, banned in names for the same reason.
    if name.contains(':') {
        return Err(ProtoConversionError::InvalidArgument(
            "worker deployment name cannot contain ':'".to_string(),
        ));
    }
    // `__` is reserved for server-internal identifiers.
    if name.starts_with("__") {
        return Err(ProtoConversionError::InvalidArgument(
            "WorkerDeploymentName cannot start with '__'".to_string(),
        ));
    }
    Ok(())
}

fn conflict_token_from_proto(
    value: Vec<u8>,
) -> Result<Option<ConflictToken>, ProtoConversionError> {
    if value.is_empty() {
        return Ok(None);
    }
    // Temporal compares opaque bytes only after ruling out an exact repeat.
    // An unfamiliar length must reach that check. No signed DSQL generation
    // can produce the sentinel, so it always mismatches a real public token.
    // service/worker/workerdeployment/workflow.go:796-804,1250-1256,1305-1310 @ v1.32.0
    match <[u8; tokeira_storage::CONFLICT_TOKEN_BYTES]>::try_from(value.as_slice()) {
        Ok(bytes) => Ok(Some(ConflictToken(bytes))),
        Err(_) => Ok(Some(ConflictToken::from_generation(u64::MAX))),
    }
}

fn conflict_token_to_proto(value: ConflictToken) -> Vec<u8> {
    value.0.to_vec()
}

// These strings also become keys on provider actions after reconciliation.
fn check_scaling_group(
    name: &str,
    scaling: Option<&compute_proto::ComputeConfigScalingGroup>,
) -> Result<(), ProtoConversionError> {
    check_text("ScalingGroup", name).map_err(ProtoConversionError::InvalidArgument)?;
    if let Some(provider) = scaling.and_then(|scaling| scaling.provider.as_ref()) {
        check_text("NexusEndpoint", &provider.nexus_endpoint)
            .map_err(ProtoConversionError::InvalidArgument)?;
    }
    Ok(())
}

fn compute_config_to_domain(value: Option<&compute_proto::ComputeConfig>) -> ComputeConfig {
    ComputeConfig {
        scaling_groups: value
            .map(|config| {
                config
                    .scaling_groups
                    .iter()
                    .map(|(key, group)| (key.clone(), compute_scaling_group_to_domain(group)))
                    .collect()
            })
            .unwrap_or_default(),
    }
}

fn compute_config_scaling_group_updates_to_domain(
    updates: BTreeMap<String, compute_proto::ComputeConfigScalingGroupUpdate>,
) -> BTreeMap<String, ComputeConfigScalingGroupUpdate> {
    updates
        .into_iter()
        .map(|(key, update)| {
            (
                key,
                ComputeConfigScalingGroupUpdate {
                    scaling_group: update
                        .scaling_group
                        .as_ref()
                        .map(compute_scaling_group_to_domain)
                        .unwrap_or_default(),
                    update_mask: update
                        .update_mask
                        .map(|mask| mask.paths)
                        .unwrap_or_default(),
                },
            )
        })
        .collect()
}

fn compute_scaling_group_to_domain(
    group: &compute_proto::ComputeConfigScalingGroup,
) -> ComputeConfigScalingGroup {
    ComputeConfigScalingGroup {
        task_queue_types: group
            .task_queue_types
            .iter()
            .map(|value| deployment_task_queue_type_to_domain(*value))
            .collect(),
        provider: group.provider.as_ref().map(compute_provider_to_domain),
        scaler: group.scaler.as_ref().map(compute_scaler_to_domain),
    }
}

fn compute_provider_to_domain(provider: &compute_proto::ComputeProvider) -> ComputeProvider {
    ComputeProvider {
        provider_type: provider.r#type.clone(),
        details: provider.details.as_ref().map(payload_to_domain),
        nexus_endpoint: provider.nexus_endpoint.clone(),
    }
}

fn compute_scaler_to_domain(scaler: &compute_proto::ComputeScaler) -> ComputeScaler {
    ComputeScaler {
        scaler_type: scaler.r#type.clone(),
        details: scaler.details.as_ref().map(payload_to_domain),
    }
}

fn compute_scaling_group_from_edge(
    group: &ComputeConfigScalingGroup,
) -> compute_proto::ComputeConfigScalingGroup {
    compute_proto::ComputeConfigScalingGroup {
        task_queue_types: group
            .task_queue_types
            .iter()
            .map(|task_queue_type| deployment_task_queue_type_to_proto(*task_queue_type))
            .collect(),
        provider: group.provider.as_ref().map(compute_provider_from_edge),
        scaler: group.scaler.as_ref().map(compute_scaler_from_edge),
    }
}

fn compute_provider_from_edge(provider: &ComputeProvider) -> compute_proto::ComputeProvider {
    compute_proto::ComputeProvider {
        r#type: provider.provider_type.clone(),
        details: provider.details.as_ref().map(payload_from_domain),
        nexus_endpoint: provider.nexus_endpoint.clone(),
    }
}

fn compute_scaler_from_edge(scaler: &ComputeScaler) -> compute_proto::ComputeScaler {
    compute_proto::ComputeScaler {
        r#type: scaler.scaler_type.clone(),
        details: scaler.details.as_ref().map(payload_from_domain),
    }
}

fn worker_deployment_summary_from_edge(
    view: &DeploymentView,
) -> workflowservice::list_worker_deployments_response::WorkerDeploymentSummary {
    let latest_version_summary = view
        .versions
        .iter()
        .max_by_key(|version| version.record.create_time)
        .map(worker_deployment_version_summary_from_edge);
    let current_version_summary = view
        .routing_config
        .current_version
        .as_ref()
        .and_then(|version| find_version(view, version))
        .map(worker_deployment_version_summary_from_edge);
    let ramping_version_summary = view
        .routing_config
        .ramping_version
        .as_ref()
        .and_then(|version| find_version(view, version))
        .map(worker_deployment_version_summary_from_edge);

    workflowservice::list_worker_deployments_response::WorkerDeploymentSummary {
        name: view.name.0.clone(),
        create_time: Some(to_proto_timestamp(view.create_time)),
        routing_config: Some(routing_config_from_edge(&view.routing_config)),
        latest_version_summary,
        current_version_summary,
        ramping_version_summary,
    }
}

#[allow(deprecated)]
fn worker_deployment_version_summary_from_edge(
    view: &VersionView,
) -> deployment_proto::worker_deployment_info::WorkerDeploymentVersionSummary {
    let record = &view.record;
    deployment_proto::worker_deployment_info::WorkerDeploymentVersionSummary {
        // An absent check and a successful check differ even though neither
        // carries an error (service/worker/workerdeployment/compute_util.go:112-122 @ v1.32.0).
        compute_status: view
            .provider_check
            .as_ref()
            .map(|check| deployment_proto::ComputeStatus {
                provider_validation: Some(
                    deployment_proto::compute_status::ProviderValidationStatus {
                        error_message: check.error_message.clone(),
                        last_check_time: Some(to_proto_timestamp(check.checked_at)),
                    },
                ),
            }),
        version: version_string(&view.deployment_name, &view.build_id),
        status: worker_deployment_version_status_to_proto(record.status),
        deployment_version: Some(worker_deployment_version_from_parts(
            &view.deployment_name,
            &view.build_id,
        )),
        create_time: Some(to_proto_timestamp(record.create_time)),
        drainage_status: record
            .drainage_info
            .as_ref()
            .map(|info| version_drainage_status_to_proto(info.status))
            .unwrap_or_else(|| {
                version_drainage_status_to_proto(VersionDrainageStatus::Unspecified)
            }),
        drainage_info: record
            .drainage_info
            .as_ref()
            .map(version_drainage_info_from_edge),
        current_since_time: record.current_since_time.map(to_proto_timestamp),
        ramping_since_time: record.ramping_since_time.map(to_proto_timestamp),
        routing_update_time: record.routing_changed_time.map(to_proto_timestamp),
        first_activation_time: record.first_activation_time.map(to_proto_timestamp),
        last_deactivation_time: record.last_deactivation_time.map(to_proto_timestamp),
        last_current_time: record.last_current_time.map(to_proto_timestamp),
        compute_config: Some(compute_config_summary_from_edge(&record.compute_config)),
    }
}

fn compute_config_summary_from_edge(config: &ComputeConfig) -> compute_proto::ComputeConfigSummary {
    compute_proto::ComputeConfigSummary {
        scaling_groups: config
            .scaling_groups
            .iter()
            .map(|(key, group)| {
                (
                    key.clone(),
                    compute_proto::ComputeConfigScalingGroupSummary {
                        task_queue_types: group
                            .task_queue_types
                            .iter()
                            .map(|task_queue_type| {
                                deployment_task_queue_type_to_proto(*task_queue_type)
                            })
                            .collect(),
                        provider_type: group
                            .provider
                            .as_ref()
                            .map(|provider| provider.provider_type.clone())
                            .unwrap_or_default(),
                    },
                )
            })
            .collect(),
    }
}

fn version_task_queue_from_edge(
    view: &tokeira_runtime::VersionTaskQueueView,
) -> workflowservice::describe_worker_deployment_version_response::VersionTaskQueue {
    let stats_by_priority_key = view
        .stats_by_priority_key
        .as_ref()
        .map(|stats| {
            stats
                .iter()
                .map(|(priority_key, stats)| (*priority_key, broker_backlog_stats_to_proto(*stats)))
                .collect()
        })
        .unwrap_or_default();
    workflowservice::describe_worker_deployment_version_response::VersionTaskQueue {
        name: view.task_queue.name.clone(),
        r#type: deployment_task_queue_type_to_proto(view.task_queue.task_queue_type),
        stats: view.stats.map(broker_backlog_stats_to_proto),
        stats_by_priority_key,
    }
}

fn broker_backlog_stats_to_proto(
    stats: tokeira_runtime::BrokerBacklogStats,
) -> taskqueue_proto::TaskQueueStats {
    task_queue_stats_to_proto(stats.into())
}

fn version_task_queue_info_from_edge(
    view: &tokeira_runtime::VersionTaskQueueView,
) -> deployment_proto::worker_deployment_version_info::VersionTaskQueueInfo {
    deployment_proto::worker_deployment_version_info::VersionTaskQueueInfo {
        name: view.task_queue.name.clone(),
        r#type: deployment_task_queue_type_to_proto(view.task_queue.task_queue_type),
    }
}

fn version_drainage_info_from_edge(info: &DrainageInfo) -> deployment_proto::VersionDrainageInfo {
    deployment_proto::VersionDrainageInfo {
        status: version_drainage_status_to_proto(info.status),
        last_changed_time: Some(to_proto_timestamp(info.last_changed_time)),
        last_checked_time: Some(to_proto_timestamp(info.last_checked_time)),
    }
}

fn worker_deployment_version_from_parts(
    deployment_name: &DeploymentName,
    build_id: &DeploymentBuildId,
) -> deployment_proto::WorkerDeploymentVersion {
    deployment_proto::WorkerDeploymentVersion {
        build_id: build_id.0.clone(),
        deployment_name: deployment_name.0.clone(),
    }
}

fn worker_deployment_version_key_from_edge(
    value: &WorkerDeploymentVersionKey,
) -> deployment_proto::WorkerDeploymentVersion {
    worker_deployment_version_from_parts(&value.deployment_name, &value.build_id)
}

fn find_version<'a>(
    deployment: &'a DeploymentView,
    key: &WorkerDeploymentVersionKey,
) -> Option<&'a VersionView> {
    deployment
        .versions
        .iter()
        .find(|version| version.build_id == key.build_id)
}

fn worker_deployment_version_string_from_key(value: &WorkerDeploymentVersionKey) -> String {
    version_string(&value.deployment_name, &value.build_id)
}

fn version_string(deployment_name: &DeploymentName, build_id: &DeploymentBuildId) -> String {
    // Deprecated v2 deployment response fields retain the v1.31 external version
    // string shape (`common/worker_versioning/worker_versioning.go:1185,1210 @
    // v1.32.0`), while the authoritative fields use `WorkerDeploymentVersion`.
    format!("{}.{}", deployment_name.0, build_id.0)
}

fn deployment_task_queue_type_to_domain(value: i32) -> DeploymentTaskQueueType {
    match enums::TaskQueueType::try_from(value).unwrap_or(enums::TaskQueueType::Unspecified) {
        enums::TaskQueueType::Workflow => DeploymentTaskQueueType::Workflow,
        enums::TaskQueueType::Activity => DeploymentTaskQueueType::Activity,
        enums::TaskQueueType::Nexus => DeploymentTaskQueueType::Nexus,
        enums::TaskQueueType::Unspecified => DeploymentTaskQueueType::Unspecified,
    }
}

fn deployment_task_queue_type_to_proto(value: DeploymentTaskQueueType) -> i32 {
    match value {
        DeploymentTaskQueueType::Unspecified => enums::TaskQueueType::Unspecified as i32,
        DeploymentTaskQueueType::Workflow => enums::TaskQueueType::Workflow as i32,
        DeploymentTaskQueueType::Activity => enums::TaskQueueType::Activity as i32,
        DeploymentTaskQueueType::Nexus => enums::TaskQueueType::Nexus as i32,
    }
}

fn routing_config_update_state_to_proto(value: RoutingConfigUpdateState) -> i32 {
    match value {
        RoutingConfigUpdateState::Unspecified => {
            enums::RoutingConfigUpdateState::Unspecified as i32
        }
        RoutingConfigUpdateState::InProgress => enums::RoutingConfigUpdateState::InProgress as i32,
        RoutingConfigUpdateState::Completed => enums::RoutingConfigUpdateState::Completed as i32,
    }
}

fn worker_deployment_version_status_to_proto(value: WorkerDeploymentVersionStatus) -> i32 {
    match value {
        WorkerDeploymentVersionStatus::Unspecified => {
            enums::WorkerDeploymentVersionStatus::Unspecified as i32
        }
        WorkerDeploymentVersionStatus::Inactive => {
            enums::WorkerDeploymentVersionStatus::Inactive as i32
        }
        WorkerDeploymentVersionStatus::Current => {
            enums::WorkerDeploymentVersionStatus::Current as i32
        }
        WorkerDeploymentVersionStatus::Ramping => {
            enums::WorkerDeploymentVersionStatus::Ramping as i32
        }
        WorkerDeploymentVersionStatus::Draining => {
            enums::WorkerDeploymentVersionStatus::Draining as i32
        }
        WorkerDeploymentVersionStatus::Drained => {
            enums::WorkerDeploymentVersionStatus::Drained as i32
        }
        WorkerDeploymentVersionStatus::Created => {
            enums::WorkerDeploymentVersionStatus::Created as i32
        }
    }
}

fn version_drainage_status_to_proto(value: VersionDrainageStatus) -> i32 {
    match value {
        VersionDrainageStatus::Unspecified => enums::VersionDrainageStatus::Unspecified as i32,
        VersionDrainageStatus::Draining => enums::VersionDrainageStatus::Draining as i32,
        VersionDrainageStatus::Drained => enums::VersionDrainageStatus::Drained as i32,
    }
}

/// Clear buggy SDK eager requests before command translation
/// (`service/frontend/overrides.go:23-56 @ v1.32.0`).
pub(crate) fn disable_eager_activity_for_buggy_clients(
    request: &mut workflowservice::RespondWorkflowTaskCompletedRequest,
    headers: &http::HeaderMap,
) {
    let client = headers
        .get("client-name")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let version = headers
        .get("client-version")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let excluded = match client {
        "temporal-python" => matches!(version, "0.1a1" | "0.1a2" | "0.1b1" | "0.1b2"),
        "temporal-typescript" => semver::Version::parse(version)
            .is_ok_and(|version| version < semver::Version::new(1, 4, 4)),
        _ => false,
    };
    if excluded {
        for command in &mut request.commands {
            if let Some(command::command::Attributes::ScheduleActivityTaskCommandAttributes(
                attributes,
            )) = &mut command.attributes
            {
                attributes.request_eager_execution = false;
            }
        }
    }
}

#[allow(deprecated)]
pub fn respond_completed_request_to_edge(
    req: workflowservice::RespondWorkflowTaskCompletedRequest,
) -> Result<RespondWorkflowTaskCompletedRequest, ProtoConversionError> {
    respond_completed_request_to_edge_with_identities(req, &tokeira_types::RandomIdentities)
}

/// Translate command allocations through the stack source without changing validation order.
pub(crate) fn respond_completed_request_to_edge_with_identities(
    req: workflowservice::RespondWorkflowTaskCompletedRequest,
    identities: &dyn tokeira_types::IdentitySource,
) -> Result<RespondWorkflowTaskCompletedRequest, ProtoConversionError> {
    let options = completion_deployment_options(&req)?;
    translate_completion(req, identities, None, options)
}

/// A negative page number alone is a complete reply. Command validation and
/// translation must agree on which replies have effective commands
/// (service/history/api/respondworkflowtaskcompleted/api.go:278-291,833-840 @ v1.32.0).
pub(crate) fn is_completion_page(
    req: &workflowservice::RespondWorkflowTaskCompletedRequest,
) -> bool {
    req.intermediate_page || req.page_number > 0
}

/// Completion fields the frontend checks before history reads the task or
/// any command (service/frontend/workflow_handler.go:1218-1232 @ v1.32.0).
#[derive(Debug)]
pub(crate) struct CompletionRequestFields {
    completion_deployment: tokeira_runtime::CompletionDeployment,
    deployment_version: Option<WorkerDeploymentVersionRef>,
    worker_deployment_name: Option<String>,
    sticky: Option<tokeira_kernel::StickySpec>,
    /// A refusal history makes only once it has matched the task: an invalid
    /// command sequence, or a NUL in a field Tokeira stores as text. It
    /// travels to the kernel as the completion's only command, so a missing
    /// run, a stale token, a closed run, a pause or a version fault answers
    /// first. A page stores nothing and has none.
    pub(crate) receipt_refusal: Option<String>,
    /// The part of `receipt_refusal` that still applies when the reply is a
    /// heartbeat whose heartbeat has expired. That path records no completed
    /// event, only the sticky queue and the identity Tokeira binds to it
    /// (service/history/api/respondworkflowtaskcompleted/api.go:304-365 @ v1.32.0).
    pub(crate) timeout_refusal: Option<String>,
    /// The ID of the endpoint that a command names, at the command's index. The
    /// check of the commands finds them.
    pub(crate) nexus_endpoint_ids: BTreeMap<usize, String>,
}

/// Use the options validated by [`completion_deployment_options`] before
/// routing. Sticky attribute errors still answer immediately. History checks
/// command order only after matching the task and checking versioning
/// (service/history/api/respondworkflowtaskcompleted/api.go:202-283 and
/// service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-175 @ v1.32.0).
/// Tokeira's NUL checks follow that sequence check, so a retry with a NUL
/// checksum on a completed task answers `Workflow task not found.`.
#[allow(deprecated)] // Wire compatibility still reads the legacy completion fields.
pub(crate) fn completion_request_fields(
    req: &workflowservice::RespondWorkflowTaskCompletedRequest,
    versioned_options: Option<WorkerDeploymentVersionRef>,
) -> Result<CompletionRequestFields, ProtoConversionError> {
    let completion_deployment = if versioned_options.is_some() {
        tokeira_runtime::CompletionDeployment::VersionedOptions
    } else if req.deployment.is_some() {
        tokeira_runtime::CompletionDeployment::Legacy
    } else if enums::VersioningBehavior::try_from(req.versioning_behavior).is_err() {
        // The check tests for any nonzero number after matching the task.
        // Do not reject an unknown number ahead of a stale token
        // (service/history/api/respondworkflowtaskcompleted/api.go:202-229 @ v1.32.0).
        tokeira_runtime::CompletionDeployment::UnknownBehaviorWithoutDeployment
    } else {
        tokeira_runtime::CompletionDeployment::None
    };
    // The name can identify an unversioned worker. Its version, if any,
    // still comes from the legacy pair outside VERSIONED mode
    // (service/history/workflow/workflow_task_state_machine.go:812-839 and
    // common/worker_versioning/worker_versioning.go:234-259 @ v1.32.0).
    let worker_deployment_name = req
        .deployment_options
        .as_ref()
        .and_then(|options| non_empty(options.deployment_name.clone()))
        .or_else(|| worker_deployment_name_from_deprecated_deployment(req.deployment.as_ref()));
    let options_version = versioned_options.clone();
    let deployment_version = versioned_options
        .or_else(|| worker_deployment_version_from_deprecated_deployment(req.deployment.as_ref()));
    let sticky = sticky_spec_from_attributes(
        completion_deployment == tokeira_runtime::CompletionDeployment::Legacy,
        req.sticky_attributes.as_ref(),
    )?;
    let receipt_refusal = if is_completion_page(req) {
        None
    } else {
        command_sequence_error(req.commands.iter().map(declared_command_type))
            .or_else(|| completion_text_error(req, options_version.as_ref(), sticky.as_ref()).err())
    };
    let timeout_refusal = receipt_refusal
        .as_ref()
        .and_then(|_| sticky_text_error(req, sticky.as_ref()).err());
    Ok(CompletionRequestFields {
        completion_deployment,
        deployment_version,
        worker_deployment_name,
        sticky,
        receipt_refusal,
        timeout_refusal,
        nexus_endpoint_ids: BTreeMap::new(),
    })
}

/// The request's own fields that Tokeira stores as text.
#[allow(deprecated)] // Wire compatibility still reads the legacy completion fields.
fn completion_text_error(
    req: &workflowservice::RespondWorkflowTaskCompletedRequest,
    options_version: Option<&WorkerDeploymentVersionRef>,
    sticky: Option<&tokeira_kernel::StickySpec>,
) -> Result<(), String> {
    if let Some(version) = options_version {
        check_version(&version.deployment_name, &version.build_id)?;
    } else if let Some(options) = &req.deployment_options {
        // Outside VERSIONED mode Temporal stores the deployment name and
        // discards the build ID from the options. Only the name needs checking
        // here (service/history/workflow/workflow_task_state_machine.go:812-839
        // and common/worker_versioning/worker_versioning.go:234-250 @ v1.32.0).
        check_text("DeploymentName", &options.deployment_name)?;
    }
    check_text("BinaryChecksum", &req.binary_checksum)?;
    if let Some(stamp) = &req.worker_version_stamp {
        check_text("BuildId", &stamp.build_id)?;
    }
    if let Some(deployment) = &req.deployment {
        check_version(&deployment.series_name, &deployment.build_id)?;
    }
    sticky_text_error(req, sticky)
}

/// The text a sticky affinity stores: its queue and the worker identity
/// Tokeira binds to it. The identity in a task response alone is part of the
/// encoded event, not text.
fn sticky_text_error(
    req: &workflowservice::RespondWorkflowTaskCompletedRequest,
    sticky: Option<&tokeira_kernel::StickySpec>,
) -> Result<(), String> {
    if let Some(sticky) = sticky {
        check_text("TaskQueue", &sticky.queue.0)?;
        check_text("Identity", &req.identity)?;
    }
    Ok(())
}

/// The type history dispatches a wire command on: the declared one, never
/// the attributes (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:289,
/// service/history/api/command_attr_validator.go:637-680 @ v1.32.0). A number
/// the enum does not name is kept, to print as Go prints it.
pub(crate) fn declared_command_type(command: &command::Command) -> Result<enums::CommandType, i32> {
    enums::CommandType::try_from(command.command_type).map_err(|_| command.command_type)
}

/// v1.32.0 checks the order of a completion's commands before it handles any
/// of them. A close command that is not last, or a type it does not know,
/// refuses the call with nothing persisted, even when an earlier command
/// names a missing namespace or fails its own checks
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-175,
/// service/history/api/command_attr_validator.go:637-690 @ v1.32.0). For
/// example `[child, complete, timer]` gives `invalid command sequence:
/// [COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
/// COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, COMMAND_TYPE_START_TIMER],
/// command COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION must be the last
/// command.`, and a command declared `COMMAND_TYPE_UNSPECIFIED` gives
/// `unknown command type: COMMAND_TYPE_UNSPECIFIED`. A type the enum does
/// not name prints as its number. The kernel keeps its own close check for
/// callers that reach it without the edge; every list this check passes, the
/// kernel's passes too.
pub(crate) fn command_sequence_error(
    types: impl Iterator<Item = Result<enums::CommandType, i32>> + Clone,
) -> Option<String> {
    use enums::CommandType;
    fn name(command_type: &Result<CommandType, i32>) -> String {
        match command_type {
            Ok(command_type) => command_type.as_str_name().to_owned(),
            Err(number) => number.to_string(),
        }
    }
    let mut close = None;
    for command_type in types.clone() {
        if let Some(close) = close {
            let sequence: Vec<_> = types.map(|command_type| name(&command_type)).collect();
            return Some(format!(
                "invalid command sequence: [{}], command {} must be the last command.",
                sequence.join(", "),
                name(&Ok(close))
            ));
        }
        match command_type {
            Ok(
                CommandType::ScheduleActivityTask
                | CommandType::RequestCancelActivityTask
                | CommandType::StartTimer
                | CommandType::CancelTimer
                | CommandType::RecordMarker
                | CommandType::RequestCancelExternalWorkflowExecution
                | CommandType::SignalExternalWorkflowExecution
                | CommandType::StartChildWorkflowExecution
                | CommandType::UpsertWorkflowSearchAttributes
                | CommandType::ModifyWorkflowProperties
                | CommandType::ProtocolMessage
                | CommandType::ScheduleNexusOperation
                | CommandType::RequestCancelNexusOperation,
            ) => {}
            Ok(
                closing @ (CommandType::ContinueAsNewWorkflowExecution
                | CommandType::CompleteWorkflowExecution
                | CommandType::FailWorkflowExecution
                | CommandType::CancelWorkflowExecution),
            ) => close = Some(closing),
            other => return Some(format!("unknown command type: {}", name(&other))),
        }
    }
    None
}

/// The failure history gives a command whose attributes are not those of
/// its declared type. History reads the declared type's attributes, which
/// are then unset, so the command fails the task with that type's cause and
/// text (service/history/api/command_attr_validator.go:56-470,
/// components/nexusoperations/workflow/commands.go:43-50,249-256 @ v1.32.0).
/// For example, a declared `COMMAND_TYPE_START_TIMER` that carries complete
/// attributes gives `BAD_START_TIMER_ATTRIBUTES` with `StartTimerCommandAttributes
/// is not set on StartTimerCommand.` A type the sequence check refuses has
/// none.
///
/// Decision: a start-child command without its attributes fails the task
/// the same way. v1.32.0 writes the parent namespace into the absent
/// attributes before it validates them and answers with a recovered panic
/// (`Internal`, nothing persisted), which is a defect, not a contract
/// (workflow_task_completed_handler.go:1161-1170 @ v1.32.0).
pub(crate) fn missing_attributes(command: &command::Command) -> Option<WorkflowCommand> {
    use command::command::Attributes as A;
    use enums::CommandType as T;
    let declared = enums::CommandType::try_from(command.command_type).ok()?;
    let attributes = command.attributes.as_ref();
    let (present, cause, name) = match declared {
        T::ScheduleActivityTask => (
            matches!(
                attributes,
                Some(A::ScheduleActivityTaskCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadScheduleActivityAttributes,
            "ScheduleActivityTask",
        ),
        T::StartTimer => (
            matches!(attributes, Some(A::StartTimerCommandAttributes(_))),
            WorkflowTaskFailedCause::BadStartTimerAttributes,
            "StartTimer",
        ),
        T::CompleteWorkflowExecution => (
            matches!(
                attributes,
                Some(A::CompleteWorkflowExecutionCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::Reported(
                ProtoTaskCause::BadCompleteWorkflowExecutionAttributes as i32,
            ),
            "CompleteWorkflowExecution",
        ),
        T::FailWorkflowExecution => (
            matches!(
                attributes,
                Some(A::FailWorkflowExecutionCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadFailWorkflowExecutionAttributes,
            "FailWorkflowExecution",
        ),
        T::RequestCancelActivityTask => (
            matches!(
                attributes,
                Some(A::RequestCancelActivityTaskCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadRequestCancelActivityAttributes,
            "RequestCancelActivityTask",
        ),
        T::CancelTimer => (
            matches!(attributes, Some(A::CancelTimerCommandAttributes(_))),
            WorkflowTaskFailedCause::BadCancelTimerAttributes,
            "CancelTimer",
        ),
        T::CancelWorkflowExecution => (
            matches!(
                attributes,
                Some(A::CancelWorkflowExecutionCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::Reported(
                ProtoTaskCause::BadCancelWorkflowExecutionAttributes as i32,
            ),
            "CancelWorkflowExecution",
        ),
        T::RequestCancelExternalWorkflowExecution => (
            matches!(
                attributes,
                Some(A::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    _
                ))
            ),
            WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes,
            "RequestCancelExternalWorkflowExecution",
        ),
        T::RecordMarker => (
            matches!(attributes, Some(A::RecordMarkerCommandAttributes(_))),
            WorkflowTaskFailedCause::BadRecordMarkerAttributes,
            "RecordMarker",
        ),
        T::ContinueAsNewWorkflowExecution => (
            matches!(
                attributes,
                Some(A::ContinueAsNewWorkflowExecutionCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadContinueAsNewAttributes,
            "ContinueAsNewWorkflowExecution",
        ),
        T::StartChildWorkflowExecution => (
            matches!(
                attributes,
                Some(A::StartChildWorkflowExecutionCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
            "StartChildWorkflowExecution",
        ),
        T::SignalExternalWorkflowExecution => (
            matches!(
                attributes,
                Some(A::SignalExternalWorkflowExecutionCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes,
            "SignalExternalWorkflowExecution",
        ),
        T::UpsertWorkflowSearchAttributes => (
            matches!(
                attributes,
                Some(A::UpsertWorkflowSearchAttributesCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadSearchAttributes,
            "UpsertWorkflowSearchAttributes",
        ),
        T::ProtocolMessage => (
            matches!(attributes, Some(A::ProtocolMessageCommandAttributes(_))),
            WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage,
            "ProtocolMessage",
        ),
        T::ModifyWorkflowProperties => (
            matches!(
                attributes,
                Some(A::ModifyWorkflowPropertiesCommandAttributes(_))
            ),
            WorkflowTaskFailedCause::BadModifyWorkflowPropertiesAttributes,
            "ModifyWorkflowProperties",
        ),
        T::ScheduleNexusOperation => {
            if matches!(
                attributes,
                Some(A::ScheduleNexusOperationCommandAttributes(_))
            ) {
                return None;
            }
            return Some(WorkflowCommand::MissingAttributes {
                cause: WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes,
                message: "empty ScheduleNexusOperationCommandAttributes".to_owned(),
            });
        }
        T::RequestCancelNexusOperation => {
            if matches!(
                attributes,
                Some(A::RequestCancelNexusOperationCommandAttributes(_))
            ) {
                return None;
            }
            return Some(WorkflowCommand::MissingAttributes {
                cause: WorkflowTaskFailedCause::Reported(
                    ProtoTaskCause::BadRequestCancelNexusOperationAttributes as i32,
                ),
                message: "empty CancelNexusOperationCommandAttributes".to_owned(),
            });
        }
        T::Unspecified => return None,
    };
    (!present).then(|| WorkflowCommand::MissingAttributes {
        cause,
        message: format!("{name}CommandAttributes is not set on {name}Command."),
    })
}

/// Check the request, then translate its commands.
pub(crate) fn translate_completion(
    req: workflowservice::RespondWorkflowTaskCompletedRequest,
    identities: &dyn tokeira_types::IdentitySource,
    refusal: Option<(usize, WorkflowCommand)>,
    versioned_options: Option<WorkerDeploymentVersionRef>,
) -> Result<RespondWorkflowTaskCompletedRequest, ProtoConversionError> {
    let fields = completion_request_fields(&req, versioned_options)?;
    translate_checked_completion(req, fields, identities, refusal)
}

/// Whether translation has already found that history refuses this command. A
/// deferred fault counts too: the namespace decides only which text the command is
/// refused with.
fn is_refused(command: &WorkflowCommand, admission: Option<&CommandAdmission>) -> bool {
    matches!(
        command,
        WorkflowCommand::InvalidSearchAttributes { .. }
            | WorkflowCommand::InvalidDuration { .. }
            | WorkflowCommand::InvalidNexusOperation { .. }
            | WorkflowCommand::UnresolvedTargetNamespace { .. }
            | WorkflowCommand::MissingAttributes { .. }
            | WorkflowCommand::ProtocolMessage {
                body: tokeira_kernel::UpdateProtocolBody::UnresolvedMessage { .. }
                    | tokeira_kernel::UpdateProtocolBody::Unreadable { .. }
                    | tokeira_kernel::UpdateProtocolBody::Unsupported { .. },
                ..
            }
            | WorkflowCommand::RefusedOnReceipt { .. }
    ) || admission.is_some_and(|deferred| {
        deferred.external_error.is_some()
            || deferred.timing_error.is_some()
            || deferred.priority_error.is_some()
    })
}

/// Translate a completion whose request fields have been checked.
///
/// An SDK answers an update in two pieces: a `ProtocolMessage` command that holds
/// only a message ID, and the message itself in the request's `messages`.
/// `protocol_message_command` reads the message at the command's place, and reads a
/// message that no command names after the last command.
///
/// A refusal replaces the command at its wire index. No command after a refused
/// one is translated, whether the refusal came with the request or was found
/// here: history stops at the first command that fails
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-185 @ v1.32.0).
/// Match it before inserting unreferenced protocol messages, which can change
/// a command's position in history.
#[allow(deprecated)] // Wire compatibility still reads the legacy completion fields.
pub(crate) fn translate_checked_completion(
    mut req: workflowservice::RespondWorkflowTaskCompletedRequest,
    mut fields: CompletionRequestFields,
    identities: &dyn tokeira_types::IdentitySource,
    mut refusal: Option<(usize, WorkflowCommand)>,
) -> Result<RespondWorkflowTaskCompletedRequest, ProtoConversionError> {
    let wire_completion_empty = req.commands.is_empty() && req.messages.is_empty();
    // Decoding a page could reject a partial protocol message or allocate
    // child IDs before even matching the task.
    let paginated = is_completion_page(&req);
    // A refusal on receipt stops history before the first command, so no
    // command or message is decoded.
    let receipt_refusal = fields.receipt_refusal.take();
    let timeout_refusal = fields.timeout_refusal.take();
    if paginated || receipt_refusal.is_some() {
        req.commands.clear();
        req.messages.clear();
    }
    // Index messages by ID so ProtocolMessage commands can
    // look up their corresponding message body. The original request order
    // is preserved separately: messages NOT referenced by any command are
    // processed in request order (`msgs.TakeRemaining`,
    // workflow_task_completed_handler.go @ v1.32.0).
    let message_order: Vec<String> = req.messages.iter().map(|m| m.id.clone()).collect();
    let mut messages_by_id: std::collections::HashMap<String, _> = req
        .messages
        .into_iter()
        .map(|m| (m.id.clone(), m))
        .collect();

    // The completing worker's namespace: child commands that omit their own
    // namespace inherit it (workflow_task_completed_handler.go @ v1.32.0).
    let request_namespace = req.namespace.clone();

    let mut commands = Vec::new();
    let mut stopped = false;
    for (index, mut cmd) in req.commands.into_iter().enumerate() {
        // The original header belongs to the scheduled event. A start can
        // derive a different Operation-Timeout on each attempt, while cancel
        // reads the caller's value (components/nexusoperations/workflow/commands.go:162-166,231
        // and components/nexusoperations/executors.go:240-247,844-851 @ v1.32.0).
        let nexus_header = match &mut cmd.attributes {
            Some(command::command::Attributes::ScheduleNexusOperationCommandAttributes(attrs)) => {
                std::mem::take(&mut attrs.nexus_header)
                    .into_iter()
                    .map(|(key, value)| (key.to_lowercase(), value))
                    .collect()
            }
            _ => BTreeMap::new(),
        };
        let nexus_endpoint_id = fields.nexus_endpoint_ids.remove(&index).unwrap_or_default();
        let annotations = if cmd.event_group_markers.is_empty()
            && cmd.user_metadata.is_none()
            && nexus_header.is_empty()
            && nexus_endpoint_id.is_empty()
        {
            None
        } else {
            Some(CommandAnnotations {
                nexus_header,
                nexus_endpoint_id,
                event_group_markers: std::mem::take(&mut cmd.event_group_markers)
                    .into_iter()
                    .map(marker_to_domain)
                    .collect(),
                user_metadata: cmd.user_metadata.take().map(|metadata| {
                    tokeira_kernel::UserMetadata {
                        summary: metadata.summary.as_ref().map(payload_to_domain),
                        details: metadata.details.as_ref().map(payload_to_domain),
                    }
                }),
            })
        };
        let sizes = command_payload_sizes(&cmd);
        if let Some((_, sentinel)) = refusal.take_if(|(failed, _)| *failed == index) {
            commands.push((sentinel, sizes, annotations, None));
            stopped = true;
            break;
        }
        if let Some(missing) = missing_attributes(&cmd) {
            commands.push((missing, sizes, annotations, None));
            stopped = true;
            break;
        }
        let mut admission = CommandAdmission::default();
        match proto_command_to_workflow_command_with_identities(
            cmd,
            &request_namespace,
            identities,
            &mut admission,
        ) {
            Ok(WorkflowCommand::ProtocolMessage { message_id, .. }) => {
                // Resolve the body from the messages index. A command
                // referencing an ABSENT message id cannot be resolved here, so
                // it is forwarded as an `UnresolvedMessage` sentinel: the kernel
                // fails the workflow task with
                // `BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE` and the runtime aborts
                // the Sent update waiters, exactly as for every other bad update
                // message (v1.32.0's 'ProtocolMessageCommand referenced absent
                // message ID', workflow_task_completed_handler.go @ v1.32.0;
                // spec speculative-wft Req 6.1). Routing it through the kernel
                // seam keeps the caller-visible WorkflowNotReady abort uniform
                // (`TestValidateWorkerMessages/command-reference-missed-message`).
                if let Some(msg) = messages_by_id.remove(&message_id) {
                    let sizes = protocol_message_sizes(msg.body.as_ref());
                    commands.push((protocol_message_command(msg), sizes, annotations, None));
                } else {
                    commands.push((
                        WorkflowCommand::ProtocolMessage {
                            message_id: message_id.clone(),
                            body: tokeira_kernel::UpdateProtocolBody::UnresolvedMessage {
                                message_id,
                            },
                        },
                        CommandPayloadSizes::default(),
                        annotations,
                        None,
                    ));
                }
            }
            Ok(cmd) => commands.push((
                cmd,
                sizes,
                annotations,
                (admission != CommandAdmission::default()).then_some(admission),
            )),
            Err(e) => return Err(e),
        }
        if commands
            .last()
            .is_some_and(|(command, _, _, admission)| is_refused(command, admission.as_ref()))
        {
            stopped = true;
            break;
        }
    }

    // A message that no PROTOCOL_MESSAGE command names is still processed: a
    // worker needs the command only to place the message among the others. History
    // takes these messages after every command, a close included, in the order of
    // the request. A worker that wants an update recorded before the run closes
    // therefore names its messages ahead of the close.
    //
    // A refused command stops history before these messages, so they are not
    // decoded: a malformed one cannot replace the refusal
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:179-207 @ v1.32.0).
    if let Some(message) = receipt_refusal {
        commands.push((
            WorkflowCommand::RefusedOnReceipt {
                message,
                on_timeout: timeout_refusal,
            },
            CommandPayloadSizes::default(),
            None,
            None,
        ));
    }
    for id in message_order.iter().filter(|_| !stopped) {
        if let Some(msg) = messages_by_id.remove(id) {
            let sizes = protocol_message_sizes(msg.body.as_ref());
            commands.push((protocol_message_command(msg), sizes, None, None));
        }
    }
    let mut command_annotations = BTreeMap::new();
    let mut command_admission = BTreeMap::new();
    let (commands, command_sizes): (Vec<_>, Vec<_>) = commands
        .into_iter()
        .enumerate()
        .map(|(index, (command, sizes, annotations, admission))| {
            if let Some(admission) = admission {
                command_admission.insert(index, admission);
            }
            if let Some(annotations) = annotations {
                command_annotations.insert(index, annotations);
            }
            (command, sizes)
        })
        .unzip();
    let remaining_messages: Vec<ProtocolMessageDto> = Vec::new();
    let CompletionRequestFields {
        completion_deployment,
        deployment_version,
        worker_deployment_name,
        sticky,
        receipt_refusal: _,
        timeout_refusal: _,
        nexus_endpoint_ids: _,
    } = fields;

    Ok(RespondWorkflowTaskCompletedRequest {
        namespace: request_namespace,
        task_token: req.task_token,
        identity: req.identity,
        sdk_metadata: req.sdk_metadata.map(|metadata| metadata.encode_to_vec()),
        metering_metadata: req
            .metering_metadata
            .map(|metadata| metadata.encode_to_vec()),
        worker_version: {
            let stamp = req.worker_version_stamp.map(worker_stamp);
            if stamp.is_some() || !req.binary_checksum.is_empty() {
                Some(WorkflowTaskWorkerVersion {
                    binary_checksum: req.binary_checksum,
                    stamp,
                })
            } else {
                None
            }
        },
        // Only a legacy deployment can admit a specified behavior alongside
        // non-versioned options. Preserve a missing-deployment error for the
        // runtime's task check (service/history/api/respondworkflowtaskcompleted/api.go:221-229
        // and service/history/workflow/workflow_task_state_machine.go:818-823 @ v1.32.0).
        versioning_behavior: if completion_deployment
            == tokeira_runtime::CompletionDeployment::UnknownBehaviorWithoutDeployment
            || (completion_deployment == tokeira_runtime::CompletionDeployment::Legacy
                && req.deployment_options.is_some())
        {
            VersioningBehavior::Unspecified
        } else {
            versioning_behavior_from_proto(req.versioning_behavior)?
        },
        deployment_version,
        worker_deployment_name,
        sticky,
        resource_id: req.resource_id,
        worker_instance_key: req.worker_instance_key,
        worker_control_task_queue: req.worker_control_task_queue,
        client_discards_speculative_with_events: req
            .capabilities
            .is_some_and(|capabilities| capabilities.discard_speculative_workflow_task_with_events),
        commands,
        command_annotations,
        command_admission,
        command_sizes,
        paginated,
        completion_deployment,
        wire_completion_empty,
        force_create_new_workflow_task: req.force_create_new_workflow_task,
        return_new_workflow_task: req.return_new_workflow_task,
        query_results: req
            .query_results
            .into_iter()
            .map(|(id, result)| {
                let dto = match enums::QueryResultType::try_from(result.result_type)
                    .unwrap_or(enums::QueryResultType::Failed)
                {
                    // An answer over the blob size limit fails that query
                    // (`handleBufferedQueries`, respondworkflowtaskcompleted/
                    // api.go:1038-1073 @ v1.32.0; `workflow-task-command-limits`
                    // criterion 2.11).
                    enums::QueryResultType::Answered
                        if payload_limits::blob_exceeds_limit(
                            payload_limits::encoded_size(result.answer.as_ref()),
                            "ConsistentQuery",
                        ) =>
                    {
                        QueryResultDto::ResultTooLarge
                    }
                    enums::QueryResultType::Answered => QueryResultDto::Answered {
                        result: result
                            .answer
                            .as_ref()
                            .map(payloads_to_domain)
                            .unwrap_or_default(),
                    },
                    enums::QueryResultType::Failed | enums::QueryResultType::Unspecified => {
                        QueryResultDto::Failed {
                            error_message: result.error_message,
                            failure: result
                                .failure
                                .as_ref()
                                .map(tokeira_proto::conversions::common::failure_to_payload),
                        }
                    }
                };
                Ok((id, dto))
            })
            .collect::<Result<_, ProtoConversionError>>()?,
        messages: remaining_messages,
    })
}

/// Read a protocol message for the kernel.
///
/// A message that can't be read becomes a command that refuses the reply when
/// history reaches it, and not an error here: a command before it may still be
/// refused by the namespace's settings or by the run, and then that refusal is the
/// answer. One that names no protocol ends the call and records nothing. One of
/// another protocol, or whose body can't be decoded, fails the workflow task
/// (common/protocol/naming.go:44-63,
/// service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:391-436
/// @ v1.32.0).
fn protocol_message_command(message: protocol_proto::Message) -> WorkflowCommand {
    let refused = |message: String| WorkflowCommand::RefusedOnReceipt {
        message,
        on_timeout: None,
    };
    let Some(body) = message.body else {
        return refused("nil message body".to_owned());
    };
    // Go's `Any` gives no name when what follows the last slash isn't a valid one.
    let name = body.type_url.rsplit('/').next().unwrap_or_default();
    let identifier = |part: &str| {
        part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    if !name.split('.').all(identifier) {
        return refused("no message name specified".to_owned());
    }
    let Some((protocol, kind)) = name.rsplit_once('.') else {
        return refused(format!(
            "failed to extract protocol type: no . found in \"{name}\""
        ));
    };
    let update_id = message.protocol_instance_id;
    let body = if protocol == "temporal.api.update.v1" {
        update_message_body(kind, &body.value, update_id.clone()).unwrap_or_else(|reason| {
            tokeira_kernel::UpdateProtocolBody::Unreadable {
                update_id: Some(update_id),
                message: format!("unable to unmarshal request: {reason}"),
            }
        })
    } else {
        tokeira_kernel::UpdateProtocolBody::Unreadable {
            update_id: None,
            message: format!("unsupported protocol type {protocol}"),
        }
    };
    WorkflowCommand::ProtocolMessage {
        message_id: message.id,
        body,
    }
}

/// Go's reason why protobuf bytes can't be decoded. It tells a string that isn't
/// UTF-8 from broken wire data (protobuf-go v1.36.11 internal/impl/codec_field.go:19,
/// decode.go:19 and internal/errors/errors.go:26-38).
fn go_decode_reason(error: prost::DecodeError) -> &'static str {
    // prost 0.14.3 keeps DecodeErrorKind private (src/error.rs:106,157-159).
    if error
        .to_string()
        .ends_with("invalid string value: data is not UTF-8 encoded")
    {
        "string field contains invalid UTF-8"
    } else {
        "proto: cannot parse invalid wire-format data"
    }
}

/// Decode the body of an update message, or give Go's reason why it can't be
/// (`UnmarshalNew`, service/history/workflow/update/update.go:522-525 @ v1.32.0).
///
/// The Temporal update protocol uses three message types — `Acceptance`,
/// `Response`, and `Rejection`.
/// `Response` bodies carry an `Outcome` that can be either `Success` or
/// `Failure`; a `Failure` outcome is a COMPLETED update whose handler failed
/// post-acceptance — NOT a rejection (rejections arrive as `Rejection`
/// messages; spec speculative-wft Req 7.2,
/// mutable_state_impl.go:5652-5771 @ v1.32.0). An `Outcome` that is set but
/// holds neither completes the update too: v1.32.0 checks only that it is set
/// (`validateResponseMsg`, `update/validation.go:80-88 @ v1.32.0`).
pub(super) fn update_message_body(
    kind: &str,
    value: &[u8],
    protocol_instance_id: String,
) -> Result<tokeira_kernel::UpdateProtocolBody, &'static str> {
    match kind {
        "Acceptance" => {
            let acceptance =
                tokeira_proto::public::temporal::api::update::v1::Acceptance::decode(value)
                    .map_err(go_decode_reason)?;
            // The worker's echo of the request stands in for an update the
            // owner no longer holds: v1.32.0 rebuilds the update from it
            // (`TryResurrect`,
            // `service/history/workflow/update/registry.go:238-281
            // @ v1.32.0`). The owner's own request replaces it when the
            // update registry holds one (workflow_service.rs).
            let accepted_request = acceptance.accepted_request.as_ref().map(|request| {
                crate::translate::history_serializer::update_request_from_proto(
                    &protocol_instance_id,
                    request,
                )
            });
            // An acceptance that names no request message reaches the run, which
            // fails the workflow task after its other checks
            // (`update/validation.go:73-79 @ v1.32.0`).
            if acceptance.accepted_request_message_id.is_empty() {
                return Ok(
                    tokeira_kernel::UpdateProtocolBody::AcceptedWithoutMessageId {
                        update_id: protocol_instance_id,
                        has_request: accepted_request.is_some(),
                        sequencing_event_id: acceptance.accepted_request_sequencing_event_id,
                    },
                );
            }
            Ok(tokeira_kernel::UpdateProtocolBody::Accepted {
                accepted_request,
                update_id: protocol_instance_id,
                sequencing_event_id: acceptance.accepted_request_sequencing_event_id,
            })
        }
        "Response" => {
            let response =
                tokeira_proto::public::temporal::api::update::v1::Response::decode(value)
                    .map_err(go_decode_reason)?;
            // The completed event records the response's own meta, so the
            // identity is the worker's (`update/update.go:775-785 @ v1.32.0`).
            // The kernel checks that the response names the update, so the
            // meta's own update ID travels with it; no `meta` is `None`
            // (`validateResponseMsg`, `update/validation.go:80-88 @ v1.32.0`).
            let meta_update_id = response.meta.as_ref().map(|meta| meta.update_id.clone());
            let identity = response.meta.map(|meta| meta.identity).unwrap_or_default();
            // A response without an outcome reaches the run, which fails the
            // workflow task after the update's state and meta checks
            // (`update/validation.go:80-88 @ v1.32.0`).
            let Some(outcome) = response.outcome else {
                return Ok(tokeira_kernel::UpdateProtocolBody::ResponseWithoutOutcome {
                    update_id: protocol_instance_id,
                    meta_update_id,
                });
            };
            match outcome.value {
                Some(
                    tokeira_proto::public::temporal::api::update::v1::outcome::Value::Success(
                        payloads,
                    ),
                ) => Ok(tokeira_kernel::UpdateProtocolBody::Completed {
                    update_id: protocol_instance_id,
                    result: payloads_to_domain(&payloads),
                    failure: None,
                    identity,
                    meta_update_id,
                }),
                Some(
                    tokeira_proto::public::temporal::api::update::v1::outcome::Value::Failure(
                        failure,
                    ),
                ) => Ok(tokeira_kernel::UpdateProtocolBody::Completed {
                    update_id: protocol_instance_id,
                    result: Payloads::default(),
                    failure: Some(failure_to_payload(&failure)),
                    identity,
                    meta_update_id,
                }),
                None => Ok(
                    tokeira_kernel::UpdateProtocolBody::CompletedWithEmptyOutcome {
                        update_id: protocol_instance_id,
                        identity,
                        meta_update_id,
                    },
                ),
            }
        }
        "Rejection" => {
            let rejection =
                tokeira_proto::public::temporal::api::update::v1::Rejection::decode(value)
                    .map_err(go_decode_reason)?;
            // A worker may reject without saying why. v1.32.0 accepts that and
            // ends the update with a failure outcome that holds no failure
            // (service/history/workflow/update/validation.go:92-96,
            // update.go:745-790 @ v1.32.0).
            Ok(tokeira_kernel::UpdateProtocolBody::Rejected {
                update_id: protocol_instance_id,
                has_request: rejection.rejected_request.is_some(),
                failure: rejection
                    .failure
                    .as_ref()
                    .map(failure_to_payload)
                    .unwrap_or_else(absent_failure_payload),
            })
        }
        _ => {
            // Go decodes every message that its package has, and only then asks
            // whether a worker sends it. `%T` prints the package's own name
            // (service/history/workflow/update/update.go:522-546 @ v1.32.0).
            match kind {
                "Input" => update::Input::decode(value).map(drop),
                "Meta" => update::Meta::decode(value).map(drop),
                "Outcome" => update::Outcome::decode(value).map(drop),
                "Request" => update::Request::decode(value).map(drop),
                "UpdateRef" => update::UpdateRef::decode(value).map(drop),
                "WaitPolicy" => update::WaitPolicy::decode(value).map(drop),
                _ => return Err("proto: not found"),
            }
            .map_err(go_decode_reason)?;
            Ok(tokeira_kernel::UpdateProtocolBody::Unsupported {
                update_id: protocol_instance_id,
                message: format!("Message type *update.{kind} not supported"),
            })
        }
    }
}

pub fn describe_request_to_edge(
    req: workflowservice::DescribeWorkflowExecutionRequest,
) -> Result<DescribeWorkflowExecutionRequest, ProtoConversionError> {
    // service/frontend/workflow_handler.go:3307-3309 @ v1.32.0.
    let (execution, run_id) = validate_execution(req.execution.as_ref())?;
    Ok(DescribeWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
    })
}

// The maximum also supplies the default when the client omits the size
// or sends a nonpositive value (service/frontend/workflow_handler.go:2736-2739
// and chasm/lib/activity/frontend.go:186-189 @ v1.32.0).
fn visibility_page_size(requested: i32) -> usize {
    let maximum = frontend_visibility_max_page_size();
    if requested <= 0 {
        maximum
    } else {
        (requested as usize).min(maximum)
    }
}

pub fn list_request_to_edge(
    req: workflowservice::ListWorkflowExecutionsRequest,
) -> Result<ListWorkflowExecutionsRequest, ProtoConversionError> {
    Ok(ListWorkflowExecutionsRequest {
        namespace: req.namespace,
        query: non_empty(req.query),
        page_size: visibility_page_size(req.page_size),
        next_page_token: if req.next_page_token.is_empty() {
            None
        } else {
            Some(String::from_utf8_lossy(&req.next_page_token).into_owned())
        },
    })
}

/// Translates the deprecated open-visibility request into the modern query DTO.
pub fn list_open_request_to_edge(
    req: workflowservice::ListOpenWorkflowExecutionsRequest,
) -> Result<ListWorkflowExecutionsRequest, ProtoConversionError> {
    // v1.32.0 implements legacy visibility by constructing a modern query:
    // open lists force `ExecutionStatus = Running`, while closed lists force
    // `ExecutionStatus != Running` (`service/frontend/workflow_handler.go:2513`
    // and `:2614 @ v1.32.0`). The edge mirrors that wrapper instead of adding
    // a separate projection API.
    legacy_list_request_to_edge(
        req.namespace,
        req.maximum_page_size,
        req.next_page_token,
        "ExecutionStatus = 'Running'",
        legacy_start_time_query(req.start_time_filter.as_ref(), "StartTime")?,
        legacy_open_filter_query(req.filters.as_ref()),
    )
}

/// Translates the deprecated closed-visibility request into the modern query DTO.
pub fn list_closed_request_to_edge(
    req: workflowservice::ListClosedWorkflowExecutionsRequest,
) -> Result<ListWorkflowExecutionsRequest, ProtoConversionError> {
    legacy_list_request_to_edge(
        req.namespace,
        req.maximum_page_size,
        req.next_page_token,
        "ExecutionStatus != 'Running'",
        legacy_start_time_query(req.start_time_filter.as_ref(), "CloseTime")?,
        legacy_closed_filter_query(req.filters.as_ref())?,
    )
}

/// Translates deprecated scan listing as a compatibility wrapper over modern visibility.
pub fn scan_request_to_edge(
    req: workflowservice::ScanWorkflowExecutionsRequest,
) -> Result<ListWorkflowExecutionsRequest, ProtoConversionError> {
    Ok(ListWorkflowExecutionsRequest {
        namespace: req.namespace,
        query: non_empty(req.query),
        page_size: req.page_size.max(0) as usize,
        next_page_token: bytes_page_token(req.next_page_token),
    })
}

fn legacy_list_request_to_edge(
    namespace: String,
    page_size: i32,
    next_page_token: Vec<u8>,
    status_query: &str,
    time_query: Option<String>,
    filter_query: Option<String>,
) -> Result<ListWorkflowExecutionsRequest, ProtoConversionError> {
    let mut clauses = vec![status_query.to_string()];
    clauses.extend(time_query);
    clauses.extend(filter_query);
    Ok(ListWorkflowExecutionsRequest {
        namespace,
        query: Some(clauses.join(" AND ")),
        page_size: legacy_page_size(page_size),
        next_page_token: bytes_page_token(next_page_token),
    })
}

fn legacy_page_size(page_size: i32) -> usize {
    if page_size <= 0 {
        tokeira_projection::MAX_PAGE_SIZE
    } else {
        (page_size as usize).min(tokeira_projection::MAX_PAGE_SIZE)
    }
}

fn bytes_page_token(value: Vec<u8>) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(String::from_utf8_lossy(&value).into_owned())
    }
}

fn legacy_start_time_query(
    filter: Option<&tokeira_proto::public::temporal::api::filter::v1::StartTimeFilter>,
    field: &str,
) -> Result<Option<String>, ProtoConversionError> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    let earliest = filter
        .earliest_time
        .as_ref()
        .map(proto_timestamp_to_offset)
        .transpose()?;
    let latest = filter
        .latest_time
        .as_ref()
        .map(proto_timestamp_to_offset)
        .transpose()?;
    match (earliest, latest) {
        (Some(earliest), Some(latest)) if earliest > latest => {
            Err(ProtoConversionError::InvalidArgument(
                "EarliestTime is greater than LatestTime.".to_string(),
            ))
        }
        (Some(earliest), Some(latest)) if earliest == latest => Ok(Some(format!(
            "{field} = '{}'",
            format_visibility_time(earliest)?
        ))),
        (Some(earliest), Some(latest)) => Ok(Some(format!(
            "{field} BETWEEN '{}' AND '{}'",
            format_visibility_time(earliest)?,
            format_visibility_time(latest)?
        ))),
        (Some(earliest), None) => Ok(Some(format!(
            "{field} >= '{}'",
            format_visibility_time(earliest)?
        ))),
        (None, Some(latest)) => Ok(Some(format!(
            "{field} <= '{}'",
            format_visibility_time(latest)?
        ))),
        (None, None) => Ok(None),
    }
}

fn legacy_open_filter_query(
    filter: Option<&workflowservice::list_open_workflow_executions_request::Filters>,
) -> Option<String> {
    use workflowservice::list_open_workflow_executions_request::Filters;
    match filter {
        Some(Filters::ExecutionFilter(filter)) => Some(format!(
            "WorkflowId = '{}'",
            quote_visibility_value(&filter.workflow_id)
        )),
        Some(Filters::TypeFilter(filter)) => Some(format!(
            "WorkflowType = '{}'",
            quote_visibility_value(&filter.name)
        )),
        None => None,
    }
}

fn legacy_closed_filter_query(
    filter: Option<&workflowservice::list_closed_workflow_executions_request::Filters>,
) -> Result<Option<String>, ProtoConversionError> {
    use workflowservice::list_closed_workflow_executions_request::Filters;
    match filter {
        Some(Filters::ExecutionFilter(filter)) => Ok(Some(format!(
            "WorkflowId = '{}'",
            quote_visibility_value(&filter.workflow_id)
        ))),
        Some(Filters::TypeFilter(filter)) => Ok(Some(format!(
            "WorkflowType = '{}'",
            quote_visibility_value(&filter.name)
        ))),
        Some(Filters::StatusFilter(filter)) => {
            let status = enums::WorkflowExecutionStatus::try_from(filter.status)
                .unwrap_or(enums::WorkflowExecutionStatus::Unspecified);
            let Some(status_name) = visibility_status_name(status) else {
                return Err(ProtoConversionError::InvalidArgument(
                    "StatusFilter must be specified and must be not Running.".to_string(),
                ));
            };
            Ok(Some(format!("ExecutionStatus = '{status_name}'")))
        }
        None => Ok(None),
    }
}

fn visibility_status_name(status: enums::WorkflowExecutionStatus) -> Option<&'static str> {
    use enums::WorkflowExecutionStatus as Status;
    match status {
        Status::Completed => Some("Completed"),
        Status::Failed => Some("Failed"),
        // The closed-list filter uses the API enum's short name
        // (service/frontend/workflow_handler.go:2697-2703 @ v1.32.0).
        Status::Canceled => Some("Canceled"),
        Status::Terminated => Some("Terminated"),
        Status::ContinuedAsNew => Some("ContinuedAsNew"),
        Status::TimedOut => Some("TimedOut"),
        Status::Paused => Some("Paused"),
        Status::Unspecified | Status::Running => None,
    }
}

pub(super) fn proto_timestamp_to_offset(
    value: &prost_types::Timestamp,
) -> Result<OffsetDateTime, ProtoConversionError> {
    OffsetDateTime::from_unix_timestamp(value.seconds)
        .and_then(|time| time.replace_nanosecond(value.nanos as u32))
        .map_err(|err| ProtoConversionError::InvalidTimestamp(err.to_string()))
}

fn format_visibility_time(value: OffsetDateTime) -> Result<String, ProtoConversionError> {
    value
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|err| ProtoConversionError::InvalidTimestamp(err.to_string()))
}

fn quote_visibility_value(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\'', "\\'")
}

/// Preserve the whole query so the converter can distinguish clauses from quoted text.
pub fn count_request_to_edge(
    req: workflowservice::CountWorkflowExecutionsRequest,
) -> Result<CountWorkflowExecutionsRequest, ProtoConversionError> {
    Ok(CountWorkflowExecutionsRequest {
        namespace: req.namespace,
        query: non_empty(req.query),
    })
}

pub fn list_activity_request_to_edge(
    req: workflowservice::ListActivityExecutionsRequest,
) -> Result<ListActivityExecutionsRequest, ProtoConversionError> {
    Ok(ListActivityExecutionsRequest {
        namespace: req.namespace,
        query: non_empty(req.query),
        page_size: visibility_page_size(req.page_size),
        next_page_token: if req.next_page_token.is_empty() {
            None
        } else {
            Some(String::from_utf8_lossy(&req.next_page_token).into_owned())
        },
    })
}

/// Leave field resolution to the converter, which knows the activity aliases.
pub fn count_activity_request_to_edge(
    req: workflowservice::CountActivityExecutionsRequest,
) -> Result<CountActivityExecutionsRequest, ProtoConversionError> {
    Ok(CountActivityExecutionsRequest {
        namespace: req.namespace,
        query: non_empty(req.query),
    })
}

pub fn register_namespace_request_to_edge(
    req: workflowservice::RegisterNamespaceRequest,
) -> Result<EdgeRegisterNamespaceRequest, ProtoConversionError> {
    // The edge refuses a bad retention, after authorization and after the
    // global flag (`service/frontend/namespace_handler.go:102-120 @ v1.32.0`).
    Ok(EdgeRegisterNamespaceRequest {
        namespace: req.namespace,
        description: req.description,
        owner_email: req.owner_email,
        data: req.data,
        retention: requested_retention(req.workflow_execution_retention_period.as_ref()),
        is_global_namespace: req.is_global_namespace,
    })
}

/// Read a request's retention period for the edge to judge. An absent period
/// reads as zero and one over 100 years is capped
/// (`service/frontend/namespace_handler.go:1116-1120`;
/// `common/primitives/timestamp/duration.go @ v1.32.0`).
fn requested_retention(value: Option<&prost_types::Duration>) -> RequestedRetention {
    match validate_and_cap_proto_duration(value) {
        Ok(period) => RequestedRetention::Period(period),
        Err(_) => RequestedRetention::Malformed,
    }
}

/// Translate `UpdateNamespaceRequest` proto into the edge DTO.
///
/// `update_info` is optional on the wire; when absent the request changes
/// nothing, which maps to `NamespaceStateUpdate::Unspecified` with no
/// metadata changes (v1.32.0 `validateStateUpdate` treats `UpdateInfo == nil`
/// as "no change"). Empty descriptions and owner emails leave stored values
/// unchanged; data is merged by key, with an empty map changing nothing
/// (`service/frontend/namespace_handler.go:456-468, 977-987 @ v1.32.0`).
pub fn update_namespace_request_to_edge(
    req: workflowservice::UpdateNamespaceRequest,
) -> Result<EdgeUpdateNamespaceRequest, ProtoConversionError> {
    let (state, description, owner_email, data) = match req.update_info {
        Some(info) => {
            let state = match enums::NamespaceState::try_from(info.state).map_err(|_| {
                ProtoConversionError::MissingField("UpdateNamespaceRequest.update_info.state")
            })? {
                enums::NamespaceState::Unspecified => NamespaceStateUpdate::Unspecified,
                enums::NamespaceState::Registered => NamespaceStateUpdate::Registered,
                enums::NamespaceState::Deprecated => NamespaceStateUpdate::Deprecated,
                enums::NamespaceState::Deleted => NamespaceStateUpdate::Deleted,
            };
            (
                state,
                non_empty(info.description),
                non_empty(info.owner_email),
                info.data,
            )
        }
        None => (
            NamespaceStateUpdate::Unspecified,
            None,
            None,
            Default::default(),
        ),
    };
    // A config without a retention leaves the stored one alone
    // (`service/frontend/namespace_handler.go:477-489 @ v1.32.0`).
    let retention = req
        .config
        .as_ref()
        .and_then(|config| config.workflow_execution_retention_ttl.as_ref())
        .map(|value| requested_retention(Some(value)));
    Ok(EdgeUpdateNamespaceRequest {
        namespace: req.namespace,
        state,
        description,
        owner_email,
        data,
        retention,
        promote_namespace: req.promote_namespace,
    })
}

/// Build the `UpdateNamespaceResponse` proto from the updated namespace.
///
/// v1.32.0 echoes the (possibly-updated) namespace info, config, and
/// replication config (`service/frontend/namespace_handler.go @ v1.32.0`,
/// response construction). We reuse [`namespace_to_proto`] to render the same
/// `NamespaceInfo`/`NamespaceConfig`/`NamespaceReplicationConfig` shapes used by
/// `DescribeNamespace`, then project them onto the update response.
pub fn update_namespace_response_to_proto(
    namespace: NamespaceDescription,
    standalone_activities: bool,
    workflow_pause: bool,
) -> workflowservice::UpdateNamespaceResponse {
    let described = namespace_to_proto(namespace, standalone_activities, workflow_pause);
    workflowservice::UpdateNamespaceResponse {
        namespace_info: described.namespace_info,
        config: described.config,
        replication_config: described.replication_config,
        failover_version: described.failover_version,
        is_global_namespace: described.is_global_namespace,
    }
}

/// Link to event 1, which is never buffered
/// (`service/history/api/link_util.go:9-28 @ v1.32.0`).
pub fn started_event_ref_link(
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
) -> proto_common::Link {
    proto_common::Link {
        variant: Some(proto_common::link::Variant::WorkflowEvent(
            proto_common::link::WorkflowEvent {
                namespace: namespace.to_owned(),
                workflow_id: workflow_id.to_owned(),
                run_id: run_id.to_owned(),
                reference: Some(proto_common::link::workflow_event::Reference::EventRef(
                    proto_common::link::workflow_event::EventReference {
                        event_id: 1,
                        event_type: enums::EventType::WorkflowExecutionStarted as i32,
                    },
                )),
            },
        )),
    }
}

/// Link by request identity so buffered events need not invent an event id
/// (`service/history/api/link_util.go:30-52 @ v1.32.0`).
pub fn request_id_ref_link(
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
    request_id: &str,
    event_type: i32,
) -> proto_common::Link {
    proto_common::Link {
        variant: Some(proto_common::link::Variant::WorkflowEvent(
            proto_common::link::WorkflowEvent {
                namespace: namespace.to_owned(),
                workflow_id: workflow_id.to_owned(),
                run_id: run_id.to_owned(),
                reference: Some(proto_common::link::workflow_event::Reference::RequestIdRef(
                    proto_common::link::workflow_event::RequestIdReference {
                        request_id: request_id.to_owned(),
                        event_type,
                    },
                )),
            },
        )),
    }
}

pub fn start_response_to_proto(
    resp: StartWorkflowExecutionResponse,
    namespace: String,
    workflow_id: String,
) -> workflowservice::StartWorkflowExecutionResponse {
    let run_id = resp.run_id.0.to_string();
    let link = match resp.attached_request_id {
        Some(request_id) => request_id_ref_link(
            &namespace,
            &workflow_id,
            &run_id,
            &request_id,
            enums::EventType::WorkflowExecutionOptionsUpdated as i32,
        ),
        None => started_event_ref_link(&namespace, &workflow_id, &run_id),
    };
    workflowservice::StartWorkflowExecutionResponse {
        run_id,
        first_execution_run_id: resp.first_execution_run_id.0.to_string(),
        started: resp.started,
        status: execution_status_to_proto(resp.status),
        link: Some(link),
        eager_workflow_task: resp.eager_workflow_task.map(poll_response_to_proto),
    }
}

pub fn signal_response_to_proto(
    resp: SignalWorkflowExecutionResponse,
    namespace: String,
    workflow_id: String,
) -> workflowservice::SignalWorkflowExecutionResponse {
    // Signal response links are independent of the CHASM backlink recording gate
    // (service/history/api/signalworkflow/api.go:115-122 @ v1.32.0).
    workflowservice::SignalWorkflowExecutionResponse {
        link: resp.run_id.map(|run_id| {
            request_id_ref_link(
                &namespace,
                &workflow_id,
                &run_id.0.to_string(),
                &resp.request_id,
                enums::EventType::WorkflowExecutionSignaled as i32,
            )
        }),
    }
}

/// Build the proto poll response from the edge DTO.
// Both poller group fields stay at their wire defaults, including the deprecated list
// (service/frontend/workflow_handler.go:1175-1192 @ v1.32.0).
#[allow(deprecated)]
pub fn poll_response_to_proto(
    resp: PollWorkflowTaskQueueResponse,
) -> workflowservice::PollWorkflowTaskQueueResponse {
    // The wire run id is the run's user-visible RunId — never the internal
    // storage RunKey (derived via dsql_spread_uuid, so the two differ). SDK
    // pollers echo this execution into follow-up RPCs (GetWorkflowExecutionHistory,
    // RespondActivityTaskCompletedById), which resolve by real run id.
    let workflow_execution = Some(workflow_execution_from_ids(
        &WorkflowId(resp.payload.workflow_id),
        resp.payload.run_id,
    ));

    let history_bytes = crate::translate::history_serializer::serialize_history_with_principals(
        &resp.payload.history,
        &resp.payload.history_principals,
    );
    let history = tokeira_proto::history::History::decode(&history_bytes[..]).ok();

    // Extract workflow_type from the first history event (WorkflowExecutionStarted)
    let workflow_type_name = resp
        .payload
        .history
        .first()
        .and_then(|ev| match &ev.kind {
            tokeira_kernel::event::HistoryEventKind::WorkflowExecutionStarted {
                workflow_type,
                ..
            }
            | tokeira_kernel::event::HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_type,
                ..
            }
            | tokeira_kernel::event::HistoryEventKind::WorkflowExecutionStartedV3 {
                workflow_type,
                ..
            } => Some(workflow_type.0.clone()),
            _ => None,
        })
        .unwrap_or_default();

    workflowservice::PollWorkflowTaskQueueResponse {
        poller_group_infos: Vec::new(),
        poller_groups_info: None,
        task_token: resp.task_token,
        workflow_execution,
        workflow_type: Some(tokeira_proto::common::WorkflowType {
            name: resp.payload.query_workflow_type.unwrap_or(workflow_type_name),
        }),
        previous_started_event_id: resp.previous_started_event_id,
        started_event_id: resp.started_event_id,
        attempt: resp.attempt as i32,
        history,
        query: resp
            .query
            .map(|query| tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                query_type: query.query_type,
                query_args: Some(payloads_from_domain(&query.query_args)),
                header: None,
            }),
        scheduled_time: resp.scheduled_time.map(to_proto_timestamp),
        started_time: resp.started_time.map(to_proto_timestamp),
        workflow_execution_task_queue: Some(
            tokeira_proto::conversions::common::task_queue_from_domain(
                &tokeira_types::TaskQueueName(resp.payload.task_queue),
            ),
        ),
        queries: resp
            .queries
            .into_iter()
            .map(|(id, query)| {
                (
                    id,
                    tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                        query_type: query.query_type,
                        query_args: Some(payloads_from_domain(&query.query_args)),
                        header: None,
                    },
                )
            })
            .collect(),
        messages: resp
            .messages
            .into_iter()
            .map(|message| {
                // The body is already an encoded prost_types::Any.
                // Decode it back to set on the proto Message.
                let body = match prost_types::Any::decode(message.body.as_slice()) {
                    Ok(any) => Some(any),
                    Err(e) => {
                        tracing::warn!("Failed to decode protocol message body: {e}");
                        None
                    }
                };
                Ok(tokeira_proto::public::temporal::api::protocol::v1::Message {
                    id: message.id,
                    protocol_instance_id: message.protocol_instance_id,
                    body,
                    sequencing_id: message.sequencing_event_id.map(
                        tokeira_proto::public::temporal::api::protocol::v1::message::SequencingId::EventId,
                    ),
                })
            })
            .collect::<Result<Vec<_>, ProtoConversionError>>()
            .unwrap_or_default(),
        poller_scaling_decision: resp.poller_scaling_decision.map(|delta| {
            taskqueue_proto::PollerScalingDecision {
                poll_request_delta_suggestion: delta,
            }
        }),
        ..Default::default()
    }
}

/// Build the proto WFT completion response.
///
/// The `workflow_task` field carries an optional inline poll response for
/// "eager return": when the SDK sets `return_new_workflow_task = true` and
/// the edge has a query-only WFT ready, it piggybacks the next task on the
/// completion response to avoid an extra poll round-trip.
pub fn completed_response_to_proto(
    resp: RespondWorkflowTaskCompletedResponse,
) -> workflowservice::RespondWorkflowTaskCompletedResponse {
    workflowservice::RespondWorkflowTaskCompletedResponse {
        // Speculative DROP rewind: non-zero only when the completed task
        // persisted nothing (respondworkflowtaskcompleted/api.go:807 @
        // v1.32.0; spec speculative-wft E2).
        reset_history_event_id: resp.reset_history_event_id,
        workflow_task: resp.workflow_task.map(poll_response_to_proto),
        activity_tasks: resp
            .activity_tasks
            .into_iter()
            .map(poll_activity_response_to_proto)
            .collect(),
        ..Default::default()
    }
}

/// Render a description at the current time for callers without an injected clock.
/// A plain description omits each activity's `expiration_time` and the run's `last_reset_time`.
pub fn describe_response_to_proto(
    resp: WorkflowExecutionDescription,
) -> workflowservice::DescribeWorkflowExecutionResponse {
    describe_response_to_proto_at(resp.into(), OffsetDateTime::now_utc())
}

/// All activities in one response must see the same instant at the retry boundary.
pub(crate) fn describe_response_to_proto_at(
    resolved: crate::translate::ResolvedWorkflowExecution,
    now: OffsetDateTime,
) -> workflowservice::DescribeWorkflowExecutionResponse {
    let resp = resolved.workflow;
    let execution_config = Some(execution_config_to_proto(&resp.execution_config));
    let pending_activities = resolved
        .activities
        .iter()
        .map(|(act, expiration)| resolved_activity_to_proto(act, *expiration, now))
        .collect();
    let pending_children = resp
        .pending_children
        .iter()
        .map(pending_child_to_proto)
        .collect();
    let pending_workflow_task = resp
        .pending_workflow_task
        .as_ref()
        .map(pending_wft_to_proto);
    let pending_nexus_operations = resp
        .pending_nexus_operations
        .iter()
        .map(pending_nexus_operation_to_proto)
        .collect();
    let callbacks = resp
        .callbacks
        .iter()
        .map(workflow_callback_info_to_proto)
        .collect();
    let workflow_execution_info = Some(workflow_execution_info_from_description(&resp));
    let workflow_extended_info = Some(workflow_extended_info_to_proto(
        &resp,
        resolved.last_reset_time,
    ));

    workflowservice::DescribeWorkflowExecutionResponse {
        execution_config,
        workflow_execution_info,
        pending_activities,
        pending_children,
        pending_workflow_task,
        callbacks,
        pending_nexus_operations,
        workflow_extended_info,
    }
}

// Delivery uses callback.invoke and scheme plus host, while Describe checks
// callbacks.Invocation and the full URL. A callback that the breaker holds
// therefore stays scheduled (chasm/lib/callback/library.go:46-51, chasm/registrable_task.go:169-175,
// service/history/api/describeworkflow/api.go:583-592,633-639 @ v1.32.0).
//
// Only a callback that waits for an upgrade of Tokeira is shown as blocked. It
// has no next attempt, whatever it had before it waited: Temporal blocks only a
// scheduled callback, and scheduling one again clears that time
// (chasm/lib/callback/statemachine.go:35-39 @ v1.32.0). What is known of the
// attempts made stays.
fn workflow_callback_info_to_proto(callback: &KernelCompletionCallback) -> workflow::CallbackInfo {
    const WAITS_FOR_UPGRADE: &str =
        "The callback waits for the upgrade, because an older node would alter or refuse it.";
    let blocked = callback.state == KernelCallbackState::Blocked;
    workflow::CallbackInfo {
        callback: Some(kernel_callback_to_proto(callback)),
        trigger: Some(workflow_callback_trigger_to_proto(&callback.trigger)),
        registration_time: callback.registration_time.map(to_proto_timestamp),
        state: kernel_callback_state_to_proto(&callback.state) as i32,
        attempt: callback.attempt as i32,
        last_attempt_complete_time: callback.last_attempt_complete_time.map(to_proto_timestamp),
        last_attempt_failure: callback
            .last_attempt_failure
            .as_ref()
            .map(payload_to_failure),
        // When the callback is backing off, the kernel records when its next delivery is
        // due (`CompletionCallback.next_attempt_at`); surface it as v1.32.0 does for a
        // `BackingOff` callback (`CallbackInfo.next_attempt_schedule_time`).
        next_attempt_schedule_time: callback
            .next_attempt_at
            .filter(|_| !blocked)
            .map(to_proto_timestamp),
        blocked_reason: if blocked {
            WAITS_FOR_UPGRADE.to_owned()
        } else {
            String::new()
        },
    }
}

fn kernel_callback_to_proto(callback: &KernelCompletionCallback) -> proto_common::Callback {
    let variant = match &callback.spec {
        KernelCallbackSpec::Nexus { url, header } => Some(proto_common::callback::Variant::Nexus(
            proto_common::callback::Nexus {
                url: url.clone(),
                header: header.clone(),
            },
        )),
    };

    proto_common::Callback {
        variant,
        links: callback.links.iter().map(kernel_link_to_proto).collect(),
    }
}

fn workflow_callback_trigger_to_proto(
    trigger: &KernelCallbackTrigger,
) -> workflow::callback_info::Trigger {
    match trigger {
        KernelCallbackTrigger::WorkflowClosed => workflow::callback_info::Trigger {
            variant: Some(workflow::callback_info::trigger::Variant::WorkflowClosed(
                workflow::callback_info::WorkflowClosed {},
            )),
        },
    }
}

fn kernel_callback_state_to_proto(state: &KernelCallbackState) -> enums::CallbackState {
    match state {
        KernelCallbackState::Standby => enums::CallbackState::Standby,
        KernelCallbackState::Scheduled => enums::CallbackState::Scheduled,
        KernelCallbackState::BackingOff => enums::CallbackState::BackingOff,
        KernelCallbackState::Failed => enums::CallbackState::Failed,
        KernelCallbackState::Succeeded => enums::CallbackState::Succeeded,
        KernelCallbackState::Blocked => enums::CallbackState::Blocked,
    }
}

pub(crate) fn kernel_link_to_proto(link: &KernelLink) -> proto_common::Link {
    use proto_common::link::Variant;
    match link {
        KernelLink::WorkflowEvent {
            namespace,
            workflow_id,
            run_id,
            reference,
        } => proto_common::Link {
            variant: Some(Variant::WorkflowEvent(proto_common::link::WorkflowEvent {
                namespace: namespace.clone(),
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
                reference: reference.as_ref().map(kernel_link_reference_to_proto),
            })),
        },
        KernelLink::BatchJob { job_id } => proto_common::Link {
            variant: Some(Variant::BatchJob(proto_common::link::BatchJob {
                job_id: job_id.clone(),
            })),
        },
        KernelLink::Activity {
            namespace,
            activity_id,
            run_id,
        } => proto_common::Link {
            variant: Some(Variant::Activity(proto_common::link::Activity {
                namespace: namespace.clone(),
                activity_id: activity_id.clone(),
                run_id: run_id.clone(),
            })),
        },
        KernelLink::NexusOperation {
            namespace,
            operation_id,
            run_id,
        } => proto_common::Link {
            variant: Some(Variant::NexusOperation(
                proto_common::link::NexusOperation {
                    namespace: namespace.clone(),
                    operation_id: operation_id.clone(),
                    run_id: run_id.clone(),
                },
            )),
        },
    }
}

fn kernel_link_reference_to_proto(
    reference: &KernelLinkWorkflowEventReference,
) -> proto_common::link::workflow_event::Reference {
    use proto_common::link::workflow_event::{EventReference, Reference, RequestIdReference};
    match reference {
        KernelLinkWorkflowEventReference::Event {
            event_id,
            event_type,
        } => Reference::EventRef(EventReference {
            event_id: *event_id,
            event_type: *event_type,
        }),
        KernelLinkWorkflowEventReference::RequestId {
            request_id,
            event_type,
        } => Reference::RequestIdRef(RequestIdReference {
            request_id: request_id.clone(),
            event_type: *event_type,
        }),
    }
}

fn execution_config_to_proto(
    config: &crate::translate::ExecutionConfigDescription,
) -> workflow::WorkflowExecutionConfig {
    workflow::WorkflowExecutionConfig {
        task_queue: Some(task_queue_from_domain(&TaskQueueName(
            config.task_queue.clone(),
        ))),
        workflow_execution_timeout: config.workflow_execution_timeout.map(to_proto_duration),
        workflow_run_timeout: config.workflow_run_timeout.map(to_proto_duration),
        default_workflow_task_timeout: Some(to_proto_duration(
            config.default_workflow_task_timeout,
        )),
        user_metadata: config
            .user_metadata
            .as_ref()
            .map(|metadata| sdk_proto::UserMetadata {
                summary: metadata.summary.as_ref().map(payload_from_domain),
                details: metadata.details.as_ref().map(payload_from_domain),
            }),
    }
}

#[cfg(test)]
fn pending_activity_to_proto(
    act: &crate::translate::PendingActivityDescription,
    now: OffsetDateTime,
) -> workflow::PendingActivityInfo {
    resolved_activity_to_proto(act, None, now)
}

fn resolved_activity_to_proto(
    act: &crate::translate::PendingActivityDescription,
    retry_expiration: Option<OffsetDateTime>,
    now: OffsetDateTime,
) -> workflow::PendingActivityInfo {
    // A parked activity has no dispatch to count down to. For a future
    // attempt the interval spans the whole backoff, with a missing completion
    // read as the Unix epoch (service/history/workflow/activity.go:114-134 @ v1.32.0).
    let next = act.current_attempt_scheduled_at.filter(|at| {
        *at > now
            && !act.is_started
            && !act.cancel_requested
            && !act.paused
            && act.activity_options.retry_policy.is_some()
    });
    // Only the structured version and its dotted string are populated.
    // The deprecated deployment and worker stamp messages stay absent
    // (service/history/workflow/activity.go:100-112 and
    // common/worker_versioning/worker_versioning.go:1185-1190 @ v1.32.0).
    let version = act.worker_versioning.last_deployment.as_ref();
    // Both locations expose the same raw override. No priority means
    // both are absent even if dispatch inherited a workflow priority
    // (service/history/workflow/activity.go:100-105,199-209 @ v1.32.0).
    let options = activity_options_to_proto(&act.activity_options);
    workflow::PendingActivityInfo {
        last_deployment_version: version.map(worker_deployment_version_ref_to_proto),
        last_worker_deployment_version: version
            .map(|v| format!("{}.{}", v.deployment_name, v.build_id))
            .unwrap_or_default(),
        assigned_build_id: match &act.worker_versioning.assignment {
            Some(ActivityBuildAssignment::Workflow) => {
                Some(AssignedBuildId::UseWorkflowBuildId(()))
            }
            Some(ActivityBuildAssignment::Independent(id)) if !id.0.is_empty() => Some(
                AssignedBuildId::LastIndependentlyAssignedBuildId(id.0.clone()),
            ),
            _ => None,
        },
        last_attempt_complete_time: act.last_attempt_complete_time.map(to_proto_timestamp),
        next_attempt_schedule_time: next.map(to_proto_timestamp),
        current_retry_interval: next.map(|at| {
            to_proto_duration(
                at - act
                    .last_attempt_complete_time
                    .unwrap_or(OffsetDateTime::UNIX_EPOCH),
            )
        }),
        activity_id: act.activity_id.clone(),
        activity_type: Some(proto_common::ActivityType {
            name: act.activity_type.clone(),
        }),
        // Temporal computes CANCEL_REQUESTED first, ahead of started/scheduled
        // (`GetActivityState`, activity.go:29-37 @ v1.32.0), and the paused
        // adjustment only rewrites SCHEDULED→PAUSED and STARTED→PAUSE_REQUESTED,
        // explicitly leaving CANCEL_REQUESTED untouched (activity.go:159-169). So
        // a cancel-requested activity reports CANCEL_REQUESTED even while paused.
        // Below that, a pause does not stop an already-running worker invocation,
        // which is why a paused-but-started activity is PAUSE_REQUESTED (it has
        // only observed the request) while a paused-and-scheduled one is PAUSED.
        state: match (act.cancel_requested, act.paused, act.is_started) {
            (true, _, _) => enums::PendingActivityState::CancelRequested as i32,
            (false, true, true) => enums::PendingActivityState::PauseRequested as i32,
            (false, true, false) => enums::PendingActivityState::Paused as i32,
            (false, false, true) => enums::PendingActivityState::Started as i32,
            (false, false, false) => enums::PendingActivityState::Scheduled as i32,
        },
        attempt: act.attempt as i32,
        maximum_attempts: act.maximum_attempts as i32,
        // Retries move ScheduledTime even during backoff
        // (service/history/workflow/activity.go:67-71,147 @ v1.32.0).
        scheduled_time: Some(to_proto_timestamp(
            act.current_attempt_scheduled_at.unwrap_or(act.scheduled_at),
        )),
        expiration_time: retry_expiration.map(to_proto_timestamp),
        last_started_time: act.started_at.map(to_proto_timestamp),
        last_failure: act
            .last_failure
            .as_ref()
            .and_then(payload_to_optional_failure),
        // Present only once a heartbeat has been recorded
        // (`GetPendingActivityInfo`, activity.go:249-252 @ v1.32.0). A state
        // written before the time was stored can hold details without it; the
        // details are still reported then.
        heartbeat_details: act.heartbeat_details.as_ref().map(payloads_from_domain),
        last_heartbeat_time: act.last_heartbeat_at.map(to_proto_timestamp),
        last_worker_identity: act.last_worker_identity.clone(),
        paused: act.paused,
        pause_info: act.pause_info.as_ref().map(|info| {
            workflow::pending_activity_info::PauseInfo {
                pause_time: Some(to_proto_timestamp(info.paused_time)),
                paused_by: Some(match info.rule_id.as_ref() {
                    Some(rule_id) => workflow::pending_activity_info::pause_info::PausedBy::Rule(
                        workflow::pending_activity_info::pause_info::Rule {
                            rule_id: rule_id.clone(),
                            identity: info.identity.clone(),
                            reason: info.reason.clone(),
                        },
                    ),
                    None => workflow::pending_activity_info::pause_info::PausedBy::Manual(
                        workflow::pending_activity_info::pause_info::Manual {
                            identity: info.identity.clone(),
                            reason: info.reason.clone(),
                        },
                    ),
                }),
            }
        }),
        priority: options.priority.clone(),
        activity_options: Some(options),
        ..Default::default()
    }
}

fn pending_child_to_proto(
    child: &crate::translate::PendingChildDescription,
) -> workflow::PendingChildExecutionInfo {
    workflow::PendingChildExecutionInfo {
        workflow_id: child.workflow_id.clone(),
        run_id: child.run_id.clone().unwrap_or_default(),
        workflow_type_name: child.workflow_type.clone(),
        initiated_id: child.initiated_event_id,
        parent_close_policy: parent_close_policy_from_domain(child.parent_close_policy),
    }
}

fn pending_wft_to_proto(
    wft: &crate::translate::PendingWorkflowTaskDescription,
) -> workflow::PendingWorkflowTaskInfo {
    workflow::PendingWorkflowTaskInfo {
        state: if wft.is_started {
            enums::PendingWorkflowTaskState::Started as i32
        } else {
            enums::PendingWorkflowTaskState::Scheduled as i32
        },
        scheduled_time: Some(to_proto_timestamp(wft.scheduled_at)),
        // Describe encodes Go's zero time for an absent origin, not an omitted
        // timestamp (service/history/api/describeworkflow/api.go:226-230 @ v1.32.0).
        original_scheduled_time: Some(wft.original_scheduled_at.map_or(
            prost_types::Timestamp {
                seconds: -62_135_596_800,
                nanos: 0,
            },
            to_proto_timestamp,
        )),
        started_time: wft.started_at.map(to_proto_timestamp),
        attempt: wft.attempt as i32,
        ..Default::default()
    }
}

/// Describe keeps the last completed attempt independent of the retry deadline
/// (service/history/api/describeworkflow/api.go:759-765 @ v1.32.0).
pub(crate) fn pending_nexus_operation_to_proto(
    op: &crate::translate::PendingNexusOperationDescription,
) -> workflow::PendingNexusOperationInfo {
    // Only a scheduled delivery shows that this host holds it back. Start and
    // cancellation are held separately (service/history/api/describeworkflow/api.go:724-735,784-796 @ v1.32.0).
    let operation_token = op.operation_token.clone().unwrap_or_default();
    // A retry can be scheduled with a prior failure. Only the deadline
    // indicates backoff (components/nexusoperations/statemachine.go:259-288 @ v1.32.0).
    let state = if op.started {
        enums::PendingNexusOperationState::Started
    } else if op.next_attempt_at.is_some() {
        enums::PendingNexusOperationState::BackingOff
    } else if op.blocked.is_some() {
        enums::PendingNexusOperationState::Blocked
    } else {
        enums::PendingNexusOperationState::Scheduled
    };
    workflow::PendingNexusOperationInfo {
        endpoint: op.endpoint.clone(),
        service: op.service.clone(),
        operation: op.operation.clone(),
        operation_id: operation_token.clone(),
        schedule_to_close_timeout: op.schedule_to_close_timeout.map(to_proto_duration),
        scheduled_time: Some(to_proto_timestamp(op.scheduled_time)),
        state: state as i32,
        blocked_reason: op
            .blocked
            .filter(|_| state == enums::PendingNexusOperationState::Blocked)
            .unwrap_or_default()
            .to_owned(),
        attempt: op.attempt as i32,
        // Independent of the retry deadline, even after rescheduling
        // (service/history/api/describeworkflow/api.go:759-765 @ v1.32.0).
        last_attempt_complete_time: op.last_attempt_complete_time.map(to_proto_timestamp),
        last_attempt_failure: op.last_attempt_failure.as_ref().map(payload_to_failure),
        next_attempt_schedule_time: op.next_attempt_at.map(to_proto_timestamp),
        scheduled_event_id: op.scheduled_event_id,
        schedule_to_start_timeout: op.schedule_to_start_timeout.map(to_proto_duration),
        start_to_close_timeout: op.start_to_close_timeout.map(to_proto_duration),
        operation_token,
        cancellation_info: op.cancellation.as_ref().map(|cancellation| {
            let state = match cancellation.state {
                tokeira_kernel::NexusOperationCancellationState::Unspecified => {
                    enums::NexusOperationCancellationState::Unspecified
                }
                tokeira_kernel::NexusOperationCancellationState::Scheduled
                    if cancellation.blocked.is_some() =>
                {
                    enums::NexusOperationCancellationState::Blocked
                }
                tokeira_kernel::NexusOperationCancellationState::Scheduled => {
                    enums::NexusOperationCancellationState::Scheduled
                }
                tokeira_kernel::NexusOperationCancellationState::BackingOff => {
                    enums::NexusOperationCancellationState::BackingOff
                }
                tokeira_kernel::NexusOperationCancellationState::Succeeded => {
                    enums::NexusOperationCancellationState::Succeeded
                }
                tokeira_kernel::NexusOperationCancellationState::Failed => {
                    enums::NexusOperationCancellationState::Failed
                }
            };
            workflow::NexusOperationCancellationInfo {
                requested_time: cancellation.requested_time.map(to_proto_timestamp),
                state: state as i32,
                blocked_reason: cancellation
                    .blocked
                    .filter(|_| state == enums::NexusOperationCancellationState::Blocked)
                    .unwrap_or_default()
                    .to_owned(),
                attempt: cancellation.attempt as i32,
                last_attempt_complete_time: cancellation
                    .last_attempt_complete_time
                    .map(to_proto_timestamp),
                last_attempt_failure: cancellation
                    .last_attempt_failure
                    .as_ref()
                    .map(payload_to_failure),
                next_attempt_schedule_time: cancellation.next_attempt_at.map(to_proto_timestamp),
            }
        }),
    }
}

pub fn list_response_to_proto(
    resp: ListWorkflowExecutionsResponse,
) -> workflowservice::ListWorkflowExecutionsResponse {
    workflowservice::ListWorkflowExecutionsResponse {
        executions: resp
            .executions
            .into_iter()
            .map(workflow_execution_info_from_summary)
            .collect(),
        next_page_token: resp
            .next_page_token
            .map(|token| token.into_bytes())
            .unwrap_or_default(),
    }
}

/// Renders modern visibility results into the deprecated open-list response.
pub fn list_open_response_to_proto(
    resp: ListWorkflowExecutionsResponse,
) -> workflowservice::ListOpenWorkflowExecutionsResponse {
    workflowservice::ListOpenWorkflowExecutionsResponse {
        executions: resp
            .executions
            .into_iter()
            .map(workflow_execution_info_from_summary)
            .collect(),
        next_page_token: resp
            .next_page_token
            .map(|token| token.into_bytes())
            .unwrap_or_default(),
    }
}

/// Renders modern visibility results into the deprecated closed-list response.
pub fn list_closed_response_to_proto(
    resp: ListWorkflowExecutionsResponse,
) -> workflowservice::ListClosedWorkflowExecutionsResponse {
    workflowservice::ListClosedWorkflowExecutionsResponse {
        executions: resp
            .executions
            .into_iter()
            .map(workflow_execution_info_from_summary)
            .collect(),
        next_page_token: resp
            .next_page_token
            .map(|token| token.into_bytes())
            .unwrap_or_default(),
    }
}

/// Renders modern visibility results into the deprecated scan response.
pub fn scan_response_to_proto(
    resp: ListWorkflowExecutionsResponse,
) -> workflowservice::ScanWorkflowExecutionsResponse {
    workflowservice::ScanWorkflowExecutionsResponse {
        executions: resp
            .executions
            .into_iter()
            .map(workflow_execution_info_from_summary)
            .collect(),
        next_page_token: resp
            .next_page_token
            .map(|token| token.into_bytes())
            .unwrap_or_default(),
    }
}

pub fn count_response_to_proto(
    resp: CountWorkflowExecutionsResponse,
) -> workflowservice::CountWorkflowExecutionsResponse {
    use workflowservice::count_workflow_executions_response::AggregationGroup;
    workflowservice::CountWorkflowExecutionsResponse {
        count: resp.total_count,
        groups: resp
            .groups
            .into_iter()
            .map(|group| AggregationGroup {
                group_values: vec![search_attr_value_to_payload(
                    &tokeira_types::SearchAttrValue::Keyword(group.value),
                )],
                count: group.count,
            })
            .collect(),
    }
}

pub fn list_activity_response_to_proto(
    resp: ListActivityExecutionsResponse,
) -> workflowservice::ListActivityExecutionsResponse {
    workflowservice::ListActivityExecutionsResponse {
        executions: resp
            .executions
            .into_iter()
            .map(activity_execution_list_info_from_summary)
            .collect(),
        next_page_token: resp
            .next_page_token
            .map(|token| token.into_bytes())
            .unwrap_or_default(),
    }
}

pub fn count_activity_response_to_proto(
    resp: CountActivityExecutionsResponse,
) -> workflowservice::CountActivityExecutionsResponse {
    use workflowservice::count_activity_executions_response::AggregationGroup;
    workflowservice::CountActivityExecutionsResponse {
        count: resp.total_count,
        groups: resp
            .groups
            .into_iter()
            .map(|group| AggregationGroup {
                // Aggregation values use the same JSON/plain payload envelope as
                // visibility search attributes; raw bytes lack codec metadata.
                group_values: vec![search_attr_value_to_payload(
                    &tokeira_types::SearchAttrValue::Keyword(group.value),
                )],
                count: group.count,
            })
            .collect(),
    }
}

/// Maps the collapsed API `status_keyword` the index stores (23.7/24.3) to the
/// `ActivityExecutionStatus` wire enum. `Running` covers the non-terminal run states
/// (SCHEDULED/STARTED/CANCEL_REQUESTED) — the enum's own RUNNING semantics
/// (`enums/v1/activity.proto:ACTIVITY_EXECUTION_STATUS_RUNNING @ v1.32.0`); terminals
/// map 1:1.
fn activity_status_to_proto(status_keyword: &str) -> i32 {
    use enums::ActivityExecutionStatus as Proto;
    let proto = match status_keyword {
        "Running" => Proto::Running,
        "Completed" => Proto::Completed,
        "Failed" => Proto::Failed,
        "Canceled" => Proto::Canceled,
        "Terminated" => Proto::Terminated,
        "TimedOut" => Proto::TimedOut,
        // A valid filter keyword even when operator commands are disabled
        // (chasm/lib/activity/activity.go:1753-1777 @ v1.32.0).
        "Paused" => Proto::Paused,
        _ => Proto::Unspecified,
    };
    proto as i32
}

fn activity_execution_list_info_from_summary(
    value: ActivityExecutionSummary,
) -> activity_proto::ActivityExecutionListInfo {
    // `execution_duration` is "close - schedule", populated only when closed (proto
    // field doc); derive it here since the activity persists no duration of its own.
    let execution_duration = match (value.schedule_time, value.close_time) {
        (Some(schedule), Some(close)) => Some(to_proto_duration(close - schedule)),
        _ => None,
    };
    activity_proto::ActivityExecutionListInfo {
        execution_time: value.execution_time.map(to_proto_timestamp),
        activity_id: value.activity_id,
        run_id: value.run_id.0.to_string(),
        activity_type: Some(proto_common::ActivityType {
            name: value.activity_type,
        }),
        schedule_time: value.schedule_time.map(to_proto_timestamp),
        close_time: value.close_time.map(to_proto_timestamp),
        status: activity_status_to_proto(&value.status_keyword),
        search_attributes: Some(search_attributes_from_domain(&value.search_attributes)),
        task_queue: value.task_queue,
        state_transition_count: value.state_transition_count,
        state_size_bytes: value.state_size_bytes,
        execution_duration,
    }
}

/// Answer `GetClusterInfo` (service/frontend/workflow_handler.go:3450-3471
/// @ v1.32.0).
///
/// v1.32.0 fills `version_info` with the reply of an outside service that tells it
/// about newer releases (service/frontend/version_checker.go:169-185 @ v1.32.0).
/// Tokeira asks no such service, so it gives the running version and nothing about
/// others.
pub fn cluster_info_to_proto(
    resp: crate::operator_service::ClusterInfo,
) -> workflowservice::GetClusterInfoResponse {
    workflowservice::GetClusterInfoResponse {
        supported_clients: SUPPORTED_CLIENTS
            .map(|(client, versions)| (client.to_string(), versions.to_string()))
            .into(),
        server_version: resp.version.clone(),
        cluster_id: resp.cluster_name.clone(),
        version_info: Some(version_proto::VersionInfo {
            current: Some(version_proto::ReleaseInfo {
                version: resp.version,
                ..Default::default()
            }),
            ..Default::default()
        }),
        cluster_name: resp.cluster_name,
        history_shard_count: resp.shard_count.max(1),
        persistence_store: resp.store.clone(),
        visibility_store: resp.store,
        initial_failover_version: INITIAL_FAILOVER_VERSION,
        failover_version_increment: FAILOVER_VERSION_INCREMENT,
    }
}

pub fn system_info_to_proto(resp: SystemInfo) -> workflowservice::GetSystemInfoResponse {
    workflowservice::GetSystemInfoResponse {
        server_version: resp.server_version,
        capabilities: Some(workflowservice::get_system_info_response::Capabilities {
            signal_and_query_header: resp.capabilities.signal_and_query_header,
            internal_error_differentiation: resp.capabilities.internal_error_differentiation,
            activity_failure_include_heartbeat: resp
                .capabilities
                .activity_failure_include_heartbeat,
            supports_schedules: resp.capabilities.supports_schedules,
            encoded_failure_attributes: resp.capabilities.encoded_failure_attributes,
            build_id_based_versioning: resp.capabilities.build_id_based_versioning,
            upsert_memo: resp.capabilities.upsert_memo,
            eager_workflow_start: resp.capabilities.eager_workflow_start,
            sdk_metadata: resp.capabilities.sdk_metadata,
            count_group_by_execution_status: resp.capabilities.count_group_by_execution_status,
            nexus: resp.capabilities.nexus,
            server_scaled_deployments: resp.capabilities.server_scaled_deployments,
            server_scaled_provider_cloud_run: false,
        }),
    }
}

// DescribeNamespace advertises the per-task buffer size even with pagination
// disabled (service/frontend/namespace_handler.go:916-922 and
// common/dynamicconfig/constants.go:1821-1826 @ v1.32.0).
const WORKFLOW_TASK_COMPLETION_SIZE_LIMIT_ERROR: i64 = 40 * 1024 * 1024;

// Both poller group fields stay at their wire defaults, including the deprecated list
// (service/frontend/namespace_handler.go:339-345,368-374 @ v1.32.0).
#[allow(deprecated)]
pub fn namespace_to_proto(
    namespace: NamespaceDescription,
    standalone_activities: bool,
    workflow_pause: bool,
) -> workflowservice::DescribeNamespaceResponse {
    workflowservice::DescribeNamespaceResponse {
        namespace_info: Some(namespace_proto::NamespaceInfo {
            name: namespace.name,
            state: (match namespace.state {
                NamespaceState::Registered => enums::NamespaceState::Registered,
                NamespaceState::Deprecated => enums::NamespaceState::Deprecated,
                NamespaceState::Deleted => enums::NamespaceState::Deleted,
            }) as i32,
            description: namespace.description,
            owner_email: namespace.owner_email,
            data: namespace.data,
            id: namespace.namespace_id.unwrap_or_default(),
            capabilities: Some(namespace_proto::namespace_info::Capabilities {
                // Namespace capability mirrors the v1.32.0 enabled default
                // (namespace_handler.go:900 @ v1.32.0).
                eager_workflow_start: true,
                sync_update: true,
                async_update: true,
                // temporal-api-v1.62-sync accepts RecordWorkerHeartbeat as a
                // no-op; worker-heartbeat-observability owns persistence.
                // Advertising `true` keeps v0.4+ SDK workers running.
                worker_heartbeats: namespace.capabilities.worker_heartbeats,
                reported_problems_search_attribute: namespace
                    .capabilities
                    .reported_problems_search_attribute,
                // The same gate decides whether `PauseWorkflowExecution` is
                // admitted (service/frontend/namespace_handler.go:905 @ v1.32.0).
                workflow_pause,
                // Server-uniform: reported from the effective `activity.enableStandalone`
                // (the gRPC layer derives it from the activity bridge), not hardcoded.
                // Ground-truth: `service/frontend/namespace_handler.go:906 @ v1.32.0`.
                standalone_activities,
                worker_poll_complete_on_shutdown: false,
                // Workers may opt in even when the namespace does not
                // enroll them automatically (service/frontend/namespace_handler.go:914-915
                // and common/dynamicconfig/constants.go:3628-3632 @ v1.32.0).
                poller_autoscaling: true,
                poller_autoscaling_auto_enroll: false,
                worker_commands: false,
                standalone_nexus_operation: false,
                workflow_update_callbacks: false,
                workflow_task_completion_pagination: false,
                // Start delay ships enabled (chasm/lib/activity/config.go:31-35
                // and service/frontend/namespace_handler.go:906-907 @ v1.32.0).
                standalone_activity_start_delay: standalone_activities,
                standalone_activity_batch_operations: false,
                standalone_activity_operator_commands: false,
            }),
            limits: Some(namespace_proto::namespace_info::Limits {
                // Advertise the same bounds that the kernel enforces
                // (service/frontend/namespace_handler.go:918-923 @ v1.32.0).
                blob_size_limit_error: tokeira_kernel::limits::BLOB_SIZE_LIMIT_ERROR as i64,
                memo_size_limit_error: tokeira_kernel::limits::MEMO_SIZE_LIMIT_ERROR as i64,
                workflow_task_completion_size_limit_error:
                    WORKFLOW_TASK_COMPLETION_SIZE_LIMIT_ERROR,
            }),
            supports_schedules: true,
        }),
        config: Some(namespace_proto::NamespaceConfig {
            // Echo the namespace's stored retention. Always present (a
            // registration must name one), so the Temporal UI's unconditional
            // `.toString()` on this field never sees `undefined`.
            workflow_execution_retention_ttl: Some(prost_types::Duration {
                seconds: namespace.retention.whole_seconds(),
                nanos: namespace.retention.subsec_nanoseconds(),
            }),
            // Empty, not absent: Tokeira stores no bad binaries
            // (`service/frontend/namespace_handler.go:203, 932 @ v1.32.0`).
            bad_binaries: Some(namespace_proto::BadBinaries::default()),
            history_archival_state: enums::ArchivalState::Disabled as i32,
            history_archival_uri: String::new(),
            visibility_archival_state: enums::ArchivalState::Disabled as i32,
            visibility_archival_uri: String::new(),
            custom_search_attribute_aliases: namespace.custom_search_attribute_aliases,
        }),
        replication_config: Some(replication_proto::NamespaceReplicationConfig {
            active_cluster_name: namespace.cluster_name.clone(),
            clusters: vec![replication_proto::ClusterReplicationConfig {
                cluster_name: namespace.cluster_name,
            }],
            // As registration leaves it (service/frontend/namespace_handler.go:206-210
            // @ v1.32.0).
            state: enums::ReplicationState::Normal as i32,
        }),
        // Only a global namespace has a version to fail over to, and a cluster
        // without peers registers none (service/frontend/namespace_handler.go:230-233
        // @ v1.32.0).
        failover_version: 0,
        is_global_namespace: namespace.is_global,
        failover_history: Vec::new(),
        poller_group_infos: Vec::new(),
        poller_groups_info: None,
    }
}

pub fn list_namespaces_to_proto(
    resp: EdgeListNamespacesResponse,
    standalone_activities: bool,
    workflow_pause: bool,
) -> workflowservice::ListNamespacesResponse {
    workflowservice::ListNamespacesResponse {
        namespaces: resp
            .namespaces
            .into_iter()
            .map(|n| namespace_to_proto(n, standalone_activities, workflow_pause))
            .collect(),
        next_page_token: resp
            .next_page_token
            .map(|token| token.into_bytes())
            .unwrap_or_default(),
    }
}

pub fn get_history_request_to_edge(
    req: workflowservice::GetWorkflowExecutionHistoryRequest,
) -> Result<crate::translate::GetWorkflowExecutionHistoryRequest, ProtoConversionError> {
    // service/frontend/workflow_handler.go:959-961 @ v1.32.0.
    let (execution, run_id) = validate_execution(req.execution.as_ref())?;
    Ok(crate::translate::GetWorkflowExecutionHistoryRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
        maximum_page_size: req.maximum_page_size.max(0) as usize,
        wait_new_event: req.wait_new_event,
        history_event_filter_type: req.history_event_filter_type,
        next_page_token: req.next_page_token,
        caller_deadline: None,
    })
}

pub fn get_history_reverse_request_to_edge(
    req: workflowservice::GetWorkflowExecutionHistoryReverseRequest,
) -> Result<crate::translate::GetWorkflowExecutionHistoryReverseRequest, ProtoConversionError> {
    // service/frontend/workflow_handler.go:1026-1028 @ v1.32.0.
    let (execution, run_id) = validate_execution(req.execution.as_ref())?;
    Ok(
        crate::translate::GetWorkflowExecutionHistoryReverseRequest {
            namespace: req.namespace,
            workflow_id: execution.workflow_id.clone(),
            run_id,
            maximum_page_size: req.maximum_page_size.max(0) as usize,
            next_page_token: req.next_page_token,
        },
    )
}

pub fn get_history_response_to_proto(
    resp: crate::translate::GetWorkflowExecutionHistoryResponse,
    filter_type: i32,
    client_follows_next_run_id: bool,
) -> workflowservice::GetWorkflowExecutionHistoryResponse {
    use prost::Message;
    let history_bytes = crate::translate::history_serializer::serialize_history_with_principals(
        &resp.history,
        &resp.history_principals,
    );
    let mut history = tokeira_proto::history::History::decode(&history_bytes[..]).ok();

    // HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT = 2
    if filter_type == 2
        && let Some(ref mut h) = history
    {
        h.events.retain(|event| is_close_event(event.event_type));
        // FixFollowEvents (`get_history_util.go:555-586 @ v1.32.0`): pre-Sept-2021
        // SDKs cannot follow `new_execution_run_id` off a Failed/TimedOut/Completed
        // close event, so a close-event-only read for a client NOT advertising the
        // `follows-next-run-id` feature rewrites the closing event into a synthetic
        // ContinuedAsNew carrying the successor run id. Capable clients get the
        // real event (an unconditional rewrite would be wrong for them).
        if !client_follows_next_run_id
            && let Some(last) = h.events.last_mut()
            && let Some(fake) = fake_continued_as_new_event(last)
        {
            *last = fake;
        }
    }

    workflowservice::GetWorkflowExecutionHistoryResponse {
        history,
        // The edge handler owns token semantics for BOTH filter types: a
        // close-event-filtered long poll on an OPEN run returns empty events
        // with a NON-empty token so the client keeps polling until the close
        // event arrives; only the page delivering the close event (or a
        // non-long-poll exhausted read) ends pagination
        // (`getworkflowexecutionhistory/api.go:501` @ v1.32.0;
        // TestGetWorkflowExecutionHistory_Close pins the open-run token).
        next_page_token: resp.next_page_token,
        ..Default::default()
    }
}

/// Build the synthetic `WorkflowExecutionContinuedAsNew` that `FixFollowEvents`
/// substitutes for a retry/cron-chained close event when serving a legacy
/// client. Only a close that names a successor needs this view. It preserves
/// the outcome but omits the original command's annotations
/// (`service/history/api/get_history_util.go:574-584,588-638 @ v1.32.0`).
fn fake_continued_as_new_event(
    last: &tokeira_proto::history::HistoryEvent,
) -> Option<tokeira_proto::history::HistoryEvent> {
    use tokeira_proto::history::{
        HistoryEvent, WorkflowExecutionContinuedAsNewEventAttributes, history_event::Attributes,
    };
    let mut new_attrs = WorkflowExecutionContinuedAsNewEventAttributes::default();
    match &last.attributes {
        Some(Attributes::WorkflowExecutionCompletedEventAttributes(attrs))
            if !attrs.new_execution_run_id.is_empty() =>
        {
            new_attrs.new_execution_run_id = attrs.new_execution_run_id.clone();
            new_attrs.last_completion_result = attrs.result.clone();
        }
        Some(Attributes::WorkflowExecutionFailedEventAttributes(attrs))
            if !attrs.new_execution_run_id.is_empty() =>
        {
            new_attrs.new_execution_run_id = attrs.new_execution_run_id.clone();
            new_attrs.failure = attrs.failure.clone();
        }
        Some(Attributes::WorkflowExecutionTimedOutEventAttributes(attrs))
            if !attrs.new_execution_run_id.is_empty() =>
        {
            new_attrs.new_execution_run_id = attrs.new_execution_run_id.clone();
            // The compatibility view preserves NewTimeoutFailure's server origin
            // (service/history/api/get_history_util.go:624-627;
            // common/failure/failure.go:36-46 @ v1.32.0).
            new_attrs.failure = Some(failure_proto::Failure {
                message: "workflow timeout".to_string(),
                source: "Server".into(),
                failure_info: Some(failure_proto::failure::FailureInfo::TimeoutFailureInfo(
                    failure_proto::TimeoutFailureInfo {
                        timeout_type: enums::TimeoutType::StartToClose as i32,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            });
        }
        _ => return None,
    }
    Some(HistoryEvent {
        event_id: last.event_id,
        event_time: last.event_time,
        event_type: enums::EventType::WorkflowExecutionContinuedAsNew as i32,
        version: last.version,
        task_id: last.task_id,
        attributes: Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(
            new_attrs,
        )),
        ..Default::default()
    })
}

pub fn get_history_reverse_response_to_proto(
    resp: crate::translate::GetWorkflowExecutionHistoryReverseResponse,
) -> workflowservice::GetWorkflowExecutionHistoryReverseResponse {
    use prost::Message;
    let history_bytes = crate::translate::history_serializer::serialize_history_with_principals(
        &resp.history,
        &resp.history_principals,
    );
    let history = tokeira_proto::history::History::decode(&history_bytes[..]).ok();

    workflowservice::GetWorkflowExecutionHistoryReverseResponse {
        history,
        next_page_token: resp.next_page_token,
    }
}

// v1.62-sync: reads deprecated `DescribeTaskQueueRequest.include_task_queue_status`
// for wire-compat with v0.4-era SDK clients. v1.62 replaces it with explicit
// stats request fields; v0.4 callers still set the boolean so edge preserves the read.
#[allow(deprecated)]
pub fn describe_task_queue_request_to_edge(
    req: workflowservice::DescribeTaskQueueRequest,
) -> Result<EdgeDescribeTaskQueueRequest, ProtoConversionError> {
    let enhanced = req.api_mode == enums::DescribeTaskQueueMode::Enhanced as i32;
    // Enhanced mode uses workflow for the matching request regardless
    // of the types selected for reporting (service/frontend/workflow_handler.go:3373-3379 @ v1.32.0).
    let task_type = if enhanced || req.task_queue_type == enums::TaskQueueType::Unspecified as i32 {
        enums::TaskQueueType::Workflow as i32
    } else {
        req.task_queue_type
    };
    let task_queue = validate_named_task_queue(req.task_queue.as_ref(), enhanced)?;
    // Both modes check this between the name and the kind of queue. It counts
    // the build IDs as sent, repeats included
    // (service/frontend/workflow_handler.go:3364-3396 @ v1.32.0).
    if req.report_task_reachability
        && req
            .versions
            .as_ref()
            .is_some_and(|versions| versions.build_ids.len() > REACHABILITY_BUILD_ID_LIMIT)
    {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "Too many build ids queried at once with ReportTaskReachability==true, limit: {REACHABILITY_BUILD_ID_LIMIT}"
        )));
    }
    if enhanced {
        validate_enhanced_describe_queue(task_queue)?;
    } else {
        validate_queue_partition(task_queue, task_type, req.report_stats)
            .map_err(ProtoConversionError::InvalidArgument)?;
    }

    // An omitted selector requests the default build (unversioned without
    // assignment rules). An explicit empty selector selects nothing
    // (service/matching/matching_engine.go:1451-1454,1795-1805 @ v1.32.0).
    let enhanced = enhanced.then(|| {
        let mut selection =
            req.versions
                .unwrap_or_else(|| taskqueue_proto::TaskQueueVersionSelection {
                    unversioned: true,
                    ..Default::default()
                });
        if selection.unversioned {
            selection.build_ids.push(String::new());
        }
        crate::translate::EnhancedTaskQueueSelection {
            build_ids: selection.build_ids.into_iter().collect(),
            all_active: selection.all_active,
            task_queue_types: if req.task_queue_types.is_empty() {
                [
                    enums::TaskQueueType::Workflow as i32,
                    enums::TaskQueueType::Activity as i32,
                ]
                .into()
            } else {
                req.task_queue_types.into_iter().collect()
            },
            report_pollers: req.report_pollers,
            report_task_reachability: req.report_task_reachability,
        }
    });

    Ok(EdgeDescribeTaskQueueRequest {
        namespace: req.namespace,
        task_queue: task_queue.name.clone(),
        task_queue_type: deployment_task_queue_type_to_domain(task_type),
        sticky: enums::TaskQueueKind::try_from(task_queue.kind).ok()
            == Some(enums::TaskQueueKind::Sticky),
        include_status: req.include_task_queue_status,
        report_stats: req.report_stats,
        enhanced,
    })
}

/// Validate a `ListTaskQueuePartitions` request before any runtime lookup
/// (api-conformance-task-queue Property 3): the namespace and task queue must be
/// present and the task-queue kind must be a recognized enum. All failures surface as
/// `INVALID_ARGUMENT` (via [`proto_conversion_status`](crate::grpc::errors::proto_conversion_status)).
pub fn list_task_queue_partitions_request_to_edge(
    req: workflowservice::ListTaskQueuePartitionsRequest,
) -> Result<EdgeListTaskQueuePartitionsRequest, ProtoConversionError> {
    if req.namespace.trim().is_empty() {
        return Err(ProtoConversionError::MissingField(
            "ListTaskQueuePartitionsRequest.namespace",
        ));
    }
    let task_queue = req.task_queue.ok_or(ProtoConversionError::MissingField(
        "ListTaskQueuePartitionsRequest.task_queue",
    ))?;
    if task_queue.name.trim().is_empty() {
        return Err(ProtoConversionError::MissingField(
            "ListTaskQueuePartitionsRequest.task_queue.name",
        ));
    }
    // Reject an unrecognized task-queue kind enum (Requirement 3.4). UNSPECIFIED /
    // NORMAL / STICKY (and WORKER_COMMANDS) all decode; any other wire value is rejected.
    if enums::TaskQueueKind::try_from(task_queue.kind).is_err() {
        return Err(ProtoConversionError::InvalidArgument(format!(
            "unrecognized task queue kind: {}",
            task_queue.kind
        )));
    }
    check_text("TaskQueue", &task_queue.name).map_err(ProtoConversionError::InvalidArgument)?;
    Ok(EdgeListTaskQueuePartitionsRequest {
        namespace: req.namespace,
        task_queue: task_queue.name,
    })
}

/// Project the edge partition topology onto the wire `ListTaskQueuePartitionsResponse`.
pub fn list_task_queue_partitions_response_to_proto(
    resp: EdgeListTaskQueuePartitionsResponse,
) -> workflowservice::ListTaskQueuePartitionsResponse {
    workflowservice::ListTaskQueuePartitionsResponse {
        activity_task_queue_partitions: resp
            .activity_partitions
            .into_iter()
            .map(task_queue_partition_to_proto)
            .collect(),
        workflow_task_queue_partitions: resp
            .workflow_partitions
            .into_iter()
            .map(task_queue_partition_to_proto)
            .collect(),
    }
}

fn task_queue_partition_to_proto(
    partition: EdgeTaskQueuePartition,
) -> taskqueue_proto::TaskQueuePartitionMetadata {
    taskqueue_proto::TaskQueuePartitionMetadata {
        key: partition.key,
        owner_host_name: partition.owner_host_name,
    }
}

// Queue statistics are also exposed through the deprecated task_queue_status
// backlog hint for older SDK readers.
#[allow(deprecated)]
pub fn describe_task_queue_response_to_proto(
    resp: EdgeDescribeTaskQueueResponse,
) -> workflowservice::DescribeTaskQueueResponse {
    // Enhanced replies have no legacy status, configuration or top-level
    // statistics (service/matching/matching_engine.go:1551-1590 @ v1.32.0).
    if let Some(versions) = resp.versions_info {
        let versions_info = versions
            .into_iter()
            .map(|(id, version)| {
                let types_info = version
                    .types
                    .into_iter()
                    .map(|(kind, info)| {
                        (
                            kind,
                            taskqueue_proto::TaskQueueTypeInfo {
                                pollers: info.pollers.into_iter().map(poller_to_proto).collect(),
                                stats: info.stats.map(task_queue_stats_to_proto),
                            },
                        )
                    })
                    .collect();
                (
                    id,
                    taskqueue_proto::TaskQueueVersionInfo {
                        types_info,
                        task_reachability: version.task_reachability as i32,
                    },
                )
            })
            .collect();
        return workflowservice::DescribeTaskQueueResponse {
            versions_info,
            ..Default::default()
        };
    }
    // Worker-version capabilities are still absent, but queue-level Worker
    // Deployment versioning is published when the queue is owned by a deployment.
    let versioning_info = resp
        .versioning_info
        .map(task_queue_versioning_info_to_proto);
    let stats_by_priority_key = resp
        .stats_by_priority_key
        .into_iter()
        .map(|(priority_key, stats)| (priority_key, task_queue_stats_to_proto(stats)))
        .collect();
    let stats = resp.stats.map(task_queue_stats_to_proto);
    workflowservice::DescribeTaskQueueResponse {
        pollers: resp.pollers.into_iter().map(poller_to_proto).collect(),
        stats,
        stats_by_priority_key,
        versioning_info,
        config: Some(task_queue_config_to_proto(resp.config)),
        effective_rate_limit: None,
        task_queue_status: resp.backlog_count_hint.map(|backlog_count_hint| {
            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueueStatus {
                backlog_count_hint,
                ..Default::default()
            }
        }),
        versions_info: BTreeMap::new(),
    }
}

fn poller_to_proto(poller: crate::translate::PollerInfo) -> taskqueue_proto::PollerInfo {
    taskqueue_proto::PollerInfo {
        last_access_time: poller.last_access_time.map(to_proto_timestamp),
        identity: poller.identity,
        rate_per_second: poller.rate_per_second,
        worker_version_capabilities: poller.versioning.worker_version_capabilities,
        deployment_options: poller.versioning.deployment_options,
    }
}

fn task_queue_stats_to_proto(
    stats: crate::translate::TaskQueueStatsDto,
) -> taskqueue_proto::TaskQueueStats {
    taskqueue_proto::TaskQueueStats {
        rate_limiting_active: stats.rate_limiting_active,
        approximate_backlog_count: stats.approximate_backlog_count,
        approximate_backlog_age: time::Duration::try_from(stats.approximate_backlog_age)
            .ok()
            .map(to_proto_duration),
        tasks_add_rate: stats.tasks_add_rate,
        tasks_dispatch_rate: stats.tasks_dispatch_rate,
    }
}

/// Map the edge task-queue versioning DTO onto the proto message. The deprecated
/// string fields follow v1.32.0's matching layer
/// (`task_queue_partition_manager.go:1264 @ v1.32.0`): the current-version string is
/// `WorkerDeploymentVersionToStringV31` (a nil current renders `__unversioned__`),
/// while the ramping string/struct are populated only when actually ramping (a nil
/// ramping renders as empty string / nil struct, not `__unversioned__`).
#[allow(deprecated)]
fn task_queue_versioning_info_to_proto(
    info: crate::translate::TaskQueueVersioningInfo,
) -> taskqueue_proto::TaskQueueVersioningInfo {
    fn version_struct(
        id: &crate::translate::WorkerDeploymentVersionId,
    ) -> deployment_proto::WorkerDeploymentVersion {
        deployment_proto::WorkerDeploymentVersion {
            deployment_name: id.deployment_name.clone(),
            build_id: id.build_id.clone(),
        }
    }
    fn version_string(id: &crate::translate::WorkerDeploymentVersionId) -> String {
        format!("{}.{}", id.deployment_name, id.build_id)
    }

    let current_version = info
        .current_deployment_version
        .as_ref()
        .map(version_string)
        .unwrap_or_else(|| UNVERSIONED_VERSION_ID.to_string());
    let ramping_version = if info.ramping_to_unversioned {
        // Ramp to unversioned workers: nil structured version, `__unversioned__`
        // in the deprecated string field (`ExternalWorkerDeploymentVersionToStringV31`
        // of nil @ v1.32.0).
        UNVERSIONED_VERSION_ID.to_string()
    } else {
        info.ramping_deployment_version
            .as_ref()
            .map(version_string)
            .unwrap_or_default()
    };
    taskqueue_proto::TaskQueueVersioningInfo {
        current_deployment_version: info.current_deployment_version.as_ref().map(version_struct),
        current_version,
        ramping_deployment_version: info.ramping_deployment_version.as_ref().map(version_struct),
        ramping_version,
        ramping_version_percentage: info.ramping_version_percentage,
        update_time: info.update_time.map(to_proto_timestamp),
    }
}

pub fn task_queue_config_from_update_request(
    req: &workflowservice::UpdateTaskQueueConfigRequest,
) -> TaskQueueConfig {
    let now = OffsetDateTime::now_utc();
    let metadata = |reason: String| crate::translate::TaskQueueConfigMetadata {
        reason,
        update_identity: req.identity.clone(),
        update_time: now,
    };
    TaskQueueConfig {
        queue_rate_limit: req
            .update_queue_rate_limit
            .as_ref()
            .and_then(|update| update.rate_limit.as_ref())
            .map(|rate_limit| rate_limit.requests_per_second),
        queue_rate_limit_metadata: req
            .update_queue_rate_limit
            .as_ref()
            .map(|update| metadata(update.reason.clone())),
        fairness_key_rate_limit_default: req
            .update_fairness_key_rate_limit_default
            .as_ref()
            .and_then(|update| update.rate_limit.as_ref())
            .map(|rate_limit| rate_limit.requests_per_second),
        fairness_key_rate_limit_metadata: req
            .update_fairness_key_rate_limit_default
            .as_ref()
            .map(|update| metadata(update.reason.clone())),
        fairness_weight_overrides: req.set_fairness_weight_overrides.clone(),
    }
}

pub fn task_queue_config_to_proto(config: TaskQueueConfig) -> taskqueue_proto::TaskQueueConfig {
    taskqueue_proto::TaskQueueConfig {
        queue_rate_limit: (config.queue_rate_limit.is_some()
            || config.queue_rate_limit_metadata.is_some())
        .then(|| {
            rate_limit_config_to_proto(config.queue_rate_limit, config.queue_rate_limit_metadata)
        }),
        fairness_keys_rate_limit_default: (config.fairness_key_rate_limit_default.is_some()
            || config.fairness_key_rate_limit_metadata.is_some())
        .then(|| {
            rate_limit_config_to_proto(
                config.fairness_key_rate_limit_default,
                config.fairness_key_rate_limit_metadata,
            )
        }),
        fairness_weight_overrides: config.fairness_weight_overrides,
    }
}

fn rate_limit_config_to_proto(
    requests_per_second: Option<f32>,
    metadata: Option<crate::translate::TaskQueueConfigMetadata>,
) -> taskqueue_proto::RateLimitConfig {
    taskqueue_proto::RateLimitConfig {
        rate_limit: requests_per_second.map(|requests_per_second| taskqueue_proto::RateLimit {
            requests_per_second,
        }),
        metadata: metadata.map(|metadata| taskqueue_proto::ConfigMetadata {
            reason: metadata.reason,
            update_identity: metadata.update_identity,
            update_time: Some(to_proto_timestamp(metadata.update_time)),
        }),
    }
}

pub fn delete_request_to_edge(
    req: workflowservice::DeleteWorkflowExecutionRequest,
) -> Result<EdgeDeleteWorkflowExecutionRequest, ProtoConversionError> {
    // service/frontend/workflow_handler.go:2491-2493 @ v1.32.0.
    let (execution, run_id) = validate_execution(req.workflow_execution.as_ref())?;

    Ok(EdgeDeleteWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
    })
}

pub fn reset_request_to_edge(
    req: workflowservice::ResetWorkflowExecutionRequest,
) -> Result<EdgeResetWorkflowExecutionRequest, ProtoConversionError> {
    // The request ID, set and within the limit, comes before the execution
    // (service/frontend/workflow_handler.go:2398-2407; errors.go:19,31
    // @ v1.32.0).
    if req.request_id.is_empty() {
        return Err(invalid_argument("RequestId is not set on request."));
    }
    validate_request_id_length(&req.request_id)?;
    let (execution, run_id) = validate_execution(req.workflow_execution.as_ref())?;

    // The frontend checks the reapply type after the execution and before
    // inspecting any post-reset operation, even when there are none
    // (service/frontend/workflow_handler.go:2405-2414 @ v1.32.0).
    let reapply_exclusions =
        reset_reapply_exclusions(req.reset_reapply_type, &req.reset_reapply_exclude_types)
            .map_err(ProtoConversionError::Internal)?;

    // All post-reset configs are checked before history considers even
    // the first override or mask (service/frontend/workflow_handler.go:2409-2425 @ v1.32.0).
    refuse_time_skipping(post_reset_time_skipping(&req.post_reset_operations))?;
    let post_reset_updates = post_reset_updates(req.post_reset_operations)?;

    Ok(EdgeResetWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
        reason: req.reason,
        workflow_task_finish_event_id: req.workflow_task_finish_event_id,
        request_id: non_empty(req.request_id),
        reapply_exclusions,
        post_reset_updates,
    })
}

/// Return what a reset leaves out of its reapply, or its INTERNAL message.
/// Only UNSPECIFIED defaults to ALL_ELIGIBLE. Using the generated getter
/// would also default unknown wire values before the frontend can refuse them
/// (common/enums/defaults.go:65-69, service/frontend/workflow_handler.go:2409-2412,
/// service/history/api/resetworkflow/api.go:233-259 @ v1.32.0).
pub(crate) fn reset_reapply_exclusions(
    reapply_type: i32,
    exclude_types: &[i32],
) -> Result<ResetReapplyExclusions, String> {
    let reapply = enums::ResetReapplyType::try_from(reapply_type)
        .map_err(|_| format!("unknown reset reapply type: {reapply_type}"))?;
    let (exclude_signal, exclude_update) = match reapply {
        enums::ResetReapplyType::Signal => (false, true),
        enums::ResetReapplyType::None => (true, true),
        enums::ResetReapplyType::Unspecified | enums::ResetReapplyType::AllEligible => {
            (false, false)
        }
    };
    let excluded = |kind: enums::ResetReapplyExcludeType| exclude_types.contains(&(kind as i32));
    let exclude_signal = exclude_signal || excluded(enums::ResetReapplyExcludeType::Signal);
    let exclude_update = exclude_update || excluded(enums::ResetReapplyExcludeType::Update);
    let exclude_nexus = excluded(enums::ResetReapplyExcludeType::Nexus);
    // NONE excludes only signals and updates, so Nexus events need the exclude
    // list. Skipping the history walk requires every type, including the
    // deprecated CANCEL_REQUEST
    // (service/history/api/resetworkflow/api.go:233-259 @ v1.32.0,
    // service/history/ndc/workflow_resetter.go:730-734,1380-1391 @ v1.32.0).
    #[allow(deprecated)]
    let exclude_all = exclude_signal
        && exclude_update
        && exclude_nexus
        && excluded(enums::ResetReapplyExcludeType::CancelRequest);
    Ok(ResetReapplyExclusions {
        signal: exclude_signal,
        update: exclude_update,
        nexus: exclude_nexus,
        all: exclude_all,
    })
}

/// The first present config is enough to refuse a direct or batch reset.
/// Missing options and other operations contribute no config
/// (service/frontend/workflow_handler.go:2414-2423,5831-5840 @ v1.32.0).
pub(crate) fn post_reset_time_skipping(
    operations: &[workflow::PostResetOperation],
) -> Option<&proto_common::TimeSkippingConfig> {
    operations.iter().find_map(|operation| {
        let workflow::post_reset_operation::Variant::UpdateWorkflowOptions(update) =
            operation.variant.as_ref()?
        else {
            return None;
        };
        update
            .workflow_execution_options
            .as_ref()?
            .time_skipping_config
            .as_ref()
    })
}

/// Translate a reset's `post_reset_operations` into the options updates the
/// reset applies to its new run, in request order. `ResetWorkflowExecution`
/// and a batch reset share it: the batcher sends the batch's operations with
/// each workflow's reset (`service/worker/batcher/activities.go:739-750
/// @ v1.32.0`).
pub(crate) fn post_reset_updates(
    operations: Vec<workflow::PostResetOperation>,
) -> Result<Vec<tokeira_runtime::PostResetUpdate>, ProtoConversionError> {
    let mut updates = Vec::new();
    for operation in operations {
        let Some(variant) = operation.variant else {
            return Err(ProtoConversionError::InvalidArgument(
                "unsupported post reset operation: unspecified".to_string(),
            ));
        };
        match variant {
            workflow::post_reset_operation::Variant::UpdateWorkflowOptions(update) => {
                // Reset validates the original override without inferring a
                // version. Its merge runs later on the new run
                // (service/history/api/resetworkflow/api.go:284 and
                // service/history/ndc/workflow_resetter.go:1399 @ v1.32.0).
                let translated = workflow_execution_options_change(
                    update.workflow_execution_options,
                    update.update_mask,
                );
                if translated.implied_pinned.is_some() {
                    return Err(invalid_argument(
                        "must provide version if override is pinned.",
                    ));
                }
                if let Some(fault) = translated.override_fault {
                    return Err(ProtoConversionError::InvalidArgument(fault));
                }
                if let Some(fault) = translated.mask_fault {
                    return Err(ProtoConversionError::InvalidArgument(format!(
                        "error applying update_options: {fault}"
                    )));
                }
                if let Some(fault) = translated.merge_fault {
                    return Err(ProtoConversionError::InvalidArgument(fault));
                }
                let requested = translated.checked_override.as_ref();
                updates.push(tokeira_runtime::PostResetUpdate {
                    options: tokeira_kernel::PostResetOptions {
                        versioning_override: to_internal::versioning_override_change_to_kernel(
                            &translated.versioning_override,
                        ),
                        priority: to_internal::priority_change_to_kernel(translated.priority),
                    },
                    requested_override: requested.map(versioning_override_to_kernel),
                    checks_membership: requested.is_some_and(VersioningOverride::checks_membership),
                });
            }
            _ => {
                return Err(ProtoConversionError::InvalidArgument(
                    "unsupported post reset operation".to_string(),
                ));
            }
        }
    }

    Ok(updates)
}

pub fn reset_response_to_proto(
    resp: EdgeResetWorkflowExecutionResponse,
) -> workflowservice::ResetWorkflowExecutionResponse {
    workflowservice::ResetWorkflowExecutionResponse {
        run_id: resp.run_id.0.to_string(),
    }
}

/// A system operation uses the shared workflow validator before it is
/// scheduled. The public RPC also runs frontend-only checks
/// (chasm/lib/workflow/validator.go:148-220 @ v1.32.0).
pub(crate) fn validate_signal_with_start_fields(
    req: &workflowservice::SignalWithStartWorkflowExecutionRequest,
) -> Result<(&taskqueue_proto::TaskQueue, Option<RetryPolicy>), ProtoConversionError> {
    validate_workflow_id(&req.workflow_id)?;
    let task_queue = validate_signal_with_start_names(
        &req.signal_name,
        req.workflow_type.as_ref(),
        req.task_queue.as_ref(),
        &req.request_id,
    )?;
    validate_start_timeouts(
        req.workflow_execution_timeout.as_ref(),
        req.workflow_run_timeout.as_ref(),
        req.workflow_task_timeout.as_ref(),
    )?;
    let retry_policy = workflow_retry_policy(req.retry_policy.as_ref())?;
    validate_start_delay(&req.cron_schedule, req.workflow_start_delay.as_ref())?;
    validate_workflow_id_policies(
        req.workflow_id_reuse_policy,
        req.workflow_id_conflict_policy,
    )?;
    if matches!(
        enums::WorkflowIdConflictPolicy::try_from(req.workflow_id_conflict_policy).ok(),
        Some(enums::WorkflowIdConflictPolicy::Fail)
    ) {
        // Signal-with-start defaults to USE_EXISTING and refuses FAIL at the
        // frontend, naming the policy
        // (chasm/lib/workflow/validator.go:23,201-205
        // @ v1.32.0).
        return Err(invalid_argument(
            "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported \
             for this operation.",
        ));
    }

    Ok((task_queue, retry_policy))
}

/// A signal-with-start checks the cron schedule before the workflow ID.
/// As in [`start_request_to_edge`], search attribute faults take precedence
/// over priority, links and time skipping, even for an existing run
/// (service/frontend/workflow_handler.go:2345-2368,
/// chasm/lib/workflow/validator.go:148-221 @ v1.32.0).
pub fn signal_with_start_request_to_edge(
    req: workflowservice::SignalWithStartWorkflowExecutionRequest,
) -> Result<EdgeSignalWithStartWorkflowExecutionRequest, ProtoConversionError> {
    validate_client_cron_schedule(non_empty(req.cron_schedule.clone()).as_deref())?;
    signal_with_start_history_request(req)
}

// The system handler enters history directly, bypassing frontend cron validation
// (chasm/lib/workflow/nexus_service.go:39-42 @ v1.32.0).
pub(crate) fn signal_with_start_history_request(
    mut req: workflowservice::SignalWithStartWorkflowExecutionRequest,
) -> Result<EdgeSignalWithStartWorkflowExecutionRequest, ProtoConversionError> {
    let (task_queue, retry_policy) = validate_signal_with_start_fields(&req)?;
    let task_queue = task_queue.clone();

    let mut conflict_policy = if matches!(
        enums::WorkflowIdConflictPolicy::try_from(req.workflow_id_conflict_policy).ok(),
        None | Some(enums::WorkflowIdConflictPolicy::Unspecified)
    ) {
        tokeira_kernel::WorkflowIdConflictPolicy::UseExisting
    } else {
        extract_conflict_policy(req.workflow_id_conflict_policy)
    };
    let mut reuse_policy = extract_reuse_policy(req.workflow_id_reuse_policy);
    migrate_reuse_policy(
        &mut reuse_policy,
        &mut conflict_policy,
        req.workflow_id_reuse_policy,
    );

    let cron_schedule = non_empty(std::mem::take(&mut req.cron_schedule));
    // v1.32.0 checks the search attributes here. What follows them is checked
    // now, and its first fault waits behind theirs.
    let after_search_attributes = (|| {
        let priority = priority_to_edge(req.priority.as_ref())?;
        validate_links(&req.links)?;
        // Even a signal to an open run must pass the frontend gate
        // (service/frontend/workflow_handler.go:2355-2368 @ v1.32.0).
        refuse_time_skipping(req.time_skipping_config.as_ref())?;
        // History's limits follow the frontend's checks: the start's input and
        // memo (`signalwithstartworkflow/api.go:67 @ v1.32.0`;
        // `payload-admission-limits` criteria 2.2, 2.3).
        payload_limits::check_start_input_and_memo(
            req.input.as_ref(),
            req.memo.as_ref(),
            "SignalWithStartWorkflowExecution",
        )?;
        // The versioning override follows the start's limits
        // (service/history/api/signalwithstartworkflow/api.go:67-76
        // @ v1.32.0).
        let versioning_override = versioning_override_to_edge(req.versioning_override.take())?;
        Ok((priority, links_to_edge(&req.links)?, versioning_override))
    })();
    // History checks the signal's size once the override's pinned version has
    // been checked against the task queue, which the service does: the
    // signal's fault travels with the request
    // (signalwithstartworkflow/api.go:73; signal_with_start_workflow.go:106
    // @ v1.32.0).
    let signal_refusal = payload_limits::check_blob(
        payload_limits::encoded_size(req.signal_input.as_ref()),
        "SignalWithStartWorkflowExecution",
    )
    .err()
    .map(|error| error.to_string());
    let ((priority, links, versioning_override), search_attributes) =
        defer_past_search_attributes(req.search_attributes.take(), after_search_attributes)?;

    let (workflow_execution_timeout, workflow_run_timeout) = start_timeouts(
        req.workflow_execution_timeout.as_ref(),
        req.workflow_run_timeout.as_ref(),
    );
    Ok(EdgeSignalWithStartWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        workflow_type: req.workflow_type.map(|wt| wt.name).unwrap_or_default(),
        task_queue: task_queue.name.clone(),
        input: req
            .input
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        request_id: non_empty(req.request_id),
        memo: req.memo.as_ref().map(memo_to_domain).unwrap_or_default(),
        search_attributes: Default::default(),
        search_attribute_admission: search_attributes,
        identity: non_empty(req.identity),
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout: workflow_task_timeout_to_time(req.workflow_task_timeout.as_ref()),
        retry_policy,
        conflict_policy,
        reuse_policy,
        header: req.header.as_ref().map(headers_to_domain),
        workflow_start_delay: valid_non_negative_duration(
            req.workflow_start_delay.as_ref(),
            "SignalWithStartWorkflowExecutionRequest.workflow_start_delay",
        )?,
        user_metadata: user_metadata_to_edge(req.user_metadata.as_ref()),
        links,
        versioning_override,
        priority,
        cron_schedule,
        signal_name: req.signal_name,
        signal_input: req
            .signal_input
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        signal_refusal,
    })
}

pub fn signal_with_start_response_to_proto(
    resp: EdgeSignalWithStartWorkflowExecutionResponse,
    namespace: String,
    workflow_id: String,
) -> workflowservice::SignalWithStartWorkflowExecutionResponse {
    let run_id = resp.run_id.0.to_string();
    workflowservice::SignalWithStartWorkflowExecutionResponse {
        first_execution_run_id: resp.first_execution_run_id.0.to_string(),
        signal_link: Some(request_id_ref_link(
            &namespace,
            &workflow_id,
            &run_id,
            &resp.request_id,
            enums::EventType::WorkflowExecutionSignaled as i32,
        )),
        run_id,
        started: resp.started,
    }
}

fn is_close_event(event_type: i32) -> bool {
    use tokeira_proto::enums::EventType;
    matches!(
        EventType::try_from(event_type),
        Ok(EventType::WorkflowExecutionCompleted
            | EventType::WorkflowExecutionFailed
            | EventType::WorkflowExecutionTimedOut
            | EventType::WorkflowExecutionCanceled
            | EventType::WorkflowExecutionTerminated
            | EventType::WorkflowExecutionContinuedAsNew)
    )
}

// v1.62-sync: reads deprecated `namespace` and `control` fields on
// `RequestCancelExternalWorkflowExecutionCommandAttributes`,
// `StartChildWorkflowExecutionCommandAttributes`, and
// `SignalExternalWorkflowExecutionCommandAttributes`. v1.62 replaces `namespace`
// with `namespace_id` (equivalent semantics) and moves `control` to a separate
// `input_payload` shape; edge preserves both reads so v0.4-era SDK completions
// that still send the old shape continue to dispatch correctly.
#[allow(deprecated)]
fn memo_patch_to_domain(value: &proto_common::Memo) -> MemoPatch {
    MemoPatch(
        value
            .fields
            .iter()
            .map(|(key, payload)| {
                let change = if is_temporal_nil_payload(payload) {
                    FieldChange::Clear
                } else {
                    FieldChange::Set(payload_to_domain(payload))
                };
                (key.clone(), change)
            })
            .collect(),
    )
}

fn search_attributes_patch_to_domain(
    value: &proto_common::SearchAttributes,
) -> Result<SearchAttributesPatch, ProtoConversionError> {
    let mut patch = BTreeMap::new();
    for (key, payload) in &value.indexed_fields {
        if tokeira_types::is_banned_predefined_search_attribute(key) {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "{key} attribute can't be set in SearchAttributes"
            )));
        }
        let change = if is_temporal_nil_payload(payload) {
            FieldChange::Clear
        } else {
            FieldChange::Set(search_attr_payload_to_domain(payload)?)
        };
        patch.insert(key.clone(), change);
    }
    Ok(SearchAttributesPatch(patch))
}

#[allow(deprecated)]
/// What v1.32.0 measures on a workflow task's command, on the proto it
/// arrived as (`workflow-task-command-limits` criterion 2.12). A field above
/// its warn limit is logged; the kernel checks the limits where v1.32.0 does.
pub fn command_payload_sizes(cmd: &command::Command) -> CommandPayloadSizes {
    use command::command::Attributes;
    let mut sizes = CommandPayloadSizes::default();
    match cmd.attributes.as_ref() {
        Some(Attributes::ScheduleActivityTaskCommandAttributes(attrs)) => {
            sizes.payload = Some(payload_limits::encoded_size(attrs.input.as_ref()));
        }
        Some(Attributes::CompleteWorkflowExecutionCommandAttributes(attrs)) => {
            sizes.payload = Some(payload_limits::encoded_size(attrs.result.as_ref()));
        }
        Some(Attributes::FailWorkflowExecutionCommandAttributes(attrs)) => {
            sizes.payload = Some(payload_limits::encoded_size(attrs.failure.as_ref()));
        }
        Some(Attributes::RecordMarkerCommandAttributes(attrs)) => {
            // Marker details charge bare keys plus each Payloads message,
            // excluding the outer map framing (common/util.go:679-686 @ v1.32.0).
            sizes.payload = Some(
                attrs
                    .details
                    .iter()
                    .map(|(key, payloads)| key.len() + payloads.go_size())
                    .sum(),
            );
        }
        Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) => {
            sizes.payload = Some(payload_limits::encoded_size(attrs.input.as_ref()));
            sizes.memo = Some(payload_limits::encoded_size(attrs.memo.as_ref()));
            sizes.search_attributes = attrs.search_attributes.as_ref().map(search_attribute_sizes);
        }
        Some(Attributes::StartChildWorkflowExecutionCommandAttributes(attrs)) => {
            sizes.payload = Some(payload_limits::encoded_size(attrs.input.as_ref()));
            sizes.memo = Some(payload_limits::encoded_size(attrs.memo.as_ref()));
            sizes.search_attributes = attrs.search_attributes.as_ref().map(search_attribute_sizes);
        }
        Some(Attributes::SignalExternalWorkflowExecutionCommandAttributes(attrs)) => {
            sizes.payload = Some(payload_limits::encoded_size(attrs.input.as_ref()));
        }
        Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(attrs)) => {
            sizes.upserted_fields = Some(upserted_field_sizes(
                attrs
                    .search_attributes
                    .as_ref()
                    .map(|attributes| &attributes.indexed_fields),
            ));
        }
        Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(attrs)) => {
            sizes.upserted_fields = Some(upserted_field_sizes(
                attrs.upserted_memo.as_ref().map(|memo| &memo.fields),
            ));
        }
        Some(Attributes::ScheduleNexusOperationCommandAttributes(attrs))
            if attrs.endpoint != tokeira_kernel::limits::SYSTEM_NEXUS_ENDPOINT =>
        {
            sizes.payload = Some(payload_limits::encoded_size(attrs.input.as_ref()));
        }
        _ => {}
    }
    let operation = cmd.command_type().as_str_name();
    if let Some(size) = sizes.payload {
        payload_limits::note_blob_size(size, operation);
    }
    if let Some(size) = sizes.memo {
        payload_limits::note_memo_size(size, operation);
    }
    sizes
}

/// Search attributes as `ValidateSize` measures them: the key count, each
/// value's data length and the map's encoded size
/// (`common/searchattribute/validator.go:203-232 @ v1.32.0`).
fn search_attribute_sizes(attributes: &proto_common::SearchAttributes) -> SearchAttributeSizes {
    SearchAttributeSizes {
        keys: attributes.indexed_fields.len(),
        value_sizes: attributes
            .indexed_fields
            .iter()
            .map(|(key, payload)| (key.clone(), payload.data.len()))
            .collect(),
        total: go_payload_map_size(&attributes.indexed_fields),
    }
}

/// An upsert's fields: their key and data lengths summed (`payloadsMapSize`,
/// workflow_task_completed_handler.go:1430-1438 @ v1.32.0), and each field it
/// sets, for the kernel's merged map. A field that removes its key isn't set.
fn upserted_field_sizes(
    fields: Option<&BTreeMap<String, proto_common::Payload>>,
) -> UpsertedFieldSizes {
    let Some(fields) = fields else {
        return UpsertedFieldSizes::default();
    };
    UpsertedFieldSizes {
        fields_size: fields
            .iter()
            .map(|(key, payload)| key.len() + payload.data.len())
            .sum(),
        set_fields: fields
            .iter()
            .filter(|(_, payload)| !is_temporal_nil_payload(payload))
            .map(|(key, payload)| {
                (
                    key.clone(),
                    PayloadSize {
                        data: payload.data.len(),
                        encoded: payload.go_size(),
                    },
                )
            })
            .collect(),
    }
}

/// A protocol message's body: the encoded size of its `Any` and its full
/// message name (`proto.Size(message.Body)` and `protocol.Identify`,
/// workflow_task_completed_handler.go:395-406; common/protocol/naming.go:44-63
/// @ v1.32.0).
fn protocol_message_sizes(body: Option<&prost_types::Any>) -> CommandPayloadSizes {
    let Some(body) = body else {
        return CommandPayloadSizes::default();
    };
    CommandPayloadSizes {
        protocol_message: Some(ProtocolMessageSize {
            body: body.encoded_len(),
            type_name: body
                .type_url
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_owned(),
        }),
        ..CommandPayloadSizes::default()
    }
}

// A wire fault must go through completion so the failed task and its
// replacement commit together. Child and continue-as-new timing errors
// wait for namespace mapping in admit_commands, even when conversion
// would erase mixed signs (service/history/api/respondworkflowtaskcompleted/
// workflow_task_completed_handler.go:1047-1078,1172-1199 @ v1.32.0).
#[allow(deprecated)] // The target namespace still travels by name on the wire.
fn invalid_command_attributes(
    attributes: &Attributes,
    default_namespace: &str,
) -> Option<WorkflowCommand> {
    let mut namespace = default_namespace;
    let search_attributes = match attributes {
        Attributes::StartChildWorkflowExecutionCommandAttributes(a) => {
            if !a.namespace.is_empty() {
                namespace = &a.namespace;
            }
            a.search_attributes.as_ref()
        }
        Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(a) => {
            a.search_attributes.as_ref()
        }
        Attributes::UpsertWorkflowSearchAttributesCommandAttributes(a) => {
            a.search_attributes.as_ref()
        }
        _ => None,
    };
    // Unaliasing precedes command validation. A continue-as-new must
    // still reach the buffered-event check before even an unmappable NUL
    // alias can fail it. Leave its map for admit_commands to defer
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1047-1076,1172-1195,1328-1347 @ v1.32.0).
    if let Some(name) =
        search_attributes.and_then(crate::search_attribute_admission::unmappable_name)
    {
        if matches!(
            attributes,
            Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(_)
        ) {
            return None;
        }
        return Some(WorkflowCommand::InvalidSearchAttributes {
            message: crate::search_attribute_admission::missing_mapping(namespace, name),
        });
    }
    let (cause, message) = match attributes {
        // A NUL timer ID is refused by the kernel after the duplicate check.
        // A cancel stores nothing, so no timer it can name holds NUL and its
        // answer is the missing timer's.
        Attributes::StartTimerCommandAttributes(a) => (
            WorkflowTaskFailedCause::BadStartTimerAttributes,
            timer_id_error("StartTimerCommand", &a.timer_id).or_else(|| invalid_timer_duration(a)),
        ),
        Attributes::CancelTimerCommandAttributes(a) => (
            WorkflowTaskFailedCause::BadCancelTimerAttributes,
            timer_id_error("CancelTimerCommand", &a.timer_id),
        ),
        // The validator's only check; an unknown or already cancelled
        // activity is the kernel's to find
        // (service/history/api/command_attr_validator.go:165-177 @ v1.32.0).
        Attributes::RequestCancelActivityTaskCommandAttributes(a) => (
            WorkflowTaskFailedCause::BadRequestCancelActivityAttributes,
            (a.scheduled_event_id <= 0).then(|| {
                "ScheduledEventId is not set on RequestCancelActivityTaskCommand.".to_owned()
            }),
        ),
        Attributes::ScheduleNexusOperationCommandAttributes(a) => (
            WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes,
            invalid_nexus_duration(a),
        ),
        _ => return None,
    };
    message.map(|message| WorkflowCommand::InvalidDuration {
        cause,
        message,
        workflow_type: String::new(),
        task_queue: String::new(),
    })
}

/// The queue checks an embedded activity makes first. It has no default
/// name, unlike a child or continue-as-new. The reserved-name check needs the
/// workflow's queue, so the kernel makes it next
/// (chasm/lib/activity/validator.go:64-66 and
/// common/tqid/task_queue_validator.go:73-147 @ v1.32.0).
fn activity_task_queue(
    task_queue: Option<&taskqueue_proto::TaskQueue>,
) -> Result<&taskqueue_proto::TaskQueue, String> {
    let task_queue = task_queue.ok_or_else(|| "taskQueue is not set".to_owned())?;
    if task_queue.name.is_empty() {
        return Err("missing task queue name".to_owned());
    }
    if exceeds_id_length_limit(&task_queue.name) {
        return Err("taskQueue length exceeds limit".to_owned());
    }
    if task_queue.name.starts_with("/_sys/") {
        return Err("task queue name cannot start with reserved prefix /_sys/".to_owned());
    }
    // A sticky queue's normal name gets the length check only.
    if task_queue.kind == enums::TaskQueueKind::Sticky as i32
        && exceeds_id_length_limit(&task_queue.normal_name)
    {
        return Err("taskQueue length exceeds limit".to_owned());
    }
    Ok(task_queue)
}

// An empty ID, then its length, as both timer validators check them
// (service/history/api/command_attr_validator.go:153-158,190-195 @ v1.32.0).
fn timer_id_error(command: &str, id: &str) -> Option<String> {
    if id.is_empty() {
        return Some(format!("TimerId is not set on {command}."));
    }
    exceeds_id_length_limit(id).then(|| format!(
        "TimerId on {command} exceeds length limit. TimerId={id} Length={} Limit={MAX_ID_LENGTH_LIMIT}",
        id.len()
    ))
}

fn invalid_timer_duration(attrs: &command::StartTimerCommandAttributes) -> Option<String> {
    validate_and_cap_proto_duration(attrs.start_to_fire_timeout.as_ref())
        .err()
        .map(|error| {
            format!(
                "An invalid StartToFireTimeout is set on StartTimerCommand: {error}. \
                 TimerId={}",
                attrs.timer_id,
            )
        })
}

#[path = "activity_fairness.rs"]
mod activity_fairness;

// Retry validation precedes the length and priority checks. Only the raw
// timeout signs remain to check here (chasm/lib/activity/validator.go:101-128 @ v1.32.0).
fn invalid_activity_duration(
    attrs: &command::ScheduleActivityTaskCommandAttributes,
) -> Option<String> {
    validate_activity_durations(
        attrs.schedule_to_close_timeout.as_ref(),
        attrs.schedule_to_start_timeout.as_ref(),
        attrs.start_to_close_timeout.as_ref(),
        attrs.heartbeat_timeout.as_ref(),
    )
    .err()
    .map(|error| error.to_string())
}

// Command timeouts precede the defaulted policy. Capture errors before
// conversion erases invalid signs, but leave the actual command in place
// for mapping and buffered-event checks (service/history/api/command_attr_validator.go:423-453,509-531,570-582
// and common/retrypolicy/retry_policy.go:84-140 @ v1.32.0).
fn command_retry_policy(
    command: &str,
    durations: [(&str, Option<&prost_types::Duration>); 3],
    policy: Option<&proto_common::RetryPolicy>,
    admission: &mut CommandAdmission,
) -> Option<RetryPolicy> {
    for (name, value) in durations {
        if let Err(error) = validate_and_cap_proto_duration(value) {
            admission.timing_error = Some(format!("Invalid {name} on {command}: {error}"));
            return None;
        }
    }
    match workflow_retry_policy(policy) {
        Ok(policy) => policy,
        Err(error) => {
            admission.timing_error =
                Some(format!("invalid WorkflowRetryPolicy on {command}: {error}"));
            None
        }
    }
}

/// The caller has resolved the target namespace. Required names and byte
/// limits precede all timing faults. Cron comes last
/// before search attribute values (service/history/api/command_attr_validator.go:483-531,
/// common/dynamicconfig/constants.go:494-499 and common/backoff/cron.go:15-28 @ v1.32.0).
pub(crate) fn child_attribute_error(
    id: &str,
    kind: &str,
    namespace: &str,
    timing_error: Option<&str>,
    cron: Option<&str>,
) -> Option<String> {
    let limit = MAX_ID_LENGTH_LIMIT;
    if id.is_empty() {
        return Some(format!(
            "Required field WorkflowId is not set on StartChildWorkflowExecutionCommand. WorkflowType={kind} Namespace={namespace}"
        ));
    }
    if kind.is_empty() {
        return Some(format!(
            "Required field WorkflowType is not set on StartChildWorkflowExecutionCommand. WorkflowId={id} Namespace={namespace}"
        ));
    }
    if namespace.len() > limit {
        return Some(format!(
            "Namespace on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={id} WorkflowType={kind} Namespace={namespace} Length={} Limit={limit}",
            namespace.len()
        ));
    }
    if id.len() > limit {
        return Some(format!(
            "WorkflowId on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Length={} Limit={limit} WorkflowType={kind} Namespace={namespace}",
            id.len()
        ));
    }
    if kind.len() > limit {
        return Some(format!(
            "WorkflowType on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={id} WorkflowType={kind} Length={} Limit={limit} Namespace={namespace}",
            kind.len()
        ));
    }
    let reason = match timing_error {
        Some(message) => message.to_owned(),
        None => {
            let error = validate_client_cron_schedule(cron).err()?;
            format!("invalid CronSchedule on StartChildWorkflowExecutionCommand: {error}")
        }
    };
    Some(format!(
        "{reason}. WorkflowId={id} WorkflowType={kind} Namespace={namespace}"
    ))
}

// Even a valid UUID can lose its original spelling when parsed. Capture the
// first target error while the wire fields are intact, but defer it until
// the namespace check (service/history/api/command_attr_validator.go:271-293,318-345 @ v1.32.0).
fn external_run_id(
    namespace: &str,
    id: &str,
    run: &str,
    signal: Option<&str>,
    admission: &mut CommandAdmission,
) -> Option<RunId> {
    let limit = MAX_ID_LENGTH_LIMIT;
    let message = if id.is_empty() {
        match signal {
            Some(name) => format!(
                "WorkflowId is not set on SignalExternalWorkflowExecutionCommand. Namespace={namespace} RunId={run} SignalName={name}"
            ),
            None => format!(
                "WorkflowId is not set on RequestCancelExternalWorkflowExecutionCommand. Namespace={namespace} RunId={run}"
            ),
        }
    } else if exceeds_id_length_limit(namespace) {
        let len = namespace.len();
        match signal {
            Some(name) => format!(
                "Namespace on SignalExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Namespace={namespace} Length={len} Limit={limit} RunId={run} SignalName={name}"
            ),
            None => format!(
                "Namespace on RequestCancelExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} RunId={run} Namespace={namespace} Length={len} Limit={limit}"
            ),
        }
    } else if exceeds_id_length_limit(id) {
        let len = id.len();
        match signal {
            Some(name) => format!(
                "WorkflowId on SignalExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Length={len} Limit={limit} Namespace={namespace} RunId={run} SignalName={name}"
            ),
            None => format!(
                "WorkflowId on RequestCancelExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Length={len} Limit={limit} RunId={run} Namespace={namespace}"
            ),
        }
    } else {
        let run_id = command_run_id(run);
        if run.is_empty() || run_id.is_some() {
            if signal != Some("") {
                return run_id;
            }
            format!(
                "SignalName is not set on SignalExternalWorkflowExecutionCommand. WorkflowId={id} Namespace={namespace} RunId={run}"
            )
        } else {
            match signal {
                Some(name) => format!(
                    "Invalid RunId set on SignalExternalWorkflowExecutionCommand. WorkflowId={id} Namespace={namespace} RunId={run} SignalName={name}"
                ),
                None => format!(
                    "Invalid RunId set on RequestCancelExternalWorkflowExecutionCommand. WorkflowId={id} RunId={run} Namespace={namespace}"
                ),
            }
        }
    };
    admission.external_error = Some(ExternalCommandError::InvalidTarget(message));
    None
}

/// A missing signal execution precedes the namespace check. Other target
/// faults follow it (service/history/api/command_attr_validator.go:263-295,308-345 @ v1.32.0).
pub(crate) fn external_command_failure(
    command: &WorkflowCommand,
    error: Option<&ExternalCommandError>,
    denied: bool,
) -> Option<WorkflowCommand> {
    let cause = match command {
        WorkflowCommand::SignalExternalWorkflowExecution { .. } => {
            WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes
        }
        WorkflowCommand::RequestCancelExternalWorkflowExecution { .. } => {
            WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes
        }
        _ => return None,
    };
    let message = match error {
        Some(ExternalCommandError::MissingExecution) => {
            "Execution is not set on SignalExternalWorkflowExecutionCommand.".to_owned()
        }
        _ if denied => CROSS_NAMESPACE_DENIED.to_owned(),
        Some(ExternalCommandError::InvalidTarget(message)) => message.clone(),
        None => return None,
    };
    Some(WorkflowCommand::InvalidDuration {
        cause,
        message,
        workflow_type: String::new(),
        task_queue: String::new(),
    })
}

/// Keep the validator text bare (service/history/api/command_attr_validator.go:597-599 @ v1.32.0).
/// Task failure supplies the command-specific prefix
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1555-1570,1614-1620 @ v1.32.0).
pub(crate) const CROSS_NAMESPACE_DENIED: &str = "cross namespace commands are not allowed";

/// A wire fault must occupy the child's command position so a prior command
/// can still fail the task (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1188-1201 @ v1.32.0).
pub(crate) fn invalid_child(message: String) -> WorkflowCommand {
    WorkflowCommand::InvalidDuration {
        cause: WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
        message,
        workflow_type: String::new(),
        task_queue: String::new(),
    }
}

pub(crate) fn invalid_nexus_duration(
    attrs: &command::ScheduleNexusOperationCommandAttributes,
) -> Option<String> {
    [
        (
            "ScheduleToCloseTimeout",
            attrs.schedule_to_close_timeout.as_ref(),
        ),
        (
            "ScheduleToStartTimeout",
            attrs.schedule_to_start_timeout.as_ref(),
        ),
        ("StartToCloseTimeout", attrs.start_to_close_timeout.as_ref()),
    ]
    .into_iter()
    .find_map(|(name, value)| {
        validate_and_cap_proto_duration(value).err().map(|error| {
            format!("ScheduleNexusOperationCommandAttributes.{name} is invalid: {error}")
        })
    })
}

/// Translate in isolation when no namespace registry or pending close is
/// available. Worker replies use complete task admission to order refusals
/// against mappings and buffered events.
pub fn proto_command_to_workflow_command(
    cmd: command::Command,
    default_namespace: &str,
) -> Result<WorkflowCommand, ProtoConversionError> {
    // Standalone translation has no namespace lookup. The completion
    // path keeps the original payloads until it knows the registered types
    // (common/searchattribute/sadefs/encode_value.go:40-60 @ v1.32.0).
    let mut admission = CommandAdmission::default();
    let mut command = proto_command_to_workflow_command_with_identities(
        cmd,
        default_namespace,
        &tokeira_types::RandomIdentities,
        &mut admission,
    )?;
    if let Some(name) = admission
        .search_attributes
        .as_ref()
        .and_then(crate::search_attribute_admission::unmappable_name)
    {
        return Ok(WorkflowCommand::InvalidSearchAttributes {
            message: crate::search_attribute_admission::missing_mapping(default_namespace, name),
        });
    }
    if let Some(failure) =
        external_command_failure(&command, admission.external_error.as_ref(), false)
    {
        return Ok(failure);
    }
    match command.semantic_command() {
        WorkflowCommand::StartChildWorkflow {
            child_workflow_id,
            workflow_type,
            namespace,
            cron_schedule,
            ..
        } => {
            if let Some(message) = child_attribute_error(
                &child_workflow_id.0,
                &workflow_type.0,
                namespace.as_deref().unwrap_or(default_namespace),
                admission.timing_error.as_deref(),
                cron_schedule.as_deref(),
            ) {
                return Ok(invalid_child(message));
            }
        }
        WorkflowCommand::ContinueAsNew {
            workflow_type,
            task_queue,
            ..
        } => {
            if let Some(message) = admission.timing_error {
                return Ok(WorkflowCommand::InvalidDuration {
                    cause: WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                    message,
                    workflow_type: workflow_type.0.clone(),
                    task_queue: task_queue.0.clone(),
                });
            }
        }
        _ => {}
    }
    if let Some(attributes) = admission.search_attributes {
        match command.semantic_command_mut() {
            WorkflowCommand::UpsertSearchAttributesPatch(patch) => {
                *patch = search_attributes_patch_to_domain(&attributes)?;
            }
            WorkflowCommand::StartChildWorkflow {
                search_attributes, ..
            }
            | WorkflowCommand::ContinueAsNew {
                search_attributes, ..
            } => {
                *search_attributes = search_attributes_to_domain(&attributes)?;
            }
            _ => {}
        }
    }
    if let Some(message) = admission.priority_error {
        return Ok(invalid_child(message));
    }
    Ok(command)
}

/// Allocate command-owned successors and Nexus IDs outside the deterministic kernel.
// Both legacy compatibility flags are still observable in history.
#[allow(deprecated)]
fn proto_command_to_workflow_command_with_identities(
    cmd: command::Command,
    default_namespace: &str,
    identities: &dyn tokeira_types::IdentitySource,
    admission: &mut CommandAdmission,
) -> Result<WorkflowCommand, ProtoConversionError> {
    if let Some(attributes) = &cmd.attributes
        && let Some(invalid) = invalid_command_attributes(attributes, default_namespace)
    {
        return Ok(invalid);
    }

    match cmd.attributes {
        Some(Attributes::ScheduleActivityTaskCommandAttributes(mut attrs)) => {
            activity_fairness::apply(&mut attrs);
            let invalid = |message, queue: &str| WorkflowCommand::InvalidDuration {
                cause: WorkflowTaskFailedCause::BadScheduleActivityAttributes,
                message,
                workflow_type: String::new(),
                task_queue: queue.to_owned(),
            };
            // Only a well-formed queue reaches the reservation check against
            // the parent's queue. An empty name on a shape error prevents the
            // kernel from reporting a reservation ahead of it
            // (common/tqid/task_queue_validator.go:74-85,93-117 @ v1.32.0).
            let queue = match activity_task_queue(attrs.task_queue.as_ref()) {
                Ok(queue) => queue,
                Err(error) => return Ok(invalid(error, "")),
            };
            let activity_type = attrs.activity_type.take().unwrap_or_default().name;
            let (retry_policy, priority) = match validate_activity_attributes(
                &attrs.activity_id,
                &activity_type,
                attrs.retry_policy.as_ref(),
                attrs.priority.as_ref(),
                MAX_ID_LENGTH_LIMIT,
            ) {
                Ok(validated) => validated,
                Err(error) => return Ok(invalid(error.to_string(), &queue.name)),
            };
            if let Some(message) = invalid_activity_duration(&attrs) {
                return Ok(invalid(message, &queue.name));
            }
            Ok(WorkflowCommand::ScheduleActivity {
                activity_id: attrs.activity_id,
                activity_type,
                task_queue: task_queue_to_domain(queue),
                input: attrs
                    .input
                    .as_ref()
                    .map(payloads_to_domain)
                    .unwrap_or_default(),
                header: attrs.header.as_ref().map(headers_to_domain),
                request_eager_execution: attrs.request_eager_execution,
                use_workflow_build_id: attrs.use_workflow_build_id,
                retry_policy: Some(retry_policy),
                deployment: None,
                build_id: None,
                schedule_to_close_timeout: activity_timeout_to_time(
                    attrs.schedule_to_close_timeout.as_ref(),
                ),
                schedule_to_start_timeout: activity_timeout_to_time(
                    attrs.schedule_to_start_timeout.as_ref(),
                ),
                start_to_close_timeout: activity_timeout_to_time(
                    attrs.start_to_close_timeout.as_ref(),
                ),
                heartbeat_timeout: activity_timeout_to_time(attrs.heartbeat_timeout.as_ref()),
                priority,
            })
        }
        Some(Attributes::StartTimerCommandAttributes(attrs)) => {
            let delay = proto_duration_to_time(attrs.start_to_fire_timeout.as_ref())
                .unwrap_or(time::Duration::ZERO);
            Ok(WorkflowCommand::StartTimerWithTimeout {
                timer_id: attrs.timer_id,
                timeout: delay,
            })
        }
        // Unaliasing is a no-op for either empty shape. Distinguish them
        // before domain conversion turns both into an empty patch
        // (common/searchattribute/mapper.go:196-198 and service/history/api/command_attr_validator.go:355-367 @ v1.32.0).
        None if cmd.command_type == enums::CommandType::UpsertWorkflowSearchAttributes as i32 => {
            Ok(missing_upsert_field(
                "UpsertWorkflowSearchAttributesCommandAttributes",
            ))
        }
        Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(attrs)) => {
            let Some(attributes) = attrs.search_attributes else {
                return Ok(missing_upsert_field("SearchAttributes"));
            };
            if attributes.indexed_fields.is_empty() {
                return Ok(missing_upsert_field("IndexedFields"));
            }
            admission.search_attributes = Some(attributes);
            Ok(WorkflowCommand::UpsertSearchAttributesPatch(
                SearchAttributesPatch::default(),
            ))
        }
        Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(attrs)) => {
            // A patch cannot tell an absent memo from one with no fields, so both
            // are refused before the conversion. A field with a nil payload is a
            // deletion and passes
            // (service/history/api/command_attr_validator.go:372-389 @ v1.32.0).
            let Some(memo) = attrs.upserted_memo else {
                return Ok(missing_memo_upsert_field("UpsertedMemo"));
            };
            if memo.fields.is_empty() {
                return Ok(missing_memo_upsert_field("UpsertedMemo.Fields"));
            }
            Ok(WorkflowCommand::UpsertMemoPatch(memo_patch_to_domain(
                &memo,
            )))
        }
        Some(Attributes::CompleteWorkflowExecutionCommandAttributes(attrs)) => {
            Ok(WorkflowCommand::CompleteWorkflow {
                result: attrs
                    .result
                    .as_ref()
                    .map(payloads_to_domain)
                    .unwrap_or_default(),
            })
        }
        Some(Attributes::FailWorkflowExecutionCommandAttributes(attrs)) => {
            Ok(WorkflowCommand::FailWorkflow {
                failure: attrs
                    .failure
                    .as_ref()
                    .map(failure_to_payload)
                    .unwrap_or_else(|| failure_to_payload(&failure_proto::Failure::default())),
            })
        }
        Some(Attributes::RequestCancelActivityTaskCommandAttributes(attrs)) => {
            // The proto command's only key (message.proto:73-76 @ v1.32.0);
            // carried through verbatim (kernel raise K4).
            Ok(WorkflowCommand::RequestCancelActivity {
                scheduled_event_id: attrs.scheduled_event_id,
            })
        }
        Some(Attributes::CancelTimerCommandAttributes(attrs)) => Ok(WorkflowCommand::CancelTimer {
            timer_id: attrs.timer_id,
        }),
        Some(Attributes::CancelWorkflowExecutionCommandAttributes(attrs)) => {
            Ok(WorkflowCommand::CancelWorkflow {
                details: attrs.details.as_ref().map(payloads_to_domain),
            })
        }
        Some(Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(attrs)) => {
            let target_run_id = external_run_id(
                &attrs.namespace,
                &attrs.workflow_id,
                &attrs.run_id,
                None,
                admission,
            );
            Ok(WorkflowCommand::RequestCancelExternalWorkflowExecution {
                reason: attrs.reason,
                child_workflow_only: attrs.child_workflow_only,
                target_namespace_id: NamespaceId(Uuid::nil()),
                target_namespace: non_empty(attrs.namespace),
                target_workflow_id: WorkflowId(attrs.workflow_id),
                target_run_id,
                control: attrs.control,
            })
        }
        Some(Attributes::RecordMarkerCommandAttributes(attrs)) => {
            Ok(WorkflowCommand::RecordMarker {
                marker_name: attrs.marker_name,
                details: attrs
                    .details
                    .iter()
                    .map(|(key, payloads)| (key.clone(), payloads_to_domain(payloads)))
                    .collect(),
                failure: attrs.failure.as_ref().map(failure_to_payload),
                header: attrs
                    .header
                    .as_ref()
                    .map(|header| headers_to_domain(header).0),
            })
        }
        Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) => {
            // A CaN command that omits task_queue / workflow_type inherits them
            // from the previous execution (v1.32.0 ValidateContinueAsNew
            // WorkflowExecutionAttributes: "Inherit … from previous execution if
            // not provided", command_attr_validator.go:402-435). The kernel
            // defaults an empty task queue / workflow type to the current run's,
            // so an absent one passes through as empty here.
            let task_queue = attrs
                .task_queue
                .as_ref()
                .map(task_queue_to_domain)
                .unwrap_or_default();
            let backoff = proto_duration_to_time(attrs.backoff_start_interval.as_ref());
            admission.search_attributes = attrs.search_attributes;
            let command = WorkflowCommand::ContinueAsNew {
                inherit_build_id: attrs.inherit_build_id,
                new_run_id: RunId(identities.next_uuid()),
                workflow_type: WorkflowType(
                    attrs
                        .workflow_type
                        .as_ref()
                        .map(|workflow_type| workflow_type.name.clone())
                        .unwrap_or_default(),
                ),
                task_queue,
                input: attrs
                    .input
                    .as_ref()
                    .map(payloads_to_domain)
                    .unwrap_or_default(),
                memo: attrs.memo.as_ref().map(memo_to_domain).unwrap_or_default(),
                search_attributes: Default::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: workflow_timeout_to_time(attrs.workflow_run_timeout.as_ref()),
                // Zero asks for the current run's default. Substituting 10s here
                // would hide that request from the runtime when the default differs
                // (service/history/api/command_attr_validator.go:435-445 @ v1.32.0).
                workflow_task_timeout: proto_duration_to_time(attrs.workflow_task_timeout.as_ref())
                    .unwrap_or(time::Duration::ZERO),
                retry_policy: command_retry_policy(
                    "ContinueAsNewWorkflowExecutionCommand",
                    [
                        ("WorkflowRunTimeout", attrs.workflow_run_timeout.as_ref()),
                        ("WorkflowTaskTimeout", attrs.workflow_task_timeout.as_ref()),
                        (
                            "BackoffStartInterval",
                            attrs.backoff_start_interval.as_ref(),
                        ),
                    ],
                    attrs.retry_policy.as_ref(),
                    admission,
                ),
                header: attrs.header.as_ref().map(headers_to_domain),
                initial_versioning_behavior: continue_as_new_behavior_from_proto(
                    attrs.initial_versioning_behavior,
                ),
                // Runtime fills this only after resolving predecessor state and
                // cross-task-queue membership.
                successor_versioning_info: None,
            };
            Ok(match backoff {
                Some(backoff) => WorkflowCommand::ContinueAsNewWithBackoff {
                    command: Box::new(command),
                    backoff,
                },
                None => command,
            })
        }
        Some(Attributes::StartChildWorkflowExecutionCommandAttributes(attrs)) => {
            // A child command that omits `task_queue` inherits the parent's
            // (v1.32.0 ValidateStartChildExecutionAttributes: "Inherit taskqueue
            // from parent workflow execution if not provided", command_attr_
            // validator.go:83-92 — normalizes against parentInfo.TaskQueue). The
            // kernel defaults an empty child task queue to the parent's, so an
            // absent command task queue passes through as empty here.
            let task_queue = attrs
                .task_queue
                .as_ref()
                .map(task_queue_to_domain)
                .unwrap_or_default();
            // Preserve the inherited name for history; completion admission
            // binds its stored ID. Temporal fills an omitted child namespace
            // from the parent
            // (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1162
            // @ v1.32.0`).
            let child_namespace =
                non_empty(attrs.namespace).unwrap_or_else(|| default_namespace.to_string());
            // Keep the child intact for target namespace resolution and
            // search attribute validation, even on a malformed override
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1161-1206 @ v1.32.0).
            let versioning_override = child_versioning_override_to_edge(attrs.versioning_override)
                .map(|value| value.as_ref().map(versioning_override_to_kernel))
                .map_err(|error| error.to_string())
                .transpose();
            admission.search_attributes = attrs.search_attributes;
            let (workflow_execution_timeout, workflow_run_timeout) = start_timeouts(
                attrs.workflow_execution_timeout.as_ref(),
                attrs.workflow_run_timeout.as_ref(),
            );
            Ok(WorkflowCommand::StartChildWorkflow {
                inherit_build_id: attrs.inherit_build_id,
                versioning_override,
                child_workflow_id: WorkflowId(attrs.workflow_id),
                namespace_id: NamespaceId(Uuid::nil()),
                namespace: non_empty(child_namespace),
                workflow_type: WorkflowType(
                    attrs
                        .workflow_type
                        .as_ref()
                        .map(|workflow_type| workflow_type.name.clone())
                        .unwrap_or_default(),
                ),
                task_queue,
                input: attrs
                    .input
                    .as_ref()
                    .map(payloads_to_domain)
                    .unwrap_or_default(),
                header: attrs.header.as_ref().map(headers_to_domain),
                memo: attrs.memo.as_ref().map(memo_to_domain).unwrap_or_default(),
                search_attributes: Default::default(),
                workflow_execution_timeout,
                // Child validation always writes a duration. The initiation and
                // transfer must agree even when the worker omitted both fields
                // (service/history/api/command_attr_validator.go:551-553 and
                // service/history/transfer_queue_active_task_executor.go:1704-1706 @ v1.32.0).
                workflow_run_timeout: Some(workflow_run_timeout.unwrap_or_default()),
                workflow_task_timeout: workflow_task_timeout_to_time(
                    attrs.workflow_task_timeout.as_ref(),
                )
                .unwrap_or(time::Duration::seconds(10)),
                retry_policy: command_retry_policy(
                    "StartChildWorkflowExecutionCommand",
                    [
                        (
                            "WorkflowExecutionTimeout",
                            attrs.workflow_execution_timeout.as_ref(),
                        ),
                        ("WorkflowRunTimeout", attrs.workflow_run_timeout.as_ref()),
                        ("WorkflowTaskTimeout", attrs.workflow_task_timeout.as_ref()),
                    ],
                    attrs.retry_policy.as_ref(),
                    admission,
                ),
                cron_schedule: non_empty(attrs.cron_schedule),
                parent_close_policy: parent_close_policy_to_domain(attrs.parent_close_policy),
                reuse_policy: extract_reuse_policy(attrs.workflow_id_reuse_policy),
                // Stop admission before a later registry lookup can mask a bad
                // priority, but let the child's search values fail first
                // (service/history/api/command_attr_validator.go:529-535 @ v1.32.0).
                priority: attrs
                    .priority
                    .as_ref()
                    .map(priority_to_kernel)
                    .inspect(|priority| {
                        admission.priority_error = priority.validate().err().map(str::to_owned);
                    }),
            })
        }
        Some(Attributes::SignalExternalWorkflowExecutionCommandAttributes(attrs)) => {
            let (workflow_id, target_run_id) = if let Some(execution) = attrs.execution {
                let run_id = external_run_id(
                    &attrs.namespace,
                    &execution.workflow_id,
                    &execution.run_id,
                    Some(&attrs.signal_name),
                    admission,
                );
                (execution.workflow_id, run_id)
            } else {
                admission.external_error = Some(ExternalCommandError::MissingExecution);
                (String::new(), None)
            };
            Ok(WorkflowCommand::SignalExternalWorkflowExecution {
                child_workflow_only: attrs.child_workflow_only,
                target_namespace_id: NamespaceId(Uuid::nil()),
                target_namespace: non_empty(attrs.namespace),
                target_workflow_id: WorkflowId(workflow_id),
                target_run_id,
                signal_name: attrs.signal_name,
                input: attrs
                    .input
                    .as_ref()
                    .map(payloads_to_domain)
                    .unwrap_or_default(),
                header: attrs.header.as_ref().map(headers_to_domain),
                control: attrs.control,
            })
        }
        Some(Attributes::ProtocolMessageCommandAttributes(attrs)) => {
            // ProtocolMessage commands reference a message in the
            // completion's `messages` field by message_id. The body
            // is resolved by the caller which has access to the
            // messages list. Return a placeholder that the caller
            // will resolve.
            Ok(WorkflowCommand::ProtocolMessage {
                message_id: attrs.message_id,
                body: tokeira_kernel::UpdateProtocolBody::Accepted {
                    accepted_request: None,
                    update_id: String::new(),
                    sequencing_event_id: 0,
                },
            })
        }
        Some(Attributes::ScheduleNexusOperationCommandAttributes(attrs)) => {
            Ok(WorkflowCommand::ScheduleNexusOperation {
                operation_id: identities.next_uuid().to_string(),
                endpoint: attrs.endpoint,
                service: attrs.service,
                operation: attrs.operation,
                input: attrs
                    .input
                    .as_ref()
                    .map(|payload| Payloads(vec![payload_to_domain(payload)]))
                    .unwrap_or_default(),
                schedule_to_close_timeout: proto_duration_to_time(
                    attrs.schedule_to_close_timeout.as_ref(),
                ),
                schedule_to_start_timeout: proto_duration_to_time(
                    attrs.schedule_to_start_timeout.as_ref(),
                ),
                start_to_close_timeout: proto_duration_to_time(
                    attrs.start_to_close_timeout.as_ref(),
                ),
            })
        }
        Some(Attributes::RequestCancelNexusOperationCommandAttributes(attrs)) => {
            Ok(WorkflowCommand::CancelNexusOperation {
                scheduled_event_id: attrs.scheduled_event_id,
            })
        }
        None => Err(ProtoConversionError::MissingField("Command.attributes")),
    }
}

fn missing_upsert_field(field: &str) -> WorkflowCommand {
    WorkflowCommand::InvalidSearchAttributes {
        message: format!("{field} is not set on UpsertWorkflowSearchAttributesCommand."),
    }
}

fn missing_memo_upsert_field(field: &str) -> WorkflowCommand {
    WorkflowCommand::MissingAttributes {
        cause: WorkflowTaskFailedCause::BadModifyWorkflowPropertiesAttributes,
        message: format!("{field} is not set on ModifyWorkflowPropertiesCommand."),
    }
}

fn deletion_payload() -> proto_common::Payload {
    proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
        data: b"null".to_vec(),
        external_payloads: Vec::new(),
    }
}

fn memo_patch_from_domain(value: &MemoPatch) -> proto_common::Memo {
    proto_common::Memo {
        fields: value
            .0
            .iter()
            .filter_map(|(key, change)| match change {
                FieldChange::Unchanged => None,
                FieldChange::Set(payload) => Some((key.clone(), payload_from_domain(payload))),
                FieldChange::Clear => Some((key.clone(), deletion_payload())),
            })
            .collect(),
    }
}

// v1.62-sync: writes deprecated `namespace` and `control` fields on outbound
// `StartChildWorkflowExecutionCommandAttributes`,
// `SignalExternalWorkflowExecutionCommandAttributes`, and
// `RequestCancelExternalWorkflowExecutionCommandAttributes` for wire-compat
// with v0.4-era SDK readers. v1.62 introduces `namespace_id` and an
// `input_payload`-based control shape; the edge will emit both once the
// follow-up spec lands (see `runtime-worker-versioning` for namespace id
// unification; `control` retirement has no named follow-up and should track
// with the next command-attributes cleanup spec).
#[allow(deprecated)]
pub fn workflow_command_to_proto(
    cmd: &WorkflowCommand,
) -> Result<command::Command, ProtoConversionError> {
    use command::command::Attributes;
    if let WorkflowCommand::ContinueAsNewWithBackoff { command, backoff } = cmd {
        let mut wire = workflow_command_to_proto(command)?;
        if let Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
            &mut wire.attributes
        {
            attrs.backoff_start_interval = Some(to_proto_duration(*backoff));
        }
        return Ok(wire);
    }
    let attributes = match cmd {
        WorkflowCommand::ScheduleActivity {
            activity_id,
            activity_type,
            task_queue,
            input,
            header,
            request_eager_execution,
            use_workflow_build_id,
            retry_policy,
            schedule_to_close_timeout,
            schedule_to_start_timeout,
            start_to_close_timeout,
            heartbeat_timeout,
            priority,
            ..
        } => Some(Attributes::ScheduleActivityTaskCommandAttributes(
            command::ScheduleActivityTaskCommandAttributes {
                activity_id: activity_id.clone(),
                activity_type: Some(tokeira_proto::common::ActivityType {
                    name: activity_type.clone(),
                }),
                task_queue: Some(tokeira_proto::conversions::common::task_queue_from_domain(
                    task_queue,
                )),
                header: header.as_ref().map(headers_from_domain),
                input: Some(payloads_from_domain(input)),
                request_eager_execution: *request_eager_execution,
                use_workflow_build_id: *use_workflow_build_id,
                schedule_to_close_timeout: schedule_to_close_timeout.map(to_proto_duration),
                schedule_to_start_timeout: schedule_to_start_timeout.map(to_proto_duration),
                start_to_close_timeout: start_to_close_timeout.map(to_proto_duration),
                heartbeat_timeout: heartbeat_timeout.map(to_proto_duration),
                retry_policy: retry_policy.as_ref().map(retry_policy_from_domain),
                priority: priority.as_ref().map(priority_from_kernel),
                ..Default::default()
            },
        )),
        WorkflowCommand::StartTimerWithTimeout { timer_id, timeout } => Some(
            Attributes::StartTimerCommandAttributes(command::StartTimerCommandAttributes {
                timer_id: timer_id.clone(),
                start_to_fire_timeout: Some(to_proto_duration(*timeout)),
            }),
        ),
        WorkflowCommand::StartTimer { timer_id, fire_at } => {
            let now = OffsetDateTime::now_utc();
            let delay = *fire_at - now;
            let delay = if delay.is_negative() {
                time::Duration::ZERO
            } else {
                delay
            };
            Some(Attributes::StartTimerCommandAttributes(
                command::StartTimerCommandAttributes {
                    timer_id: timer_id.clone(),
                    start_to_fire_timeout: Some(to_proto_duration(delay)),
                },
            ))
        }
        WorkflowCommand::UpsertSearchAttributes(search_attributes) => {
            Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                command::UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: Some(search_attributes_without_nil_from_domain(
                        search_attributes,
                    )),
                },
            ))
        }
        WorkflowCommand::UpsertMemo(memo) => {
            Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(
                command::ModifyWorkflowPropertiesCommandAttributes {
                    upserted_memo: Some(memo_from_domain(memo)),
                },
            ))
        }
        WorkflowCommand::UpsertSearchAttributesPatch(patch) => {
            Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                command::UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: Some(search_attributes_patch_to_proto(patch)),
                },
            ))
        }
        WorkflowCommand::UpsertMemoPatch(patch) => {
            Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(
                command::ModifyWorkflowPropertiesCommandAttributes {
                    upserted_memo: Some(memo_patch_from_domain(patch)),
                },
            ))
        }
        WorkflowCommand::CompleteWorkflow { result } => {
            Some(Attributes::CompleteWorkflowExecutionCommandAttributes(
                command::CompleteWorkflowExecutionCommandAttributes {
                    result: Some(payloads_from_domain(result)),
                },
            ))
        }
        WorkflowCommand::FailWorkflow { failure } => {
            Some(Attributes::FailWorkflowExecutionCommandAttributes(
                command::FailWorkflowExecutionCommandAttributes {
                    failure: Some(payload_to_failure(failure)),
                },
            ))
        }
        WorkflowCommand::RequestCancelActivity { scheduled_event_id } => {
            Some(Attributes::RequestCancelActivityTaskCommandAttributes(
                command::RequestCancelActivityTaskCommandAttributes {
                    scheduled_event_id: *scheduled_event_id,
                },
            ))
        }
        WorkflowCommand::CancelTimer { timer_id } => Some(
            Attributes::CancelTimerCommandAttributes(command::CancelTimerCommandAttributes {
                timer_id: timer_id.clone(),
            }),
        ),
        WorkflowCommand::CancelWorkflow { details } => {
            Some(Attributes::CancelWorkflowExecutionCommandAttributes(
                command::CancelWorkflowExecutionCommandAttributes {
                    details: details.as_ref().map(payloads_from_domain),
                },
            ))
        }
        WorkflowCommand::RecordMarker {
            marker_name,
            details,
            failure,
            header,
        } => Some(Attributes::RecordMarkerCommandAttributes(
            command::RecordMarkerCommandAttributes {
                marker_name: marker_name.clone(),
                details: details
                    .iter()
                    .map(|(key, payloads)| (key.clone(), payloads_from_domain(payloads)))
                    .collect(),
                header: header
                    .as_ref()
                    .map(|header| headers_from_domain(&tokeira_types::Headers(header.clone()))),
                failure: failure.as_ref().map(payload_to_failure),
            },
        )),
        WorkflowCommand::ContinueAsNew {
            inherit_build_id,
            workflow_type,
            task_queue,
            input,
            memo,
            search_attributes,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            initial_versioning_behavior,
            ..
        } => Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
            command::ContinueAsNewWorkflowExecutionCommandAttributes {
                inherit_build_id: *inherit_build_id,
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                task_queue: Some(tokeira_proto::conversions::common::task_queue_from_domain(
                    task_queue,
                )),
                input: Some(payloads_from_domain(input)),
                backoff_start_interval: None,
                workflow_run_timeout: workflow_run_timeout.map(to_proto_duration),
                workflow_task_timeout: Some(to_proto_duration(*workflow_task_timeout)),
                retry_policy: retry_policy.as_ref().map(retry_policy_from_domain),
                memo: Some(memo_from_domain(memo)),
                search_attributes: Some(search_attributes_without_nil_from_domain(
                    search_attributes,
                )),
                initial_versioning_behavior: continue_as_new_behavior_to_proto(
                    *initial_versioning_behavior,
                ),
                ..Default::default()
            },
        )),
        WorkflowCommand::StartChildWorkflow {
            inherit_build_id,
            child_workflow_id,
            namespace_id,
            namespace,
            workflow_type,
            task_queue,
            input,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            cron_schedule,
            parent_close_policy,
            reuse_policy: _,
            priority,
            versioning_override,
        } => Some(Attributes::StartChildWorkflowExecutionCommandAttributes(
            command::StartChildWorkflowExecutionCommandAttributes {
                inherit_build_id: *inherit_build_id,
                namespace: namespace
                    .clone()
                    .unwrap_or_else(|| namespace_id.0.to_string()),
                workflow_id: child_workflow_id.0.clone(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                task_queue: Some(tokeira_proto::conversions::common::task_queue_from_domain(
                    task_queue,
                )),
                input: Some(payloads_from_domain(input)),
                header: header.as_ref().map(headers_from_domain),
                memo: Some(memo_from_domain(memo)),
                search_attributes: Some(search_attributes_without_nil_from_domain(
                    search_attributes,
                )),
                workflow_execution_timeout: workflow_execution_timeout.map(to_proto_duration),
                workflow_run_timeout: workflow_run_timeout.map(to_proto_duration),
                workflow_task_timeout: Some(to_proto_duration(*workflow_task_timeout)),
                retry_policy: retry_policy.as_ref().map(retry_policy_from_domain),
                cron_schedule: cron_schedule.clone().unwrap_or_default(),
                versioning_override: versioning_override
                    .as_ref()
                    .map(Result::as_ref)
                    .transpose()
                    .map_err(|message| invalid_argument(message))?
                    .map(versioning_override_from_edge),
                parent_close_policy: parent_close_policy_from_domain(*parent_close_policy),
                priority: priority.as_ref().map(priority_from_kernel),
                ..Default::default()
            },
        )),
        WorkflowCommand::SignalExternalWorkflowExecution {
            child_workflow_only,
            target_namespace_id,
            target_namespace,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
        } => Some(
            Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                command::SignalExternalWorkflowExecutionCommandAttributes {
                    child_workflow_only: *child_workflow_only,
                    namespace: target_namespace
                        .clone()
                        .unwrap_or_else(|| target_namespace_id.0.to_string()),
                    // Only an absent run means current. A nil UUID is still a pin
                    // (service/history/api/consistency_checker.go:187-194 @ v1.32.0).
                    execution: Some(proto_common::WorkflowExecution {
                        workflow_id: target_workflow_id.0.clone(),
                        run_id: target_run_id
                            .map(|run| run.0.to_string())
                            .unwrap_or_default(),
                    }),
                    signal_name: signal_name.clone(),
                    input: Some(payloads_from_domain(input)),
                    header: header.as_ref().map(headers_from_domain),
                    control: control.clone(),
                },
            ),
        ),
        WorkflowCommand::RequestCancelExternalWorkflowExecution {
            reason,
            child_workflow_only,
            target_namespace_id,
            target_namespace,
            target_workflow_id,
            target_run_id,
            control,
        } => Some(
            Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                    reason: reason.clone(),
                    child_workflow_only: *child_workflow_only,
                    namespace: target_namespace
                        .clone()
                        .unwrap_or_else(|| target_namespace_id.0.to_string()),
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: target_run_id
                        .map(|run_id| run_id.0.to_string())
                        .unwrap_or_default(),
                    control: control.clone(),
                },
            ),
        ),
        WorkflowCommand::ScheduleNexusOperation {
            endpoint,
            service,
            operation,
            input,
            schedule_to_close_timeout,
            schedule_to_start_timeout,
            start_to_close_timeout,
            ..
        } => Some(Attributes::ScheduleNexusOperationCommandAttributes(
            command::ScheduleNexusOperationCommandAttributes {
                endpoint: endpoint.clone(),
                service: service.clone(),
                operation: operation.clone(),
                input: input.0.first().map(payload_from_domain),
                schedule_to_close_timeout: schedule_to_close_timeout.map(to_proto_duration),
                schedule_to_start_timeout: schedule_to_start_timeout.map(to_proto_duration),
                start_to_close_timeout: start_to_close_timeout.map(to_proto_duration),
                ..Default::default()
            },
        )),
        WorkflowCommand::CancelNexusOperation { scheduled_event_id } => {
            Some(Attributes::RequestCancelNexusOperationCommandAttributes(
                command::RequestCancelNexusOperationCommandAttributes {
                    scheduled_event_id: *scheduled_event_id,
                },
            ))
        }
        WorkflowCommand::ProtocolMessage {
            message_id,
            body: _,
        } => Some(Attributes::ProtocolMessageCommandAttributes(
            command::ProtocolMessageCommandAttributes {
                message_id: message_id.clone(),
            },
        )),
        WorkflowCommand::UpdateCompleted { .. }
        | WorkflowCommand::UpdateRejected { .. }
        | WorkflowCommand::RequestNewWorkflowTask
        | WorkflowCommand::InvalidNexusOperation { .. }
        | WorkflowCommand::UnresolvedTargetNamespace { .. }
        | WorkflowCommand::InvalidSearchAttributes { .. }
        | WorkflowCommand::InvalidDuration { .. }
        | WorkflowCommand::MissingAttributes { .. }
        | WorkflowCommand::RefusedOnReceipt { .. }
        | WorkflowCommand::ContinueAsNewWithBackoff { .. } => {
            return Err(ProtoConversionError::MissingField(
                "WorkflowCommand has no proto Command equivalent",
            ));
        }
    };

    // History dispatches on the declared type, not the attributes, so a
    // command without it is `COMMAND_TYPE_UNSPECIFIED` and refused
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:289-345 @ v1.32.0).
    Ok(command::Command {
        command_type: attributes
            .as_ref()
            .map_or(enums::CommandType::Unspecified, attributes_command_type)
            as i32,
        attributes,
        ..Default::default()
    })
}

/// The command type each attributes variant belongs to.
pub(crate) fn attributes_command_type(
    attributes: &command::command::Attributes,
) -> enums::CommandType {
    use command::command::Attributes;
    match attributes {
        Attributes::ScheduleActivityTaskCommandAttributes(_) => {
            enums::CommandType::ScheduleActivityTask
        }
        Attributes::StartTimerCommandAttributes(_) => enums::CommandType::StartTimer,
        Attributes::CompleteWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::CompleteWorkflowExecution
        }
        Attributes::FailWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::FailWorkflowExecution
        }
        Attributes::RequestCancelActivityTaskCommandAttributes(_) => {
            enums::CommandType::RequestCancelActivityTask
        }
        Attributes::CancelTimerCommandAttributes(_) => enums::CommandType::CancelTimer,
        Attributes::CancelWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::CancelWorkflowExecution
        }
        Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::RequestCancelExternalWorkflowExecution
        }
        Attributes::RecordMarkerCommandAttributes(_) => enums::CommandType::RecordMarker,
        Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::ContinueAsNewWorkflowExecution
        }
        Attributes::StartChildWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::StartChildWorkflowExecution
        }
        Attributes::SignalExternalWorkflowExecutionCommandAttributes(_) => {
            enums::CommandType::SignalExternalWorkflowExecution
        }
        Attributes::UpsertWorkflowSearchAttributesCommandAttributes(_) => {
            enums::CommandType::UpsertWorkflowSearchAttributes
        }
        Attributes::ProtocolMessageCommandAttributes(_) => enums::CommandType::ProtocolMessage,
        Attributes::ModifyWorkflowPropertiesCommandAttributes(_) => {
            enums::CommandType::ModifyWorkflowProperties
        }
        Attributes::ScheduleNexusOperationCommandAttributes(_) => {
            enums::CommandType::ScheduleNexusOperation
        }
        Attributes::RequestCancelNexusOperationCommandAttributes(_) => {
            enums::CommandType::RequestCancelNexusOperation
        }
    }
}

fn workflow_execution_info_from_description(
    value: &WorkflowExecutionDescription,
) -> workflow::WorkflowExecutionInfo {
    let execution_time = value.execution_time;
    let execution_duration = value
        .close_time
        .map(|close_time| to_proto_duration(close_time - execution_time));
    let fallback_root_workflow_id = WorkflowId(value.workflow_id.clone());
    let root_workflow_id = value
        .root_workflow_id
        .as_ref()
        .unwrap_or(&fallback_root_workflow_id);
    let root_run_id = value.root_run_id.unwrap_or(value.run_id);
    workflow::WorkflowExecutionInfo {
        execution: Some(workflow_execution_from_ids(
            &WorkflowId(value.workflow_id.clone()),
            value.run_id,
        )),
        r#type: Some(tokeira_proto::common::WorkflowType {
            name: value.workflow_type.clone(),
        }),
        task_queue: value.task_queue.clone(),
        status: execution_status_to_proto(value.status),
        start_time: value.start_time.map(to_proto_timestamp),
        execution_time: Some(to_proto_timestamp(execution_time)),
        close_time: value.close_time.map(to_proto_timestamp),
        execution_duration,
        history_length: value.history_length,
        // Temporal reads this from execution statistics
        // (`service/history/api/describeworkflow/api.go:130 @ v1.32.0`); the
        // resolver supplies Tokeira's history-authoritative equivalent.
        history_size_bytes: value.history_size_bytes,
        state_transition_count: value.state_transition_count,
        parent_namespace_id: value.parent_namespace_id.clone().unwrap_or_default(),
        parent_execution: value.parent_workflow_id.as_ref().map(|workflow_id| {
            workflow_execution_from_ids(workflow_id, value.parent_run_id.unwrap_or_default())
        }),
        root_execution: Some(workflow_execution_from_ids(root_workflow_id, root_run_id)),
        first_run_id: value
            .first_run_id
            .map(|run_id| run_id.0.to_string())
            .unwrap_or_default(),
        // Describe always carries both messages, possibly empty; only history
        // events omit them (`service/history/api/describeworkflow/api.go:254-259
        // @ v1.32.0`). Clients read the search-attribute map without a presence
        // check (`internal/internal_workflow_client.go:2679 @ go.temporal.io/sdk
        // v1.44.0`; `tests/advanced_visibility_test.go:2715 @ v1.32.0`), so an
        // absent message is a client panic, not an empty answer.
        memo: Some(tokeira_proto::conversions::common::memo_without_nil_from_domain(&value.memo)),
        search_attributes: Some(search_attributes_without_nil_from_domain(
            &value.search_attributes,
        )),
        auto_reset_points: reset_points_to_proto(&value.auto_reset_points),
        // A worker stamp or deployment version alone implies neither ID
        // (service/history/api/describeworkflow/api.go:136-141 @ v1.32.0).
        assigned_build_id: value
            .assigned_build_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_default(),
        inherited_build_id: value
            .inherited_build_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_default(),
        most_recent_worker_version_stamp: value.most_recent_worker_version_stamp.as_ref().map(
            |stamp| proto_common::WorkerVersionStamp {
                build_id: stamp.build_id.clone(),
                use_versioning: stamp.use_versioning,
            },
        ),
        versioning_info: value
            .versioning_info
            .as_ref()
            .map(workflow_versioning_info_from_edge),
        worker_deployment_name: value.worker_deployment_name.clone().unwrap_or_default(),
        priority: value
            .priority
            .as_ref()
            .map(|priority| proto_common::Priority {
                priority_key: priority.priority_key,
                fairness_key: priority.fairness_key.clone(),
                fairness_weight: priority.fairness_weight,
            }),
        // External-payload statistics accumulated over the run's history
        // (describeworkflow/api.go:170 @ v1.32.0).
        external_payload_count: value.external_payload_count,
        external_payload_size_bytes: value.external_payload_size_bytes,
        ..Default::default()
    }
}

fn reset_points_to_proto(
    points: &[tokeira_kernel::state::AutoResetPoint],
) -> Option<workflow::ResetPoints> {
    (!points.is_empty()).then(|| workflow::ResetPoints {
        points: points
            .iter()
            .map(|point| workflow::ResetPointInfo {
                build_id: point.build_id.clone(),
                binary_checksum: point.binary_checksum.clone(),
                run_id: point.run_id.0.to_string(),
                first_workflow_task_completed_id: point.first_workflow_task_completed_id,
                create_time: Some(to_proto_timestamp(point.create_time)),
                expire_time: point.expire_time.map(to_proto_timestamp),
                resettable: point.resettable,
            })
            .collect(),
    })
}

fn workflow_extended_info_to_proto(
    value: &WorkflowExecutionDescription,
    last_reset_time: Option<OffsetDateTime>,
) -> workflow::WorkflowExecutionExtendedInfo {
    workflow::WorkflowExecutionExtendedInfo {
        last_reset_time: last_reset_time.map(to_proto_timestamp),
        execution_expiration_time: value.execution_expiration_time.map(to_proto_timestamp),
        run_expiration_time: value.run_expiration_time.map(to_proto_timestamp),
        cancel_requested: value.cancel_requested,
        original_start_time: Some(to_proto_timestamp(value.original_start_time)),
        // request_id_infos maps each request id that authored an event (the start
        // request → STARTED, each UseExisting attach → OPTIONS_UPDATED) to that
        // event (`WorkflowExecutionExtendedInfo.request_id_infos @ v1.32.0`).
        request_id_infos: value
            .request_id_infos
            .iter()
            .map(|(id, info)| {
                (
                    id.clone(),
                    workflow::RequestIdInfo {
                        event_type: info.event_type,
                        event_id: info.event_id,
                        buffered: info.buffered,
                    },
                )
            })
            .collect(),
        reset_run_id: value
            .reset_run_id
            .map(|run_id| run_id.0.to_string())
            .unwrap_or_default(),
        pause_info: value
            .pause_info
            .as_ref()
            .map(|info| workflow::WorkflowExecutionPauseInfo {
                identity: info.identity.clone(),
                paused_time: Some(to_proto_timestamp(info.paused_time)),
                reason: info.reason.clone(),
            }),
        ..Default::default()
    }
}

fn workflow_execution_info_from_summary(
    value: WorkflowExecutionSummary,
) -> workflow::WorkflowExecutionInfo {
    let parent_execution = value
        .parent_workflow_id
        .as_ref()
        .zip(value.parent_run_id)
        .map(|(workflow_id, run_id)| workflow_execution_from_ids(workflow_id, run_id));
    workflow::WorkflowExecutionInfo {
        execution: Some(workflow_execution_from_ids(
            &WorkflowId(value.workflow_id),
            value.run_id,
        )),
        r#type: Some(tokeira_proto::common::WorkflowType {
            name: value.workflow_type,
        }),
        task_queue: value.task_queue,
        status: execution_status_to_proto(value.status),
        start_time: value.start_time.map(to_proto_timestamp),
        execution_time: value.execution_time.map(to_proto_timestamp),
        close_time: value.close_time.map(to_proto_timestamp),
        history_length: value.history_length,
        state_transition_count: value.state_transition_count,
        memo: Some(memo_from_domain(&value.memo)),
        search_attributes: Some(search_attributes_from_domain(&value.search_attributes)),
        parent_execution,
        root_execution: Some(workflow_execution_from_ids(
            &value.root_workflow_id,
            value.root_run_id,
        )),
        ..Default::default()
    }
}

/// The versioning info as `DescribeWorkflowExecution` reports it. The run
/// stores only the structured `deployment_version`; the frontend backfills
/// the deprecated `version` from it in its `<deployment>.<build>` form when
/// the run has one, and leaves it empty when the run has none
/// (`common/worker_versioning/worker_versioning.go:1115-1123, 1210-1215`,
/// `service/frontend/workflow_handler.go:3335 @ v1.32.0`).
#[allow(deprecated)]
fn workflow_versioning_info_from_edge(
    value: &tokeira_kernel::state::WorkflowVersioningInfo,
) -> workflow::WorkflowExecutionVersioningInfo {
    workflow::WorkflowExecutionVersioningInfo {
        behavior: versioning_behavior_to_proto(value.behavior),
        version: value
            .deployment_version
            .as_ref()
            .map(|version| format!("{}.{}", version.deployment_name, version.build_id))
            .unwrap_or_default(),
        deployment_version: value
            .deployment_version
            .as_ref()
            .map(worker_deployment_version_ref_to_proto),
        versioning_override: value
            .versioning_override
            .as_ref()
            .map(described_versioning_override),
        version_transition: value
            .version_transition
            .as_ref()
            .map(deployment_version_transition_from_edge),
        revision_number: value.revision_number,
        continue_as_new_initial_versioning_behavior: continue_as_new_behavior_to_proto(
            value.continue_as_new_initial_versioning_behavior,
        ),
        ..Default::default()
    }
}

/// The override as `DescribeWorkflowExecution` reports it. The frontend
/// backfills the deprecated `behavior`, and for a pinned override the
/// deprecated `pinned_version` in its `<deployment>.<build>` form, beside the
/// override the run stores (`common/worker_versioning/worker_versioning.go:1131-1144,
/// 1210-1215`, `service/frontend/workflow_handler.go:3335 @ v1.32.0`). Only the
/// describe path backfills; other responses carry the stored override alone.
#[allow(deprecated)]
fn described_versioning_override(value: &KernelVersioningOverride) -> workflow::VersioningOverride {
    let mut described = versioning_override_from_edge(value);
    match value {
        KernelVersioningOverride::OneTime { .. } => {}
        KernelVersioningOverride::Pinned { version }
        | KernelVersioningOverride::PinnedUnrecognised { version, .. } => {
            described.behavior = enums::VersioningBehavior::Pinned as i32;
            described.pinned_version = format!("{}.{}", version.deployment_name, version.build_id);
        }
        KernelVersioningOverride::AutoUpgrade => {
            described.behavior = enums::VersioningBehavior::AutoUpgrade as i32;
        }
    }
    described
}

fn deployment_version_transition_from_edge(
    value: &VersionTarget,
) -> workflow::DeploymentVersionTransition {
    // Describe backfills the old string even for a present transition
    // without a structured version (service/frontend/workflow_handler.go:3335,
    // common/worker_versioning/worker_versioning.go:42,1124-1129,1210-1215 @ v1.32.0).
    #[allow(deprecated)]
    workflow::DeploymentVersionTransition {
        version: value.deployment().map_or_else(
            || "__unversioned__".into(),
            |version| format!("{}.{}", version.deployment_name, version.build_id),
        ),
        deployment_version: value
            .deployment()
            .map(worker_deployment_version_ref_to_proto),
    }
}

fn versioning_override_from_edge(value: &KernelVersioningOverride) -> workflow::VersioningOverride {
    crate::translate::history_serializer::versioning_override_from_kernel(value)
}

fn worker_deployment_version_ref_to_proto(
    value: &WorkerDeploymentVersionRef,
) -> deployment_proto::WorkerDeploymentVersion {
    deployment_proto::WorkerDeploymentVersion {
        deployment_name: value.deployment_name.clone(),
        build_id: value.build_id.clone(),
    }
}

fn versioning_behavior_to_proto(value: VersioningBehavior) -> i32 {
    match value {
        VersioningBehavior::Unspecified => enums::VersioningBehavior::Unspecified as i32,
        VersioningBehavior::Pinned => enums::VersioningBehavior::Pinned as i32,
        VersioningBehavior::AutoUpgrade => enums::VersioningBehavior::AutoUpgrade as i32,
    }
}

fn continue_as_new_behavior_to_proto(value: ContinueAsNewVersioningBehavior) -> i32 {
    match value {
        ContinueAsNewVersioningBehavior::Unspecified => {
            enums::ContinueAsNewVersioningBehavior::Unspecified as i32
        }
        ContinueAsNewVersioningBehavior::AutoUpgrade => {
            enums::ContinueAsNewVersioningBehavior::AutoUpgrade as i32
        }
        ContinueAsNewVersioningBehavior::UseRampingVersion => {
            enums::ContinueAsNewVersioningBehavior::UseRampingVersion as i32
        }
        ContinueAsNewVersioningBehavior::Unknown(value) => value,
    }
}

fn continue_as_new_behavior_from_proto(value: i32) -> ContinueAsNewVersioningBehavior {
    match value {
        value if value == enums::ContinueAsNewVersioningBehavior::Unspecified as i32 => {
            ContinueAsNewVersioningBehavior::Unspecified
        }
        value if value == enums::ContinueAsNewVersioningBehavior::AutoUpgrade as i32 => {
            ContinueAsNewVersioningBehavior::AutoUpgrade
        }
        value if value == enums::ContinueAsNewVersioningBehavior::UseRampingVersion as i32 => {
            ContinueAsNewVersioningBehavior::UseRampingVersion
        }
        value => ContinueAsNewVersioningBehavior::Unknown(value),
    }
}

pub(crate) fn execution_status_to_proto(value: ExecutionStatus) -> i32 {
    use enums::WorkflowExecutionStatus as Proto;

    match value {
        ExecutionStatus::Running => Proto::Running as i32,
        ExecutionStatus::Paused => Proto::Paused as i32,
        ExecutionStatus::Completed => Proto::Completed as i32,
        ExecutionStatus::Failed => Proto::Failed as i32,
        ExecutionStatus::Cancelled => Proto::Canceled as i32,
        ExecutionStatus::Terminated => Proto::Terminated as i32,
        ExecutionStatus::ContinuedAsNew => Proto::ContinuedAsNew as i32,
        ExecutionStatus::TimedOut => Proto::TimedOut as i32,
    }
}

fn _first_payload(payloads: Payloads) -> Option<tokeira_types::Payload> {
    payloads.0.into_iter().next()
}

fn non_empty(value: String) -> Option<String> {
    if value.is_empty() { None } else { Some(value) }
}

// ── Activity endpoint translations ──

// History caps the frontend context at 30 seconds. Matching inherits
// it with a longer one-minute cap (client/client_bean.go:60,242,
// client/history/client.go:34,287-289, client/history/client_gen.go:747-756,
// client/matching/client.go:31,326-329,457-459 @ v1.32.0).
const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_UPDATE_TIMEOUT: Duration = Duration::from_secs(30);

pub fn serialize_activity_token(token: &ActivityTaskToken) -> Vec<u8> {
    serde_json::to_vec(token).unwrap_or_default()
}

pub fn deserialize_activity_token(bytes: &[u8]) -> Result<ActivityTaskToken, ProtoConversionError> {
    deserialize_activity_token_with_namespace(bytes).map(|(token, _)| token)
}

fn deserialize_activity_token_with_namespace(
    bytes: &[u8],
) -> Result<(ActivityTaskToken, Option<NamespaceId>), ProtoConversionError> {
    if bytes.is_empty() {
        return Err(ProtoConversionError::InvalidTaskToken(
            "task_token is empty".to_string(),
        ));
    }
    crate::task_token::decode(bytes)
        .map_err(|e| ProtoConversionError::InvalidTaskToken(e.to_string()))
}

// v1.62-sync: reads deprecated worker capabilities for SDKs predating
// `deployment_options`, matching the workflow-poll compatibility path above.
#[allow(deprecated)]
pub fn poll_activity_request_to_edge(
    req: workflowservice::PollActivityTaskQueueRequest,
) -> Result<crate::translate::PollActivityTaskQueueRequest, ProtoConversionError> {
    let task_queue_present = req.task_queue.is_some();
    let task_queue = req.task_queue.clone().unwrap_or_default();
    validate_queue_partition(&task_queue, enums::TaskQueueType::Activity as i32, false)
        .map_err(ProtoConversionError::InvalidArgument)?;

    let scoped_versioned = req.deployment_options.as_ref().is_some_and(|options| {
        enums::WorkerVersioningMode::try_from(options.worker_versioning_mode).ok()
            == Some(enums::WorkerVersioningMode::Versioned)
    });
    let (deployment, build_id) = req
        .deployment_options
        .as_ref()
        .and_then(|options| {
            let mode =
                enums::WorkerVersioningMode::try_from(options.worker_versioning_mode).ok()?;
            if mode != enums::WorkerVersioningMode::Versioned {
                return None;
            }
            Some((
                non_empty(options.deployment_name.clone()).map(DeploymentId),
                non_empty(options.build_id.clone()).map(BuildId),
            ))
        })
        .or_else(|| {
            req.worker_version_capabilities
                .as_ref()
                .filter(|caps| caps.use_versioning)
                .map(|caps| {
                    (
                        non_empty(caps.deployment_series_name.clone()).map(DeploymentId),
                        non_empty(caps.build_id.clone()).map(BuildId),
                    )
                })
        })
        .unwrap_or((None, None));

    let is_sticky =
        enums::TaskQueueKind::try_from(task_queue.kind).ok() == Some(enums::TaskQueueKind::Sticky);
    Ok(crate::translate::PollActivityTaskQueueRequest {
        namespace: req.namespace,
        task_queue: task_queue.name.clone(),
        task_queue_present,
        normal_task_queue: is_sticky
            .then(|| task_queue.normal_name.clone())
            .filter(|name| !name.is_empty()),
        is_sticky,
        worker_identity: req.identity,
        worker_instance_key: req.worker_instance_key,
        worker_control_task_queue: req.worker_control_task_queue,
        scoped_versioned,
        versioning: crate::translate::PollVersioning {
            deployment_options: req.deployment_options,
            worker_version_capabilities: req.worker_version_capabilities,
        },
        deployment,
        build_id,
        worker_rate_limit: req
            .task_queue_metadata
            .and_then(|metadata| metadata.max_tasks_per_second),
        timeout: crate::long_poll::TASK_POLL_TIMEOUT,
        caller_deadline: None,
    })
}

// Both poller group fields stay at their wire defaults, including the deprecated list
// (service/frontend/workflow_handler.go:1408-1429 @ v1.32.0).
#[allow(deprecated)]
pub fn poll_activity_response_to_proto(
    resp: crate::translate::PollActivityTaskQueueResponse,
) -> workflowservice::PollActivityTaskQueueResponse {
    // Real RunId, not the internal RunKey (see poll_response_to_proto).
    let workflow_execution = Some(workflow_execution_from_ids(
        &WorkflowId(resp.workflow_id),
        resp.run_id,
    ));

    workflowservice::PollActivityTaskQueueResponse {
        poller_group_infos: Vec::new(),
        poller_groups_info: None,
        task_token: resp.task_token,
        priority: resp.priority.as_ref().map(priority_from_kernel),
        workflow_namespace: resp.workflow_namespace,
        workflow_type: (!resp.replayed).then_some(tokeira_proto::common::WorkflowType {
            name: resp.workflow_type,
        }),
        activity_id: resp.activity_id,
        activity_type: Some(tokeira_proto::common::ActivityType {
            name: resp.activity_type,
        }),
        header: resp.header.as_ref().map(headers_from_domain),
        input: Some(payloads_from_domain(&resp.input)),
        heartbeat_details: resp.heartbeat_details.as_ref().map(payloads_from_domain),
        scheduled_time: resp.scheduled_time.map(to_proto_timestamp),
        current_attempt_scheduled_time: resp.current_attempt_scheduled_time.map(to_proto_timestamp),
        started_time: resp.started_time.map(to_proto_timestamp),
        attempt: resp.attempt as i32,
        workflow_execution,
        retry_policy: resp.retry_policy.as_ref().map(retry_policy_from_domain),
        schedule_to_close_timeout: resp
            .schedule_to_close_timeout
            .and_then(|d| time::Duration::try_from(d).ok())
            .map(to_proto_duration),
        start_to_close_timeout: resp
            .start_to_close_timeout
            .and_then(|d| time::Duration::try_from(d).ok())
            .map(to_proto_duration),
        heartbeat_timeout: resp
            .heartbeat_timeout
            .and_then(|d| time::Duration::try_from(d).ok())
            .map(to_proto_duration),
        poller_scaling_decision: resp.poller_scaling_decision.map(|delta| {
            taskqueue_proto::PollerScalingDecision {
                poll_request_delta_suggestion: delta,
            }
        }),
        ..Default::default()
    }
}

pub fn respond_activity_completed_to_edge(
    req: workflowservice::RespondActivityTaskCompletedRequest,
) -> Result<crate::translate::RespondActivityTaskCompletedRequest, ProtoConversionError> {
    Ok(crate::translate::RespondActivityTaskCompletedRequest {
        namespace: req.namespace,
        task_token: req.task_token,
        result: req
            .result
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        identity: req.identity,
    })
}

pub fn respond_activity_completed_to_proto() -> workflowservice::RespondActivityTaskCompletedResponse
{
    workflowservice::RespondActivityTaskCompletedResponse {}
}

pub fn respond_activity_completed_by_id_to_edge(
    req: workflowservice::RespondActivityTaskCompletedByIdRequest,
) -> Result<crate::translate::RespondActivityTaskCompletedByIdRequest, ProtoConversionError> {
    Ok(crate::translate::RespondActivityTaskCompletedByIdRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        run_id: non_empty(req.run_id),
        activity_id: req.activity_id,
        result: req
            .result
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        identity: req.identity,
    })
}

pub fn respond_activity_completed_by_id_to_proto()
-> workflowservice::RespondActivityTaskCompletedByIdResponse {
    workflowservice::RespondActivityTaskCompletedByIdResponse {}
}

/// `errFailureMustHaveApplicationFailureInfo` (service/frontend/errors.go:42
/// @ v1.32.0).
pub(crate) const FAILURE_MUST_HAVE_APPLICATION_FAILURE_INFO: &str =
    "Failure must have ApplicationFailureInfo.";

/// Whether RespondActivityTaskFailed refuses `failure`: one that is present
/// must be an application failure, and an absent one passes
/// (service/frontend/workflow_handler.go:1851-1853 @ v1.32.0). The call by ID
/// has no such check.
pub(crate) fn is_non_application_failure(failure: Option<&failure_proto::Failure>) -> bool {
    failure.is_some_and(|failure| {
        !matches!(
            failure.failure_info,
            Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
                _
            ))
        )
    })
}

pub fn respond_activity_failed_to_edge(
    req: workflowservice::RespondActivityTaskFailedRequest,
) -> Result<crate::translate::RespondActivityTaskFailedRequest, ProtoConversionError> {
    let (failure, failure_classification) = match req.failure {
        Some(f) => {
            let classification = activity_retry_classification(&f);
            (failure_to_payload(&f), classification)
        }
        // No failure is recorded as none, not as an empty failure
        // (service/history/api/respondactivitytaskfailed/api.go:99-116 @ v1.32.0).
        None => (absent_failure_payload(), ActivityFailure::Other),
    };
    Ok(crate::translate::RespondActivityTaskFailedRequest {
        namespace: req.namespace,
        task_token: req.task_token,
        failure,
        failure_classification,
        last_heartbeat_details: req.last_heartbeat_details.as_ref().map(payloads_to_domain),
        identity: req.identity,
        non_application_failure: false,
    })
}

pub fn respond_activity_failed_to_proto() -> workflowservice::RespondActivityTaskFailedResponse {
    workflowservice::RespondActivityTaskFailedResponse {
        ..Default::default()
    }
}

pub fn respond_activity_failed_by_id_to_edge(
    req: workflowservice::RespondActivityTaskFailedByIdRequest,
) -> Result<crate::translate::RespondActivityTaskFailedByIdRequest, ProtoConversionError> {
    let (failure, failure_classification) = match req.failure {
        Some(f) => {
            let classification = activity_retry_classification(&f);
            (failure_to_payload(&f), classification)
        }
        // No failure is recorded as none, as on the call by task token.
        None => (absent_failure_payload(), ActivityFailure::Other),
    };
    Ok(crate::translate::RespondActivityTaskFailedByIdRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        run_id: non_empty(req.run_id),
        activity_id: req.activity_id,
        failure,
        failure_classification,
        // v1.32.0's frontend forwards the worker's progress on the call by ID
        // as on the call by task token
        // (`service/frontend/workflow_handler.go:2028-2033 @ v1.32.0`).
        last_heartbeat_details: req.last_heartbeat_details.as_ref().map(payloads_to_domain),
        identity: req.identity,
    })
}

pub fn respond_activity_failed_by_id_to_proto()
-> workflowservice::RespondActivityTaskFailedByIdResponse {
    workflowservice::RespondActivityTaskFailedByIdResponse {
        ..Default::default()
    }
}

pub fn respond_activity_canceled_to_edge(
    req: workflowservice::RespondActivityTaskCanceledRequest,
) -> Result<crate::translate::RespondActivityTaskCanceledRequest, ProtoConversionError> {
    Ok(crate::translate::RespondActivityTaskCanceledRequest {
        namespace: req.namespace,
        task_token: req.task_token,
        details: req.details.as_ref().map(payloads_to_domain),
        identity: req.identity,
    })
}

pub fn respond_activity_canceled_to_proto() -> workflowservice::RespondActivityTaskCanceledResponse
{
    workflowservice::RespondActivityTaskCanceledResponse {}
}

pub fn respond_activity_canceled_by_id_to_edge(
    req: workflowservice::RespondActivityTaskCanceledByIdRequest,
) -> Result<crate::translate::RespondActivityTaskCanceledByIdRequest, ProtoConversionError> {
    Ok(crate::translate::RespondActivityTaskCanceledByIdRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        run_id: non_empty(req.run_id),
        activity_id: req.activity_id,
        details: req.details.as_ref().map(payloads_to_domain),
        identity: req.identity,
    })
}

pub fn respond_activity_canceled_by_id_to_proto()
-> workflowservice::RespondActivityTaskCanceledByIdResponse {
    workflowservice::RespondActivityTaskCanceledByIdResponse {}
}

pub fn record_heartbeat_to_edge(
    req: workflowservice::RecordActivityTaskHeartbeatRequest,
) -> Result<crate::translate::RecordActivityTaskHeartbeatRequest, ProtoConversionError> {
    Ok(crate::translate::RecordActivityTaskHeartbeatRequest {
        namespace: req.namespace,
        task_token: req.task_token,
        details: req.details.as_ref().map(payloads_to_domain),
        identity: req.identity,
    })
}

pub fn record_heartbeat_to_proto(
    resp: crate::translate::RecordActivityTaskHeartbeatResponse,
) -> workflowservice::RecordActivityTaskHeartbeatResponse {
    workflowservice::RecordActivityTaskHeartbeatResponse {
        cancel_requested: resp.cancel_requested,
        activity_paused: resp.activity_paused,
        activity_reset: resp.activity_reset,
    }
}

pub fn record_activity_heartbeat_by_id_to_edge(
    req: workflowservice::RecordActivityTaskHeartbeatByIdRequest,
) -> Result<crate::translate::RecordActivityTaskHeartbeatByIdRequest, ProtoConversionError> {
    Ok(crate::translate::RecordActivityTaskHeartbeatByIdRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        run_id: non_empty(req.run_id),
        activity_id: req.activity_id,
        details: req.details.as_ref().map(payloads_to_domain),
        identity: req.identity,
    })
}

pub fn record_activity_heartbeat_by_id_to_proto(
    resp: crate::translate::RecordActivityTaskHeartbeatByIdResponse,
) -> workflowservice::RecordActivityTaskHeartbeatByIdResponse {
    workflowservice::RecordActivityTaskHeartbeatByIdResponse {
        cancel_requested: resp.cancel_requested,
        activity_paused: resp.activity_paused,
        activity_reset: resp.activity_reset,
    }
}

pub(crate) fn activity_options_to_edge(
    value: &activity_proto::ActivityOptions,
) -> Result<crate::translate::ActivityOptions, ProtoConversionError> {
    validate_activity_durations(
        value.schedule_to_close_timeout.as_ref(),
        value.schedule_to_start_timeout.as_ref(),
        value.start_to_close_timeout.as_ref(),
        value.heartbeat_timeout.as_ref(),
    )?;
    Ok(crate::translate::ActivityOptions {
        task_queue: value.task_queue.as_ref().map(|queue| queue.name.clone()),
        schedule_to_close_timeout: proto_duration_to_time(value.schedule_to_close_timeout.as_ref()),
        schedule_to_start_timeout: proto_duration_to_time(value.schedule_to_start_timeout.as_ref()),
        start_to_close_timeout: proto_duration_to_time(value.start_to_close_timeout.as_ref()),
        heartbeat_timeout: proto_duration_to_time(value.heartbeat_timeout.as_ref()),
        retry_policy: value.retry_policy.as_ref().map(retry_policy_to_domain),
        priority: priority_to_edge(value.priority.as_ref())?,
    })
}

// Unselected priority fields cannot invalidate a partial update
// (chasm/lib/activity/validator.go:590-610 @ v1.32.0).
fn mask_activity_priority(
    value: &mut activity_proto::ActivityOptions,
    mask: &[String],
    restore: bool,
) {
    if restore {
        value.priority = None;
    } else if !crate::workflow_service::option_field_exact_selected(mask, "priority")
        && let Some(priority) = value.priority.as_mut()
    {
        if !crate::workflow_service::option_field_selected(mask, "priority.priority_key") {
            priority.priority_key = 0;
        }
        if !crate::workflow_service::option_field_selected(mask, "priority.fairness_key") {
            priority.fairness_key.clear();
        }
        if !crate::workflow_service::option_field_selected(mask, "priority.fairness_weight") {
            priority.fairness_weight = 0.0;
        }
    }
}

// The legacy API accepts paths beyond the execution allowlist. Even a
// child that writes no field selects the merged check. Keep mixed signs
// across duration normalization until the target's maximum attempts are
// known (common/util/proto.go:50-65, common/activityoptions/merge.go:77-122,
// common/primitives/timestamp/duration.go:67-80 @ v1.32.0).
pub(crate) fn retry_interval_checks(
    options: Option<&activity_proto::ActivityOptions>,
    mask: &[String],
) -> Option<tokeira_kernel::ActivityRetryIntervalChecks> {
    if !mask
        .iter()
        .any(|p| p.starts_with("retryPolicy.") || p.starts_with("retry_policy."))
    {
        return None;
    }
    let policy = options.and_then(|o| o.retry_policy.as_ref());
    let selected = |field| crate::workflow_service::option_field_exact_selected(mask, field);
    let mixed = |value: Option<prost_types::Duration>| {
        value.is_some_and(|d| (d.seconds > 0 && d.nanos < 0) || (d.seconds < 0 && d.nanos > 0))
    };
    let whole = selected("retry_policy");
    Some(tokeira_kernel::ActivityRetryIntervalChecks {
        initial_mixed_signs: (whole || selected("retry_policy.initial_interval"))
            && mixed(policy.and_then(|p| p.initial_interval)),
        maximum_mixed_signs: (whole || selected("retry_policy.maximum_interval"))
            && mixed(policy.and_then(|p| p.maximum_interval)),
    })
}

/// Validate only durations selected by the patch; unselected fields and the
/// restore-only body are ignored before validation
/// (service/history/api/updateactivityoptions/api.go:39-45,203-220 @ v1.32.0).
pub(crate) fn activity_options_patch_to_edge(
    value: &activity_proto::ActivityOptions,
    update_mask: &[String],
    restore_original: bool,
) -> Result<crate::translate::ActivityOptions, ProtoConversionError> {
    let selected = |field| {
        !restore_original && crate::workflow_service::option_field_selected(update_mask, field)
    };
    if selected("task_queue")
        && let Some(queue) = &value.task_queue
    {
        check_text("TaskQueue", &queue.name).map_err(ProtoConversionError::InvalidArgument)?;
    }
    let mut value = value.clone();
    mask_activity_priority(&mut value, update_mask, restore_original);
    for (field, duration) in [
        (
            "schedule_to_close_timeout",
            &mut value.schedule_to_close_timeout,
        ),
        (
            "schedule_to_start_timeout",
            &mut value.schedule_to_start_timeout,
        ),
        ("start_to_close_timeout", &mut value.start_to_close_timeout),
        ("heartbeat_timeout", &mut value.heartbeat_timeout),
    ] {
        if !selected(field) {
            *duration = None;
        }
    }
    if !selected("retry_policy") {
        value.retry_policy = None;
    } else if !crate::workflow_service::option_field_exact_selected(update_mask, "retry_policy")
        && let Some(policy) = value.retry_policy.as_mut()
    {
        if !selected("retry_policy.initial_interval") {
            policy.initial_interval = None;
        }
        if !selected("retry_policy.maximum_interval") {
            policy.maximum_interval = None;
        }
    }
    activity_options_to_edge(&value)
}

fn activity_options_to_proto(
    value: &crate::translate::ActivityOptions,
) -> activity_proto::ActivityOptions {
    activity_proto::ActivityOptions {
        start_delay: None,
        task_queue: value.task_queue.as_ref().map(|name| {
            tokeira_proto::conversions::common::task_queue_from_domain(
                &tokeira_types::TaskQueueName(name.clone()),
            )
        }),
        schedule_to_close_timeout: value.schedule_to_close_timeout.map(to_proto_duration),
        schedule_to_start_timeout: value.schedule_to_start_timeout.map(to_proto_duration),
        start_to_close_timeout: value.start_to_close_timeout.map(to_proto_duration),
        heartbeat_timeout: value.heartbeat_timeout.map(to_proto_duration),
        retry_policy: value.retry_policy.as_ref().map(retry_policy_from_domain),
        priority: value
            .priority
            .as_ref()
            .map(|priority| proto_common::Priority {
                priority_key: priority.priority_key,
                fairness_key: priority.fairness_key.clone(),
                fairness_weight: priority.fairness_weight,
            }),
    }
}

/// The workflow and activity an activity management call names. Only an empty
/// workflow ID is refused, an absent execution included, then an absent
/// activity selector; the run ID's form is left to history
/// (service/frontend/workflow_handler.go:7118-7132, 7156-7169, 7190-7201,
/// 7221-7234; errors.go:10,13 @ v1.32.0).
fn validate_activity_target<A>(
    execution: Option<proto_common::WorkflowExecution>,
    activity: Option<A>,
) -> Result<(proto_common::WorkflowExecution, A), ProtoConversionError> {
    let execution = execution.unwrap_or_default();
    if execution.workflow_id.is_empty() {
        return Err(invalid_argument("WorkflowId is not set on request."));
    }
    let activity = activity.ok_or_else(|| {
        invalid_argument("Either Activity.Id or Activity.Type should be set on request.")
    })?;
    check_text("WorkflowId", &execution.workflow_id)
        .map_err(ProtoConversionError::InvalidArgument)?;
    check_text("RunId", &execution.run_id).map_err(ProtoConversionError::InvalidArgument)?;
    Ok((execution, activity))
}

// Normalize each path component independently so mixed spellings select
// the same fields in both validation and merge (common/util/proto.go:11-47 @ v1.32.0).
fn activity_mask_path(path: &str) -> String {
    path.split('.')
        .map(|segment| {
            let mut words = segment.split('_');
            let mut name = words.next().unwrap_or_default().to_owned();
            if let Some(first) = name.get_mut(..1) {
                first.make_ascii_lowercase();
            }
            for word in words {
                let mut part = word.to_ascii_lowercase();
                if let Some(first) = part.get_mut(..1) {
                    first.make_ascii_uppercase();
                }
                name.push_str(&part);
            }
            name
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Check the execution API's mask before examining any selected value. An
/// entire retry policy receives defaults, whereas a partial update inherits
/// unselected fields from each activity (chasm/lib/activity/validator.go:484-501,533-643 @ v1.32.0).
pub(crate) fn validate_activity_execution_options(
    req: &mut workflowservice::UpdateActivityExecutionOptionsRequest,
) -> Result<(), ProtoConversionError> {
    if req.restore_original {
        if req
            .update_mask
            .as_ref()
            .is_some_and(|m| !m.paths.is_empty())
        {
            return Err(invalid_argument(
                "Both UpdateMask and RestoreOriginal are provided",
            ));
        }
        return Ok(());
    }
    let opts = req
        .activity_options
        .as_mut()
        .ok_or_else(|| invalid_argument("ActivityOptions are not provided"))?;
    let mask = req
        .update_mask
        .as_mut()
        .ok_or_else(|| invalid_argument("UpdateMask is not provided"))?;
    if mask.paths.is_empty() {
        return Err(invalid_argument(
            "UpdateMask must specify at least one path",
        ));
    }
    for path in &mut mask.paths {
        let normalized = activity_mask_path(path);
        if !matches!(
            normalized.as_str(),
            "taskQueue.name"
                | "scheduleToCloseTimeout"
                | "scheduleToStartTimeout"
                | "startToCloseTimeout"
                | "heartbeatTimeout"
                | "priority"
                | "priority.priorityKey"
                | "priority.fairnessKey"
                | "priority.fairnessWeight"
                | "retryPolicy"
                | "retryPolicy.initialInterval"
                | "retryPolicy.backoffCoefficient"
                | "retryPolicy.maximumInterval"
                | "retryPolicy.maximumAttempts"
                | "startDelay"
        ) {
            return Err(ProtoConversionError::InvalidArgument(format!(
                "unsupported update_mask path: {}",
                go_quote(path)
            )));
        }
        *path = normalized;
    }
    let has = |field: &str| mask.paths.iter().any(|p| p == field);
    if has("taskQueue.name") {
        validate_user_task_queue(opts.task_queue.as_ref())?;
    }
    let selected = |name: &str, value: Option<prost_types::Duration>| value.filter(|_| has(name));
    validate_activity_durations(
        selected("scheduleToCloseTimeout", opts.schedule_to_close_timeout).as_ref(),
        selected("scheduleToStartTimeout", opts.schedule_to_start_timeout).as_ref(),
        selected("startToCloseTimeout", opts.start_to_close_timeout).as_ref(),
        selected("heartbeatTimeout", opts.heartbeat_timeout).as_ref(),
    )?;
    mask_activity_priority(opts, &mask.paths, false);
    priority_to_edge(opts.priority.as_ref())?;
    if has("retryPolicy") {
        let policy = activity_retry_policy_with_defaults(opts.retry_policy.as_ref());
        // With one attempt Validate skips durations. Retain their original
        // signs for any independently selected subfields below
        // (chasm/lib/activity/validator.go:612-641 @ v1.32.0).
        opts.retry_policy = Some(if policy.maximum_attempts == 1 {
            policy
        } else {
            retry_policy_from_domain(&validate_activity_retry_policy(policy)?)
        });
    }
    let interval = |name, value: &mut Option<prost_types::Duration>| {
        let capped = validate_and_cap_proto_duration(value.as_ref()).map_err(|error| {
            ProtoConversionError::InvalidArgument(format!(
                "invalid {name} set on retry policy: {error}"
            ))
        })?;
        if value.is_some() {
            *value = Some(to_proto_duration(capped));
        }
        Ok::<_, ProtoConversionError>(())
    };
    if has("retryPolicy.initialInterval")
        && let Some(p) = &mut opts.retry_policy
    {
        interval("InitialInterval", &mut p.initial_interval)?;
    }
    if has("retryPolicy.backoffCoefficient")
        && opts
            .retry_policy
            .as_ref()
            .is_none_or(|p| p.backoff_coefficient < 1.0)
    {
        return Err(invalid_argument(
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ));
    }
    if has("retryPolicy.maximumInterval")
        && let Some(p) = &mut opts.retry_policy
    {
        interval("MaximumInterval", &mut p.maximum_interval)?;
    }
    if has("retryPolicy.maximumAttempts")
        && opts
            .retry_policy
            .as_ref()
            .is_some_and(|p| p.maximum_attempts < 0)
    {
        return Err(invalid_argument(
            "MaximumAttempts cannot be negative on retry policy.",
        ));
    }
    Ok(())
}

pub fn update_activity_options_to_edge(
    req: workflowservice::UpdateActivityOptionsRequest,
) -> Result<crate::translate::UpdateActivityOptionsRequest, ProtoConversionError> {
    use workflowservice::update_activity_options_request::Activity;
    let (execution, activity) = validate_activity_target(req.execution, req.activity)?;
    let target = match activity {
        Activity::Id(activity_id) => crate::translate::ActivityTarget::Id(activity_id),
        Activity::Type(activity_type) => crate::translate::ActivityTarget::Type(activity_type),
        Activity::MatchAll(_) => crate::translate::ActivityTarget::MatchAll,
    };
    let mut update_mask = req.update_mask.map(|mask| mask.paths).unwrap_or_default();
    for path in &mut update_mask {
        let normalized = activity_mask_path(path);
        if normalized == "retryPolicy" || normalized.starts_with("retryPolicy.") {
            *path = normalized;
        }
    }
    let retry_interval_checks = retry_interval_checks(req.activity_options.as_ref(), &update_mask);
    let activity_options = req
        .activity_options
        .as_ref()
        .map(|options| activity_options_patch_to_edge(options, &update_mask, req.restore_original))
        .transpose()?;
    Ok(crate::translate::UpdateActivityOptionsRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id,
        run_id: non_empty(execution.run_id),
        identity: req.identity,
        activity_options,
        retry_interval_checks,
        update_mask,
        target,
        restore_original: req.restore_original,
        activity_type: None,
    })
}

pub fn update_activity_options_to_proto(
    resp: crate::translate::UpdateActivityOptionsResponse,
) -> workflowservice::UpdateActivityOptionsResponse {
    workflowservice::UpdateActivityOptionsResponse {
        activity_options: resp
            .activity_options
            .as_ref()
            .map(activity_options_to_proto),
    }
}

pub fn pause_activity_to_edge(
    req: workflowservice::PauseActivityRequest,
) -> Result<crate::translate::PauseActivityRequest, ProtoConversionError> {
    use workflowservice::pause_activity_request::Activity;
    let (execution, activity) = validate_activity_target(req.execution, req.activity)?;
    check_text("RequestId", &req.request_id).map_err(ProtoConversionError::InvalidArgument)?;
    let target = match activity {
        Activity::Id(activity_id) => crate::translate::ActivityTarget::Id(activity_id),
        Activity::Type(activity_type) => crate::translate::ActivityTarget::Type(activity_type),
    };
    Ok(crate::translate::PauseActivityRequest {
        pause_request_id: req.request_id,
        namespace: req.namespace,
        workflow_id: execution.workflow_id,
        run_id: non_empty(execution.run_id),
        identity: req.identity,
        target,
        reason: req.reason,
    })
}

pub fn pause_activity_to_proto() -> workflowservice::PauseActivityResponse {
    workflowservice::PauseActivityResponse {}
}

pub fn unpause_activity_to_edge(
    req: workflowservice::UnpauseActivityRequest,
) -> Result<crate::translate::UnpauseActivityRequest, ProtoConversionError> {
    use workflowservice::unpause_activity_request::Activity;
    let (execution, activity) = validate_activity_target(req.execution, req.activity)?;
    let target = match activity {
        Activity::Id(activity_id) => crate::translate::ActivityTarget::Id(activity_id),
        Activity::Type(activity_type) => crate::translate::ActivityTarget::Type(activity_type),
        Activity::UnpauseAll(_) => crate::translate::ActivityTarget::MatchAll,
    };
    Ok(crate::translate::UnpauseActivityRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id,
        run_id: non_empty(execution.run_id),
        identity: req.identity,
        target,
        reset_attempts: req.reset_attempts,
        reset_heartbeat: req.reset_heartbeat,
        jitter: proto_duration_value(req.jitter.as_ref()),
    })
}

pub fn unpause_activity_to_proto() -> workflowservice::UnpauseActivityResponse {
    workflowservice::UnpauseActivityResponse {}
}

pub fn reset_activity_to_edge(
    req: workflowservice::ResetActivityRequest,
) -> Result<crate::translate::ResetActivityRequest, ProtoConversionError> {
    use workflowservice::reset_activity_request::Activity;
    let (execution, activity) = validate_activity_target(req.execution, req.activity)?;
    let target = match activity {
        Activity::Id(activity_id) => crate::translate::ActivityTarget::Id(activity_id),
        Activity::Type(activity_type) => crate::translate::ActivityTarget::Type(activity_type),
        Activity::MatchAll(_) => crate::translate::ActivityTarget::MatchAll,
    };
    Ok(crate::translate::ResetActivityRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id,
        run_id: non_empty(execution.run_id),
        identity: req.identity,
        target,
        reset_heartbeat: req.reset_heartbeat,
        keep_paused: req.keep_paused,
        jitter: proto_duration_value(req.jitter.as_ref()),
        restore_original_options: req.restore_original_options,
    })
}

pub fn reset_activity_to_proto() -> workflowservice::ResetActivityResponse {
    workflowservice::ResetActivityResponse {}
}

// ── Advanced workflow endpoint translations ──

pub fn terminate_request_to_edge(
    req: workflowservice::TerminateWorkflowExecutionRequest,
) -> Result<crate::translate::TerminateWorkflowExecutionRequest, ProtoConversionError> {
    // service/frontend/workflow_handler.go:2450-2456 @ v1.32.0.
    let (execution, run_id) = validate_execution(req.workflow_execution.as_ref())?;
    validate_links(&req.links)?;
    Ok(crate::translate::TerminateWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
        reason: req.reason,
        details: req.details.as_ref().map(payloads_to_domain),
        identity: req.identity,
        links: links_to_edge(&req.links)?,
        // Never validated: history compares it as sent
        // (service/history/api/terminateworkflow/api.go:32-35,55-57 @ v1.32.0).
        first_execution_run_id: non_empty(req.first_execution_run_id),
    })
}

pub fn terminate_response_to_proto() -> workflowservice::TerminateWorkflowExecutionResponse {
    workflowservice::TerminateWorkflowExecutionResponse {}
}

/// Translate without validating: the pause gate and the field-length checks
/// must decide before anything about the workflow is examined, so the edge
/// handler owns every check, the workflow id included (`crate::workflow_pause`).
pub fn pause_request_to_edge(
    req: workflowservice::PauseWorkflowExecutionRequest,
) -> Result<crate::translate::PauseWorkflowExecutionRequest, ProtoConversionError> {
    Ok(crate::translate::PauseWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        run_id: non_empty(req.run_id),
        identity: req.identity,
        reason: req.reason,
        request_id: non_empty(req.request_id),
    })
}

pub fn pause_response_to_proto() -> workflowservice::PauseWorkflowExecutionResponse {
    workflowservice::PauseWorkflowExecutionResponse {}
}

/// Translate without validating, for the same ordering reason as
/// [`pause_request_to_edge`]: the length checks precede the workflow id check.
pub fn unpause_request_to_edge(
    req: workflowservice::UnpauseWorkflowExecutionRequest,
) -> Result<crate::translate::UnpauseWorkflowExecutionRequest, ProtoConversionError> {
    Ok(crate::translate::UnpauseWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: req.workflow_id,
        run_id: non_empty(req.run_id),
        identity: req.identity,
        reason: req.reason,
        request_id: non_empty(req.request_id),
    })
}

pub fn unpause_response_to_proto() -> workflowservice::UnpauseWorkflowExecutionResponse {
    workflowservice::UnpauseWorkflowExecutionResponse {}
}

pub fn cancel_request_to_edge(
    req: workflowservice::RequestCancelWorkflowExecutionRequest,
) -> Result<crate::translate::RequestCancelWorkflowExecutionRequest, ProtoConversionError> {
    // service/frontend/workflow_handler.go:2246-2252 @ v1.32.0.
    let (execution, run_id) = validate_execution(req.workflow_execution.as_ref())?;
    check_text("RequestId", &req.request_id).map_err(ProtoConversionError::InvalidArgument)?;
    validate_links(&req.links)?;
    Ok(crate::translate::RequestCancelWorkflowExecutionRequest {
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
        reason: req.reason,
        identity: req.identity,
        links: links_to_edge(&req.links)?,
        // Never validated: history compares it as sent
        // (service/history/api/requestcancelworkflow/api.go:31-34,59-61 @ v1.32.0).
        first_execution_run_id: non_empty(req.first_execution_run_id),
    })
}

pub fn cancel_response_to_proto() -> workflowservice::RequestCancelWorkflowExecutionResponse {
    workflowservice::RequestCancelWorkflowExecutionResponse {}
}

pub fn query_request_to_edge(
    req: workflowservice::QueryWorkflowRequest,
) -> Result<crate::translate::QueryWorkflowRequest, ProtoConversionError> {
    // The execution, then the query's presence
    // (service/frontend/workflow_handler.go:3239-3245; errors.go:16 @ v1.32.0).
    let (execution, run_id) = validate_execution(req.execution.as_ref())?;
    let query = req
        .query
        .as_ref()
        .ok_or_else(|| invalid_argument("WorkflowQuery is not set on request."))?;
    // `payload-admission-limits` criterion 2.4.
    payload_limits::check_blob(
        payload_limits::encoded_size(query.query_args.as_ref()),
        "QueryWorkflow",
    )?;

    Ok(crate::translate::QueryWorkflowRequest {
        reject_condition: req.query_reject_condition(),
        namespace: req.namespace,
        workflow_id: execution.workflow_id.clone(),
        run_id,
        query_type: query.query_type.clone(),
        query_args: query
            .query_args
            .as_ref()
            .map(payloads_to_domain)
            .unwrap_or_default(),
        timeout: DEFAULT_QUERY_TIMEOUT,
    })
}

pub fn query_response_to_proto(
    resp: crate::translate::QueryWorkflowResponse,
) -> workflowservice::QueryWorkflowResponse {
    workflowservice::QueryWorkflowResponse {
        link: None,
        query_result: resp.result.map(|p| payloads_from_domain(&p)),
        query_rejected: resp.rejected_status.map(|status| {
            tokeira_proto::public::temporal::api::query::v1::QueryRejected {
                status: execution_status_to_proto(status),
            }
        }),
    }
}

fn validate_update_id_length(
    request: Option<&tokeira_proto::public::temporal::api::update::v1::Request>,
) -> Result<(), ProtoConversionError> {
    let update_id = request
        .and_then(|request| request.meta.as_ref())
        .map_or("", |meta| meta.update_id.as_str());
    if exceeds_id_length_limit(update_id) {
        return Err(invalid_argument("UpdateId length exceeds limit."));
    }
    check_text("UpdateId", update_id).map_err(ProtoConversionError::InvalidArgument)?;
    if let Some(request) = request {
        check_text("RequestId", &request.request_id)
            .map_err(ProtoConversionError::InvalidArgument)?;
    }
    Ok(())
}

pub fn update_request_to_edge(
    req: workflowservice::UpdateWorkflowExecutionRequest,
) -> Result<crate::translate::UpdateWorkflowExecutionRequest, ProtoConversionError> {
    // The execution, the meta, the update ID's length, the input, then the
    // update's name; an absent request reads as one without a meta
    // (`prepareUpdateWorkflowRequest`,
    // service/frontend/workflow_handler.go:5435-5457; errors.go @ v1.32.0).
    let (execution, run_id) = validate_execution(req.workflow_execution.as_ref())?;
    let request = req.request.as_ref();
    let meta = request.and_then(|request| request.meta.as_ref());
    if meta.is_none() {
        return Err(invalid_argument(UPDATE_META_NOT_SET));
    }
    validate_update_id_length(request)?;
    let input_msg = request.and_then(|request| request.input.as_ref());
    let Some(input_msg) = input_msg else {
        return Err(invalid_argument(UPDATE_INPUT_NOT_SET));
    };
    if input_msg.name.is_empty() {
        return Err(invalid_argument(UPDATE_NAME_NOT_SET));
    }
    let input_msg = Some(input_msg);
    let request_bytes = request.map_or(0, |request| {
        u64::try_from(request.go_size()).unwrap_or(u64::MAX)
    });
    // Callbacks are not registered, but a request carrying them without a
    // request id is still refused. The refusal is the last of the update's
    // checks in history, so it travels to the runtime as a fact rather than
    // failing here (service/history/workflow/update/update.go:320-334,
    // 384-395 @ v1.32.0).
    let callbacks_without_request_id = request.is_some_and(|request| {
        !request.completion_callbacks.is_empty() && request.request_id.is_empty()
    });

    let wait_policy = match req.wait_policy {
        Some(wp) => match wp.lifecycle_stage {
            0 => crate::translate::UpdateWaitPolicyDto::Unspecified,
            1 => crate::translate::UpdateWaitPolicyDto::Admitted,
            2 => crate::translate::UpdateWaitPolicyDto::Accepted,
            3 => crate::translate::UpdateWaitPolicyDto::Completed,
            _ => {
                return Err(ProtoConversionError::MissingField(
                    "valid update wait lifecycle_stage",
                ));
            }
        },
        None => crate::translate::UpdateWaitPolicyDto::Unspecified,
    };

    Ok(crate::translate::UpdateWorkflowExecutionRequest {
        namespace: req.namespace,
        request_id: request
            .map(|request| request.request_id.clone())
            .unwrap_or_default(),
        completion_callbacks: request
            .map(|request| {
                crate::translate::history_serializer::encode_each(&request.completion_callbacks)
            })
            .unwrap_or_default(),
        links: request
            .map(|request| crate::translate::history_serializer::encode_each(&request.links))
            .unwrap_or_default(),
        workflow_id: execution.workflow_id.clone(),
        run_id,
        first_execution_run_id: non_empty(req.first_execution_run_id),
        update_id: meta.map(|m| m.update_id.clone()).unwrap_or_default(),
        update_name: input_msg.map(|i| i.name.clone()).unwrap_or_default(),
        input: input_msg
            .and_then(|i| i.args.as_ref())
            .map(payloads_to_domain),
        // The frontend passes the request through untouched, and history
        // keeps it whole as the request it admitted
        // (`prepareUpdateWorkflowRequest`,
        // service/frontend/workflow_handler.go:5428-5479;
        // service/history/workflow/update/update.go:320-352 @ v1.32.0).
        header: input_msg
            .and_then(|i| i.header.as_ref())
            .map(headers_to_domain),
        identity: meta
            .map(|m| m.identity.clone())
            .filter(|identity| !identity.is_empty()),
        wait_policy,
        timeout: DEFAULT_UPDATE_TIMEOUT,
        request_bytes,
        callbacks_without_request_id,
    })
}

/// v1.32.0's server-authored outcome for an update that was ACCEPTED but
/// never completed before its workflow closed
/// (`AcceptedUpdateCompletedWorkflowFailure`,
/// service/history/workflow/update/errors_failures.go:10-35 @ v1.32.0). The
/// corpus asserts message, source, type, and non-retryability verbatim.
pub(crate) fn accepted_update_completed_workflow_failure() -> failure_proto::Failure {
    failure_proto::Failure {
        message: "Workflow Update failed because the Workflow completed before the Update \
                  completed."
            .to_string(),
        source: "Server".to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
            failure_proto::ApplicationFailureInfo {
                r#type: "AcceptedUpdateCompletedWorkflow".to_string(),
                non_retryable: true,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// v1.32.0's server-authored outcome for an update the worker was sent but
/// completed its workflow task without processing — server-side
/// RejectUnprocessed (`unprocessedUpdateFailure`,
/// service/history/workflow/update/errors_failures.go:18-25 @ v1.32.0; spec
/// speculative-wft Req 9). The corpus asserts message, source, type, and
/// non-retryability verbatim (`WorkerSkippedProcessing_RejectByServer`).
pub(crate) fn unprocessed_update_failure() -> failure_proto::Failure {
    failure_proto::Failure {
        message: "Workflow Update is rejected because it wasn't processed by worker. Probably, \
                  Workflow Update is not supported by the worker."
            .to_string(),
        source: "Server".to_string(),
        failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
            failure_proto::ApplicationFailureInfo {
                r#type: "UnprocessedUpdate".to_string(),
                non_retryable: true,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

pub fn update_response_to_proto(
    resp: crate::translate::UpdateWorkflowExecutionResponse,
    namespace: &str,
    request_id: &str,
) -> workflowservice::UpdateWorkflowExecutionResponse {
    use tokeira_proto::public::temporal::api::update::v1 as update;

    // A rejection without a failure. The client reads an empty failure for it,
    // as Go writes a oneof whose message is nil.
    let gave_no_failure = matches!(
        &resp.outcome,
        Some(crate::translate::UpdateOutcomeDto::Rejected { failure, .. })
            if payload_to_optional_failure(failure).is_none()
    );
    let outcome = match resp.outcome {
        Some(crate::translate::UpdateOutcomeDto::Completed { result, .. }) => {
            Some(update::Outcome {
                value: Some(update::outcome::Value::Success(payloads_from_domain(
                    &result,
                ))),
            })
        }
        Some(crate::translate::UpdateOutcomeDto::Rejected { failure, .. }) => {
            Some(update::Outcome {
                value: Some(update::outcome::Value::Failure(payload_to_failure(
                    &failure,
                ))),
            })
        }
        Some(crate::translate::UpdateOutcomeDto::AcceptedRunClosed) => Some(update::Outcome {
            value: Some(update::outcome::Value::Failure(
                accepted_update_completed_workflow_failure(),
            )),
        }),
        Some(crate::translate::UpdateOutcomeDto::RejectedUnprocessed) => Some(update::Outcome {
            value: Some(update::outcome::Value::Failure(unprocessed_update_failure())),
        }),
        Some(crate::translate::UpdateOutcomeDto::CompletedEmpty { .. }) => {
            Some(update::Outcome { value: None })
        }
        None => None,
    };

    // v1.32.0 selects the workflow link for a completed failure outcome, even
    // when acceptance preceded the failure; stage and outcome are the public
    // discriminants. It asks for the failure itself, so an outcome without a
    // value and a rejection without a failure both link to the accepted event
    // (service/history/api/updateworkflow/api.go:278-312 @ v1.32.0).
    let link = if matches!(
        resp.stage,
        crate::translate::UpdateLifecycleStageDto::Completed
    ) && !gave_no_failure
        && outcome.as_ref().is_some_and(|outcome| {
            matches!(&outcome.value, Some(update::outcome::Value::Failure(_)))
        }) {
        Some(proto_common::Link {
            variant: Some(proto_common::link::Variant::Workflow(
                proto_common::link::Workflow {
                    namespace: namespace.to_owned(),
                    workflow_id: resp.update_ref.workflow_id.clone(),
                    run_id: resp.update_ref.run_id.clone(),
                    reason: "Update rejected".to_owned(),
                },
            )),
        })
    } else if matches!(
        resp.stage,
        crate::translate::UpdateLifecycleStageDto::Accepted
            | crate::translate::UpdateLifecycleStageDto::Completed
    ) {
        Some(request_id_ref_link(
            namespace,
            &resp.update_ref.workflow_id,
            &resp.update_ref.run_id,
            request_id,
            enums::EventType::WorkflowExecutionUpdateAccepted as i32,
        ))
    } else {
        None
    };
    workflowservice::UpdateWorkflowExecutionResponse {
        link,
        update_ref: Some(update::UpdateRef {
            workflow_execution: Some(proto_common::WorkflowExecution {
                workflow_id: resp.update_ref.workflow_id,
                run_id: resp.update_ref.run_id,
            }),
            update_id: resp.update_ref.update_id,
        }),
        outcome,
        stage: update_lifecycle_stage_to_i32(resp.stage),
    }
}

fn update_lifecycle_stage_to_i32(stage: crate::translate::UpdateLifecycleStageDto) -> i32 {
    match stage {
        crate::translate::UpdateLifecycleStageDto::Unspecified => {
            enums::UpdateWorkflowExecutionLifecycleStage::Unspecified as i32
        }
        crate::translate::UpdateLifecycleStageDto::Admitted => {
            enums::UpdateWorkflowExecutionLifecycleStage::Admitted as i32
        }
        crate::translate::UpdateLifecycleStageDto::Accepted => {
            enums::UpdateWorkflowExecutionLifecycleStage::Accepted as i32
        }
        crate::translate::UpdateLifecycleStageDto::Completed => {
            enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32
        }
    }
}

// ── ExecuteMultiOperation (Update-with-Start) ──

/// Exact v1.32.0 frontend messages for the Update-with-Start gates
/// (`service/frontend/errors.go:67-69` and the `errMultiOp*` / `errUpdate*`
/// constants @ v1.32.0 — the corpus asserts them verbatim).
const MULTI_OP_NOT_START_AND_UPDATE: &str = "Operations have to be exactly [Start, Update].";
const MULTI_OP_ABORTED: &str = "Operation was aborted.";
const MULTI_OP_COULD_NOT_BE_EXECUTED: &str = "Update-with-Start could not be executed.";
const MULTI_OP_NAMESPACE_MISMATCH: &str = "Operation namespace did not match request's namespace.";
const MULTI_OP_START_CRON: &str = "CronSchedule is not allowed.";
const MULTI_OP_START_EAGER: &str = "RequestEagerExecution is not supported.";
const MULTI_OP_START_DELAY: &str = "WorkflowStartDelay is not supported.";
const MULTI_OP_UPDATE_FIRST_EXECUTION_RUN_ID: &str = "FirstExecutionRunId is not allowed.";
const MULTI_OP_UPDATE_RUN_ID: &str = "RunId is not allowed.";
const MULTI_OP_WORKFLOW_ID_INCONSISTENT: &str =
    "WorkflowId is not consistent with previous operation(s).";
const UPDATE_META_NOT_SET: &str = "Update meta is not set on request.";
const UPDATE_INPUT_NOT_SET: &str = "Update input is not set on request.";
const UPDATE_NAME_NOT_SET: &str = "Update name is not set on request.";
/// v1.32.0's refusal of an update that asks to wait for ADMITTED: a
/// PermissionDenied, the last of the frontend's checks of an update
/// (`errUpdateWorkflowExecutionAsyncAdmittedNotAllowed`,
/// service/frontend/errors.go:109; workflow_handler.go:5469-5471 @ v1.32.0).
pub(crate) const UPDATE_ADMITTED_WAIT_NOT_SUPPORTED: &str = "UpdateWorkflowExecution issued \
     asynchronously and waiting on update admitted is not supported.";

/// Pre-mutation validation failure for `ExecuteMultiOperation` (Req 1,
/// Property 1: no runtime call happens once this is returned).
#[derive(Debug, PartialEq)]
pub enum MultiOperationRequestError {
    /// The operation list is not exactly `[Start, Update]`. Serialized as a
    /// PLAIN `INVALID_ARGUMENT` with NO multi-operation detail — the frontend
    /// shape gate precedes per-operation status assembly
    /// (`workflow_handler.go:768-776 @ v1.32.0`; errors.go:68).
    Shape,
    /// Per-operation validation failed
    /// (service/frontend/workflow_handler.go:817-839 @ v1.32.0). Each
    /// failing operation keeps its status and a clean sibling aborts.
    PerOperation {
        start: Option<ProtoConversionError>,
        update: Option<String>,
    },
    /// The update operation is refused while the start's search attributes
    /// are still to be checked. v1.32.0 converts each operation on its own and
    /// reports every operation's fault side by side
    /// (workflow_handler.go:806-844 @ v1.32.0), so the start's entry is known
    /// only once the service has checked `admission` against the namespace's
    /// registry; [`Self::settle_start`] then gives the final error.
    StartUnsettled {
        namespace: String,
        admission: Box<SearchAttributeAdmission>,
        update: MultiOperationUpdateRefusal,
    },
    /// The update operation asks to wait for ADMITTED. Its entry is a
    /// `PERMISSION_DENIED` with `update` as its message, beside the start's
    /// own status or, for a clean start, its abort
    /// (workflow_handler.go:819-838, 891-893, 5469-5471 @ v1.32.0).
    UpdateDenied {
        start: Option<ProtoConversionError>,
        update: String,
    },
}

/// Why the update operation of a composition is refused.
#[derive(Debug, PartialEq, Eq)]
pub enum MultiOperationUpdateRefusal {
    /// A fault of the update's own request, which stands whatever the start's
    /// outcome.
    Request(String),
    /// The update asks to wait for ADMITTED, which is refused as
    /// `PERMISSION_DENIED` whatever the start's outcome.
    Denied(String),
    /// The two operations name different workflows. v1.32.0 compares the IDs
    /// only of operations that converted, so beside a start fault the update
    /// is aborted instead (workflow_handler.go:819-831 @ v1.32.0).
    WorkflowIdInconsistent,
}

impl MultiOperationRequestError {
    /// Complete a [`Self::StartUnsettled`] error with the start's fault, if the
    /// service found one. Any other error is returned unchanged.
    pub fn settle_start(self, start_fault: Option<ProtoConversionError>) -> Self {
        match self {
            Self::StartUnsettled {
                update: MultiOperationUpdateRefusal::Denied(update),
                ..
            } => Self::UpdateDenied {
                start: start_fault,
                update,
            },
            Self::StartUnsettled { update, .. } => {
                let update = match update {
                    MultiOperationUpdateRefusal::Denied(text) => Some(text),
                    MultiOperationUpdateRefusal::Request(text) => Some(text),
                    MultiOperationUpdateRefusal::WorkflowIdInconsistent
                        if start_fault.is_none() =>
                    {
                        Some(MULTI_OP_WORKFLOW_ID_INCONSISTENT.to_owned())
                    }
                    MultiOperationUpdateRefusal::WorkflowIdInconsistent => None,
                };
                Self::PerOperation {
                    start: start_fault,
                    update,
                }
            }
            settled => settled,
        }
    }
}

/// Translate + validate the full Update-with-Start composition BEFORE any
/// runtime call: the `[Start, Update]` shape gate, per-operation namespace
/// match, the standalone start/update field validations (parity, Req 1.6),
/// the operation-specific prohibitions, and start/update workflow-id
/// consistency (Req 1.1-1.5).
pub fn multi_operation_request_to_edge(
    req: workflowservice::ExecuteMultiOperationRequest,
) -> Result<EdgeExecuteMultiOperationRequest, MultiOperationRequestError> {
    multi_operation_request_to_edge_with_identities(req, &tokeira_types::RandomIdentities)
}

/// Use the ingress stack source for an omitted update ID in the compound request.
pub(crate) fn multi_operation_request_to_edge_with_identities(
    req: workflowservice::ExecuteMultiOperationRequest,
    identities: &dyn tokeira_types::IdentitySource,
) -> Result<EdgeExecuteMultiOperationRequest, MultiOperationRequestError> {
    use workflowservice::execute_multi_operation_request::operation::Operation;

    // Shape gate: exactly `[StartWorkflow, UpdateWorkflow]`, in this order
    // (workflow_handler.go:768-776 @ v1.32.0). Matching the oneof
    // exhaustively means any future operation arm falls into the same
    // rejection until it is deliberately mapped.
    let mut operations = req.operations.into_iter();
    let (start_op, update_op) = match (operations.next(), operations.next(), operations.next()) {
        (Some(first), Some(second), None) => match (first.operation, second.operation) {
            (
                Some(Operation::StartWorkflow(start_op)),
                Some(Operation::UpdateWorkflow(update_op)),
            ) => (start_op, update_op),
            _ => return Err(MultiOperationRequestError::Shape),
        },
        _ => return Err(MultiOperationRequestError::Shape),
    };

    let namespace = req.namespace;

    // ── Start leg: namespace gate → standalone start translation → the
    //    three multi-op prohibitions, in the frontend's order
    //    (workflow_handler.go:857-874 @ v1.32.0). ──
    let start_workflow_id = start_op.workflow_id.clone();

    let mut start_error = None;
    let mut start = None;
    let mut start_new_run_refusal = None;
    if !start_op.namespace.is_empty() && start_op.namespace != namespace {
        start_error = Some(invalid_argument(MULTI_OP_NAMESPACE_MISMATCH));
    } else {
        // The start's own translation runs unchanged up to the search
        // attributes, so parity with StartWorkflowExecution is automatic
        // (Req 1.6); the composition's prohibitions close its frontend stage.
        match stage_start_request(start_op, true) {
            Err(error) => start_error = Some(error),
            Ok(StagedStart {
                mut request,
                frontend,
                history,
            }) => {
                // History's checks apply only where the call goes to the
                // start, which the runtime decides: their fault travels with
                // the request and is no fault of the operation's conversion
                // (service/history/api/multioperation/api.go:183-233;
                // service/history/api/startworkflow/api.go:119-160
                // @ v1.32.0).
                start_new_run_refusal = history.map(|error| error.to_string());
                let fault = frontend;
                let deferred = request
                    .search_attribute_admission
                    .as_mut()
                    .filter(|admission| !admission.sent.indexed_fields.is_empty());
                match (fault, deferred) {
                    (Some(error), None) => start_error = Some(error),
                    (fault, deferred) => {
                        // With search attributes the fault waits behind them.
                        if let (Some(error), Some(admission)) = (fault, deferred) {
                            admission.later_refusal = Some(error);
                        }
                        // The op-level namespace may be empty (only a non-empty
                        // mismatch rejects); the composition always executes in
                        // the request namespace.
                        request.namespace = namespace.clone();
                        start = Some(request);
                    }
                }
            }
        }
    }

    // ── Update leg: namespace gate → standard update validation (meta/
    //    input/name presence — `errUpdateMetaNotSet`/`errUpdateInputNotSet`/
    //    `errUpdateNameNotSet`, errors.go @ v1.32.0 — then the ADMITTED
    //    wait-stage refusal, a PermissionDenied) → the two multi-op
    //    prohibitions (workflow_handler.go:887-896) → workflow-id
    //    consistency, reported on the SECOND op
    //    (workflow_handler.go:819-831). ──
    let update_workflow_id = update_op
        .workflow_execution
        .as_ref()
        .map(|execution| execution.workflow_id.clone());
    let update_run_id_set = update_op
        .workflow_execution
        .as_ref()
        .is_some_and(|execution| !execution.run_id.is_empty());
    let first_execution_run_id_set = !update_op.first_execution_run_id.is_empty();
    let update_meta = update_op
        .request
        .as_ref()
        .and_then(|request| request.meta.as_ref());
    let update_input = update_op
        .request
        .as_ref()
        .and_then(|request| request.input.as_ref());
    let admitted_wait = update_op.wait_policy.as_ref().is_some_and(|policy| {
        policy.lifecycle_stage == enums::UpdateWorkflowExecutionLifecycleStage::Admitted as i32
    });

    let mut update_error = None;
    let mut update_denied = false;
    let mut update = None;
    let mut workflow_id_inconsistent = false;
    if !update_op.namespace.is_empty() && update_op.namespace != namespace {
        update_error = Some(MULTI_OP_NAMESPACE_MISMATCH.to_owned());
    } else if let Err(error) = validate_execution(update_op.workflow_execution.as_ref()) {
        // `prepareUpdateWorkflowRequest` opens with the execution, and checks
        // the update ID's length between the meta and the input
        // (service/frontend/workflow_handler.go:5435-5453 @ v1.32.0).
        update_error = Some(error.to_string());
    } else if update_meta.is_none() {
        update_error = Some(UPDATE_META_NOT_SET.to_owned());
    } else if let Err(error) = validate_update_id_length(update_op.request.as_ref()) {
        update_error = Some(error.to_string());
    } else if update_input.is_none() {
        update_error = Some(UPDATE_INPUT_NOT_SET.to_owned());
    } else if update_input.is_some_and(|input| input.name.is_empty()) {
        update_error = Some(UPDATE_NAME_NOT_SET.to_owned());
    } else if admitted_wait {
        // The last of `prepareUpdateWorkflowRequest`'s checks, ahead of the
        // composition's own prohibitions
        // (workflow_handler.go:891-899, 5469-5471 @ v1.32.0).
        update_denied = true;
        update_error = Some(UPDATE_ADMITTED_WAIT_NOT_SUPPORTED.to_owned());
    } else if first_execution_run_id_set {
        update_error = Some(MULTI_OP_UPDATE_FIRST_EXECUTION_RUN_ID.to_owned());
    } else if update_run_id_set {
        update_error = Some(MULTI_OP_UPDATE_RUN_ID.to_owned());
    } else {
        match update_request_to_edge(update_op) {
            Err(error) => update_error = Some(error.to_string()),
            Ok(mut dto) => {
                // The IDs are compared only when both operations converted:
                // beside a start fault the update is aborted
                // (workflow_handler.go:819-831 @ v1.32.0).
                if start_error.is_none()
                    && update_workflow_id.as_deref() != Some(start_workflow_id.as_str())
                {
                    workflow_id_inconsistent = true;
                    update_error = Some(MULTI_OP_WORKFLOW_ID_INCONSISTENT.to_owned());
                } else {
                    if dto.update_id.is_empty() {
                        // Mirror standalone update: an empty update id gets a
                        // fresh UUIDv4 at admission.
                        dto.update_id = identities.next_uuid().to_string();
                    }
                    dto.namespace = namespace.clone();
                    update = Some(dto);
                }
            }
        }
    }

    match (start, update) {
        (Some(start), Some(update)) => Ok(EdgeExecuteMultiOperationRequest {
            namespace,
            start,
            update,
            start_new_run_refusal,
        }),
        (start, _) => {
            // A start that sent search attributes has passed only the checks
            // translation can make: its entry beside the update's fault waits
            // for the service's check of them.
            let unsettled = start
                .and_then(|start| start.search_attribute_admission)
                .filter(|admission| !admission.sent.indexed_fields.is_empty());
            match (unsettled, update_error) {
                (Some(admission), Some(update)) => {
                    Err(MultiOperationRequestError::StartUnsettled {
                        namespace,
                        admission: Box::new(admission),
                        update: if workflow_id_inconsistent {
                            MultiOperationUpdateRefusal::WorkflowIdInconsistent
                        } else if update_denied {
                            MultiOperationUpdateRefusal::Denied(update)
                        } else {
                            MultiOperationUpdateRefusal::Request(update)
                        },
                    })
                }
                (_, Some(update)) if update_denied => {
                    Err(MultiOperationRequestError::UpdateDenied {
                        start: start_error,
                        update,
                    })
                }
                (_, update) => Err(MultiOperationRequestError::PerOperation {
                    start: start_error,
                    update,
                }),
            }
        }
    }
}

/// Serialize the ordered `[start_response, update_response]` pair (Req 3;
/// workflow_handler.go:917-949 @ v1.32.0).
pub fn multi_operation_response_to_proto(
    resp: EdgeExecuteMultiOperationResponse,
    namespace: &str,
    update_request_id: &str,
) -> workflowservice::ExecuteMultiOperationResponse {
    use workflowservice::execute_multi_operation_response::{
        Response, response::Response as ResponseVariant,
    };

    // v1.32.0's history service builds the start leg three ways, and the
    // frontend copies each verbatim (service/frontend/workflow_handler.go:578-601,
    // 917-948 @ v1.32.0). A new run names itself as the chain head and links its
    // start (service/history/api/startworkflow/api.go:543-549). An update applied
    // to the running run, by start dedup, an update id already on the run, or
    // USE_EXISTING, links the run's start but names no chain head
    // (service/history/api/multioperation/api.go:207-223, 333-339). An update that
    // had already completed returns its stored outcome with no link on either leg
    // and no chain head (:193-205; service/history/api/updateworkflow/api.go:344-362
    // @ v1.32.0).
    let run_id = resp.run_id.0.to_string();
    let first_execution_run_id = if resp.started {
        resp.first_execution_run_id.0.to_string()
    } else {
        String::new()
    };
    let start_link = (!resp.update_already_completed)
        .then(|| started_event_ref_link(namespace, &resp.update.update_ref.workflow_id, &run_id));
    // The update leg otherwise serializes exactly like standalone
    // UpdateWorkflowExecution (outcome mapping incl. the AcceptedRunClosed
    // server-authored failure).
    let mut update = update_response_to_proto(resp.update, namespace, update_request_id);
    if resp.update_already_completed {
        update.link = None;
    }

    workflowservice::ExecuteMultiOperationResponse {
        responses: vec![
            Response {
                response: Some(ResponseVariant::StartWorkflow(
                    workflowservice::StartWorkflowExecutionResponse {
                        run_id,
                        first_execution_run_id,
                        link: start_link,
                        started: resp.started,
                        status: execution_status_to_proto(resp.status),
                        ..Default::default()
                    },
                )),
            },
            Response {
                response: Some(ResponseVariant::UpdateWorkflow(update)),
            },
        ],
    }
}

/// Serialize a pre-mutation validation failure (Req 1/4): the shape gate is a
/// plain `INVALID_ARGUMENT`; per-operation failures build the structured
/// `MultiOperationExecutionFailure` with the clean sibling aborted.
pub fn multi_operation_request_error_to_status(error: MultiOperationRequestError) -> Status {
    match error {
        MultiOperationRequestError::Shape => {
            Status::invalid_argument(MULTI_OP_NOT_START_AND_UPDATE)
        }
        // Without a service to check the start's search attributes, the start
        // counts as clean.
        unsettled @ MultiOperationRequestError::StartUnsettled { .. } => {
            multi_operation_request_error_to_status(unsettled.settle_start(None))
        }
        MultiOperationRequestError::PerOperation { start, update } => {
            multi_operation_execution_failure_status([
                start_leg(start),
                invalid_argument_leg(update),
            ])
        }
        MultiOperationRequestError::UpdateDenied { start, update } => {
            multi_operation_execution_failure_status([
                start_leg(start),
                MultiOperationLeg::Failed(
                    crate::errors::EdgeError::PermissionDenied {
                        message: update,
                        reason: None,
                    }
                    .into(),
                ),
            ])
        }
    }
}

/// Serialize a post-validation leg failure (Req 4): the failing op carries the
/// SAME status its standalone RPC would produce (typed details included); the
/// sibling aborts — except a start leg that already durably applied, which
/// serializes as code OK (`MultiOperationError::UpdateFailed{started}` in the
/// runtime; multioperation/api.go @ v1.32.0).
pub fn multi_operation_failure_to_status(failure: MultiOperationFailure) -> Status {
    match failure {
        MultiOperationFailure::Start(error) => multi_operation_execution_failure_status([
            MultiOperationLeg::Failed(error.into()),
            MultiOperationLeg::Aborted,
        ]),
        MultiOperationFailure::Update { started, error } => {
            let start_leg = if started {
                MultiOperationLeg::Ok
            } else {
                MultiOperationLeg::Aborted
            };
            multi_operation_execution_failure_status([
                start_leg,
                MultiOperationLeg::Failed(error.into()),
            ])
        }
    }
}

// The first failing operation supplies the outer status code. Keeping its
// conversion error intact also preserves UNIMPLEMENTED inside the detail
// (go.temporal.io/api@v1.63.5/serviceerror/multi_op.go:38-69).
fn start_leg(error: Option<ProtoConversionError>) -> MultiOperationLeg {
    match error {
        Some(error) => {
            MultiOperationLeg::Failed(crate::grpc::errors::proto_conversion_status(error))
        }
        None => MultiOperationLeg::Aborted,
    }
}

/// An operation refused by a request check as `INVALID_ARGUMENT`, or aborted
/// beside its sibling's fault.
fn invalid_argument_leg(message: Option<String>) -> MultiOperationLeg {
    match message {
        Some(message) => MultiOperationLeg::Failed(Status::invalid_argument(message)),
        None => MultiOperationLeg::Aborted,
    }
}

/// One leg of a failed composition, pre-serialization. Tracking the sibling
/// abort structurally (rather than by comparing codes) keeps a genuine
/// `Aborted` failure on the failing op distinguishable from the sibling.
enum MultiOperationLeg {
    /// The op that actually failed, carrying its standalone gRPC status.
    Failed(Status),
    /// The non-failing sibling: code `Aborted`, message "Operation was
    /// aborted.", one `MultiOperationExecutionAborted` detail
    /// (proto failure/v1/message.proto; errors.go:69 @ v1.32.0).
    Aborted,
    /// A start leg that durably applied before the update leg failed:
    /// code OK, empty message, no details.
    Ok,
}

/// Assemble the top-level gRPC status: code = the FIRST op that actually
/// failed (`service.proto:117-118 @ v1.32.0`), message "Update-with-Start
/// could not be executed.", and ONE `MultiOperationExecutionFailure` detail
/// carrying one `OperationStatus` per op in request order, riding the encoded
/// `google.rpc.Status` trailer exactly like [`workflow_not_ready_status`]
/// (crate::grpc::errors, errors.rs:146).
fn multi_operation_execution_failure_status(legs: [MultiOperationLeg; 2]) -> Status {
    let top_code = legs
        .iter()
        .find_map(|leg| match leg {
            MultiOperationLeg::Failed(status) => Some(status.code()),
            _ => None,
        })
        // Unreachable by construction (every caller supplies a Failed leg);
        // Internal keeps the fallback honest rather than minting a fake OK.
        .unwrap_or(Code::Internal);

    let statuses = legs
        .iter()
        .map(|leg| match leg {
            MultiOperationLeg::Failed(status) => {
                errordetails_proto::multi_operation_execution_failure::OperationStatus {
                    code: status.code() as i32,
                    message: status.message().to_owned(),
                    // The failing op's own typed details (e.g. the
                    // WorkflowExecutionAlreadyStartedFailure Any) ride inside
                    // its encoded google.rpc.Status trailer; re-parent them
                    // onto the per-operation status (Req 4.2, 4.6).
                    details: RpcStatus::decode(status.details())
                        .map(|rpc_status| rpc_status.details)
                        .unwrap_or_default(),
                }
            }
            MultiOperationLeg::Aborted => {
                errordetails_proto::multi_operation_execution_failure::OperationStatus {
                    code: Code::Aborted as i32,
                    message: MULTI_OP_ABORTED.to_owned(),
                    details: vec![prost_types::Any {
                        type_url:
                            "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"
                                .to_owned(),
                        value: failure_proto::MultiOperationExecutionAborted {}.encode_to_vec(),
                    }],
                }
            }
            MultiOperationLeg::Ok => {
                errordetails_proto::multi_operation_execution_failure::OperationStatus {
                    code: Code::Ok as i32,
                    message: String::new(),
                    details: Vec::new(),
                }
            }
        })
        .collect();

    let failure_any = prost_types::Any {
        type_url: "type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure"
            .to_owned(),
        value: errordetails_proto::MultiOperationExecutionFailure { statuses }.encode_to_vec(),
    };
    let rpc_status = RpcStatus {
        code: top_code as i32,
        message: MULTI_OP_COULD_NOT_BE_EXECUTED.to_owned(),
        details: vec![failure_any],
    };
    Status::with_details_and_metadata(
        top_code,
        MULTI_OP_COULD_NOT_BE_EXECUTED,
        rpc_status.encode_to_vec().into(),
        MetadataMap::new(),
    )
}

/// Minimal `google.rpc.Status` mirror for the `grpc-status-details-bin`
/// trailer — same rationale as the mirror in `grpc/errors.rs:146` (no
/// temporal proto pulls `google/rpc/status.proto` into the build), but
/// carrying `prost_types::Any` details directly because per-operation details
/// are re-parented from the failing leg's own encoded status.
#[derive(Clone, PartialEq, ::prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        grpc::errors::proto_conversion_status, operator_service::ClusterInfo,
        translate::NamespaceDescription,
    };
    use proptest::prelude::*;
    use tokeira_kernel::{BasicKernel, Command, Kernel, LoadedRun, state::WorkflowVersioningInfo};
    use tokeira_proto::{
        history::history_event::Attributes as EventAttributes,
        public::temporal::api::{filter::v1 as filter, taskqueue::v1 as taskqueue},
    };
    use tokeira_types::RunKey;

    // google/uuid v1.6.0's `Validate` and `Parse` decide which forms are run
    // IDs; they differ only on a 38-character form without braces.
    #[test]
    fn run_ids_follow_google_uuid() {
        let canonical = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9";
        let expected = Uuid::parse_str(canonical).unwrap();
        for accepted in [
            canonical.to_owned(),
            canonical.to_uppercase(),
            format!("{{{canonical}}}"),
            format!("urn:uuid:{canonical}"),
            format!("URN:UUID:{canonical}"),
            canonical.replace('-', ""),
        ] {
            assert_eq!(
                command_run_id(&accepted),
                Some(RunId(expected)),
                "{accepted}"
            );
        }
        for refused in [
            "abc".to_owned(),
            format!("[{canonical}]"),
            format!("urn:uuix:{canonical}"),
            canonical.replace('-', "_"),
            format!("{}g", &canonical.replace('-', "")[..31]),
            format!("{}\u{0}", &canonical[..35]),
            "\u{e9}".repeat(18),
            format!("\u{e9}{}", &canonical[..34]),
            format!("{{{}}}", "\u{e9}".repeat(18)),
        ] {
            assert_eq!(command_run_id(&refused), None, "{refused:?}");
        }
        for parsed in [format!("[{canonical}]"), format!("x{canonical}y")] {
            assert_eq!(go_uuid(&parsed, GoUuid::Validate), None, "{parsed}");
            assert_eq!(go_uuid(&parsed, GoUuid::Parse), Some(expected), "{parsed}");
        }
        assert_eq!(
            go_uuid(&format!("{{{}}}", "\u{e9}".repeat(18)), GoUuid::Parse),
            None
        );
    }

    #[test]
    #[allow(deprecated)] // Both version representations are part of the setter responses.
    fn repeated_unversioned_routes_preserve_the_token_and_previous_version() {
        let conflict_token = ConflictToken::from_generation(7);
        let deployment = DeploymentView {
            namespace_id: NamespaceId::new(),
            name: DeploymentName("d".into()),
            create_time: OffsetDateTime::UNIX_EPOCH,
            routing_config: StoredRoutingConfig::default(),
            last_modifier_identity: "operator".into(),
            manager_identity: None,
            routing_config_update_state: RoutingConfigUpdateState::Completed,
            versions: Vec::new(),
            conflict_token,
        };
        let current =
            set_worker_deployment_current_version_response_from_edge(&SetCurrentOutcome {
                conflict_token,
                deployment: deployment.clone(),
                previous_current_version: None,
                previous_ramping_version: None,
            });
        assert_eq!(
            current.conflict_token,
            conflict_token_to_proto(conflict_token)
        );
        assert_eq!(current.previous_version, "__unversioned__");
        assert!(current.previous_deployment_version.is_none());
        for (percentage, previous) in [(0.0, ""), (10.0, "__unversioned__")] {
            let ramp =
                set_worker_deployment_ramping_version_response_from_edge(&SetRampingOutcome {
                    conflict_token,
                    deployment: deployment.clone(),
                    previous_ramping_version: None,
                    previous_ramping_percentage: percentage,
                });
            assert_eq!(ramp.conflict_token, current.conflict_token);
            assert_eq!(ramp.previous_version, previous);
            assert!(ramp.previous_deployment_version.is_none());
            assert_eq!(ramp.previous_percentage, percentage);
        }
    }

    #[test]
    fn synthetic_continued_as_new_omits_the_original_commands_annotations() {
        let event = tokeira_proto::history::HistoryEvent {
            event_type: enums::EventType::WorkflowExecutionCompleted as i32,
            user_metadata: Some(Default::default()),
            event_group_markers: vec![Default::default()],
            attributes: Some(tokeira_proto::history::history_event::Attributes::WorkflowExecutionCompletedEventAttributes(
                tokeira_proto::history::WorkflowExecutionCompletedEventAttributes {
                    new_execution_run_id: "successor".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let view = fake_continued_as_new_event(&event).unwrap();
        assert!(view.event_group_markers.is_empty());
        assert!(view.user_metadata.is_none());
    }

    #[test]
    fn timed_out_continued_as_new_view_carries_server_failure() {
        // Old clients see the same server-origin timeout as successors
        // (service/history/api/get_history_util.go:624-627;
        // common/failure/failure.go:36-46 @ v1.32.0).
        let event = tokeira_proto::history::HistoryEvent {
            event_type: enums::EventType::WorkflowExecutionTimedOut as i32,
            attributes: Some(tokeira_proto::history::history_event::Attributes::WorkflowExecutionTimedOutEventAttributes(
                tokeira_proto::history::WorkflowExecutionTimedOutEventAttributes {
                    new_execution_run_id: "successor".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let view = fake_continued_as_new_event(&event).unwrap();
        let Some(tokeira_proto::history::history_event::Attributes::WorkflowExecutionContinuedAsNewEventAttributes(attrs)) = view.attributes else {
            panic!("continued-as-new view");
        };
        assert_eq!(attrs.new_execution_run_id, "successor");
        assert_eq!(
            attrs.failure,
            Some(failure_proto::Failure {
                message: "workflow timeout".into(),
                source: "Server".into(),
                failure_info: Some(failure_proto::failure::FailureInfo::TimeoutFailureInfo(
                    failure_proto::TimeoutFailureInfo {
                        timeout_type: enums::TimeoutType::StartToClose as i32,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })
        );
    }

    #[test]
    fn heartbeat_wire_message_progress_is_independent_of_translated_commands() {
        let empty = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                force_create_new_workflow_task: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(empty.wire_completion_empty);
        let mut progress = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                force_create_new_workflow_task: true,
                messages: vec![
                    tokeira_proto::public::temporal::api::protocol::v1::Message {
                        id: "rejection".into(),
                        body: Some(prost_types::Any {
                            type_url: "type.googleapis.com/temporal.api.update.v1.Rejection".into(),
                            value: Vec::new(),
                        }),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(progress.commands.len(), 1);
        progress.commands.clear();
        assert!(!progress.wire_completion_empty);
    }

    fn assert_describe_original_time(original: Option<OffsetDateTime>) {
        let description = crate::translate::PendingWorkflowTaskDescription {
            original_scheduled_at: original,
            is_started: true,
            scheduled_at: OffsetDateTime::UNIX_EPOCH + time::Duration::hours(1),
            started_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::hours(2)),
            attempt: 1,
        };
        let response = pending_wft_to_proto(&description);
        assert_eq!(
            response.original_scheduled_time,
            Some(prost_types::Timestamp {
                seconds: original.map_or(-62_135_596_800, |at| at.unix_timestamp()),
                nanos: original.map_or(0, |at| at.nanosecond() as i32),
            })
        );
    }

    #[test]
    fn describe_pending_workflow_task_reports_original_time() {
        assert_describe_original_time(Some(
            OffsetDateTime::UNIX_EPOCH + time::Duration::nanoseconds(123_456_789),
        ));
    }

    #[test]
    fn describe_pending_workflow_task_reports_zero_for_absent_origin() {
        assert_describe_original_time(None);
    }

    #[test]
    fn proto_duration_conversion_caps_large_values() {
        let duration = prost_types::Duration {
            seconds: i64::MAX,
            nanos: i32::MAX,
        };
        assert_eq!(
            proto_duration_to_time(Some(&duration)),
            Some(time::Duration::seconds(3_153_600_000)),
        );
    }

    #[cfg(feature = "conformance")]
    static VISIBILITY_PAGE_SIZE_OVERRIDE_TEST_LOCK: std::sync::Mutex<()> =
        std::sync::Mutex::new(());

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn reset_point_describe_translation_preserves_every_field_and_order(
            raw_points in prop::collection::vec(
                (
                    "[a-z]{0,8}",
                    "[a-z]{0,8}",
                    any::<u128>(),
                    1i64..10_000,
                    0i64..10_000,
                    prop::option::of(10_001i64..20_000),
                    any::<bool>(),
                ),
                0..20,
            ),
        ) {
            // Feature: api-conformance-client-misc, Property 9: reset-point Describe translation
            let points: Vec<tokeira_kernel::state::AutoResetPoint> = raw_points
                .iter()
                .map(
                    |(
                        binary_checksum,
                        build_id,
                        run_id,
                        completed_event_id,
                        create_seconds,
                        expire_seconds,
                        resettable,
                    )| tokeira_kernel::state::AutoResetPoint {
                        binary_checksum: binary_checksum.clone(),
                        build_id: build_id.clone(),
                        run_id: RunId(Uuid::from_u128(*run_id)),
                        first_workflow_task_completed_id: *completed_event_id,
                        create_time: OffsetDateTime::from_unix_timestamp(*create_seconds)
                            .expect("generated timestamp"),
                        expire_time: expire_seconds.map(|seconds| {
                            OffsetDateTime::from_unix_timestamp(seconds)
                                .expect("generated timestamp")
                        }),
                        resettable: *resettable,
                    },
                )
                .collect();

            let translated = reset_points_to_proto(&points);
            prop_assert_eq!(translated.is_some(), !points.is_empty());
            if let Some(translated) = translated {
                prop_assert_eq!(translated.points.len(), points.len());
                for (actual, expected) in translated.points.iter().zip(&points) {
                    prop_assert_eq!(&actual.binary_checksum, &expected.binary_checksum);
                    prop_assert_eq!(&actual.build_id, &expected.build_id);
                    prop_assert_eq!(&actual.run_id, &expected.run_id.0.to_string());
                    prop_assert_eq!(
                        actual.first_workflow_task_completed_id,
                        expected.first_workflow_task_completed_id
                    );
                    prop_assert_eq!(
                        actual.create_time.as_ref(),
                        Some(&to_proto_timestamp(expected.create_time))
                    );
                    let expected_expire_time =
                        expected.expire_time.map(to_proto_timestamp);
                    prop_assert_eq!(
                        actual.expire_time.as_ref(),
                        expected_expire_time.as_ref()
                    );
                    prop_assert_eq!(actual.resettable, expected.resettable);
                }
            }
        }
    }

    fn generated_bands() -> impl Strategy<Value = tokeira_runtime::PriorityBacklogStats> {
        prop::collection::btree_map(1i32..=5, (0u16..100, 0u16..100, any::<bool>()), 0..=5)
            .prop_map(|bands| {
                bands
                    .into_iter()
                    .map(|(key, (adds, dispatches, limited))| {
                        (
                            key,
                            tokeira_runtime::BrokerBacklogStats {
                                add_rate: f32::from(adds) / 4.0,
                                dispatch_rate: f32::from(dispatches) / 4.0,
                                rate_limiting_active: limited,
                                ..Default::default()
                            },
                        )
                    })
                    .collect()
            })
    }

    proptest! {
        // Feature: v132-batch-operations-and-workers, Property 10: merging adds rates and ORs the flag
        // The same events contribute once through either describe response.
        #[test]
        fn property_merging_adds_rates_and_ors_the_flag(
            version in generated_bands(), source in generated_bands(),
        ) {
            let expected = |key: Option<i32>| {
                let mut result = (0.0, 0.0, false);
                for (&k, band) in version.iter().chain(&source) {
                    if key.is_none_or(|key| key == k) {
                        result.0 += band.add_rate;
                        result.1 += band.dispatch_rate;
                        result.2 |= band.rate_limiting_active;
                    }
                }
                result
            };
            let mut merged = version.clone();
            tokeira_runtime::merge_priority_stats(&mut merged, tokeira_runtime::unversioned_share(source.clone(), 0.0, false));
            let total = tokeira_runtime::aggregate_priority_stats(&merged);
            for key in version.keys().chain(source.keys()) {
                let stats = broker_backlog_stats_to_proto(merged[key]);
                prop_assert_eq!((stats.tasks_add_rate, stats.tasks_dispatch_rate, stats.rate_limiting_active), expected(Some(*key)));
            }
            let stats = task_queue_stats_to_proto(total.into());
            prop_assert_eq!((stats.tasks_add_rate, stats.tasks_dispatch_rate, stats.rate_limiting_active), expected(None));
            prop_assert_eq!(stats, broker_backlog_stats_to_proto(total));
        }

        // Feature: temporal-v1.32-compatibility, Property 15
        // The first priority fault stays at the activity's command position.
        #[test]
        fn schedule_activity_priority_checks_key_then_fairness(
            key in -1i32..=1, bytes in 62usize..=66, weight in -1i16..=1,
        ) {
            let priority = proto_common::Priority {
                priority_key: key,
                fairness_key: "é".repeat(bytes / 2) + &"a".repeat(bytes % 2),
                fairness_weight: f32::from(weight),
            };
            let attrs = command::ScheduleActivityTaskCommandAttributes {
                activity_id: "work".into(),
                activity_type: Some(proto_common::ActivityType { name: "work".into() }),
                task_queue: Some(taskqueue_proto::TaskQueue { name: "queue".into(), ..Default::default() }),
                start_to_close_timeout: Some(prost_types::Duration { seconds: 1, nanos: 0 }),
                priority: Some(priority.clone()),
                ..Default::default()
            };
            let command = proto_command_to_workflow_command(command::Command {
                attributes: Some(Attributes::ScheduleActivityTaskCommandAttributes(attrs)),
                ..Default::default()
            }, "default").unwrap();
            let expected = if key < 0 { Some("priority key can't be negative") }
                else if bytes > 64 { Some("fairness key length exceeds limit") }
                else if weight < 0 { Some("must be greater than zero") } else { None };
            match command {
                WorkflowCommand::InvalidDuration { cause, message, task_queue, .. } => {
                    prop_assert_eq!(cause, WorkflowTaskFailedCause::BadScheduleActivityAttributes);
                    prop_assert_eq!(task_queue, "queue");
                    prop_assert_eq!(message.strip_prefix("invalid priorities: "), expected);
                    prop_assert!(expected.is_some());
                }
                WorkflowCommand::ScheduleActivity { priority: Some(actual), .. } => {
                    prop_assert_eq!(expected, None);
                    prop_assert_eq!(priority_from_kernel(&actual), priority);
                }
                other => prop_assert!(false, "unexpected {other:?}"),
            }
        }

        // Feature: temporal-v1.32-compatibility, Property 13
        // Child names use inclusive byte limits, with workflow ID checked first.
        #[test]
        fn child_name_limits_use_utf8_bytes(id_len in 997usize..=1003, type_len in 997usize..=1003) {
            let name = |len: usize| "é".repeat(len / 2) + &"x".repeat(len % 2);
            let child = command::StartChildWorkflowExecutionCommandAttributes {
                workflow_id: name(id_len),
                workflow_type: Some(proto_common::WorkflowType { name: name(type_len) }),
                cron_schedule: "@every 3s".into(),
                ..Default::default()
            };
            let command = proto_command_to_workflow_command(command::Command {
                attributes: Some(Attributes::StartChildWorkflowExecutionCommandAttributes(child)),
                ..Default::default()
            }, "default").unwrap();
            let expected = if id_len > 1000 { Some("WorkflowId") }
                else if type_len > 1000 { Some("WorkflowType") } else { None };
            match command {
                WorkflowCommand::InvalidDuration { cause, message, .. } => {
                    prop_assert_eq!(cause, WorkflowTaskFailedCause::BadStartChildExecutionAttributes);
                    prop_assert_eq!(message.split_whitespace().next(), expected);
                }
                WorkflowCommand::StartChildWorkflow { .. } => prop_assert_eq!(expected, None),
                other => prop_assert!(false, "unexpected {other:?}"),
            }
        }

        // Feature: v132-batch-operations-and-workers, Property 11: refusals on partition names and worker-commands queues
        // A worker-commands partition fails before its task type or stats are checked.
        #[test]
        fn property_partition_and_worker_commands_refusals(
            base in "[a-zA-Z0-9_-]{1,12}(/[a-z0-9]+){0,2}",
            partition in prop::option::of(1i32..=i32::MAX),
            kind in 0i32..=4,
            task_type in 0i32..=3,
            enhanced in any::<bool>(),
            report_stats in any::<bool>(),
        ) {
            let name = partition.map_or_else(|| base.clone(), |n| format!("/_sys/{base}/{n}"));
            let queue = taskqueue::TaskQueue { name, kind, ..Default::default() };
            // An enhanced describe takes a whole normal queue only, whatever type it reports.
            let refused_by_enhanced = if partition.is_some() {
                Some("task queue name cannot start with reserved prefix /_sys/".to_owned())
            } else {
                match kind {
                    2 => Some("Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.".to_owned()),
                    3 => Some("Task Queue Partition invalid, use a different Task Queue or Task Queue Type".to_owned()),
                    _ => None,
                }
            };
            let expected = |ty: i32, stats: bool| {
                if kind == 3 {
                    if partition.is_some() {
                        return Some(format!("worker-commands partitions cannot have non-zero partition ID. base name: {base}"));
                    }
                    if ty != 3 {
                        let short = if ty == 2 { "Activity" } else { "Workflow" };
                        return Some(format!("worker-commands partitions must have nexus task type, got: {short}. base name: {base}"));
                    }
                }
                (stats && partition.is_some()).then(|| "DescribeTaskQueue stats are only supported for the root partition".to_owned())
            };
            let workflow = poll_request_to_edge(workflowservice::PollWorkflowTaskQueueRequest {
                task_queue: Some(queue.clone()), ..Default::default()
            });
            let activity = poll_activity_request_to_edge(workflowservice::PollActivityTaskQueueRequest {
                task_queue: Some(queue.clone()), ..Default::default()
            });
            let nexus = crate::translate::nexus::poll_request_to_edge(workflowservice::PollNexusTaskQueueRequest {
                task_queue: Some(queue.clone()), namespace: "ns".into(), ..Default::default()
            });
            let describe = describe_task_queue_request_to_edge(workflowservice::DescribeTaskQueueRequest {
                task_queue: Some(queue), task_queue_type: task_type, report_stats,
                api_mode: if enhanced { enums::DescribeTaskQueueMode::Enhanced as i32 } else { 0 },
                ..Default::default()
            });
            prop_assert_eq!(workflow.err().map(|e| e.to_string()), expected(1, false));
            prop_assert_eq!(activity.err().map(|e| e.to_string()), expected(2, false));
            prop_assert_eq!(nexus.err().map(|e| e.to_string()), expected(3, false));
            prop_assert_eq!(
                describe.err().map(|e| e.to_string()),
                if enhanced { refused_by_enhanced } else { expected(task_type, report_stats) }
            );
        }
    }

    // The name comes first, then the sticky kind, then what no partition can be
    // (service/frontend/workflow_handler.go:3364-3396 and
    // common/tqid/task_queue_id.go:167-199 @ v1.32.0).
    #[test]
    fn enhanced_describe_checks_the_name_before_the_kind() {
        let queue = |name: &str, kind: enums::TaskQueueKind, normal_name: &str| {
            Some(taskqueue::TaskQueue {
                name: name.to_owned(),
                kind: kind as i32,
                normal_name: normal_name.to_owned(),
            })
        };
        let sticky = "Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.";
        let invalid = "Task Queue Partition invalid, use a different Task Queue or Task Queue Type";
        let reserved = "task queue name cannot start with reserved prefix /_sys/";
        let too_long = "taskQueue length exceeds limit";
        let long = "q".repeat(1001);
        for (task_queue, expected) in [
            (None, Some("taskQueue is not set")),
            (
                queue("", enums::TaskQueueKind::Sticky, "q"),
                Some("missing task queue name"),
            ),
            (
                queue(&long, enums::TaskQueueKind::Sticky, "q"),
                Some(too_long),
            ),
            (
                queue("/_sys/q/1", enums::TaskQueueKind::Sticky, "q"),
                Some(reserved),
            ),
            (
                queue("/_sys/q/0", enums::TaskQueueKind::Normal, ""),
                Some(reserved),
            ),
            (
                queue("s", enums::TaskQueueKind::Sticky, &long),
                Some(too_long),
            ),
            (queue("s", enums::TaskQueueKind::Sticky, ""), Some(sticky)),
            (queue("s", enums::TaskQueueKind::Sticky, "q"), Some(sticky)),
            (
                queue("q", enums::TaskQueueKind::Normal, "other"),
                Some(invalid),
            ),
            (
                queue("q", enums::TaskQueueKind::WorkerCommands, ""),
                Some(invalid),
            ),
            (queue("q", enums::TaskQueueKind::Unspecified, ""), None),
            (queue("q", enums::TaskQueueKind::Normal, ""), None),
            // Only a start refuses this internal name.
            (
                queue("temporal-sys-per-ns-tq", enums::TaskQueueKind::Normal, ""),
                None,
            ),
        ] {
            let error =
                describe_task_queue_request_to_edge(workflowservice::DescribeTaskQueueRequest {
                    task_queue: task_queue.clone(),
                    api_mode: enums::DescribeTaskQueueMode::Enhanced as i32,
                    ..Default::default()
                })
                .err();
            assert_eq!(
                error.map(|error| error.to_string()).as_deref(),
                expected,
                "{task_queue:?}"
            );
        }
    }

    // The limit on build IDs comes after the name and before the kind, in both
    // modes (service/frontend/workflow_handler.go:3364-3396 @ v1.32.0).
    #[test]
    fn describe_limits_the_build_ids_of_a_reachability_request() {
        let limit =
            "Too many build ids queried at once with ReportTaskReachability==true, limit: 5";
        let reserved = "task queue name cannot start with reserved prefix /_sys/";
        let stats = "DescribeTaskQueue stats are only supported for the root partition";
        let long = "q".repeat(1001);
        let six = ["a", "b", "c", "d", "e", "f"].as_slice();
        let five = &six[..5];
        for (name, kind, build_ids, reachability, default, enhanced) in [
            ("q", 1, six, true, Some(limit), Some(limit)),
            ("q", 1, ["a"; 6].as_slice(), true, Some(limit), Some(limit)),
            ("q", 1, five, true, None, None),
            ("q", 1, six, false, None, None),
            ("sticky", 2, six, true, Some(limit), Some(limit)),
            ("commands", 3, six, true, Some(limit), Some(limit)),
            ("/_sys/q/1", 1, six, true, Some(limit), Some(reserved)),
            ("/_sys/q/1", 1, five, true, Some(stats), Some(reserved)),
            (
                "",
                1,
                six,
                true,
                Some("missing task queue name"),
                Some("missing task queue name"),
            ),
            (
                &long,
                1,
                six,
                true,
                Some("taskQueue length exceeds limit"),
                Some("taskQueue length exceeds limit"),
            ),
        ] {
            for (api_mode, expected) in [
                (enums::DescribeTaskQueueMode::Unspecified, default),
                (enums::DescribeTaskQueueMode::Enhanced, enhanced),
            ] {
                let error = describe_task_queue_request_to_edge(
                    workflowservice::DescribeTaskQueueRequest {
                        task_queue: Some(taskqueue::TaskQueue {
                            name: name.to_owned(),
                            kind,
                            ..Default::default()
                        }),
                        api_mode: api_mode as i32,
                        report_stats: true,
                        report_task_reachability: reachability,
                        // The unversioned queue isn't a build ID.
                        versions: Some(taskqueue::TaskQueueVersionSelection {
                            build_ids: build_ids.iter().map(ToString::to_string).collect(),
                            unversioned: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .err();
                assert_eq!(
                    error.map(|error| error.to_string()).as_deref(),
                    expected,
                    "{name} {kind} {build_ids:?} {reachability} {api_mode:?}"
                );
            }
        }
        let unset = describe_task_queue_request_to_edge(Default::default()).unwrap_err();
        assert_eq!(unset.to_string(), "taskQueue is not set");
    }

    #[test]
    fn ramping_versions_share_rates_and_keep_the_limit_flag() {
        let source = BTreeMap::from([(
            2,
            tokeira_runtime::BrokerBacklogStats {
                count: 5,
                add_rate: 10.0,
                dispatch_rate: 5.0,
                rate_limiting_active: true,
                ..Default::default()
            },
        )]);
        for (ramping, expected) in [(false, (4, 7.0, 3.5)), (true, (2, 3.0, 1.5))] {
            let bands = tokeira_runtime::unversioned_share(source.clone(), 30.0, ramping);
            let band = bands[&2];
            assert_eq!((band.count, band.add_rate, band.dispatch_rate), expected);
            assert!(band.rate_limiting_active);
        }
    }

    #[test]
    fn poller_group_id_does_not_change_poll_routing() {
        let queue = Some(taskqueue::TaskQueue {
            name: "queue".to_owned(),
            ..Default::default()
        });
        let mut workflow = workflowservice::PollWorkflowTaskQueueRequest {
            task_queue: queue.clone(),
            ..Default::default()
        };
        let mut activity = workflowservice::PollActivityTaskQueueRequest {
            task_queue: queue.clone(),
            ..Default::default()
        };
        let mut nexus = workflowservice::PollNexusTaskQueueRequest {
            namespace: "ns".into(),
            task_queue: queue,
            ..Default::default()
        };
        let workflow_default = poll_request_to_edge(workflow.clone()).unwrap();
        let activity_default = poll_activity_request_to_edge(activity.clone()).unwrap();
        let nexus_default = crate::translate::nexus::poll_request_to_edge(nexus.clone()).unwrap();
        workflow.poller_group_id = "unknown".into();
        activity.poller_group_id = "unknown".into();
        nexus.poller_group_id = "unknown".into();
        assert_eq!(poll_request_to_edge(workflow).unwrap(), workflow_default);
        assert_eq!(
            poll_activity_request_to_edge(activity).unwrap(),
            activity_default
        );
        assert_eq!(
            crate::translate::nexus::poll_request_to_edge(nexus).unwrap(),
            nexus_default
        );
    }

    #[test]
    fn describe_task_queue_preserves_the_matching_type_for_versioning() {
        for (wire, expected) in [
            (
                enums::TaskQueueType::Unspecified,
                DeploymentTaskQueueType::Workflow,
            ),
            (
                enums::TaskQueueType::Workflow,
                DeploymentTaskQueueType::Workflow,
            ),
            (
                enums::TaskQueueType::Activity,
                DeploymentTaskQueueType::Activity,
            ),
            (enums::TaskQueueType::Nexus, DeploymentTaskQueueType::Nexus),
        ] {
            let request = workflowservice::DescribeTaskQueueRequest {
                task_queue: Some(taskqueue_proto::TaskQueue {
                    name: "same".into(),
                    ..Default::default()
                }),
                task_queue_type: wire as i32,
                ..Default::default()
            };
            assert_eq!(
                describe_task_queue_request_to_edge(request)
                    .unwrap()
                    .task_queue_type,
                expected
            );
        }
    }

    #[test]
    fn describe_task_queue_projects_single_default_priority_band() {
        let response = describe_task_queue_response_to_proto(EdgeDescribeTaskQueueResponse {
            pollers: Vec::new(),
            backlog_count_hint: None,
            config: Default::default(),
            versioning_info: None,
            stats: Some(crate::translate::TaskQueueStatsDto {
                approximate_backlog_count: 7,
                approximate_backlog_age: std::time::Duration::from_secs(2),
                tasks_add_rate: 1.5,
                tasks_dispatch_rate: 0.5,
                rate_limiting_active: true,
            }),
            stats_by_priority_key: BTreeMap::from([(
                3,
                crate::translate::TaskQueueStatsDto {
                    approximate_backlog_count: 7,
                    approximate_backlog_age: std::time::Duration::from_secs(2),
                    tasks_add_rate: 1.5,
                    tasks_dispatch_rate: 0.5,
                    rate_limiting_active: true,
                },
            )]),
            versions_info: None,
        });

        assert_eq!(
            response
                .stats_by_priority_key
                .get(&3)
                .expect("default priority band")
                .approximate_backlog_count,
            7
        );
        let stats = response.stats.expect("aggregate stats");
        assert_eq!(stats.approximate_backlog_count, 7);
        assert_eq!(stats.tasks_add_rate, 1.5);
        assert_eq!(stats.tasks_dispatch_rate, 0.5);
        assert!(stats.rate_limiting_active);
        assert_eq!(response.stats_by_priority_key[&3].tasks_add_rate, 1.5);
        assert_eq!(response.stats_by_priority_key[&3].tasks_dispatch_rate, 0.5);
        assert!(response.stats_by_priority_key[&3].rate_limiting_active);
    }

    #[test]
    fn count_requests_preserve_the_whole_query() {
        for query in [
            "ActivityType = 'Payment' GROUP BY ExecutionStatus",
            "  WorkflowType = 'a GROUP BY b' GROUP BY TemporalNamespaceDivision  ",
            "GROUP BY ExecutionStatus, WorkflowType",
        ] {
            let workflow = count_request_to_edge(workflowservice::CountWorkflowExecutionsRequest {
                namespace: "default".into(),
                query: query.into(),
            })
            .unwrap();
            let activity =
                count_activity_request_to_edge(workflowservice::CountActivityExecutionsRequest {
                    namespace: "default".into(),
                    query: query.into(),
                })
                .unwrap();
            assert_eq!(workflow.query.as_deref(), Some(query));
            assert_eq!(activity.query.as_deref(), Some(query));
        }
    }

    #[test]
    fn workflow_count_preserves_the_empty_division_keyword() {
        let response = count_response_to_proto(CountWorkflowExecutionsResponse {
            total_count: 6,
            groups: vec![tokeira_projection::GroupCount {
                value: String::new(),
                count: 6,
            }],
        });
        assert_eq!(response.count, 6);
        assert_eq!(response.groups[0].count, 6);
        assert_eq!(response.groups[0].group_values.len(), 1);
        assert_eq!(
            search_attr_payload_to_domain(&response.groups[0].group_values[0]).unwrap(),
            tokeira_types::SearchAttrValue::Keyword(String::new())
        );
    }

    #[test]
    fn activity_count_group_value_is_decodable_keyword_payload() {
        let response = count_activity_response_to_proto(CountActivityExecutionsResponse {
            total_count: 3,
            groups: vec![tokeira_projection::GroupCount {
                value: "Running".to_owned(),
                count: 3,
            }],
        });

        let payload = &response.groups[0].group_values[0];
        assert_eq!(
            search_attr_payload_to_domain(payload).expect("decodable group value"),
            tokeira_types::SearchAttrValue::Keyword("Running".to_owned())
        );
    }

    #[test]
    fn execution_config_preserves_start_user_metadata() {
        let summary = tokeira_types::Payload {
            data: b"summary".to_vec(),
            metadata: [("encoding".to_owned(), b"binary/plain".to_vec())]
                .into_iter()
                .collect(),
            external_payloads: Vec::new(),
        };
        let details = tokeira_types::Payload {
            data: b"details".to_vec(),
            metadata: [("encoding".to_owned(), b"binary/plain".to_vec())]
                .into_iter()
                .collect(),
            external_payloads: Vec::new(),
        };
        let config = crate::translate::ExecutionConfigDescription {
            task_queue: "queue".to_owned(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            default_workflow_task_timeout: time::Duration::seconds(10),
            user_metadata: Some(crate::translate::UserMetadata {
                summary: Some(summary.clone()),
                details: Some(details.clone()),
            }),
        };

        let proto = execution_config_to_proto(&config);
        let metadata = proto.user_metadata.expect("metadata must be present");
        assert_eq!(metadata.summary, Some(payload_from_domain(&summary)));
        assert_eq!(metadata.details, Some(payload_from_domain(&details)));
    }

    #[test]
    fn continue_as_new_preserves_unset_timeouts_for_the_runtime() {
        let zero = Some(prost_types::Duration::default());
        let explicit = time::Duration::seconds(10);
        let ten = Some(to_proto_duration(explicit));
        for (wire_run, wire_task, run, task) in [
            (None, None, None, time::Duration::ZERO),
            (zero, zero, None, time::Duration::ZERO),
            (ten, None, Some(explicit), time::Duration::ZERO),
            (None, ten, None, explicit),
        ] {
            let command = command::Command {
                attributes: Some(
                    command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                        command::ContinueAsNewWorkflowExecutionCommandAttributes {
                            workflow_run_timeout: wire_run,
                            workflow_task_timeout: wire_task,
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            };
            let WorkflowCommand::ContinueAsNew {
                workflow_run_timeout,
                workflow_task_timeout,
                ..
            } = proto_command_to_workflow_command(command, "default").unwrap()
            else {
                panic!("expected continue-as-new");
            };
            assert_eq!((workflow_run_timeout, workflow_task_timeout), (run, task));
        }
    }

    #[test]
    fn workflow_timeout_zero_maps_to_unlimited() {
        assert_eq!(
            workflow_timeout_to_time(Some(&prost_types::Duration {
                seconds: 0,
                nanos: 0
            })),
            None
        );
        assert_eq!(workflow_timeout_to_time(None), None);
        assert_eq!(
            workflow_timeout_to_time(Some(&prost_types::Duration {
                seconds: 60,
                nanos: 0
            })),
            Some(time::Duration::seconds(60))
        );
    }

    #[test]
    fn backing_off_nexus_operation_surfaces_attempt_state_and_failure() {
        let failure = failure_proto::Failure {
            message: "upstream timeout".into(),
            failure_info: Some(
                failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(
                    failure_proto::NexusHandlerFailureInfo {
                        r#type: "UPSTREAM_TIMEOUT".into(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let scheduled = time::OffsetDateTime::UNIX_EPOCH;
        let next = scheduled + time::Duration::milliseconds(9850);
        let mut op = crate::translate::PendingNexusOperationDescription {
            blocked: None,
            last_attempt_complete_time: Some(scheduled + time::Duration::seconds(9)),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            scheduled_time: scheduled,
            scheduled_event_id: 5,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            started: false,
            operation_token: None,
            attempt: 1,
            last_attempt_failure: Some(tokeira_proto::conversions::common::failure_to_payload(
                &failure,
            )),
            next_attempt_at: Some(next),
            cancellation: None,
        };
        let info = pending_nexus_operation_to_proto(&op);
        assert_eq!(
            info.state,
            enums::PendingNexusOperationState::BackingOff as i32
        );
        assert_eq!(info.attempt, 1);
        assert_eq!(
            info.last_attempt_complete_time,
            Some(to_proto_timestamp(scheduled + time::Duration::seconds(9)))
        );
        assert_eq!(info.last_attempt_failure, Some(failure));
        assert_eq!(
            info.next_attempt_schedule_time,
            Some(to_proto_timestamp(next))
        );
        op.next_attempt_at = None;
        let retry = pending_nexus_operation_to_proto(&op);
        assert_eq!(
            retry.state,
            enums::PendingNexusOperationState::Scheduled as i32
        );
        assert_eq!(retry.last_attempt_failure, info.last_attempt_failure);
        assert_eq!(
            retry.last_attempt_complete_time,
            info.last_attempt_complete_time
        );
        for reason in [
            crate::translate::BREAKER_OPEN,
            crate::translate::ENDPOINT_MISSING,
        ] {
            op.blocked = Some(reason);
            let blocked = pending_nexus_operation_to_proto(&op);
            assert_eq!(
                blocked.state,
                enums::PendingNexusOperationState::Blocked as i32
            );
            assert_eq!(blocked.blocked_reason, reason);
            assert_eq!(blocked.attempt, info.attempt);
        }
        op.started = true;
        op.last_attempt_failure = None;
        let started = pending_nexus_operation_to_proto(&op);
        assert_eq!(
            started.state,
            enums::PendingNexusOperationState::Started as i32
        );
        assert!(started.blocked_reason.is_empty());
        assert!(started.last_attempt_failure.is_none());
        assert_eq!(
            started.last_attempt_complete_time,
            info.last_attempt_complete_time
        );
        op.last_attempt_complete_time = None;
        op.next_attempt_at = Some(next);
        assert_eq!(
            pending_nexus_operation_to_proto(&op).last_attempt_complete_time,
            None
        );
    }

    #[test]
    fn breaker_reports_only_scheduled_cancellations() {
        let mut op = crate::translate::PendingNexusOperationDescription {
            blocked: None,
            last_attempt_complete_time: None,
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            scheduled_time: time::OffsetDateTime::UNIX_EPOCH,
            scheduled_event_id: 5,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            started: true,
            operation_token: Some("token".into()),
            attempt: 1,
            last_attempt_failure: None,
            next_attempt_at: None,
            cancellation: Some(crate::translate::NexusOperationCancellationDescription {
                blocked: None,
                requested_time: None,
                state: tokeira_kernel::NexusOperationCancellationState::Scheduled,
                attempt: 0,
                last_attempt_complete_time: None,
                last_attempt_failure: None,
                next_attempt_at: None,
            }),
        };
        let scheduled = pending_nexus_operation_to_proto(&op)
            .cancellation_info
            .unwrap();
        assert_eq!(
            scheduled.state,
            enums::NexusOperationCancellationState::Scheduled as i32
        );
        assert!(scheduled.blocked_reason.is_empty());
        for reason in [
            crate::translate::BREAKER_OPEN,
            crate::translate::ENDPOINT_MISSING,
        ] {
            op.cancellation.as_mut().unwrap().blocked = Some(reason);
            let blocked = pending_nexus_operation_to_proto(&op)
                .cancellation_info
                .unwrap();
            assert_eq!(
                blocked.state,
                enums::NexusOperationCancellationState::Blocked as i32
            );
            assert_eq!(blocked.blocked_reason, reason);
        }
        op.cancellation.as_mut().unwrap().state =
            tokeira_kernel::NexusOperationCancellationState::BackingOff;
        let retry = pending_nexus_operation_to_proto(&op)
            .cancellation_info
            .unwrap();
        assert_eq!(
            retry.state,
            enums::NexusOperationCancellationState::BackingOff as i32
        );
        assert!(retry.blocked_reason.is_empty());
    }

    #[test]
    fn backing_off_completion_callback_surfaces_attempt_state_and_failure() {
        let next_attempt =
            time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
        let callback = KernelCompletionCallback {
            spec: KernelCallbackSpec::Nexus {
                url: "temporal://system".to_string(),
                header: std::collections::BTreeMap::new(),
            },
            links: Vec::new(),
            trigger: KernelCallbackTrigger::WorkflowClosed,
            registration_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            state: KernelCallbackState::BackingOff,
            attempt: 2,
            last_attempt_failure: Some(tokeira_types::Payload {
                data: b"delivery refused".to_vec(),
                metadata: std::collections::BTreeMap::new(),
                external_payloads: Vec::new(),
            }),
            last_attempt_complete_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            next_attempt_at: Some(next_attempt),
        };

        let info = workflow_callback_info_to_proto(&callback);
        let blocked = workflow_callback_info_to_proto(&KernelCompletionCallback {
            state: KernelCallbackState::Blocked,
            ..callback.clone()
        });
        assert_eq!(blocked.state, enums::CallbackState::Blocked as i32);
        assert_eq!(
            blocked.blocked_reason,
            "The callback waits for the upgrade, because an older node would alter or refuse it."
        );
        assert_eq!(blocked.next_attempt_schedule_time, None);
        assert_eq!(blocked.attempt, info.attempt);
        assert_eq!(blocked.last_attempt_failure, info.last_attempt_failure);
        assert_eq!(
            blocked.last_attempt_complete_time,
            info.last_attempt_complete_time
        );
        let scheduled = KernelCompletionCallback {
            state: KernelCallbackState::Scheduled,
            next_attempt_at: None,
            ..callback
        };
        let scheduled = workflow_callback_info_to_proto(&scheduled);
        assert_eq!(scheduled.state, enums::CallbackState::Scheduled as i32);
        assert!(scheduled.blocked_reason.is_empty());
        assert!(info.blocked_reason.is_empty());

        assert_eq!(info.state, enums::CallbackState::BackingOff as i32);
        assert_eq!(info.attempt, 2);
        assert!(
            info.last_attempt_complete_time.is_some(),
            "a completed delivery attempt surfaces its completion time"
        );
        assert!(
            info.last_attempt_failure.is_some(),
            "a recorded delivery failure is surfaced"
        );
        assert!(
            info.next_attempt_schedule_time.is_some(),
            "a backing-off callback surfaces its next retry time"
        );
    }

    /// A succeeded callback surfaces the terminal state and carries no failure / no pending
    /// retry, even though the attempt counter is non-zero.
    #[test]
    fn succeeded_completion_callback_surfaces_terminal_state() {
        let callback = KernelCompletionCallback {
            spec: KernelCallbackSpec::Nexus {
                url: "temporal://system".to_string(),
                header: std::collections::BTreeMap::new(),
            },
            links: Vec::new(),
            trigger: KernelCallbackTrigger::WorkflowClosed,
            registration_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            state: KernelCallbackState::Succeeded,
            attempt: 1,
            last_attempt_failure: None,
            last_attempt_complete_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            next_attempt_at: None,
        };

        let info = workflow_callback_info_to_proto(&callback);

        assert_eq!(info.state, enums::CallbackState::Succeeded as i32);
        assert_eq!(info.attempt, 1);
        assert!(info.last_attempt_complete_time.is_some());
        assert!(info.last_attempt_failure.is_none());
        assert!(info.next_attempt_schedule_time.is_none());
    }

    /// The six kernel callback states map 1:1 to the wire enum, in the v1.32.0 order
    /// (`enums::CallbackState`): Standby=1, Scheduled=2, BackingOff=3, Failed=4,
    /// Succeeded=5, Blocked=6.
    #[test]
    fn callback_state_maps_one_to_one() {
        use enums::CallbackState as P;
        let cases = [
            (KernelCallbackState::Standby, P::Standby),
            (KernelCallbackState::Scheduled, P::Scheduled),
            (KernelCallbackState::BackingOff, P::BackingOff),
            (KernelCallbackState::Failed, P::Failed),
            (KernelCallbackState::Succeeded, P::Succeeded),
            (KernelCallbackState::Blocked, P::Blocked),
        ];
        for (kernel, proto) in cases {
            assert_eq!(kernel_callback_state_to_proto(&kernel), proto);
        }
    }

    /// api-conformance-task-queue Property 3: `ListTaskQueuePartitions` validates the
    /// namespace, task queue, and kind enum before any runtime lookup; all failures are
    /// `INVALID_ARGUMENT` (the conversion error → [`proto_conversion_status`]).
    #[test]
    fn list_task_queue_partitions_validates_before_lookup() {
        fn req(
            namespace: &str,
            task_queue: Option<(&str, i32)>,
        ) -> workflowservice::ListTaskQueuePartitionsRequest {
            workflowservice::ListTaskQueuePartitionsRequest {
                namespace: namespace.to_string(),
                task_queue: task_queue.map(|(name, kind)| taskqueue_proto::TaskQueue {
                    name: name.to_string(),
                    kind,
                    ..Default::default()
                }),
            }
        }

        let normal = enums::TaskQueueKind::Normal as i32;
        // Empty namespace, absent task queue, empty name, and an unrecognized kind all reject.
        assert!(list_task_queue_partitions_request_to_edge(req("", Some(("q", normal)))).is_err());
        assert!(list_task_queue_partitions_request_to_edge(req("ns", None)).is_err());
        assert!(list_task_queue_partitions_request_to_edge(req("ns", Some(("", normal)))).is_err());
        assert!(
            list_task_queue_partitions_request_to_edge(req("ns", Some(("q", 9_999)))).is_err(),
            "an unrecognized task-queue kind enum is rejected"
        );

        // NORMAL and STICKY are both accepted; the queue name is carried through.
        let ok = list_task_queue_partitions_request_to_edge(req("ns", Some(("q", normal))))
            .expect("a valid request converts");
        assert_eq!(ok.namespace, "ns");
        assert_eq!(ok.task_queue, "q");
        assert!(
            list_task_queue_partitions_request_to_edge(req(
                "ns",
                Some(("q", enums::TaskQueueKind::Sticky as i32))
            ))
            .is_ok()
        );
    }

    /// api-conformance-workflow-options: the `update_mask` is validated and reduced to
    /// independent versioning and Priority changes. An empty mask is a no-op; a
    /// half-masked deprecated versioning sub-field and a missing execution reject.
    #[test]
    fn update_workflow_execution_options_request_validation() {
        use tokeira_proto::public::temporal::api::{
            common::v1 as common, deployment::v1 as deployment, workflow::v1 as workflow,
        };
        fn req(
            options: Option<workflow::WorkflowExecutionOptions>,
            paths: &[&str],
            workflow_id: &str,
        ) -> workflowservice::UpdateWorkflowExecutionOptionsRequest {
            workflowservice::UpdateWorkflowExecutionOptionsRequest {
                namespace: "ns".to_string(),
                workflow_execution: (!workflow_id.is_empty()).then(|| common::WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: String::new(),
                }),
                // The call requires the options to be present; absent ones
                // read as empty in the reduction under test.
                workflow_execution_options: Some(options.unwrap_or_default()),
                update_mask: Some(prost_types::FieldMask {
                    paths: paths.iter().map(|p| p.to_string()).collect(),
                }),
                identity: "id".to_string(),
            }
        }

        // A missing execution rejects.
        assert!(
            update_workflow_execution_options_request_to_edge(req(
                None,
                &["versioning_override"],
                ""
            ))
            .is_err()
        );
        // The call requires the mask and the options to be present
        // (service/frontend/workflow_handler.go:7082-7088 @ v1.32.0); the
        // reduction a batch or a reset shares reads an absent one as empty.
        let bare = || workflowservice::UpdateWorkflowExecutionOptionsRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(common::WorkflowExecution {
                workflow_id: "w".to_string(),
                run_id: String::new(),
            }),
            workflow_execution_options: None,
            update_mask: None,
            identity: String::new(),
        };
        assert!(update_workflow_execution_options_request_to_edge(bare()).is_err());
        assert!(matches!(
            workflow_execution_options_change(None, None).versioning_override,
            VersioningOverrideChange::Unchanged
        ));
        let no_op = update_workflow_execution_options_request_to_edge(req(
            Some(workflow::WorkflowExecutionOptions::default()),
            &[],
            "w",
        ))
        .expect("v1.32.0 treats an empty mask as a successful no-op");
        assert!(matches!(
            no_op.versioning_override,
            VersioningOverrideChange::Unchanged
        ));
        let priority_clear =
            update_workflow_execution_options_request_to_edge(req(None, &["priority"], "w"))
                .expect("whole Priority may be cleared");
        assert_eq!(priority_clear.priority, PriorityChange::Replace(None));
        let priority_set = update_workflow_execution_options_request_to_edge(req(
            Some(workflow::WorkflowExecutionOptions {
                priority: Some(common::Priority {
                    priority_key: 1,
                    fairness_key: "tenant".to_string(),
                    fairness_weight: 2.0,
                }),
                ..Default::default()
            }),
            &["priority"],
            "w",
        ))
        .expect("whole Priority may be replaced");
        assert_eq!(
            priority_set.priority,
            PriorityChange::Replace(Some(EdgePriority {
                priority_key: 1,
                fairness_key: "tenant".to_string(),
                fairness_weight: 2.0,
            }))
        );
        let nested = update_workflow_execution_options_request_to_edge(req(
            Some(workflow::WorkflowExecutionOptions {
                priority: Some(common::Priority {
                    priority_key: 2,
                    fairness_key: "ignored".to_string(),
                    fairness_weight: 4.0,
                }),
                ..Default::default()
            }),
            &["priority.priority_key", "priority.fairness_weight"],
            "w",
        ))
        .expect("Priority sub-fields merge independently");
        assert_eq!(
            nested.priority,
            PriorityChange::Patch {
                priority_key: Some(2),
                fairness_key: None,
                fairness_weight: Some(4.0),
            }
        );
        // The merge's fault travels with the request: history reports it
        // once the workflow is found running
        // (service/history/api/updateworkflowoptions/api.go:89-92, 209-223
        // @ v1.32.0).
        let half = update_workflow_execution_options_request_to_edge(req(
            None,
            &["versioning_override.behavior"],
            "w",
        ))
        .expect("the merge's fault is history's to report");
        assert_eq!(
            half.merge_fault.as_deref(),
            Some(
                "error applying update_options: versioning_override fields must be updated together"
            ),
            "deprecated versioning_override sub-fields must be masked together"
        );
        assert_eq!(
            half.versioning_override,
            VersioningOverrideChange::Unchanged
        );

        // A masked Pinned override → Set; a masked-but-absent override → Clear.
        let pinned = workflow::WorkflowExecutionOptions {
            versioning_override: Some(workflow::VersioningOverride {
                behavior: enums::VersioningBehavior::Pinned as i32,
                deployment: Some(deployment::Deployment {
                    series_name: "series".to_string(),
                    build_id: "build".to_string(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let edge = update_workflow_execution_options_request_to_edge(req(
            Some(pinned),
            &["versioning_override"],
            "w",
        ))
        .expect("valid Pinned set");
        assert_eq!(
            edge.versioning_override,
            VersioningOverrideChange::SetAndRecord(VersioningOverride::PinnedDeployment {
                deployment_series: "series".to_string(),
                build_id: "build".to_string(),
            })
        );
        let edge = update_workflow_execution_options_request_to_edge(req(
            None,
            &["versioning_override"],
            "w",
        ))
        .expect("valid clear");
        assert_eq!(edge.versioning_override, VersioningOverrideChange::Clear);

        // Response projection echoes the post-update override.
        let proto = update_workflow_execution_options_response_to_proto(
            EdgeUpdateWorkflowExecutionOptionsResponse {
                versioning_override: Some(VersioningOverride::AutoUpgrade),
                priority: None,
            },
            None,
        );
        assert!(
            proto
                .workflow_execution_options
                .and_then(|options| options.versioning_override)
                .is_some()
        );
    }

    #[test]
    fn activity_status_keyword_maps_to_wire_enum() {
        use enums::ActivityExecutionStatus as P;
        // Collapsed non-terminal -> RUNNING; terminals 1:1; unknown -> UNSPECIFIED.
        assert_eq!(activity_status_to_proto("Running"), P::Running as i32);
        assert_eq!(activity_status_to_proto("Paused"), P::Paused as i32);
        assert_eq!(activity_status_to_proto("Completed"), P::Completed as i32);
        assert_eq!(activity_status_to_proto("Failed"), P::Failed as i32);
        assert_eq!(activity_status_to_proto("Canceled"), P::Canceled as i32);
        assert_eq!(activity_status_to_proto("Terminated"), P::Terminated as i32);
        assert_eq!(activity_status_to_proto("TimedOut"), P::TimedOut as i32);
        assert_eq!(activity_status_to_proto("nonsense"), P::Unspecified as i32);
    }

    #[test]
    fn activity_summary_translates_to_list_info() {
        let schedule = time::OffsetDateTime::from_unix_timestamp(100).unwrap();
        let close = time::OffsetDateTime::from_unix_timestamp(160).unwrap();
        let summary = ActivityExecutionSummary {
            namespace: "ns".to_string(),
            activity_id: "act-1".to_string(),
            run_id: RunId(Uuid::from_u128(9)),
            activity_type: "MyActivity".to_string(),
            task_queue: "tq".to_string(),
            status_keyword: "Completed".to_string(),
            schedule_time: Some(schedule),
            execution_time: Some(schedule + time::Duration::seconds(5)),
            close_time: Some(close),
            state_transition_count: 7,
            state_size_bytes: 0,
            execution_duration: None,
            search_attributes: Default::default(),
        };
        let info = activity_execution_list_info_from_summary(summary);
        assert_eq!(info.execution_time.unwrap().seconds, 105);
        assert_eq!(info.activity_id, "act-1");
        assert_eq!(info.run_id, Uuid::from_u128(9).to_string());
        assert_eq!(info.activity_type.unwrap().name, "MyActivity");
        assert_eq!(info.task_queue, "tq");
        assert_eq!(info.state_transition_count, 7); // generic transition_count (Req 10.14)
        assert_eq!(
            info.status,
            enums::ActivityExecutionStatus::Completed as i32
        );
        // execution_duration is derived as close - schedule (60s), only when closed.
        assert_eq!(info.execution_duration.unwrap().seconds, 60);
        assert!(info.schedule_time.is_some() && info.close_time.is_some());
    }

    #[test]
    fn validate_client_cron_schedule_matches_v131_messages() {
        // Descriptors the cron suite relies on must be accepted (tests/cron_test.go
        // uses "@every 5s"/"@every 3s"); "@midnight" is a robfig `ParseStandard`
        // alias; a plain 5-field spec is the standard case.
        for ok in ["@every 5s", "@midnight", "0 * * * *"] {
            validate_client_cron_schedule(Some(ok))
                .unwrap_or_else(|err| panic!("expected {ok:?} to be accepted, got {err:?}"));
        }
        // No cron requested is accepted.
        validate_client_cron_schedule(None).unwrap();

        // An unparseable cron is rejected with the verbatim v1.32.0 message and
        // gRPC InvalidArgument — not the old "missing required field" masking
        // (`backoff.ValidateSchedule @ v1.32.0`).
        let err = validate_client_cron_schedule(Some("not-a-cron"))
            .expect_err("invalid cron should be rejected");
        let ProtoConversionError::InvalidArgument(ref message) = err else {
            panic!("expected InvalidArgument, got {err:?}");
        };
        assert_eq!(message, "invalid CronSchedule.");
        let status = proto_conversion_status(err);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "invalid CronSchedule.");

        // A parseable-but-unsatisfiable cron carries the longer v1.32.0 message.
        let err = validate_client_cron_schedule(Some("0 0 31 2 *"))
            .expect_err("unsatisfiable cron should be rejected");
        let ProtoConversionError::InvalidArgument(message) = err else {
            panic!("expected InvalidArgument, got {err:?}");
        };
        assert_eq!(
            message,
            "invalid CronSchedule, no time can be found to satisfy the schedule"
        );
    }

    #[test]
    fn start_request_validates_links() {
        fn workflow_event_link(ns: &str, wid: &str, rid: &str) -> proto_common::Link {
            proto_common::Link {
                variant: Some(proto_common::link::Variant::WorkflowEvent(
                    proto_common::link::WorkflowEvent {
                        namespace: ns.to_string(),
                        workflow_id: wid.to_string(),
                        run_id: rid.to_string(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }
        }

        // A well-formed WorkflowEvent link is accepted.
        let mut req = minimal_start_proto();
        req.links = vec![workflow_event_link("ns", "wid", "rid")];
        start_request_to_edge(req).expect("a valid workflow-event link is accepted");

        // Count cap (10): the 11th link is rejected with the verbatim message.
        let mut req = minimal_start_proto();
        req.links = vec![workflow_event_link("ns", "wid", "rid"); MAX_LINKS_PER_REQUEST + 1];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "cannot attach more than 10 links per request, got 11"
        );

        // WorkflowEvent identity fields are required.
        let mut req = minimal_start_proto();
        req.links = vec![workflow_event_link("ns", "wid", "")];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(
            status.message(),
            "workflow event link must not have an empty run ID field"
        );

        // BatchJob job ID is required.
        let mut req = minimal_start_proto();
        req.links = vec![proto_common::Link {
            variant: Some(proto_common::link::Variant::BatchJob(
                proto_common::link::BatchJob::default(),
            )),
            ..Default::default()
        }];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(
            status.message(),
            "batch job link must not have an empty job ID"
        );

        // A Workflow link and a link without a variant are the unsupported
        // variants (`common/links/validator.go:60-61 @ v1.32.0`).
        for variant in [
            Some(proto_common::link::Variant::Workflow(
                proto_common::link::Workflow {
                    namespace: "ns".to_string(),
                    workflow_id: "wid".to_string(),
                    run_id: "rid".to_string(),
                    ..Default::default()
                },
            )),
            None,
        ] {
            let mut req = minimal_start_proto();
            req.links = vec![proto_common::Link { variant }];
            let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert_eq!(status.message(), "unsupported link variant");
        }

        // An event ref that names an id but not a type is rejected.
        let mut req = minimal_start_proto();
        req.links = vec![proto_common::Link {
            variant: Some(proto_common::link::Variant::WorkflowEvent(
                proto_common::link::WorkflowEvent {
                    namespace: "ns".to_string(),
                    workflow_id: "wid".to_string(),
                    run_id: "rid".to_string(),
                    reference: Some(proto_common::link::workflow_event::Reference::EventRef(
                        proto_common::link::workflow_event::EventReference {
                            event_id: 5,
                            event_type: 0,
                            ..Default::default()
                        },
                    )),
                },
            )),
            ..Default::default()
        }];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(
            status.message(),
            "workflow event link ref cannot have an unspecified event type and a non-zero event ID"
        );
    }

    fn nexus_operation_link(
        namespace: &str,
        operation_id: &str,
        run_id: &str,
    ) -> proto_common::Link {
        proto_common::Link {
            variant: Some(proto_common::link::Variant::NexusOperation(
                proto_common::link::NexusOperation {
                    namespace: namespace.to_string(),
                    operation_id: operation_id.to_string(),
                    run_id: run_id.to_string(),
                },
            )),
        }
    }

    fn activity_link(namespace: &str, activity_id: &str, run_id: &str) -> proto_common::Link {
        proto_common::Link {
            variant: Some(proto_common::link::Variant::Activity(
                proto_common::link::Activity {
                    namespace: namespace.to_string(),
                    activity_id: activity_id.to_string(),
                    run_id: run_id.to_string(),
                },
            )),
        }
    }

    /// The five requests that carry links, each with `links` and nothing else
    /// that could be refused, translated to its first refusal.
    fn link_refusals(links: &[proto_common::Link]) -> Vec<(&'static str, Option<String>)> {
        let execution = || {
            Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wid".to_string(),
                run_id: String::new(),
            })
        };
        let refusal = |error: Option<ProtoConversionError>| {
            error.map(|error| {
                let status = proto_conversion_status(error);
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                status.message().to_owned()
            })
        };
        let mut start = minimal_start_proto();
        start.links = links.to_vec();
        vec![
            ("start", refusal(start_request_to_edge(start).err())),
            (
                "signal",
                refusal(
                    signal_request_to_edge(workflowservice::SignalWorkflowExecutionRequest {
                        namespace: "default".to_string(),
                        workflow_execution: execution(),
                        signal_name: "sig".to_string(),
                        links: links.to_vec(),
                        ..Default::default()
                    })
                    .err(),
                ),
            ),
            (
                "cancel",
                refusal(
                    cancel_request_to_edge(
                        workflowservice::RequestCancelWorkflowExecutionRequest {
                            namespace: "default".to_string(),
                            workflow_execution: execution(),
                            links: links.to_vec(),
                            ..Default::default()
                        },
                    )
                    .err(),
                ),
            ),
            (
                "terminate",
                refusal(
                    terminate_request_to_edge(workflowservice::TerminateWorkflowExecutionRequest {
                        namespace: "default".to_string(),
                        workflow_execution: execution(),
                        links: links.to_vec(),
                        ..Default::default()
                    })
                    .err(),
                ),
            ),
            (
                "signal-with-start",
                refusal(
                    signal_with_start_request_to_edge(
                        workflowservice::SignalWithStartWorkflowExecutionRequest {
                            namespace: "default".to_string(),
                            workflow_id: "wid".to_string(),
                            workflow_type: Some(tokeira_proto::common::WorkflowType {
                                name: "wt".to_string(),
                            }),
                            task_queue: Some(taskqueue::TaskQueue {
                                name: "q".to_string(),
                                ..Default::default()
                            }),
                            signal_name: "sig".to_string(),
                            links: links.to_vec(),
                            ..Default::default()
                        },
                    )
                    .err(),
                ),
            ),
        ]
    }

    // Start, Signal, RequestCancel, Terminate and signal-with-start accept a
    // NexusOperation or Activity link whose three fields are set, and refuse one
    // with an empty field, naming the first that is empty
    // (`common/links/validator.go:40-59`;
    // `service/frontend/workflow_handler.go:695, 2250, 2295, 2359, 2454 @ v1.32.0`).
    #[test]
    fn nexus_operation_and_activity_links_are_accepted_when_their_fields_are_set() {
        for link in [
            nexus_operation_link("ns", "op", "rid"),
            activity_link("ns", "act", "rid"),
        ] {
            for (path, refusal) in link_refusals(std::slice::from_ref(&link)) {
                assert_eq!(refusal, None, "{path} {link:?}");
            }
        }
        let cases = [
            (
                nexus_operation_link("", "op", "rid"),
                "nexus operation link must not have an empty namespace field",
            ),
            (
                nexus_operation_link("ns", "", "rid"),
                "nexus operation link must not have an empty operation ID field",
            ),
            (
                nexus_operation_link("ns", "op", ""),
                "nexus operation link must not have an empty run ID field",
            ),
            (
                nexus_operation_link("", "", ""),
                "nexus operation link must not have an empty namespace field",
            ),
            (
                activity_link("", "act", "rid"),
                "activity link must not have an empty namespace field",
            ),
            (
                activity_link("ns", "", "rid"),
                "activity link must not have an empty activity ID field",
            ),
            (
                activity_link("ns", "act", ""),
                "activity link must not have an empty run ID field",
            ),
            (
                activity_link("", "", ""),
                "activity link must not have an empty namespace field",
            ),
        ];
        for (link, expected) in cases {
            for (path, refusal) in link_refusals(std::slice::from_ref(&link)) {
                assert_eq!(refusal.as_deref(), Some(expected), "{path} {link:?}");
            }
        }
    }

    // An accepted NexusOperation or Activity link reaches the edge request as
    // the link the caller sent.
    #[test]
    fn nexus_operation_and_activity_links_are_carried_on_the_start() {
        let mut req = minimal_start_proto();
        req.links = vec![
            nexus_operation_link("ns", "op", "rid"),
            activity_link("ns", "act", "rid"),
        ];
        let edge = start_request_to_edge(req).expect("both links are accepted");
        assert_eq!(
            edge.links,
            vec![
                EdgeLink::NexusOperation {
                    namespace: "ns".to_string(),
                    operation_id: "op".to_string(),
                    run_id: "rid".to_string(),
                },
                EdgeLink::Activity {
                    namespace: "ns".to_string(),
                    activity_id: "act".to_string(),
                    run_id: "rid".to_string(),
                },
            ]
        );
    }

    #[test]
    fn signal_cancel_terminate_paths_validate_links() {
        // The same link admission runs on Signal / RequestCancel / Terminate /
        // SignalWithStart (`service/frontend/workflow_handler.go:2250, 2295, 2359,
        // 2454 @ v1.32.0`), each over the request's own links (no callback
        // combination).
        let unsupported = || proto_common::Link {
            variant: Some(proto_common::link::Variant::Workflow(
                proto_common::link::Workflow::default(),
            )),
        };
        let execution = || {
            Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wid".to_string(),
                run_id: String::new(),
            })
        };

        let signal = workflowservice::SignalWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(),
            signal_name: "sig".to_string(),
            links: vec![unsupported()],
            ..Default::default()
        };
        assert_eq!(
            proto_conversion_status(signal_request_to_edge(signal).unwrap_err()).message(),
            "unsupported link variant"
        );

        let cancel = workflowservice::RequestCancelWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(),
            links: vec![unsupported()],
            ..Default::default()
        };
        assert_eq!(
            proto_conversion_status(cancel_request_to_edge(cancel).unwrap_err()).message(),
            "unsupported link variant"
        );

        let terminate = workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(),
            links: vec![unsupported()],
            ..Default::default()
        };
        assert_eq!(
            proto_conversion_status(terminate_request_to_edge(terminate).unwrap_err()).message(),
            "unsupported link variant"
        );

        let signal_with_start = workflowservice::SignalWithStartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "wid".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "wt".to_string(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            signal_name: "sig".to_string(),
            links: vec![unsupported()],
            ..Default::default()
        };
        assert_eq!(
            proto_conversion_status(
                signal_with_start_request_to_edge(signal_with_start).unwrap_err()
            )
            .message(),
            "unsupported link variant"
        );
    }

    #[test]
    fn validate_deployment_name_matches_v131_messages_and_order() {
        // Messages and order ground-truthed to v1.32.0: empty (bespoke,
        // service/frontend/workflow_handler.go:4272-4274) precedes the shared field
        // validator's length / '.' / ':' / '__' checks
        // (common/worker_versioning/worker_versioning.go:611). The corpus asserts
        // on these strings via Contains
        // (tests/worker_deployment_test.go TestCreateWorkerDeployment_InvalidDeploymentName).
        let cases = [
            ("", "deployment name cannot be empty"),
            ("a.b", "worker deployment name cannot contain '.'"),
            ("a:b", "worker deployment name cannot contain ':'"),
            ("__reserved", "WorkerDeploymentName cannot start with '__'"),
        ];
        for (name, expected) in cases {
            let err = validate_deployment_name(name).expect_err("name should be rejected");
            let ProtoConversionError::InvalidArgument(message) = err else {
                panic!("expected InvalidArgument, got {err:?}");
            };
            assert_eq!(message, expected, "message mismatch for {name:?}");
        }

        let too_long = "a".repeat(WORKER_DEPLOYMENT_FIELD_MAX_LEN + 1);
        let err = validate_deployment_name(&too_long).expect_err("over-long name should reject");
        let ProtoConversionError::InvalidArgument(message) = err else {
            panic!("expected InvalidArgument, got {err:?}");
        };
        assert_eq!(
            message,
            "size of WorkerDeploymentName larger than the maximum allowed"
        );

        validate_deployment_name(&"a".repeat(WORKER_DEPLOYMENT_FIELD_MAX_LEN))
            .expect("max-length name is accepted");
        validate_deployment_name("prod-deployment").expect("ordinary name is accepted");
    }

    #[test]
    fn eager_worker_deployment_options_do_not_affect_start() {
        for eager in [false, true] {
            let mut req = minimal_start_proto();
            req.request_eager_execution = eager;
            let expected = start_request_to_edge(req.clone()).unwrap();
            for build in ["", "b"] {
                req.eager_worker_deployment_options =
                    Some(deployment_proto::WorkerDeploymentOptions {
                        deployment_name: "ignored".into(),
                        build_id: build.into(),
                        worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
                    });
                assert_eq!(start_request_to_edge(req.clone()).unwrap(), expected);
            }
        }
    }

    fn minimal_start_proto() -> workflowservice::StartWorkflowExecutionRequest {
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "workflow-a".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "workflow-type".to_string(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn nexus_callback(url: &str, header: &[(&str, &str)]) -> proto_common::Callback {
        proto_common::Callback {
            variant: Some(proto_common::callback::Variant::Nexus(
                proto_common::callback::Nexus {
                    url: url.to_string(),
                    header: header
                        .iter()
                        .map(|(key, value)| (key.to_string(), value.to_string()))
                        .collect(),
                },
            )),
            links: Vec::new(),
        }
    }

    fn minimal_signal_with_start_proto() -> workflowservice::SignalWithStartWorkflowExecutionRequest
    {
        workflowservice::SignalWithStartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "workflow-a".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "workflow-type".to_string(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            signal_name: "signal".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn start_accepts_continuation_fields_outside_the_input_limit() {
        let mut req = minimal_start_proto();
        req.continued_failure = Some(failure_proto::Failure {
            message: "x".repeat(2 * 1024 * 1024 + 1),
            ..Default::default()
        });
        req.last_completion_result = Some(proto_common::Payloads {
            payloads: vec![proto_common::Payload {
                data: vec![1; 2 * 1024 * 1024 + 1],
                ..Default::default()
            }],
        });
        let start = start_request_to_edge(req).unwrap();
        assert!(start.own_refusal.is_none());
        assert!(start.continued_failure.is_some());
        assert!(start.last_completion_result.is_some());
    }

    fn assert_time_skipping_rejected(config: proto_common::TimeSkippingConfig) {
        let mut start = minimal_start_proto();
        start.time_skipping_config = Some(config.clone());
        let mut signal = minimal_signal_with_start_proto();
        signal.time_skipping_config = Some(config);
        for error in [
            start_request_to_edge(start).unwrap_err(),
            signal_with_start_request_to_edge(signal).unwrap_err(),
        ] {
            let status = proto_conversion_status(error);
            assert_eq!(status.code(), Code::Unimplemented);
            assert_eq!(
                status.message(),
                "The Time-Skipping feature is not enabled for namespace."
            );
        }
    }

    #[test]
    fn start_and_signal_with_start_reject_fast_forward_config() {
        assert_time_skipping_rejected(proto_common::TimeSkippingConfig {
            fast_forward_config: Some(proto_common::FastForwardConfig::default()),
            ..Default::default()
        });
    }

    #[test]
    fn start_and_signal_with_start_reject_nonzero_max_session_skip_count() {
        for count in [i32::MIN, -1, 1, i32::MAX] {
            assert_time_skipping_rejected(proto_common::TimeSkippingConfig {
                max_session_skip_count: count,
                ..Default::default()
            });
        }
    }

    #[test]
    fn start_and_signal_with_start_refuse_empty_time_skipping_config() {
        assert_time_skipping_rejected(Default::default());
    }

    #[test]
    fn start_request_validates_delay_and_on_conflict_options() {
        let mut req = minimal_start_proto();
        req.cron_schedule = "*/5 * * * *".to_string();
        req.workflow_start_delay = Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        });
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        let mut req = minimal_start_proto();
        req.workflow_start_delay = Some(prost_types::Duration {
            seconds: -1,
            nanos: 0,
        });
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        let mut req = minimal_start_proto();
        req.cron_schedule = "invalid-cron-spec".to_string();
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        let mut req = minimal_start_proto();
        req.cron_schedule = "@every 5s".to_string();
        assert!(start_request_to_edge(req).is_ok());

        let mut req = minimal_start_proto();
        req.on_conflict_options = Some(workflow::OnConflictOptions {
            attach_request_id: false,
            attach_completion_callbacks: true,
            attach_links: false,
        });
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn start_request_validates_completion_callbacks() {
        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback("ftp://callback.example/run", &[])];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "invalid url: unknown scheme: ftp://callback.example/run"
        );

        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback("https://", &[])];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "invalid url: missing host");

        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback(
            &format!("https://{}.example", "a".repeat(CALLBACK_URL_MAX_LENGTH)),
            &[],
        )];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "invalid url: url length longer than max length allowed of 1000"
        );

        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback(
            SYSTEM_CALLBACK_URL,
            &[("x", &"v".repeat(CALLBACK_HEADER_MAX_SIZE))],
        )];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "invalid header: header size longer than max allowed size of 8192"
        );

        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![
            nexus_callback("https://callback.example/run", &[]);
            MAX_CALLBACKS_PER_EXECUTION + 1
        ];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "cannot attach more than 2000 callbacks to an execution"
        );
    }

    #[test]
    fn callback_address_rules_match_policy_and_messages() {
        let rules = vec![
            CallbackAddressRule {
                pattern: "some-ignored-*".to_string(),
                allow_insecure: true,
            },
            CallbackAddressRule {
                pattern: "some-secure-address".to_string(),
                allow_insecure: false,
            },
        ];

        validate_callback_url("http://some-ignored-address", 1000, &rules)
            .expect("matching insecure-enabled rule");
        validate_callback_url("https://some-secure-address", 1000, &rules)
            .expect("secure URL matching secure-only rule");
        validate_callback_url(SYSTEM_CALLBACK_URL, 1000, &[])
            .expect("system callback bypasses external address rules");

        let status = proto_conversion_status(
            validate_callback_url("http://some-secure-address", 1000, &rules)
                .expect_err("insecure URL must be rejected"),
        );
        assert_eq!(
            status.message(),
            "invalid url: callback address does not allow insecure connections: http://some-secure-address"
        );

        let status = proto_conversion_status(
            validate_callback_url("http://some-unconfigured-address", 1000, &rules)
                .expect_err("unconfigured host must be rejected"),
        );
        assert_eq!(
            status.message(),
            "invalid url: url does not match any configured callback address: http://some-unconfigured-address"
        );
    }

    #[test]
    fn stock_callback_admission_refuses_external_addresses_and_caps_starts() {
        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback("http://example.com/cb", &[])];
        let status = proto_conversion_status(start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "invalid url: url does not match any configured callback address: http://example.com/cb"
        );

        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback(SYSTEM_CALLBACK_URL, &[]); 2000];
        let start = start_request_to_edge(req).unwrap();
        assert_eq!(start.completion_callbacks.len(), 2000);
        assert_eq!(start.completion_callback_limit, 2000);
    }

    #[cfg(feature = "conformance")]
    #[test]
    fn callback_overrides_apply_to_starts_and_malformed_rules_fail_closed() {
        crate::conformance::overrides::install_registry_reads();
        let overrides = tokeira_conformance::overrides();
        let set_rules = |json: &str| {
            overrides
                .set(
                    "callback.allowedAddresses",
                    tokeira_conformance::OverrideValue::Json(json.into()),
                )
                .unwrap();
        };
        let start = |count| {
            let mut req = minimal_start_proto();
            req.completion_callbacks = vec![nexus_callback("http://example.com/cb", &[]); count];
            start_request_to_edge(req)
        };
        set_rules(r#"[{"Pattern":""},{"Pattern":"example.com","AllowInsecure":true}]"#);
        overrides
            .set(
                "callback.maxPerExecution",
                tokeira_conformance::OverrideValue::Int(2),
            )
            .unwrap();
        assert_eq!(start(2).unwrap().completion_callback_limit, 2);
        let status = proto_conversion_status(start(3).unwrap_err());
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "cannot attach more than 2 callbacks to an execution"
        );
        set_rules(r#"[{"pattern":"*","allowInsecure":true}]"#);
        assert!(start(1).is_ok());
        for json in [
            r#"{"Pattern":"*"}"#,
            r#"[["*",true]]"#,
            r#"[{"Pattern":42},{"Pattern":"*","AllowInsecure":true}]"#,
        ] {
            set_rules(json);
            let status = proto_conversion_status(start(1).unwrap_err());
            assert_eq!(
                status.message(),
                "invalid url: url does not match any configured callback address: http://example.com/cb"
            );
        }
        overrides.clear(CALLBACK_ALLOWED_ADDRESSES_KEY);
        overrides.clear(MAX_CALLBACKS_PER_EXECUTION_KEY);
    }

    #[test]
    fn callback_url_parse_errors_include_the_go_input_and_diagnostic() {
        for (url, expected) in [
            (
                "://host",
                r#"invalid callback url: parse "://host": missing protocol scheme"#,
            ),
            (
                "1http://host",
                r#"invalid callback url: parse "1http://host": first path segment in URL cannot contain colon"#,
            ),
            (
                "ftp://[",
                r#"invalid callback url: parse "ftp://[": missing ']' in host"#,
            ),
            (
                "http://bad:port#ignored",
                r#"invalid callback url: parse "http://bad:port": invalid port ":port" after host"#,
            ),
            (
                "https://host:80:90/cb",
                r#"invalid callback url: parse "https://host:80:90/cb": invalid port ":80:90" after host"#,
            ),
            (
                "https://[::1]bad",
                r#"invalid callback url: parse "https://[::1]bad": invalid port "bad" after host"#,
            ),
            (
                "http://a[b]",
                r#"invalid callback url: parse "http://a[b]": invalid IP-literal"#,
            ),
            (
                "http://[127.0.0.1]",
                r#"invalid callback url: parse "http://[127.0.0.1]": invalid IP-literal"#,
            ),
            (
                "http://[not-an-ip]/cb",
                r#"invalid callback url: parse "http://[not-an-ip]/cb": invalid host: ParseAddr("not-an-ip"): unable to parse IP"#,
            ),
            (
                "http://[::1::2]",
                r#"invalid callback url: parse "http://[::1::2]": invalid host: ParseAddr("::1::2"): multiple :: in address (at ":2")"#,
            ),
            (
                "http://[::1%25]",
                r#"invalid callback url: parse "http://[::1%25]": invalid host: ParseAddr("::1%"): zone must be a non-empty string"#,
            ),
            (
                "http://[::ffff:010.1.2.3]",
                r#"invalid callback url: parse "http://[::ffff:010.1.2.3]": invalid host: ParseAddr("::ffff:010.1.2.3"): IPv4 field has octet with leading zero"#,
            ),
            (
                "http://[::1%25z%0a]",
                r#"invalid callback url: parse "http://[::1%25z%0a]": invalid URL escape "%0a""#,
            ),
            (
                "ftp://example.com/%zzmore?q#frag",
                r#"invalid callback url: parse "ftp://example.com/%zzmore?q": invalid URL escape "%zz""#,
            ),
            (
                "http://host/%a",
                r#"invalid callback url: parse "http://host/%a": invalid URL escape "%a""#,
            ),
            (
                "http://host/%🙃",
                r#"invalid callback url: parse "http://host/%🙃": invalid URL escape "%\xf0\x9f""#,
            ),
            (
                "http://host#bad%",
                r#"invalid callback url: parse "http://host#bad%": invalid URL escape "%""#,
            ),
            (
                "http://%41.com",
                r#"invalid callback url: parse "http://%41.com": invalid URL escape "%41""#,
            ),
            (
                "http://bad host",
                r#"invalid callback url: parse "http://bad host": invalid character " " in host name"#,
            ),
            (
                "http://bad\\host",
                r#"invalid callback url: parse "http://bad\\host": invalid character "\\" in host name"#,
            ),
            (
                "http://a b@host",
                r#"invalid callback url: parse "http://a b@host": net/url: invalid userinfo"#,
            ),
            (
                "http://a%:pass@host",
                r#"invalid callback url: parse "http://a%:pass@host": invalid URL escape "%""#,
            ),
            (
                "http://a b@host:bad/%",
                r#"invalid callback url: parse "http://a b@host:bad/%": invalid port ":bad" after host"#,
            ),
            (
                "http://a\n\"?q=\0\u{7f}#x",
                r#"invalid callback url: parse "http://a\n\"?q=\x00\x7f": net/url: invalid control character in URL"#,
            ),
        ] {
            let status =
                proto_conversion_status(validate_callback_url(url, 1000, &[]).unwrap_err());
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), expected, "{url:?}");
        }
    }

    #[test]
    fn callback_url_uses_go_host_and_rendering_for_policy() {
        for (url, host) in [
            ("http://host/a b?q=%xx#x\n", "host"),
            ("https://example.com:99999/cb", "example.com:99999"),
            ("https://a:b@c@host:/", "host:"),
            ("https://caf%C3%A9.example/", "café.example"),
            ("https://[fe80::1%25en%200]:443/x", "[fe80::1%en 0]:443"),
        ] {
            let rules = [CallbackAddressRule {
                pattern: host.into(),
                allow_insecure: true,
            }];
            validate_callback_url(url, 1000, &rules).unwrap();
        }
        for (url, expected) in [
            ("http:opaque%xx", "invalid url: missing host"),
            ("https://user@/cb", "invalid url: missing host"),
            ("a b", "invalid url: unknown scheme: a%20b"),
            (
                "ftp://host:80:90",
                "invalid url: unknown scheme: ftp://host:80:90",
            ),
            (
                "FTP://a:b@c@host/a b?q= #x y",
                "invalid url: unknown scheme: ftp://a:b%40c@host/a%20b?q= #x%20y",
            ),
            (
                "HTTPS://café/%2f x?%#\n",
                "invalid url: url does not match any configured callback address: https://caf%C3%A9//%20x?%#%0A",
            ),
        ] {
            let status =
                proto_conversion_status(validate_callback_url(url, 1000, &[]).unwrap_err());
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), expected, "{url:?}");
        }
    }

    #[test]
    fn callback_url_checks_parsing_before_scheme_and_host() {
        for url in [
            "invalid",
            "temporal://system/x",
            "temporal://internal?x",
            "temporal://system#x",
        ] {
            let error = validate_callback_url(url, 1000, &[]).unwrap_err();
            assert_eq!(
                proto_conversion_status(error).message(),
                format!("invalid url: unknown scheme: {url}")
            );
        }
        for url in ["http:", "https://", "http:/path", "https:///path"] {
            let error = validate_callback_url(url, 1000, &[]).unwrap_err();
            assert_eq!(
                proto_conversion_status(error).message(),
                "invalid url: missing host"
            );
        }
        let rules = [CallbackAddressRule {
            pattern: "Example.com:443".into(),
            allow_insecure: false,
        }];
        validate_callback_url("HTTPS://user@Example.com:443/cb", 1000, &rules).unwrap();
        assert!(validate_callback_url("https://Example.com/cb", 1000, &rules).is_err());
        validate_callback_url(
            "http://[::1]:80/cb",
            1000,
            &[CallbackAddressRule {
                pattern: "[::1]:80".into(),
                allow_insecure: true,
            }],
        )
        .unwrap();
        let status = proto_conversion_status(
            validate_callback_url("HTTP://Example.com/cb", 1000, &[]).unwrap_err(),
        );
        assert_eq!(
            status.message(),
            "invalid url: url does not match any configured callback address: http://Example.com/cb"
        );
        assert!(wildcard_host_matches("*", "*more"));
    }

    // Each literal extends one matching prefix. A star extends every matching
    // prefix by zero or more characters, equivalent to the anchored quoted
    // expression in chasm/lib/callback/config.go:181-195 @ v1.32.0.
    fn wildcard_host_matches_reference(pattern: &str, host: &str) -> bool {
        let pattern = pattern.as_bytes();
        let host = host.as_bytes();
        let mut previous = vec![false; host.len() + 1];
        previous[0] = true;
        for pattern_byte in pattern {
            let mut current = vec![false; host.len() + 1];
            if *pattern_byte == b'*' {
                current[0] = previous[0];
                for host_index in 1..=host.len() {
                    current[host_index] = previous[host_index] || current[host_index - 1];
                }
            } else {
                for host_index in 1..=host.len() {
                    current[host_index] =
                        previous[host_index - 1] && *pattern_byte == host[host_index - 1];
                }
            }
            previous = current;
        }
        previous[host.len()]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        // Feature: temporal-v1.32-compatibility, Property 19
        // Only a fragment error includes the fragment in the quoted URL.
        #[test]
        fn callback_url_escape_error_quotes_the_failing_component(
            label in "[a-z]{1,12}", bad in "[g-z][0-9]", fragment in any::<bool>(),
        ) {
            let base = format!("https://{label}/");
            let input = if fragment { format!("{base}#%{bad}") } else { format!("{base}%{bad}#ignored") };
            let quoted = if fragment { input.clone() } else { format!("{base}%{bad}") };
            let status = proto_conversion_status(validate_callback_url(&input, 1000, &[]).unwrap_err());
            prop_assert_eq!(status.message(), format!("invalid callback url: parse \"{quoted}\": invalid URL escape \"%{bad}\""));
        }

        // Feature: v132-nexus, Property 1: address policy decision
        // Only an exact reserved URL bypasses the first matching host and port rule.
        #[test]
        fn callback_address_policy_decision(
            label in "[abc]{1,5}",
            port in prop::option::of(1u16..=65535),
            insecure in any::<bool>(),
            kind in 0..10u8,
            entries in prop::collection::vec((0..6u8, any::<bool>()), 0..8),
        ) {
            let host = format!("{label}.test{}", port.map(|n| format!(":{n}")).unwrap_or_default());
            let patterns = ["", "*", "*.test", "a*.test:*", "other", &host];
            let rules: Vec<_> = entries.into_iter().map(|(i, allow_insecure)| CallbackAddressRule {
                pattern: patterns[usize::from(i)].to_owned(),
                allow_insecure,
            }).collect();
            let url = match kind {
                0 => "temporal://system".to_owned(),
                1 => "temporal://internal".to_owned(),
                2 => format!("temporal://system/{label}"),
                3 => format!("http:///{label}"),
                4 => format!("ftp://[{label}"),
                _ => format!("{}://{host}/cb?x=1", if insecure { "http" } else { "https" }),
            };
            let result = validate_callback_url(&url, 1000, &rules).map_err(proto_conversion_status);
            if let Err(status) = &result {
                prop_assert_eq!(status.code(), Code::InvalidArgument);
            }
            let expected = match kind {
                0 | 1 => None,
                2 => Some(format!("invalid url: unknown scheme: {url}")),
                3 => Some("invalid url: missing host".into()),
                4 => Some(format!("invalid callback url: parse \"{url}\": missing ']' in host")),
                _ => match rules.iter().find(|rule| wildcard_host_matches_reference(&rule.pattern, &host)) {
                    None => Some(format!("invalid url: url does not match any configured callback address: {url}")),
                    Some(rule) if insecure && !rule.allow_insecure =>
                        Some(format!("invalid url: callback address does not allow insecure connections: {url}")),
                    Some(_) => None,
                },
            };
            prop_assert_eq!(result.err().map(|s| s.message().to_owned()), expected);
        }

        // Feature: v132-nexus, Property 2: wildcard pattern equivalence
        // Only stars are special, including next to another star or a regex metacharacter.
        #[test]
        fn callback_address_wildcard_matches_reference_model(
            pattern in "[a-c*.:+?()|^$]{0,12}",
            host in "[a-c*.:+?()|^$]{0,12}",
        ) {
            prop_assert_eq!(
                wildcard_host_matches(&pattern, &host),
                wildcard_host_matches_reference(&pattern, &host),
            );
        }

        // Feature: v132-nexus, Property 3: callback check order
        // Count wins across the list, then the first fault in callback order wins.
        #[test]
        fn callback_check_order(
            cap in 0usize..9,
            cases in prop::collection::vec((0..5u8, any::<bool>()), 0..9),
        ) {
            let mut expected = (cases.len() > cap)
                .then(|| format!("cannot attach more than {cap} callbacks to an execution"));
            let mut callbacks = Vec::new();
            for (kind, large_header) in cases {
                if kind == 0 {
                    callbacks.push(proto_common::Callback {
                        variant: Some(proto_common::callback::Variant::Internal(Default::default())),
                        ..Default::default()
                    });
                    continue;
                }
                let url = match kind {
                    1 => "x".repeat(CALLBACK_URL_MAX_LENGTH + 1),
                    2 => "https://example.com".to_owned(),
                    _ => SYSTEM_CALLBACK_URL.to_owned(),
                };
                let value = if large_header { "v".repeat(CALLBACK_HEADER_MAX_SIZE) } else { String::new() };
                callbacks.push(nexus_callback(&url, &[("k", &value)]));
                if expected.is_none() {
                    expected = match kind {
                        1 => Some("invalid url: url length longer than max length allowed of 1000".to_owned()),
                        2 => Some("invalid url: url does not match any configured callback address: https://example.com".to_owned()),
                        _ if large_header => Some("invalid header: header size longer than max allowed size of 8192".to_owned()),
                        _ => None,
                    };
                }
            }
            let actual = validate_completion_callbacks(&callbacks, cap).err().map(proto_conversion_status);
            prop_assert_eq!(actual.as_ref().map(|s| s.code()), expected.as_ref().map(|_| Code::InvalidArgument));
            prop_assert_eq!(actual.as_ref().map(|s| s.message()), expected.as_deref());
        }

        // Feature: v132-nexus, Property 4: execution cap
        // An admitted start carries the exact cap used for its callback count.
        #[test]
        fn callback_start_execution_cap(cap in 0usize..64, count in 0usize..65) {
            let callbacks = vec![nexus_callback(SYSTEM_CALLBACK_URL, &[]); count];
            let result = validate_completion_callbacks(&callbacks, cap);
            if count > cap {
                let status = proto_conversion_status(result.unwrap_err());
                prop_assert_eq!(status.code(), Code::InvalidArgument);
                prop_assert_eq!(status.message(), format!("cannot attach more than {cap} callbacks to an execution"));
            } else {
                prop_assert_eq!(result.unwrap(), cap);
            }
        }
    }

    #[test]
    fn start_request_lowercases_completion_callback_headers() {
        let mut req = minimal_start_proto();
        req.completion_callbacks = vec![nexus_callback(
            SYSTEM_CALLBACK_URL,
            &[("X-Tokeira", "value")],
        )];

        let edge = start_request_to_edge(req).expect("callback should convert");

        assert_eq!(
            edge.completion_callbacks[0].header.get("x-tokeira"),
            Some(&"value".to_string())
        );
        assert!(
            !edge.completion_callbacks[0]
                .header
                .contains_key("X-Tokeira")
        );
    }

    #[test]
    fn legacy_open_visibility_translates_to_running_query() {
        let req = workflowservice::ListOpenWorkflowExecutionsRequest {
            namespace: "default".to_string(),
            maximum_page_size: 25,
            next_page_token: b"page".to_vec(),
            start_time_filter: Some(filter::StartTimeFilter {
                earliest_time: Some(prost_types::Timestamp {
                    seconds: 1_700_000_000,
                    nanos: 0,
                }),
                latest_time: Some(prost_types::Timestamp {
                    seconds: 1_700_000_060,
                    nanos: 0,
                }),
            }),
            filters: Some(
                workflowservice::list_open_workflow_executions_request::Filters::TypeFilter(
                    filter::WorkflowTypeFilter {
                        name: "ExampleWorkflow".to_string(),
                    },
                ),
            ),
        };

        let edge = list_open_request_to_edge(req).expect("legacy open list");

        assert_eq!(edge.namespace, "default");
        assert_eq!(edge.page_size, 25);
        assert_eq!(edge.next_page_token.as_deref(), Some("page"));
        let query = edge.query.expect("query");
        assert!(query.contains("ExecutionStatus = 'Running'"));
        assert!(query.contains("StartTime BETWEEN"));
        assert!(query.contains("WorkflowType = 'ExampleWorkflow'"));
    }

    #[test]
    fn legacy_closed_visibility_rejects_running_status_filter() {
        let req = workflowservice::ListClosedWorkflowExecutionsRequest {
            namespace: "default".to_string(),
            filters: Some(
                workflowservice::list_closed_workflow_executions_request::Filters::StatusFilter(
                    filter::StatusFilter {
                        status: enums::WorkflowExecutionStatus::Running as i32,
                    },
                ),
            ),
            ..Default::default()
        };

        let status = proto_conversion_status(list_closed_request_to_edge(req).unwrap_err());

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "StatusFilter must be specified and must be not Running."
        );
    }

    #[test]
    fn legacy_closed_visibility_maps_status_filter_to_closed_query() {
        let req = workflowservice::ListClosedWorkflowExecutionsRequest {
            namespace: "default".to_string(),
            filters: Some(
                workflowservice::list_closed_workflow_executions_request::Filters::StatusFilter(
                    filter::StatusFilter {
                        status: enums::WorkflowExecutionStatus::Canceled as i32,
                    },
                ),
            ),
            ..Default::default()
        };

        let edge = list_closed_request_to_edge(req).expect("legacy closed list");

        let query = edge.query.expect("query");
        assert!(query.contains("ExecutionStatus != 'Running'"));
        assert!(query.contains("ExecutionStatus = 'Canceled'"));
    }

    #[test]
    fn scan_visibility_wraps_the_modern_query() {
        let scanned = scan_request_to_edge(workflowservice::ScanWorkflowExecutionsRequest {
            namespace: "default".to_string(),
            page_size: 13,
            next_page_token: b"scan-page".to_vec(),
            query: "WorkflowType = 'B'".to_string(),
        })
        .expect("scan wrapper");

        assert_eq!(scanned.query.as_deref(), Some("WorkflowType = 'B'"));
        assert_eq!(scanned.next_page_token.as_deref(), Some("scan-page"));
    }

    #[test]
    fn signal_with_start_rejects_fail_conflict_policy_and_invalid_cron() {
        let mut req = minimal_signal_with_start_proto();
        req.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::Fail as i32;
        let status = proto_conversion_status(signal_with_start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        let mut req = minimal_signal_with_start_proto();
        req.cron_schedule = "invalid-cron-spec".to_string();
        let status = proto_conversion_status(signal_with_start_request_to_edge(req).unwrap_err());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        let mut req = minimal_signal_with_start_proto();
        req.cron_schedule = "@every 3s".to_string();
        assert!(signal_with_start_request_to_edge(req).is_ok());
    }

    #[test]
    fn poll_request_applies_default_timeout_and_sticky_ttl() {
        let req = workflowservice::PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            identity: "worker-1".to_string(),
            ..Default::default()
        };

        let edge = poll_request_to_edge(req).expect("poll request should convert");
        assert_eq!(edge.timeout, Duration::from_secs(60));
        assert_eq!(edge.sticky_ttl, Duration::from_secs(30));
    }

    #[test]
    fn poll_request_maps_empty_version_fields_to_none() {
        let edge = poll_request_to_edge(workflowservice::PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            identity: "worker-1".to_string(),
            ..Default::default()
        })
        .expect("poll request should convert");

        assert_eq!(edge.deployment, None);
        assert_eq!(edge.build_id, None);
    }

    #[test]
    fn poll_request_preserves_worker_version_capabilities() {
        let edge = poll_request_to_edge(workflowservice::PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            identity: "worker-1".to_string(),
            worker_version_capabilities: Some(
                tokeira_proto::public::temporal::api::common::v1::WorkerVersionCapabilities {
                    build_id: "build-a".to_string(),
                    use_versioning: true,
                    deployment_series_name: "deploy-a".to_string(),
                },
            ),
            ..Default::default()
        })
        .expect("poll request should convert");

        assert_eq!(edge.deployment, Some(DeploymentId("deploy-a".to_string())));
        assert_eq!(edge.build_id, Some(BuildId("build-a".to_string())));
    }

    #[test]
    fn versioned_sticky_polls_retain_missing_normal_name_for_post_auth_validation() {
        let sticky_without_normal_name = || taskqueue::TaskQueue {
            name: "sticky".to_string(),
            kind: enums::TaskQueueKind::Sticky as i32,
            normal_name: String::new(),
            ..Default::default()
        };

        let workflow = poll_request_to_edge(workflowservice::PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(sticky_without_normal_name()),
            deployment_options: Some(deployment_proto::WorkerDeploymentOptions::default()),
            ..Default::default()
        })
        .expect("translation stages validation until after authentication");
        assert!(workflow.is_sticky);
        assert_eq!(workflow.normal_task_queue, None);
        assert!(workflow.versioning.deployment_options.is_some());

        let activity =
            poll_activity_request_to_edge(workflowservice::PollActivityTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(sticky_without_normal_name()),
                worker_version_capabilities: Some(
                    tokeira_proto::public::temporal::api::common::v1::WorkerVersionCapabilities {
                        use_versioning: true,
                        ..Default::default()
                    },
                ),
                ..Default::default()
            })
            .expect("translation stages validation until after authentication");
        assert!(activity.is_sticky);
        assert_eq!(activity.normal_task_queue, None);
        assert!(
            activity
                .versioning
                .worker_version_capabilities
                .is_some_and(|capabilities| capabilities.use_versioning)
        );
    }

    #[test]
    fn respond_completed_request_decodes_speculative_capability() {
        let edge = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                capabilities: Some(
                    workflowservice::respond_workflow_task_completed_request::Capabilities {
                        discard_speculative_workflow_task_with_events: true,
                    },
                ),
                ..Default::default()
            },
        )
        .expect("respond completed request should convert");

        assert!(edge.client_discards_speculative_with_events);
    }

    #[tokio::test]
    async fn continue_as_new_defers_a_nul_alias_until_the_close() {
        let command = command::Command {
            command_type: enums::CommandType::ContinueAsNewWorkflowExecution as i32,
            attributes: Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                command::ContinueAsNewWorkflowExecutionCommandAttributes {
                    search_attributes: Some(proto_common::SearchAttributes {
                        indexed_fields: [("tag\0".into(), Default::default())].into(),
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let mut req = translate_completion(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                namespace: "orders".into(),
                commands: vec![command],
                ..Default::default()
            },
            &tokeira_types::RandomIdentities,
            None,
            None,
        )
        .unwrap();
        let refusal = crate::search_attribute_admission::admit_commands(
            &crate::EmptyVisibilityApi,
            tokeira_types::DEFAULT_NAMESPACE_ID,
            &req.namespace,
            false,
            &mut req.commands,
            &req.command_sizes,
            &req.command_admission,
        )
        .await
        .unwrap();
        assert!(matches!(
            refusal,
            Some(tokeira_runtime::ContinueAsNewError::Mapping(message))
                if message == "Namespace orders has no mapping defined for search attribute tag\0"
        ));
        assert!(matches!(
            req.commands[0],
            WorkflowCommand::ContinueAsNew { .. }
        ));
    }

    #[test]
    fn workflow_task_upserts_preserve_null_as_per_key_clear() {
        let mut metadata = BTreeMap::new();
        metadata.insert("encoding".to_string(), b"json/plain".to_vec());
        let command = command::Command {
            attributes: Some(
                command::command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                    command::UpsertWorkflowSearchAttributesCommandAttributes {
                        search_attributes: Some(proto_common::SearchAttributes {
                            indexed_fields: BTreeMap::from([
                                (
                                    "remove".to_string(),
                                    proto_common::Payload {
                                        metadata: metadata.clone(),
                                        data: b"null".to_vec(),
                                        external_payloads: Vec::new(),
                                    },
                                ),
                                (
                                    "keep".to_string(),
                                    proto_common::Payload {
                                        metadata,
                                        data: br#""value""#.to_vec(),
                                        external_payloads: Vec::new(),
                                    },
                                ),
                            ]),
                        }),
                    },
                ),
            ),
            ..Default::default()
        };

        let converted = proto_command_to_workflow_command(command, "default").unwrap();
        let WorkflowCommand::UpsertSearchAttributesPatch(patch) = converted else {
            panic!("expected search-attribute patch");
        };
        assert_eq!(patch.0.get("remove"), Some(&FieldChange::Clear));
        assert_eq!(
            patch.0.get("keep"),
            Some(&FieldChange::Set(tokeira_types::SearchAttrValue::Keyword(
                "value".into()
            )))
        );
    }

    #[test]
    fn respond_completed_request_preserves_metering_sticky_and_worker_envelope() {
        let metering = proto_common::MeteringMetadata {
            nonfirst_local_activity_execution_attempts: 3,
        };
        let edge = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                identity: "worker-a".to_string(),
                sdk_metadata: Some(
                    tokeira_proto::public::temporal::api::sdk::v1::WorkflowTaskCompletedMetadata {
                        core_used_flags: vec![1, 2],
                        lang_used_flags: vec![3],
                        sdk_name: "sdk".to_string(),
                        sdk_version: "1.0".to_string(),
                    },
                ),
                metering_metadata: Some(metering),
                sticky_attributes: Some(taskqueue::StickyExecutionAttributes {
                    worker_task_queue: Some(taskqueue::TaskQueue {
                        name: "sticky-queue".to_string(),
                        ..Default::default()
                    }),
                    schedule_to_start_timeout: Some(prost_types::Duration {
                        seconds: 17,
                        nanos: 0,
                    }),
                }),
                resource_id: "workflow-a".to_string(),
                worker_instance_key: "worker-instance-a".to_string(),
                worker_control_task_queue: "worker-control-a".to_string(),
                ..Default::default()
            },
        )
        .expect("respond completed request should convert");

        assert_eq!(edge.metering_metadata, Some(metering.encode_to_vec()),);
        let sticky = edge.sticky.expect("sticky attributes should convert");
        assert_eq!(
            sticky.schedule_to_start_timeout,
            time::Duration::seconds(17)
        );
        assert!(!sticky.queue.0.is_empty());
        assert_eq!(edge.resource_id, "workflow-a");
        assert_eq!(edge.worker_instance_key, "worker-instance-a");
        assert_eq!(edge.worker_control_task_queue, "worker-control-a");
    }

    #[test]
    fn completion_page_does_not_decode_partial_commands() {
        let page = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                page_number: 1,
                commands: vec![command::Command::default()],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(page.paginated);
        assert!(page.commands.is_empty());
        assert!(!page.wire_completion_empty);
    }

    #[test]
    fn unknown_behavior_without_deployment_waits_for_the_started_task_check() {
        let reply = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                versioning_behavior: 99,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            reply.completion_deployment,
            tokeira_runtime::CompletionDeployment::UnknownBehaviorWithoutDeployment
        );
    }

    #[test]
    fn completion_checks_identifier_bytes_and_first_fault_on_every_page() {
        let limit = "é".repeat(240);
        let long = format!("__{limit}.");
        for (name, build, message) in [
            (
                "bad.",
                "",
                "Deployment name and build id must be set together.",
            ),
            (
                &long,
                "__",
                "size of WorkerDeploymentName larger than the maximum allowed",
            ),
            ("__:.", "__", "worker deployment name cannot contain '.'"),
            ("__:", "__", "worker deployment name cannot contain ':'"),
            ("__", &long, "WorkerDeploymentName cannot start with '__'"),
            (
                "ok",
                &long,
                "size of BuildID larger than the maximum allowed",
            ),
            ("ok", "__a", "BuildID cannot start with '__'"),
        ] {
            for page_number in [0, 1] {
                let status = proto_conversion_status(
                    respond_completed_request_to_edge(
                        workflowservice::RespondWorkflowTaskCompletedRequest {
                            page_number,
                            deployment_options: Some(deployment_proto::WorkerDeploymentOptions {
                                worker_versioning_mode: enums::WorkerVersioningMode::Versioned
                                    as i32,
                                deployment_name: name.into(),
                                build_id: build.into(),
                            }),
                            ..Default::default()
                        },
                    )
                    .unwrap_err(),
                );
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert_eq!(status.message(), message);
            }
        }
        let mut options = deployment_proto::WorkerDeploymentOptions {
            worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
            deployment_name: limit.clone(),
            build_id: format!(".:{}", &limit[2..]),
        };
        for mode in [2, 1, 99] {
            options.worker_versioning_mode = mode;
            if mode != 2 {
                options.deployment_name = long.clone();
            }
            let reply = respond_completed_request_to_edge(
                workflowservice::RespondWorkflowTaskCompletedRequest {
                    deployment_options: Some(options.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(
                reply.worker_deployment_name.as_ref(),
                Some(&options.deployment_name)
            );
            assert_eq!(reply.deployment_version.is_some(), mode == 2);
        }
    }

    #[test]
    fn completion_sticky_and_stamp_faults_precede_deployment_options() {
        let mut req = workflowservice::RespondWorkflowTaskCompletedRequest {
            sticky_attributes: Some(taskqueue::StickyExecutionAttributes {
                worker_task_queue: Some(taskqueue::TaskQueue {
                    kind: enums::TaskQueueKind::Sticky as i32,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            worker_version_stamp: Some(proto_common::WorkerVersionStamp {
                use_versioning: true,
                build_id: String::new(),
            }),
            deployment_options: Some(deployment_proto::WorkerDeploymentOptions {
                worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        let fault = |req| {
            proto_conversion_status(respond_completed_request_to_edge(req).unwrap_err())
                .message()
                .to_owned()
        };
        assert_eq!(
            fault(req.clone()),
            "NormalName must be set on sticky queue when UseVersioning is true or DeploymentOptions are set."
        );
        req.sticky_attributes = None;
        assert_eq!(
            fault(req.clone()),
            "WorkerVersionStamp must be present if UseVersioning is true."
        );
        req.worker_version_stamp.as_mut().unwrap().build_id = "é".repeat(128);
        assert_eq!(
            fault(req),
            "Build ID exceeds configured limit.workerBuildIdSize, use a shorter build ID."
        );
    }

    #[test]
    fn respond_completed_request_rejects_versioned_deployment_options_without_identity() {
        let status = proto_conversion_status(
            respond_completed_request_to_edge(
                workflowservice::RespondWorkflowTaskCompletedRequest {
                    deployment_options: Some(deployment_proto::WorkerDeploymentOptions {
                        worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
                        deployment_name: "deployment-a".to_string(),
                        build_id: String::new(),
                    }),
                    ..Default::default()
                },
            )
            .unwrap_err(),
        );

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn respond_completed_request_clears_sticky_when_worker_task_queue_absent() {
        // v1.32.0 treats a nil worker_task_queue as "clear stickiness", not an
        // error (respondworkflowtaskcompleted/api.go:347-363 @ v1.32.0): the
        // completion succeeds with no sticky spec. A worker returning a
        // speculative follow-up task inline may omit the sticky queue
        // (`WorkerSkippedProcessing_RejectByServer`).
        let edge = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                sticky_attributes: Some(taskqueue::StickyExecutionAttributes {
                    worker_task_queue: None,
                    schedule_to_start_timeout: Some(prost_types::Duration {
                        seconds: 1,
                        nanos: 0,
                    }),
                }),
                ..Default::default()
            },
        )
        .expect("nil worker_task_queue clears stickiness rather than failing");
        assert!(edge.sticky.is_none());
    }

    #[test]
    #[allow(deprecated)]
    fn respond_completed_request_accepts_deprecated_versioning_fields() {
        let edge = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                worker_version_stamp: Some(proto_common::WorkerVersionStamp {
                    build_id: "legacy-build".to_string(),
                    use_versioning: true,
                }),
                sticky_attributes: Some(taskqueue_proto::StickyExecutionAttributes {
                    worker_task_queue: Some(taskqueue_proto::TaskQueue {
                        name: "cache".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                deployment: Some(deployment_proto::Deployment {
                    series_name: "legacy-deployment".to_string(),
                    build_id: "legacy-build".to_string(),
                }),
                ..Default::default()
            },
        )
        .expect("deprecated fields should convert for back-compat");
        assert!(edge.sticky.unwrap().legacy_deployment);

        assert_eq!(
            edge.worker_version
                .as_ref()
                .and_then(|version| version.stamp.as_ref())
                .map(|stamp| (stamp.build_id.as_str(), stamp.use_versioning)),
            Some(("legacy-build", true))
        );
        assert_eq!(
            edge.deployment_version
                .as_ref()
                .map(|version| (version.deployment_name.as_str(), version.build_id.as_str())),
            Some(("legacy-deployment", "legacy-build"))
        );
        assert_eq!(
            edge.worker_deployment_name.as_deref(),
            Some("legacy-deployment")
        );
    }

    #[test]
    fn modern_pinned_versioning_override_is_preserved() {
        let converted = versioning_override_to_edge(Some(workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
                    version: Some(deployment_proto::WorkerDeploymentVersion {
                        deployment_name: "deployment".to_owned(),
                        build_id: "build-id".to_owned(),
                    }),
                },
            )),
            ..Default::default()
        }))
        .expect("modern pinned override should convert");

        assert_eq!(
            converted,
            Some(VersioningOverride::Pinned {
                deployment_series: "deployment".to_owned(),
                build_id: "build-id".to_owned(),
            })
        );
    }

    #[test]
    fn new_workflow_link_retains_unknown_variant_error() {
        let link = proto_common::Link {
            variant: Some(proto_common::link::Variant::Workflow(
                proto_common::link::Workflow {
                    namespace: "default".to_string(),
                    workflow_id: "workflow".to_string(),
                    run_id: "run".to_string(),
                    reason: "backlink".to_string(),
                },
            )),
        };
        assert_eq!(
            link_to_edge(&link)
                .expect_err("new link remains deferred")
                .to_string(),
            link_to_edge(&proto_common::Link::default())
                .expect_err("absent variant")
                .to_string(),
        );
    }

    #[test]
    fn one_time_target_is_required_even_with_deprecated_fields() {
        let value = workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::OneTime(
                Default::default(),
            )),
            ..Default::default()
        };
        let change = workflow_execution_options_change(
            Some(workflow::WorkflowExecutionOptions {
                versioning_override: Some(value),
                ..Default::default()
            }),
            None,
        );
        assert_eq!(
            change.override_fault.as_deref(),
            Some("must provide target deployment version if override is one-time.")
        );
        assert_eq!(
            change.versioning_override,
            VersioningOverrideChange::Unchanged
        );
    }

    #[test]
    fn namespace_archival_disabled() {
        let proto = namespace_to_proto(
            NamespaceDescription {
                name: "default".to_string(),
                namespace_id: Some("ns-1".to_string()),
                is_global: false,
                visibility_enabled: true,
                state: NamespaceState::Registered,
                description: String::new(),
                owner_email: String::new(),
                data: BTreeMap::new(),
                cluster_name: "local".to_string(),
                custom_search_attribute_aliases: std::collections::BTreeMap::new(),
                capabilities: crate::translate::NamespaceCapabilities {
                    worker_commands: false,
                    standalone_nexus_operation: false,
                    workflow_update_callbacks: false,
                    poller_autoscaling_auto_enroll: false,
                    workflow_task_completion_pagination: false,
                    standalone_activity_start_delay: false,
                    standalone_activity_batch_operations: false,
                    standalone_activity_operator_commands: false,
                    worker_heartbeats: true,
                    reported_problems_search_attribute: false,
                },
                retention: time::Duration::hours(24),
            },
            false,
            false,
        );

        let config = proto.config.expect("config");
        // Retention is echoed (regression: a `None` here renders as `undefined`
        // and crashes the Temporal UI's `.toString()` on the field).
        assert_eq!(
            config.workflow_execution_retention_ttl,
            Some(prost_types::Duration {
                seconds: 24 * 60 * 60,
                nanos: 0,
            })
        );
        assert_eq!(
            config.history_archival_state,
            enums::ArchivalState::Disabled as i32
        );
        assert_eq!(
            config.visibility_archival_state,
            enums::ArchivalState::Disabled as i32
        );
    }

    #[test]
    fn namespace_clusters_populated() {
        let proto = namespace_to_proto(
            NamespaceDescription {
                name: "default".to_string(),
                namespace_id: Some("ns-1".to_string()),
                is_global: false,
                visibility_enabled: true,
                state: NamespaceState::Registered,
                description: String::new(),
                owner_email: String::new(),
                data: BTreeMap::new(),
                cluster_name: "local".to_string(),
                custom_search_attribute_aliases: std::collections::BTreeMap::new(),
                capabilities: crate::translate::NamespaceCapabilities {
                    worker_commands: false,
                    standalone_nexus_operation: false,
                    workflow_update_callbacks: false,
                    poller_autoscaling_auto_enroll: false,
                    workflow_task_completion_pagination: false,
                    standalone_activity_start_delay: false,
                    standalone_activity_batch_operations: false,
                    standalone_activity_operator_commands: false,
                    worker_heartbeats: true,
                    reported_problems_search_attribute: false,
                },
                retention: time::Duration::hours(24),
            },
            false,
            false,
        );

        // Only a global namespace has a failover version, and registration leaves
        // every namespace in the normal replication state
        // (service/frontend/namespace_handler.go:206-233 @ v1.32.0).
        assert_eq!(proto.failover_version, 0);
        let replication = proto.replication_config.expect("replication");
        assert_eq!(replication.state(), enums::ReplicationState::Normal);
        assert_eq!(replication.active_cluster_name, "local");
        assert_eq!(replication.clusters.len(), 1);
        assert_eq!(replication.clusters[0].cluster_name, "local");
    }

    #[test]
    fn standalone_activities_capability_reflects_flag() {
        let describe = |standalone: bool| {
            namespace_to_proto(
                NamespaceDescription {
                    name: "default".to_string(),
                    namespace_id: Some("ns-1".to_string()),
                    is_global: false,
                    visibility_enabled: true,
                    state: NamespaceState::Registered,
                    description: String::new(),
                    owner_email: String::new(),
                    data: BTreeMap::new(),
                    cluster_name: "local".to_string(),
                    custom_search_attribute_aliases: std::collections::BTreeMap::new(),
                    capabilities: crate::translate::NamespaceCapabilities {
                        worker_commands: false,
                        standalone_nexus_operation: false,
                        workflow_update_callbacks: false,
                        poller_autoscaling_auto_enroll: false,
                        workflow_task_completion_pagination: false,
                        standalone_activity_start_delay: false,
                        standalone_activity_batch_operations: false,
                        standalone_activity_operator_commands: false,
                        worker_heartbeats: true,
                        reported_problems_search_attribute: false,
                    },
                    retention: time::Duration::hours(24),
                },
                standalone,
                false,
            )
            .namespace_info
            .unwrap()
            .capabilities
            .unwrap()
        };
        // The capability tracks the server-uniform flag (Req 13.4), not a constant.
        let enabled = describe(true);
        assert!(enabled.standalone_activities);
        assert!(enabled.standalone_activity_start_delay);
        assert!(enabled.eager_workflow_start);
        let disabled = describe(false);
        assert!(!disabled.standalone_activities);
        assert!(!disabled.standalone_activity_start_delay);
        assert!(disabled.eager_workflow_start);
    }

    #[test]
    fn cluster_info_answers_every_field() {
        let below = |client: &str, version: &str| (client.to_string(), format!("<{version}"));
        assert_eq!(
            cluster_info_to_proto(ClusterInfo {
                cluster_name: "north".to_string(),
                address: "127.0.0.1:7233".to_string(),
                version: "0.1.0+abcdef12".to_string(),
                shard_count: 8,
                store: "dsql".to_string(),
            }),
            workflowservice::GetClusterInfoResponse {
                supported_clients: std::collections::BTreeMap::from([
                    below("Nexus-go-sdk", "2.0.0"),
                    below("temporal-cli", "2.0.0"),
                    below("temporal-go", "2.0.0"),
                    below("temporal-java", "2.0.0"),
                    below("temporal-php", "2.0.0"),
                    below("temporal-server", "2.0.0"),
                    below("temporal-typescript", "2.0.0"),
                    below("temporal-ui", "3.0.0"),
                ]),
                server_version: "0.1.0+abcdef12".to_string(),
                cluster_id: "north".to_string(),
                version_info: Some(version_proto::VersionInfo {
                    current: Some(version_proto::ReleaseInfo {
                        version: "0.1.0+abcdef12".to_string(),
                        release_time: None,
                        notes: String::new(),
                    }),
                    recommended: None,
                    instructions: String::new(),
                    alerts: Vec::new(),
                    last_update_time: None,
                }),
                cluster_name: "north".to_string(),
                history_shard_count: 8,
                persistence_store: "dsql".to_string(),
                visibility_store: "dsql".to_string(),
                initial_failover_version: 1,
                failover_version_increment: 10,
            }
        );
    }

    #[test]
    fn system_info_proto_uses_only_upstream_wire_fields() {
        const REQUEST_RESPONSE_PROTO: &str = include_str!(
            "../../../../proto/upstream/temporal/api/workflowservice/v1/request_response.proto"
        );
        const EXPECTED_CAPABILITY_FIELDS: &[&str] = &[
            "signal_and_query_header",
            "internal_error_differentiation",
            "activity_failure_include_heartbeat",
            "supports_schedules",
            "encoded_failure_attributes",
            "build_id_based_versioning",
            "upsert_memo",
            "eager_workflow_start",
            "sdk_metadata",
            "count_group_by_execution_status",
            "nexus",
            "server_scaled_deployments",
            "server_scaled_provider_cloud_run",
        ];

        let proto = system_info_to_proto(SystemInfo {
            server_version: "0.1.0+abcdef12".to_string(),
            capabilities: crate::translate::SystemCapabilities {
                server_scaled_provider_cloud_run: false,
                signal_and_query_header: true,
                internal_error_differentiation: true,
                activity_failure_include_heartbeat: false,
                supports_schedules: false,
                encoded_failure_attributes: true,
                build_id_based_versioning: true,
                upsert_memo: false,
                eager_workflow_start: false,
                sdk_metadata: false,
                count_group_by_execution_status: true,
                nexus: true,
                server_scaled_deployments: false,
                worker_heartbeats: true,
            },
        });

        assert_eq!(proto.server_version, "0.1.0+abcdef12");
        assert!(proto.capabilities.is_some());
        assert_eq!(
            get_system_info_capability_fields(REQUEST_RESPONSE_PROTO),
            EXPECTED_CAPABILITY_FIELDS
        );
        assert!(
            !REQUEST_RESPONSE_PROTO
                .split("message GetSystemInfoResponse")
                .nth(1)
                .expect("GetSystemInfoResponse")
                .contains("tokeira"),
            "upstream GetSystemInfoResponse must not carry Tokeira-specific fields"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: worker-deployments, Property 14: versioning-info projection fidelity
        // **Validates: Requirements 10.1, 10.2, 10.3, 10.4**
        #[test]
        fn versioning_info_projection_fidelity(case in arb_versioning_projection_case()) {
            let proto = describe_response_to_proto(description_with_versioning(&case));
            let info = proto
                .workflow_execution_info
                .expect("describe should include workflow execution info");

            assert_deprecated_versioning_defaults(&info);

            match &case.versioning_info {
                None => {
                    prop_assert!(info.versioning_info.is_none());
                    prop_assert_eq!(info.worker_deployment_name, "");
                }
                Some(expected) => {
                    let actual = info.versioning_info.as_ref().expect("versioning info");
                    prop_assert_eq!(actual.behavior, versioning_behavior_to_proto(expected.behavior));
                    prop_assert_eq!(
                        actual.continue_as_new_initial_versioning_behavior,
                        continue_as_new_behavior_to_proto(
                            expected.continue_as_new_initial_versioning_behavior
                        )
                    );
                    prop_assert_eq!(actual.revision_number, expected.revision_number);
                    assert_optional_deployment_version(
                        actual.deployment_version.as_ref(),
                        expected.deployment_version.as_ref(),
                    )?;
                    // Describe backfills the deprecated `version` from the
                    // deployment version (worker_versioning.go:1115-1123 @ v1.32.0).
                    #[allow(deprecated)]
                    let described_version = &actual.version;
                    prop_assert_eq!(
                        described_version,
                        &expected
                            .deployment_version
                            .as_ref()
                            .map(|version| format!(
                                "{}.{}",
                                version.deployment_name, version.build_id
                            ))
                            .unwrap_or_default()
                    );
                    assert_optional_deployment_transition(
                        actual.version_transition.as_ref(),
                        expected.version_transition.as_ref(),
                    )?;
                    assert_versioning_override(
                        actual.versioning_override.as_ref(),
                        expected.versioning_override.as_ref(),
                    )?;
                    prop_assert_eq!(
                        info.worker_deployment_name,
                        case.worker_deployment_name.clone().unwrap_or_default()
                    );
                }
            }
        }
    }

    fn get_system_info_capability_fields(proto: &str) -> Vec<&str> {
        let response = proto
            .split("message GetSystemInfoResponse")
            .nth(1)
            .expect("GetSystemInfoResponse message");
        let capabilities = response
            .split("message Capabilities")
            .nth(1)
            .expect("GetSystemInfoResponse.Capabilities message");

        capabilities
            .lines()
            .map(str::trim)
            .take_while(|line| *line != "}")
            .filter_map(|line| line.strip_prefix("bool "))
            .filter_map(|line| line.split_once(' '))
            .map(|(name, _)| name)
            .collect()
    }

    #[derive(Clone, Debug)]
    struct VersioningProjectionCase {
        versioning_info: Option<WorkflowVersioningInfo>,
        worker_deployment_name: Option<String>,
    }

    fn arb_versioning_projection_case() -> impl Strategy<Value = VersioningProjectionCase> {
        prop_oneof![
            Just(VersioningProjectionCase {
                versioning_info: None,
                worker_deployment_name: None,
            }),
            (
                arb_workflow_versioning_info(),
                proptest::option::of("[a-z][a-z0-9-]{0,12}")
            )
                .prop_map(|(versioning_info, worker_deployment_name)| {
                    VersioningProjectionCase {
                        versioning_info: Some(versioning_info),
                        worker_deployment_name,
                    }
                }),
        ]
    }

    fn arb_workflow_versioning_info() -> impl Strategy<Value = WorkflowVersioningInfo> {
        (
            arb_versioning_behavior(),
            proptest::option::of(arb_worker_deployment_version_ref()),
            arb_versioning_override(),
            proptest::option::of(prop_oneof![
                Just(VersionTarget::Unversioned),
                arb_worker_deployment_version_ref().prop_map(VersionTarget::Deployment),
            ]),
            0i64..1_000_000,
            arb_continue_as_new_behavior(),
        )
            .prop_map(
                |(
                    behavior,
                    deployment_version,
                    versioning_override,
                    version_transition,
                    revision_number,
                    continue_as_new_initial_versioning_behavior,
                )| {
                    WorkflowVersioningInfo {
                        behavior,
                        deployment_version,
                        versioning_override,
                        version_transition,
                        revision_number,
                        continue_as_new_initial_versioning_behavior,
                        ..WorkflowVersioningInfo::default()
                    }
                },
            )
    }

    fn arb_worker_deployment_version_ref() -> impl Strategy<Value = WorkerDeploymentVersionRef> {
        ("[a-z][a-z0-9-]{0,12}", "[a-z][a-z0-9-]{0,12}").prop_map(|(deployment_name, build_id)| {
            WorkerDeploymentVersionRef {
                deployment_name,
                build_id,
            }
        })
    }

    fn arb_versioning_behavior() -> impl Strategy<Value = VersioningBehavior> {
        prop_oneof![
            Just(VersioningBehavior::Unspecified),
            Just(VersioningBehavior::Pinned),
            Just(VersioningBehavior::AutoUpgrade),
        ]
    }

    fn arb_continue_as_new_behavior() -> impl Strategy<Value = ContinueAsNewVersioningBehavior> {
        prop_oneof![
            Just(ContinueAsNewVersioningBehavior::Unspecified),
            Just(ContinueAsNewVersioningBehavior::AutoUpgrade),
            Just(ContinueAsNewVersioningBehavior::UseRampingVersion),
        ]
    }

    fn arb_versioning_override() -> impl Strategy<Value = Option<KernelVersioningOverride>> {
        prop_oneof![
            Just(None),
            Just(Some(KernelVersioningOverride::AutoUpgrade)),
            arb_worker_deployment_version_ref()
                .prop_map(|version| Some(KernelVersioningOverride::Pinned { version })),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        // Feature: v132-lifecycle-fidelity, Property 10: nil-map omission
        // Describe keeps both messages, even when empty or all-nil, and drops
        // only nil entries (service/history/api/describeworkflow/api.go:254-259 @ v1.32.0).
        #[test]
        fn describe_keeps_maps_and_drops_nil_entries(values in prop::collection::vec(any::<bool>(), 0..20)) {
            let mut description = description_with_versioning(&VersioningProjectionCase { versioning_info: None, worker_deployment_name: None });
            let mut expected = Vec::new();
            for (index, live) in values.into_iter().enumerate() {
                let key = format!("key-{index}");
                description.memo.0.insert(key.clone(), tokeira_types::Payload::new(if live { b"value".to_vec() } else { b"null".to_vec() }));
                if live {
                    description.search_attributes.0.insert(key.clone(), tokeira_types::SearchAttrValue::KeywordList(Vec::new()));
                    expected.push(key);
                }
            }
            expected.sort();
            let info = describe_response_to_proto(description).workflow_execution_info.unwrap();
            let memo = info.memo.expect("describe always carries a memo message");
            let search = info.search_attributes.expect("describe always carries a search-attribute message");
            let mut memo_keys = memo.fields.keys().cloned().collect::<Vec<_>>(); memo_keys.sort();
            let mut search_keys = search.indexed_fields.keys().cloned().collect::<Vec<_>>(); search_keys.sort();
            prop_assert_eq!(&memo_keys, &expected);
            prop_assert_eq!(&search_keys, &expected);
        }
    }

    // Only stored time-skipping state supplies this field
    // (service/history/api/describeworkflow/api.go:382-386 @ v1.32.0).
    #[test]
    fn describe_omits_time_skipping_info() {
        let description = description_with_versioning(&VersioningProjectionCase {
            versioning_info: None,
            worker_deployment_name: None,
        });
        let extended = describe_response_to_proto(description)
            .workflow_extended_info
            .unwrap();
        assert!(extended.time_skipping_info.is_none());
    }

    // The base run of a reset names its reset run; any other run names none
    // (service/history/api/describeworkflow/api.go:149 @ v1.32.0).
    #[test]
    fn describe_names_the_reset_run() {
        let mut description = description_with_versioning(&VersioningProjectionCase {
            versioning_info: None,
            worker_deployment_name: None,
        });
        let extended = describe_response_to_proto(description.clone())
            .workflow_extended_info
            .expect("extended info");
        assert_eq!(extended.reset_run_id, "");
        let reset = RunId::new();
        description.reset_run_id = Some(reset);
        let extended = describe_response_to_proto(description)
            .workflow_extended_info
            .expect("extended info");
        assert_eq!(extended.reset_run_id, reset.0.to_string());
    }

    fn description_with_versioning(
        case: &VersioningProjectionCase,
    ) -> WorkflowExecutionDescription {
        let run_id = RunId(Uuid::from_u128(0x11111111111111111111111111111111));
        WorkflowExecutionDescription {
            namespace: "default".to_string(),
            workflow_id: "workflow".to_string(),
            run_key: RunKey(Uuid::from_u128(0x22222222222222222222222222222222)),
            run_id,
            workflow_type: "workflow-type".to_string(),
            task_queue: "queue".to_string(),
            status: ExecutionStatus::Running,
            start_time: Some(OffsetDateTime::UNIX_EPOCH),
            close_time: None,
            execution_time: OffsetDateTime::UNIX_EPOCH,
            execution_config: crate::translate::ExecutionConfigDescription {
                task_queue: "queue".to_string(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                default_workflow_task_timeout: time::Duration::seconds(10),
                user_metadata: None,
            },
            history_length: 1,
            history_size_bytes: 128,
            state_transition_count: 1,
            parent_namespace_id: None,
            parent_workflow_id: None,
            parent_run_id: None,
            root_workflow_id: None,
            root_run_id: None,
            first_run_id: Some(run_id),
            memo: tokeira_types::Memo(Default::default()),
            search_attributes: tokeira_types::SearchAttributes(Default::default()),
            pending_activities: Vec::new(),
            pending_children: Vec::new(),
            pending_workflow_task: None,
            callbacks: Vec::new(),
            pending_nexus_operations: Vec::new(),
            pause_info: None,
            execution_expiration_time: None,
            run_expiration_time: None,
            cancel_requested: false,
            original_start_time: OffsetDateTime::UNIX_EPOCH,
            versioning_info: case.versioning_info.clone(),
            worker_deployment_name: case.worker_deployment_name.clone(),
            priority: None,
            auto_reset_points: Vec::new(),
            assigned_build_id: None,
            inherited_build_id: None,
            most_recent_worker_version_stamp: None,
            request_id_infos: std::collections::BTreeMap::new(),
            reset_run_id: None,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
        }
    }

    #[allow(deprecated)]
    fn assert_deprecated_versioning_defaults(info: &workflow::WorkflowExecutionInfo) {
        assert_eq!(info.assigned_build_id, "");
        assert_eq!(info.inherited_build_id, "");
        assert!(info.most_recent_worker_version_stamp.is_none());
    }

    fn assert_optional_deployment_version(
        actual: Option<&deployment_proto::WorkerDeploymentVersion>,
        expected: Option<&WorkerDeploymentVersionRef>,
    ) -> Result<(), TestCaseError> {
        match (actual, expected) {
            (None, None) => Ok(()),
            (Some(actual), Some(expected)) => assert_deployment_version(actual, expected),
            (actual, expected) => Err(TestCaseError::fail(format!(
                "deployment version mismatch: actual={actual:?} expected={expected:?}"
            ))),
        }
    }

    #[allow(deprecated)]
    fn assert_optional_deployment_transition(
        actual: Option<&workflow::DeploymentVersionTransition>,
        expected: Option<&VersionTarget>,
    ) -> Result<(), TestCaseError> {
        match (actual, expected) {
            (None, None) => Ok(()),
            (Some(actual), Some(VersionTarget::Unversioned)) => {
                prop_assert_eq!(&actual.version, "__unversioned__");
                prop_assert!(actual.deployment_version.is_none());
                Ok(())
            }
            (Some(actual), Some(VersionTarget::Deployment(expected))) => {
                prop_assert_eq!(
                    &actual.version,
                    &format!("{}.{}", expected.deployment_name, expected.build_id)
                );
                assert_optional_deployment_version(
                    actual.deployment_version.as_ref(),
                    Some(expected),
                )
            }
            (actual, expected) => Err(TestCaseError::fail(format!(
                "deployment transition mismatch: actual={actual:?} expected={expected:?}"
            ))),
        }
    }

    // Describe backfills the deprecated `behavior` and `pinned_version`
    // beside the override (common/worker_versioning/worker_versioning.go:1131-1144 @ v1.32.0).
    #[allow(deprecated)]
    fn assert_versioning_override(
        described: Option<&workflow::VersioningOverride>,
        expected: Option<&KernelVersioningOverride>,
    ) -> Result<(), TestCaseError> {
        match (
            described.and_then(|value| value.r#override.as_ref()),
            expected,
        ) {
            (None, None) => Ok(()),
            (
                Some(workflow::versioning_override::Override::AutoUpgrade(actual)),
                Some(KernelVersioningOverride::AutoUpgrade),
            ) => {
                prop_assert!(*actual);
                let described = described.expect("override present");
                prop_assert_eq!(
                    described.behavior,
                    enums::VersioningBehavior::AutoUpgrade as i32
                );
                prop_assert_eq!(&described.pinned_version, "");
                Ok(())
            }
            (
                Some(workflow::versioning_override::Override::Pinned(actual)),
                Some(KernelVersioningOverride::Pinned { version }),
            ) => {
                let described = described.expect("override present");
                prop_assert_eq!(described.behavior, enums::VersioningBehavior::Pinned as i32);
                prop_assert_eq!(
                    &described.pinned_version,
                    &format!("{}.{}", version.deployment_name, version.build_id)
                );
                prop_assert_eq!(
                    actual.behavior,
                    workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32
                );
                assert_optional_deployment_version(actual.version.as_ref(), Some(version))
            }
            (actual, expected) => Err(TestCaseError::fail(format!(
                "versioning override mismatch: actual={actual:?} expected={expected:?}"
            ))),
        }
    }

    fn assert_deployment_version(
        actual: &deployment_proto::WorkerDeploymentVersion,
        expected: &WorkerDeploymentVersionRef,
    ) -> Result<(), TestCaseError> {
        prop_assert_eq!(&actual.deployment_name, &expected.deployment_name);
        prop_assert_eq!(&actual.build_id, &expected.build_id);
        Ok(())
    }

    #[test]
    fn command_without_attributes_returns_missing_field() {
        let err = proto_command_to_workflow_command(
            command::Command {
                attributes: None,
                ..Default::default()
            },
            "",
        )
        .expect_err("missing attributes should fail");

        match err {
            ProtoConversionError::MissingField(field) => {
                assert_eq!(field, "Command.attributes");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn empty_activity_poll_returns_default_response() {
        let default = workflowservice::PollActivityTaskQueueResponse::default();
        assert!(default.task_token.is_empty());
        assert!(default.activity_id.is_empty());
        assert_eq!(default.attempt, 0);
    }

    #[test]
    fn invalid_task_token_returns_error() {
        let err =
            deserialize_activity_token(b"not-json").expect_err("should fail on invalid bytes");
        match err {
            ProtoConversionError::InvalidTaskToken(_) => {}
            other => {
                panic!("unexpected error: {other:?}")
            }
        }
    }

    #[test]
    fn delete_request_accepts_omitted_run_id_as_current_execution() {
        let request = workflowservice::DeleteWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "workflow".to_string(),
                run_id: String::new(),
            }),
        };

        let translated = delete_request_to_edge(request).unwrap();
        assert_eq!(translated.workflow_id, "workflow");
        assert_eq!(translated.run_id, None);
    }

    // Feature: temporal-ui-support, Property 12: rejected deletion preserves state
    // Delete admission is a pure wire conversion. Every invalid execution shape
    // is rejected before the edge can resolve or mutate authoritative/visibility
    // state; the gRPC integration test separately verifies a seeded run survives.
    // **Validates: Requirements 9.6, 9.7**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn rejected_delete_admission_is_pure(
            invalid_kind in 0u8..3,
            suffix in "[a-z0-9]{1,24}",
        ) {
            let execution = match invalid_kind {
                0 => None,
                1 => Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: String::new(),
                    run_id: String::new(),
                }),
                _ => Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: format!("workflow-{suffix}"),
                    run_id: format!("not-a-run-id-{suffix}"),
                }),
            };
            let request = workflowservice::DeleteWorkflowExecutionRequest {
                namespace: format!("namespace-{suffix}"),
                workflow_execution: execution,
            };
            let before = request.clone();

            let error = delete_request_to_edge(request.clone()).unwrap_err();

            let ProtoConversionError::InvalidArgument(message) = error else {
                return Err(TestCaseError::fail(format!(
                    "invalid deletion should be InvalidArgument, got {error:?}"
                )));
            };
            let expected = match invalid_kind {
                0 => "Execution is not set on request.",
                1 => "WorkflowId is not set on request.",
                _ => "Invalid RunId.",
            };
            prop_assert_eq!(message, expected);
            prop_assert_eq!(request, before);
        }
    }

    #[test]
    fn empty_task_token_returns_error() {
        let err = deserialize_activity_token(b"").expect_err("should fail on empty bytes");
        match err {
            ProtoConversionError::InvalidTaskToken(_) => {}
            other => {
                panic!("unexpected error: {other:?}")
            }
        }
    }

    #[test]
    fn heartbeat_control_flags_propagate_independently() {
        let resp = crate::translate::RecordActivityTaskHeartbeatResponse {
            cancel_requested: true,
            activity_paused: true,
            activity_reset: true,
        };
        let proto = record_heartbeat_to_proto(resp);
        assert!(proto.cancel_requested);
        assert!(proto.activity_paused);
        assert!(proto.activity_reset);

        let resp = crate::translate::RecordActivityTaskHeartbeatResponse {
            cancel_requested: false,
            activity_paused: false,
            activity_reset: false,
        };
        let proto = record_heartbeat_to_proto(resp);
        assert!(!proto.cancel_requested);
    }

    #[test]
    fn activity_heartbeat_translators_preserve_details() {
        use tokeira_proto::conversions::common::payloads_from_domain;
        let details = Payloads(vec![tokeira_types::Payload {
            data: b"progress".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);
        let token = ActivityTaskToken {
            run_key: RunKey(Uuid::nil()),
            activity_id: "activity-1".to_string(),
            schedule_event_id: 7,
            attempt: 2,
            shard_epoch: tokeira_types::ShardEpoch(3),
        };

        let token_edge =
            record_heartbeat_to_edge(workflowservice::RecordActivityTaskHeartbeatRequest {
                task_token: serialize_activity_token(&token),
                details: Some(payloads_from_domain(&details)),
                identity: "worker".to_string(),
                ..Default::default()
            })
            .expect("token heartbeat should translate");
        assert_eq!(token_edge.details, Some(details.clone()));

        let by_id_edge = record_activity_heartbeat_by_id_to_edge(
            workflowservice::RecordActivityTaskHeartbeatByIdRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                activity_id: "activity-1".to_string(),
                details: Some(payloads_from_domain(&details)),
                identity: "worker".to_string(),
                ..Default::default()
            },
        )
        .expect("by-id heartbeat should translate");
        assert_eq!(by_id_edge.details, Some(details));
    }

    #[test]
    fn activity_poll_response_projects_heartbeat_and_timing_fields() {
        use tokeira_proto::conversions::common::payloads_from_domain;

        let details = Payloads(vec![tokeira_types::Payload {
            data: b"checkpoint".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);
        let scheduled = OffsetDateTime::from_unix_timestamp(100).unwrap();
        let current_attempt = OffsetDateTime::from_unix_timestamp(200).unwrap();
        let started = OffsetDateTime::from_unix_timestamp(250).unwrap();

        let proto =
            poll_activity_response_to_proto(crate::translate::PollActivityTaskQueueResponse {
                replayed: false,
                priority: None,
                task_token: b"token".to_vec(),
                activity_id: "activity-1".to_string(),
                run_id: RunId(Uuid::from_u128(9)),
                activity_type: "activity-type".to_string(),
                input: Payloads::default(),
                attempt: 2,
                workflow_id: "workflow".to_string(),
                workflow_type: "workflow-type".to_string(),
                workflow_namespace: "default".to_string(),
                run_key: RunKey(Uuid::from_u128(1)),
                header: None,
                retry_policy: None,
                heartbeat_details: Some(details.clone()),
                scheduled_time: Some(scheduled),
                current_attempt_scheduled_time: Some(current_attempt),
                started_time: Some(started),
                schedule_to_close_timeout: None,
                start_to_close_timeout: None,
                heartbeat_timeout: None,
                poller_scaling_decision: Some(1),
            });

        assert_eq!(
            proto.heartbeat_details,
            Some(payloads_from_domain(&details))
        );
        assert_eq!(proto.scheduled_time, Some(to_proto_timestamp(scheduled)));
        assert_eq!(
            proto.current_attempt_scheduled_time,
            Some(to_proto_timestamp(current_attempt))
        );
        assert_eq!(proto.started_time, Some(to_proto_timestamp(started)));
        assert_eq!(
            proto
                .poller_scaling_decision
                .expect("scaling decision should be projected")
                .poll_request_delta_suggestion,
            1
        );
    }

    #[test]
    fn task_queue_config_projects_metadata_for_an_explicit_unset() {
        let updated_at = OffsetDateTime::from_unix_timestamp(123).unwrap();
        let proto = task_queue_config_to_proto(crate::translate::TaskQueueConfig {
            queue_rate_limit: None,
            queue_rate_limit_metadata: Some(crate::translate::TaskQueueConfigMetadata {
                reason: "remove queue ceiling".to_string(),
                update_identity: "operator".to_string(),
                update_time: updated_at,
            }),
            fairness_key_rate_limit_default: None,
            fairness_key_rate_limit_metadata: None,
            fairness_weight_overrides: Default::default(),
        });

        let rate = proto
            .queue_rate_limit
            .expect("an explicit unset retains its audit envelope");
        assert!(rate.rate_limit.is_none());
        let metadata = rate.metadata.expect("unset metadata should project");
        assert_eq!(metadata.reason, "remove queue ceiling");
        assert_eq!(metadata.update_identity, "operator");
        assert_eq!(metadata.update_time, Some(to_proto_timestamp(updated_at)));
    }

    #[test]
    fn workflow_poll_response_projects_legacy_query_field() {
        let payloads = Payloads(vec![tokeira_types::Payload {
            data: b"input".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);
        let proto = poll_response_to_proto(crate::translate::PollWorkflowTaskQueueResponse {
            task_token: b"query-token".to_vec(),
            started_event_id: 0,
            previous_started_event_id: 12,
            attempt: 1,
            scheduled_time: None,
            started_time: None,
            payload: crate::translate::WorkflowTaskPayloadDto {
                query_workflow_type: None,
                workflow_id: "workflow-a".to_string(),
                run_key: RunKey(Uuid::from_u128(1)),
                run_id: RunId(Uuid::from_u128(1)),
                task_queue: "main".to_string(),
                history: Vec::new(),
                history_principals: Vec::new(),
            },
            query: Some(crate::translate::WorkflowQueryDto {
                query_type: "state".to_string(),
                query_args: payloads.clone(),
            }),
            queries: Default::default(),
            messages: Vec::new(),
            poller_scaling_decision: None,
        });

        let query = proto.query.expect("legacy query field should be set");
        assert_eq!(proto.task_token, b"query-token".to_vec());
        assert_eq!(proto.started_event_id, 0);
        assert_eq!(query.query_type, "state");
        assert_eq!(
            query.query_args,
            Some(tokeira_proto::conversions::common::payloads_from_domain(
                &payloads
            ))
        );
        assert!(proto.queries.is_empty());
    }

    #[test]
    fn activity_by_id_translators_preserve_run_identity_and_payloads() {
        use tokeira_proto::conversions::common::payloads_from_domain;
        let payloads = Payloads(vec![tokeira_types::Payload {
            data: b"payload".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);

        let completed = respond_activity_completed_by_id_to_edge(
            workflowservice::RespondActivityTaskCompletedByIdRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                run_id: "11111111-1111-1111-1111-111111111111".to_string(),
                activity_id: "activity-1".to_string(),
                result: Some(payloads_from_domain(&payloads)),
                identity: "worker-a".to_string(),
                ..Default::default()
            },
        )
        .expect("completed by-id request should translate");
        assert_eq!(
            completed.run_id.as_deref(),
            Some("11111111-1111-1111-1111-111111111111")
        );
        assert_eq!(completed.result, payloads);
        assert_eq!(completed.identity, "worker-a");

        let failed = respond_activity_failed_by_id_to_edge(
            workflowservice::RespondActivityTaskFailedByIdRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                run_id: String::new(),
                activity_id: "activity-1".to_string(),
                failure: Some(failure_proto::Failure {
                    message: "boom".to_string(),
                    ..Default::default()
                }),
                identity: "worker-b".to_string(),
                ..Default::default()
            },
        )
        .expect("failed by-id request should translate");
        assert_eq!(failed.run_id, None);
        assert_eq!(failed.identity, "worker-b");
        assert!(
            failed
                .failure
                .data
                .windows(4)
                .any(|window| window == b"boom")
        );

        let canceled = respond_activity_canceled_by_id_to_edge(
            workflowservice::RespondActivityTaskCanceledByIdRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                activity_id: "activity-1".to_string(),
                details: Some(payloads_from_domain(&payloads)),
                identity: "worker-c".to_string(),
                ..Default::default()
            },
        )
        .expect("canceled by-id request should translate");
        assert_eq!(canceled.details, Some(payloads));
        assert_eq!(canceled.identity, "worker-c");
    }

    #[test]
    fn activity_token_translators_preserve_opaque_bytes_for_admission() {
        let converted = respond_activity_canceled_to_edge(
            workflowservice::RespondActivityTaskCanceledRequest {
                task_token: b"not-json".to_vec(),
                ..Default::default()
            },
        )
        .expect("wire translation does not own token admission");

        // Scoped authorization binds the exact bytes issued at pickup.
        assert_eq!(converted.task_token, b"not-json");
    }

    #[test]
    fn update_activity_options_translation_preserves_target_variants() {
        use workflowservice::update_activity_options_request::Activity;

        let base = workflowservice::UpdateActivityOptionsRequest {
            namespace: "default".to_string(),
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "workflow".to_string(),
                run_id: "11111111-1111-1111-1111-111111111111".to_string(),
                ..Default::default()
            }),
            identity: "operator".to_string(),
            activity_options: Some(activity_proto::ActivityOptions {
                start_delay: None,
                task_queue: Some(taskqueue::TaskQueue {
                    name: "queue-b".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["task_queue".to_string()],
            }),
            ..Default::default()
        };

        let id_edge =
            update_activity_options_to_edge(workflowservice::UpdateActivityOptionsRequest {
                activity: Some(Activity::Id("activity-1".to_string())),
                ..base.clone()
            })
            .expect("id target should translate");
        assert_eq!(
            id_edge.target,
            crate::translate::ActivityTarget::Id("activity-1".to_string())
        );

        let type_edge =
            update_activity_options_to_edge(workflowservice::UpdateActivityOptionsRequest {
                activity: Some(Activity::Type("ActivityType".to_string())),
                ..base
            })
            .expect("type target should translate for handler rejection");
        assert_eq!(
            type_edge.target,
            crate::translate::ActivityTarget::Type("ActivityType".to_string())
        );
    }

    #[test]
    fn update_activity_options_translation_requires_execution_and_target() {
        let err = update_activity_options_to_edge(workflowservice::UpdateActivityOptionsRequest {
            activity: Some(
                workflowservice::update_activity_options_request::Activity::Id(
                    "activity-1".to_string(),
                ),
            ),
            ..Default::default()
        })
        .expect_err("missing execution should fail");
        assert_eq!(err.to_string(), "WorkflowId is not set on request.");

        let err = update_activity_options_to_edge(workflowservice::UpdateActivityOptionsRequest {
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "workflow".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .expect_err("missing target should fail");
        assert_eq!(
            err.to_string(),
            "Either Activity.Id or Activity.Type should be set on request."
        );
    }

    #[test]
    fn activity_poll_default_timeout() {
        let req = workflowservice::PollActivityTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            identity: "worker-1".to_string(),
            ..Default::default()
        };
        let edge = poll_activity_request_to_edge(req).unwrap();
        assert_eq!(edge.timeout, Duration::from_secs(60));
    }

    #[test]
    fn terminate_with_details_translates() {
        use tokeira_proto::conversions::common::payloads_from_domain;
        let details = Payloads(vec![tokeira_types::Payload {
            data: b"stack-trace".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);
        let req = workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wf".to_string(),
                run_id: String::new(),
                ..Default::default()
            }),
            reason: "test".to_string(),
            details: Some(payloads_from_domain(&details)),
            identity: "admin".to_string(),
            ..Default::default()
        };
        let edge = terminate_request_to_edge(req).unwrap();
        assert!(edge.details.is_some());
        assert_eq!(edge.details.unwrap().0.len(), 1);
    }

    #[test]
    fn cancel_with_empty_reason() {
        let req = workflowservice::RequestCancelWorkflowExecutionRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wf".to_string(),
                run_id: String::new(),
                ..Default::default()
            }),
            reason: String::new(),
            identity: "admin".to_string(),
            ..Default::default()
        };
        let edge = cancel_request_to_edge(req).unwrap();
        assert_eq!(edge.reason, "");
    }

    #[test]
    fn update_wait_policy_mapping() {
        use tokeira_proto::public::temporal::api::update::v1 as update;
        let wf_exec = || tokeira_proto::common::WorkflowExecution {
            workflow_id: "wf".to_string(),
            run_id: String::new(),
            ..Default::default()
        };
        let update_request = |name: &str, id: &str| update::Request {
            request_id: String::new(),
            completion_callbacks: Vec::new(),
            links: Vec::new(),
            meta: Some(update::Meta {
                update_id: id.to_string(),
                identity: String::new(),
            }),
            input: Some(update::Input {
                name: name.to_string(),
                ..Default::default()
            }),
        };

        // lifecycle_stage 3 → Completed (COMPLETED = 3 in the proto enum)
        let req = workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(wf_exec()),
            request: Some(update_request("handler", "u1")),
            wait_policy: Some(update::WaitPolicy { lifecycle_stage: 3 }),
            ..Default::default()
        };
        let edge = update_request_to_edge(req).unwrap();
        assert_eq!(
            edge.wait_policy,
            crate::translate::UpdateWaitPolicyDto::Completed
        );

        // lifecycle_stage 1 → Admitted (ADMITTED = 1 in the proto enum)
        let req = workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(wf_exec()),
            request: Some(update_request("handler", "u2")),
            wait_policy: Some(update::WaitPolicy { lifecycle_stage: 1 }),
            ..Default::default()
        };
        let edge = update_request_to_edge(req).unwrap();
        assert_eq!(
            edge.wait_policy,
            crate::translate::UpdateWaitPolicyDto::Admitted
        );

        // lifecycle_stage 2 → Accepted (ACCEPTED = 2 in the proto enum)
        let req = workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(wf_exec()),
            request: Some(update_request("handler", "u3")),
            wait_policy: Some(update::WaitPolicy { lifecycle_stage: 2 }),
            ..Default::default()
        };
        let edge = update_request_to_edge(req).unwrap();
        assert_eq!(
            edge.wait_policy,
            crate::translate::UpdateWaitPolicyDto::Accepted
        );
    }

    #[test]
    fn query_default_timeout() {
        use tokeira_proto::public::temporal::api::query::v1 as query;
        let req = workflowservice::QueryWorkflowRequest {
            namespace: "ns".to_string(),
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wf".to_string(),
                run_id: String::new(),
                ..Default::default()
            }),
            query: Some(query::WorkflowQuery {
                query_type: "check".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let edge = query_request_to_edge(req).unwrap();
        assert_eq!(edge.timeout, Duration::from_secs(30));
    }

    #[test]
    fn update_default_timeout() {
        use tokeira_proto::public::temporal::api::update::v1 as update;
        let req = workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "ns".to_string(),
            workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "wf".to_string(),
                run_id: String::new(),
                ..Default::default()
            }),
            request: Some(update::Request {
                request_id: String::new(),
                completion_callbacks: Vec::new(),
                links: Vec::new(),
                meta: Some(update::Meta {
                    update_id: "u1".to_string(),
                    identity: String::new(),
                }),
                input: Some(update::Input {
                    name: "handler".to_string(),
                    ..Default::default()
                }),
            }),
            wait_policy: None,
            ..Default::default()
        };
        let edge = update_request_to_edge(req).unwrap();
        assert_eq!(edge.timeout, Duration::from_secs(30));
    }

    // The upstream RespondWorkflowTaskCompletedResponse no longer has
    // workflow_completed/new_run_id fields, so the old property test
    // and related tests are removed.

    #[test]
    fn fail_workflow_command_produces_failure_proto_encoding() {
        let failure = failure_proto::Failure {
            message: "app error".to_string(),
            failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
                failure_proto::ApplicationFailureInfo {
                    r#type: "AppError".to_string(),
                    non_retryable: false,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let proto_cmd = command::Command {
            attributes: Some(
                command::command::Attributes::FailWorkflowExecutionCommandAttributes(
                    command::FailWorkflowExecutionCommandAttributes {
                        failure: Some(failure),
                    },
                ),
            ),
            ..Default::default()
        };
        let edge = proto_command_to_workflow_command(proto_cmd, "").unwrap();
        match edge {
            WorkflowCommand::FailWorkflow { failure } => {
                assert_eq!(
                    failure.metadata.get("encoding").map(Vec::as_slice),
                    Some(b"temporal/failure+proto".as_slice())
                );
                let decoded = payload_to_failure(&failure);
                assert_eq!(decoded.message, "app error");
                match decoded.failure_info.unwrap() {
                    failure_proto::failure::FailureInfo::ApplicationFailureInfo(info) => {
                        assert_eq!(info.r#type, "AppError");
                    }
                    other => panic!("unexpected failure_info: {other:?}"),
                }
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn respond_activity_failed_extracts_type_from_application_failure_info() {
        let failure = failure_proto::Failure {
            message: "activity error".to_string(),
            source: "GoSDK".to_string(),
            failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
                failure_proto::ApplicationFailureInfo {
                    r#type: "CustomActivityError".to_string(),
                    non_retryable: true,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let token = tokeira_types::ActivityTaskToken {
            run_key: tokeira_types::RunKey::new(),
            activity_id: "act-1".to_string(),
            schedule_event_id: 5,
            attempt: 1,
            shard_epoch: tokeira_types::ShardEpoch::ZERO,
        };
        let token_bytes = serialize_activity_token(&token);
        let req = workflowservice::RespondActivityTaskFailedRequest {
            task_token: token_bytes,
            failure: Some(failure),
            identity: "worker".to_string(),
            ..Default::default()
        };
        let edge = respond_activity_failed_to_edge(req).unwrap();
        assert_eq!(
            edge.failure.metadata.get("encoding").map(Vec::as_slice),
            Some(b"temporal/failure+proto".as_slice())
        );
        assert_eq!(
            edge.failure_classification,
            ActivityFailure::Application {
                error_type: "CustomActivityError".into(),
                non_retryable: true,
                next_retry_delay: None,
            }
        );
        assert_eq!(edge.last_heartbeat_details, None);
    }

    #[test]
    fn respond_activity_failed_carries_last_heartbeat_details() {
        // A retry records the details as progress
        // (respondactivitytaskfailed/api.go:87-94 @ v1.32.0).
        use tokeira_proto::conversions::common::payloads_from_domain;
        let details = Payloads(vec![tokeira_types::Payload {
            data: b"throttled-progress".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);
        let edge =
            respond_activity_failed_to_edge(workflowservice::RespondActivityTaskFailedRequest {
                failure: Some(failure_proto::Failure {
                    message: "activity error".to_string(),
                    ..Default::default()
                }),
                last_heartbeat_details: Some(payloads_from_domain(&details)),
                identity: "worker".to_string(),
                ..Default::default()
            })
            .expect("failure translates");
        assert_eq!(edge.last_heartbeat_details, Some(details));
    }

    #[test]
    fn worker_history_and_describe_rebuild_two_distinct_activity_assignments() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let context = crate::interceptors::EdgeContext {
            request_id: crate::request_id::RequestId::new("request"),
            claims: None,
            auth_principal: None,
            namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
            received_at: now,
            is_long_poll: false,
        };
        let mut start = crate::translate::to_internal::start_request(
            start_request_to_edge(minimal_start_proto()).unwrap(),
            &context,
            now,
        )
        .unwrap();
        let stamp = WorkerVersionStamp {
            build_id: "workflow".into(),
            use_versioning: true,
        };
        start.reserved_poller_identity = Some(tokeira_kernel::ReservedPollerIdentity {
            identity: tokeira_types::WorkerIdentity("poller".into()),
            worker_version: Some(stamp.clone()),
            target: None,
        });
        let replay = tokeira_kernel::ReplayContext {
            run_key: start.run_key,
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: start.run_id,
            deployment: None,
            build_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            first_run_started_at: None,
        };
        let started = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap();
        let mut history = started.history_events.to_vec();
        let worker = proto_common::WorkerVersionStamp {
            build_id: "workflow".into(),
            use_versioning: true,
        };
        let response = respond_completed_request_to_edge(
            workflowservice::RespondWorkflowTaskCompletedRequest {
                worker_version_stamp: Some(worker.clone()),
                identity: "poller".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let mut completion = crate::translate::to_internal::workflow_task_completed_with_token(
            response,
            tokeira_types::WorkflowTaskToken {
                run_key: replay.run_key,
                logical_seq: tokeira_types::LogicalTaskSeq::ONE,
                started_event_id: 3,
                attempt: 1,
                shard_epoch: tokeira_types::ShardEpoch::ZERO,
            },
            &context,
            now,
        )
        .unwrap();
        completion.commands = [("linked", true), ("separate", false)]
            .into_iter()
            .map(|(id, flag)| WorkflowCommand::ScheduleActivity {
                activity_id: id.into(),
                activity_type: "test".into(),
                task_queue: TaskQueueName("activities".into()),
                input: Payloads::default(),
                header: None,
                retry_policy: None,
                request_eager_execution: false,
                use_workflow_build_id: flag,
                deployment: None,
                build_id: None,
                schedule_to_close_timeout: Some(time::Duration::MINUTE),
                schedule_to_start_timeout: None,
                start_to_close_timeout: Some(time::Duration::SECOND),
                heartbeat_timeout: None,
                priority: None,
            })
            .collect();
        let scheduled = BasicKernel
            .apply(
                LoadedRun::Existing(started.next_state),
                Command::WorkflowTaskCompleted(completion),
            )
            .unwrap();
        history.extend(scheduled.history_events);
        let mut state = scheduled.next_state;
        for (id, build) in [("linked", "workflow"), ("separate", "other")] {
            let transition = BasicKernel
                .apply_activity_started(
                    LoadedRun::Existing(state),
                    tokeira_kernel::ActivityStartRequest {
                        activity_id: id.into(),
                        request_id: None,
                        identity: tokeira_types::WorkerIdentity("activity".into()),
                        principal: None,
                        deployment: None,
                        worker_version: Some(WorkerVersionStamp {
                            build_id: build.into(),
                            use_versioning: true,
                        }),
                        mode: tokeira_kernel::ActivityStartMode::Poll,
                        now,
                    },
                )
                .unwrap();
            state = transition.next_state;
            history.extend(transition.history_events);
        }
        let bytes = tokeira_storage::codec::encode_history_events(&history).unwrap();
        let history =
            tokeira_storage::codec::decode_history_events(replay.run_key, &bytes).unwrap();
        let rebuilt = BasicKernel.replay_history_prefix(replay, &history).unwrap();
        let mut description = description_with_versioning(&VersioningProjectionCase {
            versioning_info: None,
            worker_deployment_name: None,
        });
        for id in ["linked", "separate"] {
            let mut act = pending_description(false, true, false);
            act.worker_versioning = rebuilt.activities[id].worker_versioning.clone();
            assert_eq!(
                act.worker_versioning,
                state.activities[id].worker_versioning
            );
            description.pending_activities.push(act);
        }
        let activities = describe_response_to_proto(description).pending_activities;
        assert_eq!(
            activities[0].assigned_build_id,
            Some(AssignedBuildId::UseWorkflowBuildId(()))
        );
        assert_eq!(
            activities[1].assigned_build_id,
            Some(AssignedBuildId::LastIndependentlyAssignedBuildId(
                "other".into()
            ))
        );

        let wire = get_history_response_to_proto(
            crate::translate::GetWorkflowExecutionHistoryResponse {
                history_principals: vec![None; history.len()],
                history,
                next_page_token: Vec::new(),
            },
            0,
            true,
        )
        .history
        .unwrap()
        .events;
        assert!(
            matches!(&wire[2].attributes, Some(EventAttributes::WorkflowTaskStartedEventAttributes(a))
            if a.worker_version.as_ref() == Some(&worker) && a.build_id_redirect_counter == 0)
        );
        assert!(
            matches!(&wire[3].attributes, Some(EventAttributes::WorkflowTaskCompletedEventAttributes(a))
            if a.worker_version.as_ref() == Some(&worker))
        );
        for (index, flag, build) in [(4, true, "workflow"), (5, false, "other")] {
            assert!(
                matches!(&wire[index].attributes, Some(EventAttributes::ActivityTaskScheduledEventAttributes(a))
                if a.use_workflow_build_id == flag)
            );
            assert!(
                matches!(&wire[index + 2].attributes, Some(EventAttributes::ActivityTaskStartedEventAttributes(a))
                if a.worker_version.as_ref().is_some_and(|s| s.use_versioning && s.build_id == build) && a.build_id_redirect_counter == 0)
            );
        }
    }

    #[test]
    fn describe_projects_separate_workflow_builds_and_activity_assignments() {
        let mut description = description_with_versioning(&VersioningProjectionCase {
            versioning_info: None,
            worker_deployment_name: None,
        });
        description.assigned_build_id = Some(BuildId("current".into()));
        description.inherited_build_id = Some(BuildId("original".into()));
        for assignment in [
            Some(tokeira_kernel::state::ActivityBuildAssignment::Workflow),
            Some(tokeira_kernel::state::ActivityBuildAssignment::Independent(
                BuildId("independent".into()),
            )),
            None,
        ] {
            let mut act = pending_description(false, false, false);
            act.worker_versioning.assignment = assignment;
            description.pending_activities.push(act);
        }
        let response = describe_response_to_proto(description);
        let info = response.workflow_execution_info.unwrap();
        assert_eq!(info.assigned_build_id, "current");
        assert_eq!(info.inherited_build_id, "original");
        assert!(info.versioning_info.is_none());
        let activities = response.pending_activities;
        assert_eq!(
            activities[0].assigned_build_id,
            Some(workflow::pending_activity_info::AssignedBuildId::UseWorkflowBuildId(()))
        );
        assert_eq!(
            activities[1].assigned_build_id,
            Some(
                workflow::pending_activity_info::AssignedBuildId::LastIndependentlyAssignedBuildId(
                    "independent".into()
                )
            )
        );
        assert!(activities[2].assigned_build_id.is_none());
        assert!(
            activities
                .iter()
                .all(|a| a.last_deployment_version.is_none()
                    && a.last_worker_deployment_version.is_empty())
        );
    }

    #[test]
    fn pending_activity_reports_its_last_heartbeat_time() {
        let heartbeat_at = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(90);
        let details = Payloads(vec![tokeira_types::Payload {
            data: b"progress".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        }]);
        let description = |heartbeat_details: Option<Payloads>, last_heartbeat_at| {
            crate::translate::PendingActivityDescription {
                worker_versioning: Default::default(),
                current_attempt_scheduled_at: None,
                last_attempt_complete_time: None,
                activity_id: "activity-1".to_string(),
                activity_type: "activity-type".to_string(),
                is_started: true,
                cancel_requested: false,
                attempt: 1,
                maximum_attempts: 0,
                scheduled_at: OffsetDateTime::UNIX_EPOCH,
                started_at: Some(OffsetDateTime::UNIX_EPOCH),
                last_failure: None,
                heartbeat_details,
                last_worker_identity: String::new(),
                paused: false,
                pause_info: None,
                activity_options: crate::translate::ActivityOptions::default(),
                last_heartbeat_at,
            }
        };

        // `GetPendingActivityInfo` reports the time and the details together
        // (activity.go:249-252 @ v1.32.0).
        let heartbeated = pending_activity_to_proto(
            &description(Some(details.clone()), Some(heartbeat_at)),
            OffsetDateTime::UNIX_EPOCH,
        );
        assert_eq!(
            heartbeated.last_heartbeat_time,
            Some(to_proto_timestamp(heartbeat_at))
        );
        assert!(heartbeated.heartbeat_details.is_some());

        let never = pending_activity_to_proto(&description(None, None), OffsetDateTime::UNIX_EPOCH);
        assert_eq!(never.last_heartbeat_time, None);
        assert_eq!(never.heartbeat_details, None);

        // State written before the time was stored holds details only; they are
        // still reported (activity-heartbeat-time, Requirement 6.3).
        let legacy = pending_activity_to_proto(
            &description(Some(details), None),
            OffsetDateTime::UNIX_EPOCH,
        );
        assert_eq!(legacy.last_heartbeat_time, None);
        assert!(legacy.heartbeat_details.is_some());
    }

    #[test]
    fn corrupted_payload_produces_fallback_failure() {
        let corrupted = tokeira_types::Payload {
            data: b"garbage bytes".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        };
        let decoded = payload_to_failure(&corrupted);
        assert_eq!(decoded.message, "garbage bytes");
        assert!(decoded.failure_info.is_none());
    }

    // ── ExecuteMultiOperation (Update-with-Start) ──

    fn multi_op_start(workflow_id: &str) -> workflowservice::StartWorkflowExecutionRequest {
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: workflow_id.to_string(),
            workflow_type: Some(proto_common::WorkflowType {
                name: "wf-type".to_string(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "queue".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn multi_op_update(workflow_id: &str) -> workflowservice::UpdateWorkflowExecutionRequest {
        use tokeira_proto::public::temporal::api::update::v1 as update;
        workflowservice::UpdateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: Some(proto_common::WorkflowExecution {
                workflow_id: workflow_id.to_string(),
                run_id: String::new(),
            }),
            request: Some(update::Request {
                request_id: String::new(),
                completion_callbacks: Vec::new(),
                links: Vec::new(),
                meta: Some(update::Meta {
                    update_id: String::new(),
                    identity: "update-client".to_string(),
                }),
                input: Some(update::Input {
                    header: None,
                    name: "my-update".to_string(),
                    args: None,
                }),
            }),
            ..Default::default()
        }
    }

    fn multi_op_request(
        start: Option<workflowservice::StartWorkflowExecutionRequest>,
        update: Option<workflowservice::UpdateWorkflowExecutionRequest>,
    ) -> workflowservice::ExecuteMultiOperationRequest {
        use workflowservice::execute_multi_operation_request::{Operation, operation};
        let mut operations = Vec::new();
        if let Some(start) = start {
            operations.push(Operation {
                operation: Some(operation::Operation::StartWorkflow(start)),
            });
        }
        if let Some(update) = update {
            operations.push(Operation {
                operation: Some(operation::Operation::UpdateWorkflow(update)),
            });
        }
        workflowservice::ExecuteMultiOperationRequest {
            namespace: "default".to_string(),
            operations,
            ..Default::default()
        }
    }

    fn incompatible_workflow_policies() -> Vec<(i32, i32, &'static str)> {
        let legacy = "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy";
        let reject = "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING";
        vec![
            (3, 3, reject),
            (4, 1, legacy),
            (4, 2, legacy),
            (4, 3, legacy),
            (4, 99, legacy),
        ]
    }

    #[test]
    fn start_rejects_incompatible_workflow_policies() {
        for (reuse, conflict, message) in incompatible_workflow_policies() {
            let mut request = multi_op_start("wf");
            request.workflow_id_reuse_policy = reuse;
            request.workflow_id_conflict_policy = conflict;
            let error = start_request_to_edge(request).expect_err("incompatible raw policies");
            assert_eq!(error.to_string(), message);
        }
    }

    #[test]
    fn signal_with_start_rejects_incompatible_workflow_policies() {
        for (reuse, conflict, message) in incompatible_workflow_policies() {
            // The ID, signal name and type are checked before the policies.
            let start = multi_op_start("wf");
            let error = signal_with_start_request_to_edge(
                workflowservice::SignalWithStartWorkflowExecutionRequest {
                    workflow_id: start.workflow_id,
                    signal_name: "signal".to_string(),
                    workflow_type: start.workflow_type,
                    task_queue: start.task_queue,
                    workflow_id_reuse_policy: reuse,
                    workflow_id_conflict_policy: conflict,
                    ..Default::default()
                },
            )
            .expect_err("incompatible raw policies");
            assert_eq!(error.to_string(), message);
        }
    }

    #[test]
    fn multi_operation_rejects_incompatible_workflow_policies_with_start_detail() {
        for (reuse, conflict, message) in incompatible_workflow_policies() {
            let mut start = multi_op_start("wf");
            start.workflow_id_reuse_policy = reuse;
            start.workflow_id_conflict_policy = conflict;
            let error = multi_operation_request_to_edge(multi_op_request(
                Some(start),
                Some(multi_op_update("wf")),
            ))
            .expect_err("incompatible raw policies");
            let status = multi_operation_request_error_to_status(error);
            assert_eq!(status.code(), Code::InvalidArgument);
            assert_eq!(status.message(), "Update-with-Start could not be executed.");
            let rpc_status = RpcStatus::decode(status.details()).unwrap();
            let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
                rpc_status.details[0].value.as_slice(),
            )
            .unwrap();
            assert_eq!(failure.statuses[0].code, Code::InvalidArgument as i32);
            assert_eq!(failure.statuses[0].message, message);
            assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
            assert_eq!(failure.statuses[1].message, "Operation was aborted.");
        }
    }

    #[test]
    fn unspecified_conflict_preserves_legacy_reuse_migration() {
        let mut start = multi_op_start("wf");
        start.workflow_id_reuse_policy = enums::WorkflowIdReusePolicy::TerminateIfRunning as i32;
        let plain = start_request_to_edge(start.clone()).unwrap();
        let multi = multi_operation_request_to_edge(multi_op_request(
            Some(start.clone()),
            Some(multi_op_update("wf")),
        ))
        .unwrap();
        let signal = signal_with_start_request_to_edge(
            workflowservice::SignalWithStartWorkflowExecutionRequest {
                workflow_id: start.workflow_id,
                signal_name: "signal".to_string(),
                workflow_type: start.workflow_type,
                task_queue: start.task_queue,
                workflow_id_reuse_policy: start.workflow_id_reuse_policy,
                ..Default::default()
            },
        )
        .unwrap();
        for (reuse, conflict) in [
            (plain.reuse_policy, plain.conflict_policy),
            (multi.start.reuse_policy, multi.start.conflict_policy),
            (signal.reuse_policy, signal.conflict_policy),
        ] {
            assert_eq!(reuse, tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate);
            assert_eq!(
                conflict,
                tokeira_kernel::WorkflowIdConflictPolicy::TerminateExisting
            );
        }
    }

    /// Req 1.1: anything other than exactly `[Start, Update]` (in order) hits
    /// the shape gate — a PLAIN INVALID_ARGUMENT with the exact frontend
    /// message and NO multi-operation detail (workflow_handler.go:768-776).
    #[test]
    fn multi_operation_shape_gate_rejects_non_start_update_pairs() {
        // Empty, start-only, and reversed-order compositions all reject.
        let cases = vec![
            multi_op_request(None, None),
            multi_op_request(Some(multi_op_start("wf")), None),
            multi_op_request(None, Some(multi_op_update("wf"))),
            {
                use workflowservice::execute_multi_operation_request::{Operation, operation};
                workflowservice::ExecuteMultiOperationRequest {
                    namespace: "default".to_string(),
                    operations: vec![
                        Operation {
                            operation: Some(operation::Operation::UpdateWorkflow(multi_op_update(
                                "wf",
                            ))),
                        },
                        Operation {
                            operation: Some(operation::Operation::StartWorkflow(multi_op_start(
                                "wf",
                            ))),
                        },
                    ],
                    ..Default::default()
                }
            },
        ];
        for request in cases {
            assert_eq!(
                multi_operation_request_to_edge(request).unwrap_err(),
                MultiOperationRequestError::Shape
            );
        }

        let status = multi_operation_request_error_to_status(MultiOperationRequestError::Shape);
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "Operations have to be exactly [Start, Update]."
        );
        assert!(
            status.details().is_empty(),
            "the shape gate carries no MultiOperationExecutionFailure detail"
        );
    }

    /// Req 1.2/1.4: each prohibited start field and a start-op namespace
    /// mismatch produce that op's own message; the update sibling stays clean.
    #[test]
    fn multi_operation_start_restrictions_produce_per_op_errors() {
        let mut cron = multi_op_start("wf");
        cron.cron_schedule = "* * * * *".to_string();
        let mut eager = multi_op_start("wf");
        eager.request_eager_execution = true;
        let mut delayed = multi_op_start("wf");
        delayed.workflow_start_delay = Some(prost_types::Duration {
            seconds: 5,
            nanos: 0,
        });
        let mut foreign_namespace = multi_op_start("wf");
        foreign_namespace.namespace = "other".to_string();

        let cases = vec![
            (cron, "CronSchedule is not allowed."),
            (eager, "RequestEagerExecution is not supported."),
            (delayed, "WorkflowStartDelay is not supported."),
            (
                foreign_namespace,
                "Operation namespace did not match request's namespace.",
            ),
        ];
        for (start, expected) in cases {
            let error = multi_operation_request_to_edge(multi_op_request(
                Some(start),
                Some(multi_op_update("wf")),
            ))
            .unwrap_err();
            assert_eq!(
                error,
                MultiOperationRequestError::PerOperation {
                    start: Some(invalid_argument(expected)),
                    update: None,
                }
            );
        }
    }

    /// Req 1.3/1.4/1.5: prohibited update fields, missing meta/input/name,
    /// the ADMITTED wait-stage rejection, and start/update workflow-id
    /// inconsistency all error the UPDATE op with the sibling clean.
    #[test]
    fn multi_operation_update_restrictions_produce_per_op_errors() {
        use tokeira_proto::public::temporal::api::update::v1 as update;

        let mut no_meta = multi_op_update("wf");
        no_meta.request.as_mut().unwrap().meta = None;
        let mut no_input = multi_op_update("wf");
        no_input.request.as_mut().unwrap().input = None;
        let mut unnamed = multi_op_update("wf");
        unnamed
            .request
            .as_mut()
            .unwrap()
            .input
            .as_mut()
            .unwrap()
            .name = String::new();
        let mut admitted = multi_op_update("wf");
        admitted.wait_policy = Some(update::WaitPolicy {
            lifecycle_stage: enums::UpdateWorkflowExecutionLifecycleStage::Admitted as i32,
        });
        let mut first_run = multi_op_update("wf");
        first_run.first_execution_run_id = "b4b3e1f0-0000-0000-0000-000000000000".to_string();
        let mut pinned_run = multi_op_update("wf");
        pinned_run.workflow_execution.as_mut().unwrap().run_id =
            "b4b3e1f0-0000-0000-0000-000000000000".to_string();
        let mut foreign_namespace = multi_op_update("wf");
        foreign_namespace.namespace = "other".to_string();

        let cases = vec![
            (no_meta, "Update meta is not set on request."),
            (no_input, "Update input is not set on request."),
            (unnamed, "Update name is not set on request."),
            (first_run, "FirstExecutionRunId is not allowed."),
            (pinned_run, "RunId is not allowed."),
            (
                foreign_namespace,
                "Operation namespace did not match request's namespace.",
            ),
            // Workflow-id mismatch is reported on the SECOND op; the start
            // op aborts as the sibling (workflow_handler.go:819-831).
            (
                multi_op_update("other-wf"),
                "WorkflowId is not consistent with previous operation(s).",
            ),
        ];
        for (update_op, expected) in cases {
            let error = multi_operation_request_to_edge(multi_op_request(
                Some(multi_op_start("wf")),
                Some(update_op),
            ))
            .unwrap_err();
            assert_eq!(
                error,
                MultiOperationRequestError::PerOperation {
                    start: None,
                    update: Some(expected.to_string()),
                }
            );
        }

        // Waiting for ADMITTED is the update's own error too, but a
        // PermissionDenied one
        // (service/frontend/workflow_handler.go:5469-5471;
        // service/frontend/errors.go:109 @ v1.32.0), and it comes before the
        // run ID prohibitions.
        let mut admitted_with_run = admitted.clone();
        admitted_with_run.first_execution_run_id =
            "b4b3e1f0-0000-0000-0000-000000000000".to_string();
        for update_op in [admitted, admitted_with_run] {
            let error = multi_operation_request_to_edge(multi_op_request(
                Some(multi_op_start("wf")),
                Some(update_op),
            ))
            .unwrap_err();
            assert_eq!(
                error,
                MultiOperationRequestError::UpdateDenied {
                    start: None,
                    update: "UpdateWorkflowExecution issued asynchronously and waiting on \
                             update admitted is not supported."
                        .to_string(),
                }
            );
            let status = multi_operation_request_error_to_status(error);
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
        }
    }

    /// Happy path: the composition translates, an empty update id defaults to
    /// a fresh UUIDv4 (standalone-update parity), the update Meta.identity is
    /// captured, and both legs execute in the request namespace.
    #[test]
    fn multi_operation_happy_path_translates_and_defaults_update_id() {
        let edge = multi_operation_request_to_edge(multi_op_request(
            Some(multi_op_start("wf")),
            Some(multi_op_update("wf")),
        ))
        .expect("valid composition");

        assert_eq!(edge.namespace, "default");
        assert_eq!(edge.start.workflow_id, "wf");
        assert_eq!(edge.start.namespace, "default");
        assert_eq!(edge.update.workflow_id, "wf");
        assert_eq!(edge.update.namespace, "default");
        assert_eq!(edge.update.update_name, "my-update");
        assert_eq!(edge.update.identity.as_deref(), Some("update-client"));
        Uuid::parse_str(&edge.update.update_id).expect("empty update id defaults to a UUIDv4");
    }

    /// Req 4.1-4.5 for the validation class: the structured failure carries
    /// one per-op status in request order, the clean sibling aborts with the
    /// MultiOperationExecutionAborted detail, top-level code = the failing
    /// op's, message "Update-with-Start could not be executed.".
    #[test]
    fn multi_operation_per_op_validation_error_serializes_structured_failure() {
        let status =
            multi_operation_request_error_to_status(MultiOperationRequestError::PerOperation {
                start: Some(invalid_argument("CronSchedule is not allowed.")),
                update: None,
            });
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), "Update-with-Start could not be executed.");

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        assert_eq!(rpc_status.code, Code::InvalidArgument as i32);
        let detail = &rpc_status.details[0];
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure"
        );
        let failure =
            errordetails_proto::MultiOperationExecutionFailure::decode(detail.value.as_slice())
                .expect("decode MultiOperationExecutionFailure");
        assert_eq!(failure.statuses.len(), 2);
        assert_eq!(failure.statuses[0].code, Code::InvalidArgument as i32);
        assert_eq!(failure.statuses[0].message, "CronSchedule is not allowed.");
        assert!(failure.statuses[0].details.is_empty());
        assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
        assert_eq!(failure.statuses[1].message, "Operation was aborted.");
        assert_eq!(
            failure.statuses[1].details[0].type_url,
            "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"
        );
    }

    /// Req 4.2/4.4/4.6: a start-conflict failure keeps the standalone
    /// AlreadyExists code AND its typed WorkflowExecutionAlreadyStartedFailure
    /// detail on op0, aborts op1, and surfaces ALREADY_EXISTS top-level.
    #[test]
    fn multi_operation_start_conflict_keeps_already_exists_and_typed_detail() {
        use tokeira_proto::public::temporal::api::errordetails::v1::WorkflowExecutionAlreadyStartedFailure;

        let status = multi_operation_failure_to_status(MultiOperationFailure::Start(
            crate::errors::EdgeError::WorkflowStartRejected {
                message: "Workflow execution is already running. WorkflowId: wf, RunId: r."
                    .to_string(),
                run_id: "run-123".to_string(),
                first_execution_run_id: "chain-123".to_string(),
                start_request_id: "start-123".to_string(),
            },
        ));
        assert_eq!(status.code(), Code::AlreadyExists);
        assert_eq!(status.message(), "Update-with-Start could not be executed.");

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            rpc_status.details[0].value.as_slice(),
        )
        .expect("decode MultiOperationExecutionFailure");
        assert_eq!(failure.statuses[0].code, Code::AlreadyExists as i32);
        let start_detail = &failure.statuses[0].details[0];
        assert_eq!(
            start_detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure"
        );
        let already_started =
            WorkflowExecutionAlreadyStartedFailure::decode(start_detail.value.as_slice())
                .expect("decode WorkflowExecutionAlreadyStartedFailure");
        assert_eq!(already_started.run_id, "run-123");
        assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
    }

    /// A start leg refused for load carries the overloaded refusal, with its
    /// `ResourceExhaustedFailure` detail, and the update leg aborts.
    #[test]
    fn multi_operation_start_refused_for_load_keeps_the_overloaded_refusal() {
        use tokeira_proto::public::temporal::api::{
            enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope},
            errordetails::v1::ResourceExhaustedFailure,
        };

        let status = multi_operation_failure_to_status(MultiOperationFailure::Start(
            crate::errors::EdgeError::StartRefusedForLoad(
                tokeira_runtime::StartRefusedForLoad.to_string(),
            ),
        ));
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "Update-with-Start could not be executed.");

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            rpc_status.details[0].value.as_slice(),
        )
        .expect("decode MultiOperationExecutionFailure");
        assert_eq!(failure.statuses.len(), 2);
        assert_eq!(failure.statuses[0].code, Code::ResourceExhausted as i32);
        assert_eq!(
            failure.statuses[0].message,
            "The server is at capacity; retry the start after a backoff."
        );
        let start_detail = &failure.statuses[0].details[0];
        assert_eq!(
            start_detail.type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
        );
        let exhausted = ResourceExhaustedFailure::decode(start_detail.value.as_slice())
            .expect("decode ResourceExhaustedFailure");
        assert_eq!(
            exhausted.cause,
            ResourceExhaustedCause::SystemOverloaded as i32
        );
        assert_eq!(exhausted.scope, ResourceExhaustedScope::System as i32);
        assert_eq!(failure.statuses[1].code, Code::Aborted as i32);
        assert_eq!(failure.statuses[1].message, "Operation was aborted.");
    }

    /// `UpdateFailed{started: true}`: the start leg durably applied, so op0
    /// serializes as code OK (empty message, no details) while op1 carries
    /// the update's own error and drives the top-level code.
    #[test]
    fn multi_operation_update_failure_after_started_start_serializes_ok_sibling() {
        let status = multi_operation_failure_to_status(MultiOperationFailure::Update {
            started: true,
            error: crate::errors::EdgeError::NotFound(
                "workflow update was aborted by closing workflow".to_string(),
            ),
        });
        assert_eq!(status.code(), Code::NotFound);

        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            rpc_status.details[0].value.as_slice(),
        )
        .expect("decode MultiOperationExecutionFailure");
        assert_eq!(failure.statuses[0].code, Code::Ok as i32);
        assert!(failure.statuses[0].message.is_empty());
        assert!(failure.statuses[0].details.is_empty());
        assert_eq!(failure.statuses[1].code, Code::NotFound as i32);
        assert_eq!(
            failure.statuses[1].message,
            "workflow update was aborted by closing workflow"
        );

        // started: false — the start leg never applied, so it aborts and the
        // top-level code is still the update's.
        let status = multi_operation_failure_to_status(MultiOperationFailure::Update {
            started: false,
            error: crate::errors::EdgeError::WorkflowClosing,
        });
        assert_eq!(status.code(), Code::ResourceExhausted);
        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            rpc_status.details[0].value.as_slice(),
        )
        .expect("decode MultiOperationExecutionFailure");
        assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
        assert_eq!(failure.statuses[1].code, Code::ResourceExhausted as i32);
        // The typed ResourceExhaustedFailure detail survives re-parenting.
        assert_eq!(
            failure.statuses[1].details[0].type_url,
            "type.googleapis.com/temporal.api.errordetails.v1.ResourceExhaustedFailure"
        );
    }

    /// An update-with-start refused for the in-flight update limit carries the
    /// update's `ResourceExhaustedFailure` (CONCURRENT_LIMIT, NAMESPACE) in its
    /// operation status, the start's being aborted
    /// (`TestReturnUpdateInFlightLimitError`, `tests/update_workflow_test.go:5818-5870
    /// @ v1.32.0`).
    #[test]
    fn multi_operation_carries_the_update_limits_detail() {
        use tokeira_proto::public::temporal::api::{
            enums::v1::ResourceExhaustedCause, errordetails::v1::ResourceExhaustedFailure,
        };

        let status = multi_operation_failure_to_status(MultiOperationFailure::Update {
            started: false,
            error: crate::errors::EdgeError::ConcurrentLimitExceeded(
                "limit on number of concurrent in-flight updates has been reached (1)".to_owned(),
            ),
        });
        let rpc_status = RpcStatus::decode(status.details()).expect("decode google.rpc.Status");
        let failure = errordetails_proto::MultiOperationExecutionFailure::decode(
            rpc_status.details[0].value.as_slice(),
        )
        .expect("decode MultiOperationExecutionFailure");
        assert_eq!(failure.statuses[0].code, Code::Aborted as i32);
        assert_eq!(failure.statuses[0].message, "Operation was aborted.");
        assert_eq!(failure.statuses[1].code, Code::ResourceExhausted as i32);
        let detail =
            ResourceExhaustedFailure::decode(failure.statuses[1].details[0].value.as_slice())
                .expect("decode the update's detail");
        assert_eq!(detail.cause, ResourceExhaustedCause::ConcurrentLimit as i32);
    }

    /// Req 3: the success response is exactly `[start, update]` in order,
    /// with `started`/`status` from the path taken.
    #[test]
    fn multi_operation_response_serializes_ordered_start_update_pair() {
        use workflowservice::execute_multi_operation_response::response::Response as ResponseVariant;

        let run_id = tokeira_types::RunId::new();
        let resp = multi_operation_response_to_proto(
            crate::translate::ExecuteMultiOperationResponse {
                run_id,
                first_execution_run_id: run_id,
                started: false,
                update_already_completed: true,
                status: ExecutionStatus::Completed,
                update: crate::translate::UpdateWorkflowExecutionResponse {
                    update_ref: crate::translate::UpdateRefDto {
                        workflow_id: "wf".to_string(),
                        run_id: run_id.0.to_string(),
                        update_id: "upd-1".to_string(),
                    },
                    stage: crate::translate::UpdateLifecycleStageDto::Completed,
                    outcome: Some(crate::translate::UpdateOutcomeDto::Completed {
                        accepted_event_id: 5,
                        result: Payloads::default(),
                    }),
                },
            },
            "default",
            "update-request",
        );

        assert_eq!(resp.responses.len(), 2);
        match resp.responses[0].response.as_ref().expect("start response") {
            ResponseVariant::StartWorkflow(start) => {
                assert_eq!(start.run_id, run_id.0.to_string());
                assert!(!start.started);
                assert_eq!(
                    start.status,
                    enums::WorkflowExecutionStatus::Completed as i32
                );
                assert!(start.first_execution_run_id.is_empty());
                assert!(start.link.is_none());
            }
            other => panic!("responses[0] must be the start response, got {other:?}"),
        }
        match resp.responses[1]
            .response
            .as_ref()
            .expect("update response")
        {
            ResponseVariant::UpdateWorkflow(update) => {
                assert_eq!(
                    update.stage,
                    enums::UpdateWorkflowExecutionLifecycleStage::Completed as i32
                );
                assert_eq!(update.update_ref.as_ref().unwrap().update_id, "upd-1");
                assert!(update.link.is_none());
            }
            other => panic!("responses[1] must be the update response, got {other:?}"),
        }
    }

    fn assert_visibility_page_size(page_size: i32, expected: usize) {
        let workflow = list_request_to_edge(workflowservice::ListWorkflowExecutionsRequest {
            page_size,
            ..Default::default()
        })
        .expect("translate workflow list");
        let activity =
            list_activity_request_to_edge(workflowservice::ListActivityExecutionsRequest {
                page_size,
                ..Default::default()
            })
            .expect("translate activity list");
        assert_eq!(workflow.page_size, expected);
        assert_eq!(activity.page_size, expected);
    }

    #[test]
    fn visibility_list_page_size_defaults_and_caps_at_the_maximum() {
        #[cfg(feature = "conformance")]
        let _override_guard = VISIBILITY_PAGE_SIZE_OVERRIDE_TEST_LOCK
            .lock()
            .expect("visibility page-size override test lock");
        #[cfg(feature = "conformance")]
        {
            crate::conformance::overrides::install_registry_reads();
            tokeira_conformance::overrides().clear(FRONTEND_VISIBILITY_MAX_PAGE_SIZE_KEY);
        }

        assert_visibility_page_size(0, FRONTEND_VISIBILITY_MAX_PAGE_SIZE);
        assert_visibility_page_size(-1, FRONTEND_VISIBILITY_MAX_PAGE_SIZE);
        assert_visibility_page_size(7, 7);
        assert_visibility_page_size(i32::MAX, FRONTEND_VISIBILITY_MAX_PAGE_SIZE);
    }

    fn pending_description(
        cancel_requested: bool,
        paused: bool,
        is_started: bool,
    ) -> crate::translate::PendingActivityDescription {
        crate::translate::PendingActivityDescription {
            worker_versioning: Default::default(),
            current_attempt_scheduled_at: None,
            last_attempt_complete_time: None,
            activity_id: "activity-1".to_string(),
            activity_type: "activity-type".to_string(),
            is_started,
            cancel_requested,
            attempt: 1,
            maximum_attempts: 0,
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
            started_at: is_started.then_some(OffsetDateTime::UNIX_EPOCH),
            last_failure: None,
            heartbeat_details: None,
            last_worker_identity: String::new(),
            paused,
            pause_info: None,
            activity_options: crate::translate::ActivityOptions::default(),
            last_heartbeat_at: None,
        }
    }

    proptest! {
        // Feature: v132-standalone-activities, Property 12: pending retry fields
        // Both fields describe the full interval only while waiting for dispatch.
        #[test]
        fn pending_retry_fields(paused in any::<bool>(), started in any::<bool>(), cancel in any::<bool>(),
            has_policy in any::<bool>(), delay in -10i64..10, elapsed in 11i64..50) {
            let now = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(200);
            let mut act = pending_description(cancel,paused,started);
            act.last_attempt_complete_time = Some(now - time::Duration::seconds(elapsed));
            act.current_attempt_scheduled_at = Some(now + time::Duration::seconds(delay));
            act.activity_options.retry_policy = has_policy.then(|| retry_policy_to_domain(&proto_common::RetryPolicy::default()));
            let wire = pending_activity_to_proto(&act,now);
            let shown = delay > 0 && has_policy && !started && !cancel && !paused;
            prop_assert_eq!(wire.next_attempt_schedule_time.map(|t| t.seconds),shown.then_some(200+delay));
            prop_assert_eq!(wire.current_retry_interval.map(|t| t.seconds),shown.then_some(elapsed+delay));
            prop_assert_eq!(wire.last_attempt_complete_time.unwrap().seconds,200-elapsed);
        }
    }

    proptest! {
        // Feature: v132-lifecycle-fidelity, Property 34
        // Wire timing follows the supplied retry expiration independently of edited options.
        #[test]
        fn pending_activity_expiration_is_independent_of_current_options(
            expiration in proptest::option::of(1i64..100),
            policy in any::<bool>(), seconds in proptest::option::of(0i64..100),
            attempt_delay in 0i64..100, paused in any::<bool>(),
        ) {
            let now = OffsetDateTime::UNIX_EPOCH;
            let mut act = pending_description(false, paused, false);
            act.current_attempt_scheduled_at = Some(now + time::Duration::seconds(attempt_delay));
            let deadline = expiration.map(|s| now + time::Duration::seconds(s));
            act.activity_options.schedule_to_close_timeout = seconds.map(time::Duration::seconds);
            act.activity_options.retry_policy = policy.then(|| retry_policy_to_domain(&proto_common::RetryPolicy::default()));
            let info = resolved_activity_to_proto(&act, deadline, now);
            prop_assert_eq!(info.expiration_time.map(|t| t.seconds), expiration);
            prop_assert_eq!(info.scheduled_time.unwrap().seconds, attempt_delay);
        }
    }

    #[test]
    fn pending_activity_schedule_tracks_the_current_attempt() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let mut act = pending_description(false, false, false);
        assert_eq!(
            pending_activity_to_proto(&act, now).scheduled_time,
            Some(to_proto_timestamp(now))
        );
        act.attempt = 2;
        let retry = now + time::Duration::seconds(3);
        act.current_attempt_scheduled_at = Some(retry);
        act.activity_options.retry_policy =
            Some(retry_policy_to_domain(&proto_common::RetryPolicy::default()));
        let wire = pending_activity_to_proto(&act, now);
        assert_eq!(
            wire.next_attempt_schedule_time,
            Some(to_proto_timestamp(retry))
        );
        assert_eq!(wire.scheduled_time, wire.next_attempt_schedule_time);
    }

    #[test]
    fn pending_activity_priority_matches_the_raw_options() {
        let mut act = pending_description(false, false, false);
        for priority in [
            None,
            Some(crate::translate::Priority {
                priority_key: 3,
                fairness_key: "tenant".into(),
                fairness_weight: 1.5,
            }),
        ] {
            act.activity_options.priority = priority.clone();
            let wire = pending_activity_to_proto(&act, OffsetDateTime::UNIX_EPOCH);
            assert_eq!(wire.priority.is_some(), priority.is_some());
            assert_eq!(wire.priority, wire.activity_options.unwrap().priority);
        }
    }

    #[test]
    fn pending_activity_state_distinguishes_parked_and_running_pauses() {
        let parked = pending_activity_to_proto(
            &pending_description(false, true, false),
            OffsetDateTime::UNIX_EPOCH,
        );
        assert_eq!(
            parked.state,
            enums::PendingActivityState::Paused as i32,
            "a paused scheduled retry must be projected as parked"
        );

        let running = pending_activity_to_proto(
            &pending_description(false, true, true),
            OffsetDateTime::UNIX_EPOCH,
        );
        assert_eq!(
            running.state,
            enums::PendingActivityState::PauseRequested as i32,
            "a paused running invocation remains active on its worker"
        );

        // Cancellation takes precedence over the paused/started projection:
        // Temporal computes CANCEL_REQUESTED first and its pause adjustment does
        // not rewrite it (activity.go:95-103,270-280 @ v1.32.0).
        for is_started in [false, true] {
            let cancelling = pending_activity_to_proto(
                &pending_description(true, true, is_started),
                OffsetDateTime::UNIX_EPOCH,
            );
            assert_eq!(
                cancelling.state,
                enums::PendingActivityState::CancelRequested as i32,
                "a cancel-requested activity reports CANCEL_REQUESTED even while paused"
            );
        }
    }

    #[cfg(feature = "conformance")]
    #[test]
    fn visibility_list_page_size_reads_conformance_override_live() {
        let _override_guard = VISIBILITY_PAGE_SIZE_OVERRIDE_TEST_LOCK
            .lock()
            .expect("visibility page-size override test lock");
        crate::conformance::overrides::install_registry_reads();
        let overrides = tokeira_conformance::overrides();
        overrides.clear(FRONTEND_VISIBILITY_MAX_PAGE_SIZE_KEY);
        overrides
            .set(
                FRONTEND_VISIBILITY_MAX_PAGE_SIZE_KEY,
                tokeira_conformance::OverrideValue::Int(1),
            )
            .expect("visibility max-page-size override is wired");

        assert_visibility_page_size(0, 1);
        assert_visibility_page_size(2, 1);

        overrides.clear(FRONTEND_VISIBILITY_MAX_PAGE_SIZE_KEY);
    }

    /// A child start that names no namespace takes the parent's name, as
    /// v1.32.0 writes the parent's namespace into the command
    /// (`workflow_task_completed_handler.go:1152-1165 @ v1.32.0`). A signal or
    /// cancel request that names none keeps an empty namespace and the nil id,
    /// which the kernel defaults to the workflow's own. IDs are bound by the
    /// service after admission, including the inherited child namespace.
    #[test]
    fn an_empty_command_namespace_is_defaulted_as_v1_31_0_does() {
        let child = command::Command {
            attributes: Some(
                command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                    command::StartChildWorkflowExecutionCommandAttributes {
                        workflow_id: "child".to_string(),
                        workflow_type: Some(proto_common::WorkflowType {
                            name: "child-type".to_string(),
                        }),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let WorkflowCommand::StartChildWorkflow {
            namespace,
            namespace_id,
            ..
        } = proto_command_to_workflow_command(child, "orders").unwrap()
        else {
            panic!("a child start");
        };
        assert_eq!(namespace.as_deref(), Some("orders"));
        assert_eq!(namespace_id, NamespaceId(Uuid::nil()));

        let signal = command::Command {
            attributes: Some(
                command::command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    command::SignalExternalWorkflowExecutionCommandAttributes {
                        execution: Some(proto_common::WorkflowExecution {
                            workflow_id: "other".to_string(),
                            run_id: String::new(),
                        }),
                        signal_name: "poke".to_string(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let WorkflowCommand::SignalExternalWorkflowExecution {
            target_namespace,
            target_namespace_id,
            ..
        } = proto_command_to_workflow_command(signal, "orders").unwrap()
        else {
            panic!("a signal");
        };
        assert_eq!(
            (target_namespace, target_namespace_id),
            (None, NamespaceId(Uuid::nil()))
        );

        let cancel = command::Command {
            attributes: Some(
                command::command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                        workflow_id: "other".to_string(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let WorkflowCommand::RequestCancelExternalWorkflowExecution {
            target_namespace,
            target_namespace_id,
            ..
        } = proto_command_to_workflow_command(cancel, "orders").unwrap()
        else {
            panic!("a cancel request");
        };
        assert_eq!(
            (target_namespace, target_namespace_id),
            (None, NamespaceId(Uuid::nil()))
        );
    }
}

#[cfg(test)]
#[path = "duration_tests.rs"]
mod duration_tests;

#[cfg(test)]
mod eager_sdk_tests {
    use super::*;
    use proptest::prelude::*;

    fn check(client: &str, version: &str, eager: bool, compatible: bool, excluded: bool) {
        let mut headers = http::HeaderMap::new();
        headers.insert("client-name", client.parse().unwrap());
        headers.insert("client-version", version.parse().unwrap());
        let mut request = workflowservice::RespondWorkflowTaskCompletedRequest {
            commands: vec![command::Command {
                attributes: Some(
                    command::command::Attributes::ScheduleActivityTaskCommandAttributes(
                        command::ScheduleActivityTaskCommandAttributes {
                            activity_id: "a".into(),
                            activity_type: Some(proto_common::ActivityType {
                                name: "Activity".into(),
                            }),
                            task_queue: Some(taskqueue_proto::TaskQueue {
                                name: "queue".into(),
                                ..Default::default()
                            }),
                            request_eager_execution: eager,
                            use_workflow_build_id: compatible,
                            ..Default::default()
                        },
                    ),
                ),
                ..Default::default()
            }],
            ..Default::default()
        };
        disable_eager_activity_for_buggy_clients(&mut request, &headers);
        let translated = proto_command_to_workflow_command(request.commands.remove(0), "").unwrap();
        assert!(
            matches!(translated, WorkflowCommand::ScheduleActivity { request_eager_execution, use_workflow_build_id, .. }
            if request_eager_execution == (eager && !excluded) && use_workflow_build_id == compatible)
        );
    }

    #[test]
    fn python_eager_exclusions() {
        for version in ["0.1a1", "0.1a2", "0.1b1", "0.1b2"] {
            check("temporal-python", version, true, true, true);
        }
        check("temporal-python", "1.0.0", true, true, false);
    }

    #[test]
    fn typescript_eager_exclusions() {
        check("temporal-typescript", "1.4.3", true, true, true);
        check("temporal-typescript", "1.4.4-rc.1", true, true, true);
        check("temporal-typescript", "1.4.4", true, true, false);
        check("temporal-typescript", "1.4.5", true, true, false);
        check("temporal-typescript", "unparseable", true, true, false);
    }

    fn sdk_version() -> impl Strategy<Value = (&'static str, String, bool)> {
        prop_oneof![
            (0usize..5).prop_map(|index| (
                "temporal-python",
                ["0.1a1", "0.1a2", "0.1b1", "0.1b2", "1.0.0"][index].into(),
                index < 4,
            )),
            (0u32..4).prop_map(|patch| ("temporal-typescript", format!("1.4.{patch}"), true)),
            Just(("temporal-typescript", "1.4.4".into(), false)),
            (5u32..1000).prop_map(|patch| ("temporal-typescript", format!("1.4.{patch}"), false)),
            (
                prop::sample::select(vec!["alpha", "beta", "rc"]),
                0u32..1000
            )
                .prop_map(|(kind, number)| (
                    "temporal-typescript",
                    format!("1.4.4-{kind}.{number}"),
                    true
                )),
            prop::sample::select(vec!["unparseable", "1.4", "v1.4.3", "1.4.4-01", ""])
                .prop_map(|version| ("temporal-typescript", version.into(), false)),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        // Feature: edge-eager-dispatch, Property 10
        // SDK exclusion changes only eager intent; compatible-build intent survives.
        #[test]
        fn eager_sdk_flag_preservation((client, version, excluded) in sdk_version(), eager in any::<bool>(), compatible in any::<bool>()) {
            check(client, &version, eager, compatible, excluded);
        }
    }
}

#[cfg(test)]
#[path = "compute_status_tests.rs"]
mod compute_status_tests;

#[cfg(test)]
#[path = "activity_model_tests.rs"]
mod activity_model_tests;

#[cfg(test)]
#[path = "fidelity_properties.rs"]
mod fidelity_tests;

#[cfg(test)]
#[path = "request_validation_tests.rs"]
mod request_validation_tests;
