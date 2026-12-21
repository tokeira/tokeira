//! Translation for Temporal batch operation transport messages.
//!
//! Batch operation execution stays in the edge layer, but the stored operation
//! shape is runtime-owned. These functions keep generated protobuf details out
//! of the runtime store.

use proto_batch::{
    batch_operation_reset_activities::Activity as BatchResetActivity,
    batch_operation_unpause_activities::Activity as BatchUnpauseActivity,
    batch_operation_update_activity_options::Activity as BatchUpdateActivity,
};
use thiserror::Error;
use tokeira_projection::validate_batch_query_syntax;
use tokeira_proto::{
    common as proto_common, common::reset_options::Target as ProtoResetTarget,
    conversions::ProtoConversionError, enums, public::temporal::api::batch::v1 as proto_batch,
    workflowservice,
};
use tokeira_runtime::{
    BatchOperationInfo, BatchOperationParams, BatchOperationSnapshot, BatchOperationState,
    BatchOperationType, BatchPostResetOverride, BatchResetTarget, JobId, WorkflowExecutionRef,
};

use crate::grpc::translate::{
    FRONTEND_VISIBILITY_MAX_PAGE_SIZE, post_reset_time_skipping, refuse_time_skipping,
};

#[derive(Debug, Error)]
pub enum BatchTranslateError {
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    /// A refusal whose text is the whole message the client receives: on
    /// `StartBatchOperation`, the text v1.32.0 answers with.
    #[error("{0}")]
    InvalidArgument(String),
    /// Preserve the frontend status for a fault that prevents the batch
    /// from starting, distinct from a fault reported for each target
    /// (service/frontend/workflow_handler.go:5828-5849 @ v1.32.0).
    #[error(transparent)]
    Frontend(#[from] ProtoConversionError),
    #[error("unsupported batch operation field: {0}")]
    Unsupported(&'static str),
}

#[derive(Clone, Debug, PartialEq)]
pub struct StartBatchOperationRequest {
    pub namespace: String,
    pub job_id: JobId,
    pub reason: String,
    pub visibility_query: Option<String>,
    pub executions: Option<Vec<WorkflowExecutionRef>>,
    pub max_operations_per_second: f32,
    pub operation_type: BatchOperationType,
    pub operation_params: BatchOperationParams,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StopBatchOperationRequest {
    pub namespace: String,
    pub job_id: JobId,
    pub reason: String,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DescribeBatchOperationRequest {
    pub namespace: String,
    pub job_id: JobId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ListBatchOperationsRequest {
    pub namespace: String,
    pub page_size: usize,
    pub next_page_token: Vec<u8>,
}

type StartOperation = workflowservice::start_batch_operation_request::Operation;

/// The refusal v1.32.0 gives a request missing its operation, reason,
/// namespace or every target selector
/// (`service/worker/batcher/workflow.go:178-196 @ v1.32.0`).
pub(crate) const MISSING_PARAMETERS: &str = "must provide required parameters: BatchType,Reason,Namespace, AND one of (Query OR Executions OR TargetExecutions)";

/// The Go type name of an operation's oneof wrapper, as `%T` prints it in
/// v1.32.0's refusals (`workflowservice/v1/request_response.pb.go @ api
/// v1.63.5`).
fn operation_go_type(operation: &StartOperation) -> &'static str {
    match operation {
        StartOperation::TerminationOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_TerminationOperation"
        }
        StartOperation::SignalOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_SignalOperation"
        }
        StartOperation::CancellationOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_CancellationOperation"
        }
        StartOperation::DeletionOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_DeletionOperation"
        }
        StartOperation::ResetOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_ResetOperation"
        }
        StartOperation::UpdateWorkflowOptionsOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_UpdateWorkflowOptionsOperation"
        }
        StartOperation::UnpauseActivitiesOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_UnpauseActivitiesOperation"
        }
        StartOperation::ResetActivitiesOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_ResetActivitiesOperation"
        }
        StartOperation::UpdateActivityOptionsOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_UpdateActivityOptionsOperation"
        }
        StartOperation::CancelActivitiesOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_CancelActivitiesOperation"
        }
        StartOperation::TerminateActivitiesOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_TerminateActivitiesOperation"
        }
        StartOperation::DeleteActivitiesOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_DeleteActivitiesOperation"
        }
    }
}

/// An enum value as the Go API's `String()` prints it: the short name for a
/// value the API defines, the number otherwise
/// (`enums/v1/common.pb.go:698-708`; `enums/v1/reset.pb.go:203-215 @ api
/// v1.63.5`).
fn go_enum_name(value: i32, names: &[&'static str]) -> String {
    usize::try_from(value)
        .ok()
        .and_then(|index| names.get(index))
        .map_or_else(|| value.to_string(), |name| (*name).to_owned())
}

const EXECUTION_TYPE_GO_NAMES: &[&str] = &["Unspecified", "Workflow", "Activity"];
const RESET_TYPE_GO_NAMES: &[&str] = &["Unspecified", "FirstWorkflowTask", "LastWorkflowTask"];

fn refuse(text: impl Into<String>) -> BatchTranslateError {
    BatchTranslateError::InvalidArgument(text.into())
}

/// A nonempty selector counts even if it contains only whitespace. SQL parsing
/// follows operation validation so a second selector wins over the syntax error
/// (service/worker/batcher/workflow.go:178-332 and
/// service/frontend/workflow_handler.go:5745-5791 @ v1.32.0).
/// The batch API is enabled by default. Tokeira uses load admission in place
/// of a configured limit on open batches per namespace.
#[allow(deprecated)]
pub(crate) fn validate_start_batch_request(
    req: &workflowservice::StartBatchOperationRequest,
) -> Result<(), BatchTranslateError> {
    if let Some(
        operation @ (StartOperation::TerminateActivitiesOperation(_)
        | StartOperation::DeleteActivitiesOperation(_)
        | StartOperation::CancelActivitiesOperation(_)),
    ) = &req.operation
    {
        // `frontend.enableBatchOperationsForStandaloneActivities` is off by
        // default (workflow_handler.go:5749-5759 @ v1.32.0).
        return Err(refuse(format!(
            "The operation type {} is not supported for this namespace",
            operation_go_type(operation)
        )));
    }

    let selectors = usize::from(!req.visibility_query.is_empty())
        + usize::from(!req.executions.is_empty())
        + usize::from(!req.target_executions.is_empty());
    let Some(operation) = req
        .operation
        .as_ref()
        .filter(|_| !req.reason.is_empty() && !req.namespace.is_empty() && selectors != 0)
    else {
        return Err(refuse(MISSING_PARAMETERS));
    };
    if req.job_id.is_empty() {
        return Err(refuse("JobId is not set on request."));
    }
    if selectors > 1 {
        return Err(refuse(
            "visibility query, executions, and target executions are mutually exclusive",
        ));
    }
    // Every operation left after the gate above targets workflows.
    let workflow = enums::ExecutionType::Workflow as i32;
    if let Some((index, target)) = req
        .target_executions
        .iter()
        .enumerate()
        .find(|(_, target)| target.r#type != workflow)
    {
        return Err(refuse(format!(
            "target_executions[{index}] has type {}, but operation {} requires Workflow",
            go_enum_name(target.r#type, EXECUTION_TYPE_GO_NAMES),
            operation_go_type(operation)
        )));
    }

    const EITHER_TYPE_OR_MATCH_ALL: &str =
        "Either activity type must be set, or match all should be set to true";
    match operation {
        StartOperation::SignalOperation(op) if op.signal.is_empty() => {
            Err(refuse("must provide signal name"))
        }
        StartOperation::UpdateWorkflowOptionsOperation(op)
            if op.workflow_execution_options.is_none() =>
        {
            Err(refuse("must provide UpdateOptions"))
        }
        StartOperation::UpdateWorkflowOptionsOperation(op) if op.update_mask.is_none() => {
            Err(refuse("must provide UpdateMask"))
        }
        StartOperation::ResetOperation(op) => match &op.options {
            Some(options) if options.target.is_none() => Err(refuse("batch reset missing target")),
            Some(_) => Ok(()),
            None if matches!(
                enums::ResetType::try_from(op.reset_type),
                Ok(enums::ResetType::FirstWorkflowTask | enums::ResetType::LastWorkflowTask)
            ) =>
            {
                Ok(())
            }
            None => Err(refuse(format!(
                "unknown batch reset type {}",
                go_enum_name(op.reset_type, RESET_TYPE_GO_NAMES)
            ))),
        },
        StartOperation::UnpauseActivitiesOperation(op) => match &op.activity {
            None => Err(refuse("activity filter must be set")),
            Some(BatchUnpauseActivity::Type(activity_type)) if activity_type.is_empty() => {
                Err(refuse(EITHER_TYPE_OR_MATCH_ALL))
            }
            Some(BatchUnpauseActivity::MatchAll(false)) => Err(refuse(EITHER_TYPE_OR_MATCH_ALL)),
            Some(_) => Ok(()),
        },
        StartOperation::ResetActivitiesOperation(op) => {
            match &op.activity {
                // `GetMatchAll()` reads the same oneof, so an absent selector is
                // always refused here.
                None => Err(refuse("must provide ActivityType or MatchAll")),
                Some(proto_batch::batch_operation_reset_activities::Activity::Type(
                    activity_type,
                )) if activity_type.is_empty() => Err(refuse(EITHER_TYPE_OR_MATCH_ALL)),
                Some(proto_batch::batch_operation_reset_activities::Activity::MatchAll(false)) => {
                    Err(refuse(EITHER_TYPE_OR_MATCH_ALL))
                }
                _ => Ok(()),
            }
        }
        StartOperation::UpdateActivityOptionsOperation(op) => {
            match (op.activity_options.is_some(), op.restore_original) {
                (true, true) => {
                    return Err(refuse(
                        "cannot set both activity options and restore original",
                    ));
                }
                (false, false) => {
                    return Err(refuse(
                        "Either activity type must be set, or restore original should be set to true",
                    ));
                }
                _ => {}
            }
            match &op.activity {
                Some(BatchUpdateActivity::Type(activity_type)) if activity_type.is_empty() => {
                    Err(refuse(EITHER_TYPE_OR_MATCH_ALL))
                }
                Some(BatchUpdateActivity::MatchAll(false)) => Err(refuse(EITHER_TYPE_OR_MATCH_ALL)),
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    }?;

    if !req.visibility_query.is_empty() {
        validate_batch_query_syntax(&req.visibility_query)
            .map_err(|error| refuse(format!("invalid visibility query: {error}")))?;
    }
    Ok(())
}

#[allow(deprecated)]
pub fn start_batch_request_to_edge(
    req: workflowservice::StartBatchOperationRequest,
) -> Result<StartBatchOperationRequest, BatchTranslateError> {
    validate_start_batch_request(&req)?;

    let visibility_query = (!req.visibility_query.is_empty()).then_some(req.visibility_query);
    // The deprecated `executions` and `target_executions` both name workflow
    // runs once validation has passed, so both land in the same refs, in
    // request order (service/worker/batcher/activities.go:257-283 @ v1.32.0).
    let executions = if !req.executions.is_empty() {
        Some(
            req.executions
                .iter()
                .map(workflow_execution_to_ref)
                .collect(),
        )
    } else if !req.target_executions.is_empty() {
        Some(
            req.target_executions
                .iter()
                .map(|target| WorkflowExecutionRef {
                    workflow_id: target.business_id.clone(),
                    run_id: (!target.run_id.is_empty()).then(|| target.run_id.clone()),
                })
                .collect(),
        )
    } else {
        None
    };

    let (operation_type, operation_params) = match req
        .operation
        .ok_or_else(|| refuse(MISSING_PARAMETERS))?
    {
        workflowservice::start_batch_operation_request::Operation::TerminationOperation(
            op,
        ) => {
            let details = op
                .details
                .as_ref()
                .map(tokeira_proto::conversions::common::payloads_to_domain);
            (
                BatchOperationType::Terminate,
                BatchOperationParams::Terminate {
                    details,
                    identity: op.identity,
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::CancellationOperation(
            op,
        ) => (
            BatchOperationType::Cancel,
            BatchOperationParams::Cancel {
                identity: op.identity,
            },
        ),
        workflowservice::start_batch_operation_request::Operation::SignalOperation(op) => {
            let input = op
                .input
                .as_ref()
                .map(tokeira_proto::conversions::common::payloads_to_domain);
            (
                BatchOperationType::Signal,
                BatchOperationParams::Signal {
                    signal_name: op.signal,
                    input,
                    identity: op.identity,
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::DeletionOperation(
            op,
        ) => (
            BatchOperationType::Delete,
            BatchOperationParams::Delete {
                identity: op.identity,
            },
        ),
        workflowservice::start_batch_operation_request::Operation::ResetOperation(op) => {
            let target = reset_target_from_proto(&op)?;
            // Unlike a target's merge fault, a disabled feature prevents
            // the batch itself from starting (service/frontend/workflow_handler.go:5828-5849 @ v1.32.0).
            refuse_time_skipping(post_reset_time_skipping(&op.post_reset_operations))?;
            // The batcher sends these operations with every workflow's reset,
            // which checks them as a direct reset does, so an operation a
            // reset refuses still starts the batch and fails each workflow's
            // reset (`service/worker/batcher/activities.go:739-750 @ v1.32.0`).
            // Tokeira translates them once here and keeps a refusal for each
            // workflow to report.
            let post_reset_overrides =
                crate::grpc::translate::post_reset_versioning_overrides(op.post_reset_operations)
                    .map(|changes| {
                        changes
                            .into_iter()
                            .map(|change| BatchPostResetOverride {
                                checks_membership: matches!(
                                    &change,
                                    crate::translate::VersioningOverrideChange::Set(override_)
                                        if override_.checks_membership()
                                ),
                                change: kernel_override_change(change),
                            })
                            .collect()
                    })
                    .map_err(|error| match error {
                        ProtoConversionError::InvalidArgument(message) => message,
                        other => other.to_string(),
                    });
            // The batcher forwards the reapply settings of `options`, or the
            // deprecated reapply type alone when `options` is unset, into each
            // reset (`service/worker/batcher/activities.go:718-747 @ v1.32.0`).
            #[allow(deprecated)]
            let (reapply_type, reapply_exclude_types) = match &op.options {
                Some(options) => (
                    options.reset_reapply_type,
                    options.reset_reapply_exclude_types.as_slice(),
                ),
                None => (op.reset_reapply_type, &[][..]),
            };
            let reapply_exclusions =
                crate::grpc::translate::reset_reapply_exclusions(
                    reapply_type,
                    reapply_exclude_types,
                );
            (
                BatchOperationType::Reset,
                BatchOperationParams::Reset {
                    identity: op.identity,
                    target,
                    reason: req.reason.clone(),
                    post_reset_overrides,
                    reapply_exclusions,
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::UpdateWorkflowOptionsOperation(
            op,
        ) => {
            let config = op.workflow_execution_options.as_ref()
                .and_then(|options| options.time_skipping_config.as_ref());
            refuse_time_skipping(config)?;
            // The batch validator requires both the options and the mask
            // (service/worker/batcher/workflow.go:246-252 @ v1.32.0).
            // Each item then calls the options update with them
            // (service/worker/batcher/activities.go:780-791 @ v1.32.0), which
            // raises any fault in them. The faults are carried to each item,
            // so the batch starts and every item answers as that call would.
            let update = crate::grpc::translate::workflow_execution_options_change(
                op.workflow_execution_options,
                op.update_mask,
            );
            let faults = tokeira_runtime::BatchOptionsFaults {
                request: update
                    .mask_fault
                    .map(|fault| format!("error parsing UpdateMask: {fault}"))
                    .or(update.priority_fault.map(|fault| fault.to_string())),
                versioning_override: update.override_fault,
                implied_pinned: update.implied_pinned,
                membership: update.checked_override.as_ref()
                    .filter(|value| value.checks_membership())
                    .and_then(|value| crate::translate::to_internal::versioning_override_to_kernel(value).membership_version().cloned()),
                merge: update.merge_fault,
            };
            let versioning_override = kernel_override_change(update.versioning_override);
            let priority = match update.priority {
                crate::translate::PriorityChange::Unchanged => {
                    tokeira_runtime::BatchPriorityChange::Unchanged
                }
                crate::translate::PriorityChange::Replace(priority) => {
                    tokeira_runtime::BatchPriorityChange::Replace(priority.map(|priority| {
                        tokeira_kernel::Priority {
                            priority_key: priority.priority_key,
                            fairness_key: priority.fairness_key,
                            fairness_weight: priority.fairness_weight,
                        }
                    }))
                }
                crate::translate::PriorityChange::Patch {
                    priority_key,
                    fairness_key,
                    fairness_weight,
                } => tokeira_runtime::BatchPriorityChange::Patch {
                    priority_key,
                    fairness_key,
                    fairness_weight,
                },
            };
            (
                BatchOperationType::UpdateWorkflowExecutionOptions,
                BatchOperationParams::UpdateWorkflowExecutionOptions {
                    identity: op.identity,
                    versioning_override,
                    priority,
                    faults,
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::UnpauseActivitiesOperation(
            op,
        ) => {
            let target = match op
                .activity
                .ok_or(BatchTranslateError::MissingField(
                    "BatchOperationUnpauseActivities.activity",
                ))?
            {
                BatchUnpauseActivity::Type(activity_type) if !activity_type.is_empty() => {
                    tokeira_kernel::ActivityControlTarget::Type(activity_type)
                }
                BatchUnpauseActivity::MatchAll(true) => {
                    tokeira_kernel::ActivityControlTarget::All
                }
                _ => {
                    return Err(BatchTranslateError::InvalidArgument(
                        "batch unpause activity selector must be a non-empty type or match_all=true"
                            .to_string(),
                    ));
                }
            };
            (
                BatchOperationType::UnpauseActivity,
                BatchOperationParams::UnpauseActivity {
                    identity: op.identity,
                    target,
                    reset_attempts: op.reset_attempts,
                    reset_heartbeat: op.reset_heartbeat,
                    jitter: crate::grpc::translate::proto_duration_value(op.jitter.as_ref()),
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::ResetActivitiesOperation(op) => {
            // The batcher forwards a ResetActivity. That operation always resets
            // attempts, irrespective of the batch's reset_attempts field
            // (service/worker/batcher/activities.go:792-815 @ v1.32.0).
            let target = match op.activity {
                Some(BatchResetActivity::Type(kind)) if !kind.is_empty() => {
                    tokeira_kernel::ActivityControlTarget::Type(kind)
                }
                Some(BatchResetActivity::MatchAll(true)) => {
                    tokeira_kernel::ActivityControlTarget::All
                }
                None => return Err(refuse("must provide ActivityType or MatchAll")),
                _ => {
                    return Err(refuse(
                        "Either activity type must be set, or match all should be set to true",
                    ));
                }
            };
            (
                BatchOperationType::ResetActivity,
                BatchOperationParams::ResetActivity {
                    identity: op.identity,
                    target,
                    reset_heartbeat: op.reset_heartbeat,
                    keep_paused: op.keep_paused,
                    jitter: crate::grpc::translate::proto_duration_value(op.jitter.as_ref()),
                    restore_original_options: op.restore_original_options,
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::UpdateActivityOptionsOperation(
            op,
        ) => {
            let target = match op
                .activity
                .ok_or(BatchTranslateError::MissingField(
                    "BatchOperationUpdateActivityOptions.activity",
                ))?
            {
                BatchUpdateActivity::Type(activity_type) if !activity_type.trim().is_empty() => {
                    crate::translate::ActivityTarget::Type(activity_type)
                }
                BatchUpdateActivity::MatchAll(true) => crate::translate::ActivityTarget::MatchAll,
                _ => {
                    return Err(BatchTranslateError::InvalidArgument(
                        "batch update activity selector must be a non-empty type or match_all=true"
                            .to_string(),
                    ));
                }
            };
            let update_mask = op.update_mask.map(|mask| mask.paths).unwrap_or_default();
            let options = op
                .activity_options
                .as_ref()
                .map(|options| {
                    crate::grpc::translate::activity_options_patch_to_edge(
                        options,
                        &update_mask,
                        op.restore_original,
                    )
                })
                .transpose()
                .map_err(|error| BatchTranslateError::InvalidArgument(error.to_string()))?;
            let patch = crate::workflow_service::build_activity_options_patch(
                target,
                options.as_ref(),
                crate::grpc::translate::retry_interval_checks(op.activity_options.as_ref(), &update_mask),
                &update_mask,
                op.restore_original,
                // StartBatchOperation rejects restore_original combined with a
                // populated options body up front (TestActivityBatchUpdateOptionsFailed).
                true,
            )
            .map_err(|error| BatchTranslateError::InvalidArgument(error.to_string()))?;
            (
                BatchOperationType::UpdateActivityOptions,
                BatchOperationParams::UpdateActivityOptions {
                    identity: op.identity,
                    patch,
                },
            )
        }
        // Refused by the operation gate in `validate_start_batch_request`.
        operation @ (StartOperation::CancelActivitiesOperation(_)
        | StartOperation::TerminateActivitiesOperation(_)
        | StartOperation::DeleteActivitiesOperation(_)) => {
            return Err(refuse(format!(
                "The operation type {} is not supported for this namespace",
                operation_go_type(&operation)
            )));
        }
    };

    Ok(StartBatchOperationRequest {
        namespace: req.namespace,
        job_id: JobId(req.job_id),
        reason: req.reason,
        visibility_query,
        executions,
        max_operations_per_second: req.max_operations_per_second,
        operation_type,
        operation_params,
    })
}

pub fn stop_batch_request_to_edge(
    req: workflowservice::StopBatchOperationRequest,
) -> Result<StopBatchOperationRequest, BatchTranslateError> {
    if req.namespace.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("namespace"));
    }
    if req.job_id.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("job_id"));
    }
    Ok(StopBatchOperationRequest {
        namespace: req.namespace,
        job_id: JobId(req.job_id),
        reason: req.reason,
        identity: req.identity,
    })
}

pub fn describe_batch_request_to_edge(
    req: workflowservice::DescribeBatchOperationRequest,
) -> Result<DescribeBatchOperationRequest, BatchTranslateError> {
    if req.namespace.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("namespace"));
    }
    if req.job_id.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("job_id"));
    }
    Ok(DescribeBatchOperationRequest {
        namespace: req.namespace,
        job_id: JobId(req.job_id),
    })
}

pub fn list_batch_request_to_edge(
    req: workflowservice::ListBatchOperationsRequest,
) -> Result<ListBatchOperationsRequest, BatchTranslateError> {
    if req.namespace.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("namespace"));
    }
    Ok(ListBatchOperationsRequest {
        namespace: req.namespace,
        // The frontend replaces a page size of zero, below zero, or above
        // `frontend.visibilityMaxPageSize` with that maximum
        // (service/frontend/workflow_handler.go:6229-6232 @ v1.32.0).
        page_size: usize::try_from(req.page_size)
            .ok()
            .filter(|size| (1..=FRONTEND_VISIBILITY_MAX_PAGE_SIZE).contains(size))
            .unwrap_or(FRONTEND_VISIBILITY_MAX_PAGE_SIZE),
        next_page_token: req.next_page_token,
    })
}

pub fn describe_batch_response_to_proto(
    snapshot: BatchOperationSnapshot,
) -> workflowservice::DescribeBatchOperationResponse {
    // The echo of the start's selector: the query, or each target as a
    // workflow execution in request order
    // (service/frontend/workflow_handler.go:6008-6031, 6146-6155 @ v1.32.0).
    workflowservice::DescribeBatchOperationResponse {
        executions: snapshot
            .executions
            .unwrap_or_default()
            .into_iter()
            .map(|execution| proto_common::Execution {
                r#type: enums::ExecutionType::Workflow as i32,
                business_id: execution.workflow_id,
                run_id: execution.run_id.unwrap_or_default(),
            })
            .collect(),
        query: snapshot.visibility_query.unwrap_or_default(),
        operation_type: batch_operation_type_to_proto(snapshot.operation_type) as i32,
        job_id: snapshot.job_id.0,
        state: batch_operation_state_to_proto(snapshot.state) as i32,
        start_time: Some(tokeira_proto::conversions::common::to_proto_timestamp(
            snapshot.start_time,
        )),
        close_time: snapshot
            .close_time
            .map(tokeira_proto::conversions::common::to_proto_timestamp),
        total_operation_count: snapshot.total_operation_count as i64,
        complete_operation_count: snapshot.complete_operation_count as i64,
        failure_operation_count: snapshot.failure_operation_count as i64,
        identity: snapshot.identity,
        reason: snapshot.reason,
    }
}

pub fn list_batch_response_to_proto(
    entries: Vec<BatchOperationInfo>,
    next_page_token: Option<Vec<u8>>,
) -> workflowservice::ListBatchOperationsResponse {
    workflowservice::ListBatchOperationsResponse {
        operation_info: entries.into_iter().map(batch_info_to_proto).collect(),
        next_page_token: next_page_token.unwrap_or_default(),
    }
}

/// The wire type of a batch. Every workflow operation reports its
/// `*_WORKFLOW` value (service/frontend/workflow_handler.go:7035-7068
/// @ v1.32.0). The deprecated values 1-6 are never emitted: they exist in
/// v1.32.0 only to read batches recorded by older servers, and Tokeira's batch
/// store is process-local, so no such batch exists.
pub fn batch_operation_type_to_proto(value: BatchOperationType) -> enums::BatchOperationType {
    match value {
        BatchOperationType::Terminate => enums::BatchOperationType::TerminateWorkflow,
        BatchOperationType::Cancel => enums::BatchOperationType::CancelWorkflow,
        BatchOperationType::Signal => enums::BatchOperationType::SignalWorkflow,
        BatchOperationType::Delete => enums::BatchOperationType::DeleteWorkflow,
        BatchOperationType::Reset => enums::BatchOperationType::ResetWorkflow,
        BatchOperationType::UpdateWorkflowExecutionOptions => {
            enums::BatchOperationType::UpdateWorkflowExecutionOptions
        }
        BatchOperationType::UnpauseActivity => enums::BatchOperationType::UnpauseActivity,
        BatchOperationType::ResetActivity => enums::BatchOperationType::ResetActivity,
        BatchOperationType::UpdateActivityOptions => {
            enums::BatchOperationType::UpdateActivityOptions
        }
    }
}

pub fn batch_operation_state_to_proto(value: BatchOperationState) -> enums::BatchOperationState {
    match value {
        BatchOperationState::Running => enums::BatchOperationState::Running,
        BatchOperationState::Completed => enums::BatchOperationState::Completed,
        BatchOperationState::Failed => enums::BatchOperationState::Failed,
    }
}

// Only an empty run ID means the current run. Any other text reaches the
// item's call as sent, which refuses one that is not a UUID
// (service/worker/batcher/activities.go:255-300 @ v1.32.0).
fn workflow_execution_to_ref(value: &proto_common::WorkflowExecution) -> WorkflowExecutionRef {
    WorkflowExecutionRef {
        workflow_id: value.workflow_id.clone(),
        run_id: (!value.run_id.is_empty()).then(|| value.run_id.clone()),
    }
}

fn batch_info_to_proto(value: BatchOperationInfo) -> proto_batch::BatchOperationInfo {
    proto_batch::BatchOperationInfo {
        operation_type: batch_operation_type_to_proto(value.operation_type) as i32,
        job_id: value.job_id.0,
        state: batch_operation_state_to_proto(value.state) as i32,
        start_time: Some(tokeira_proto::conversions::common::to_proto_timestamp(
            value.start_time,
        )),
        close_time: value
            .close_time
            .map(tokeira_proto::conversions::common::to_proto_timestamp),
    }
}

fn kernel_override_change(
    change: crate::translate::VersioningOverrideChange,
) -> tokeira_kernel::VersioningOverrideChange {
    match change {
        crate::translate::VersioningOverrideChange::Unchanged => {
            tokeira_kernel::VersioningOverrideChange::Unchanged
        }
        crate::translate::VersioningOverrideChange::Set(override_) => {
            tokeira_kernel::VersioningOverrideChange::Set(
                crate::translate::to_internal::versioning_override_to_kernel(&override_),
            )
        }
        crate::translate::VersioningOverrideChange::Clear => {
            tokeira_kernel::VersioningOverrideChange::Clear
        }
        crate::translate::VersioningOverrideChange::SetImpliedPinned => {
            tokeira_kernel::VersioningOverrideChange::SetImpliedPinned
        }
    }
}

// v1.62-sync: reads deprecated `BatchOperationReset.reset_type` for wire-compat
// with v0.4-era SDK batch operation clients. v1.62 replaces the flat enum with
// the nested `options.target` oneof; the code above prefers the new shape and
// falls back to the deprecated field only when the new shape is absent.
#[allow(deprecated)]
fn reset_target_from_proto(
    value: &proto_batch::BatchOperationReset,
) -> Result<BatchResetTarget, BatchTranslateError> {
    if let Some(options) = &value.options {
        return match options.target.as_ref() {
            Some(ProtoResetTarget::WorkflowTaskId(event_id)) => {
                Ok(BatchResetTarget::WorkflowTaskId(*event_id))
            }
            Some(ProtoResetTarget::FirstWorkflowTask(_)) => Ok(BatchResetTarget::FirstWorkflowTask),
            Some(ProtoResetTarget::LastWorkflowTask(_)) => Ok(BatchResetTarget::LastWorkflowTask),
            Some(ProtoResetTarget::BuildId(build_id)) => {
                Ok(BatchResetTarget::BuildId(build_id.clone()))
            }
            None => Err(BatchTranslateError::MissingField("reset.options.target")),
        };
    }

    match enums::ResetType::try_from(value.reset_type).unwrap_or(enums::ResetType::Unspecified) {
        enums::ResetType::FirstWorkflowTask => Ok(BatchResetTarget::FirstWorkflowTask),
        enums::ResetType::LastWorkflowTask => Ok(BatchResetTarget::LastWorkflowTask),
        enums::ResetType::Unspecified => Err(BatchTranslateError::MissingField(
            "reset.options.target or reset_type",
        )),
    }
}

#[cfg(test)]
// The deprecated `executions` selector is still a valid start selector.
#[allow(deprecated)]
mod tests {
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokeira_proto::{
        enums::ResetReapplyType as Reapply,
        public::temporal::api::{
            deployment::v1::WorkerDeploymentVersion, workflow::v1 as workflow,
        },
    };
    use tokeira_runtime::ResetReapplyExclusions;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn batch_activity_selectors_reach_every_pending_activity() {
        let params = |operation| {
            start_batch_request_to_edge(workflowservice::StartBatchOperationRequest {
                namespace: "default".into(),
                job_id: "job".into(),
                reason: "maintenance".into(),
                visibility_query: "WorkflowId = 'wf'".into(),
                operation: Some(operation),
                ..Default::default()
            })
            .expect("valid batch")
            .operation_params
        };
        assert!(matches!(
            params(StartOperation::ResetActivitiesOperation(
                proto_batch::BatchOperationResetActivities {
                    activity: Some(BatchResetActivity::MatchAll(true)),
                    reset_heartbeat: true,
                    keep_paused: true,
                    restore_original_options: true,
                    ..Default::default()
                }
            )),
            BatchOperationParams::ResetActivity {
                target: tokeira_kernel::ActivityControlTarget::All,
                reset_heartbeat: true,
                keep_paused: true,
                restore_original_options: true,
                ..
            }
        ));
        assert!(matches!(
            params(StartOperation::UnpauseActivitiesOperation(
                proto_batch::BatchOperationUnpauseActivities {
                    activity: Some(BatchUnpauseActivity::MatchAll(true)),
                    ..Default::default()
                }
            )),
            BatchOperationParams::UnpauseActivity {
                target: tokeira_kernel::ActivityControlTarget::All,
                ..
            }
        ));
        let update = params(StartOperation::UpdateActivityOptionsOperation(
            proto_batch::BatchOperationUpdateActivityOptions {
                activity: Some(BatchUpdateActivity::MatchAll(true)),
                restore_original: true,
                ..Default::default()
            },
        ));
        assert!(matches!(
            update,
            BatchOperationParams::UpdateActivityOptions { patch, .. }
                if matches!(patch.target, tokeira_kernel::ActivityControlTarget::All)
        ));
    }

    fn sample_snapshot(
        operation_type: BatchOperationType,
        state: BatchOperationState,
    ) -> BatchOperationSnapshot {
        BatchOperationSnapshot {
            job_id: JobId("job-1".to_string()),
            namespace_id: tokeira_types::NamespaceId(Uuid::nil()),
            operation_type,
            state,
            start_time: OffsetDateTime::UNIX_EPOCH,
            close_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(5)),
            total_operation_count: 10,
            complete_operation_count: 7,
            failure_operation_count: 3,
            identity: "starter".to_string(),
            reason: "reason".to_string(),
            visibility_query: None,
            executions: None,
        }
    }

    fn arb_operation_type() -> impl Strategy<Value = BatchOperationType> {
        prop_oneof![
            Just(BatchOperationType::Terminate),
            Just(BatchOperationType::Cancel),
            Just(BatchOperationType::Signal),
            Just(BatchOperationType::Delete),
            Just(BatchOperationType::Reset),
            Just(BatchOperationType::UpdateWorkflowExecutionOptions),
            Just(BatchOperationType::UnpauseActivity),
            Just(BatchOperationType::ResetActivity),
            Just(BatchOperationType::UpdateActivityOptions),
        ]
    }

    fn arb_operation_state() -> impl Strategy<Value = BatchOperationState> {
        prop_oneof![
            Just(BatchOperationState::Running),
            Just(BatchOperationState::Completed),
            Just(BatchOperationState::Failed),
        ]
    }

    #[test]
    fn standalone_activity_operations_are_refused_first() {
        let operations = [
            (
                workflowservice::start_batch_operation_request::Operation::CancelActivitiesOperation(
                    proto_batch::BatchOperationCancelActivities::default(),
                ),
                "CancelActivitiesOperation",
            ),
            (
                workflowservice::start_batch_operation_request::Operation::TerminateActivitiesOperation(
                    proto_batch::BatchOperationTerminateActivities::default(),
                ),
                "TerminateActivitiesOperation",
            ),
            (
                workflowservice::start_batch_operation_request::Operation::DeleteActivitiesOperation(
                    proto_batch::BatchOperationDeleteActivities::default(),
                ),
                "DeleteActivitiesOperation",
            ),
        ];
        for (operation, name) in operations {
            // Nothing else is set: the gate answers before any other check.
            let request = workflowservice::StartBatchOperationRequest {
                operation: Some(operation),
                ..Default::default()
            };
            let error = start_batch_request_to_edge(request).expect_err("refused");
            assert_eq!(
                error.to_string(),
                format!(
                    "The operation type *workflowservice.StartBatchOperationRequest_{name} is not supported for this namespace"
                )
            );
        }
    }

    // Feature: v132-batch-operations-and-workers, Property 1: workflow batch types are total and never legacy
    proptest! {
        #[test]
        fn property_workflow_batch_types_are_total_and_never_legacy(
            operation_type in arb_operation_type(),
        ) {
            let wire = batch_operation_type_to_proto(operation_type);
            let expected = match operation_type {
                BatchOperationType::Terminate => enums::BatchOperationType::TerminateWorkflow,
                BatchOperationType::Cancel => enums::BatchOperationType::CancelWorkflow,
                BatchOperationType::Signal => enums::BatchOperationType::SignalWorkflow,
                BatchOperationType::Delete => enums::BatchOperationType::DeleteWorkflow,
                BatchOperationType::Reset => enums::BatchOperationType::ResetWorkflow,
                BatchOperationType::UpdateWorkflowExecutionOptions => {
                    enums::BatchOperationType::UpdateWorkflowExecutionOptions
                }
                BatchOperationType::UnpauseActivity => enums::BatchOperationType::UnpauseActivity,
                BatchOperationType::ResetActivity => enums::BatchOperationType::ResetActivity,
                BatchOperationType::UpdateActivityOptions => {
                    enums::BatchOperationType::UpdateActivityOptions
                }
            };
            prop_assert_eq!(wire, expected);
            prop_assert!(!(1..=6).contains(&(wire as i32)));
        }
    }

    /// Generated parts of a start request; every operation's own fields are
    /// drawn from their refused and admitted shapes.
    fn arb_operation() -> impl Strategy<Value = Option<StartOperation>> {
        let activity_type = prop_oneof![Just(String::new()), Just("act".to_owned())];
        prop_oneof![
            Just(None),
            Just(Some(StartOperation::TerminationOperation(
                Default::default()
            ))),
            Just(Some(StartOperation::CancellationOperation(
                Default::default()
            ))),
            Just(Some(StartOperation::DeletionOperation(Default::default()))),
            prop_oneof![Just(String::new()), Just("sig".to_owned())].prop_map(|signal| {
                Some(StartOperation::SignalOperation(
                    proto_batch::BatchOperationSignal {
                        signal,
                        ..Default::default()
                    },
                ))
            }),
            (any::<bool>(), any::<bool>()).prop_map(|(options, mask)| {
                Some(StartOperation::UpdateWorkflowOptionsOperation(
                    proto_batch::BatchOperationUpdateWorkflowExecutionOptions {
                        workflow_execution_options: options.then(Default::default),
                        update_mask: mask.then(Default::default),
                        ..Default::default()
                    },
                ))
            }),
            (0u8..3, -1i32..5).prop_map(|(shape, reset_type)| {
                let options = match shape {
                    0 => None,
                    1 => Some(proto_common::ResetOptions::default()),
                    _ => Some(proto_common::ResetOptions {
                        target: Some(ProtoResetTarget::FirstWorkflowTask(())),
                        ..Default::default()
                    }),
                };
                Some(StartOperation::ResetOperation(
                    proto_batch::BatchOperationReset {
                        options,
                        reset_type,
                        ..Default::default()
                    },
                ))
            }),
            (0u8..4, activity_type.clone()).prop_map(|(shape, activity_type)| {
                let activity = match shape {
                    0 => None,
                    1 => Some(BatchUnpauseActivity::Type(activity_type)),
                    2 => Some(BatchUnpauseActivity::MatchAll(false)),
                    _ => Some(BatchUnpauseActivity::MatchAll(true)),
                };
                Some(StartOperation::UnpauseActivitiesOperation(
                    proto_batch::BatchOperationUnpauseActivities {
                        activity,
                        ..Default::default()
                    },
                ))
            }),
            (0u8..4, activity_type.clone()).prop_map(|(shape, activity_type)| {
                use proto_batch::batch_operation_reset_activities::Activity;
                let activity = match shape {
                    0 => None,
                    1 => Some(Activity::Type(activity_type)),
                    2 => Some(Activity::MatchAll(false)),
                    _ => Some(Activity::MatchAll(true)),
                };
                Some(StartOperation::ResetActivitiesOperation(
                    proto_batch::BatchOperationResetActivities {
                        activity,
                        ..Default::default()
                    },
                ))
            }),
            (0u8..4, activity_type, any::<bool>(), any::<bool>()).prop_map(
                |(shape, activity_type, options, restore_original)| {
                    let activity = match shape {
                        0 => None,
                        1 => Some(BatchUpdateActivity::Type(activity_type)),
                        2 => Some(BatchUpdateActivity::MatchAll(false)),
                        _ => Some(BatchUpdateActivity::MatchAll(true)),
                    };
                    Some(StartOperation::UpdateActivityOptionsOperation(
                        proto_batch::BatchOperationUpdateActivityOptions {
                            activity,
                            activity_options: options.then(Default::default),
                            restore_original,
                            ..Default::default()
                        },
                    ))
                }
            ),
            Just(Some(StartOperation::TerminateActivitiesOperation(
                Default::default()
            ))),
            Just(Some(StartOperation::CancelActivitiesOperation(
                Default::default()
            ))),
            Just(Some(StartOperation::DeleteActivitiesOperation(
                Default::default()
            ))),
        ]
    }

    fn arb_text() -> impl Strategy<Value = String> {
        prop_oneof![Just(String::new()), Just("x".to_owned())]
    }

    fn arb_start_request() -> impl Strategy<Value = workflowservice::StartBatchOperationRequest> {
        (
            arb_operation(),
            arb_text(),
            arb_text(),
            arb_text(),
            prop_oneof![
                Just(String::new()),
                Just("   ".to_owned()),
                Just("()".to_owned()),
                Just("UnknownAttribute = 'w'".to_owned()),
                Just("WorkflowType = 'w'".to_owned())
            ],
            0usize..3,
            proptest::collection::vec(-1i32..4, 0..3),
        )
            .prop_map(
                |(operation, reason, namespace, job_id, visibility_query, executions, targets)| {
                    workflowservice::StartBatchOperationRequest {
                        operation,
                        reason,
                        namespace,
                        job_id,
                        visibility_query,
                        executions: (0..executions)
                            .map(|index| proto_common::WorkflowExecution {
                                workflow_id: format!("wf-{index}"),
                                run_id: String::new(),
                            })
                            .collect(),
                        target_executions: targets
                            .into_iter()
                            .enumerate()
                            .map(|(index, r#type)| proto_common::Execution {
                                r#type,
                                business_id: format!("wf-{index}"),
                                run_id: String::new(),
                            })
                            .collect(),
                        ..Default::default()
                    }
                },
            )
    }

    fn reference_refusal(req: &workflowservice::StartBatchOperationRequest) -> Option<String> {
        let go_type = |name: &str| format!("*workflowservice.StartBatchOperationRequest_{name}");
        let name = req.operation.as_ref().map(|operation| match operation {
            StartOperation::TerminationOperation(_) => "TerminationOperation",
            StartOperation::SignalOperation(_) => "SignalOperation",
            StartOperation::CancellationOperation(_) => "CancellationOperation",
            StartOperation::DeletionOperation(_) => "DeletionOperation",
            StartOperation::ResetOperation(_) => "ResetOperation",
            StartOperation::UpdateWorkflowOptionsOperation(_) => "UpdateWorkflowOptionsOperation",
            StartOperation::UnpauseActivitiesOperation(_) => "UnpauseActivitiesOperation",
            StartOperation::ResetActivitiesOperation(_) => "ResetActivitiesOperation",
            StartOperation::UpdateActivityOptionsOperation(_) => "UpdateActivityOptionsOperation",
            StartOperation::CancelActivitiesOperation(_) => "CancelActivitiesOperation",
            StartOperation::TerminateActivitiesOperation(_) => "TerminateActivitiesOperation",
            StartOperation::DeleteActivitiesOperation(_) => "DeleteActivitiesOperation",
        });
        if let Some(
            name @ ("CancelActivitiesOperation"
            | "TerminateActivitiesOperation"
            | "DeleteActivitiesOperation"),
        ) = name
        {
            return Some(format!(
                "The operation type {} is not supported for this namespace",
                go_type(name)
            ));
        }
        let selectors = [
            !req.visibility_query.is_empty(),
            !req.executions.is_empty(),
            !req.target_executions.is_empty(),
        ]
        .into_iter()
        .filter(|set| *set)
        .count();
        if name.is_none() || req.reason.is_empty() || req.namespace.is_empty() || selectors == 0 {
            return Some(MISSING_PARAMETERS.to_owned());
        }
        if req.job_id.is_empty() {
            return Some("JobId is not set on request.".to_owned());
        }
        if selectors > 1 {
            return Some(
                "visibility query, executions, and target executions are mutually exclusive"
                    .to_owned(),
            );
        }
        for (index, target) in req.target_executions.iter().enumerate() {
            let type_name = match target.r#type {
                0 => "Unspecified".to_owned(),
                1 => continue,
                2 => "Activity".to_owned(),
                other => other.to_string(),
            };
            return Some(format!(
                "target_executions[{index}] has type {type_name}, but operation {} requires Workflow",
                go_type(name.expect("checked above"))
            ));
        }
        let either = "Either activity type must be set, or match all should be set to true";
        let operation_refusal = match req.operation.as_ref().expect("checked above") {
            StartOperation::SignalOperation(op) if op.signal.is_empty() => {
                Some("must provide signal name".to_owned())
            }
            StartOperation::UpdateWorkflowOptionsOperation(op) => {
                if op.workflow_execution_options.is_none() {
                    Some("must provide UpdateOptions".to_owned())
                } else if op.update_mask.is_none() {
                    Some("must provide UpdateMask".to_owned())
                } else {
                    None
                }
            }
            StartOperation::ResetOperation(op) => match &op.options {
                Some(options) => options
                    .target
                    .is_none()
                    .then(|| "batch reset missing target".to_owned()),
                None => match op.reset_type {
                    1 | 2 => None,
                    0 => Some("unknown batch reset type Unspecified".to_owned()),
                    other => Some(format!("unknown batch reset type {other}")),
                },
            },
            StartOperation::UnpauseActivitiesOperation(op) => match &op.activity {
                None => Some("activity filter must be set".to_owned()),
                Some(BatchUnpauseActivity::Type(t)) if t.is_empty() => Some(either.to_owned()),
                Some(BatchUnpauseActivity::MatchAll(false)) => Some(either.to_owned()),
                Some(_) => None,
            },
            StartOperation::ResetActivitiesOperation(op) => {
                use proto_batch::batch_operation_reset_activities::Activity;
                match &op.activity {
                    None => Some("must provide ActivityType or MatchAll".to_owned()),
                    Some(Activity::Type(t)) if t.is_empty() => Some(either.to_owned()),
                    Some(Activity::MatchAll(false)) => Some(either.to_owned()),
                    Some(_) => None,
                }
            }
            StartOperation::UpdateActivityOptionsOperation(op) => {
                if op.activity_options.is_some() && op.restore_original {
                    Some("cannot set both activity options and restore original".to_owned())
                } else if op.activity_options.is_none() && !op.restore_original {
                    Some(
                        "Either activity type must be set, or restore original should be set to true"
                            .to_owned(),
                    )
                } else {
                    match &op.activity {
                        Some(BatchUpdateActivity::Type(t)) if t.is_empty() => {
                            Some(either.to_owned())
                        }
                        Some(BatchUpdateActivity::MatchAll(false)) => Some(either.to_owned()),
                        _ => None,
                    }
                }
            }
            _ => None,
        };
        operation_refusal.or_else(|| {
            let position = match req.visibility_query.as_str() {
                "()" => 29,
                blank if !blank.is_empty() && blank.trim().is_empty() => 27 + blank.len(),
                _ => return None,
            };
            Some(format!(
                "invalid visibility query: syntax error at position {position}"
            ))
        })
    }

    // Feature: v132-batch-operations-and-workers, Property 2: start validation agrees with the reference order
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]
        #[test]
        fn property_start_validation_agrees_with_the_reference_order(
            request in arb_start_request(),
            blank in "[ \t\n]{1,16}",
        ) {
            let expected = reference_refusal(&request);
            let validated = validate_start_batch_request(&request).err().map(|error| error.to_string());
            prop_assert_eq!(&validated, &expected);
            if let Some(expected) = expected {
                let translated = start_batch_request_to_edge(request).err().map(|error| error.to_string());
                prop_assert_eq!(translated, Some(expected));
            }
            // Reach both blank-query branches on every run, independent of earlier faults.
            let mut request = workflowservice::StartBatchOperationRequest {
                operation: Some(StartOperation::TerminationOperation(Default::default())),
                namespace: "ns".into(),
                reason: "cleanup".into(),
                job_id: "job".into(),
                visibility_query: blank,
                ..Default::default()
            };
            for with_executions in [false, true] {
                if with_executions {
                    request.executions.push(Default::default());
                }
                let error = start_batch_request_to_edge(request.clone()).unwrap_err();
                prop_assert_eq!(Some(error.to_string()), reference_refusal(&request));
            }
        }
    }

    #[test]
    fn batch_accepts_nul_in_queries_explicit_targets_and_job_ids() {
        let mut request = batch_reset_request(None);
        request.visibility_query = r"WorkflowId IN ('keep','x\0')".into();
        start_batch_request_to_edge(request.clone()).unwrap();
        request.job_id.push('\0');
        start_batch_request_to_edge(request.clone()).unwrap();
        request.visibility_query.clear();
        request.target_executions.push(proto_common::Execution {
            r#type: enums::ExecutionType::Workflow as i32,
            business_id: "w\0".into(),
            ..Default::default()
        });
        start_batch_request_to_edge(request).unwrap();
    }

    #[test]
    fn nul_in_a_batch_override_is_an_item_fault() {
        let mut request = batch_reset_request(None);
        request.operation = Some(StartOperation::UpdateWorkflowOptionsOperation(
            proto_batch::BatchOperationUpdateWorkflowExecutionOptions {
                workflow_execution_options: Some(workflow::WorkflowExecutionOptions {
                    versioning_override: Some(workflow::VersioningOverride {
                        r#override: Some(workflow::versioning_override::Override::Pinned(
                            workflow::versioning_override::PinnedOverride {
                                behavior:
                                    workflow::versioning_override::PinnedOverrideBehavior::Pinned
                                        as i32,
                                version: Some(WorkerDeploymentVersion {
                                    deployment_name: "deploy".into(),
                                    build_id: "build\0".into(),
                                }),
                            },
                        )),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["versioning_override".into()],
                }),
                ..Default::default()
            },
        ));
        let batch = start_batch_request_to_edge(request).unwrap();
        let BatchOperationParams::UpdateWorkflowExecutionOptions { faults, .. } =
            batch.operation_params
        else {
            panic!("expected an options update")
        };
        assert_eq!(
            faults.versioning_override.as_deref(),
            Some("BuildId must not contain the NUL character (U+0000).")
        );
    }

    #[test]
    fn batch_query_requires_a_condition_but_does_not_resolve_names() {
        let mut request = batch_reset_request(None);
        for (query, error) in [
            ("()", "syntax error at position 29"),
            ("WorkflowId =", "syntax error at position 39"),
            (
                "ORDER BY WorkflowId",
                "syntax error at position 32 near 'order'",
            ),
            (
                "GROUP BY WorkflowType",
                "syntax error at position 32 near 'group'",
            ),
            (
                &"(".repeat(200),
                "max nesting level reached at position 227",
            ),
        ] {
            request.visibility_query = query.into();
            assert_eq!(
                start_batch_request_to_edge(request.clone())
                    .unwrap_err()
                    .to_string(),
                format!("invalid visibility query: {error}")
            );
        }
        request.visibility_query = "NotRegistered = 'x'".into();
        assert_eq!(
            start_batch_request_to_edge(request)
                .unwrap()
                .visibility_query
                .as_deref(),
            Some("NotRegistered = 'x'")
        );
    }

    #[test]
    fn an_activity_target_on_a_termination_batch_is_refused() {
        let request = workflowservice::StartBatchOperationRequest {
            namespace: "default".to_owned(),
            job_id: "job".to_owned(),
            reason: "reason".to_owned(),
            target_executions: vec![proto_common::Execution {
                r#type: enums::ExecutionType::Activity as i32,
                business_id: "act".to_owned(),
                run_id: String::new(),
            }],
            operation: Some(StartOperation::TerminationOperation(Default::default())),
            ..Default::default()
        };
        assert_eq!(
            start_batch_request_to_edge(request)
                .expect_err("refused")
                .to_string(),
            "target_executions[0] has type Activity, but operation *workflowservice.StartBatchOperationRequest_TerminationOperation requires Workflow"
        );
    }

    fn arb_selector() -> impl Strategy<Value = (Option<String>, Vec<(String, String)>, bool)> {
        let refs = proptest::collection::vec(
            (
                "[a-z0-9-]{1,12}",
                prop_oneof![Just(String::new()), "[a-f0-9]{8}"],
            ),
            1..5,
        );
        prop_oneof![
            "Attr[A-Za-z]{1,10} = '[a-z]{1,6}'".prop_map(|query| (Some(query), Vec::new(), false)),
            (refs, any::<bool>()).prop_map(|(refs, deprecated)| (None, refs, deprecated)),
        ]
    }

    // Feature: v132-batch-operations-and-workers, Property 3: the selector echo round-trips
    proptest! {
        #[test]
        fn property_the_selector_echo_round_trips(
            (query, refs, deprecated) in arb_selector(),
        ) {
            let mut request = workflowservice::StartBatchOperationRequest {
                namespace: "default".to_owned(),
                job_id: "job".to_owned(),
                reason: "reason".to_owned(),
                visibility_query: query.clone().unwrap_or_default(),
                operation: Some(StartOperation::CancellationOperation(Default::default())),
                ..Default::default()
            };
            for (workflow_id, run_id) in &refs {
                if deprecated {
                    request.executions.push(proto_common::WorkflowExecution {
                        workflow_id: workflow_id.clone(),
                        run_id: run_id.clone(),
                    });
                } else {
                    request.target_executions.push(proto_common::Execution {
                        r#type: enums::ExecutionType::Workflow as i32,
                        business_id: workflow_id.clone(),
                        run_id: run_id.clone(),
                    });
                }
            }
            let admitted = start_batch_request_to_edge(request).expect("admitted");
            let mut snapshot =
                sample_snapshot(admitted.operation_type, BatchOperationState::Running);
            snapshot.visibility_query = admitted.visibility_query;
            snapshot.executions = admitted.executions;
            let describe = describe_batch_response_to_proto(snapshot);
            prop_assert_eq!(describe.query, query.unwrap_or_default());
            let echoed: Vec<_> = describe
                .executions
                .into_iter()
                .map(|execution| {
                    (
                        execution.r#type,
                        execution.business_id,
                        execution.run_id,
                    )
                })
                .collect();
            let expected: Vec<_> = refs
                .into_iter()
                .map(|(workflow_id, run_id)| {
                    (enums::ExecutionType::Workflow as i32, workflow_id, run_id)
                })
                .collect();
            prop_assert_eq!(echoed, expected);
        }
    }

    fn store_with_jobs(count: usize) -> tokeira_runtime::BatchOperationStore {
        let store = tokeira_runtime::BatchOperationStore::new();
        for index in 0..count {
            store
                .create(tokeira_runtime::BatchOperationEntry {
                    job_id: JobId(format!("job-{index:04}")),
                    namespace_id: tokeira_types::NamespaceId(Uuid::nil()),
                    operation_type: BatchOperationType::Cancel,
                    operation_params: BatchOperationParams::Cancel {
                        identity: String::new(),
                    },
                    state: BatchOperationState::Completed,
                    start_time: OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(index as i64),
                    close_time: None,
                    counters: Default::default(),
                    visibility_query: None,
                    executions: None,
                    reason: "reason".to_owned(),
                    identity: String::new(),
                    max_operations_per_second: 0.0,
                    cancellation_token: Default::default(),
                    stop_reason: None,
                    stop_identity: None,
                })
                .expect("create");
        }
        store
    }

    // Feature: v132-batch-operations-and-workers, Property 4: a default list returns every job up to the cap
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        #[test]
        fn property_a_default_list_returns_every_job_up_to_the_cap(
            count in prop_oneof![0usize..20, 995usize..1010],
            page_size in prop_oneof![Just(0i32), Just(-1), Just(i32::MIN), Just(i32::MAX), 1i32..1500],
        ) {
            let store = store_with_jobs(count);
            let request = |token: Vec<u8>| {
                list_batch_request_to_edge(workflowservice::ListBatchOperationsRequest {
                    namespace: "default".to_owned(),
                    page_size,
                    next_page_token: token,
                })
                .expect("translated")
            };
            let effective = if (1..=1000).contains(&page_size) { page_size as usize } else { 1000 };
            let first = request(Vec::new());
            prop_assert_eq!(first.page_size, effective);
            let namespace_id = tokeira_types::NamespaceId(Uuid::nil());
            let (page, mut next) = store.list(namespace_id, first.page_size, &first.next_page_token);
            prop_assert_eq!(page.len(), count.min(effective));
            let mut seen: Vec<_> = page.into_iter().map(|info| info.job_id).collect();
            while let Some(token) = next {
                let following = request(token);
                let (page, token) = store.list(namespace_id, following.page_size, &following.next_page_token);
                seen.extend(page.into_iter().map(|info| info.job_id));
                next = token;
            }
            seen.sort();
            seen.dedup();
            prop_assert_eq!(seen.len(), count);
        }
    }

    #[test]
    fn a_list_reports_each_batch_type() {
        let list = list_batch_response_to_proto(
            vec![BatchOperationInfo {
                job_id: JobId("job".to_owned()),
                operation_type: BatchOperationType::Cancel,
                state: BatchOperationState::Running,
                start_time: OffsetDateTime::UNIX_EPOCH,
                close_time: None,
            }],
            None,
        );
        assert_eq!(
            list.operation_info[0].operation_type,
            enums::BatchOperationType::CancelWorkflow as i32
        );
    }

    fn batch_reset_request(
        version: Option<
            tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentVersion,
        >,
    ) -> workflowservice::StartBatchOperationRequest {
        let pinned = workflow::VersioningOverride {
            r#override: Some(workflow::versioning_override::Override::Pinned(
                workflow::versioning_override::PinnedOverride {
                    behavior: workflow::versioning_override::PinnedOverrideBehavior::Pinned as i32,
                    version,
                },
            )),
            ..Default::default()
        };
        workflowservice::StartBatchOperationRequest {
            namespace: "default".to_string(),
            job_id: "batch".to_string(),
            reason: "reset".to_string(),
            visibility_query: "WorkflowType = 'example'".to_string(),
            operation: Some(
                workflowservice::start_batch_operation_request::Operation::ResetOperation(
                    proto_batch::BatchOperationReset {
                        options: Some(proto_common::ResetOptions {
                            target: Some(ProtoResetTarget::FirstWorkflowTask(())),
                            ..Default::default()
                        }),
                        post_reset_operations: vec![workflow::PostResetOperation {
                            variant: Some(
                                workflow::post_reset_operation::Variant::UpdateWorkflowOptions(
                                    workflow::post_reset_operation::UpdateWorkflowOptions {
                                        workflow_execution_options: Some(
                                            workflow::WorkflowExecutionOptions {
                                                versioning_override: Some(pinned),
                                                ..Default::default()
                                            },
                                        ),
                                        update_mask: Some(prost_types::FieldMask {
                                            paths: vec!["versioning_override".to_string()],
                                        }),
                                    },
                                ),
                            ),
                        }],
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }
    }

    #[test]
    fn batch_reset_carries_post_reset_operations() {
        let request = batch_reset_request(Some(
            tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentVersion {
                deployment_name: "deployment".to_string(),
                build_id: "build".to_string(),
            },
        ));
        let translated = start_batch_request_to_edge(request).expect("valid batch reset");
        let BatchOperationParams::Reset {
            post_reset_overrides,
            ..
        } = translated.operation_params
        else {
            panic!("a reset batch");
        };
        assert_eq!(
            post_reset_overrides,
            Ok(vec![BatchPostResetOverride {
                change: tokeira_kernel::VersioningOverrideChange::Set(
                    tokeira_kernel::VersioningOverride::Pinned {
                        version: tokeira_kernel::WorkerDeploymentVersionRef {
                            deployment_name: "deployment".to_string(),
                            build_id: "build".to_string(),
                        },
                    },
                ),
                checks_membership: true,
            }])
        );

        // A pin without a version still starts the batch, and each
        // workflow's reset fails with the refusal a direct reset gives.
        let started = start_batch_request_to_edge(batch_reset_request(None))
            .expect("a refused operation still starts the batch");
        let BatchOperationParams::Reset {
            post_reset_overrides,
            ..
        } = started.operation_params
        else {
            panic!("a reset batch");
        };
        assert_eq!(
            post_reset_overrides,
            Err("must provide version if override is pinned.".to_string())
        );
    }

    // The batcher forwards the reapply settings of `options`, or the
    // deprecated reapply type alone (activities.go:718-747 @ v1.32.0).
    #[test]
    fn batch_reset_forwards_reapply_settings() {
        let reapply = |operation: proto_batch::BatchOperationReset| {
            let mut request = batch_reset_request(None);
            request.operation = Some(
                workflowservice::start_batch_operation_request::Operation::ResetOperation(
                    operation,
                ),
            );
            match start_batch_request_to_edge(request)
                .expect("valid batch reset")
                .operation_params
            {
                BatchOperationParams::Reset {
                    reapply_exclusions, ..
                } => reapply_exclusions.expect("known reapply type"),
                other => panic!("a reset batch, got {other:?}"),
            }
        };
        let options = |reapply_type: enums::ResetReapplyType, excludes: Vec<i32>| {
            proto_batch::BatchOperationReset {
                options: Some(proto_common::ResetOptions {
                    target: Some(ProtoResetTarget::FirstWorkflowTask(())),
                    reset_reapply_type: reapply_type as i32,
                    reset_reapply_exclude_types: excludes,
                    ..Default::default()
                }),
                ..Default::default()
            }
        };
        let exclusions = |signal, update, nexus, all| ResetReapplyExclusions {
            signal,
            update,
            nexus,
            all,
        };
        let signal = enums::ResetReapplyExcludeType::Signal as i32;
        let update = enums::ResetReapplyExcludeType::Update as i32;
        let nexus = enums::ResetReapplyExcludeType::Nexus as i32;
        #[allow(deprecated)]
        let cancel_request = enums::ResetReapplyExcludeType::CancelRequest as i32;
        // NONE and SIGNAL keep Nexus events, which only the exclude list leaves
        // out. NONE needs both Nexus and the deprecated CANCEL_REQUEST to skip
        // the history walk (service/history/api/resetworkflow/api.go:233-259,
        // service/history/ndc/workflow_resetter.go:730-734,1380-1391 @ v1.32.0).
        for (reapply_type, excludes, expected) in [
            (
                Reapply::Unspecified,
                vec![],
                exclusions(false, false, false, false),
            ),
            (Reapply::None, vec![], exclusions(true, true, false, false)),
            (
                Reapply::Signal,
                vec![],
                exclusions(false, true, false, false),
            ),
            (
                Reapply::AllEligible,
                vec![signal],
                exclusions(true, false, false, false),
            ),
            (
                Reapply::Unspecified,
                vec![update],
                exclusions(false, true, false, false),
            ),
            (
                Reapply::Unspecified,
                vec![nexus],
                exclusions(false, false, true, false),
            ),
            (
                Reapply::None,
                vec![nexus],
                exclusions(true, true, true, false),
            ),
            (
                Reapply::None,
                vec![nexus, cancel_request],
                exclusions(true, true, true, true),
            ),
            (
                Reapply::Signal,
                vec![nexus, cancel_request],
                exclusions(false, true, true, false),
            ),
        ] {
            assert_eq!(
                reapply(options(reapply_type, excludes.clone())),
                expected,
                "batch {reapply_type:?} {excludes:?}"
            );
            #[allow(deprecated)]
            let direct = crate::grpc::translate::reset_request_to_edge(
                workflowservice::ResetWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: Some(proto_common::WorkflowExecution {
                        workflow_id: "workflow".into(),
                        run_id: String::new(),
                    }),
                    request_id: "reset".into(),
                    reset_reapply_type: reapply_type as i32,
                    reset_reapply_exclude_types: excludes.clone(),
                    ..Default::default()
                },
            )
            .expect("valid direct reset");
            assert_eq!(
                direct.reapply_exclusions, expected,
                "direct {reapply_type:?} {excludes:?}"
            );
        }
        // Without `options`, the deprecated reapply type applies; the
        // top-level one is ignored once `options` is set.
        assert_eq!(
            reapply(proto_batch::BatchOperationReset {
                reset_type: enums::ResetType::FirstWorkflowTask as i32,
                reset_reapply_type: enums::ResetReapplyType::Signal as i32,
                ..Default::default()
            }),
            exclusions(false, true, false, false)
        );
        let mut ignored = options(enums::ResetReapplyType::AllEligible, vec![]);
        ignored.reset_reapply_type = 42;
        assert_eq!(reapply(ignored), ResetReapplyExclusions::default());
    }

    #[test]
    fn batch_reset_defers_unknown_reapply_type_to_each_reset() {
        for options in [true, false] {
            let mut request = batch_reset_request(None);
            let Some(StartOperation::ResetOperation(op)) = request.operation.as_mut() else {
                panic!("expected reset");
            };
            if options {
                op.options.as_mut().unwrap().reset_reapply_type = 42;
            } else {
                op.options = None;
                op.reset_type = enums::ResetType::FirstWorkflowTask as i32;
                op.reset_reapply_type = 42;
            }
            let started = start_batch_request_to_edge(request).expect("batch starts");
            let BatchOperationParams::Reset {
                reapply_exclusions, ..
            } = started.operation_params
            else {
                panic!("expected reset");
            };
            assert_eq!(
                reapply_exclusions.unwrap_err(),
                "unknown reset reapply type: 42"
            );
        }
    }

    // Feature: edge-batch-operations-transport, Property 3: Proto translation round-trip for batch types
    proptest! {
        #[test]
        fn property_batch_proto_projection(
            operation_type in arb_operation_type(),
            state in arb_operation_state(),
        ) {
            let snapshot = sample_snapshot(operation_type, state);
            let describe = describe_batch_response_to_proto(snapshot.clone());
            prop_assert_eq!(describe.job_id, snapshot.job_id.0.clone());
            prop_assert_eq!(describe.operation_type, batch_operation_type_to_proto(operation_type) as i32);
            prop_assert_eq!(describe.state, batch_operation_state_to_proto(state) as i32);
            prop_assert_eq!(describe.total_operation_count, snapshot.total_operation_count as i64);
            prop_assert_eq!(describe.complete_operation_count, snapshot.complete_operation_count as i64);
            prop_assert_eq!(describe.failure_operation_count, snapshot.failure_operation_count as i64);
            prop_assert_eq!(describe.identity, snapshot.identity);
            prop_assert_eq!(describe.reason, snapshot.reason);

            let list = list_batch_response_to_proto(
                vec![BatchOperationInfo {
                    job_id: snapshot.job_id.clone(),
                    operation_type,
                    state,
                    start_time: snapshot.start_time,
                    close_time: snapshot.close_time,
                }],
                Some(vec![1, 2, 3]),
            );
            prop_assert_eq!(list.operation_info.len(), 1);
            prop_assert_eq!(list.operation_info[0].job_id.as_str(), snapshot.job_id.0.as_str());
            prop_assert_eq!(list.operation_info[0].state, batch_operation_state_to_proto(state) as i32);
            prop_assert_eq!(list.next_page_token, vec![1, 2, 3]);
        }
    }

    // Feature: edge-batch-operations-transport, Property 4: Proto validation rejects invalid inputs
    proptest! {
        #[test]
        fn property_batch_validation_rejects_invalid_inputs(choice in 0u8..5u8) {
            let mut request = workflowservice::StartBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: "job-1".to_string(),
                reason: "reason".to_string(),
                visibility_query: "WorkflowType = 'demo'".to_string(),
                executions: Vec::new(),
                max_operations_per_second: 1.0,
                operation: Some(
                    workflowservice::start_batch_operation_request::Operation::CancellationOperation(
                        proto_batch::BatchOperationCancellation {
                            identity: "starter".to_string(),
                        }
                    )
                ),
                ..Default::default()
            };

            match choice {
                0 => request.namespace.clear(),
                1 => request.job_id.clear(),
                2 => {
                    request.visibility_query.clear();
                    request.executions.clear();
                }
                3 => request.operation = None,
                4 => request.executions.push(proto_common::WorkflowExecution {
                    workflow_id: "wf-1".to_string(),
                    run_id: String::new(),
                    ..Default::default()
                }),
                _ => unreachable!(),
            }

            prop_assert!(start_batch_request_to_edge(request).is_err());
        }
    }
}
