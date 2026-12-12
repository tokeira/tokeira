//! Translation for Temporal batch operation transport messages.
//!
//! Batch operation execution stays in the edge layer, but the stored operation
//! shape is runtime-owned. These functions keep generated protobuf details out
//! of the runtime store.

use proto_batch::{
    batch_operation_unpause_activities::Activity as BatchUnpauseActivity,
    batch_operation_update_activity_options::Activity as BatchUpdateActivity,
};
use thiserror::Error;
use tokeira_proto::{
    common as proto_common, common::reset_options::Target as ProtoResetTarget,
    conversions::ProtoConversionError, enums, public::temporal::api::batch::v1 as proto_batch,
    workflowservice,
};
use tokeira_runtime::{
    BatchOperationInfo, BatchOperationParams, BatchOperationSnapshot, BatchOperationState,
    BatchOperationType, BatchPostResetOverride, BatchResetTarget, JobId, WorkflowExecutionRef,
};

#[derive(Debug, Error)]
pub enum BatchTranslateError {
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    #[error("invalid batch operation request: {0}")]
    InvalidArgument(String),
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

// v132-batch-operations-and-workers owns migration off deprecated executions.
#[allow(deprecated)]
pub fn start_batch_request_to_edge(
    req: workflowservice::StartBatchOperationRequest,
) -> Result<StartBatchOperationRequest, BatchTranslateError> {
    if req.namespace.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("namespace"));
    }
    if req.job_id.trim().is_empty() {
        return Err(BatchTranslateError::MissingField("job_id"));
    }
    if !req.visibility_query.trim().is_empty() && !req.executions.is_empty() {
        return Err(BatchTranslateError::InvalidArgument(
            "visibility_query and executions are mutually exclusive".to_string(),
        ));
    }
    if req.visibility_query.trim().is_empty() && req.executions.is_empty() {
        return Err(BatchTranslateError::MissingField(
            "visibility_query or executions",
        ));
    }

    let visibility_query =
        (!req.visibility_query.trim().is_empty()).then(|| req.visibility_query.clone());
    let executions = (!req.executions.is_empty()).then(|| {
        req.executions
            .iter()
            .map(workflow_execution_to_ref)
            .collect::<Vec<_>>()
    });

    let (operation_type, operation_params) = match req
        .operation
        .ok_or(BatchTranslateError::MissingField("operation"))?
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
            let (reapply_exclude_signal, reapply_exclude_update) =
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
                    reapply_exclude_signal,
                    reapply_exclude_update,
                },
            )
        }
        workflowservice::start_batch_operation_request::Operation::UpdateWorkflowOptionsOperation(
            op,
        ) => {
            // v1.31.0 requires the options and the mask when the batch is
            // started (service/worker/batcher/workflow.go:188-195 @ v1.31.0)
            // and makes every other check per target, through the call
            // itself (service/worker/batcher/activities.go:549-561
            // @ v1.31.0). Tokeira makes those checks here, once, with the
            // call's reducer, so a batch and a call accept the same masks
            // and override forms.
            if op.workflow_execution_options.is_none() {
                return Err(BatchTranslateError::InvalidArgument(
                    "must provide UpdateOptions".to_string(),
                ));
            }
            if op.update_mask.is_none() {
                return Err(BatchTranslateError::InvalidArgument(
                    "must provide UpdateMask".to_string(),
                ));
            }
            let update = crate::grpc::translate::workflow_execution_options_change(
                op.workflow_execution_options,
                op.update_mask,
            );
            if let Some(fault) = update
                .mask_fault
                .map(|fault| format!("error parsing UpdateMask: {fault}"))
                .or(update.priority_fault.map(|fault| fault.to_string()))
                .or(update.override_fault)
                .or(update.merge_fault)
            {
                return Err(BatchTranslateError::InvalidArgument(fault));
            }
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
                BatchUnpauseActivity::Type(activity_type) if !activity_type.trim().is_empty() => {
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
        workflowservice::start_batch_operation_request::Operation::ResetActivitiesOperation(_) => {
            return Err(BatchTranslateError::Unsupported(
                "BatchOperationResetActivities",
            ));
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
        // v132-standalone-activities owns these new oneof tags. The old
        // decoder saw no operation, so retain the existing missing-field error.
        workflowservice::start_batch_operation_request::Operation::CancelActivitiesOperation(_)
        | workflowservice::start_batch_operation_request::Operation::TerminateActivitiesOperation(_)
        | workflowservice::start_batch_operation_request::Operation::DeleteActivitiesOperation(_) => {
            return Err(BatchTranslateError::MissingField("operation"));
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
        page_size: req.page_size.max(1) as usize,
        next_page_token: req.next_page_token,
    })
}

pub fn describe_batch_response_to_proto(
    snapshot: BatchOperationSnapshot,
) -> workflowservice::DescribeBatchOperationResponse {
    workflowservice::DescribeBatchOperationResponse {
        executions: Vec::new(),
        query: String::new(),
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

// v132-batch-operations-and-workers owns migration to the *_WORKFLOW values.
#[allow(deprecated)]
pub fn batch_operation_type_to_proto(value: BatchOperationType) -> enums::BatchOperationType {
    match value {
        BatchOperationType::Terminate => enums::BatchOperationType::Terminate,
        BatchOperationType::Cancel => enums::BatchOperationType::Cancel,
        BatchOperationType::Signal => enums::BatchOperationType::Signal,
        BatchOperationType::Delete => enums::BatchOperationType::Delete,
        BatchOperationType::Reset => enums::BatchOperationType::Reset,
        BatchOperationType::UpdateWorkflowExecutionOptions => {
            enums::BatchOperationType::UpdateExecutionOptions
        }
        BatchOperationType::UnpauseActivity => enums::BatchOperationType::UnpauseActivity,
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

fn workflow_execution_to_ref(value: &proto_common::WorkflowExecution) -> WorkflowExecutionRef {
    WorkflowExecutionRef {
        workflow_id: value.workflow_id.clone(),
        run_id: (!value.run_id.trim().is_empty()).then(|| value.run_id.clone()),
    }
}

fn batch_info_to_proto(value: BatchOperationInfo) -> proto_batch::BatchOperationInfo {
    proto_batch::BatchOperationInfo {
        operation_type: 0,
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
// v132-batch-operations-and-workers preserves deprecated executions until its migration.
#[allow(deprecated)]
mod tests {
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use uuid::Uuid;

    use super::*;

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
    fn activity_batch_variants_retain_unknown_operation_error() {
        let operations = [
            workflowservice::start_batch_operation_request::Operation::CancelActivitiesOperation(
                proto_batch::BatchOperationCancelActivities::default(),
            ),
            workflowservice::start_batch_operation_request::Operation::TerminateActivitiesOperation(
                proto_batch::BatchOperationTerminateActivities::default(),
            ),
            workflowservice::start_batch_operation_request::Operation::DeleteActivitiesOperation(
                proto_batch::BatchOperationDeleteActivities::default(),
            ),
        ];
        for operation in operations {
            let request = workflowservice::StartBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: "batch".to_string(),
                visibility_query: "WorkflowType = 'example'".to_string(),
                operation: Some(operation),
                ..Default::default()
            };
            assert!(matches!(
                start_batch_request_to_edge(request),
                Err(BatchTranslateError::MissingField("operation"))
            ));
        }
    }

    fn batch_reset_request(
        version: Option<
            tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentVersion,
        >,
    ) -> workflowservice::StartBatchOperationRequest {
        use tokeira_proto::public::temporal::api::workflow::v1 as workflow;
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
                    reapply_exclude_signal,
                    reapply_exclude_update,
                    ..
                } => (reapply_exclude_signal, reapply_exclude_update),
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
        assert_eq!(
            reapply(options(enums::ResetReapplyType::Unspecified, vec![])),
            (false, false)
        );
        assert_eq!(
            reapply(options(enums::ResetReapplyType::None, vec![])),
            (true, true)
        );
        assert_eq!(
            reapply(options(
                enums::ResetReapplyType::AllEligible,
                vec![enums::ResetReapplyExcludeType::Signal as i32],
            )),
            (true, false)
        );
        assert_eq!(
            reapply(options(
                enums::ResetReapplyType::Unspecified,
                vec![enums::ResetReapplyExcludeType::Update as i32],
            )),
            (false, true)
        );
        // Without `options`, the deprecated reapply type applies; the
        // top-level one is ignored once `options` is set.
        assert_eq!(
            reapply(proto_batch::BatchOperationReset {
                reset_type: enums::ResetType::FirstWorkflowTask as i32,
                reset_reapply_type: enums::ResetReapplyType::Signal as i32,
                ..Default::default()
            }),
            (false, true)
        );
        let mut ignored = options(enums::ResetReapplyType::AllEligible, vec![]);
        ignored.reset_reapply_type = enums::ResetReapplyType::None as i32;
        assert_eq!(reapply(ignored), (false, false));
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
