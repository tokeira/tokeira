//! The v0.9.1 recipe must decode without consulting the live start layout.
//! Only unchanged field types are shared with the current reader.

use std::collections::BTreeMap;

use serde::Deserialize;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    CallbackSpec, CallbackState, CallbackTrigger, ChildOutcomeIdentity, ChildReleaseState,
    CompletionCallback, ContinueAsNewAdvicePolicy, ContinueAsNewInitiator,
    ContinueAsNewVersioningBehavior, Link, OnConflictOptions, ParentClosePolicy, Priority,
    StartRequest, UserMetadata, VersionTarget, VersioningBehavior, VersioningOverride,
    WorkerDeploymentVersionRef, WorkerVersionStamp, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowVersioningInfo,
};
use tokeira_types::{
    BuildId, DeploymentId, ExternalPayloadDetail, Headers, Memo, NamespaceId, Payload, Payloads,
    RequestContext, RetryPolicy, RunId, RunKey, SearchAttributes, TaskQueueName, WorkerIdentity,
    WorkflowId, WorkflowType,
};

use super::IntentPayload;

/// Snapshot 8 embeds the version 1 recipe without its DSQL tag.
/// Decode it in place so the next row starts at the original offset.
#[derive(Deserialize)]
pub(crate) struct SnapshotIntent {
    key: crate::IntentKey,
    source_home: tokeira_types::ShardId,
    created_at: OffsetDateTime,
    target: Option<(NamespaceId, WorkflowId)>,
    payload: IntentV1,
}

impl From<SnapshotIntent> for crate::IntentRow {
    fn from(row: SnapshotIntent) -> Self {
        Self {
            key: row.key,
            source_home: row.source_home,
            created_at: row.created_at,
            target: row.target,
            payload: row.payload.into(),
        }
    }
}

// Frozen at v0.9.1. Postcard carries neither field names nor boundaries.
// A default on an inserted field would consume the next field's bytes.
// Keep the nested override discriminants frozen.
#[derive(Deserialize)]
enum IntentV1 {
    ParentClose {
        namespace_id: NamespaceId,
        workflow_id: WorkflowId,
        initiating_event: i64,
        first_child_run: Option<RunId>,
        policy: ParentClosePolicy,
    },
    ChildResult {
        parent_run: RunKey,
        identity: ChildOutcomeIdentity,
        terminal_event: i64,
    },
    Successor {
        start: Box<StartV1>,
    },
    ChildRelease {
        release: ChildReleaseState,
    },
    CloseBatch {
        obligations: Vec<(u32, IntentV1)>,
    },
}

impl From<IntentV1> for IntentPayload {
    fn from(old: IntentV1) -> Self {
        match old {
            IntentV1::ParentClose {
                namespace_id,
                workflow_id,
                initiating_event,
                first_child_run,
                policy,
            } => Self::ParentClose {
                namespace_id,
                workflow_id,
                initiating_event,
                first_child_run,
                policy,
            },
            IntentV1::ChildResult {
                parent_run,
                identity,
                terminal_event,
            } => Self::ChildResult {
                parent_run,
                identity,
                terminal_event,
            },
            IntentV1::Successor { start } => Self::Successor {
                start: Box::new((*start).into()),
            },
            IntentV1::ChildRelease { release } => Self::ChildRelease { release },
            IntentV1::CloseBatch { obligations } => Self::CloseBatch {
                obligations: obligations
                    .into_iter()
                    .map(|(ordinal, payload)| (ordinal, payload.into()))
                    .collect(),
            },
        }
    }
}

#[derive(Deserialize)]
enum OverrideV1 {
    Pinned { version: WorkerDeploymentVersionRef },
    AutoUpgrade,
}

impl From<OverrideV1> for VersioningOverride {
    fn from(old: OverrideV1) -> Self {
        match old {
            OverrideV1::Pinned { version } => Self::Pinned { version },
            OverrideV1::AutoUpgrade => Self::AutoUpgrade,
        }
    }
}

#[derive(Deserialize)]
struct PayloadV1 {
    data: Vec<u8>,
    // Postcard encodes text and byte values identically. A version 1
    // recipe can carry binary metadata without changing field offsets.
    metadata: BTreeMap<String, Vec<u8>>,
    external_payloads: Vec<ExternalPayloadDetail>,
}

impl From<PayloadV1> for Payload {
    fn from(old: PayloadV1) -> Self {
        Self {
            data: old.data,
            metadata: old.metadata,
            external_payloads: old.external_payloads,
        }
    }
}

#[derive(Deserialize)]
struct CallbackV1 {
    spec: CallbackSpec,
    links: Vec<Link>,
    trigger: CallbackTrigger,
    registration_time: Option<OffsetDateTime>,
    state: CallbackState,
    attempt: u32,
    last_attempt_failure: Option<PayloadV1>,
    next_attempt_at: Option<OffsetDateTime>,
    last_attempt_complete_time: Option<OffsetDateTime>,
}

impl From<CallbackV1> for CompletionCallback {
    fn from(old: CallbackV1) -> Self {
        Self {
            spec: old.spec,
            links: old.links,
            trigger: old.trigger,
            registration_time: old.registration_time,
            state: old.state,
            attempt: old.attempt,
            last_attempt_failure: old.last_attempt_failure.map(Into::into),
            next_attempt_at: old.next_attempt_at,
            last_attempt_complete_time: old.last_attempt_complete_time,
        }
    }
}

#[derive(Deserialize)]
struct MetadataV1 {
    summary: Option<PayloadV1>,
    details: Option<PayloadV1>,
}

impl From<MetadataV1> for UserMetadata {
    fn from(old: MetadataV1) -> Self {
        Self {
            summary: old.summary.map(Into::into),
            details: old.details.map(Into::into),
        }
    }
}

#[derive(Deserialize)]
struct VersioningV1 {
    behavior: VersioningBehavior,
    deployment_version: Option<WorkerDeploymentVersionRef>,
    versioning_override: Option<OverrideV1>,
    version_transition: Option<WorkerDeploymentVersionRef>,
    revision_number: i64,
    continue_as_new_initial_versioning_behavior: ContinueAsNewVersioningBehavior,
    build_id_search_attributes: Vec<String>,
    most_recent_worker_version_stamp: Option<WorkerVersionStamp>,
    last_notified_target_version: Option<VersionTarget>,
    declined_target_version_upgrade: Option<VersionTarget>,
}

impl From<VersioningV1> for WorkflowVersioningInfo {
    fn from(old: VersioningV1) -> Self {
        Self {
            behavior: old.behavior,
            deployment_version: old.deployment_version,
            versioning_override: old.versioning_override.map(Into::into),
            version_transition: old
                .version_transition
                .map(tokeira_kernel::VersionTarget::Deployment),
            revision_number: old.revision_number,
            continue_as_new_initial_versioning_behavior: old
                .continue_as_new_initial_versioning_behavior,
            build_id_search_attributes: old.build_id_search_attributes,
            inherited_build_id: None,
            most_recent_worker_version_stamp: old.most_recent_worker_version_stamp,
            last_notified_target_version: old.last_notified_target_version,
            declined_target_version_upgrade: old.declined_target_version_upgrade,
            last_notified_revision: 0,
            declined_revision: 0,
        }
    }
}

#[derive(Deserialize)]
struct AdviceV1 {
    history_size_threshold_bytes: i64,
    history_count_threshold: i64,
    total_updates_suggest_threshold: u32,
}

impl From<AdviceV1> for ContinueAsNewAdvicePolicy {
    fn from(old: AdviceV1) -> Self {
        Self {
            history_size_threshold_bytes: old.history_size_threshold_bytes,
            history_count_threshold: old.history_count_threshold,
            total_updates_suggest_threshold: old.total_updates_suggest_threshold,
            // No notification setting is present. Use the namespace default
            // (common/dynamicconfig/constants.go:1020-1024 @ v1.32.0).
            target_version_changed_enabled: true,
        }
    }
}

#[derive(Deserialize)]
struct StartV1 {
    run_key: RunKey,
    advice_policy: AdviceV1,
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    run_id: RunId,
    workflow_type: WorkflowType,
    task_queue: TaskQueueName,
    input: Vec<PayloadV1>,
    header: Option<BTreeMap<String, PayloadV1>>,
    memo: BTreeMap<String, PayloadV1>,
    search_attributes: SearchAttributes,
    workflow_execution_timeout: Option<Duration>,
    workflow_run_timeout: Option<Duration>,
    workflow_task_timeout: Duration,
    retry_policy: Option<RetryPolicy>,
    conflict_policy: WorkflowIdConflictPolicy,
    reuse_policy: WorkflowIdReusePolicy,
    deployment: Option<DeploymentId>,
    build_id: Option<BuildId>,
    versioning_override: Option<OverrideV1>,
    workflow_start_delay: Option<Duration>,
    completion_callbacks: Vec<CallbackV1>,
    user_metadata: Option<MetadataV1>,
    links: Vec<Link>,
    on_conflict_options: Option<OnConflictOptions>,
    priority: Option<Priority>,
    initiator: Option<ContinueAsNewInitiator>,
    attempt: u32,
    continued_execution_run_id: Option<RunId>,
    first_execution_run_id: Option<RunId>,
    parent_run_key: Option<RunKey>,
    parent_workflow_id: Option<WorkflowId>,
    parent_run_id: Option<RunId>,
    parent_namespace_id: Option<NamespaceId>,
    parent_namespace_name: Option<String>,
    parent_initiated_event_id: i64,
    root_workflow_id: Option<WorkflowId>,
    root_run_id: Option<RunId>,
    original_execution_run_id: Option<RunId>,
    continued_failure: Option<PayloadV1>,
    last_completion_result: Option<Vec<PayloadV1>>,
    first_run_started_at: Option<OffsetDateTime>,
    request: RequestContext,
    now: OffsetDateTime,
    client_cron_schedule: Option<String>,
    cron_schedule: Option<String>,
    eager_execution_accepted: bool,
    reserved_poller_identity: Option<WorkerIdentity>,
    inherited_versioning_info: Option<VersioningV1>,
}

impl From<StartV1> for StartRequest {
    fn from(old: StartV1) -> Self {
        Self {
            run_key: old.run_key,
            advice_policy: old.advice_policy.into(),
            namespace_id: old.namespace_id,
            workflow_id: old.workflow_id,
            run_id: old.run_id,
            workflow_type: old.workflow_type,
            task_queue: old.task_queue,
            input: Payloads(old.input.into_iter().map(Into::into).collect()),
            header: old.header.map(|header| Headers(convert_map(header))),
            memo: Memo(convert_map(old.memo)),
            search_attributes: old.search_attributes,
            workflow_execution_timeout: old.workflow_execution_timeout,
            workflow_run_timeout: old.workflow_run_timeout,
            workflow_task_timeout: old.workflow_task_timeout,
            retry_policy: old.retry_policy,
            conflict_policy: old.conflict_policy,
            reuse_policy: old.reuse_policy,
            deployment: old.deployment,
            build_id: old.build_id,
            versioning_override: old.versioning_override.map(Into::into),
            workflow_start_delay: old.workflow_start_delay,
            completion_callbacks: old
                .completion_callbacks
                .into_iter()
                .map(Into::into)
                .collect(),
            user_metadata: old.user_metadata.map(Into::into),
            links: old.links,
            on_conflict_options: old.on_conflict_options,
            priority: old.priority,
            initiator: old.initiator,
            attempt: old.attempt,
            continued_execution_run_id: old.continued_execution_run_id,
            first_execution_run_id: old.first_execution_run_id,
            parent_run_key: old.parent_run_key,
            parent_workflow_id: old.parent_workflow_id,
            parent_run_id: old.parent_run_id,
            parent_namespace_id: old.parent_namespace_id,
            parent_namespace_name: old.parent_namespace_name,
            parent_initiated_event_id: old.parent_initiated_event_id,
            root_workflow_id: old.root_workflow_id,
            root_run_id: old.root_run_id,
            original_execution_run_id: old.original_execution_run_id,
            continued_failure: old.continued_failure.map(Into::into),
            last_completion_result: old
                .last_completion_result
                .map(|values| Payloads(values.into_iter().map(Into::into).collect())),
            first_run_started_at: old.first_run_started_at,
            request: old.request,
            now: old.now,
            client_cron_schedule: old.client_cron_schedule,
            cron_schedule: old.cron_schedule,
            eager_execution_accepted: old.eager_execution_accepted,
            reserved_poller_identity: old.reserved_poller_identity,
            inherited_versioning_info: old.inherited_versioning_info.map(Into::into),
        }
    }
}

fn convert_map(values: BTreeMap<String, PayloadV1>) -> BTreeMap<String, Payload> {
    values
        .into_iter()
        .map(|(key, payload)| (key, payload.into()))
        .collect()
}

/// Return the unconsumed suffix so both versions enforce the same framing.
#[cfg(any(feature = "dsql", test))]
pub(super) fn decode(bytes: &[u8]) -> postcard::Result<(IntentPayload, &[u8])> {
    let (old, trailing) = postcard::take_from_bytes::<IntentV1>(bytes)?;
    Ok((old.into(), trailing))
}

/// v0.9.1 checks the version and suffix after decoding the entire tuple
/// (crates/tokeira-storage/src/dsql/run_repository/outbound.rs:645-649 @ v0.9.1).
#[cfg(test)]
pub(super) fn released_reader_accepts(bytes: &[u8]) -> bool {
    postcard::take_from_bytes::<(u32, IntentV1)>(bytes)
        .is_ok_and(|((version, _), trailing)| version == 1 && trailing.is_empty())
}
