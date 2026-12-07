//! Child workflows: the start a parent's child initiation calls for, and the
//! command that reports a closed child's outcome to its parent.
//!
//! These are the existing runtime's builders (`tokeira-runtime`,
//! `publisher/outbound/child.rs` `child_start_request` and
//! `publisher/outbound/delivery.rs` `child_result_command`), adapted to take the
//! seed as an argument: they are private to their crate, and the spike does not
//! change the runtime. Both must answer the same; a change to one belongs in
//! the other.

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    ChildOutcomeIdentity, ChildOutcomeMetadata, ChildResolution, ChildResolvedRequest,
    ChildStartSeed, Command, ContinueAsNewInitiator, HistoryEvent, HistoryEventKind, Priority,
    StartRequest, WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowState,
};
use tokeira_types::{NamespaceId, RequestContext, RunKey, WorkflowId, WorkflowType};

/// What a child initiation names, read before the child starts.
#[derive(Debug, Clone)]
pub struct Initiated {
    /// The child's workflow id.
    pub child_workflow_id: WorkflowId,
    /// The child's namespace.
    pub namespace_id: NamespaceId,
    /// The child's workflow type.
    pub workflow_type: WorkflowType,
    /// The priority the command asked for, before inheritance.
    pub priority: Option<Priority>,
    /// The reuse policy for the child's workflow id. Only the V2 event carries
    /// one; the fast path writes only V2 events, and an older event has no
    /// policy to go by, so it reads as `None`.
    pub reuse_policy: Option<WorkflowIdReusePolicy>,
}

/// The child an initiation event names; `None` for any other event.
pub fn initiated(event: &HistoryEvent) -> Option<Initiated> {
    let reuse_policy = event.kind.child_reuse_policy();
    match &event.kind {
        HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            child_workflow_id,
            namespace_id,
            workflow_type,
            priority,
            ..
        }
        | HistoryEventKind::StartChildWorkflowExecutionInitiated {
            child_workflow_id,
            namespace_id,
            workflow_type,
            priority,
            ..
        } => Some(Initiated {
            child_workflow_id: child_workflow_id.clone(),
            namespace_id: *namespace_id,
            workflow_type: workflow_type.clone(),
            priority: priority.clone(),
            reuse_policy,
        }),
        _ => None,
    }
}

/// The child's start, for the parent `source`, its initiation `event` and the
/// seed the parent committed for it; `None` when `event` is not an initiation
/// or carries no reuse policy.
///
/// The request id is the seed's, so a repeated start (a retry, or a restart's
/// redelivery) is answered by the run it already started. The child's first
/// workflow task waits for the parent to record the start (the kernel's child
/// gate), as v1.31.0 creates it only after `recordChildExecutionStarted`
/// (`transfer_queue_active_task_executor.go:767-1000` @ v1.31.0). A child with
/// the `TerminateIfRunning` reuse policy is refused before its initiation
/// commits, so none is handled here.
///
/// v1.31.0 sends the start with no identity (`startWorkflow`,
/// `transfer_queue_active_task_executor.go:1606-1685` @ v1.31.0), so the
/// child's started event carries an empty one. It builds the start with
/// `CreateHistoryStartWorkflowRequest` (`common/util.go:530-574` @ v1.31.0),
/// which, for a cron child, delays the first workflow task to the schedule's
/// first time (zero if it has none) and records `CRON_SCHEDULE` as the
/// initiator. The existing runtime's builder names its orchestrator as the
/// identity and records no initiator; this one follows v1.31.0.
pub fn start_request(
    source: &WorkflowState,
    event: &HistoryEvent,
    seed: &ChildStartSeed,
    now: OffsetDateTime,
) -> Option<StartRequest> {
    let reuse_policy = event.kind.child_reuse_policy()?;
    let (
        child_workflow_id,
        namespace_id,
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
    ) = match &event.kind {
        HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            child_workflow_id,
            namespace_id,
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
            ..
        }
        | HistoryEventKind::StartChildWorkflowExecutionInitiated {
            child_workflow_id,
            namespace_id,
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
            ..
        } => (
            child_workflow_id,
            *namespace_id,
            workflow_type,
            task_queue,
            input,
            header,
            memo,
            search_attributes,
            *workflow_execution_timeout,
            *workflow_run_timeout,
            *workflow_task_timeout,
            retry_policy,
            cron_schedule,
        ),
        _ => return None,
    };
    let cron = cron_schedule
        .as_deref()
        .filter(|schedule| !schedule.is_empty());
    Some(StartRequest {
        advice_policy: tokeira_runtime::continue_as_new_advice_policy(),
        run_key: RunKey::derive(namespace_id, child_workflow_id, seed.child_run_id),
        namespace_id,
        workflow_id: child_workflow_id.clone(),
        run_id: seed.child_run_id,
        workflow_type: workflow_type.clone(),
        task_queue: task_queue.clone(),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: cron.map(|schedule| {
            tokeira_runtime::cron_initial_backoff(schedule, now).unwrap_or(Duration::ZERO)
        }),
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: seed.effective_priority.clone(),
        input: input.clone(),
        header: header.clone(),
        memo: memo.clone(),
        search_attributes: search_attributes.clone(),
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        retry_policy: retry_policy.clone(),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy,
        initiator: cron.map(|_| ContinueAsNewInitiator::CronSchedule),
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: None,
        parent_run_key: Some(source.run_key),
        parent_workflow_id: Some(source.workflow_id.clone()),
        parent_run_id: Some(source.run_id),
        parent_namespace_id: Some(source.namespace_id),
        parent_namespace_name: seed.parent_namespace_name.clone(),
        parent_initiated_event_id: event.event_id,
        root_workflow_id: seed.root_workflow_id.clone(),
        root_run_id: seed.root_run_id,
        original_execution_run_id: None,
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext {
            request_id: seed.request_id.clone(),
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        client_cron_schedule: None,
        cron_schedule: cron_schedule.clone(),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: seed.versioning_info.clone(),
    })
}

/// Whether a close event leaves the workflow running in a new run: a
/// continue-as-new, or a retry or cron close. `None` for an event that does not
/// close a run. Such a close does not resolve the parent's pending child; the
/// last run's close does (`transfer_queue_active_task_executor.go:347-483` @
/// v1.31.0, as the existing runtime's close intents follow it).
pub fn continues(kind: &HistoryEventKind) -> Option<bool> {
    match kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => Some(true),
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id,
            ..
        } => Some(new_execution_run_id.is_some()),
        HistoryEventKind::WorkflowExecutionCanceled { .. }
        | HistoryEventKind::WorkflowExecutionTerminated { .. } => Some(false),
        _ => None,
    }
}

/// The command that reports the closed child `child`'s outcome to its parent,
/// from its close event; `None` when `close` does not end the child's chain.
pub fn result_command(
    child: &WorkflowState,
    close: &HistoryEvent,
    now: OffsetDateTime,
) -> Option<Command> {
    let identity = ChildOutcomeIdentity {
        parent_initiated_event: child.parent_initiated_event_id,
        child_first_run: child.first_execution_run_id.unwrap_or(child.run_id),
        child_final_run: child.run_id,
    };
    let mut metadata = ChildOutcomeMetadata {
        identity,
        retry_state: None,
        cancellation_details: None,
    };
    let resolution = match &close.kind {
        HistoryEventKind::WorkflowExecutionCompleted {
            result,
            new_execution_run_id: None,
            ..
        } => ChildResolution::Completed {
            result: result.clone(),
        },
        HistoryEventKind::WorkflowExecutionFailed {
            failure,
            retry_state,
            new_execution_run_id: None,
            ..
        } => {
            metadata.retry_state = Some(retry_state.clone());
            ChildResolution::Failed {
                failure: failure.clone(),
            }
        }
        HistoryEventKind::WorkflowExecutionCanceled { details, .. } => {
            metadata.cancellation_details = details.clone();
            ChildResolution::Canceled
        }
        HistoryEventKind::WorkflowExecutionTerminated { .. } => ChildResolution::Terminated,
        HistoryEventKind::WorkflowExecutionTimedOut {
            retry_state,
            new_execution_run_id: None,
            ..
        } => {
            metadata.retry_state = Some(retry_state.clone());
            ChildResolution::TimedOut
        }
        _ => return None,
    };
    Some(Command::ChildResolvedV2 {
        request: ChildResolvedRequest {
            child_workflow_id: child.workflow_id.clone(),
            resolved_run_id: Some(identity.child_final_run),
            resolution,
            now,
        },
        metadata,
    })
}
