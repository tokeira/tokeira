//! The start request of a run's successor: the run a continue-as-new close
//! names.
//!
//! The request is built from the closed run's state and its close event, as
//! v1.31.0 builds the new run from the continue-as-new attributes in the same
//! transaction (`workflow/mutable_state_impl.go` `AddContinueAsNewEvent` @
//! v1.31.0). This is the existing runtime's builder
//! (`tokeira-runtime`, `successor.rs`, `build_continue_as_new_start`), adapted
//! to take the started event's links as an argument: that builder is private to
//! its crate, and the spike does not change the runtime. Both must answer the
//! same; a change to one belongs in the other.

use time::OffsetDateTime;
use tokeira_kernel::{
    HistoryEvent, HistoryEventKind, Link, StartRequest, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowState,
};
use tokeira_types::{RequestContext, RequestId, RunKey};

/// The links of a run's started event, which a continue-as-new successor's
/// start carries forward (the existing runtime's `SuccessorPlan::ContinueAsNew`).
pub fn started_links(event: &HistoryEvent) -> Option<Vec<Link>> {
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted { links, .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { links, .. } => Some(links.clone()),
        _ => None,
    }
}

/// The successor's start, for the closed run `state` whose close event is
/// `close`; `None` when `close` is not a continue-as-new.
///
/// The request id is keyed on (predecessor, successor), so a repeated start
/// (a retry, or a delivery racing a lookup that started it first) is answered
/// by the run it already started.
pub fn continue_as_new_start(
    state: &WorkflowState,
    close: &HistoryEvent,
    links: Vec<Link>,
    now: OffsetDateTime,
) -> Option<StartRequest> {
    let HistoryEventKind::WorkflowExecutionContinuedAsNew {
        new_run_id,
        workflow_type,
        task_queue,
        input,
        memo,
        search_attributes,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        retry_policy,
        backoff_start_interval,
        cron_schedule,
        header,
        initiator,
        last_completion_result,
        successor_versioning_info,
        ..
    } = &close.kind
    else {
        return None;
    };
    let successor_run_id = *new_run_id;
    // The chain's origin carries forward, so execution-level timeouts and
    // lineage span the whole chain; the first run seeds it with its own.
    let first_execution_run_id = Some(state.first_execution_run_id.unwrap_or(state.run_id));
    let first_run_started_at = Some(state.first_run_started_at.unwrap_or(state.started_at));
    // Root identity only propagates within a child lineage; a top-level run is
    // its own root.
    let (root_workflow_id, root_run_id) = if state.parent_run_key.is_some() {
        (state.root_workflow_id.clone(), state.root_run_id)
    } else {
        (None, None)
    };
    Some(StartRequest {
        run_key: RunKey::derive(state.namespace_id, &state.workflow_id, successor_run_id),
        advice_policy: tokeira_runtime::continue_as_new_advice_policy(),
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: successor_run_id,
        workflow_type: workflow_type.clone(),
        // An empty queue means the predecessor's.
        task_queue: if task_queue.0.is_empty() {
            state.task_queue.clone()
        } else {
            task_queue.clone()
        },
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
        versioning_override: None,
        workflow_start_delay: *backoff_start_interval,
        // Completion callbacks and priority survive the hop
        // (`workflow/mutable_state_impl.go:2480,2573` @ v1.31.0).
        completion_callbacks: state.completion_callbacks.clone(),
        user_metadata: state.user_metadata.clone(),
        links,
        on_conflict_options: None,
        priority: state.priority.clone(),
        input: input.clone(),
        header: header.clone(),
        memo: memo.clone(),
        search_attributes: search_attributes.clone(),
        workflow_execution_timeout: *workflow_execution_timeout,
        workflow_run_timeout: *workflow_run_timeout,
        workflow_task_timeout: *workflow_task_timeout,
        retry_policy: retry_policy.clone(),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        initiator: Some(*initiator),
        attempt: 1,
        continued_execution_run_id: Some(state.run_id),
        first_execution_run_id,
        // A child that continues as new is still its parent's child, which is
        // told only when the whole chain ends.
        parent_run_key: state.parent_run_key,
        parent_workflow_id: state.parent_workflow_id.clone(),
        parent_run_id: state.parent_run_id,
        parent_namespace_id: state.parent_namespace_id,
        parent_namespace_name: state.parent_namespace_name.clone(),
        parent_initiated_event_id: state.parent_initiated_event_id,
        root_workflow_id,
        root_run_id,
        original_execution_run_id: Some(state.original_execution_run_id.unwrap_or(state.run_id)),
        continued_failure: state.close_failure.clone(),
        // The close event holds the result a cron chain carries forward.
        last_completion_result: last_completion_result.clone(),
        first_run_started_at,
        request: RequestContext {
            request_id: RequestId(format!(
                "continue-as-new:{}:{}",
                state.run_id.0, successor_run_id.0
            )),
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        client_cron_schedule: None,
        cron_schedule: cron_schedule.clone(),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: successor_versioning_info.clone(),
    })
}
