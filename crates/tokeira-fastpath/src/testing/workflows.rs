//! What clients and workers send, for the tests of the workflows.

use std::collections::BTreeMap;

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    AdmittedUpdateRequest, BasicKernel, CallbackSpec, CallbackState, Command, CompletionCallback,
    ContinueAsNewAdvicePolicy, HistoryEvent, Kernel as _, LoadedRun, ParentClosePolicy,
    SignalRequest, StartRequest, TerminateRequest, UpdateProtocolBody, WorkflowCommand,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest,
    WorkflowTaskCompletionLimits,
};
use tokeira_types::{
    EventPrincipal, Memo, NamespaceId, Payload, Payloads, RequestContext, RequestId, RetryPolicy,
    RunId, RunKey, SearchAttributes, ShardEpoch, TaskQueueName, Uuid, WorkerIdentity, WorkflowId,
    WorkflowTaskToken, WorkflowType,
};

/// The namespace of all workflows here.
pub(crate) const NAMESPACE_ID: NamespaceId = NamespaceId(Uuid::from_u128(1));
/// Their task queue.
pub(crate) const QUEUE: &str = "fastpath-queue";
/// The workflow that [`start_child`] asks for.
pub(crate) const CHILD: &str = "child-workflow";
/// The run in which [`continue_as_new`] goes on.
pub(crate) const NEXT: u128 = 3;

pub(crate) fn payload(data: &str) -> Payload {
    Payload::new(data.as_bytes().to_vec())
}

pub(crate) fn payloads(data: &str) -> Payloads {
    Payloads(vec![payload(data)])
}

pub(crate) fn worker() -> WorkerIdentity {
    WorkerIdentity("worker".into())
}

pub(crate) fn request(id: &str, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        caller_identity: Some("tester".into()),
        principal: None,
        received_at: now,
    }
}

/// The key of the run that [`start_request`] starts.
pub(crate) fn run_key(workflow_id: &str, run: u128) -> RunKey {
    let run_id = RunId(Uuid::from_u128(run));
    RunKey::derive(NAMESPACE_ID, &WorkflowId(workflow_id.into()), run_id).on_fast_path()
}

pub(crate) fn start_request(workflow_id: &str, run: u128, now: OffsetDateTime) -> StartRequest {
    let run_id = RunId(Uuid::from_u128(run));
    StartRequest {
        advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: run_key(workflow_id, run),
        namespace_id: NAMESPACE_ID,
        workflow_id: WorkflowId(workflow_id.into()),
        run_id,
        workflow_type: WorkflowType("one-activity".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        input: payloads("input"),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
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
        request: request("start", now),
        now,
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

pub(crate) fn signal_request(request_id: &str, now: OffsetDateTime) -> SignalRequest {
    SignalRequest {
        signal_name: "nudge".into(),
        input: payloads("signal"),
        header: None,
        links: Vec::new(),
        request: request(request_id, now),
        now,
    }
}

/// The token of the workflow task that runs in `state`.
pub(crate) fn token(state: &WorkflowState) -> WorkflowTaskToken {
    let pending = state.pending_workflow_task.as_ref().unwrap();
    WorkflowTaskToken {
        run_key: state.run_key,
        logical_seq: pending.logical_seq,
        started_event_id: pending.started_event_id.unwrap(),
        attempt: pending.attempt,
        shard_epoch: ShardEpoch::ZERO,
    }
}

/// The completion of that task with `commands`.
pub(crate) fn completion(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
    now: OffsetDateTime,
) -> WorkflowTaskCompletedRequest {
    completion_of(token(state), commands, now)
}

/// The completion of the task that has `token`.
pub(crate) fn completion_of(
    token: WorkflowTaskToken,
    commands: Vec<WorkflowCommand>,
    now: OffsetDateTime,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        token,
        client_discards_speculative_with_events: false,
        identity: worker(),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: Default::default(),
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands,
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: WorkflowTaskCompletionLimits::default(),
        delivered_update_ids: Default::default(),
        request: request("complete", now),
        now,
    }
}

/// An activity `a1` that is tried three times.
pub(crate) fn schedule_activity() -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: "a1".into(),
        activity_type: "greet".into(),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("activity-input"),
        header: None,
        request_eager_execution: false,
        use_workflow_build_id: false,
        retry_policy: Some(attempts(3)),
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: Some(Duration::seconds(30)),
        heartbeat_timeout: None,
        priority: None,
    }
}

pub(crate) fn complete_workflow() -> WorkflowCommand {
    WorkflowCommand::CompleteWorkflow {
        result: payloads("result"),
    }
}

/// A failure of no known kind. A retry policy has it tried again.
pub(crate) fn boom() -> Payload {
    payload("boom")
}

pub(crate) fn fail_workflow() -> WorkflowCommand {
    WorkflowCommand::FailWorkflow { failure: boom() }
}

/// A policy that tries again after a second, then after two, and so on.
pub(crate) fn attempts(maximum_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::seconds(1),
        backoff_coefficient: 2.0,
        maximum_interval: None,
        maximum_attempts,
        non_retryable_error_types: Vec::new(),
    }
}

/// The workflow goes on in the run [`NEXT`].
pub(crate) fn continue_as_new(retry_policy: Option<RetryPolicy>) -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        inherit_build_id: false,
        new_run_id: RunId(Uuid::from_u128(NEXT)),
        workflow_type: WorkflowType("another-type".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("next-input"),
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::ZERO,
        retry_policy,
        header: None,
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    }
}

/// The command that asks for [`CHILD`].
pub(crate) fn start_child(
    parent_close_policy: ParentClosePolicy,
    change: impl FnOnce(&mut WorkflowCommand),
) -> WorkflowCommand {
    let mut command = WorkflowCommand::StartChildWorkflow {
        inherit_build_id: false,
        versioning_override: None,
        child_workflow_id: WorkflowId(CHILD.into()),
        namespace_id: NAMESPACE_ID,
        namespace: None,
        workflow_type: WorkflowType("child".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("child-input"),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        priority: None,
    };
    change(&mut command);
    command
}

/// Signal the workflow `target`, or the run of it that is named.
pub(crate) fn signal(
    target: &str,
    run: Option<u128>,
    child_workflow_only: bool,
) -> WorkflowCommand {
    WorkflowCommand::SignalExternalWorkflowExecution {
        child_workflow_only,
        target_namespace_id: NAMESPACE_ID,
        target_namespace: None,
        target_workflow_id: WorkflowId(target.into()),
        target_run_id: run.map(|run| RunId(Uuid::from_u128(run))),
        signal_name: "nudge".into(),
        input: payloads("across"),
        header: None,
        control: String::new(),
    }
}

/// Ask the workflow `target` to cancel, or the run of it that is named.
pub(crate) fn cancel(
    target: &str,
    run: Option<u128>,
    child_workflow_only: bool,
) -> WorkflowCommand {
    WorkflowCommand::RequestCancelExternalWorkflowExecution {
        reason: "superseded".into(),
        child_workflow_only,
        target_namespace_id: NAMESPACE_ID,
        target_namespace: None,
        target_workflow_id: WorkflowId(target.into()),
        target_run_id: run.map(|run| RunId(Uuid::from_u128(run))),
        control: String::new(),
    }
}

/// An update that a client sends.
pub(crate) fn set(update_id: &str) -> AdmittedUpdateRequest {
    AdmittedUpdateRequest::new(update_id, "set", payloads("update-input"))
}

fn message(update_id: &str, what: &str, body: UpdateProtocolBody) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/{what}"),
        body,
    }
}

/// The worker takes on the update `request`, which it has got after the event `after`.
pub(crate) fn accept(request: AdmittedUpdateRequest, after: i64) -> WorkflowCommand {
    let update_id = request.update_id.clone();
    let body = UpdateProtocolBody::Accepted {
        update_id: update_id.clone(),
        accepted_request: Some(request),
        sequencing_event_id: after,
    };
    message(&update_id, "accept", body)
}

/// The worker has done what the update `update_id` asks for.
pub(crate) fn respond(update_id: &str, result: &str) -> WorkflowCommand {
    let body = UpdateProtocolBody::Completed {
        update_id: update_id.into(),
        result: payloads(result),
        failure: None,
        identity: "worker".into(),
        meta_update_id: Some(update_id.into()),
    };
    message(update_id, "complete", body)
}

pub(crate) fn reject(update_id: &str) -> WorkflowCommand {
    let body = UpdateProtocolBody::Rejected {
        update_id: update_id.into(),
        failure: payload("refused"),
        has_request: true,
    };
    message(update_id, "reject", body)
}

/// A completion callback as a client's start brings it.
pub(crate) fn callback(url: &str) -> CompletionCallback {
    CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: url.into(),
            header: BTreeMap::new(),
        },
        links: Vec::new(),
        trigger: Default::default(),
        registration_time: None,
        state: CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        next_attempt_at: None,
        last_attempt_complete_time: None,
    }
}

/// A run that had `callbacks` and was terminated.
pub(crate) fn closed_with_callbacks(callbacks: Vec<CompletionCallback>) -> WorkflowState {
    let now = OffsetDateTime::UNIX_EPOCH;
    let apply = |run, command| BasicKernel.apply(run, command).unwrap().next_state;
    let running = apply(
        LoadedRun::Absent,
        Command::Start(StartRequest {
            completion_callbacks: callbacks,
            ..start_request("closed", 2, now)
        }),
    );
    apply(
        LoadedRun::Existing(running),
        Command::Terminate(TerminateRequest {
            reason: "operator".into(),
            details: None,
            identity: "tester".into(),
            links: Vec::new(),
            first_execution_run_id: None,
            request: request("terminate", now),
            now,
        }),
    )
}

/// The kinds of the events in `history`, which has no gap.
pub(crate) fn kinds_of(history: &[(HistoryEvent, Option<EventPrincipal>)]) -> Vec<String> {
    let kinds = (1..).zip(history).map(|(event_id, (event, _))| {
        assert_eq!(event.event_id, event_id);
        let kind = format!("{:?}", event.kind);
        let ends = kind.find(|c: char| !c.is_alphanumeric());
        kind[..ends.unwrap_or(kind.len())].to_owned()
    });
    kinds.collect()
}
