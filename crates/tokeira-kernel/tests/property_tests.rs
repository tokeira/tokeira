// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]
use std::collections::BTreeMap;

#[path = "support/paused_workflow_tasks.rs"]
mod paused_workflow_tasks;

#[path = "support/workflow_dispatch.rs"]
mod workflow_dispatch;

#[path = "support/successor_semantics.rs"]
mod successor_semantics;

#[path = "support/outbound.rs"]
mod outbound;

#[path = "support/activity_receipts.rs"]
mod activity_receipts;

use proptest::prelude::*;
use prost::Message;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    ActivityControlTarget, ActivityOp, ActivityPauseInfo, ActivityPriorityPatch,
    ActivityResolution, ActivityResolvedRequest, ActivityState, BasicKernel,
    CallbackAttemptOutcome, CallbackCompletionOutcome, CallbackSpec, CallbackState,
    CallbackTrigger, CancelRequest, ChildResolution, ChildResolvedRequest,
    ChildStartConfirmedRequest, ChildStartResult, ChildWorkflowState, Command, CommandAnnotations,
    CompletionCallback, CompletionCallbackAttemptedRequest, ContinueAsNewVersioningBehavior,
    DispatchOp, EventGroupMarker, ExternalCancelResolvedRequest, ExternalCancelResult,
    ExternalSignalResolvedRequest, ExternalSignalResult, ExternalWorkflowExecution, FieldChange,
    Link, LoadedRun, NexusCompletionOutcome, NexusOperationCancellationState,
    NexusOperationResolvedRequest, NexusResolution, NexusTimeoutType, ParentClosePolicy,
    PauseActivityRequest, PauseInfo, PauseWorkflowRequest, PendingExternalCancel,
    PendingExternalSignal, PendingNexusOperation, PendingUpdate, PendingWorkflowTask, Priority,
    PriorityPatch, Reject, ReplayContext, RequestDedupeOp, ResetActivityRequest, ResetRequest,
    RetryContinuation, RetryState, SignalRequest, StartRequest, StartWorkflowTaskRequest,
    TerminateRequest, TimerDueRequest, TimerOp, TimerState, Transition, UnpauseActivityRequest,
    UnpauseWorkflowRequest, UpdateActivityOptionsRequest, UpdateExecutionOptionsRequest,
    UpdateProtocolBody, UpdateRequest, UserMetadata, VersionTarget, VersioningBehavior,
    VersioningOverride, VersioningOverrideChange, WorkerDeploymentVersionRef, WorkerVersionStamp,
    WorkflowCommand, WorkflowExecutionTimedOutRequest, WorkflowState, WorkflowTaskCompletedRequest,
    WorkflowTaskCompletionLimits, WorkflowTaskFailedCause, WorkflowTaskFailedRequest,
    WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType, WorkflowTimeoutType,
    WorkflowVersioningInfo,
    event::{HistoryEvent, HistoryEventKind},
    kernel::Kernel,
    merge_priority,
};
use tokeira_types::{
    BuildId, DeploymentId, EventPrincipal, ExecutionStatus, LogicalTaskSeq, Memo, NamespaceId,
    Payload, Payloads, RequestContext, RequestId, RetryPolicy, RunId, RunKey, SearchAttrValue,
    SearchAttributes, ShardEpoch, StickyAffinity, TaskQueueName, TransitionSeq, WorkerIdentity,
    WorkflowId, WorkflowTaskToken, WorkflowType,
};

fn fixed_now() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
}

fn default_workflow_task_timeout() -> Duration {
    Duration::seconds(10)
}

fn payload(data: &str) -> Payload {
    Payload::new(data.as_bytes().to_vec())
}

fn payloads(data: &str) -> Payloads {
    Payloads(vec![payload(data)])
}

fn memo_with(value: &str) -> Memo {
    Memo(BTreeMap::from([("k".into(), payload(value))]))
}

fn search_attrs_with(value: &str) -> SearchAttributes {
    SearchAttributes(BTreeMap::from([(
        "keyword".into(),
        SearchAttrValue::Keyword(value.into()),
    )]))
}

fn request_context(id: &str, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        caller_identity: Some("caller".into()),
        principal: None,
        received_at: now,
    }
}

fn sample_retry_policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::seconds(1),
        backoff_coefficient: 2.0,
        maximum_interval: Some(Duration::seconds(100)),
        maximum_attempts: 5,
        non_retryable_error_types: vec!["fatal".into()],
    }
}

fn completion_callback() -> CompletionCallback {
    CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: "https://callback.example/run".into(),
            header: BTreeMap::new(),
        },
        links: Vec::new(),
        trigger: CallbackTrigger::WorkflowClosed,
        registration_time: None,
        state: CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        last_attempt_complete_time: None,
        next_attempt_at: None,
    }
}

fn stamp_callbacks(
    callbacks: impl IntoIterator<Item = CompletionCallback>,
    now: OffsetDateTime,
) -> Vec<CompletionCallback> {
    callbacks
        .into_iter()
        .map(|mut callback| {
            if callback.registration_time.is_none() {
                callback.registration_time = Some(now);
            }
            callback
        })
        .collect()
}

fn stamp_callback_field_change(
    change: &FieldChange<Vec<CompletionCallback>>,
    now: OffsetDateTime,
) -> FieldChange<Vec<CompletionCallback>> {
    match change {
        FieldChange::Unchanged => FieldChange::Unchanged,
        FieldChange::Clear => FieldChange::Clear,
        FieldChange::Set(callbacks) => FieldChange::Set(stamp_callbacks(callbacks.clone(), now)),
    }
}

fn make_open_state(now: OffsetDateTime) -> WorkflowState {
    WorkflowState {
        activity_start_receipts: std::collections::BTreeMap::new(),
        inherited_build_id: None,
        used_worker_deployment_versions: Some(Vec::new()),
        completed_update_count: 0,
        signal_count: 0,
        outbound: Some(Default::default()),
        run_key: RunKey::new(),
        namespace_id: NamespaceId::new(),
        workflow_id: WorkflowId("workflow".into()),
        run_id: RunId::new(),
        workflow_type: WorkflowType("wf".into()),
        task_queue: TaskQueueName("queue".into()),
        deployment: None,
        build_id: None,
        versioning_info: None,
        worker_deployment_name: None,
        status: ExecutionStatus::Running,
        transition_seq: TransitionSeq(7),
        last_event_id: 14,
        external_payload_count: 0,
        external_payload_size_bytes: 0,
        next_workflow_task_seq: LogicalTaskSeq(4),
        pending_workflow_task: None,
        previous_started_event_id: 0,
        workflow_task_attempt: 1,
        workflow_task_attempts_since_last_success: 0,
        workflow_task_build: None,
        workflow_task_redirect_counter: 0,
        last_workflow_task_problem: None,
        sticky: None,
        pause_info: None,
        cancel_requested: false,
        wft_stamp: 0,
        memo: memo_with("memo"),
        search_attributes: search_attrs_with("search"),
        workflow_execution_timeout: Some(Duration::minutes(5)),
        workflow_run_timeout: Some(Duration::minutes(1)),
        workflow_task_timeout: default_workflow_task_timeout(),
        retry_policy: Some(sample_retry_policy()),
        attempt: 2,
        first_execution_run_id: Some(RunId::new()),
        original_execution_run_id: None,
        reset_run_id: None,
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        last_completion_result: None,
        activities: BTreeMap::new(),
        timers: BTreeMap::new(),
        children: BTreeMap::new(),
        closed_children_for_describe: None,
        pending_external_signals: BTreeMap::new(),
        pending_external_cancels: BTreeMap::new(),
        pending_updates: BTreeMap::new(),
        admitted_updates: std::collections::HashSet::new(),
        history_admitted_updates: Default::default(),
        held_update_callbacks: Default::default(),
        completed_updates: Default::default(),
        pending_nexus_operations: BTreeMap::new(),
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        workflow_start_delay: None,
        priority: None,
        started_at: now - Duration::minutes(10),
        first_run_started_at: Some(now - Duration::minutes(10)),
        closed_at: None,
        close_result: None,
        close_failure: None,
        request_id_infos: std::collections::BTreeMap::new(),
        buffered_events: Vec::new(),
        auto_reset_points: Vec::new(),
    }
}

fn with_pending_wft(
    mut state: WorkflowState,
    logical_seq: u64,
    started_event_id: Option<i64>,
    attempt: u32,
) -> WorkflowState {
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(logical_seq),
        scheduled_event_id: state.last_event_id - 1,
        scheduled_at: state.started_at,
        started_event_id,
        started_at: started_event_id.map(|_| state.started_at + Duration::seconds(1)),
        attempt,
    });
    state.next_workflow_task_seq = LogicalTaskSeq(logical_seq).next();
    state
}

fn completion_request(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
    limits: WorkflowTaskCompletionLimits,
    worker_version: Option<tokeira_kernel::WorkflowTaskWorkerVersion>,
    deployment_version: Option<WorkerDeploymentVersionRef>,
    force_new_workflow_task: bool,
    now: OffsetDateTime,
) -> WorkflowTaskCompletedRequest {
    let pending = state
        .pending_workflow_task
        .as_ref()
        .expect("completion requires a pending workflow task");
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending
                .started_event_id
                .expect("completion requires a started workflow task"),
            attempt: pending.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        identity: WorkerIdentity("worker".into()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version,
        versioning_behavior: VersioningBehavior::Unspecified,
        deployment_version,
        worker_deployment_name: None,
        sticky: None,
        commands,
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task,
        limits,
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
        now,
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    }
}

// History finds a duplicate activity ID only where it adds the event, after
// the input size and the pending limit, and records a duplicate child start
// like any other (workflow_task_completed_handler.go:513-558,1243-1262 @
// v1.32.0).
#[test]
fn a_duplicate_id_answers_after_the_pending_limit() {
    let now = fixed_now();
    for resource in [0u8, 1] {
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let repeated = vec![
            bounded_workflow_command(resource, 0, state.namespace_id),
            bounded_workflow_command(resource, 0, state.namespace_id),
        ];
        let limited = |limit| {
            let mut limits = WorkflowTaskCompletionLimits {
                pending_child_workflows: None,
                pending_activities: None,
                pending_signals: None,
                pending_cancel_requests: None,
                ..WorkflowTaskCompletionLimits::default()
            };
            if resource == 0 {
                limits.pending_child_workflows = limit;
            } else {
                limits.pending_activities = limit;
            }
            kernel().apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(completion_request(
                    &state,
                    repeated.clone(),
                    limits,
                    None,
                    None,
                    false,
                    now,
                )),
            )
        };
        let (cause, resource_name, duplicate) = if resource == 0 {
            (
                WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded,
                "child workflow executions",
                None,
            )
        } else {
            (
                WorkflowTaskFailedCause::PendingActivitiesLimitExceeded,
                "activities",
                Some(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::Reported(22),
                    message: Some(
                        "invalid history builder state for action: \
                         add-activitytask-scheduled-event, ActivityID: activity-0"
                            .into(),
                    ),
                }),
            )
        };
        assert_eq!(
            limited(Some(1)),
            Err(Reject::InvalidCommandAttributes {
                cause,
                message: Some(format!(
                    "the number of pending {resource_name}, 1, has reached the per-workflow limit of 1"
                )),
            })
        );
        match duplicate {
            Some(duplicate) => assert_eq!(limited(None), Err(duplicate)),
            None => assert!(limited(None).is_ok()),
        }
    }
}

fn bounded_workflow_command(
    resource: u8,
    index: usize,
    namespace_id: NamespaceId,
) -> WorkflowCommand {
    match resource {
        0 => WorkflowCommand::StartChildWorkflow {
            inherit_build_id: false,
            versioning_override: None,
            child_workflow_id: WorkflowId(format!("child-{index}")),
            namespace_id,
            namespace: None,
            workflow_type: WorkflowType("child-type".into()),
            task_queue: TaskQueueName("queue".into()),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Terminate,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            priority: None,
        },
        1 => WorkflowCommand::ScheduleActivity {
            activity_id: format!("activity-{index}"),
            activity_type: "activity-type".into(),
            task_queue: TaskQueueName("queue".into()),
            input: Payloads::default(),
            header: None,
            request_eager_execution: false,
            use_workflow_build_id: false,
            retry_policy: None,
            deployment: None,
            build_id: None,
            schedule_to_close_timeout: Some(Duration::seconds(30)),
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            priority: None,
        },
        2 => WorkflowCommand::SignalExternalWorkflowExecution {
            child_workflow_only: false,
            target_namespace_id: namespace_id,
            target_namespace: None,
            target_workflow_id: WorkflowId(format!("signal-target-{index}")),
            target_run_id: None,
            signal_name: "signal".into(),
            input: Payloads::default(),
            header: None,
            control: format!("signal-{index}"),
        },
        _ => WorkflowCommand::RequestCancelExternalWorkflowExecution {
            reason: String::new(),
            child_workflow_only: false,
            target_namespace_id: namespace_id,
            target_namespace: None,
            target_workflow_id: WorkflowId(format!("cancel-target-{index}")),
            target_run_id: None,
            control: format!("cancel-{index}"),
        },
    }
}

fn arb_annotations() -> impl Strategy<Value = CommandAnnotations> {
    let marker = prop_oneof![
        Just(EventGroupMarker::Unset),
        ("[ab]{0,3}", prop::option::of(any::<Vec<u8>>())).prop_map(|(id, label)| {
            EventGroupMarker::Label {
                id,
                label: label.map(Payload::new),
            }
        }),
        any::<i64>()
            .prop_map(|inbound_event_id| EventGroupMarker::InboundEvent { inbound_event_id }),
        "[ab]{0,3}"
            .prop_map(|inbound_update_id| EventGroupMarker::InboundUpdate { inbound_update_id }),
    ];
    let metadata = (prop::option::of(any::<u8>()), prop::option::of(any::<u8>())).prop_map(
        |(summary, details)| UserMetadata {
            summary: summary.map(|byte| Payload::new(vec![byte])),
            details: details.map(|byte| Payload::new(vec![byte])),
        },
    );
    (
        prop::collection::vec(marker, 0..5),
        prop::option::of(metadata),
    )
        .prop_map(|(event_group_markers, user_metadata)| CommandAnnotations {
            nexus_header: Default::default(),
            event_group_markers,
            user_metadata,
        })
}

proptest! {
    // Feature: v132-gated-surfaces, Property 5: markers land on the recording event, unchanged
    // A second cancellation event and protocol updates cannot claim another event's annotations.
    #[test]
    fn command_annotations_follow_the_recording_event(
        choices in prop::collection::vec((0u8..8, arb_annotations()), 0..9),
        pairs in prop::collection::vec(arb_annotations(), 5),
        close in 0u8..5,
        last in arb_annotations(),
    ) {
        let now = fixed_now();
        let state = with_pending_update(with_pending_wft(make_open_state(now), 3, Some(14), 1), "update");
        let mut commands = Vec::new();
        let mut expected = vec![CommandAnnotations::default()];
        let mut annotations = BTreeMap::new();
        for (index, (choice, annotation)) in choices.into_iter().enumerate() {
            let command = match choice {
                0..=3 => bounded_workflow_command(choice, index, state.namespace_id),
                4 => WorkflowCommand::RecordMarker {
                    marker_name: format!("marker-{index}"), details: Default::default(),
                    failure: None, header: None,
                },
                5 => WorkflowCommand::UpsertMemoPatch(Default::default()),
                6 => WorkflowCommand::UpsertSearchAttributesPatch(Default::default()),
                _ => WorkflowCommand::StartTimer {timer_id: format!("t-{index}"), fire_at: now + Duration::minutes(1)},
            };
            commands.push(command);
            expected.push(annotation.clone());
            if annotation != CommandAnnotations::default() {
                annotations.insert(index, annotation);
            }
        }

        let scheduled = state.last_event_id + expected.len() as i64 + 1;
        let more = [
            bounded_workflow_command(1, commands.len(), state.namespace_id),
            WorkflowCommand::RequestCancelActivity { scheduled_event_id: scheduled },
            WorkflowCommand::ScheduleNexusOperation {
                operation_id: "op".into(), endpoint: "endpoint".into(), service: "service".into(),
                operation: "operation".into(), input: Default::default(), schedule_to_close_timeout: Some(Duration::minutes(1)),
                schedule_to_start_timeout: None, start_to_close_timeout: None,
            },
            WorkflowCommand::CancelNexusOperation { scheduled_event_id: scheduled + 4 },
            WorkflowCommand::ProtocolMessage {
                message_id: "response".into(),
                body: UpdateProtocolBody::Completed {
                    update_id: "update".into(), meta_update_id: Some("update".into()), identity: "worker".into(),
                    failure: None, result: Default::default(),
                },
            },
        ];
        for (command, annotation) in more.into_iter().zip(pairs) {
            annotations.insert(commands.len(), annotation.clone());
            if matches!(command, WorkflowCommand::ProtocolMessage { .. }) {
                expected.push(Default::default());
            } else {
                expected.push(annotation);
            }
            if matches!(command, WorkflowCommand::RequestCancelActivity { .. }) {
                expected.push(Default::default());
                expected.push(Default::default());
            }
            commands.push(command);
        }
        commands.push(WorkflowCommand::StartTimerWithTimeout {timer_id: "cancel".into(), timeout: Duration::minutes(1)});
        expected.push(Default::default());
        annotations.insert(commands.len(), last.clone());
        commands.push(WorkflowCommand::CancelTimer {timer_id: "cancel".into()});
        expected.push(last.clone());
        if close != 0 {
            annotations.insert(commands.len(), last.clone());
            expected.push(last);
            commands.push(match close {
                1 => WorkflowCommand::CompleteWorkflow {result: Default::default()},
                2 => WorkflowCommand::FailWorkflow {failure: payload("failure")},
                3 => WorkflowCommand::CancelWorkflow {details: None},
                _ => WorkflowCommand::ContinueAsNew {
                    inherit_build_id: false,
                    new_run_id: RunId::new(), workflow_type: state.workflow_type.clone(), task_queue: state.task_queue.clone(),
                    input: Default::default(), memo: Default::default(), search_attributes: Default::default(),
                    workflow_execution_timeout: None, workflow_run_timeout: None, workflow_task_timeout: Duration::seconds(10),
                    retry_policy: None, header: None, initial_versioning_behavior: Default::default(), successor_versioning_info: None,
                },
            });
        }
        let mut request = completion_request(&state, commands, Default::default(), None, None, false, now);
        request.command_annotations = annotations;
        let transition = BasicKernel.apply(LoadedRun::Existing(state), Command::WorkflowTaskCompleted(request)).unwrap();
        prop_assert!(transition.history_events.len() >= expected.len());
        for (index, event) in transition.history_events.iter().enumerate() {
            let annotation = expected.get(index).cloned().unwrap_or_default();
            prop_assert_eq!(&event.event_group_markers, &annotation.event_group_markers);
            prop_assert_eq!(&event.user_metadata, &annotation.user_metadata);
            let bytes = postcard::to_allocvec(event).unwrap();
            prop_assert_eq!(&postcard::from_bytes::<HistoryEvent>(&bytes).unwrap(), event);
        }
    }
}

fn with_sticky(
    mut state: WorkflowState,
    worker_identity: &str,
    _now: OffsetDateTime,
) -> WorkflowState {
    state.sticky = Some(StickyAffinity {
        sticky_queue: tokeira_types::TaskQueueName(String::new()),
        schedule_to_start_timeout: time::Duration::ZERO,
        worker_identity: WorkerIdentity(worker_identity.into()),
    });
    state
}

fn with_paused_status(
    mut state: WorkflowState,
    now: OffsetDateTime,
    request_id: &str,
) -> WorkflowState {
    state.status = ExecutionStatus::Paused;
    state.pause_info = Some(PauseInfo {
        pause_time: now,
        identity: "operator".into(),
        reason: "paused".into(),
        request_id: request_id.into(),
    });
    state.wft_stamp = 1;
    state
}

/// `with_activity`, with the attempt started by a worker: a worker's response
/// is applied only to a started attempt.
fn with_started_activity(state: WorkflowState, activity_id: &str) -> WorkflowState {
    let started_at = state.started_at + Duration::seconds(1);
    let mut state = with_activity(state, activity_id);
    let activity = state
        .activities
        .get_mut(activity_id)
        .expect("activity was just inserted");
    activity.started_at = Some(started_at);
    activity.started_event_id = Some(8);
    state
}

fn with_activity(mut state: WorkflowState, activity_id: &str) -> WorkflowState {
    state.activities.insert(
        activity_id.into(),
        ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: activity_id.into(),
            activity_type: "activity-type".into(),
            schedule_event_id: state.last_event_id - 2,
            task_queue: TaskQueueName("activity-q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt: 1,
            retry_policy: None,
            schedule_to_close_timeout: Some(Duration::minutes(2)),
            schedule_to_start_timeout: Some(Duration::seconds(30)),
            start_to_close_timeout: Some(Duration::minutes(1)),
            heartbeat_timeout: Some(Duration::seconds(20)),
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
            kept_retry_expiration: None,
            current_attempt_scheduled_at: None,
            started_at: None,
            started_event_id: None,
            pause_info: None,
            stamp: 0,
            priority: None,
            last_heartbeat_at: None,
        },
    );
    state
}

fn with_timer(mut state: WorkflowState, timer_id: &str, now: OffsetDateTime) -> WorkflowState {
    state.timers.insert(
        timer_id.into(),
        TimerState {
            timer_id: timer_id.into(),
            started_event_id: state.last_event_id - 2,
            fire_at: now,
        },
    );
    state
}

fn with_child(
    mut state: WorkflowState,
    child_workflow_id: &str,
    initiated_event_id: i64,
    parent_close_policy: ParentClosePolicy,
    started: bool,
) -> WorkflowState {
    state.children.insert(
        initiated_event_id,
        ChildWorkflowState {
            child_workflow_id: WorkflowId(child_workflow_id.into()),
            namespace_id: state.namespace_id,
            namespace: None,
            workflow_type: WorkflowType("child-workflow".into()),
            header: None,
            child_run_id: started.then(RunId::new),
            initiated_event_id,
            started_event_id: started.then_some(initiated_event_id + 1),
            parent_close_policy,
        },
    );
    state
}

fn with_pending_external_signal(
    mut state: WorkflowState,
    initiated_event_id: i64,
) -> WorkflowState {
    state.pending_external_signals.insert(
        initiated_event_id,
        PendingExternalSignal {
            initiated_event_id,
            target_namespace_id: state.namespace_id,
            target_namespace: None,
            target_workflow_id: WorkflowId("target-signal".into()),
            target_run_id: Some(RunId::new()),
            signal_name: "sig".into(),
        },
    );
    state
}

fn with_pending_external_cancel(
    mut state: WorkflowState,
    initiated_event_id: i64,
) -> WorkflowState {
    state.pending_external_cancels.insert(
        initiated_event_id,
        PendingExternalCancel {
            initiated_event_id,
            target_namespace_id: state.namespace_id,
            target_namespace: None,
            target_workflow_id: WorkflowId("target-cancel".into()),
            target_run_id: Some(RunId::new()),
        },
    );
    state
}

fn with_pending_update(mut state: WorkflowState, update_id: &str) -> WorkflowState {
    state.pending_updates.insert(
        update_id.into(),
        PendingUpdate {
            update_id: update_id.into(),
            accepted_event_id: 10,
            name: "handler".into(),
        },
    );
    state
}

fn with_execution_options(mut state: WorkflowState, callbacks: usize) -> WorkflowState {
    state.set_versioning_override(Some(VersioningOverride::AutoUpgrade));
    state.completion_callbacks = vec![completion_callback(); callbacks];
    state
}

fn with_pending_nexus_operation(mut state: WorkflowState, operation_id: &str) -> WorkflowState {
    state.pending_nexus_operations.insert(
        operation_id.into(),
        PendingNexusOperation {
            delivery_stopped: false,
            operation_id: operation_id.into(),
            scheduled_event_id: 12,
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
            started: false,
            started_at: None,
            attempt: 0,
            last_attempt_complete_time: None,
            last_attempt_failure: None,
            next_attempt_at: None,
            operation_token: String::new(),
            input: Default::default(),
            cancellation: None,
        },
    );
    state
}

#[test]
fn workflow_state_deserialize_defaults_describe_metadata() {
    let mut value = serde_json::to_value(make_open_state(fixed_now())).unwrap();
    let object = value.as_object_mut().unwrap();
    object.remove("cancel_requested");
    object.remove("root_workflow_id");
    object.remove("root_run_id");

    let restored: WorkflowState = serde_json::from_value(value).unwrap();
    assert!(!restored.cancel_requested);
    assert_eq!(restored.root_workflow_id, None);
    assert_eq!(restored.root_run_id, None);
}

fn arb_open_state_for_reset(now: OffsetDateTime) -> impl Strategy<Value = WorkflowState> {
    (
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(
            move |(
                started_wft,
                sticky,
                activity,
                timer,
                child,
                ext_signal,
                ext_cancel,
                update,
                nexus,
            )| {
                let mut state = make_open_state(now);
                if started_wft {
                    state = with_pending_wft(state, 90, Some(30), 1);
                }
                if sticky {
                    state = with_sticky(state, "sticky-worker", now);
                }
                if activity {
                    state = with_activity(state, "activity-1");
                }
                if timer {
                    state = with_timer(state, "timer-1", now);
                }
                if child {
                    state = with_child(state, "child-1", 22, ParentClosePolicy::Terminate, true);
                }
                if ext_signal {
                    state = with_pending_external_signal(state, 31);
                }
                if ext_cancel {
                    state = with_pending_external_cancel(state, 32);
                }
                if update {
                    state = with_pending_update(state, "update-1");
                }
                if nexus {
                    state = with_pending_nexus_operation(state, "op-1");
                }
                state
            },
        )
}

fn arb_reset_request(
    state: WorkflowState,
    now: OffsetDateTime,
) -> impl Strategy<Value = ResetRequest> {
    (
        1i64..=state.last_event_id,
        arb_small_string(),
        arb_small_string(),
    )
        .prop_map(move |(fork_event_id, reason, request_id)| ResetRequest {
            fork_event_id,
            new_run_id: RunId::new(),
            reapply_exclude_signal: false,
            reapply_exclude_update: false,
            reapply_exclude_nexus: false,
            reapply_exclude_all: false,
            post_reset_options: Vec::new(),
            expected_current_run_key: None,
            reason,
            request: request_context(&request_id, now),
            now,
        })
}

fn arb_pause_workflow_request(now: OffsetDateTime) -> impl Strategy<Value = PauseWorkflowRequest> {
    (arb_small_string(), arb_small_string(), arb_small_string()).prop_map(
        move |(identity, reason, request_id)| PauseWorkflowRequest {
            identity,
            reason,
            request: request_context(&request_id, now),
            now,
        },
    )
}

fn arb_unpause_workflow_request(
    now: OffsetDateTime,
) -> impl Strategy<Value = UnpauseWorkflowRequest> {
    (arb_small_string(), arb_small_string(), arb_small_string()).prop_map(
        move |(identity, reason, request_id)| UnpauseWorkflowRequest {
            identity,
            reason,
            request: request_context(&request_id, now),
            now,
        },
    )
}

fn arb_update_activity_options_request(
    activity_id: String,
    now: OffsetDateTime,
) -> impl Strategy<Value = UpdateActivityOptionsRequest> {
    (
        arb_field_change(arb_small_string().prop_map(TaskQueueName)),
        arb_field_change(prop::option::of(arb_duration())),
        arb_field_change(prop::option::of(arb_duration())),
        arb_field_change(prop::option::of(arb_duration())),
        arb_field_change(prop::option::of(arb_duration())),
        arb_small_string(),
    )
        .prop_map(move |(task_queue, s2c, s2s, stc, hb, request_id)| {
            UpdateActivityOptionsRequest {
                target: ActivityControlTarget::Id(activity_id.clone()),
                task_queue,
                schedule_to_close_timeout: s2c,
                schedule_to_start_timeout: s2s,
                start_to_close_timeout: stc,
                heartbeat_timeout: hb,
                retry_policy: Default::default(),
                original_options: BTreeMap::new(),
                restore_original_options: false,
                reschedule_at: BTreeMap::new(),
                request: request_context(&request_id, now),
                now,
                priority: ActivityPriorityPatch::Unchanged,
            }
        })
}

fn arb_pause_activity_request(
    activity_id: String,
    now: OffsetDateTime,
) -> impl Strategy<Value = PauseActivityRequest> {
    (arb_small_string(), arb_small_string(), arb_small_string()).prop_map(
        move |(identity, reason, request_id)| PauseActivityRequest {
            pause_request_id: String::new(),
            target: ActivityControlTarget::Id(activity_id.clone()),
            identity,
            reason,
            rule_id: None,
            request: request_context(&request_id, now),
            now,
        },
    )
}

fn arb_unpause_activity_request(
    activity_id: String,
    now: OffsetDateTime,
) -> impl Strategy<Value = UnpauseActivityRequest> {
    arb_small_string().prop_map(move |request_id| UnpauseActivityRequest {
        target: ActivityControlTarget::Id(activity_id.clone()),
        reset_attempts: false,
        reset_heartbeat: false,
        dispatch_at: now,
        request: request_context(&request_id, now),
        now,
    })
}

fn arb_reset_activity_request(
    activity_id: String,
    now: OffsetDateTime,
) -> impl Strategy<Value = ResetActivityRequest> {
    (any::<bool>(), arb_small_string()).prop_map(move |(reset_heartbeat, request_id)| {
        ResetActivityRequest {
            target: ActivityControlTarget::Id(activity_id.clone()),
            reset_heartbeat,
            keep_paused: false,
            dispatch_at: now,
            original_options: BTreeMap::new(),
            restore_original_options: false,
            request: request_context(&request_id, now),
            now,
        }
    })
}

// --- Arbitrary strategies ---

fn arb_duration() -> impl Strategy<Value = Duration> {
    (1i64..600).prop_map(Duration::seconds)
}

fn arb_small_string() -> impl Strategy<Value = String> {
    "[a-z0-9]{1,8}".prop_map(|s| s)
}

fn arb_payload() -> impl Strategy<Value = Payload> {
    prop::collection::vec(any::<u8>(), 0..8).prop_map(Payload::new)
}

fn arb_payloads() -> impl Strategy<Value = Payloads> {
    prop::collection::vec(arb_payload(), 0..3).prop_map(Payloads)
}

fn arb_failure_payload() -> impl Strategy<Value = Payload> {
    "[a-z ]{0,20}".prop_map(|msg| {
        let failure = tokeira_proto::public::temporal::api::failure::v1::Failure {
            message: msg,
            ..Default::default()
        };
        let mut data = Vec::new();
        failure.encode(&mut data).unwrap();
        let mut metadata = BTreeMap::new();
        metadata.insert("encoding".to_string(), b"temporal/failure+proto".to_vec());
        Payload {
            data,
            metadata,
            external_payloads: Vec::new(),
        }
    })
}

fn arb_memo() -> impl Strategy<Value = Memo> {
    prop::collection::btree_map(arb_small_string(), arb_payload(), 0..3).prop_map(Memo)
}

fn arb_search_attributes() -> impl Strategy<Value = SearchAttributes> {
    prop::collection::btree_map(arb_small_string(), arb_small_string(), 0..3).prop_map(|m| {
        SearchAttributes(
            m.into_iter()
                .map(|(k, v)| (k, SearchAttrValue::Keyword(v)))
                .collect(),
        )
    })
}

fn arb_record_marker_command() -> impl Strategy<Value = WorkflowCommand> {
    (
        arb_small_string(),
        prop::collection::btree_map(arb_small_string(), arb_payloads(), 0..3),
        prop::option::of(arb_payload()),
        prop::option::of(prop::collection::btree_map(
            arb_small_string(),
            arb_payload(),
            0..3,
        )),
    )
        .prop_map(
            |(marker_name, details, failure, header)| WorkflowCommand::RecordMarker {
                marker_name,
                details,
                failure,
                header,
            },
        )
}

fn arb_schedule_nexus_operation_command() -> impl Strategy<Value = WorkflowCommand> {
    (
        arb_small_string(),
        arb_small_string(),
        arb_small_string(),
        arb_small_string(),
        arb_payloads(),
        prop::option::of(arb_duration()),
    )
        .prop_map(
            |(operation_id, endpoint, service, operation, input, schedule_to_close_timeout)| {
                WorkflowCommand::ScheduleNexusOperation {
                    operation_id,
                    endpoint,
                    service,
                    operation,
                    input,
                    schedule_to_close_timeout,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                }
            },
        )
}

fn arb_field_change<T: Strategy>(strategy: T) -> impl Strategy<Value = FieldChange<T::Value>>
where
    T::Value: Clone + std::fmt::Debug,
{
    prop_oneof![
        Just(FieldChange::Unchanged),
        strategy.prop_map(FieldChange::Set),
        Just(FieldChange::Clear),
    ]
}

fn arb_update_execution_options_request(
    now: OffsetDateTime,
) -> impl Strategy<Value = UpdateExecutionOptionsRequest> {
    (
        prop_oneof![
            Just(VersioningOverrideChange::Unchanged),
            Just(VersioningOverrideChange::Set(
                VersioningOverride::AutoUpgrade
            )),
            Just(VersioningOverrideChange::Clear),
            Just(VersioningOverrideChange::SetAndRecord(
                VersioningOverride::AutoUpgrade
            )),
        ],
        arb_field_change(prop::collection::vec(Just(completion_callback()), 0..3)),
        arb_small_string().prop_map(Some),
        arb_small_string(),
        arb_field_change(arb_priority_patch()),
    )
        .prop_map(
            move |(
                versioning_override,
                completion_callbacks,
                attached_request_id,
                request_id,
                priority,
            )| {
                UpdateExecutionOptionsRequest {
                    versioning_override,
                    completion_callbacks,
                    attached_completion_callbacks: Vec::new(),
                    attached_links: Vec::new(),
                    attached_request_id,
                    request: request_context(&request_id, now),
                    now,
                    priority,
                    completion_callback_limit: None,
                }
            },
        )
}

fn arb_priority_patch() -> impl Strategy<Value = PriorityPatch> {
    (
        prop::option::of(0i32..3),
        prop::option::of(arb_small_string()),
        prop::option::of(0.1f32..10.0),
    )
        .prop_map(
            |(priority_key, fairness_key, fairness_weight)| PriorityPatch {
                priority_key,
                fairness_key,
                fairness_weight,
            },
        )
}

/// The options that an update meets: an override, or none, and a priority, or none.
fn arb_options() -> impl Strategy<Value = Options> {
    (
        prop::option::of(Just(VersioningOverride::AutoUpgrade)),
        arb_priority(),
    )
}

type Options = (Option<VersioningOverride>, Option<Priority>);

fn with_options(mut state: WorkflowState, (override_, priority): Options) -> WorkflowState {
    state.set_versioning_override(override_);
    state.priority = priority;
    state
}

/// The options that an update leaves, and what its event names: both options once one of
/// them changes or came in the older fields, and neither for an update that only attaches
/// (`MergeAndApply`, service/history/api/updateworkflowoptions/api.go:142-167 @ v1.32.0).
fn model_options_update(
    before: &Options,
    req: &UpdateExecutionOptionsRequest,
) -> (
    Options,
    FieldChange<VersioningOverride>,
    FieldChange<Priority>,
) {
    let mut recorded = false;
    let override_ = match &req.versioning_override {
        VersioningOverrideChange::Unchanged => before.0.clone(),
        VersioningOverrideChange::Set(value) => Some(value.clone()),
        VersioningOverrideChange::SetAndRecord(value) => {
            recorded = true;
            Some(value.clone())
        }
        VersioningOverrideChange::Clear => None,
        VersioningOverrideChange::SetImpliedPinned
        | VersioningOverrideChange::SetImpliedPinnedAndRecord => {
            unreachable!("generator excludes state-dependent implied pins")
        }
    };
    let priority = match &req.priority {
        FieldChange::Unchanged => before.1.clone(),
        FieldChange::Set(patch) => {
            let mut merged = before.1.clone().unwrap_or(Priority {
                priority_key: 0,
                fairness_key: String::new(),
                fairness_weight: 0.0,
            });
            if let Some(value) = patch.priority_key {
                merged.priority_key = value;
            }
            if let Some(value) = &patch.fairness_key {
                merged.fairness_key.clone_from(value);
            }
            if let Some(value) = patch.fairness_weight {
                merged.fairness_weight = value;
            }
            Some(merged)
        }
        FieldChange::Clear => None,
    };
    let after = (override_, priority);
    if after == *before && !recorded {
        return (after, FieldChange::Unchanged, FieldChange::Unchanged);
    }
    let named_override = match &after.0 {
        Some(value) => FieldChange::Set(value.clone()),
        None => FieldChange::Clear,
    };
    let named_priority = match &after.1 {
        Some(value) => FieldChange::Set(value.clone()),
        // Only a client that removes the priority has it cleared. The wire event has no
        // field for that.
        None if before.1.is_some() => FieldChange::Clear,
        None => FieldChange::Unchanged,
    };
    (after, named_override, named_priority)
}

fn arb_retry_policy() -> impl Strategy<Value = RetryPolicy> {
    (
        arb_duration(),
        1.0f64..5.0f64,
        prop::option::of(arb_duration()),
        1u32..10u32,
        prop::collection::vec(arb_small_string(), 0..3),
    )
        .prop_map(
            |(
                initial_interval,
                backoff_coefficient,
                maximum_interval,
                maximum_attempts,
                non_retryable_error_types,
            )| RetryPolicy {
                initial_interval,
                backoff_coefficient,
                maximum_interval,
                maximum_attempts,
                non_retryable_error_types,
            },
        )
}

fn arb_start_request() -> impl Strategy<Value = StartRequest> {
    (
        arb_payloads(),
        arb_memo(),
        arb_search_attributes(),
        prop::option::of(arb_duration()),
        prop::option::of(arb_duration()),
        arb_duration(),
        prop::option::of(arb_retry_policy()),
        1u32..10u32,
        prop::option::of(any::<i64>().prop_map(|secs| {
            OffsetDateTime::from_unix_timestamp(secs.clamp(-2_000_000_000, 4_000_000_000)).unwrap()
        })),
    )
        .prop_map(
            |(
                input,
                memo,
                search_attributes,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                retry_policy,
                attempt,
                first_run_started_at,
            )| {
                let now = fixed_now();
                let run_id = RunId::new();
                StartRequest {
                    advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                    initiator: None,
                    run_key: RunKey::new(),
                    namespace_id: NamespaceId::new(),
                    workflow_id: WorkflowId("workflow".into()),
                    run_id,
                    workflow_type: WorkflowType("wf".into()),
                    task_queue: TaskQueueName("queue".into()),
                    deployment: None,
                    build_id: None,
                    versioning_override: None,
                    workflow_start_delay: None,
                    completion_callbacks: Vec::new(),
                    user_metadata: None,
                    links: Vec::new(),
                    on_conflict_options: None,
                    priority: None,
                    input,
                    header: None,
                    memo,
                    search_attributes,
                    workflow_execution_timeout,
                    workflow_run_timeout,
                    workflow_task_timeout,
                    retry_policy,
                    conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                    reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                    attempt,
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
                    first_run_started_at,
                    request: request_context("prop-start", now),
                    now,
                    client_cron_schedule: None,
                    cron_schedule: None,
                    eager_execution_accepted: false,
                    reserved_poller_identity: None,
                    inherited_versioning_info: None,
                }
            },
        )
}

fn arb_worker_deployment_version_ref() -> impl Strategy<Value = WorkerDeploymentVersionRef> {
    ("[a-z][a-z0-9-]{0,16}", "[a-z][a-z0-9-]{0,16}").prop_map(|(deployment_name, build_id)| {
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

fn arb_continue_as_new_versioning_behavior()
-> impl Strategy<Value = ContinueAsNewVersioningBehavior> {
    prop_oneof![
        Just(ContinueAsNewVersioningBehavior::Unspecified),
        Just(ContinueAsNewVersioningBehavior::AutoUpgrade),
        Just(ContinueAsNewVersioningBehavior::UseRampingVersion),
        (3i32..32).prop_map(ContinueAsNewVersioningBehavior::Unknown),
    ]
}

fn arb_versioning_override() -> impl Strategy<Value = VersioningOverride> {
    prop_oneof![
        arb_worker_deployment_version_ref()
            .prop_map(|version| VersioningOverride::Pinned { version }),
        Just(VersioningOverride::AutoUpgrade),
    ]
}

fn arb_version_target_lineage() -> impl Strategy<Value = Option<VersionTarget>> {
    prop_oneof![
        Just(None),
        Just(Some(VersionTarget::Unversioned)),
        arb_worker_deployment_version_ref()
            .prop_map(|version| Some(VersionTarget::Deployment(version))),
    ]
}

fn arb_user_metadata() -> impl Strategy<Value = Option<UserMetadata>> {
    prop::option::of(
        (
            prop::option::of(arb_payload()),
            prop::option::of(arb_payload()),
        )
            .prop_map(|(summary, details)| UserMetadata { summary, details }),
    )
}

fn arb_links() -> impl Strategy<Value = Vec<Link>> {
    prop::collection::vec(
        arb_small_string().prop_map(|job_id| Link::BatchJob { job_id }),
        0..3,
    )
}

fn arb_priority() -> impl Strategy<Value = Option<Priority>> {
    prop::option::of(arb_priority_value())
}

fn arb_priority_value() -> impl Strategy<Value = Priority> {
    (0i32..100, arb_small_string(), 0.1f32..10.0).prop_map(
        |(priority_key, fairness_key, fairness_weight)| Priority {
            priority_key,
            fairness_key,
            fairness_weight,
        },
    )
}

fn arb_workflow_versioning_info() -> impl Strategy<Value = WorkflowVersioningInfo> {
    (
        arb_versioning_behavior(),
        prop::option::of(arb_worker_deployment_version_ref()),
        prop::option::of(arb_versioning_override()),
        prop::option::of(arb_worker_deployment_version_ref()),
        -1000i64..1000i64,
        arb_continue_as_new_versioning_behavior(),
    )
        .prop_map(
            |(
                behavior,
                deployment_version,
                versioning_override,
                version_transition,
                revision_number,
                continue_as_new_initial_versioning_behavior,
            )| WorkflowVersioningInfo {
                behavior,
                deployment_version,
                versioning_override,
                version_transition: version_transition.map(VersionTarget::Deployment),
                revision_number,
                continue_as_new_initial_versioning_behavior,
                ..WorkflowVersioningInfo::default()
            },
        )
}

fn arb_wft_versioning_completion() -> impl Strategy<
    Value = (
        VersioningBehavior,
        Option<WorkerDeploymentVersionRef>,
        Option<String>,
    ),
> {
    (
        arb_versioning_behavior(),
        prop::option::of(arb_worker_deployment_version_ref()),
        prop::option::of("[a-z][a-z0-9-]{0,16}"),
    )
}

fn arb_activity_resolution() -> impl Strategy<Value = ActivityResolution> {
    prop_oneof![
        arb_payloads().prop_map(|result| ActivityResolution::Completed { result }),
        (arb_failure_payload(), arb_retry_state()).prop_map(|(failure, retry_state)| {
            ActivityResolution::Failed {
                failure,
                retry_state,
            }
        }),
        (
            arb_small_string(),
            arb_retry_state(),
            prop::option::of(arb_failure_payload()),
        )
            .prop_map(|(timeout_type, retry_state, failure)| {
                ActivityResolution::TimedOut {
                    timeout_type,
                    retry_state,
                    failure,
                }
            }),
        prop::option::of(arb_payloads())
            .prop_map(|details| ActivityResolution::Canceled { details }),
    ]
}

fn arb_schedule_activity_command() -> impl Strategy<Value = WorkflowCommand> {
    (
        arb_small_string(),
        arb_small_string(),
        arb_payloads(),
        arb_duration(),
        prop::option::of(arb_duration()),
        prop::option::of(arb_duration()),
        prop::option::of(arb_duration()),
    )
        .prop_map(
            |(
                activity_id,
                task_queue,
                input,
                schedule_to_close_timeout,
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
            )| WorkflowCommand::ScheduleActivity {
                activity_id,
                activity_type: "activity-type".into(),
                task_queue: TaskQueueName(task_queue),
                input,
                header: None,
                request_eager_execution: false,
                use_workflow_build_id: false,
                retry_policy: None,
                deployment: None,
                build_id: None,
                schedule_to_close_timeout: Some(schedule_to_close_timeout),
                schedule_to_start_timeout,
                start_to_close_timeout,
                heartbeat_timeout,
                priority: None,
            },
        )
}

fn arb_wft_failed_cause() -> impl Strategy<Value = WorkflowTaskFailedCause> {
    // Worker-reported RespondWorkflowTaskFailed causes only. `ResetWorkflow` is a
    // SYSTEM cause authored internally by the reset flow (it re-drives from the fork
    // point on a fresh normal task rather than a transient retry), so it never
    // reaches this worker-failure path and is excluded from the transient-model
    // properties (reset is covered by golden_tests + the reset conformance suites).
    prop_oneof![
        Just(WorkflowTaskFailedCause::NonDeterminismError),
        Just(WorkflowTaskFailedCause::BadScheduleActivityAttributes),
        Just(WorkflowTaskFailedCause::BadStartTimerAttributes),
        Just(WorkflowTaskFailedCause::UnhandledCommand),
        Just(WorkflowTaskFailedCause::BadRequestCancelActivityAttributes),
        Just(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure),
        Just(WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes),
    ]
}

fn arb_wft_failed_request(
    logical_seq: LogicalTaskSeq,
    started_event_id: i64,
    now: OffsetDateTime,
) -> impl Strategy<Value = WorkflowTaskFailedRequest> {
    (
        arb_wft_failed_cause(),
        prop::option::of(arb_payload()),
        arb_small_string(),
    )
        .prop_map(move |(failure_cause, failure_details, worker_identity)| {
            WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq,
                started_event_id,
                failure_cause,
                failure_details,
                worker_identity: WorkerIdentity(worker_identity),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }
        })
}

fn arb_wft_timed_out_request(
    logical_seq: LogicalTaskSeq,
    started_event_id: i64,
    now: OffsetDateTime,
) -> impl Strategy<Value = WorkflowTaskTimedOutRequest> {
    Just(WorkflowTaskTimedOutRequest {
        logical_seq,
        started_event_id,
        timeout_type: WorkflowTaskTimeoutType::StartToClose,
        now,
    })
}

fn arb_external_workflow_execution() -> impl Strategy<Value = ExternalWorkflowExecution> {
    arb_small_string().prop_map(|workflow_id| ExternalWorkflowExecution {
        namespace_id: NamespaceId::new(),
        workflow_id: WorkflowId(workflow_id),
        run_id: RunId::new(),
    })
}

fn arb_cancel_request(now: OffsetDateTime) -> impl Strategy<Value = CancelRequest> {
    (
        arb_small_string(),
        prop::option::of(arb_external_workflow_execution()),
        arb_small_string(),
        arb_links(),
    )
        .prop_map(
            move |(reason, external_initiator, request_id, links)| CancelRequest {
                first_execution_run_id: None,
                reason,
                external_initiator,
                external_initiated_event_id: 0,
                links,
                request: request_context(&request_id, now),
                now,
            },
        )
}

fn arb_terminate_request(now: OffsetDateTime) -> impl Strategy<Value = TerminateRequest> {
    (
        arb_small_string(),
        prop::option::of(arb_payloads()),
        arb_small_string(),
        arb_small_string(),
        arb_links(),
    )
        .prop_map(
            move |(reason, details, identity, request_id, links)| TerminateRequest {
                first_execution_run_id: None,
                reason,
                details,
                identity,
                links,
                request: request_context(&request_id, now),
                now,
            },
        )
}

fn arb_workflow_timeout_type() -> impl Strategy<Value = WorkflowTimeoutType> {
    prop_oneof![
        Just(WorkflowTimeoutType::ExecutionTimeout),
        Just(WorkflowTimeoutType::RunTimeout),
    ]
}

fn arb_retry_state() -> impl Strategy<Value = RetryState> {
    prop_oneof![
        Just(RetryState::InProgress),
        Just(RetryState::NonRetryableFailure),
        Just(RetryState::Timeout),
        Just(RetryState::MaximumAttemptsReached),
        Just(RetryState::RetryPolicyNotSet),
        Just(RetryState::InternalServerError),
        Just(RetryState::CancelRequested),
    ]
}

fn arb_continue_as_new_command() -> impl Strategy<Value = WorkflowCommand> {
    (
        arb_small_string(),
        arb_small_string(),
        arb_payloads(),
        arb_memo(),
        arb_search_attributes(),
        prop::option::of(arb_duration()),
        prop::option::of(arb_duration()),
        arb_duration(),
    )
        .prop_map(
            |(
                workflow_type,
                task_queue,
                input,
                memo,
                search_attributes,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
            )| WorkflowCommand::ContinueAsNew {
                inherit_build_id: false,
                header: None,
                new_run_id: RunId::new(),
                workflow_type: WorkflowType(workflow_type),
                task_queue: TaskQueueName(task_queue),
                input,
                memo,
                search_attributes,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                retry_policy: None,
                initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
                successor_versioning_info: None,
            },
        )
}

fn arb_parent_close_policy() -> impl Strategy<Value = ParentClosePolicy> {
    prop_oneof![
        Just(ParentClosePolicy::Terminate),
        Just(ParentClosePolicy::RequestCancel),
        Just(ParentClosePolicy::Abandon),
    ]
}

fn arb_child_start_result() -> impl Strategy<Value = ChildStartResult> {
    prop_oneof![
        arb_small_string().prop_map(|workflow_type| ChildStartResult::Started {
            child_run_id: RunId::new(),
            workflow_type: WorkflowType(workflow_type),
        }),
        arb_small_string().prop_map(|cause| ChildStartResult::Failed { cause }),
    ]
}

fn arb_child_resolution() -> impl Strategy<Value = ChildResolution> {
    prop_oneof![
        arb_payloads().prop_map(|result| ChildResolution::Completed { result }),
        arb_failure_payload().prop_map(|failure| ChildResolution::Failed { failure }),
        Just(ChildResolution::Canceled),
        Just(ChildResolution::Terminated),
        Just(ChildResolution::TimedOut),
    ]
}

fn arb_external_signal_result() -> impl Strategy<Value = ExternalSignalResult> {
    prop_oneof![
        Just(ExternalSignalResult::Signaled),
        arb_small_string().prop_map(|cause| ExternalSignalResult::Failed { cause }),
    ]
}

fn arb_external_cancel_result() -> impl Strategy<Value = ExternalCancelResult> {
    prop_oneof![
        Just(ExternalCancelResult::CancelRequested),
        arb_small_string().prop_map(|cause| ExternalCancelResult::Failed { cause }),
    ]
}

fn arb_update_request(now: OffsetDateTime) -> impl Strategy<Value = UpdateRequest> {
    (
        arb_small_string(),
        arb_small_string(),
        arb_payloads(),
        arb_small_string(),
    )
        .prop_map(
            move |(update_id, update_name, input, request_id)| UpdateRequest {
                update_id,
                update_name,
                input,
                request: request_context(&request_id, now),
                now,
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            },
        )
}

fn arb_update_completed_command() -> impl Strategy<Value = WorkflowCommand> {
    (arb_small_string(), arb_payloads())
        .prop_map(|(update_id, result)| WorkflowCommand::UpdateCompleted { update_id, result })
}

fn arb_update_rejected_command() -> impl Strategy<Value = WorkflowCommand> {
    (arb_small_string(), arb_failure_payload())
        .prop_map(|(update_id, failure)| WorkflowCommand::UpdateRejected { update_id, failure })
}

fn arb_workflow_execution_timed_out_request(
    now: OffsetDateTime,
) -> impl Strategy<Value = WorkflowExecutionTimedOutRequest> {
    (arb_workflow_timeout_type(), arb_retry_state()).prop_map(move |(timeout_type, retry_state)| {
        WorkflowExecutionTimedOutRequest {
            timeout_type,
            retry_state,
            new_execution_run_id: None,
            now,
        }
    })
}

fn arb_nexus_resolution() -> impl Strategy<Value = NexusResolution> {
    prop_oneof![
        Just(NexusResolution::Started {
            operation_token: String::new(),
            links: Vec::new()
        }),
        arb_payloads().prop_map(|result| NexusResolution::Completed {
            result,
            links: Vec::new(),
        }),
        arb_failure_payload().prop_map(|failure| NexusResolution::Failed { failure }),
        Just(NexusResolution::Canceled),
        Just(NexusResolution::TimedOut {
            timeout_type: NexusTimeoutType::ScheduleToClose,
        }),
    ]
}

fn arb_worker_close_with_timers() -> impl Strategy<Value = (LoadedRun, Command)> {
    let now = fixed_now();
    (
        0usize..4,
        0usize..3,
        prop_oneof![
            arb_payloads().prop_map(|result| WorkflowCommand::CompleteWorkflow { result }),
            arb_failure_payload().prop_map(|failure| WorkflowCommand::FailWorkflow { failure }),
            Just(WorkflowCommand::CancelWorkflow { details: None }),
            arb_continue_as_new_command(),
        ],
    )
        .prop_map(move |(pending, started, close)| {
            let mut state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
            for index in 0..pending {
                state = with_timer(state, &format!("pending-{index}"), now);
            }
            let mut commands: Vec<_> = (0..started)
                .map(|index| WorkflowCommand::StartTimer {
                    timer_id: format!("started-{index}"),
                    fire_at: now + time::Duration::minutes(5),
                })
                .collect();
            commands.push(close);
            let req =
                completion_request(&state, commands, Default::default(), None, None, false, now);
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(req),
            )
        })
}

fn arb_valid_pair() -> impl Strategy<Value = (LoadedRun, Command)> {
    let now = fixed_now();
    prop_oneof![
        arb_start_request().prop_map(|req| (LoadedRun::Absent, Command::Start(req))),
        arb_payloads().prop_map(move |input| {
            let state = make_open_state(now);
            let req = SignalRequest {
                signal_name: "sig".into(),
                input,
                header: None,
                links: Vec::new(),
                request: request_context("prop-signal", now),
                now,
            };
            (LoadedRun::Existing(state), Command::Signal(req))
        }),
        arb_cancel_request(now).prop_map(move |req| {
            let state = make_open_state(now);
            (LoadedRun::Existing(state), Command::Cancel(req))
        }),
        arb_terminate_request(now).prop_map(move |req| {
            let state = make_open_state(now);
            (LoadedRun::Existing(state), Command::Terminate(req))
        }),
        arb_pause_workflow_request(now).prop_map(move |req| {
            let state = with_activity(make_open_state(now), "activity-1");
            (LoadedRun::Existing(state), Command::PauseWorkflow(req))
        }),
        arb_unpause_workflow_request(now).prop_map(move |req| {
            let state = with_activity(
                with_paused_status(make_open_state(now), now, "pause-req"),
                "activity-1",
            );
            (LoadedRun::Existing(state), Command::UnpauseWorkflow(req))
        }),
        arb_open_state_for_reset(now).prop_flat_map(move |state| {
            arb_reset_request(state.clone(), now)
                .prop_map(move |req| (LoadedRun::Existing(state.clone()), Command::Reset(req)))
        }),
        arb_update_activity_options_request("activity-1".into(), now).prop_map(move |req| {
            let state = with_activity(make_open_state(now), "activity-1");
            (
                LoadedRun::Existing(state),
                Command::UpdateActivityOptions(req),
            )
        }),
        arb_pause_activity_request("activity-1".into(), now).prop_map(move |req| {
            let state = with_activity(make_open_state(now), "activity-1");
            (LoadedRun::Existing(state), Command::PauseActivity(req))
        }),
        arb_unpause_activity_request("activity-1".into(), now).prop_map(move |req| {
            let mut state = with_activity(make_open_state(now), "activity-1");
            if let Some(activity) = state.activities.get_mut("activity-1") {
                activity.pause_info = Some(ActivityPauseInfo {
                    pause_time: now,
                    identity: "operator".into(),
                    reason: "pause".into(),
                    rule_id: None,
                });
                activity.stamp = 1;
            }
            (LoadedRun::Existing(state), Command::UnpauseActivity(req))
        }),
        arb_reset_activity_request("activity-1".into(), now).prop_map(move |req| {
            let state = with_activity(make_open_state(now), "activity-1");
            (LoadedRun::Existing(state), Command::ResetActivity(req))
        }),
        arb_update_execution_options_request(now).prop_map(move |req| {
            let state = make_open_state(now);
            (
                LoadedRun::Existing(state),
                Command::UpdateExecutionOptions(req),
            )
        }),
        arb_workflow_execution_timed_out_request(now).prop_map(move |req| {
            let state = with_sticky(
                with_timer(
                    with_activity(make_open_state(now), "activity-1"),
                    "timer-1",
                    now,
                ),
                "sticky-worker",
                now,
            );
            (
                LoadedRun::Existing(state),
                Command::WorkflowExecutionTimedOut(req),
            )
        }),
        (0u64..10u64).prop_map(move |offset| {
            let logical_seq = 20 + offset;
            let state = with_pending_wft(make_open_state(now), logical_seq, None, 0);
            let req = StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(logical_seq),
                worker_identity: WorkerIdentity("worker".into()),
                request_id: format!("start-wft-{logical_seq}"),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now,
            };
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskStarted(req),
            )
        }),
        prop_oneof![
            Just(vec![WorkflowCommand::RequestNewWorkflowTask]),
            arb_schedule_activity_command().prop_map(|cmd| vec![cmd]),
            arb_record_marker_command().prop_map(|cmd| vec![cmd]),
            arb_schedule_nexus_operation_command().prop_map(|cmd| vec![cmd]),
            arb_payloads().prop_map(|result| vec![WorkflowCommand::CompleteWorkflow { result }]),
            arb_failure_payload()
                .prop_map(|failure| vec![WorkflowCommand::FailWorkflow { failure }]),
            arb_continue_as_new_command().prop_map(|cmd| vec![cmd]),
            (
                arb_small_string(),
                arb_small_string(),
                arb_small_string(),
                arb_payloads(),
                arb_parent_close_policy()
            )
                .prop_map(
                    |(child_workflow_id, workflow_type, task_queue, input, parent_close_policy)| {
                        vec![WorkflowCommand::StartChildWorkflow {
                            inherit_build_id: false,
                            versioning_override: None,
                            child_workflow_id: WorkflowId(child_workflow_id),
                            namespace_id: NamespaceId::new(),
                            namespace: None,
                            workflow_type: WorkflowType(workflow_type),
                            task_queue: TaskQueueName(task_queue),
                            input,
                            header: None,
                            memo: Memo::default(),
                            search_attributes: SearchAttributes::default(),
                            workflow_execution_timeout: None,
                            workflow_run_timeout: None,
                            workflow_task_timeout: Duration::seconds(10),
                            retry_policy: None,
                            cron_schedule: None,
                            parent_close_policy,
                            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                            priority: None,
                        }]
                    }
                ),
            (
                arb_small_string(),
                any::<bool>(),
                arb_small_string(),
                arb_payloads()
            )
                .prop_map(|(target_workflow_id, with_run_id, signal_name, input)| {
                    vec![WorkflowCommand::SignalExternalWorkflowExecution {
                        child_workflow_only: false,
                        target_namespace_id: NamespaceId::new(),
                        target_namespace: None,
                        target_workflow_id: WorkflowId(target_workflow_id),
                        target_run_id: with_run_id.then(RunId::new),
                        signal_name,
                        input,
                        header: None,
                        control: "ctl".into(),
                    }]
                }),
            (arb_small_string(), any::<bool>()).prop_map(|(target_workflow_id, with_run_id)| {
                vec![WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: String::new(),
                    child_workflow_only: false,
                    target_namespace_id: NamespaceId::new(),
                    target_namespace: None,
                    target_workflow_id: WorkflowId(target_workflow_id),
                    target_run_id: with_run_id.then(RunId::new),
                    control: "ctl".into(),
                }]
            }),
        ]
        .prop_map(move |commands| {
            let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
            let req = WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(30),
                    started_event_id: 13,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands,
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            };
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(req),
            )
        }),
        arb_activity_resolution().prop_map(move |resolution| {
            let mut state = with_started_activity(make_open_state(now), "activity-1");
            // Valid cancellation requires a request (service/history/api/respondactivitytaskcanceled/api.go:85-88 @ v1.31.0).
            state
                .activities
                .get_mut("activity-1")
                .unwrap()
                .cancel_requested = matches!(resolution, ActivityResolution::Canceled { .. });
            let req = ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution,
                worker_identity: Some(WorkerIdentity("worker".into())),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
            };
            (LoadedRun::Existing(state), Command::ActivityResolved(req))
        }),
        Just(()).prop_map(move |_| {
            let state = with_timer(make_open_state(now), "timer-1", now);
            let req = TimerDueRequest {
                timer_id: "timer-1".into(),
                fired_at: now,
            };
            (LoadedRun::Existing(state), Command::TimerDue(req))
        }),
        prop::bool::ANY.prop_flat_map(move |sticky| {
            let logical_seq = LogicalTaskSeq(40);
            let started_event_id = 15;
            let mut state = with_pending_wft(
                make_open_state(now),
                logical_seq.0,
                Some(started_event_id),
                1,
            );
            if sticky {
                state = with_sticky(state, "sticky-worker", now);
            }
            arb_wft_failed_request(logical_seq, started_event_id, now).prop_map(move |req| {
                (
                    LoadedRun::Existing(state.clone()),
                    Command::WorkflowTaskFailed(req),
                )
            })
        }),
        prop::bool::ANY.prop_flat_map(move |sticky| {
            let logical_seq = LogicalTaskSeq(41);
            let started_event_id = 16;
            let mut state = with_pending_wft(
                make_open_state(now),
                logical_seq.0,
                Some(started_event_id),
                1,
            );
            if sticky {
                state = with_sticky(state, "sticky-worker", now);
            }
            arb_wft_timed_out_request(logical_seq, started_event_id, now).prop_map(move |req| {
                (
                    LoadedRun::Existing(state.clone()),
                    Command::WorkflowTaskTimedOut(req),
                )
            })
        }),
        Just(()).prop_map(move |_| {
            let state = with_pending_wft(make_open_state(now), 42, Some(17), 1);
            let req = WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(42),
                    started_event_id: 17,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::CancelWorkflow { details: None }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            };
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(req),
            )
        }),
        Just(()).prop_map(move |_| {
            let state = with_activity(
                with_pending_wft(make_open_state(now), 43, Some(18), 1),
                "activity-1",
            );
            let cancel_scheduled_event_id = state.activities["activity-1"].schedule_event_id;
            let req = WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(43),
                    started_event_id: 18,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::RequestCancelActivity {
                    scheduled_event_id: cancel_scheduled_event_id,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            };
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(req),
            )
        }),
        Just(()).prop_map(move |_| {
            let state = with_timer(
                with_pending_wft(make_open_state(now), 44, Some(19), 1),
                "timer-1",
                now,
            );
            let req = WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(44),
                    started_event_id: 19,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::CancelTimer {
                    timer_id: "timer-1".into(),
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            };
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(req),
            )
        }),
        arb_small_string().prop_map(move |operation_id| {
            let state = with_pending_nexus_operation(
                with_pending_wft(make_open_state(now), 45, Some(20), 1),
                &operation_id,
            );
            let req = WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(45),
                    started_event_id: 20,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::CancelNexusOperation {
                    scheduled_event_id: 12,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            };
            (
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(req),
            )
        }),
        (arb_small_string(), arb_child_start_result()).prop_map(
            move |(child_workflow_id, result)| {
                let state = with_child(
                    make_open_state(now),
                    &child_workflow_id,
                    21,
                    ParentClosePolicy::Terminate,
                    false,
                );
                let req = ChildStartConfirmedRequest {
                    child_workflow_id: WorkflowId(child_workflow_id),
                    initiated_event_id: 21,
                    result,
                    now,
                };
                (
                    LoadedRun::Existing(state),
                    Command::ChildStartConfirmed(req),
                )
            }
        ),
        (arb_small_string(), arb_child_resolution()).prop_map(
            move |(child_workflow_id, resolution)| {
                let state = with_child(
                    make_open_state(now),
                    &child_workflow_id,
                    21,
                    ParentClosePolicy::Terminate,
                    true,
                );
                let req = ChildResolvedRequest {
                    resolved_run_id: None,
                    child_workflow_id: WorkflowId(child_workflow_id),
                    resolution,
                    now,
                };
                (LoadedRun::Existing(state), Command::ChildResolved(req))
            }
        ),
        arb_external_signal_result().prop_map(move |result| {
            let state = with_pending_external_signal(make_open_state(now), 55);
            let req = ExternalSignalResolvedRequest {
                target_namespace: None,
                initiated_event_id: 55,
                result,
                now,
            };
            (
                LoadedRun::Existing(state),
                Command::ExternalSignalResolved(req),
            )
        }),
        arb_external_cancel_result().prop_map(move |result| {
            let state = with_pending_external_cancel(make_open_state(now), 56);
            let req = ExternalCancelResolvedRequest {
                target_namespace: None,
                initiated_event_id: 56,
                result,
                now,
            };
            (
                LoadedRun::Existing(state),
                Command::ExternalCancelResolved(req),
            )
        }),
        (arb_small_string(), arb_nexus_resolution()).prop_map(move |(operation_id, resolution)| {
            let state = with_pending_nexus_operation(make_open_state(now), &operation_id);
            let req = NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id,
                scheduled_event_id: 12,
                resolution,
                now,
            };
            (
                LoadedRun::Existing(state),
                Command::NexusOperationResolved(req),
            )
        }),
        arb_update_request(now).prop_map(move |req| {
            (
                LoadedRun::Existing(make_open_state(now)),
                Command::Update(req),
            )
        }),
        arb_update_request(now).prop_map(move |req| {
            (
                LoadedRun::Existing(with_pending_wft(make_open_state(now), 58, None, 0)),
                Command::Update(req),
            )
        }),
    ]
}

fn kernel() -> BasicKernel {
    BasicKernel
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-lifecycle-fidelity, Property 2: continue-as-new backoff arithmetic
    // Preserve command backoff in history, independently applying the minimum to
    // successor dispatch (service/history/historybuilder/event_factory.go:476-499;
    // service/history/workflow/mutable_state_impl.go:2868-2894 @ v1.32.0).
    #[test]
    fn continue_as_new_backoff_preserves_event_and_minimum(
        mut command in arb_continue_as_new_command(), requested_ms in prop::option::of(0i64..3000), lifetime_ms in 0i64..3000,
    ) {
        let requested = requested_ms.map(Duration::milliseconds);
        if let Some(backoff) = requested {
            command = WorkflowCommand::ContinueAsNewWithBackoff { command: Box::new(command), backoff };
        }
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 95, Some(13), 1);
        state.started_at = now - Duration::milliseconds(lifetime_ms);
        let request = completion_request(&state, vec![command.clone()], Default::default(), None, None, false, now);
        let result = kernel().apply(LoadedRun::Existing(state), Command::WorkflowTaskCompleted(request)).unwrap();
        let event_backoff = result.history_events.iter().find_map(|event| match event.kind {
            HistoryEventKind::WorkflowExecutionContinuedAsNew { backoff_start_interval, .. } => Some(backoff_start_interval),
            _ => None,
        }).unwrap();
        prop_assert_eq!(event_backoff, requested);
        let effective = tokeira_kernel::continue_as_new_min_backoff(event_backoff, Duration::milliseconds(lifetime_ms));
        let expected_ms = requested_ms.unwrap_or(0).max(1000 - lifetime_ms).max(0);
        prop_assert_eq!(effective.unwrap_or(Duration::ZERO), Duration::milliseconds(expected_ms));
        let encoded = postcard::to_allocvec(&command).unwrap();
        prop_assert_eq!(postcard::from_bytes::<WorkflowCommand>(&encoded).unwrap(), command);
    }

    // Feature: v132-lifecycle-fidelity, Property 2: continue-as-new backoff arithmetic
    // The lifetime runs from the execution time once it has passed and from the
    // run's start before that, never negative
    // (service/history/workflow/mutable_state_impl.go:2868-2894 @ v1.32.0).
    #[test]
    fn continue_as_new_lifetime_falls_back_to_start_before_execution_time(
        since_start_ms in -2000i64..5000, delay_ms in prop::option::of(0i64..5000), requested_ms in prop::option::of(0i64..3000),
    ) {
        let now = fixed_now();
        let mut state = make_open_state(now);
        state.started_at = now - Duration::milliseconds(since_start_ms);
        state.workflow_start_delay = delay_ms.map(Duration::milliseconds);
        let execution_time = state.started_at + Duration::milliseconds(delay_ms.unwrap_or(0));
        let execution_lifetime_ms = since_start_ms - delay_ms.unwrap_or(0);
        let lifetime_ms = if execution_lifetime_ms >= 0 { execution_lifetime_ms } else { since_start_ms.max(0) };
        prop_assert_eq!(
            tokeira_kernel::continue_as_new_lifetime(now, state.started_at, execution_time),
            Duration::milliseconds(lifetime_ms)
        );
        let requested = requested_ms.map(Duration::milliseconds);
        let expected = if lifetime_ms + requested_ms.unwrap_or(0) < 1000 {
            Some(Duration::milliseconds(1000 - lifetime_ms))
        } else {
            requested
        };
        prop_assert_eq!(tokeira_kernel::continue_as_new_successor_backoff(&state, now, requested), expected);
    }

    // Feature: v132-lifecycle-fidelity, Property 8: request links land on the produced event
    // Links remain opaque and ordered through the authoritative transition
    // (service/history/historybuilder/event_factory.go @ v1.32.0).
    #[test]
    fn request_links_reach_start_signal_cancel_and_terminate(mut start in arb_start_request(), links in arb_links()) {
        start.links = links.clone();
        let started = kernel().apply(LoadedRun::Absent, Command::Start(start.clone())).unwrap();
        let (HistoryEventKind::WorkflowExecutionStartedV2 { links: actual, .. }
            | HistoryEventKind::WorkflowExecutionStartedV3 { links: actual, .. }) =
            &started.history_events[0].kind else { panic!("start event") };
        prop_assert_eq!(actual, &links);
        let now = fixed_now();
        let mut signal = signal_request("linked-signal", now);
        signal.links = links.clone();
        let commands = [
            Command::Signal(signal),
            Command::Cancel(CancelRequest { first_execution_run_id: None, reason: "cancel".into(), external_initiator: None, external_initiated_event_id: 0, links: links.clone(), request: request_context("linked-cancel", now), now }),
            Command::Terminate(TerminateRequest { first_execution_run_id: None, reason: "terminate".into(), details: None, identity: "client".into(), links: links.clone(), request: request_context("linked-terminate", now), now }),
        ];
        for command in commands {
            let transition = kernel().apply(LoadedRun::Existing(make_open_state(now)), command).unwrap();
            let actual = transition.history_events.iter().find_map(|event| match &event.kind {
                HistoryEventKind::WorkflowExecutionSignaled { links, .. }
                | HistoryEventKind::WorkflowExecutionCancelRequested { links, .. }
                | HistoryEventKind::WorkflowExecutionTerminated { links, .. } => Some(links),
                _ => None,
            }).unwrap();
            prop_assert_eq!(actual, &links);
        }
    }
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 33
    // Only a positive limit sets a deadline, rounded after addition regardless of delay.
    #[test]
    fn execution_deadline_rounds_the_sum(mut req in arb_start_request(), nanos in 0..1_000_000_000i64, extra in 0..1_000_000i64, limited in any::<bool>()) {
        req.first_run_started_at = None;
        req.now = OffsetDateTime::UNIX_EPOCH + Duration::nanoseconds(nanos);
        req.workflow_execution_timeout = limited.then(|| Duration::seconds(1) + Duration::nanoseconds(extra));
        req.workflow_start_delay = Some(Duration::seconds(3));
        let transition = kernel().apply(LoadedRun::Absent, Command::Start(req)).unwrap();
        let expected = limited.then(|| OffsetDateTime::UNIX_EPOCH + Duration::milliseconds(1000 + (nanos + extra + 500_000) / 1_000_000));
        prop_assert_eq!(transition.history_events[0].kind.recorded_execution_expiration(), expected);
    }

    // Feature: kernel-child-workflows, Property 13: A fresh run has no pending children.
    #[test]
    fn property_1_start_field_pass_through(req in arb_start_request()) {
        let transition = kernel().apply(LoadedRun::Absent, Command::Start(req.clone())).unwrap();
        prop_assert!(transition.next_state.children.is_empty());
        let started = match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionStartedV2 {
                continued_execution_run_id,
                first_execution_run_id,
                retry_policy,
                attempt,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                continued_execution_run_id,
                first_execution_run_id,
                retry_policy,
                attempt,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                ..
            } => (
                *continued_execution_run_id,
                *first_execution_run_id,
                retry_policy.clone(),
                *attempt,
                *workflow_execution_timeout,
                *workflow_run_timeout,
                *workflow_task_timeout,
            ),
            other => panic!("unexpected first event: {other:?}"),
        };

        prop_assert_eq!(transition.next_state.workflow_execution_timeout, req.workflow_execution_timeout);
        prop_assert_eq!(transition.next_state.workflow_run_timeout, req.workflow_run_timeout);
        prop_assert_eq!(transition.next_state.workflow_task_timeout, req.workflow_task_timeout);
        prop_assert_eq!(transition.next_state.retry_policy.clone(), req.retry_policy);
        prop_assert_eq!(transition.next_state.attempt, req.attempt);
        prop_assert_eq!(transition.next_state.first_execution_run_id, req.first_execution_run_id);
        prop_assert_eq!(transition.next_state.first_run_started_at, req.first_run_started_at);
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Running);
        prop_assert_eq!(transition.next_state.last_event_id, transition.history_events.last().unwrap().event_id);
        prop_assert_eq!(transition.next_state.transition_seq, transition.expected_seq.next());
        prop_assert!(transition.next_state.pending_updates.is_empty());
        prop_assert!(transition.next_state.pending_nexus_operations.is_empty());
        prop_assert_eq!(transition.next_state.versioning_override().cloned(), None);
        prop_assert!(transition.next_state.completion_callbacks.is_empty());
        prop_assert_eq!(started.0, req.continued_execution_run_id);
        prop_assert_eq!(started.1, req.first_execution_run_id);
        prop_assert_eq!(started.2, transition.next_state.retry_policy.clone());
        prop_assert_eq!(started.3, transition.next_state.attempt);
        prop_assert_eq!(started.4, transition.next_state.workflow_execution_timeout);
        prop_assert_eq!(started.5, transition.next_state.workflow_run_timeout);
        prop_assert_eq!(started.6, transition.next_state.workflow_task_timeout);
    }

    #[test]
    fn property_durable_start_metadata(
        mut req in arb_start_request(),
        workflow_start_delay in prop::option::of(arb_duration()),
        callbacks in prop::collection::vec(Just(completion_callback()), 0..3),
        user_metadata in arb_user_metadata(),
        links in arb_links(),
        versioning_override in prop::option::of(arb_versioning_override()),
        priority in arb_priority(),
        cron_schedule in prop::option::of(arb_small_string()),
    ) {
        // Feature: api-conformance-start-fields, Property 3: Durable Start Metadata.
        // **Validates: Requirements 3.1, 3.2**
        req.workflow_start_delay = workflow_start_delay;
        req.completion_callbacks = callbacks;
        req.user_metadata = user_metadata;
        req.links = links;
        req.versioning_override = versioning_override;
        req.priority = priority;
        req.cron_schedule = cron_schedule;

        let expected_callbacks = stamp_callbacks(req.completion_callbacks.clone(), req.now);
        let transition = kernel().apply(LoadedRun::Absent, Command::Start(req.clone())).unwrap();

        let (
            event_workflow_start_delay,
            event_completion_callbacks,
            event_user_metadata,
            event_links,
            event_priority,
            event_cron_schedule,
            event_versioning_override,
        ) = match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_start_delay,
                completion_callbacks,
                user_metadata,
                links,
                priority,
                cron_schedule,
                versioning_info,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                workflow_start_delay,
                completion_callbacks,
                user_metadata,
                links,
                priority,
                cron_schedule,
                versioning_info,
                ..
            } => (
                *workflow_start_delay,
                completion_callbacks.clone(),
                user_metadata.clone(),
                links.clone(),
                priority.clone(),
                cron_schedule.clone(),
                versioning_info
                    .as_ref()
                    .and_then(|info| info.versioning_override.clone()),
            ),
            other => panic!("unexpected first event: {other:?}"),
        };

        prop_assert_eq!(transition.next_state.workflow_start_delay, req.workflow_start_delay);
        prop_assert_eq!(event_workflow_start_delay, req.workflow_start_delay);
        prop_assert_eq!(&transition.next_state.completion_callbacks, &expected_callbacks);
        prop_assert_eq!(&event_completion_callbacks, &transition.next_state.completion_callbacks);
        prop_assert_eq!(&transition.next_state.user_metadata, &req.user_metadata);
        prop_assert_eq!(&event_user_metadata, &req.user_metadata);
        prop_assert_eq!(&transition.next_state.links, &req.links);
        prop_assert_eq!(&event_links, &req.links);
        prop_assert_eq!(&transition.next_state.priority, &req.priority);
        prop_assert_eq!(&event_priority, &req.priority);
        prop_assert_eq!(&event_cron_schedule, &req.cron_schedule);
        let state_versioning_override = transition.next_state.versioning_override().cloned();
        prop_assert_eq!(&state_versioning_override, &req.versioning_override);
        prop_assert_eq!(&event_versioning_override, &req.versioning_override);

        if let Some(delay) = req.workflow_start_delay.filter(|delay| delay > &Duration::ZERO) {
            let timer = transition
                .next_state
                .timers
                .get(tokeira_kernel::WORKFLOW_START_DELAY_TIMER_ID)
                .expect("delayed starts must persist the first-WFT timer");
            prop_assert_eq!(timer.fire_at, req.now + delay);
            prop_assert!(transition
                .timer_ops
                .iter()
                .any(|op| matches!(
                    op,
                    TimerOp::Upsert(timer) if timer.timer_id == tokeira_kernel::WORKFLOW_START_DELAY_TIMER_ID
                )));
        }
    }

    #[test]
    fn reserved_start_combines_schedule_and_started_events(mut req in arb_start_request(), worker in "\\PC{1,64}") {
        req.reserved_poller_identity = Some(WorkerIdentity(worker.clone()).into());

        let transition = kernel().apply(LoadedRun::Absent, Command::Start(req)).unwrap();
        let event_kinds = transition
            .history_events
            .iter()
            .map(|event| &event.kind)
            .collect::<Vec<_>>();

        prop_assert!(matches!(
            event_kinds[0],
            HistoryEventKind::WorkflowExecutionStartedV2 { .. }
                | HistoryEventKind::WorkflowExecutionStartedV3 { .. }
        ), "expected a start event");
        prop_assert_eq!(matches!(event_kinds[1], HistoryEventKind::WorkflowTaskScheduled { .. }), true);
        prop_assert_eq!(
            matches!(
                event_kinds[2],
                HistoryEventKind::WorkflowTaskStarted {
                    identity,
                    ..
                } if identity == &WorkerIdentity(worker)
            ),
            true,
        );
        prop_assert_eq!(transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. })), true);
        let pending = transition.next_state.pending_workflow_task.as_ref().unwrap();
        prop_assert_eq!(pending.scheduled_event_id, 2);
        prop_assert_eq!(pending.started_event_id, Some(3));
        prop_assert_eq!(transition.next_state.previous_started_event_id, 0);
        prop_assert_eq!(transition.history_events[0].kind.eager_execution_accepted(), false);
    }

    #[test]
    fn eager_start_acceptance_clamp_is_one_way(
        mut req in arb_start_request(),
        candidate in any::<bool>(),
        delay_seconds in prop::option::of(0i64..4),
        inline_worker in any::<bool>(),
    ) {
        // Feature: edge-eager-dispatch, Property 3: Kernel acceptance clamp.
        // The durable marker is true iff the runtime admitted eager start and
        // this transition has both an immediately eligible WFT and its inline
        // worker identity.
        req.eager_execution_accepted = candidate;
        req.workflow_start_delay = delay_seconds.map(Duration::seconds);
        req.reserved_poller_identity = inline_worker
            .then(|| WorkerIdentity("inline-worker".to_string()).into());

        let transition = kernel()
            .apply(LoadedRun::Absent, Command::Start(req))
            .unwrap();
        let expected = candidate
            && delay_seconds.is_none_or(|seconds| seconds == 0)
            && inline_worker;

        prop_assert_eq!(
            transition.history_events[0]
                .kind
                .eager_execution_accepted(),
            expected
        );
        if expected {
            prop_assert_eq!(transition.history_events.len(), 3);
            prop_assert_eq!(transition.history_events[0].event_id, 1);
            prop_assert_eq!(transition.history_events[1].event_id, 2);
            prop_assert_eq!(transition.history_events[2].event_id, 3);
        }
    }

    #[test]
    fn start_without_reserved_poller_never_emits_workflow_task_started(req in arb_start_request()) {
        prop_assume!(req.reserved_poller_identity.is_none());

        let transition = kernel().apply(LoadedRun::Absent, Command::Start(req)).unwrap();

        prop_assert_eq!(transition.history_events.iter().any(|event| {
            matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. })
        }), true);
        prop_assert_eq!(transition.history_events.iter().all(|event| {
            !matches!(event.kind, HistoryEventKind::WorkflowTaskStarted { .. })
        }), true);
        let pending = transition.next_state.pending_workflow_task.as_ref().unwrap();
        prop_assert_eq!(pending.started_event_id, None);
        prop_assert_eq!(transition.next_state.previous_started_event_id, 0);
    }

    #[test]
    fn property_2_activity_resolution_event_matches_variant(resolution in arb_activity_resolution()) {
        let now = fixed_now();
        let mut state = with_started_activity(make_open_state(now), "activity-1");
        // service/history/api/respondactivitytaskcanceled/api.go:85-88 @ v1.31.0.
        state.activities.get_mut("activity-1").unwrap().cancel_requested = matches!(resolution, ActivityResolution::Canceled { .. });
        let transition = kernel().apply(
            LoadedRun::Existing(state),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: resolution.clone(),
                worker_identity: Some(WorkerIdentity("worker".into())),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
            }),
        ).unwrap();

        let terminal = &transition.history_events[0].kind;
        match (terminal, resolution) {
            (HistoryEventKind::ActivityTaskCompleted { activity_id, result, .. }, ActivityResolution::Completed { result: expected }) => {
                prop_assert_eq!(activity_id, "activity-1");
                prop_assert_eq!(result, &expected);
            }
            (HistoryEventKind::ActivityTaskFailed { activity_id, failure, retry_state, .. }, ActivityResolution::Failed { failure: expected, retry_state: expected_retry_state }) => {
                prop_assert_eq!(activity_id, "activity-1");
                prop_assert_eq!(failure, &expected);
                // K1: the event carries the caller-computed state verbatim.
                prop_assert_eq!(retry_state, &expected_retry_state);
            }
            (HistoryEventKind::ActivityTaskTimedOut { activity_id, timeout_type, retry_state, failure, .. }, ActivityResolution::TimedOut { timeout_type: expected, retry_state: expected_retry_state, failure: expected_failure }) => {
                prop_assert_eq!(activity_id, "activity-1");
                prop_assert_eq!(timeout_type, &expected);
                // K1: the event carries the caller-computed state verbatim.
                prop_assert_eq!(retry_state, &expected_retry_state);
                // K2: the caller-built timeout failure carries through verbatim.
                prop_assert_eq!(failure, &expected_failure);
            }
            (HistoryEventKind::ActivityTaskCanceled { activity_id, details, .. }, ActivityResolution::Canceled { details: expected }) => {
                prop_assert_eq!(activity_id, "activity-1");
                prop_assert_eq!(details, &expected);
            }
            other => panic!("mismatched terminal event: {other:?}"),
        }
    }

    #[test]
    fn pending_command_limits_reject_at_the_provisional_boundary_atomically(
        resource in 0u8..4,
        limit in 1usize..6,
        batch_size in 0usize..9,
        enabled in any::<bool>(),
    ) {
        // Feature: api-conformance-client-misc, Property 2: pending-command boundary and atomicity
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let commands = (0..batch_size)
            .map(|index| bounded_workflow_command(resource, index, state.namespace_id))
            .collect();
        let selected_limit = enabled.then_some(limit);
        let mut limits = WorkflowTaskCompletionLimits {
            pending_child_workflows: None,
            pending_activities: None,
            pending_signals: None,
            pending_cancel_requests: None,
            ..WorkflowTaskCompletionLimits::default()
        };
        match resource {
            0 => limits.pending_child_workflows = selected_limit,
            1 => limits.pending_activities = selected_limit,
            2 => limits.pending_signals = selected_limit,
            _ => limits.pending_cancel_requests = selected_limit,
        }

        let result = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(completion_request(
                &state,
                commands,
                limits,
                None,
                None,
                false,
                now,
            )),
        );

        if enabled && batch_size > limit {
            let (cause, resource_name) = match resource {
                0 => (
                    WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded,
                    "child workflow executions",
                ),
                1 => (
                    WorkflowTaskFailedCause::PendingActivitiesLimitExceeded,
                    "activities",
                ),
                2 => (
                    WorkflowTaskFailedCause::PendingSignalsLimitExceeded,
                    "signals to external workflows",
                ),
                _ => (
                    WorkflowTaskFailedCause::PendingRequestCancelLimitExceeded,
                    "requests to cancel external workflows",
                ),
            };
            prop_assert_eq!(
                result,
                Err(Reject::InvalidCommandAttributes {
                    cause,
                    message: Some(format!(
                        "the number of pending {resource_name}, {limit}, has reached the \
                         per-workflow limit of {limit}"
                    )),
                })
            );
        } else {
            let transition = result.expect("batch within the supplied limit");
            let retained_count = match resource {
                0 => transition.next_state.children.len(),
                1 => transition.next_state.activities.len(),
                2 => transition.next_state.pending_external_signals.len(),
                _ => transition.next_state.pending_external_cancels.len(),
            };
            prop_assert_eq!(retained_count, batch_size);
        }
    }

    #[test]
    fn sticky_lifecycle_depends_on_the_queue_that_starts_the_task(
        sticky_deadline_delta in -3_600i64..3_600,
        elapsed_after_deadline in 0i64..3_600,
        starts_on_sticky_queue in any::<bool>(),
    ) {
        // Feature: api-conformance-client-misc, Property 4: sticky lifecycle is queue-start driven
        let now = fixed_now();
        let sticky = StickyAffinity {
            sticky_queue: TaskQueueName("sticky".into()),
            schedule_to_start_timeout: Duration::seconds(5),
            worker_identity: WorkerIdentity("sticky-worker".into()),
        };
        let mut state = with_pending_wft(make_open_state(now), 30, None, 1);
        state.sticky = Some(sticky.clone());
        state
            .pending_workflow_task
            .as_mut()
            .expect("pending workflow task")
            .schedule_to_start_deadline =
            Some(now + Duration::seconds(sticky_deadline_delta));
        let start_time = now + Duration::seconds(sticky_deadline_delta + elapsed_after_deadline);
        let polled_task_queue = if starts_on_sticky_queue {
            sticky.sticky_queue.clone()
        } else {
            state.task_queue.clone()
        };

        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                    worker_version: None,
                    advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                    logical_seq: LogicalTaskSeq(30),
                    worker_identity: WorkerIdentity("worker".into()),
                    request_id: "sticky-start".into(),
                    history_size_bytes: 0,
                    deployment_transition: None,
                    deployment_transition_revision_number: None,
                    polled_task_queue,
                    now: start_time,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                }),
            )
            .expect("workflow-task start");

        prop_assert_eq!(
            transition.next_state.sticky,
            starts_on_sticky_queue.then_some(sticky)
        );
    }

    #[test]
    fn property_3_schedule_activity_timeout_normalization(
        activity_id in arb_small_string(),
        task_queue in prop_oneof![Just(String::new()), arb_small_string()],
        schedule_to_close_secs in prop::option::of(1i64..120),
        schedule_to_start_secs in prop::option::of(1i64..120),
        start_to_close_secs in prop::option::of(1i64..120),
        heartbeat_secs in prop::option::of(1i64..120),
    ) {
        // Feature: api-conformance-client-misc, Property 3: activity timeout normalization
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let duration = |seconds: Option<i64>| seconds.map(Duration::seconds);
        let command = WorkflowCommand::ScheduleActivity {
            activity_id: activity_id.clone(),
            activity_type: "activity-type".into(),
            task_queue: TaskQueueName(task_queue.clone()),
            input: Payloads::default(),
            header: None,
            request_eager_execution: false,
            use_workflow_build_id: false,
            retry_policy: None,
            deployment: None,
            build_id: None,
            schedule_to_close_timeout: duration(schedule_to_close_secs),
            schedule_to_start_timeout: duration(schedule_to_start_secs),
            start_to_close_timeout: duration(start_to_close_secs),
            heartbeat_timeout: duration(heartbeat_secs),
            priority: None,
        };
        let result = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(30),
                    started_event_id: 13,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![command],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        );

        if schedule_to_close_secs.is_none() && start_to_close_secs.is_none() {
            prop_assert_eq!(
                result,
                Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::BadScheduleActivityAttributes,
                    message: Some(format!(
                        "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId={activity_id} \
                         ActivityType=activity-type"
                    )),
                })
            );
            return Ok(());
        }

        let transition = result.unwrap();
        let run_timeout = 60;
        let expected_s2c_secs = schedule_to_close_secs
            .or(start_to_close_secs.is_some().then_some(run_timeout))
            .map(|seconds| seconds.min(run_timeout));
        let expected_s2s_secs = match schedule_to_close_secs {
            Some(schedule_to_close) => Some(
                schedule_to_start_secs
                    .unwrap_or(schedule_to_close)
                    .min(schedule_to_close)
                    .min(run_timeout),
            ),
            None => schedule_to_start_secs.or(Some(run_timeout)).map(|seconds| seconds.min(run_timeout)),
        };
        let expected_stc_secs = match schedule_to_close_secs {
            Some(schedule_to_close) => Some(
                start_to_close_secs
                    .unwrap_or(schedule_to_close)
                    .min(schedule_to_close)
                    .min(run_timeout),
            ),
            None => start_to_close_secs.map(|seconds| seconds.min(run_timeout)),
        };
        let expected_hb_secs = heartbeat_secs.map(|seconds| {
            expected_stc_secs.map_or(seconds.min(run_timeout), |start_to_close| {
                seconds.min(run_timeout).min(start_to_close)
            })
        });
        let expected_s2c = duration(expected_s2c_secs);
        let expected_s2s = duration(expected_s2s_secs);
        let expected_stc = duration(expected_stc_secs);
        let expected_hb = duration(expected_hb_secs);

        let scheduled = transition.history_events.iter().find_map(|event| match &event.kind {
            HistoryEventKind::ActivityTaskScheduled {
                activity_id, schedule_to_close_timeout, schedule_to_start_timeout,
                start_to_close_timeout, heartbeat_timeout, ..
            } => Some((activity_id.clone(), *schedule_to_close_timeout, *schedule_to_start_timeout, *start_to_close_timeout, *heartbeat_timeout)),
            _ => None,
        }).unwrap();
        let activity = transition.next_state.activities.get(&activity_id).unwrap();
        let dispatch = transition.dispatch_ops.iter().find_map(|op| match op {
            DispatchOp::EnqueueActivityTask {
                activity_id, schedule_to_close_timeout, schedule_to_start_timeout,
                start_to_close_timeout, heartbeat_timeout, ..
            } => Some((activity_id.clone(), *schedule_to_close_timeout, *schedule_to_start_timeout, *start_to_close_timeout, *heartbeat_timeout)),
            _ => None,
        }).unwrap();

        prop_assert_eq!(scheduled.0, activity_id.clone());
        prop_assert_eq!(scheduled.1, expected_s2c);
        prop_assert_eq!(scheduled.2, expected_s2s);
        prop_assert_eq!(scheduled.3, expected_stc);
        prop_assert_eq!(scheduled.4, expected_hb);
        prop_assert_eq!(activity.schedule_to_close_timeout, expected_s2c);
        prop_assert_eq!(activity.schedule_to_start_timeout, expected_s2s);
        prop_assert_eq!(activity.start_to_close_timeout, expected_stc);
        prop_assert_eq!(activity.heartbeat_timeout, expected_hb);
        prop_assert_eq!(dispatch.0, activity_id);
        prop_assert_eq!(dispatch.1, expected_s2c);
        prop_assert_eq!(dispatch.2, expected_s2s);
        prop_assert_eq!(dispatch.3, expected_stc);
        prop_assert_eq!(dispatch.4, expected_hb);
    }

    #[test]
    fn auto_reset_points_match_first_observation_tail_reference_model(
        existing_ids in prop::collection::vec(0u8..40, 0..30),
        duplicate_new_pair in any::<bool>(),
        binary_checksum in "[a-z]{0,6}",
        legacy_build_id in "[a-z]{0,6}",
        deployment_build_id in prop::option::of("[a-z]{0,6}"),
        has_child in any::<bool>(),
        has_signal in any::<bool>(),
        has_cancel in any::<bool>(),
    ) {
        // Feature: api-conformance-client-misc, Property 7: auto-reset-point reference model
        let now = fixed_now();
        let mut state = make_open_state(now);
        let expected_build_id = deployment_build_id
            .clone()
            .unwrap_or_else(|| legacy_build_id.clone());
        let mut reference = Vec::new();
        for id in existing_ids {
            let point = tokeira_kernel::AutoResetPoint {
                binary_checksum: format!("checksum-{id}"),
                build_id: format!("build-{id}"),
                run_id: state.run_id,
                first_workflow_task_completed_id: i64::from(id) + 1,
                create_time: OffsetDateTime::UNIX_EPOCH + Duration::seconds(i64::from(id)),
                expire_time: None,
                resettable: id % 2 == 0,
            };
            if !reference.iter().any(|existing: &tokeira_kernel::AutoResetPoint| {
                existing.binary_checksum == point.binary_checksum
                    && existing.build_id == point.build_id
            }) {
                reference.push(point);
            }
        }
        if duplicate_new_pair {
            reference.push(tokeira_kernel::AutoResetPoint {
                binary_checksum: binary_checksum.clone(),
                build_id: expected_build_id.clone(),
                run_id: state.run_id,
                first_workflow_task_completed_id: 7,
                create_time: OffsetDateTime::UNIX_EPOCH,
                expire_time: None,
                resettable: false,
            });
        }
        let overflow = reference
            .len()
            .saturating_sub(tokeira_kernel::DEFAULT_HISTORY_MAX_AUTO_RESET_POINTS);
        reference.drain(..overflow);
        state.auto_reset_points = reference.clone();
        if has_child {
            state = with_child(state, "child", 4, ParentClosePolicy::Terminate, false);
        }
        if has_signal {
            state = with_pending_external_signal(state, 5);
        }
        if has_cancel {
            state = with_pending_external_cancel(state, 6);
        }
        state = with_pending_wft(state, 30, Some(13), 1);
        let worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
            binary_checksum: binary_checksum.clone(),
            stamp: Some(WorkerVersionStamp {
                build_id: legacy_build_id,
                use_versioning: false,
            }),
        });
        let deployment_version =
            deployment_build_id.map(|build_id| WorkerDeploymentVersionRef {
                deployment_name: "deployment".into(),
                build_id,
            });

        let transition = kernel()
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(completion_request(
                    &state,
                    Vec::new(),
                    WorkflowTaskCompletionLimits::default(),
                    worker_version,
                    deployment_version,
                    false,
                    now,
                )),
            )
            .expect("successful completion");
        let completed_event_id = transition
            .history_events
            .iter()
            .find_map(|event| {
                matches!(
                    event.kind,
                    HistoryEventKind::WorkflowTaskCompleted { .. }
                )
                .then_some(event.event_id)
            })
            .expect("completed event");

        if !reference.iter().any(|point| {
            point.binary_checksum == binary_checksum && point.build_id == expected_build_id
        }) {
            reference.push(tokeira_kernel::AutoResetPoint {
                binary_checksum,
                build_id: expected_build_id,
                run_id: state.run_id,
                first_workflow_task_completed_id: completed_event_id,
                create_time: now,
                expire_time: None,
                resettable: !has_child && !has_signal && !has_cancel,
            });
            let overflow = reference
                .len()
                .saturating_sub(tokeira_kernel::DEFAULT_HISTORY_MAX_AUTO_RESET_POINTS);
            reference.drain(..overflow);
        }

        prop_assert_eq!(transition.next_state.auto_reset_points, reference);
    }

    #[test]
    fn auto_reset_points_replay_to_the_hot_transition_summary(
        mut start in arb_start_request(),
        versions in prop::collection::vec(
            (
                "[a-z]{0,6}",
                "[a-z]{0,6}",
                prop::option::of("[a-z]{0,6}"),
            ),
            1..6,
        ),
        introduce_child in any::<bool>(),
        introduce_signal in any::<bool>(),
        introduce_cancel in any::<bool>(),
    ) {
        // Feature: api-conformance-client-misc, Property 8: reset-point replay equivalence
        let kernel = kernel();
        start.workflow_start_delay = None;
        start.reserved_poller_identity = Some(WorkerIdentity("worker".into()).into());
        let replay_context = ReplayContext {
            run_key: start.run_key,
            namespace_id: start.namespace_id,
            workflow_id: start.workflow_id.clone(),
            run_id: start.run_id,
            deployment: start.deployment.clone(),
            build_id: start.build_id.clone(),
            parent_run_key: start.parent_run_key,
            parent_workflow_id: start.parent_workflow_id.clone(),
            first_run_started_at: start.first_run_started_at,
        };
        let started = kernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .expect("workflow start");
        let mut hot_state = started.next_state;
        let mut history = started.history_events;
        let version_count = versions.len();

        for (index, (binary_checksum, legacy_build_id, deployment_build_id)) in
            versions.into_iter().enumerate()
        {
            let mut commands = Vec::new();
            if index == 0 {
                if introduce_child {
                    commands.push(bounded_workflow_command(
                        0,
                        index,
                        hot_state.namespace_id,
                    ));
                }
                if introduce_signal {
                    commands.push(bounded_workflow_command(
                        2,
                        index,
                        hot_state.namespace_id,
                    ));
                }
                if introduce_cancel {
                    commands.push(bounded_workflow_command(
                        3,
                        index,
                        hot_state.namespace_id,
                    ));
                }
            }
            let worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
                binary_checksum,
                stamp: Some(WorkerVersionStamp {
                    build_id: legacy_build_id,
                    use_versioning: false,
                }),
            });
            let deployment_version =
                deployment_build_id.map(|build_id| WorkerDeploymentVersionRef {
                    deployment_name: "deployment".into(),
                    build_id,
                });
            let force_new = index + 1 < version_count;
            let completed = kernel
                .apply(
                    LoadedRun::Existing(hot_state.clone()),
                    Command::WorkflowTaskCompleted(completion_request(
                        &hot_state,
                        commands,
                        WorkflowTaskCompletionLimits::default(),
                        worker_version,
                        deployment_version,
                        force_new,
                        fixed_now() + Duration::seconds(index as i64 + 1),
                    )),
                )
                .expect("workflow-task completion");
            hot_state = completed.next_state;
            history.extend(completed.history_events);

            if force_new {
                let pending = hot_state
                    .pending_workflow_task
                    .as_ref()
                    .expect("forced workflow task");
                let started = kernel
                    .apply(
                        LoadedRun::Existing(hot_state.clone()),
                        Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                            worker_version: None,
                            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                            logical_seq: pending.logical_seq,
                            worker_identity: WorkerIdentity("worker".into()),
                            request_id: format!("start-{index}"),
                            history_size_bytes: 0,
                            deployment_transition: None,
                            deployment_transition_revision_number: None,
                            polled_task_queue: hot_state.task_queue.clone(),
                            now: fixed_now() + Duration::seconds(index as i64 + 1),
                            target_version_changed_enabled: false,
                            target_revision_number: 0,
                            target_deployment_version: None,
                        }),
                    )
                    .expect("workflow-task start");
                hot_state = started.next_state;
                history.extend(started.history_events);
            }
        }

        let replayed = kernel
            .replay_history_prefix(replay_context, &history)
            .expect("history replay");
        prop_assert_eq!(replayed.auto_reset_points, hot_state.auto_reset_points);
    }

    #[test]
    fn property_wft_completion_preserves_metering_metadata_and_sticky_timeout(
        metering_metadata in prop::collection::vec(any::<u8>(), 0..32),
        sticky_ttl_secs in 1i64..120,
    ) {
        // Feature: api-conformance-wft-completion, Property: completion metadata and sticky routing.
        // Temporal records completion metering metadata on the completed event and applies sticky
        // attrs during the same transition; see event_factory.go:150-180 and api.go:200-345 @ v1.31.0.
        // **Validates: Requirements 1.2, 2.1**
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let sticky_ttl = Duration::seconds(sticky_ttl_secs);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(30),
                    started_event_id: 13,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: Some(metering_metadata.clone()),
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: Some(tokeira_kernel::StickySpec {
                    legacy_deployment: false,
                    queue: tokeira_types::TaskQueueName("sticky-q".into()),
                    schedule_to_start_timeout: sticky_ttl,
                }),
                commands: Vec::new(),
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        let completed = transition.history_events.iter().find_map(|event| match &event.kind {
            HistoryEventKind::WorkflowTaskCompleted {
                metering_metadata, ..
            } => Some(metering_metadata),
            _ => None,
        }).expect("workflow task completed event");
        prop_assert_eq!(completed, &Some(metering_metadata));

        let sticky = transition.next_state.sticky.as_ref().expect("sticky affinity");
        prop_assert_eq!(sticky.worker_identity.0.as_str(), "worker");
        prop_assert_eq!(sticky.schedule_to_start_timeout, sticky_ttl);
    }

    #[test]
    fn property_3a_versioned_dispatch_queue_propagation(
        workflow_deployment in prop::option::of(arb_small_string()),
        workflow_build_id in prop::option::of(arb_small_string()),
        activity_deployment in prop::option::of(arb_small_string()),
        activity_build_id in prop::option::of(arb_small_string()),
    ) {
        let now = fixed_now();
        let workflow_deployment = workflow_deployment.map(DeploymentId);
        let workflow_build_id = workflow_build_id.map(BuildId);
        let activity_deployment = activity_deployment.map(DeploymentId);
        let activity_build_id = activity_build_id.map(BuildId);

        let mut signal_state = make_open_state(now);
        signal_state.deployment = workflow_deployment.clone();
        signal_state.build_id = workflow_build_id.clone();
        let signal_transition = kernel().apply(
            LoadedRun::Existing(signal_state),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: request_context("versioned-signal", now),
                now,
            }),
        ).unwrap();
        prop_assert_eq!(
            signal_transition.dispatch_ops.iter().any(|op| matches!(
                op,
                DispatchOp::EnqueueWorkflowTask { queue, .. }
                    if queue.deployment == workflow_deployment && queue.build_id == workflow_build_id
            )),
            true
        );

        let mut activity_state = with_pending_wft(make_open_state(now), 84, Some(33), 1);
        activity_state.deployment = workflow_deployment.clone();
        activity_state.build_id = workflow_build_id.clone();
        let activity_transition = kernel().apply(
            LoadedRun::Existing(activity_state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: activity_state.run_key,
                    logical_seq: LogicalTaskSeq(84),
                    started_event_id: 33,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ScheduleActivity {
                    activity_id: "activity-1".into(),
                    activity_type: "activity-type".into(),
                    task_queue: TaskQueueName("activity-q".into()),
                    input: Payloads::default(),
                    header: None,
                    request_eager_execution: false,
                    use_workflow_build_id: false,
                    retry_policy: None,
                    deployment: activity_deployment.clone(),
                    build_id: activity_build_id.clone(),
                    schedule_to_close_timeout: Some(Duration::minutes(1)),
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: None,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        let expected_deployment = activity_deployment.clone().or_else(|| workflow_deployment.clone());
        let expected_build_id = activity_build_id.or_else(|| workflow_build_id.filter(|_| expected_deployment.is_some()));
        prop_assert_eq!(
            activity_transition.dispatch_ops.iter().any(|op| matches!(
                op,
                DispatchOp::EnqueueActivityTask { queue, .. }
                    if queue.deployment == expected_deployment && queue.build_id == expected_build_id
            )),
            true
        );
    }

    #[test]
    fn property_4_event_id_contiguity((loaded, command) in arb_valid_pair()) {
        let last_event_id = match &loaded {
            LoadedRun::Absent => 0,
            LoadedRun::Existing(state) => state.last_event_id,
        };
        let transition = kernel().apply(loaded, command).unwrap();
        for (index, event) in transition.history_events.iter().enumerate() {
            prop_assert_eq!(event.event_id, last_event_id + index as i64 + 1);
        }
    }

    #[test]
    fn property_5_transition_sequence_increment((loaded, command) in arb_valid_pair()) {
        let input_seq = match &loaded {
            LoadedRun::Absent => TransitionSeq::ZERO,
            LoadedRun::Existing(state) => state.transition_seq,
        };
        let transition = kernel().apply(loaded, command).unwrap();
        prop_assert_eq!(transition.expected_seq, input_seq);
        prop_assert_eq!(transition.next_state.transition_seq, input_seq.next());
    }

    #[test]
    fn property_6_pending_wft_identity_preservation(signal_input in arb_payloads()) {
        let now = fixed_now();
        let base = with_pending_wft(make_open_state(now), 99, None, 0);

        let signal_transition = kernel().apply(
            LoadedRun::Existing(base.clone()),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: signal_input,
                header: None,
                links: Vec::new(),
                request: request_context("signal", now),
                now,
            }),
        ).unwrap();
        prop_assert_eq!(signal_transition.next_state.pending_workflow_task.as_ref().unwrap().logical_seq, LogicalTaskSeq(99));
        prop_assert_eq!(
            signal_transition.dispatch_ops.iter().all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. })),
            true
        );

        let activity_transition = kernel().apply(
            LoadedRun::Existing(with_started_activity(base.clone(), "activity-1")),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: ActivityResolution::Completed { result: payloads("done") },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
            }),
        ).unwrap();
        prop_assert_eq!(activity_transition.next_state.pending_workflow_task.as_ref().unwrap().logical_seq, LogicalTaskSeq(99));
        prop_assert_eq!(
            activity_transition.dispatch_ops.iter().all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. })),
            true
        );

        let timer_transition = kernel().apply(
            LoadedRun::Existing(with_timer(base, "timer-1", now)),
            Command::TimerDue(TimerDueRequest {
                timer_id: "timer-1".into(),
                fired_at: now,
            }),
        ).unwrap();
        prop_assert_eq!(timer_transition.next_state.pending_workflow_task.as_ref().unwrap().logical_seq, LogicalTaskSeq(99));
        prop_assert_eq!(
            timer_transition.dispatch_ops.iter().all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. })),
            true
        );
    }

    #[test]
    fn property_7_closed_workflow_no_schedule((loaded, command) in arb_valid_pair()) {
        let transition = kernel().apply(loaded, command).unwrap();
        if !transition.next_state.status.is_open() {
            prop_assert_eq!(
                transition.dispatch_ops.iter().all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. } | DispatchOp::EnqueueActivityTask { .. })),
                true
            );
            prop_assert!(transition.next_state.pending_workflow_task.is_none());
            prop_assert!(transition.next_state.closed_at.is_some());
        }
    }

    #[test]
    fn property_8_last_event_id_consistency((loaded, command) in arb_valid_pair()) {
        let input_last_event_id = match &loaded {
            LoadedRun::Absent => 0,
            LoadedRun::Existing(state) => state.last_event_id,
        };
        let transition = kernel().apply(loaded, command).unwrap();
        if let Some(last) = transition.history_events.last() {
            prop_assert_eq!(transition.next_state.last_event_id, last.event_id);
        } else {
            prop_assert_eq!(transition.next_state.last_event_id, input_last_event_id);
        }
    }

    #[test]
    fn property_9_activity_and_timer_op_consistency((loaded, command) in arb_valid_pair()) {
        let transition = kernel().apply(loaded, command).unwrap();
        for op in &transition.activity_ops {
            match op {
                ActivityOp::Upsert(activity) => prop_assert_eq!(transition.next_state.activities.get(&activity.activity_id), Some(activity)),
                ActivityOp::Delete { activity_id } => prop_assert!(!transition.next_state.activities.contains_key(activity_id)),
            }
        }
        for op in &transition.timer_ops {
            match op {
                TimerOp::Upsert(timer) => prop_assert_eq!(transition.next_state.timers.get(&timer.timer_id), Some(timer)),
                TimerOp::Delete { timer_id } => prop_assert!(!transition.next_state.timers.contains_key(timer_id)),
            }
        }
    }

    /// A transition that closes an open run leaves no pending timer and writes no timer row.
    #[test]
    fn property_closing_releases_every_timer(
        (loaded, command) in prop_oneof![arb_valid_pair(), arb_worker_close_with_timers()]
    ) {
        let was_open = matches!(&loaded, LoadedRun::Existing(state) if state.status.is_open());
        let transition = kernel().apply(loaded, command).unwrap();
        if was_open && !transition.next_state.status.is_open() {
            let only_deletes = transition
                .timer_ops
                .iter()
                .all(|op| matches!(op, TimerOp::Delete { .. }));
            prop_assert!(transition.next_state.timers.is_empty());
            prop_assert!(only_deletes);
        }
    }

    #[test]
    fn property_10_request_dedup_correctness((loaded, command) in arb_valid_pair()) {
        let transition = kernel().apply(loaded, command.clone()).unwrap();
        match command {
            Command::Start(req) => {
                prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
                prop_assert_eq!(transition.request_dedupe_ops[0].clone(), RequestDedupeOp { request_id: req.request.request_id });
            }
            Command::Update(req) => {
                prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
                prop_assert_eq!(transition.request_dedupe_ops[0].clone(), RequestDedupeOp { request_id: req.request.request_id });
            }
            Command::Signal(req) => {
                prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
                prop_assert_eq!(transition.request_dedupe_ops[0].clone(), RequestDedupeOp { request_id: req.request.request_id });
            }
            // Only another run's delivery needs a record: it proves that this run took it.
            Command::Cancel(req) => {
                let delivered = req.external_initiator.map(|_| RequestDedupeOp {
                    request_id: req.request.request_id,
                });
                prop_assert_eq!(transition.request_dedupe_ops.to_vec(), Vec::from_iter(delivered));
            }
            Command::Terminate(req) => {
                prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
                prop_assert_eq!(transition.request_dedupe_ops[0].clone(), RequestDedupeOp { request_id: req.request.request_id });
            }
            Command::Reset(req) => {
                prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
                prop_assert_eq!(transition.request_dedupe_ops[0].clone(), RequestDedupeOp { request_id: req.request.request_id });
            }
            // The run's own state answers the repeat of a pause, an unpause and an
            // attached start. Every other activity command is carried out again.
            _ => prop_assert!(transition.request_dedupe_ops.is_empty()),
        }
    }

    #[test]
    fn property_11_wft_failed_event_field_pass_through(req in arb_wft_failed_request(LogicalTaskSeq(50), 21, fixed_now())) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 50, Some(21), 1);
        let transition = kernel().apply(LoadedRun::Existing(state), Command::WorkflowTaskFailed(req.clone())).unwrap();
        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowTaskFailed { logical_seq, scheduled_event_id, started_event_id, failure_cause, failure_details, identity, base_run_id, new_run_id, fork_event_version, fork_event_id, .. } => {
                prop_assert_eq!(*logical_seq, LogicalTaskSeq(50));
                prop_assert_eq!(*scheduled_event_id, 13);
                prop_assert_eq!(*started_event_id, 21);
                prop_assert_eq!(failure_cause, &req.failure_cause);
                prop_assert_eq!(failure_details, &req.failure_details);
                prop_assert_eq!(identity, &req.worker_identity);
                prop_assert!(base_run_id.is_none());
                prop_assert!(new_run_id.is_none());
                prop_assert!(fork_event_version.is_none());
                prop_assert!(fork_event_id.is_none());
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn property_12_wft_timed_out_event_field_pass_through(req in arb_wft_timed_out_request(LogicalTaskSeq(51), 22, fixed_now())) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 51, Some(22), 1);
        let transition = kernel().apply(LoadedRun::Existing(state), Command::WorkflowTaskTimedOut(req.clone())).unwrap();
        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowTaskTimedOut { logical_seq, scheduled_event_id, started_event_id, timeout_type } => {
                prop_assert_eq!(*logical_seq, LogicalTaskSeq(51));
                prop_assert_eq!(*scheduled_event_id, 13);
                prop_assert_eq!(*started_event_id, 22);
                prop_assert_eq!(timeout_type, &req.timeout_type);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn property_12b_previous_started_event_id_tracks_last_completion(
        started_event_ids in prop::collection::vec(1i64..1_000i64, 1..8)
    ) {
        let now = fixed_now();
        let mut state = make_open_state(now);

        for (idx, started_event_id) in started_event_ids.iter().enumerate() {
            let logical_seq = 100 + idx as u64;
            state = with_pending_wft(state, logical_seq, Some(*started_event_id), 1);
            let run_key = state.run_key;
            let transition = kernel().apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key,
                        logical_seq: LogicalTaskSeq(logical_seq),
                        started_event_id: *started_event_id,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                    commands: vec![],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            ).unwrap();
            state = transition.next_state;
        }

        prop_assert_eq!(
            state.previous_started_event_id,
            *started_event_ids.last().expect("non-empty sequence"),
        );
    }

    #[test]
    fn property_13_failure_timeout_renew_pending_wft_identity(req in arb_wft_failed_request(LogicalTaskSeq(60), 30, fixed_now())) {
        let now = fixed_now();
        let failed_transition = kernel().apply(
            LoadedRun::Existing(with_pending_wft(make_open_state(now), 60, Some(30), 1)),
            Command::WorkflowTaskFailed(req),
        ).unwrap();
        let failed_pending = failed_transition.next_state.pending_workflow_task.unwrap();
        prop_assert_eq!(failed_pending.logical_seq, LogicalTaskSeq(61));
        // The retry is TRANSIENT (spec transient-wft Req B.1/B.3): its scheduled
        // id is the virtual next-event id (WorkflowTaskFailed landed as event 15
        // -> virtual 16), not the original real Scheduled id
        // (workflow_task_state_machine.go:376-379 @ v1.31.0).
        prop_assert_eq!(failed_pending.scheduled_event_id, 16);
        prop_assert_eq!(failed_pending.started_event_id, None);
        prop_assert_eq!(failed_pending.attempt, 2);

        let timed_out_transition = kernel().apply(
            LoadedRun::Existing(with_pending_wft(make_open_state(now), 61, Some(31), 1)),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(61),
                started_event_id: 31,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now,
            }),
        ).unwrap();
        let timed_out_pending = timed_out_transition.next_state.pending_workflow_task.unwrap();
        prop_assert_eq!(timed_out_pending.logical_seq, LogicalTaskSeq(62));
        // Virtual scheduled id: TimedOut landed as event 15 and the transient
        // reschedule persists nothing, so 16 is virtual (last_event_id stays 15).
        prop_assert_eq!(timed_out_pending.scheduled_event_id, 16);
        prop_assert_eq!(timed_out_transition.next_state.last_event_id, 15);
        prop_assert_eq!(timed_out_pending.started_event_id, None);
    }

    #[test]
    fn property_14_wft_failed_preserves_sticky(req in arb_wft_failed_request(LogicalTaskSeq(70), 40, fixed_now())) {
        let now = fixed_now();
        let state = with_sticky(with_pending_wft(make_open_state(now), 70, Some(40), 1), "sticky-worker", now);
        let transition = kernel().apply(LoadedRun::Existing(state.clone()), Command::WorkflowTaskFailed(req)).unwrap();
        prop_assert_eq!(transition.next_state.sticky, state.sticky);
        match &transition.dispatch_ops[0] {
            DispatchOp::EnqueueWorkflowTask { sticky_preferred, .. } => {
                prop_assert_eq!(sticky_preferred, &Some(WorkerIdentity("sticky-worker".into())));
            }
            other => panic!("unexpected dispatch op: {other:?}"),
        }
    }

    #[test]
    fn property_16_failure_timeout_minimal_side_effects(req in arb_wft_failed_request(LogicalTaskSeq(80), 50, fixed_now())) {
        let now = fixed_now();
        let failed_transition = kernel().apply(
            LoadedRun::Existing(with_pending_wft(make_open_state(now), 80, Some(50), 1)),
            Command::WorkflowTaskFailed(req),
        ).unwrap();
        prop_assert_eq!(failed_transition.history_events.len(), 1);
        prop_assert_eq!(failed_transition.dispatch_ops.len(), 1);
        prop_assert_eq!(matches!(failed_transition.history_events[0].kind, HistoryEventKind::WorkflowTaskFailed { .. }), true);
        prop_assert_eq!(matches!(failed_transition.dispatch_ops[0], DispatchOp::EnqueueWorkflowTask { logical_seq: LogicalTaskSeq(81), .. }), true);
        prop_assert!(failed_transition.request_dedupe_ops.is_empty());
        prop_assert!(failed_transition.activity_ops.is_empty());
        prop_assert!(failed_transition.timer_ops.is_empty());
        prop_assert_eq!(failed_transition.next_state.status, ExecutionStatus::Running);

        let timed_out_transition = kernel().apply(
            LoadedRun::Existing(with_pending_wft(make_open_state(now), 81, Some(51), 1)),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(81),
                started_event_id: 51,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now,
            }),
        ).unwrap();
        // Transient model (spec transient-wft Req B.1/B.3): the attempt-1 timeout
        // persists WorkflowTaskTimedOut only; the retry's Scheduled event is
        // virtual (workflow_task_state_machine.go:376-379 @ v1.31.0).
        prop_assert_eq!(timed_out_transition.history_events.len(), 1);
        prop_assert_eq!(timed_out_transition.dispatch_ops.len(), 1);
        prop_assert_eq!(matches!(timed_out_transition.history_events[0].kind, HistoryEventKind::WorkflowTaskTimedOut { .. }), true);
        prop_assert_eq!(matches!(timed_out_transition.dispatch_ops[0], DispatchOp::EnqueueWorkflowTask { logical_seq: LogicalTaskSeq(82), .. }), true);
        prop_assert!(timed_out_transition.request_dedupe_ops.is_empty());
        prop_assert!(timed_out_transition.activity_ops.is_empty());
        prop_assert!(timed_out_transition.timer_ops.is_empty());
        prop_assert_eq!(timed_out_transition.next_state.status, ExecutionStatus::Running);
    }

    // Feature: grpc-edge-transport, Property 7: Lifecycle link preservation
    #[test]
    fn property_17_cancel_event_field_pass_through(req in arb_cancel_request(fixed_now())) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(make_open_state(now)),
            Command::Cancel(req.clone()),
        ).unwrap();
        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionCancelRequested {
                reason,
                external_workflow_execution,
                request_id,
                links,
                ..
            } => {
                prop_assert_eq!(reason, &req.reason);
                prop_assert_eq!(external_workflow_execution, &req.external_initiator);
                prop_assert_eq!(request_id, &req.request.request_id.0);
                prop_assert_eq!(links, &req.links);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn property_18_cancel_does_not_close(req in arb_cancel_request(fixed_now())) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(with_activity(with_timer(make_open_state(now), "timer-1", now), "activity-1")),
            Command::Cancel(req),
        ).unwrap();
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Running);
        prop_assert!(transition.next_state.cancel_requested);
        prop_assert_eq!(transition.next_state.closed_at, None);
        prop_assert!(transition.activity_ops.is_empty());
        prop_assert!(transition.timer_ops.is_empty());
    }

    #[test]
    fn property_describe_cancel_requested_survives_live_apply_and_replay(
        start in arb_start_request(),
        cancel in arb_cancel_request(fixed_now()),
    ) {
        let kernel = kernel();
        let start_transition = kernel
            .apply(LoadedRun::Absent, Command::Start(start.clone()))
            .unwrap();
        prop_assert!(!start_transition.next_state.cancel_requested);

        let cancel_transition = kernel
            .apply(
                LoadedRun::Existing(start_transition.next_state.clone()),
                Command::Cancel(cancel),
            )
            .unwrap();
        prop_assert!(cancel_transition.next_state.cancel_requested);

        let mut history = start_transition.history_events;
        history.extend(cancel_transition.history_events);
        let replayed = kernel
            .replay_history_prefix(
                ReplayContext {
                    run_key: start.run_key,
                    namespace_id: start.namespace_id,
                    workflow_id: start.workflow_id,
                    run_id: start.run_id,
                    deployment: start.deployment,
                    build_id: start.build_id,
                    parent_run_key: start.parent_run_key,
                    parent_workflow_id: start.parent_workflow_id,
                    first_run_started_at: start.first_run_started_at,
                },
                &history,
            )
            .unwrap();
        prop_assert!(replayed.cancel_requested);
    }

    #[test]
    fn property_18_per_run_versioning_replay_round_trip(
        initial_info in arb_workflow_versioning_info(),
        initial_worker_deployment_name in prop::option::of("[a-z][a-z0-9-]{0,16}"),
        completions in prop::collection::vec(arb_wft_versioning_completion(), 0..8),
    ) {
        let kernel = kernel();
        let now = fixed_now();
        let run_key = RunKey::new();
        let namespace_id = NamespaceId::new();
        let workflow_id = WorkflowId("workflow".to_string());
        let run_id = RunId::new();
        let ctx = ReplayContext {
            run_key,
            namespace_id,
            workflow_id: workflow_id.clone(),
            run_id,
            deployment: None,
            build_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            first_run_started_at: Some(now),
        };
        let start_event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: now,
            kind: HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: WorkflowType("wf".to_string()),
                task_queue: TaskQueueName("queue".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "versioning-start".to_string(),
                identity: "tester".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: Some(run_id),
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: default_workflow_task_timeout(),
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
                cron_schedule: None,
                versioning_info: Some(initial_info),
                worker_deployment_name: initial_worker_deployment_name,
                priority: None,
            },
        };
        let mut history = vec![start_event.clone()];
        let mut reference = kernel
            .replay_history_prefix(ctx.clone(), &[start_event])
            .unwrap();
        let mut next_event_id = 2;

        for (index, (behavior, deployment_version, worker_deployment_name)) in completions.into_iter().enumerate() {
            let logical_seq = LogicalTaskSeq(index as u64 + 1);
            let scheduled_event_id = next_event_id;
            history.push(HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: scheduled_event_id,
                happened_at: now,
                kind: HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq,
                    task_queue: TaskQueueName("queue".to_string()),
                    workflow_task_timeout: default_workflow_task_timeout(),
                    attempt: 1,
                },
            });
            next_event_id += 1;

            let started_event_id = next_event_id;
            history.push(HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: started_event_id,
                happened_at: now,
                kind: HistoryEventKind::WorkflowTaskStarted {
                    worker_version: None, build_id_redirect_counter: 0,
                    suggest_continue_as_new_reasons: Vec::new(),
                    logical_seq,
                    scheduled_event_id,
                    attempt: 1,
                    identity: WorkerIdentity("worker".to_string()),
                    request_id: format!("wft-start-{index}"),
                    history_size_bytes: 0,
                    suggest_continue_as_new: false,
                    target_worker_deployment_version_changed: false,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                },
            });
            next_event_id += 1;

            history.push(HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: next_event_id,
                happened_at: now,
                kind: HistoryEventKind::WorkflowTaskCompleted {
                    logical_seq,
                    scheduled_event_id,
                    started_event_id,
                    identity: WorkerIdentity("worker".to_string()),
                    sdk_metadata: None,
                metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: behavior,
                    deployment_version: deployment_version.clone(),
                    worker_deployment_name: worker_deployment_name.clone(),
                },
            });
            next_event_id += 1;

            reference.apply_wft_worker_version(None, behavior);
            reference.apply_wft_versioning(behavior, deployment_version, worker_deployment_name);
            reference.previous_started_event_id = started_event_id;
            reference.workflow_task_attempt = 1;
            reference.pending_workflow_task = None;
        }

        let replayed = kernel.replay_history_prefix(ctx, &history).unwrap();

        prop_assert_eq!(&replayed.versioning_info, &reference.versioning_info);
        prop_assert_eq!(
            &replayed.worker_deployment_name,
            &reference.worker_deployment_name
        );
        prop_assert_eq!(
            replayed.effective_deployment().cloned(),
            reference.effective_deployment().cloned()
        );
        prop_assert_eq!(replayed.effective_behavior(), reference.effective_behavior());
    }

    #[test]
    fn property_describe_root_execution_event_or_self_survives_replay(
        mut start in arb_start_request(),
        authored_root in any::<bool>(),
        parented in any::<bool>(),
    ) {
        let root_workflow_id = WorkflowId("root-workflow".to_string());
        let root_run_id = RunId::new();
        if authored_root {
            start.root_workflow_id = Some(root_workflow_id.clone());
            start.root_run_id = Some(root_run_id);
        }
        if parented {
            start.parent_run_key = Some(RunKey::new());
            start.parent_workflow_id = Some(WorkflowId("parent-workflow".to_string()));
            start.parent_run_id = Some(RunId::new());
            start.parent_namespace_id = Some(start.namespace_id);
            start.parent_initiated_event_id = 7;
        }

        let kernel = kernel();
        let transition = kernel
            .apply(LoadedRun::Absent, Command::Start(start.clone()))
            .unwrap();
        let expected_workflow_id = start
            .root_workflow_id
            .clone()
            .unwrap_or_else(|| start.workflow_id.clone());
        let expected_run_id = start.root_run_id.unwrap_or(start.run_id);
        prop_assert_eq!(
            transition.next_state.root_workflow_id.as_ref(),
            Some(&expected_workflow_id)
        );
        prop_assert_eq!(transition.next_state.root_run_id, Some(expected_run_id));

        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionStartedV2 {
                root_workflow_id,
                root_run_id,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                root_workflow_id,
                root_run_id,
                ..
            } => {
                prop_assert_eq!(root_workflow_id, &start.root_workflow_id);
                prop_assert_eq!(root_run_id, &start.root_run_id);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let replayed = kernel
            .replay_history_prefix(
                ReplayContext {
                    run_key: start.run_key,
                    namespace_id: start.namespace_id,
                    workflow_id: start.workflow_id,
                    run_id: start.run_id,
                    deployment: start.deployment,
                    build_id: start.build_id,
                    parent_run_key: start.parent_run_key,
                    parent_workflow_id: start.parent_workflow_id,
                    first_run_started_at: start.first_run_started_at,
                },
                &transition.history_events,
            )
            .unwrap();
        prop_assert_eq!(replayed.root_workflow_id, Some(expected_workflow_id));
        prop_assert_eq!(replayed.root_run_id, Some(expected_run_id));
    }

    #[test]
    fn property_19_cancel_wft_coalescing(no_pending in prop::bool::ANY, req in arb_cancel_request(fixed_now())) {
        let now = fixed_now();
        let state = if no_pending {
            make_open_state(now)
        } else {
            with_pending_wft(make_open_state(now), 90, None, 0)
        };
        let transition = kernel().apply(LoadedRun::Existing(state), Command::Cancel(req)).unwrap();
        if no_pending {
            prop_assert!(transition.next_state.pending_workflow_task.is_some());
            prop_assert_eq!(transition.dispatch_ops.len(), 1);
        } else {
            prop_assert!(transition.dispatch_ops.is_empty());
            prop_assert_eq!(
                transition.next_state.pending_workflow_task.as_ref().unwrap().logical_seq,
                LogicalTaskSeq(90)
            );
        }
    }

    // Feature: grpc-edge-transport, Property 7: Lifecycle link preservation
    #[test]
    fn property_20_terminate_event_field_pass_through(req in arb_terminate_request(fixed_now())) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(make_open_state(now)),
            Command::Terminate(req.clone()),
        ).unwrap();
        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionTerminated { reason, details, identity, links } => {
                prop_assert_eq!(reason, &req.reason);
                prop_assert_eq!(details, &req.details);
                prop_assert_eq!(identity, &req.identity);
                prop_assert_eq!(links, &req.links);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn property_21_terminate_closes_with_terminal_invariants(req in arb_terminate_request(fixed_now())) {
        let now = fixed_now();
        let state = with_sticky(
            with_pending_wft(with_activity(with_timer(make_open_state(now), "timer-1", now), "activity-1"), 91, None, 0),
            "sticky-worker",
            now,
        );
        let activity_ids = state.activities.keys().cloned().collect::<Vec<_>>();
        let transition = kernel().apply(LoadedRun::Existing(state), Command::Terminate(req)).unwrap();
        let kept = transition.next_state.activities.keys().cloned().collect::<Vec<_>>();
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
        prop_assert!(transition.next_state.closed_at.is_some());
        prop_assert!(transition.next_state.pending_workflow_task.is_none());
        prop_assert!(transition.next_state.sticky.is_none());
        prop_assert_eq!(kept, activity_ids);
        prop_assert!(transition.next_state.timers.is_empty());
        prop_assert!(transition.dispatch_ops.is_empty());
    }

    #[test]
    fn property_22_terminate_entity_cleanup(req in arb_terminate_request(fixed_now())) {
        let now = fixed_now();
        let mut state = with_activity(make_open_state(now), "activity-1");
        state.activities.insert(
            "activity-2".into(),
            ActivityState {
                last_attempt_complete_time: None,
                cancel_requested: false,
                pause_request_id: String::new(),
                activity_reset: false,
                reset_heartbeats: false,
                started_identity: None,
                worker_versioning: Default::default(),
                retry_last_worker_identity: None,
                activity_id: "activity-2".into(),
                activity_type: "activity-type".into(),
                schedule_event_id: 11,
                task_queue: TaskQueueName("activity-q".into()),
                deployment: None,
                build_id: None,
                retired_input: Default::default(),
                retired_header: Default::default(),
                last_failure: None,
                heartbeat_details: None,
                attempt: 1,
                retry_policy: None,
                schedule_to_close_timeout: Some(Duration::minutes(2)),
                schedule_to_start_timeout: Some(Duration::seconds(30)),
                start_to_close_timeout: Some(Duration::minutes(1)),
                heartbeat_timeout: Some(Duration::seconds(20)),
                scheduled_at: OffsetDateTime::UNIX_EPOCH,
                kept_retry_expiration: None,
                current_attempt_scheduled_at: None,
                started_at: None,
                started_event_id: None,
                pause_info: None,
                stamp: 0,
                priority: None,
                last_heartbeat_at: None,
            },
        );
        state = with_timer(state, "timer-1", now);
        let transition = kernel().apply(LoadedRun::Existing(state), Command::Terminate(req)).unwrap();
        let deletes_an_activity = transition
            .activity_ops
            .iter()
            .any(|op| matches!(op, ActivityOp::Delete { .. }));
        let kept = transition.next_state.activities.keys().cloned().collect::<Vec<_>>();
        prop_assert!(!deletes_an_activity);
        prop_assert_eq!(kept, vec!["activity-1".to_string(), "activity-2".to_string()]);
        prop_assert_eq!(transition.timer_ops.len(), 1);
        match &transition.timer_ops[0] {
            TimerOp::Delete { timer_id } => prop_assert_eq!(timer_id, "timer-1"),
            _ => panic!("unexpected timer op"),
        }
    }

    #[test]
    fn property_25_continue_as_new_closes_with_terminal_invariants(cmd in arb_continue_as_new_command()) {
        let now = fixed_now();
        let state = with_sticky(with_pending_wft(make_open_state(now), 94, Some(22), 1), "sticky-worker", now);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(94),
                    started_event_id: 22,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![cmd],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::ContinuedAsNew);
        prop_assert!(transition.next_state.closed_at.is_some());
        prop_assert!(transition.next_state.pending_workflow_task.is_none());
        prop_assert!(transition.next_state.sticky.is_none());
        prop_assert!(transition.dispatch_ops.is_empty());
    }

    #[test]
    fn property_26_continue_as_new_field_pass_through(cmd in arb_continue_as_new_command()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 95, Some(23), 1);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(95),
                    started_event_id: 23,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![cmd.clone()],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        match (&transition.history_events[1].kind, &cmd) {
            (
                HistoryEventKind::WorkflowExecutionContinuedAsNew {
                    new_run_id,
                    workflow_type,
                    task_queue,
                    input,
                    memo,
                    search_attributes,
                    workflow_execution_timeout,
                    workflow_run_timeout,
                    workflow_task_timeout,
                    ..
                },
                WorkflowCommand::ContinueAsNew {
                    header: None,
                    new_run_id: expected_new_run_id,
                    workflow_type: expected_workflow_type,
                    task_queue: expected_task_queue,
                    input: expected_input,
                    memo: expected_memo,
                    search_attributes: expected_search_attributes,
                    // Inherited from the run, not the command — see below.
                    workflow_execution_timeout: _expected_execution_timeout,
                    workflow_run_timeout: expected_run_timeout,
                    workflow_task_timeout: expected_task_timeout,
                    ..
                },
            ) => {
                prop_assert_eq!(new_run_id, expected_new_run_id);
                prop_assert_eq!(workflow_type, expected_workflow_type);
                prop_assert_eq!(task_queue, expected_task_queue);
                prop_assert_eq!(input, expected_input);
                prop_assert_eq!(memo, expected_memo);
                prop_assert_eq!(search_attributes, expected_search_attributes);
                // The execution timeout is inherited from the run (the chain's
                // first-run deadline), not carried on the CaN command.
                prop_assert_eq!(workflow_execution_timeout, &state.workflow_execution_timeout);
                prop_assert_eq!(workflow_run_timeout, expected_run_timeout);
                prop_assert_eq!(workflow_task_timeout, expected_task_timeout);
            }
            other => panic!("unexpected continue-as-new event: {other:?}"),
        }
    }

    #[test]
    fn property_27_continue_as_new_is_terminal(cmd in arb_continue_as_new_command()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 96, Some(24), 1);
        prop_assert_eq!(
            kernel().apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key: state.run_key,
                        logical_seq: LogicalTaskSeq(96),
                        started_event_id: 24,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                    commands: vec![cmd, WorkflowCommand::RequestNewWorkflowTask],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            ),
            Err(tokeira_kernel::Reject::CommandsAfterClose { index: 1 })
        );
    }

    #[test]
    fn property_28_timeout_closes_with_terminal_invariants(req in arb_workflow_execution_timed_out_request(fixed_now())) {
        let now = fixed_now();
        let state = with_sticky(
            with_pending_wft(with_timer(with_activity(make_open_state(now), "activity-1"), "timer-1", now), 97, None, 0),
            "sticky-worker",
            now,
        );
        let activity_ids = state.activities.keys().cloned().collect::<Vec<_>>();
        let transition = kernel().apply(LoadedRun::Existing(state), Command::WorkflowExecutionTimedOut(req)).unwrap();
        let kept = transition.next_state.activities.keys().cloned().collect::<Vec<_>>();
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::TimedOut);
        prop_assert!(transition.next_state.closed_at.is_some());
        prop_assert!(transition.next_state.pending_workflow_task.is_none());
        prop_assert!(transition.next_state.sticky.is_none());
        prop_assert_eq!(kept, activity_ids);
        prop_assert!(transition.next_state.timers.is_empty());
        prop_assert!(transition.dispatch_ops.is_empty());
    }

    #[test]
    fn property_29_timeout_entity_cleanup(req in arb_workflow_execution_timed_out_request(fixed_now())) {
        let now = fixed_now();
        let mut state = with_activity(make_open_state(now), "activity-1");
        state.activities.insert(
            "activity-2".into(),
            ActivityState {
                last_attempt_complete_time: None,
                cancel_requested: false,
                pause_request_id: String::new(),
                activity_reset: false,
                reset_heartbeats: false,
                started_identity: None,
                worker_versioning: Default::default(),
                retry_last_worker_identity: None,
                activity_id: "activity-2".into(),
                activity_type: "activity-type".into(),
                schedule_event_id: 11,
                task_queue: TaskQueueName("activity-q".into()),
                deployment: None,
                build_id: None,
                retired_input: Default::default(),
                retired_header: Default::default(),
                last_failure: None,
                heartbeat_details: None,
                attempt: 1,
                retry_policy: None,
                schedule_to_close_timeout: Some(Duration::minutes(2)),
                schedule_to_start_timeout: Some(Duration::seconds(30)),
                start_to_close_timeout: Some(Duration::minutes(1)),
                heartbeat_timeout: Some(Duration::seconds(20)),
                scheduled_at: OffsetDateTime::UNIX_EPOCH,
                kept_retry_expiration: None,
                current_attempt_scheduled_at: None,
                started_at: None,
                started_event_id: None,
                pause_info: None,
                stamp: 0,
                priority: None,
                last_heartbeat_at: None,
            },
        );
        state = with_timer(state, "timer-1", now);
        let transition = kernel().apply(LoadedRun::Existing(state), Command::WorkflowExecutionTimedOut(req)).unwrap();
        let deletes_an_activity = transition
            .activity_ops
            .iter()
            .any(|op| matches!(op, ActivityOp::Delete { .. }));
        let kept = transition.next_state.activities.keys().cloned().collect::<Vec<_>>();
        prop_assert!(!deletes_an_activity);
        prop_assert_eq!(kept, vec!["activity-1".to_string(), "activity-2".to_string()]);
        prop_assert_eq!(transition.timer_ops.len(), 1);
        match &transition.timer_ops[0] {
            TimerOp::Delete { timer_id } => prop_assert_eq!(timer_id, "timer-1"),
            _ => panic!("unexpected timer op"),
        }
        prop_assert!(transition.next_state.timers.is_empty());
    }

    // Feature: kernel-reset, Property 2: Reset entity cleanup ops match input state
    // Reset terminates an open base the way Terminate does: every open timer
    // is deleted and every pending activity is kept. (Req 2.3.1, 2.3.2, 6.4, 7.2)
    #[test]
    fn property_reset_entity_cleanup(
        (state, req) in arb_open_state_for_reset(fixed_now()).prop_flat_map(|state| {
            arb_reset_request(state.clone(), fixed_now()).prop_map(move |req| (state.clone(), req))
        })
    ) {
        let activity_ids = state.activities.keys().cloned().collect::<Vec<_>>();
        let timer_ids = state.timers.keys().cloned().collect::<Vec<_>>();
        let transition = kernel().apply(LoadedRun::Existing(state), Command::Reset(req)).unwrap();
        let deletes_an_activity = transition
            .activity_ops
            .iter()
            .any(|op| matches!(op, ActivityOp::Delete { .. }));
        let kept = transition.next_state.activities.keys().cloned().collect::<Vec<_>>();
        let deleted_timers = transition
            .timer_ops
            .iter()
            .map(|op| match op {
                TimerOp::Delete { timer_id } => Some(timer_id.clone()),
                TimerOp::Upsert(_) => None,
            })
            .collect::<Vec<_>>();
        prop_assert!(!deletes_an_activity);
        prop_assert_eq!(kept, activity_ids);
        prop_assert_eq!(deleted_timers, timer_ids.into_iter().map(Some).collect::<Vec<_>>());
        prop_assert!(transition.next_state.timers.is_empty());
    }

    #[test]
    fn property_30_timeout_event_field_pass_through(req in arb_workflow_execution_timed_out_request(fixed_now())) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(make_open_state(now)),
            Command::WorkflowExecutionTimedOut(req.clone()),
        ).unwrap();
        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionTimedOut { timeout_type, retry_state, .. } => {
                prop_assert_eq!(timeout_type, &req.timeout_type);
                prop_assert_eq!(retry_state, &req.retry_state);
            }
            other => panic!("unexpected timeout event: {other:?}"),
        }
    }

    #[test]
    fn property_31_timeout_no_request_dedupe(req in arb_workflow_execution_timed_out_request(fixed_now())) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(make_open_state(now)),
            Command::WorkflowExecutionTimedOut(req),
        ).unwrap();
        prop_assert!(transition.request_dedupe_ops.is_empty());
    }

    #[test]
    fn property_32_fail_workflow_retry_metadata(has_retry_policy in prop::bool::ANY) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 98, Some(25), 1);
        state.attempt = 7;
        if !has_retry_policy {
            state.retry_policy = None;
        }
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(98),
                    started_event_id: 25,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::FailWorkflow {
                    failure: payload("failed"),
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        match &transition.history_events[1].kind {
            HistoryEventKind::WorkflowExecutionFailed { retry_state, attempt, .. } => {
                prop_assert_eq!(*attempt, 7);
                prop_assert_eq!(
                    retry_state,
                    &(if has_retry_policy {
                        RetryState::InProgress
                    } else {
                        RetryState::RetryPolicyNotSet
                    })
                );
            }
            other => panic!("unexpected failure event: {other:?}"),
        }
    }

}

proptest! {
    #[test]
    fn property_58_pause_workflow_produces_correct_state_and_event(
        req in arb_pause_workflow_request(fixed_now()),
        extra_activities in 0usize..3usize,
    ) {
        let now = fixed_now();
        let mut state = make_open_state(now);
        for idx in 0..extra_activities {
            state = with_activity(state, &format!("activity-{idx}"));
        }

        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::PauseWorkflow(req.clone()),
        ).unwrap();

        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Paused);
        prop_assert_eq!(transition.next_state.wft_stamp, state.wft_stamp + 1);
        let pause_info = transition.next_state.pause_info.clone().unwrap();
        prop_assert_eq!(pause_info.pause_time, req.now);
        prop_assert_eq!(pause_info.identity, req.identity);
        prop_assert_eq!(pause_info.reason, req.reason);
        prop_assert_eq!(pause_info.request_id, req.request.request_id.0);
        prop_assert_eq!(transition.history_events.len(), 1);
        prop_assert_eq!(matches!(transition.history_events[0].kind, HistoryEventKind::WorkflowExecutionPaused { .. }), true);
        prop_assert!(transition.request_dedupe_ops.is_empty());
        prop_assert_eq!(transition.activity_ops.len(), state.activities.len());
        prop_assert_eq!(transition.dispatch_ops.iter().all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. })), true);
    }

    // Feature: kernel-pause-workflow, Property 5: every resume schedules exactly one task.
    #[test]
    fn property_59_unpause_workflow_produces_correct_state_and_dispatches(
        req in arb_unpause_workflow_request(fixed_now()),
        extra_activities in 0usize..3usize,
        has_pending_wft in any::<bool>(),
        problems in prop::collection::vec((0u8..3, any::<bool>(), 0u8..3), 1..8),
    ) {
        paused_workflow_tasks::trace(&problems);
        let now = fixed_now();
        let mut state = with_paused_status(make_open_state(now), now, "pause-req");
        for idx in 0..extra_activities {
            state = with_activity(state, &format!("activity-{idx}"));
        }
        if has_pending_wft {
            state = with_pending_wft(state, 77, None, 0);
        }

        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::UnpauseWorkflow(req),
        ).unwrap();

        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Running);
        prop_assert_eq!(transition.next_state.pause_info, None);
        prop_assert_eq!(transition.next_state.wft_stamp, state.wft_stamp + 1);
        prop_assert_eq!(matches!(transition.history_events[0].kind, HistoryEventKind::WorkflowExecutionUnpaused { .. }), true);
        prop_assert_eq!(
            transition.dispatch_ops.iter().filter(|op| matches!(op, DispatchOp::EnqueueActivityTask { .. })).count(),
            state.activities.len()
        );
        let workflow_task_dispatches = transition.dispatch_ops.iter().filter(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. })).count();
        prop_assert_eq!(workflow_task_dispatches, 1);
        if has_pending_wft {
            prop_assert_eq!(transition.next_state.pending_workflow_task.as_ref().unwrap().logical_seq, LogicalTaskSeq(78));
        }
    }

    #[test]
    fn property_60_pause_workflow_idempotency(req in arb_pause_workflow_request(fixed_now())) {
        let now = fixed_now();
        let paused = with_paused_status(make_open_state(now), now, &req.request.request_id.0);
        let idempotent = kernel().apply(
            LoadedRun::Existing(paused.clone()),
            Command::PauseWorkflow(req.clone()),
        ).unwrap();
        prop_assert!(idempotent.history_events.is_empty());
        prop_assert!(idempotent.request_dedupe_ops.is_empty());
        prop_assert!(idempotent.activity_ops.is_empty());
        prop_assert!(idempotent.dispatch_ops.is_empty());

        let conflicting = kernel().apply(
            LoadedRun::Existing(paused),
            Command::PauseWorkflow(PauseWorkflowRequest {
                request: request_context("different-request", now),
                ..req
            }),
        );
        prop_assert_eq!(conflicting, Err(tokeira_kernel::Reject::AlreadyPaused));
    }

    // Paused workflows must suppress WFT scheduling on every kernel wakeup path,
    // not just the signal/cancel/activity paths. The WFT-suppression invariant is
    // enforced structurally at the `schedule_workflow_task()` chokepoint and the
    // single direct `EnqueueWorkflowTask` site, both of which guard on paused
    // state. This test asserts the invariant explicitly across the full set of
    // wakeup-producing commands so a future refactor that bypasses the chokepoint
    // cannot silently wake a paused workflow.
    //
    // Covered command variants (every path that can schedule a WFT, excluding
    // `UnpauseWorkflow`, which intentionally transitions to `Running` first):
    //   - Signal
    //   - Cancel
    //   - ActivityResolved
    //   - TimerDue
    //   - ChildResolved
    //   - ExternalSignalResolved
    //   - ExternalCancelResolved
    //   - NexusOperationResolved (terminal)
    // Feature: kernel-pause-workflow, Property 4: failures and timeouts leave no paused task.
    #[test]
    fn property_61_paused_workflows_suppress_wft_scheduling(
        signal_input in arb_payloads(),
        completed in arb_payloads(),
        problems in prop::collection::vec((0u8..3, any::<bool>(), 0u8..3), 1..8),
    ) {
        paused_workflow_tasks::trace(&problems);
        let now = fixed_now();
        let paused = with_paused_status(make_open_state(now), now, "pause-req");

        let no_wft = |transition: &tokeira_kernel::Transition| {
            transition
                .dispatch_ops
                .iter()
                .all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
        };

        let signal_transition = kernel().apply(
            LoadedRun::Existing(paused.clone()),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: signal_input,
                header: None,
                links: Vec::new(),
                request: request_context("sig-req", now),
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&signal_transition), true);

        let cancel_transition = kernel().apply(
            LoadedRun::Existing(paused.clone()),
            Command::Cancel(CancelRequest {
                first_execution_run_id: None,
                reason: "cancel".into(),
                external_initiator: None,
                external_initiated_event_id: 0,
                links: Vec::new(),
                request: request_context("cancel-req", now),
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&cancel_transition), true);

        let activity_transition = kernel().apply(
            LoadedRun::Existing(with_started_activity(paused.clone(), "activity-1")),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: ActivityResolution::Completed { result: completed },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&activity_transition), true);

        let timer_transition = kernel().apply(
            LoadedRun::Existing(with_timer(paused.clone(), "timer-1", now)),
            Command::TimerDue(TimerDueRequest {
                timer_id: "timer-1".into(),
                fired_at: now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&timer_transition), true);

        let child_transition = kernel().apply(
            LoadedRun::Existing(with_child(
                paused.clone(),
                "child-1",
                21,
                ParentClosePolicy::Terminate,
                true,
            )),
            Command::ChildResolved(ChildResolvedRequest {
                resolved_run_id: None,
                child_workflow_id: WorkflowId("child-1".into()),
                resolution: ChildResolution::Completed {
                    result: Payloads::default(),
                },
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&child_transition), true);

        let external_signal_transition = kernel().apply(
            LoadedRun::Existing(with_pending_external_signal(paused.clone(), 60)),
            Command::ExternalSignalResolved(ExternalSignalResolvedRequest {
                target_namespace: None,
                initiated_event_id: 60,
                result: ExternalSignalResult::Signaled,
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&external_signal_transition), true);

        let external_cancel_transition = kernel().apply(
            LoadedRun::Existing(with_pending_external_cancel(paused.clone(), 61)),
            Command::ExternalCancelResolved(ExternalCancelResolvedRequest {
                target_namespace: None,
                initiated_event_id: 61,
                result: ExternalCancelResult::CancelRequested,
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&external_cancel_transition), true);

        let nexus_transition = kernel().apply(
            LoadedRun::Existing(with_pending_nexus_operation(paused, "nexus-op-1")),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "nexus-op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Completed {
                    result: Payloads::default(),
                    links: Vec::new(),
                },
                now,
            }),
        ).unwrap();
        prop_assert_eq!(no_wft(&nexus_transition), true);
    }

    #[test]
    fn property_62_activity_management_emits_no_history_and_no_wft(
        update_req in arb_update_activity_options_request("activity-1".into(), fixed_now()),
        pause_req in arb_pause_activity_request("activity-1".into(), fixed_now()),
        reset_req in arb_reset_activity_request("activity-1".into(), fixed_now()),
    ) {
        let now = fixed_now();
        let base = with_activity(make_open_state(now), "activity-1");

        let update_transition = kernel().apply(
            LoadedRun::Existing(base.clone()),
            Command::UpdateActivityOptions(update_req),
        ).unwrap();
        let pause_transition = kernel().apply(
            LoadedRun::Existing(base.clone()),
            Command::PauseActivity(pause_req),
        ).unwrap();
        let reset_transition = kernel().apply(
            LoadedRun::Existing(base),
            Command::ResetActivity(reset_req),
        ).unwrap();

        for transition in [update_transition, pause_transition, reset_transition] {
            prop_assert!(transition.request_dedupe_ops.is_empty());
            prop_assert!(transition.history_events.is_empty());
            prop_assert_eq!(transition.dispatch_ops.iter().all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. })), true);
            prop_assert_eq!(transition.activity_ops.len(), 1);
        }
    }

    #[test]
    // Feature: api-conformance-activity-by-id, Property 11: pause lifecycle fidelity
    fn property_pause_preserves_repeated_metadata_and_fences_only_scheduled(
        req in arb_pause_activity_request("activity-1".into(), fixed_now()),
        already_paused in any::<bool>(),
        started in any::<bool>(),
        initial_stamp in 0u64..10_000,
    ) {
        let now = fixed_now();
        let mut state = with_activity(make_open_state(now), "activity-1");
        let original_pause = ActivityPauseInfo {
            pause_time: now - Duration::seconds(1),
            identity: "first-operator".to_string(),
            reason: "first-reason".to_string(),
            rule_id: None,
        };
        let activity = state.activities.get_mut("activity-1").unwrap();
        activity.stamp = initial_stamp;
        activity.pause_info = already_paused.then(|| original_pause.clone());
        if started {
            activity.started_at = Some(now);
            activity.started_event_id = Some(8);
        }

        let transition = kernel().apply(
            LoadedRun::Existing(state),
            Command::PauseActivity(req.clone()),
        ).unwrap();
        let after = &transition.next_state.activities["activity-1"];
        if already_paused {
            prop_assert_eq!(after.pause_info.as_ref(), Some(&original_pause));
            prop_assert_eq!(after.stamp, initial_stamp);
            prop_assert!(transition.activity_ops.is_empty());
        } else {
            prop_assert_eq!(after.pause_info.as_ref(), Some(&ActivityPauseInfo {
                pause_time: req.now,
                identity: req.identity,
                reason: req.reason,
                rule_id: req.rule_id,
            }));
            prop_assert_eq!(after.stamp, initial_stamp + u64::from(!started));
            prop_assert_eq!(transition.activity_ops.len(), 1);
        }
    }

    #[test]
    fn property_63_update_activity_options_mutates_specified_fields_correctly(
        req in arb_update_activity_options_request("activity-1".into(), fixed_now())
    ) {
        let now = fixed_now();
        let state = with_activity(make_open_state(now), "activity-1");
        let before = state.activities.get("activity-1").unwrap().clone();
        let transition = kernel().apply(
            LoadedRun::Existing(state),
            Command::UpdateActivityOptions(req.clone()),
        ).unwrap();
        let after = transition.next_state.activities.get("activity-1").unwrap();

        match req.task_queue {
            FieldChange::Set(ref v) => prop_assert_eq!(&after.task_queue, v),
            FieldChange::Unchanged | FieldChange::Clear => prop_assert_eq!(&after.task_queue, &before.task_queue),
        }
        match req.schedule_to_close_timeout {
            FieldChange::Set(v) => prop_assert_eq!(after.schedule_to_close_timeout, v),
            FieldChange::Clear => prop_assert_eq!(after.schedule_to_close_timeout, None),
            FieldChange::Unchanged => prop_assert_eq!(after.schedule_to_close_timeout, before.schedule_to_close_timeout),
        }
        match req.schedule_to_start_timeout {
            FieldChange::Set(v) => prop_assert_eq!(after.schedule_to_start_timeout, v),
            FieldChange::Clear => prop_assert_eq!(after.schedule_to_start_timeout, None),
            FieldChange::Unchanged => prop_assert_eq!(after.schedule_to_start_timeout, before.schedule_to_start_timeout),
        }
        match req.start_to_close_timeout {
            FieldChange::Set(v) => prop_assert_eq!(after.start_to_close_timeout, v),
            FieldChange::Clear => prop_assert_eq!(after.start_to_close_timeout, None),
            FieldChange::Unchanged => prop_assert_eq!(after.start_to_close_timeout, before.start_to_close_timeout),
        }
        match req.heartbeat_timeout {
            FieldChange::Set(v) => prop_assert_eq!(after.heartbeat_timeout, v),
            FieldChange::Clear => prop_assert_eq!(after.heartbeat_timeout, None),
            FieldChange::Unchanged => prop_assert_eq!(after.heartbeat_timeout, before.heartbeat_timeout),
        }
    }

    #[test]
    // Feature: api-conformance-activity-by-id, Property 14: unpause lifecycle fidelity
    fn property_64_pause_and_unpause_activity_manage_pause_info(
        pause_req in arb_pause_activity_request("activity-1".into(), fixed_now()),
        unpause_req in arb_unpause_activity_request("activity-1".into(), fixed_now()),
        workflow_paused in any::<bool>(),
        activity_started in any::<bool>(),
    ) {
        let now = fixed_now();
        let mut state = with_activity(make_open_state(now), "activity-1");
        if activity_started {
            let activity = state.activities.get_mut("activity-1").unwrap();
            activity.started_at = Some(now);
            activity.started_event_id = Some(8);
        }
        if workflow_paused {
            state = with_paused_status(state, now, "pause-req");
        }

        let paused = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::PauseActivity(pause_req.clone()),
        ).unwrap();
        let paused_activity = paused.next_state.activities.get("activity-1").unwrap();
        let paused_stamp = paused_activity.stamp;
        prop_assert_eq!(paused_activity.pause_info.clone(), Some(ActivityPauseInfo {
            pause_time: pause_req.now,
            identity: pause_req.identity,
            reason: pause_req.reason,
            rule_id: pause_req.rule_id,
        }));

        let unpaused = kernel().apply(
            LoadedRun::Existing(paused.next_state),
            Command::UnpauseActivity(unpause_req),
        ).unwrap();
        let unpaused_activity = unpaused.next_state.activities.get("activity-1").unwrap();
        prop_assert_eq!(unpaused_activity.pause_info.clone(), None);
        prop_assert_eq!(unpaused_activity.stamp, paused_stamp + 1);
        let activity_dispatches = unpaused.dispatch_ops.iter().filter(|op| matches!(op, DispatchOp::EnqueueActivityTask { .. })).count();
        prop_assert_eq!(activity_dispatches, if workflow_paused || activity_started { 0 } else { 1 });
    }

    #[test]
    // Feature: api-conformance-activity-by-id, Property 14: unpause lifecycle fidelity
    fn property_65_unpause_activity_treats_non_paused_activity_as_noop(req in arb_unpause_activity_request("activity-1".into(), fixed_now())) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(with_activity(make_open_state(now), "activity-1")),
            Command::UnpauseActivity(req),
        ).unwrap();
        prop_assert!(transition.activity_ops.is_empty());
        prop_assert!(transition.dispatch_ops.is_empty());
    }

    #[test]
    // Feature: api-conformance-activity-by-id, Property 13: reset lifecycle fidelity
    fn property_66_reset_activity_resets_attempt_and_dispatches_conditionally(
        req in arb_reset_activity_request("activity-1".into(), fixed_now()),
        workflow_paused in any::<bool>(),
        attempt in 2u32..10u32,
    ) {
        let now = fixed_now();
        let mut state = with_activity(make_open_state(now), "activity-1");
        if workflow_paused {
            state = with_paused_status(state, now, "pause-req");
        }
        state.activities.get_mut("activity-1").unwrap().attempt = attempt;

        let transition = kernel().apply(
            LoadedRun::Existing(state),
            Command::ResetActivity(req),
        ).unwrap();
        let activity = transition.next_state.activities.get("activity-1").unwrap();
        prop_assert_eq!(activity.attempt, 1);
        let activity_dispatches = transition.dispatch_ops.iter().filter(|op| matches!(op, DispatchOp::EnqueueActivityTask { .. })).count();
        prop_assert_eq!(activity_dispatches, if workflow_paused { 0 } else { 1 });
    }

    #[test]
    fn property_67_schedule_activity_initializes_pause_fields(cmd in arb_schedule_activity_command()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 101, Some(27), 1);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(101),
                    started_event_id: 27,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![cmd.clone()],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        let expected_activity_id = match cmd {
            WorkflowCommand::ScheduleActivity { activity_id, .. } => activity_id,
            _ => unreachable!(),
        };
        let activity = transition.next_state.activities.get(&expected_activity_id).unwrap();
        prop_assert_eq!(activity.pause_info.clone(), None);
        prop_assert_eq!(activity.stamp, 0);
    }

    #[test]
    fn property_68_unpause_workflow_rejects_non_paused(req in arb_unpause_workflow_request(fixed_now())) {
        let now = fixed_now();
        let result = kernel().apply(
            LoadedRun::Existing(make_open_state(now)),
            Command::UnpauseWorkflow(req),
        );
        prop_assert_eq!(result, Err(tokeira_kernel::Reject::NotPaused));
    }
}

fn workflow_priority_update(priority: impl Into<PriorityPatch>, now: OffsetDateTime) -> Command {
    Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
        versioning_override: VersioningOverrideChange::Unchanged,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        request: request_context("priority-update", now),
        now,
        priority: FieldChange::Set(priority.into()),
        completion_callback_limit: None,
    })
}

proptest! {
    // Feature: task-queue-priority-fairness, Property 2
    #[test]
    fn property_priority_survives_workflow_task_rescheduling(priority in arb_priority_value()) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 120, Some(12), 1);
        state.priority = Some(priority.clone());
        let request = completion_request(
            &state,
            Vec::new(),
            WorkflowTaskCompletionLimits::default(),
            None,
            None,
            true,
            now,
        );

        let transition = kernel()
            .apply(LoadedRun::Existing(state), Command::WorkflowTaskCompleted(request))
            .unwrap();
        let dispatched = transition.dispatch_ops.iter().find_map(|op| match op {
            DispatchOp::EnqueueWorkflowTask { priority, .. } => priority.as_ref(),
            _ => None,
        });

        prop_assert_eq!(transition.next_state.priority.as_ref(), Some(&priority));
        prop_assert_eq!(dispatched, Some(&priority));
    }

    // Feature: task-queue-priority-fairness, Property 3
    #[test]
    fn property_activity_and_child_priority_inherit_field_by_field(
        base in arb_priority(),
        override_ in arb_priority(),
    ) {
        let now = fixed_now();
        let mut initial = with_pending_wft(make_open_state(now), 121, Some(13), 1);
        initial.priority = base.clone();
        let expected = merge_priority(base.as_ref(), override_.as_ref());

        let activity_request = completion_request(
            &initial,
            vec![WorkflowCommand::ScheduleActivity {
                activity_id: "priority-activity".into(),
                activity_type: "activity-type".into(),
                task_queue: TaskQueueName("activity-q".into()),
                input: Payloads::default(),
                header: None,
                request_eager_execution: false,
                use_workflow_build_id: false,
                retry_policy: None,
                deployment: None,
                build_id: None,
                schedule_to_close_timeout: Some(Duration::minutes(1)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                heartbeat_timeout: None,
                priority: override_.clone(),
            }],
            WorkflowTaskCompletionLimits::default(),
            None,
            None,
            false,
            now,
        );
        let activity_transition = kernel()
            .apply(
                LoadedRun::Existing(initial.clone()),
                Command::WorkflowTaskCompleted(activity_request),
            )
            .unwrap();
        let activity = activity_transition
            .next_state
            .activities
            .get("priority-activity")
            .expect("scheduled activity");
        prop_assert_eq!(&activity.priority, &override_);
        let activity_event_priority = activity_transition.history_events.iter().find_map(|event| {
            match &event.kind {
                HistoryEventKind::ActivityTaskScheduled { priority, .. } => Some(priority),
                _ => None,
            }
        });
        prop_assert_eq!(activity_event_priority, Some(&override_));
        let activity_dispatch_priority =
            activity_transition.dispatch_ops.iter().find_map(|op| match op {
                DispatchOp::EnqueueActivityTask { priority, .. } => Some(priority),
                _ => None,
            });
        prop_assert_eq!(activity_dispatch_priority, Some(&expected));

        let child_request = completion_request(
            &initial,
            vec![WorkflowCommand::StartChildWorkflow {
                inherit_build_id: false,
                versioning_override: None,
                child_workflow_id: WorkflowId("priority-child".into()),
                namespace_id: initial.namespace_id,
                namespace: None,
                workflow_type: WorkflowType("child-type".into()),
                task_queue: TaskQueueName("child-q".into()),
                input: Payloads::default(),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                cron_schedule: None,
                parent_close_policy: ParentClosePolicy::Terminate,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                priority: override_.clone(),
            }],
            WorkflowTaskCompletionLimits::default(),
            None,
            None,
            false,
            now,
        );
        let child_transition = kernel()
            .apply(
                LoadedRun::Existing(initial),
                Command::WorkflowTaskCompleted(child_request),
            )
            .unwrap();
        let child_event_priority = child_transition.history_events.iter().find_map(|event| {
            match &event.kind {
                HistoryEventKind::StartChildWorkflowExecutionInitiated { priority, .. }
                | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { priority, .. } => {
                    Some(priority)
                }
                _ => None,
            }
        });
        prop_assert_eq!(child_event_priority, Some(&override_));
        let child_dispatch_priority = child_transition.dispatch_ops.iter().find_map(|op| match op {
            DispatchOp::StartChildWorkflow { priority, .. } => Some(priority),
            _ => None,
        });
        prop_assert_eq!(child_dispatch_priority, Some(&expected));
    }

    // Feature: task-queue-priority-fairness, Property 11
    #[test]
    fn property_workflow_priority_update_fences_only_real_changes(
        current_key in 1i32..5,
        same in any::<bool>(),
    ) {
        let now = fixed_now();
        let current = Priority {
            priority_key: current_key,
            fairness_key: "tenant".into(),
            fairness_weight: 1.0,
        };
        let requested = if same {
            current.clone()
        } else {
            Priority {
                priority_key: current_key + 1,
                ..current.clone()
            }
        };
        let mut state = with_pending_wft(make_open_state(now), 122, None, 1);
        state.priority = Some(current.clone());
        let old_seq = state.pending_workflow_task.as_ref().unwrap().logical_seq;
        let before = state.clone();

        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                workflow_priority_update(requested.clone(), now),
            )
            .unwrap();

        if same {
            prop_assert!(transition.is_noop());
            prop_assert_eq!(transition.next_state, before);
        } else {
            prop_assert_eq!(transition.history_events.len(), 1);
            prop_assert!(matches!(
                &transition.history_events[0].kind,
                HistoryEventKind::WorkflowExecutionOptionsUpdated {
                    priority: FieldChange::Set(value),
                    ..
                } if value == &requested
            ), "changed Priority must be recorded");
            let pending = transition.next_state.pending_workflow_task.as_ref().unwrap();
            prop_assert_ne!(pending.logical_seq, old_seq);
            prop_assert_eq!(transition.dispatch_ops.len(), 1);
            prop_assert!(matches!(
                &transition.dispatch_ops[0],
                DispatchOp::EnqueueWorkflowTask {
                    logical_seq,
                    priority: Some(value),
                    ..
                } if logical_seq == &pending.logical_seq && value == &requested
            ), "replacement dispatch must carry the new Priority");
            let reject = kernel()
                .apply(
                    LoadedRun::Existing(transition.next_state.clone()),
                    Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                        worker_version: None,
                        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                        logical_seq: old_seq,
                        worker_identity: WorkerIdentity("stale-worker".into()),
                        request_id: "stale-priority-task".into(),
                        history_size_bytes: 0,
                        deployment_transition: None,
                        deployment_transition_revision_number: None,
                        polled_task_queue: TaskQueueName("queue".into()),
                        now,
                        target_version_changed_enabled: false,
                        target_revision_number: 0,
                        target_deployment_version: None,
                    }),
                )
                .unwrap_err();
            prop_assert!(
                matches!(reject, Reject::WorkflowTaskSeqMismatch { .. }),
                "old logical sequence must be stale"
            );
        }
    }

    // A workflow Priority patch changes the fields that it names and no other,
    // whatever the run held when the client sent it.
    #[test]
    fn property_workflow_priority_patch_keeps_the_other_fields(
        current in arb_priority(),
        other in arb_priority_value(),
        named in any::<(bool, bool, bool)>(),
    ) {
        let now = fixed_now();
        let mut state = make_open_state(now);
        state.priority = current.clone();
        let patch = PriorityPatch {
            priority_key: named.0.then_some(other.priority_key),
            fairness_key: named.1.then(|| other.fairness_key.clone()),
            fairness_weight: named.2.then_some(other.fairness_weight),
        };
        let before = current.clone().unwrap_or(Priority {
            priority_key: 0,
            fairness_key: String::new(),
            fairness_weight: 0.0,
        });
        let expected = Priority {
            priority_key: if named.0 { other.priority_key } else { before.priority_key },
            fairness_key: if named.1 { other.fairness_key } else { before.fairness_key },
            fairness_weight: if named.2 { other.fairness_weight } else { before.fairness_weight },
        };

        let transition = kernel()
            .apply(LoadedRun::Existing(state), workflow_priority_update(patch, now))
            .unwrap();

        prop_assert_eq!(transition.is_noop(), current.as_ref() == Some(&expected));
        prop_assert_eq!(transition.next_state.priority, Some(expected));
    }

    // Feature: task-queue-priority-fairness, Property 12
    #[test]
    fn property_activity_priority_update_fences_and_restores(
        workflow_priority in arb_priority(),
        original in arb_priority(),
        replacement in arb_priority_value(),
    ) {
        let now = fixed_now();
        let mut state = with_activity(make_open_state(now), "priority-activity");
        state.priority = workflow_priority.clone();
        let activity = state
            .activities
            .get_mut("priority-activity")
            .expect("fixture activity");
        activity.priority = original.clone();
        let old_stamp = activity.stamp;

        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::UpdateActivityOptions(UpdateActivityOptionsRequest {
                    target: ActivityControlTarget::Id("priority-activity".into()),
                    task_queue: FieldChange::Unchanged,
                    schedule_to_close_timeout: FieldChange::Unchanged,
                    schedule_to_start_timeout: FieldChange::Unchanged,
                    start_to_close_timeout: FieldChange::Unchanged,
                    heartbeat_timeout: FieldChange::Unchanged,
                    retry_policy: Default::default(),
                    original_options: BTreeMap::new(),
                    restore_original_options: false,
                    reschedule_at: BTreeMap::from([("priority-activity".into(), now)]),
                    request: request_context("activity-priority-update", now),
                    now,
                    priority: ActivityPriorityPatch::Replace(Some(replacement.clone())),
                }),
            )
            .unwrap();
        let updated = transition
            .next_state
            .activities
            .get("priority-activity")
            .expect("updated activity");
        prop_assert_eq!(updated.priority.as_ref(), Some(&replacement));
        prop_assert_eq!(updated.stamp, old_stamp + 1);
        let expected = merge_priority(workflow_priority.as_ref(), Some(&replacement));
        prop_assert!(matches!(
            transition.dispatch_ops.as_slice(),
            [DispatchOp::EnqueueActivityTask {
                stamp,
                priority,
                ..
            }] if *stamp == old_stamp + 1 && priority == &expected
        ), "replacement activity dispatch must carry the new stamp and Priority");

        let restore = kernel()
            .apply(
                LoadedRun::Existing(transition.next_state),
                Command::UpdateActivityOptions(UpdateActivityOptionsRequest {
                    target: ActivityControlTarget::Id("priority-activity".into()),
                    task_queue: FieldChange::Unchanged,
                    schedule_to_close_timeout: FieldChange::Unchanged,
                    schedule_to_start_timeout: FieldChange::Unchanged,
                    start_to_close_timeout: FieldChange::Unchanged,
                    heartbeat_timeout: FieldChange::Unchanged,
                    retry_policy: Default::default(),
                    original_options: BTreeMap::from([(
                        "priority-activity".into(),
                        tokeira_kernel::ActivityOriginalOptions {
                            task_queue: TaskQueueName("activity-q".into()),
                            schedule_to_close_timeout: Some(Duration::minutes(2)),
                            schedule_to_start_timeout: Some(Duration::seconds(30)),
                            start_to_close_timeout: Some(Duration::minutes(1)),
                            heartbeat_timeout: Some(Duration::seconds(20)),
                            retry_policy: None,
                            priority: original.clone(),
                        },
                    )]),
                    restore_original_options: true,
                    reschedule_at: BTreeMap::from([("priority-activity".into(), now)]),
                    request: request_context("activity-priority-restore", now),
                    now,
                    priority: ActivityPriorityPatch::Unchanged,
                }),
            )
            .unwrap();
        prop_assert_eq!(
            &restore
                .next_state
                .activities
                .get("priority-activity")
                .expect("restored activity")
                .priority,
            &original
        );
    }

    // Feature: task-queue-priority-fairness, Property 12
    #[test]
    fn property_activity_nested_priority_merges_per_match_and_always_fences(
        first in arb_priority(),
        second in arb_priority(),
        selected_field in 0u8..3,
        replacement_key in 0i32..100,
        replacement_fairness_key in arb_small_string(),
        replacement_weight in 0.1f32..10.0,
    ) {
        let now = fixed_now();
        let mut state = with_activity(
            with_activity(make_open_state(now), "priority-a"),
            "priority-b",
        );
        state.activities.get_mut("priority-a").unwrap().priority = first.clone();
        state.activities.get_mut("priority-b").unwrap().priority = second.clone();
        let patch = ActivityPriorityPatch::Patch {
            priority_key: (selected_field == 0).then_some(replacement_key),
            fairness_key: (selected_field == 1).then(|| replacement_fairness_key.clone()),
            fairness_weight: (selected_field == 2).then_some(replacement_weight),
        };
        let mut expected_first = first;
        let mut expected_second = second;
        patch.apply_to(&mut expected_first);
        patch.apply_to(&mut expected_second);

        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::UpdateActivityOptions(UpdateActivityOptionsRequest {
                    target: ActivityControlTarget::Type("activity-type".into()),
                    task_queue: FieldChange::Unchanged,
                    schedule_to_close_timeout: FieldChange::Unchanged,
                    schedule_to_start_timeout: FieldChange::Unchanged,
                    start_to_close_timeout: FieldChange::Unchanged,
                    heartbeat_timeout: FieldChange::Unchanged,
                    retry_policy: Default::default(),
                    original_options: BTreeMap::new(),
                    restore_original_options: false,
                    reschedule_at: BTreeMap::from([
                        ("priority-a".into(), now),
                        ("priority-b".into(), now),
                    ]),
                    request: request_context("activity-priority-nested", now),
                    now,
                    priority: patch,
                }),
            )
            .unwrap();
        let first_after = transition.next_state.activities.get("priority-a").unwrap();
        let second_after = transition.next_state.activities.get("priority-b").unwrap();
        prop_assert_eq!(&first_after.priority, &expected_first);
        prop_assert_eq!(&second_after.priority, &expected_second);
        prop_assert_eq!(first_after.stamp, 1);
        prop_assert_eq!(second_after.stamp, 1);
        prop_assert_eq!(transition.dispatch_ops.len(), 2);

        let equivalent = match selected_field {
            0 => ActivityPriorityPatch::Patch {
                priority_key: Some(
                    first_after
                        .priority
                        .as_ref()
                        .map_or(0, |priority| priority.priority_key),
                ),
                fairness_key: None,
                fairness_weight: None,
            },
            1 => ActivityPriorityPatch::Patch {
                priority_key: None,
                fairness_key: Some(
                    first_after
                        .priority
                        .as_ref()
                        .map_or_else(String::new, |priority| priority.fairness_key.clone()),
                ),
                fairness_weight: None,
            },
            _ => ActivityPriorityPatch::Patch {
                priority_key: None,
                fairness_key: None,
                fairness_weight: Some(
                    first_after
                        .priority
                        .as_ref()
                        .map_or(0.0, |priority| priority.fairness_weight),
                ),
            },
        };
        let equivalent_transition = kernel()
            .apply(
                LoadedRun::Existing(transition.next_state),
                Command::UpdateActivityOptions(UpdateActivityOptionsRequest {
                    target: ActivityControlTarget::Id("priority-a".into()),
                    task_queue: FieldChange::Unchanged,
                    schedule_to_close_timeout: FieldChange::Unchanged,
                    schedule_to_start_timeout: FieldChange::Unchanged,
                    start_to_close_timeout: FieldChange::Unchanged,
                    heartbeat_timeout: FieldChange::Unchanged,
                    retry_policy: Default::default(),
                    original_options: BTreeMap::new(),
                    restore_original_options: false,
                    reschedule_at: BTreeMap::from([("priority-a".into(), now)]),
                    request: request_context("activity-priority-equivalent", now),
                    now,
                    priority: equivalent,
                }),
            )
            .unwrap();
        prop_assert_eq!(
            equivalent_transition
                .next_state
                .activities
                .get("priority-a")
                .unwrap()
                .stamp,
            2
        );
        prop_assert_eq!(equivalent_transition.dispatch_ops.len(), 1);
    }

    // Feature: task-queue-priority-fairness, Property 17
    #[test]
    fn property_priority_transition_is_deterministic_and_does_not_move_the_run(
        priority in arb_priority_value(),
    ) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 123, None, 1);
        let command = workflow_priority_update(priority, now);

        let first = kernel()
            .apply(LoadedRun::Existing(state.clone()), command.clone())
            .unwrap();
        let second = kernel()
            .apply(LoadedRun::Existing(state.clone()), command)
            .unwrap();

        prop_assert_eq!(&first, &second);
        prop_assert_eq!(first.next_state.run_key, state.run_key);
        prop_assert_eq!(&first.next_state.task_queue, &state.task_queue);
        prop_assert!(first.dispatch_ops.iter().all(|op| match op {
            DispatchOp::EnqueueWorkflowTask { queue, .. } => {
                queue.namespace_id == state.namespace_id
                    && queue.task_queue == state.task_queue
            }
            _ => true,
        }), "Priority must not change task-queue placement");
    }
}

// Properties 15, 23, and 24 are deterministic single-case checks, so they live
// outside the proptest! block.
#[test]
fn property_15_wft_timed_out_clears_sticky() {
    let now = fixed_now();
    let state = with_sticky(
        with_pending_wft(make_open_state(now), 71, Some(41), 1),
        "sticky-worker",
        now,
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(71),
                started_event_id: 41,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now,
            }),
        )
        .unwrap();
    assert_eq!(transition.next_state.sticky, None);
    match &transition.dispatch_ops[0] {
        DispatchOp::EnqueueWorkflowTask {
            sticky_preferred, ..
        } => {
            assert_eq!(sticky_preferred, &None);
        }
        other => panic!("unexpected dispatch op: {other:?}"),
    }
}

#[test]
fn property_23_request_cancel_activity_preserves_activity() {
    let now = fixed_now();
    let mut state = with_activity(
        with_pending_wft(make_open_state(now), 92, Some(20), 1),
        "activity-1",
    );
    // K4: only a STARTED activity survives a cancel request (with the durable
    // cancel bit set); an unstarted one is cancelled immediately and removed
    // (workflow_task_completed_handler.go:651-665 @ v1.31.0).
    let scheduled_event_id = {
        let activity = state.activities.get_mut("activity-1").expect("fixture");
        activity.started_event_id = Some(activity.schedule_event_id + 1);
        activity.started_at = Some(now);
        activity.schedule_event_id
    };
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: RunKey::new(),
                    logical_seq: LogicalTaskSeq(92),
                    started_event_id: 20,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::RequestCancelActivity { scheduled_event_id }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    let activity = transition
        .next_state
        .activities
        .get("activity-1")
        .expect("started activity survives the cancel request");
    assert!(activity.cancel_requested);
    assert!(
        transition
            .activity_ops
            .iter()
            .all(|op| !matches!(op, ActivityOp::Delete { .. }))
    );
}

#[test]
fn property_24_cancel_timer_removes_timer() {
    let now = fixed_now();
    let state = with_timer(
        with_pending_wft(make_open_state(now), 93, Some(21), 1),
        "timer-1",
        now,
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: RunKey::new(),
                    logical_seq: LogicalTaskSeq(93),
                    started_event_id: 21,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::CancelTimer {
                    timer_id: "timer-1".into(),
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    assert!(!transition.next_state.timers.contains_key("timer-1"));
    assert!(
        transition
            .timer_ops
            .iter()
            .any(|op| matches!(op, TimerOp::Delete { timer_id } if timer_id == "timer-1"))
    );
}

fn assert_child_task_coalescing(before: &WorkflowState, transition: &Transition) {
    let pending = transition
        .next_state
        .pending_workflow_task
        .as_ref()
        .unwrap();
    let enqueues = transition
        .dispatch_ops
        .iter()
        .filter(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
        .count();
    if let Some(existing) = &before.pending_workflow_task {
        assert_eq!(pending, existing);
        assert_eq!(enqueues, 0);
        assert_eq!(transition.history_events.len(), 1);
    } else {
        assert_eq!(enqueues, 1);
        assert_eq!(transition.history_events.len(), 2);
        let scheduled = &transition.history_events[1];
        assert!(matches!(
            scheduled.kind,
            HistoryEventKind::WorkflowTaskScheduled { .. }
        ));
        assert_eq!(pending.scheduled_event_id, scheduled.event_id);
    }
}

proptest! {
    // Feature: kernel-child-workflows, Property 1: The pending child and dispatch name the same initiation.
    #[test]
    fn property_33_start_child_workflow_happy_path(
        child_workflow_id in arb_small_string(),
        workflow_type in arb_small_string(),
        task_queue in arb_small_string(),
        input in arb_payloads(),
        parent_close_policy in arb_parent_close_policy(),
    ) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(30),
                    started_event_id: 13,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::StartChildWorkflow {
                    inherit_build_id: false,
                    versioning_override: None,
                    child_workflow_id: WorkflowId(child_workflow_id.clone()),
                    namespace_id: NamespaceId::new(),
                    namespace: None,
                    workflow_type: WorkflowType(workflow_type),
                    task_queue: TaskQueueName(task_queue),
                    input,
                    header: None,
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                    workflow_execution_timeout: None,
                    workflow_run_timeout: None,
                    workflow_task_timeout: Duration::seconds(10),
                    retry_policy: None,
                    cron_schedule: None,
                    parent_close_policy,
                    reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                    priority: None,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        let id = WorkflowId(child_workflow_id);
        let initiated = &transition.history_events[1];
        let child = &transition.next_state.children[&initiated.event_id];
        prop_assert_eq!(child.initiated_event_id, initiated.event_id);
        prop_assert_eq!(child.child_run_id, None);
        prop_assert_eq!(child.started_event_id, None);
        prop_assert_eq!(child.parent_close_policy, parent_close_policy);
        prop_assert!(matches!(&initiated.kind,
            HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { child_workflow_id, .. }
                if child_workflow_id == &id
        ), "wrong child initiation");
        let starts: Vec<_> = transition.dispatch_ops.iter().filter_map(|op| match op {
            DispatchOp::StartChildWorkflow { child_workflow_id, initiated_event_id, .. } =>
                Some((child_workflow_id, *initiated_event_id)),
            _ => None,
        }).collect();
        prop_assert_eq!(starts, vec![(&id, initiated.event_id)]);
    }

    // Feature: kernel-child-workflows, Property 3: A successful start binds the run to its Started event.
    // Feature: kernel-child-workflows, Property 4: A failed start removes the child and records the cause.
    // Feature: kernel-child-workflows, Property 5: Either outcome wakes the parent exactly once.
    #[test]
    fn child_confirmation_records_the_outcome_and_coalesces_tasks(
        id in arb_small_string(),
        result in arb_child_start_result(),
        pending in any::<bool>(),
    ) {
        let now = fixed_now();
        let mut state = with_child(make_open_state(now), &id, 10, ParentClosePolicy::Terminate, false);
        if pending {
            state = with_pending_wft(state, 30, None, 1);
        }
        let id = WorkflowId(id);
        let transition = kernel().apply(LoadedRun::Existing(state.clone()),
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: id.clone(), initiated_event_id: 10, result: result.clone(), now,
            }),
        ).unwrap();
        let event = &transition.history_events[0];
        match (result, &event.kind) {
            (ChildStartResult::Started { child_run_id, .. }, HistoryEventKind::ChildWorkflowExecutionStarted {
                child_workflow_id, child_run_id: recorded, initiated_event_id, workflow_type, ..
            }) => {
                prop_assert_eq!(child_workflow_id, &id);
                prop_assert_eq!(*initiated_event_id, 10);
                prop_assert_eq!(workflow_type, &state.children[&10].workflow_type);
                prop_assert_eq!(*recorded, child_run_id);
                let child = &transition.next_state.children[&10];
                prop_assert_eq!(child.child_run_id, Some(child_run_id));
                prop_assert_eq!(child.started_event_id, Some(event.event_id));
            }
            (ChildStartResult::Failed { cause }, HistoryEventKind::StartChildWorkflowExecutionFailed {
                child_workflow_id, initiated_event_id, cause: recorded, ..
            }) => {
                prop_assert_eq!(child_workflow_id, &id);
                prop_assert_eq!(*initiated_event_id, 10);
                prop_assert_eq!(recorded, &cause);
                prop_assert!(!transition.next_state.children.contains_key(&10));
            }
            (outcome, kind) => prop_assert!(false, "unexpected event {kind:?} for {outcome:?}"),
        }
        assert_child_task_coalescing(&state, &transition);
    }

    // Feature: kernel-child-workflows, Property 6: An earlier initiation cannot confirm a reused ID.
    #[test]
    fn child_start_confirmed_stale_fencing(
        id in arb_small_string(),
        initiation in 3i64..13,
        result in arb_child_start_result(),
        confirmed in any::<bool>(),
    ) {
        let now = fixed_now();
        let state = with_child(make_open_state(now), &id, initiation, ParentClosePolicy::Terminate, confirmed);
        let id = WorkflowId(id);
        let command = Command::ChildStartConfirmed(ChildStartConfirmedRequest {
            child_workflow_id: id.clone(), initiated_event_id: initiation - 1, result, now,
        });
        prop_assert_eq!(kernel().apply(LoadedRun::Existing(state), command),
            Err(Reject::StaleChildConfirmation {
                child_workflow_id: id, expected_initiated_event_id: initiation,
            }));
    }

    // Feature: kernel-child-workflows, Property 7: The event matches the terminal outcome.
    // Feature: kernel-child-workflows, Property 8: A resolved child leaves the pending set.
    // Feature: kernel-child-workflows, Property 9: A result preserves any scheduled task.
    #[test]
    fn property_40_child_resolved_removes_child(
        child_workflow_id in arb_small_string(),
        resolution in arb_child_resolution(),
        pending in any::<bool>(),
    ) {
        let now = fixed_now();
        let mut state = with_child(make_open_state(now), &child_workflow_id, 10, ParentClosePolicy::Terminate, true);
        if pending {
            state = with_pending_wft(state, 30, None, 1);
        }
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::ChildResolved(ChildResolvedRequest {
                resolved_run_id: None,
                child_workflow_id: WorkflowId(child_workflow_id.clone()),
                resolution: resolution.clone(),
                now,
            }),
        ).unwrap();

        match (resolution, &transition.history_events[0].kind) {
            (ChildResolution::Completed { result },
                HistoryEventKind::ChildWorkflowExecutionCompleted { result: recorded, .. }) =>
                prop_assert_eq!(&result, recorded),
            (ChildResolution::Failed { failure },
                HistoryEventKind::ChildWorkflowExecutionFailed { failure: recorded, .. }) =>
                prop_assert_eq!(&failure, recorded),
            (ChildResolution::Canceled, HistoryEventKind::ChildWorkflowExecutionCanceled { .. })
            | (ChildResolution::Terminated, HistoryEventKind::ChildWorkflowExecutionTerminated { .. })
            | (ChildResolution::TimedOut, HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }) => {}
            (outcome, kind) => prop_assert!(false, "unexpected event {kind:?} for {outcome:?}"),
        }
        prop_assert!(!transition.next_state.children.contains_key(&10));
        assert_child_task_coalescing(&state, &transition);
    }

    #[test]
    fn property_44_signal_external_workflow_happy_path(
        target_workflow_id in arb_small_string(),
        signal_name in arb_small_string(),
        input in arb_payloads(),
    ) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 32, Some(15), 1);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(32),
                    started_event_id: 15,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::SignalExternalWorkflowExecution {
                    child_workflow_only: false,
                    target_namespace_id: state.namespace_id,
                    target_namespace: None,
                    target_workflow_id: WorkflowId(target_workflow_id.clone()),
                    target_run_id: Some(RunId::new()),
                    signal_name: signal_name.clone(),
                    input,
                    header: None,
                    control: "ctl".into(),
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        let pending = transition.next_state.pending_external_signals.values().next().unwrap();
        prop_assert_eq!(&pending.target_workflow_id, &WorkflowId(target_workflow_id));
        prop_assert_eq!(&pending.signal_name, &signal_name);
        prop_assert_eq!(transition.dispatch_ops.iter().any(|op| matches!(op, DispatchOp::SignalExternalWorkflow { .. })), true);
    }

    // Feature: external-command-namespace-default, Property 1: An empty namespace
    // means the workflow's own
    #[test]
    fn property_external_command_namespace_defaults_to_the_workflows_own(
        target_workflow_id in arb_small_string(),
        named in proptest::option::of(arb_small_string()),
        cancel in any::<bool>(),
    ) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 32, Some(15), 1);
        // The edge maps a named namespace to its id, and an empty one to the nil id.
        let (target_namespace_id, target_namespace) = match &named {
            Some(name) => (NamespaceId::new(), Some(name.clone())),
            None => (NamespaceId(Default::default()), None),
        };
        let expected = if named.is_some() { target_namespace_id } else { state.namespace_id };
        let command = if cancel {
            WorkflowCommand::RequestCancelExternalWorkflowExecution {
                reason: String::new(),
                child_workflow_only: false,
                target_namespace_id,
                target_namespace: target_namespace.clone(),
                target_workflow_id: WorkflowId(target_workflow_id),
                target_run_id: None,
                control: String::new(),
            }
        } else {
            WorkflowCommand::SignalExternalWorkflowExecution {
                child_workflow_only: false,
                target_namespace_id,
                target_namespace: target_namespace.clone(),
                target_workflow_id: WorkflowId(target_workflow_id),
                target_run_id: None,
                signal_name: "sig".into(),
                input: Payloads::default(),
                header: None,
                control: String::new(),
            }
        };
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(32),
                    started_event_id: 15,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![command],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        // The initiated event records the command's namespace as given.
        let initiated = transition.history_events.iter().find_map(|event| match &event.kind {
            HistoryEventKind::SignalExternalWorkflowExecutionInitiated { namespace_id, namespace, .. }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated { namespace_id, namespace, .. } => {
                Some((*namespace_id, namespace.clone()))
            }
            _ => None,
        });
        prop_assert_eq!(initiated, Some((expected, target_namespace)));
        // The pending request and the delivery use the same id.
        let (pending_id, delivered) = if cancel {
            let pending = transition.next_state.pending_external_cancels.values().next().unwrap();
            let delivered = transition.dispatch_ops.iter().any(|op| matches!(
                op,
                DispatchOp::RequestCancelExternalWorkflow { namespace_id, .. } if *namespace_id == expected
            ));
            (pending.target_namespace_id, delivered)
        } else {
            let pending = transition.next_state.pending_external_signals.values().next().unwrap();
            let delivered = transition.dispatch_ops.iter().any(|op| matches!(
                op,
                DispatchOp::SignalExternalWorkflow { namespace_id, .. } if *namespace_id == expected
            ));
            (pending.target_namespace_id, delivered)
        };
        prop_assert_eq!(pending_id, expected);
        prop_assert!(delivered, "no delivery to {:?}", expected);
    }

    // Feature: external-command-namespace-default, Property 2: A resolving event
    // names the target namespace
    #[test]
    fn property_a_resolving_event_names_the_target_namespace(
        command_namespace in proptest::option::of(arb_small_string()),
        looked_up in proptest::option::of(arb_small_string()),
        signal_result in arb_external_signal_result(),
        cancel_result in arb_external_cancel_result(),
    ) {
        let now = fixed_now();
        let mut state =
            with_pending_external_cancel(with_pending_external_signal(make_open_state(now), 60), 61);
        state.pending_external_signals.get_mut(&60).unwrap().target_namespace =
            command_namespace.clone();
        state.pending_external_cancels.get_mut(&61).unwrap().target_namespace =
            command_namespace.clone();
        // The command's name when it gave one; otherwise the looked-up one.
        let expected = command_namespace.or(looked_up.clone());

        let signal = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::ExternalSignalResolved(ExternalSignalResolvedRequest {
                initiated_event_id: 60,
                result: signal_result,
                target_namespace: looked_up.clone(),
                now,
            }),
        ).unwrap();
        match &signal.history_events[0].kind {
            HistoryEventKind::ExternalWorkflowExecutionSignaled { namespace_id, namespace, .. }
            | HistoryEventKind::SignalExternalWorkflowExecutionFailed { namespace_id, namespace, .. } => {
                prop_assert_eq!(*namespace_id, state.namespace_id);
                prop_assert_eq!(namespace, &expected);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let cancel = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::ExternalCancelResolved(ExternalCancelResolvedRequest {
                initiated_event_id: 61,
                result: cancel_result,
                target_namespace: looked_up,
                now,
            }),
        ).unwrap();
        match &cancel.history_events[0].kind {
            HistoryEventKind::ExternalWorkflowExecutionCancelRequested { namespace_id, namespace, .. }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { namespace_id, namespace, .. } => {
                prop_assert_eq!(*namespace_id, state.namespace_id);
                prop_assert_eq!(namespace, &expected);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn property_46_external_signal_resolved_event_and_removal(result in arb_external_signal_result()) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(with_pending_external_signal(make_open_state(now), 60)),
            Command::ExternalSignalResolved(ExternalSignalResolvedRequest {
                target_namespace: None,
                initiated_event_id: 60,
                result: result.clone(),
                now,
            }),
        ).unwrap();

        match (&transition.history_events[0].kind, result) {
            (HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }, ExternalSignalResult::Signaled) => {}
            (HistoryEventKind::SignalExternalWorkflowExecutionFailed { cause, .. }, ExternalSignalResult::Failed { cause: expected }) => {
                prop_assert_eq!(cause, &expected);
            }
            other => panic!("unexpected event/result pair: {other:?}"),
        }
        prop_assert!(transition.next_state.pending_external_signals.is_empty());
    }

    #[test]
    fn property_47_external_cancel_resolved_event_and_removal(result in arb_external_cancel_result()) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(with_pending_external_cancel(make_open_state(now), 61)),
            Command::ExternalCancelResolved(ExternalCancelResolvedRequest {
                target_namespace: None,
                initiated_event_id: 61,
                result: result.clone(),
                now,
            }),
        ).unwrap();

        match (&transition.history_events[0].kind, result) {
            (HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. }, ExternalCancelResult::CancelRequested) => {}
            (HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { cause, .. }, ExternalCancelResult::Failed { cause: expected }) => {
                prop_assert_eq!(cause, &expected);
            }
            other => panic!("unexpected event/result pair: {other:?}"),
        }
        prop_assert!(transition.next_state.pending_external_cancels.is_empty());
    }

    #[test]
    fn property_50_no_dedup_for_resolution(
        signal_result in arb_external_signal_result(),
        cancel_result in arb_external_cancel_result(),
    ) {
        let now = fixed_now();
        let signal_transition = kernel().apply(
            LoadedRun::Existing(with_pending_external_signal(make_open_state(now), 70)),
            Command::ExternalSignalResolved(ExternalSignalResolvedRequest {
                target_namespace: None,
                initiated_event_id: 70,
                result: signal_result,
                now,
            }),
        ).unwrap();
        prop_assert!(signal_transition.request_dedupe_ops.is_empty());

        let cancel_transition = kernel().apply(
            LoadedRun::Existing(with_pending_external_cancel(make_open_state(now), 71)),
            Command::ExternalCancelResolved(ExternalCancelResolvedRequest {
                target_namespace: None,
                initiated_event_id: 71,
                result: cancel_result,
                now,
            }),
        ).unwrap();
        prop_assert!(cancel_transition.request_dedupe_ops.is_empty());
    }
}

// Feature: kernel-child-workflows, Property 10: Only a confirmed child has a run to cancel or terminate.
#[test]
fn property_42_parent_close_policy_all_paths() {
    let now = fixed_now();
    for policy in [
        ParentClosePolicy::Terminate,
        ParentClosePolicy::RequestCancel,
        ParentClosePolicy::Abandon,
    ] {
        let state = with_child(
            with_child(make_open_state(now), "child-1", 10, policy, true),
            "unstarted",
            12,
            policy,
            false,
        );
        let direct_close = |command| {
            kernel()
                .apply(LoadedRun::Existing(state.clone()), command)
                .unwrap()
        };

        let wf_close = |command| {
            let started = with_pending_wft(state.clone(), 31, Some(14), 1);
            kernel()
                .apply(
                    LoadedRun::Existing(started.clone()),
                    Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                        client_discards_speculative_with_events: false,
                        token: WorkflowTaskToken {
                            run_key: started.run_key,
                            logical_seq: LogicalTaskSeq(31),
                            started_event_id: 14,
                            attempt: 1,
                            shard_epoch: ShardEpoch::ZERO,
                        },
                        identity: WorkerIdentity("worker".into()),
                        sdk_metadata: None,
                        metering_metadata: None,
                        worker_version: None,
                        versioning_behavior: VersioningBehavior::Unspecified,
                        deployment_version: None,
                        worker_deployment_name: None,
                        sticky: None,
                        commands: vec![command],
                        eager_activities: Default::default(),
                        inline_workflow_task: None,
                        heartbeat: Default::default(),
                        force_new_workflow_task: false,
                        limits: Default::default(),
                        delivered_update_ids: Vec::new(),
                        request: tokeira_types::RequestContext::unattributed(
                            time::OffsetDateTime::UNIX_EPOCH,
                        ),
                        now,
                        command_annotations: Default::default(),
                        command_sizes: Vec::new(),
                    }),
                )
                .unwrap()
        };

        let transitions = vec![
            direct_close(Command::Terminate(TerminateRequest {
                first_execution_run_id: None,
                reason: "reason".into(),
                details: None,
                identity: "tester".into(),
                links: Vec::new(),
                request: request_context("term", now),
                now,
            })),
            direct_close(Command::WorkflowExecutionTimedOut(
                WorkflowExecutionTimedOutRequest {
                    timeout_type: WorkflowTimeoutType::RunTimeout,
                    retry_state: RetryState::Timeout,
                    new_execution_run_id: None,
                    now,
                },
            )),
            wf_close(WorkflowCommand::CompleteWorkflow {
                result: payloads("done"),
            }),
            wf_close(WorkflowCommand::FailWorkflow {
                failure: payload("fail"),
            }),
            wf_close(WorkflowCommand::CancelWorkflow { details: None }),
            wf_close(WorkflowCommand::ContinueAsNew {
                inherit_build_id: false,
                header: None,
                new_run_id: RunId::new(),
                workflow_type: WorkflowType("next".into()),
                task_queue: TaskQueueName("queue".into()),
                input: payloads("input"),
                memo: memo_with("memo"),
                search_attributes: search_attrs_with("search"),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: default_workflow_task_timeout(),
                retry_policy: None,
                initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
                successor_versioning_info: None,
            }),
        ];

        let id = WorkflowId("child-1".into());
        let run = state.children[&10].child_run_id.unwrap();
        for transition in transitions {
            assert!(transition.next_state.children.is_empty());
            let rows = transition
                .next_state
                .closed_children_for_describe
                .as_ref()
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(
                (rows[0].initiated_event_id, rows[0].run_id),
                (10, Some(run))
            );
            assert_eq!((rows[1].initiated_event_id, rows[1].run_id), (12, None));
            assert!(rows.iter().all(|row| row.parent_close_policy == policy));
            let actions: Vec<_> = transition
                .dispatch_ops
                .iter()
                .filter_map(|op| match op {
                    DispatchOp::TerminateChild {
                        child_workflow_id,
                        child_run_id,
                        ..
                    } => Some((
                        ParentClosePolicy::Terminate,
                        child_workflow_id,
                        *child_run_id,
                    )),
                    DispatchOp::CancelChild {
                        child_workflow_id,
                        child_run_id,
                        ..
                    } => Some((
                        ParentClosePolicy::RequestCancel,
                        child_workflow_id,
                        *child_run_id,
                    )),
                    _ => None,
                })
                .collect();
            match policy {
                ParentClosePolicy::Abandon => assert!(actions.is_empty()),
                _ => assert_eq!(actions, [(policy, &id, run)]),
            }
        }
    }
}

proptest! {
    #[test]
    fn property_53_update_acceptance(req in arb_update_request(fixed_now())) {
        let transition = kernel().apply(
            LoadedRun::Existing(make_open_state(fixed_now())),
            Command::Update(req.clone()),
        ).unwrap();

        prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
        // apply_update no longer emits UpdateAccepted — it only
        // tracks the update as admitted and schedules a WFT.
        prop_assert!(transition.next_state.admitted_updates.contains(&req.update_id));
        prop_assert!(!transition.next_state.pending_updates.contains_key(&req.update_id));
        // Feature: speculative-wft, Property P1 — with no pending WFT the
        // delivery task is SPECULATIVE: no events persist and the ids are
        // virtual (updateworkflow/api.go:171-186 @ v1.31.0).
        prop_assert!(transition.history_events.is_empty());
        let pending = transition.next_state.pending_workflow_task.as_ref().unwrap();
        prop_assert_eq!(pending.task_type, tokeira_kernel::WorkflowTaskType::Speculative);
        prop_assert_eq!(pending.scheduled_event_id, transition.next_state.last_event_id + 1);
    }

    #[test]
    fn property_54_update_wft_coalescing(req in arb_update_request(fixed_now()), with_wft in any::<bool>()) {
        let now = fixed_now();
        let state = if with_wft {
            with_pending_wft(make_open_state(now), 59, None, 0)
        } else {
            make_open_state(now)
        };
        let transition = kernel().apply(LoadedRun::Existing(state), Command::Update(req)).unwrap();
        let enqueued = transition.dispatch_ops.iter().filter(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. })).count();
        if with_wft {
            prop_assert_eq!(enqueued, 0);
        } else {
            prop_assert_eq!(enqueued, 1);
        }
    }

    #[test]
    fn property_55_update_completion_and_rejection_remove_pending(
        completed_cmd in arb_update_completed_command(),
        rejected_cmd in arb_update_rejected_command(),
    ) {
        let now = fixed_now();
        let update_id = match &completed_cmd {
            WorkflowCommand::UpdateCompleted { update_id, .. } => update_id.clone(),
            _ => unreachable!(),
        };
        let started = with_pending_wft(with_pending_update(make_open_state(now), &update_id), 60, Some(20), 1);
        let token = WorkflowTaskToken {
            run_key: started.run_key,
            logical_seq: LogicalTaskSeq(60),
            started_event_id: 20,
            attempt: 1,
            shard_epoch: ShardEpoch::ZERO,
        };

        let completed = kernel().apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: token.clone(),
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![completed_cmd],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert!(!completed.next_state.pending_updates.contains_key(&update_id));

        let rejected_update_id = match &rejected_cmd {
            WorkflowCommand::UpdateRejected { update_id, .. } => update_id.clone(),
            _ => unreachable!(),
        };
        let started = with_pending_wft(with_pending_update(make_open_state(now), &rejected_update_id), 60, Some(20), 1);
        let rejected = kernel().apply(
            LoadedRun::Existing(started),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token,
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![rejected_cmd],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert!(!rejected.next_state.pending_updates.contains_key(&rejected_update_id));
    }

    #[test]
    fn property_56_protocol_message_bodies(
        input in arb_payloads(),
        result in arb_payloads(),
        failure in arb_failure_payload(),
    ) {
        let now = fixed_now();
        let base = with_pending_wft(make_open_state(now), 61, Some(21), 1);
        let accepted = kernel().apply(
            LoadedRun::Existing(base.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: base.run_key,
                    logical_seq: LogicalTaskSeq(61),
                    started_event_id: 21,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-1".into(),
                    body: UpdateProtocolBody::Accepted { accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new("update-1".to_string(), "handler".to_string(), input)), update_id: "update-1".into(), sequencing_event_id: 1 },
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert!(accepted.next_state.pending_updates.contains_key("update-1"));

        let started = with_pending_wft(with_pending_update(make_open_state(now), "update-1"), 62, Some(22), 1);
        let completed = kernel().apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: started.run_key,
                    logical_seq: LogicalTaskSeq(62),
                    started_event_id: 22,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-2".into(),
                    body: UpdateProtocolBody::Completed { update_id: "update-1".into(), result, failure: None, identity: String::new(), meta_update_id: Some("update-1".into()) },
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert!(!completed.next_state.pending_updates.contains_key("update-1"));

        let mut started = with_pending_wft(make_open_state(now), 63, Some(23), 1);
        started.admitted_updates.insert("update-1".into());
        let rejected = kernel().apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: started.run_key,
                    logical_seq: LogicalTaskSeq(63),
                    started_event_id: 23,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-3".into(),
                    body: UpdateProtocolBody::Rejected {
                        update_id: "update-1".into(),
                        failure,
                        has_request: true,
                    },
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert!(!rejected.next_state.admitted_updates.contains("update-1"));
    }
}

#[test]
fn property_57_close_clears_pending_updates() {
    let now = fixed_now();
    let direct_close = |command| {
        kernel()
            .apply(
                LoadedRun::Existing(with_pending_update(make_open_state(now), "update-1")),
                command,
            )
            .unwrap()
    };

    let wf_close = |command| {
        let started = with_pending_wft(
            with_pending_update(make_open_state(now), "update-1"),
            64,
            Some(24),
            1,
        );
        kernel()
            .apply(
                LoadedRun::Existing(started.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key: started.run_key,
                        logical_seq: LogicalTaskSeq(64),
                        started_event_id: 24,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: vec![command],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            )
            .unwrap()
    };

    let transitions = vec![
        direct_close(Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "reason".into(),
            details: None,
            identity: "tester".into(),
            links: Vec::new(),
            request: request_context("term", now),
            now,
        })),
        direct_close(Command::WorkflowExecutionTimedOut(
            WorkflowExecutionTimedOutRequest {
                timeout_type: WorkflowTimeoutType::RunTimeout,
                retry_state: RetryState::Timeout,
                new_execution_run_id: None,
                now,
            },
        )),
        wf_close(WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        }),
        wf_close(WorkflowCommand::FailWorkflow {
            failure: payload("fail"),
        }),
        wf_close(WorkflowCommand::CancelWorkflow { details: None }),
        wf_close(WorkflowCommand::ContinueAsNew {
            inherit_build_id: false,
            header: None,
            new_run_id: RunId::new(),
            workflow_type: WorkflowType("next".into()),
            task_queue: TaskQueueName("queue".into()),
            input: payloads("input"),
            memo: memo_with("memo"),
            search_attributes: search_attrs_with("search"),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: default_workflow_task_timeout(),
            retry_policy: None,
            initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
            successor_versioning_info: None,
        }),
    ];

    for transition in transitions {
        assert!(transition.next_state.pending_updates.is_empty());
    }
}

proptest! {
    #[test]
    fn property_58_record_marker_event_field_pass_through(cmd in arb_record_marker_command()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 80, Some(30), 1);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(80),
                    started_event_id: 30,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![cmd.clone()],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        let marker = transition.history_events.iter().find_map(|event| match &event.kind {
            HistoryEventKind::MarkerRecorded { marker_name, details, failure, header, .. } => {
                Some((marker_name.clone(), details.clone(), failure.clone(), header.clone()))
            }
            _ => None,
        }).unwrap();

        match cmd {
            WorkflowCommand::RecordMarker { marker_name, details, failure, header } => {
                prop_assert_eq!(marker.0, marker_name);
                prop_assert_eq!(marker.1, details);
                prop_assert_eq!(marker.2, failure);
                prop_assert_eq!(marker.3, header);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn property_59_record_marker_is_pure_event_emission(cmd in arb_record_marker_command()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 81, Some(31), 1);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(81),
                    started_event_id: 31,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![cmd],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        prop_assert_eq!(transition.dispatch_ops.len(), 0);
        prop_assert_eq!(transition.request_dedupe_ops.len(), 0);
        prop_assert!(transition.next_state.is_open());
        prop_assert_eq!(&transition.next_state.memo, &state.memo);
        prop_assert_eq!(&transition.next_state.search_attributes, &state.search_attributes);
        prop_assert_eq!(&transition.next_state.activities, &state.activities);
        prop_assert_eq!(&transition.next_state.timers, &state.timers);
        prop_assert_eq!(&transition.next_state.children, &state.children);
        prop_assert_eq!(
            &transition.next_state.pending_external_signals,
            &state.pending_external_signals
        );
        prop_assert_eq!(
            &transition.next_state.pending_external_cancels,
            &state.pending_external_cancels
        );
        prop_assert_eq!(&transition.next_state.pending_updates, &state.pending_updates);
        prop_assert_eq!(
            transition.next_state.versioning_override().cloned(),
            state.versioning_override().cloned()
        );
        prop_assert_eq!(
            &transition.next_state.completion_callbacks,
            &state.completion_callbacks
        );
    }

    #[test]
    fn property_60_update_execution_options_event_and_dedup(
        before in arb_options(),
        req in arb_update_execution_options_request(fixed_now()),
    ) {
        let now = fixed_now();
        let (_, named_override, named_priority) = model_options_update(&before, &req);
        let transition = kernel().apply(
            LoadedRun::Existing(with_options(make_open_state(now), before)),
            Command::UpdateExecutionOptions(req.clone()),
        ).unwrap();

        prop_assert!(transition.request_dedupe_ops.is_empty());

        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity,
                versioning_override,
                completion_callbacks,
                attached_completion_callbacks,
                attached_links,
                attached_request_id,
                priority,
            } => {
                prop_assert_eq!(identity, req.request.caller_identity.as_deref().unwrap_or_default());
                prop_assert_eq!(versioning_override, &named_override);
                prop_assert_eq!(
                    completion_callbacks,
                    &stamp_callback_field_change(&req.completion_callbacks, req.now)
                );
                prop_assert_eq!(
                    attached_completion_callbacks,
                    &stamp_callbacks(req.attached_completion_callbacks.clone(), req.now)
                );
                prop_assert_eq!(attached_links, &req.attached_links);
                prop_assert_eq!(attached_request_id, &req.attached_request_id);
                prop_assert_eq!(priority, &named_priority);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 40: a start attaches unless a start or an
    // update has given the run its ID
    #[test]
    fn attachment_is_a_repeat_only_of_a_start_or_an_update(
        mut req in arb_update_execution_options_request(fixed_now()),
        holder in prop::option::of(prop::sample::select(vec![
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
        ])),
        buffered in any::<bool>(),
        full in any::<bool>(),
    ) {
        let mut state = make_open_state(fixed_now());
        let id = req.attached_request_id.clone().expect("the generator attaches an ID");
        if let Some(event_type) = holder {
            state.request_id_infos.insert(id.clone(), tokeira_kernel::RequestIdInfo {
                event_id: if buffered { 0 } else { state.last_event_id },
                event_type,
                buffered,
            });
        }
        // The first attachment can have used the last place for a callback.
        if full {
            state.completion_callbacks = vec![completion_callback()];
        }
        req.completion_callbacks = FieldChange::Unchanged;
        req.attached_completion_callbacks = vec![completion_callback()];
        req.completion_callback_limit = Some(1);
        let repeat = holder.is_some_and(|event_type| {
            event_type != tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED
        });

        let result = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::UpdateExecutionOptions(req),
        );
        if repeat {
            let transition = result.unwrap();
            prop_assert!(transition.is_noop());
            prop_assert_eq!(transition.next_state, state);
        } else if full {
            prop_assert_eq!(
                result.unwrap_err(),
                Reject::CompletionCallbackLimitExceeded { limit: 1, existing: 1 }
            );
        } else {
            let transition = result.unwrap();
            prop_assert_eq!(transition.history_events.len(), 1);
            prop_assert_eq!(transition.next_state.completion_callbacks.len(), 1);
            prop_assert_eq!(
                transition.next_state.request_id_infos[&id].event_type,
                tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
            );
        }
    }

    #[test]
    fn property_61_update_execution_options_state_mutation(
        before in arb_options(),
        req in arb_update_execution_options_request(fixed_now()),
        callback_count in 0usize..3usize,
    ) {
        let now = fixed_now();
        let base = with_options(
            with_execution_options(make_open_state(now), callback_count),
            before.clone(),
        );
        let transition = kernel().apply(
            LoadedRun::Existing(base.clone()),
            Command::UpdateExecutionOptions(req.clone()),
        ).unwrap();

        let ((expected_override, expected_priority), ..) = model_options_update(&before, &req);
        let expected_completion_callbacks = match req.completion_callbacks {
            FieldChange::Unchanged => base.completion_callbacks,
            FieldChange::Set(completion_callbacks) => stamp_callbacks(completion_callbacks, req.now),
            FieldChange::Clear => Vec::new(),
        };
        let expected_completion_callbacks = expected_completion_callbacks
            .into_iter()
            .chain(stamp_callbacks(req.attached_completion_callbacks, req.now))
            .collect::<Vec<_>>();

        prop_assert_eq!(transition.next_state.versioning_override().cloned(), expected_override);
        prop_assert_eq!(&transition.next_state.priority, &expected_priority);
        prop_assert_eq!(transition.next_state.completion_callbacks, expected_completion_callbacks);
    }

    #[test]
    fn property_62_update_execution_options_does_not_schedule_wft_or_close(
        before in arb_options(),
        req in arb_update_execution_options_request(fixed_now()),
        with_pending in any::<bool>(),
    ) {
        let now = fixed_now();
        // Naming both options in the event moves the waiting task only when one of them
        // changes: v1.32.0 leaves the task of an equal override in place
        // (service/history/workflow/mutable_state_impl.go:6038-6075 @ v1.32.0).
        let options_changed = model_options_update(&before, &req).0 != before;
        let state = with_options(make_open_state(now), before);
        let state = if with_pending {
            with_pending_wft(state, 82, None, 0)
        } else {
            state
        };
        let pending = state.pending_workflow_task.clone();
        let transition = kernel().apply(
            LoadedRun::Existing(state),
            Command::UpdateExecutionOptions(req),
        ).unwrap();

        let deliveries = transition.dispatch_ops.iter().filter_map(|op| match op {
            DispatchOp::EnqueueWorkflowTask { logical_seq, .. } => Some(*logical_seq),
            _ => None,
        }).collect::<Vec<_>>();
        let mut expected = pending;
        if let Some(task) = &mut expected && options_changed {
            prop_assert_eq!(deliveries.len(), 1);
            prop_assert_ne!(task.logical_seq, deliveries[0]);
            task.logical_seq = deliveries[0];
        } else {
            prop_assert!(deliveries.is_empty());
        }
        prop_assert_eq!(transition.next_state.pending_workflow_task, expected);
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Running);
    }

    // Feature: on-conflict-callback-limit, Property 1: append-only callback
    // attachments succeed exactly when the authoritative post-append total is
    // within the runtime-resolved limit.
    #[test]
    fn property_on_conflict_callback_limit_is_atomic(
        existing in 0usize..8,
        attached in 1usize..8,
        limit in 0usize..12,
    ) {
        let now = fixed_now();
        let state = with_execution_options(make_open_state(now), existing);
        let command = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
            versioning_override: VersioningOverrideChange::Unchanged,
            completion_callbacks: FieldChange::Unchanged,
            attached_completion_callbacks: vec![completion_callback(); attached],
            attached_links: Vec::new(),
            attached_request_id: None,
            request: request_context("callback-limit", now),
            now,
            priority: FieldChange::Unchanged,
            completion_callback_limit: Some(limit),
        });

        let result = kernel().apply(LoadedRun::Existing(state), command);
        if existing + attached > limit {
            let reject = result.unwrap_err();
            prop_assert_eq!(
                reject,
                Reject::CompletionCallbackLimitExceeded { limit, existing }
            );
        } else {
            let transition = result.unwrap();
            prop_assert_eq!(
                transition.next_state.completion_callbacks.len(),
                existing + attached
            );
            prop_assert_eq!(transition.history_events.len(), 1);
        }
    }

    // Feature: api-conformance-workflow-options, Property 4
    #[test]
    fn property_63_implied_pin_resolves_from_the_serialized_state(
        deployment_name in arb_small_string(),
        build_id in arb_small_string(),
        pinned_before_update in any::<bool>(),
        older_fields in any::<bool>(),
        already_overridden in any::<bool>(),
    ) {
        let now = fixed_now();
        let version = WorkerDeploymentVersionRef { deployment_name, build_id };
        let mut state = make_open_state(now);
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: if pinned_before_update {
                VersioningBehavior::Pinned
            } else {
                VersioningBehavior::AutoUpgrade
            },
            deployment_version: Some(version.clone()),
            ..WorkflowVersioningInfo::default()
        });
        // The pin that the update asks for is already in place, so only the older
        // fields write an event for it.
        let equal = pinned_before_update && already_overridden;
        if equal {
            state.set_versioning_override(Some(VersioningOverride::Pinned {
                version: version.clone(),
            }));
        }
        let command = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
            versioning_override: if older_fields {
                VersioningOverrideChange::SetImpliedPinnedAndRecord
            } else {
                VersioningOverrideChange::SetImpliedPinned
            },
            completion_callbacks: FieldChange::Unchanged,
            attached_completion_callbacks: Vec::new(),
            attached_links: Vec::new(),
            attached_request_id: None,
            request: request_context("implied", now),
            now,
            priority: FieldChange::Unchanged,
            completion_callback_limit: None,
        });

        if pinned_before_update {
            let transition = kernel()
                .apply(LoadedRun::Existing(state), command)
                .unwrap();
            let expected = VersioningOverride::Pinned { version };
            prop_assert_eq!(transition.next_state.versioning_override(), Some(&expected));
            if equal && !older_fields {
                prop_assert!(transition.is_noop());
                return Ok(());
            }
            let event_records_concrete_pin = matches!(
                &transition.history_events[0].kind,
                HistoryEventKind::WorkflowExecutionOptionsUpdated {
                    versioning_override: FieldChange::Set(actual),
                    ..
                } if actual == &expected
            );
            prop_assert!(event_records_concrete_pin);
        } else {
            let before = state.clone();
            let reject = kernel()
                .apply(LoadedRun::Existing(state), command)
                .unwrap_err();
            prop_assert!(matches!(reject, Reject::InvalidVersioningOverride(_)));
            prop_assert_eq!(before.versioning_override(), None);
        }
    }

    // Feature: api-conformance-workflow-options, Property 5
    #[test]
    fn property_64_equal_execution_options_write_only_for_the_older_fields(
        options in arb_options(),
        names_override in any::<bool>(),
        names_priority in any::<bool>(),
        older_fields in any::<bool>(),
    ) {
        let now = fixed_now();
        let recorded = names_override && older_fields && options.0.is_some();
        let change = match &options.0 {
            _ if !names_override => VersioningOverrideChange::Unchanged,
            Some(value) if older_fields => VersioningOverrideChange::SetAndRecord(value.clone()),
            Some(value) => VersioningOverrideChange::Set(value.clone()),
            None => VersioningOverrideChange::Clear,
        };
        let priority = match &options.1 {
            _ if !names_priority => FieldChange::Unchanged,
            Some(value) => FieldChange::Set(PriorityPatch {
                priority_key: Some(value.priority_key),
                fairness_key: Some(value.fairness_key.clone()),
                fairness_weight: Some(value.fairness_weight),
            }),
            None => FieldChange::Clear,
        };
        let state = with_options(make_open_state(now), options);
        let before = state.clone();
        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                    versioning_override: change,
                    completion_callbacks: FieldChange::Unchanged,
                    attached_completion_callbacks: Vec::new(),
                    attached_links: Vec::new(),
                    attached_request_id: None,
                    request: request_context("noop", now),
                    now,
                    priority,
                    completion_callback_limit: None,
                }),
            )
            .unwrap();

        prop_assert_eq!(transition.is_noop(), !recorded);
        prop_assert_eq!(transition.history_events.len(), usize::from(recorded));
        prop_assert_eq!(
            transition.next_state.versioning_override(),
            before.versioning_override()
        );
        prop_assert_eq!(&transition.next_state.priority, &before.priority);
        if !recorded {
            prop_assert_eq!(transition.next_state, before);
        }
    }
}

#[test]
fn property_63_close_preserves_execution_options() {
    let now = fixed_now();
    let direct_close = |command| {
        kernel()
            .apply(
                LoadedRun::Existing(with_execution_options(make_open_state(now), 2)),
                command,
            )
            .unwrap()
    };

    let wf_close = |command| {
        let mut started = with_pending_wft(
            with_execution_options(make_open_state(now), 2),
            83,
            Some(32),
            1,
        );
        // This property compares terminal worker-close behavior. A retry
        // policy without the runtime's evaluated continuation is an
        // unreachable production input and conservatively remains in-progress.
        started.retry_policy = None;
        kernel()
            .apply(
                LoadedRun::Existing(started.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key: started.run_key,
                        logical_seq: LogicalTaskSeq(83),
                        started_event_id: 32,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: vec![command],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            )
            .unwrap()
    };

    let transitions = vec![
        (
            direct_close(Command::Terminate(TerminateRequest {
                first_execution_run_id: None,
                reason: "reason".into(),
                details: None,
                identity: "tester".into(),
                links: Vec::new(),
                request: request_context("term-options", now),
                now,
            })),
            true,
        ),
        (
            direct_close(Command::WorkflowExecutionTimedOut(
                WorkflowExecutionTimedOutRequest {
                    timeout_type: WorkflowTimeoutType::RunTimeout,
                    retry_state: RetryState::Timeout,
                    new_execution_run_id: None,
                    now,
                },
            )),
            true,
        ),
        (
            wf_close(WorkflowCommand::CompleteWorkflow {
                result: payloads("done"),
            }),
            true,
        ),
        (
            wf_close(WorkflowCommand::FailWorkflow {
                failure: payload("fail"),
            }),
            true,
        ),
        (
            wf_close(WorkflowCommand::CancelWorkflow { details: None }),
            true,
        ),
        (
            wf_close(WorkflowCommand::ContinueAsNew {
                inherit_build_id: false,
                header: None,
                new_run_id: RunId::new(),
                workflow_type: WorkflowType("next".into()),
                task_queue: TaskQueueName("queue".into()),
                input: payloads("input"),
                memo: memo_with("memo"),
                search_attributes: search_attrs_with("search"),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: default_workflow_task_timeout(),
                retry_policy: None,
                initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
                successor_versioning_info: None,
            }),
            false,
        ),
    ];

    for (transition, callback_scheduled) in transitions {
        assert_eq!(
            transition.next_state.versioning_override().cloned(),
            Some(VersioningOverride::AutoUpgrade)
        );
        let mut expected_callback = completion_callback();
        if callback_scheduled {
            expected_callback.state = CallbackState::Scheduled;
        }
        assert_eq!(
            transition.next_state.completion_callbacks,
            vec![expected_callback.clone(), expected_callback]
        );
        assert_eq!(
            transition
                .dispatch_ops
                .iter()
                .filter(|op| matches!(op, DispatchOp::DispatchCompletionCallback { .. }))
                .count(),
            if callback_scheduled { 2 } else { 0 }
        );
    }
}

// ---- nexus-async-completion Wave 1 property helpers (P2, P4) ----

/// One terminal close mechanism, paired with the `CallbackCompletionOutcome`
/// variant the kernel must derive for it (mirrors `GetNexusCompletion @ v1.31.0`).
#[derive(Clone, Debug)]
enum CloseKind {
    Completed(Vec<u8>),
    Failed(Vec<u8>),
    Canceled,
    Terminated,
    TimedOut,
}

/// A close that ends only the current run while the workflow chain continues.
#[derive(Clone, Debug)]
enum ContinuationCloseKind {
    ContinuedAsNew,
    RetryFailure,
    RetryTimeout,
}

fn arb_continuation_close_kind() -> impl Strategy<Value = ContinuationCloseKind> {
    prop_oneof![
        Just(ContinuationCloseKind::ContinuedAsNew),
        Just(ContinuationCloseKind::RetryFailure),
        Just(ContinuationCloseKind::RetryTimeout),
    ]
}

fn arb_close_kind() -> impl Strategy<Value = CloseKind> {
    prop_oneof![
        prop::collection::vec(any::<u8>(), 0..16).prop_map(CloseKind::Completed),
        prop::collection::vec(any::<u8>(), 0..16).prop_map(CloseKind::Failed),
        Just(CloseKind::Canceled),
        Just(CloseKind::Terminated),
        Just(CloseKind::TimedOut),
    ]
}

/// Drive an open run carrying a single Standby `WorkflowClosed` completion callback
/// to the terminal state described by `kind`, returning the resulting transition.
fn drive_close(kind: &CloseKind, now: OffsetDateTime) -> Transition {
    let mut state = with_pending_wft(make_open_state(now), 90, Some(40), 1);
    if matches!(kind, CloseKind::Failed(_)) {
        // The terminal-failure property must not exercise the retry-in-progress
        // branch; continuation failure is covered separately by Property 10.
        state.retry_policy = None;
    }
    let mut callback = completion_callback();
    callback.registration_time = Some(now);
    state.completion_callbacks = vec![callback];

    let token = WorkflowTaskToken {
        run_key: state.run_key,
        logical_seq: LogicalTaskSeq(90),
        started_event_id: 40,
        attempt: 1,
        shard_epoch: ShardEpoch::ZERO,
    };
    let wft = |commands: Vec<WorkflowCommand>| {
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token,
            identity: WorkerIdentity("worker".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands,
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now,
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
    };
    let command = match kind {
        CloseKind::Completed(bytes) => wft(vec![WorkflowCommand::CompleteWorkflow {
            result: Payloads(vec![Payload::new(bytes.clone())]),
        }]),
        CloseKind::Failed(bytes) => wft(vec![WorkflowCommand::FailWorkflow {
            failure: Payload::new(bytes.clone()),
        }]),
        CloseKind::Canceled => wft(vec![WorkflowCommand::CancelWorkflow { details: None }]),
        CloseKind::Terminated => Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "terminated".into(),
            details: None,
            identity: "operator".into(),
            links: Vec::new(),
            request: request_context("terminate-req", now),
            now,
        }),
        CloseKind::TimedOut => {
            Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
                timeout_type: WorkflowTimeoutType::RunTimeout,
                retry_state: RetryState::Timeout,
                new_execution_run_id: None,
                now,
            })
        }
    };
    kernel().apply(LoadedRun::Existing(state), command).unwrap()
}

/// All `DispatchCompletionCallback` outcomes carried on a transition.
fn dispatched_outcomes(transition: &Transition) -> Vec<CallbackCompletionOutcome> {
    transition
        .dispatch_ops
        .iter()
        .filter_map(|op| match op {
            DispatchOp::DispatchCompletionCallback { outcome, .. } => Some(outcome.clone()),
            _ => None,
        })
        .collect()
}

/// A closed run carrying a single non-terminal (`start_state`) completion callback,
/// the durable shape a `CompletionCallbackAttempted` targets.
fn closed_state_with_callback(
    start_state: CallbackState,
    start_attempt: u32,
    now: OffsetDateTime,
) -> WorkflowState {
    let mut state = make_open_state(now);
    state.status = ExecutionStatus::Completed;
    state.closed_at = Some(now);
    let mut callback = completion_callback();
    callback.state = start_state;
    callback.attempt = start_attempt;
    callback.registration_time = Some(now);
    state.completion_callbacks = vec![callback];
    state
}

fn arb_attempt_outcome() -> impl Strategy<Value = CallbackAttemptOutcome> {
    prop_oneof![
        Just(CallbackAttemptOutcome::Succeeded),
        (prop::collection::vec(any::<u8>(), 0..16), 1i64..3600).prop_map(|(bytes, secs)| {
            CallbackAttemptOutcome::RetryableFailure {
                failure: Payload::new(bytes),
                next_attempt_at: fixed_now() + Duration::seconds(secs),
            }
        }),
        prop::collection::vec(any::<u8>(), 0..16).prop_map(|bytes| {
            CallbackAttemptOutcome::NonRetryableFailure {
                failure: Payload::new(bytes),
            }
        }),
    ]
}

proptest! {
    /// Feature: nexus-async-completion, Property 10 (exploration).
    /// A continuation close preserves every Standby callback for the successor
    /// and emits no completion dispatch. **Validates: Requirements 2.6, 2.7**
    #[test]
    fn property_p10_continuation_close_preserves_standby_callbacks(
        kind in arb_continuation_close_kind(),
        callback_count in 1usize..5,
    ) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        state.completion_callbacks = (0..callback_count)
            .map(|_| {
                let mut callback = completion_callback();
                callback.registration_time = Some(now);
                callback
            })
            .collect();

        let transition = match kind {
            ContinuationCloseKind::ContinuedAsNew => kernel().apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key: state.run_key,
                        logical_seq: LogicalTaskSeq(30),
                        started_event_id: 13,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: vec![WorkflowCommand::ContinueAsNew {
                        inherit_build_id: false,
                        header: None,
                        new_run_id: RunId::new(),
                        workflow_type: WorkflowType("wf".into()),
                        task_queue: TaskQueueName("queue".into()),
                        input: payloads("can-input"),
                        memo: memo_with("memo"),
                        search_attributes: search_attrs_with("search"),
                        workflow_execution_timeout: None,
                        workflow_run_timeout: None,
                        workflow_task_timeout: default_workflow_task_timeout(),
                        retry_policy: None,
                        initial_versioning_behavior:
                            ContinueAsNewVersioningBehavior::Unspecified,
                        successor_versioning_info: None,
                    }],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            ),
            ContinuationCloseKind::RetryFailure => kernel().apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompletedWithRetry {
                    request: fail_workflow_completion_request(&state),
                    retry_continuation: RetryContinuation::Retry {
                        new_run_id: RunId::new(),
                    },
                },
            ),
            ContinuationCloseKind::RetryTimeout => kernel().apply(
                LoadedRun::Existing(state),
                Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
                    timeout_type: WorkflowTimeoutType::RunTimeout,
                    retry_state: RetryState::InProgress,
                    new_execution_run_id: Some(RunId::new()),
                    now,
                }),
            ),
        }.unwrap();

        prop_assert!(dispatched_outcomes(&transition).is_empty());
        prop_assert_eq!(transition.next_state.completion_callbacks.len(), callback_count);
        prop_assert!(transition
            .next_state
            .completion_callbacks
            .iter()
            .all(|callback| callback.state == CallbackState::Standby));
    }

    #[test]
    fn property_completion_callbacks_schedule_once_on_terminal_close(
        standby_flags in prop::collection::vec(any::<bool>(), 0..5)
    ) {
        // Feature: api-conformance-start-fields, Property: terminal callbacks dispatch exactly once.
        // **Validates: Requirements 1.4, 3.4, 4.1**
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 90, Some(40), 1);
        state.completion_callbacks = standby_flags
            .iter()
            .map(|standby| {
                let mut callback = completion_callback();
                callback.registration_time = Some(now);
                if !standby {
                    callback.state = CallbackState::Scheduled;
                }
                callback
            })
            .collect();

        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(90),
                    started_event_id: 40,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::CompleteWorkflow {
                    result: payloads("done"),
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        let callback_dispatches: Vec<_> = transition
            .dispatch_ops
            .iter()
            .filter_map(|op| match op {
                DispatchOp::DispatchCompletionCallback {
                    callback_index,
                    callback,
                    ..
                } => Some((*callback_index, callback.clone())),
                _ => None,
            })
            .collect();
        let expected_dispatch_count = standby_flags.iter().filter(|standby| **standby).count();
        prop_assert_eq!(callback_dispatches.len(), expected_dispatch_count);

        for (index, callback) in transition.next_state.completion_callbacks.iter().enumerate() {
            if standby_flags[index] {
                prop_assert_eq!(&callback.state, &CallbackState::Scheduled);
                prop_assert!(callback_dispatches.iter().any(
                    |(callback_index, dispatched)| *callback_index == index
                        && dispatched.state == CallbackState::Scheduled
                ));
            } else {
                prop_assert_eq!(&callback.state, &CallbackState::Scheduled);
                prop_assert!(!callback_dispatches
                    .iter()
                    .any(|(callback_index, _)| *callback_index == index));
            }
        }
    }

    /// Feature: nexus-async-completion, Property 2 (kernel half).
    /// A closing workflow carrying a Standby completion callback dispatches exactly
    /// one callback whose `outcome` matches the chain-terminal close kind — the variant the runtime
    /// maps to a `NexusResolution`. **Validates: Requirements 2.2, 2.3, 4.1, 4.2, 4.3**
    #[test]
    fn property_p2_close_kind_yields_matching_outcome(kind in arb_close_kind()) {
        let now = fixed_now();
        let transition = drive_close(&kind, now);
        let outcomes = dispatched_outcomes(&transition);
        prop_assert_eq!(outcomes.len(), 1);
        let expected = match &kind {
            CloseKind::Completed(bytes) => CallbackCompletionOutcome::Success {
                result: Some(Payload::new(bytes.clone())),
            },
            CloseKind::Failed(bytes) => CallbackCompletionOutcome::Failed {
                failure: Payload::new(bytes.clone()),
            },
            CloseKind::Canceled => CallbackCompletionOutcome::Canceled { details: None },
            CloseKind::Terminated => CallbackCompletionOutcome::Terminated,
            CloseKind::TimedOut => CallbackCompletionOutcome::TimedOut,
        };
        prop_assert_eq!(&outcomes[0], &expected);
    }

    /// Feature: nexus-async-completion, Property 4.
    /// A delivery attempt against a non-terminal callback advances its lifecycle to
    /// exactly one well-formed state: every outcome increments `attempt` and records
    /// its completion time; `Succeeded`/`Failed` are terminal with no
    /// `next_attempt_at`; `RetryableFailure` backs off with a future retry time. No
    /// history event or dispatch op is emitted, and the state-only commit still bumps
    /// `transition_seq`. **Validates: Requirements 2.1, 2.4, 2.5, 6.1**
    #[test]
    fn property_p4_attempt_advances_lifecycle_well_formed(
        backing_off in any::<bool>(),
        start_attempt in 0u32..10,
        outcome in arb_attempt_outcome(),
    ) {
        let now = fixed_now();
        let start_state = if backing_off {
            CallbackState::BackingOff
        } else {
            CallbackState::Scheduled
        };
        let state = closed_state_with_callback(start_state, start_attempt, now);
        let expected_seq = state.transition_seq;
        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::CompletionCallbackAttempted(CompletionCallbackAttemptedRequest {
                    callback_index: 0,
                    outcome: outcome.clone(),
                    now,
                }),
            )
            .unwrap();

        // Lifecycle advances are mutable-state-only: no history, no dispatch.
        prop_assert!(transition.history_events.is_empty());
        prop_assert!(transition.dispatch_ops.is_empty());
        prop_assert_eq!(transition.expected_seq, expected_seq);
        prop_assert_eq!(transition.next_state.transition_seq, expected_seq.next());

        let callback = &transition.next_state.completion_callbacks[0];
        prop_assert_eq!(callback.attempt, start_attempt + 1);
        prop_assert_eq!(callback.last_attempt_complete_time, Some(now));
        match outcome {
            CallbackAttemptOutcome::Succeeded => {
                prop_assert_eq!(&callback.state, &CallbackState::Succeeded);
                prop_assert_eq!(callback.next_attempt_at, None);
                prop_assert_eq!(&callback.last_attempt_failure, &None);
            }
            CallbackAttemptOutcome::RetryableFailure { failure, next_attempt_at } => {
                prop_assert_eq!(&callback.state, &CallbackState::BackingOff);
                prop_assert_eq!(callback.next_attempt_at, Some(next_attempt_at));
                prop_assert!(next_attempt_at > now);
                prop_assert_eq!(callback.last_attempt_failure.as_ref(), Some(&failure));
            }
            CallbackAttemptOutcome::NonRetryableFailure { failure } => {
                prop_assert_eq!(&callback.state, &CallbackState::Failed);
                prop_assert_eq!(callback.next_attempt_at, None);
                prop_assert_eq!(callback.last_attempt_failure.as_ref(), Some(&failure));
            }
        }
    }

    /// Feature: nexus-async-completion, Property 4 (boundedness).
    /// A terminal callback (`Succeeded`/`Failed`) is never re-attempted: a late
    /// attempt is rejected rather than mutating durable state. **Validates: Requirement 2.5**
    #[test]
    fn property_p4_terminal_callback_never_reattempted(
        succeeded in any::<bool>(),
        outcome in arb_attempt_outcome(),
    ) {
        let now = fixed_now();
        let terminal = if succeeded {
            CallbackState::Succeeded
        } else {
            CallbackState::Failed
        };
        let state = closed_state_with_callback(terminal, 3, now);
        let reject = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::CompletionCallbackAttempted(CompletionCallbackAttemptedRequest {
                    callback_index: 0,
                    outcome,
                    now,
                }),
            )
            .unwrap_err();
        prop_assert_eq!(reject, tokeira_kernel::Reject::CompletionCallbackAlreadyTerminal(0));
    }

    #[test]
    fn property_64_schedule_nexus_operation_event_and_state_pass_through(cmd in arb_schedule_nexus_operation_command()) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 84, Some(33), 1);
        state.workflow_run_timeout = None;
        state.workflow_execution_timeout = None;
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(84),
                    started_event_id: 33,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![cmd.clone()],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();

        match cmd {
            WorkflowCommand::ScheduleNexusOperation { operation_id, endpoint, service, operation, input, schedule_to_close_timeout, schedule_to_start_timeout: _, start_to_close_timeout: _ } => {
                let pending = transition.next_state.pending_nexus_operations.get(&operation_id).unwrap();
                prop_assert_eq!(&pending.endpoint, &endpoint);
                prop_assert_eq!(&pending.service, &service);
                prop_assert_eq!(&pending.operation, &operation);
                prop_assert!(!pending.started);
                prop_assert_eq!(
                    transition.dispatch_ops.iter().any(|op| matches!(op, DispatchOp::ScheduleNexusOperation { operation_id: id, endpoint: ep, service: svc, operation: opn, input: inp, schedule_to_close_timeout: sto, originator_run_key, scheduled_event_id, scheduled_at, .. } if id == &operation_id && ep == &endpoint && svc == &service && opn == &operation && inp == &input && sto == &schedule_to_close_timeout && originator_run_key == &state.run_key && *scheduled_event_id == pending.scheduled_event_id && *scheduled_at == now)),
                    true
                );
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn property_65_schedule_nexus_operation_duplicate_rejection(operation_id in arb_small_string()) {
        let now = fixed_now();
        let state = with_pending_nexus_operation(with_pending_wft(make_open_state(now), 85, Some(34), 1), &operation_id);
        let result = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(85),
                    started_event_id: 34,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ScheduleNexusOperation {
                    operation_id: operation_id.clone(),
                    endpoint: "endpoint".into(),
                    service: "service".into(),
                    operation: "method".into(),
                    input: payloads("input"),
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        );
        prop_assert_eq!(result, Err(tokeira_kernel::Reject::DuplicateNexusOperationId(operation_id)));
    }

    #[test]
    fn property_66_cancel_nexus_operation_event_and_dispatch(
        operation_id in arb_small_string(),
        started in any::<bool>(),
    ) {
        let now = fixed_now();
        let mut state = with_pending_nexus_operation(with_pending_wft(make_open_state(now), 86, Some(35), 1), &operation_id);
        let pending_operation = state.pending_nexus_operations.get_mut(&operation_id).unwrap();
        pending_operation.started = started;
        pending_operation.started_at = started.then_some(now);
        let transition = kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(86),
                    started_event_id: 35,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::CancelNexusOperation {
                    scheduled_event_id: 12,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ).unwrap();
        prop_assert_eq!(
            matches!(transition.history_events[1].kind, HistoryEventKind::NexusOperationCancelRequested { scheduled_event_id: 12, .. }),
            true
        );
        let dispatched = transition.dispatch_ops.iter().any(|op| matches!(op, DispatchOp::CancelNexusOperation { scheduled_event_id: 12, originator_run_key, operation_id: id, endpoint, service, .. } if originator_run_key == &state.run_key && id == &operation_id && endpoint == "endpoint" && service == "service"));
        prop_assert_eq!(dispatched, started);
        let cancellation = transition.next_state.pending_nexus_operations[&operation_id]
            .cancellation
            .as_ref()
            .unwrap();
        prop_assert_eq!(
            cancellation.state,
            if started {
                NexusOperationCancellationState::Scheduled
            } else {
                NexusOperationCancellationState::Unspecified
            }
        );
        prop_assert_eq!(cancellation.requested_time, started.then_some(now));
    }

    #[test]
    fn property_67_started_resolution_is_non_terminal(operation_id in arb_small_string()) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(with_pending_nexus_operation(make_open_state(now), &operation_id)),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation_id.clone(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started { operation_token: String::new(), links: Vec::new() },
                now,
            }),
        ).unwrap();
        prop_assert_eq!(
            matches!(transition.history_events[0].kind, HistoryEventKind::NexusOperationStarted { scheduled_event_id: 12, .. }),
            true
        );
        prop_assert!(transition.next_state.pending_nexus_operations.contains_key(&operation_id));
        // Started is non-terminal (the operation stays pending) but IS a
        // workflow-task trigger, so it schedules a WFT to deliver the started
        // event to the worker (`StartedEventDefinition.IsWorkflowTaskTrigger()
        // -> true`, components/nexusoperations/events.go @ v1.31.0).
        prop_assert!(transition.next_state.pending_workflow_task.is_some());
        prop_assert_eq!(
            transition.dispatch_ops.iter().any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. })),
            true
        );
        prop_assert!(transition.request_dedupe_ops.is_empty());
    }

    #[test]
    fn property_68_terminal_resolution_removes_from_pending_and_schedules_wft(operation_id in arb_small_string(), resolution in prop_oneof![
        arb_payloads().prop_map(|result| NexusResolution::Completed { result, links: Vec::new() }),
        arb_payload().prop_map(|failure| NexusResolution::Failed { failure }),
        Just(NexusResolution::Canceled),
        Just(NexusResolution::TimedOut {
            timeout_type: NexusTimeoutType::ScheduleToClose,
        }),
    ]) {
        let now = fixed_now();
        let transition = kernel().apply(
            LoadedRun::Existing(with_pending_nexus_operation(make_open_state(now), &operation_id)),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation_id.clone(),
                scheduled_event_id: 12,
                resolution,
                now,
            }),
        ).unwrap();
        prop_assert!(!transition.next_state.pending_nexus_operations.contains_key(&operation_id));
        prop_assert!(transition.next_state.pending_workflow_task.is_some());
        prop_assert!(transition.request_dedupe_ops.is_empty());
    }

    // Feature: nexus-async-completion, completion-before-start ordering invariant.
    // Feature: v132-nexus, Property 13: only the fabricated start carries callback metadata
    // The terminal event retains the commit clock even for a backdated start.
    #[test]
    fn completion_before_start_always_publishes_the_handler_token_first(
        operation_id in arb_small_string(),
        operation_token in arb_small_string(),
        seconds in proptest::option::of(0i64..86400),
        activities in proptest::collection::vec(arb_small_string(), 0..5),
    ) {
        let now = fixed_now();
        let started = seconds.map(|delta| now - time::Duration::seconds(delta));
        let links: Vec<_> = activities.into_iter().map(|activity_id| tokeira_kernel::Link::Activity {
            namespace: "handler".into(), activity_id, run_id: "run".into(),
        }).collect();
        let transition = kernel().apply(
            LoadedRun::Existing(with_pending_nexus_operation(make_open_state(now), &operation_id)),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation_id.clone(),
                scheduled_event_id: 12,
                resolution: NexusResolution::CompletionReceived {
namespace_id: None, workflow_id: None,
                    start_links: links.clone(),
                    start_time: started,
                    operation_token: operation_token.clone(),
                    outcome: NexusCompletionOutcome::Succeeded {
                        result: Payloads::default(),
                    },
                },
                now,
            }),
        ).unwrap();

        prop_assert_eq!(transition.history_events.len(), 3);
        prop_assert_eq!(transition.history_events[0].happened_at, started.unwrap_or(now));
        prop_assert_eq!(transition.history_events[1].happened_at, now);
        prop_assert_eq!(
            matches!(
                &transition.history_events[0].kind,
                HistoryEventKind::NexusOperationStarted { operation_token: recorded, links: actual, .. }
                    if recorded == &operation_token && actual == &links
            ),
            true
        );
        prop_assert_eq!(
            matches!(
                &transition.history_events[1].kind,
                HistoryEventKind::NexusOperationCompleted { result, links, .. } if result.0.is_empty() && links.is_empty()
            ),
            true
        );
        prop_assert!(!transition.next_state.pending_nexus_operations.contains_key(&operation_id));
    }

    #[test]
    fn property_69_nexus_resolution_rejection_paths(operation_id in arb_small_string()) {
        let now = fixed_now();
        let unknown = kernel().apply(
            LoadedRun::Existing(make_open_state(now)),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation_id.clone(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started { operation_token: String::new(), links: Vec::new() },
                now,
            }),
        );
        prop_assert_eq!(unknown, Err(tokeira_kernel::Reject::UnknownNexusOperation(operation_id.clone())));

        let stale = kernel().apply(
            LoadedRun::Existing(with_pending_nexus_operation(make_open_state(now), &operation_id)),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation_id.clone(),
                scheduled_event_id: 99,
                resolution: NexusResolution::Started { operation_token: String::new(), links: Vec::new() },
                now,
            }),
        );
        prop_assert_eq!(stale, Err(tokeira_kernel::Reject::StaleNexusResolution {
            operation_id,
            expected_scheduled_event_id: 12,
        }));
    }
}

#[test]
fn property_70_close_clears_pending_nexus_operations_without_dispatch_ops() {
    let now = fixed_now();
    let direct_close = |command| {
        kernel()
            .apply(
                LoadedRun::Existing(with_pending_nexus_operation(make_open_state(now), "op-1")),
                command,
            )
            .unwrap()
    };

    let wf_close = |command| {
        let started = with_pending_wft(
            with_pending_nexus_operation(make_open_state(now), "op-1"),
            87,
            Some(36),
            1,
        );
        kernel()
            .apply(
                LoadedRun::Existing(started.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key: started.run_key,
                        logical_seq: LogicalTaskSeq(87),
                        started_event_id: 36,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: vec![command],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            )
            .unwrap()
    };

    let transitions = vec![
        direct_close(Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "reason".into(),
            details: None,
            identity: "tester".into(),
            links: Vec::new(),
            request: request_context("term-nexus", now),
            now,
        })),
        direct_close(Command::WorkflowExecutionTimedOut(
            WorkflowExecutionTimedOutRequest {
                timeout_type: WorkflowTimeoutType::RunTimeout,
                retry_state: RetryState::Timeout,
                new_execution_run_id: None,
                now,
            },
        )),
        wf_close(WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        }),
        wf_close(WorkflowCommand::FailWorkflow {
            failure: payload("fail"),
        }),
        wf_close(WorkflowCommand::CancelWorkflow { details: None }),
        wf_close(WorkflowCommand::ContinueAsNew {
            inherit_build_id: false,
            header: None,
            new_run_id: RunId::new(),
            workflow_type: WorkflowType("next".into()),
            task_queue: TaskQueueName("queue".into()),
            input: payloads("input"),
            memo: memo_with("memo"),
            search_attributes: search_attrs_with("search"),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: default_workflow_task_timeout(),
            retry_policy: None,
            initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
            successor_versioning_info: None,
        }),
    ];

    for transition in transitions {
        assert!(transition.next_state.pending_nexus_operations.is_empty());
        assert_eq!(
            transition
                .dispatch_ops
                .iter()
                .filter(|op| matches!(
                    op,
                    DispatchOp::ScheduleNexusOperation { .. }
                        | DispatchOp::CancelNexusOperation { .. }
                ))
                .count(),
            0
        );
    }
}

// ─── Feature: kernel-event-buffering (Phase 1) ───
//
// Buffered-event model + terminate force-close ordering, ground-truthed to
// v1.31.0 (`bufferEvent` event_store.go:263; `failWorkflowTask` util.go:26;
// `TerminateWorkflow` util.go:115). Spec: .kiro/specs/kernel-event-buffering.

fn signal_request(name: &str, now: OffsetDateTime) -> SignalRequest {
    SignalRequest {
        signal_name: name.into(),
        input: payloads("signal-input"),
        header: None,
        links: Vec::new(),
        request: request_context(&format!("req-{name}"), now),
        now,
    }
}

proptest! {
    // Feature: kernel-event-buffering, Property 1
    // Signal during a started WFT buffers, not appends: no history event, no
    // consumed event id, no new WFT dispatch; the dedupe op still lands at
    // admission. (Req 2.1.1, 2.1.3, 2.2, 6.1.1)
    #[test]
    fn property_buffering_1_signal_during_started_wft_buffers(input in arb_payloads()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let last_event_id = state.last_event_id;
        let mut req = signal_request("buffered", now);
        req.input = input;
        let transition = kernel()
            .apply(LoadedRun::Existing(state), Command::Signal(req))
            .unwrap();
        prop_assert!(transition.history_events.is_empty());
        prop_assert_eq!(transition.next_state.last_event_id, last_event_id);
        prop_assert_eq!(transition.next_state.buffered_events.len(), 1);
        let buffered_is_signal = matches!(
            transition.next_state.buffered_events[0].kind,
            HistoryEventKind::WorkflowExecutionSignaled { .. }
        );
        prop_assert!(buffered_is_signal);
        prop_assert_eq!(transition.request_dedupe_ops.len(), 1);
        let enqueues_wft = transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }));
        prop_assert!(!enqueues_wft);
        // At-most-one-WFT preserved (Req 6.2.1).
        prop_assert!(transition.next_state.pending_workflow_task.is_some());
    }

    // Feature: kernel-event-buffering, Property 2
    // Signal without a started WFT appends immediately: exactly one
    // WorkflowExecutionSignaled, nothing buffered. Covers both no-pending-WFT
    // and scheduled-but-not-started. (Req 2.1.2)
    #[test]
    fn property_buffering_2_signal_without_started_wft_appends(
        input in arb_payloads(),
        scheduled_not_started in any::<bool>(),
    ) {
        let now = fixed_now();
        let state = if scheduled_not_started {
            with_pending_wft(make_open_state(now), 30, None, 1)
        } else {
            make_open_state(now)
        };
        let mut req = signal_request("immediate", now);
        req.input = input;
        let transition = kernel()
            .apply(LoadedRun::Existing(state), Command::Signal(req))
            .unwrap();
        let signaled = transition
            .history_events
            .iter()
            .filter(|event| {
                matches!(event.kind, HistoryEventKind::WorkflowExecutionSignaled { .. })
            })
            .count();
        prop_assert_eq!(signaled, 1);
        prop_assert!(transition.next_state.buffered_events.is_empty());
    }

    // Feature: kernel-event-buffering, Property 3
    // Flush on WFT completion preserves admission order and id contiguity:
    // N buffered signals flush after WorkflowTaskCompleted in admission
    // order with contiguous ids, the buffer empties, and a follow-up WFT is
    // scheduled. (Req 3.1, 6.1.2)
    #[test]
    fn property_buffering_3_flush_on_completion_order_and_contiguity(count in 1usize..5) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let kernel = kernel();
        // Buffer `count` signals through the real Signal path.
        for index in 0..count {
            let transition = kernel
                .apply(
                    LoadedRun::Existing(state),
                    Command::Signal(signal_request(&format!("sig-{index}"), now)),
                )
                .unwrap();
            state = transition.next_state;
        }
        prop_assert_eq!(state.buffered_events.len(), count);

        let run_key = state.run_key;
        let req = WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key,
                logical_seq: LogicalTaskSeq(30),
                started_event_id: 13,
                attempt: 1,
                shard_epoch: ShardEpoch::ZERO,
            },
            identity: WorkerIdentity("worker".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: Vec::new(),
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(
                time::OffsetDateTime::UNIX_EPOCH,
            ),
            now,
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        };
        let transition = kernel
            .apply(LoadedRun::Existing(state), Command::WorkflowTaskCompleted(req))
            .unwrap();

        // Events: WorkflowTaskCompleted, then the flushed signals in
        // admission order, then the follow-up WorkflowTaskScheduled.
        let first_is_completed = matches!(
            transition.history_events[0].kind,
            HistoryEventKind::WorkflowTaskCompleted { .. }
        );
        prop_assert!(first_is_completed);
        for index in 0..count {
            match &transition.history_events[1 + index].kind {
                HistoryEventKind::WorkflowExecutionSignaled { signal_name, .. } => {
                    prop_assert_eq!(signal_name, &format!("sig-{index}"));
                }
                other => panic!("expected flushed signal at {index}, got {other:?}"),
            }
        }
        let follow_up_is_scheduled = matches!(
            transition.history_events[1 + count].kind,
            HistoryEventKind::WorkflowTaskScheduled { .. }
        );
        prop_assert!(follow_up_is_scheduled);
        // Contiguous ids across close event + flushed events (Req 6.1.2).
        for pair in transition.history_events.windows(2) {
            prop_assert_eq!(pair[1].event_id, pair[0].event_id + 1);
        }
        prop_assert!(transition.next_state.buffered_events.is_empty());
        prop_assert!(transition.next_state.pending_workflow_task.is_some());
    }

    // Feature: authorization-foundation, Property 5
    // Each event keeps the principal of its authoring transaction: buffered
    // signals survive a differently-authenticated WFT completion, a half-empty
    // worker principal remains present, and only a fully-empty principal is
    // suppressed. (Requirements 7.1-7.5)
    #[test]
    fn property_attribution_lifecycle_preserves_buffered_authors(
        authors in prop::collection::vec(("[a-z]{0,8}", "[a-z]{0,8}"), 1usize..5),
    ) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let kernel = kernel();
        let mut expected_buffered = Vec::with_capacity(authors.len());

        for (index, (principal_type, name)) in authors.into_iter().enumerate() {
            let principal = EventPrincipal { principal_type, name };
            let expected = (!principal.is_empty()).then_some(principal.clone());
            let mut signal = signal_request(&format!("attributed-{index}"), now);
            signal.request.principal = Some(principal);
            let transition = kernel
                .apply(LoadedRun::Existing(state), Command::Signal(signal))
                .unwrap();
            prop_assert!(transition.history_events.is_empty());
            prop_assert!(transition.event_principals.is_empty());
            prop_assert_eq!(
                &transition.next_state.buffered_events.last().unwrap().principal,
                &expected,
            );
            expected_buffered.push(expected);
            state = transition.next_state;
        }

        let worker_principal = EventPrincipal {
            principal_type: "jwt".into(),
            name: String::new(),
        };
        let transition = kernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key: state.run_key,
                        logical_seq: LogicalTaskSeq(30),
                        started_event_id: 13,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: Vec::new(),
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId("attribution-completion".into()),
                        caller_identity: Some("worker".into()),
                        principal: Some(worker_principal.clone()),
                        received_at: now,
                    },
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            )
            .unwrap();

        prop_assert_eq!(transition.history_events.len(), expected_buffered.len() + 2);
        prop_assert_eq!(transition.event_principals.len(), transition.history_events.len());
        prop_assert_eq!(transition.event_principals.first(), Some(&Some(worker_principal.clone())));
        prop_assert_eq!(
            &transition.event_principals[1..=expected_buffered.len()],
            expected_buffered.as_slice(),
        );
        prop_assert_eq!(transition.event_principals.last(), Some(&Some(worker_principal)));
    }

    // Feature: kernel-event-buffering, Property 4
    // Terminate force-close ordering: started WFT + one buffered signal
    // terminates as WorkflowTaskFailed(ForceCloseCommand),
    // WorkflowExecutionSignaled, WorkflowExecutionTerminated, contiguous,
    // status Terminated. (Req 4.1)
    #[test]
    fn property_buffering_4_terminate_force_close_ordering(req in arb_terminate_request(fixed_now())) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let kernel = kernel();
        let buffered = kernel
            .apply(
                LoadedRun::Existing(state),
                Command::Signal(signal_request("buffered", now)),
            )
            .unwrap()
            .next_state;
        let transition = kernel
            .apply(LoadedRun::Existing(buffered), Command::Terminate(req))
            .unwrap();

        prop_assert_eq!(transition.history_events.len(), 3);
        match &transition.history_events[0].kind {
            HistoryEventKind::WorkflowTaskFailed { failure_cause, .. } => {
                prop_assert_eq!(failure_cause, &WorkflowTaskFailedCause::ForceCloseCommand);
            }
            other => panic!("expected force-close WorkflowTaskFailed, got {other:?}"),
        }
        let second_is_signal = matches!(
            transition.history_events[1].kind,
            HistoryEventKind::WorkflowExecutionSignaled { .. }
        );
        prop_assert!(second_is_signal);
        let third_is_terminated = matches!(
            transition.history_events[2].kind,
            HistoryEventKind::WorkflowExecutionTerminated { .. }
        );
        prop_assert!(third_is_terminated);
        for pair in transition.history_events.windows(2) {
            prop_assert_eq!(pair[1].event_id, pair[0].event_id + 1);
        }
        prop_assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
        prop_assert!(transition.next_state.pending_workflow_task.is_none());
    }

    // Feature: kernel-event-buffering, Property 5
    // Terminal cleanliness: closing transitions leave no buffered events —
    // terminate flushes before the terminal event; a worker close command
    // overtaking a buffered signal drops it, matching v1.31.0
    // (`FlushBufferToCurrentBatch` workflowFinished branch,
    // event_store.go:139). (Req 6.3)
    #[test]
    fn property_buffering_5_closed_runs_carry_no_buffered_events(close_via_terminate in any::<bool>()) {
        let now = fixed_now();
        let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let kernel = kernel();
        let buffered = kernel
            .apply(
                LoadedRun::Existing(state),
                Command::Signal(signal_request("buffered", now)),
            )
            .unwrap()
            .next_state;
        let run_key = buffered.run_key;

        let transition = if close_via_terminate {
            kernel
                .apply(
                    LoadedRun::Existing(buffered),
                    Command::Terminate(TerminateRequest {
                        first_execution_run_id: None,
                        reason: "p5".into(),
                        details: None,
                        identity: "tester".into(),
                        links: Vec::new(),
                        request: request_context("p5-terminate", now),
                        now,
                    }),
                )
                .unwrap()
        } else {
            // A worker CANNOT close past buffered events — the close command
            // is an UnhandledCommand (Tier 1.6; `hasBufferedEventsOrMessages`
            // close guards @ v1.31.0). The run stays open with its buffer;
            // only force-closes (terminate branch above) drop it.
            let rejected = kernel.apply(
                LoadedRun::Existing(buffered.clone()),
                Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                    client_discards_speculative_with_events: false,
                    token: WorkflowTaskToken {
                        run_key,
                        logical_seq: LogicalTaskSeq(30),
                        started_event_id: 13,
                        attempt: 1,
                        shard_epoch: ShardEpoch::ZERO,
                    },
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                    sticky: None,
                    commands: vec![WorkflowCommand::CompleteWorkflow {
                        result: payloads("done"),
                    }],
                    eager_activities: Default::default(),
                    inline_workflow_task: None,
                    heartbeat: Default::default(),
                    force_new_workflow_task: false,
                    limits: Default::default(),
                    delivered_update_ids: Vec::new(),
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now,
                    command_annotations: Default::default(),
                    command_sizes: Vec::new(),
                }),
            );
            prop_assert_eq!(
                rejected,
                Err(Reject::InvalidCommandAttributes {
                    cause: WorkflowTaskFailedCause::UnhandledCommand,
                    message: None,
                })
            );
            // The runtime then fails the WFT; the failure flushes the buffer
            // onto a fresh attempt-1 task, after which a clean close drops
            // nothing. Model that here to keep the closed-run invariant.
            let failed = kernel
                .apply(
                    LoadedRun::Existing(buffered),
                    Command::WorkflowTaskFailed(tokeira_kernel::WorkflowTaskFailedRequest {
                        worker_version: None,
                        history_size_bytes: 0,
                        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                        logical_seq: LogicalTaskSeq(30),
                        started_event_id: 13,
                        failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                        failure_details: None,
                        worker_identity: WorkerIdentity("worker".into()),
                        request: tokeira_types::RequestContext::unattributed(
                            time::OffsetDateTime::UNIX_EPOCH,
                        ),
                        now,
                        reset_reapply: Vec::new(),
                        terminate_reason: None,
                    }),
                )
                .unwrap();
            prop_assert!(failed.next_state.buffered_events.is_empty());
            kernel
                .apply(
                    LoadedRun::Existing(failed.next_state),
                    Command::Terminate(TerminateRequest {
                        first_execution_run_id: None,
                        reason: "p5-after-fail".into(),
                        details: None,
                        identity: "tester".into(),
                        links: Vec::new(),
                        request: request_context("p5-terminate-2", now),
                        now,
                    }),
                )
                .unwrap()
        };
        prop_assert!(!transition.next_state.status.is_open());
        prop_assert!(transition.next_state.buffered_events.is_empty());
    }

    // Feature: kernel-event-buffering, Req 1.1.4 — buffered events survive a
    // serde round-trip without loss.
    #[test]
    fn property_buffering_serde_round_trip(count in 0usize..4) {
        let now = fixed_now();
        let mut state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
        let kernel = kernel();
        for index in 0..count {
            state = kernel
                .apply(
                    LoadedRun::Existing(state),
                    Command::Signal(signal_request(&format!("rt-{index}"), now)),
                )
                .unwrap()
                .next_state;
        }
        let encoded = serde_json::to_vec(&state).unwrap();
        let decoded: WorkflowState = serde_json::from_slice(&encoded).unwrap();
        // The storage extension, unlike buffered events, is outside JSON's
        // positional state. Only the storage codec restores its readiness, and
        // the signal count it also carries (`signal-update-limits`).
        prop_assert_eq!(&decoded.used_worker_deployment_versions, &None);
        prop_assert_eq!(decoded.signal_count, 0);
        state.used_worker_deployment_versions = None;
        state.signal_count = 0;
        prop_assert_eq!(&decoded.outbound, &None);
        state.outbound = None;
        prop_assert_eq!(decoded, state);
    }
}

// ── workflow-retry-chain: FailWorkflow retry-continuation recording ──
//
// These drive a started WFT to completion with a single FailWorkflow command and
// the runtime-supplied RetryContinuation, asserting the kernel records the
// decision on WorkflowExecutionFailed (Req 1.2). They are example-based single
// transitions: the retry *evaluation* the continuation stands in for is a runtime
// concern (wall-clock/policy dependent), out of the pure kernel.

fn fail_workflow_completion_request(state: &WorkflowState) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: LogicalTaskSeq(30),
            started_event_id: 13,
            attempt: 1,
            shard_epoch: ShardEpoch::ZERO,
        },
        identity: WorkerIdentity("worker".into()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: VersioningBehavior::Unspecified,
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands: vec![WorkflowCommand::FailWorkflow {
            failure: payload("boom"),
        }],
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
        now: fixed_now(),
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    }
}

fn fail_with_retry_continuation(
    state: &WorkflowState,
    retry_continuation: RetryContinuation,
) -> Transition {
    kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompletedWithRetry {
                request: fail_workflow_completion_request(state),
                retry_continuation,
            },
        )
        .unwrap()
}

fn failed_event_outcome(transition: &Transition) -> Option<(RetryState, Option<RunId>)> {
    transition
        .history_events
        .iter()
        .find_map(|event| match &event.kind {
            HistoryEventKind::WorkflowExecutionFailed {
                retry_state,
                new_execution_run_id,
                ..
            } => Some((retry_state.clone(), *new_execution_run_id)),
            _ => None,
        })
}

#[test]
fn retry_continuation_links_successor() {
    // Feature: workflow-retry-chain, Property 1: a retry-eligible FailWorkflow
    // records retry_state=InProgress and new_execution_run_id=Some(successor).
    let state = with_pending_wft(make_open_state(fixed_now()), 30, Some(13), 1);
    let successor = RunId::new();
    let transition = fail_with_retry_continuation(
        &state,
        RetryContinuation::Retry {
            new_run_id: successor,
        },
    );
    assert_eq!(
        failed_event_outcome(&transition),
        Some((RetryState::InProgress, Some(successor)))
    );
    assert_eq!(transition.next_state.status, ExecutionStatus::Failed);
}

#[test]
fn retry_continuation_terminal_max_attempts_has_no_successor() {
    // Feature: workflow-retry-chain, Property 2: Terminal(MaximumAttemptsReached)
    // records that retry_state and no successor.
    let state = with_pending_wft(make_open_state(fixed_now()), 30, Some(13), 1);
    let transition = fail_with_retry_continuation(
        &state,
        RetryContinuation::Terminal {
            retry_state: RetryState::MaximumAttemptsReached,
        },
    );
    assert_eq!(
        failed_event_outcome(&transition),
        Some((RetryState::MaximumAttemptsReached, None))
    );
}

#[test]
fn retry_continuation_terminal_non_retryable_has_no_successor() {
    // Feature: workflow-retry-chain, Property 3: Terminal(NonRetryableFailure)
    // records that retry_state and no successor.
    let state = with_pending_wft(make_open_state(fixed_now()), 30, Some(13), 1);
    let transition = fail_with_retry_continuation(
        &state,
        RetryContinuation::Terminal {
            retry_state: RetryState::NonRetryableFailure,
        },
    );
    assert_eq!(
        failed_event_outcome(&transition),
        Some((RetryState::NonRetryableFailure, None))
    );
}

#[test]
fn fail_workflow_without_retry_policy_is_terminal() {
    // Feature: workflow-retry-chain, Property 4: a run with no retry policy fails
    // terminally with RetryPolicyNotSet and no successor (behaviour unchanged from
    // before the retry chain existed; no continuation is supplied).
    let mut state = with_pending_wft(make_open_state(fixed_now()), 30, Some(13), 1);
    state.retry_policy = None;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(fail_workflow_completion_request(&state)),
        )
        .unwrap();
    assert_eq!(
        failed_event_outcome(&transition),
        Some((RetryState::RetryPolicyNotSet, None))
    );
}

#[test]
fn workflow_execution_failed_new_run_id_round_trips() {
    // Feature: workflow-retry-chain, Property 6: WorkflowExecutionFailed round-trips
    // with and without new_execution_run_id, and a record written before the field
    // existed (key absent) decodes to None via #[serde(default)].
    for new_execution_run_id in [None, Some(RunId::new())] {
        let event = HistoryEventKind::WorkflowExecutionFailed {
            workflow_task_completed_event_id: 4,
            failure: payload("boom"),
            retry_state: RetryState::InProgress,
            attempt: 1,
            new_execution_run_id,
        };
        let encoded = serde_json::to_vec(&event).unwrap();
        let decoded: HistoryEventKind = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, event);
    }

    let event = HistoryEventKind::WorkflowExecutionFailed {
        workflow_task_completed_event_id: 4,
        failure: payload("boom"),
        retry_state: RetryState::InProgress,
        attempt: 1,
        new_execution_run_id: None,
    };
    let mut value = serde_json::to_value(&event).unwrap();
    value["WorkflowExecutionFailed"]
        .as_object_mut()
        .unwrap()
        .remove("new_execution_run_id");
    let decoded: HistoryEventKind = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, event);
}

#[test]
fn wft_failed_with_buffered_events_schedules_fresh_normal_task() {
    // Feature: transient-wft, Property 1: a WFT that fails after events buffered
    // during it flushes them and schedules a fresh NORMAL (attempt-1) task with a
    // real WorkflowTaskScheduled — not a re-dispatch of the failed task
    // (workflow_task_state_machine.go:329-334 @ v1.31.0).
    let now = fixed_now();
    let state = with_pending_wft(make_open_state(now), 30, Some(13), 1);
    let kernel = kernel();

    // Buffer a signal while the WFT is started.
    let buffered = kernel
        .apply(
            LoadedRun::Existing(state),
            Command::Signal(signal_request("sig", now)),
        )
        .unwrap()
        .next_state;
    assert_eq!(buffered.buffered_events.len(), 1);

    // Fail the WFT — the buffered signal flushes and a fresh normal task schedules.
    let transition = kernel
        .apply(
            LoadedRun::Existing(buffered),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(30),
                started_event_id: 13,
                failure_cause: WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now,
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 3);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskFailed { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert!(matches!(
        transition.history_events[2].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert_eq!(transition.next_state.workflow_task_attempt, 1);
    let pending = transition
        .next_state
        .pending_workflow_task
        .expect("a fresh workflow task must be scheduled");
    assert_eq!(pending.attempt, 1);
    assert!(pending.started_event_id.is_none());
    assert!(transition.next_state.buffered_events.is_empty());
}

fn reference_target_version_observation(
    info: &mut WorkflowVersioningInfo,
    enabled: bool,
    revision: i64,
    target_deployment_version: Option<WorkerDeploymentVersionRef>,
) -> bool {
    let effective_behavior = if info.version_transition.is_some() {
        VersioningBehavior::AutoUpgrade
    } else {
        match &info.versioning_override {
            Some(
                VersioningOverride::Pinned { .. }
                | VersioningOverride::OneTime { .. }
                | VersioningOverride::PinnedUnrecognised { .. },
            ) => VersioningBehavior::Pinned,
            Some(VersioningOverride::AutoUpgrade) => VersioningBehavior::AutoUpgrade,
            None => info.behavior,
        }
    };
    if !enabled || effective_behavior == VersioningBehavior::Unspecified {
        return false;
    }

    let effective_target = info.version_transition.clone().unwrap_or_else(|| {
        VersionTarget::from_deployment(match &info.versioning_override {
            Some(
                VersioningOverride::Pinned { version }
                | VersioningOverride::OneTime { target: version },
            ) => Some(version.clone()),
            Some(
                VersioningOverride::AutoUpgrade | VersioningOverride::PinnedUnrecognised { .. },
            )
            | None => (effective_behavior != VersioningBehavior::Unspecified)
                .then(|| info.deployment_version.clone())
                .flatten(),
        })
    });
    let routing_target = VersionTarget::from_deployment(target_deployment_version);

    // Ordered cases from service/history/workflow/workflow_task_state_machine.go:492-541,883-887 @ v1.32.0.
    let seen = info.last_notified_revision.max(info.declined_revision);
    let clear = |info: &mut WorkflowVersioningInfo| {
        info.last_notified_target_version = None;
        info.last_notified_revision = 0;
        info.declined_target_version_upgrade = None;
        info.declined_revision = 0;
    };
    match () {
        _ if info.versioning_override.is_some() => clear(info),
        _ if effective_behavior == VersioningBehavior::AutoUpgrade => {}
        _ if effective_target == routing_target && revision >= seen => clear(info),
        _ if info.declined_target_version_upgrade.is_some()
            && revision <= info.declined_revision => {}
        _ if revision < seen => {}
        _ => {
            info.last_notified_target_version = Some(routing_target);
            info.last_notified_revision = revision;
            info.declined_target_version_upgrade = None;
            info.declined_revision = 0;
        }
    }
    effective_behavior == VersioningBehavior::Pinned && info.last_notified_target_version.is_some()
}

proptest! {
    // Feature: v132-worker-deployments, Property 14
    // Only a completion on the latest target releases activities after a reversal.
    #[test]
    fn replacing_an_unversioned_transition_only_completes_on_the_latest_target(
        version in arb_worker_deployment_version_ref(),
        unversioned_first in any::<bool>(),
        revision in 1i64..i64::MAX,
    ) {
        let mut state = make_open_state(fixed_now());
        let named = VersionTarget::Deployment(version.clone());
        let (first, last) = if unversioned_first {
            state.apply_wft_versioning(VersioningBehavior::AutoUpgrade, Some(version), None);
            (VersionTarget::Unversioned, named)
        } else {
            (named, VersionTarget::Unversioned)
        };
        state.start_version_transition(first.clone(), revision).unwrap();
        state.start_version_transition(last.clone(), revision + 1).unwrap();
        let before = state.clone();
        prop_assert_eq!(
            state.start_version_transition(last.clone(), revision),
            Err(tokeira_kernel::state::VersionTransitionError::AlreadyEffective)
        );
        prop_assert_eq!(&state, &before);
        let complete = |state: &mut WorkflowState, target: &VersionTarget| {
            let behavior = if target.deployment().is_none() {
                VersioningBehavior::Unspecified
            } else {
                VersioningBehavior::AutoUpgrade
            };
            state.apply_wft_versioning(behavior, target.deployment().cloned(), None)
        };
        prop_assert!(!complete(&mut state, &first));
        prop_assert_eq!(state.effective_deployment(), last.deployment());
        prop_assert_eq!(state.effective_behavior(), VersioningBehavior::AutoUpgrade);
        let info = state.versioning_info.as_ref().unwrap();
        prop_assert_eq!(info.version_transition.as_ref(), Some(&last));
        prop_assert_eq!(info.revision_number, revision + 1);
        prop_assert!(complete(&mut state, &last));
        prop_assert!(state.versioning_info.as_ref().unwrap().version_transition.is_none());
        prop_assert_eq!(state.effective_deployment(), last.deployment());
        prop_assert!(!complete(&mut state, &last));
    }

    // Feature: v132-worker-deployments, Property 6: notification revision order
    // Both lineage entries and the started flag agree with the ordered model for every observation.
    #[test]
    fn notification_revision_order_matches_v1_32_reference(
        enabled in any::<bool>(),
        behavior in arb_versioning_behavior(),
        deployment_version in prop::option::of(arb_worker_deployment_version_ref()),
        versioning_override in prop_oneof![
            4 => Just(None),
            1 => arb_versioning_override().prop_map(Some),
            1 => arb_worker_deployment_version_ref().prop_map(|target| Some(VersioningOverride::OneTime { target })),
            1 => arb_worker_deployment_version_ref().prop_map(|version| Some(VersioningOverride::PinnedUnrecognised { version, behavior: 42 })),
        ],
        version_transition in arb_version_target_lineage(),
        mut routing_target in prop::option::of(arb_worker_deployment_version_ref()),
        on_target in any::<bool>(),
        last_notified in arb_version_target_lineage(),
        declined in arb_version_target_lineage(),
        notified_revision in 0i64..5,
        declined_revision in 0i64..5,
        revision in prop_oneof![5 => -1i64..6, 1 => Just(i64::MAX)],
    ) {
        let now = fixed_now();
        if on_target {
            routing_target = deployment_version.clone();
        }
        let mut info = WorkflowVersioningInfo {
            behavior,
            deployment_version,
            versioning_override,
            version_transition,
            last_notified_revision: if last_notified.is_some() { notified_revision } else { 0 },
            declined_revision: if declined.is_some() { declined_revision } else { 0 },
            last_notified_target_version: last_notified,
            declined_target_version_upgrade: declined,
            ..WorkflowVersioningInfo::default()
        };
        let mut state = with_pending_wft(make_open_state(now), 30, None, 1);
        state.versioning_info = Some(info.clone());
        let expected_notification = reference_target_version_observation(
            &mut info,
            enabled,
            revision,
            routing_target.clone(),
        );
        let command = Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
            worker_version: None,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq: LogicalTaskSeq(30),
            worker_identity: WorkerIdentity("worker".into()),
            request_id: "target-observation".into(),
            history_size_bytes: 0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: enabled,
            target_revision_number: revision,
            target_deployment_version: routing_target.clone(),
            polled_task_queue: TaskQueueName("queue".into()),
            now,
        });

        let first = kernel()
            .apply(LoadedRun::Existing(state.clone()), command.clone())
            .unwrap();
        let second = kernel()
            .apply(LoadedRun::Existing(state), command)
            .unwrap();

        let HistoryEventKind::WorkflowTaskStarted {
            target_worker_deployment_version_changed,
            target_version_changed_enabled,
            target_deployment_version,
            ..
        } = &first.history_events[0].kind else {
            prop_assert!(false, "workflow-task start must emit its started event");
            return Ok(());
        };
        prop_assert_eq!(
            *target_worker_deployment_version_changed,
            expected_notification
        );
        prop_assert_eq!(*target_version_changed_enabled, enabled);
        prop_assert_eq!(target_deployment_version, &routing_target);
        prop_assert_eq!(first.next_state.versioning_info.as_ref(), Some(&info));
        prop_assert_eq!(first, second);
    }

    // Feature: v132-worker-deployments, Property 6: notification revision order
    // Replaying the emitted start must recover both lineage entries and the SDK flag.
    #[test]
    fn target_notification_live_start_matches_replay(
        enabled in any::<bool>(),
        last in arb_version_target_lineage(),
        decline in arb_version_target_lineage(),
        notified_revision in 0i64..5,
        declined_revision in 0i64..5,
        revision in -1i64..7,
        target in 0u8..3,
        behavior in arb_versioning_behavior(),
        override_ in prop::option::weighted(0.2, arb_versioning_override()),
    ) {
        let now = fixed_now();
        let pin = WorkerDeploymentVersionRef { deployment_name: "d".into(), build_id: "pin".into() };
        let mut start = advice_start_request(now, None);
        start.continued_execution_run_id = Some(RunId::new());
        start.inherited_versioning_info = Some(WorkflowVersioningInfo {
            behavior, deployment_version: Some(pin.clone()), versioning_override: override_,
            last_notified_revision: if last.is_some() { notified_revision } else { 0 },
            declined_revision: if decline.is_some() { declined_revision } else { 0 },
            last_notified_target_version: last,
            declined_target_version_upgrade: decline,
            ..Default::default()
        });
        let ctx = ReplayContext {
            run_key: start.run_key, namespace_id: start.namespace_id, workflow_id: start.workflow_id.clone(),
            run_id: start.run_id, deployment: None, build_id: None, parent_run_key: None,
            parent_workflow_id: None, first_run_started_at: start.first_run_started_at,
        };
        let initial = kernel().apply(LoadedRun::Absent, Command::Start(start)).unwrap();
        let mut req = advice_start_wft_request(&initial.next_state, 0, advice_policy(10,10,10), now);
        req.target_deployment_version = match target {
            0 => None,
            1 => Some(pin),
            _ => Some(WorkerDeploymentVersionRef { deployment_name: "d".into(), build_id: "other".into() }),
        };
        req.target_version_changed_enabled = enabled;
        req.target_revision_number = revision;
        let mut zero = initial.next_state.clone();
        let zero_flag = zero.apply_target_version_observation(enabled, req.target_deployment_version.clone(), 0);
        let live = kernel().apply(LoadedRun::Existing(initial.next_state), Command::WorkflowTaskStarted(req)).unwrap();
        let mut events = initial.history_events;
        events.extend(live.history_events);
        let replay = kernel().replay_history_prefix(ctx, &events).unwrap();
        let task = live.next_state.pending_workflow_task.unwrap();
        let equivalent = zero.versioning_info == live.next_state.versioning_info && zero_flag == task.target_worker_deployment_version_changed;
        prop_assert_eq!(task.target_revision_number, if equivalent { 0 } else { revision });
        prop_assert_eq!(replay.versioning_info, live.next_state.versioning_info);
        prop_assert_eq!(replay.pending_workflow_task.unwrap().target_worker_deployment_version_changed,
            task.target_worker_deployment_version_changed);
    }
}

// ── Continue-as-new advice ──────────────────────────────────────────────

#[test]
fn eager_and_reset_starts_without_matching_preserve_the_pin_notification() {
    let now = fixed_now();
    let info = WorkflowVersioningInfo {
        behavior: VersioningBehavior::Pinned,
        deployment_version: Some(WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: "b".into(),
        }),
        last_notified_target_version: Some(VersionTarget::Unversioned),
        last_notified_revision: 6,
        ..Default::default()
    };
    for enabled in [true, false] {
        let policy = tokeira_kernel::ContinueAsNewAdvicePolicy {
            target_version_changed_enabled: enabled,
            ..tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0
        };
        let mut request = advice_start_request(now, Some(WorkerIdentity("worker".into())));
        request.eager_execution_accepted = true;
        request.inherited_versioning_info = Some(info.clone());
        request.advice_policy = policy;
        let eager = kernel()
            .apply(LoadedRun::Absent, Command::Start(request.clone()))
            .unwrap();
        request.eager_execution_accepted = false;
        request.reserved_poller_identity = None;
        let state = kernel()
            .apply(LoadedRun::Absent, Command::Start(request))
            .unwrap()
            .next_state;
        let failure = advice_wft_failed_request(
            &state,
            WorkflowTaskFailedCause::ResetWorkflow,
            0,
            policy,
            now,
        );
        let reset = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskFailed(failure),
            )
            .unwrap();
        for transition in [eager, reset] {
            assert_eq!(transition.next_state.versioning_info.as_ref(), Some(&info));
            assert!(transition.history_events.iter().any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskStarted {
                target_worker_deployment_version_changed, target_version_changed_enabled, ..
            } if target_worker_deployment_version_changed == enabled && target_version_changed_enabled == enabled)));
        }
    }
}

fn advice_policy(size: i64, count: i64, updates: u32) -> tokeira_kernel::ContinueAsNewAdvicePolicy {
    tokeira_kernel::ContinueAsNewAdvicePolicy {
        history_size_threshold_bytes: size,
        history_count_threshold: count,
        total_updates_suggest_threshold: updates,
        target_version_changed_enabled: true,
    }
}

fn arb_advice_policy() -> impl Strategy<Value = tokeira_kernel::ContinueAsNewAdvicePolicy> {
    (0i64..64, 0i64..64, 0u32..8)
        .prop_map(|(size, count, updates)| advice_policy(size, count, updates))
}

/// A start request for the advice properties. Callers that compare two runs
/// clone one instance so the generated identities are shared.
fn advice_start_request(
    now: OffsetDateTime,
    reserved_poller_identity: Option<WorkerIdentity>,
) -> StartRequest {
    let run_id = RunId::new();
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("advice-workflow".into());
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("wf".into()),
        task_queue: TaskQueueName("queue".into()),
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
        workflow_task_timeout: default_workflow_task_timeout(),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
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
        request: request_context("advice-start", now),
        now,
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: reserved_poller_identity.map(Into::into),
        inherited_versioning_info: None,
    }
}

fn advice_start_wft_request(
    state: &WorkflowState,
    history_size_bytes: i64,
    policy: tokeira_kernel::ContinueAsNewAdvicePolicy,
    now: OffsetDateTime,
) -> StartWorkflowTaskRequest {
    let pending = state
        .pending_workflow_task
        .as_ref()
        .expect("a pending workflow task to start");
    StartWorkflowTaskRequest {
        worker_version: None,
        advice_policy: policy,
        logical_seq: pending.logical_seq,
        worker_identity: WorkerIdentity("worker".into()),
        request_id: format!("advice-start-{}", pending.logical_seq.0),
        history_size_bytes,
        deployment_transition: None,
        deployment_transition_revision_number: None,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        polled_task_queue: TaskQueueName("queue".into()),
        now,
    }
}

fn advice_wft_failed_request(
    state: &WorkflowState,
    failure_cause: WorkflowTaskFailedCause,
    history_size_bytes: i64,
    policy: tokeira_kernel::ContinueAsNewAdvicePolicy,
    now: OffsetDateTime,
) -> WorkflowTaskFailedRequest {
    let pending = state
        .pending_workflow_task
        .as_ref()
        .expect("a pending workflow task to fail");
    WorkflowTaskFailedRequest {
        worker_version: None,
        history_size_bytes,
        advice_policy: policy,
        logical_seq: pending.logical_seq,
        started_event_id: pending.started_event_id.unwrap_or(0),
        failure_cause,
        failure_details: None,
        worker_identity: WorkerIdentity("worker".into()),
        request: tokeira_types::RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
        now,
        reset_reapply: Vec::new(),
        terminate_reason: None,
    }
}

/// The Advice carried by the last `WorkflowTaskStarted` event in a transition.
fn started_event_advice(transition: &Transition) -> Option<tokeira_kernel::RecordedAdvice> {
    transition
        .history_events
        .iter()
        .rev()
        .find_map(|event| match &event.kind {
            HistoryEventKind::WorkflowTaskStarted {
                history_size_bytes,
                suggest_continue_as_new,
                suggest_continue_as_new_reasons,
                ..
            } => Some(tokeira_kernel::RecordedAdvice {
                history_size_bytes: *history_size_bytes,
                suggest_continue_as_new: *suggest_continue_as_new,
                suggest_continue_as_new_reasons: suggest_continue_as_new_reasons.clone(),
            }),
            _ => None,
        })
}

fn pending_advice(state: &WorkflowState) -> tokeira_kernel::RecordedAdvice {
    state
        .pending_workflow_task
        .as_ref()
        .expect("a pending workflow task")
        .advice
        .clone()
}

/// Zero the Advice on a transition so two runs can be compared for every
/// other effect (Property 10).
fn without_advice(transition: &Transition) -> Transition {
    let mut masked = transition.clone();
    if let Some(pending) = masked.next_state.pending_workflow_task.as_mut() {
        pending.advice = Default::default();
    }
    for event in masked.history_events.iter_mut() {
        if let HistoryEventKind::WorkflowTaskStarted {
            history_size_bytes,
            suggest_continue_as_new,
            suggest_continue_as_new_reasons,
            ..
        } = &mut event.kind
        {
            *history_size_bytes = 0;
            *suggest_continue_as_new = false;
            suggest_continue_as_new_reasons.clear();
        }
    }
    masked
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: continue-as-new-advice, Property 2: the advice rule is a deterministic function of its operands
    #[test]
    fn property_advice_rule_is_deterministic(
        size in any::<i64>(),
        next_event_id in any::<i64>(),
        in_flight in 0usize..4096,
        completed in any::<u32>(),
        size_threshold in any::<i64>(),
        count_threshold in any::<i64>(),
        update_threshold in any::<u32>(),
    ) {
        use tokeira_kernel::SuggestContinueAsNewReason as Reason;
        let policy = advice_policy(size_threshold, count_threshold, update_threshold);
        let first =
            tokeira_kernel::continue_as_new_advice(size, next_event_id, in_flight, completed, policy);
        let second =
            tokeira_kernel::continue_as_new_advice(size, next_event_id, in_flight, completed, policy);
        prop_assert_eq!(&first, &second);

        let mut expected = Vec::new();
        if size >= size_threshold {
            expected.push(Reason::HistorySizeTooLarge);
        }
        if next_event_id >= count_threshold {
            expected.push(Reason::TooManyHistoryEvents);
        }
        if update_threshold > 0
            && in_flight as u64 + u64::from(completed) >= u64::from(update_threshold)
        {
            expected.push(Reason::TooManyUpdates);
        }
        prop_assert_eq!(&first.suggest_continue_as_new_reasons, &expected);
        prop_assert_eq!(first.suggest_continue_as_new, !expected.is_empty());
        prop_assert_eq!(first.history_size_bytes, size);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: continue-as-new-advice, Property 4: each attempt recomputes from the values at its own start
    #[test]
    fn property_each_attempt_recomputes_from_its_own_start(
        attempts in prop::collection::vec((0i64..64, arb_advice_policy(), any::<bool>()), 1..5),
    ) {
        let now = fixed_now();
        let kernel = kernel();
        let start = kernel
            .apply(LoadedRun::Absent, Command::Start(advice_start_request(now, None)))
            .unwrap();
        let mut state = start.next_state;
        prop_assert_eq!(pending_advice(&state), Default::default());

        let mut size_so_far = 0i64;
        let mut previous_size = 0i64;
        for (index, (size_step, policy, signal_first)) in attempts.into_iter().enumerate() {
            size_so_far += size_step;
            if signal_first && index > 0 {
                // New events after a transient schedule convert the retry back
                // to a persisted attempt-1 task; the Advice must still follow
                // the values supplied to that start.
                let signalled = kernel
                    .apply(
                        LoadedRun::Existing(state.clone()),
                        Command::Signal(SignalRequest {
                            signal_name: "sig".into(),
                            input: payloads("signal"),
                            header: None,
                            links: Vec::new(),
                            request: request_context(&format!("advice-signal-{index}"), now),
                            now,
                        }),
                    )
                    .unwrap();
                state = signalled.next_state;
            }
            let in_flight = state.admitted_updates.len() + state.pending_updates.len();
            let expected = tokeira_kernel::continue_as_new_advice(
                size_so_far,
                state.last_event_id + 1,
                in_flight,
                state.completed_update_count,
                policy,
            );
            let started = kernel
                .apply(
                    LoadedRun::Existing(state.clone()),
                    Command::WorkflowTaskStarted(advice_start_wft_request(
                        &state,
                        size_so_far,
                        policy,
                        now,
                    )),
                )
                .unwrap();
            let recorded = pending_advice(&started.next_state);
            prop_assert_eq!(&recorded, &expected);
            prop_assert!(recorded.history_size_bytes >= previous_size);
            previous_size = recorded.history_size_bytes;
            if let Some(event_advice) = started_event_advice(&started) {
                prop_assert_eq!(&event_advice, &expected);
            }

            let failed = kernel
                .apply(
                    LoadedRun::Existing(started.next_state.clone()),
                    Command::WorkflowTaskFailed(advice_wft_failed_request(
                        &started.next_state,
                        WorkflowTaskFailedCause::UnhandledCommand,
                        size_so_far,
                        policy,
                        now,
                    )),
                )
                .unwrap();
            state = failed.next_state;
            let rescheduled = state
                .pending_workflow_task
                .as_ref()
                .expect("a failed task is rescheduled");
            prop_assert!(rescheduled.started_event_id.is_none());
            prop_assert_eq!(&rescheduled.advice, &Default::default());
        }
    }

    // Feature: continue-as-new-advice, Property 5: successors account for themselves
    #[test]
    fn property_sync_matched_first_task_and_reset_synthesis_derive_by_the_rule(
        policy in arb_advice_policy(),
        reset_size in 0i64..64,
        reset_policy in arb_advice_policy(),
    ) {
        let now = fixed_now();
        let kernel = kernel();

        // A sync-matched first task starts in the start transition with a
        // History Size of 0; its count operand is its own event id (3).
        let mut request = advice_start_request(now, Some(WorkerIdentity("poller".into())));
        request.advice_policy = policy;
        let start = kernel.apply(LoadedRun::Absent, Command::Start(request)).unwrap();
        let recorded = started_event_advice(&start)
            .expect("a sync-matched first task emits its started event");
        let expected = tokeira_kernel::continue_as_new_advice(0, 3, 0, 0, policy);
        prop_assert_eq!(&recorded, &expected);
        prop_assert_eq!(&pending_advice(&start.next_state), &expected);

        // A reset whose fork task was scheduled but not started synthesizes
        // the started event by the rule from the supplied operands.
        let start = kernel
            .apply(LoadedRun::Absent, Command::Start(advice_start_request(now, None)))
            .unwrap();
        let state = start.next_state;
        let expected = tokeira_kernel::continue_as_new_advice(
            reset_size,
            state.last_event_id + 1,
            0,
            state.completed_update_count,
            reset_policy,
        );
        let reset = kernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskFailed(advice_wft_failed_request(
                    &state,
                    WorkflowTaskFailedCause::ResetWorkflow,
                    reset_size,
                    reset_policy,
                    now,
                )),
            )
            .unwrap();
        let synthesized = started_event_advice(&reset)
            .expect("the reset synthesizes the fork task's started event");
        prop_assert_eq!(&synthesized, &expected);
    }

    // Feature: continue-as-new-advice, Property 10: the Advice is advisory
    #[test]
    fn property_advice_changes_nothing_but_the_advice(
        policy_a in arb_advice_policy(),
        policy_b in arb_advice_policy(),
        size in 0i64..64,
        sync_match in any::<bool>(),
    ) {
        let now = fixed_now();
        let kernel = kernel();
        let base = advice_start_request(
            now,
            sync_match.then(|| WorkerIdentity("poller".into())),
        );
        let run = |policy: tokeira_kernel::ContinueAsNewAdvicePolicy| {
            let mut request = base.clone();
            request.advice_policy = policy;
            let start = kernel.apply(LoadedRun::Absent, Command::Start(request)).unwrap();
            let started = if sync_match {
                start.clone()
            } else {
                let state = start.next_state.clone();
                kernel
                    .apply(
                        LoadedRun::Existing(state.clone()),
                        Command::WorkflowTaskStarted(advice_start_wft_request(
                            &state, size, policy, now,
                        )),
                    )
                    .unwrap()
            };
            let completed = kernel
                .apply(
                    LoadedRun::Existing(started.next_state.clone()),
                    Command::WorkflowTaskCompleted(completion_request(
                        &started.next_state,
                        vec![WorkflowCommand::RequestNewWorkflowTask],
                        Default::default(),
                        None,
                        None,
                        false,
                        now,
                    )),
                )
                .unwrap();
            (start, started, completed)
        };
        let (start_a, started_a, completed_a) = run(policy_a);
        let (start_b, started_b, completed_b) = run(policy_b);
        prop_assert_eq!(without_advice(&start_a), without_advice(&start_b));
        prop_assert_eq!(without_advice(&started_a), without_advice(&started_b));
        prop_assert_eq!(without_advice(&completed_a), without_advice(&completed_b));
    }

    // Feature: continue-as-new-advice, Property 11: update counting matches the registry model
    #[test]
    fn property_update_counting_matches_the_registry_model(
        ops in prop::collection::vec((0u8..4, 0u8..3), 1..12),
    ) {
        use std::collections::BTreeSet;
        let now = fixed_now();
        let kernel = kernel();
        let mut state = make_open_state(now);
        let mut admitted: BTreeSet<String> = BTreeSet::new();
        let mut accepted: BTreeSet<String> = BTreeSet::new();
        let mut completed: u32 = 0;
        let mut completed_ids: BTreeSet<String> = BTreeSet::new();
        let mut seq = 70u64;
        for (kind, slot) in ops {
            let update_id = format!("update-{slot}");
            seq += 1;
            match kind {
                // Admission: a duplicate of a live id is refused by the kernel,
                // so the model skips it too.
                0 => {
                    if admitted.contains(&update_id) || accepted.contains(&update_id) {
                        continue;
                    }
                    let transition = kernel
                        .apply(
                            LoadedRun::Existing(state.clone()),
                            Command::Update(UpdateRequest {
                                update_id: update_id.clone(),
                                update_name: "handler".into(),
                                input: payloads("update"),
                                request: request_context(&format!("update-{seq}"), now),
                                now,
                                limits: Default::default(),
                                request_bytes: 0,
                                in_flight_request_bytes: 0,
                                readmit: false,
                                callbacks_without_request_id: false,
                            }),
                        )
                        .unwrap();
                    state = transition.next_state;
                    admitted.insert(update_id);
                }
                // Acceptance moves an id into the accepted set; an id the
                // registry never saw is resurrected as accepted, exactly as
                // the kernel does, while a second acceptance of an accepted id
                // is an invalid transition the kernel refuses. An acceptance or
                // a rejection for a completed update that isn't in flight again
                // fails the task, as v1.31.0's registry finds it completed
                // (`update-refusals` criterion 2.7). So does a rejection of an
                // accepted one (`v132-lifecycle-fidelity` criterion 20.14).
                _ => {
                    let started = with_pending_wft(state.clone(), seq, Some(22), 1);
                    let in_flight = admitted.contains(&update_id) || accepted.contains(&update_id);
                    let refused = kind != 2 && !in_flight && completed_ids.contains(&update_id)
                        || kind == 3 && accepted.contains(&update_id);
                    let body = match kind {
                        1 => {
                            if accepted.contains(&update_id) {
                                continue;
                            }
                            UpdateProtocolBody::Accepted { accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(update_id.clone(), "handler".to_string(), payloads("update"))), update_id: update_id.clone(), sequencing_event_id: 1 }
                        }
                        2 => {
                            if !accepted.contains(&update_id) {
                                continue;
                            }
                            UpdateProtocolBody::Completed { update_id: update_id.clone(), result: payloads("result"), failure: None, identity: String::new(), meta_update_id: Some(update_id.clone()) }
                        }
                        _ => UpdateProtocolBody::Rejected {
                            update_id: update_id.clone(),
                            failure: payload("rejected"),
                            has_request: true,
                        },
                    };
                    let result = kernel.apply(
                        LoadedRun::Existing(started.clone()),
                        Command::WorkflowTaskCompleted(completion_request(
                            &started,
                            vec![WorkflowCommand::ProtocolMessage {
                                message_id: format!("msg-{seq}"),
                                body,
                            }],
                            Default::default(),
                            None,
                            None,
                            false,
                            now,
                        )),
                    );
                    if refused {
                        prop_assert!(
                            matches!(
                                result,
                                Err(Reject::BadUpdateMessage { not_found: false, .. })
                            ),
                            "a message for {} answered {:?}",
                            update_id,
                            result
                        );
                        continue;
                    }
                    state = result.unwrap().next_state;
                    match kind {
                        1 => {
                            admitted.remove(&update_id);
                            accepted.insert(update_id);
                        }
                        2 => {
                            accepted.remove(&update_id);
                            completed += 1;
                            completed_ids.insert(update_id);
                        }
                        _ => {
                            admitted.remove(&update_id);
                        }
                    }
                }
            }
            prop_assert_eq!(
                state.admitted_updates.len() + state.pending_updates.len(),
                admitted.len() + accepted.len()
            );
            prop_assert_eq!(state.completed_update_count, completed);
            prop_assert_eq!(&state.completed_updates, &completed_ids);
        }
    }

    // Feature: continue-as-new-advice, Property 3: recorded Advice is identical on every delivery path
    // (rebuild leg: the rebuilt pending record equals the recorded event)
    #[test]
    fn property_rebuild_copies_the_recorded_advice(
        size in 0i64..64,
        reasons_mask in 0u8..8,
    ) {
        let now = fixed_now();
        let kernel = kernel();
        let start = kernel
            .apply(LoadedRun::Absent, Command::Start(advice_start_request(now, None)))
            .unwrap();
        let mut state = start.next_state.clone();
        let mut history = start.history_events.to_vec();
        if reasons_mask & 4 != 0 {
            // One admitted update makes the update reason reachable at threshold 1.
            let admitted = kernel
                .apply(
                    LoadedRun::Existing(state.clone()),
                    Command::Update(UpdateRequest {
                        update_id: "update-rebuild".into(),
                        update_name: "handler".into(),
                        input: payloads("update"),
                        request: request_context("update-rebuild", now),
                        now,
                        limits: Default::default(),
                        request_bytes: 0,
                        in_flight_request_bytes: 0,
                        readmit: false,
                        callbacks_without_request_id: false,
                    }),
                )
                .unwrap();
            history.extend(admitted.history_events.iter().cloned());
            state = admitted.next_state;
        }
        let policy = advice_policy(
            if reasons_mask & 1 != 0 { 0 } else { i64::MAX },
            if reasons_mask & 2 != 0 { 0 } else { i64::MAX },
            if reasons_mask & 4 != 0 { 1 } else { 0 },
        );
        let started = kernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskStarted(advice_start_wft_request(&state, size, policy, now)),
            )
            .unwrap();
        history.extend(started.history_events.iter().cloned());
        let recorded = pending_advice(&started.next_state);
        prop_assert_eq!(
            recorded.suggest_continue_as_new_reasons.len(),
            usize::from(reasons_mask & 1 != 0) + usize::from(reasons_mask & 2 != 0)
                + usize::from(reasons_mask & 4 != 0)
        );

        let replayed = kernel
            .replay_history_prefix(
                ReplayContext {
                    run_key: state.run_key,
                    namespace_id: state.namespace_id,
                    workflow_id: state.workflow_id.clone(),
                    run_id: state.run_id,
                    deployment: None,
                    build_id: None,
                    parent_run_key: None,
                    parent_workflow_id: None,
                    first_run_started_at: None,
                },
                &history,
            )
            .unwrap();
        prop_assert_eq!(pending_advice(&replayed), recorded);
    }
}

// ─── Reserved event ids and full buffering — properties ───
//
// Generated runs interleave updates, workflow-task starts, completions,
// failures and timeouts with every kind of event recorded from outside the
// task. The kernel's transition check refuses a transition that breaks the
// history rules, so the driver below fails a case on any such refusal; each
// property then restates its rule from what a worker sees.

/// Something that happens to a run, in a generated sequence.
#[derive(Clone, Copy, Debug)]
enum RunStep {
    AdmitUpdate,
    StartTask,
    Complete { reject_update: bool, discards: bool },
    FailTask,
    TimeOutStartToClose,
    TimeOutScheduleToStart,
    Signal,
    ChildStarted,
    ChildCompleted,
    ActivityStarted,
    ActivityCompleted,
    TimerFired,
    ExternalSignalResolved,
    NexusStarted,
    NexusCompleted,
    Pause,
    Unpause,
}

/// The steps that record an event from outside the workflow task.
fn arb_external_step() -> impl Strategy<Value = RunStep> {
    prop_oneof![
        Just(RunStep::Signal),
        Just(RunStep::ChildStarted),
        Just(RunStep::ChildCompleted),
        Just(RunStep::ActivityStarted),
        Just(RunStep::ActivityCompleted),
        Just(RunStep::TimerFired),
        Just(RunStep::ExternalSignalResolved),
        Just(RunStep::NexusStarted),
        Just(RunStep::NexusCompleted),
        Just(RunStep::Pause),
        Just(RunStep::Unpause),
    ]
}

fn arb_run_step() -> impl Strategy<Value = RunStep> {
    prop_oneof![
        3 => Just(RunStep::AdmitUpdate),
        3 => Just(RunStep::StartTask),
        3 => (any::<bool>(), any::<bool>()).prop_map(|(reject_update, discards)| {
            RunStep::Complete { reject_update, discards }
        }),
        1 => Just(RunStep::FailTask),
        1 => Just(RunStep::TimeOutStartToClose),
        1 => Just(RunStep::TimeOutScheduleToStart),
        8 => arb_external_step(),
    ]
}

/// A run whose last workflow task completed at 14 (started 13), with one of
/// each externally-resolved resource pending: a child and an activity not yet
/// started, a started child and activity, a timer, an external signal and a
/// Nexus operation.
fn run_for_steps(now: OffsetDateTime) -> WorkflowState {
    let mut state = make_open_state(now);
    state.previous_started_event_id = 13;
    let state = with_child(state, "child-1", 10, ParentClosePolicy::Abandon, false);
    let state = with_child(state, "child-2", 8, ParentClosePolicy::Abandon, true);
    let state = with_activity(state, "activity-1");
    let mut state = with_activity(state, "activity-2");
    if let Some(activity) = state.activities.get_mut("activity-2") {
        activity.schedule_event_id = 6;
        activity.started_event_id = Some(7);
        activity.started_at = Some(now);
    }
    let state = with_timer(state, "timer-1", now);
    let state = with_pending_external_signal(state, 11);
    with_pending_nexus_operation(state, "op-1")
}

#[derive(Clone, Copy, Debug)]
enum TaskMode {
    Normal,
    Retry,
    Speculative,
}

fn arb_task_mode() -> impl Strategy<Value = TaskMode> {
    prop_oneof![
        Just(TaskMode::Normal),
        Just(TaskMode::Retry),
        Just(TaskMode::Speculative),
    ]
}

/// `run_for_steps` with a pending workflow task of `mode`, started or not.
/// Normal tasks have written their events (15, 16); retry and speculative
/// tasks hold them as reserved ids.
fn run_with_task(mode: TaskMode, started: bool, now: OffsetDateTime) -> WorkflowState {
    let mut state = run_for_steps(now);
    let (task_type, attempt) = match mode {
        TaskMode::Normal => (tokeira_kernel::WorkflowTaskType::Normal, 1),
        TaskMode::Retry => (tokeira_kernel::WorkflowTaskType::Normal, 2),
        TaskMode::Speculative => (tokeira_kernel::WorkflowTaskType::Speculative, 1),
    };
    if matches!(mode, TaskMode::Normal) {
        state.last_event_id = if started { 16 } else { 15 };
    }
    if matches!(mode, TaskMode::Speculative) {
        state.admitted_updates.insert("update-0".into());
    }
    state.workflow_task_attempt = attempt;
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(4),
        scheduled_event_id: 15,
        scheduled_at: now - Duration::seconds(30),
        started_event_id: started.then_some(16),
        started_at: started.then_some(now - Duration::seconds(20)),
        attempt,
    });
    state.next_workflow_task_seq = LogicalTaskSeq(5);
    state
}

/// A starting run: idle, or with a pending task of any mode, started or not.
fn arb_initial_run() -> impl Strategy<Value = WorkflowState> {
    prop_oneof![
        Just(()).prop_map(|()| run_for_steps(fixed_now())),
        (arb_task_mode(), any::<bool>()).prop_map(|(mode, started)| run_with_task(
            mode,
            started,
            fixed_now()
        )),
    ]
}

/// What a step hands the kernel. `Command` is boxed: it is an order of
/// magnitude larger than an activity-start request, and a step is built and
/// consumed once, so the indirection costs nothing the test can observe.
enum StepInput {
    Command(Box<Command>),
    ActivityStart(Box<tokeira_kernel::ActivityStartRequest>),
}

/// The kernel input `step` stands for in `state`, or `None` when it does not
/// apply (no task to start, the child already resolved, ...).
fn step_input(
    state: &WorkflowState,
    step: RunStep,
    index: usize,
    at: OffsetDateTime,
    delivered: &[String],
) -> Option<StepInput> {
    let pending = state.pending_workflow_task.as_ref();
    let started = pending.and_then(|task| task.started_event_id);
    let request = request_context(&format!("step-{index}"), at);
    let child = |want_started: bool| {
        state
            .children
            .values()
            .find(|child| child.started_event_id.is_some() == want_started)
            .cloned()
    };
    let activity = |want_started: bool| {
        state
            .activities
            .values()
            .find(|activity| activity.started_event_id.is_some() == want_started)
            .cloned()
    };
    let command = match step {
        RunStep::AdmitUpdate => Command::Update(UpdateRequest {
            update_id: format!("update-{index}"),
            update_name: "handler".into(),
            input: payloads("input"),
            request,
            now: at,
            limits: Default::default(),
            request_bytes: 0,
            in_flight_request_bytes: 0,
            readmit: false,
            callbacks_without_request_id: false,
        }),
        RunStep::StartTask => {
            let task = pending.filter(|task| task.started_event_id.is_none())?;
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: task.logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: format!("start-{index}"),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: at,
            })
        }
        RunStep::Complete {
            reject_update,
            discards,
        } => {
            started?;
            let rejected = state.admitted_updates.iter().min().cloned();
            let commands = match (reject_update, rejected) {
                (true, Some(update_id)) => vec![WorkflowCommand::ProtocolMessage {
                    message_id: format!("reject-{index}"),
                    body: UpdateProtocolBody::Rejected {
                        update_id,
                        failure: payload("rejected"),
                        has_request: true,
                    },
                }],
                _ => Vec::new(),
            };
            let mut request =
                completion_request(state, commands, Default::default(), None, None, false, at);
            request.client_discards_speculative_with_events = discards;
            // The updates the worker was sent with this task: unprocessed ones
            // are rejected by the server once it completes, as the runtime
            // does when it stamps them.
            request.delivered_update_ids = delivered.to_vec();
            Command::WorkflowTaskCompleted(request)
        }
        RunStep::FailTask => Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
            worker_version: None,
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq: pending?.logical_seq,
            started_event_id: started?,
            failure_cause: WorkflowTaskFailedCause::NonDeterminismError,
            failure_details: None,
            worker_identity: WorkerIdentity("worker".into()),
            request,
            now: at,
            reset_reapply: Vec::new(),
            terminate_reason: None,
        }),
        RunStep::TimeOutStartToClose => {
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: pending?.logical_seq,
                started_event_id: started?,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: at,
            })
        }
        RunStep::TimeOutScheduleToStart => {
            let task = pending.filter(|task| task.started_event_id.is_none())?;
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: task.logical_seq,
                started_event_id: 0,
                timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
                now: at,
            })
        }
        RunStep::Signal => Command::Signal(SignalRequest {
            signal_name: "sig".into(),
            input: payloads("signal"),
            header: None,
            links: Vec::new(),
            request,
            now: at,
        }),
        RunStep::ChildStarted => {
            let child = child(false)?;
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: child.child_workflow_id,
                initiated_event_id: child.initiated_event_id,
                result: ChildStartResult::Started {
                    child_run_id: RunId::new(),
                    workflow_type: child.workflow_type,
                },
                now: at,
            })
        }
        RunStep::ChildCompleted => Command::ChildResolved(ChildResolvedRequest {
            resolved_run_id: None,
            child_workflow_id: child(true)?.child_workflow_id,
            resolution: ChildResolution::Completed {
                result: payloads("child-result"),
            },
            now: at,
        }),
        RunStep::ActivityStarted => {
            return Some(StepInput::ActivityStart(Box::new(
                tokeira_kernel::ActivityStartRequest {
                    request_id: None,
                    activity_id: activity(false)?.activity_id,
                    identity: WorkerIdentity("activity-worker".into()),
                    principal: None,
                    deployment: None,
                    worker_version: None,
                    mode: tokeira_kernel::ActivityStartMode::Poll,
                    now: at,
                },
            )));
        }
        RunStep::ActivityCompleted => Command::ActivityResolved(ActivityResolvedRequest {
            worker_version: None,
            activity_id: activity(true)?.activity_id,
            resolution: ActivityResolution::Completed {
                result: payloads("activity-result"),
            },
            worker_identity: None,
            request,
            now: at,
        }),
        RunStep::TimerFired => Command::TimerDue(TimerDueRequest {
            timer_id: state.timers.keys().next()?.clone(),
            fired_at: at,
        }),
        RunStep::ExternalSignalResolved => {
            Command::ExternalSignalResolved(ExternalSignalResolvedRequest {
                target_namespace: None,
                initiated_event_id: *state.pending_external_signals.keys().next()?,
                result: ExternalSignalResult::Signaled,
                now: at,
            })
        }
        RunStep::NexusStarted => {
            let operation = state
                .pending_nexus_operations
                .values()
                .find(|operation| !operation.started)?;
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation.operation_id.clone(),
                scheduled_event_id: operation.scheduled_event_id,
                resolution: NexusResolution::Started {
                    operation_token: "token".into(),
                    links: Vec::new(),
                },
                now: at,
            })
        }
        RunStep::NexusCompleted => {
            let operation = state.pending_nexus_operations.values().next()?;
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: operation.operation_id.clone(),
                scheduled_event_id: operation.scheduled_event_id,
                resolution: NexusResolution::Completed {
                    result: payloads("nexus-result"),
                    links: Vec::new(),
                },
                now: at,
            })
        }
        RunStep::Pause => {
            if state.status == ExecutionStatus::Paused {
                return None;
            }
            Command::PauseWorkflow(PauseWorkflowRequest {
                identity: "operator".into(),
                reason: "pause".into(),
                request,
                now: at,
            })
        }
        RunStep::Unpause => {
            if state.status != ExecutionStatus::Paused {
                return None;
            }
            Command::UnpauseWorkflow(UnpauseWorkflowRequest {
                identity: "operator".into(),
                reason: "resume".into(),
                request,
                now: at,
            })
        }
    };
    Some(StepInput::Command(Box::new(command)))
}

/// One applied step: the state it was applied to and what it produced.
struct AppliedStep {
    step: RunStep,
    prior: WorkflowState,
    transition: Transition,
}

/// Apply `steps` in order from `initial`, skipping a step whose precondition
/// does not hold. Any history-integrity refusal fails the case.
fn drive(
    initial: WorkflowState,
    steps: &[RunStep],
) -> Result<Vec<AppliedStep>, proptest::test_runner::TestCaseError> {
    let start = fixed_now();
    let mut state = initial;
    let mut applied = Vec::new();
    // The updates admitted when the current task started — what its worker
    // was sent.
    let mut delivered: Vec<String> = if state
        .pending_workflow_task
        .as_ref()
        .is_some_and(|task| task.started_event_id.is_some())
    {
        state.admitted_updates.iter().cloned().collect()
    } else {
        Vec::new()
    };
    delivered.sort();
    for (index, step) in steps.iter().enumerate() {
        let at = start + Duration::seconds(index as i64 + 1);
        let Some(input) = step_input(&state, *step, index, at, &delivered) else {
            continue;
        };
        if matches!(step, RunStep::StartTask) {
            let mut admitted: Vec<String> = state.admitted_updates.iter().cloned().collect();
            admitted.sort();
            delivered = admitted;
        }
        let result = match input {
            StepInput::Command(command) => {
                BasicKernel.apply(LoadedRun::Existing(state.clone()), *command)
            }
            StepInput::ActivityStart(request) => {
                BasicKernel.apply_activity_started(LoadedRun::Existing(state.clone()), *request)
            }
        };
        match result {
            Ok(transition) => {
                let next = transition.next_state.clone();
                applied.push(AppliedStep {
                    step: *step,
                    prior: state,
                    transition,
                });
                state = next;
            }
            Err(Reject::HistoryIntegrity(message)) => {
                return Err(proptest::test_runner::TestCaseError::fail(format!(
                    "step {index} ({step:?}) was refused: {message}"
                )));
            }
            // The step's precondition did not hold in this state.
            Err(_) => {}
        }
    }
    Ok(applied)
}

fn same_task(prior: Option<&PendingWorkflowTask>, next: Option<&PendingWorkflowTask>) -> bool {
    matches!((prior, next), (Some(prior), Some(next)) if prior.logical_seq == next.logical_seq)
}

/// Whether `kind` records something that schedules a workflow task when none
/// is pending. An activity starting, a pause and an options update do not.
fn wakes_the_workflow(kind: &HistoryEventKind) -> bool {
    matches!(
        kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
            | HistoryEventKind::WorkflowExecutionCancelRequested { .. }
            | HistoryEventKind::WorkflowExecutionUnpaused { .. }
            | HistoryEventKind::TimerFired { .. }
            | HistoryEventKind::ActivityTaskCompleted { .. }
            | HistoryEventKind::ActivityTaskFailed { .. }
            | HistoryEventKind::ActivityTaskTimedOut { .. }
            | HistoryEventKind::ActivityTaskCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionStarted { .. }
            | HistoryEventKind::StartChildWorkflowExecutionFailed { .. }
            | HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
            | HistoryEventKind::ChildWorkflowExecutionFailed { .. }
            | HistoryEventKind::ChildWorkflowExecutionCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
            | HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }
            | HistoryEventKind::SignalExternalWorkflowExecutionFailed { .. }
            | HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { .. }
            | HistoryEventKind::NexusOperationStarted { .. }
            | HistoryEventKind::NexusOperationCompleted { .. }
            | HistoryEventKind::NexusOperationFailed { .. }
            | HistoryEventKind::NexusOperationCanceledWithFailure { .. }
            | HistoryEventKind::NexusOperationCanceled { .. }
            | HistoryEventKind::NexusOperationTimedOut { .. }
            | HistoryEventKind::NexusOperationCancelRequestCompleted { .. }
            | HistoryEventKind::NexusOperationCancelRequestFailed { .. }
    )
}

fn is_completion(kind: &HistoryEventKind) -> bool {
    matches!(
        kind,
        HistoryEventKind::ActivityTaskCompleted { .. }
            | HistoryEventKind::ActivityTaskFailed { .. }
            | HistoryEventKind::ActivityTaskTimedOut { .. }
            | HistoryEventKind::ActivityTaskCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
            | HistoryEventKind::ChildWorkflowExecutionFailed { .. }
            | HistoryEventKind::ChildWorkflowExecutionCanceled { .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
            | HistoryEventKind::NexusOperationCompleted { .. }
            | HistoryEventKind::NexusOperationFailed { .. }
            | HistoryEventKind::NexusOperationCanceledWithFailure { .. }
            | HistoryEventKind::NexusOperationCanceled { .. }
            | HistoryEventKind::NexusOperationTimedOut { .. }
    )
}

fn variant_name(kind: &HistoryEventKind) -> String {
    format!("{kind:?}")
        .split([' ', '{', '('])
        .next()
        .unwrap_or_default()
        .to_owned()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: kernel-event-buffering, Property 6 — an externally-originated
    // event recorded while a task of any mode is started buffers.
    #[test]
    fn external_events_buffer_during_a_started_task(
        mode in arb_task_mode(),
        step in arb_external_step(),
    ) {
        let mut state = run_with_task(mode, true, fixed_now());
        if matches!(step, RunStep::Unpause) {
            state.status = ExecutionStatus::Paused;
        }
        let applied = drive(state, &[step])?;
        prop_assume!(!applied.is_empty());
        let applied = &applied[0];
        prop_assert!(
            applied.transition.history_events.is_empty(),
            "{step:?} appended {:?}",
            applied.transition.history_events
        );
        prop_assert_eq!(
            applied.transition.next_state.last_event_id,
            applied.prior.last_event_id
        );
        prop_assert!(
            applied.transition.next_state.buffered_events.len()
                > applied.prior.buffered_events.len()
        );
    }

    // Feature: kernel-event-buffering, Property 7 — a flush emits the
    // non-completion events in admission order, then the completions in
    // admission order, with contiguous ids.
    #[test]
    fn flush_puts_completions_last(
        steps in prop::collection::vec(arb_external_step(), 1..12),
    ) {
        let initial = run_with_task(TaskMode::Normal, true, fixed_now());
        let applied = drive(initial.clone(), &steps)?;
        let state = applied
            .last()
            .map(|step| step.transition.next_state.clone())
            .unwrap_or(initial);
        prop_assume!(!state.buffered_events.is_empty());
        let buffered: Vec<String> = state
            .buffered_events
            .iter()
            .filter(|event| !is_completion(&event.kind))
            .chain(state.buffered_events.iter().filter(|event| is_completion(&event.kind)))
            .map(|event| variant_name(&event.kind))
            .collect();
        let completed = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(completion_request(
                    &state,
                    Vec::new(),
                    Default::default(),
                    None,
                    None,
                    false,
                    fixed_now() + Duration::minutes(1),
                )),
            )
            .unwrap();
        // WorkflowTaskCompleted, the flushed batch, then a follow-up task
        // (unless the run is paused).
        let flushed: Vec<String> = completed.history_events[1..=buffered.len()]
            .iter()
            .map(|event| variant_name(&event.kind))
            .collect();
        prop_assert_eq!(flushed, buffered);
        for (offset, event) in completed.history_events.iter().enumerate() {
            prop_assert_eq!(event.event_id, state.last_event_id + 1 + offset as i64);
        }
    }

    // Feature: kernel-event-buffering, Property 8 — a flushed completion names
    // the real id of the started event flushed with it, and no flushed event
    // carries the buffered sentinel.
    #[test]
    fn flushed_completions_name_their_started_event(
        steps in prop::collection::vec(arb_external_step(), 1..12),
    ) {
        let initial = run_with_task(TaskMode::Normal, true, fixed_now());
        let applied = drive(initial.clone(), &steps)?;
        let state = applied
            .last()
            .map(|step| step.transition.next_state.clone())
            .unwrap_or(initial);
        prop_assume!(!state.buffered_events.is_empty());
        let completed = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(completion_request(
                    &state,
                    Vec::new(),
                    Default::default(),
                    None,
                    None,
                    false,
                    fixed_now() + Duration::minutes(1),
                )),
            )
            .unwrap();
        let mut started_by_origin = std::collections::HashMap::new();
        for event in &completed.history_events {
            match &event.kind {
                HistoryEventKind::ActivityTaskStarted { scheduled_event_id, .. } | HistoryEventKind::ActivityTaskStartedWithVersion { scheduled_event_id, .. } => {
                    started_by_origin.insert(*scheduled_event_id, event.event_id);
                }
                HistoryEventKind::ChildWorkflowExecutionStarted { initiated_event_id, .. } => {
                    started_by_origin.insert(*initiated_event_id, event.event_id);
                }
                HistoryEventKind::ActivityTaskCompleted {
                    scheduled_event_id: origin,
                    started_event_id,
                    ..
                }
                | HistoryEventKind::ChildWorkflowExecutionCompleted {
                    initiated_event_id: origin,
                    started_event_id,
                    ..
                } => {
                    prop_assert_ne!(*started_event_id, tokeira_kernel::BUFFERED_EVENT_ID);
                    if let Some(real) = started_by_origin.get(origin) {
                        prop_assert_eq!(started_event_id, real);
                    }
                }
                _ => {}
            }
        }
        // A child still pending after the flush holds its real started id.
        for child in completed.next_state.children.values() {
            prop_assert_ne!(child.started_event_id, Some(tokeira_kernel::BUFFERED_EVENT_ID));
        }
    }

    // Feature: kernel-event-buffering, Property 9 — while the same task stays
    // started across a transition, the transition appends nothing.
    #[test]
    fn started_task_history_is_frozen(
        initial in arb_initial_run(),
        steps in prop::collection::vec(arb_run_step(), 1..48),
    ) {
        for applied in drive(initial, &steps)? {
            let prior = applied.prior.pending_workflow_task.as_ref();
            let next = applied.transition.next_state.pending_workflow_task.as_ref();
            let stays_started = same_task(prior, next)
                && prior.is_some_and(|task| task.started_event_id.is_some())
                && next.is_some_and(|task| task.started_event_id.is_some());
            if stays_started {
                prop_assert!(
                    applied.transition.history_events.is_empty(),
                    "{:?} appended under a started task: {:?}",
                    applied.step,
                    applied.transition.history_events
                );
            }
        }
    }

    // Feature: speculative-wft, Property 7 — event ids stay unique and
    // contiguous, no other event takes the ids a speculative or started retry
    // task reserved, and a written task lands on exactly those ids.
    #[test]
    fn reserved_ids_are_never_shared(
        initial in arb_initial_run(),
        steps in prop::collection::vec(arb_run_step(), 1..48),
    ) {
        let mut next_id = initial.last_event_id + 1;
        for applied in drive(initial, &steps)? {
            for event in &applied.transition.history_events {
                prop_assert_eq!(event.event_id, next_id);
                next_id += 1;
            }
            let Some(task) = applied.prior.pending_workflow_task.as_ref() else {
                continue;
            };
            let reserves = task.task_type == tokeira_kernel::WorkflowTaskType::Speculative
                || (task.attempt > 1 && task.started_event_id.is_some());
            if !reserves {
                continue;
            }
            let next = applied.transition.next_state.pending_workflow_task.as_ref();
            let still_claims = same_task(Some(task), next)
                && next.is_some_and(|next| {
                    next.scheduled_event_id == task.scheduled_event_id
                        && next.started_event_id == task.started_event_id
                });
            for event in &applied.transition.history_events {
                let own_scheduled = matches!(
                    &event.kind,
                    HistoryEventKind::WorkflowTaskScheduled { logical_seq, .. }
                        if *logical_seq == task.logical_seq
                );
                let own_started = matches!(
                    &event.kind,
                    HistoryEventKind::WorkflowTaskStarted { logical_seq, .. }
                        if *logical_seq == task.logical_seq
                );
                if own_scheduled {
                    prop_assert_eq!(event.event_id, task.scheduled_event_id);
                } else if own_started {
                    prop_assert_eq!(Some(event.event_id), task.started_event_id);
                } else if still_claims {
                    prop_assert!(
                        event.event_id != task.scheduled_event_id
                            && Some(event.event_id) != task.started_event_id,
                        "{:?} took a reserved id: {:?}",
                        applied.step,
                        event
                    );
                }
            }
        }
    }

    // Feature: speculative-wft, Property 8 — an externally-originated event
    // recorded while a speculative task is scheduled converts the task first:
    // its Scheduled event takes the reserved id, with the task's own time and
    // attempt.
    #[test]
    fn scheduled_speculative_task_converts_before_any_external_event(
        step in arb_external_step(),
    ) {
        let mut state = run_with_task(TaskMode::Speculative, false, fixed_now());
        if matches!(step, RunStep::Unpause) {
            state.status = ExecutionStatus::Paused;
        }
        let task = state.pending_workflow_task.clone().unwrap();
        let applied = drive(state, &[step])?;
        prop_assume!(!applied.is_empty());
        let events = &applied[0].transition.history_events;
        prop_assert!(events.len() >= 2, "{step:?} produced {events:?}");
        prop_assert_eq!(events[0].event_id, task.scheduled_event_id);
        prop_assert_eq!(events[0].happened_at, task.scheduled_at);
        let is_own_scheduled = matches!(
            &events[0].kind,
            HistoryEventKind::WorkflowTaskScheduled { logical_seq, attempt: 1, .. }
                if *logical_seq == task.logical_seq
        );
        prop_assert!(is_own_scheduled, "{step:?} did not convert first: {events:?}");
        let converted = applied[0].transition.next_state.pending_workflow_task.clone().unwrap();
        prop_assert_eq!(converted.task_type, tokeira_kernel::WorkflowTaskType::Normal);
        prop_assert_eq!(converted.scheduled_event_id, task.scheduled_event_id);
    }

    // Feature: speculative-wft, Property 9 — whenever no task is pending on a
    // running, unpaused run, every event that wakes the workflow was delivered
    // to a worker that completed a task after it.
    #[test]
    fn nothing_recorded_is_stranded(
        initial in arb_initial_run(),
        steps in prop::collection::vec(arb_run_step(), 1..48),
    ) {
        let mut history: Vec<HistoryEvent> = Vec::new();
        for applied in drive(initial, &steps)? {
            history.extend(applied.transition.history_events.iter().cloned());
            let next = &applied.transition.next_state;
            if next.is_open()
                && next.status != ExecutionStatus::Paused
                && next.pending_workflow_task.is_none()
            {
                for event in history.iter().filter(|event| wakes_the_workflow(&event.kind)) {
                    prop_assert!(
                        event.event_id <= next.previous_started_event_id,
                        "after {:?}, event {} {} is past the last completed task ({}) and no task is pending",
                        applied.step,
                        event.event_id,
                        variant_name(&event.kind),
                        next.previous_started_event_id
                    );
                }
            }
        }
    }

    // Feature: speculative-wft, Property 11 — preservation: an event may take
    // a scheduled retry task's reserved id, and the task gets new ids as a
    // normal attempt-1 task when it starts.
    #[test]
    fn scheduled_retry_task_is_renumbered_at_start(
        attempt in 2u32..6,
        signals in 1usize..4,
    ) {
        let mut state = run_with_task(TaskMode::Retry, false, fixed_now());
        state.workflow_task_attempt = attempt;
        if let Some(task) = state.pending_workflow_task.as_mut() {
            task.attempt = attempt;
        }
        let mut steps = vec![RunStep::Signal; signals];
        steps.push(RunStep::StartTask);
        let applied = drive(state.clone(), &steps)?;
        prop_assert_eq!(applied.len(), signals + 1);
        let start = &applied[signals].transition;
        let first_new = state.last_event_id + 1 + signals as i64;
        prop_assert_eq!(
            start.history_events.iter().map(|event| event.event_id).collect::<Vec<_>>(),
            vec![first_new, first_new + 1]
        );
        let renumbered = start.next_state.pending_workflow_task.clone().unwrap();
        prop_assert_eq!(renumbered.attempt, 1);
        prop_assert_eq!(renumbered.scheduled_event_id, first_new);
        prop_assert_eq!(renumbered.started_event_id, Some(first_new + 1));
    }
}

#[test]
fn earlier_override_bytes_still_decode() {
    let version = WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: "b".into(),
    };
    for (bytes, expected) in [
        (
            &[0, 1, b'd', 1, b'b'][..],
            VersioningOverride::Pinned {
                version: version.clone(),
            },
        ),
        (&[1][..], VersioningOverride::AutoUpgrade),
        (
            &[2, 1, b'd', 1, b'b'][..],
            VersioningOverride::OneTime {
                target: version.clone(),
            },
        ),
        (
            &[3, 1, b'd', 1, b'b', 84][..],
            VersioningOverride::PinnedUnrecognised {
                version,
                behavior: 42,
            },
        ),
    ] {
        assert_eq!(
            postcard::from_bytes::<VersioningOverride>(bytes).unwrap(),
            expected
        );
        assert_eq!(postcard::to_allocvec(&expected).unwrap(), bytes);
    }
    assert_eq!(
        postcard::from_bytes::<VersioningOverrideChange>(&[2]).unwrap(),
        VersioningOverrideChange::SetImpliedPinned
    );
}

proptest! {
    // Feature: v132-worker-deployments, Property 1: one-time override lifecycle
    // The first exact deployment and build match consumes the move in live state and replay.
    #[test]
    fn one_time_override_lifecycle(
        target in arb_worker_deployment_version_ref(),
        reports in prop::collection::vec((0..4u8, arb_versioning_behavior()), 1..9),
    ) {
        let now = fixed_now();
        let kernel = kernel();
        let mut start = advice_start_request(now, None);
        let movement = VersioningOverride::OneTime { target: target.clone() };
        start.versioning_override = Some(movement.clone());
        let started = kernel.apply(LoadedRun::Absent, Command::Start(start)).unwrap();
        let mut history = started.history_events.to_vec();
        let mut state = started.next_state;
        prop_assert_eq!(state.worker_deployment_name.as_ref(), Some(&target.deployment_name));
        let mut pending = true;
        for (case, behavior) in reports {
            let request = advice_start_wft_request(&state, 0, tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0, now);
            let started = kernel.apply(LoadedRun::Existing(state), Command::WorkflowTaskStarted(request)).unwrap();
            history.extend(started.history_events.iter().cloned());
            let mut reported = target.clone();
            match case {
                1 => reported.deployment_name.push('x'),
                2 => reported.build_id.push('x'),
                _ => {}
            }
            let version = (case != 3).then_some(reported);
            pending &= version.as_ref() != Some(&target);
            let mut completion = completion_request(&started.next_state, vec![], Default::default(), None, version.clone(), true, now);
            completion.versioning_behavior = behavior;
            completion.worker_deployment_name = version.as_ref().map(|v| v.deployment_name.clone());
            let completed = kernel.apply(LoadedRun::Existing(started.next_state), Command::WorkflowTaskCompleted(completion)).unwrap();
            prop_assert_eq!(completed.history_events.len(), 2);
            history.extend(completed.history_events.iter().cloned());
            state = completed.next_state;
            prop_assert_eq!(state.versioning_override(), pending.then_some(&movement));
            prop_assert_eq!(state.effective_behavior(), if pending {VersioningBehavior::Pinned} else {behavior});
            let expected = if pending {Some(&target)} else if behavior == VersioningBehavior::Unspecified {None} else {version.as_ref()};
            prop_assert_eq!(state.effective_deployment(), expected);
            let replay = kernel.replay_history_prefix(ReplayContext {
                run_key: state.run_key, namespace_id: state.namespace_id,
                workflow_id: state.workflow_id.clone(), run_id: state.run_id,
                deployment: None, build_id: None, parent_run_key: None,
                parent_workflow_id: None, first_run_started_at: None,
            }, &history).unwrap();
            prop_assert_eq!(&state.versioning_info, &replay.versioning_info);
            prop_assert_eq!(&state.worker_deployment_name, &replay.worker_deployment_name);
        }
    }
}

#[test]
fn reset_reapplies_the_pending_one_time_override() {
    let now = fixed_now();
    let state = with_pending_wft(make_open_state(now), 5, Some(19), 1);
    let movement = VersioningOverride::OneTime {
        target: WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: "b".into(),
        },
    };
    let options = HistoryEventKind::WorkflowExecutionOptionsUpdated {
        identity: "operator".into(),
        versioning_override: FieldChange::Set(movement.clone()),
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: vec![],
        attached_links: vec![],
        attached_request_id: None,
        priority: FieldChange::Unchanged,
    };
    let fork = tokeira_kernel::ResetFork {
        base_run_id: RunId::new(),
        request: ResetRequest {
            fork_event_id: state.last_event_id + 1,
            new_run_id: state.run_id,
            reapply_exclude_signal: false,
            reapply_exclude_update: false,
            reapply_exclude_nexus: false,
            reapply_exclude_all: false,
            post_reset_options: vec![],
            expected_current_run_key: None,
            reason: "reset".into(),
            request: request_context("reset", now),
            now,
        },
        reapply: vec![tokeira_kernel::ReappliedEvent {
            kind: options,
            happened_at: now,
        }],
        workflow_task_failure: Payload::new("fork"),
        activity_failures: Default::default(),
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
    };
    let reset = BasicKernel.prepare_reset_fork(state, fork).unwrap();
    assert_eq!(reset.next_state.versioning_override(), Some(&movement));
    assert_eq!(reset.next_state.effective_deployment(), movement.target());
}
