// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]
use std::collections::BTreeMap;

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    ActivityControlTarget, ActivityOp, ActivityPauseInfo, ActivityPriorityPatch,
    ActivityResolvedRequest, ActivityState, BasicKernel, CallbackAttemptOutcome,
    CallbackCompletionOutcome, CallbackSpec, CallbackState, CallbackTrigger, CancelRequest,
    ChildResolution, ChildResolvedRequest, ChildStartConfirmedRequest, ChildStartResult,
    ChildWorkflowState, Command, CompletionCallback, CompletionCallbackAttemptedRequest,
    DispatchOp, ExternalCancelResolvedRequest, ExternalCancelResult, ExternalSignalResolvedRequest,
    ExternalSignalResult, ExternalWorkflowExecution, FieldChange, Link, LoadedRun, MemoPatch,
    NexusCancellationAttemptOutcome, NexusCancellationAttemptedRequest,
    NexusCancellationRetryRequest, NexusCompletionOutcome, NexusOperationCancellationState,
    NexusOperationResolvedRequest, NexusOperationRetryRequest, NexusResolution, NexusTimeoutType,
    OfferedBuild, OperationIncarnation, OperationKey, OperationKind, ParentClosePolicy,
    PauseActivityRequest, PauseInfo, PauseWorkflowRequest, PendingExternalCancel,
    PendingExternalSignal, PendingNexusOperation, PendingUpdate, PendingWorkflowTask, Priority,
    PriorityPatch, Reject, ReplayContext, ResetActivityRequest, ResetRequest, RetryState,
    SearchAttributesPatch, SignalRequest, SignalWithStartRequest, StartDeploymentTransitionRequest,
    StartRequest, StartWorkflowTaskRequest, TerminateOnWorkflowTaskFailedRequest, TerminateRequest,
    TimerDueRequest, TimerState, Transition, UnpauseActivityRequest, UnpauseWorkflowRequest,
    UpdateActivityOptionsRequest, UpdateExecutionOptionsRequest, UpdateProtocolBody, UpdateRequest,
    VersionTarget, VersioningBehavior, VersioningOverride, VersioningOverrideChange,
    WORKFLOW_START_DELAY_TIMER_ID, WorkerDeploymentVersionRef, WorkerVersionStamp, WorkflowCommand,
    WorkflowExecutionTimedOutRequest, WorkflowIdReusePolicy, WorkflowStartDelayElapsedRequest,
    WorkflowState, WorkflowTaskCompletedRequest, WorkflowTaskFailedCause,
    WorkflowTaskFailedRequest, WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType,
    WorkflowTaskWorkerVersion, WorkflowTimeoutType, WorkflowVersioningInfo,
    event::{HistoryEvent, HistoryEventKind},
    kernel::Kernel,
};
use tokeira_types::{
    EventPrincipal, ExecutionStatus, Headers, LogicalTaskSeq, Memo, NamespaceId, Payload, Payloads,
    RequestContext, RequestId, RetryPolicy, RunId, RunKey, SearchAttrValue, SearchAttributes,
    ShardEpoch, StickyAffinity, TaskQueueName, TransitionSeq, WorkerIdentity, WorkflowId,
    WorkflowTaskToken, WorkflowType,
};

fn now() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
}

fn payload(data: &str) -> Payload {
    Payload::new(data.as_bytes().to_vec())
}

fn payloads(data: &str) -> Payloads {
    Payloads(vec![payload(data)])
}

fn memo() -> Memo {
    Memo(BTreeMap::from([("memo".into(), payload("memo-value"))]))
}

fn search_attributes() -> SearchAttributes {
    SearchAttributes(BTreeMap::from([(
        "keyword".into(),
        SearchAttrValue::Keyword("value".into()),
    )]))
}

fn retry_policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::seconds(1),
        backoff_coefficient: 2.0,
        maximum_interval: Some(Duration::seconds(10)),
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

fn request_context(id: &str) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        caller_identity: Some("tester".into()),
        principal: None,
        received_at: now(),
    }
}

fn make_start_request() -> StartRequest {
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
        input: payloads("start-input"),
        header: None,
        memo: memo(),
        search_attributes: search_attributes(),
        workflow_execution_timeout: Some(Duration::minutes(10)),
        workflow_run_timeout: Some(Duration::minutes(5)),
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: Some(retry_policy()),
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
        first_run_started_at: Some(now()),
        request: request_context("start-req"),
        now: now(),
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

fn make_signal_with_start_request() -> SignalWithStartRequest {
    let start = make_start_request();
    SignalWithStartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: start.run_key,
        namespace_id: start.namespace_id,
        workflow_id: start.workflow_id,
        run_id: start.run_id,
        workflow_type: start.workflow_type,
        task_queue: start.task_queue,
        deployment: start.deployment,
        build_id: start.build_id,
        versioning_override: start.versioning_override,
        header: start.header,
        workflow_start_delay: start.workflow_start_delay,
        user_metadata: start.user_metadata,
        links: start.links,
        priority: start.priority,
        client_cron_schedule: start.client_cron_schedule,
        cron_schedule: start.cron_schedule,
        input: start.input,
        memo: start.memo,
        search_attributes: start.search_attributes,
        workflow_execution_timeout: start.workflow_execution_timeout,
        workflow_run_timeout: start.workflow_run_timeout,
        workflow_task_timeout: start.workflow_task_timeout,
        retry_policy: start.retry_policy,
        conflict_policy: start.conflict_policy,
        reuse_policy: start.reuse_policy,
        attempt: start.attempt,
        continued_execution_run_id: start.continued_execution_run_id,
        first_execution_run_id: start.first_execution_run_id,
        parent_run_key: start.parent_run_key,
        parent_workflow_id: start.parent_workflow_id,
        parent_run_id: start.parent_run_id,
        parent_namespace_id: start.parent_namespace_id,
        parent_namespace_name: None,
        parent_initiated_event_id: start.parent_initiated_event_id,
        root_workflow_id: start.root_workflow_id,
        root_run_id: start.root_run_id,
        original_execution_run_id: start.original_execution_run_id,
        continued_failure: start.continued_failure,
        last_completion_result: start.last_completion_result,
        first_run_started_at: start.first_run_started_at,
        request: start.request,
        now: start.now,
        signal_name: "sig".into(),
        signal_input: payloads("signal-input"),
    }
}

fn replay_context_from_start(start: &StartRequest) -> ReplayContext {
    ReplayContext {
        run_key: start.run_key,
        namespace_id: start.namespace_id,
        workflow_id: start.workflow_id.clone(),
        run_id: start.run_id,
        deployment: start.deployment.clone(),
        build_id: start.build_id.clone(),
        parent_run_key: start.parent_run_key,
        parent_workflow_id: start.parent_workflow_id.clone(),
        first_run_started_at: start.first_run_started_at,
    }
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]

    // Feature: projection-accumulator, Property 3: new run boundaries
    // All fresh constructors and replay begin ready empty regardless of raw supplied attributes.
    #[test]
    fn projection_accumulator_fresh_constructors_are_ready_empty(
        values in proptest::collection::vec("[ab]{0,8}", 0..16),
    ) {
        let mut start = make_start_request();
        start.search_attributes.0.insert("TemporalUsedWorkerDeploymentVersions".into(), SearchAttrValue::KeywordList(values.clone()));
        let mut signal = make_signal_with_start_request();
        signal.search_attributes.0.insert("TemporalUsedWorkerDeploymentVersions".into(), SearchAttrValue::KeywordList(values));
        for command in [
            Command::Start(start.clone()),
            Command::StartAndUpdate(tokeira_kernel::StartAndUpdateRequest { start: start.clone(), update_id: "update".into() }),
            Command::SignalWithStart(signal),
        ] {
            let transition = kernel().apply(LoadedRun::Absent, command).unwrap();
            proptest::prop_assert_eq!(transition.next_state.used_worker_deployment_versions, Some(Vec::new()));
            let replayed = kernel().replay_history_prefix(replay_context_from_start(&start), &transition.history_events).unwrap();
            proptest::prop_assert_eq!(replayed.used_worker_deployment_versions, Some(Vec::new()));
        }
    }
}

fn history_event(
    event_id: i64,
    happened_at: OffsetDateTime,
    kind: HistoryEventKind,
) -> HistoryEvent {
    HistoryEvent {
        event_group_markers: Vec::new(),
        user_metadata: None,
        event_id,
        happened_at,
        kind,
    }
}

fn make_open_state() -> WorkflowState {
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
        transition_seq: TransitionSeq(5),
        last_event_id: 9,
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
        memo: memo(),
        search_attributes: search_attributes(),
        workflow_execution_timeout: Some(Duration::minutes(10)),
        workflow_run_timeout: Some(Duration::minutes(5)),
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: Some(retry_policy()),
        attempt: 1,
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
        started_at: now() - Duration::minutes(3),
        first_run_started_at: Some(now() - Duration::minutes(3)),
        closed_at: None,
        close_result: None,
        close_failure: None,
        request_id_infos: std::collections::BTreeMap::new(),
        buffered_events: Vec::new(),
        auto_reset_points: Vec::new(),
    }
}

#[test]
fn replay_history_reconstructs_workflow_task_lifecycle() {
    let kernel = BasicKernel;
    let start = make_start_request();
    let ctx = replay_context_from_start(&start);
    let worker = WorkerIdentity("worker".into());
    let started_at = now();
    let events = vec![
        history_event(
            1,
            started_at,
            HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: start.workflow_type.clone(),
                task_queue: start.task_queue.clone(),
                input: start.input.clone(),
                memo: start.memo.clone(),
                search_attributes: start.search_attributes.clone(),
                request_id: start.request.request_id.0.clone(),
                header: start.header.clone(),
                workflow_start_delay: start.workflow_start_delay,
                completion_callbacks: start.completion_callbacks.clone(),
                user_metadata: start.user_metadata.clone(),
                links: start.links.clone(),
                identity: start.request.caller_identity.clone().unwrap_or_default(),
                continued_execution_run_id: start.continued_execution_run_id,
                first_execution_run_id: start.first_execution_run_id,
                retry_policy: start.retry_policy.clone(),
                attempt: start.attempt,
                workflow_execution_timeout: start.workflow_execution_timeout,
                workflow_run_timeout: start.workflow_run_timeout,
                workflow_task_timeout: start.workflow_task_timeout,
                parent_workflow_id: start.parent_workflow_id.clone(),
                parent_run_id: start.parent_run_id,
                parent_namespace_id: start.parent_namespace_id,
                parent_namespace_name: None,
                parent_initiated_event_id: start.parent_initiated_event_id,
                root_workflow_id: start.root_workflow_id.clone(),
                root_run_id: start.root_run_id,
                original_execution_run_id: start.original_execution_run_id,
                continued_failure: start.continued_failure.clone(),
                last_completion_result: start.last_completion_result.clone(),
                cron_schedule: start.cron_schedule.clone(),
                versioning_info: None,
                worker_deployment_name: None,
                priority: start.priority.clone(),
            },
        ),
        history_event(
            2,
            started_at,
            HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: LogicalTaskSeq::ONE,
                task_queue: start.task_queue.clone(),
                workflow_task_timeout: start.workflow_task_timeout,
                attempt: 1,
            },
        ),
        history_event(
            3,
            started_at,
            HistoryEventKind::WorkflowTaskStarted {
                worker_version: None,
                build_id_redirect_counter: 0,
                suggest_continue_as_new_reasons: Vec::new(),
                logical_seq: LogicalTaskSeq::ONE,
                scheduled_event_id: 2,
                attempt: 1,
                identity: worker.clone(),
                request_id: "wft-start".into(),
                history_size_bytes: 0,
                suggest_continue_as_new: false,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            },
        ),
        history_event(
            4,
            started_at,
            HistoryEventKind::WorkflowTaskCompleted {
                logical_seq: LogicalTaskSeq::ONE,
                scheduled_event_id: 2,
                started_event_id: 3,
                identity: worker,
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: Some(WorkflowTaskWorkerVersion {
                    binary_checksum: "legacy-checksum".into(),
                    stamp: Some(WorkerVersionStamp {
                        build_id: "1.0".into(),
                        use_versioning: false,
                    }),
                }),
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
            },
        ),
    ];

    let state = kernel.replay_history_prefix(ctx, &events).unwrap();

    // Pre-Tier-3.18 histories use the decode-only V1 shape and therefore
    // cannot claim that the first WFT was accepted inline.
    assert!(!events[0].kind.eager_execution_accepted());
    assert_eq!(state.pending_workflow_task, None);
    assert_eq!(state.next_workflow_task_seq, LogicalTaskSeq(2));
    assert_eq!(state.transition_seq, TransitionSeq::ZERO);
    assert_eq!(state.last_event_id, 4);
    assert_eq!(state.started_at, started_at);
    let versioning = state
        .versioning_info
        .expect("legacy worker version summary");
    assert_eq!(
        versioning.build_id_search_attributes,
        vec!["unversioned", "unversioned:1.0"]
    );
    assert_eq!(
        versioning.most_recent_worker_version_stamp,
        Some(WorkerVersionStamp {
            build_id: "1.0".into(),
            use_versioning: false,
        })
    );
}

#[test]
fn replay_history_reconstructs_activity_and_timer_state() {
    let kernel = BasicKernel;
    let start = make_start_request();
    let ctx = replay_context_from_start(&start);
    let t0 = now();
    let events = vec![
        history_event(
            1,
            t0,
            HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: start.workflow_type.clone(),
                task_queue: start.task_queue.clone(),
                input: start.input.clone(),
                memo: start.memo.clone(),
                search_attributes: start.search_attributes.clone(),
                request_id: start.request.request_id.0.clone(),
                header: start.header.clone(),
                workflow_start_delay: start.workflow_start_delay,
                completion_callbacks: start.completion_callbacks.clone(),
                user_metadata: start.user_metadata.clone(),
                links: start.links.clone(),
                identity: start.request.caller_identity.clone().unwrap_or_default(),
                continued_execution_run_id: start.continued_execution_run_id,
                first_execution_run_id: start.first_execution_run_id,
                retry_policy: start.retry_policy.clone(),
                attempt: start.attempt,
                workflow_execution_timeout: start.workflow_execution_timeout,
                workflow_run_timeout: start.workflow_run_timeout,
                workflow_task_timeout: start.workflow_task_timeout,
                parent_workflow_id: start.parent_workflow_id.clone(),
                parent_run_id: start.parent_run_id,
                parent_namespace_id: start.parent_namespace_id,
                parent_namespace_name: None,
                parent_initiated_event_id: start.parent_initiated_event_id,
                root_workflow_id: start.root_workflow_id.clone(),
                root_run_id: start.root_run_id,
                original_execution_run_id: start.original_execution_run_id,
                continued_failure: start.continued_failure.clone(),
                last_completion_result: start.last_completion_result.clone(),
                cron_schedule: start.cron_schedule.clone(),
                versioning_info: None,
                worker_deployment_name: None,
                priority: start.priority.clone(),
            },
        ),
        history_event(
            2,
            t0,
            HistoryEventKind::ActivityTaskScheduled {
                use_workflow_build_id: false,
                activity_id: "a1".into(),
                activity_type: "activity".into(),
                task_queue: TaskQueueName("activity-q".into()),
                input: payloads("activity-input"),
                header: None,
                workflow_task_completed_event_id: 4,
                retry_policy: Some(retry_policy()),
                schedule_to_close_timeout: Some(Duration::minutes(2)),
                schedule_to_start_timeout: Some(Duration::seconds(30)),
                start_to_close_timeout: Some(Duration::minutes(1)),
                heartbeat_timeout: Some(Duration::seconds(20)),
                priority: None,
            },
        ),
        history_event(
            3,
            t0 + Duration::seconds(1),
            HistoryEventKind::ActivityTaskStarted {
                activity_id: "a1".into(),
                scheduled_event_id: 2,
                attempt: 1,
                identity: WorkerIdentity("activity-worker".into()),
                request_id: "activity-start".into(),
                last_failure: None,
            },
        ),
        history_event(
            4,
            t0,
            HistoryEventKind::TimerStarted {
                timer_id: "t1".into(),
                fire_at: t0 + Duration::minutes(1),
                workflow_task_completed_event_id: 4,
            },
        ),
    ];

    let state = kernel.replay_history_prefix(ctx, &events).unwrap();

    let activity = state.activities.get("a1").unwrap();
    assert_eq!(activity.started_event_id, Some(3));
    assert_eq!(activity.started_at, Some(t0 + Duration::seconds(1)));
    let timer = state.timers.get("t1").unwrap();
    assert_eq!(timer.started_event_id, 4);
}

#[test]
fn replay_history_reconstructs_historical_execution_options_and_pause() {
    let kernel = BasicKernel;
    let start = make_start_request();
    let ctx = replay_context_from_start(&start);
    let t0 = now();
    let events = vec![
        history_event(
            1,
            t0,
            HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: start.workflow_type.clone(),
                task_queue: start.task_queue.clone(),
                input: start.input.clone(),
                memo: start.memo.clone(),
                search_attributes: start.search_attributes.clone(),
                request_id: start.request.request_id.0.clone(),
                header: start.header.clone(),
                workflow_start_delay: start.workflow_start_delay,
                completion_callbacks: start.completion_callbacks.clone(),
                user_metadata: start.user_metadata.clone(),
                links: start.links.clone(),
                identity: start.request.caller_identity.clone().unwrap_or_default(),
                continued_execution_run_id: start.continued_execution_run_id,
                first_execution_run_id: start.first_execution_run_id,
                retry_policy: start.retry_policy.clone(),
                attempt: start.attempt,
                workflow_execution_timeout: start.workflow_execution_timeout,
                workflow_run_timeout: start.workflow_run_timeout,
                workflow_task_timeout: start.workflow_task_timeout,
                parent_workflow_id: start.parent_workflow_id.clone(),
                parent_run_id: start.parent_run_id,
                parent_namespace_id: start.parent_namespace_id,
                parent_namespace_name: None,
                parent_initiated_event_id: start.parent_initiated_event_id,
                root_workflow_id: start.root_workflow_id.clone(),
                root_run_id: start.root_run_id,
                original_execution_run_id: start.original_execution_run_id,
                continued_failure: start.continued_failure.clone(),
                last_completion_result: start.last_completion_result.clone(),
                cron_schedule: start.cron_schedule.clone(),
                versioning_info: None,
                worker_deployment_name: None,
                priority: start.priority.clone(),
            },
        ),
        history_event(
            2,
            t0,
            HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity: "operator".into(),
                versioning_override: FieldChange::Set(VersioningOverride::AutoUpgrade),
                completion_callbacks: FieldChange::Set(vec![completion_callback()]),
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: Some("options-req".into()),
                priority: FieldChange::Unchanged,
            },
        ),
        history_event(
            3,
            t0 + Duration::seconds(1),
            HistoryEventKind::WorkflowExecutionPaused {
                identity: "operator".into(),
                reason: "paused".into(),
                request_id: "pause-req".into(),
            },
        ),
    ];

    let state = kernel.replay_history_prefix(ctx, &events).unwrap();

    assert_eq!(state.status, ExecutionStatus::Paused);
    assert!(state.pause_info.is_some());
    assert_eq!(
        state.versioning_override().cloned(),
        Some(VersioningOverride::AutoUpgrade)
    );
    assert_eq!(state.completion_callbacks, vec![completion_callback()]);
    assert_eq!(state.sticky, None);
    assert_eq!(state.wft_stamp, 0);
}

#[test]
fn replay_history_rejects_empty_or_non_started_sequences() {
    let kernel = BasicKernel;
    let start = make_start_request();
    let ctx = replay_context_from_start(&start);

    let empty = kernel.replay_history_prefix(ctx.clone(), &[]);
    assert_eq!(empty, Err(Reject::InvalidReplayHistory));

    let invalid = kernel.replay_history_prefix(
        ctx,
        &[history_event(
            1,
            now(),
            HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: LogicalTaskSeq::ONE,
                task_queue: start.task_queue.clone(),
                workflow_task_timeout: start.workflow_task_timeout,
                attempt: 1,
            },
        )],
    );
    assert_eq!(invalid, Err(Reject::InvalidReplayHistory));
}

fn make_open_state_with_pending_wft() -> WorkflowState {
    let mut state = make_open_state();
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 8,
        scheduled_at: now(),
        started_event_id: None,
        started_at: None,
        attempt: state.workflow_task_attempt,
    });
    state
}

fn make_open_state_with_started_wft() -> WorkflowState {
    let mut state = make_open_state();
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 8,
        scheduled_at: now(),
        started_event_id: Some(9),
        started_at: Some(now()),
        attempt: 1,
    });
    state
}

fn make_open_state_with_started_wft_and_sticky() -> WorkflowState {
    let mut state = make_open_state_with_started_wft();
    state.sticky = Some(StickyAffinity {
        sticky_queue: tokeira_types::TaskQueueName(String::new()),
        schedule_to_start_timeout: time::Duration::ZERO,
        worker_identity: WorkerIdentity("sticky-worker".into()),
    });
    state
}

fn make_paused_state() -> WorkflowState {
    let mut state = make_open_state();
    state.status = ExecutionStatus::Paused;
    state.pause_info = Some(PauseInfo {
        pause_time: now(),
        identity: "operator".into(),
        reason: "paused".into(),
        request_id: "pause-req".into(),
    });
    state.wft_stamp = 1;
    state
}

/// Mark `id`'s attempt started by a worker: a worker's response is applied only
/// to a started attempt.
fn started(mut state: WorkflowState, id: &str) -> WorkflowState {
    let activity = state.activities.get_mut(id).expect("fixture activity");
    activity.started_at = Some(activity.scheduled_at);
    activity.started_event_id = Some(8);
    state
}

fn make_paused_state_with_activity(id: &str) -> WorkflowState {
    let mut state = make_paused_state();
    state.activities.insert(
        id.into(),
        ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: id.into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 7,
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

fn make_open_state_with_activity(id: &str) -> WorkflowState {
    let mut state = make_open_state();
    state.activities.insert(
        id.into(),
        ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: id.into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 7,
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

fn make_open_state_with_timer(id: &str) -> WorkflowState {
    let mut state = make_open_state();
    state.timers.insert(
        id.into(),
        TimerState {
            timer_id: id.into(),
            started_event_id: 7,
            fire_at: now(),
        },
    );
    state
}

fn external_workflow_execution() -> ExternalWorkflowExecution {
    ExternalWorkflowExecution {
        namespace_id: NamespaceId::new(),
        workflow_id: WorkflowId("parent".into()),
        run_id: RunId::new(),
    }
}

fn make_cancel_request() -> CancelRequest {
    CancelRequest {
        first_execution_run_id: None,
        reason: "cancel requested".into(),
        external_initiator: None,
        external_initiated_event_id: 0,
        links: Vec::new(),
        request: request_context("cancel-req"),
        now: now(),
    }
}

fn make_terminate_request() -> TerminateRequest {
    TerminateRequest {
        first_execution_run_id: None,
        reason: "terminated".into(),
        details: Some(payloads("term-details")),
        identity: "operator".into(),
        links: Vec::new(),
        request: request_context("terminate-req"),
        now: now(),
    }
}

fn make_reset_request() -> ResetRequest {
    ResetRequest {
        fork_event_id: 5,
        new_run_id: RunId::new(),
        reapply_exclude_signal: false,
        reapply_exclude_update: false,
        reapply_exclude_nexus: false,
        reapply_exclude_all: false,
        post_reset_options: Vec::new(),
        expected_current_run_key: None,
        reason: "operator reset".into(),
        request: request_context("reset-req"),
        now: now(),
    }
}

fn make_pause_workflow_request() -> PauseWorkflowRequest {
    PauseWorkflowRequest {
        identity: "operator".into(),
        reason: "paused for maintenance".into(),
        request: request_context("pause-req"),
        now: now(),
    }
}

fn make_unpause_workflow_request() -> UnpauseWorkflowRequest {
    UnpauseWorkflowRequest {
        identity: "operator".into(),
        reason: "resume".into(),
        request: request_context("unpause-req"),
        now: now(),
    }
}

fn make_update_activity_options_request(activity_id: &str) -> UpdateActivityOptionsRequest {
    UpdateActivityOptionsRequest {
        target: ActivityControlTarget::Id(activity_id.into()),
        task_queue: FieldChange::Set(TaskQueueName("activity-updated".into())),
        schedule_to_close_timeout: FieldChange::Set(Some(Duration::minutes(3))),
        schedule_to_start_timeout: FieldChange::Set(Some(Duration::seconds(45))),
        start_to_close_timeout: FieldChange::Set(Some(Duration::minutes(2))),
        heartbeat_timeout: FieldChange::Set(Some(Duration::seconds(30))),
        retry_policy: Default::default(),
        original_options: BTreeMap::new(),
        restore_original_options: false,
        reschedule_at: BTreeMap::new(),
        request: request_context("update-activity-req"),
        now: now(),
        priority: ActivityPriorityPatch::Unchanged,
    }
}

fn make_pause_activity_request(activity_id: &str) -> PauseActivityRequest {
    PauseActivityRequest {
        pause_request_id: String::new(),
        target: ActivityControlTarget::Id(activity_id.into()),
        identity: "operator".into(),
        reason: "pause activity".into(),
        rule_id: None,
        request: request_context("pause-activity-req"),
        now: now(),
    }
}

fn make_unpause_activity_request(activity_id: &str) -> UnpauseActivityRequest {
    UnpauseActivityRequest {
        target: ActivityControlTarget::Id(activity_id.into()),
        reset_attempts: false,
        reset_heartbeat: false,
        dispatch_at: now(),
        request: request_context("unpause-activity-req"),
        now: now(),
    }
}

fn make_reset_activity_request(activity_id: &str) -> ResetActivityRequest {
    ResetActivityRequest {
        target: ActivityControlTarget::Id(activity_id.into()),
        reset_heartbeat: true,
        keep_paused: false,
        dispatch_at: now(),
        original_options: BTreeMap::new(),
        restore_original_options: false,
        request: request_context("reset-activity-req"),
        now: now(),
    }
}

fn make_reset_activity_request_with_heartbeat_policy(
    activity_id: &str,
    reset_heartbeat: bool,
) -> ResetActivityRequest {
    ResetActivityRequest {
        target: ActivityControlTarget::Id(activity_id.into()),
        reset_heartbeat,
        keep_paused: false,
        dispatch_at: now(),
        original_options: BTreeMap::new(),
        restore_original_options: false,
        request: request_context(if reset_heartbeat {
            "reset-activity-clear-heartbeat"
        } else {
            "reset-activity-keep-heartbeat"
        }),
        now: now(),
    }
}

fn make_timeout_request() -> WorkflowExecutionTimedOutRequest {
    WorkflowExecutionTimedOutRequest {
        timeout_type: WorkflowTimeoutType::RunTimeout,
        retry_state: RetryState::Timeout,
        new_execution_run_id: None,
        now: now(),
    }
}

fn make_continue_as_new_command() -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        inherit_build_id: false,
        header: None,
        new_run_id: RunId::new(),
        workflow_type: WorkflowType("wf-next".into()),
        task_queue: TaskQueueName("queue-next".into()),
        input: payloads("continue-input"),
        memo: memo(),
        search_attributes: search_attributes(),
        workflow_execution_timeout: Some(Duration::minutes(12)),
        workflow_run_timeout: Some(Duration::minutes(6)),
        workflow_task_timeout: Duration::seconds(11),
        retry_policy: Some(retry_policy()),
        initial_versioning_behavior: tokeira_kernel::ContinueAsNewVersioningBehavior::Unspecified,
        successor_versioning_info: None,
    }
}

fn make_closed_state() -> WorkflowState {
    let mut state = make_open_state();
    state.status = ExecutionStatus::Completed;
    state.closed_at = Some(now());
    state
}

fn with_execution_options(mut state: WorkflowState) -> WorkflowState {
    state.set_versioning_override(Some(VersioningOverride::AutoUpgrade));
    state.completion_callbacks = vec![completion_callback()];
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

fn with_started_nexus_operation(mut state: WorkflowState, operation_id: &str) -> WorkflowState {
    state = with_pending_nexus_operation(state, operation_id);
    if let Some(pending) = state.pending_nexus_operations.get_mut(operation_id) {
        pending.started = true;
        pending.started_at = Some(OffsetDateTime::UNIX_EPOCH);
    }
    state
}

fn complete_wft_with_nexus_cancel(state: WorkflowState) -> Transition {
    let pending = state.pending_workflow_task.clone().unwrap();
    kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap()
}

fn kernel() -> BasicKernel {
    BasicKernel
}

#[test]
fn start_from_absent() {
    let req = make_start_request();
    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req.clone()))
        .unwrap();

    assert_eq!(transition.expected_seq, TransitionSeq::ZERO);
    assert_eq!(transition.next_state.status, ExecutionStatus::Running);
    assert_eq!(transition.next_state.transition_seq, TransitionSeq(1));
    assert_eq!(transition.next_state.last_event_id, 2);
    assert_eq!(
        transition.next_state.workflow_execution_timeout,
        req.workflow_execution_timeout
    );
    assert_eq!(
        transition.next_state.workflow_run_timeout,
        req.workflow_run_timeout
    );
    assert_eq!(
        transition.next_state.workflow_task_timeout,
        req.workflow_task_timeout
    );
    assert_eq!(transition.next_state.retry_policy, req.retry_policy);
    assert_eq!(transition.next_state.attempt, req.attempt);
    assert_eq!(transition.history_events.len(), 2);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn a_root_start_can_only_acquire_a_legacy_build_from_the_poll() {
    for reserved in [false, true] {
        let mut start = make_start_request();
        start.build_id = Some(tokeira_types::BuildId("ignored".into()));
        let build = tokeira_types::BuildId("worker".into());
        start.reserved_poller_identity = reserved.then(|| tokeira_kernel::ReservedPollerIdentity {
            identity: WorkerIdentity("poller".into()),
            worker_version: Some(WorkerVersionStamp::versioned(&build)),
            target: None,
        });
        let context = replay_context_from_start(&start);
        let live = kernel()
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap();
        let replay = kernel()
            .replay_history_prefix(context, &live.history_events)
            .unwrap();
        for state in [&live.next_state, &replay] {
            assert_eq!(state.assigned_build_id(), reserved.then_some(&build));
            assert!(state.inherited_build_id.is_none());
            assert_eq!(
                state
                    .pending_workflow_task
                    .as_ref()
                    .unwrap()
                    .target_deployment_version
                    .as_ref()
                    .map(|v| &v.build_id),
                reserved.then_some(&build.0)
            );
        }
        assert_eq!(live.next_state.versioning_info, replay.versioning_info);
    }
}

#[test]
fn a_successor_preserves_its_inherited_legacy_build_on_start_and_replay() {
    let mut req = make_start_request();
    req.continued_execution_run_id = Some(RunId::new());
    req.deployment = None;
    req.build_id = Some(tokeira_types::BuildId("inherited".into()));
    let context = replay_context_from_start(&req);
    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req))
        .unwrap();
    let replayed = kernel()
        .replay_history_prefix(context, &transition.history_events)
        .unwrap();
    for state in [&transition.next_state, &replayed] {
        let info = state.versioning_info.as_ref().unwrap();
        assert_eq!(
            info.build_id_search_attributes,
            ["assigned:inherited", "versioned:inherited"]
        );
        assert!(info.most_recent_worker_version_stamp.is_none());
        assert_eq!(state.inherited_build_id.as_ref(), state.assigned_build_id());
        assert_eq!(state.inherited_build_id.as_ref().unwrap().0, "inherited");
    }
}

#[test]
fn pinned_start_records_worker_deployment_name_for_live_state_and_replay() {
    let mut req = make_start_request();
    let version = WorkerDeploymentVersionRef {
        deployment_name: "payments".to_string(),
        build_id: "build-7".to_string(),
    };
    req.versioning_override = Some(VersioningOverride::Pinned {
        version: version.clone(),
    });

    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req.clone()))
        .unwrap();

    assert_eq!(
        transition.next_state.worker_deployment_name.as_deref(),
        Some("payments")
    );
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 {
            worker_deployment_name: Some(name),
            ..
        } if name == "payments"
    ));

    let replayed = kernel()
        .replay_history_prefix(replay_context_from_start(&req), &transition.history_events)
        .unwrap();
    assert_eq!(replayed.worker_deployment_name.as_deref(), Some("payments"));
    assert_eq!(replayed.effective_deployment(), Some(&version));
}

#[test]
fn replay_preserves_a_revision_zero_notification_after_a_different_decline() {
    let mut request = make_start_request();
    request.continued_execution_run_id = Some(RunId::new());
    request.inherited_versioning_info = Some(WorkflowVersioningInfo {
        behavior: VersioningBehavior::Pinned,
        deployment_version: Some(WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: "pin".into(),
        }),
        declined_target_version_upgrade: Some(tokeira_kernel::VersionTarget::Unversioned),
        ..Default::default()
    });
    let context = replay_context_from_start(&request);
    let mut events = kernel()
        .apply(LoadedRun::Absent, Command::Start(request))
        .unwrap()
        .history_events;
    let target = WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: "new".into(),
    };
    events.push(history_event(
        3,
        now(),
        HistoryEventKind::WorkflowTaskStarted {
            worker_version: None,
            build_id_redirect_counter: 0,
            logical_seq: LogicalTaskSeq::ONE,
            scheduled_event_id: 2,
            attempt: 1,
            identity: WorkerIdentity("worker".into()),
            request_id: "legacy".into(),
            history_size_bytes: 0,
            suggest_continue_as_new: false,
            suggest_continue_as_new_reasons: Vec::new(),
            target_worker_deployment_version_changed: true,
            target_version_changed_enabled: true,
            target_revision_number: 0,
            target_deployment_version: Some(target.clone()),
        },
    ));
    let replayed = kernel().replay_history_prefix(context, &events).unwrap();
    let info = replayed.versioning_info.unwrap();
    assert_eq!(
        info.last_notified_target_version,
        Some(tokeira_kernel::VersionTarget::Deployment(target))
    );
    assert_eq!(info.last_notified_revision, 0);
    assert_eq!(info.declined_target_version_upgrade, None);
}

#[test]
fn accepted_eager_start_authors_atomic_started_history() {
    let mut req = make_start_request();
    req.eager_execution_accepted = true;
    req.reserved_poller_identity = Some(WorkerIdentity("eager-worker".to_string()).into());

    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req))
        .unwrap();

    assert_eq!(transition.history_events.len(), 3);
    assert!(matches!(
        &transition.history_events[0],
        HistoryEvent {
            event_id: 1,
            kind: HistoryEventKind::WorkflowExecutionStartedV3 {
                eager_execution_accepted: true,
                ..
            },
            ..
        }
    ));
    assert!(matches!(
        &transition.history_events[1],
        HistoryEvent {
            event_id: 2,
            kind: HistoryEventKind::WorkflowTaskScheduled { .. },
            ..
        }
    ));
    assert!(matches!(
        &transition.history_events[2],
        HistoryEvent {
            event_id: 3,
            kind: HistoryEventKind::WorkflowTaskStarted { identity, .. },
            ..
        } if identity == &WorkerIdentity("eager-worker".to_string())
    ));
}

#[test]
fn eager_candidate_without_inline_worker_is_clamped_false() {
    let mut req = make_start_request();
    req.eager_execution_accepted = true;

    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req))
        .unwrap();

    assert_eq!(transition.history_events.len(), 2);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 {
            eager_execution_accepted: false,
            ..
        }
    ));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn eager_candidate_with_positive_backoff_is_clamped_false() {
    let mut req = make_start_request();
    req.eager_execution_accepted = true;
    req.reserved_poller_identity = Some(WorkerIdentity("eager-worker".to_string()).into());
    req.workflow_start_delay = Some(Duration::seconds(30));

    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req))
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 {
            eager_execution_accepted: false,
            ..
        }
    ));
    assert!(transition.next_state.pending_workflow_task.is_none());
}

#[test]
fn delayed_start_commits_without_initial_wft_and_records_internal_timer() {
    let mut req = make_start_request();
    req.workflow_start_delay = Some(Duration::seconds(30));
    let transition = kernel()
        .apply(LoadedRun::Absent, Command::Start(req.clone()))
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 { .. }
    ));
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.dispatch_ops.is_empty());
    assert_eq!(transition.timer_ops.len(), 1);
    match &transition.timer_ops[0] {
        tokeira_kernel::TimerOp::Upsert(timer) => {
            assert_eq!(timer.timer_id, WORKFLOW_START_DELAY_TIMER_ID);
            assert_eq!(timer.started_event_id, 0);
            assert_eq!(timer.fire_at, req.now + Duration::seconds(30));
        }
        other => panic!("unexpected timer op: {other:?}"),
    }
}

#[test]
fn start_delay_elapsed_schedules_first_wft_without_timer_fired_history() {
    let mut req = make_start_request();
    req.workflow_start_delay = Some(Duration::seconds(30));
    let start = kernel()
        .apply(LoadedRun::Absent, Command::Start(req))
        .unwrap();

    let transition = kernel()
        .apply(
            LoadedRun::Existing(start.next_state),
            Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest {
                fired_at: now(),
            }),
        )
        .unwrap();

    assert!(transition.next_state.pending_workflow_task.is_some());
    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }))
    );
    assert!(
        !transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::TimerFired { .. }))
    );
    assert!(matches!(
        transition.timer_ops.as_slice(),
        [tokeira_kernel::TimerOp::Delete { timer_id }] if timer_id == WORKFLOW_START_DELAY_TIMER_ID
    ));
}

#[test]
fn duplicate_start_delay_elapsed_without_timer_is_noop() {
    let req = make_start_request();
    let start = kernel()
        .apply(LoadedRun::Absent, Command::Start(req))
        .unwrap();

    let transition = kernel()
        .apply(
            LoadedRun::Existing(start.next_state),
            Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest {
                fired_at: now(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.timer_ops.is_empty());
}

#[test]
fn delayed_start_replay_reconstructs_timer_until_wft_is_scheduled() {
    let kernel = kernel();
    let mut req = make_start_request();
    req.workflow_start_delay = Some(Duration::seconds(30));
    let start = kernel
        .apply(LoadedRun::Absent, Command::Start(req.clone()))
        .unwrap();
    let ctx = replay_context_from_start(&req);

    let replayed_start = kernel
        .replay_history_prefix(ctx.clone(), &start.history_events)
        .unwrap();
    assert!(
        replayed_start
            .timers
            .contains_key(WORKFLOW_START_DELAY_TIMER_ID)
    );
    assert!(replayed_start.pending_workflow_task.is_none());

    let elapsed = kernel
        .apply(
            LoadedRun::Existing(start.next_state),
            Command::WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest {
                fired_at: now(),
            }),
        )
        .unwrap();
    let history = start
        .history_events
        .iter()
        .chain(elapsed.history_events.iter())
        .cloned()
        .collect::<Vec<_>>();
    let replayed_elapsed = kernel.replay_history_prefix(ctx, &history).unwrap();
    assert!(
        !replayed_elapsed
            .timers
            .contains_key(WORKFLOW_START_DELAY_TIMER_ID)
    );
    assert!(replayed_elapsed.pending_workflow_task.is_some());
}

#[test]
fn start_and_update_from_absent_is_one_transition() {
    // Update-with-Start's fresh-start leg: ONE transition creates the run,
    // admits the update, and schedules the first WFT (the delivery vehicle).
    // NO update event is emitted — v1.32.0 writes none on this path and the
    // corpus pins UWS histories starting exactly
    // `1 WorkflowExecutionStarted / 2 WorkflowTaskScheduled`
    // (multioperation/api.go @ v1.32.0; spec api-conformance-multi-operation).
    let transition = kernel()
        .apply(
            LoadedRun::Absent,
            Command::StartAndUpdate(tokeira_kernel::StartAndUpdateRequest {
                start: make_start_request(),
                update_id: "update-1".to_string(),
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 2);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert!(transition.next_state.admitted_updates.contains("update-1"));
    assert!(transition.next_state.pending_workflow_task.is_some());
    assert!(
        transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
}

#[test]
fn start_and_update_rejects_existing_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::StartAndUpdate(tokeira_kernel::StartAndUpdateRequest {
                start: make_start_request(),
                update_id: "update-1".to_string(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::RunAlreadyExists);
}

#[test]
fn signal_start_rounds_the_deadline_across_a_second() {
    let mut request = make_signal_with_start_request();
    request.first_run_started_at = None;
    request.now = OffsetDateTime::UNIX_EPOCH + Duration::microseconds(999_500);
    request.workflow_execution_timeout = Some(Duration::seconds(2));
    let result = kernel()
        .apply(LoadedRun::Absent, Command::SignalWithStart(request))
        .unwrap();
    assert_eq!(
        result.history_events[0]
            .kind
            .recorded_execution_expiration(),
        Some(OffsetDateTime::UNIX_EPOCH + Duration::seconds(3))
    );
}

#[test]
fn signal_with_start_from_absent() {
    let mut req = make_signal_with_start_request();
    let mut header = BTreeMap::new();
    header.insert("x-signal".to_string(), Payload::new(b"metadata".to_vec()));
    let links = vec![tokeira_kernel::state::Link::BatchJob {
        job_id: "batch-1".to_string(),
    }];
    req.header = Some(Headers(header.clone()));
    req.links = links.clone();
    let transition = kernel()
        .apply(LoadedRun::Absent, Command::SignalWithStart(req.clone()))
        .unwrap();

    assert_eq!(transition.history_events.len(), 3);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionStartedV3 { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert!(matches!(
        transition.history_events[2].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    match &transition.history_events[0].kind {
        HistoryEventKind::WorkflowExecutionStartedV3 {
            header: actual_header,
            links: actual_links,
            eager_execution_accepted: false,
            ..
        } => {
            assert_eq!(actual_header, &Some(Headers(header.clone())));
            assert_eq!(actual_links, &links);
        }
        other => panic!("expected started event, got {other:?}"),
    }
    match &transition.history_events[1].kind {
        HistoryEventKind::WorkflowExecutionSignaled {
            header: actual_header,
            links: actual_links,
            ..
        } => {
            assert_eq!(actual_header, &Some(Headers(header)));
            assert_eq!(actual_links, &links);
        }
        other => panic!("expected signaled event, got {other:?}"),
    }
    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert!(
        transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn signal_with_start_records_the_started_request_for_describe() {
    let req = make_signal_with_start_request();
    let transition = kernel()
        .apply(LoadedRun::Absent, Command::SignalWithStart(req.clone()))
        .unwrap();
    let info = &transition.next_state.request_id_infos[&req.request.request_id.0];
    assert_eq!(info.event_id, transition.history_events[0].event_id);
    assert_eq!(
        info.event_type,
        tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
    );
    assert!(!info.buffered);
}

#[test]
fn signal_with_start_rejects_existing_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::SignalWithStart(make_signal_with_start_request()),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::RunAlreadyExists);
}

#[test]
fn sticky_completion_dispatches_next_wft_sticky_then_s2s_times_out() {
    // The stickytq leaves' spine (sticky raise S1–S3): complete with sticky
    // attributes → a signal's WFT dispatches on the STICKY queue with a
    // schedule-to-start deadline → the S2S timeout writes a real
    // WorkflowTaskTimedOut(ScheduleToStart), clears sticky, keeps attempt 1,
    // and reschedules on the NORMAL queue.
    let state = make_open_state_with_started_wft();
    let completed = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO,
                },
                identity: WorkerIdentity("worker1".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: Some(tokeira_kernel::StickySpec {
                    legacy_deployment: false,
                    queue: tokeira_types::TaskQueueName("queue-sticky".into()),
                    schedule_to_start_timeout: Duration::seconds(2),
                }),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    let sticky = completed
        .next_state
        .sticky
        .as_ref()
        .expect("completion with sticky attributes records the affinity");
    assert_eq!(sticky.sticky_queue.0, "queue-sticky");
    assert_eq!(sticky.schedule_to_start_timeout, Duration::seconds(2));

    let signaled = kernel()
        .apply(
            LoadedRun::Existing(completed.next_state),
            Command::Signal(SignalRequest {
                signal_name: "sigA".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal-sticky"),
                now: now(),
            }),
        )
        .unwrap();
    // The scheduled event and the dispatch op both name the STICKY queue.
    assert!(signaled.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::WorkflowTaskScheduled { task_queue, .. } if task_queue.0 == "queue-sticky"
    )));
    assert!(signaled.dispatch_ops.iter().any(|op| matches!(
        op,
        tokeira_kernel::DispatchOp::EnqueueWorkflowTask { queue, .. }
            if queue.task_queue.0 == "queue-sticky"
    )));
    let pending = signaled
        .next_state
        .pending_workflow_task
        .clone()
        .expect("signal schedules a WFT");
    let deadline = pending
        .schedule_to_start_deadline
        .expect("sticky dispatch carries a schedule-to-start deadline");
    assert_eq!(deadline, now() + Duration::seconds(2));
    assert!(pending.started_event_id.is_none());

    let timed_out = kernel()
        .apply(
            LoadedRun::Existing(signaled.next_state),
            Command::WorkflowTaskTimedOut(tokeira_kernel::WorkflowTaskTimedOutRequest {
                logical_seq: pending.logical_seq,
                started_event_id: 0,
                timeout_type: tokeira_kernel::WorkflowTaskTimeoutType::ScheduleToStart,
                now: now() + Duration::seconds(3),
            }),
        )
        .unwrap();
    // Real WorkflowTaskTimedOut(SCHEDULE_TO_START) + fresh attempt-1
    // WorkflowTaskScheduled on the NORMAL queue; sticky cleared.
    assert!(timed_out.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::WorkflowTaskTimedOut {
            timeout_type: tokeira_kernel::WorkflowTaskTimeoutType::ScheduleToStart,
            started_event_id: 0,
            ..
        }
    )));
    assert!(timed_out.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::WorkflowTaskScheduled { task_queue, attempt: 1, .. }
            if task_queue.0 != "queue-sticky"
    )));
    assert!(timed_out.next_state.sticky.is_none());
    let rescheduled = timed_out
        .next_state
        .pending_workflow_task
        .expect("S2S timeout reschedules");
    assert_eq!(rescheduled.attempt, 1);
    assert!(rescheduled.schedule_to_start_deadline.is_none());
}

#[test]
fn signal_with_no_pending_wft() {
    let state = make_open_state();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal-req"),
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert!(
        transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn signal_preserves_header_and_links_in_history() {
    let mut header = BTreeMap::new();
    header.insert("x-signal".to_string(), Payload::new(b"metadata".to_vec()));
    let links = vec![tokeira_kernel::state::Link::BatchJob {
        job_id: "batch-1".to_string(),
    }];
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: Some(Headers(header.clone())),
                links: links.clone(),
                request: request_context("signal-req"),
                now: now(),
            }),
        )
        .unwrap();

    match &transition.history_events[0].kind {
        HistoryEventKind::WorkflowExecutionSignaled {
            header: actual_header,
            links: actual_links,
            ..
        } => {
            assert_eq!(actual_header, &Some(Headers(header)));
            assert_eq!(actual_links, &links);
        }
        other => panic!("expected signal event, got {other:?}"),
    }
}

#[test]
fn signal_with_pending_wft() {
    let state = make_open_state_with_pending_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal-req"),
                now: now(),
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert!(transition.dispatch_ops.is_empty());
    assert_eq!(
        transition
            .next_state
            .pending_workflow_task
            .unwrap()
            .logical_seq,
        pending.logical_seq
    );
}

#[test]
fn cancel_with_no_pending_wft() {
    let state = make_open_state();
    let req = make_cancel_request();
    let transition = kernel()
        .apply(LoadedRun::Existing(state), Command::Cancel(req.clone()))
        .unwrap();

    assert_eq!(transition.history_events.len(), 2);
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionCancelRequested {
            reason,
            external_workflow_execution,
            request_id,
            ..
        } if reason == &req.reason
            && external_workflow_execution.is_none()
            && request_id == "cancel-req"
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert!(transition.request_dedupe_ops.is_empty());
    assert_eq!(transition.activity_ops.len(), 0);
    assert_eq!(transition.timer_ops.len(), 0);
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(transition.next_state.pending_workflow_task.is_some());
    assert_eq!(transition.next_state.status, ExecutionStatus::Running);
}

#[test]
fn cancel_with_pending_wft() {
    let state = make_open_state_with_pending_wft();
    let pending = state.pending_workflow_task.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Cancel(make_cancel_request()),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionCancelRequested { .. }
    ));
    assert!(transition.request_dedupe_ops.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    assert_eq!(transition.activity_ops.len(), 0);
    assert_eq!(transition.timer_ops.len(), 0);
    assert_eq!(transition.next_state.pending_workflow_task, pending);
}

#[test]
fn cancel_with_external_initiator() {
    let state = make_open_state();
    let mut req = make_cancel_request();
    req.external_initiator = Some(external_workflow_execution());

    let transition = kernel()
        .apply(LoadedRun::Existing(state), Command::Cancel(req.clone()))
        .unwrap();

    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionCancelRequested {
            external_workflow_execution,
            ..
        } if *external_workflow_execution == req.external_initiator
    ));
}

#[test]
fn terminate_no_open_entities() {
    let state = make_open_state();
    let req = make_terminate_request();
    let transition = kernel()
        .apply(LoadedRun::Existing(state), Command::Terminate(req.clone()))
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionTerminated { reason, details, identity, .. }
        if reason == &req.reason && details == &req.details && identity == &req.identity
    ));
    assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
    assert!(transition.next_state.activities.is_empty());
    assert!(transition.next_state.timers.is_empty());
    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.activity_ops.is_empty());
    assert!(transition.timer_ops.is_empty());
}

/// Terminate deletes the run's timers and keeps its activities: v1.32.0's `TerminateWorkflow`
/// leaves activity infos in place, and Describe still lists them.
#[test]
fn terminate_with_activities_and_timers() {
    let mut state = make_open_state_with_activity("activity-1");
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
            schedule_event_id: 6,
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
    state.timers.insert(
        "timer-1".into(),
        TimerState {
            timer_id: "timer-1".into(),
            started_event_id: 7,
            fire_at: now(),
        },
    );
    let activities = state.activities.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();

    assert_eq!(transition.next_state.activities, activities);
    assert!(transition.activity_ops.is_empty());
    assert!(transition.next_state.timers.is_empty());
    assert_eq!(
        transition.timer_ops.to_vec(),
        vec![tokeira_kernel::TimerOp::Delete {
            timer_id: "timer-1".into()
        }]
    );
}

/// A worker's close deletes the run's timers, whose rows would otherwise come due and be
/// rejected on every scan, and keeps its activities, which Describe still lists.
#[test]
fn worker_close_deletes_pending_timers_and_keeps_activities() {
    let closes = [
        WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        },
        WorkflowCommand::FailWorkflow {
            failure: payload("nope"),
        },
        WorkflowCommand::CancelWorkflow { details: None },
        make_continue_as_new_command(),
    ];
    for close in closes {
        let mut state = make_open_state_with_started_wft();
        state.retry_policy = None;
        state.activities = make_open_state_with_activity("activity-1").activities;
        state.timers = with_pending_timer_started_wft().timers;

        let transition = close_via_wft(state, vec![close.clone()]);

        assert!(!transition.next_state.status.is_open(), "{close:?}");
        assert!(transition.next_state.timers.is_empty(), "{close:?}");
        assert_eq!(
            transition.timer_ops.to_vec(),
            vec![tokeira_kernel::TimerOp::Delete {
                timer_id: "timer-1".into()
            }],
            "{close:?}"
        );
        assert!(
            transition.next_state.activities.contains_key("activity-1"),
            "{close:?}"
        );
        assert!(transition.activity_ops.is_empty(), "{close:?}");
    }
}

#[test]
fn worker_close_drops_a_timer_started_in_the_same_task() {
    let transition = close_via_wft(
        with_pending_timer_started_wft(),
        vec![
            WorkflowCommand::StartTimer {
                timer_id: "timer-2".into(),
                fire_at: now() + Duration::minutes(5),
            },
            WorkflowCommand::CompleteWorkflow {
                result: payloads("done"),
            },
        ],
    );

    assert!(transition.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::TimerStarted { timer_id, .. } if timer_id == "timer-2"
    )));
    assert!(transition.next_state.timers.is_empty());
    assert_eq!(
        transition.timer_ops.to_vec(),
        vec![
            tokeira_kernel::TimerOp::Delete {
                timer_id: "timer-1".into()
            },
            tokeira_kernel::TimerOp::Delete {
                timer_id: "timer-2".into()
            },
        ]
    );
}

/// Replaying a closed run's history keeps its pending activities and drops its timers, as the
/// live close does: replay applies each event the way forward execution does.
#[test]
fn replayed_close_keeps_pending_activities() {
    let schedule = vec![
        WorkflowCommand::ScheduleActivity {
            activity_id: "activity-1".into(),
            activity_type: "activity-type".into(),
            task_queue: TaskQueueName("activity-q".into()),
            input: payloads("act"),
            header: None,
            request_eager_execution: false,
            use_workflow_build_id: false,
            retry_policy: None,
            deployment: None,
            build_id: None,
            schedule_to_close_timeout: Some(Duration::minutes(2)),
            schedule_to_start_timeout: Some(Duration::seconds(30)),
            start_to_close_timeout: Some(Duration::minutes(1)),
            heartbeat_timeout: Some(Duration::seconds(20)),
            priority: None,
        },
        WorkflowCommand::StartTimer {
            timer_id: "timer-1".into(),
            fire_at: now() + Duration::minutes(5),
        },
    ];
    let mut complete = schedule.clone();
    complete.push(WorkflowCommand::CompleteWorkflow {
        result: payloads("done"),
    });
    let cases = [
        (complete, None),
        (
            schedule.clone(),
            Some(Command::Terminate(make_terminate_request())),
        ),
        (
            schedule.clone(),
            Some(Command::WorkflowExecutionTimedOut(make_timeout_request())),
        ),
        (schedule, Some(Command::Reset(make_reset_request()))),
    ];
    for (commands, close) in cases {
        let start_req = make_start_request();
        let start = kernel()
            .apply(LoadedRun::Absent, Command::Start(start_req.clone()))
            .unwrap();
        let started = start_pending_task(start.next_state.clone());
        let request = speculative_completion_request(&started.next_state, commands);
        let completed = kernel()
            .apply(
                LoadedRun::Existing(started.next_state.clone()),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        let mut transitions = vec![start, started, completed];
        if let Some(close) = close.clone() {
            let state = transitions.last().unwrap().next_state.clone();
            transitions.push(kernel().apply(LoadedRun::Existing(state), close).unwrap());
        }
        let live = &transitions.last().unwrap().next_state;
        let history = transitions
            .iter()
            .flat_map(|transition| transition.history_events.clone())
            .collect::<Vec<_>>();

        let replayed = kernel()
            .replay_history_prefix(replay_context_from_start(&start_req), &history)
            .unwrap();

        assert!(!live.status.is_open(), "{close:?}");
        assert_eq!(replayed.status, live.status, "{close:?}");
        assert!(live.activities.contains_key("activity-1"), "{close:?}");
        assert!(
            replayed.activities.keys().eq(live.activities.keys()),
            "{close:?}"
        );
        assert!(replayed.timers.is_empty(), "{close:?}");
    }
}

#[test]
fn terminate_with_pending_wft() {
    let state = make_open_state_with_pending_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();

    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn reset_happy_path_no_pending_wft() {
    let state = make_open_state();
    let req = make_reset_request();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::Reset(req.clone()),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskFailed {
            scheduled_event_id,
            started_event_id,
            failure_cause,
            failure_details,
            identity,
            base_run_id,
            new_run_id,
            fork_event_version,
            fork_event_id,
            ..
        }
        if *scheduled_event_id == 0
            && *started_event_id == 0
            && *failure_cause == WorkflowTaskFailedCause::ResetWorkflow
            && failure_details.is_none()
            && *identity == WorkerIdentity("reset".into())
            && *base_run_id == Some(state.run_id)
            && *new_run_id == Some(req.new_run_id)
            && fork_event_version.is_none()
            && *fork_event_id == Some(req.fork_event_id)
    ));
    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
    assert!(
        transition
            .dispatch_ops
            .iter()
            .all(|op| !matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
}

#[test]
fn reset_happy_path_with_started_wft() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Reset(make_reset_request()),
        )
        .unwrap();

    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskFailed {
            scheduled_event_id,
            started_event_id,
            failure_cause,
            ..
        } if *scheduled_event_id == 8
            && *started_event_id == 9
            && *failure_cause == WorkflowTaskFailedCause::ResetWorkflow
    ));
}

#[test]
fn reset_happy_path_with_scheduled_wft() {
    let state = make_open_state_with_pending_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Reset(make_reset_request()),
        )
        .unwrap();

    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskFailed {
            scheduled_event_id,
            started_event_id,
            failure_cause,
            ..
        } if *scheduled_event_id == 8
            && *started_event_id == 0
            && *failure_cause == WorkflowTaskFailedCause::ResetWorkflow
    ));
}

/// Reset terminates the base the way Terminate does: timers deleted, activities kept.
#[test]
fn reset_deletes_timers_and_keeps_activities() {
    let mut state = make_open_state_with_activity("activity-1");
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
            schedule_event_id: 6,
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
    state.timers.insert(
        "timer-1".into(),
        TimerState {
            timer_id: "timer-1".into(),
            started_event_id: 7,
            fire_at: now(),
        },
    );

    let activities = state.activities.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Reset(make_reset_request()),
        )
        .unwrap();

    assert_eq!(transition.next_state.activities, activities);
    assert!(transition.activity_ops.is_empty());
    assert!(transition.next_state.timers.is_empty());
    assert_eq!(
        transition.timer_ops.to_vec(),
        vec![tokeira_kernel::TimerOp::Delete {
            timer_id: "timer-1".into()
        }]
    );
}

#[test]
fn reset_does_not_apply_parent_close_policy() {
    let state = with_child(
        make_open_state(),
        "child-1",
        10,
        ParentClosePolicy::Terminate,
        true,
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Reset(make_reset_request()),
        )
        .unwrap();

    assert!(
        !transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::TerminateChild { .. }))
    );
    assert!(transition.next_state.children.is_empty());
    let rows = transition.next_state.closed_children_for_describe.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].initiated_event_id, 10);
    assert!(rows[0].run_id.is_some());
}

#[test]
fn reset_rejects_fork_event_id_zero() {
    let mut req = make_reset_request();
    req.fork_event_id = 0;
    let reject = kernel()
        .apply(LoadedRun::Existing(make_open_state()), Command::Reset(req))
        .unwrap_err();
    assert!(matches!(reject, Reject::ResetConstraintViolation { .. }));
}

#[test]
fn reset_rejects_fork_event_id_negative() {
    let mut req = make_reset_request();
    req.fork_event_id = -1;
    let reject = kernel()
        .apply(LoadedRun::Existing(make_open_state()), Command::Reset(req))
        .unwrap_err();
    assert!(matches!(reject, Reject::ResetConstraintViolation { .. }));
}

#[test]
fn reset_rejects_fork_event_id_exceeds_last() {
    let mut req = make_reset_request();
    req.fork_event_id = 10;
    let reject = kernel()
        .apply(LoadedRun::Existing(make_open_state()), Command::Reset(req))
        .unwrap_err();
    assert!(matches!(reject, Reject::ResetConstraintViolation { .. }));
}

#[test]
fn reset_accepts_fork_event_id_one() {
    let mut req = make_reset_request();
    req.fork_event_id = 1;
    let transition = kernel()
        .apply(LoadedRun::Existing(make_open_state()), Command::Reset(req))
        .unwrap();
    assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
}

#[test]
fn reset_accepts_fork_event_id_equals_last() {
    let mut req = make_reset_request();
    req.fork_event_id = 9;
    let transition = kernel()
        .apply(LoadedRun::Existing(make_open_state()), Command::Reset(req))
        .unwrap();
    assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
}

#[test]
fn reset_rejects_absent_run() {
    let reject = kernel()
        .apply(LoadedRun::Absent, Command::Reset(make_reset_request()))
        .unwrap_err();
    assert_eq!(reject, Reject::MissingRun);
}

#[test]
fn reset_accepts_closed_run() {
    // v1.32.0 resets CLOSED runs — the fork happens regardless of the base's
    // status (workflow_resetter.go has no open-check). The base keeps its terminal
    // status and records only the `ResetRunId` link; the successor is materialized
    // by the runtime.
    let req = make_reset_request();
    let new_run_id = req.new_run_id;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_closed_state()),
            Command::Reset(req),
        )
        .unwrap();
    assert_eq!(transition.next_state.status, ExecutionStatus::Completed);
    assert_eq!(transition.next_state.reset_run_id, Some(new_run_id));
}

#[test]
fn pause_workflow_happy_path() {
    let mut state = make_open_state_with_activity("activity-1");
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
            schedule_event_id: 8,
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

    let req = make_pause_workflow_request();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::PauseWorkflow(req.clone()),
        )
        .unwrap();

    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionPaused { identity, reason, request_id }
            if identity == &req.identity && reason == &req.reason && request_id == "pause-req"
    ));
    assert_eq!(transition.next_state.status, ExecutionStatus::Paused);
    assert_eq!(transition.next_state.wft_stamp, 1);
    assert!(matches!(
        &transition.next_state.pause_info,
        Some(PauseInfo { identity, reason, request_id, .. })
            if identity == &req.identity && reason == &req.reason && request_id == "pause-req"
    ));
    assert_eq!(transition.activity_ops.len(), 2);
    assert!(
        transition
            .activity_ops
            .iter()
            .all(|op| matches!(op, ActivityOp::Upsert(ActivityState { stamp: 1, .. })))
    );
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn pause_workflow_idempotent_same_request_id() {
    let state = make_paused_state();
    let mut req = make_pause_workflow_request();
    req.request = request_context("pause-req");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::PauseWorkflow(req),
        )
        .unwrap();

    assert!(transition.history_events.is_empty());
    assert!(transition.activity_ops.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    assert_eq!(
        transition.next_state.transition_seq,
        state.transition_seq.next()
    );
    assert_eq!(transition.next_state.status, ExecutionStatus::Paused);
    assert_eq!(transition.next_state.pause_info, state.pause_info);
}

#[test]
fn pause_workflow_rejects_different_request_id() {
    let mut req = make_pause_workflow_request();
    req.request = request_context("different-pause-req");
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_paused_state()),
            Command::PauseWorkflow(req),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::AlreadyPaused);
}

#[test]
fn pause_workflow_rejects_absent_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Absent,
            Command::PauseWorkflow(make_pause_workflow_request()),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::MissingRun);
}

#[test]
fn pause_workflow_rejects_closed_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_closed_state()),
            Command::PauseWorkflow(make_pause_workflow_request()),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::RunClosed(ExecutionStatus::Completed));
}

#[test]
fn unpause_workflow_happy_path() {
    let mut state = make_paused_state_with_activity("activity-1");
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
            schedule_event_id: 8,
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
            stamp: 1,
            priority: None,
            last_heartbeat_at: None,
        },
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UnpauseWorkflow(make_unpause_workflow_request()),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionUnpaused { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert_eq!(transition.next_state.status, ExecutionStatus::Running);
    assert!(transition.next_state.pause_info.is_none());
    assert_eq!(transition.activity_ops.len(), 2);
    assert_eq!(
        transition
            .dispatch_ops
            .iter()
            .filter(|op| matches!(op, DispatchOp::EnqueueActivityTask { .. }))
            .count(),
        2
    );
    assert_eq!(
        transition
            .dispatch_ops
            .iter()
            .filter(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
            .count(),
        1
    );
}

#[test]
fn unpause_workflow_no_activities() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_paused_state()),
            Command::UnpauseWorkflow(make_unpause_workflow_request()),
        )
        .unwrap();
    assert_eq!(transition.activity_ops.len(), 0);
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
}

#[test]
fn unpause_workflow_rejects_running() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::UnpauseWorkflow(make_unpause_workflow_request()),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::NotPaused);
}

#[test]
fn signal_paused_workflow_no_wft() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_paused_state()),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("paused-signal"),
                now: now(),
            }),
        )
        .unwrap();
    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn cancel_paused_workflow_no_wft() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_paused_state()),
            Command::Cancel(make_cancel_request()),
        )
        .unwrap();
    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionCancelRequested { .. }
    ));
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn update_rejects_paused_workflow() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_paused_state()),
            Command::Update(UpdateRequest {
                update_id: "update-1".into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context("paused-update"),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::WorkflowPaused);
}

#[test]
fn terminate_paused_workflow() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_paused_state()),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();
    assert_eq!(transition.next_state.status, ExecutionStatus::Terminated);
    assert!(transition.next_state.pause_info.is_none());
}

#[test]
fn activity_resolved_paused_workflow_no_wft() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(started(
                make_paused_state_with_activity("activity-1"),
                "activity-1",
            )),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: tokeira_kernel::event::ActivityResolution::Completed {
                    result: payloads("done"),
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            }),
        )
        .unwrap();
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::ActivityTaskCompleted { .. }
    ));
    assert!(transition.next_state.activities.is_empty());
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn wft_failed_paused_workflow_no_redispatch() {
    let mut state = make_paused_state();
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 8,
        scheduled_at: now(),
        started_event_id: Some(9),
        started_at: Some(now()),
        attempt: 1,
    });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }),
        )
        .unwrap();
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskFailed { .. }
    ));
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert_eq!(transition.next_state.workflow_task_attempt, 2);
}

#[test]
fn wft_timed_out_paused_workflow_no_redispatch() {
    let mut state = make_paused_state();
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 8,
        scheduled_at: now(),
        started_event_id: Some(9),
        started_at: Some(now()),
        attempt: 1,
    });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            }),
        )
        .unwrap();
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskTimedOut { .. }
    ));
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert_eq!(transition.next_state.workflow_task_attempt, 2);
}

#[test]
fn wft_completed_paused_workflow_no_force_wft() {
    let mut state = make_paused_state();
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 8,
        scheduled_at: now(),
        started_event_id: Some(9),
        started_at: Some(now()),
        attempt: 1,
    });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.next_state.pending_workflow_task.is_none());
}

#[test]
fn wft_completion_tracks_previous_started_event_id() {
    let state = make_open_state_with_started_wft();
    assert_eq!(state.previous_started_event_id, 0);

    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert_eq!(transition.next_state.previous_started_event_id, 9);
    assert_eq!(transition.next_state.workflow_task_attempt, 1);
}

#[test]
fn update_activity_options_happy_path() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state_with_activity("activity-1")),
            Command::UpdateActivityOptions(make_update_activity_options_request("activity-1")),
        )
        .unwrap();
    assert!(transition.history_events.is_empty());
    assert!(transition.request_dedupe_ops.is_empty());
    assert!(
        matches!(&transition.activity_ops[0], ActivityOp::Upsert(ActivityState { stamp: 1, task_queue, .. }) if *task_queue == TaskQueueName("activity-updated".into()))
    );
    let activity = transition.next_state.activities.get("activity-1").unwrap();
    assert_eq!(activity.stamp, 1);
    assert_eq!(activity.heartbeat_timeout, Some(Duration::seconds(30)));
}

// An options update may not move an activity onto a queue reserved for a
// per-namespace system worker unless the run's own queue is reserved; the run is
// left unchanged (service/history/api/updateactivityoptions/api.go:215, 223-241;
// common/primitives/task_queues.go:57-72 @ v1.32.0).
#[test]
fn update_activity_options_refuses_a_reserved_queue() {
    let reserved = |own: &str| {
        let mut state = make_open_state_with_activity("activity-1");
        state.task_queue = TaskQueueName(own.into());
        let mut request = make_update_activity_options_request("activity-1");
        request.task_queue = FieldChange::Set(TaskQueueName("temporal-sys-per-ns-tq".into()));
        kernel().apply(
            LoadedRun::Existing(state),
            Command::UpdateActivityOptions(request),
        )
    };
    assert_eq!(
        reserved("queue").unwrap_err(),
        Reject::InvalidActivityOptions(
            "cannot use internal per-namespace task queue:temporal-sys-per-ns-tq (in parent \
             component task queue: queue)"
                .into()
        )
    );
    assert!(reserved("temporal-sys-per-ns-own").is_ok());
}

#[test]
fn update_activity_options_validates_an_empty_policy_without_schedule_defaults() {
    let state = make_open_state_with_activity("a");
    let mut request = make_update_activity_options_request("a");
    request.retry_policy.maximum_attempts = FieldChange::Set(3);
    let error = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateActivityOptions(request),
        )
        .unwrap_err();
    assert_eq!(
        error,
        Reject::InvalidActivityRetryPolicy(
            "BackoffCoefficient cannot be less than 1 on retry policy.".into()
        )
    );
}

fn compatible_run(
    offered_stamp: &str,
    assignment: tokeira_kernel::ActivityBuildAssignment,
) -> WorkflowState {
    let mut state = make_open_state_with_activity("activity-1");
    state.pending_workflow_task = make_open_state_with_started_wft().pending_workflow_task;
    state
        .versioning_info
        .get_or_insert_default()
        .most_recent_worker_version_stamp = Some(WorkerVersionStamp {
        build_id: offered_stamp.into(),
        use_versioning: true,
    });
    let activity = state.activities.get_mut("activity-1").unwrap();
    activity.build_id = Some(tokeira_types::BuildId(String::new()));
    activity.worker_versioning.assignment = match assignment {
        tokeira_kernel::ActivityBuildAssignment::Workflow => {
            state.build_id = Some(tokeira_types::BuildId(offered_stamp.into()));
            Some(assignment)
        }
        tokeira_kernel::ActivityBuildAssignment::Independent(_) => None,
    };
    state
}

fn completion_with_stamp(state: &WorkflowState, build: &str) -> WorkflowTaskCompletedRequest {
    let mut request = speculative_completion_request(state, Vec::new());
    request.worker_version = Some(tokeira_kernel::WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(WorkerVersionStamp {
            build_id: build.into(),
            use_versioning: true,
        }),
    });
    request
}

// A task already in matching stays in its backlog when the opted-in stamp
// moves. An attempt still in backoff resolves afresh when its timer fires
// (service/matching/task_queue_partition_manager.go:889-950 and
// service/history/timer_queue_active_task_executor.go:591-610 @ v1.32.0).
#[test]
fn moving_the_stamp_keeps_only_offers_already_in_matching() {
    let build = |id: &str| tokeira_types::BuildId(id.into());
    let independent = tokeira_kernel::ActivityBuildAssignment::Independent(build("unused"));
    for (due_in, recorded) in [
        (None, Some(build("b"))),
        (Some(Duration::seconds(-1)), Some(build("b"))),
        (Some(Duration::seconds(1)), None),
    ] {
        let offered = recorded.clone().map(OfferedBuild::Build);
        let mut state = compatible_run("b", independent.clone());
        state
            .activities
            .get_mut("activity-1")
            .unwrap()
            .current_attempt_scheduled_at = due_in.map(|offset| now() + offset);
        let request = completion_with_stamp(&state, "c");
        let next = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap()
            .next_state;
        let activity = &next.activities["activity-1"];
        assert_eq!(activity.worker_versioning.offered_build, offered);
        let queue = next.activity_dispatch_queue(activity);
        assert_eq!(queue.build_id, Some(recorded.unwrap_or_else(|| build("c"))));
    }
}

// The record rides only on a move. A completion that keeps the build, a
// run that stays unversioned and a fencing control edit record nothing,
// and the edit's replacement resolves from the run as it stands.
#[test]
fn offers_are_recorded_only_when_a_legacy_build_moves() {
    let independent =
        tokeira_kernel::ActivityBuildAssignment::Independent(tokeira_types::BuildId("x".into()));
    let state = compatible_run("b", independent.clone());
    let same = completion_with_stamp(&state, "b");
    let next = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(same),
        )
        .unwrap()
        .next_state;
    assert_eq!(
        next.activities["activity-1"].worker_versioning,
        Default::default()
    );

    let mut unversioned = compatible_run("b", independent.clone());
    unversioned.versioning_info = None;
    let mut stays = completion_with_stamp(&unversioned, "c");
    stays
        .worker_version
        .as_mut()
        .unwrap()
        .stamp
        .as_mut()
        .unwrap()
        .use_versioning = false;
    let next = kernel()
        .apply(
            LoadedRun::Existing(unversioned),
            Command::WorkflowTaskCompleted(stays),
        )
        .unwrap()
        .next_state;
    assert_eq!(
        next.activities["activity-1"].worker_versioning,
        Default::default()
    );

    let mut offered = compatible_run("c", independent);
    offered
        .activities
        .get_mut("activity-1")
        .unwrap()
        .worker_versioning
        .offered_build = Some(OfferedBuild::Build(tokeira_types::BuildId("b".into())));
    let transition = kernel()
        .apply(
            LoadedRun::Existing(offered),
            Command::UpdateActivityOptions(make_update_activity_options_request("activity-1")),
        )
        .unwrap();
    assert!(matches!(
        &transition.dispatch_ops[..],
        [DispatchOp::EnqueueActivityTask { queue, .. }]
            if queue.build_id == Some(tokeira_types::BuildId("c".into()))
    ));
    assert_eq!(
        transition.next_state.activities["activity-1"]
            .worker_versioning
            .offered_build,
        None
    );
}

// A completion on an unassigned run records whatever stamp the worker
// reports (service/history/api/respondworkflowtaskcompleted/api.go:231-243 @ v1.32.0).
// A task already in matching stays in the backlog it was offered on: the
// unversioned one when the run had no build, by its nil directive
// (service/history/worker_versioning_util.go:227-236 @ v1.32.0).
#[test]
fn moves_to_and_from_unversioned_workers_keep_offers_in_matching() {
    let independent =
        tokeira_kernel::ActivityBuildAssignment::Independent(tokeira_types::BuildId("x".into()));
    let mut unversioned = compatible_run("b", independent.clone());
    unversioned.versioning_info = None;
    let gains = completion_with_stamp(&unversioned, "c");
    let next = kernel()
        .apply(
            LoadedRun::Existing(unversioned),
            Command::WorkflowTaskCompleted(gains),
        )
        .unwrap()
        .next_state;
    let activity = &next.activities["activity-1"];
    assert_eq!(
        activity.worker_versioning.offered_build,
        Some(OfferedBuild::Unversioned)
    );
    assert_eq!(next.activity_dispatch_queue(activity).build_id, None);

    let versioned = compatible_run("b", independent);
    let mut loses = completion_with_stamp(&versioned, "c");
    loses
        .worker_version
        .as_mut()
        .unwrap()
        .stamp
        .as_mut()
        .unwrap()
        .use_versioning = false;
    let next = kernel()
        .apply(
            LoadedRun::Existing(versioned),
            Command::WorkflowTaskCompleted(loses),
        )
        .unwrap()
        .next_state;
    let activity = &next.activities["activity-1"];
    let b = tokeira_types::BuildId("b".into());
    assert_eq!(
        activity.worker_versioning.offered_build,
        Some(OfferedBuild::Build(b.clone()))
    );
    assert_eq!(next.activity_dispatch_queue(activity).build_id, Some(b));
}

fn start_on(state: WorkflowState, build: &str) -> Result<Transition, Reject> {
    let polled_task_queue = state.task_queue.clone();
    kernel().apply(
        LoadedRun::Existing(state),
        Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
            worker_version: Some(WorkerVersionStamp {
                build_id: build.into(),
                use_versioning: true,
            }),
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq: LogicalTaskSeq(3),
            worker_identity: WorkerIdentity("worker-a".into()),
            request_id: "start-wft".into(),
            history_size_bytes: 0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            polled_task_queue,
            now: now(),
        }),
    )
}

// Once a workflow task has completed, v1.32.0 refuses a start on any build
// but the assignment, with or without an assignment, unless a redirect rule
// supplied redirect info, and Tokeira refuses those rules
// (service/history/workflow/mutable_state_impl.go:3658-3669 @ v1.32.0).
// Before the first completion the start still assigns the run and counts a
// redirect away from an earlier assignment
// (service/history/workflow/mutable_state_impl.go:3671-3679 and
// service/history/workflow/workflow_task_state_machine.go:204-243 @ v1.32.0).
#[test]
fn a_start_on_another_build_after_a_completion_is_refused() {
    let b = tokeira_types::BuildId("b".into());
    let mut assigned = compatible_run("b", tokeira_kernel::ActivityBuildAssignment::Workflow);
    assigned.pending_workflow_task = make_open_state_with_pending_wft().pending_workflow_task;
    assigned.previous_started_event_id = 5;
    assert_eq!(
        start_on(assigned.clone(), "c").unwrap_err(),
        Reject::ObsoleteDispatchBuildId
    );
    let started = start_on(assigned, "b").unwrap().next_state;
    assert_eq!(started.assigned_build_id(), Some(&b));

    let mut unassigned = compatible_run(
        "b",
        tokeira_kernel::ActivityBuildAssignment::Independent(b.clone()),
    );
    unassigned.pending_workflow_task = make_open_state_with_pending_wft().pending_workflow_task;
    unassigned.previous_started_event_id = 5;
    assert_eq!(
        start_on(unassigned, "b").unwrap_err(),
        Reject::ObsoleteDispatchBuildId
    );

    let mut first = make_open_state_with_pending_wft();
    first.build_id = Some(b);
    let started = start_on(first, "c").unwrap();
    assert!(matches!(
        started.history_events.as_slice(),
        [event] if matches!(event.kind, HistoryEventKind::WorkflowTaskStarted {
            build_id_redirect_counter: 1,
            ..
        })
    ));
    assert_eq!(
        started.next_state.assigned_build_id(),
        Some(&tokeira_types::BuildId("c".into()))
    );
}

fn start_with(state: WorkflowState, worker_version: Option<WorkerVersionStamp>) -> Transition {
    let logical_seq = state.pending_workflow_task.as_ref().unwrap().logical_seq;
    let polled_task_queue = state.task_queue.clone();
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq,
                worker_identity: WorkerIdentity("worker-a".into()),
                request_id: format!("start-{}", logical_seq.0),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue,
                now: now(),
            }),
        )
        .unwrap()
}

fn fail_started(state: WorkflowState) -> WorkflowState {
    fail_started_transition(state).next_state
}

fn fail_started_transition(state: WorkflowState) -> Transition {
    let pending = state.pending_workflow_task.clone().unwrap();
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: pending.logical_seq,
                started_event_id: pending.started_event_id.unwrap(),
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }),
        )
        .unwrap()
}

// Before the first completion an assigned run's retry goes to unversioned
// workers. Starting there counts a redirect, and leaving the failed
// attempt's build turns the retry into a normal task. A further retry on
// the same kind of worker stays transient, and its events written at
// completion keep the count
// (common/worker_versioning/worker_versioning.go:286-292,
// service/history/workflow/mutable_state_impl.go:3671-3679 and
// service/history/workflow/workflow_task_state_machine.go:113-118,644-685 @ v1.32.0).
// A redirect count belongs to a started attempt, and the next start sets
// its own (service/history/workflow/workflow_task_state_machine.go:204-243 @ v1.32.0).
// Replay ends a failed or timed-out attempt's count as the live paths do, so
// a replayed retry never holds a count the reader refuses on an unstarted task.
#[test]
fn replay_drops_the_redirect_count_of_an_attempt_that_fails_or_times_out() {
    let start_req = make_start_request();
    let versioned = WorkerVersionStamp {
        build_id: "b".into(),
        use_versioning: true,
    };
    for timed_out in [false, true] {
        let start = kernel()
            .apply(LoadedRun::Absent, Command::Start(start_req.clone()))
            .unwrap();
        let first = start_with(start.next_state.clone(), Some(versioned.clone()));
        let failed = fail_started_transition(first.next_state.clone());
        let converted = start_with(failed.next_state.clone(), None);
        assert_eq!(converted.next_state.workflow_task_redirect_counter, 1);
        let pending = converted.next_state.pending_workflow_task.clone().unwrap();
        let ended = if timed_out {
            kernel()
                .apply(
                    LoadedRun::Existing(converted.next_state.clone()),
                    Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                        logical_seq: pending.logical_seq,
                        started_event_id: pending.started_event_id.unwrap(),
                        timeout_type: WorkflowTaskTimeoutType::StartToClose,
                        now: now(),
                    }),
                )
                .unwrap()
        } else {
            fail_started_transition(converted.next_state.clone())
        };
        assert_eq!(ended.next_state.workflow_task_redirect_counter, 0);
        let history = [start, first, failed, converted, ended]
            .iter()
            .flat_map(|transition| transition.history_events.clone())
            .collect::<Vec<_>>();
        let replayed = kernel()
            .replay_history_prefix(replay_context_from_start(&start_req), &history)
            .unwrap();
        assert_eq!(
            replayed.workflow_task_redirect_counter, 0,
            "timed out: {timed_out}"
        );
    }
}

#[test]
fn an_unversioned_retry_on_an_assigned_run_counts_a_redirect() {
    let b = tokeira_types::BuildId("b".into());
    let versioned = WorkerVersionStamp {
        build_id: "b".into(),
        use_versioning: true,
    };
    let first = start_with(make_open_state_with_pending_wft(), Some(versioned));
    assert!(matches!(
        first.history_events.as_slice(),
        [event] if matches!(event.kind, HistoryEventKind::WorkflowTaskStarted {
            build_id_redirect_counter: 0,
            ..
        })
    ));
    assert_eq!(first.next_state.assigned_build_id(), Some(&b));

    let retry = fail_started(first.next_state);
    let pending = retry.pending_workflow_task.clone().unwrap();
    assert_eq!(pending.attempt, 2);
    let converted = start_with(retry, None);
    let [scheduled, started] = converted.history_events.as_slice() else {
        panic!(
            "expected Scheduled and Started, got {:?}",
            converted.history_events
        );
    };
    assert_eq!(scheduled.happened_at, pending.scheduled_at);
    assert!(matches!(
        scheduled.kind,
        HistoryEventKind::WorkflowTaskScheduled { attempt: 2, .. }
    ));
    assert!(matches!(
        started.kind,
        HistoryEventKind::WorkflowTaskStarted {
            attempt: 1,
            build_id_redirect_counter: 1,
            scheduled_event_id,
            ..
        } if scheduled_event_id == scheduled.event_id
    ));
    let state = converted.next_state;
    assert_eq!(state.assigned_build_id(), Some(&b));
    let task = state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(task.attempt, 1);
    assert_eq!(task.task_type, tokeira_kernel::WorkflowTaskType::Normal);

    let transient = start_with(fail_started(state), None);
    assert!(transient.history_events.is_empty());
    let state = transient.next_state;
    let request = speculative_completion_request(&state, Vec::new());
    let completed = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    assert!(completed.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowTaskStarted {
            attempt: 2,
            build_id_redirect_counter: 1,
            ..
        }
    )));
    assert_eq!(completed.next_state.workflow_task_build, None);
    assert_eq!(completed.next_state.workflow_task_redirect_counter, 0);
}

#[test]
fn update_activity_options_unknown_activity() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::UpdateActivityOptions(make_update_activity_options_request("missing")),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownActivity("missing".into()));
}

#[test]
fn pause_activity_happy_path() {
    let req = make_pause_activity_request("activity-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state_with_activity("activity-1")),
            Command::PauseActivity(req.clone()),
        )
        .unwrap();
    assert!(transition.history_events.is_empty());
    let activity = transition.next_state.activities.get("activity-1").unwrap();
    assert_eq!(activity.stamp, 1);
    assert!(
        matches!(&activity.pause_info, Some(ActivityPauseInfo { identity, reason, .. }) if identity == &req.identity && reason == &req.reason)
    );
}

#[test]
fn pause_activity_unknown_activity() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::PauseActivity(make_pause_activity_request("missing")),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownActivity("missing".into()));
}

#[test]
fn rule_driven_pause_activity_skips_request_dedupe() {
    // A rule-driven pause (rule_id set) is a state-idempotent internal action and
    // must not record a permanent per-run request-dedupe entry: otherwise a
    // re-pause after the operator unpauses would dedupe to a no-op while the poll
    // seam still drops the offer, stranding the activity unpaused-but-undelivered.
    let mut req = make_pause_activity_request("activity-1");
    req.rule_id = Some("rule-1".into());
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state_with_activity("activity-1")),
            Command::PauseActivity(req),
        )
        .unwrap();
    assert!(
        transition.request_dedupe_ops.is_empty(),
        "rule-driven pause must not record a request-dedupe entry"
    );
    assert!(
        transition.next_state.activities["activity-1"]
            .pause_info
            .is_some(),
        "the activity is still paused"
    );
}

#[test]
fn conflicting_pause_rejects_the_entire_type() {
    let mut state = make_open_state_with_activity("a");
    let mut other = state.activities["a"].clone();
    other.activity_id = "b".into();
    state.activities.insert("b".into(), other);
    let mut req = make_pause_activity_request("b");
    req.pause_request_id = "first".into();
    let paused = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::PauseActivity(req.clone()),
        )
        .unwrap();
    req.target =
        ActivityControlTarget::Type(paused.next_state.activities["a"].activity_type.clone());
    req.pause_request_id = "second".into();
    assert_eq!(
        kernel()
            .apply(
                LoadedRun::Existing(paused.next_state),
                Command::PauseActivity(req)
            )
            .unwrap_err(),
        Reject::ActivityAlreadyPaused
    );
}

mod activity_controls {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        // Feature: v132-standalone-activities, Property 12: retry policy updates
        // A subfield must fit every enabled policy. A bare replacement skips this check.
        #[test]
        fn retry_policy_update_is_atomic(
            initial in 1i64..20,
            maximum in 0i64..20,
            attempts in 0u32..4,
            replace in any::<bool>(),
            nested in any::<bool>(),
        ) {
            let mut state = make_open_state_with_activity("a");
            let mut policy = retry_policy();
            policy.maximum_interval = None;
            let first = state.activities.get_mut("a").unwrap();
            first.retry_policy = Some(policy.clone());
            let mut other = first.clone();
            other.activity_id = "b".into();
            policy.initial_interval = Duration::seconds(initial);
            policy.maximum_attempts = attempts;
            other.retry_policy = Some(policy.clone());
            state.activities.insert("b".into(), other);
            let mut request = make_update_activity_options_request("");
            request.target = ActivityControlTarget::All;
            let cap = Some(Duration::seconds(maximum));
            if replace {
                policy.maximum_interval = cap;
                request.retry_policy.replacement = FieldChange::Set(Some(policy));
            }
            if nested || !replace {
                request.retry_policy.maximum_interval = FieldChange::Set(cap);
            }
            let result = kernel().apply(LoadedRun::Existing(state), Command::UpdateActivityOptions(request));
            if (nested || !replace) && attempts != 1 && maximum > 0 && maximum < initial {
                prop_assert_eq!(result.unwrap_err(), Reject::InvalidActivityRetryPolicy(
                    "MaximumInterval cannot be less than InitialInterval on retry policy.".into()
                ));
            } else {
                let transition = result.unwrap();
                prop_assert_eq!(transition.activity_ops.len(), 2);
                for activity in transition.next_state.activities.values() {
                    prop_assert_eq!(activity.retry_policy.as_ref().unwrap().maximum_interval, cap);
                }
            }
        }

        // Feature: v132-standalone-activities, Property 6: pause request-id idempotency
        // Only the active pause owns an id, including the empty legacy id.
        #[test]
        fn pause_request_id_idempotency(steps in prop::collection::vec(0u8..6, 1..40)) {
            let mut state = make_open_state_with_activity("a");
            let mut owner = None;
            for step in steps {
                let command = match step {
                    0..=2 => {
                        let id = ["", "r1", "r2"][step as usize];
                        let mut req = make_pause_activity_request("a");
                        req.pause_request_id = id.into();
                        if let Some(current) = owner {
                            let result = kernel().apply(LoadedRun::Existing(state.clone()),Command::PauseActivity(req));
                            if current != id {
                                prop_assert_eq!(result.unwrap_err(),Reject::ActivityAlreadyPaused);
                            } else {
                                let retry = result.unwrap();
                                prop_assert!(retry.activity_ops.is_empty() && retry.request_dedupe_ops.is_empty());
                                prop_assert_eq!(&retry.next_state.activities,&state.activities);
                            }
                            continue;
                        }
                        owner = Some(id);
                        Command::PauseActivity(req)
                    }
                    3 => { owner = None; Command::UnpauseActivity(make_unpause_activity_request("a")) }
                    _ => {
                        let mut req = make_reset_activity_request("a");
                        req.keep_paused = step == 4;
                        if !req.keep_paused { owner = None; }
                        Command::ResetActivity(req)
                    }
                };
                let applied = kernel().apply(LoadedRun::Existing(state),command).unwrap();
                prop_assert!(applied.request_dedupe_ops.is_empty());
                state = applied.next_state;
                let activity = &state.activities["a"];
                prop_assert_eq!(activity.pause_info.is_some(),owner.is_some());
                prop_assert_eq!(activity.pause_request_id.as_str(),owner.unwrap_or_default());
            }
        }

        // Feature: v132-standalone-activities, Property 7: all selectors select every pending activity
        // An all-target operation sees exactly the pending set in the committed run.
        #[test]
        fn all_pending_activities(count in 0..12usize, op in 0..3u8) {
            let mut state = make_open_state_with_activity("a");
            let base = state.activities.remove("a").unwrap();
            for i in 0..count {
                let mut activity = base.clone();
                activity.activity_id = i.to_string();
                activity.activity_type = format!("type-{}", i%2);
                state.activities.insert(activity.activity_id.clone(),activity);
            }
            if count > 0 && op == 0 {
                let mut pause = make_pause_activity_request("");
                pause.target = ActivityControlTarget::All;
                state = kernel().apply(LoadedRun::Existing(state),Command::PauseActivity(pause)).unwrap().next_state;
            }
            let command = match op {
                0 => Command::UnpauseActivity(UnpauseActivityRequest { target: ActivityControlTarget::All, ..make_unpause_activity_request("") }),
                1 => Command::ResetActivity(ResetActivityRequest { target: ActivityControlTarget::All, ..make_reset_activity_request("") }),
                _ => Command::UpdateActivityOptions(UpdateActivityOptionsRequest { target: ActivityControlTarget::All, ..make_update_activity_options_request("") }),
            };
            let result = kernel().apply(LoadedRun::Existing(state),command);
            if count == 0 {
                prop_assert!(matches!(result, Err(Reject::UnknownActivity(_))));
            } else {
                let transition = result.unwrap();
                prop_assert_eq!(transition.activity_ops.len(), count);
                prop_assert!(transition.next_state.activities.values().all(|a| a.pause_info.is_none() && a.stamp > 0));
            }
        }

        // Feature: v132-standalone-activities, Property 8: reset unpause matrix
        // A reset dispatches only if no attempt owns the activity and no pause remains.
        #[test]
        fn reset_unpause_matrix(started in any::<bool>(), paused in any::<bool>(), keep_paused in any::<bool>(), clear in any::<bool>()) {
            let mut state = make_open_state_with_activity("a");
            let a = state.activities.get_mut("a").unwrap();
            a.heartbeat_details = Some(Payloads::default());
            if started {
                a.started_event_id = Some(6);
                a.started_at = Some(now());
            }
            if paused {
                let mut pause = make_pause_activity_request("a");
                pause.pause_request_id = "id".into();
                state = kernel().apply(LoadedRun::Existing(state),Command::PauseActivity(pause)).unwrap().next_state;
            }
            let control = ResetActivityRequest {keep_paused, reset_heartbeat: clear, ..make_reset_activity_request("a")};
            let result = kernel().apply(LoadedRun::Existing(state),Command::ResetActivity(control)).unwrap();
            let a = &result.next_state.activities["a"];
            let held = paused && keep_paused;
            prop_assert_eq!(a.pause_info.is_some(),held);
            prop_assert_eq!(a.pause_request_id.as_str(), if held { "id" } else { "" });
            prop_assert_eq!(result.dispatch_ops.len(),usize::from(!started && !held));
            prop_assert_eq!(a.heartbeat_details.is_none(),clear && !started && !held);
            prop_assert_eq!(a.reset_heartbeats,clear);
        }
    }
}

#[test]
fn unpause_workflow_skips_started_and_individually_paused_activities() {
    // Workflow pause only suppressed dispatch for scheduled activities. On
    // unpause, a running attempt keeps executing and an individually-paused
    // activity must stay paused, so neither is re-enqueued — re-dispatching them
    // would leak a durable dispatch row that no worker can start.
    let mut state = make_paused_state_with_activity("scheduled-act");
    let base = state.activities["scheduled-act"].clone();

    let mut started = base.clone();
    started.activity_id = "started-act".into();
    started.schedule_event_id = 8;
    started.started_at = Some(OffsetDateTime::UNIX_EPOCH);
    started.started_event_id = Some(9);
    state.activities.insert("started-act".into(), started);

    let mut paused = base.clone();
    paused.activity_id = "paused-act".into();
    paused.schedule_event_id = 10;
    paused.pause_info = Some(ActivityPauseInfo {
        pause_time: OffsetDateTime::UNIX_EPOCH,
        identity: "operator".into(),
        reason: "hold".into(),
        rule_id: None,
    });
    state.activities.insert("paused-act".into(), paused);

    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UnpauseWorkflow(make_unpause_workflow_request()),
        )
        .unwrap();

    let dispatched: Vec<_> = transition
        .dispatch_ops
        .iter()
        .filter_map(|op| match op {
            DispatchOp::EnqueueActivityTask { activity_id, .. } => Some(activity_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        dispatched,
        vec!["scheduled-act".to_string()],
        "only the scheduled activity is re-enqueued"
    );
    let upserted: Vec<_> = transition
        .activity_ops
        .iter()
        .filter_map(|op| match op {
            ActivityOp::Upsert(activity) => Some(activity.activity_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(upserted, vec!["scheduled-act".to_string()]);
    assert!(
        transition.next_state.activities["started-act"]
            .started_event_id
            .is_some()
    );
    assert!(
        transition.next_state.activities["paused-act"]
            .pause_info
            .is_some()
    );
}

#[test]
fn unpause_activity_happy_path() {
    let mut state = make_open_state_with_activity("activity-1");
    if let Some(activity) = state.activities.get_mut("activity-1") {
        activity.pause_info = Some(ActivityPauseInfo {
            pause_time: now(),
            identity: "operator".into(),
            reason: "pause".into(),
            rule_id: None,
        });
        activity.stamp = 1;
    }
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UnpauseActivity(make_unpause_activity_request("activity-1")),
        )
        .unwrap();
    let activity = transition.next_state.activities.get("activity-1").unwrap();
    assert!(activity.pause_info.is_none());
    assert_eq!(activity.stamp, 2);
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(matches!(
        transition.dispatch_ops[0],
        DispatchOp::EnqueueActivityTask { .. }
    ));
}

#[test]
fn unpause_activity_heartbeat_reset_clears_details_and_time() {
    for reset_heartbeat in [false, true] {
        let mut state = make_open_state_with_activity("activity-1");
        if let Some(activity) = state.activities.get_mut("activity-1") {
            activity.pause_info = Some(ActivityPauseInfo {
                pause_time: now(),
                identity: "operator".into(),
                reason: "pause".into(),
                rule_id: None,
            });
            activity.heartbeat_details = Some(Payloads::default());
            activity.last_heartbeat_at = Some(now());
        }
        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::UnpauseActivity(UnpauseActivityRequest {
                    reset_heartbeat,
                    ..make_unpause_activity_request("activity-1")
                }),
            )
            .unwrap();
        let activity = transition.next_state.activities.get("activity-1").unwrap();
        // `UnpauseActivity` clears both together when asked
        // (activity.go:404-407 @ v1.32.0).
        let (details, time) = if reset_heartbeat {
            (None, None)
        } else {
            (Some(Payloads::default()), Some(now()))
        };
        assert_eq!(activity.heartbeat_details, details);
        assert_eq!(activity.last_heartbeat_at, time);
    }
}

#[test]
fn unpause_activity_not_paused_is_noop() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state_with_activity("activity-1")),
            Command::UnpauseActivity(make_unpause_activity_request("activity-1")),
        )
        .unwrap();
    assert!(transition.activity_ops.is_empty());
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn unpause_activity_unknown_activity() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::UnpauseActivity(make_unpause_activity_request("missing")),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownActivity("missing".into()));
}

fn reset_with_original_policy(policy: Option<RetryPolicy>) -> ResetActivityRequest {
    let mut request = make_reset_activity_request("a");
    request.restore_original_options = true;
    request.original_options.insert(
        "a".into(),
        tokeira_kernel::ActivityOriginalOptions {
            task_queue: TaskQueueName("original".into()),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: Some(Duration::minutes(1)),
            heartbeat_timeout: None,
            retry_policy: policy,
            priority: None,
        },
    );
    request
}

#[test]
fn reset_activity_keeps_current_policy_when_original_is_absent() {
    let mut state = make_open_state_with_activity("a");
    state.activities.get_mut("a").unwrap().retry_policy = Some(retry_policy());
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ResetActivity(reset_with_original_policy(None)),
        )
        .unwrap();
    assert_eq!(
        transition.next_state.activities["a"].retry_policy,
        Some(retry_policy())
    );
}

#[test]
fn update_activity_options_keeps_retry_exclusions_on_restore() {
    assert_activity_policy_update(true, true);
}

#[test]
fn update_activity_options_keeps_retry_exclusions_on_replacement() {
    assert_activity_policy_update(false, true);
}

#[test]
fn update_activity_options_cannot_enable_retries() {
    assert_activity_policy_update(false, false);
    assert_activity_policy_update(true, false);
    let mut request = make_update_activity_options_request("a");
    request.retry_policy.maximum_attempts = FieldChange::Set(1);
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state_with_activity("a")),
            Command::UpdateActivityOptions(request),
        )
        .unwrap();
    assert!(transition.next_state.activities["a"].retry_policy.is_none());
}

fn assert_activity_policy_update(restore: bool, enabled: bool) {
    let mut state = make_open_state_with_activity("a");
    state.activities.get_mut("a").unwrap().retry_policy = enabled.then(|| RetryPolicy {
        initial_interval: Duration::seconds(3),
        maximum_interval: None,
        maximum_attempts: 9,
        backoff_coefficient: 1.5,
        non_retryable_error_types: vec!["current".into()],
    });
    let mut request = make_update_activity_options_request("a");
    if restore {
        request.restore_original_options = true;
        request.original_options =
            reset_with_original_policy(Some(retry_policy())).original_options;
    } else {
        request.retry_policy.replacement = FieldChange::Set(Some(retry_policy()));
    }
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateActivityOptions(request),
        )
        .unwrap();
    assert_eq!(
        transition.next_state.activities["a"].retry_policy,
        enabled.then(|| RetryPolicy {
            non_retryable_error_types: vec!["current".into()],
            ..retry_policy()
        })
    );
}

#[test]
fn reset_activity_preserves_absent_policy_on_an_internal_schedule() {
    let state = make_open_state_with_activity("a");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ResetActivity(reset_with_original_policy(None)),
        )
        .unwrap();
    let reset = &transition.next_state.activities["a"];
    assert!(reset.retry_policy.is_none());
    assert_eq!(reset.task_queue.0, "original");
}

#[test]
fn reset_activity_keeps_current_non_retryable_error_types() {
    let mut state = make_open_state_with_activity("a");
    let request = reset_with_original_policy(Some(retry_policy()));
    let current = vec!["changed".to_owned()];
    state.activities.get_mut("a").unwrap().retry_policy = Some(RetryPolicy {
        initial_interval: Duration::seconds(3),
        backoff_coefficient: 1.5,
        maximum_interval: None,
        maximum_attempts: 9,
        non_retryable_error_types: current.clone(),
    });
    let transition = kernel()
        .apply(LoadedRun::Existing(state), Command::ResetActivity(request))
        .unwrap();
    let expected = RetryPolicy {
        non_retryable_error_types: current,
        ..retry_policy()
    };
    assert_eq!(
        transition.next_state.activities["a"].retry_policy.as_ref(),
        Some(&expected)
    );
}

#[test]
fn reset_activity_happy_path() {
    let mut state = make_open_state_with_activity("activity-1");
    if let Some(activity) = state.activities.get_mut("activity-1") {
        activity.attempt = 5;
        activity.heartbeat_details = Some(Payloads::default());
        activity.last_heartbeat_at = Some(now());
    }
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ResetActivity(make_reset_activity_request("activity-1")),
        )
        .unwrap();
    let activity = transition.next_state.activities.get("activity-1").unwrap();
    assert_eq!(activity.attempt, 1);
    assert_eq!(activity.stamp, 1);
    assert!(activity.heartbeat_details.is_none());
    // A scheduled activity's reset clears the time with the details
    // (`ResetActivity`, activity.go:699-703 @ v1.32.0).
    assert_eq!(activity.last_heartbeat_at, None);
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(transition.history_events.is_empty());
}

#[test]
fn reset_activity_preserves_heartbeat_without_reset_flag() {
    let mut state = make_open_state_with_activity("activity-1");
    let heartbeat = Payloads(vec![Payload {
        data: b"progress".to_vec(),
        metadata: BTreeMap::new(),
        external_payloads: Vec::new(),
    }]);
    if let Some(activity) = state.activities.get_mut("activity-1") {
        activity.attempt = 5;
        activity.heartbeat_details = Some(heartbeat.clone());
        activity.last_heartbeat_at = Some(now());
    }
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ResetActivity(make_reset_activity_request_with_heartbeat_policy(
                "activity-1",
                false,
            )),
        )
        .unwrap();
    let activity = transition.next_state.activities.get("activity-1").unwrap();
    assert_eq!(activity.attempt, 1);
    assert_eq!(activity.heartbeat_details, Some(heartbeat));
    assert_eq!(activity.last_heartbeat_at, Some(now()));
}

#[test]
fn reset_activity_of_a_started_activity_defers_the_heartbeat_clear() {
    // The running worker may keep heartbeating, so a reset of a started
    // activity only flags the clear; retry preparation applies it
    // (`UpdateActivityInfoForRetries`, activity.go:132-136 @ v1.32.0).
    let mut state = make_open_state_with_activity("activity-1");
    if let Some(activity) = state.activities.get_mut("activity-1") {
        activity.started_at = Some(now());
        activity.started_event_id = Some(6);
        activity.heartbeat_details = Some(Payloads::default());
        activity.last_heartbeat_at = Some(now());
    }
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ResetActivity(make_reset_activity_request("activity-1")),
        )
        .unwrap();
    let activity = transition.next_state.activities.get("activity-1").unwrap();
    assert!(activity.reset_heartbeats);
    assert_eq!(activity.heartbeat_details, Some(Payloads::default()));
    assert_eq!(activity.last_heartbeat_at, Some(now()));
}

#[test]
fn reset_activity_unknown_activity() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::ResetActivity(make_reset_activity_request("missing")),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownActivity("missing".into()));
}

fn start_with_sticky_affinity(
    sticky: bool,
    worker_version: Option<WorkerVersionStamp>,
) -> Transition {
    let mut state = make_open_state_with_pending_wft();
    state.sticky = Some(StickyAffinity {
        sticky_queue: TaskQueueName("queue:sticky".into()),
        schedule_to_start_timeout: Duration::seconds(30),
        worker_identity: WorkerIdentity("worker-a".into()),
    });
    let polled_task_queue = if sticky {
        TaskQueueName("queue:sticky".into())
    } else {
        state.task_queue.clone()
    };
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                worker_identity: WorkerIdentity("worker-a".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue,
                now: now(),
            }),
        )
        .unwrap()
}

#[test]
fn workflow_task_started_with_sticky() {
    let transition = start_with_sticky_affinity(true, None);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskStarted { attempt: 1, .. }
    ));
    let pending = transition.next_state.pending_workflow_task.unwrap();
    assert_eq!(pending.started_event_id, Some(10));
    assert_eq!(pending.attempt, 1);
    let sticky = transition.next_state.sticky.unwrap();
    assert_eq!(sticky.worker_identity, WorkerIdentity("worker-a".into()));
    assert_eq!(sticky.sticky_queue, TaskQueueName("queue:sticky".into()));
}

#[test]
fn workflow_task_started_with_deployment_transition_keeps_started_wft_running() {
    let target = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "build-a".into(),
    };
    let state = make_open_state_with_pending_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                worker_identity: WorkerIdentity("worker-a".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: Some(VersionTarget::Deployment(target.clone())),
                deployment_transition_revision_number: Some(42),
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }),
        )
        .unwrap();

    let pending = transition.next_state.pending_workflow_task.unwrap();
    assert_eq!(pending.started_event_id, Some(10));
    assert_eq!(pending.started_at, Some(now()));
    assert_eq!(transition.next_state.sticky, None);
    let info = transition.next_state.versioning_info.unwrap();
    assert_eq!(
        info.version_transition,
        Some(VersionTarget::Deployment(target))
    );
    assert_eq!(info.revision_number, 42);
}

#[test]
fn start_deployment_transition_schedules_wft_when_missing() {
    let target = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "build-a".into(),
    };
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::StartDeploymentTransition(StartDeploymentTransitionRequest {
                target: VersionTarget::Deployment(target.clone()),
                revision_number: 42,
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert_eq!(transition.dispatch_ops.len(), 1);
    let pending = transition
        .next_state
        .pending_workflow_task
        .expect("transition schedules a workflow task");
    assert_eq!(pending.logical_seq, LogicalTaskSeq(4));
    let info = transition.next_state.versioning_info.unwrap();
    assert_eq!(
        info.version_transition,
        Some(VersionTarget::Deployment(target))
    );
    assert_eq!(info.revision_number, 42);
}

#[test]
fn start_deployment_transition_fences_and_redispatches_pending_wft_without_history() {
    let target = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "build-a".into(),
    };
    let mut state = make_open_state_with_pending_wft();
    state.sticky = Some(StickyAffinity {
        sticky_queue: tokeira_types::TaskQueueName(String::new()),
        schedule_to_start_timeout: time::Duration::ZERO,
        worker_identity: WorkerIdentity("sticky".into()),
    });

    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::StartDeploymentTransition(StartDeploymentTransitionRequest {
                target: VersionTarget::Deployment(target.clone()),
                revision_number: 43,
                now: now(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.is_empty());
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(matches!(
        &transition.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            queue,
            logical_seq: LogicalTaskSeq(4),
            sticky_preferred: None,
            speculative: false,
            ..
        } if queue.task_queue.0 == "queue"
            && queue.deployment.is_none()
            && queue.build_id.is_none()
    ));
    assert_eq!(transition.next_state.sticky, None);
    let pending = transition.next_state.pending_workflow_task.unwrap();
    assert_eq!(pending.logical_seq, LogicalTaskSeq(4));
    assert_eq!(pending.started_event_id, None);
    let info = transition.next_state.versioning_info.unwrap();
    assert_eq!(
        info.version_transition,
        Some(VersionTarget::Deployment(target))
    );
    assert_eq!(info.revision_number, 43);
}

#[test]
fn a_start_command_cannot_serialize_an_inherited_move_to_unversioned() {
    let mut start = make_start_request();
    start.inherited_versioning_info = Some(WorkflowVersioningInfo {
        version_transition: Some(VersionTarget::Unversioned),
        ..Default::default()
    });
    assert!(postcard::to_allocvec(&start).is_err());
}

#[test]
fn transition_to_the_effective_deployment_is_an_internal_error() {
    let version = WorkerDeploymentVersionRef {
        deployment_name: "workers".into(),
        build_id: "v1".into(),
    };
    for target in [
        VersionTarget::Unversioned,
        VersionTarget::Deployment(version),
    ] {
        let mut state = make_open_state_with_pending_wft();
        if let Some(version) = target.deployment() {
            state.apply_wft_versioning(
                VersioningBehavior::AutoUpgrade,
                Some(version.clone()),
                None,
            );
        }
        let reject = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::StartDeploymentTransition(StartDeploymentTransitionRequest {
                    target,
                    revision_number: 43,
                    now: now(),
                }),
            )
            .unwrap_err();
        assert_eq!(reject, Reject::DeploymentAlreadyEffective);
    }
}

#[test]
fn unversioned_transition_replaces_a_waiting_sticky_offer_on_the_normal_queue() {
    let mut state = make_open_state_with_pending_wft();
    state.sticky = Some(StickyAffinity {
        sticky_queue: TaskQueueName("cache".into()),
        schedule_to_start_timeout: Duration::seconds(5),
        worker_identity: WorkerIdentity("sticky".into()),
    });
    let version = WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: "v1".into(),
    };
    state.apply_wft_versioning(VersioningBehavior::AutoUpgrade, Some(version), None);
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::StartDeploymentTransition(StartDeploymentTransitionRequest {
                target: VersionTarget::Unversioned,
                revision_number: 0,
                now: now(),
            }),
        )
        .unwrap();
    let next = &transition.next_state;
    assert!(next.sticky.is_none());
    assert_eq!(
        next.pending_workflow_task
            .as_ref()
            .unwrap()
            .scheduled_event_id,
        pending.scheduled_event_id
    );
    assert!(transition.history_events.is_empty());
    assert!(matches!(transition.dispatch_ops.as_slice(),
        [DispatchOp::EnqueueWorkflowTask { queue, logical_seq, sticky_preferred: None, .. }]
        if queue.task_queue == next.task_queue && queue.deployment.is_none() && queue.build_id.is_none()
            && *logical_seq != pending.logical_seq));
}

#[test]
fn start_deployment_transition_leaves_pending_speculative_delivery_to_its_timeout() {
    let target = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "build-a".into(),
    };
    let mut state = make_open_state_with_pending_wft();
    state
        .pending_workflow_task
        .as_mut()
        .expect("pending workflow task")
        .task_type = tokeira_kernel::WorkflowTaskType::Speculative;

    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::StartDeploymentTransition(StartDeploymentTransitionRequest {
                target: VersionTarget::Deployment(target),
                revision_number: 44,
                now: now(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    assert_eq!(
        transition
            .next_state
            .pending_workflow_task
            .expect("speculative task remains pending")
            .logical_seq,
        LogicalTaskSeq(3)
    );
}

#[test]
fn start_deployment_transition_rejects_pinned_workflow() {
    let target = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "build-a".into(),
    };
    let mut state = make_open_state();
    state.versioning_info = Some(tokeira_kernel::WorkflowVersioningInfo {
        behavior: VersioningBehavior::Pinned,
        deployment_version: Some(WorkerDeploymentVersionRef {
            deployment_name: "deployment".into(),
            build_id: "pinned".into(),
        }),
        versioning_override: None,
        version_transition: None,
        revision_number: 7,
        continue_as_new_initial_versioning_behavior:
            tokeira_kernel::ContinueAsNewVersioningBehavior::Unspecified,
        ..tokeira_kernel::WorkflowVersioningInfo::default()
    });
    let before = state.clone();

    let reject = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::StartDeploymentTransition(StartDeploymentTransitionRequest {
                target: VersionTarget::Deployment(target),
                revision_number: 44,
                now: now(),
            }),
        )
        .unwrap_err();

    assert_eq!(reject, Reject::PinnedWorkflowCannotTransition);
    assert_eq!(before.versioning_info.unwrap().revision_number, 7);
}

#[test]
fn workflow_task_completed_with_activity_and_timer() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                commands: vec![
                    WorkflowCommand::ScheduleActivity {
                        activity_id: "activity-1".into(),
                        activity_type: "activity-type".into(),
                        task_queue: TaskQueueName("activity-q".into()),
                        input: payloads("act"),
                        header: None,
                        request_eager_execution: false,
                        use_workflow_build_id: false,
                        retry_policy: None,
                        deployment: None,
                        build_id: None,
                        schedule_to_close_timeout: Some(Duration::minutes(2)),
                        schedule_to_start_timeout: Some(Duration::seconds(30)),
                        start_to_close_timeout: Some(Duration::minutes(1)),
                        heartbeat_timeout: Some(Duration::seconds(20)),
                        priority: None,
                    },
                    WorkflowCommand::StartTimer {
                        timer_id: "timer-1".into(),
                        fire_at: now() + Duration::seconds(45),
                    },
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskCompleted { .. }
    ));
    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::ActivityTaskScheduled { .. }))
    );
    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::TimerStarted { .. }))
    );
    assert!(
        transition
            .activity_ops
            .iter()
            .any(|op| matches!(op, tokeira_kernel::ActivityOp::Upsert(_)))
    );
    assert!(
        transition
            .timer_ops
            .iter()
            .any(|op| matches!(op, tokeira_kernel::TimerOp::Upsert(_)))
    );
    assert!(
        transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueActivityTask { .. }))
    );
    assert!(transition.next_state.activities.contains_key("activity-1"));
    assert!(transition.next_state.timers.contains_key("timer-1"));
    assert!(transition.next_state.pending_workflow_task.is_none());
}

#[test]
fn workflow_task_completed_with_complete_workflow() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionCompleted { .. }
    )));
    assert_eq!(transition.next_state.status, ExecutionStatus::Completed);
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
}

#[test]
fn workflow_task_completed_with_fail_workflow() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                    failure: payload("nope"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state: RetryState::InProgress,
            attempt: 1,
            ..
        }
    )));
    assert_eq!(transition.next_state.status, ExecutionStatus::Failed);
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
}

#[test]
fn continue_as_new_closes_run() {
    let state = make_open_state_with_started_wft_and_sticky();
    let command = make_continue_as_new_command();
    let (
        expected_new_run_id,
        expected_workflow_type,
        expected_task_queue,
        expected_input,
        expected_memo,
        expected_search_attributes,
        expected_execution_timeout,
        expected_run_timeout,
        expected_task_timeout,
    ) = match &command {
        WorkflowCommand::ContinueAsNew {
            header: None,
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
        } => (
            *new_run_id,
            workflow_type.clone(),
            task_queue.clone(),
            input.clone(),
            memo.clone(),
            search_attributes.clone(),
            *workflow_execution_timeout,
            *workflow_run_timeout,
            *workflow_task_timeout,
        ),
        _ => unreachable!(),
    };
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                commands: vec![command.clone()],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert_eq!(
        transition.next_state.status,
        ExecutionStatus::ContinuedAsNew
    );
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
    assert!(transition.dispatch_ops.is_empty());
    assert!(matches!(
        &transition.history_events[1].kind,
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
        } if *new_run_id == expected_new_run_id
            && *workflow_type == expected_workflow_type
            && *task_queue == expected_task_queue
            && *input == expected_input
            && *memo == expected_memo
            && *search_attributes == expected_search_attributes
            // The execution timeout is inherited from the run, not taken from
            // the CaN command (v1.32.0 has no execution-timeout field on CaN).
            && *workflow_execution_timeout == state.workflow_execution_timeout
            && *workflow_run_timeout == expected_run_timeout
            && *workflow_task_timeout == expected_task_timeout
    ));
    let _ = expected_execution_timeout;
}

#[test]
fn continue_as_new_then_another_command() {
    let state = make_open_state_with_started_wft();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                commands: vec![
                    make_continue_as_new_command(),
                    WorkflowCommand::RequestNewWorkflowTask,
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ),
        Err(Reject::CommandsAfterClose { index: 1 })
    );
}

#[test]
fn workflow_execution_timed_out_no_entities() {
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::WorkflowExecutionTimedOut(make_timeout_request()),
        )
        .unwrap();

    assert_eq!(transition.next_state.status, ExecutionStatus::TimedOut);
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
    assert!(transition.next_state.activities.is_empty());
    assert!(transition.next_state.timers.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.request_dedupe_ops.is_empty());
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionTimedOut {
            timeout_type: WorkflowTimeoutType::RunTimeout,
            retry_state: RetryState::Timeout,
            ..
        }
    ));
}

/// A workflow timeout deletes the run's timers and keeps its activities, as Terminate does
/// (`TimeoutWorkflow` leaves activity infos in place in v1.32.0).
#[test]
fn workflow_execution_timed_out_with_entities() {
    let mut state = make_open_state_with_activity("activity-1");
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
            schedule_event_id: 6,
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
    state.timers.insert(
        "timer-1".into(),
        TimerState {
            timer_id: "timer-1".into(),
            started_event_id: 7,
            fire_at: now(),
        },
    );
    let activities = state.activities.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowExecutionTimedOut(make_timeout_request()),
        )
        .unwrap();

    assert_eq!(transition.next_state.activities, activities);
    assert!(transition.activity_ops.is_empty());
    assert!(transition.next_state.timers.is_empty());
    assert_eq!(
        transition.timer_ops.to_vec(),
        vec![tokeira_kernel::TimerOp::Delete {
            timer_id: "timer-1".into()
        }]
    );
}

#[test]
fn workflow_execution_timed_out_with_pending_wft() {
    let mut state = make_open_state_with_pending_wft();
    state.sticky = Some(StickyAffinity {
        sticky_queue: tokeira_types::TaskQueueName(String::new()),
        schedule_to_start_timeout: time::Duration::ZERO,
        worker_identity: WorkerIdentity("sticky-worker".into()),
    });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowExecutionTimedOut(make_timeout_request()),
        )
        .unwrap();

    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn reject_timeout_absent_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Absent,
            Command::WorkflowExecutionTimedOut(make_timeout_request()),
        ),
        Err(Reject::MissingRun)
    );
}

#[test]
fn reject_timeout_closed_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_closed_state()),
            Command::WorkflowExecutionTimedOut(make_timeout_request()),
        ),
        Err(Reject::RunClosed(ExecutionStatus::Completed))
    );
}

#[test]
fn fail_workflow_with_retry_policy() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                    failure: payload("nope"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state: RetryState::InProgress,
            attempt: 1,
            ..
        }
    )));
}

#[test]
fn fail_workflow_without_retry_policy() {
    let mut state = make_open_state_with_started_wft();
    state.retry_policy = None;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                    failure: payload("nope"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state: RetryState::RetryPolicyNotSet,
            attempt: 1,
            ..
        }
    )));
}

#[test]
fn activity_resolved_completed_schedules_wft() {
    let state = started(make_open_state_with_activity("activity-1"), "activity-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: tokeira_kernel::ActivityResolution::Completed {
                    result: payloads("done"),
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            }),
        )
        .unwrap();

    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::ActivityTaskCompleted { .. }))
    );
    assert!(transition.activity_ops.iter().any(|op| matches!(op, tokeira_kernel::ActivityOp::Delete { activity_id } if activity_id == "activity-1")));
    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }))
    );
    assert!(
        transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
    assert!(!transition.next_state.activities.contains_key("activity-1"));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn activity_resolved_timed_out_schedules_wft() {
    let state = make_open_state_with_activity("activity-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: tokeira_kernel::ActivityResolution::TimedOut {
                    timeout_type: "HEARTBEAT".into(),
                    retry_state: tokeira_kernel::RetryState::Timeout,
                    failure: None,
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            }),
        )
        .unwrap();

    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::ActivityTaskTimedOut { .. }))
    );
    assert!(transition.next_state.pending_workflow_task.is_some());
}

// A worker's response is checked against the attempt's start before it reaches
// this transition (service/history/api/activity_util.go:58-67 @ v1.32.0), so
// one applied to an unstarted attempt is refused, never recorded with an empty
// started event ID. Only a timeout ends an attempt no worker started.
#[test]
fn a_workers_response_to_an_unstarted_attempt_is_refused() {
    let resolutions = [
        tokeira_kernel::ActivityResolution::Completed {
            result: payloads("done"),
        },
        tokeira_kernel::ActivityResolution::Failed {
            failure: payload("failed"),
            retry_state: tokeira_kernel::RetryState::NonRetryableFailure,
        },
        tokeira_kernel::ActivityResolution::Canceled { details: None },
    ];
    for resolution in resolutions {
        let mut state = make_open_state_with_activity("activity-1");
        state
            .activities
            .get_mut("activity-1")
            .unwrap()
            .cancel_requested = true;
        let reject = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::ActivityResolved(ActivityResolvedRequest {
                    worker_version: None,
                    activity_id: "activity-1".into(),
                    resolution,
                    worker_identity: None,
                    request: tokeira_types::RequestContext::unattributed(
                        time::OffsetDateTime::UNIX_EPOCH,
                    ),
                    now: now(),
                }),
            )
            .unwrap_err();
        assert_eq!(
            reject,
            Reject::ActivityResponseBeforeStart("activity-1".into())
        );
    }

    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_open_state_with_activity("activity-1")),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: tokeira_kernel::ActivityResolution::TimedOut {
                    timeout_type: "SCHEDULE_TO_START".into(),
                    retry_state: tokeira_kernel::RetryState::NonRetryableFailure,
                    failure: None,
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            }),
        )
        .unwrap();
    assert!(transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::ActivityTaskTimedOut {
            started_event_id: 0,
            ..
        }
    )));
}

#[test]
fn activity_resolved_canceled_schedules_wft() {
    let mut state = started(make_open_state_with_activity("activity-1"), "activity-1");
    // service/history/api/respondactivitytaskcanceled/api.go:85-88 @ v1.32.0.
    state
        .activities
        .get_mut("activity-1")
        .unwrap()
        .cancel_requested = true;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: tokeira_kernel::ActivityResolution::Canceled {
                    details: Some(payloads("cancel")),
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            }),
        )
        .unwrap();

    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::ActivityTaskCanceled { .. }))
    );
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn timer_due_before_deadline_is_rejected() {
    for boundary in [
        now(),
        OffsetDateTime::UNIX_EPOCH,
        OffsetDateTime::UNIX_EPOCH - Duration::milliseconds(1),
    ] {
        let mut state = make_open_state_with_timer("timer-1");
        state.timers.get_mut("timer-1").unwrap().fire_at =
            boundary + Duration::nanoseconds(456_789);
        let result = kernel().apply(
            LoadedRun::Existing(state),
            Command::TimerDue(TimerDueRequest {
                timer_id: "timer-1".into(),
                fired_at: boundary - Duration::nanoseconds(1),
            }),
        );
        assert!(matches!(result, Err(Reject::UnknownTimer(id)) if id == "timer-1"));
    }
}

#[test]
fn timer_due_earlier_in_same_millisecond_fires() {
    for boundary in [
        now(),
        OffsetDateTime::UNIX_EPOCH,
        OffsetDateTime::UNIX_EPOCH - Duration::milliseconds(1),
    ] {
        for offset in [Duration::ZERO, Duration::microseconds(456)] {
            let mut state = make_open_state_with_timer("timer-1");
            state.timers.get_mut("timer-1").unwrap().fire_at =
                boundary + Duration::nanoseconds(456_789);
            let transition = kernel()
                .apply(
                    LoadedRun::Existing(state),
                    Command::TimerDue(TimerDueRequest {
                        timer_id: "timer-1".into(),
                        fired_at: boundary + offset,
                    }),
                )
                .expect("an earlier observation in the same millisecond must fire the timer");
            assert!(!transition.next_state.timers.contains_key("timer-1"));
            assert!(transition.history_events.iter().any(|event| matches!(
                &event.kind,
                HistoryEventKind::TimerFired { timer_id, started_event_id: 7 } if timer_id == "timer-1"
            )));
        }
    }
}

#[test]
fn timer_due_at_or_after_deadline_fires() {
    for elapsed in [Duration::ZERO, Duration::nanoseconds(1)] {
        let state = make_open_state_with_timer("timer-1");
        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::TimerDue(TimerDueRequest {
                    timer_id: "timer-1".into(),
                    fired_at: now() + elapsed,
                }),
            )
            .unwrap();
        assert!(!transition.next_state.timers.contains_key("timer-1"));
        assert!(transition.history_events.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::TimerFired { timer_id, started_event_id: 7 } if timer_id == "timer-1"
        )));
        assert!(transition.timer_ops.iter().any(|op| matches!(
            op, tokeira_kernel::TimerOp::Delete { timer_id } if timer_id == "timer-1"
        )));
    }
}

#[test]
fn timer_due_schedules_wft() {
    let state = make_open_state_with_timer("timer-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::TimerDue(TimerDueRequest {
                timer_id: "timer-1".into(),
                fired_at: now(),
            }),
        )
        .unwrap();

    assert!(
        transition
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::TimerFired { .. }))
    );
    assert!(
        transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
    assert!(!transition.next_state.timers.contains_key("timer-1"));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn wft_failed_with_started_wft() {
    let state = make_open_state_with_started_wft_and_sticky();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::NonDeterminismError,
                failure_details: Some(payload("details")),
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskFailed {
            logical_seq,
            scheduled_event_id,
            started_event_id,
            failure_cause,
            failure_details,
            identity,
            base_run_id,
            new_run_id,
            fork_event_version,
            fork_event_id,
            ..
        }
        if *logical_seq == LogicalTaskSeq(3)
            && *scheduled_event_id == 8
            && *started_event_id == 9
            && *failure_cause == WorkflowTaskFailedCause::NonDeterminismError
            && *failure_details == Some(payload("details"))
            && *identity == WorkerIdentity("worker".into())
            && base_run_id.is_none()
            && new_run_id.is_none()
            && fork_event_version.is_none()
            && fork_event_id.is_none()
    ));
    let pending = transition.next_state.pending_workflow_task.unwrap();
    assert_eq!(pending.logical_seq, LogicalTaskSeq(4));
    // The retry is TRANSIENT (spec transient-wft Req B.1/B.3): its scheduled id
    // becomes the virtual next-event id (WorkflowTaskFailed landed as event 10,
    // so virtual = 11) and no WorkflowTaskScheduled event is persisted
    // (workflow_task_state_machine.go:373-376 @ v1.32.0).
    assert_eq!(pending.scheduled_event_id, 11);
    assert_eq!(pending.started_event_id, None);
    assert_eq!(pending.attempt, 2);
    assert_eq!(transition.next_state.last_event_id, 10);
    assert_eq!(transition.next_state.sticky, state.sticky);
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(matches!(
        &transition.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            logical_seq,
            sticky_preferred,
            ..
        } if *logical_seq == LogicalTaskSeq(4)
            && *sticky_preferred == Some(WorkerIdentity("sticky-worker".into()))
    ));
    assert!(transition.request_dedupe_ops.is_empty());
    assert!(transition.activity_ops.is_empty());
    assert!(transition.timer_ops.is_empty());
}

#[test]
fn wft_timed_out_with_started_wft() {
    let state = make_open_state_with_started_wft_and_sticky();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            }),
        )
        .unwrap();

    // After an attempt-1 timeout: WorkflowTaskTimedOut only — the retry is
    // TRANSIENT (spec transient-wft Req B.1/B.3): no fresh WorkflowTaskScheduled
    // is persisted; the reschedule carries the virtual next-event id
    // (TimedOut landed as event 10 → virtual scheduled = 11;
    // workflow_task_state_machine.go:373-376 @ v1.32.0).
    assert_eq!(transition.history_events.len(), 1);
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskTimedOut {
            logical_seq,
            scheduled_event_id,
            started_event_id,
            timeout_type,
        }
        if *logical_seq == LogicalTaskSeq(3)
            && *scheduled_event_id == 8
            && *started_event_id == 9
            && *timeout_type == WorkflowTaskTimeoutType::StartToClose
    ));
    let pending = transition.next_state.pending_workflow_task.unwrap();
    assert_eq!(pending.logical_seq, LogicalTaskSeq(4));
    assert_eq!(pending.scheduled_event_id, 11);
    assert_eq!(pending.attempt, 2);
    assert_eq!(transition.next_state.last_event_id, 10);
    assert_eq!(pending.started_event_id, None);
    assert!(transition.next_state.sticky.is_none());
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(matches!(
        &transition.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            logical_seq,
            sticky_preferred,
            ..
        } if *logical_seq == LogicalTaskSeq(4) && sticky_preferred.is_none()
    ));
    assert!(transition.request_dedupe_ops.is_empty());
    assert!(transition.activity_ops.is_empty());
    assert!(transition.timer_ops.is_empty());
}

#[test]
fn wft_failed_no_sticky() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }),
        )
        .unwrap();

    assert!(transition.next_state.sticky.is_none());
    assert!(matches!(
        &transition.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            sticky_preferred,
            ..
        } if sticky_preferred.is_none()
    ));
}

#[test]
fn wft_timed_out_no_sticky() {
    let state = make_open_state_with_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            }),
        )
        .unwrap();

    assert!(transition.next_state.sticky.is_none());
    assert!(matches!(
        &transition.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            sticky_preferred,
            ..
        } if sticky_preferred.is_none()
    ));
}

#[test]
fn reject_start_on_existing_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::Start(make_start_request())
        ),
        Err(Reject::RunAlreadyExists)
    );
}

#[test]
fn reject_signal_on_absent_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Absent,
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal"),
                now: now(),
            })
        ),
        Err(Reject::MissingRun)
    );
}

#[test]
fn reject_signal_on_closed_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_closed_state()),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal"),
                now: now(),
            })
        ),
        Err(Reject::RunClosed(ExecutionStatus::Completed))
    );
}

#[test]
fn reject_cancel_absent_run() {
    assert_eq!(
        kernel().apply(LoadedRun::Absent, Command::Cancel(make_cancel_request())),
        Err(Reject::MissingRun)
    );
}

// The caller's first execution run ID is compared, as sent, with the chain's
// first run once the run is known to be open. A closed run answers first:
// terminate that it already completed, cancel with a no-op. A cancel compares
// before its already-requested no-op
// (service/history/api/terminateworkflow/api.go:46-57;
// service/history/api/requestcancelworkflow/api.go:44-81 @ v1.32.0).
#[test]
fn terminate_and_cancel_compare_the_first_execution_run_id() {
    let open = make_open_state();
    let first = open.first_execution_run_id.unwrap().0.to_string();
    let other = RunId::new().0.to_string();
    let terminate = |state: &WorkflowState, sent: &str| {
        let mut req = make_terminate_request();
        req.first_execution_run_id = Some(sent.to_owned());
        kernel().apply(LoadedRun::Existing(state.clone()), Command::Terminate(req))
    };
    let cancel = |state: &WorkflowState, sent: &str| {
        let mut req = make_cancel_request();
        req.first_execution_run_id = Some(sent.to_owned());
        kernel().apply(LoadedRun::Existing(state.clone()), Command::Cancel(req))
    };

    let terminated = terminate(&open, &first).unwrap();
    assert!(terminated.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionTerminated { .. }
    )));
    let cancelled = cancel(&open, &first).unwrap();
    assert!(cancelled.next_state.cancel_requested);

    // Another chain, or another form of the same ID.
    for sent in [other.clone(), first.to_uppercase()] {
        assert_eq!(
            terminate(&open, &sent),
            Err(Reject::FirstExecutionRunMismatch)
        );
        assert_eq!(cancel(&open, &sent), Err(Reject::FirstExecutionRunMismatch));
    }

    let closed = make_closed_state();
    assert!(matches!(
        terminate(&closed, &other),
        Err(Reject::RunClosed(_))
    ));
    let noop = cancel(&closed, &other).unwrap();
    assert!(noop.history_events.is_empty());
    assert!(!noop.next_state.cancel_requested);

    let mut requested = open.clone();
    requested.cancel_requested = true;
    assert_eq!(
        cancel(&requested, &other),
        Err(Reject::FirstExecutionRunMismatch)
    );
    let repeat = cancel(&requested, &first).unwrap();
    assert!(repeat.history_events.is_empty());

    // 0.9.1 stored no first run for a child, which began its chain, nor for a
    // run that it reset from one.
    let own_id = open.run_id.0.to_string();
    let base = RunId::new();
    for (original, accepted, refused) in [
        (None, own_id.clone(), first.clone()),
        (Some(open.run_id), own_id.clone(), first),
        (Some(base), base.0.to_string(), own_id),
    ] {
        let mut row = open.clone();
        row.first_execution_run_id = None;
        row.original_execution_run_id = original;
        assert!(terminate(&row, &accepted).is_ok());
        assert!(cancel(&row, &accepted).is_ok());
        assert_eq!(
            terminate(&row, &refused),
            Err(Reject::FirstExecutionRunMismatch)
        );
        assert_eq!(
            cancel(&row, &refused),
            Err(Reject::FirstExecutionRunMismatch)
        );
    }
}

#[test]
fn cancel_closed_run_is_success_noop() {
    // "the request to cancel this workflow is a success even if the target
    // workflow has already finished" — no event, no WFT
    // (requestcancelworkflow/api.go:44-53 @ v1.32.0).
    let transition = kernel()
        .apply(
            LoadedRun::Existing(make_closed_state()),
            Command::Cancel(make_cancel_request()),
        )
        .unwrap();
    assert!(transition.history_events.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    assert!(!transition.next_state.cancel_requested);
}

#[test]
fn cancel_already_cancel_requested_run_is_success_noop() {
    // Repeat cancel requests short-circuit on `IsCancelRequested` — no
    // second WorkflowExecutionCancelRequested event
    // (requestcancelworkflow/api.go:74-81 @ v1.32.0).
    let first = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::Cancel(make_cancel_request()),
        )
        .unwrap();
    assert_eq!(
        first
            .history_events
            .iter()
            .filter(|e| matches!(
                e.kind,
                HistoryEventKind::WorkflowExecutionCancelRequested { .. }
            ))
            .count(),
        1
    );
    let mut repeat = make_cancel_request();
    repeat.request = request_context("cancel-req-2");
    let second = kernel()
        .apply(
            LoadedRun::Existing(first.next_state),
            Command::Cancel(repeat),
        )
        .unwrap();
    assert!(second.history_events.is_empty());
    assert!(second.next_state.cancel_requested);
}

#[test]
fn reject_terminate_absent_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Absent,
            Command::Terminate(make_terminate_request())
        ),
        Err(Reject::MissingRun)
    );
}

#[test]
fn reject_terminate_closed_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_closed_state()),
            Command::Terminate(make_terminate_request()),
        ),
        Err(Reject::RunClosed(ExecutionStatus::Completed))
    );
}

#[test]
fn reject_wft_started_no_pending() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            })
        ),
        Err(Reject::NoPendingWorkflowTask)
    );
}

#[test]
fn reject_wft_started_seq_mismatch() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_pending_wft()),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(4),
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            })
        ),
        Err(Reject::WorkflowTaskSeqMismatch {
            expected: 3,
            got: 4
        })
    );
}

#[test]
fn reject_wft_started_already_started() {
    let mut started = make_open_state_with_pending_wft();
    started
        .pending_workflow_task
        .as_mut()
        .unwrap()
        .started_event_id = Some(9);
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(started),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            })
        ),
        Err(Reject::WorkflowTaskAlreadyStarted { logical_seq: 3 })
    );
}

#[test]
fn reject_wft_completed_no_pending() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: RunKey::new(),
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::NoPendingWorkflowTask)
    );
}

#[test]
fn reject_wft_completed_not_started() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_pending_wft()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: RunKey::new(),
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::WorkflowTaskNotStarted { logical_seq: 3 })
    );
}

#[test]
fn reject_wft_completed_seq_mismatch() {
    let state = make_open_state_with_started_wft();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(4),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::WorkflowTaskSeqMismatch {
            expected: 3,
            got: 4
        })
    );
}

#[test]
fn reject_wft_completed_token_mismatch() {
    let state = make_open_state_with_started_wft();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 10,
                    attempt: 2,
                    shard_epoch: ShardEpoch::ZERO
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::WorkflowTaskTokenMismatch)
    );
}

#[test]
fn reject_duplicate_activity_id() {
    let state = make_open_state_with_started_wft();
    let mut with_activity = state.clone();
    with_activity.activities.insert(
        "dup".into(),
        ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "dup".into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 1,
            task_queue: TaskQueueName("activity-q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt: 1,
            retry_policy: None,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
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
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(with_activity),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO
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
                    activity_id: "dup".into(),
                    activity_type: "activity-type".into(),
                    task_queue: TaskQueueName("activity-q".into()),
                    input: payloads("a"),
                    header: None,
                    request_eager_execution: false,
                    use_workflow_build_id: false,
                    retry_policy: None,
                    deployment: None,
                    build_id: None,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: Some(Duration::minutes(1)),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::Reported(22),
            message: Some(
                "invalid history builder state for action: add-activitytask-scheduled-event, \
                 ActivityID: dup"
                    .into()
            ),
        })
    );
}

#[test]
fn reject_duplicate_timer_id() {
    let state = make_open_state_with_started_wft();
    let mut with_timer = state.clone();
    with_timer.timers.insert(
        "dup".into(),
        TimerState {
            timer_id: "dup".into(),
            started_event_id: 1,
            fire_at: now(),
        },
    );
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(with_timer),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::StartTimer {
                    timer_id: "dup".into(),
                    fire_at: now()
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::Reported(12),
            message: Some(
                "invalid history builder state for action: add-timer-started-event, TimerID: dup"
                    .into()
            ),
        })
    );
}

#[test]
fn reject_wft_failed_absent_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Absent,
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            })
        ),
        Err(Reject::MissingRun)
    );
}

#[test]
fn reject_wft_failed_closed_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_closed_state()),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            })
        ),
        Err(Reject::RunClosed(ExecutionStatus::Completed))
    );
}

#[test]
fn reject_wft_failed_no_pending() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            })
        ),
        Err(Reject::NoPendingWorkflowTask)
    );
}

#[test]
fn reject_wft_failed_not_started() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_pending_wft()),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            })
        ),
        Err(Reject::WorkflowTaskNotStarted { logical_seq: 3 })
    );
}

#[test]
fn reject_wft_failed_seq_mismatch() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_started_wft()),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(4),
                started_event_id: 9,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            })
        ),
        Err(Reject::WorkflowTaskSeqMismatch {
            expected: 3,
            got: 4
        })
    );
}

#[test]
fn reject_wft_failed_started_event_mismatch() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_started_wft()),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 10,
                failure_cause: WorkflowTaskFailedCause::UnhandledCommand,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            })
        ),
        Err(Reject::WorkflowTaskTokenMismatch)
    );
}

#[test]
fn reject_wft_timed_out_absent_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Absent,
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            })
        ),
        Err(Reject::MissingRun)
    );
}

#[test]
fn reject_wft_timed_out_closed_run() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_closed_state()),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            })
        ),
        Err(Reject::RunClosed(ExecutionStatus::Completed))
    );
}

#[test]
fn reject_wft_timed_out_no_pending() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            })
        ),
        Err(Reject::NoPendingWorkflowTask)
    );
}

#[test]
fn reject_wft_timed_out_not_started() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_pending_wft()),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            })
        ),
        Err(Reject::WorkflowTaskNotStarted { logical_seq: 3 })
    );
}

#[test]
fn reject_wft_timed_out_seq_mismatch() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_started_wft()),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(4),
                started_event_id: 9,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            })
        ),
        Err(Reject::WorkflowTaskSeqMismatch {
            expected: 3,
            got: 4
        })
    );
}

#[test]
fn reject_wft_timed_out_started_event_mismatch() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state_with_started_wft()),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 10,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now(),
            })
        ),
        Err(Reject::WorkflowTaskTokenMismatch)
    );
}

#[test]
fn reject_unknown_activity() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "missing".into(),
                resolution: tokeira_kernel::ActivityResolution::Completed {
                    result: payloads("done")
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            })
        ),
        Err(Reject::UnknownActivity("missing".into()))
    );
}

#[test]
fn reject_unknown_timer() {
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(make_open_state()),
            Command::TimerDue(TimerDueRequest {
                timer_id: "missing".into(),
                fired_at: now(),
            })
        ),
        Err(Reject::UnknownTimer("missing".into()))
    );
}

#[test]
fn reject_commands_after_close() {
    let state = make_open_state_with_started_wft();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
                    attempt: 1,
                    shard_epoch: ShardEpoch::ZERO
                },
                identity: WorkerIdentity("worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![
                    WorkflowCommand::CompleteWorkflow {
                        result: payloads("done")
                    },
                    WorkflowCommand::RequestNewWorkflowTask,
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
        ),
        Err(Reject::CommandsAfterClose { index: 1 })
    );
}

#[test]
fn cancel_workflow_command() {
    let state = make_open_state_with_started_wft_and_sticky();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskCompleted { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionCanceled { .. }
    ));
    assert_eq!(transition.next_state.status, ExecutionStatus::Cancelled);
    assert!(transition.next_state.closed_at.is_some());
    assert!(transition.next_state.pending_workflow_task.is_none());
    assert!(transition.next_state.sticky.is_none());
    assert!(transition.request_dedupe_ops.is_empty());
    assert!(transition.activity_ops.is_empty());
    assert!(transition.timer_ops.is_empty());
}

#[test]
fn cancel_workflow_then_another_command() {
    let state = make_open_state_with_started_wft();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                commands: vec![
                    WorkflowCommand::CancelWorkflow { details: None },
                    WorkflowCommand::RequestNewWorkflowTask,
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        ),
        Err(Reject::CommandsAfterClose { index: 1 })
    );
}

#[test]
fn request_cancel_activity() {
    let state = with_pending_activity_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                    scheduled_event_id: 7,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    // K4: an UNSTARTED activity cancels immediately — CancelRequested +
    // ActivityTaskCanceled with the canonical "ACTIVITY_ID_NOT_STARTED"
    // details, removal, and a fresh WFT so the workflow observes it
    // (workflow_task_completed_handler.go:701-715 @ v1.32.0).
    assert!(transition.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::ActivityTaskCancelRequested { activity_id, scheduled_event_id: 7, .. } if activity_id == "activity-1"
    )));
    assert!(transition.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::ActivityTaskCanceled { activity_id, details: Some(details), .. }
            if activity_id == "activity-1"
                && details.0[0].data == b"\"ACTIVITY_ID_NOT_STARTED\"".to_vec()
    )));
    assert!(!transition.next_state.activities.contains_key("activity-1"));
    assert!(transition.activity_ops.iter().any(|op| matches!(
        op,
        tokeira_kernel::ActivityOp::Delete { activity_id } if activity_id == "activity-1"
    )));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn request_cancel_activity_started_sets_durable_cancel_requested() {
    let state = with_started_activity_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                    scheduled_event_id: 7,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    // K4: a STARTED activity stays pending with the durable cancel bit set;
    // the worker learns via its next heartbeat response
    // (`ai.CancelRequested = true` @ v1.32.0).
    assert!(transition.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::ActivityTaskCancelRequested { activity_id, .. } if activity_id == "activity-1"
    )));
    let activity = transition
        .next_state
        .activities
        .get("activity-1")
        .expect("started activity stays pending");
    assert!(activity.cancel_requested);
    assert!(transition.activity_ops.iter().any(|op| matches!(
        op,
        tokeira_kernel::ActivityOp::Upsert(state) if state.cancel_requested
    )));
}

#[test]
fn request_cancel_activity_unknown() {
    let state = make_open_state_with_started_wft();
    let transition = kernel().apply(
        LoadedRun::Existing(state.clone()),
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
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
                scheduled_event_id: 999,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }),
    );

    // K4 (revised in Tier 1.6): an unknown scheduled_event_id REJECTS the
    // completion with the WFT-failure cause; the RUNTIME then persists the
    // WorkflowTaskFailed transition and errors the call with
    // INVALID_ARGUMENT — v1.32.0's handler/API split
    // (respondworkflowtaskcompleted/api.go:487-515,776-779).
    assert_eq!(
        transition,
        Err(Reject::InvalidCommandAttributes {
            cause: tokeira_kernel::WorkflowTaskFailedCause::BadRequestCancelActivityAttributes,
            message: Some(
                "invalid history builder state for action: \
                 add-activitytask-cancel-requested-event, ScheduledEventID: 999"
                    .to_string()
            ),
        })
    );
}

#[test]
fn close_command_with_buffered_events_is_unhandled_command() {
    // TestNoTransientWorkflowTaskAfterFlushBufferedEvents' spine: an event
    // buffered during the started WFT makes any CLOSE command an
    // UnhandledCommand — the completion rejects with the exact cause string
    // the corpus asserts as err.Error() ("UnhandledCommand"); the runtime
    // fails the WFT and the buffered event flushes onto a fresh attempt-1
    // task (`hasBufferedEventsOrMessages` close guards @ v1.32.0).
    let mut state = make_open_state_with_started_wft();
    state
        .buffered_events
        .push(tokeira_kernel::state::BufferedEvent {
            admitted_at: now(),
            kind: HistoryEventKind::WorkflowExecutionSignaled {
                signal_name: "buffered-signal-1".into(),
                input: payloads("buffered-signal-input"),
                header: None,
                links: Vec::new(),
                request_id: "buffered-signal-req".into(),
                identity: Some("worker1".into()),
            },
            principal: None,
        });
    let transition = kernel().apply(
        LoadedRun::Existing(state.clone()),
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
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
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }),
    );
    assert_eq!(
        transition,
        Err(Reject::InvalidCommandAttributes {
            cause: tokeira_kernel::WorkflowTaskFailedCause::UnhandledCommand,
            message: None,
        })
    );
}

fn completion_with(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: LogicalTaskSeq(3),
            started_event_id: 9,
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
        request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
        now: now(),
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    }
}

// A close command whose attributes are missing, or a continue-as-new whose
// timeout is invalid, still checks for buffered events first
// (workflow_task_completed_handler.go:801-803,856-858,952-954,1047-1049 @ v1.32.0).
#[test]
fn a_failed_close_command_with_buffered_events_is_unhandled_command() {
    let mut state = make_open_state_with_started_wft();
    state
        .buffered_events
        .push(tokeira_kernel::state::BufferedEvent {
            admitted_at: now(),
            kind: HistoryEventKind::WorkflowExecutionSignaled {
                signal_name: "buffered".into(),
                input: payloads("input"),
                header: None,
                links: Vec::new(),
                request_id: "buffered-req".into(),
                identity: None,
            },
            principal: None,
        });
    let missing = |cause| WorkflowCommand::MissingAttributes {
        cause,
        message: "not set".into(),
    };
    for command in [
        missing(tokeira_kernel::WorkflowTaskFailedCause::Reported(7)),
        missing(tokeira_kernel::WorkflowTaskFailedCause::BadFailWorkflowExecutionAttributes),
        missing(tokeira_kernel::WorkflowTaskFailedCause::Reported(9)),
        missing(tokeira_kernel::WorkflowTaskFailedCause::BadContinueAsNewAttributes),
        WorkflowCommand::InvalidDuration {
            cause: tokeira_kernel::WorkflowTaskFailedCause::BadContinueAsNewAttributes,
            message: "Invalid WorkflowRunTimeout.".into(),
            workflow_type: String::new(),
            task_queue: String::new(),
        },
    ] {
        assert_eq!(
            kernel().apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(completion_with(&state, vec![command.clone()])),
            ),
            Err(Reject::InvalidCommandAttributes {
                cause: tokeira_kernel::WorkflowTaskFailedCause::UnhandledCommand,
                message: None,
            }),
            "{command:?}"
        );
    }
    // Any other command reads its attributes regardless.
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(completion_with(
                &state,
                vec![missing(
                    tokeira_kernel::WorkflowTaskFailedCause::BadStartTimerAttributes
                )],
            )),
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: tokeira_kernel::WorkflowTaskFailedCause::BadStartTimerAttributes,
            message: Some("not set".into()),
        })
    );
}

// A refusal on receipt answers only once the task matches and the pause
// check passes, and before anything is recorded
// (service/history/api/respondworkflowtaskcompleted/api.go:201-219,
// workflow_task_completed_handler.go:168-175 @ v1.32.0).
#[test]
fn a_refusal_on_receipt_follows_the_task_match_and_the_pause_check() {
    let refused = || {
        vec![WorkflowCommand::RefusedOnReceipt {
            message: "invalid command sequence".into(),
            on_timeout: None,
        }]
    };
    let state = make_open_state_with_started_wft();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(completion_with(&state, refused())),
        ),
        Err(Reject::RefusedOnReceipt("invalid command sequence".into()))
    );

    let mut stale = completion_with(&state, refused());
    stale.token.attempt += 1;
    assert!(
        !matches!(
            kernel().apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(stale)
            ),
            Err(Reject::RefusedOnReceipt(_)) | Ok(_)
        ),
        "a stale token answers first"
    );

    let mut closed = state.clone();
    closed.status = tokeira_types::ExecutionStatus::Completed;
    assert!(matches!(
        kernel().apply(
            LoadedRun::Existing(closed.clone()),
            Command::WorkflowTaskCompleted(completion_with(&closed, refused())),
        ),
        Err(Reject::RunClosed(_))
    ));

    let mut paused = state.clone();
    paused.status = tokeira_types::ExecutionStatus::Paused;
    let mut forced = completion_with(&paused, refused());
    forced.force_new_workflow_task = true;
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(paused),
            Command::WorkflowTaskCompleted(forced)
        ),
        Err(Reject::ForcedWorkflowTaskWhilePaused)
    );
}

// An expired heartbeat records no completed event: it times the task out and
// stores only the request's sticky queue, with the identity Tokeira binds to
// it. So only a refusal of that text answers, and only when the timeout takes
// the affinity (service/history/api/respondworkflowtaskcompleted/api.go:304-365,768-774 @ v1.32.0).
#[test]
fn an_expired_heartbeat_refuses_only_the_text_its_timeout_stores() {
    let state = make_open_state_with_started_wft();
    let mut original = state.clone();
    if let Some(task) = original.pending_workflow_task.as_mut() {
        task.original_scheduled_at = Some(now());
    }
    let heartbeat = |on_timeout: Option<&str>, sticky: Option<&str>| {
        let mut request = completion_with(
            &original,
            vec![WorkflowCommand::RefusedOnReceipt {
                message: "BinaryChecksum must not contain the NUL character (U+0000).".into(),
                on_timeout: on_timeout.map(str::to_owned),
            }],
        );
        request.force_new_workflow_task = true;
        request.heartbeat.wire_empty = true;
        request.heartbeat.timeout = Duration::ZERO;
        request.now = now() + Duration::days(1);
        if let Some(queue) = sticky {
            request.sticky = Some(tokeira_kernel::StickySpec {
                legacy_deployment: false,
                queue: TaskQueueName(queue.into()),
                schedule_to_start_timeout: Duration::seconds(5),
            });
        }
        kernel().apply(
            LoadedRun::Existing(original.clone()),
            Command::WorkflowTaskCompleted(request),
        )
    };

    // A NUL checksum is never stored on this path, so the task times out.
    for (on_timeout, sticky) in [(None, None), (Some("TaskQueue"), None)] {
        let transition = heartbeat(on_timeout, sticky).expect("the heartbeat times out");
        assert!(transition.workflow_task_heartbeat_timed_out);
        assert!(
            transition
                .history_events
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskTimedOut { .. }))
        );
    }
    // The sticky queue would be stored, so its refusal answers instead, and
    // so does the identity bound to a clean queue.
    for (refusal, queue) in [
        (
            "TaskQueue must not contain the NUL character (U+0000).",
            "sticky\0",
        ),
        (
            "Identity must not contain the NUL character (U+0000).",
            "sticky",
        ),
    ] {
        assert_eq!(
            heartbeat(Some(refusal), Some(queue)),
            Err(Reject::RefusedOnReceipt(refusal.into()))
        );
    }

    // Within the window the completed event would store the checksum.
    let mut live = completion_with(
        &original,
        vec![WorkflowCommand::RefusedOnReceipt {
            message: "BinaryChecksum must not contain the NUL character (U+0000).".into(),
            on_timeout: None,
        }],
    );
    live.force_new_workflow_task = true;
    live.heartbeat.wire_empty = true;
    live.heartbeat.timeout = Duration::days(2);
    live.now = now() + Duration::days(1);
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(original.clone()),
            Command::WorkflowTaskCompleted(live)
        ),
        Err(Reject::RefusedOnReceipt(
            "BinaryChecksum must not contain the NUL character (U+0000).".into()
        ))
    );
}

// A NUL in a stored ID is refused after the last check v1.32.0 makes on its
// command, so that check answers first: the duplicate timer, the pending
// cancel limit, and the pending signal limit then the input size
// (service/history/workflow/mutable_state_impl.go:5388-5405,
// service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1006-1008,1294-1306 @ v1.32.0).
#[test]
fn a_nul_id_is_refused_after_its_command_last_check() {
    let state = make_open_state_with_started_wft();
    let nul = |field: &str| {
        Some(format!(
            "{field} must not contain the NUL character (U+0000)."
        ))
    };
    let cancel = |workflow_id: &str| WorkflowCommand::RequestCancelExternalWorkflowExecution {
        reason: String::new(),
        child_workflow_only: false,
        target_namespace_id: state.namespace_id,
        target_namespace: None,
        target_workflow_id: WorkflowId(workflow_id.into()),
        target_run_id: None,
        control: String::new(),
    };
    let signal = |workflow_id: &str| WorkflowCommand::SignalExternalWorkflowExecution {
        child_workflow_only: false,
        target_namespace_id: state.namespace_id,
        target_namespace: None,
        target_workflow_id: WorkflowId(workflow_id.into()),
        target_run_id: None,
        signal_name: "sig".into(),
        input: payloads("payload"),
        header: None,
        control: String::new(),
    };
    let apply = |commands: Vec<WorkflowCommand>,
                 limits: tokeira_kernel::WorkflowTaskCompletionLimits,
                 input: usize| {
        let mut request = completion_with(&state, commands);
        request.limits = limits;
        request.command_sizes = vec![
            tokeira_kernel::CommandPayloadSizes {
                payload: Some(input),
                ..Default::default()
            };
            request.commands.len()
        ];
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(request),
        )
    };
    let limited = |signals, cancels| tokeira_kernel::WorkflowTaskCompletionLimits {
        pending_signals: signals,
        pending_cancel_requests: cancels,
        ..tokeira_kernel::WorkflowTaskCompletionLimits::default()
    };

    // Alone, each NUL ID is refused with its command's cause.
    assert_eq!(
        apply(vec![signal("target\0")], limited(None, None), 1),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes,
            message: nul("WorkflowId"),
        })
    );
    assert_eq!(
        apply(vec![cancel("target\0")], limited(None, None), 1),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes,
            message: nul("WorkflowId"),
        })
    );
    // At a pending limit, the limit answers.
    assert_eq!(
        apply(
            vec![signal("first"), signal("target\0")],
            limited(Some(1), None),
            1
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::PendingSignalsLimitExceeded,
            message: Some(
                "the number of pending signals to external workflows, 1, has reached the \
                 per-workflow limit of 1"
                    .into()
            ),
        })
    );
    assert_eq!(
        apply(
            vec![cancel("first"), cancel("target\0")],
            limited(None, Some(1)),
            1
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::PendingRequestCancelLimitExceeded,
            message: Some(
                "the number of pending requests to cancel external workflows, 1, has reached \
                 the per-workflow limit of 1"
                    .into()
            ),
        })
    );
    // An oversized signal input terminates the run before the NUL is seen.
    let oversized = tokeira_kernel::WorkflowTaskCompletionLimits::default().blob_size_limit + 1;
    assert_eq!(
        apply(vec![signal("target\0")], limited(None, None), oversized),
        Err(Reject::CommandExceedsLimit {
            cause: WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes,
            message: "SignalExternalWorkflowExecutionCommandAttributes.Input exceeds size limit."
                .into(),
        })
    );

    // A NUL timer ID is refused where the timer would start. A cancel of one
    // names no timer, so the missing timer's answer applies.
    assert_eq!(
        apply(
            vec![WorkflowCommand::StartTimer {
                timer_id: "timer\0".into(),
                fire_at: now() + Duration::minutes(5),
            }],
            limited(None, None),
            0
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadStartTimerAttributes,
            message: nul("TimerId"),
        })
    );
    assert_eq!(
        apply(
            vec![WorkflowCommand::CancelTimer {
                timer_id: "timer\0".into(),
            }],
            limited(None, None),
            0
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadCancelTimerAttributes,
            message: Some(
                "invalid history builder state for action: add-timer-canceled-event, TimerID: \
                 timer\0"
                    .into()
            ),
        })
    );
}

#[test]
fn cancel_timer() {
    let state = with_pending_timer_started_wft();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(transition.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::TimerCanceled { timer_id, .. } if timer_id == "timer-1"
    )));
    assert!(!transition.next_state.timers.contains_key("timer-1"));
    assert!(matches!(
        transition.timer_ops[0],
        tokeira_kernel::TimerOp::Delete { ref timer_id } if timer_id == "timer-1"
    ));
}

#[test]
fn cancel_timer_unknown() {
    let state = make_open_state_with_started_wft();
    let transition = kernel().apply(
        LoadedRun::Existing(state.clone()),
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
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
                timer_id: "missing".into(),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }),
    );

    // A cancel of a timer that is neither running nor fired-and-buffered
    // REJECTS the completion with the WFT-failure cause; the RUNTIME then
    // persists the WorkflowTaskFailed transition and errors the call with
    // INVALID_ARGUMENT — v1.32.0's handler/API split
    // (respondworkflowtaskcompleted/api.go:487-515,776-779).
    assert_eq!(
        transition,
        Err(Reject::InvalidCommandAttributes {
            cause: tokeira_kernel::WorkflowTaskFailedCause::BadCancelTimerAttributes,
            message: Some(
                "invalid history builder state for action: add-timer-canceled-event, TimerID: \
                 missing"
                    .to_string()
            ),
        })
    );
}

#[test]
fn record_marker_missing_name_fails_wft() {
    // TestRespondWorkflowTaskCompletedReturnsErrorIfInvalidArgument's spine
    // (Tier 1.7): an empty MarkerName REJECTS the completion with
    // BadRecordMarkerAttributes and the validator's exact causeErr
    // (`ValidateRecordMarkerAttributes`, command_attr_validator.go:199-216
    // @ v1.32.0); the runtime persists the WFT failure and renders the wire
    // message "BadRecordMarkerAttributes: MarkerName is not set on
    // RecordMarkerCommand." — asserted verbatim by the corpus.
    let state = make_open_state_with_started_wft();
    let transition = kernel().apply(
        LoadedRun::Existing(state.clone()),
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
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
            commands: vec![WorkflowCommand::RecordMarker {
                marker_name: String::new(),
                details: std::collections::BTreeMap::new(),
                failure: None,
                header: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }),
    );
    assert_eq!(
        transition,
        Err(Reject::InvalidCommandAttributes {
            cause: tokeira_kernel::WorkflowTaskFailedCause::BadRecordMarkerAttributes,
            message: Some("MarkerName is not set on RecordMarkerCommand.".to_string()),
        })
    );
}

#[test]
fn workflow_property_and_search_attribute_patches_record_merge_and_replay() {
    let start = make_start_request();
    let replay_context = replay_context_from_start(&start);
    let started = kernel()
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    let mut history = started.history_events.clone();
    let pending = started.next_state.pending_workflow_task.clone().unwrap();
    let task_started = kernel()
        .apply(
            LoadedRun::Existing(started.next_state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: pending.logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-patches".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }),
        )
        .unwrap();
    history.extend(task_started.history_events.clone());
    let pending = task_started
        .next_state
        .pending_workflow_task
        .clone()
        .unwrap();
    let memo_patch = MemoPatch(BTreeMap::from([
        ("memo".into(), FieldChange::Clear),
        ("new-memo".into(), FieldChange::Set(payload("new-value"))),
    ]));
    let search_patch = SearchAttributesPatch(BTreeMap::from([
        ("keyword".into(), FieldChange::Clear),
        (
            "text".into(),
            FieldChange::Set(SearchAttrValue::Text("searchable".into())),
        ),
    ]));
    let completed = kernel()
        .apply(
            LoadedRun::Existing(task_started.next_state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: task_started.next_state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![
                    WorkflowCommand::UpsertMemoPatch(memo_patch.clone()),
                    WorkflowCommand::UpsertSearchAttributesPatch(search_patch.clone()),
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        completed.history_events.as_slice(),
        [
            HistoryEvent {
                kind: HistoryEventKind::WorkflowTaskCompleted { .. },
                ..
            },
            HistoryEvent {
                kind: HistoryEventKind::WorkflowPropertiesModified { .. },
                ..
            },
            HistoryEvent {
                kind: HistoryEventKind::UpsertWorkflowSearchAttributes { .. },
                ..
            }
        ]
    ));
    assert!(!completed.next_state.memo.0.contains_key("memo"));
    assert_eq!(
        completed.next_state.memo.0.get("new-memo"),
        Some(&payload("new-value"))
    );
    assert!(
        !completed
            .next_state
            .search_attributes
            .0
            .contains_key("keyword")
    );
    assert_eq!(
        completed.next_state.search_attributes.0.get("text"),
        Some(&SearchAttrValue::Text("searchable".into()))
    );

    history.extend(completed.history_events);
    let replayed = kernel()
        .replay_history_prefix(replay_context, &history)
        .unwrap();
    assert_eq!(replayed.memo, completed.next_state.memo);
    assert_eq!(
        replayed.search_attributes,
        completed.next_state.search_attributes
    );
}

#[test]
fn invalid_search_attribute_uses_bad_search_attributes_failure_cause() {
    let state = make_open_state_with_started_wft();
    let result = kernel().apply(
        LoadedRun::Existing(state.clone()),
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: LogicalTaskSeq(3),
                started_event_id: 9,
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
            commands: vec![WorkflowCommand::InvalidSearchAttributes {
                message: "Namespace default has no mapping defined for search attribute INVALIDKEY"
                    .into(),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }),
    );

    assert_eq!(
        result,
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadSearchAttributes,
            message: Some(
                "Namespace default has no mapping defined for search attribute INVALIDKEY".into()
            ),
        })
    );
}

#[test]
fn transient_completion_materializes_scheduled_started_with_task_times() {
    // Req B.6 timestamp fidelity (Tier 1.7): the late-materialized
    // Scheduled/Started pair carries the transient task's ACTUAL
    // schedule/start times — the worker observed them on its poll response,
    // and TestWorkflowTaskFailed asserts the persisted started time equals
    // the observed one, ≥1s before the close event
    // (`workflowTask.ScheduledTime` / `workflowTask.StartedTime` in
    // `AddWorkflowTaskCompletedEvent`,
    // workflow_task_state_machine.go:779-811 @ v1.32.0).
    let mut state = make_open_state_with_started_wft();
    let scheduled_at = now() - Duration::seconds(10);
    let started_at = now() - Duration::seconds(5);
    let notification_target = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "target".into(),
    };
    state.workflow_task_attempt = 3;
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: true,
        target_version_changed_enabled: true,
        target_revision_number: 37,
        target_deployment_version: Some(notification_target.clone()),
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 10, // virtual: last_event_id (9) + 1
        scheduled_at,
        started_event_id: Some(11),
        started_at: Some(started_at),
        attempt: 3,
    });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 11,
                    attempt: 3,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    let scheduled = transition
        .history_events
        .iter()
        .find(|event| {
            matches!(
                event.kind,
                HistoryEventKind::WorkflowTaskScheduled { attempt: 3, .. }
            )
        })
        .expect("materialized WorkflowTaskScheduled");
    assert_eq!(scheduled.event_id, 10);
    assert_eq!(scheduled.happened_at, scheduled_at);
    let started = transition
        .history_events
        .iter()
        .find(|event| {
            matches!(
                event.kind,
                HistoryEventKind::WorkflowTaskStarted { attempt: 3, .. }
            )
        })
        .expect("materialized WorkflowTaskStarted");
    assert_eq!(started.event_id, 11);
    assert_eq!(started.happened_at, started_at);
    let HistoryEventKind::WorkflowTaskStarted {
        target_worker_deployment_version_changed,
        target_version_changed_enabled,
        target_revision_number,
        target_deployment_version,
        ..
    } = &started.kind
    else {
        unreachable!("the matching event is WorkflowTaskStarted");
    };
    assert!(*target_worker_deployment_version_changed);
    assert!(*target_version_changed_enabled);
    assert_eq!(*target_revision_number, 37);
    assert_eq!(target_deployment_version, &Some(notification_target));
    let completed = transition
        .history_events
        .iter()
        .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
        .expect("WorkflowTaskCompleted");
    assert_eq!(completed.event_id, 12);
    assert_eq!(completed.happened_at, now());
}

#[test]
fn cancel_timer_fired_and_buffered_deletes_buffered_fired_event() {
    // TestCancelTimer_CancelFiredAndBuffered's spine: the timer fires DURING
    // the started WFT (fired event buffered, Phase 2 timer slice), then the
    // same WFT's completion cancels it — the buffered TimerFired is deleted
    // and only TimerCanceled reaches history
    // (`GetAndRemoveTimerFireEvent` in `AddTimerCanceledEvent` @ v1.32.0).
    let state = with_pending_timer_started_wft();
    let fired = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::TimerDue(TimerDueRequest {
                timer_id: "timer-1".into(),
                fired_at: now(),
            }),
        )
        .unwrap();
    // Buffered, not appended: no TimerFired in history, timer gone from state.
    assert!(
        !fired
            .history_events
            .iter()
            .any(|event| matches!(&event.kind, HistoryEventKind::TimerFired { .. }))
    );
    assert_eq!(fired.next_state.buffered_events.len(), 1);
    assert!(!fired.next_state.timers.contains_key("timer-1"));

    let cancelled = kernel()
        .apply(
            LoadedRun::Existing(fired.next_state),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: RunKey::new(),
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    // TimerCanceled wins; the buffered TimerFired is deleted (flush emits
    // nothing), so no follow-up WFT is scheduled for it.
    assert!(cancelled.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::TimerCanceled { timer_id, .. } if timer_id == "timer-1"
    )));
    assert!(
        !cancelled
            .history_events
            .iter()
            .any(|event| matches!(&event.kind, HistoryEventKind::TimerFired { .. }))
    );
    assert!(cancelled.next_state.buffered_events.is_empty());
}

#[test]
fn request_cancel_activity_then_resolved_canceled() {
    let state = with_started_activity_started_wft();
    let first = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: LogicalTaskSeq(3),
                    started_event_id: 9,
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
                    scheduled_event_id: 7,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    assert!(first.next_state.activities.contains_key("activity-1"));
    assert!(first.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::ActivityTaskCancelRequested { .. }
    )));

    let second = kernel()
        .apply(
            LoadedRun::Existing(first.next_state),
            Command::ActivityResolved(ActivityResolvedRequest {
                worker_version: None,
                activity_id: "activity-1".into(),
                resolution: tokeira_kernel::ActivityResolution::Canceled {
                    details: Some(payloads("cancel")),
                },
                worker_identity: None,
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
            }),
        )
        .unwrap();
    assert!(
        second
            .history_events
            .iter()
            .any(|event| matches!(event.kind, HistoryEventKind::ActivityTaskCanceled { .. }))
    );
    assert!(!second.next_state.activities.contains_key("activity-1"));
    assert!(second.activity_ops.iter().any(|op| matches!(
        op,
        tokeira_kernel::ActivityOp::Delete { activity_id } if activity_id == "activity-1"
    )));
}

#[test]
fn cancel_then_cancel_workflow_e2e() {
    let cancel = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::Cancel(make_cancel_request()),
        )
        .unwrap();
    let started = kernel()
        .apply(
            LoadedRun::Existing(cancel.next_state.clone()),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: cancel.next_state.pending_workflow_task.unwrap().logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }),
        )
        .unwrap();
    let state = started.next_state.clone();
    let pending = state
        .pending_workflow_task
        .clone()
        .unwrap_or(PendingWorkflowTask {
            original_scheduled_at: None,
            advice: Default::default(),
            task_type: tokeira_kernel::WorkflowTaskType::Normal,
            schedule_to_start_deadline: None,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            logical_seq: LogicalTaskSeq(4),
            scheduled_event_id: 11,
            scheduled_at: now(),
            started_event_id: Some(12),
            started_at: Some(now()),
            attempt: 1,
        });
    let final_transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    assert_eq!(
        final_transition.next_state.status,
        ExecutionStatus::Cancelled
    );
}

fn with_pending_activity_started_wft() -> WorkflowState {
    let state = make_open_state_with_started_wft();
    let mut state = state;
    state.activities.insert(
        "activity-1".into(),
        ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "activity-1".into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 7,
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

fn with_started_activity_started_wft() -> WorkflowState {
    let mut state = with_pending_activity_started_wft();
    let activity = state
        .activities
        .get_mut("activity-1")
        .expect("fixture activity");
    activity.started_event_id = Some(8);
    activity.started_at = Some(OffsetDateTime::UNIX_EPOCH);
    state
}

fn with_pending_timer_started_wft() -> WorkflowState {
    let state = make_open_state_with_started_wft();
    let mut state = state;
    state.timers.insert(
        "timer-1".into(),
        TimerState {
            timer_id: "timer-1".into(),
            started_event_id: 7,
            fire_at: now(),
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
    workflow_id: &str,
) -> WorkflowState {
    state.pending_external_signals.insert(
        initiated_event_id,
        PendingExternalSignal {
            initiated_event_id,
            target_namespace_id: state.namespace_id,
            target_namespace: None,
            target_workflow_id: WorkflowId(workflow_id.into()),
            target_run_id: Some(RunId::new()),
            signal_name: "sig".into(),
        },
    );
    state
}

fn with_pending_external_cancel(
    mut state: WorkflowState,
    initiated_event_id: i64,
    workflow_id: &str,
) -> WorkflowState {
    state.pending_external_cancels.insert(
        initiated_event_id,
        PendingExternalCancel {
            initiated_event_id,
            target_namespace_id: state.namespace_id,
            target_namespace: None,
            target_workflow_id: WorkflowId(workflow_id.into()),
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

#[test]
fn start_child_workflow_happy_path() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let child_workflow_id = WorkflowId("child-1".into());
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                    child_workflow_id: child_workflow_id.clone(),
                    namespace_id: NamespaceId::new(),
                    namespace: None,
                    workflow_type: WorkflowType("child-wf".into()),
                    task_queue: TaskQueueName("child-q".into()),
                    input: payloads("child-input"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::StartChildWorkflowExecutionInitiated { .. }
            | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. }
    ));
    assert!(matches!(
        transition.dispatch_ops[0],
        DispatchOp::StartChildWorkflow { .. }
    ));
    assert_eq!(transition.next_state.status, ExecutionStatus::Running);
    let child = transition
        .next_state
        .children
        .get(&transition.history_events[1].event_id)
        .unwrap();
    assert_eq!(child.child_run_id, None);
    assert_eq!(child.started_event_id, None);
    assert_eq!(child.parent_close_policy, ParentClosePolicy::Terminate);
}

fn start_child(child_workflow_id: &str) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        inherit_build_id: false,
        versioning_override: None,
        child_workflow_id: WorkflowId(child_workflow_id.into()),
        namespace_id: NamespaceId::new(),
        namespace: None,
        workflow_type: WorkflowType("child-wf".into()),
        task_queue: TaskQueueName("child-q".into()),
        input: payloads("child-input"),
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
    }
}

fn start_pending_wft(state: WorkflowState) -> Transition {
    let logical_seq = state.pending_workflow_task.as_ref().unwrap().logical_seq;
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "start-wft".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }),
        )
        .unwrap()
}

fn complete_started_wft(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
    pending_child_workflows: Option<usize>,
    force_new_workflow_task: bool,
) -> Result<Transition, Reject> {
    let pending = state.pending_workflow_task.clone().unwrap();
    kernel().apply(
        LoadedRun::Existing(state.clone()),
        Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: pending.logical_seq,
                started_event_id: pending.started_event_id.unwrap(),
                attempt: pending.attempt,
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
            force_new_workflow_task,
            limits: tokeira_kernel::WorkflowTaskCompletionLimits {
                pending_child_workflows,
                ..Default::default()
            },
            delivered_update_ids: Vec::new(),
            request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
            now: now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        }),
    )
}

fn answer_child(state: &WorkflowState, id: i64, run: Option<RunId>) -> Transition {
    kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: state.children[&id].child_workflow_id.clone(),
                initiated_event_id: id,
                result: match run {
                    Some(child_run_id) => ChildStartResult::Started {
                        child_run_id,
                        workflow_type: state.children[&id].workflow_type.clone(),
                    },
                    None => ChildStartResult::Failed {
                        cause: "WORKFLOW_ALREADY_EXISTS".into(),
                    },
                },
                now: now(),
            }),
        )
        .unwrap()
}

fn dispatched_ids(transition: &Transition) -> Vec<i64> {
    transition
        .dispatch_ops
        .iter()
        .filter_map(|op| match op {
            DispatchOp::StartChildWorkflow {
                initiated_event_id, ..
            } => Some(*initiated_event_id),
            _ => None,
        })
        .collect()
}

#[test]
fn pending_child_id_dispatches_each_start_and_confirms_independently() {
    let start = make_start_request();
    let started = kernel()
        .apply(LoadedRun::Absent, Command::Start(start.clone()))
        .unwrap();
    let mut history: Vec<HistoryEvent> = started.history_events.to_vec();
    let mut absorb = |transition: Transition| {
        history.extend(transition.history_events.iter().cloned());
        transition.next_state
    };
    let state = absorb(start_pending_wft(started.next_state));
    let state =
        absorb(complete_started_wft(&state, vec![start_child("child-a")], None, true).unwrap());
    let first_initiated = *state.children.keys().next().unwrap();
    let state = absorb(start_pending_wft(state));

    assert_eq!(
        complete_started_wft(
            &state,
            vec![start_child("child-a"), start_child("child-a")],
            Some(2),
            false,
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded,
            message: Some(
                "the number of pending child workflow executions, 2, has reached the \
                 per-workflow limit of 2"
                    .into()
            ),
        })
    );
    // A cancel of the ID in the same batch is refused, as for any child
    // the batch initiated.
    let refused = complete_started_wft(
        &state,
        vec![
            start_child("child-a"),
            WorkflowCommand::RequestCancelExternalWorkflowExecution {
                reason: String::new(),
                child_workflow_only: false,
                target_namespace_id: NamespaceId::new(),
                target_namespace: None,
                target_workflow_id: WorkflowId("child-a".into()),
                target_run_id: None,
                control: String::new(),
            },
        ],
        None,
        false,
    );
    assert!(matches!(
        refused,
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes,
            ..
        })
    ));
    let closed = complete_started_wft(
        &state,
        vec![
            start_child("child-a"),
            WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            },
        ],
        None,
        false,
    )
    .unwrap();
    assert!(!closed.history_events.iter().any(is_failed_start));
    assert_eq!(
        closed
            .next_state
            .closed_children_for_describe
            .as_ref()
            .unwrap()
            .len(),
        2
    );

    let transition = complete_started_wft(
        &state,
        vec![start_child("child-a"), start_child("child-a")],
        None,
        false,
    )
    .unwrap();
    assert_eq!(transition.next_state.children.len(), 3);
    let ids = initiated_ids(&transition);
    assert_eq!(ids.len(), 2);
    assert_eq!(dispatched_ids(&transition), ids);
    assert!(child_failures(&transition).is_empty());
    assert!(transition.next_state.pending_workflow_task.is_none());
    let state = absorb(transition);
    let first_run = RunId::new();
    let mut state = absorb(answer_child(&state, first_initiated, Some(first_run)));
    for id in ids.into_iter().rev() {
        let answer = answer_child(&state, id, None);
        assert_eq!(failures_for(&answer, id), 1);
        assert_eq!(answer.history_events.len(), 1);
        assert!(!answer.next_state.children.contains_key(&id));
        state = absorb(answer);
    }
    assert_eq!(state.children.len(), 1);
    assert_eq!(
        state.children[&first_initiated].child_run_id,
        Some(first_run)
    );
    let replayed = kernel()
        .replay_history_prefix(replay_context_from_start(&start), &history)
        .unwrap();
    assert_eq!(replayed.children, state.children);
}

fn reset_reapplying(state: &WorkflowState, reapply: Vec<HistoryEventKind>) -> Transition {
    try_reset_reapplying(state, reapply).unwrap()
}

fn try_reset_reapplying(
    state: &WorkflowState,
    reapply: Vec<HistoryEventKind>,
) -> Result<Transition, Reject> {
    try_reset_reapplying_by(state, reapply, None)
}

/// When every event these helpers reapply first happened.
fn original_time() -> OffsetDateTime {
    now() - Duration::minutes(7)
}

fn try_reset_reapplying_by(
    state: &WorkflowState,
    reapply: Vec<HistoryEventKind>,
    resetter: Option<EventPrincipal>,
) -> Result<Transition, Reject> {
    let mut request = make_reset_request();
    request.request.principal = resetter;
    BasicKernel.prepare_reset_fork(
        state.clone(),
        tokeira_kernel::ResetFork {
            base_run_id: RunId::new(),
            request,
            reapply: reapply
                .into_iter()
                .map(|kind| tokeira_kernel::ReappliedEvent {
                    kind,
                    happened_at: original_time(),
                })
                .collect(),
            workflow_task_failure: payload("fork"),
            activity_failures: BTreeMap::new(),
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        },
    )
}

fn failures_for(transition: &Transition, initiated: i64) -> usize {
    transition
        .history_events
        .iter()
        .filter(|event| {
            matches!(
                event.kind,
                HistoryEventKind::StartChildWorkflowExecutionFailed { initiated_event_id, .. }
                    if initiated_event_id == initiated
            )
        })
        .count()
}

fn failed_start(state: &WorkflowState, initiated_event_id: i64) -> HistoryEventKind {
    HistoryEventKind::StartChildWorkflowExecutionFailed {
        child_workflow_id: WorkflowId("child-a".into()),
        initiated_event_id,
        namespace_id: state.namespace_id,
        namespace: None,
        workflow_type: WorkflowType("child-workflow".into()),
        cause: "WORKFLOW_ALREADY_EXISTS".into(),
    }
}

fn reapplied(transition: &Transition, initiated: i64) -> bool {
    transition.history_events.iter().any(|event| {
        matches!(
            &event.kind,
            HistoryEventKind::StartChildWorkflowExecutionFailed { initiated_event_id, .. }
                | HistoryEventKind::ChildWorkflowExecutionStarted { initiated_event_id, .. }
                | HistoryEventKind::ChildWorkflowExecutionCompleted { initiated_event_id, .. }
                if *initiated_event_id == initiated
        )
    })
}

// Event numbers can recur in a later run. Tokeira also checks the child's
// workflow ID where v1.32.0 looks up the initiated event alone
// (service/history/ndc/workflow_resetter.go:1252-1346 @ v1.32.0).
#[test]
fn reset_reapplies_a_childs_events_only_to_the_child_they_name() {
    let state = with_child(
        make_open_state_with_started_wft(),
        "child-a",
        5,
        ParentClosePolicy::Terminate,
        false,
    );
    let child_a = WorkflowId("child-a".into());
    let started = |initiated_event_id| HistoryEventKind::ChildWorkflowExecutionStarted {
        child_workflow_id: child_a.clone(),
        child_run_id: RunId::new(),
        workflow_type: WorkflowType("child-workflow".into()),
        initiated_event_id,
        namespace_id: None,
        namespace: None,
        header: None,
    };
    let completed = |initiated_event_id| HistoryEventKind::ChildWorkflowExecutionCompleted {
        child_workflow_id: child_a.clone(),
        namespace_id: state.namespace_id,
        namespace: None,
        child_run_id: None,
        workflow_type: WorkflowType("child-workflow".into()),
        result: Payloads::default(),
        initiated_event_id,
        started_event_id: 0,
    };

    for initiated in [12, 3] {
        let skipped = reset_reapplying(&state, vec![failed_start(&state, initiated)]);
        assert_eq!(failures_for(&skipped, initiated), 0);
        assert_eq!(skipped.next_state.children, state.children);
    }
    let other = reset_reapplying(&state, vec![started(7), completed(7)]);
    assert!(!reapplied(&other, 7));
    assert_eq!(other.next_state.children[&5].started_event_id, None);
    let own = reset_reapplying(&state, vec![started(5), started(5)]);
    assert_eq!(
        own.history_events
            .iter()
            .filter(|event| matches!(
                event.kind,
                HistoryEventKind::ChildWorkflowExecutionStarted { .. }
            ))
            .count(),
        1
    );
    assert!(own.next_state.children[&5].started_event_id.is_some());
    assert_eq!(failures_for(&own, 5), 0);
    let own = reset_reapplying(
        &state,
        vec![failed_start(&state, 5), failed_start(&state, 5)],
    );
    assert_eq!(failures_for(&own, 5), 1);
    assert!(own.next_state.children.is_empty());

    let own = reset_reapplying(&state, vec![started(5), completed(5), completed(5)]);
    assert!(own.next_state.children.is_empty());
    let events = &own.history_events;
    assert!(
        matches!(events[2].kind, HistoryEventKind::ChildWorkflowExecutionCompleted {
        started_event_id, .. } if started_event_id == events[1].event_id)
    );
    assert_eq!(events.len(), 4);
}

fn reset_answer(initiated_event_id: i64, state: &WorkflowState, action: u8) -> HistoryEventKind {
    let child_workflow_id = WorkflowId("child-a".into());
    let workflow_type = WorkflowType("child-workflow".into());
    match action {
        0 => failed_start(state, initiated_event_id),
        1 => HistoryEventKind::ChildWorkflowExecutionStarted {
            initiated_event_id,
            child_workflow_id,
            workflow_type,
            child_run_id: RunId::new(),
            namespace_id: None,
            namespace: None,
            header: None,
        },
        _ => HistoryEventKind::ChildWorkflowExecutionCompleted {
            initiated_event_id,
            child_workflow_id,
            workflow_type,
            child_run_id: None,
            namespace_id: state.namespace_id,
            namespace: None,
            result: Payloads::default(),
            started_event_id: 99,
        },
    }
}

#[test]
fn replay_keeps_a_reset_successor_open_at_its_fork_marker() {
    let (start, mut history, state) = run_with_pending_child();
    let state = absorb(&mut history, start_pending_wft(state));
    let successor = reset_reapplying(&state, Vec::new());
    let marker = &successor.history_events[0];
    assert!(matches!(
        marker.kind,
        HistoryEventKind::WorkflowTaskFailed {
            failure_cause: WorkflowTaskFailedCause::ResetWorkflow,
            fork_event_version: Some(0),
            ..
        }
    ));
    history.push(marker.clone());
    let replayed = kernel()
        .replay_history_prefix(replay_context_from_start(&start), &history)
        .unwrap();
    assert_eq!(replayed.status, ExecutionStatus::Running);
    assert_eq!(replayed.closed_at, None);
    assert_eq!(
        replayed.pending_workflow_task.unwrap().started_event_id,
        None
    );
}

fn assert_reset_refused(state: &WorkflowState, answer: HistoryEventKind, action: &'static str) {
    let rejection = try_reset_reapplying(state, vec![answer]).unwrap_err();
    assert_eq!(rejection, Reject::InconsistentResetChild(action));
    assert_eq!(
        rejection.to_string(),
        format!("add-childworkflow-{action}-event operation failed")
    );
}

#[test]
fn reset_refuses_terminal_without_started() {
    let state = with_child(
        make_open_state_with_started_wft(),
        "child-a",
        5,
        ParentClosePolicy::Terminate,
        false,
    );
    let child_workflow_id = || WorkflowId("child-a".into());
    let workflow_type = || WorkflowType("child-workflow".into());
    let namespace_id = state.namespace_id;
    let child_run_id = Some(RunId::new());
    let initiated_event_id = 5;
    let started_event_id = 99;
    for (answer, action) in [
        (reset_answer(initiated_event_id, &state, 2), "completed"),
        (
            HistoryEventKind::ChildWorkflowExecutionFailed {
                child_workflow_id: child_workflow_id(),
                namespace_id,
                namespace: None,
                child_run_id,
                workflow_type: workflow_type(),
                retry_state: RetryState::MaximumAttemptsReached,
                failure: payload("failed"),
                initiated_event_id,
                started_event_id,
            },
            "failed",
        ),
        (
            HistoryEventKind::ChildWorkflowExecutionCanceled {
                child_workflow_id: child_workflow_id(),
                namespace_id,
                namespace: None,
                child_run_id,
                workflow_type: workflow_type(),
                details: None,
                initiated_event_id,
                started_event_id,
            },
            "canceled",
        ),
        (
            HistoryEventKind::ChildWorkflowExecutionTerminated {
                child_workflow_id: child_workflow_id(),
                namespace_id,
                namespace: None,
                workflow_type: workflow_type(),
                initiated_event_id,
                started_event_id,
            },
            "terminated",
        ),
        (
            HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                child_workflow_id: child_workflow_id(),
                namespace_id,
                namespace: None,
                child_run_id,
                workflow_type: workflow_type(),
                initiated_event_id,
                started_event_id,
            },
            "terminated",
        ),
        (
            HistoryEventKind::ChildWorkflowExecutionTimedOut {
                child_workflow_id: child_workflow_id(),
                namespace_id,
                namespace: None,
                workflow_type: workflow_type(),
                retry_state: RetryState::Timeout,
                initiated_event_id,
                started_event_id,
            },
            "timedout",
        ),
        (
            HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
                child_workflow_id: child_workflow_id(),
                namespace_id,
                namespace: None,
                child_run_id,
                workflow_type: workflow_type(),
                retry_state: RetryState::Timeout,
                initiated_event_id,
                started_event_id,
            },
            "timedout",
        ),
    ] {
        assert_reset_refused(&state, answer, action);
    }
}

#[test]
fn reset_refuses_start_failure_after_started() {
    let state = with_child(
        make_open_state_with_started_wft(),
        "child-a",
        5,
        ParentClosePolicy::Terminate,
        true,
    );
    assert_reset_refused(&state, failed_start(&state, 5), "initiation-failed");
}

#[test]
fn reset_skips_unknown_started_before_validating_known_answer() {
    let state = with_child(
        make_open_state_with_started_wft(),
        "child-a",
        5,
        ParentClosePolicy::Terminate,
        false,
    );
    let other = reset_answer(12, &state, 1);
    assert_eq!(
        reset_reapplying(&state, vec![other.clone()])
            .next_state
            .children,
        state.children
    );
    let result = try_reset_reapplying(&state, vec![other, reset_answer(5, &state, 2)]);
    assert_eq!(
        result.err().map(|e| e.to_string()).as_deref(),
        Some("add-childworkflow-completed-event operation failed")
    );
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 3
    // Each eligible answer consumes only its own initiation or refuses the entire fork.
    #[test]
    fn reset_matches_child_answer_fold(
        fork in 0usize..5, started in proptest::collection::vec(proptest::bool::ANY, 4),
        tail in proptest::collection::vec((0usize..5, 0u8..3, proptest::bool::ANY, proptest::bool::ANY), 0..25),
        exclude_all in proptest::bool::ANY,
    ) {
        let start = make_start_request();
        let mut history = Vec::new();
        let mut live = absorb(
            &mut history,
            kernel().apply(LoadedRun::Absent, Command::Start(start.clone())).unwrap()
        );
        let mut model = BTreeMap::new();
        let mut ids = Vec::new();
        for &running in started.iter().take(fork) {
            live = absorb(&mut history, start_pending_wft(live));
            let completion =
                complete_started_wft(&live, vec![start_child("child-a")], None, true).unwrap();
            let id = initiated_ids(&completion)[0];
            ids.push(id);
            live = absorb(&mut history, completion);
            let answer = running.then(|| {
                let transition = answer_child(&live, id, Some(RunId::new()));
                let started = transition.history_events[0].event_id;
                live = absorb(&mut history, transition);
                started
            });
            model.insert(id, answer);
        }
        absorb(&mut history, start_pending_wft(live));
        let state = kernel()
            .replay_history_prefix(replay_context_from_start(&start), &history)
            .unwrap();
        let mut answers = Vec::new();
        let mut invalid = None;
        let mut expected = Vec::new();
        for (i, action, buffered, same_workflow) in tail {
            if exclude_all && !buffered {
                continue;
            }
            let id = ids.get(i).copied().unwrap_or(100 + i as i64);
            let mut answer = reset_answer(id, &state, action);
            if !same_workflow {
                match &mut answer {
                    HistoryEventKind::ChildWorkflowExecutionStarted { child_workflow_id, .. }
                    | HistoryEventKind::ChildWorkflowExecutionCompleted { child_workflow_id, .. }
                    | HistoryEventKind::StartChildWorkflowExecutionFailed { child_workflow_id, .. } => {
                        *child_workflow_id = WorkflowId("other".into());
                    }
                    _ => unreachable!(),
                }
                answers.push(answer);
                continue;
            }
            answers.push(answer.clone());
            let Some(&running) = model.get(&id) else {
                continue
            };
            match (running, action) {
                (Some(_), 0) => {
                    invalid = Some("initiation-failed");
                    break;
                }
                (None, 2) => {
                    invalid = Some("completed");
                    break;
                }
                (Some(_), 1) => continue,
                (None, 1) => {
                    model.insert(id, Some(state.last_event_id + 2 + expected.len() as i64));
                }
                _ => {
                    if let HistoryEventKind::ChildWorkflowExecutionCompleted { started_event_id, .. } =
                        &mut answer
                    {
                        *started_event_id = running.unwrap();
                    }
                    model.remove(&id);
                }
            }
            expected.push(answer);
        }
        let result = try_reset_reapplying(&state, answers);
        if let Some(action) = invalid {
            assert_eq!(result.unwrap_err(), Reject::InconsistentResetChild(action));
        } else {
            let reset = result.unwrap();
            assert_eq!(
                reset.next_state.children.iter()
                    .map(|(&id, row)| (id, row.started_event_id))
                    .collect::<BTreeMap<_, _>>(),
                model
            );
            let events = &reset.history_events;
            assert_eq!(
                events[1..events.len() - 1].iter().map(|e| e.kind.clone()).collect::<Vec<_>>(),
                expected
            );
        }
    }
}

fn principal(name: &str) -> EventPrincipal {
    EventPrincipal {
        principal_type: "jwt".into(),
        name: name.into(),
    }
}

fn nexus_started(operation_id: &str, scheduled_event_id: i64) -> HistoryEventKind {
    HistoryEventKind::NexusOperationStarted {
        operation_id: operation_id.into(),
        scheduled_event_id,
        operation_token: "handler-token".into(),
        links: vec![handler_link()],
    }
}

fn handler_link() -> Link {
    Link::Activity {
        namespace: "handler".into(),
        activity_id: "activity".into(),
        run_id: "run".into(),
    }
}

/// The five outcomes a Nexus operation can have, in event order.
fn nexus_outcomes(operation_id: &str, scheduled_event_id: i64) -> [HistoryEventKind; 5] {
    let operation_id = operation_id.to_owned();
    let (endpoint, service, operation) = ("endpoint", "service", "operation");
    [
        HistoryEventKind::NexusOperationCompleted {
            operation_id: operation_id.clone(),
            scheduled_event_id,
            result: payloads("result"),
            links: vec![handler_link()],
        },
        HistoryEventKind::NexusOperationFailed {
            operation_id: operation_id.clone(),
            scheduled_event_id,
            failure: payload("failed"),
        },
        HistoryEventKind::NexusOperationCanceled {
            operation_id: operation_id.clone(),
            scheduled_event_id,
            endpoint: endpoint.into(),
            service: service.into(),
            operation: operation.into(),
            operation_token: "handler-token".into(),
        },
        HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id: operation_id.clone(),
            scheduled_event_id,
            failure: payload("canceled"),
        },
        HistoryEventKind::NexusOperationTimedOut {
            operation_id,
            scheduled_event_id,
            endpoint: endpoint.into(),
            service: service.into(),
            operation: operation.into(),
            operation_token: "handler-token".into(),
            timeout_type: NexusTimeoutType::StartToClose,
        },
    ]
}

/// The events a reset wrote between its failed workflow task and its new one.
fn reapplied_events(transition: &Transition) -> &[HistoryEvent] {
    let events = &transition.history_events;
    assert!(matches!(
        events.first().unwrap().kind,
        HistoryEventKind::WorkflowTaskFailed { .. }
    ));
    assert!(matches!(
        events.last().unwrap().kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    &events[1..events.len() - 1]
}

fn without_links(mut kind: HistoryEventKind) -> HistoryEventKind {
    match &mut kind {
        HistoryEventKind::NexusOperationStarted { links, .. }
        | HistoryEventKind::NexusOperationCompleted { links, .. } => links.clear(),
        _ => {}
    }
    kind
}

/// A copied operation `op-1` that waits for its start, beside another.
fn state_with_copied_nexus_operations() -> WorkflowState {
    let mut state = with_pending_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let mut other = state.pending_nexus_operations["op-1"].clone();
    other.operation_id = "op-2".into();
    other.scheduled_event_id = 13;
    state.pending_nexus_operations.insert("op-2".into(), other);
    state
}

// The scheduled event ID finds the operation and the request ID confirms it. An
// event for any other operation is skipped and the reset goes on
// (components/nexusoperations/events.go:327-359 and
// service/history/ndc/workflow_resetter.go:1153-1183 @ v1.32.0).
#[test]
fn reset_reapplies_each_nexus_event_only_to_the_operation_it_names() {
    let state = state_with_copied_nexus_operations();
    let every_kind = |operation_id: &str, scheduled_event_id| {
        std::iter::once(nexus_started(operation_id, scheduled_event_id))
            .chain(nexus_outcomes(operation_id, scheduled_event_id))
    };
    for kind in every_kind("op-1", 12) {
        let reset = reset_reapplying(&state, vec![kind.clone()]);
        let [event] = reapplied_events(&reset) else {
            panic!("{kind:?} is written once: {:?}", reset.history_events)
        };
        assert_eq!(event.kind, without_links(kind.clone()));
        assert_eq!(event.happened_at, now());
        let pending = &reset.next_state.pending_nexus_operations;
        if matches!(kind, HistoryEventKind::NexusOperationStarted { .. }) {
            assert!(pending["op-1"].started);
        } else {
            assert!(!pending.contains_key("op-1"), "{kind:?}");
        }
        assert_eq!(pending["op-2"], state.pending_nexus_operations["op-2"]);
    }
    for kind in every_kind("op-1", 13)
        .chain(every_kind("op-1", 40))
        .chain(every_kind("later-run", 12))
        .chain(every_kind("after-the-reset", 40))
    {
        let reset = reset_reapplying(&state, vec![kind.clone()]);
        assert!(reapplied_events(&reset).is_empty(), "{kind:?}");
        assert_eq!(
            reset.next_state.pending_nexus_operations,
            state.pending_nexus_operations
        );
    }
}

// Start-to-close runs from the original start, so the operation keeps the
// original time while the event takes the reset's
// (components/nexusoperations/statemachine.go:161-170,364-402,594-601 @ v1.32.0).
#[test]
fn reset_starts_a_nexus_operation_at_its_original_time() {
    let mut state = state_with_copied_nexus_operations();
    let operation = state.pending_nexus_operations.get_mut("op-1").unwrap();
    operation.cancellation = Some(tokeira_kernel::NexusOperationCancellation {
        requested_event_id: 14,
        requested_time: None,
        state: NexusOperationCancellationState::Unspecified,
        attempt: 0,
        last_attempt_complete_time: None,
        last_attempt_failure: None,
        next_attempt_at: None,
    });
    operation.attempt = 2;
    operation.last_attempt_failure = Some(payload("unavailable"));
    operation.next_attempt_at = Some(now());
    let started_twice = vec![nexus_started("op-1", 12), nexus_started("op-1", 12)];
    let reset = reset_reapplying(&state, started_twice);

    let [event] = reapplied_events(&reset) else {
        panic!("a second start is skipped: {:?}", reset.history_events)
    };
    assert_eq!(event.happened_at, now());
    assert_eq!(event.kind, without_links(nexus_started("op-1", 12)));
    let operation = &reset.next_state.pending_nexus_operations["op-1"];
    assert!(operation.started);
    assert_eq!(operation.started_at, Some(original_time()));
    assert_eq!(operation.last_attempt_complete_time, Some(original_time()));
    assert_eq!(operation.attempt, 3);
    assert_eq!(operation.operation_token, "handler-token");
    assert_eq!(operation.last_attempt_failure, None);
    assert_eq!(operation.next_attempt_at, None);
    let cancellation = operation.cancellation.as_ref().unwrap();
    assert_eq!(
        cancellation.state,
        NexusOperationCancellationState::Scheduled
    );
    assert_eq!(cancellation.requested_time, Some(original_time()));

    for outcome in nexus_outcomes("op-1", 12) {
        let reset = reset_reapplying(&state, vec![outcome]);
        assert_eq!(reapplied_events(&reset).len(), 1);
        assert!(
            !reset
                .next_state
                .pending_nexus_operations
                .contains_key("op-1"),
            "an outcome takes the waiting cancellation with it"
        );
    }
}

#[test]
fn reset_schedules_one_workflow_task_after_its_nexus_events() {
    let state = state_with_copied_nexus_operations();
    let completed = |id, scheduled| nexus_outcomes(id, scheduled)[0].clone();
    let events = vec![
        nexus_started("op-1", 12),
        completed("op-1", 12),
        nexus_started("op-2", 13),
        completed("op-2", 13),
        completed("op-2", 13),
    ];
    let reset = reset_reapplying(&state, events.clone());
    let written: Vec<_> = reapplied_events(&reset)
        .iter()
        .map(|event| event.kind.clone())
        .collect();
    let expected: Vec<_> = events.into_iter().take(4).map(without_links).collect();
    assert_eq!(written, expected);
    assert!(reset.next_state.pending_nexus_operations.is_empty());
    assert_eq!(
        reset
            .history_events
            .iter()
            .filter(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }))
            .count(),
        1
    );
}

// A reapplied event is a new event, which v1.32.0 stamps with the principal of
// the transaction that writes it
// (service/history/ndc/workflow_resetter.go:363-374,948-1140 and
// service/history/workflow/mutable_state_impl.go:7694-7713 @ v1.32.0).
#[test]
fn reset_stamps_its_own_principal_on_every_reapplied_kind() {
    let state = with_child(
        state_with_copied_nexus_operations(),
        "child-a",
        5,
        ParentClosePolicy::Terminate,
        false,
    );
    let reapply = vec![
        HistoryEventKind::WorkflowExecutionSignaled {
            signal_name: "signal".into(),
            input: Payloads::default(),
            header: None,
            links: Vec::new(),
            request_id: "signal-request".into(),
            identity: Some("sender".into()),
        },
        HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
            request: tokeira_kernel::AdmittedUpdateRequest::new(
                "update",
                "handler",
                Payloads::default(),
            ),
            origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
        },
        HistoryEventKind::WorkflowExecutionOptionsUpdated {
            identity: "operator".into(),
            versioning_override: FieldChange::Set(VersioningOverride::AutoUpgrade),
            completion_callbacks: FieldChange::Unchanged,
            attached_completion_callbacks: Vec::new(),
            attached_links: Vec::new(),
            attached_request_id: None,
            priority: FieldChange::Unchanged,
        },
        HistoryEventKind::WorkflowUpdateCallbacksAttached {
            workflow_update_options: Vec::new(),
        },
        reset_answer(5, &state, 1),
        reset_answer(5, &state, 2),
        nexus_started("op-1", 12),
        nexus_outcomes("op-1", 12)[0].clone(),
    ];
    for resetter in [Some(principal("resetter")), None] {
        let reset = try_reset_reapplying_by(&state, reapply.clone(), resetter.clone()).unwrap();
        assert_eq!(reapplied_events(&reset).len(), reapply.len());
        assert_eq!(reset.event_principals.len(), reset.history_events.len());
        for (event, stamped) in reset.history_events.iter().zip(&reset.event_principals) {
            assert_eq!(stamped, &resetter, "{:?}", event.kind);
        }
    }
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]
    // Feature: v132-lifecycle-fidelity, Property 31
    // Each Nexus event changes only the pending operation it names, or nothing.
    #[test]
    fn reset_matches_nexus_event_fold(
        started in proptest::collection::vec(proptest::bool::ANY, 3),
        tail in proptest::collection::vec((0usize..4, 0usize..4, 0usize..6), 0..20),
    ) {
        let mut state = make_open_state_with_started_wft();
        let mut model = BTreeMap::new();
        for (index, started) in started.into_iter().enumerate() {
            let id = format!("op-{index}");
            state = with_pending_nexus_operation(state, &id);
            let operation = state.pending_nexus_operations.get_mut(&id).unwrap();
            operation.scheduled_event_id = 20 + index as i64;
            operation.started = started;
            operation.started_at = started.then(now);
            model.insert(id, operation.started_at);
        }
        let mut expected = Vec::new();
        let mut reapply = Vec::new();
        for (operation, scheduled, action) in tail {
            let id = format!("op-{operation}");
            let scheduled_event_id = 20 + scheduled as i64;
            let kind = match action {
                0 => nexus_started(&id, scheduled_event_id),
                outcome => nexus_outcomes(&id, scheduled_event_id)[outcome - 1].clone(),
            };
            reapply.push(kind.clone());
            if operation != scheduled {
                continue;
            }
            match (model.get(&id).copied(), action) {
                (None, _) | (Some(Some(_)), 0) => continue,
                (Some(None), 0) => {
                    model.insert(id, Some(original_time()));
                }
                _ => {
                    model.remove(&id);
                }
            }
            expected.push(without_links(kind));
        }
        let reset = reset_reapplying(&state, reapply);
        let pending: BTreeMap<_, _> = reset
            .next_state
            .pending_nexus_operations
            .iter()
            .map(|(id, operation)| (id.clone(), operation.started_at))
            .collect();
        proptest::prop_assert_eq!(pending, model);
        let written: Vec<_> = reapplied_events(&reset)
            .iter()
            .map(|event| event.kind.clone())
            .collect();
        proptest::prop_assert_eq!(written, expected);
    }
}

#[test]
fn reset_preserves_unanswered_starts_for_the_same_workflow_id() {
    let state = with_child(
        with_child(
            make_open_state_with_started_wft(),
            "child-a",
            5,
            ParentClosePolicy::Terminate,
            false,
        ),
        "child-a",
        7,
        ParentClosePolicy::Abandon,
        false,
    );
    let mut elsewhere = failed_start(&state, 7);
    if let HistoryEventKind::StartChildWorkflowExecutionFailed {
        child_workflow_id, ..
    } = &mut elsewhere
    {
        *child_workflow_id = WorkflowId("child-b".into());
    }
    for reapply in [Vec::new(), vec![elsewhere]] {
        let reset = reset_reapplying(&state, reapply);
        assert_eq!(reset.next_state.children.len(), 2);
        assert_eq!(reset.next_state.children, state.children);
        assert!(child_failures(&reset).is_empty());
        assert!(matches!(
            reset.history_events.last().unwrap().kind,
            HistoryEventKind::WorkflowTaskScheduled { .. }
        ));
    }
}

#[test]
fn reset_answers_two_starts_for_one_workflow_id_independently() {
    let (start, mut history, state) = run_with_pending_child();
    let state = absorb(&mut history, start_pending_wft(state));
    let transition =
        complete_started_wft_inline(&state, vec![start_child("child-a"), start_child("child-a")]);
    let [first, second]: [i64; 2] = initiated_ids(&transition).try_into().unwrap();
    assert_eq!(dispatched_ids(&transition), [first, second]);
    let inline = absorb(&mut history, transition);
    let prefix = BasicKernel
        .replay_history_prefix(replay_context_from_start(&start), &history)
        .unwrap();
    assert_eq!(prefix.children.len(), 3);
    assert_eq!(prefix.children, inline.children);
    let run = RunId::new();
    let confirmed = answer_child(&inline, second, Some(run));
    let failed = answer_child(&confirmed.next_state, first, None);
    let answers: Vec<_> = failed
        .next_state
        .buffered_events
        .iter()
        .map(|event| event.kind.clone())
        .collect();
    for count in 0..=2 {
        let reset = reset_reapplying(&prefix, answers[..count].to_vec());
        assert_eq!(
            reset.next_state.children[&second].child_run_id,
            (count > 0).then_some(run)
        );
        assert_eq!(reset.next_state.children.contains_key(&first), count < 2);
        assert_eq!(failures_for(&reset, first), usize::from(count == 2));
        assert_eq!(reset.history_events.len(), count + 2);
    }
}

fn absorb(history: &mut Vec<HistoryEvent>, transition: Transition) -> WorkflowState {
    history.extend(transition.history_events.iter().cloned());
    transition.next_state
}

/// A run whose child `child-a` is pending, with a workflow task scheduled.
fn run_with_pending_child() -> (StartRequest, Vec<HistoryEvent>, WorkflowState) {
    let start = make_start_request();
    let started = kernel()
        .apply(LoadedRun::Absent, Command::Start(start.clone()))
        .unwrap();
    let mut history = started.history_events.to_vec();
    let state = absorb(&mut history, start_pending_wft(started.next_state));
    let state = absorb(
        &mut history,
        complete_started_wft(&state, vec![start_child("child-a")], None, true).unwrap(),
    );
    (start, history, state)
}

fn complete_started_wft_inline(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
) -> Transition {
    let pending = state.pending_workflow_task.clone().unwrap();
    kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                inline_workflow_task: Some(tokeira_kernel::CompletionWorkflowTaskStart {
                    scope: None,
                    history_size_bytes: 0,
                    advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                }),
                heartbeat: Default::default(),
                force_new_workflow_task: true,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap()
}

fn is_failed_start(event: &HistoryEvent) -> bool {
    matches!(
        event.kind,
        HistoryEventKind::StartChildWorkflowExecutionFailed { .. }
    )
}

fn initiated_ids(transition: &Transition) -> Vec<i64> {
    transition
        .history_events
        .iter()
        .filter(|event| {
            matches!(
                event.kind,
                HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. }
            )
        })
        .map(|event| event.event_id)
        .collect()
}

fn child_failures(transition: &Transition) -> Vec<HistoryEventKind> {
    transition
        .history_events
        .iter()
        .filter(|event| is_failed_start(event))
        .map(|event| event.kind.clone())
        .collect()
}

fn check_child_prefix(start: &StartRequest, history: &[HistoryEvent], live: &WorkflowState) {
    let mut events = history.to_vec();
    events.extend(live.buffered_events.iter().map(|event| HistoryEvent {
        event_id: tokeira_kernel::BUFFERED_EVENT_ID,
        happened_at: event.admitted_at,
        kind: event.kind.clone(),
        event_group_markers: Vec::new(),
        user_metadata: None,
    }));
    let replay = BasicKernel
        .replay_history_prefix(replay_context_from_start(start), &events)
        .unwrap();
    assert_eq!(replay.children, live.children);
    assert_eq!(
        replay.closed_children_for_describe,
        live.closed_children_for_describe
    );
    let mut starts = BTreeMap::new();
    for event in events {
        match event.kind {
            HistoryEventKind::ChildWorkflowExecutionStarted {
                initiated_event_id,
                child_run_id,
                ..
            } => {
                assert!(
                    starts
                        .insert(initiated_event_id, (event.event_id, child_run_id))
                        .is_none()
                );
            }
            HistoryEventKind::ChildWorkflowExecutionCompleted {
                initiated_event_id,
                started_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionFailed {
                initiated_event_id,
                started_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionCanceled {
                initiated_event_id,
                started_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                initiated_event_id,
                started_event_id,
                ..
            }
            | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
                initiated_event_id,
                started_event_id,
                ..
            } => {
                assert_eq!(
                    starts.remove(&initiated_event_id).unwrap().0,
                    started_event_id
                );
            }
            _ => {}
        }
    }
    let releases = &live.outbound.as_ref().unwrap().child_releases;
    if live.is_open() {
        assert_eq!(starts.len(), releases.len());
        for (id, (event, run)) in starts {
            assert_eq!(
                releases[&id].parent_started_event_id,
                (event > 0).then_some(event)
            );
            assert_eq!(releases[&id].child_run_id, run);
        }
    }
}

fn child_answer_sequence(
    start: &StartRequest,
    mut history: Vec<HistoryEvent>,
    transition: Transition,
    reverse: bool,
    missing: bool,
    kind: usize,
    flush_first: bool,
) {
    let mut state = absorb(&mut history, transition);
    let mut ids: Vec<_> = state
        .children
        .values()
        .filter(|child| child.child_workflow_id.0 == "child-a")
        .map(|child| child.initiated_event_id)
        .collect();
    assert!(ids.len() >= 2);
    if reverse {
        ids.reverse();
    }
    let (winner, other) = (ids[0], ids[1]);
    let first = RunId::new();
    let last = RunId::new();
    let resolution = match kind {
        0 => ChildResolution::Completed {
            result: payloads("done"),
        },
        1 => ChildResolution::Failed {
            failure: payload("failure"),
        },
        2 => ChildResolution::Canceled,
        3 => ChildResolution::Terminated,
        _ => ChildResolution::TimedOut,
    };
    let request = ChildResolvedRequest {
        child_workflow_id: WorkflowId("child-a".into()),
        resolved_run_id: Some(last),
        resolution,
        now: now(),
    };
    let metadata = tokeira_kernel::ChildOutcomeMetadata {
        identity: tokeira_kernel::ChildOutcomeIdentity {
            parent_initiated_event: winner,
            child_first_run: first,
            child_final_run: last,
        },
        retry_state: Some(RetryState::MaximumAttemptsReached),
        cancellation_details: Some(payloads("cancel")),
    };
    check_child_prefix(start, &history, &state);
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::ChildResolved(request.clone())
        ),
        Err(Reject::StaleChildResult)
    );
    if !missing {
        let confirm = answer_child(&state, winner, Some(first));
        state = absorb(&mut history, confirm);
        check_child_prefix(start, &history, &state);
        let repeat = answer_child(&state, winner, Some(first));
        assert!(repeat.is_noop());
        assert_eq!(repeat.next_state, state);
    }
    let confirm = answer_child(&state, other, Some(RunId::new()));
    state = absorb(&mut history, confirm);
    check_child_prefix(start, &history, &state);
    if flush_first && !state.buffered_events.is_empty() {
        let flush = complete_started_wft_inline(&state, vec![]);
        state = absorb(&mut history, flush);
        check_child_prefix(start, &history, &state);
    }
    let mut wrong = metadata.clone();
    wrong.identity.child_final_run = RunId::new();
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(state.clone()),
            Command::ChildResolvedV2 {
                request: request.clone(),
                metadata: wrong
            }
        ),
        Err(Reject::StaleChildResult)
    );
    let result = Command::ChildResolvedV2 { request, metadata };
    let done = kernel()
        .apply(LoadedRun::Existing(state), result.clone())
        .unwrap();
    state = absorb(&mut history, done);
    assert_eq!(
        kernel().apply(LoadedRun::Existing(state.clone()), result),
        Err(Reject::StaleChildResult)
    );
    assert!(!state.children.contains_key(&winner));
    assert!(state.children[&other].child_run_id.is_some());
    check_child_prefix(start, &history, &state);
    if !state.buffered_events.is_empty() {
        let flush = complete_started_wft(&state, vec![], None, false).unwrap();
        state = absorb(&mut history, flush);
        check_child_prefix(start, &history, &state);
    }
    assert!(state.pending_workflow_task.is_some());
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskScheduled { .. }))
            .count(),
        history
            .iter()
            .filter(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskStarted { .. }))
            .count()
            + 1
    );
    let count = history
        .iter()
        .filter(|event| match &event.kind {
            HistoryEventKind::ChildWorkflowExecutionCompleted { child_run_id, .. }
            | HistoryEventKind::ChildWorkflowExecutionFailed { child_run_id, .. }
            | HistoryEventKind::ChildWorkflowExecutionCanceled { child_run_id, .. }
            | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { child_run_id, .. }
            | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { child_run_id, .. } => {
                *child_run_id == Some(last)
            }
            _ => false,
        })
        .count();
    assert_eq!(count, 1);
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]

    // Feature: v132-child-workflow-ids, Property 2
    // A copied prefix and any subset of its failures retain exactly the unanswered starts.
    #[test]
    fn pending_child_ids_survive_duplicate_starts_and_reset(
        starts in proptest::collection::vec(("[a-d]", 0usize..4), 1..12),
        repeat_policy in 0usize..4,
        reapplied in 0usize..13,
        reverse in proptest::bool::ANY, missing in proptest::bool::ANY,
        kind in 0usize..5, flush_first in proptest::bool::ANY,
    ) {
        let (start, mut history, state) = run_with_pending_child();
        let state = absorb(&mut history, start_pending_wft(state));
        let holder = state.children.values().next().unwrap();
        let policies = [
            WorkflowIdReusePolicy::AllowDuplicate,
            WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
            WorkflowIdReusePolicy::RejectDuplicate,
            WorkflowIdReusePolicy::TerminateIfRunning,
        ];
        let mut commands = Vec::new();
        let mut expected = state.children.clone();
        let mut dispatches = Vec::new();
        let mut failures = Vec::new();
        // Always include a collision across tasks, even when shrinking the generated batch.
        for (suffix, policy) in starts.into_iter().chain([("a".into(), repeat_policy)]) {
            let id = WorkflowId(format!("child-{suffix}"));
            let mut command = start_child(&id.0);
            let WorkflowCommand::StartChildWorkflow { namespace_id, reuse_policy, .. } = &mut command else {
                unreachable!()
            };
            *namespace_id = holder.namespace_id;
            *reuse_policy = policies[policy];
            commands.push(command);
            let initiated = state.last_event_id + 1 + commands.len() as i64;
            expected.insert(initiated, ChildWorkflowState {
                child_workflow_id: id.clone(), initiated_event_id: initiated, ..holder.clone()
            });
            dispatches.push((id.clone(), initiated));
            failures.push(HistoryEventKind::StartChildWorkflowExecutionFailed {
                child_workflow_id: id, initiated_event_id: initiated,
                namespace_id: holder.namespace_id, namespace: None,
                workflow_type: holder.workflow_type.clone(), cause: "WORKFLOW_ALREADY_EXISTS".into(),
            });
        }

        let ordinary = complete_started_wft(&state, commands.clone(), None, false).unwrap();
        assert_eq!(ordinary.next_state.children.len(), 1 + commands.len());
        let inline = complete_started_wft_inline(&state, commands.clone());
        for transition in [&ordinary, &inline] {
            assert_eq!(transition.next_state.status, ExecutionStatus::Running);
            assert_eq!(transition.next_state.children, expected);
            assert_eq!(initiated_ids(transition).len(), commands.len());
            for (index, command) in commands.iter().enumerate() {
                let event = &transition.history_events[index + 1];
                assert_eq!(event.event_id, state.last_event_id + 2 + index as i64);
                assert!(matches!((command, &event.kind),
                    (WorkflowCommand::StartChildWorkflow { child_workflow_id: id, .. },
                     HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { child_workflow_id, .. })
                        if id == child_workflow_id
                ));
            }
            let actual: Vec<_> = transition.dispatch_ops.iter().filter_map(|op| match op {
                DispatchOp::StartChildWorkflow { child_workflow_id, initiated_event_id, .. } =>
                    Some((child_workflow_id.clone(), *initiated_event_id)),
                DispatchOp::TerminateChild { .. } | DispatchOp::CancelChild { .. } =>
                    panic!("a second start must preserve the pending child"),
                _ => None,
            }).collect();
            assert_eq!(actual, dispatches);
        }
        child_answer_sequence(&start, history.clone(), ordinary.clone(), reverse, missing, kind, flush_first);
        child_answer_sequence(&start, history.clone(), inline.clone(), !reverse, !missing, kind, flush_first);
        assert!(child_failures(&ordinary).is_empty());
        assert!(ordinary.next_state.pending_workflow_task.is_none());
        assert!(inline.next_state.buffered_events.is_empty());
        let inline = absorb(&mut history, inline);
        let prefix = BasicKernel.replay_history_prefix(replay_context_from_start(&start), &history).unwrap();
        assert_eq!(prefix.children, expected);
        let count = reapplied.min(failures.len());
        let reset = reset_reapplying(&prefix, failures[..count].to_vec());
        assert_eq!(child_failures(&reset), failures[..count]);
        for (_, initiated) in &dispatches[..count] {
            expected.remove(initiated);
        }
        assert_eq!(reset.next_state.children, expected);
        assert!(matches!(reset.history_events[count + 1].kind, HistoryEventKind::WorkflowTaskScheduled { .. }));
        let closed = complete_started_wft(
            &inline, vec![WorkflowCommand::CompleteWorkflow { result: payloads("done") }], None, false
        ).unwrap();
        let closed = absorb(&mut history, closed);
        assert!(closed.children.is_empty());
        let rows = closed.closed_children_for_describe.as_ref().unwrap();
        assert_eq!(rows.len(), prefix.children.len());
        for (row, child) in rows.iter().zip(prefix.children.values()) {
            assert_eq!(row.initiated_event_id, child.initiated_event_id);
            assert_eq!(row.workflow_id, child.child_workflow_id);
            assert_eq!(row.workflow_type, child.workflow_type);
            assert_eq!(row.run_id, None);
            assert_eq!(row.parent_close_policy, child.parent_close_policy);
        }
        let replay = BasicKernel.replay_history_prefix(replay_context_from_start(&start), &history).unwrap();
        assert_eq!(closed.closed_children_for_describe, replay.closed_children_for_describe);
    }
}

#[test]
fn terminate_if_running_dispatches_a_separate_start() {
    let (_, mut history, state) = run_with_pending_child();
    let first = *state.children.keys().next().unwrap();
    let state = absorb(&mut history, start_pending_wft(state));
    let mut command = start_child("child-a");
    if let WorkflowCommand::StartChildWorkflow { reuse_policy, .. } = &mut command {
        *reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    }
    let transition = complete_started_wft(&state, vec![command], None, false).unwrap();
    assert_eq!(transition.next_state.children.len(), 2);
    let second = initiated_ids(&transition)[0];
    assert_eq!(dispatched_ids(&transition), [second]);
    assert!(child_failures(&transition).is_empty());
    let runs = [RunId::new(), RunId::new()];
    let confirmed = answer_child(&transition.next_state, first, Some(runs[0]));
    let confirmed = answer_child(&confirmed.next_state, second, Some(runs[1]));
    assert_eq!(
        confirmed.next_state.children[&first].child_run_id,
        Some(runs[0])
    );
    assert_eq!(
        confirmed.next_state.children[&second].child_run_id,
        Some(runs[1])
    );
}

#[test]
fn inline_task_buffers_only_delivered_child_answers() {
    let (start, mut history, state) = run_with_pending_child();
    let state = absorb(&mut history, start_pending_wft(state));
    let before = history.clone();
    let transition = complete_started_wft_inline(&state, vec![start_child("child-a")]);
    let id = initiated_ids(&transition)[0];
    assert!(transition.next_state.buffered_events.is_empty());
    assert_eq!(dispatched_ids(&transition), [id]);
    let state = absorb(&mut history, transition);
    let prefix = kernel()
        .replay_history_prefix(replay_context_from_start(&start), &history)
        .unwrap();
    let answer = answer_child(&state, id, None);
    assert!(answer.history_events.is_empty());
    assert_eq!(answer.next_state.buffered_events.len(), 1);
    let flush = complete_started_wft_inline(&answer.next_state, vec![]);
    let failure = child_failures(&flush);
    assert_eq!(failures_for(&flush, id), 1);
    assert!(matches!(
        flush.history_events.last().unwrap().kind,
        HistoryEventKind::WorkflowTaskStarted { .. }
    ));
    let state = absorb(&mut history, flush);
    assert!(state.buffered_events.is_empty());
    assert_eq!(
        reset_reapplying(&prefix, failure.clone())
            .next_state
            .children,
        state.children
    );
    let before = kernel()
        .replay_history_prefix(replay_context_from_start(&start), &before)
        .unwrap();
    assert_eq!(failures_for(&reset_reapplying(&before, failure), id), 0);
    assert!(child_failures(&complete_started_wft(&state, vec![], None, false).unwrap()).is_empty());
}

// A child's outcome that arrives while a task runs is buffered, and the child
// leaves the run at once, so the task may start its workflow ID again; the
// outcome is then written after that start. Replay keeps the new child
// pending, as the run does.
#[test]
fn replay_keeps_a_child_started_again_beside_its_holders_buffered_outcome() {
    let (start, mut history, state) = run_with_pending_child();
    let child_a = WorkflowId("child-a".into());
    let first = *state.children.keys().next().unwrap();
    let state = absorb(
        &mut history,
        kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                    child_workflow_id: child_a.clone(),
                    initiated_event_id: first,
                    result: ChildStartResult::Started {
                        child_run_id: RunId::new(),
                        workflow_type: WorkflowType("child-wf".into()),
                    },
                    now: now(),
                }),
            )
            .unwrap(),
    );
    let state = absorb(&mut history, start_pending_wft(state));
    let state = absorb(
        &mut history,
        kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::ChildResolved(ChildResolvedRequest {
                    resolved_run_id: None,
                    child_workflow_id: child_a.clone(),
                    resolution: ChildResolution::Completed {
                        result: payloads("done"),
                    },
                    now: now(),
                }),
            )
            .unwrap(),
    );
    assert!(state.children.is_empty());
    assert_eq!(state.buffered_events.len(), 1);

    let transition = complete_started_wft(
        &state,
        vec![start_child("child-a"), start_child("child-a")],
        None,
        false,
    )
    .unwrap();
    let initiated = initiated_ids(&transition);
    let state = absorb(&mut history, transition);
    assert_eq!(state.children.len(), 2);
    assert_eq!(
        state.children.keys().copied().collect::<Vec<_>>(),
        initiated
    );
    let replayed = kernel()
        .replay_history_prefix(replay_context_from_start(&start), &history)
        .unwrap();
    assert_eq!(replayed.children, state.children);
}

#[test]
fn child_start_confirmed_unknown_child() {
    let state = with_child(
        make_open_state(),
        "other",
        10,
        ParentClosePolicy::Terminate,
        false,
    );
    let id = WorkflowId("missing".into());
    let command = Command::ChildStartConfirmed(ChildStartConfirmedRequest {
        child_workflow_id: id.clone(),
        initiated_event_id: 10,
        result: ChildStartResult::Started {
            child_run_id: RunId::new(),
            workflow_type: WorkflowType("child-wf".into()),
        },
        now: now(),
    });
    assert_eq!(
        kernel().apply(LoadedRun::Existing(state), command),
        Err(Reject::UnknownChild(id))
    );
}

#[test]
fn child_resolved_unknown_child() {
    let state = with_child(
        make_open_state(),
        "other",
        10,
        ParentClosePolicy::Terminate,
        true,
    );
    let id = WorkflowId("missing".into());
    let command = Command::ChildResolved(ChildResolvedRequest {
        resolved_run_id: None,
        child_workflow_id: id.clone(),
        resolution: ChildResolution::Completed {
            result: payloads("done"),
        },
        now: now(),
    });
    assert_eq!(
        kernel().apply(LoadedRun::Existing(state), command),
        Err(Reject::UnknownChild(id))
    );
}

#[test]
fn child_workflow_full_lifecycle_e2e() {
    let id = WorkflowId("child-1".into());
    let run = RunId::new();
    let initiated = complete_started_wft(
        &make_open_state_with_started_wft(),
        vec![start_child(&id.0)],
        None,
        false,
    )
    .unwrap();
    let [initiation]: [i64; 1] = initiated_ids(&initiated).try_into().unwrap();
    let started = kernel()
        .apply(
            LoadedRun::Existing(initiated.next_state),
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: id.clone(),
                initiated_event_id: initiation,
                result: ChildStartResult::Started {
                    child_run_id: run,
                    workflow_type: WorkflowType("child-wf".into()),
                },
                now: now(),
            }),
        )
        .unwrap();
    let first = &started.history_events[0];
    assert!(matches!(
        &first.kind,
        HistoryEventKind::ChildWorkflowExecutionStarted {
            child_workflow_id, child_run_id, initiated_event_id, ..
        } if child_workflow_id == &id && *child_run_id == run && *initiated_event_id == initiation
    ));

    // Consume the task for Started so only the terminal event can wake the parent again.
    let task = start_pending_wft(started.next_state);
    let idle = complete_started_wft(&task.next_state, Vec::new(), None, false).unwrap();
    assert!(idle.next_state.pending_workflow_task.is_none());
    let resolved = resolve_child(idle.next_state);
    assert!(matches!(
        &resolved.history_events[0].kind,
        HistoryEventKind::ChildWorkflowExecutionCompleted {
            child_workflow_id, child_run_id, initiated_event_id, started_event_id, ..
        } if child_workflow_id == &id && *child_run_id == Some(run)
            && *initiated_event_id == initiation && *started_event_id == first.event_id
    ));
    assert!(matches!(
        resolved.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert!(resolved.next_state.children.is_empty());
    assert!(resolved.next_state.pending_workflow_task.is_some());
    assert_eq!(resolved.next_state.status, ExecutionStatus::Running);
}

#[test]
fn child_start_confirmed_started_no_wft() {
    let state = with_child(
        make_open_state(),
        "child-1",
        10,
        ParentClosePolicy::Terminate,
        false,
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: WorkflowId("child-1".into()),
                initiated_event_id: 10,
                result: ChildStartResult::Started {
                    child_run_id: RunId::new(),
                    workflow_type: WorkflowType("child-wf".into()),
                },
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::ChildWorkflowExecutionStarted { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert!(
        transition
            .next_state
            .children
            .get(&10)
            .unwrap()
            .child_run_id
            .is_some()
    );
}

#[test]
fn child_resolved_completed() {
    let state = with_child(
        make_open_state(),
        "child-1",
        10,
        ParentClosePolicy::Terminate,
        true,
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ChildResolved(ChildResolvedRequest {
                resolved_run_id: None,
                child_workflow_id: WorkflowId("child-1".into()),
                resolution: ChildResolution::Completed {
                    result: payloads("done"),
                },
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::ChildWorkflowExecutionCompleted { .. }
    ));
    assert!(!transition.next_state.children.contains_key(&10));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
}

#[test]
fn terminate_applies_parent_close_policy_to_started_children() {
    let state = with_child(
        make_open_state(),
        "child-1",
        10,
        ParentClosePolicy::Terminate,
        true,
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();

    assert!(transition.next_state.children.is_empty());
    assert!(transition.dispatch_ops.iter().any(|op| matches!(
        op,
        DispatchOp::TerminateChild {
            child_workflow_id,
            ..
        } if child_workflow_id == &WorkflowId("child-1".into())
    )));
}

#[test]
fn signal_external_workflow_happy_path() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                    target_workflow_id: WorkflowId("target".into()),
                    target_run_id: Some(RunId::new()),
                    signal_name: "sig".into(),
                    input: payloads("payload"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
    ));
    assert!(matches!(
        transition.dispatch_ops[0],
        DispatchOp::SignalExternalWorkflow { .. }
    ));
    assert_eq!(transition.next_state.pending_external_signals.len(), 1);
}

#[test]
fn external_signal_resolved_signaled_no_wft() {
    let state = with_pending_external_signal(make_open_state(), 10, "target");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ExternalSignalResolved(ExternalSignalResolvedRequest {
                target_namespace: None,
                initiated_event_id: 10,
                result: ExternalSignalResult::Signaled,
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }
    ));
    assert!(transition.next_state.pending_external_signals.is_empty());
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
}

#[test]
fn request_cancel_external_workflow_happy_path() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![WorkflowCommand::RequestCancelExternalWorkflowExecution {
                    reason: String::new(),
                    child_workflow_only: false,
                    target_namespace_id: state.namespace_id,
                    target_namespace: None,
                    target_workflow_id: WorkflowId("target".into()),
                    target_run_id: Some(RunId::new()),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated { .. }
    ));
    assert!(matches!(
        transition.dispatch_ops[0],
        DispatchOp::RequestCancelExternalWorkflow { .. }
    ));
    assert_eq!(transition.next_state.pending_external_cancels.len(), 1);
}

#[test]
fn external_cancel_resolved_success_no_wft() {
    let state = with_pending_external_cancel(make_open_state(), 10, "target");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ExternalCancelResolved(ExternalCancelResolvedRequest {
                target_namespace: None,
                initiated_event_id: 10,
                result: ExternalCancelResult::CancelRequested,
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. }
    ));
    assert!(transition.next_state.pending_external_cancels.is_empty());
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
}

#[test]
fn terminate_clears_pending_externals() {
    let state = with_pending_external_cancel(
        with_pending_external_signal(make_open_state(), 10, "target-sig"),
        11,
        "target-cancel",
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();

    assert!(transition.next_state.pending_external_signals.is_empty());
    assert!(transition.next_state.pending_external_cancels.is_empty());
    assert!(transition.dispatch_ops.iter().all(|op| !matches!(
        op,
        DispatchOp::SignalExternalWorkflow { .. }
            | DispatchOp::RequestCancelExternalWorkflow { .. }
    )));
}

// Feature: speculative-wft, Golden (a) / Property P1 — an update against a
// quiescent run (no pending WFT, no buffered events) schedules a SPECULATIVE
// task: NO events persist, `last_event_id` is untouched, ids are virtual
// (scheduled = last_event_id + 1), and the dispatch op is marked speculative
// (`AddWorkflowTaskScheduledEvent(false, SPECULATIVE)`,
// updateworkflow/api.go:182-197 + workflow_task_state_machine.go:306-407
// @ v1.32.0).
#[test]
fn update_with_no_pending_wft() {
    let state = make_open_state();
    let last_event_id = state.last_event_id;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Update(UpdateRequest {
                update_id: "update-1".into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context("update-req"),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap();

    assert_eq!(transition.request_dedupe_ops.len(), 1);
    assert!(transition.next_state.admitted_updates.contains("update-1"));
    assert!(transition.history_events.is_empty());
    assert_eq!(transition.next_state.last_event_id, last_event_id);
    let pending = transition
        .next_state
        .pending_workflow_task
        .as_ref()
        .expect("speculative task must be pending");
    assert_eq!(
        pending.task_type,
        tokeira_kernel::WorkflowTaskType::Speculative
    );
    assert_eq!(pending.attempt, 1);
    assert_eq!(pending.scheduled_event_id, last_event_id + 1);
    assert!(matches!(
        transition.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            speculative: true,
            ..
        }
    ));
}

#[test]
fn update_with_pending_wft() {
    let state = make_open_state_with_pending_wft();
    let pending = state.pending_workflow_task.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Update(UpdateRequest {
                update_id: "update-1".into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context("update-req"),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap();

    // No events emitted, no new WFT (one already pending).
    assert!(transition.history_events.is_empty());
    assert_eq!(transition.dispatch_ops.len(), 0);
    assert_eq!(transition.next_state.pending_workflow_task, pending);
    assert!(transition.next_state.admitted_updates.contains("update-1"));
}

#[test]
fn update_rejected_missing_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Absent,
            Command::Update(UpdateRequest {
                update_id: "update-1".into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context("missing"),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::MissingRun);
}

#[test]
fn update_rejected_closed_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_closed_state()),
            Command::Update(UpdateRequest {
                update_id: "update-1".into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context("closed"),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::RunClosed(ExecutionStatus::Completed));
}

#[test]
fn update_duplicate_update_id() {
    let state = with_pending_update(make_open_state(), "update-1");
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Update(UpdateRequest {
                update_id: "update-1".into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context("dup-update"),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::DuplicateUpdateId("update-1".into()));
}

#[test]
fn update_completed_happy_path() {
    let state = with_pending_update(make_open_state_with_started_wft(), "update-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![WorkflowCommand::UpdateCompleted {
                    update_id: "update-1".into(),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    // The kernel emits the current completed form (V3), which holds a
    // success or a failure; the earlier forms are decode-only.
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
            outcome: tokeira_kernel::UpdateEventOutcome::Success(..),
            ..
        }
    ));
    assert!(
        !transition
            .next_state
            .pending_updates
            .contains_key("update-1")
    );
}

#[test]
fn update_rejected_happy_path() {
    let state = with_pending_update(make_open_state_with_started_wft(), "update-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![WorkflowCommand::UpdateRejected {
                    update_id: "update-1".into(),
                    failure: payload("nope"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    // A rejection writes NO history event — v1.32.0's
    // RejectWorkflowExecutionUpdate is a documented no-op, and the Go SDK
    // panics TMPRL1100-nondeterministic replaying any rejection event.
    assert!(!transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionUpdateRejected { .. }
    )));
    assert!(
        !transition
            .next_state
            .pending_updates
            .contains_key("update-1")
    );
}

#[test]
fn update_completed_unknown_update() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![WorkflowCommand::UpdateCompleted {
                    update_id: "missing".into(),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownUpdate("missing".into()));
}

#[test]
fn update_rejected_unknown_update_is_tolerated() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![WorkflowCommand::UpdateRejected {
                    update_id: "missing".into(),
                    failure: payload("nope"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    // A rejection for an unknown/already-resolved update is a no-op:
    // v1.32.0 resurrects from the rejection's embedded request and resolves
    // without error (TryResurrect, registry.go:455-484) — observably
    // identical to ignoring it. Erroring here poisoned SDK retries that
    // re-send a rejection for an update the server already dropped.
    assert!(!transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionUpdateRejected { .. }
    )));
}

#[test]
fn protocol_message_accepted_body() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            "update-1".to_string(),
                            "handler".to_string(),
                            payloads("input"),
                        )),
                        update_id: "update-1".into(),
                        sequencing_event_id: 1,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
    ));
    assert!(
        transition
            .next_state
            .pending_updates
            .contains_key("update-1")
    );
}

#[test]
fn protocol_message_completed_body() {
    let state = with_pending_update(make_open_state_with_started_wft(), "update-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                    body: UpdateProtocolBody::Completed {
                        update_id: "update-1".into(),
                        result: payloads("done"),
                        failure: None,
                        identity: String::new(),
                        meta_update_id: Some("update-1".into()),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    // Completions emit the current completed form (V3), which holds a
    // success or a failure; the earlier forms are decode-only.
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
            outcome: tokeira_kernel::UpdateEventOutcome::Success(..),
            ..
        }
    ));
    assert!(
        !transition
            .next_state
            .pending_updates
            .contains_key("update-1")
    );
}

#[test]
fn protocol_message_rejected_body() {
    let mut state = make_open_state_with_started_wft();
    state.admitted_updates.insert("update-1".into());
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                        failure: payload("nope"),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    // A rejection writes NO history event — v1.32.0's
    // RejectWorkflowExecutionUpdate is a documented no-op, and the Go SDK
    // panics TMPRL1100-nondeterministic replaying any rejection event. The
    // update just leaves the admitted set (re-admittable).
    assert!(!transition.history_events.iter().any(|event| matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionUpdateRejected { .. }
    )));
    assert!(transition.next_state.pending_updates.is_empty());
    assert!(transition.next_state.admitted_updates.is_empty());
}

#[test]
fn terminate_clears_pending_updates() {
    let state = with_pending_update(make_open_state(), "update-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();
    assert!(transition.next_state.pending_updates.is_empty());
}

#[test]
fn complete_workflow_clears_pending_updates() {
    let state = with_pending_update(make_open_state_with_started_wft(), "update-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    assert!(transition.next_state.pending_updates.is_empty());
}

#[test]
fn record_marker_happy_path() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let details = BTreeMap::from([("side-effect".into(), payloads("value"))]);
    let header = Some(BTreeMap::from([("encoding".into(), payload("json"))]));
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![WorkflowCommand::RecordMarker {
                    marker_name: "marker".into(),
                    details: details.clone(),
                    failure: Some(payload("failure")),
                    header: header.clone(),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 2);
    assert!(matches!(
        &transition.history_events[1].kind,
        HistoryEventKind::MarkerRecorded {
            marker_name,
            details: event_details,
            failure: Some(_),
            header: event_header,
            ..
        } if marker_name == "marker" && event_details == &details && event_header == &header
    ));
    assert!(transition.next_state.is_open());
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.request_dedupe_ops.is_empty());
}

#[test]
fn record_marker_after_close_rejected() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                commands: vec![
                    WorkflowCommand::CompleteWorkflow {
                        result: payloads("done"),
                    },
                    WorkflowCommand::RecordMarker {
                        marker_name: "marker".into(),
                        details: BTreeMap::new(),
                        failure: None,
                        header: None,
                    },
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap_err();

    assert_eq!(reject, Reject::CommandsAfterClose { index: 1 });
}

#[test]
fn update_execution_options_happy_path() {
    let state = make_open_state();
    let req = UpdateExecutionOptionsRequest {
        versioning_override: VersioningOverrideChange::Set(VersioningOverride::AutoUpgrade),
        completion_callbacks: FieldChange::Set(vec![completion_callback()]),
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: Some("attached-1".into()),
        request: request_context("options-req"),
        now: now(),
        priority: FieldChange::Unchanged,
        completion_callback_limit: None,
    };
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateExecutionOptions(req.clone()),
        )
        .unwrap();
    let mut expected_callback = completion_callback();
    expected_callback.registration_time = Some(req.now);
    let expected_callbacks = vec![expected_callback];

    assert!(transition.request_dedupe_ops.is_empty());
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionOptionsUpdated {
            identity,
            versioning_override,
            completion_callbacks,
            attached_completion_callbacks,
            attached_links,
            attached_request_id,
            priority,
        } if identity == "tester"
            && versioning_override == &FieldChange::Set(VersioningOverride::AutoUpgrade)
            && completion_callbacks == &FieldChange::Set(expected_callbacks.clone())
            && attached_completion_callbacks == &req.attached_completion_callbacks
            && attached_links == &req.attached_links
            && attached_request_id == &req.attached_request_id
            && priority == &FieldChange::Unchanged
    ));
    assert_eq!(
        transition.next_state.versioning_override().cloned(),
        Some(VersioningOverride::AutoUpgrade)
    );
    assert_eq!(
        transition.next_state.completion_callbacks,
        expected_callbacks
    );
    // The attached request id authors this options-updated event and is recorded
    // in request_id_infos (UseExisting attach surfaces it on Describe, Req 5.3).
    let info = transition
        .next_state
        .request_id_infos
        .get("attached-1")
        .expect("attached request id recorded");
    assert_eq!(info.event_id, transition.next_state.last_event_id);
    assert_eq!(
        info.event_type,
        tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
    );
    assert!(!info.buffered);
    assert!(transition.dispatch_ops.is_empty());
    assert!(transition.next_state.is_open());
}

#[test]
fn update_execution_options_clear_versioning() {
    let state = with_execution_options(make_open_state());
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::Clear,
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                request: request_context("options-clear"),
                now: now(),
                priority: FieldChange::Unchanged,
                completion_callback_limit: None,
            }),
        )
        .unwrap();

    assert_eq!(transition.next_state.versioning_override().cloned(), None);
    assert_eq!(
        transition.next_state.completion_callbacks,
        vec![completion_callback()]
    );
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn routing_refresh_fences_only_waiting_activities_and_preserves_backoff() {
    let mut state = make_open_state_with_started_wft();
    let mut waiting = make_open_state_with_activity("waiting")
        .activities
        .remove("waiting")
        .unwrap();
    let retry_at = now() + Duration::seconds(20);
    waiting.attempt = 2;
    waiting.stamp = 4;
    waiting.scheduled_at = now() - Duration::seconds(10);
    waiting.current_attempt_scheduled_at = Some(retry_at);
    let mut started = waiting.clone();
    started.activity_id = "running".into();
    started.schedule_event_id = 6;
    started.started_at = Some(now());
    started.current_attempt_scheduled_at = Some(now());
    let mut paused = waiting.clone();
    paused.activity_id = "paused".into();
    paused.schedule_event_id = 5;
    paused.pause_info = Some(ActivityPauseInfo {
        pause_time: now(),
        identity: "operator".into(),
        reason: "maintenance".into(),
        rule_id: None,
    });
    for activity in [waiting.clone(), started.clone(), paused] {
        state
            .activities
            .insert(activity.activity_id.clone(), activity);
    }
    let target = WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: "b1".into(),
    };
    state.set_versioning_override(Some(VersioningOverride::Pinned {
        version: target.clone(),
    }));
    let update = UpdateExecutionOptionsRequest {
        versioning_override: VersioningOverrideChange::Set(VersioningOverride::OneTime {
            target: target.clone(),
        }),
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: vec![],
        attached_links: vec![],
        attached_request_id: None,
        request: request_context("move"),
        now: now(),
        priority: FieldChange::Unchanged,
        completion_callback_limit: None,
    };
    let options = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateExecutionOptions(update.clone()),
        )
        .unwrap();
    let check = |transition: &Transition, stamp, eligible| {
        let activities = &transition.next_state.activities;
        assert_eq!(activities["running"], started);
        assert_eq!(activities["paused"].stamp, stamp);
        assert_eq!(activities["waiting"].stamp, stamp);
        assert_eq!(activities["waiting"].scheduled_at, waiting.scheduled_at);
        assert_eq!(
            activities["waiting"].current_attempt_scheduled_at,
            Some(eligible)
        );
        assert_eq!(transition.activity_ops.len(), 2);
        let mut offers = transition.dispatch_ops.iter().filter_map(|op| match op {
            DispatchOp::EnqueueActivityTask {
                activity_id,
                stamp,
                attempt,
                dispatch_at,
                ..
            } => Some((activity_id.as_str(), *stamp, *attempt, *dispatch_at)),
            _ => None,
        });
        assert_eq!(offers.next(), Some(("waiting", stamp, 2, eligible)));
        assert_eq!(offers.next(), None);
    };
    check(&options, 5, retry_at);
    let noop = kernel()
        .apply(
            LoadedRun::Existing(options.next_state.clone()),
            Command::UpdateExecutionOptions(update.clone()),
        )
        .unwrap();
    assert!(noop.is_noop());
    let mut priority = update;
    priority.versioning_override = VersioningOverrideChange::Unchanged;
    priority.priority = FieldChange::Set(tokeira_kernel::PriorityPatch {
        priority_key: Some(1),
        ..Default::default()
    });
    let updated = kernel()
        .apply(
            LoadedRun::Existing(options.next_state),
            Command::UpdateExecutionOptions(priority),
        )
        .unwrap();
    check(&updated, 6, retry_at);
    let mut request = speculative_completion_request(&updated.next_state, vec![]);
    request.deployment_version = Some(target);
    request.versioning_behavior = VersioningBehavior::AutoUpgrade;
    request.now += Duration::seconds(3);
    let completed = kernel()
        .apply(
            LoadedRun::Existing(updated.next_state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    check(&completed, 7, retry_at + Duration::seconds(3));
}

// The transition itself is absent from history. The completion on b2 must
// reissue the same activity during live execution and history reconstruction.
// service/history/workflow/workflow_task_state_machine.go:1341-1355,1391-1405 @ v1.32.0
#[test]
fn completing_on_the_new_build_refreshes_waiting_activities_once_live_and_on_replay() {
    let version = |build: &str| WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: build.into(),
    };
    let start = make_start_request();
    let context = replay_context_from_start(&start);
    let initial = kernel()
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    let first = start_pending_task(initial.next_state);
    let mut schedule = speculative_completion_request(
        &first.next_state,
        vec![eager_command("waiting", false, false, false)],
    );
    schedule.deployment_version = Some(version("b1"));
    schedule.versioning_behavior = VersioningBehavior::AutoUpgrade;
    let scheduled = kernel()
        .apply(
            LoadedRun::Existing(first.next_state),
            Command::WorkflowTaskCompleted(schedule),
        )
        .unwrap();
    let stamp = scheduled.next_state.activities["waiting"].stamp;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(scheduled.next_state),
            Command::StartDeploymentTransition(tokeira_kernel::StartDeploymentTransitionRequest {
                target: VersionTarget::Deployment(version("b2")),
                revision_number: 2,
                now: now(),
            }),
        )
        .unwrap();
    let second = start_pending_task(transition.next_state);
    let mut request = speculative_completion_request(&second.next_state, vec![]);
    request.deployment_version = Some(version("b2"));
    request.versioning_behavior = VersioningBehavior::AutoUpgrade;
    let completed = kernel()
        .apply(
            LoadedRun::Existing(second.next_state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    let history = [
        initial.history_events,
        first.history_events,
        scheduled.history_events,
        transition.history_events,
        second.history_events,
        completed.history_events,
    ]
    .concat();
    let replayed = kernel().replay_history_prefix(context, &history).unwrap();
    for state in [&completed.next_state, &replayed] {
        assert_eq!(state.effective_deployment(), Some(&version("b2")));
        assert!(
            state
                .versioning_info
                .as_ref()
                .unwrap()
                .version_transition
                .is_none()
        );
        assert_eq!(state.activities["waiting"].stamp, stamp + 1);
    }
    assert_eq!(completed.activity_ops.len(), 1);
    assert!(matches!(
        completed.dispatch_ops.as_slice(),
        [DispatchOp::EnqueueActivityTask { activity_id, stamp: offered, .. }]
            if activity_id == "waiting" && *offered == stamp + 1
    ));
}

#[test]
fn unversioned_transition_reissues_waiting_activities_once_live_and_on_replay() {
    let start = make_start_request();
    let context = replay_context_from_start(&start);
    let initial = kernel()
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    let first = start_pending_task(initial.next_state);
    let mut schedule = speculative_completion_request(
        &first.next_state,
        vec![eager_command("waiting", false, false, false)],
    );
    schedule.deployment_version = Some(WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: "v1".into(),
    });
    schedule.versioning_behavior = VersioningBehavior::AutoUpgrade;
    schedule.force_new_workflow_task = true;
    let scheduled = kernel()
        .apply(
            LoadedRun::Existing(first.next_state),
            Command::WorkflowTaskCompleted(schedule),
        )
        .unwrap();
    let stamp = scheduled.next_state.activities["waiting"].stamp;
    let second =
        start_pending_task_with_transition(scheduled.next_state, Some(VersionTarget::Unversioned));
    assert_eq!(second.next_state.effective_deployment(), None);
    assert_eq!(
        second.next_state.effective_behavior(),
        VersioningBehavior::AutoUpgrade
    );
    let info = second.next_state.versioning_info.as_ref().unwrap();
    assert_eq!(info.version_transition, Some(VersionTarget::Unversioned));
    assert_eq!(info.deployment_version.as_ref().unwrap().build_id, "v1");
    let request = speculative_completion_request(&second.next_state, vec![]);
    let completed = kernel()
        .apply(
            LoadedRun::Existing(second.next_state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    let history = [
        initial.history_events,
        first.history_events,
        scheduled.history_events,
        second.history_events,
        completed.history_events,
    ]
    .concat();
    let replay = kernel().replay_history_prefix(context, &history).unwrap();
    assert_eq!(completed.next_state.versioning_info, replay.versioning_info);
    for state in [&completed.next_state, &replay] {
        assert_eq!(state.effective_behavior(), VersioningBehavior::Unspecified);
        assert_eq!(state.effective_deployment(), None);
        assert!(state.versioning_info.as_ref().is_none_or(
            |info| info.deployment_version.is_none() && info.version_transition.is_none()
        ));
        assert_eq!(state.activities["waiting"].stamp, stamp + 1);
    }
    assert!(matches!(completed.dispatch_ops.as_slice(),
        [DispatchOp::EnqueueActivityTask { activity_id, stamp: offered, .. }]
        if activity_id == "waiting" && *offered == stamp + 1));
}

#[test]
fn only_completing_the_transition_reissues_waiting_activities_on_the_original_build() {
    let version = |build: &str| WorkerDeploymentVersionRef {
        deployment_name: "d".into(),
        build_id: build.into(),
    };
    for returns in [false, true] {
        let mut state = make_open_state_with_started_wft();
        state.activities = make_open_state_with_activity("waiting").activities;
        let stamp = state.activities["waiting"].stamp;
        state.versioning_info = Some(WorkflowVersioningInfo {
            deployment_version: Some(version("b1")),
            behavior: VersioningBehavior::AutoUpgrade,
            ..Default::default()
        });
        state
            .start_version_transition(VersionTarget::Deployment(version("b2")), 2)
            .unwrap();
        if returns {
            state
                .start_version_transition(VersionTarget::Deployment(version("b1")), 3)
                .unwrap();
        }
        let mut request = speculative_completion_request(&state, vec![]);
        request.deployment_version = Some(version("b1"));
        request.versioning_behavior = VersioningBehavior::AutoUpgrade;
        let completed = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        let next = &completed.next_state;
        assert_eq!(
            next.versioning_info.as_ref().unwrap().version_transition,
            (!returns).then(|| VersionTarget::Deployment(version("b2")))
        );
        assert_eq!(
            next.activities["waiting"].stamp,
            if returns { stamp + 1 } else { stamp }
        );
        assert_eq!(completed.activity_ops.len(), usize::from(returns));
        let offers: Vec<_> = completed
            .dispatch_ops
            .iter()
            .filter_map(|op| match op {
                DispatchOp::EnqueueActivityTask {
                    activity_id, stamp, ..
                } => Some((activity_id.as_str(), *stamp)),
                _ => None,
            })
            .collect();
        assert_eq!(
            offers,
            if returns {
                vec![("waiting", stamp + 1)]
            } else {
                vec![]
            }
        );
    }
}

#[test]
fn override_reschedules_only_an_unstarted_task_on_an_effective_change() {
    for started in [false, true] {
        for transitioning in [false, true] {
            let mut state = if started {
                make_open_state_with_started_wft()
            } else {
                make_open_state_with_pending_wft()
            };
            let version = |build: &str| WorkerDeploymentVersionRef {
                deployment_name: "d".into(),
                build_id: build.into(),
            };
            state.versioning_info = Some(WorkflowVersioningInfo {
                version_transition: transitioning.then(|| VersionTarget::Deployment(version("b2"))),
                ..Default::default()
            });
            state.sticky = Some(StickyAffinity {
                sticky_queue: tokeira_types::TaskQueueName("cache".into()),
                schedule_to_start_timeout: time::Duration::seconds(10),
                worker_identity: WorkerIdentity("worker".into()),
            });
            let pending = state.pending_workflow_task.as_mut().unwrap();
            pending.schedule_to_start_deadline = Some(now() + time::Duration::seconds(10));
            let pending = pending.clone();
            let transition = kernel()
                .apply(
                    LoadedRun::Existing(state.clone()),
                    Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                        versioning_override: VersioningOverrideChange::Set(
                            VersioningOverride::OneTime {
                                target: version("b1"),
                            },
                        ),
                        completion_callbacks: FieldChange::Unchanged,
                        attached_completion_callbacks: vec![],
                        attached_links: vec![],
                        attached_request_id: None,
                        request: request_context("move"),
                        now: now(),
                        priority: FieldChange::Unchanged,
                        completion_callback_limit: None,
                    }),
                )
                .unwrap();
            let next = &transition.next_state;
            assert_eq!(next.sticky.is_some(), transitioning);
            assert_eq!(
                next.effective_deployment(),
                Some(&version(if transitioning { "b2" } else { "b1" }))
            );
            let task = next.pending_workflow_task.as_ref().unwrap();
            if started || transitioning {
                assert_eq!(task, &pending);
                assert!(transition.dispatch_ops.is_empty());
            } else {
                assert_ne!(task.logical_seq, pending.logical_seq);
                assert_eq!(task.scheduled_event_id, pending.scheduled_event_id);
                assert_eq!(task.schedule_to_start_deadline, None);
                assert_eq!(next.wft_stamp, state.wft_stamp + 1);
                assert!(
                    matches!(transition.dispatch_ops.as_slice(), [DispatchOp::EnqueueWorkflowTask {
                    logical_seq, queue, sticky_preferred: None, ..
                }] if *logical_seq == task.logical_seq && queue.task_queue == state.task_queue)
                );
            }
        }
    }
}

#[test]
fn update_execution_options_resolves_implied_pin_in_authoritative_state() {
    let version = WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: "build-a".into(),
    };
    let mut state = make_open_state();
    state.versioning_info = Some(WorkflowVersioningInfo {
        behavior: VersioningBehavior::Pinned,
        deployment_version: Some(version.clone()),
        ..WorkflowVersioningInfo::default()
    });

    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::SetImpliedPinned,
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                request: request_context("options-implied"),
                now: now(),
                priority: FieldChange::Unchanged,
                completion_callback_limit: None,
            }),
        )
        .unwrap();

    let expected = VersioningOverride::Pinned {
        version: version.clone(),
    };
    assert_eq!(transition.next_state.versioning_override(), Some(&expected));
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::WorkflowExecutionOptionsUpdated {
            versioning_override: FieldChange::Set(actual),
            ..
        } if actual == &expected
    ));
}

#[test]
fn update_execution_options_rejects_implied_pin_before_run_is_pinned() {
    let mut state = make_open_state();
    state.versioning_info = Some(WorkflowVersioningInfo {
        behavior: VersioningBehavior::AutoUpgrade,
        ..WorkflowVersioningInfo::default()
    });
    let before = state.clone();

    let command = Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
        versioning_override: VersioningOverrideChange::SetImpliedPinned,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        request: request_context("options-implied-error"),
        now: now(),
        priority: FieldChange::Unchanged,
        completion_callback_limit: None,
    });
    let reject = kernel()
        .apply(LoadedRun::Existing(state), command.clone())
        .unwrap_err();

    assert_eq!(
        reject,
        Reject::InvalidVersioningOverride(format!(
            "must specify a specific pinned override version because workflow with id {} has behavior AutoUpgrade and is not yet pinned to any version",
            before.workflow_id.0
        ))
    );
    let mut pinned = before;
    pinned.versioning_info.as_mut().unwrap().behavior = VersioningBehavior::Pinned;
    let error = kernel()
        .apply(LoadedRun::Existing(pinned), command)
        .unwrap_err();
    assert_eq!(error, Reject::MissingPinnedVersion);
    assert_eq!(
        error.to_string(),
        "must provide version if override is pinned."
    );
}

#[test]
fn update_execution_options_equal_value_is_an_explicit_noop() {
    let state = with_execution_options(make_open_state());
    let before = state.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::Set(VersioningOverride::AutoUpgrade),
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                request: request_context("options-same"),
                now: now(),
                priority: FieldChange::Unchanged,
                completion_callback_limit: None,
            }),
        )
        .unwrap();

    assert!(transition.is_noop());
    assert_eq!(transition.next_state, before);
}

/// `proto.Equal`, with which v1.32.0 looks for a change, finds two weights that are not a
/// number equal (service/history/api/updateworkflowoptions/api.go:158 @ v1.32.0).
#[test]
fn an_update_to_the_same_weight_that_is_no_number_changes_nothing() {
    let mut state = make_open_state();
    let priority = Priority {
        priority_key: 2,
        fairness_key: "tenant".into(),
        fairness_weight: f32::NAN,
    };
    state.priority = Some(priority.clone());
    let mut update = options_update(VersioningOverrideChange::Unchanged, None);
    let Command::UpdateExecutionOptions(request) = &mut update else {
        unreachable!("an options update")
    };
    request.priority = FieldChange::Set(PriorityPatch::from(priority.clone()));
    let transition = kernel().apply(LoadedRun::Existing(state), update).unwrap();
    assert!(transition.is_noop());

    for other in [
        Priority {
            fairness_weight: 1.0,
            ..priority.clone()
        },
        Priority {
            fairness_key: "other".into(),
            ..priority.clone()
        },
        Priority {
            priority_key: 3,
            ..priority.clone()
        },
    ] {
        assert_ne!(priority, other);
        assert_ne!(other, priority);
    }
}

fn options_update(
    versioning_override: VersioningOverrideChange,
    priority_key: Option<i32>,
) -> Command {
    Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
        versioning_override,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        request: request_context("options"),
        now: now(),
        priority: priority_key.map_or(FieldChange::Unchanged, |key| {
            FieldChange::Set(PriorityPatch {
                priority_key: Some(key),
                ..PriorityPatch::default()
            })
        }),
        completion_callback_limit: None,
    })
}

fn build_of_deployment(build_id: &str) -> WorkerDeploymentVersionRef {
    WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: build_id.into(),
    }
}

/// The event of each update names the override and the priority that apply after it, and
/// replay of those events gives the live run's options
/// (service/history/api/updateworkflowoptions/api.go:163-167 @ v1.32.0).
#[test]
fn an_options_event_names_both_options_and_replay_keeps_them() {
    let pinned = VersioningOverride::Pinned {
        version: build_of_deployment("b1"),
    };
    let priority = |priority_key| tokeira_kernel::Priority {
        priority_key,
        fairness_key: String::new(),
        fairness_weight: 0.0,
    };
    let start = make_start_request();
    let started = kernel()
        .apply(LoadedRun::Absent, Command::Start(start.clone()))
        .unwrap();
    let mut history = started.history_events.to_vec();
    let mut state = started.next_state;
    for (update, named_override, named_priority) in [
        // No override to name, so the event says that there is none.
        (
            options_update(VersioningOverrideChange::Unchanged, Some(2)),
            FieldChange::Clear,
            FieldChange::Set(priority(2)),
        ),
        (
            options_update(VersioningOverrideChange::Set(pinned.clone()), None),
            FieldChange::Set(pinned.clone()),
            FieldChange::Set(priority(2)),
        ),
        (
            options_update(VersioningOverrideChange::Unchanged, Some(3)),
            FieldChange::Set(pinned.clone()),
            FieldChange::Set(priority(3)),
        ),
        (
            options_update(VersioningOverrideChange::SetAndRecord(pinned.clone()), None),
            FieldChange::Set(pinned.clone()),
            FieldChange::Set(priority(3)),
        ),
        (
            options_update(VersioningOverrideChange::Clear, None),
            FieldChange::Clear,
            FieldChange::Set(priority(3)),
        ),
    ] {
        let updated = kernel()
            .apply(LoadedRun::Existing(state), update.clone())
            .unwrap();
        let [event] = updated.history_events.as_slice() else {
            panic!("{update:?} writes one event: {:?}", updated.history_events);
        };
        let HistoryEventKind::WorkflowExecutionOptionsUpdated {
            versioning_override,
            priority,
            ..
        } = &event.kind
        else {
            panic!("{update:?} wrote {:?}", event.kind);
        };
        assert_eq!(versioning_override, &named_override, "{update:?}");
        assert_eq!(priority, &named_priority, "{update:?}");
        history.extend(updated.history_events.iter().cloned());
        state = updated.next_state;

        let replayed = kernel()
            .replay_history_prefix(replay_context_from_start(&start), &history)
            .unwrap();
        assert_eq!(replayed.versioning_info, state.versioning_info);
        assert_eq!(
            replayed.worker_deployment_name,
            state.worker_deployment_name
        );
        assert_eq!(replayed.priority, state.priority);
    }
}

/// A start gives its waiting task an exact route. An event that names the run's own
/// override again leaves that route, and a move to the same build releases it.
#[test]
fn naming_an_equal_override_keeps_the_route_of_the_start() {
    let pinned = VersioningOverride::Pinned {
        version: build_of_deployment("b1"),
    };
    let routed = |override_: Option<VersioningOverride>| {
        let mut state = make_open_state_with_pending_wft();
        state.set_versioning_override(override_);
        state.deployment = Some(tokeira_types::DeploymentId("deployment".into()));
        state.build_id = Some(tokeira_types::BuildId("b1".into()));
        state
    };
    for (state, update, delivered) in [
        (
            routed(Some(pinned.clone())),
            options_update(VersioningOverrideChange::Unchanged, Some(2)),
            true,
        ),
        (
            routed(None),
            options_update(VersioningOverrideChange::Unchanged, Some(2)),
            true,
        ),
        (
            routed(Some(pinned.clone())),
            options_update(VersioningOverrideChange::SetAndRecord(pinned.clone()), None),
            false,
        ),
    ] {
        let updated = kernel()
            .apply(LoadedRun::Existing(state.clone()), update.clone())
            .unwrap();
        assert_eq!(updated.history_events.len(), 1, "{update:?}");
        assert_eq!(updated.next_state.deployment, state.deployment);
        assert_eq!(updated.next_state.build_id, state.build_id);
        assert_eq!(
            updated.dispatch_ops.len(),
            usize::from(delivered),
            "{update:?}"
        );
        for op in &updated.dispatch_ops {
            let DispatchOp::EnqueueWorkflowTask { queue, .. } = op else {
                panic!("{update:?} dispatched {op:?}");
            };
            assert_eq!(queue.deployment, state.deployment, "{update:?}");
            assert_eq!(queue.build_id, state.build_id, "{update:?}");
        }
    }

    let moved = kernel()
        .apply(
            LoadedRun::Existing(routed(Some(pinned))),
            options_update(
                VersioningOverrideChange::Set(VersioningOverride::OneTime {
                    target: build_of_deployment("b1"),
                }),
                None,
            ),
        )
        .unwrap();
    assert_eq!(moved.next_state.deployment, None);
    assert_eq!(moved.next_state.build_id, None);
}

/// The new run takes the options of each update that the reset brings, the priority too,
/// in request order (service/history/ndc/workflow_resetter.go:1380-1406 @ v1.32.0).
#[test]
fn a_reset_applies_every_option_that_it_brings() {
    let state = make_open_state_with_started_wft();
    let options = |versioning_override, priority_key| tokeira_kernel::PostResetOptions {
        versioning_override,
        priority: FieldChange::Set(PriorityPatch {
            priority_key: Some(priority_key),
            ..PriorityPatch::default()
        }),
    };
    let mut request = make_reset_request();
    request.fork_event_id = state.last_event_id + 1;
    request.new_run_id = state.run_id;
    request.post_reset_options = vec![
        options(VersioningOverrideChange::Unchanged, 2),
        options(
            VersioningOverrideChange::Set(VersioningOverride::AutoUpgrade),
            3,
        ),
    ];
    let reset = BasicKernel
        .prepare_reset_fork(
            state,
            tokeira_kernel::ResetFork {
                base_run_id: RunId::new(),
                request,
                reapply: Vec::new(),
                workflow_task_failure: payload("fork"),
                activity_failures: Default::default(),
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            },
        )
        .unwrap();
    let named = reset
        .history_events
        .iter()
        .filter_map(|event| match &event.kind {
            HistoryEventKind::WorkflowExecutionOptionsUpdated {
                versioning_override,
                priority: FieldChange::Set(priority),
                ..
            } => Some((versioning_override.clone(), priority.priority_key)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        named,
        [
            (FieldChange::Clear, 2),
            (FieldChange::Set(VersioningOverride::AutoUpgrade), 3),
        ]
    );
    assert_eq!(
        reset
            .next_state
            .priority
            .map(|priority| priority.priority_key),
        Some(3)
    );
    assert_eq!(
        reset
            .next_state
            .versioning_info
            .unwrap()
            .versioning_override,
        Some(VersioningOverride::AutoUpgrade)
    );
}

#[test]
fn update_execution_options_missing_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Absent,
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::Unchanged,
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                request: request_context("options-missing"),
                now: now(),
                priority: FieldChange::Unchanged,
                completion_callback_limit: None,
            }),
        )
        .unwrap_err();

    assert_eq!(reject, Reject::MissingRun);
}

#[test]
fn update_execution_options_closed_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_closed_state()),
            Command::UpdateExecutionOptions(UpdateExecutionOptionsRequest {
                versioning_override: VersioningOverrideChange::Unchanged,
                completion_callbacks: FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                request: request_context("options-closed"),
                now: now(),
                priority: FieldChange::Unchanged,
                completion_callback_limit: None,
            }),
        )
        .unwrap_err();

    assert_eq!(reject, Reject::RunClosed(ExecutionStatus::Completed));
}

#[test]
fn close_preserves_execution_options() {
    let state = with_execution_options(make_open_state());
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();

    assert_eq!(
        transition.next_state.versioning_override().cloned(),
        Some(VersioningOverride::AutoUpgrade)
    );
    let mut scheduled_callback = completion_callback();
    scheduled_callback.state = CallbackState::Scheduled;
    assert_eq!(
        transition.next_state.completion_callbacks,
        vec![scheduled_callback]
    );
    assert_eq!(
        transition
            .dispatch_ops
            .iter()
            .filter(|op| matches!(op, DispatchOp::DispatchCompletionCallback { .. }))
            .count(),
        1
    );
}

// ---- nexus-async-completion Wave 1: completion-callback outcome + lifecycle ----

/// An open run with a started WFT and a single Standby `WorkflowClosed` Nexus
/// completion callback, ready to be driven to a terminal state.
fn make_started_wft_with_standby_callback() -> WorkflowState {
    let mut state = make_open_state_with_started_wft();
    // These callback goldens exercise terminal close outcomes. The common
    // fixture carries a retry policy, which correctly turns a failure into an
    // in-progress continuation and therefore must not fire WorkflowClosed.
    state.retry_policy = None;
    state.completion_callbacks = vec![completion_callback()];
    state
}

/// Token matching `make_open_state_with_started_wft`'s pending WFT.
fn started_wft_token(state: &WorkflowState) -> WorkflowTaskToken {
    WorkflowTaskToken {
        run_key: state.run_key,
        logical_seq: LogicalTaskSeq(3),
        started_event_id: 9,
        attempt: 1,
        shard_epoch: ShardEpoch::ZERO,
    }
}

/// Drive `state` to close by completing its started WFT with `commands`.
fn close_via_wft(state: WorkflowState, commands: Vec<WorkflowCommand>) -> Transition {
    let token = started_wft_token(&state);
    kernel()
        .apply(
            LoadedRun::Existing(state),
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
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap()
}

/// Extract the single `DispatchCompletionCallback` outcome from a transition,
/// asserting exactly one callback was dispatched.
fn single_dispatched_outcome(transition: &Transition) -> CallbackCompletionOutcome {
    let mut dispatched = transition.dispatch_ops.iter().filter_map(|op| match op {
        DispatchOp::DispatchCompletionCallback { outcome, .. } => Some(outcome.clone()),
        _ => None,
    });
    let outcome = dispatched
        .next()
        .expect("a completion callback was dispatched on close");
    assert!(
        dispatched.next().is_none(),
        "exactly one completion callback dispatched"
    );
    outcome
}

#[test]
fn dispatch_completion_callback_outcome_completed() {
    let transition = close_via_wft(
        make_started_wft_with_standby_callback(),
        vec![WorkflowCommand::CompleteWorkflow {
            result: payloads("done"),
        }],
    );
    assert_eq!(
        single_dispatched_outcome(&transition),
        CallbackCompletionOutcome::Success {
            result: Some(payload("done")),
        }
    );
}

#[test]
fn dispatch_completion_callback_outcome_failed() {
    let transition = close_via_wft(
        make_started_wft_with_standby_callback(),
        vec![WorkflowCommand::FailWorkflow {
            failure: payload("nope"),
        }],
    );
    assert_eq!(
        single_dispatched_outcome(&transition),
        CallbackCompletionOutcome::Failed {
            failure: payload("nope"),
        }
    );
}

#[test]
fn dispatch_completion_callback_outcome_canceled() {
    let transition = close_via_wft(
        make_started_wft_with_standby_callback(),
        vec![WorkflowCommand::CancelWorkflow { details: None }],
    );
    assert_eq!(
        single_dispatched_outcome(&transition),
        CallbackCompletionOutcome::Canceled { details: None }
    );
}

#[test]
fn continued_as_new_preserves_completion_callback_in_standby() {
    let WorkflowCommand::ContinueAsNew { .. } = make_continue_as_new_command() else {
        unreachable!("make_continue_as_new_command builds a ContinueAsNew command");
    };
    let transition = close_via_wft(
        make_started_wft_with_standby_callback(),
        vec![make_continue_as_new_command()],
    );
    assert!(
        !transition
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::DispatchCompletionCallback { .. }))
    );
    assert_eq!(
        transition.next_state.completion_callbacks[0].state,
        CallbackState::Standby
    );
}

#[test]
fn dispatch_completion_callback_outcome_terminated() {
    let mut state = make_open_state();
    state.completion_callbacks = vec![completion_callback()];
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();
    assert_eq!(
        single_dispatched_outcome(&transition),
        CallbackCompletionOutcome::Terminated
    );
}

#[test]
fn dispatch_completion_callback_outcome_timed_out() {
    let mut state = make_open_state();
    state.completion_callbacks = vec![completion_callback()];
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
                timeout_type: WorkflowTimeoutType::RunTimeout,
                retry_state: RetryState::Timeout,
                new_execution_run_id: None,
                now: now(),
            }),
        )
        .unwrap();
    assert_eq!(
        single_dispatched_outcome(&transition),
        CallbackCompletionOutcome::TimedOut
    );
}

/// A closed run carrying a single `Scheduled` completion callback — the state a
/// `CompletionCallbackAttempted` command targets (callbacks fire post-close).
fn make_closed_state_with_scheduled_callback() -> WorkflowState {
    let mut state = make_open_state();
    state.status = ExecutionStatus::Completed;
    state.closed_at = Some(now());
    let mut callback = completion_callback();
    callback.state = CallbackState::Scheduled;
    callback.registration_time = Some(now());
    state.completion_callbacks = vec![callback];
    state
}

fn attempt(outcome: CallbackAttemptOutcome) -> Command {
    Command::CompletionCallbackAttempted(CompletionCallbackAttemptedRequest {
        callback_index: 0,
        outcome,
        now: now(),
    })
}

#[test]
fn completion_callback_attempted_succeeded_is_terminal() {
    let state = make_closed_state_with_scheduled_callback();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            attempt(CallbackAttemptOutcome::Succeeded),
        )
        .unwrap();

    let callback = &transition.next_state.completion_callbacks[0];
    assert_eq!(callback.state, CallbackState::Succeeded);
    assert_eq!(callback.attempt, 1);
    assert_eq!(callback.last_attempt_complete_time, Some(now()));
    assert_eq!(callback.next_attempt_at, None);
    assert_eq!(callback.last_attempt_failure, None);
    // No history event and no dispatch op: callback lifecycle is mutable state only.
    assert!(transition.history_events.is_empty());
    assert!(transition.dispatch_ops.is_empty());
    // The state-only commit still fences via transition_seq.
    assert_eq!(transition.expected_seq, state.transition_seq);
    assert_eq!(
        transition.next_state.transition_seq,
        state.transition_seq.next()
    );
}

#[test]
fn completion_callback_attempted_retryable_backs_off() {
    let state = make_closed_state_with_scheduled_callback();
    let retry_at = now() + Duration::seconds(1);
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            attempt(CallbackAttemptOutcome::RetryableFailure {
                failure: payload("503"),
                next_attempt_at: retry_at,
            }),
        )
        .unwrap();

    let callback = &transition.next_state.completion_callbacks[0];
    assert_eq!(callback.state, CallbackState::BackingOff);
    assert_eq!(callback.attempt, 1);
    assert_eq!(callback.last_attempt_complete_time, Some(now()));
    assert_eq!(callback.next_attempt_at, Some(retry_at));
    assert_eq!(callback.last_attempt_failure, Some(payload("503")));
    assert!(transition.history_events.is_empty());
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn completion_callback_attempted_non_retryable_is_terminal() {
    let state = make_closed_state_with_scheduled_callback();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            attempt(CallbackAttemptOutcome::NonRetryableFailure {
                failure: payload("400"),
            }),
        )
        .unwrap();

    let callback = &transition.next_state.completion_callbacks[0];
    assert_eq!(callback.state, CallbackState::Failed);
    assert_eq!(callback.attempt, 1);
    assert_eq!(callback.last_attempt_complete_time, Some(now()));
    assert_eq!(callback.next_attempt_at, None);
    assert_eq!(callback.last_attempt_failure, Some(payload("400")));
    assert!(transition.history_events.is_empty());
    assert!(transition.dispatch_ops.is_empty());
}

#[test]
fn completion_callback_attempted_rejects_out_of_range_index() {
    let state = make_closed_state_with_scheduled_callback();
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::CompletionCallbackAttempted(CompletionCallbackAttemptedRequest {
                callback_index: 7,
                outcome: CallbackAttemptOutcome::Succeeded,
                now: now(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownCompletionCallback(7));
}

#[test]
fn completion_callback_attempted_rejects_already_terminal() {
    let mut state = make_closed_state_with_scheduled_callback();
    state.completion_callbacks[0].state = CallbackState::Succeeded;
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state),
            attempt(CallbackAttemptOutcome::Succeeded),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::CompletionCallbackAlreadyTerminal(0));
}

#[test]
fn completion_callback_attempted_rejects_absent_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Absent,
            attempt(CallbackAttemptOutcome::Succeeded),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::MissingRun);
}

#[test]
fn replay_keeps_untrimmed_nexus_timeouts() {
    let mut req = make_start_request();
    req.workflow_run_timeout = Some(Duration::seconds(5));
    let mut events = kernel()
        .apply(LoadedRun::Absent, Command::Start(req.clone()))
        .unwrap()
        .history_events;
    let scheduled_at = now() + Duration::seconds(1);
    events.push(history_event(
        events.last().unwrap().event_id + 1,
        scheduled_at,
        HistoryEventKind::NexusOperationScheduled {
            workflow_task_completed_event_id: 0,
            operation_id: "op".into(),
            endpoint: "endpoint".into(),
            endpoint_id: "endpoint".into(),
            service: "service".into(),
            operation: "method".into(),
            input: payloads("input"),
            nexus_header: Default::default(),
            schedule_to_close_timeout: Some(Duration::seconds(8)),
            schedule_to_start_timeout: Some(Duration::seconds(9)),
            start_to_close_timeout: Some(Duration::seconds(10)),
        },
    ));
    let state = kernel()
        .replay_history_prefix(replay_context_from_start(&req), &events)
        .unwrap();
    let op = &state.pending_nexus_operations["op"];
    assert_eq!(op.scheduled_at, scheduled_at);
    assert_eq!(op.schedule_to_close_timeout, Some(Duration::seconds(8)));
    assert_eq!(op.schedule_to_start_timeout, Some(Duration::seconds(9)));
    assert_eq!(op.start_to_close_timeout, Some(Duration::seconds(10)));
}

#[test]
fn schedule_nexus_operation_happy_path() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                    operation_id: "op-1".into(),
                    endpoint: "endpoint".into(),
                    service: "service".into(),
                    operation: "method".into(),
                    input: payloads("input"),
                    schedule_to_close_timeout: Some(Duration::seconds(30)),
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
                now: now(),
                command_annotations: [(
                    0,
                    tokeira_kernel::CommandAnnotations {
                        nexus_endpoint_id: "id".into(),
                        ..Default::default()
                    },
                )]
                .into(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        &transition.history_events[1].kind,
        HistoryEventKind::NexusOperationScheduled { operation_id, endpoint, endpoint_id, service, operation, .. }
            if operation_id == "op-1" && endpoint == "endpoint" && endpoint_id == "id" && service == "service" && operation == "method"
    ));
    let pending_nexus = transition
        .next_state
        .pending_nexus_operations
        .get("op-1")
        .unwrap();
    assert_eq!(pending_nexus.scheduled_event_id, 11);
    assert_eq!(pending_nexus.endpoint, "endpoint");
    assert_eq!(pending_nexus.service, "service");
    assert_eq!(pending_nexus.operation, "method");
    assert!(!pending_nexus.started);
    assert!(transition.dispatch_ops.iter().any(|op| matches!(op, DispatchOp::ScheduleNexusOperation { operation_id, .. } if operation_id == "op-1")));
}

#[test]
fn schedule_nexus_operation_duplicate_rejected() {
    let state = with_pending_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                    operation_id: "op-1".into(),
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap_err();

    assert_eq!(reject, Reject::DuplicateNexusOperationId("op-1".into()));
}

#[test]
fn cancel_nexus_operation_happy_path() {
    let state = with_started_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::NexusOperationCancelRequested {
            scheduled_event_id: 12,
            ..
        }
    ));
    assert!(transition.dispatch_ops.iter().any(|op| matches!(
        op,
        DispatchOp::CancelNexusOperation {
            scheduled_event_id: 12,
            originator_run_key,
            operation_id,
            endpoint,
            service,
            ..
        } if originator_run_key == &state.run_key
            && operation_id == "op-1"
            && endpoint == "endpoint"
            && service == "service"
    )));
    assert!(
        transition
            .next_state
            .pending_nexus_operations
            .contains_key("op-1")
    );
}

#[test]
fn cancel_nexus_operation_before_start_dispatches_after_started_resolution() {
    let state = with_pending_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let requested = complete_wft_with_nexus_cancel(state);
    let cancellation = requested.next_state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .unwrap();
    let requested_event_id = cancellation.requested_event_id;

    assert_eq!(
        cancellation.state,
        NexusOperationCancellationState::Unspecified
    );
    assert_eq!(cancellation.requested_time, None);
    assert!(
        !requested
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::CancelNexusOperation { .. }))
    );

    let started = kernel()
        .apply(
            LoadedRun::Existing(requested.next_state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started {
                    operation_token: "handler-token".into(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap();

    let pending = &started.next_state.pending_nexus_operations["op-1"];
    let cancellation = pending.cancellation.as_ref().unwrap();
    assert_eq!(
        cancellation.state,
        NexusOperationCancellationState::Scheduled
    );
    assert_eq!(cancellation.requested_time, Some(now()));
    assert_eq!(pending.operation_token, "handler-token");
    assert!(started.dispatch_ops.iter().any(|op| matches!(
        op,
        DispatchOp::CancelNexusOperation {
            scheduled_event_id: 12,
            requested_event_id: id,
            operation_id,
            ..
        } if *id == requested_event_id && operation_id == "op-1"
    )));
}

#[test]
fn nexus_cancellation_retry_is_internal_until_acknowledged() {
    let state = with_started_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let requested = complete_wft_with_nexus_cancel(state);
    let requested_event_id = requested.next_state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .unwrap()
        .requested_event_id;
    let retry_at = now() + Duration::seconds(5);
    let failed = kernel()
        .apply(
            LoadedRun::Existing(requested.next_state),
            Command::NexusCancellationAttempted(NexusCancellationAttemptedRequest {
                expected_attempt: 0,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                requested_event_id,
                outcome: NexusCancellationAttemptOutcome::RetryableFailure {
                    failure: payload("retryable"),
                    completed_at: now(),
                    next_attempt_at: retry_at,
                },
                now: now() + time::Duration::milliseconds(50),
            }),
        )
        .unwrap();

    assert!(failed.history_events.is_empty());
    assert!(failed.next_state.pending_workflow_task.is_none());
    let cancellation = failed.next_state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .unwrap();
    assert_eq!(
        cancellation.state,
        NexusOperationCancellationState::BackingOff
    );
    assert_eq!(cancellation.attempt, 1);
    assert_eq!(
        cancellation.last_attempt_failure,
        Some(payload("retryable"))
    );
    assert_eq!(cancellation.last_attempt_complete_time, Some(now()));
    assert_eq!(cancellation.next_attempt_at, Some(retry_at));

    let retried = kernel()
        .apply(
            LoadedRun::Existing(failed.next_state),
            Command::NexusCancellationRetry(NexusCancellationRetryRequest {
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                requested_event_id,
                now: retry_at,
            }),
        )
        .unwrap();
    assert!(retried.history_events.is_empty());
    assert!(retried.dispatch_ops.iter().any(|op| matches!(
        op,
        DispatchOp::CancelNexusOperation {
            requested_event_id: id,
            operation_id,
            ..
        } if *id == requested_event_id && operation_id == "op-1"
    )));
    assert_eq!(
        retried.next_state.pending_nexus_operations["op-1"]
            .cancellation
            .as_ref()
            .unwrap()
            .state,
        NexusOperationCancellationState::Scheduled
    );

    let acknowledged = kernel()
        .apply(
            LoadedRun::Existing(retried.next_state),
            Command::NexusCancellationAttempted(NexusCancellationAttemptedRequest {
                expected_attempt: 1,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                requested_event_id,
                outcome: NexusCancellationAttemptOutcome::Succeeded,
                now: retry_at,
            }),
        )
        .unwrap();
    assert!(matches!(
        acknowledged.history_events[0].kind,
        HistoryEventKind::NexusOperationCancelRequestCompleted {
            scheduled_event_id: 12,
            requested_event_id: id,
        } if id == requested_event_id
    ));
    assert!(acknowledged.next_state.pending_workflow_task.is_some());
    assert!(
        acknowledged
            .next_state
            .pending_nexus_operations
            .contains_key("op-1")
    );
    let cancellation = acknowledged.next_state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .unwrap();
    assert_eq!(
        cancellation.state,
        NexusOperationCancellationState::Succeeded
    );
    assert_eq!(cancellation.attempt, 2);
}

#[test]
fn nexus_cancellation_non_retryable_failure_records_terminal_child_event() {
    let state = with_started_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let requested = complete_wft_with_nexus_cancel(state);
    let requested_event_id = requested.next_state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .unwrap()
        .requested_event_id;
    let failed = kernel()
        .apply(
            LoadedRun::Existing(requested.next_state),
            Command::NexusCancellationAttempted(NexusCancellationAttemptedRequest {
                expected_attempt: 0,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                requested_event_id,
                outcome: NexusCancellationAttemptOutcome::NonRetryableFailure {
                    failure: payload("terminal"),
                },
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        &failed.history_events[0].kind,
        HistoryEventKind::NexusOperationCancelRequestFailed {
            scheduled_event_id: 12,
            requested_event_id: id,
            failure,
        } if *id == requested_event_id && failure == &payload("terminal")
    ));
    let cancellation = failed.next_state.pending_nexus_operations["op-1"]
        .cancellation
        .as_ref()
        .unwrap();
    assert_eq!(cancellation.state, NexusOperationCancellationState::Failed);
    assert_eq!(cancellation.attempt, 1);
    assert_eq!(cancellation.last_attempt_failure, Some(payload("terminal")));
    assert!(failed.next_state.pending_workflow_task.is_some());
}

#[test]
fn cancel_nexus_operation_unknown() {
    let state = make_open_state_with_started_wft();
    let pending = state.pending_workflow_task.clone().unwrap();
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap_err();

    assert_eq!(
        reject,
        Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::Reported(34),
            message: Some(
                "requested cancelation for a non-existing or already completed operation \
                 with scheduled event ID of 12"
                    .into()
            ),
        }
    );
}

// A second cancel request fails the task, and a cancel for an operation that
// finished while the task ran, its terminal event buffered, records the
// request and nothing else
// (components/nexusoperations/workflow/commands.go:255-323 @ v1.32.0).
#[test]
fn cancel_nexus_operation_twice_or_after_a_buffered_finish() {
    let mut requested = with_pending_nexus_operation(make_open_state_with_started_wft(), "op-1");
    requested
        .pending_nexus_operations
        .get_mut("op-1")
        .unwrap()
        .cancellation = Some(tokeira_kernel::NexusOperationCancellation {
        requested_event_id: 5,
        requested_time: None,
        state: NexusOperationCancellationState::Unspecified,
        attempt: 0,
        last_attempt_complete_time: None,
        last_attempt_failure: None,
        next_attempt_at: None,
    });
    let cancel = vec![WorkflowCommand::CancelNexusOperation {
        scheduled_event_id: 12,
    }];
    assert_eq!(
        kernel().apply(
            LoadedRun::Existing(requested.clone()),
            Command::WorkflowTaskCompleted(completion_with(&requested, cancel.clone())),
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: WorkflowTaskFailedCause::Reported(34),
            message: Some(
                "cancelation was already requested for an operation with scheduled event ID 12"
                    .into()
            ),
        })
    );

    let mut finished = make_open_state_with_started_wft();
    finished
        .buffered_events
        .push(tokeira_kernel::state::BufferedEvent {
            admitted_at: now(),
            kind: HistoryEventKind::NexusOperationCompleted {
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                result: payloads("done"),
                links: Vec::new(),
            },
            principal: None,
        });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(finished.clone()),
            Command::WorkflowTaskCompleted(completion_with(&finished, cancel)),
        )
        .unwrap();
    let cancel_requested: Vec<_> = transition
        .history_events
        .iter()
        .filter(|event| {
            matches!(
                event.kind,
                HistoryEventKind::NexusOperationCancelRequested {
                    scheduled_event_id: 12,
                    ..
                }
            )
        })
        .collect();
    assert_eq!(cancel_requested.len(), 1);
    assert!(
        transition
            .dispatch_ops
            .iter()
            .all(|op| !matches!(op, DispatchOp::CancelNexusOperation { .. }))
    );
    assert!(transition.next_state.pending_nexus_operations.is_empty());
}

#[test]
fn nexus_operation_resolved_started() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started {
                    operation_token: "handler-token-xyz".into(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap();

    let started = &transition.next_state.pending_nexus_operations["op-1"];
    assert_eq!(started.last_attempt_complete_time, Some(now()));
    assert_eq!(started.attempt, 1);
    // The handler-issued token is recorded verbatim on the started event so the
    // caller can read it as NexusOperationExecution.OperationToken and a later
    // cancel can send it back (`operation_token` field 5 @ v1.32.0).
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::NexusOperationStarted {
            scheduled_event_id: 12,
            operation_token,
            ..
        } if operation_token == "handler-token-xyz"
    ));
    assert!(
        transition
            .next_state
            .pending_nexus_operations
            .get("op-1")
            .unwrap()
            .started
    );
    // NexusOperationStarted is a workflow-task trigger, so the started
    // transition schedules a WFT to deliver the event to the worker
    // (`StartedEventDefinition.IsWorkflowTaskTrigger() -> true`, v1.32.0).
    assert!(transition.next_state.pending_workflow_task.is_some());
    assert!(transition.request_dedupe_ops.is_empty());
}

#[test]
fn a_nexus_start_without_a_token_keeps_the_previous_one() {
    let mut state = state_with_copied_nexus_operations();
    let operation = state.pending_nexus_operations.get_mut("op-1").unwrap();
    operation.operation_token = "previous".into();
    let token = |transition: &Transition| {
        let operation = &transition.next_state.pending_nexus_operations["op-1"];
        assert!(operation.started);
        operation.operation_token.clone()
    };

    for (sent, expected) in [("", "previous"), ("new", "new")] {
        let mut event = nexus_started("op-1", 12);
        if let HistoryEventKind::NexusOperationStarted {
            operation_token, ..
        } = &mut event
        {
            *operation_token = sent.into();
        }
        assert_eq!(token(&reset_reapplying(&state, vec![event])), expected);

        let live = kernel()
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    expected_attempt: None,
                    operation_id: "op-1".into(),
                    scheduled_event_id: 12,
                    resolution: NexusResolution::Started {
                        operation_token: sent.into(),
                        links: Vec::new(),
                    },
                    now: now(),
                }),
            )
            .unwrap();
        assert_eq!(token(&live), expected);
    }
}

#[test]
fn nexus_operation_resolved_started_duplicate() {
    let state = with_started_nexus_operation(
        with_pending_nexus_operation(make_open_state(), "op-1"),
        "op-1",
    );
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started {
                    operation_token: String::new(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap_err();

    assert_eq!(reject, Reject::NexusOperationAlreadyStarted("op-1".into()));
}

#[test]
fn nexus_operation_resolved_completed() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Completed {
                    result: payloads("done"),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap();

    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::NexusOperationCompleted {
            scheduled_event_id: 12,
            ..
        }
    ));
    assert!(
        !transition
            .next_state
            .pending_nexus_operations
            .contains_key("op-1")
    );
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn nexus_completion_before_start_records_token_before_empty_result() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let link = tokeira_kernel::Link::Activity {
        namespace: "default".into(),
        activity_id: "charge".into(),
        run_id: "activity-run".into(),
    };
    let started = now() - time::Duration::seconds(2);
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::CompletionReceived {
                    namespace_id: None,
                    workflow_id: None,
                    start_links: vec![link.clone()],
                    start_time: Some(started),
                    operation_token: "worker-operation-token".into(),
                    outcome: NexusCompletionOutcome::Succeeded {
                        result: Payloads::default(),
                    },
                },
                now: now(),
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 3);
    assert_eq!(transition.history_events[0].happened_at, started);
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::NexusOperationStarted {
            scheduled_event_id: 12,
            operation_token, links,
            ..
        } if operation_token == "worker-operation-token" && links == &[link]
    ));
    assert!(matches!(
        &transition.history_events[1].kind,
        HistoryEventKind::NexusOperationCompleted {
            scheduled_event_id: 12,
            result, links,
            ..
        } if result.0.is_empty() && links.is_empty()
    ));
    assert!(matches!(
        transition.history_events[2].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert!(
        !transition
            .next_state
            .pending_nexus_operations
            .contains_key("op-1")
    );
}

#[test]
fn nexus_completion_after_start_does_not_duplicate_started_event() {
    let mut state = with_started_nexus_operation(make_open_state(), "op-1");
    state
        .pending_nexus_operations
        .get_mut("op-1")
        .expect("operation is pending")
        .operation_token = "worker-operation-token".into();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::CompletionReceived {
                    namespace_id: None,
                    workflow_id: None,
                    start_links: Vec::new(),
                    start_time: None,
                    operation_token: "worker-operation-token".into(),
                    outcome: NexusCompletionOutcome::Succeeded {
                        result: Payloads::default(),
                    },
                },
                now: now(),
            }),
        )
        .unwrap();

    assert_eq!(transition.history_events.len(), 2);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::NexusOperationCompleted { .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
}

#[test]
fn nexus_operation_resolved_completed_with_pending_wft() {
    let state = with_pending_nexus_operation(make_open_state_with_pending_wft(), "op-1");
    let existing = state.pending_workflow_task.clone();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Completed {
                    result: payloads("done"),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap();
    assert_eq!(transition.next_state.pending_workflow_task, existing);
    assert_eq!(
        transition
            .dispatch_ops
            .iter()
            .filter(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
            .count(),
        0
    );
}

#[test]
fn nexus_operation_resolved_failed() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Failed {
                    failure: payload("nope"),
                },
                now: now(),
            }),
        )
        .unwrap();
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::NexusOperationFailed {
            scheduled_event_id: 12,
            ..
        }
    ));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn nexus_operation_resolved_attempt_failed_stays_pending() {
    // A retryable attempt failure backs the op off: it stays pending, records the
    // handler failure + next-attempt time + bumps the attempt count, and emits NO
    // history event and NO workflow task (v1.32.0 EventAttemptFailed is internal HSM
    // state — Invariant 1).
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let next_attempt_at = now() + time::Duration::seconds(1);
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::AttemptFailed {
                    failure: payload("intentional internal error"),
                    completed_at: now(),
                    next_attempt_at,
                },
                now: now() + time::Duration::milliseconds(50),
            }),
        )
        .unwrap();
    // No history event, no workflow task scheduled.
    assert!(transition.history_events.is_empty());
    assert!(transition.next_state.pending_workflow_task.is_none());
    // The operation is still pending, now carrying the recorded attempt state.
    let pending = transition
        .next_state
        .pending_nexus_operations
        .get("op-1")
        .expect("op stays pending after a retryable attempt failure");
    assert_eq!(pending.attempt, 1);
    assert_eq!(pending.last_attempt_complete_time, Some(now()));
    assert_eq!(
        pending.last_attempt_failure,
        Some(payload("intentional internal error"))
    );
    assert_eq!(pending.next_attempt_at, Some(next_attempt_at));
}

#[test]
fn nexus_operation_resolved_attempt_failed_stale_rejected() {
    // A stale AttemptFailed (wrong scheduled_event_id) is rejected like any other
    // resolution — the shared fencing check guards re-dispatch races.
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let result = kernel().apply(
        LoadedRun::Existing(state),
        Command::NexusOperationResolved(NexusOperationResolvedRequest {
            expected_attempt: None,
            operation_id: "op-1".into(),
            scheduled_event_id: 999,
            resolution: NexusResolution::AttemptFailed {
                failure: payload("nope"),
                completed_at: now(),
                next_attempt_at: now(),
            },
            now: now(),
        }),
    );
    assert!(result.is_err());
}

#[test]
fn nexus_operation_retry_keeps_last_result_until_the_next_attempt_completes() {
    let mut state = with_pending_nexus_operation(make_open_state(), "op-1");
    if let Some(op) = state.pending_nexus_operations.get_mut("op-1") {
        op.attempt = 1;
        op.last_attempt_complete_time = Some(now() - time::Duration::milliseconds(830));
        op.last_attempt_failure = Some(payload("intentional internal error"));
        op.next_attempt_at = Some(now());
    }
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationRetry(NexusOperationRetryRequest {
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                now: now(),
            }),
        )
        .unwrap();
    assert!(transition.history_events.is_empty());
    assert_eq!(transition.dispatch_ops.len(), 1);
    assert!(matches!(
        transition.dispatch_ops[0],
        DispatchOp::ScheduleNexusOperation { .. }
    ));
    let op = transition
        .next_state
        .pending_nexus_operations
        .get("op-1")
        .expect("op stays pending across a re-dispatch");
    assert_eq!(
        op.last_attempt_complete_time,
        Some(now() - time::Duration::milliseconds(830))
    );
    assert_eq!(
        op.last_attempt_failure,
        Some(payload("intentional internal error"))
    );
    assert!(op.next_attempt_at.is_none());
    assert_eq!(op.attempt, 1);

    let finished = now() + time::Duration::seconds(1);
    for (resolution, expected) in [
        (
            NexusResolution::Started {
                operation_token: "token".into(),
                links: vec![],
            },
            None,
        ),
        (
            NexusResolution::AttemptFailed {
                failure: payload("second error"),
                completed_at: finished,
                next_attempt_at: finished + time::Duration::seconds(2),
            },
            Some(payload("second error")),
        ),
    ] {
        let next = kernel()
            .apply(
                LoadedRun::Existing(transition.next_state.clone()),
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    operation_id: "op-1".into(),
                    scheduled_event_id: 12,
                    expected_attempt: Some(1),
                    resolution,
                    now: finished,
                }),
            )
            .unwrap();
        let op = &next.next_state.pending_nexus_operations["op-1"];
        assert_eq!(op.attempt, 2);
        assert_eq!(op.last_attempt_complete_time, Some(finished));
        assert_eq!(op.last_attempt_failure, expected);
    }
}

fn delivery_stop(state: &WorkflowState, attempt: u32) -> Command {
    let op = &state.pending_nexus_operations["op-1"];
    Command::NexusDeliveryStopped {
        operation_id: op.operation_id.clone(),
        incarnation: OperationIncarnation {
            key: OperationKey {
                source_run: state.run_key,
                kind: if op.started {
                    OperationKind::NexusCancel
                } else {
                    OperationKind::NexusStart
                },
                initiating_event: op.scheduled_event_id,
            },
            requested_event: op.cancellation.as_ref().map_or(0, |c| c.requested_event_id),
            attempt,
        },
        now: now(),
    }
}

proptest::proptest! {
    // A stop applies only to the current delivery and preserves every public pending field.
    // Feature: v132-nexus, Property 17
    #[test]
    fn nexus_stop_only_withdraws_the_matching_delivery(attempt in 0u32..1000, cancel in proptest::bool::ANY) {
        let mut state = if cancel {
            complete_wft_with_nexus_cancel(with_started_nexus_operation(make_open_state_with_started_wft(), "op-1")).next_state
        } else {
            with_pending_nexus_operation(make_open_state(), "op-1")
        };
        let op = state.pending_nexus_operations.get_mut("op-1").unwrap();
        if let Some(c) = &mut op.cancellation {
            c.attempt = attempt;
        } else {
            op.attempt = attempt;
            if attempt > 0 {
                op.last_attempt_complete_time = Some(now());
                op.last_attempt_failure = Some(Payload::new("last handler failure"));
            }
        }
        let stop = delivery_stop(&state, attempt);
        let wrong = delivery_stop(&state, attempt + 1);
        proptest::prop_assert!(kernel().apply(LoadedRun::Existing(state.clone()), wrong).is_err());
        let stopped = kernel().apply(LoadedRun::Existing(state.clone()), stop.clone()).unwrap();
        proptest::prop_assert!(stopped.history_events.is_empty());
        proptest::prop_assert!(stopped.dispatch_ops.is_empty());
        state.pending_nexus_operations.get_mut("op-1").unwrap().delivery_stopped = true;
        proptest::prop_assert_eq!(&stopped.next_state.pending_nexus_operations, &state.pending_nexus_operations);
        proptest::prop_assert!(kernel().apply(LoadedRun::Existing(stopped.next_state), stop).is_err());
    }
}

#[test]
fn stopped_nexus_start_accepts_cancel_and_completion_before_start() {
    let state = with_pending_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let stop = delivery_stop(&state, 0);
    let stopped = kernel().apply(LoadedRun::Existing(state), stop).unwrap();
    let requested = complete_wft_with_nexus_cancel(stopped.next_state);
    let op = &requested.next_state.pending_nexus_operations["op-1"];
    assert!(op.delivery_stopped);
    assert_eq!(
        op.cancellation.as_ref().unwrap().state,
        NexusOperationCancellationState::Unspecified
    );
    assert!(
        !requested
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::CancelNexusOperation { .. }))
    );
    let resolve = |resolution, expected_attempt| {
        kernel().apply(
            LoadedRun::Existing(requested.next_state.clone()),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                expected_attempt,
                resolution,
                now: now(),
            }),
        )
    };
    assert!(
        resolve(
            NexusResolution::Started {
                operation_token: "late".into(),
                links: vec![],
            },
            Some(0)
        )
        .is_err()
    );
    let completed = resolve(
        NexusResolution::CompletionReceived {
            namespace_id: None,
            workflow_id: None,
            start_links: vec![],
            start_time: None,
            operation_token: "callback".into(),
            outcome: NexusCompletionOutcome::Succeeded {
                result: Payloads::default(),
            },
        },
        None,
    )
    .unwrap();
    assert!(matches!(
        completed.history_events[0].kind,
        HistoryEventKind::NexusOperationStarted { .. }
    ));
    assert!(matches!(
        completed.history_events[1].kind,
        HistoryEventKind::NexusOperationCompleted { .. }
    ));
    assert!(completed.next_state.pending_nexus_operations.is_empty());
    for timeout_type in [
        NexusTimeoutType::ScheduleToStart,
        NexusTimeoutType::ScheduleToClose,
    ] {
        let timeout = resolve(NexusResolution::TimedOut { timeout_type }, None).unwrap();
        assert!(matches!(
            timeout.history_events[0].kind,
            HistoryEventKind::NexusOperationTimedOut { .. }
        ));
        assert!(timeout.next_state.pending_nexus_operations.is_empty());
    }
}

#[test]
fn nexus_attempt_time_round_trips_in_json_without_changing_positional_bytes() {
    let mut state = with_pending_nexus_operation(make_open_state(), "op-1");
    let op = state.pending_nexus_operations.get_mut("op-1").unwrap();
    let positional = postcard::to_allocvec(op).unwrap();
    op.last_attempt_complete_time = Some(now());
    op.delivery_stopped = true;
    assert_eq!(postcard::to_allocvec(op).unwrap(), positional);
    let mut json = serde_json::to_value(&*op).unwrap();
    assert_eq!(
        serde_json::from_value::<PendingNexusOperation>(json.clone()).unwrap(),
        *op
    );
    json.as_object_mut()
        .unwrap()
        .remove("last_attempt_complete_time");
    assert_eq!(
        serde_json::from_value::<PendingNexusOperation>(json)
            .unwrap()
            .last_attempt_complete_time,
        None
    );
    let encoded = serde_json::to_vec(&state).unwrap();
    let decoded: WorkflowState = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(
        decoded.pending_nexus_operations,
        state.pending_nexus_operations
    );
}

#[test]
fn nexus_operation_retry_not_backing_off_rejected() {
    // A pending op that is not backing off (next_attempt_at None) rejects the retry —
    // the fence against a double re-dispatch from a concurrent scanner tick.
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let result = kernel().apply(
        LoadedRun::Existing(state),
        Command::NexusOperationRetry(NexusOperationRetryRequest {
            operation_id: "op-1".into(),
            scheduled_event_id: 12,
            now: now(),
        }),
    );
    assert!(result.is_err());
}

#[test]
fn nexus_operation_resolved_canceled() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Canceled,
                now: now(),
            }),
        )
        .unwrap();
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::NexusOperationCanceled {
            scheduled_event_id: 12,
            ..
        }
    ));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

#[test]
fn nexus_operation_resolved_timed_out() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::TimedOut {
                    timeout_type: NexusTimeoutType::ScheduleToClose,
                },
                now: now(),
            }),
        )
        .unwrap();
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::NexusOperationTimedOut {
            scheduled_event_id: 12,
            ..
        }
    ));
    assert!(transition.next_state.pending_workflow_task.is_some());
}

// The failure names the handler's token, which is empty before a start is
// accepted (components/nexusoperations/executors.go:944-960 @ v1.32.0).
#[test]
fn nexus_operation_timeout_records_the_handlers_token() {
    let waiting = with_pending_nexus_operation(make_open_state(), "op-1");
    let mut started = with_started_nexus_operation(make_open_state(), "op-1");
    started
        .pending_nexus_operations
        .get_mut("op-1")
        .unwrap()
        .operation_token = "handler-token".into();
    for (state, expected) in [(waiting, ""), (started, "handler-token")] {
        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    expected_attempt: None,
                    operation_id: "op-1".into(),
                    scheduled_event_id: 12,
                    resolution: NexusResolution::TimedOut {
                        timeout_type: NexusTimeoutType::ScheduleToClose,
                    },
                    now: now(),
                }),
            )
            .unwrap();
        let HistoryEventKind::NexusOperationTimedOut {
            operation_token, ..
        } = &transition.history_events[0].kind
        else {
            panic!("expected a timeout")
        };
        assert_eq!(operation_token, expected);
    }
}

#[test]
fn nexus_operation_resolved_unknown_operation() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_open_state()),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "missing".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started {
                    operation_token: String::new(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::UnknownNexusOperation("missing".into()));
}

#[test]
fn nexus_operation_resolved_stale() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let reject = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 99,
                resolution: NexusResolution::Started {
                    operation_token: String::new(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap_err();
    assert_eq!(
        reject,
        Reject::StaleNexusResolution {
            operation_id: "op-1".into(),
            expected_scheduled_event_id: 12,
        }
    );
}

#[test]
fn nexus_operation_resolved_absent_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Absent,
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started {
                    operation_token: String::new(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::MissingRun);
}

#[test]
fn nexus_operation_resolved_closed_run() {
    let reject = kernel()
        .apply(
            LoadedRun::Existing(make_closed_state()),
            Command::NexusOperationResolved(NexusOperationResolvedRequest {
                expected_attempt: None,
                operation_id: "op-1".into(),
                scheduled_event_id: 12,
                resolution: NexusResolution::Started {
                    operation_token: String::new(),
                    links: Vec::new(),
                },
                now: now(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::RunClosed(ExecutionStatus::Completed));
}

#[test]
fn terminate_clears_pending_nexus_operations() {
    let state = with_pending_nexus_operation(make_open_state(), "op-1");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Terminate(make_terminate_request()),
        )
        .unwrap();
    assert!(transition.next_state.pending_nexus_operations.is_empty());
    assert_eq!(
        transition
            .dispatch_ops
            .iter()
            .filter(|op| matches!(
                op,
                DispatchOp::ScheduleNexusOperation { .. } | DispatchOp::CancelNexusOperation { .. }
            ))
            .count(),
        0
    );
}

#[test]
fn close_via_complete_clears_pending_nexus_operations() {
    let state = with_pending_nexus_operation(make_open_state_with_started_wft(), "op-1");
    let pending = state.pending_workflow_task.clone().unwrap();
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: WorkflowTaskToken {
                    run_key: state.run_key,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    attempt: pending.attempt,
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
                now: now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            }),
        )
        .unwrap();
    assert!(transition.next_state.pending_nexus_operations.is_empty());
    assert_eq!(
        transition
            .dispatch_ops
            .iter()
            .filter(|op| matches!(
                op,
                DispatchOp::ScheduleNexusOperation { .. } | DispatchOp::CancelNexusOperation { .. }
            ))
            .count(),
        0
    );
}

/// Feature: kernel-event-buffering, Golden G1 — message-too-large terminate.
///
/// Drives the full corpus lifecycle: start → WFT started → signal buffered
/// while the WFT is started → `RespondWorkflowTaskFailed(GRPC_MESSAGE_TOO_LARGE)`
/// force-close-terminate. The assembled history must exactly match the
/// v1.32.0 corpus assertion (`tests/workflow_test.go:1097 @ v1.32.0`):
/// WorkflowExecutionStarted, WorkflowTaskScheduled, WorkflowTaskStarted,
/// WorkflowTaskFailed, WorkflowExecutionSignaled, WorkflowExecutionTerminated.
#[test]
fn golden_message_too_large_terminate_history() {
    let kernel = kernel();
    let start = make_start_request();

    // 1-2: WorkflowExecutionStarted + WorkflowTaskScheduled.
    let started = kernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    let pending = started
        .next_state
        .pending_workflow_task
        .clone()
        .expect("start schedules the first WFT");
    let mut history: Vec<HistoryEvent> = started.history_events.to_vec();

    // 3: WorkflowTaskStarted (worker polls, never responds successfully).
    let wft_started = kernel
        .apply(
            LoadedRun::Existing(started.next_state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: pending.logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "g1-wft-start".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }),
        )
        .unwrap();
    let started_event_id = wft_started
        .next_state
        .pending_workflow_task
        .as_ref()
        .and_then(|wft| wft.started_event_id)
        .expect("WFT is started");
    history.extend(wft_started.history_events.iter().cloned());

    // Signal while the WFT is started: buffered, no history event.
    let signaled = kernel
        .apply(
            LoadedRun::Existing(wft_started.next_state),
            Command::Signal(SignalRequest {
                signal_name: "buffered-signal".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: request_context("g1-signal"),
                now: now(),
            }),
        )
        .unwrap();
    assert!(signaled.history_events.is_empty());
    assert_eq!(signaled.next_state.buffered_events.len(), 1);
    history.extend(signaled.history_events.iter().cloned());

    // 4-6: RespondWorkflowTaskFailed(GRPC_MESSAGE_TOO_LARGE) →
    // WorkflowTaskFailed(ForceCloseCommand), flushed WorkflowExecutionSignaled,
    // WorkflowExecutionTerminated. Reason/identity per v1.32.0:
    // `request.GetCause().String()` = "GrpcMessageTooLarge" and
    // `consts.IdentityHistoryService` = "history-service".
    let terminated = kernel
        .apply(
            LoadedRun::Existing(signaled.next_state),
            Command::TerminateOnWorkflowTaskFailed(TerminateOnWorkflowTaskFailedRequest {
                logical_seq: pending.logical_seq,
                started_event_id,
                reason: "GrpcMessageTooLarge".into(),
                identity: "history-service".into(),
                request: request_context("g1-terminate"),
                now: now(),
            }),
        )
        .unwrap();
    history.extend(terminated.history_events.iter().cloned());

    let kinds: Vec<&'static str> = history
        .iter()
        .map(|event| match &event.kind {
            HistoryEventKind::WorkflowExecutionStarted { .. }
            | HistoryEventKind::WorkflowExecutionStartedV3 { .. } => "WorkflowExecutionStarted",
            HistoryEventKind::WorkflowTaskScheduled { .. } => "WorkflowTaskScheduled",
            HistoryEventKind::WorkflowTaskStarted { .. } => "WorkflowTaskStarted",
            HistoryEventKind::WorkflowTaskFailed { .. } => "WorkflowTaskFailed",
            HistoryEventKind::WorkflowExecutionSignaled { .. } => "WorkflowExecutionSignaled",
            HistoryEventKind::WorkflowExecutionTerminated { .. } => "WorkflowExecutionTerminated",
            other => panic!("unexpected event kind in G1 history: {other:?}"),
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            "WorkflowExecutionStarted",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
            "WorkflowTaskFailed",
            "WorkflowExecutionSignaled",
            "WorkflowExecutionTerminated",
        ],
        "history must match tests/workflow_test.go:1097 @ v1.32.0"
    );
    // Event ids are the contiguous corpus ids 1..=6.
    let ids: Vec<i64> = history.iter().map(|event| event.event_id).collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5, 6]);

    // The force-close WFT-failed event carries ForceCloseCommand (the inbound
    // GrpcMessageTooLarge only selects the terminate route, Req 4.2.2).
    match &history[3].kind {
        HistoryEventKind::WorkflowTaskFailed { failure_cause, .. } => {
            assert_eq!(failure_cause, &WorkflowTaskFailedCause::ForceCloseCommand);
        }
        other => panic!("expected WorkflowTaskFailed, got {other:?}"),
    }
    match &history[5].kind {
        HistoryEventKind::WorkflowExecutionTerminated {
            reason, identity, ..
        } => {
            assert_eq!(reason, "GrpcMessageTooLarge");
            assert_eq!(identity, "history-service");
        }
        other => panic!("expected WorkflowExecutionTerminated, got {other:?}"),
    }
    assert_eq!(terminated.next_state.status, ExecutionStatus::Terminated);
    assert!(terminated.next_state.buffered_events.is_empty());

    // Stale-token fencing: a second message-too-large for the same (now
    // closed) run rejects rather than mutating (Req 4.2.4 / 5.1).
    let reject = kernel
        .apply(
            LoadedRun::Existing(terminated.next_state),
            Command::TerminateOnWorkflowTaskFailed(TerminateOnWorkflowTaskFailedRequest {
                logical_seq: pending.logical_seq,
                started_event_id,
                reason: "GrpcMessageTooLarge".into(),
                identity: "history-service".into(),
                request: request_context("g1-terminate-stale"),
                now: now(),
            }),
        )
        .unwrap_err();
    assert_eq!(reject, Reject::RunClosed(ExecutionStatus::Terminated));
}

// ─── Feature: speculative-wft — kernel goldens (spec speculative-wft K.4-K.6) ───
//
// All goldens assume the standard corpus 4-event lead-in (1
// WorkflowExecutionStarted, 2 WorkflowTaskScheduled, 3 WorkflowTaskStarted,
// 4 WorkflowTaskCompleted): last_event_id = 4, previous_started_event_id = 3,
// no pending WFT.

fn make_quiescent_state_after_first_wft() -> WorkflowState {
    let mut state = make_open_state();
    state.last_event_id = 4;
    state.previous_started_event_id = 3;
    state
}

/// Admit an update via the kernel, returning the post-admission state (a
/// pending SPECULATIVE task when the run was quiescent, per K2).
fn admit_update(state: WorkflowState, update_id: &str) -> WorkflowState {
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Update(UpdateRequest {
                update_id: update_id.into(),
                update_name: "handler".into(),
                input: payloads("input"),
                request: request_context(&format!("admit-{update_id}")),
                now: now(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .unwrap()
        .next_state
}

/// Start the pending workflow task through the kernel command path.
fn start_pending_task(state: WorkflowState) -> Transition {
    start_pending_task_with_transition(state, None)
}

fn start_pending_task_with_transition(
    state: WorkflowState,
    target: Option<VersionTarget>,
) -> Transition {
    let pending = state.pending_workflow_task.clone().unwrap();
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: pending.logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: "speculative-start".into(),
                history_size_bytes: 0,
                deployment_transition_revision_number: target.as_ref().map(|_| 0),
                deployment_transition: target,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }),
        )
        .unwrap()
}

fn speculative_completion_request(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
) -> WorkflowTaskCompletedRequest {
    let pending = state.pending_workflow_task.clone().unwrap();
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending.started_event_id.unwrap(),
            attempt: pending.attempt,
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
        request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
        now: now(),
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    }
}

fn accepted_body(update_id: &str, sequencing_event_id: i64) -> UpdateProtocolBody {
    UpdateProtocolBody::Accepted {
        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
            update_id.to_string(),
            "handler".to_string(),
            payloads("input"),
        )),
        update_id: update_id.into(),
        sequencing_event_id,
    }
}

// Feature: speculative-wft, Golden (a) / P1 — schedule + start persist
// nothing: virtual ids scheduled = last_event_id + 1, started = scheduled + 1
// (workflow_task_state_machine.go:306-407, 568-638 @ v1.32.0; Req 1.1, 2.1).
#[test]
fn speculative_start_persists_nothing() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state);
    assert!(started.history_events.is_empty());
    assert_eq!(started.next_state.last_event_id, 4);
    let pending = started.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(
        pending.task_type,
        tokeira_kernel::WorkflowTaskType::Speculative
    );
    assert_eq!(pending.scheduled_event_id, 5);
    assert_eq!(pending.started_event_id, Some(6));
}

// Feature: speculative-wft, Golden (b) / P2 — a rejection-only completion of
// a started speculative task DROPS without trace: zero history events,
// last_event_id unchanged, pending task cleared, the rejected update gone
// from the admitted set (`skipWorkflowTaskCompletedEvent`,
// workflow_task_state_machine.go:687-759 @ v1.32.0; Req 3.1). The follow-up
// rule (K7) fires when OTHER admitted updates remain: a fresh task is
// scheduled (respondworkflowtaskcompleted/api.go:541-575 @ v1.32.0;
// Req 8).
#[test]
fn speculative_rejection_only_completion_drops_without_trace() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;

    // Plain drop: nothing left admitted, no successor task.
    let dropped = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-reject".into(),
                    body: UpdateProtocolBody::Rejected {
                        update_id: "update-1".into(),
                        failure: payload("rejected"),
                        has_request: true,
                    },
                }],
            )),
        )
        .unwrap();
    assert!(dropped.history_events.is_empty());
    assert_eq!(dropped.next_state.last_event_id, 4);
    assert_eq!(dropped.next_state.previous_started_event_id, 3);
    assert!(dropped.next_state.pending_workflow_task.is_none());
    assert!(!dropped.next_state.admitted_updates.contains("update-1"));
    // The drop carries no dispatch except the M.1 rollback metric op.
    assert_eq!(dropped.dispatch_ops.len(), 1);
    assert!(matches!(
        dropped.dispatch_ops[0],
        DispatchOp::RecordSpeculativeOutcome {
            committed: false,
            ..
        }
    ));

    // K7 follow-up: a second update admitted while the task ran keeps a
    // delivery vehicle; without return-new the successor is Normal.
    let with_second = admit_update(started.clone(), "update-2");
    let dropped = kernel()
        .apply(
            LoadedRun::Existing(with_second.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &with_second,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-reject".into(),
                    body: UpdateProtocolBody::Rejected {
                        update_id: "update-1".into(),
                        failure: payload("rejected"),
                        has_request: true,
                    },
                }],
            )),
        )
        .unwrap();
    assert_eq!(dropped.history_events.len(), 1);
    assert_eq!(dropped.next_state.last_event_id, 5);
    let follow_up = dropped.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(
        follow_up.task_type,
        tokeira_kernel::WorkflowTaskType::Normal
    );
    assert_eq!(follow_up.scheduled_event_id, 5);
    assert!(dropped.next_state.admitted_updates.contains("update-2"));
    // The drop still rolls back (M.1) and, because another update remains
    // admitted, schedules a fresh Normal follow-up (K7).
    assert!(dropped.dispatch_ops.iter().any(|op| matches!(
        op,
        DispatchOp::EnqueueWorkflowTask {
            speculative: false,
            ..
        }
    )));
    assert!(dropped.dispatch_ops.iter().any(|op| matches!(
        op,
        DispatchOp::RecordSpeculativeOutcome {
            committed: false,
            ..
        }
    )));
}

// Feature: speculative-wft, Golden (c) / P3 / design G1 — an accept+complete
// completion MATERIALIZES the task late: Scheduled(5), Started(6),
// Completed(7), then UpdateAccepted(8) carrying the worker sequencing id (5 =
// the delivering virtual scheduled id) and the current completed form (V3)
// Completed(9) anchored at accepted_event_id 8
// (`AddWorkflowTaskCompletedEvent`, workflow_task_state_machine.go:761-833;
// event_factory.go:432-464 @ v1.32.0; Req 3.4, 7.1, 7.2).
#[test]
fn speculative_accept_complete_materializes_late() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;

    let transition = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-accept".into(),
                        body: accepted_body("update-1", 5),
                    },
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-complete".into(),
                        body: UpdateProtocolBody::Completed {
                            update_id: "update-1".into(),
                            result: payloads("done"),
                            failure: None,
                            identity: String::new(),
                            meta_update_id: Some("update-1".into()),
                        },
                    },
                ],
            )),
        )
        .unwrap();

    let ids: Vec<i64> = transition
        .history_events
        .iter()
        .map(|event| event.event_id)
        .collect();
    assert_eq!(ids, vec![5, 6, 7, 8, 9]);
    assert!(matches!(
        transition.history_events[0].kind,
        HistoryEventKind::WorkflowTaskScheduled { attempt: 1, .. }
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::WorkflowTaskStarted {
            scheduled_event_id: 5,
            ..
        }
    ));
    assert!(matches!(
        transition.history_events[2].kind,
        HistoryEventKind::WorkflowTaskCompleted {
            scheduled_event_id: 5,
            started_event_id: 6,
            ..
        }
    ));
    match &transition.history_events[3].kind {
        HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
            update_id,
            accepted_request_sequencing_event_id,
            ..
        } => {
            assert_eq!(update_id, "update-1");
            // Worker-provided anchor recorded verbatim (Req 7.1).
            assert_eq!(*accepted_request_sequencing_event_id, 5);
        }
        other => panic!("expected UpdateAccepted, got {other:?}"),
    }
    match &transition.history_events[4].kind {
        HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
            update_id,
            accepted_event_id,
            outcome,
            ..
        } => {
            assert_eq!(update_id, "update-1");
            assert_eq!(*accepted_event_id, 8);
            assert_eq!(
                outcome,
                &tokeira_kernel::UpdateEventOutcome::Success(payloads("done"))
            );
        }
        other => panic!("expected V2 UpdateCompleted, got {other:?}"),
    }
    assert_eq!(transition.next_state.last_event_id, 9);
    assert_eq!(transition.next_state.previous_started_event_id, 6);
    assert!(transition.next_state.pending_workflow_task.is_none());
}

// Feature: speculative-wft, Golden (d) / P4 — a signal while the speculative
// task is SCHEDULED converts it in place with the Scheduled event BEFORE the
// signal: Scheduled(5), Signaled(6), then the start persists Started(7)
// (`convertSpeculativeWorkflowTaskToNormal`,
// workflow_task_state_machine.go:1517-1581 @ v1.32.0; corpus
// `TestScheduledSpeculativeWorkflowTask_ConvertToNormalBecauseOfSignal`;
// Req 4.1).
#[test]
fn speculative_signal_while_scheduled_converts_scheduled_before_signaled() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let scheduled_at = state.pending_workflow_task.as_ref().unwrap().scheduled_at;

    let signaled = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal-convert"),
                now: now() + Duration::seconds(1),
            }),
        )
        .unwrap();

    assert_eq!(signaled.history_events.len(), 2);
    match &signaled.history_events[0] {
        HistoryEvent {
            event_id,
            happened_at,
            kind: HistoryEventKind::WorkflowTaskScheduled { attempt, .. },
            ..
        } => {
            assert_eq!(*event_id, 5);
            // The materialized Scheduled event keeps the task's original
            // schedule time (`wt.ScheduledTime` @ v1.32.0).
            assert_eq!(*happened_at, scheduled_at);
            assert_eq!(*attempt, 1);
        }
        other => panic!("expected WorkflowTaskScheduled, got {other:?}"),
    }
    assert!(matches!(
        signaled.history_events[1].kind,
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert_eq!(signaled.history_events[1].event_id, 6);
    let pending = signaled.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(pending.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert_eq!(pending.scheduled_event_id, 5);
    assert!(pending.started_event_id.is_none());

    // The converted (now normal) task starts with a REAL Started event at 7.
    let started = start_pending_task(signaled.next_state);
    assert_eq!(started.history_events.len(), 1);
    assert!(matches!(
        started.history_events[0].kind,
        HistoryEventKind::WorkflowTaskStarted {
            scheduled_event_id: 5,
            ..
        }
    ));
    assert_eq!(started.history_events[0].event_id, 7);
}

// Feature: speculative-wft, Golden (K4.2) / P4 — a signal BUFFERED while the
// speculative task is STARTED blocks the drop: the rejection-only completion
// MATERIALIZES and the buffered signal flushes AFTER the completed event,
// then the flushed event forces a real follow-up task — corpus shape
// 5 WTScheduled, 6 WTStarted, 7 WTCompleted, 8 Signaled, 9 WTScheduled
// (`TestStartedSpeculativeWorkflowTask_ConvertToNormalBecauseOfBufferedSignal`;
// Req 4.2).
#[test]
fn speculative_buffered_signal_blocks_drop_and_flushes_after_completed() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;

    let buffered = kernel()
        .apply(
            LoadedRun::Existing(started),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal-buffer"),
                now: now() + Duration::seconds(1),
            }),
        )
        .unwrap();
    assert!(buffered.history_events.is_empty());
    assert_eq!(buffered.next_state.buffered_events.len(), 1);

    let completed = kernel()
        .apply(
            LoadedRun::Existing(buffered.next_state.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &buffered.next_state,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-reject".into(),
                    body: UpdateProtocolBody::Rejected {
                        update_id: "update-1".into(),
                        failure: payload("rejected"),
                        has_request: true,
                    },
                }],
            )),
        )
        .unwrap();

    let kinds: Vec<&HistoryEventKind> = completed
        .history_events
        .iter()
        .map(|event| &event.kind)
        .collect();
    assert_eq!(completed.history_events.len(), 5);
    assert!(matches!(
        kinds[0],
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert!(matches!(
        kinds[1],
        HistoryEventKind::WorkflowTaskStarted { .. }
    ));
    assert!(matches!(
        kinds[2],
        HistoryEventKind::WorkflowTaskCompleted { .. }
    ));
    assert!(matches!(
        kinds[3],
        HistoryEventKind::WorkflowExecutionSignaled { .. }
    ));
    assert!(matches!(
        kinds[4],
        HistoryEventKind::WorkflowTaskScheduled { .. }
    ));
    assert_eq!(completed.history_events[3].event_id, 8);
    // The flushed-signal follow-up is a NORMAL task with a real Scheduled
    // event at 9.
    assert_eq!(completed.history_events[4].event_id, 9);
    let follow_up = completed.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(
        follow_up.task_type,
        tokeira_kernel::WorkflowTaskType::Normal
    );
    assert_eq!(follow_up.scheduled_event_id, 9);
}

// Feature: speculative-wft, Golden (K4.3) / P5 — START_TO_CLOSE on a started
// speculative task persists Scheduled(5) + Started(6) late, then
// WorkflowTaskTimedOut(7), and the attempt-2 retry stays virtual (transient)
// (`AddWorkflowTaskTimedOutEvent`, workflow_task_state_machine.go:972-998;
// timer_queue_active_task_executor.go:430-445 @ v1.32.0; Req 5.1; corpus
// `TestSpeculativeWorkflowTask_StartToCloseTimeout`).
#[test]
fn speculative_start_to_close_timeout_persists_and_retries_transient() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;
    let pending = started.pending_workflow_task.clone().unwrap();

    let timed_out = kernel()
        .apply(
            LoadedRun::Existing(started),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: pending.logical_seq,
                started_event_id: pending.started_event_id.unwrap(),
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: now() + Duration::seconds(10),
            }),
        )
        .unwrap();

    assert_eq!(timed_out.history_events.len(), 3);
    assert!(matches!(
        timed_out.history_events[0].kind,
        HistoryEventKind::WorkflowTaskScheduled { attempt: 1, .. }
    ));
    assert!(matches!(
        timed_out.history_events[1].kind,
        HistoryEventKind::WorkflowTaskStarted {
            scheduled_event_id: 5,
            ..
        }
    ));
    assert!(matches!(
        timed_out.history_events[2].kind,
        HistoryEventKind::WorkflowTaskTimedOut {
            scheduled_event_id: 5,
            started_event_id: 6,
            timeout_type: WorkflowTaskTimeoutType::StartToClose,
            ..
        }
    ));
    assert_eq!(timed_out.next_state.last_event_id, 7);
    // Attempt-2 retry: transient — no persisted Scheduled event, virtual id 8.
    let retry = timed_out.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(retry.attempt, 2);
    assert_eq!(retry.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert_eq!(retry.scheduled_event_id, 8);
    // The still-admitted update survives for redelivery on the retry.
    assert!(timed_out.next_state.admitted_updates.contains("update-1"));
}

// Feature: speculative-wft, Golden (K4.3) / P5 — SCHEDULE_TO_START on a
// scheduled speculative task persists Scheduled(5) +
// WorkflowTaskTimedOut(6, SCHEDULE_TO_START), resets the attempt to 1, and
// reschedules a REAL normal-queue task with Scheduled(7)
// (`AddWorkflowTaskScheduleToStartTimeoutEvent`,
// workflow_task_state_machine.go:267-302 + the 5s in-memory timer,
// workflow_task_timer.go:15-19 @ v1.32.0; Req 5.2/5.3; corpus
// `TestSpeculativeWorkflowTask_ScheduleToStartTimeout*`).
#[test]
fn speculative_schedule_to_start_timeout_persists_and_reschedules_real() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let pending = state.pending_workflow_task.clone().unwrap();

    let timed_out = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: pending.logical_seq,
                started_event_id: 0,
                timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
                now: now() + Duration::seconds(5),
            }),
        )
        .unwrap();

    assert_eq!(timed_out.history_events.len(), 3);
    assert!(matches!(
        timed_out.history_events[0].kind,
        HistoryEventKind::WorkflowTaskScheduled { attempt: 1, .. }
    ));
    assert_eq!(timed_out.history_events[0].event_id, 5);
    assert!(matches!(
        timed_out.history_events[1].kind,
        HistoryEventKind::WorkflowTaskTimedOut {
            scheduled_event_id: 5,
            started_event_id: 0,
            timeout_type: WorkflowTaskTimeoutType::ScheduleToStart,
            ..
        }
    ));
    assert!(matches!(
        timed_out.history_events[2].kind,
        HistoryEventKind::WorkflowTaskScheduled { attempt: 1, .. }
    ));
    assert_eq!(timed_out.history_events[2].event_id, 7);
    let retry = timed_out.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(retry.attempt, 1);
    assert_eq!(retry.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert_eq!(retry.scheduled_event_id, 7);
    assert!(matches!(
        timed_out.dispatch_ops[0],
        DispatchOp::EnqueueWorkflowTask {
            speculative: false,
            ..
        }
    ));
}

// Feature: speculative-wft, Golden (e) — the bad-update-message taxonomy
// (Req 6.1/6.2 + owner amendment F5): double-accept and zero sequencing id
// reject with `BadUpdateMessage` (InvalidArgument flavor); an unknown accept
// without the echoed request is NotFound; an unknown accept WITH the echoed
// request RESURRECTS (`checkStateSet`, update/update.go:818-826;
// `validateAcceptanceMsg`, update/validation.go:72-78; `TryResurrect`,
// update/registry.go:238-281;
// workflow_task_completed_handler.go:416-466 @ v1.32.0).
#[test]
fn bad_update_message_taxonomy() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;

    // Double accept in one completion → invalid state transition, rendered at
    // the in-flight state ProvisionallyAccepted.
    let reject = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-accept-1".into(),
                        body: accepted_body("update-1", 5),
                    },
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-accept-2".into(),
                        body: accepted_body("update-1", 5),
                    },
                ],
            )),
        )
        .unwrap_err();
    assert_eq!(
        reject,
        Reject::BadUpdateMessage {
            message: "invalid state transition attempted for Update update-1: received \
                      *update.Acceptance message while in state ProvisionallyAccepted"
                .into(),
            not_found: false,
        }
    );

    // Accept for an update accepted by a PREVIOUS task → state Accepted.
    let previously_accepted = with_pending_update(started.clone(), "update-2");
    let reject = kernel()
        .apply(
            LoadedRun::Existing(previously_accepted.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &previously_accepted,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept".into(),
                    body: accepted_body("update-2", 5),
                }],
            )),
        )
        .unwrap_err();
    assert_eq!(
        reject,
        Reject::BadUpdateMessage {
            message: "invalid state transition attempted for Update update-2: received \
                      *update.Acceptance message while in state Accepted"
                .into(),
            not_found: false,
        }
    );

    // Unknown update, no echoed request → NotFound, exact v1.32.0 message
    // (workflow_task_completed_handler.go:418-422).
    let reject = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept".into(),
                    body: UpdateProtocolBody::Accepted {
                        accepted_request: None,
                        update_id: "update-ghost".into(),
                        sequencing_event_id: 5,
                    },
                }],
            )),
        )
        .unwrap_err();
    assert_eq!(
        reject,
        Reject::BadUpdateMessage {
            message: "update update-ghost wasn't found on the server. This is most likely a \
                      transient error which will be resolved automatically by retries"
                .into(),
            not_found: true,
        }
    );

    // Unknown update WITH the echoed request → resurrect and accept.
    let resurrected = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept".into(),
                    body: accepted_body("update-ghost", 5),
                }],
            )),
        )
        .unwrap();
    assert!(
        resurrected
            .next_state
            .pending_updates
            .contains_key("update-ghost")
    );
    assert!(resurrected.history_events.iter().any(|event| matches!(
        &event.kind,
        HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { update_id, .. }
            if update_id == "update-ghost"
    )));

    // Zero sequencing id → exact validateAcceptanceMsg rendering
    // (update/validation.go:72-78 @ v1.32.0).
    let reject = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept".into(),
                    body: accepted_body("update-1", 0),
                }],
            )),
        )
        .unwrap_err();
    assert_eq!(
        reject,
        Reject::BadUpdateMessage {
            message: "invalid *update.Acceptance: accepted_request_sequencing_event_id is not set"
                .into(),
            not_found: false,
        }
    );

    // Out-of-range sequencing id → owner amendment F5 bounds check.
    let reject = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-accept".into(),
                    body: accepted_body("update-1", 999),
                }],
            )),
        )
        .unwrap_err();
    assert!(matches!(
        reject,
        Reject::BadUpdateMessage {
            not_found: false,
            ..
        }
    ));

    // Complete-before-accept: the update the task delivered is in state Sent.
    let reject = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![WorkflowCommand::ProtocolMessage {
                    message_id: "msg-complete".into(),
                    body: UpdateProtocolBody::Completed {
                        update_id: "update-1".into(),
                        result: payloads("done"),
                        failure: None,
                        identity: String::new(),
                        meta_update_id: Some("update-1".into()),
                    },
                }],
            )),
        )
        .unwrap_err();
    assert_eq!(
        reject,
        Reject::BadUpdateMessage {
            message: "invalid state transition attempted for Update update-1: received \
                      *update.Response message while in state Sent"
                .into(),
            not_found: false,
        }
    );
}

// Feature: speculative-wft — a Response with a Failure outcome is a COMPLETED
// update whose handler failed post-acceptance: it materializes the task and
// persists the current completed form (V3), NOT a rejection (Req 7.2;
// mutable_state_impl.go:5652-5771 @ v1.32.0).
#[test]
fn update_completed_with_failure_outcome_persists_the_failure() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;

    let transition = kernel()
        .apply(
            LoadedRun::Existing(started.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &started,
                vec![
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-accept".into(),
                        body: accepted_body("update-1", 5),
                    },
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-complete".into(),
                        body: UpdateProtocolBody::Completed {
                            update_id: "update-1".into(),
                            result: Payloads::default(),
                            failure: Some(payload("handler-failed")),
                            identity: String::new(),
                            meta_update_id: Some("update-1".into()),
                        },
                    },
                ],
            )),
        )
        .unwrap();

    match &transition.history_events[4].kind {
        HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
            accepted_event_id,
            outcome,
            ..
        } => {
            assert_eq!(*accepted_event_id, 8);
            assert_eq!(
                outcome,
                &tokeira_kernel::UpdateEventOutcome::Failure(payload("handler-failed"))
            );
        }
        other => panic!("expected V2 UpdateCompleted, got {other:?}"),
    }
    assert!(
        !transition
            .next_state
            .pending_updates
            .contains_key("update-1")
    );
}

// Feature: speculative-wft — an explicit WFT failure (RespondWorkflowTaskFailed
// or the bad-update-message seam) on a STARTED speculative task persists
// Scheduled(5) + Started(6) late, then WorkflowTaskFailed(7); the retry is an
// ordinary transient attempt-2 and the update stays admitted for redelivery
// (`AddWorkflowTaskFailedEvent`, workflow_task_state_machine.go:903-929
// @ v1.32.0; corpus `TestSpeculativeWorkflowTask_Fail` distinction, Req 6.3).
#[test]
fn speculative_explicit_fail_materializes_and_keeps_update_admitted() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update-1");
    let started = start_pending_task(state).next_state;
    let pending = started.pending_workflow_task.clone().unwrap();

    let failed = kernel()
        .apply(
            LoadedRun::Existing(started),
            Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                worker_version: None,
                history_size_bytes: 0,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: pending.logical_seq,
                started_event_id: pending.started_event_id.unwrap(),
                failure_cause: WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage,
                failure_details: None,
                worker_identity: WorkerIdentity("worker".into()),
                request: tokeira_types::RequestContext::unattributed(
                    time::OffsetDateTime::UNIX_EPOCH,
                ),
                now: now() + Duration::seconds(1),
                reset_reapply: Vec::new(),
                terminate_reason: None,
            }),
        )
        .unwrap();

    assert_eq!(failed.history_events.len(), 3);
    assert!(matches!(
        failed.history_events[0].kind,
        HistoryEventKind::WorkflowTaskScheduled { attempt: 1, .. }
    ));
    assert!(matches!(
        failed.history_events[1].kind,
        HistoryEventKind::WorkflowTaskStarted {
            scheduled_event_id: 5,
            ..
        }
    ));
    match &failed.history_events[2].kind {
        HistoryEventKind::WorkflowTaskFailed {
            scheduled_event_id,
            started_event_id,
            failure_cause,
            ..
        } => {
            assert_eq!(*scheduled_event_id, 5);
            assert_eq!(*started_event_id, 6);
            assert_eq!(
                failure_cause,
                &WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage
            );
        }
        other => panic!("expected WorkflowTaskFailed, got {other:?}"),
    }
    // Retry is transient attempt-2 with a virtual scheduled id; the update
    // stays admitted for redelivery.
    let retry = failed.next_state.pending_workflow_task.as_ref().unwrap();
    assert_eq!(retry.attempt, 2);
    assert_eq!(retry.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert_eq!(retry.scheduled_event_id, 8);
    assert!(failed.next_state.admitted_updates.contains("update-1"));
}

#[test]
fn worker_deployment_appended_postcard_fields_require_a_fresh_pre_baseline_store() {
    // Feature: worker-deployments, Property 24: these are genuine bytes for
    // the immediately preceding positional shapes: each new field is trailing
    // and its default postcard representation is removed. Serde defaults make
    // named formats tolerant, but postcard reports end-of-input before it can
    // apply them. Tokeira is pre-baseline, so a fresh store is the migration
    // posture; this guard prevents a future compatibility claim from silently
    // depending on postcard behavior it does not provide.
    fn assert_old_shape_rejected<T>(value: &T, appended_default_bytes: usize)
    where
        T: serde::Serialize + serde::de::DeserializeOwned + std::fmt::Debug,
    {
        let mut bytes = postcard::to_allocvec(value).expect("encode current positional shape");
        assert!(
            bytes
                .iter()
                .rev()
                .take(appended_default_bytes)
                .all(|byte| *byte == 0),
            "the guard may strip only trailing default encodings"
        );
        bytes.truncate(bytes.len() - appended_default_bytes);
        let error = postcard::from_bytes::<T>(&bytes)
            .expect_err("postcard cannot default missing trailing sequence elements");
        assert!(matches!(error, postcard::Error::DeserializeUnexpectedEnd));
    }

    assert_old_shape_rejected(&WorkflowVersioningInfo::default(), 2);
    assert_old_shape_rejected(
        &PendingWorkflowTask {
            original_scheduled_at: None,
            advice: Default::default(),
            logical_seq: LogicalTaskSeq(1),
            scheduled_event_id: 2,
            scheduled_at: now(),
            started_event_id: None,
            started_at: None,
            attempt: 1,
            schedule_to_start_deadline: None,
            task_type: tokeira_kernel::WorkflowTaskType::Normal,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
        },
        3,
    );
    assert_old_shape_rejected(&make_start_request(), 1);
    assert_old_shape_rejected(
        &StartWorkflowTaskRequest {
            worker_version: None,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            logical_seq: LogicalTaskSeq(1),
            worker_identity: WorkerIdentity("worker".into()),
            request_id: "start".into(),
            history_size_bytes: 0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            polled_task_queue: TaskQueueName("queue".into()),
            now: now(),
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
        },
        2,
    );
    assert_old_shape_rejected(
        &HistoryEventKind::WorkflowTaskStarted {
            worker_version: None,
            build_id_redirect_counter: 0,
            suggest_continue_as_new_reasons: Vec::new(),
            logical_seq: LogicalTaskSeq(1),
            scheduled_event_id: 2,
            attempt: 1,
            identity: WorkerIdentity("worker".into()),
            request_id: "start".into(),
            history_size_bytes: 0,
            suggest_continue_as_new: false,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
        },
        3,
    );
    assert_old_shape_rejected(&make_continue_as_new_command(), 2);
    assert_old_shape_rejected(
        &HistoryEventKind::WorkflowExecutionContinuedAsNew {
            inherit_build_id: false,
            workflow_task_completed_event_id: 3,
            new_run_id: RunId::new(),
            workflow_type: WorkflowType("workflow".into()),
            task_queue: TaskQueueName("queue".into()),
            input: Payloads::default(),
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            initiator: tokeira_kernel::ContinueAsNewInitiator::Workflow,
            failure: None,
            last_completion_result: None,
            backoff_start_interval: None,
            cron_schedule: None,
            header: None,
            initial_versioning_behavior:
                tokeira_kernel::ContinueAsNewVersioningBehavior::Unspecified,
            successor_versioning_info: None,
        },
        2,
    );
}

#[test]
fn priority_appended_postcard_fields_require_a_fresh_pre_baseline_store() {
    // Feature: task-queue-priority-fairness. Postcard encodes struct and enum
    // payload fields positionally. Serde defaults do not make a missing
    // trailing element readable, so the authorized pre-baseline store boundary
    // is the compatibility posture for these kernel shapes.
    fn assert_old_shape_rejected<T>(value: &T)
    where
        T: serde::Serialize + serde::de::DeserializeOwned + std::fmt::Debug,
    {
        let mut bytes = postcard::to_allocvec(value).expect("encode current positional shape");
        assert_eq!(bytes.pop(), Some(0), "appended default must encode as zero");
        let error = postcard::from_bytes::<T>(&bytes)
            .expect_err("postcard cannot default a missing trailing sequence element");
        assert!(matches!(error, postcard::Error::DeserializeUnexpectedEnd));
    }

    let state = make_open_state_with_activity("priority-fixture");
    assert_old_shape_rejected(
        state
            .activities
            .get("priority-fixture")
            .expect("fixture activity"),
    );
    assert_old_shape_rejected(&HistoryEventKind::ActivityTaskScheduled {
        use_workflow_build_id: false,
        workflow_task_completed_event_id: 2,
        activity_id: "activity".into(),
        activity_type: "activity-type".into(),
        task_queue: TaskQueueName("activity-q".into()),
        input: Payloads::default(),
        header: None,
        retry_policy: None,
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
        heartbeat_timeout: None,
        priority: None,
    });
    assert_old_shape_rejected(&HistoryEventKind::StartChildWorkflowExecutionInitiated {
        workflow_task_completed_event_id: 2,
        child_workflow_id: WorkflowId("child".into()),
        workflow_type: WorkflowType("child-type".into()),
        task_queue: TaskQueueName("child-q".into()),
        input: Payloads::default(),
        namespace_id: NamespaceId::new(),
        namespace: None,
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy: ParentClosePolicy::Terminate,
        priority: None,
    });
    assert_old_shape_rejected(&HistoryEventKind::WorkflowExecutionOptionsUpdated {
        identity: String::new(),
        versioning_override: FieldChange::Unchanged,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        priority: FieldChange::Unchanged,
    });
}

#[test]
fn pending_limit_causes_append_without_changing_old_postcard_discriminants() {
    // This byte was produced by the pre-Tier-9.44 enum shape, whose final
    // variant was `BadSearchAttributes` at declaration index 16. Postcard
    // encodes unit enum variants positionally, so deserializing the genuine
    // old-shaped byte proves the four new causes were appended rather than
    // inserted among persisted variants.
    assert_eq!(
        postcard::from_bytes::<WorkflowTaskFailedCause>(&[16]).expect("old cause fixture"),
        WorkflowTaskFailedCause::BadSearchAttributes
    );
    assert_eq!(
        postcard::to_allocvec(&WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded)
            .expect("encode pending-child cause"),
        vec![17]
    );
    assert_eq!(
        postcard::to_allocvec(&WorkflowTaskFailedCause::PendingActivitiesLimitExceeded)
            .expect("encode pending-activity cause"),
        vec![18]
    );
    assert_eq!(
        postcard::to_allocvec(&WorkflowTaskFailedCause::PendingSignalsLimitExceeded)
            .expect("encode pending-signal cause"),
        vec![19]
    );
    assert_eq!(
        postcard::to_allocvec(&WorkflowTaskFailedCause::PendingRequestCancelLimitExceeded)
            .expect("encode pending-cancel cause"),
        vec![20]
    );
}

// ─── Reserved event ids and full buffering — goldens ───
//
// A speculative task (from scheduling) and a started retry task hold the ids
// of Scheduled/Started events they have not written. Every event recorded from
// outside the task either buffers (a task is started) or lands after the
// speculative task converts (it is only scheduled), so nothing takes those ids
// and every recorded event reaches a worker.

/// `(event_id, variant name)` for readable shape assertions.
fn event_names(events: &[HistoryEvent]) -> Vec<(i64, String)> {
    events
        .iter()
        .map(|event| {
            let kind = format!("{:?}", event.kind);
            let name = kind
                .split([' ', '{', '('])
                .next()
                .unwrap_or_default()
                .to_owned();
            (event.event_id, name)
        })
        .collect()
}

fn names(expected: &[(i64, &str)]) -> Vec<(i64, String)> {
    expected
        .iter()
        .map(|(id, name)| (*id, (*name).to_owned()))
        .collect()
}

fn resolve_child(state: WorkflowState) -> Transition {
    kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ChildResolved(ChildResolvedRequest {
                resolved_run_id: None,
                child_workflow_id: WorkflowId("child-1".into()),
                resolution: ChildResolution::Completed {
                    result: payloads("done"),
                },
                now: now() + Duration::seconds(1),
            }),
        )
        .unwrap()
}

fn reject_update(update_id: &str) -> Vec<WorkflowCommand> {
    vec![WorkflowCommand::ProtocolMessage {
        message_id: "msg-reject".into(),
        body: UpdateProtocolBody::Rejected {
            update_id: update_id.into(),
            failure: payload("rejected"),
            has_request: true,
        },
    }]
}

/// An update's speculative task, started (reserved ids 5/6), on a run with a
/// started child.
fn started_speculative_with_child() -> WorkflowState {
    let state = with_child(
        make_quiescent_state_after_first_wft(),
        "child-1",
        10,
        ParentClosePolicy::Terminate,
        true,
    );
    start_pending_task(admit_update(state, "update-1")).next_state
}

#[test]
fn child_completion_while_speculative_scheduled_converts_the_task_first() {
    let state = with_child(
        make_quiescent_state_after_first_wft(),
        "child-1",
        10,
        ParentClosePolicy::Terminate,
        true,
    );
    let state = admit_update(state, "update-1");
    let scheduled_at = state.pending_workflow_task.as_ref().unwrap().scheduled_at;

    let resolved = resolve_child(state);
    assert_eq!(
        event_names(&resolved.history_events),
        names(&[
            (5, "WorkflowTaskScheduled"),
            (6, "ChildWorkflowExecutionCompleted")
        ])
    );
    // The Scheduled event keeps the task's own schedule time.
    assert_eq!(resolved.history_events[0].happened_at, scheduled_at);
    let pending = resolved.next_state.pending_workflow_task.clone().unwrap();
    assert_eq!(pending.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert_eq!(pending.scheduled_event_id, 5);

    let started = start_pending_task(resolved.next_state);
    assert_eq!(
        event_names(&started.history_events),
        names(&[(7, "WorkflowTaskStarted")])
    );
}

#[test]
fn child_completion_while_speculative_started_buffers_and_blocks_the_drop() {
    let resolved = resolve_child(started_speculative_with_child());
    // The worker holds Scheduled 5 / Started 6: nothing may take them.
    assert!(resolved.history_events.is_empty());
    assert_eq!(resolved.next_state.last_event_id, 4);
    assert_eq!(resolved.next_state.buffered_events.len(), 1);

    // A rejection-only completion from a worker that discards speculative
    // tasks with events would drop the task; the buffered child result keeps
    // it, and the result is delivered on a follow-up task.
    let mut request =
        speculative_completion_request(&resolved.next_state, reject_update("update-1"));
    request.client_discards_speculative_with_events = true;
    let completed = kernel()
        .apply(
            LoadedRun::Existing(resolved.next_state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    assert_eq!(
        event_names(&completed.history_events),
        names(&[
            (5, "WorkflowTaskScheduled"),
            (6, "WorkflowTaskStarted"),
            (7, "WorkflowTaskCompleted"),
            (8, "ChildWorkflowExecutionCompleted"),
            (9, "WorkflowTaskScheduled"),
        ])
    );
    let follow_up = completed.next_state.pending_workflow_task.unwrap();
    assert_eq!(
        follow_up.task_type,
        tokeira_kernel::WorkflowTaskType::Normal
    );
    assert_eq!(follow_up.scheduled_event_id, 9);
}

#[test]
fn child_completion_while_speculative_started_then_accepted_keeps_the_update_anchor() {
    let resolved = resolve_child(started_speculative_with_child());
    let completed = kernel()
        .apply(
            LoadedRun::Existing(resolved.next_state.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &resolved.next_state,
                vec![
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-accept".into(),
                        body: accepted_body("update-1", 5),
                    },
                    WorkflowCommand::ProtocolMessage {
                        message_id: "msg-complete".into(),
                        body: UpdateProtocolBody::Completed {
                            update_id: "update-1".into(),
                            result: payloads("done"),
                            failure: None,
                            identity: String::new(),
                            meta_update_id: Some("update-1".into()),
                        },
                    },
                ],
            )),
        )
        .unwrap();
    // The update was anchored at 5, which is the task's own Scheduled event;
    // the child result flushes after the task's commands and gets a follow-up.
    assert_eq!(
        event_names(&completed.history_events),
        names(&[
            (5, "WorkflowTaskScheduled"),
            (6, "WorkflowTaskStarted"),
            (7, "WorkflowTaskCompleted"),
            (8, "WorkflowExecutionUpdateAcceptedV2"),
            (9, "WorkflowExecutionUpdateCompletedV3"),
            (10, "ChildWorkflowExecutionCompleted"),
            (11, "WorkflowTaskScheduled"),
        ])
    );
    assert!(completed.next_state.pending_workflow_task.is_some());
}

#[test]
fn child_completion_while_retry_started_buffers() {
    let mut state = with_child(
        make_open_state(),
        "child-1",
        5,
        ParentClosePolicy::Terminate,
        true,
    );
    assert_eq!(state.last_event_id, 9);
    state.workflow_task_attempt = 2;
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type: tokeira_kernel::WorkflowTaskType::Normal,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(3),
        scheduled_event_id: 10,
        scheduled_at: now(),
        started_event_id: Some(11),
        started_at: Some(now()),
        attempt: 2,
    });
    let resolved = resolve_child(state);
    // The worker holds the retry's Scheduled 10 / Started 11.
    assert!(resolved.history_events.is_empty());
    assert_eq!(resolved.next_state.last_event_id, 9);
    assert_eq!(resolved.next_state.buffered_events.len(), 1);
}

#[test]
fn child_completion_during_a_started_task_flushes_after_completed() {
    let state = with_child(
        make_open_state_with_started_wft(),
        "child-1",
        5,
        ParentClosePolicy::Terminate,
        true,
    );
    let resolved = resolve_child(state);
    assert!(resolved.history_events.is_empty());
    assert_eq!(resolved.next_state.buffered_events.len(), 1);

    let completed = kernel()
        .apply(
            LoadedRun::Existing(resolved.next_state.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &resolved.next_state,
                Vec::new(),
            )),
        )
        .unwrap();
    assert_eq!(
        event_names(&completed.history_events),
        names(&[
            (10, "WorkflowTaskCompleted"),
            (11, "ChildWorkflowExecutionCompleted"),
            (12, "WorkflowTaskScheduled"),
        ])
    );
}

#[test]
fn child_start_and_completion_buffered_together_flush_wired() {
    let state = with_child(
        make_open_state_with_started_wft(),
        "child-1",
        5,
        ParentClosePolicy::Terminate,
        false,
    );
    let state = with_child(state, "child-1", 7, ParentClosePolicy::Abandon, false);
    assert_eq!(state.children.len(), 2);
    let started = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ChildStartConfirmed(ChildStartConfirmedRequest {
                child_workflow_id: WorkflowId("child-1".into()),
                initiated_event_id: 5,
                result: ChildStartResult::Started {
                    child_run_id: RunId::new(),
                    workflow_type: WorkflowType("child-workflow".into()),
                },
                now: now(),
            }),
        )
        .unwrap();
    assert!(started.history_events.is_empty());
    let child = &started.next_state.children[&5];
    assert_eq!(
        child.started_event_id,
        Some(tokeira_kernel::BUFFERED_EVENT_ID)
    );

    let first = child.child_run_id.unwrap();
    let resolved = kernel()
        .apply(
            LoadedRun::Existing(started.next_state),
            Command::ChildResolvedV2 {
                request: ChildResolvedRequest {
                    child_workflow_id: WorkflowId("child-1".into()),
                    resolved_run_id: Some(first),
                    resolution: ChildResolution::Completed {
                        result: payloads("done"),
                    },
                    now: now(),
                },
                metadata: tokeira_kernel::ChildOutcomeMetadata {
                    identity: tokeira_kernel::ChildOutcomeIdentity {
                        parent_initiated_event: 5,
                        child_first_run: first,
                        child_final_run: first,
                    },
                    retry_state: None,
                    cancellation_details: None,
                },
            },
        )
        .unwrap();
    assert_eq!(resolved.next_state.children[&7].started_event_id, None);
    let signaled = kernel()
        .apply(
            LoadedRun::Existing(resolved.next_state),
            Command::Signal(SignalRequest {
                signal_name: "sig".into(),
                input: payloads("signal"),
                header: None,
                links: Vec::new(),
                request: request_context("signal-after-child"),
                now: now() + Duration::seconds(2),
            }),
        )
        .unwrap();
    assert_eq!(signaled.next_state.buffered_events.len(), 3);

    let completed = kernel()
        .apply(
            LoadedRun::Existing(signaled.next_state.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(
                &signaled.next_state,
                Vec::new(),
            )),
        )
        .unwrap();
    // The completion moves after the signal; it names the flushed start.
    assert_eq!(
        event_names(&completed.history_events),
        names(&[
            (10, "WorkflowTaskCompleted"),
            (11, "ChildWorkflowExecutionStarted"),
            (12, "WorkflowExecutionSignaled"),
            (13, "ChildWorkflowExecutionCompleted"),
            (14, "WorkflowTaskScheduled"),
        ])
    );
    match &completed.history_events[3].kind {
        HistoryEventKind::ChildWorkflowExecutionCompleted {
            started_event_id, ..
        } => assert_eq!(*started_event_id, 11),
        other => panic!("expected ChildWorkflowExecutionCompleted, got {other:?}"),
    }
}

#[test]
fn buffer_limit_writes_a_started_speculative_task_before_failing_it() {
    let mut state = start_pending_task(admit_update(
        make_quiescent_state_after_first_wft(),
        "update-1",
    ))
    .next_state;
    let scheduled_at = state.pending_workflow_task.as_ref().unwrap().scheduled_at;
    let mut last = None;
    for index in 0..101 {
        let transition = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::Signal(SignalRequest {
                    signal_name: "sig".into(),
                    input: payloads("signal"),
                    header: None,
                    links: Vec::new(),
                    request: request_context(&format!("signal-{index}")),
                    now: now() + Duration::seconds(1),
                }),
            )
            .unwrap();
        state = transition.next_state.clone();
        last = Some(transition);
    }
    let forced = last.unwrap();
    let shape = event_names(&forced.history_events);
    assert_eq!(
        shape[..4],
        names(&[
            (5, "WorkflowTaskScheduled"),
            (6, "WorkflowTaskStarted"),
            (7, "WorkflowTaskFailed"),
            (8, "WorkflowExecutionSignaled"),
        ])[..]
    );
    assert_eq!(forced.history_events[0].happened_at, scheduled_at);
    assert!(matches!(
        forced.history_events[2].kind,
        HistoryEventKind::WorkflowTaskFailed {
            scheduled_event_id: 5,
            started_event_id: 6,
            failure_cause: WorkflowTaskFailedCause::ForceCloseCommand,
            ..
        }
    ));
    // The buffer is already flushed when scheduling, so the attempt-2 retry is virtual.
    assert_eq!(shape.len(), 3 + 101);
    assert_eq!(
        shape.last().unwrap(),
        &(108, "WorkflowExecutionSignaled".to_owned())
    );
    let retry = forced.next_state.pending_workflow_task.unwrap();
    assert_eq!(retry.attempt, 2);
    assert_eq!(retry.scheduled_event_id, 109);
}

proptest::proptest! {
    // Feature: runtime-timer-scanner, Property 7: stored delay timers remain replayable
    // at duration extremes.
    #[test]
    fn stored_start_delay_deadlines_are_total(
        seconds in proptest::prelude::any::<i64>(),
        nanos in -999_999_999i32..=999_999_999,
    ) {
        let delay = Duration::seconds(seconds)
            .saturating_add(Duration::nanoseconds(i64::from(nanos)));
        let mut request = make_start_request();
        request.workflow_start_delay = Some(delay);
        let context = replay_context_from_start(&request);
        let transition = kernel()
            .apply(LoadedRun::Absent, Command::Start(request.clone()))
            .unwrap();
        let replayed = kernel().replay_history_prefix(context, &transition.history_events).unwrap();
        proptest::prop_assert_eq!(&transition.next_state.timers, &replayed.timers);
        if delay.is_positive() {
            let timer = transition.next_state.timers.get(WORKFLOW_START_DELAY_TIMER_ID).unwrap();
            proptest::prop_assert_eq!(timer.fire_at, request.now.saturating_add(delay));
        }
        let _ = tokeira_kernel::kernel::continue_as_new_min_backoff(Some(delay), Duration::MAX);
    }
}

proptest::proptest! {
    // Stored date arithmetic returns the exact sum or the latest date, never a panic.
    #[test]
    fn stored_deadline_arithmetic_is_total(
        seconds in proptest::prelude::any::<i64>(),
        nanos in -999_999_999i32..=999_999_999,
        anchor in -377705116800i64..=253402300799,
    ) {
        let anchor = OffsetDateTime::from_unix_timestamp(anchor).unwrap();
        let duration = Duration::seconds(seconds)
            .saturating_add(Duration::nanoseconds(i64::from(nanos)));
        let latest = time::PrimitiveDateTime::MAX.assume_utc();
        for (actual, nanos) in [
            (
                tokeira_kernel::deadline_after(anchor, duration),
                anchor.unix_timestamp_nanos() + duration.whole_nanoseconds(),
            ),
            (
                tokeira_kernel::deadline_before(anchor, duration),
                anchor.unix_timestamp_nanos() - duration.whole_nanoseconds(),
            ),
        ] {
            let expected = OffsetDateTime::from_unix_timestamp_nanos(nanos).unwrap_or(latest);
            proptest::prop_assert_eq!(actual, expected);
        }
    }
}

#[test]
fn completion_without_return_converts_update_only_followup_to_normal() {
    let state = admit_update(make_open_state_with_started_wft(), "new-update");
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(speculative_completion_request(&state, Vec::new())),
        )
        .unwrap();
    assert_eq!(
        transition
            .next_state
            .pending_workflow_task
            .unwrap()
            .task_type,
        tokeira_kernel::WorkflowTaskType::Normal,
        "ReturnNewWorkflowTask=false cannot bypass task generation"
    );
}

#[test]
fn inline_start_preserves_outstanding_notification_and_applies_current_policy() {
    for enabled in [false, true] {
        let mut state = make_open_state_with_started_wft();
        let pin = WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: "b1".into(),
        };
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(pin.clone()),
            last_notified_target_version: Some(tokeira_kernel::VersionTarget::Unversioned),
            last_notified_revision: 9,
            ..Default::default()
        });
        let mut request = speculative_completion_request(&state, Vec::new());
        request.force_new_workflow_task = true;
        request.versioning_behavior = VersioningBehavior::Pinned;
        request.deployment_version = Some(pin);
        request.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy {
                target_version_changed_enabled: enabled,
                ..tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0
            },
        });
        let completed = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        let info = completed.next_state.versioning_info.unwrap();
        assert_eq!(info.last_notified_revision, 9);
        assert_eq!(
            info.last_notified_target_version,
            Some(tokeira_kernel::VersionTarget::Unversioned)
        );
        let started = completed.next_state.pending_workflow_task.unwrap();
        assert!(started.started_event_id.is_some());
        assert_eq!(started.target_version_changed_enabled, enabled);
        assert_eq!(started.target_worker_deployment_version_changed, enabled);
        assert!(completed.history_events.iter().any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskStarted {
            target_worker_deployment_version_changed, target_version_changed_enabled, ..
        } if target_worker_deployment_version_changed == enabled && target_version_changed_enabled == enabled)));
    }
}

#[test]
fn completion_inline_stamp_gate_and_start_operands() {
    for assigned in [None, Some(""), Some("assigned")] {
        for use_versioning in [false, true] {
            for build in ["assigned", "different"] {
                for speculative in [false, true] {
                    let mut state = make_open_state_with_started_wft();
                    state.build_id = assigned.map(|id| tokeira_types::BuildId(id.into()));
                    if speculative {
                        state = admit_update(state, "new");
                    }
                    let mut request = speculative_completion_request(&state, Vec::new());
                    request.force_new_workflow_task = !speculative;
                    request.worker_version = Some(WorkflowTaskWorkerVersion {
                        binary_checksum: String::new(),
                        stamp: Some(WorkerVersionStamp {
                            build_id: build.into(),
                            use_versioning,
                        }),
                    });
                    request.inline_workflow_task =
                        Some(tokeira_kernel::CompletionWorkflowTaskStart {
                            scope: None,
                            history_size_bytes: 123,
                            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                        });
                    let completed = kernel()
                        .apply(
                            LoadedRun::Existing(state),
                            Command::WorkflowTaskCompleted(request),
                        )
                        .unwrap();
                    let pending = completed.next_state.pending_workflow_task.as_ref().unwrap();
                    let bypass = speculative
                        || !use_versioning
                        || assigned.is_none_or(|id| id.is_empty() || id == build);
                    assert_eq!(pending.started_event_id.is_some(), bypass);
                    assert_eq!(
                        completed
                            .next_state
                            .build_id
                            .as_ref()
                            .map(|id| id.0.as_str()),
                        assigned
                    );
                    if bypass {
                        assert_eq!(pending.advice.history_size_bytes, 123);
                        assert!(
                            !completed
                                .dispatch_ops
                                .iter()
                                .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn completion_inline_cancellation_requires_normal_followup() {
    let state = with_pending_activity_started_wft();
    let mut request = speculative_completion_request(
        &state,
        vec![WorkflowCommand::RequestCancelActivity {
            scheduled_event_id: 7,
        }],
    );
    request.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
        scope: None,
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
    });
    let completed = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    let pending = completed.next_state.pending_workflow_task.unwrap();
    assert_eq!(pending.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert!(pending.started_event_id.is_some());
    assert!(
        !completed
            .dispatch_ops
            .iter()
            .any(|op| matches!(op, DispatchOp::EnqueueWorkflowTask { .. }))
    );
}

#[test]
fn completion_inline_speculative_materialization_uses_pre_completion_queue() {
    for set_sticky in [false, true] {
        let state = admit_update(make_open_state_with_started_wft(), "new");
        let mut request = speculative_completion_request(&state, Vec::new());
        request.sticky = Some(tokeira_kernel::StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("old-cache".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        request.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        });
        let state = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap()
            .next_state;
        let mut request = speculative_completion_request(
            &state,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        );
        request.sticky = set_sticky.then(|| tokeira_kernel::StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("new-cache".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        let completed = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        let queue = completed
            .history_events
            .iter()
            .find_map(|event| match &event.kind {
                HistoryEventKind::WorkflowTaskScheduled { task_queue, .. } => Some(task_queue),
                _ => None,
            })
            .expect("materialized schedule");
        assert_eq!(queue, &TaskQueueName("old-cache".into()));
    }
}

fn sticky_request(state: &WorkflowState) -> WorkflowTaskCompletedRequest {
    let mut request = speculative_completion_request(state, vec![]);
    request.sticky = Some(tokeira_kernel::StickySpec {
        legacy_deployment: false,
        queue: TaskQueueName("cache".into()),
        schedule_to_start_timeout: Duration::seconds(5),
    });
    request
}

fn check_displaced_completion(
    state: WorkflowState,
    mut request: WorkflowTaskCompletedRequest,
    check_path: impl Fn(&Transition),
) {
    let version = |deployment: &str, build: &str| WorkerDeploymentVersionRef {
        deployment_name: deployment.into(),
        build_id: build.into(),
    };
    request.deployment_version = Some(version("workers", "v1"));
    request.versioning_behavior = VersioningBehavior::AutoUpgrade;
    for target in [
        VersionTarget::Unversioned,
        VersionTarget::Deployment(version("workers", "v2")),
        VersionTarget::Deployment(version("other", "v1")),
    ] {
        let mut state = state.clone();
        state.apply_wft_versioning(
            request.versioning_behavior,
            request.deployment_version.clone(),
            None,
        );
        state.start_version_transition(target.clone(), 2).unwrap();
        let completed = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request.clone()),
            )
            .unwrap();
        check_path(&completed);
        let next = &completed.next_state;
        assert_eq!(
            next.versioning_info.as_ref().unwrap().version_transition,
            Some(target)
        );
        assert!(next.sticky.is_none());
        let pending = next.pending_workflow_task.as_ref().unwrap();
        assert!(pending.schedule_to_start_deadline.is_none());
        assert!(completed.dispatch_ops.iter().any(|op| matches!(op,
            DispatchOp::EnqueueWorkflowTask { queue, sticky_preferred: None, speculative: false, .. }
                if queue.task_queue == next.task_queue
        )));
    }
}

#[test]
fn deprecated_deployment_keeps_sticky_during_a_move_to_unversioned() {
    let mut state = make_open_state_with_started_wft();
    let named = WorkerDeploymentVersionRef {
        deployment_name: "workers".into(),
        build_id: "v1".into(),
    };
    state.apply_wft_versioning(VersioningBehavior::AutoUpgrade, Some(named.clone()), None);
    state
        .start_version_transition(VersionTarget::Unversioned, 2)
        .unwrap();
    let mut request = sticky_request(&state);
    request.sticky.as_mut().unwrap().legacy_deployment = true;
    request.deployment_version = Some(named.clone());
    request.versioning_behavior = VersioningBehavior::AutoUpgrade;
    let completed = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    assert_eq!(completed.next_state.sticky.unwrap().sticky_queue.0, "cache");
    assert!(completed.history_events.iter().any(|event| matches!(&event.kind,
        HistoryEventKind::WorkflowTaskCompleted { deployment_version: Some(version), .. } if version == &named)));
}

#[test]
fn deprecated_deployment_finishes_a_named_move_before_setting_sticky() {
    let mut state = make_open_state_with_started_wft();
    let named = WorkerDeploymentVersionRef {
        deployment_name: "workers".into(),
        build_id: "v1".into(),
    };
    state
        .start_version_transition(VersionTarget::Deployment(named.clone()), 2)
        .unwrap();
    let mut request = sticky_request(&state);
    request.sticky.as_mut().unwrap().legacy_deployment = true;
    request.deployment_version = Some(named);
    request.versioning_behavior = VersioningBehavior::AutoUpgrade;
    let completed = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    assert_eq!(completed.next_state.sticky.unwrap().sticky_queue.0, "cache");
    assert!(
        completed
            .next_state
            .versioning_info
            .unwrap()
            .version_transition
            .is_none()
    );
}

#[test]
fn recorded_completion_cannot_restore_sticky_during_a_move() {
    let state = make_open_state_with_started_wft();
    let request = sticky_request(&state);
    check_displaced_completion(state, request, |completed| {
        assert!(
            completed
                .history_events
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
        );
    });
}

#[test]
fn expired_heartbeat_cannot_restore_sticky_during_a_move() {
    let mut state = make_open_state_with_started_wft();
    let mut request = sticky_request(&state);
    state
        .pending_workflow_task
        .as_mut()
        .unwrap()
        .original_scheduled_at = Some(now());
    request.heartbeat.wire_empty = true;
    request.force_new_workflow_task = true;
    request.now += request.heartbeat.timeout + Duration::seconds(1);
    check_displaced_completion(state, request, |completed| {
        assert!(completed.workflow_task_heartbeat_timed_out);
    });
}

#[test]
fn discarded_speculative_completion_cannot_restore_sticky_during_a_move() {
    let state = start_pending_task(admit_update(
        make_quiescent_state_after_first_wft(),
        "update",
    ))
    .next_state;
    let request = sticky_request(&state);
    check_displaced_completion(state, request, |completed| {
        assert!(completed.dispatch_ops.iter().any(|op| matches!(
            op,
            DispatchOp::RecordSpeculativeOutcome {
                committed: false,
                ..
            }
        )));
    });
}

#[test]
fn matching_speculative_completion_can_set_sticky_while_the_move_is_pending() {
    let named = WorkerDeploymentVersionRef {
        deployment_name: "workers".into(),
        build_id: "v1".into(),
    };
    for target in [
        VersionTarget::Unversioned,
        VersionTarget::Deployment(named.clone()),
    ] {
        let mut state = start_pending_task(admit_update(
            make_quiescent_state_after_first_wft(),
            "update",
        ))
        .next_state;
        if target == VersionTarget::Unversioned {
            state.apply_wft_versioning(VersioningBehavior::AutoUpgrade, Some(named.clone()), None);
        }
        state.start_version_transition(target.clone(), 2).unwrap();
        let mut request = sticky_request(&state);
        request.deployment_version = target.deployment().cloned();
        if request.deployment_version.is_some() {
            request.versioning_behavior = VersioningBehavior::AutoUpgrade;
        }
        let completed = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        assert_eq!(completed.next_state.sticky.unwrap().sticky_queue.0, "cache");
        assert_eq!(
            completed
                .next_state
                .versioning_info
                .unwrap()
                .version_transition,
            Some(target)
        );
    }
}

#[test]
fn sticky_completion_requires_the_assigned_legacy_build_when_present() {
    for build in ["assigned", "old"] {
        let mut state = make_open_state_with_started_wft();
        state.build_id = Some(tokeira_types::BuildId("assigned".into()));
        let mut request = sticky_request(&state);
        request.worker_version = Some(WorkflowTaskWorkerVersion {
            stamp: Some(WorkerVersionStamp {
                build_id: build.into(),
                use_versioning: true,
            }),
            ..Default::default()
        });
        let completed = kernel()
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        assert_eq!(completed.next_state.sticky.is_some(), build == "assigned");
    }
}

#[test]
fn completion_inline_drop_with_transition_schedules_normal_successor() {
    let state = admit_update(make_quiescent_state_after_first_wft(), "update");
    let mut state = start_pending_task(state).next_state;
    state
        .start_version_transition(
            VersionTarget::Deployment(WorkerDeploymentVersionRef {
                deployment_name: "workers".into(),
                build_id: "next".into(),
            }),
            1,
        )
        .unwrap();
    let mut request = speculative_completion_request(
        &state,
        vec![WorkflowCommand::ProtocolMessage {
            message_id: "reject".into(),
            body: UpdateProtocolBody::Rejected {
                update_id: "update".into(),
                failure: payload("reject"),
                has_request: true,
            },
        }],
    );
    request.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
        scope: None,
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
    });
    let completed = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    let pending = completed
        .next_state
        .pending_workflow_task
        .expect("transition still needs a successor after speculative drop");
    assert_eq!(pending.task_type, tokeira_kernel::WorkflowTaskType::Normal);
    assert!(pending.started_event_id.is_none());
}

fn eager_command(id: &str, eager: bool, compatible: bool, retry: bool) -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: id.into(),
        activity_type: "eager-type".into(),
        task_queue: TaskQueueName("activities".into()),
        input: Payloads::default(),
        header: None,
        request_eager_execution: eager,
        use_workflow_build_id: compatible,
        retry_policy: retry.then(|| tokeira_types::RetryPolicy {
            initial_interval: Duration::ZERO,
            backoff_coefficient: 1.0,
            maximum_interval: None,
            maximum_attempts: 3,
            non_retryable_error_types: Vec::new(),
        }),
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: Some(Duration::minutes(5)),
        schedule_to_start_timeout: None,
        start_to_close_timeout: Some(Duration::minutes(1)),
        heartbeat_timeout: Some(Duration::seconds(10)),
        priority: None,
    }
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]

    // Feature: v132-worker-deployments, Property 16
    // Live, replayed and reset activities follow later stamps and assignments only when requested.
    #[test]
    fn worker_history_reset_preserves_each_schedule(
        assigned in proptest::bool::ANY, flag in proptest::bool::ANY, build in "[a-z]{1,16}"
    ) {
        let mut start = make_start_request();
        start.reserved_poller_identity = Some(tokeira_kernel::ReservedPollerIdentity {
            identity: WorkerIdentity("workflow".into()),
            worker_version: Some(WorkerVersionStamp { build_id: build.clone(), use_versioning: assigned }),
            target: None,
        });
        let first = kernel().apply(LoadedRun::Absent, Command::Start(start.clone())).unwrap();
        let mut history = first.history_events.to_vec();
        let mut request = speculative_completion_request(&first.next_state,
            vec![eager_command("one", false, flag, false), eager_command("two", false, !flag, false)]);
        request.force_new_workflow_task = true;
        let completion = kernel().apply(LoadedRun::Existing(first.next_state), Command::WorkflowTaskCompleted(request)).unwrap();
        history.extend(completion.history_events);
        let mut context = replay_context_from_start(&start);
        context.run_key = RunKey::new();
        context.run_id = RunId::new();
        let rebuilt = kernel().replay_history_prefix(context.clone(), &history).unwrap();
        let mut reset = make_reset_request();
        reset.new_run_id = context.run_id;
        reset.fork_event_id = rebuilt.last_event_id + 1;
        let fork = kernel().prepare_reset_fork(rebuilt, tokeira_kernel::ResetFork {
            base_run_id: start.run_id, request: reset, reapply: Vec::new(),
            workflow_task_failure: payload("reset"), activity_failures: BTreeMap::new(),
            history_size_bytes: 0, advice_policy: start.advice_policy,
        }).unwrap();
        for (id, choice) in [("one",flag),("two",!flag)] {
            let activity = &fork.next_state.activities[id];
            let expected = (choice && assigned).then_some(tokeira_kernel::ActivityBuildAssignment::Workflow);
            proptest::prop_assert_eq!(&activity.worker_versioning.assignment, &expected);
            for state in [&completion.next_state, &fork.next_state] {
                let queue = state.activity_dispatch_queue(&state.activities[id]);
                proptest::prop_assert_eq!(queue.build_id.as_ref().map(|id| id.0.as_str()), (choice && assigned).then_some(build.as_str()));
                proptest::prop_assert_eq!(&queue.task_queue, &activity.task_queue);
            }
        }
        for mut state in [completion.next_state, fork.next_state] {
            for (assignment, opted_in) in [(None, true), (Some("new"), true), (None, false)] {
                state.build_id = assignment.map(|id| tokeira_types::BuildId(id.into()));
                state.versioning_info.get_or_insert_default().most_recent_worker_version_stamp =
                    Some(WorkerVersionStamp { build_id: "stamp".into(), use_versioning: opted_in });
                for (id, choice) in [("one", flag), ("two", !flag)] {
                    let queue = state.activity_dispatch_queue(&state.activities[id]);
                    let expected = assignment.or(opted_in.then_some("stamp")).filter(|_| choice);
                    proptest::prop_assert_eq!(queue.build_id.as_ref().map(|id| id.0.as_str()), expected);
                }
            }
        }
    }
}

#[test]
fn worker_history_sticky_poll_suppresses_only_versioned_builds() {
    for (sticky, versioned) in [(true, true), (true, false), (false, true)] {
        let stamp = WorkerVersionStamp {
            build_id: "b".into(),
            use_versioning: versioned,
        };
        let transition = start_with_sticky_affinity(sticky, Some(stamp.clone()));
        let HistoryEventKind::WorkflowTaskStarted { worker_version, .. } =
            &transition.history_events[0].kind
        else {
            panic!("expected workflow start")
        };
        assert_eq!(
            worker_version.as_ref(),
            (!(sticky && versioned)).then_some(&stamp)
        );
    }
}

#[test]
fn worker_history_fabricated_retry_recovers_the_last_versioned_build() {
    let mut state = make_open_state_with_activity("a");
    let activity = state.activities.get_mut("a").unwrap();
    activity.attempt = 2;
    activity.retry_policy = Some(retry_policy());
    let build = tokeira_types::BuildId("b".into());
    activity.worker_versioning.assignment = Some(
        tokeira_kernel::ActivityBuildAssignment::Independent(build.clone()),
    );
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::ActivityCompletedById(tokeira_kernel::ActivityCompletedByIdRequest {
                activity_id: "a".into(),
                result: Payloads::default(),
                worker_identity: Some(WorkerIdentity("caller".into())),
                request: request_context("complete"),
                now: now(),
            }),
        )
        .unwrap();
    assert!(matches!(
        &transition.history_events[0].kind,
        HistoryEventKind::ActivityTaskStartedWithVersion { worker_version, attempt: 2, .. }
        if worker_version == &WorkerVersionStamp::versioned(&build)
    ));
    assert!(matches!(
        transition.history_events[1].kind,
        HistoryEventKind::ActivityTaskCompleted { .. }
    ));
}

#[test]
fn worker_history_transient_activity_uses_response_then_versioned_build() {
    for versioned in [true, false] {
        let poll = WorkerVersionStamp {
            build_id: "poll".into(),
            use_versioning: versioned,
        };
        for response in [
            None,
            Some(WorkerVersionStamp::default()),
            Some(WorkerVersionStamp {
                build_id: "reply".into(),
                use_versioning: false,
            }),
        ] {
            let mut state = make_open_state_with_activity("a");
            state.activities.get_mut("a").unwrap().retry_policy = Some(retry_policy());
            let started = kernel()
                .apply_activity_started(
                    LoadedRun::Existing(state),
                    tokeira_kernel::ActivityStartRequest {
                        request_id: None,
                        activity_id: "a".into(),
                        identity: WorkerIdentity("worker".into()),
                        principal: None,
                        deployment: None,
                        worker_version: Some(poll.clone()),
                        mode: tokeira_kernel::ActivityStartMode::Poll,
                        now: now(),
                    },
                )
                .unwrap();
            assert!(started.history_events.is_empty());
            let closed = kernel()
                .apply(
                    LoadedRun::Existing(started.next_state),
                    Command::ActivityResolved(ActivityResolvedRequest {
                        activity_id: "a".into(),
                        worker_version: response.clone(),
                        worker_identity: None,
                        resolution: tokeira_kernel::ActivityResolution::Completed {
                            result: Payloads::default(),
                        },
                        request: request_context("complete"),
                        now: now(),
                    }),
                )
                .unwrap();
            let stamp = match &closed.history_events[0].kind {
                HistoryEventKind::ActivityTaskStartedWithVersion {
                    worker_version,
                    build_id_redirect_counter: 0,
                    ..
                } => Some(worker_version),
                HistoryEventKind::ActivityTaskStarted { .. } => None,
                other => panic!("expected activity start, got {other:?}"),
            };
            assert_eq!(
                stamp,
                response.as_ref().or_else(|| versioned.then_some(&poll))
            );
        }
    }
}

// Independent oracle: command intent, configured policy, versioning and final
// survival determine the eager set; rows/offers must have no enqueue source.
fn eager_completion_case(
    enabled: bool,
    version: u8,
    compatible: bool,
    paused: bool,
    ending: u8,
    retry: bool,
    count: usize,
) {
    let mut state = make_open_state_with_started_wft();
    if paused {
        state.status = tokeira_types::ExecutionStatus::Paused;
    }
    if version == 2 {
        state.build_id = Some(tokeira_types::BuildId("assigned".into()));
    }
    if version == 3 {
        state.deployment = Some(tokeira_types::DeploymentId("deployment".into()));
        state.build_id = Some(tokeira_types::BuildId("worker".into()));
    }
    let mut commands: Vec<_> = (0..count)
        .map(|i| eager_command(&format!("eager-{i}"), true, compatible, retry))
        .collect();
    commands.push(eager_command("ordinary", false, false, retry));
    if ending == 1 {
        commands.push(WorkflowCommand::RequestCancelActivity {
            scheduled_event_id: state.last_event_id + 2,
        });
    }
    if ending == 2 {
        commands.push(WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        });
    }
    let mut request = speculative_completion_request(&state, commands);
    request.eager_activities.enabled = enabled;
    for i in 0..count {
        request.eager_activities.request_ids.insert(
            format!("eager-{i}"),
            tokeira_types::Uuid::from_u128(i as u128 + 1),
        );
    }
    if version == 1 || version == 3 {
        request.worker_version = Some(WorkflowTaskWorkerVersion {
            binary_checksum: String::new(),
            stamp: Some(WorkerVersionStamp {
                build_id: "worker".into(),
                use_versioning: true,
            }),
        });
    }
    if version == 3 {
        request.versioning_behavior = tokeira_kernel::VersioningBehavior::Pinned;
        request.deployment_version = Some(tokeira_kernel::WorkerDeploymentVersionRef {
            deployment_name: "deployment".into(),
            build_id: "worker".into(),
        });
    }
    let now = request.now;
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    let expected =
        enabled && !paused && ending != 2 && (version == 0 || version == 3 || compatible);
    for i in 0..count {
        let id = format!("eager-{i}");
        let started = expected && !(ending == 1 && i == 0);
        let activity = transition.next_state.activities.get(&id);
        assert_eq!(activity.is_some_and(|a| a.started_at.is_some()), started);
        let enqueued = transition.dispatch_ops.iter().any(|op| matches!(op, tokeira_kernel::DispatchOp::EnqueueActivityTask { activity_id, .. } if *activity_id == id));
        if activity.is_some() && ending != 2 {
            assert_eq!(enqueued, !paused && !started);
        }
        if started || paused {
            assert!(!enqueued);
        }
        if started {
            let activity = activity.unwrap();
            let receipt = &transition.next_state.activity_start_receipts[&id];
            assert_eq!(
                receipt.request_id,
                tokeira_types::Uuid::from_u128(i as u128 + 1)
            );
            assert_eq!(receipt.offered_stamp, 0);
            assert_eq!(receipt.attempt, 1);
            assert_eq!(activity.stamp, 1);
            assert_eq!(activity.started_at, Some(now));
            assert_eq!(
                activity.started_identity.as_ref(),
                Some(&receipt.worker_identity)
            );
            assert_eq!(receipt.schedule_event_id, activity.schedule_event_id);
            assert_eq!(receipt.selected_queue.task_queue.0, "activities");
            let persisted = transition
                .history_events
                .iter()
                .find_map(|event| match &event.kind {
                    HistoryEventKind::ActivityTaskStartedWithVersion {
                        activity_id,
                        worker_version,
                        build_id_redirect_counter: 0,
                        ..
                    } if activity_id == &id => Some(worker_version),
                    _ => None,
                });
            let expected = state
                .assigned_build_id()
                .map(WorkerVersionStamp::versioned)
                .unwrap_or_default();
            assert_eq!(persisted, (!retry).then_some(&expected));
        }
    }
    assert_eq!(
        transition.next_state.transition_seq.0,
        state.transition_seq.0 + 1
    );
}

#[test]
fn completion_eager_eligibility_and_survival_matrix() {
    for version in 0..4 {
        for compatible in [false, true] {
            for paused in [false, true] {
                for ending in 0..3 {
                    eager_completion_case(true, version, compatible, paused, ending, true, 5);
                }
            }
        }
    }
    eager_completion_case(false, 0, false, false, 0, false, 5);
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]
    // Feature: activity-dispatch, Property 7
    // Feature: activity-dispatch, Property 12
    // Feature: edge-eager-dispatch, Property 8
    // Feature: edge-eager-dispatch, Property 9
    // Feature: edge-eager-dispatch, Property 12
    #[test]
    fn completion_eager_atomic_eligibility_properties(
        enabled in proptest::prelude::any::<bool>(), version in 0u8..4,
        compatible in proptest::prelude::any::<bool>(), paused in proptest::prelude::any::<bool>(),
        ending in 0u8..3, retry in proptest::prelude::any::<bool>(), count in 1usize..9,
    ) {
        eager_completion_case(enabled, version, compatible, paused, ending, retry, count);
    }
}

#[test]
fn completion_inline_deployment_routing_build_is_not_assigned_build() {
    let mut state = make_open_state_with_started_wft();
    state.deployment = Some(tokeira_types::DeploymentId("deployment".into()));
    state.build_id = Some(tokeira_types::BuildId("routing-build".into()));
    let mut request = speculative_completion_request(&state, Vec::new());
    request.force_new_workflow_task = true;
    request.worker_version = Some(WorkflowTaskWorkerVersion {
        binary_checksum: String::new(),
        stamp: Some(WorkerVersionStamp {
            build_id: "different".into(),
            use_versioning: true,
        }),
    });
    request.inline_workflow_task = Some(tokeira_kernel::CompletionWorkflowTaskStart {
        scope: None,
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
    });
    let transition = kernel()
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap();
    assert!(
        transition
            .next_state
            .pending_workflow_task
            .unwrap()
            .started_event_id
            .is_some()
    );
}

#[test]
fn legacy_schedule_command_defaults_use_workflow_build_id() {
    let command = eager_command("a", true, false, false);
    let mut encoded = serde_json::to_value(&command).unwrap();
    encoded["ScheduleActivity"]
        .as_object_mut()
        .unwrap()
        .remove("use_workflow_build_id");
    assert_eq!(
        serde_json::from_value::<WorkflowCommand>(encoded).unwrap(),
        command
    );
}

#[path = "support/workflow_task_heartbeat.rs"]
mod workflow_task_heartbeat;

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 1
    // Count starts by initiation, but reject cancels by ID in command order.
    #[test]
    fn child_batch_admission_matches_command_order(
        batch in proptest::collection::vec((0u8..4, 0usize..3, 0usize..2, 0usize..4, proptest::bool::ANY, proptest::bool::ANY), 1..13),
        limit in 0usize..7,
    ) {
        let (start, mut history, pending) = run_with_pending_child();
        let live = absorb(&mut history, start_pending_wft(pending));
        let namespaces = [live.namespace_id, NamespaceId::new()];
        let mut commands = Vec::new();
        let mut starts = Vec::new();
        let mut external = Vec::new();
        let mut refusal = None;
        for (kind, id, ns, policy, child_workflow_only, pinned) in batch {
            let name = ["child-a", "child-b", "child-c"][id];
            let target_namespace_id = namespaces[ns];
            let target_workflow_id = WorkflowId(name.into());
            let target_run_id = pinned.then(RunId::new);
            commands.push(match kind {
                0 | 1 => {
                    if limit > 0 && live.children.len() + starts.len() >= limit {
                        refusal.get_or_insert(WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded);
                    }
                    let mut cmd = start_child(name);
                    if let WorkflowCommand::StartChildWorkflow { namespace_id, reuse_policy, .. } = &mut cmd {
                        *namespace_id = target_namespace_id;
                        *reuse_policy = [
                            WorkflowIdReusePolicy::AllowDuplicate,
                            WorkflowIdReusePolicy::AllowDuplicateFailedOnly,
                            WorkflowIdReusePolicy::RejectDuplicate,
                            WorkflowIdReusePolicy::TerminateIfRunning,
                        ][policy];
                        starts.push((target_workflow_id, target_namespace_id, *reuse_policy));
                    }
                    cmd
                }
                2 => {
                    if starts.iter().any(|(wid, _, _)| wid == &target_workflow_id) {
                        refusal.get_or_insert(WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes);
                    }
                    let reason = if policy == 0 { String::new() } else { format!("stop {name} ✓") };
                    external.push((false, child_workflow_only, reason.clone()));
                    WorkflowCommand::RequestCancelExternalWorkflowExecution {
                        reason, child_workflow_only, target_namespace_id, target_namespace: None,
                        target_workflow_id, target_run_id, control: "cancel".into(),
                    }
                }
                _ => {
                    external.push((true, child_workflow_only, String::new()));
                    WorkflowCommand::SignalExternalWorkflowExecution {
                        child_workflow_only, target_namespace_id, target_namespace: None,
                        target_workflow_id, target_run_id, control: "signal".into(),
                        signal_name: "poke".into(), input: Payloads::default(), header: None,
                    }
                }
            });
        }
        let result = complete_started_wft(&live, commands, (limit > 0).then_some(limit), false);
        if let Some(expected) = refusal {
            assert!(matches!(result, Err(Reject::InvalidCommandAttributes { cause, .. }) if cause == expected));
        } else {
            let result = result.unwrap();
            assert_eq!(dispatched_ids(&result), initiated_ids(&result));
            let mut actual_starts = Vec::new();
            let mut actual_external = Vec::new();
            for event in &result.history_events {
                if let Some(policy) = event.kind.child_reuse_policy() {
                    let child = &result.next_state.children[&event.event_id];
                    actual_starts.push((child.child_workflow_id.clone(), child.namespace_id, policy));
                }
                let signal = result.next_state.pending_external_signals.contains_key(&event.event_id);
                if signal || result.next_state.pending_external_cancels.contains_key(&event.event_id) {
                    actual_external.push((signal, event.kind.child_workflow_only(), event.kind.external_cancel_reason().to_owned()));
                }
            }
            assert_eq!(actual_starts, starts);
            assert_eq!(actual_external, external);
            let live = absorb(&mut history, result);
            let replay = kernel().replay_history_prefix(replay_context_from_start(&start), &history).unwrap();
            assert_eq!(live.children, replay.children);
            assert_eq!(live.pending_external_signals, replay.pending_external_signals);
            assert_eq!(live.pending_external_cancels, replay.pending_external_cancels);
        }
    }
}
