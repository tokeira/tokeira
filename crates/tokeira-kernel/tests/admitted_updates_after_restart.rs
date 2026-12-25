//! `admitted-updates-after-restart` in the kernel. Once the runtime has
//! forgotten a run's lost updates, the run keeps only the admitted updates it
//! can deliver; a follow-up speculative task carries something; in flight is
//! held, history-admitted and accepted; and history admission follows the run
//! through its reset, its replay, the worker's answers and its close.
// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashSet};

use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    AdmittedUpdateRequest, BasicKernel, Command, ContinueAsNewAdvicePolicy, HistoryEvent,
    LoadedRun, PendingUpdate, PendingWorkflowTask, Reject, ReplayContext, StartRequest,
    StartWorkflowTaskRequest, TerminateRequest, Transition, UpdateProtocolBody, UpdateRequest,
    WorkflowCommand, WorkflowState, WorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits,
    WorkflowTaskFailedCause, WorkflowTaskFailedRequest, WorkflowTaskType,
    event::HistoryEventKind,
    forget_lost_updates,
    kernel::Kernel,
    limits::{UpdateLimit, UpdateLimitExceeded, UpdateLimits},
};
use tokeira_types::{
    ExecutionStatus, Headers, LogicalTaskSeq, Memo, NamespaceId, Payload, Payloads, RequestContext,
    RequestId, RunId, RunKey, SearchAttributes, ShardEpoch, TaskQueueName, TransitionSeq,
    WorkerIdentity, WorkflowId, WorkflowTaskToken, WorkflowType,
};

fn now() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
}

fn payloads(data: &str) -> Payloads {
    Payloads(vec![Payload::new(data.as_bytes().to_vec())])
}

fn request(id: &str) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        caller_identity: Some("tester".into()),
        principal: None,
        received_at: now(),
    }
}

/// An open run with 14 events and no pending workflow task.
fn open_state() -> WorkflowState {
    let now = now();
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
        memo: Memo(BTreeMap::new()),
        search_attributes: SearchAttributes(BTreeMap::new()),
        workflow_execution_timeout: Some(Duration::minutes(5)),
        workflow_run_timeout: Some(Duration::minutes(1)),
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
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
        admitted_updates: HashSet::new(),
        history_admitted_updates: BTreeSet::new(),
        held_update_callbacks: Default::default(),
        completed_updates: BTreeSet::new(),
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
        request_id_infos: BTreeMap::new(),
        buffered_events: Vec::new(),
        auto_reset_points: Vec::new(),
    }
}

/// `state` with an attempt-1 workflow task of `task_type` scheduled at 13 and,
/// when `started`, started at 14.
fn with_task(
    mut state: WorkflowState,
    task_type: WorkflowTaskType,
    started: bool,
) -> WorkflowState {
    state.pending_workflow_task = Some(PendingWorkflowTask {
        original_scheduled_at: None,
        advice: Default::default(),
        task_type,
        schedule_to_start_deadline: None,
        target_worker_deployment_version_changed: false,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
        logical_seq: LogicalTaskSeq(30),
        scheduled_event_id: 13,
        scheduled_at: state.started_at,
        started_event_id: started.then_some(14),
        started_at: started.then(|| state.started_at + Duration::seconds(1)),
        attempt: 1,
    });
    state.next_workflow_task_seq = LogicalTaskSeq(31);
    state
}

/// `state` holding `held` and `history_admitted` as its admitted updates, the
/// latter recorded by WorkflowExecutionUpdateAdmitted events, and `accepted`.
fn with_updates(
    mut state: WorkflowState,
    held: &BTreeSet<String>,
    history_admitted: &BTreeSet<String>,
    accepted: usize,
) -> WorkflowState {
    state.admitted_updates = held.iter().chain(history_admitted).cloned().collect();
    state.history_admitted_updates = history_admitted.clone();
    for index in 0..accepted {
        let update_id = format!("accepted-{index}");
        state.pending_updates.insert(
            update_id.clone(),
            PendingUpdate {
                update_id,
                accepted_event_id: 3,
                name: "handler".into(),
            },
        );
    }
    state
}

fn start_request() -> StartRequest {
    let run_id = RunId::new();
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("restarted-workflow".into());
    StartRequest {
        advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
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
        workflow_task_timeout: Duration::seconds(10),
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
        request: request("start"),
        now: now(),
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

/// Start the run's pending workflow task, as a worker's poll does.
fn start_task(state: &WorkflowState, index: usize) -> Transition {
    let logical_seq = state.pending_workflow_task.as_ref().unwrap().logical_seq;
    BasicKernel
        .apply(
            LoadedRun::Existing(state.clone()),
            Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: format!("start-task-{index}"),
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

/// A completion of the run's started workflow task, which delivered
/// `delivered` as protocol messages.
fn completion(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
    delivered: Vec<String>,
    total_updates: usize,
) -> Command {
    let pending = state.pending_workflow_task.as_ref().unwrap();
    Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
        token: WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending.started_event_id.unwrap(),
            attempt: pending.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        client_discards_speculative_with_events: false,
        identity: WorkerIdentity("worker".into()),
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
        limits: WorkflowTaskCompletionLimits {
            total_updates,
            ..WorkflowTaskCompletionLimits::default()
        },
        delivered_update_ids: delivered,
        request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
        now: now(),
    })
}

fn update_command(update_id: &str, limits: UpdateLimits, readmit: bool) -> Command {
    Command::Update(UpdateRequest {
        update_id: update_id.into(),
        update_name: "handler".into(),
        input: payloads("update"),
        request: request(&format!("update-{update_id}")),
        now: now(),
        limits,
        request_bytes: 0,
        in_flight_request_bytes: 0,
        readmit,
        callbacks_without_request_id: false,
    })
}

const UNLIMITED: UpdateLimits = UpdateLimits {
    in_flight: 0,
    in_flight_payloads: 0,
    total: 0,
};

fn message(index: usize, body: UpdateProtocolBody) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("message-{index}"),
        body,
    }
}

fn accepted(update_id: &str) -> UpdateProtocolBody {
    UpdateProtocolBody::Accepted {
        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
            update_id.to_string(),
            "handler".to_string(),
            payloads("update"),
        )),
        update_id: update_id.into(),
        sequencing_event_id: 1,
    }
}

fn rejected(update_id: &str) -> UpdateProtocolBody {
    UpdateProtocolBody::Rejected {
        update_id: update_id.into(),
        failure: Payload::new(b"rejected".to_vec()),
        has_request: true,
    }
}

fn requestless_rejection(update_id: &str) -> UpdateProtocolBody {
    UpdateProtocolBody::Rejected {
        update_id: update_id.into(),
        failure: Payload::new(b"rejected".to_vec()),
        has_request: false,
    }
}

fn update_admitted(update_id: &str) -> HistoryEventKind {
    HistoryEventKind::WorkflowExecutionUpdateAdmitted {
        update_id: update_id.into(),
        update_name: "handler".into(),
        input: payloads("update"),
    }
}

fn replay(state: &WorkflowState, history: &[HistoryEvent]) -> WorkflowState {
    BasicKernel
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
                first_run_started_at: state.first_run_started_at,
            },
            history,
        )
        .unwrap()
}

fn update_refusal(result: Result<Transition, Reject>) -> Option<UpdateLimit> {
    match result {
        Err(Reject::UpdateLimitExceeded(UpdateLimitExceeded { limit, .. })) => Some(limit),
        _ => None,
    }
}

fn ids(prefix: &'static str) -> impl Strategy<Value = BTreeSet<String>> {
    proptest::collection::btree_set(
        (0u8..6).prop_map(move |index| format!("{prefix}-{index}")),
        0..4,
    )
}

fn task_type() -> impl Strategy<Value = WorkflowTaskType> {
    prop_oneof![
        Just(WorkflowTaskType::Normal),
        Just(WorkflowTaskType::Speculative)
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: admitted-updates-after-restart, Property 1: The run keeps only the admitted updates it can deliver
    #[test]
    fn the_run_keeps_only_the_admitted_updates_it_can_deliver(
        held in ids("held"),
        lost in ids("lost"),
        history_admitted in ids("reapplied"),
        task in proptest::option::of((task_type(), any::<bool>())),
    ) {
        let mut state = with_updates(open_state(), &held, &history_admitted, 0);
        state.admitted_updates.extend(lost.iter().cloned());
        if let Some((task_type, started)) = task {
            state = with_task(state, task_type, started);
        }
        forget_lost_updates(&mut state, |update_id| held.contains(update_id));

        let mut deliverable = held.clone();
        deliverable.extend(history_admitted.iter().cloned());
        prop_assert_eq!(
            state.admitted_updates.iter().cloned().collect::<BTreeSet<_>>(),
            deliverable.clone()
        );
        prop_assert_eq!(&state.history_admitted_updates, &history_admitted);
        let dropped = task == Some((WorkflowTaskType::Speculative, false)) && held.is_empty();
        prop_assert_eq!(state.pending_workflow_task.is_some(), task.is_some() && !dropped);

        // The next command's transition carries the forget, and records nothing
        // for it: a new update's admission records no event either.
        let transition = BasicKernel
            .apply(LoadedRun::Existing(state), update_command("next", UNLIMITED, false))
            .unwrap();
        deliverable.insert("next".into());
        prop_assert_eq!(
            transition.next_state.admitted_updates.iter().cloned().collect::<BTreeSet<_>>(),
            deliverable
        );
        prop_assert_eq!(&transition.next_state.history_admitted_updates, &history_admitted);
        prop_assert!(transition.history_events.is_empty());
    }

    // Feature: admitted-updates-after-restart, Property 3: A follow-up task carries something
    #[test]
    fn a_follow_up_task_carries_something(
        held in ids("held"),
        history_admitted in ids("reapplied"),
        delivered_count in 0usize..4,
        task_type in task_type(),
    ) {
        let delivered = held.iter().take(delivered_count).cloned().collect::<Vec<_>>();
        let state = with_task(
            with_updates(open_state(), &held, &history_admitted, 0),
            task_type,
            true,
        );
        let finished = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(&state, Vec::new(), delivered.clone(), 0),
            )
            .unwrap()
            .next_state;
        // Only a held update the completed task didn't deliver needs a message.
        let undelivered = held.len() > delivered.len();
        prop_assert_eq!(
            finished
                .pending_workflow_task
                .as_ref()
                .is_some_and(|task| task.task_type == WorkflowTaskType::Normal),
            undelivered
        );
        prop_assert_eq!(finished.pending_workflow_task.is_some(), undelivered);
        prop_assert_eq!(&finished.history_admitted_updates, &history_admitted);
    }

    // Feature: admitted-updates-after-restart, Property 4: In flight is held, history-admitted and accepted
    #[test]
    fn in_flight_is_held_history_admitted_and_accepted(
        held in ids("held"),
        history_admitted in ids("reapplied"),
        accepted_updates in 0usize..4,
        offset in -1i64..2,
    ) {
        let in_flight = held.len() + history_admitted.len() + accepted_updates;
        let state = with_updates(open_state(), &held, &history_admitted, accepted_updates);

        // The update limits: refused for in flight exactly at the limit.
        let limit = usize::try_from((in_flight as i64 + offset).max(1)).unwrap();
        let admission = BasicKernel.apply(
            LoadedRun::Existing(state.clone()),
            update_command("new", UpdateLimits { in_flight: limit, ..UNLIMITED }, false),
        );
        if in_flight >= limit {
            prop_assert_eq!(update_refusal(admission), Some(UpdateLimit::InFlight));
        } else {
            prop_assert!(admission.is_ok());
        }

        // A worker's re-admission: the total counts the same updates.
        let total = in_flight + 1;
        let started = with_task(state.clone(), WorkflowTaskType::Normal, true);
        let readmission = BasicKernel.apply(
            LoadedRun::Existing(started.clone()),
            completion(&started, vec![message(0, accepted("ghost"))], Vec::new(), total),
        );
        prop_assert!(readmission.is_ok(), "{readmission:?}");
        // A total of zero is no limit, so the run must hold something to be
        // at one.
        if in_flight > 0 {
            let at_total = BasicKernel.apply(
                LoadedRun::Existing(started.clone()),
                completion(&started, vec![message(0, accepted("ghost"))], Vec::new(), in_flight),
            );
            prop_assert_eq!(update_refusal(at_total), Some(UpdateLimit::Total));
        }

        // The continue-as-new advice, at its threshold and one short of it.
        let threshold = ContinueAsNewAdvicePolicy::V1_31_0.total_updates_suggest_threshold;
        for (short, suggested) in [(0, true), (1, false)] {
            let mut state = with_task(state.clone(), WorkflowTaskType::Normal, false);
            state.completed_update_count = threshold - u32::try_from(in_flight).unwrap() - short;
            let advice = start_task(&state, 0)
                .next_state
                .pending_workflow_task
                .unwrap()
                .advice;
            prop_assert_eq!(advice.suggest_continue_as_new, suggested);
        }
    }

    // Feature: admitted-updates-after-restart, Property 6: History admission follows the run
    #[test]
    fn history_admission_follows_the_run(
        reapplied in ids("reapplied"),
        answers in proptest::collection::vec(0u8..3, 6),
        closed in any::<bool>(),
    ) {
        let start = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start_request()))
            .unwrap();
        let mut history = start.history_events.to_vec();
        let mut state = start.next_state;
        let started = start_task(&state, 0);
        history.extend(started.history_events.iter().cloned());
        state = started.next_state;

        // The reset fails the started task and reapplies the updates.
        let pending = state.pending_workflow_task.clone().unwrap();
        let reset = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                    worker_version: None,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    failure_cause: WorkflowTaskFailedCause::ResetWorkflow,
                    failure_details: None,
                    worker_identity: WorkerIdentity("reset".into()),
                    request: request("reset"),
                    now: now(),
                    reset_reapply: reapplied.iter().map(|id| update_admitted(id)).collect(),
                    history_size_bytes: 0,
                    advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                    terminate_reason: None,
                }),
            )
            .unwrap();
        history.extend(reset.history_events.iter().cloned());
        state = reset.next_state;
        prop_assert_eq!(&state.history_admitted_updates, &reapplied);
        prop_assert_eq!(&replay(&state, &history).history_admitted_updates, &reapplied);

        // The worker accepts some, rejects some and leaves the rest, which
        // reach it in history: nothing was delivered as a message.
        let started = start_task(&state, 1);
        history.extend(started.history_events.iter().cloned());
        state = started.next_state;
        let mut remaining = reapplied.clone();
        let mut accepted_ids = BTreeSet::new();
        let mut commands = Vec::new();
        for (index, update_id) in reapplied.iter().enumerate() {
            match answers[index] {
                0 => {
                    commands.push(message(index, accepted(update_id)));
                    accepted_ids.insert(update_id.clone());
                }
                1 => commands.push(message(index, rejected(update_id))),
                _ => continue,
            }
            remaining.remove(update_id);
        }
        let answered = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(&state, commands, Vec::new(), 0),
            )
            .unwrap();
        history.extend(answered.history_events.iter().cloned());
        state = answered.next_state;
        prop_assert_eq!(&state.history_admitted_updates, &remaining);
        // A rejection writes no event, so the replay of the copied history
        // admits a rejected update again, as v1.31.0's rejection leaves
        // mutable state as it was (`RejectWorkflowExecutionUpdate`,
        // `mutable_state_impl.go:5388-5391 @ v1.31.0`).
        let mut replayed = reapplied.clone();
        replayed.retain(|update_id| !accepted_ids.contains(update_id));
        prop_assert_eq!(&replay(&state, &history).history_admitted_updates, &replayed);

        if closed {
            let terminated = BasicKernel
                .apply(
                    LoadedRun::Existing(state),
                    Command::Terminate(TerminateRequest {
                        first_execution_run_id: None,
                        reason: "done".into(),
                        details: None,
                        identity: "tester".into(),
                        links: Vec::new(),
                        request: request("terminate"),
                        now: now(),
                    }),
                )
                .unwrap();
            prop_assert!(terminated.next_state.history_admitted_updates.is_empty());
        }
    }
}

fn request_strategy() -> impl Strategy<Value = AdmittedUpdateRequest> {
    let bytes = || proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..6), 0..3);
    (
        "[a-z]{0,8}",
        proptest::option::of("[a-z]{0,6}"),
        "[a-z]{0,8}",
        bytes(),
        bytes(),
    )
        .prop_map(
            |(identity, header, request_id, completion_callbacks, links)| AdmittedUpdateRequest {
                update_id: "update".into(),
                identity,
                update_name: "handler".into(),
                header: header.map(|value| {
                    Headers(BTreeMap::from([(
                        "key".to_string(),
                        Payload::new(value.into_bytes()),
                    )]))
                }),
                input: Some(payloads("update")),
                request_id,
                completion_callbacks,
                links,
            },
        )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: v132-lifecycle-fidelity, Property 24: update events record what v1.32.0 records
    // The accepted event carries the request the completion names, whole,
    // unless a WorkflowExecutionUpdateAdmitted event of the run carries the
    // update, when it carries none; the completed event carries the worker's
    // identity (update/update.go:625-647, 775-785; update/registry.go:189-204;
    // historybuilder/event_factory.go:432-463 @ v1.32.0).
    #[test]
    fn update_events_record_the_request_and_the_workers_meta(
        request in request_strategy(),
        history_admitted in any::<bool>(),
        worker in "[a-z]{0,8}",
        sequencing_event_id in 1i64..13,
    ) {
        let request_id = request.request_id.clone();
        let id = BTreeSet::from(["update".to_string()]);
        let none = BTreeSet::new();
        let (held, reapplied) = if history_admitted { (&none, &id) } else { (&id, &none) };
        let state = with_task(
            with_updates(open_state(), held, reapplied, 0),
            WorkflowTaskType::Normal,
            true,
        );
        let transition = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(
                    &state,
                    vec![
                        message(0, UpdateProtocolBody::Accepted {
                            update_id: "update".into(),
                            accepted_request: Some(request.clone()),
                            sequencing_event_id,
                        }),
                        message(1, UpdateProtocolBody::Completed {
                            update_id: "update".into(),
                            result: payloads("result"),
                            failure: None,
                            identity: worker.clone(),
                            meta_update_id: Some("update".into()),
                        }),
                    ],
                    vec!["update".into()],
                    usize::MAX,
                ),
            )
            .unwrap();
        let update_events: Vec<_> = transition
            .history_events
            .iter()
            .filter(|event| matches!(
                event.kind,
                HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
                    | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. }
            ))
            .collect();
        prop_assert_eq!(update_events.len(), 2);
        prop_assert_eq!(
            &update_events[0].kind,
            &HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "update".into(),
                update_name: "handler".into(),
                accepted_request_sequencing_event_id: sequencing_event_id,
                accepted_request: (!history_admitted).then_some(request),
            }
        );
        prop_assert_eq!(
            &update_events[1].kind,
            &HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "update".into(),
                identity: worker,
                update_name: "handler".into(),
                accepted_event_id: update_events[0].event_id,
                outcome: tokeira_kernel::UpdateEventOutcome::Success(payloads("result")),
            }
        );
        prop_assert!(transition.next_state.history_admitted_updates.is_empty());
        // The accepted event that carries the request attaches the request's
        // id to the run; an empty id, or an event without the request,
        // attaches nothing (mutable_state_impl.go:5717-5721 @ v1.32.0).
        let attached = (!history_admitted && !request_id.is_empty()).then(|| {
            tokeira_kernel::RequestIdInfo {
                event_id: update_events[0].event_id,
                event_type: tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
                buffered: false,
            }
        });
        prop_assert_eq!(
            transition.next_state.request_id_infos.get(&request_id).cloned(),
            attached
        );
    }

    // A reset writes a reapplied update's request onto the new run in an
    // admitted event, which attaches the request's id to that run; a replay of
    // the run's history rebuilds the same ids
    // (mutable_state_impl.go:5640-5643 @ v1.32.0).
    #[test]
    fn a_reapplied_update_attaches_its_request_id(
        requests in proptest::collection::btree_map("[a-z]{1,6}", "[a-z]{0,6}", 0..4),
    ) {
        let start = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start_request()))
            .unwrap();
        let mut history = start.history_events.to_vec();
        let started = start_task(&start.next_state, 0);
        history.extend(started.history_events.iter().cloned());
        let state = started.next_state;
        let pending = state.pending_workflow_task.clone().unwrap();
        let reset = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskFailed(WorkflowTaskFailedRequest {
                    worker_version: None,
                    logical_seq: pending.logical_seq,
                    started_event_id: pending.started_event_id.unwrap(),
                    failure_cause: WorkflowTaskFailedCause::ResetWorkflow,
                    failure_details: None,
                    worker_identity: WorkerIdentity("reset".into()),
                    request: request("reset"),
                    now: now(),
                    reset_reapply: requests
                        .iter()
                        .map(|(update_id, request_id)| {
                            HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                                request: AdmittedUpdateRequest {
                                    request_id: format!("update-request-{request_id}"),
                                    ..AdmittedUpdateRequest::new(
                                        update_id.clone(),
                                        "handler",
                                        payloads("update"),
                                    )
                                },
                                origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
                            }
                        })
                        .collect(),
                    history_size_bytes: 0,
                    advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                    terminate_reason: None,
                }),
            )
            .unwrap();
        history.extend(reset.history_events.iter().cloned());
        let attached: BTreeMap<_, _> = reset
            .history_events
            .iter()
            .filter_map(|event| match &event.kind {
                HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { request, .. } => Some((
                    request.request_id.clone(),
                    tokeira_kernel::RequestIdInfo {
                        event_id: event.event_id,
                        event_type: tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
                        buffered: false,
                    },
                )),
                _ => None,
            })
            .collect();
        let update_ids = |state: &WorkflowState| -> BTreeMap<_, _> {
            state
                .request_id_infos
                .iter()
                .filter(|(id, _)| id.starts_with("update-request-"))
                .map(|(id, info)| (id.clone(), info.clone()))
                .collect()
        };
        prop_assert_eq!(&update_ids(&reset.next_state), &attached);
        prop_assert_eq!(&update_ids(&replay(&reset.next_state, &history)), &attached);
    }
}

/// A worker's response must name the update it completes: without `meta`,
/// with an empty `meta.update_id`, or with another update's id, the workflow
/// task fails with v1.32.0's text and nothing is written
/// (`service/history/workflow/update/validation.go:9-32, 80-88 @ v1.32.0`).
#[test]
fn a_response_must_name_its_update() {
    let id = BTreeSet::from(["update".to_string()]);
    let respond = |meta_update_id: Option<&str>| {
        let state = with_task(
            with_updates(open_state(), &id, &BTreeSet::new(), 0),
            WorkflowTaskType::Normal,
            true,
        );
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(
                    &state,
                    vec![
                        message(0, accepted("update")),
                        message(
                            1,
                            UpdateProtocolBody::Completed {
                                update_id: "update".into(),
                                result: payloads("result"),
                                failure: None,
                                identity: "worker".into(),
                                meta_update_id: meta_update_id.map(str::to_string),
                            },
                        ),
                    ],
                    vec!["update".into()],
                    usize::MAX,
                ),
            )
            .map(|_| ())
    };
    let refused = |problem: &str| {
        Err(Reject::BadUpdateMessage {
            message: format!("invalid *update.Response: {problem}"),
            not_found: false,
        })
    };
    assert_eq!(respond(None), refused("meta is not set"));
    assert_eq!(respond(Some("")), refused("meta.update_id is not set"));
    assert_eq!(respond(Some("other")), refused("meta.update_id != update"));
    assert_eq!(respond(Some("update")), Ok(()));
}

/// A response without an outcome reaches the run, which fails the workflow
/// task after the update's state and meta checks
/// (`validateResponseMsg`, `update/validation.go:80-88 @ v1.32.0`).
#[test]
fn a_response_without_an_outcome_fails_the_task_after_its_meta() {
    let id = BTreeSet::from(["update".to_string()]);
    let respond = |accept: bool, meta_update_id: Option<&str>| {
        let state = with_task(
            with_updates(open_state(), &id, &BTreeSet::new(), 0),
            WorkflowTaskType::Normal,
            true,
        );
        let response = UpdateProtocolBody::ResponseWithoutOutcome {
            update_id: "update".into(),
            meta_update_id: meta_update_id.map(str::to_string),
        };
        let messages = if accept {
            vec![message(0, accepted("update")), message(1, response)]
        } else {
            vec![message(0, response)]
        };
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(&state, messages, vec!["update".into()], usize::MAX),
            )
            .map(|_| ())
            .unwrap_err()
    };
    let refused = |message: &str| Reject::BadUpdateMessage {
        message: message.into(),
        not_found: false,
    };
    assert_eq!(
        respond(true, Some("update")),
        refused("invalid *update.Response: outcome is not set")
    );
    assert_eq!(
        respond(true, None),
        refused("invalid *update.Response: meta is not set")
    );
    assert_eq!(
        respond(false, Some("update")),
        refused(
            "invalid state transition attempted for Update update: received \
             *update.Response message while in state Sent"
        )
    );
}

/// A message that can't be read fails the workflow task with its own text. For an
/// update that the run doesn't know, the total limit is checked first
/// (`TryResurrect`, `update/registry.go:238-252 @ v1.32.0`).
#[test]
fn an_unreadable_message_fails_the_task_after_the_total_limit() {
    let known = BTreeSet::from(["update".to_string()]);
    let refusal = |update_id: Option<&str>, total_limit: usize| {
        let state = with_task(
            with_updates(open_state(), &known, &BTreeSet::new(), 0),
            WorkflowTaskType::Normal,
            true,
        );
        let unreadable = UpdateProtocolBody::Unreadable {
            update_id: update_id.map(str::to_string),
            message: "unreadable".into(),
        };
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(
                    &state,
                    vec![message(0, unreadable)],
                    vec!["update".into()],
                    total_limit,
                ),
            )
            .map(|_| ())
            .unwrap_err()
    };
    let own_text = Reject::BadUpdateMessage {
        message: "unreadable".into(),
        not_found: false,
    };
    assert_eq!(refusal(Some("update"), 1), own_text);
    assert_eq!(refusal(None, 1), own_text);
    assert_eq!(refusal(Some("other"), 2), own_text);
    assert!(matches!(
        refusal(Some("other"), 1),
        Reject::UpdateLimitExceeded(_)
    ));
}

/// A message of a type that no worker sends is refused for its type only if the
/// run knows the update. It brings no update back
/// (`update/registry.go:254-266`, `update/update.go:536-546 @ v1.32.0`).
#[test]
fn a_message_that_no_worker_sends_is_refused_after_its_update_is_looked_up() {
    let admitted = BTreeSet::from(["admitted".to_string()]);
    let refusal = |update_id: &str, total_limit: usize| {
        let mut state = with_task(
            with_updates(open_state(), &admitted, &BTreeSet::new(), 1),
            WorkflowTaskType::Normal,
            true,
        );
        state.completed_updates.insert("completed".into());
        let unsupported = UpdateProtocolBody::Unsupported {
            update_id: update_id.into(),
            message: "unsupported".into(),
        };
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(
                    &state,
                    vec![message(0, unsupported)],
                    vec!["admitted".into()],
                    total_limit,
                ),
            )
            .map(|_| ())
            .unwrap_err()
    };
    for known in ["admitted", "accepted-0", "completed"] {
        assert_eq!(
            refusal(known, 1),
            Reject::BadUpdateMessage {
                message: "unsupported".into(),
                not_found: false,
            }
        );
    }
    assert!(matches!(
        refusal("other", 3),
        Reject::BadUpdateMessage { not_found: true, message }
            if message.starts_with("update other wasn't found on the server")
    ));
    assert!(matches!(
        refusal("other", 1),
        Reject::UpdateLimitExceeded(_)
    ));
}

/// A rejection needs the update's request only to bring back an update that the run
/// doesn't know, whether the task that it answers leaves a trace or not
/// (`update/registry.go:238-265 @ v1.32.0`).
#[test]
fn a_rejection_of_an_unknown_update_needs_its_request() {
    let admitted = BTreeSet::from(["admitted".to_string()]);
    for task_type in [WorkflowTaskType::Normal, WorkflowTaskType::Speculative] {
        let reject = |body: UpdateProtocolBody, total_limit: usize| {
            let mut state = with_task(
                with_updates(open_state(), &admitted, &BTreeSet::new(), 0),
                task_type,
                true,
            );
            state.completed_updates.insert("completed".into());
            BasicKernel
                .apply(
                    LoadedRun::Existing(state.clone()),
                    completion(&state, vec![message(0, body)], Vec::new(), total_limit),
                )
                .map(|transition| {
                    let admitted = transition.next_state.admitted_updates;
                    admitted.into_iter().collect::<BTreeSet<_>>()
                })
        };
        assert_eq!(reject(rejected("unknown"), 2), Ok(admitted.clone()));
        assert!(matches!(
            reject(requestless_rejection("unknown"), 2),
            Err(Reject::BadUpdateMessage { not_found: true, message })
                if message.starts_with("update unknown wasn't found on the server")
        ));
        for body in [rejected("unknown"), requestless_rejection("unknown")] {
            assert!(matches!(
                reject(body, 1),
                Err(Reject::UpdateLimitExceeded(_))
            ));
        }
        assert_eq!(
            reject(requestless_rejection("admitted"), 1),
            Ok(BTreeSet::new())
        );
        assert!(matches!(
            reject(rejected("completed"), 1),
            Err(Reject::BadUpdateMessage { not_found: false, message })
                if message.ends_with("*update.Rejection message while in state Completed")
        ));
    }
}

/// History takes the messages that no command names after the command that closes
/// the run. Nothing can be recorded then, so they change neither the history nor the
/// run (`update/update.go:522-534 @ v1.32.0`).
#[test]
fn a_message_after_the_close_records_nothing() {
    let admitted = ["admitted", "second", "third"].map(String::from).into();
    let mut state = with_task(
        with_updates(open_state(), &admitted, &BTreeSet::new(), 1),
        WorkflowTaskType::Normal,
        true,
    );
    state.completed_updates.insert("completed".into());
    let complete = |bodies: Vec<UpdateProtocolBody>, total_limit: usize| {
        let mut commands = vec![WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        }];
        commands.extend(
            bodies
                .into_iter()
                .enumerate()
                .map(|(index, body)| message(index, body)),
        );
        BasicKernel.apply(
            LoadedRun::Existing(state.clone()),
            completion(&state, commands, vec!["admitted".into()], total_limit),
        )
    };
    let responded = |update_id: &str| UpdateProtocolBody::Completed {
        update_id: update_id.into(),
        result: Payloads::default(),
        failure: None,
        identity: String::new(),
        meta_update_id: Some(update_id.into()),
    };
    let empty = |update_id: &str| UpdateProtocolBody::CompletedWithEmptyOutcome {
        update_id: update_id.into(),
        identity: String::new(),
        meta_update_id: Some(update_id.into()),
    };
    let requestless = |update_id: &str| UpdateProtocolBody::Accepted {
        update_id: update_id.into(),
        accepted_request: None,
        sequencing_event_id: 0,
    };
    let unsupported = |update_id: &str| UpdateProtocolBody::Unsupported {
        update_id: update_id.into(),
        message: "unsupported".into(),
    };
    let alone = complete(Vec::new(), 0).unwrap();
    let both = complete(
        vec![
            accepted("admitted"),
            responded("admitted"),
            empty("admitted"),
            responded("accepted-0"),
            empty("accepted-0"),
            requestless("second"),
            unsupported("completed"),
            accepted("unknown"),
            responded("unknown"),
            empty("unknown"),
            requestless_rejection("third"),
            rejected("unheard"),
        ],
        0,
    )
    .unwrap();
    assert_eq!(both.history_events, alone.history_events);
    assert_eq!(both.next_state, alone.next_state);

    // What v1.32.0 refuses before it asks whether events can still be added.
    for unknown in [
        requestless("unknown"),
        requestless_rejection("unknown"),
        responded("unknown"),
        empty("unknown"),
        unsupported("unknown"),
    ] {
        assert!(matches!(
            complete(vec![unknown.clone()], 0).unwrap_err(),
            Reject::BadUpdateMessage {
                not_found: true,
                ..
            }
        ));
        assert!(matches!(
            complete(vec![unknown], 1).unwrap_err(),
            Reject::UpdateLimitExceeded(_)
        ));
    }
    let unreadable = UpdateProtocolBody::Unreadable {
        update_id: Some("admitted".into()),
        message: "unreadable".into(),
    };
    assert_eq!(
        complete(vec![unreadable], 0).unwrap_err(),
        Reject::BadUpdateMessage {
            message: "unreadable".into(),
            not_found: false,
        }
    );

    // The close doesn't make an accepted update one that can be rejected
    // (`update/update.go:711-718 @ v1.32.0`).
    let refusal = |update_id: &str, name: &str| Reject::BadUpdateMessage {
        message: format!(
            "invalid state transition attempted for Update {update_id}: received \
             *update.Rejection message while in state {name}"
        ),
        not_found: false,
    };
    assert_eq!(
        complete(vec![rejected("accepted-0")], 0).unwrap_err(),
        refusal("accepted-0", "Accepted")
    );
    let commands = vec![
        message(0, accepted("admitted")),
        WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        },
        message(1, rejected("admitted")),
    ];
    let accepted_by_this_task = BasicKernel.apply(
        LoadedRun::Existing(state.clone()),
        completion(&state, commands, vec!["admitted".into()], 0),
    );
    assert_eq!(
        accepted_by_this_task.unwrap_err(),
        refusal("admitted", "ProvisionallyAccepted")
    );
}

/// A message that names no protocol refuses the call, also after the command that
/// closes the run (`workflow_task_completed_handler.go:202-207,395-398 @ v1.32.0`).
#[test]
fn a_message_without_a_protocol_after_the_close_refuses_the_call() {
    let state = with_task(open_state(), WorkflowTaskType::Normal, true);
    let commands = vec![
        WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        },
        WorkflowCommand::RefusedOnReceipt {
            message: "nil message body".into(),
            on_timeout: None,
        },
    ];
    let refusal = BasicKernel
        .apply(
            LoadedRun::Existing(state.clone()),
            completion(&state, commands, Vec::new(), 0),
        )
        .unwrap_err();
    assert_eq!(refusal, Reject::RefusedOnReceipt("nil message body".into()));
}

/// An outcome that is set but holds neither a success nor a failure completes
/// the update. Only the completed event tells it from a success: the run is
/// left the same, whether the update was accepted earlier, is accepted in the
/// same task, or was admitted before a restart. A replay of the history
/// rebuilds the same run too (`update/validation.go:80-88`,
/// `update/update.go:775-816 @ v1.32.0`).
// Feature: v132-lifecycle-fidelity, Property 36: every reader gets the outcome that the worker sent
#[test]
fn an_empty_outcome_completes_the_update_as_a_success_does() {
    let start = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start_request()))
        .unwrap();
    let started = start_task(&start.next_state, 0);
    let history: Vec<_> = start
        .history_events
        .iter()
        .chain(&started.history_events)
        .cloned()
        .collect();
    let id = BTreeSet::from(["update".to_string()]);
    let none = BTreeSet::new();
    let response = |empty: bool, meta_update_id: Option<&str>| {
        let (update_id, identity) = ("update".to_string(), "worker".to_string());
        let meta_update_id = meta_update_id.map(str::to_string);
        if empty {
            UpdateProtocolBody::CompletedWithEmptyOutcome {
                update_id,
                identity,
                meta_update_id,
            }
        } else {
            UpdateProtocolBody::Completed {
                update_id,
                result: payloads("result"),
                failure: None,
                identity,
                meta_update_id,
            }
        }
    };
    let respond = |state: &WorkflowState, accept: bool, response: UpdateProtocolBody| {
        let mut messages = vec![message(1, response)];
        if accept {
            messages.insert(0, message(0, accepted("update")));
        }
        BasicKernel.apply(
            LoadedRun::Existing(state.clone()),
            completion(state, messages, vec!["update".into()], usize::MAX),
        )
    };

    let mut accepted_earlier = started.next_state.clone();
    accepted_earlier.pending_updates.insert(
        "update".into(),
        PendingUpdate {
            update_id: "update".into(),
            accepted_event_id: 3,
            name: "handler".into(),
        },
    );
    for (case, state, accept) in [
        ("accepted earlier", accepted_earlier, false),
        (
            "accepted in the same task",
            with_updates(started.next_state.clone(), &id, &none, 0),
            true,
        ),
        (
            "admitted before a restart",
            with_updates(started.next_state.clone(), &none, &id, 0),
            true,
        ),
    ] {
        let success = respond(&state, accept, response(false, Some("update"))).unwrap();
        let mut empty = respond(&state, accept, response(true, Some("update"))).unwrap();
        assert_eq!(empty.next_state, success.next_state, "{case}");
        assert!(empty.next_state.completed_updates.contains("update"));
        assert_eq!(empty.next_state.completed_update_count, 1);
        assert!(empty.next_state.pending_updates.is_empty());

        if accept {
            let replayed = |events: &[HistoryEvent]| {
                let history: Vec<_> = history.iter().chain(events).cloned().collect();
                replay(&state, &history)
            };
            let rebuilt = replayed(&empty.history_events);
            assert!(rebuilt.completed_updates.contains("update"), "{case}");
            assert_eq!(rebuilt, replayed(&success.history_events), "{case}");
        }

        let mut outcomes = 0;
        for event in &mut empty.history_events {
            if let HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                outcome, identity, ..
            } = &mut event.kind
            {
                assert_eq!(*outcome, tokeira_kernel::UpdateEventOutcome::Empty);
                assert_eq!(identity, "worker");
                *outcome = tokeira_kernel::UpdateEventOutcome::Success(payloads("result"));
                outcomes += 1;
            }
        }
        assert_eq!(outcomes, 1, "{case}");
        assert_eq!(empty.history_events, success.history_events, "{case}");
    }

    // The response's own checks come first, as for any other outcome.
    let state = with_updates(started.next_state, &id, &none, 0);
    for (accept, meta_update_id, refusal) in [
        (
            true,
            None,
            "invalid *update.Response: meta is not set".to_string(),
        ),
        (
            true,
            Some(""),
            "invalid *update.Response: meta.update_id is not set".to_string(),
        ),
        (
            true,
            Some("other"),
            "invalid *update.Response: meta.update_id != update".to_string(),
        ),
        (
            false,
            Some("update"),
            "invalid state transition attempted for Update update: received \
             *update.Response message while in state Sent"
                .to_string(),
        ),
    ] {
        assert_eq!(
            respond(&state, accept, response(true, meta_update_id)).unwrap_err(),
            Reject::BadUpdateMessage {
                message: refusal,
                not_found: false,
            }
        );
    }
}

/// The update's state is checked before the response's content: a response
/// for an update the worker never accepted answers the state error, whatever
/// its `meta` holds (`update/update.go:771-784 @ v1.32.0`).
#[test]
fn a_responses_state_is_checked_before_its_meta() {
    let id = BTreeSet::from(["update".to_string()]);
    let state = with_task(
        with_updates(open_state(), &id, &BTreeSet::new(), 0),
        WorkflowTaskType::Normal,
        true,
    );
    let result = BasicKernel.apply(
        LoadedRun::Existing(state.clone()),
        completion(
            &state,
            vec![message(
                0,
                UpdateProtocolBody::Completed {
                    update_id: "update".into(),
                    result: payloads("result"),
                    failure: None,
                    identity: String::new(),
                    meta_update_id: None,
                },
            )],
            vec!["update".into()],
            usize::MAX,
        ),
    );
    assert!(matches!(
        result,
        Err(Reject::BadUpdateMessage { not_found: false, ref message })
            if message.ends_with("received *update.Response message while in state Sent")
    ));
}

/// An acceptance without a request, for an update the run admitted and holds
/// no request for, meets the total limit before it is refused as not found:
/// v1.32.0 holds no such update, so the run's other updates and its
/// completions are what the limit counts
/// (`update/registry.go:238-247, 438-453 @ v1.32.0`).
#[test]
fn a_requestless_acceptance_meets_the_total_limit_before_not_found() {
    let id = BTreeSet::from(["update".to_string()]);
    let accept = |completed: u32, total: usize| {
        let mut state = with_task(
            with_updates(open_state(), &id, &BTreeSet::new(), 1),
            WorkflowTaskType::Normal,
            true,
        );
        state.completed_update_count = completed;
        BasicKernel.apply(
            LoadedRun::Existing(state.clone()),
            completion(
                &state,
                vec![message(
                    0,
                    UpdateProtocolBody::Accepted {
                        update_id: "update".into(),
                        accepted_request: None,
                        sequencing_event_id: 1,
                    },
                )],
                vec!["update".into()],
                total,
            ),
        )
    };
    // One accepted update and four completions: five count toward the total.
    assert_eq!(update_refusal(accept(4, 5)), Some(UpdateLimit::Total));
    assert!(matches!(
        accept(4, 6),
        Err(Reject::BadUpdateMessage {
            not_found: true,
            ..
        })
    ));
    assert!(matches!(
        accept(4, 0),
        Err(Reject::BadUpdateMessage {
            not_found: true,
            ..
        })
    ));
}

/// An acceptance that carries no request is recorded only for an update an
/// admitted event of the run carries. For an update the run only admitted
/// durably, or does not know, it is refused as not found, since no event
/// would hold the request; with a request, an unknown update is rebuilt
/// whatever the request holds (`update/registry.go:255-264`;
/// `respondworkflowtaskcompleted/workflow_task_completed_handler.go:418-422 @
/// v1.32.0`).
#[test]
fn an_acceptance_without_a_request_needs_an_admitted_event() {
    let id = BTreeSet::from(["update".to_string()]);
    let none = BTreeSet::new();
    let accept = |held: &BTreeSet<String>,
                  reapplied: &BTreeSet<String>,
                  accepted_request: Option<AdmittedUpdateRequest>| {
        let state = with_task(
            with_updates(open_state(), held, reapplied, 0),
            WorkflowTaskType::Normal,
            true,
        );
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                completion(
                    &state,
                    vec![message(
                        0,
                        UpdateProtocolBody::Accepted {
                            update_id: "update".into(),
                            accepted_request,
                            sequencing_event_id: 1,
                        },
                    )],
                    vec!["update".into()],
                    usize::MAX,
                ),
            )
            .map(|transition| {
                transition
                    .history_events
                    .into_iter()
                    .find_map(|event| match event.kind {
                        HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                            accepted_request,
                            ..
                        } => Some(accepted_request),
                        _ => None,
                    })
                    .expect("the acceptance writes its event")
            })
    };
    let not_found = |result: Result<Option<AdmittedUpdateRequest>, Reject>| {
        matches!(
            result,
            Err(Reject::BadUpdateMessage { not_found: true, ref message })
                if message.starts_with("update update wasn't found on the server.")
        )
    };

    assert!(not_found(accept(&id, &none, None)));
    assert!(not_found(accept(&none, &none, None)));
    assert_eq!(accept(&none, &id, None), Ok(None));
    // A request with no handler name is still a request.
    let unnamed = AdmittedUpdateRequest::default();
    assert_eq!(
        accept(&none, &none, Some(unnamed.clone())),
        Ok(Some(unnamed))
    );
}

/// A speculative workflow task a worker has started stays for its completion,
/// though the forget leaves it nothing to deliver.
#[test]
fn the_forget_keeps_a_started_speculative_task() {
    let lost = BTreeSet::from(["lost-0".to_string()]);
    let mut state = with_task(
        with_updates(open_state(), &lost, &BTreeSet::new(), 0),
        WorkflowTaskType::Speculative,
        true,
    );
    let task = state.pending_workflow_task.clone();
    forget_lost_updates(&mut state, |_| false);
    assert!(state.admitted_updates.is_empty());
    assert_eq!(state.pending_workflow_task, task);
}

fn forget_task(state: &WorkflowState, change: impl FnOnce(&mut WorkflowTaskToken)) -> Command {
    let task = state.pending_workflow_task.as_ref().unwrap();
    let mut token = WorkflowTaskToken {
        run_key: state.run_key,
        logical_seq: task.logical_seq,
        started_event_id: 14,
        attempt: task.attempt,
        shard_epoch: ShardEpoch::ZERO,
    };
    change(&mut token);
    Command::ForgetLostWorkflowTask { token, now: now() }
}

/// A started speculative task that an earlier owner handed out leaves the run without
/// a record. An update that this owner has admitted since then gets a task of its own.
#[test]
fn a_lost_workflow_task_is_forgotten_without_a_record() {
    let none = BTreeSet::new();
    let id = BTreeSet::from(["update".to_string()]);
    // An update that its event delivers needs no task.
    for (held, reapplied, follows) in [
        (&none, &none, false),
        (&none, &id, false),
        (&id, &none, true),
    ] {
        let state = with_task(
            with_updates(open_state(), held, reapplied, 1),
            WorkflowTaskType::Speculative,
            true,
        );
        let forgotten = BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                forget_task(&state, |_| {}),
            )
            .unwrap();
        assert!(forgotten.history_events.is_empty());
        assert_eq!(forgotten.next_state.last_event_id, state.last_event_id);
        assert_eq!(
            forgotten.next_state.admitted_updates,
            state.admitted_updates
        );
        assert_eq!(forgotten.next_state.pending_updates, state.pending_updates);
        let next = forgotten.next_state.pending_workflow_task;
        assert_eq!(next.is_some(), follows);
        if let Some(task) = next {
            assert_eq!(task.task_type, WorkflowTaskType::Speculative);
            assert_eq!(task.started_event_id, None);
            assert_ne!(
                Some(task.logical_seq),
                state.pending_workflow_task.map(|task| task.logical_seq)
            );
        }
    }
}

/// Only the started speculative task that the token names is forgotten, and only while
/// the run buffers nothing and isn't moving to another version.
#[test]
fn only_a_lost_speculative_task_is_forgotten() {
    let run = |task_type, started| with_task(open_state(), task_type, started);
    let speculative = run(WorkflowTaskType::Speculative, true);
    let refused = |state: &WorkflowState, command: Command| {
        BasicKernel
            .apply(LoadedRun::Existing(state.clone()), command)
            .unwrap_err()
    };
    let mut buffering = speculative.clone();
    buffering
        .buffered_events
        .push(tokeira_kernel::BufferedEvent {
            principal: None,
            admitted_at: now(),
            kind: HistoryEventKind::WorkflowExecutionUnpaused {
                identity: "client".into(),
                reason: String::new(),
                request_id: String::new(),
            },
        });
    let mut moving = speculative.clone();
    let version = tokeira_kernel::WorkerDeploymentVersionRef {
        deployment_name: "orders".into(),
        build_id: "blue".into(),
    };
    moving
        .start_version_transition(tokeira_kernel::VersionTarget::Deployment(version), 1)
        .unwrap();
    for state in [
        run(WorkflowTaskType::Normal, true),
        run(WorkflowTaskType::Speculative, false),
        buffering,
        moving,
    ] {
        assert_eq!(
            refused(&state, forget_task(&state, |_| {})),
            Reject::WorkflowTaskTokenMismatch
        );
    }
    for change in [
        |token: &mut WorkflowTaskToken| token.logical_seq = LogicalTaskSeq(29),
        |token: &mut WorkflowTaskToken| token.started_event_id = 13,
        |token: &mut WorkflowTaskToken| token.attempt = 2,
    ] {
        assert_eq!(
            refused(&speculative, forget_task(&speculative, change)),
            Reject::WorkflowTaskTokenMismatch
        );
    }
    let forget = forget_task(&speculative, |_| {});
    assert_eq!(
        refused(&open_state(), forget.clone()),
        Reject::NoPendingWorkflowTask
    );
    assert_eq!(
        BasicKernel.apply(LoadedRun::Absent, forget).unwrap_err(),
        Reject::MissingRun
    );
}

/// A lost update's retry, marked `readmit`, is admitted anew and delivered by a
/// fresh speculative task; without the mark, its id is a duplicate. An update
/// its event delivers is never taken over (`updateworkflow/api.go:161-188 @
/// v1.31.0`).
#[test]
fn a_readmitted_update_is_admitted_anew() {
    let retried = BTreeSet::from(["retried".to_string()]);
    let state = with_updates(open_state(), &retried, &BTreeSet::new(), 0);
    assert_eq!(
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                update_command("retried", UNLIMITED, false)
            )
            .unwrap_err(),
        Reject::DuplicateUpdateId("retried".into())
    );
    // With the in-flight limit at one, the retry still fits: it is the one
    // being admitted, not another.
    let limits = UpdateLimits {
        in_flight: 1,
        ..UNLIMITED
    };
    let readmitted = BasicKernel
        .apply(
            LoadedRun::Existing(state),
            update_command("retried", limits, true),
        )
        .unwrap()
        .next_state;
    assert!(readmitted.admitted_updates.contains("retried"));
    assert!(
        readmitted
            .pending_workflow_task
            .is_some_and(|task| task.task_type == WorkflowTaskType::Speculative)
    );

    let reapplied = BTreeSet::from(["reapplied".to_string()]);
    let state = with_updates(open_state(), &BTreeSet::new(), &reapplied, 0);
    assert_eq!(
        BasicKernel
            .apply(
                LoadedRun::Existing(state),
                update_command("reapplied", UNLIMITED, true)
            )
            .unwrap_err(),
        Reject::DuplicateUpdateId("reapplied".into())
    );
}
