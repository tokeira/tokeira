//! `update-refusals` in the kernel. A run keeps the id of each update that has
//! completed in it, as its history records, and its replay rebuilds the same
//! ids. An acceptance, a rejection or a response for a completed update fails
//! the workflow task with v1.31.0's invalid state transition, and writes
//! nothing. An update request to a run whose task keeps failing is refused.
// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;

use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    BasicKernel, Command, ContinueAsNewAdvicePolicy, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    HistoryEvent, LoadedRun, Reject, ReplayContext, RequestIdInfo, SignalRequest, StartRequest,
    StartWorkflowTaskRequest, Transition, UpdateProtocolBody, UpdateRequest, WorkflowCommand,
    WorkflowState, WorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits,
    completed_update_ids,
    event::{HistoryEventKind, UpdateEventOutcome},
    kernel::Kernel,
    limits::UpdateLimits,
};
use tokeira_types::{
    Memo, NamespaceId, Payload, Payloads, RequestContext, RequestId, RunId, RunKey,
    SearchAttributes, ShardEpoch, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowTaskToken,
    WorkflowType,
};

/// v1.31.0's default total update limit (`history.maxTotalUpdates`).
const TOTAL_UPDATES: usize = 2_000;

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

fn start_request() -> StartRequest {
    let run_id = RunId::new();
    let namespace_id = NamespaceId::new();
    let workflow_id = WorkflowId("refused-workflow".into());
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

/// A run in progress, with every event it has written.
struct Run {
    state: WorkflowState,
    history: Vec<HistoryEvent>,
    commands: usize,
}

impl Run {
    fn start() -> Self {
        let start = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start_request()))
            .unwrap();
        let mut run = Self {
            state: start.next_state.clone(),
            history: Vec::new(),
            commands: 0,
        };
        run.record(start);
        run
    }

    fn record(&mut self, transition: Transition) {
        self.history
            .extend(transition.history_events.iter().cloned());
        self.state = transition.next_state;
    }

    fn apply(&mut self, command: Command) -> Result<(), Reject> {
        let transition = BasicKernel.apply(LoadedRun::Existing(self.state.clone()), command)?;
        self.record(transition);
        Ok(())
    }

    fn admit(&mut self, update_id: &str) -> Result<(), Reject> {
        self.commands += 1;
        self.apply(Command::Update(UpdateRequest {
            update_id: update_id.into(),
            update_name: "handler".into(),
            input: payloads("update"),
            request: request(&format!("update-{}", self.commands)),
            now: now(),
            limits: UpdateLimits {
                in_flight: 0,
                in_flight_payloads: 0,
                total: 0,
            },
            request_bytes: 0,
            in_flight_request_bytes: 0,
            readmit: false,
            callbacks_without_request_id: false,
        }))
    }

    /// Give the run a started workflow task: signal it when it has none, then
    /// start the pending one when it isn't started.
    fn started_task(&mut self) {
        self.commands += 1;
        if self.state.pending_workflow_task.is_none() {
            self.apply(Command::Signal(SignalRequest {
                signal_name: "wake".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request: request(&format!("signal-{}", self.commands)),
                now: now(),
            }))
            .unwrap();
        }
        let pending = self.state.pending_workflow_task.as_ref().unwrap();
        if pending.started_event_id.is_none() {
            let logical_seq = pending.logical_seq;
            self.apply(Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq,
                worker_identity: WorkerIdentity("worker".into()),
                request_id: format!("start-task-{}", self.commands),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
                polled_task_queue: TaskQueueName("queue".into()),
                now: now(),
            }))
            .unwrap();
        }
    }

    /// Complete the run's workflow task with `bodies` as protocol messages.
    fn complete(&mut self, bodies: Vec<UpdateProtocolBody>) -> Result<(), Reject> {
        self.complete_with(bodies.into_iter().map(message).collect())
    }

    /// Complete the run's workflow task with `commands`.
    fn complete_with(&mut self, commands: Vec<WorkflowCommand>) -> Result<(), Reject> {
        self.started_task();
        let pending = self.state.pending_workflow_task.as_ref().unwrap();
        let delivered = self.state.admitted_updates.iter().cloned().collect();
        self.apply(Command::WorkflowTaskCompleted(
            WorkflowTaskCompletedRequest {
                token: WorkflowTaskToken {
                    run_key: self.state.run_key,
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
                    total_updates: TOTAL_UPDATES,
                    ..WorkflowTaskCompletionLimits::default()
                },
                delivered_update_ids: delivered,
                request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
                now: now(),
            },
        ))
    }

    /// The state a replay of the run's history rebuilds, as a reset's new run
    /// rebuilds the history it copies.
    fn replayed(&self) -> WorkflowState {
        BasicKernel
            .replay_history_prefix(
                ReplayContext {
                    run_key: self.state.run_key,
                    namespace_id: self.state.namespace_id,
                    workflow_id: self.state.workflow_id.clone(),
                    run_id: self.state.run_id,
                    deployment: None,
                    build_id: None,
                    parent_run_key: None,
                    parent_workflow_id: None,
                    first_run_started_at: self.state.first_run_started_at,
                },
                &self.history,
            )
            .unwrap()
    }

    fn reset_at_fork(&mut self, fork: usize) {
        self.started_task();
        let fork_points: Vec<_> = self
            .history
            .iter()
            .enumerate()
            .filter_map(|(index, event)| {
                matches!(event.kind, HistoryEventKind::WorkflowTaskStarted { .. })
                    .then_some(index + 1)
            })
            .collect();
        self.history.truncate(fork_points[fork % fork_points.len()]);
        self.state.run_id = RunId::new();
        self.state.run_key = RunKey::derive(
            self.state.namespace_id,
            &self.state.workflow_id,
            self.state.run_id,
        );
        self.state = self.replayed();
    }
}

fn message(body: UpdateProtocolBody) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: "message".into(),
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

fn responded(update_id: &str) -> UpdateProtocolBody {
    UpdateProtocolBody::Completed {
        update_id: update_id.into(),
        result: payloads("result"),
        failure: None,
        identity: String::new(),
        meta_update_id: Some(update_id.into()),
    }
}

fn rejected(update_id: &str) -> UpdateProtocolBody {
    UpdateProtocolBody::Rejected {
        update_id: update_id.into(),
        failure: Payload::new(b"rejected".to_vec()),
        has_request: true,
    }
}

/// v1.32.0's answer to `message_type` for an update in `state`.
fn refusal(update_id: &str, message_type: &str, state: &str) -> Reject {
    Reject::BadUpdateMessage {
        message: format!(
            "invalid state transition attempted for Update {update_id}: received \
             *update.{message_type} message while in state {state}"
        ),
        not_found: false,
    }
}

/// An acceptance that echoes its update's request and names no request message.
fn accepted_without_message_id(update_id: &str, sequencing_event_id: i64) -> UpdateProtocolBody {
    UpdateProtocolBody::AcceptedWithoutMessageId {
        update_id: update_id.into(),
        has_request: true,
        sequencing_event_id,
    }
}

/// v1.32.0's answer to an acceptance without `field`.
fn acceptance_without(field: &str) -> Reject {
    Reject::BadUpdateMessage {
        message: format!("invalid *update.Acceptance: {field} is not set"),
        not_found: false,
    }
}

/// Why v1.32.0 refuses a message.
#[derive(Clone, Copy, Debug)]
enum Refused {
    NotFound,
    In(&'static str),
    NoMessageId,
}

/// The state that v1.32.0 leaves an update in when it takes a message of `kind`
/// (`service/history/workflow/update/update.go:510-546, 607-824`,
/// `service/history/workflow/update/abort_reason.go:52-68`,
/// `service/history/workflow/update/validation.go:73-79 @ v1.32.0`), or its refusal.
/// The run doesn't know an update in no state, and each acceptance and rejection here
/// echoes the update's request.
fn model_message(
    state: Option<&'static str>,
    kind: u8,
    closed: bool,
) -> Result<&'static str, Refused> {
    let state = match (state, kind) {
        (None, 2) => return Err(Refused::NotFound),
        (None, _) => "Sent",
        (Some(state), _) => state,
    };
    if closed && kind != 1 {
        return Ok(if state == "Completed" {
            state
        } else {
            "ProvisionallyAborted"
        });
    }
    match (kind, state) {
        (0, "Sent") => Ok("ProvisionallyAccepted"),
        (1, "Sent") | (2, "Accepted" | "ProvisionallyAccepted") => Ok("ProvisionallyCompleted"),
        (3, "Sent") => Err(Refused::NoMessageId),
        _ => Err(Refused::In(state)),
    }
}

/// v1.32.0 looks for the message ID last: after the update, its state and the event ID
/// (`service/history/workflow/update/update.go:607-622`,
/// `service/history/workflow/update/validation.go:73-79 @ v1.32.0`).
#[test]
fn an_acceptance_needs_its_message_id_after_everything_else() {
    let refused = |known: bool, has_request: bool, sequencing_event_id: i64| {
        let mut run = Run::start();
        if known {
            run.admit("update-0").unwrap();
        }
        run.started_task();
        let before = run.state.clone();
        let result = run.complete(vec![UpdateProtocolBody::AcceptedWithoutMessageId {
            update_id: "update-0".into(),
            has_request,
            sequencing_event_id,
        }]);
        assert_eq!(run.state, before);
        result.unwrap_err()
    };
    for known in [false, true] {
        assert!(matches!(
            refused(known, false, 0),
            Reject::BadUpdateMessage {
                not_found: true,
                ..
            }
        ));
        assert_eq!(
            refused(known, true, 0),
            acceptance_without("accepted_request_sequencing_event_id")
        );
        assert_eq!(
            refused(known, true, 1),
            acceptance_without("accepted_request_message_id")
        );
    }
}

#[test]
fn a_response_after_a_response_in_the_same_task_is_provisionally_completed() {
    let mut run = Run::start();
    run.admit("update-0").unwrap();
    assert_eq!(
        run.complete(vec![
            accepted("update-0"),
            responded("update-0"),
            responded("update-0")
        ]),
        Err(Reject::BadUpdateMessage {
            message: "invalid state transition attempted for Update update-0: received \
                      *update.Response message while in state ProvisionallyCompleted"
                .into(),
            not_found: false,
        })
    );
}

/// A rejection answers an update that waits for its worker. The caller of an accepted
/// update already knows that it runs, so a rejection fails the task instead, and the
/// update stays accepted (`service/history/workflow/update/update.go:711-718, 818-824
/// @ v1.32.0`).
#[test]
fn a_rejection_of_an_accepted_update_fails_the_task() {
    #[derive(Debug, PartialEq)]
    enum Task {
        /// The one that accepts the update.
        Same,
        Later,
        /// One that only another update has asked for, which would leave no trace.
        Speculative,
    }
    for task in [Task::Same, Task::Later, Task::Speculative] {
        let mut run = Run::start();
        run.admit("update-0").unwrap();
        let mut messages = vec![rejected("update-0")];
        let state = if task == Task::Same {
            messages.insert(0, accepted("update-0"));
            "ProvisionallyAccepted"
        } else {
            run.complete(vec![accepted("update-0")]).unwrap();
            "Accepted"
        };
        if task == Task::Speculative {
            run.admit("update-1").unwrap();
        }
        run.started_task();
        let before = run.state.clone();
        assert_eq!(
            before
                .pending_workflow_task
                .as_ref()
                .is_some_and(|task| task.task_type == tokeira_kernel::WorkflowTaskType::Speculative),
            task == Task::Speculative
        );
        assert_eq!(
            run.complete(messages),
            Err(Reject::BadUpdateMessage {
                message: format!(
                    "invalid state transition attempted for Update update-0: received \
                     *update.Rejection message while in state {state}"
                ),
                not_found: false,
            }),
            "{task:?}"
        );
        assert_eq!(run.state, before, "{task:?}");
    }
}

fn check_attachments(outcome: u8, arrivals: Vec<(u8, u8, u8)>) -> Result<(), TestCaseError> {
    let mut run = Run::start();
    run.admit("u").unwrap();
    let mut expected = Vec::new();
    let mut buffered = BTreeSet::new();
    let mut arrivals = arrivals;
    arrivals.extend([(1, 9, 42), (3, 10, 43), (4, 10, 44)]);
    arrivals.sort_by_key(|(when, _, _)| *when);
    let mut arrivals = arrivals.into_iter().peekable();
    for when in 0..6 {
        match when {
            1 => run.started_task(),
            2 if outcome == 0 => run.complete(vec![rejected("u")]).unwrap(),
            2 if outcome == 1 => run
                .apply(Command::Terminate(tokeira_kernel::TerminateRequest {
                    first_execution_run_id: None,
                    reason: "closed".into(),
                    details: None,
                    identity: "operator".into(),
                    links: vec![],
                    request: request("close"),
                    now: now(),
                }))
                .unwrap(),
            2 => {
                let mut acceptance = accepted("u");
                if let UpdateProtocolBody::Accepted {
                    accepted_request: Some(r),
                    ..
                } = &mut acceptance
                {
                    r.request_id = "original".into();
                }
                let mut messages = vec![acceptance];
                if outcome == 2 {
                    messages.push(responded("u"));
                }
                run.complete(messages).unwrap();
            }
            3 if outcome == 3 => run.started_task(),
            4 if outcome == 3 => run.complete(vec![]).unwrap(),
            5 if outcome == 3 => run.complete(vec![responded("u")]).unwrap(),
            _ => {}
        }
        if when >= 2 {
            prop_assert!(run.state.held_update_callbacks.is_empty());
        }
        while let Some((_, key, data)) = arrivals.next_if(|(stage, _, _)| *stage == when) {
            let id = match key {
                0 => "start".into(),
                1 => "original".into(),
                _ => key.to_string(),
            };
            let options = tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: "u".into(),
                attached_request_id: id.clone(),
                attached_completion_callbacks: vec![vec![data], vec![]],
            };
            let survives = (when == 1 && outcome >= 2) || ((2..=4).contains(&when) && outcome == 3);
            if survives
                && key > 1
                && !expected
                    .iter()
                    .any(|r: &tokeira_kernel::WorkflowUpdateOptionsUpdate| {
                        r.attached_request_id == id
                    })
            {
                if when == 3 {
                    buffered.insert(id.clone());
                }
                expected.push(options.clone());
            }
            let sent = run.state.admitted_updates.contains("u")
                && run
                    .state
                    .pending_workflow_task
                    .as_ref()
                    .is_some_and(|task| task.started_event_id.is_some());
            run.apply(Command::AttachUpdateCallbacks {
                options,
                sent,
                now: now(),
                principal: None,
            })
            .unwrap();
            prop_assert!(run.state.completion_callbacks.is_empty());
            if when < 2 || buffered.contains(&id) && when == 3 {
                prop_assert!(!run.history.iter().any(|e| matches!(&e.kind, HistoryEventKind::WorkflowUpdateCallbacksAttached { workflow_update_options } if workflow_update_options[0].attached_request_id == id)), "premature attachment");
            }
        }
        if when == 1 {
            prop_assert!(run.state.held_update_callbacks.contains_key("u"));
        }
    }
    let accepted_id = run
        .history
        .iter()
        .find(|e| {
            matches!(
                e.kind,
                HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
            )
        })
        .map(|e| e.event_id);
    let completed_id = run
        .history
        .iter()
        .find(|e| {
            matches!(
                e.kind,
                HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. }
            )
        })
        .map(|e| e.event_id);
    prop_assert_eq!(accepted_id.is_some(), outcome >= 2);
    prop_assert_eq!(completed_id.is_some(), outcome >= 2);
    let mut actual = Vec::new();
    let mut numbered = run.state.request_id_infos.clone();
    for event in &run.history {
        if let HistoryEventKind::WorkflowUpdateCallbacksAttached {
            workflow_update_options,
        } = &event.kind
        {
            prop_assert_eq!(workflow_update_options.len(), 1);
            let options = &workflow_update_options[0];
            prop_assert!(
                accepted_id.unwrap() < event.event_id && event.event_id < completed_id.unwrap()
            );
            let info = numbered.get_mut(&options.attached_request_id).unwrap();
            // The live flush patches only the outer id. Replay applies
            // the nested id from the numbered event (service/history/historybuilder/event_store.go:441-445,
            // service/history/workflow/mutable_state_impl.go:5912-5917,8632-8635 @ v1.32.0).
            if buffered.contains(&options.attached_request_id) {
                prop_assert!(info.buffered);
                prop_assert_eq!(info.event_id, 0);
                info.buffered = false;
                info.event_id = event.event_id;
            } else {
                prop_assert_eq!(info.event_id, event.event_id);
            }
            actual.push(options.clone());
        }
    }
    prop_assert_eq!(actual, expected);
    prop_assert_eq!(run.replayed().request_id_infos, numbered);
    Ok(())
}

/// A later caller's callbacks attach to an update although a signal used the
/// caller's request ID, and its repeat attaches nothing
/// (`service/history/workflow/update/update.go:484 @ v1.32.0`).
#[test]
fn a_signals_request_id_takes_no_callbacks_away() {
    let mut run = Run::start();
    run.admit("u").unwrap();
    run.complete(vec![accepted("u")]).unwrap();
    // As the runtime records it while signal backlinks are on.
    run.state.request_id_infos.insert(
        "shared".into(),
        RequestIdInfo {
            event_id: run.state.last_event_id,
            event_type: EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
            buffered: false,
        },
    );
    for _ in 0..2 {
        run.apply(Command::AttachUpdateCallbacks {
            options: tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: "u".into(),
                attached_request_id: "shared".into(),
                attached_completion_callbacks: vec![vec![1]],
            },
            sent: false,
            now: now(),
            principal: None,
        })
        .unwrap();
    }
    let attached: Vec<_> = run
        .history
        .iter()
        .filter(|event| {
            matches!(
                event.kind,
                HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
            )
        })
        .map(|event| event.event_id)
        .collect();
    assert_eq!(attached.len(), 1);
    let entry = &run.state.request_id_infos["shared"];
    assert_eq!(entry.event_id, attached[0]);
    assert_ne!(entry.event_type, EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: v132-nexus, Property 11: update-callback attachment events
    // Holds survive only acceptance. Buffered repeats dedupe before and after the flush.
    #[test]
    fn update_callback_attachment_events(
        outcome in 0u8..4,
        arrivals in prop::collection::vec((0u8..6, 0u8..9, any::<u8>()), 0..32),
    ) {
        check_attachments(outcome, arrivals)?;
    }

    // Feature: update-refusals, Property 3: The completed ids are the history's
    /// Whatever the run's admissions, acceptances, responses and rejections, its
    /// completed ids are those of its history, including after a reset forks
    /// a prefix into a new run and discards completions beyond the fork.
    #[test]
    fn the_completed_ids_are_the_historys(
        ops in prop::collection::vec((0u8..6, 0u8..3, any::<usize>()), 1..16),
        final_fork in any::<usize>(),
    ) {
        let mut run = Run::start();
        for (kind, slot, fork) in ops {
            let update_id = format!("update-{slot}");
            let in_flight = run.state.admitted_updates.contains(&update_id)
                || run.state.pending_updates.contains_key(&update_id);
            // A refused step changes nothing, which the checks below still hold for.
            let _ = match kind {
                0 if !in_flight => run.admit(&update_id),
                1 if !run.state.pending_updates.contains_key(&update_id) => {
                    run.complete(vec![accepted(&update_id)])
                }
                2 if run.state.pending_updates.contains_key(&update_id) => {
                    run.complete(vec![responded(&update_id)])
                }
                3 => run.complete(vec![rejected(&update_id)]),
                // An admitted update accepted and completed in one task.
                4 if run.state.admitted_updates.contains(&update_id) => {
                    run.complete(vec![accepted(&update_id), responded(&update_id)])
                }
                5 => {
                    run.reset_at_fork(fork);
                    Ok(())
                }
                _ => Ok(()),
            };
            prop_assert_eq!(&run.state.completed_updates, &completed_update_ids(&run.history));
            prop_assert_eq!(&run.replayed().completed_updates, &run.state.completed_updates);
        }
        run.reset_at_fork(final_fork);
        prop_assert_eq!(&run.state.completed_updates, &completed_update_ids(&run.history));
        prop_assert_eq!(&run.replayed().completed_updates, &run.state.completed_updates);
    }

    // Feature: update-refusals, Property 4: A message for a completed update fails the task
    /// An acceptance, a rejection or a response for any of a run's completed
    /// updates fails the workflow task with v1.31.0's invalid state transition,
    /// so the kernel returns no transition to persist.
    #[test]
    fn a_message_for_a_completed_update_fails_the_task(
        completed in 1usize..4,
        target in 0usize..4,
        message_type in 0u8..3,
    ) {
        let mut run = Run::start();
        for index in 0..completed {
            let update_id = format!("update-{index}");
            run.admit(&update_id).unwrap();
            run.complete(vec![accepted(&update_id), responded(&update_id)]).unwrap();
        }
        let update_id = format!("update-{}", target % completed);
        run.started_task();
        let (body, name) = match message_type {
            0 => (accepted(&update_id), "Acceptance"),
            1 => (rejected(&update_id), "Rejection"),
            _ => (responded(&update_id), "Response"),
        };
        let refused = run.complete(vec![body]);
        prop_assert_eq!(refused, Err(refusal(&update_id, name, "Completed")));
    }

    // Feature: v132-lifecycle-fidelity, Property 41: A message is taken only in a state that allows it
    /// Whatever messages a completion holds for one update, and wherever the command that
    /// closes the workflow stands among them, the first that the update's state doesn't
    /// allow fails the task and names that state.
    #[test]
    fn a_message_is_taken_only_in_a_state_that_allows_it(
        before in 0u8..4,
        kinds in prop::collection::vec(0u8..4, 1..5),
        close_at in 0usize..6,
    ) {
        let id = "update-0";
        let mut run = Run::start();
        if before > 0 {
            run.admit(id).unwrap();
        }
        if before > 1 {
            run.complete(vec![accepted(id)]).unwrap();
        }
        if before > 2 {
            run.complete(vec![responded(id)]).unwrap();
        }
        let mut state = [None, Some("Sent"), Some("Accepted"), Some("Completed")]
            [usize::from(before)];
        let mut expected = Ok(());
        let mut commands = Vec::new();
        for (index, kind) in kinds.into_iter().enumerate() {
            if index == close_at {
                commands.push(WorkflowCommand::CompleteWorkflow { result: Payloads::default() });
            }
            let (body, name) = match kind {
                0 => (accepted(id), "Acceptance"),
                1 => (rejected(id), "Rejection"),
                2 => (responded(id), "Response"),
                _ => (accepted_without_message_id(id, 1), "Acceptance"),
            };
            commands.push(message(body));
            if expected.is_ok() {
                match model_message(state, kind, index >= close_at) {
                    Ok(next) => state = Some(next),
                    Err(refused) => expected = Err((name, refused)),
                }
            }
        }
        let result = run.complete_with(commands);
        match expected {
            Ok(()) => prop_assert_eq!(result, Ok(())),
            Err((name, Refused::In(state))) => {
                prop_assert_eq!(result, Err(refusal(id, name, state)));
            }
            Err((_, Refused::NoMessageId)) => prop_assert_eq!(
                result,
                Err(acceptance_without("accepted_request_message_id"))
            ),
            Err((_, Refused::NotFound)) => prop_assert!(
                matches!(result, Err(Reject::BadUpdateMessage { not_found: true, .. })),
                "{:?}", result
            ),
        }
    }
}

/// The ids of the completion events in either form, and of no other event.
#[test]
fn completed_update_ids_reads_both_completion_forms() {
    let event = |event_id, kind| HistoryEvent {
        event_id,
        kind,
        ..Run::start().history[0].clone()
    };
    let history = vec![
        event(
            1,
            HistoryEventKind::WorkflowExecutionUpdateCompleted {
                update_id: "legacy".into(),
                accepted_event_id: 1,
                result: payloads("result"),
            },
        ),
        event(
            2,
            HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                update_id: "failure-capable".into(),
                update_name: "handler".into(),
                accepted_event_id: 1,
                outcome: UpdateEventOutcome::Success(payloads("result")),
            },
        ),
        event(
            3,
            HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "current".into(),
                identity: "worker".into(),
                update_name: "handler".into(),
                accepted_event_id: 1,
                outcome: UpdateEventOutcome::Success(payloads("result")),
            },
        ),
        event(
            4,
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "accepted-only".into(),
                update_name: "handler".into(),
                accepted_request_sequencing_event_id: 1,
                accepted_request: None,
            },
        ),
    ];
    assert_eq!(
        completed_update_ids(&history),
        BTreeSet::from([
            "current".to_string(),
            "failure-capable".to_string(),
            "legacy".to_string()
        ])
    );
}

/// A run whose workflow task attempt has reached 3 refuses a new update, and
/// one whose attempt is 2 takes it (`updateworkflow/api.go:132-143 @ v1.31.0`).
#[test]
fn an_update_is_refused_from_the_third_task_attempt() {
    for (attempt, refused) in [(1, false), (2, false), (3, true), (4, true)] {
        let mut run = Run::start();
        run.state.workflow_task_attempt = attempt;
        let result = run.admit("update-0");
        assert_eq!(
            matches!(result, Err(Reject::UpdateWorkflowTaskFailing)),
            refused,
            "attempt {attempt}: {result:?}"
        );
    }
}
