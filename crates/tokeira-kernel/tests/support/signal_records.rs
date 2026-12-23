//! Where a signal's event lies once its request record has been written.
//!
//! A request record holds the transition in which its ID came. The runtime tells a
//! signal's record from another request's by looking in two places: the run's
//! buffer, and the first batch written in the record's transition or after it
//! (`run_applied_signal`, `crates/tokeira-runtime/src/signal_limits.rs`).

use std::collections::BTreeSet;

use tokeira_kernel::{
    ResetRequest, RetryState, TerminateOnWorkflowTaskFailedRequest, TerminateRequest,
    WorkflowExecutionTimedOutRequest, WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType,
    WorkflowTimeoutType, limits::MAXIMUM_BUFFERED_EVENTS_BATCH,
};

use super::*;

/// What a run stores: its state, a batch for each transition that wrote events,
/// and for each signal the transition that its record names.
struct Run {
    state: WorkflowState,
    batches: Vec<(TransitionSeq, Vec<HistoryEvent>)>,
    records: BTreeMap<String, TransitionSeq>,
}

impl Run {
    fn started() -> Self {
        let start = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start_request()))
            .unwrap();
        let mut run = Self {
            state: start.next_state.clone(),
            batches: Vec::new(),
            records: BTreeMap::new(),
        };
        run.store(start);
        run
    }

    fn store(&mut self, transition: Transition) {
        let sequence = transition.next_state.transition_seq;
        if !transition.history_events.is_empty() {
            self.batches
                .push((sequence, transition.history_events.to_vec()));
        }
        for op in &transition.request_dedupe_ops {
            if op.request_id.0.starts_with("signal-") {
                self.records.insert(op.request_id.0.clone(), sequence);
            }
        }
        self.state = transition.next_state;
    }

    /// Store what the command does, unless the run refuses it.
    fn apply(&mut self, command: Command) -> bool {
        let loaded = LoadedRun::Existing(self.state.clone());
        let Ok(transition) = BasicKernel.apply(loaded, command) else {
            return false;
        };
        self.store(transition);
        true
    }

    fn signal(&mut self) -> bool {
        self.apply(signal_command(self.records.len()))
    }

    /// The signals whose events aren't exactly where the runtime looks.
    fn misplaced(&self) -> Vec<&String> {
        self.records
            .iter()
            .filter(|(id, recorded_at)| {
                let is_it = |kind: &HistoryEventKind| {
                    matches!(kind, HistoryEventKind::WorkflowExecutionSignaled { request_id, .. }
                        if request_id == *id)
                };
                let buffered = self
                    .state
                    .buffered_events
                    .iter()
                    .any(|event| is_it(&event.kind));
                let written = self
                    .batches
                    .iter()
                    .find(|(sequence, _)| sequence >= *recorded_at)
                    .is_some_and(|(_, events)| events.iter().any(|event| is_it(&event.kind)));
                buffered == written
            })
            .map(|(id, _)| id)
            .collect()
    }
}

/// Everything that can take a workflow task from the worker that holds it, and
/// so writes the buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Ending {
    Complete,
    /// The worker closes the run. One that hasn't seen a buffered signal is
    /// refused, and its task fails.
    Close,
    Fail,
    TimeOut,
    Overflow,
    /// The run is the one that the reset forks.
    Reset,
    Terminate,
    TerminateForFailure,
    RunTimeOut,
}

const ENDINGS: [Ending; 9] = [
    Ending::Complete,
    Ending::Close,
    Ending::Fail,
    Ending::TimeOut,
    Ending::Overflow,
    Ending::Reset,
    Ending::Terminate,
    Ending::TerminateForFailure,
    Ending::RunTimeOut,
];

/// Apply `ending` to a run whose worker holds a workflow task.
fn end_task(run: &mut Run, ending: Ending) {
    let pending = run.state.pending_workflow_task.as_ref().unwrap();
    let (logical_seq, started_event_id) = (pending.logical_seq, pending.started_event_id.unwrap());
    let failure = |failure_cause| WorkflowTaskFailedRequest {
        worker_version: None,
        logical_seq,
        started_event_id,
        failure_cause,
        failure_details: None,
        worker_identity: WorkerIdentity("worker".into()),
        request: request("fail"),
        now: now(),
        reset_reapply: Vec::new(),
        history_size_bytes: 0,
        advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        terminate_reason: None,
    };
    let command = match ending {
        Ending::Complete => completion(&run.state, Vec::new(), 0),
        Ending::Close => {
            let close = completion(
                &run.state,
                vec![WorkflowCommand::CompleteWorkflow {
                    result: payloads("result"),
                }],
                0,
            );
            if run.state.buffered_events.is_empty() {
                close
            } else {
                assert!(!run.apply(close), "the worker must see the signal first");
                Command::WorkflowTaskCompletionFailed(failure(
                    WorkflowTaskFailedCause::UnhandledCommand,
                ))
            }
        }
        Ending::Fail => Command::WorkflowTaskFailed(failure(
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        )),
        Ending::TimeOut => Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
            logical_seq,
            started_event_id,
            timeout_type: WorkflowTaskTimeoutType::StartToClose,
            now: now(),
        }),
        Ending::Overflow => {
            while !run.state.buffered_events.is_empty()
                || run
                    .state
                    .pending_workflow_task
                    .as_ref()
                    .is_some_and(|task| task.started_event_id.is_some())
            {
                assert!(run.signal());
                assert!(run.state.buffered_events.len() <= MAXIMUM_BUFFERED_EVENTS_BATCH);
                assert_eq!(run.misplaced(), Vec::<&String>::new());
            }
            return;
        }
        Ending::Reset => Command::Reset(ResetRequest {
            fork_event_id: 3,
            new_run_id: RunId::new(),
            reapply_exclude_signal: false,
            reapply_exclude_update: false,
            reapply_exclude_nexus: false,
            reapply_exclude_all: false,
            post_reset_versioning_overrides: Vec::new(),
            expected_current_run_key: None,
            reason: "reset".into(),
            request: request("reset"),
            now: now(),
        }),
        Ending::Terminate => Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "terminated".into(),
            details: None,
            identity: "client".into(),
            links: Vec::new(),
            request: request("terminate"),
            now: now(),
        }),
        Ending::TerminateForFailure => {
            Command::TerminateOnWorkflowTaskFailed(TerminateOnWorkflowTaskFailedRequest {
                logical_seq,
                started_event_id,
                reason: "GrpcMessageTooLarge".into(),
                identity: "history-service".into(),
                request: request("terminate"),
                now: now(),
            })
        }
        Ending::RunTimeOut => {
            Command::WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest {
                timeout_type: WorkflowTimeoutType::RunTimeout,
                retry_state: RetryState::Timeout,
                new_execution_run_id: None,
                now: now(),
            })
        }
    };
    assert!(run.apply(command), "{ending:?} must apply");
}

/// Start the pending workflow task, unless there is none or a worker holds it.
fn hold_task(run: &mut Run, index: usize) -> bool {
    let startable = run.state.status == ExecutionStatus::Running
        && run
            .state
            .pending_workflow_task
            .as_ref()
            .is_some_and(|task| task.started_event_id.is_none());
    if startable {
        run.store(start_task(&run.state, index));
    }
    startable
}

/// A signal's record names the transition that took it. Until the held task ends
/// the event is buffered, and then it is in the next batch the run writes.
#[test]
fn every_end_of_a_held_task_writes_its_buffered_signals_first() {
    for ending in ENDINGS {
        // A later attempt writes its own events only when it ends.
        for transient in [false, true] {
            let mut run = Run::started();
            assert!(hold_task(&mut run, 0));
            if transient {
                end_task(&mut run, Ending::Fail);
                assert!(hold_task(&mut run, 1));
            }
            for _ in 0..3 {
                let batches = run.batches.len();
                assert!(run.signal());
                assert_eq!(run.batches.len(), batches, "the signal must be buffered");
                assert_eq!(run.misplaced(), Vec::<&String>::new(), "{ending:?}");
            }
            let batches = run.batches.len();
            end_task(&mut run, ending);
            assert!(
                run.state.buffered_events.is_empty(),
                "{ending:?} {transient}"
            );
            assert_eq!(run.batches.len(), batches + 1, "{ending:?} {transient}");
            assert_eq!(
                run.misplaced(),
                Vec::<&String>::new(),
                "{ending:?} {transient}"
            );
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Signal,
    /// Another request, whose event is buffered while a worker holds a task.
    Options,
    /// Schedules a speculative task if the run has none.
    Update,
    Hold,
    End(Ending),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => Just(Step::Signal),
        2 => Just(Step::Options),
        2 => Just(Step::Update),
        5 => Just(Step::Hold),
        // The other endings close the run, whatever it has buffered.
        4 => (0usize..4).prop_map(|index| Step::End(ENDINGS[index])),
        1 => (4usize..ENDINGS.len()).prop_map(|index| Step::End(ENDINGS[index])),
    ]
}

fn options_command(index: usize) -> Command {
    Command::UpdateExecutionOptions(tokeira_kernel::UpdateExecutionOptionsRequest {
        versioning_override: tokeira_kernel::VersioningOverrideChange::Unchanged,
        completion_callbacks: tokeira_kernel::FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: Some(format!("attached-{index}")),
        request: request(&format!("attached-{index}")),
        now: now(),
        priority: tokeira_kernel::FieldChange::Unchanged,
        completion_callback_limit: None,
    })
}

// Feature: v132-lifecycle-fidelity, Property 38: at every moment of a run, each
// signal's event is in its buffer or in the first batch at or after its record's
// transition, and never in both.
#[test]
fn a_signals_event_is_buffered_or_in_the_first_batch_from_its_record_on() {
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig::with_cases(512));
    let ended = std::cell::RefCell::new(BTreeSet::new());
    runner
        .run(&proptest::collection::vec(step(), 1..60), |steps| {
            let mut run = Run::started();
            for (index, step) in steps.into_iter().enumerate() {
                match step {
                    Step::Signal => {
                        run.signal();
                    }
                    Step::Options => {
                        run.apply(options_command(index));
                    }
                    Step::Update => {
                        run.apply(update_command(
                            &format!("update-{index}"),
                            UpdateLimits::default(),
                            0,
                            1,
                        ));
                    }
                    Step::Hold => {
                        hold_task(&mut run, index);
                    }
                    Step::End(ending) => {
                        let held = run.state.status == ExecutionStatus::Running
                            && run
                                .state
                                .pending_workflow_task
                                .as_ref()
                                .is_some_and(|task| task.started_event_id.is_some());
                        if held {
                            if !run.state.buffered_events.is_empty() {
                                ended.borrow_mut().insert(ending);
                            }
                            end_task(&mut run, ending);
                        }
                    }
                }
                prop_assert_eq!(run.misplaced(), Vec::<&String>::new());
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        ended.into_inner(),
        BTreeSet::from(ENDINGS),
        "every ending must have met a buffered event"
    );
}
