//! Limits of zero, which mean "no limit" to 1.32. The nodes of 0.9.1 decide with
//! rules of their own when a run, an activity or an operation has had its time.

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    self as now, BasicKernel, Command, HistoryEvent, HistoryEventKind, Kernel, LoadedRun,
};
use tokeira_types::WorkerIdentity;

use super::{
    shape::{drawn_variant, variants},
    values::*,
};
use crate::{
    codec::{self as now_codec},
    memory::successor_tests::start_request,
    previous_release::{
        self as then, codec,
        deadlines::{
            WorkflowTimeoutEntry, WorkflowTimeoutViolation, activity_offer_expires_at,
            evaluate_activity_timeout_with_heartbeat, evaluate_nexus_timeout,
            evaluate_workflow_timeout,
        },
    },
};

const START: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;
const YEARS_LATER: OffsetDateTime = START.saturating_add(Duration::weeks(1_000));

const ZERO: Option<Duration> = Some(Duration::ZERO);
const AN_HOUR: Option<Duration> = Some(Duration::HOUR);

/// What 0.9.1 reads from a batch with these events. 1.32 reads the same bytes
/// back as it wrote them.
fn read_by_0_9_1(events: &[HistoryEvent]) -> Vec<then::HistoryEvent> {
    let bytes = now_codec::encode_history_events(events).unwrap();
    assert_eq!(
        now_codec::decode_history_events(run_key(), &bytes).unwrap(),
        events
    );
    codec::decode_history_events(run_key(), &bytes).unwrap()
}

/// The execution limit and the run limit, in the kinds of either release that
/// have them, and in those that only one of them has.
macro_rules! limits {
    ($types:ident $(+ $fresh:ident)*, $kind:expr) => {
        match $kind {
            $types::HistoryEventKind::WorkflowExecutionStarted {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | $types::HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | $types::HistoryEventKind::StartChildWorkflowExecutionInitiated {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | $types::HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            }
            | $types::HistoryEventKind::WorkflowExecutionContinuedAsNew {
                workflow_execution_timeout,
                workflow_run_timeout,
                ..
            } => Some([workflow_execution_timeout, workflow_run_timeout]),
            $(
                $types::HistoryEventKind::$fresh {
                    workflow_execution_timeout,
                    workflow_run_timeout,
                    ..
                } => Some([workflow_execution_timeout, workflow_run_timeout]),
            )*
            _ => None,
        }
    };
}

fn event(kind: HistoryEventKind) -> HistoryEvent {
    HistoryEvent {
        event_id: 5,
        happened_at: START,
        kind,
        event_group_markers: Vec::new(),
        user_metadata: None,
    }
}

/// Every event that 0.9.1 reads limits from, with these two.
fn events_with(limits: [Option<Duration>; 2]) -> Vec<HistoryEvent> {
    let events: Vec<_> = (0..variants::<HistoryEventKind>())
        .filter_map(|index| {
            let mut kind: HistoryEventKind = drawn_variant(index, &[]);
            let [execution, run] = limits!(now + WorkflowExecutionStartedV3, &mut kind)?;
            [*execution, *run] = limits;
            Some(event(kind))
        })
        .collect();
    assert_eq!(events.len(), 6);
    events
}

/// What 0.9.1 finds passed in a run that it started with these limits.
fn passed(limits: [Option<Duration>; 2], at: OffsetDateTime) -> Option<WorkflowTimeoutViolation> {
    let [workflow_execution_timeout, workflow_run_timeout] = limits;
    let entry = WorkflowTimeoutEntry {
        workflow_execution_timeout,
        workflow_run_timeout,
        started_at: START,
        workflow_start_delay: None,
        first_run_started_at: None,
    };
    evaluate_workflow_timeout(&entry, at)
}

// The owner of a child's shard starts the child with the limits in its parent's
// event, and a node that resets a run takes them from the run's own start.
#[test]
fn a_zero_limit_in_history_never_passes_in_the_previous_release() {
    use WorkflowTimeoutViolation::{ExecutionTimeout, RunTimeout};
    assert_eq!(passed([ZERO, None], START), Some(ExecutionTimeout));
    assert_eq!(passed([None, ZERO], START), Some(RunTimeout));
    for (stored, reads, passes) in [
        ([ZERO, None], [None, None], None),
        ([None, ZERO], [None, None], None),
        ([ZERO, ZERO], [None, None], None),
        ([ZERO, AN_HOUR], [None, AN_HOUR], Some(RunTimeout)),
        ([AN_HOUR, ZERO], [AN_HOUR, None], Some(ExecutionTimeout)),
        (
            [AN_HOUR, AN_HOUR],
            [AN_HOUR, AN_HOUR],
            Some(ExecutionTimeout),
        ),
    ] {
        for event in read_by_0_9_1(&events_with(stored)) {
            let [execution, run] = limits!(then, &event.kind).expect("the kind that was stored");
            let read = [*execution, *run];
            assert_eq!(read, reads, "{:?}", event.kind);
            assert_eq!(passed(read, START), None);
            assert_eq!(passed(read, YEARS_LATER), passes);
        }
    }
}

// The state is what 0.9.1 makes its timers of. The kernel keeps no zero there,
// and the start in history says what the client sent.
#[test]
fn a_run_without_limits_never_passes_in_the_previous_release() {
    let run = plain_state();
    let mut request = start_request(&run, &run, 0);
    request.workflow_execution_timeout = ZERO;
    request.workflow_run_timeout = ZERO;
    let started = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(request))
        .unwrap();
    let state = started.next_state;
    let bytes = now_codec::encode_workflow_state(&state).unwrap();
    let read = codec::decode_workflow_state(state.run_key, &bytes).unwrap();
    assert_eq!(
        evaluate_workflow_timeout(&(&read).into(), YEARS_LATER),
        None
    );

    let start = &started.history_events[..1];
    let limits = limits!(now, &start[0].kind).expect("the run's start");
    assert_eq!(limits, [&ZERO, &ZERO]);
    let read = read_by_0_9_1(start);
    let limits = limits!(then, &read[0].kind).expect("the run's start");
    assert_eq!(limits, [&None, &None]);
}

/// The first activity of the run as 0.9.1 reads it.
fn activity_then(activity: now::ActivityState) -> then::ActivityState {
    let mut state = plain_state();
    state.activities.insert("activity".into(), activity);
    let bytes = now_codec::encode_workflow_state(&state).unwrap();
    let mut read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
    read.activities.remove("activity").expect("the activity")
}

// Here a zero stays as it is: 0.9.1 passes over it.
#[test]
fn a_zero_activity_limit_never_passes_in_the_previous_release() {
    let waiting = |limit| now::ActivityState {
        activity_id: "activity".into(),
        schedule_event_id: 5,
        attempt: 1,
        scheduled_at: START,
        current_attempt_scheduled_at: Some(START),
        schedule_to_close_timeout: limit,
        schedule_to_start_timeout: limit,
        start_to_close_timeout: limit,
        heartbeat_timeout: limit,
        ..plain()
    };
    let started = |limit| now::ActivityState {
        started_at: Some(START),
        started_event_id: Some(7),
        started_identity: Some(WorkerIdentity("worker".into())),
        ..waiting(limit)
    };
    for activity in [waiting(ZERO), started(ZERO)] {
        let read = activity_then(activity);
        assert_eq!(read.schedule_to_close_timeout, ZERO);
        let passed = evaluate_activity_timeout_with_heartbeat(&read, None, YEARS_LATER);
        assert_eq!(passed, None);
    }
    for activity in [waiting(AN_HOUR), started(AN_HOUR)] {
        let read = activity_then(activity);
        assert!(evaluate_activity_timeout_with_heartbeat(&read, None, YEARS_LATER).is_some());
    }
    let offered = |limit| activity_offer_expires_at(&activity_then(waiting(limit)), YEARS_LATER);
    assert!(offered(None).is_some());
    assert_eq!(offered(ZERO), offered(None));
    assert_eq!(offered(AN_HOUR), None);
}

#[test]
fn a_zero_limit_of_an_operation_never_passes_in_the_previous_release() {
    let passed = |limit, started_at: Option<OffsetDateTime>| {
        let operation = now::PendingNexusOperation {
            scheduled_event_id: 5,
            scheduled_at: START,
            schedule_to_close_timeout: limit,
            schedule_to_start_timeout: limit,
            start_to_close_timeout: limit,
            started: started_at.is_some(),
            started_at,
            ..plain()
        };
        let mut state = plain_state();
        state
            .pending_nexus_operations
            .insert("operation".into(), operation);
        let bytes = now_codec::encode_workflow_state(&state).unwrap();
        let read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
        evaluate_nexus_timeout(&read.pending_nexus_operations["operation"], YEARS_LATER)
    };
    for started_at in [None, Some(START)] {
        assert_eq!(passed(ZERO, started_at), None);
        assert!(passed(AN_HOUR, started_at).is_some());
    }
}
