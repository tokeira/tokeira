//! Events that wait in a run's state until its workflow task ends: what 0.9.1
//! reads of them, and where the rest of them stands. The sections that are
//! refused are in `older_view_tests`.

use time::Duration;
use tokeira_kernel::{self as now, BufferedEvent, WorkerVersionStamp};
use tokeira_types::Payloads;

use super::{
    history_details::EventDetail,
    history_details_tests::{cases, kind},
    older_view_tests::run,
    tests::{hex, stored},
    *,
};
use crate::previous_release::{self as then, tests::shape::drawn_variant};

fn waiting(kind: now::HistoryEventKind) -> BufferedEvent {
    BufferedEvent {
        admitted_at: OffsetDateTime::UNIX_EPOCH,
        kind,
        principal: None,
    }
}

fn holding(kinds: impl IntoIterator<Item = now::HistoryEventKind>) -> WorkflowState {
    let mut run = run();
    run.buffered_events = kinds.into_iter().map(waiting).collect();
    run
}

fn signal() -> now::HistoryEventKind {
    kind!(now WorkflowExecutionSignaled {
        signal_name: "s".into(),
        input: Payloads(vec![tokeira_types::Payload::new("a")]),
    })
}

fn canceled(failure: tokeira_types::Payload) -> now::HistoryEventKind {
    kind!(now NexusOperationCanceledWithFailure {
        operation_id: "o".into(),
        failure: failure,
    })
}

fn timer_fired() -> now::HistoryEventKind {
    kind!(now TimerFired { timer_id: "t".into() })
}

fn started() -> now::HistoryEventKind {
    kind!(now ActivityTaskStartedWithVersion {
        activity_id: "a".into(),
        worker_version: WorkerVersionStamp {
            build_id: "b".into(),
            use_versioning: true,
        },
    })
}

/// The payload of one section of a stored run.
fn section(bytes: &[u8], tag: u32) -> Option<Vec<u8>> {
    let ((_, _), extension) = postcard::take_from_bytes::<(u32, WorkflowState)>(bytes).unwrap();
    if extension.is_empty() {
        return None;
    }
    decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, extension)
        .unwrap()
        .into_iter()
        .find(|section| section.tag == tag)
        .map(|section| section.payload)
}

/// What the run is stored as, and the buffer that 0.9.1 reads. This release gets
/// the run back, and measures it right.
fn read(run: &WorkflowState) -> (Vec<u8>, Vec<then::BufferedEvent>) {
    let bytes = encode_workflow_state(run).unwrap();
    assert_eq!(workflow_state_encoded_len(run).unwrap(), bytes.len());
    assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), *run);
    let older = then::decode_workflow_state(run.run_key, &bytes).unwrap();
    (bytes, older.buffered_events)
}

// The same event and the same details as in history. One that is missing would
// make the run unreadable until its workflow task ends.
#[test]
fn each_new_buffered_event_has_a_substitute() {
    let mut found = 0;
    for case in cases() {
        let details = case.details();
        if !matches!(
            decode_exact::<Vec<EventDetail>>(&details).unwrap()[..],
            [EventDetail::ActivityStart { .. }
                | EventDetail::NexusCanceled
                | EventDetail::UpdateAdmitted(..)
                | EventDetail::UpdateCallbacks(_)]
        ) {
            continue;
        }
        found += 1;
        let (bytes, buffer) = read(&holding([case.exact.kind]));
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer[0].kind, case.older);
        let listed = [&[1, 0][..], &details].concat();
        assert_eq!(section(&bytes, 25), Some(listed));
        assert_eq!(section(&bytes, 22), None);
    }
    assert_eq!(found, 4);
}

#[test]
fn a_buffered_event_keeps_its_time_and_its_caller() {
    let mut run = holding([canceled(tokeira_types::Payload::new("f"))]);
    let admitted_at = run.started_at - Duration::hours(1);
    let principal = EventPrincipal {
        principal_type: "jwt".into(),
        name: "caller".into(),
    };
    run.buffered_events[0].admitted_at = admitted_at;
    run.buffered_events[0].principal = Some(principal);
    let (_, buffer) = read(&run);
    assert_eq!(buffer[0].admitted_at, admitted_at);
    let caller = buffer[0].principal.as_ref().unwrap();
    assert_eq!((&*caller.principal_type, &*caller.name), ("jwt", "caller"));
}

// The buffer is part of the positional state, and section 22 speaks of all of
// that. A second account of the same bytes could contradict it.
#[test]
fn binary_metadata_in_a_buffered_event_stands_in_section_22() {
    let failure = tokeira_types::Payload {
        metadata: [("encoding".to_owned(), vec![0xff, 0xfe])].into(),
        ..tokeira_types::Payload::new("f")
    };
    let (bytes, buffer) = read(&holding([canceled(failure)]));
    let then::HistoryEventKind::NexusOperationFailed { failure, .. } = &buffer[0].kind else {
        panic!("a failed operation")
    };
    assert_eq!(failure.metadata["encoding"], "\u{fffd}\u{fffd}");
    assert!(section(&bytes, 22).is_some());
    let listed = section(&bytes, 25).unwrap();
    assert_eq!(
        decode_exact::<Vec<(u32, Vec<EventDetail>)>>(&listed),
        Some(vec![(0, vec![EventDetail::NexusCanceled])])
    );
}

#[test]
fn a_mixed_buffer_keeps_its_order() {
    let run = holding([
        signal(),
        canceled(tokeira_types::Payload::new("f")),
        timer_fired(),
        started(),
    ]);
    let (bytes, buffer) = read(&run);
    let kinds: Vec<_> = buffer.into_iter().map(|event| event.kind).collect();
    assert!(matches!(
        kinds[..],
        [
            then::HistoryEventKind::WorkflowExecutionSignaled { .. },
            then::HistoryEventKind::NexusOperationFailed { .. },
            then::HistoryEventKind::TimerFired { .. },
            then::HistoryEventKind::ActivityTaskStarted { .. },
        ]
    ));
    let listed = section(&bytes, 25).unwrap();
    let places = decode_exact::<Vec<(u32, Vec<EventDetail>)>>(&listed).unwrap();
    assert!(places.iter().map(|(place, _)| *place).eq([1, 3]));

    // Once the task ends the events are in history, where 0.9.1 reads the same.
    let events: Vec<_> = run
        .buffered_events
        .iter()
        .zip(8..)
        .map(|(event, event_id)| HistoryEvent {
            event_id,
            happened_at: event.admitted_at,
            kind: event.kind.clone(),
            event_group_markers: Vec::new(),
            user_metadata: None,
        })
        .collect();
    let batch = encode_history_events(&events).unwrap();
    let history = then::decode_history_events(run.run_key, &batch).unwrap();
    assert!(history.into_iter().map(|event| event.kind).eq(kinds));
}

#[test]
fn an_ordinary_buffer_keeps_its_bytes() {
    for run in [holding([signal(), timer_fired()]), holding([])] {
        let (bytes, buffer) = read(&run);
        assert_eq!(buffer.len(), run.buffered_events.len());
        assert_eq!(section(&bytes, 25), None);
        let live = stored(&run, &state_sections(&run).unwrap());
        assert_eq!(hex(&bytes), hex(&live));
        assert!(matches!(
            older_view::split(&run).unwrap().0,
            Cow::Borrowed(_)
        ));
    }
}

// The kernel never holds such an event back. If it begins to, the write fails
// for that run, and the process goes on.
#[test]
fn an_event_that_is_never_held_back_is_not_written() {
    for kind in [
        kind!(now ActivityTaskScheduled { use_workflow_build_id: true }),
        kind!(now WorkflowExecutionStartedV3 {}),
    ] {
        let run = holding([signal(), kind]);
        for error in [
            encode_workflow_state(&run).unwrap_err(),
            workflow_state_encoded_len(&run).unwrap_err(),
        ] {
            let text = error.to_string();
            assert!(text.contains(&run.run_key.0.to_string()), "{text}");
            assert!(text.contains("holds back an event of kind"), "{text}");
        }
    }
}
