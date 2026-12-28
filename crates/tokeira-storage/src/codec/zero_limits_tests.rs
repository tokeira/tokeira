//! Where a batch of history says that a workflow limit is zero, and the batches
//! that are refused because it doesn't fit them. What 0.9.1 makes of the same
//! batches is in `previous_release`.

use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{EventGroupMarker, HistoryEventKind};

use super::{
    tests::{defect, encoded, hex},
    *,
};
use crate::previous_release::tests::{shape::drawn_variant, values::run_key};

const ZERO: Option<Duration> = Some(Duration::ZERO);

/// A child's start with these limits of its execution and its run.
pub(crate) fn child(execution: Option<Duration>, run: Option<Duration>) -> HistoryEventKind {
    let mut kind = (0..)
        .map(|index| drawn_variant(index, &[]))
        .find(|kind| {
            matches!(
                kind,
                HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. }
            )
        })
        .expect("a child's start");
    if let HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
        workflow_execution_timeout,
        workflow_run_timeout,
        ..
    } = &mut kind
    {
        *workflow_execution_timeout = execution;
        *workflow_run_timeout = run;
    }
    kind
}

fn events(kinds: Vec<HistoryEventKind>) -> Vec<HistoryEvent> {
    (1..)
        .zip(kinds)
        .map(|(event_id, kind)| HistoryEvent {
            event_id,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind,
            event_group_markers: Vec::new(),
            user_metadata: None,
        })
        .collect()
}

fn timer() -> HistoryEventKind {
    HistoryEventKind::TimerFired {
        timer_id: "t".into(),
        started_event_id: 3,
    }
}

/// Three events, of which the second and the third are a child's start.
fn batch(first: [Option<Duration>; 2], second: [Option<Duration>; 2]) -> Vec<HistoryEvent> {
    events(vec![
        timer(),
        child(first[0], first[1]),
        child(second[0], second[1]),
    ])
}

#[test]
fn zero_limits_follow_the_events_in_frozen_bytes() {
    let zeros = batch([None, ZERO], [ZERO, ZERO]);
    let none = batch([None, None], [None, None]);
    let older = encoded(&none);
    let section = "d8aeada205011a050201020203";
    assert_eq!(hex(&encoded(&zeros)), format!("{}{section}", hex(&older)));
}

// A batch of a development build holds its zeros in the events themselves. Now
// they stand in their own section, beside what else the events gained.
#[test]
fn zero_limits_stand_beside_the_details() {
    let mut zeros = batch([ZERO, ZERO], [None, ZERO]);
    let without = encoded(&zeros);
    zeros[0].event_group_markers = vec![EventGroupMarker::Unset];
    let development = postcard::to_allocvec(&(HISTORY_BATCH_V3, &zeros)).unwrap();
    assert_eq!(
        decode_history_events(run_key(), &development).unwrap(),
        zeros
    );

    let none = encoded(&batch([None, None], [None, None]));
    let limits = "1a050201030202";
    assert_eq!(hex(&without[none.len()..]), format!("d8aeada20501{limits}"));
    assert_eq!(
        hex(&encoded(&zeros)[none.len()..]),
        format!("d8aeada20502{limits}1b06010001000100")
    );
}

#[test]
fn zero_limits_that_do_not_belong_refuse_the_batch() {
    let hour = Some(Duration::HOUR);
    let events = batch([None, None], [hour, None]);
    let older = encode_history_events(&events).unwrap();
    let read = |extension: &[u8]| {
        decode_history_events(run_key(), &[older.as_slice(), extension].concat())
    };
    let frame = |tag, payload: &[u8]| {
        let section = ExtensionSection {
            tag,
            payload: payload.to_vec(),
        };
        encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &[section]).unwrap()
    };
    let order = "empty, unordered or duplicate zero limits";
    let place = "zero limit without its event";
    for (payload, expected) in [
        (&[0xff; 3][..], "undecodable zero limits"),
        (&[1, 1, 2, 0], "undecodable zero limits"),
        (&[0], order),
        (&[2, 1, 1, 1, 2], order),
        (&[2, 2, 2, 1, 2], order),
        (&[1, 1, 0], "unknown zero limit"),
        (&[1, 1, 4], "unknown zero limit"),
        // A timer, and the place after the last event.
        (&[1, 0, 2], place),
        (&[1, 3, 2], place),
        (&[1, 2, 1], "zero limit beside another one"),
        (&[1, 2, 3], "zero limit beside another one"),
    ] {
        let error = read(&frame(ZERO_LIMITS_SECTION, payload)).unwrap_err();
        assert_eq!(defect(error), expected, "{payload:?}");
    }
    let whole = frame(ZERO_LIMITS_SECTION, &[1, 2, 2]);
    let mut restored = events.clone();
    restored[2].kind = child(hour, ZERO);
    assert_eq!(read(&whole).unwrap(), restored);
    for (extension, expected) in [
        (&whole[..3], "truncated extension magic"),
        (&whole[..whole.len() - 1], "undecodable extension sections"),
        (
            &[&whole[..], &[0]].concat(),
            "bytes after the extension sections",
        ),
        (&[7, 0], "unknown extension magic"),
    ] {
        assert_eq!(defect(read(extension).unwrap_err()), expected);
    }
    // A later release may say more about the events.
    assert_eq!(read(&frame(99, &[1])).unwrap(), events);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// A reset cuts copied history where the encoder's own sizes say. The places
    /// of a long batch take more than one byte.
    #[test]
    fn a_reset_counts_the_zero_limits(
        kinds in prop::collection::vec(0_u8..5, 1..200),
        max_bytes in 1_usize..6_000,
    ) {
        let mut events = events(kinds.iter().map(|kind| match kind {
            0 => child(None, None),
            1 => child(None, ZERO),
            2 => child(ZERO, ZERO),
            3 => child(ZERO, Some(Duration::HOUR)),
            _ => timer(),
        }).collect());
        // In some of the draws the last batch has a second section.
        if kinds[0] == 0 && let Some(last) = events.last_mut() {
            last.event_group_markers = vec![EventGroupMarker::Unset];
        }
        let mut expected = Vec::new();
        let mut start = 0;
        for index in 0..events.len() {
            let len = encode_history_events(&events[start..=index]).unwrap().len();
            if len > max_bytes && index > start {
                expected.push(start..index);
                start = index;
            }
        }
        expected.push(start..events.len());
        let principals = vec![None; events.len()];
        prop_assert_eq!(
            reset_history_batches(&events, &principals, max_bytes).unwrap(),
            expected
        );
    }
}
