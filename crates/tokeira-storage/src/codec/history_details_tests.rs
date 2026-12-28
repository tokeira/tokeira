//! What an event holds that 0.9.1 has no place for: where it is stored, what
//! 0.9.1 reads instead, and the batches that are refused because a detail
//! doesn't fit its event. What 0.9.1 makes of any batch is compared with a second
//! account in `previous_release`.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    self as now, AdmittedUpdateRequest, EventGroupMarker, FieldChange, UpdateAdmittedOrigin,
    UpdateEventOutcome, UserMetadata, VersionTarget, VersioningOverride, WorkerVersionStamp,
    WorkflowTaskFailedCause, WorkflowUpdateOptionsUpdate, WorkflowVersioningInfo,
};
use tokeira_types::{BuildId, Headers, Payload, Payloads};

use super::{
    history_details::{EventDetail, split},
    tests::{defect, encoded, hex, unhex, version},
    *,
};
use crate::{
    previous_release::{
        self as then,
        tests::{
            shape::{drawn, drawn_variant},
            values::run_key,
        },
    },
    value_parts,
};

/// The kind of this name in either release, with only these fields set.
macro_rules! kind {
    ($types:ident $kind:ident {}) => {
        (0..)
            .map(|index| drawn_variant::<$types::HistoryEventKind>(index, &[]))
            .find(|kind| matches!(kind, $types::HistoryEventKind::$kind { .. }))
            .expect("a kind of this release")
    };
    ($types:ident $kind:ident { $($field:ident: $value:expr),+ $(,)? }) => {{
        let mut kind = kind!($types $kind {});
        let values = ($($value,)+);
        let $types::HistoryEventKind::$kind { $($field,)+ .. } = &mut kind else {
            unreachable!("asked for this kind")
        };
        ($(*$field,)+) = values;
        kind
    }};
}
pub(super) use kind;

/// The kinds of 0.9.1, by their stored numbers.
const OLDER_KINDS: std::ops::Range<u32> = 0..65;

fn event(kind: now::HistoryEventKind) -> HistoryEvent {
    HistoryEvent {
        event_id: 5,
        happened_at: OffsetDateTime::UNIX_EPOCH,
        kind,
        event_group_markers: Vec::new(),
        user_metadata: None,
    }
}

/// The bytes that 0.9.1 writes for one event with the same id and time.
fn older_batch(kind: then::HistoryEventKind) -> Vec<u8> {
    let event = then::HistoryEvent {
        event_id: 5,
        happened_at: OffsetDateTime::UNIX_EPOCH,
        kind,
    };
    then::encode_history_events(&[event]).unwrap()
}

fn frame(sections: &[(u32, &[u8])]) -> Vec<u8> {
    let sections: Vec<_> = sections
        .iter()
        .map(|(tag, payload)| ExtensionSection {
            tag: *tag,
            payload: payload.to_vec(),
        })
        .collect();
    encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap()
}

fn older_payload(data: &str) -> then::Payload {
    then::Payload {
        data: data.into(),
        metadata: BTreeMap::new(),
        external_payloads: Vec::new(),
    }
}

fn older_payloads(data: &str) -> then::Payloads {
    then::Payloads(vec![older_payload(data)])
}

fn older_pin() -> then::VersioningOverride {
    then::VersioningOverride::Pinned {
        version: then::WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: "b".into(),
        },
    }
}

fn older_versioning() -> then::WorkflowVersioningInfo {
    then::WorkflowVersioningInfo {
        versioning_override: Some(older_pin()),
        ..drawn(&[])
    }
}

fn one_time() -> VersioningOverride {
    VersioningOverride::OneTime {
        target: version("b"),
    }
}

fn unrecognised() -> VersioningOverride {
    VersioningOverride::PinnedUnrecognised {
        version: version("b"),
        behavior: 7,
    }
}

fn stamp() -> WorkerVersionStamp {
    WorkerVersionStamp {
        build_id: "b".into(),
        use_versioning: true,
    }
}

fn request() -> AdmittedUpdateRequest {
    AdmittedUpdateRequest {
        update_id: "u".into(),
        identity: "i".into(),
        update_name: "n".into(),
        header: Some(Headers([("k".to_owned(), Payload::new("v"))].into())),
        input: Some(Payloads(vec![Payload::new("a")])),
        request_id: "r".into(),
        completion_callbacks: vec![vec![1]],
        links: Vec::new(),
    }
}

fn accepted(request: Option<AdmittedUpdateRequest>) -> HistoryEvent {
    event(kind!(now WorkflowExecutionUpdateAcceptedV2 {
        update_id: "u".into(),
        update_name: "n".into(),
        accepted_request_sequencing_event_id: 3,
        accepted_request: request,
    }))
}

fn older_accepted(input: then::Payloads) -> then::HistoryEventKind {
    kind!(then WorkflowExecutionUpdateAccepted {
        update_id: "u".into(),
        update_name: "n".into(),
        input: input,
        accepted_request_sequencing_event_id: 3,
    })
}

/// An event with something that 0.9.1 can't hold, the kind that it reads, and
/// the details that hold the rest.
pub(super) struct Case {
    pub(super) exact: HistoryEvent,
    pub(super) older: then::HistoryEventKind,
    details: &'static str,
}

/// One for each thing that an event gained since 0.9.1. The bytes are worked out
/// from postcard's rules and the order of the variants and the fields.
pub(super) fn cases() -> Vec<Case> {
    let case = |exact, older, details| Case {
        exact,
        older,
        details,
    };
    vec![
        case(
            HistoryEvent {
                event_group_markers: vec![EventGroupMarker::Unset],
                ..event(kind!(now TimerFired { timer_id: "t".into() }))
            },
            kind!(then TimerFired { timer_id: "t".into() }),
            "01000100",
        ),
        case(
            HistoryEvent {
                user_metadata: Some(UserMetadata {
                    summary: Some(Payload::new("s")),
                    details: Some(Payload::new("d")),
                }),
                ..event(kind!(now TimerStarted { timer_id: "t".into() }))
            },
            kind!(then TimerStarted { timer_id: "t".into() }),
            "010101017300000101640000",
        ),
        // The value follows 30 bytes of the event.
        case(
            event(kind!(now ActivityTaskCompleted {
                activity_id: "a".into(),
                result: Payloads(vec![Payload {
                    metadata: [("encoding".to_owned(), vec![0xff, 0xfe])].into(),
                    ..Payload::new("1")
                }]),
            })),
            kind!(then ActivityTaskCompleted {
                activity_id: "a".into(),
                result: then::Payloads(vec![then::Payload {
                    metadata: [("encoding".to_owned(), "\u{fffd}\u{fffd}".to_owned())].into(),
                    ..older_payload("1")
                }]),
            }),
            "0102011e02fffe",
        ),
        case(
            event(kind!(now WorkflowExecutionStartedV2 {
                inherited_build_id: Some(BuildId("a".into())),
                source_version_stamp: Some(stamp()),
            })),
            kind!(then WorkflowExecutionStartedV2 {}),
            "0103010161010162 0100",
        ),
        // A start of the newer kind without a deadline.
        case(
            event(kind!(now WorkflowExecutionStartedV3 {})),
            kind!(then WorkflowExecutionStartedV2 {}),
            "010300000100",
        ),
        case(
            event(kind!(now WorkflowExecutionStartedV2 {
                versioning_info: Some(WorkflowVersioningInfo {
                    versioning_override: Some(one_time()),
                    last_notified_revision: 3,
                    declined_revision: 4,
                    ..Default::default()
                }),
            })),
            kind!(then WorkflowExecutionStartedV2 {
                versioning_info: Some(older_versioning()),
            }),
            "0104010201640162 0608",
        ),
        case(
            event(kind!(now WorkflowExecutionContinuedAsNew {
                successor_versioning_info: Some(WorkflowVersioningInfo {
                    versioning_override: Some(unrecognised()),
                    ..Default::default()
                }),
            })),
            kind!(then WorkflowExecutionContinuedAsNew {
                successor_versioning_info: Some(older_versioning()),
            }),
            "01040103016401620e0000",
        ),
        case(
            event(kind!(now WorkflowTaskStarted {
                target_revision_number: 9,
                worker_version: Some(stamp()),
                build_id_redirect_counter: 2,
            })),
            kind!(then WorkflowTaskStarted {}),
            "0105120101620104",
        ),
        case(
            event(kind!(now ActivityTaskScheduled {
                activity_id: "a".into(),
                use_workflow_build_id: true,
            })),
            kind!(then ActivityTaskScheduled { activity_id: "a".into() }),
            "0106",
        ),
        case(
            event(kind!(now ActivityTaskStartedWithVersion {
                activity_id: "a".into(),
                last_failure: Some(Payload::new("f")),
                worker_version: stamp(),
                build_id_redirect_counter: 1,
            })),
            kind!(then ActivityTaskStarted {
                activity_id: "a".into(),
                last_failure: Some(older_payload("f")),
            }),
            "010701620102",
        ),
        case(
            event(kind!(now WorkflowExecutionContinuedAsNew { inherit_build_id: true })),
            kind!(then WorkflowExecutionContinuedAsNew {}),
            "0108",
        ),
        case(
            event(kind!(now StartChildWorkflowExecutionInitiatedV2 { inherit_build_id: true })),
            kind!(then StartChildWorkflowExecutionInitiatedV2 {}),
            "0108",
        ),
        // 0.9.1 knows this override, but has no place for one of a child.
        case(
            event(kind!(now StartChildWorkflowExecutionInitiatedV2 {
                versioning_override: Some(VersioningOverride::AutoUpgrade),
            })),
            kind!(then StartChildWorkflowExecutionInitiatedV2 {}),
            "010901",
        ),
        case(
            event(
                kind!(now SignalExternalWorkflowExecutionInitiatedChildOnly {
                    signal_name: "s".into(),
                    input: Payloads(vec![Payload::new("p")]),
                }),
            ),
            kind!(then SignalExternalWorkflowExecutionInitiated {
                signal_name: "s".into(),
                input: older_payloads("p"),
            }),
            "010a0100",
        ),
        case(
            event(
                kind!(now RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
                    control: "c".into(),
                }),
            ),
            kind!(then RequestCancelExternalWorkflowExecutionInitiated {
                control: "c".into(),
            }),
            "010a0100",
        ),
        case(
            event(
                kind!(now RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                    control: "c".into(),
                    reason: "r".into(),
                }),
            ),
            kind!(then RequestCancelExternalWorkflowExecutionInitiated {
                control: "c".into(),
            }),
            "010a00010172",
        ),
        case(
            event(kind!(now NexusOperationCanceledWithFailure {
                operation_id: "o".into(),
                failure: Payload::new("f"),
            })),
            kind!(then NexusOperationFailed {
                operation_id: "o".into(),
                failure: older_payload("f"),
            }),
            "010b",
        ),
        case(
            accepted(None),
            older_accepted(then::Payloads(Vec::new())),
            "010c00",
        ),
        case(
            accepted(Some(request())),
            older_accepted(older_payloads("a")),
            "010c01000001690101016b01760000010172010101 00",
        ),
        // The request keeps names that differ from those of the event.
        case(
            accepted(Some(AdmittedUpdateRequest {
                update_id: "U".into(),
                update_name: "N".into(),
                header: None,
                input: None,
                ..request()
            })),
            older_accepted(then::Payloads(Vec::new())),
            "010c01010155 01014e0169 00 00 0172010101 00",
        ),
        case(
            event(kind!(now WorkflowExecutionUpdateAdmittedV2 {
                request: request(),
                origin: UpdateAdmittedOrigin::Reapply,
            })),
            kind!(then WorkflowExecutionUpdateAdmitted {
                update_id: "u".into(),
                update_name: "n".into(),
                input: older_payloads("a"),
            }),
            "010d000001690101016b01760000010172010101 0001",
        ),
        case(
            event(kind!(now WorkflowExecutionUpdateCompletedV3 {
                update_id: "u".into(),
                identity: "w".into(),
                outcome: UpdateEventOutcome::Failure(Payload::new("f")),
            })),
            kind!(then WorkflowExecutionUpdateCompletedV2 {
                update_id: "u".into(),
                outcome: then::UpdateEventOutcome::Failure(older_payload("f")),
            }),
            "010e0177",
        ),
        case(
            event(kind!(now WorkflowExecutionUpdateCompletedV2 {
                update_id: "u".into(),
                outcome: UpdateEventOutcome::Empty,
            })),
            kind!(then WorkflowExecutionUpdateCompletedV2 {
                update_id: "u".into(),
                outcome: then::UpdateEventOutcome::Success(then::Payloads(Vec::new())),
            }),
            "010f",
        ),
        case(
            event(kind!(now WorkflowUpdateCallbacksAttached {
                workflow_update_options: vec![WorkflowUpdateOptionsUpdate {
                    update_id: "u".into(),
                    attached_request_id: "r".into(),
                    attached_completion_callbacks: vec![vec![0xff]],
                }],
            })),
            // An options event that changes nothing.
            kind!(then WorkflowExecutionOptionsUpdated {}),
            "0110010175017201 01ff",
        ),
        case(
            event(kind!(now WorkflowExecutionOptionsUpdated {
                identity: "i".into(),
                versioning_override: FieldChange::Set(one_time()),
            })),
            kind!(then WorkflowExecutionOptionsUpdated {
                identity: "i".into(),
                versioning_override: then::FieldChange::Set(older_pin()),
            }),
            "01110201640162",
        ),
        case(
            event(kind!(now WorkflowExecutionOptionsUpdated {
                versioning_override: FieldChange::Set(unrecognised()),
            })),
            kind!(then WorkflowExecutionOptionsUpdated {
                versioning_override: then::FieldChange::Set(older_pin()),
            }),
            "011103016401620e",
        ),
        case(
            event(kind!(now WorkflowTaskFailed {
                failure_cause: WorkflowTaskFailedCause::Reported(99),
            })),
            kind!(then WorkflowTaskFailed {
                failure_cause: then::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            }),
            "0112c601",
        ),
    ]
}

/// The events of all cases.
pub(crate) fn events_with_details() -> Vec<HistoryEvent> {
    cases().into_iter().map(|case| case.exact).collect()
}

impl Case {
    pub(super) fn details(&self) -> Vec<u8> {
        unhex(&self.details.replace(' ', ""))
    }
}

/// The variant's number, so that a new one needs a case.
fn number(detail: &EventDetail) -> u32 {
    match detail {
        EventDetail::GroupMarkers(_) => 0,
        EventDetail::UserMetadata(_) => 1,
        EventDetail::ExactMetadata(_) => 2,
        EventDetail::Start { .. } => 3,
        EventDetail::Versioning { .. } => 4,
        EventDetail::WorkflowTaskStart { .. } => 5,
        EventDetail::ScheduledOnRunBuild => 6,
        EventDetail::ActivityStart { .. } => 7,
        EventDetail::InheritBuildId => 8,
        EventDetail::ChildOverride(_) => 9,
        EventDetail::External { .. } => 10,
        EventDetail::NexusCanceled => 11,
        EventDetail::UpdateAccepted(_) => 12,
        EventDetail::UpdateAdmitted(..) => 13,
        EventDetail::UpdateCompleted { .. } => 14,
        EventDetail::EmptyOutcome => 15,
        EventDetail::UpdateCallbacks(_) => 16,
        EventDetail::OptionsOverride(_) => 17,
        EventDetail::ReportedCause(_) => 18,
    }
}

// Every kind that 0.9.1 lacks, and everything new in one that it has. One that is
// missing stops the workflows that have such an event while a fleet is upgraded.
#[test]
fn each_new_form_has_a_substitute() {
    let mut numbers = BTreeSet::new();
    for case in cases() {
        let details = case.details();
        for detail in decode_exact::<Vec<EventDetail>>(&details).expect("a list of details") {
            numbers.insert(number(&detail));
        }
        let expected = [
            older_batch(case.older),
            frame(&[(27, &[&[1, 0][..], &details].concat())]),
        ];
        let bytes = encoded(std::slice::from_ref(&case.exact));
        assert_eq!(hex(&bytes), hex(&expected.concat()), "{:?}", case.exact);
    }
    assert_eq!(numbers, (0..19).collect());
}

#[test]
fn details_have_a_frozen_frame() {
    let frames: Vec<_> = cases()
        .into_iter()
        .map(|case| hex(&encoded(&[case.exact])[older_batch(case.older).len()..]))
        .collect();
    for frame in [
        "d8aeada205011b0401000106",
        "d8aeada205011b0601000112c601",
        "d8aeada205011b060100010a0100",
        "d8aeada205011b080100010a00010172",
    ] {
        assert!(frames.iter().any(|found| found == frame), "{frame}");
    }
}

// A plain Go worker: its activities are on the run's build, and its polls name a
// build although versioning is off.
#[test]
fn a_go_workers_history_is_readable_by_the_previous_release() {
    let build = WorkerVersionStamp {
        build_id: "go".into(),
        use_versioning: false,
    };
    let mut events: Vec<_> = [
        kind!(now WorkflowTaskStarted { worker_version: Some(build.clone()) }),
        kind!(now ActivityTaskScheduled { use_workflow_build_id: true }),
        kind!(now ActivityTaskStartedWithVersion { worker_version: build }),
        kind!(now ActivityTaskCompleted {}),
    ]
    .map(event)
    .into();
    for (event, id) in events.iter_mut().zip(3..) {
        event.event_id = id;
    }
    let bytes = encoded(&events);
    assert!(bytes.starts_with(&unhex("b290ada205")));
    let read = then::decode_history_events(run_key(), &bytes).unwrap();
    let older = [
        kind!(then WorkflowTaskStarted {}),
        kind!(then ActivityTaskScheduled {}),
        kind!(then ActivityTaskStarted {}),
        kind!(then ActivityTaskCompleted {}),
    ];
    assert_eq!(
        read.into_iter().map(|event| event.kind).collect::<Vec<_>>(),
        older
    );
}

// A parent's history is the only place that has the summary and the details of a
// child that an old node starts, and no node may lose those of any command.
#[test]
fn a_commands_summary_and_details_stay_beside_its_event() {
    let metadata = UserMetadata {
        summary: Some(Payload {
            metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
            ..Payload::new(r#""Ship order 7""#)
        }),
        details: Some(Payload {
            metadata: [("encoding".to_owned(), vec![0xff])].into(),
            ..Payload::new("details")
        }),
    };
    let commands = [
        kind!(now StartChildWorkflowExecutionInitiatedV2 { versioning_override: Some(one_time()) }),
        kind!(now ActivityTaskScheduled { use_workflow_build_id: true }),
        kind!(now TimerStarted { timer_id: "t".into() }),
        kind!(now RequestCancelExternalWorkflowExecutionInitiatedChildOnly {}),
    ];
    let with = |metadata: Option<UserMetadata>| {
        let events = commands
            .iter()
            .zip(8..)
            .map(|(kind, event_id)| HistoryEvent {
                event_id,
                user_metadata: metadata.clone(),
                ..event(kind.clone())
            });
        events.collect::<Vec<_>>()
    };
    let (plain, annotated) = (with(None), with(Some(metadata.clone())));
    let read =
        |events: &[HistoryEvent]| then::decode_history_events(run_key(), &encoded(events)).unwrap();
    // An empty message isn't an absent one.
    let empty = with(Some(UserMetadata::default()));
    assert_eq!(read(&annotated), read(&plain));
    assert_eq!(read(&empty), read(&plain));

    // Neither a mixed batch nor a cut, as a reset makes one, takes them from
    // their event.
    let mut mixed = [plain, annotated, empty].concat();
    for (event, id) in mixed.iter_mut().zip(1..) {
        event.event_id = id;
    }
    let whole = encoded(&mixed).len();
    for limit in [1, whole / 3, whole / 2, whole] {
        let cuts = reset_history_batches(&mixed, &vec![None; mixed.len()], limit).unwrap();
        let stored = cuts.into_iter().map(|cut| encoded(&mixed[cut]));
        let read: Vec<_> = stored
            .flat_map(|bytes| decode_history_events(run_key(), &bytes).unwrap())
            .collect();
        assert_eq!(read, mixed);
        assert_eq!(read[4].user_metadata.as_ref(), Some(&metadata));
    }
}

// 0.9.1's own cancelled event has no room for the failure, and the text that it
// would answer with isn't the error that the workflow code got.
#[test]
fn a_cancelled_nexus_operation_keeps_its_failure_for_an_old_reader() {
    let failure = b"\x0a\x08canceled\x3a\x00".to_vec();
    let batch = [event(kind!(now NexusOperationCanceledWithFailure {
        operation_id: "o".into(),
        scheduled_event_id: 7,
        failure: Payload::new(failure.clone()),
    }))];
    let mut read = then::decode_history_events(run_key(), &encoded(&batch)).unwrap();
    let then::HistoryEventKind::NexusOperationFailed {
        operation_id,
        scheduled_event_id,
        failure: read,
    } = read.remove(0).kind
    else {
        panic!("another kind");
    };
    assert_eq!((operation_id.as_str(), scheduled_event_id), ("o", 7));
    assert_eq!(read.data, failure);
}

#[test]
fn an_updates_arguments_are_stored_once() {
    let arguments = vec![7; 200_000];
    let large = AdmittedUpdateRequest {
        input: Some(Payloads(vec![Payload::new(arguments.clone())])),
        ..request()
    };
    for exact in [
        accepted(Some(large.clone())),
        event(kind!(now WorkflowExecutionUpdateAdmittedV2 { request: large })),
    ] {
        let len = encoded(&[exact]).len();
        assert!(len < arguments.len() + 1_000, "{len}");
    }
}

#[test]
fn an_accepted_update_without_a_request_stays_without_one() {
    let with_input = |input| Some(AdmittedUpdateRequest { input, ..request() });
    let batch = [
        accepted(None),
        accepted(with_input(None)),
        accepted(with_input(Some(Payloads::default()))),
    ];
    let read = decode_history_events(run_key(), &encoded(&batch)).unwrap();
    assert_eq!(read, batch);
    assert_ne!(read[0], read[1]);
    assert_ne!(read[1], read[2]);
}

// Builds between the releases wrote TKH3, and TKH2 with the kinds 65 to 68, the
// new values and binary metadata in the events themselves.
#[test]
fn development_batches_stay_readable() {
    let cases = cases();
    let mut inside_tkh2 = 0;
    for case in &cases {
        let batch = std::slice::from_ref(&case.exact);
        let bytes = encode(&(HISTORY_BATCH_V3, batch)).unwrap();
        assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), batch);
        if !exceeds_snapshot_v8(&case.exact) {
            inside_tkh2 += 1;
            let events = history_v2::Batch(batch);
            for envelope in [
                HISTORY_BATCH_ENVELOPE_VERSION,
                PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
            ] {
                let bytes = encode_enveloped(envelope, &events).unwrap();
                assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), batch);
            }
        }
    }
    assert_eq!(inside_tkh2, 11);
}

#[test]
fn a_detail_that_does_not_belong_refuses_the_batch() {
    let cases = cases();
    let read = |older: &[u8], payload: &[u8]| {
        let bytes = [older, &frame(&[(EVENT_DETAILS_SECTION, payload)])].concat();
        decode_history_events(run_key(), &bytes).map(|events| (events, bytes))
    };
    // Beside any other event a detail is refused, or it is what the writer would
    // have made of the events that come out.
    let mut refused = 0;
    for case in &cases {
        let payload = [&[1, 0][..], &case.details()].concat();
        for index in OLDER_KINDS {
            let older = older_batch(drawn_variant(index, &[]));
            match read(&older, &payload) {
                Ok((events, bytes)) => assert_eq!(encode_history_events(&events).unwrap(), bytes),
                Err(error) => {
                    defect(error);
                    refused += 1;
                }
            }
        }
    }
    assert!(refused > cases.len() * 50, "{refused}");

    let misfit = "event detail beside an event of another kind";
    let nothing = "event detail that says nothing";
    let disagrees = "versioning override disagrees with its substitute";
    let order = "empty, unordered or duplicate event details";
    let list = "empty or repeated details of an event";
    let place = "event details without their event";
    let undecodable = "undecodable event details";
    let timer = || kind!(then TimerFired {});
    let started = || kind!(then WorkflowExecutionStartedV2 {});
    let options =
        |change| kind!(then WorkflowExecutionOptionsUpdated { versioning_override: change });
    for (older, payload, expected) in [
        (timer(), "00", order),
        (timer(), "0100", undecodable),
        (timer(), "010000", list),
        (timer(), "01000200010000 0100", list),
        // The same place twice, and places out of order.
        (timer(), "02 0001000100 0001000100", order),
        (timer(), "02 0101000100 0001000100", order),
        // One event, and a detail of a second.
        (timer(), "01 01 01000100", place),
        // A variant that this release doesn't have, and a byte too many.
        (timer(), "01 00 0113", undecodable),
        (timer(), "01 00 0106 00", undecodable),
        (timer(), "01 00 0106", misfit),
        (timer(), "01 00 010b", misfit),
        (timer(), "01 00 010000", "empty list of event group markers"),
        (timer(), "01 00 010200", "empty list of exact metadata"),
        (
            timer(),
            "01 00 0102010001ff",
            "exact metadata disagrees with its text",
        ),
        (started(), "01 00 0103000000", nothing),
        (started(), "01 00 0104000200", misfit),
        (
            kind!(then WorkflowExecutionStartedV2 { versioning_info: Some(drawn(&[])) }),
            "01 00 0104000000",
            nothing,
        ),
        (
            kind!(then WorkflowExecutionStartedV2 { versioning_info: Some(older_versioning()) }),
            // Pinned to another build.
            "01 00 010401020164016300 00",
            disagrees,
        ),
        (
            kind!(then WorkflowExecutionStartedV2 { versioning_info: Some(older_versioning()) }),
            // An override that 0.9.1 has itself.
            "01 00 01040100016401620000",
            nothing,
        ),
        (
            kind!(then WorkflowTaskStarted {}),
            "01 00 0105000000",
            nothing,
        ),
        (
            kind!(then RequestCancelExternalWorkflowExecutionInitiated {}),
            "01 00 010a0000",
            nothing,
        ),
        // A signal has no reason.
        (
            kind!(then SignalExternalWorkflowExecutionInitiated {}),
            "01 00 010a00010172",
            misfit,
        ),
        (
            older_accepted(older_payloads("a")),
            "01 00 010c00",
            "arguments of an accepted update without a request",
        ),
        (
            older_accepted(older_payloads("a")),
            // Without header and arguments.
            "01 00 010c0100000169 00 00 01720000",
            "arguments of an update request without any",
        ),
        (
            older_accepted(then::Payloads(Vec::new())),
            // The event says `u` itself.
            "01 00 010c0101017500 0169 00 00 01720000",
            "update request that repeats its event",
        ),
        (
            kind!(then WorkflowExecutionUpdateAdmitted {}),
            "01 00 010d01017500 0169 00 00 0172000000",
            "admitted update request that contradicts its event",
        ),
        (
            kind!(then WorkflowExecutionUpdateCompletedV2 {
                outcome: then::UpdateEventOutcome::Success(older_payloads("a")),
            }),
            "01 00 010f",
            "empty update outcome beside another one",
        ),
        (
            kind!(then WorkflowExecutionOptionsUpdated { identity: "i".into() }),
            "01 00 011000",
            "attached update callbacks beside another event",
        ),
        (
            options(then::FieldChange::Clear),
            "01 00 01110201640162",
            disagrees,
        ),
        (
            options(then::FieldChange::Set(older_pin())),
            "01 00 011101",
            nothing,
        ),
        (
            kind!(then WorkflowTaskFailed {
                failure_cause: then::WorkflowTaskFailedCause::UnhandledCommand,
            }),
            "01 00 0112c601",
            "reported cause without its substitute",
        ),
    ] {
        let payload_bytes = unhex(&payload.replace(' ', ""));
        let error = read(&older_batch(older), &payload_bytes)
            .expect_err(payload)
            .downcast::<StateExtensionError>()
            .unwrap();
        assert_eq!(error.defect, expected, "{payload}");
        assert_eq!((error.kind, error.run_key), (HISTORY_BATCH_KIND, run_key()));
    }

    // Bytes that aren't a whole frame.
    let whole = encoded(std::slice::from_ref(&cases[0].exact));
    let plain = older_batch(kind!(then TimerFired { timer_id: "t".into() })).len();
    for len in plain + 1..whole.len() {
        defect(decode_history_events(run_key(), &whole[..len]).unwrap_err());
    }
    for bytes in [&whole[..], &whole[..plain]] {
        defect(decode_history_events(run_key(), &[bytes, &[0]].concat()).unwrap_err());
    }
}

// The section after 27 is how a release after this one says more about an event.
#[test]
fn a_later_section_is_skipped() {
    for case in cases() {
        let payload = [&[1, 0][..], &case.details()].concat();
        let exact = [case.exact];
        for sections in [
            &[(27, &payload[..]), (99, &[1])][..],
            &[(27, &payload[..]), (28, &[]), (99, &[0xff])],
        ] {
            let older = encoded(&exact);
            let len = older.len() - frame(&[(27, &payload)]).len();
            let bytes = [&older[..len], &frame(sections)].concat();
            assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), exact);
        }
    }
}

// The commit path writes every event through here. A copy of a large result only
// to leave nothing out of it would double what a commit holds.
#[test]
fn an_event_is_copied_only_for_another_value() {
    for index in OLDER_KINDS {
        let bytes = older_batch(drawn_variant(index, &[]));
        let events = decode_history_events(run_key(), &bytes).unwrap();
        let (older, details) = split(&events[0].kind);
        assert!(matches!(older, Cow::Borrowed(_)), "{older:?}");
        assert_eq!(details, []);
    }
    for annotated in [
        kind!(now WorkflowTaskStarted { worker_version: Some(stamp()) }),
        kind!(now ActivityTaskScheduled { use_workflow_build_id: true }),
        kind!(now StartChildWorkflowExecutionInitiatedV2 { versioning_override: Some(one_time()) }),
    ] {
        let (older, details) = split(&annotated);
        assert!(matches!(older, Cow::Borrowed(_)), "{older:?}");
        assert_eq!(details.len(), 1);
    }
}

// The kernel never passes a pending move on to the next run. If it did, a write
// that says nothing would lose the move.
#[test]
fn a_move_to_no_version_is_not_written_without_a_word() {
    let moving = |target| {
        event(kind!(now WorkflowExecutionStartedV2 {
            versioning_info: Some(WorkflowVersioningInfo {
                version_transition: Some(target),
                ..Default::default()
            }),
        }))
    };
    encoded(&[moving(VersionTarget::Deployment(version("b")))]);
    let error = encode_history_events(&[moving(VersionTarget::Unversioned)]).unwrap_err();
    assert!(error.to_string().contains("move to unversioned"));
}

// Both releases put a value's parts together before they decode it.
#[test]
fn details_can_cross_the_end_of_a_part() {
    let mut events = events_with_details();
    let bytes = encoded(&events);
    let frame_at = |bytes: &[u8]| {
        let mut windows = bytes.windows(5);
        windows.rposition(|window| window == unhex("d8aeada205"))
    };
    let small = frame_at(&bytes).unwrap();
    // The second part ends in the middle of the frame.
    let len = value_parts::PART_BYTES * 2 - small - (bytes.len() - small) / 2;
    let large = event(kind!(now ActivityTaskCompleted {
        result: Payloads(vec![Payload::new(vec![7; len])]),
    }));
    events.insert(0, large);
    let bytes = encoded(&events);
    let stored = value_parts::split(&bytes);
    assert_eq!(stored.count, Some(3));
    assert!(frame_at(&bytes).unwrap() < value_parts::PART_BYTES * 2);

    let rest = stored
        .numbered()
        .map(|(number, part)| (number, part.to_vec()));
    let (first, count) = (stored.first.to_vec(), stored.count);
    let joined = value_parts::join(|| "events".into(), first, count, rest.collect()).unwrap();
    assert_eq!(decode_history_events(run_key(), &joined).unwrap(), events);
    let read = then::decode_history_events(run_key(), &joined).unwrap();
    assert_eq!(read.len(), events.len());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// A reset cuts copied history where the encoder's own sizes say, wherever
    /// the details are. A place starts at 0 again behind each cut.
    #[test]
    fn a_reset_counts_the_details(
        kinds in prop::collection::vec(0_usize..60, 1..200),
        max_bytes in 300_usize..5_000,
    ) {
        let cases = cases();
        let mut events: Vec<_> = kinds
            .iter()
            .map(|kind| match cases.get(*kind) {
                Some(case) => case.exact.clone(),
                None if kind % 7 == 0 => event(kind!(now StartChildWorkflowExecutionInitiatedV2 {
                    inherit_build_id: true,
                    workflow_run_timeout: Some(Duration::ZERO),
                })),
                None => event(kind!(now TimerFired { timer_id: "t".into() })),
            })
            .collect();
        for (event, id) in events.iter_mut().zip(1..) {
            event.event_id = id;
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
        let cuts = reset_history_batches(&events, &vec![None; events.len()], max_bytes).unwrap();
        prop_assert_eq!(&cuts, &expected);
        for cut in cuts {
            encoded(&events[cut]);
        }
    }
}
