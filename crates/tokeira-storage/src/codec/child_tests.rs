//! Child pairs must survive positional decoding before envelope validation.
//! These fixtures pin the legacy ordering and the protected close projection.

use proptest::prelude::*;
use tokeira_kernel::{ChildAtClose, ChildWorkflowState, ParentClosePolicy};
use tokeira_types::{
    BuildId, ExecutionStatus, NamespaceId, RunId, ShardId, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use super::{
    tests::{layout_state, unhex},
    *,
};

pub(crate) fn child(id: i64, name: &str) -> ChildWorkflowState {
    ChildWorkflowState {
        child_workflow_id: WorkflowId(name.into()),
        namespace_id: NamespaceId(Uuid::from_u128(11)),
        namespace: None,
        workflow_type: WorkflowType("bill".into()),
        header: None,
        child_run_id: None,
        initiated_event_id: id,
        started_event_id: None,
        parent_close_policy: ParentClosePolicy::Abandon,
    }
}

pub(crate) fn rows(count: usize) -> Vec<ChildAtClose> {
    (0..count)
        .map(|n| ChildAtClose {
            workflow_id: WorkflowId("x".into()),
            run_id: (n % 2 == 0).then_some(RunId(Uuid::from_u128(32))),
            workflow_type: WorkflowType(format!("type-{n}")),
            initiated_event_id: 5 + n as i64,
            parent_close_policy: ParentClosePolicy::Abandon,
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

const FOUR: &str = concat!(
    "b4aeada205100000000000000000000000000000000710000000000000000000000000000000",
    "0b08776f726b666c6f77100000000000000000000000000000000c0277660571756575650000",
    "000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d1480cab5ee01",
    "0000000100000000000000000601000000000001000001a0380001901c001400000100000000",
    "000000000000000000000101780178100000000000000000000000000000000b000462696c6c",
    "00000a000200000000000000000000ce1fbe02160d140000000000000000000000",
);
const FIVE: &str = concat!(
    "b5aeada205100000000000000000000000000000000710000000000000000000000000000000",
    "0b08776f726b666c6f77100000000000000000000000000000000c0277660571756575650000",
    "000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d1480cab5ee01",
    "0000000100000000000000000601000000000001000001a0380001901c001400000100000000",
    "000000000000000000000101780178100000000000000000000000000000000b000462696c6c",
    "00000a000200000000000000000000ce1fbe02160d1400000000000000000000000001016200",
);

#[test]
fn child_state_frozen_bytes() {
    let mut run = layout_state();
    run.activities.clear();
    run.timers.clear();
    run.children.insert(5, child(5, "x"));
    for version in [
        PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
    ] {
        let bytes = encode(&(version, &run)).unwrap();
        let decoded = decode_workflow_state(run.run_key, &bytes).unwrap();
        assert_eq!(decoded.children, run.children);
        assert_eq!(
            decoded.outbound.is_some(),
            version == PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION
        );
    }
    let four = encode_workflow_state(&run).unwrap();
    assert_eq!(hex(&four), FOUR);
    run.inherited_build_id = Some(BuildId("b".into()));
    let five = encode_workflow_state(&run).unwrap();
    assert_eq!(hex(&five), FIVE);
    run.inherited_build_id = None;
    run.children.insert(6, child(6, "x"));
    let six = encode_workflow_state(&run).unwrap();
    for version in [
        PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
        WORKFLOW_STATE_ENVELOPE_VERSION,
    ] {
        assert!(decode_workflow_state(run.run_key, &encode(&(version, &run)).unwrap()).is_err());
    }
    let five_duplicate = encode(&(
        WORKFLOW_STATE_V5,
        &run,
        false,
        Some(BuildId("b".into())),
        ActivityBuilds::capture(&run),
    ))
    .unwrap();
    assert!(decode_workflow_state(run.run_key, &five_duplicate).is_err());
    run.children.clear();
    run.status = ExecutionStatus::Completed;
    run.closed_children_for_describe = Some(rows(2));
    let closed = encode_workflow_state(&run).unwrap();
    assert_eq!(
        hex(&six),
        concat!(
            "b6aeada205100000000000000000000000000000000710000000000000000000000000000000",
            "0b08776f726b666c6f77100000000000000000000000000000000c0277660571756575650000",
            "000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d1480cab5ee01",
            "0000000100000000000000000601000000000001000001a0380001901c001400000100000000",
            "000000000000000000000201780178100000000000000000000000000000000b000462696c6c",
            "00000a000201780178100000000000000000000000000000000b000462696c6c00000c000200",
            "000000000000000000ce1fbe02160d14000000000000000000000000000000",
        )
    );
    assert_eq!(
        hex(&closed),
        concat!(
            "b6aeada205100000000000000000000000000000000710000000000000000000000000000000",
            "0b08776f726b666c6f77100000000000000000000000000000000c0277660571756575650000",
            "000002040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d1480cab5ee01",
            "0000000100000000000000000601000000000001000001a0380001901c001400000100000000",
            "000000000000000000000000000000000000000000ce1fbe02160d1400000000000000000000",
            "000000000102017801100000000000000000000000000000002006747970652d300a02017800",
            "06747970652d310c02",
        )
    );
}

fn check_state(run: &WorkflowState, version: u32) {
    let bytes = encode_workflow_state(run).unwrap();
    assert_eq!(workflow_state_envelope(&bytes), version);
    assert_eq!(workflow_state_encoded_len(run).unwrap(), bytes.len());
    let decoded = decode_workflow_state(run.run_key, &bytes).unwrap();
    assert_eq!(&decoded, run);
    assert_eq!(
        crate::derive_operations(&decoded, ShardId(0)).unwrap(),
        crate::derive_operations(run, ShardId(0)).unwrap()
    );
    if version == WORKFLOW_STATE_V6 {
        let old = [
            WORKFLOW_STATE_V5,
            WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
            PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        ];
        for input in [&bytes[..5], &bytes] {
            let error =
                envelope_payload(WORKFLOW_STATE_KIND, &old, run.run_key, input).unwrap_err();
            assert_eq!(
                error.downcast_ref::<BlobFormatError>().unwrap().observed,
                WORKFLOW_STATE_V6
            );
        }
        for old_version in old {
            let mut changed = bytes.clone();
            changed[..5].copy_from_slice(&encode(&old_version).unwrap());
            assert!(decode_workflow_state(run.run_key, &changed).is_err());
        }
    }
}

fn unchecked_six(run: &WorkflowState) -> Vec<u8> {
    encode(&(
        WORKFLOW_STATE_V6,
        run,
        false,
        None::<BuildId>,
        ActivityBuilds::capture(run),
        &run.closed_children_for_describe,
    ))
    .unwrap()
}

fn check_invalid_pairs(run: &WorkflowState) {
    let mut invalid = run.clone();
    invalid.children.clear();
    invalid.children.insert(5, child(5, "x"));
    invalid.children.insert(6, child(6, "x"));
    let valid = unchecked_six(&invalid);
    let pair = |id, name: &str| (WorkflowId(name.into()), child(id, name));
    let original = encode(&[pair(5, "x"), pair(6, "x")]).unwrap();
    let offset = valid
        .windows(original.len())
        .position(|w| w == original)
        .unwrap();
    let mut mismatch = pair(5, "x");
    mismatch.0 = WorkflowId("y".into());
    for bad in [
        [mismatch, pair(6, "x")],
        [pair(5, "x"), pair(5, "x")],
        [pair(0, "x"), pair(6, "x")],
        [pair(-1, "x"), pair(6, "x")],
        [pair(6, "x"), pair(5, "x")],
        [pair(5, "y"), pair(6, "x")],
        [pair(5, "x"), pair(5, "y")],
    ] {
        let mut bytes = valid.clone();
        bytes[offset..offset + original.len()].copy_from_slice(&encode(&bad).unwrap());
        assert!(decode_workflow_state(run.run_key, &bytes).is_err());
    }
    invalid.children.remove(&6);
    assert!(decode_workflow_state(run.run_key, &unchecked_six(&invalid)).is_err());
    invalid.children.get_mut(&5).unwrap().initiated_event_id = 7;
    assert!(encode_workflow_state(&invalid).is_err());
    assert!(workflow_state_encoded_len(&invalid).is_err());
}

fn check_formats(
    names: &[String],
    reverse: bool,
    inherited: bool,
    activity: bool,
    nexus: bool,
    copy_size: usize,
    bad_id: i64,
) {
    let mut run = layout_state();
    if inherited {
        run.inherited_build_id = Some(BuildId("build".into()));
    }
    if activity {
        run.activities
            .values_mut()
            .next()
            .unwrap()
            .worker_versioning
            .assignment = Some(tokeira_kernel::ActivityBuildAssignment::Workflow);
    }
    if nexus {
        let op = super::tests::child_format_nexus();
        run.pending_nexus_operations
            .insert(op.operation_id.clone(), op);
    }
    let legacy = if inherited || activity || nexus {
        WORKFLOW_STATE_V5
    } else {
        WORKFLOW_STATE_ENVELOPE_VERSION
    };
    let mut entries = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let id = i as i64 + 10;
            let mut entry = child(id, name);
            entry.namespace_id = NamespaceId(Uuid::from_u128(i as u128 + 1));
            (id, entry)
        })
        .collect::<Vec<_>>();
    if reverse {
        entries.reverse();
    }
    run.children.extend(entries);
    check_state(
        &run,
        if names
            .iter()
            .enumerate()
            .any(|(i, id)| names[..i].contains(id))
        {
            WORKFLOW_STATE_V6
        } else {
            legacy
        },
    );
    run.children.clear();
    run.children.insert(5, child(5, "x"));
    run.children.insert(6, child(6, "x"));
    check_state(&run, WORKFLOW_STATE_V6);
    run.children.remove(&6);
    check_state(&run, legacy);
    run.children.clear();
    run.status = ExecutionStatus::Completed;
    check_state(&run, legacy);
    for count in [0, 1, 2, copy_size] {
        run.closed_children_for_describe = Some(rows(count));
        check_state(&run, WORKFLOW_STATE_V6);
    }
    for id in [bad_id, 5, 4] {
        let mut copy = rows(2);
        if id <= 0 {
            copy[0].initiated_event_id = id;
        } else {
            copy[1].initiated_event_id = id;
        }
        run.closed_children_for_describe = Some(copy);
        assert!(encode_workflow_state(&run).is_err());
        assert!(workflow_state_encoded_len(&run).is_err());
        assert!(decode_workflow_state(run.run_key, &unchecked_six(&run)).is_err());
    }
    run.closed_children_for_describe = Some(rows(1));
    run.children.insert(5, child(5, "x"));
    assert!(encode_workflow_state(&run).is_err());
    assert!(decode_workflow_state(run.run_key, &unchecked_six(&run)).is_err());
    run.status = ExecutionStatus::Running;
    run.children.clear();
    assert!(encode_workflow_state(&run).is_err());
    assert!(decode_workflow_state(run.run_key, &unchecked_six(&run)).is_err());
    check_invalid_pairs(&layout_state());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 4
    // Only active collisions or the presence of the close projection require TKW6.
    #[test]
    fn child_formats_preserve_every_initiation(
        names in prop::collection::vec("[a-d]", 0..10),
        reverse in any::<bool>(), inherited in any::<bool>(), activity in any::<bool>(), nexus in any::<bool>(),
        copy_size in 0usize..6, bad_id in -10i64..=0,
    ) {
        check_formats(&names, reverse, inherited, activity, nexus, copy_size, bad_id);
    }
}

pub(crate) fn external_event(signal: bool, child_only: bool) -> HistoryEvent {
    let namespace_id = NamespaceId(Uuid::nil());
    let target_workflow_id = WorkflowId("x".into());
    let kind = match (signal, child_only) {
        (true, false) => tokeira_kernel::HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id: 4, namespace_id, namespace: None,
            target_workflow_id, target_run_id: None, control: "c".into(),
            signal_name: "s".into(), input: Default::default(), header: None,
        },
        (true, true) => tokeira_kernel::HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id: 4, namespace_id, namespace: None,
            target_workflow_id, target_run_id: None, control: "c".into(),
            signal_name: "s".into(), input: Default::default(), header: None,
        },
        (false, false) => tokeira_kernel::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id: 4, namespace_id, namespace: None,
            target_workflow_id, target_run_id: None, control: "c".into(),
        },
        (false, true) => tokeira_kernel::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id: 4, namespace_id, namespace: None,
            target_workflow_id, target_run_id: None, control: "c".into(),
        },
    };
    HistoryEvent {
        event_id: if signal { 5 } else { 6 },
        happened_at: time::OffsetDateTime::UNIX_EPOCH,
        kind,
        event_group_markers: Vec::new(),
        user_metadata: None,
    }
}

pub(crate) fn reason_event(child_workflow_only: bool) -> HistoryEvent {
    HistoryEvent {
        kind: tokeira_kernel::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            workflow_task_completed_event_id: 4,
            namespace_id: NamespaceId(Uuid::nil()),
            namespace: None,
            target_workflow_id: WorkflowId("x".into()),
            target_run_id: None,
            control: "c".into(),
            child_workflow_only,
            reason: "stop ✓".into(),
        },
        ..external_event(false, child_workflow_only)
    }
}

// Worked out from postcard's rules and the variant's field order, not copied
// from the encoder. The tag is 74 because the external request kinds before
// it hold 71 to 73.
const DEADLINE_START: &str = concat!(
    "02e41e0100000000000000",                 // event 1 at the Unix epoch
    "4a",                                     // the tag
    "0000",                                   // no inherited build or source stamp
    "01770171",                               // workflow type "w" on queue "q"
    "00000000000000000000",                   // ten empty fields, input to initiator
    "01",                                     // first attempt
    "012600",                                 // a 19 second execution limit
    "00",                                     // no run limit
    "1400",                                   // a 10 second workflow task limit
    "00000000000000000000000000000000000000", // nineteen empty fields
    "01e41e0100001300000000",                 // the deadline, 19 seconds after the epoch
    "0000",                                   // no markers or annotation
);

/// A start that records its execution deadline, decoded from fixed bytes.
pub(crate) fn deadline_start() -> HistoryEvent {
    let bytes = unhex(&format!("b390ada20501{DEADLINE_START}"));
    let mut batch = decode_history_events(RunKey::new(), &bytes).unwrap();
    assert_eq!(batch.len(), 1);
    batch.remove(0)
}

// Deadlines and external requests each need the live history layout, alone
// or in one batch. Moving a tag or a field of either would shift the next
// event. Their run needs the newest envelope and a skippable section at once.
#[test]
fn deadlines_and_external_requests_share_one_layout() {
    let start = deadline_start();
    assert_eq!(
        start.kind.recorded_execution_expiration(),
        Some(time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(19))
    );
    let batch = [
        start,
        external_event(true, true),
        external_event(false, true),
        reason_event(false),
    ];
    let bytes = encode_history_events(&batch).unwrap();
    assert_eq!(
        hex(&bytes),
        [
            "b390ada20504",
            DEADLINE_START,
            "0ae41e010000000000000047081000000000000000000000000000000000000178000173000001630000",
            "0ce41e0100000000000000480810000000000000000000000000000000000001780001630000",
            "0ce41e010000000000000049081000000000000000000000000000000000000178000163000873746f7020e29c930000",
        ]
        .concat()
    );
    assert_eq!(
        history_batch_encoded_len(&batch).unwrap(),
        bytes.len() as i64
    );
    assert_eq!(decode_history_events(RunKey::new(), &bytes).unwrap(), batch);
    for event in batch {
        assert!(requires_v3(&event));
        let bytes = encode_history_events(std::slice::from_ref(&event)).unwrap();
        assert_eq!(
            postcard::take_from_bytes::<u32>(&bytes).unwrap().0,
            HISTORY_BATCH_V3
        );
        assert_eq!(
            decode_history_events(RunKey::new(), &bytes).unwrap(),
            [event]
        );
    }

    let mut run = layout_state();
    run.activities
        .values_mut()
        .next()
        .unwrap()
        .kept_retry_expiration = Some(None);
    run.children.insert(5, child(5, "x"));
    check_state(&run, WORKFLOW_STATE_ENVELOPE_VERSION);
    run.children.insert(6, child(6, "x"));
    check_state(&run, WORKFLOW_STATE_V6);
}

#[test]
fn external_cancel_reason_has_frozen_layouts() {
    let mut layouts = Vec::new();
    for flag in [false, true] {
        let event = reason_event(flag);
        assert!(requires_v3(&event));
        let batch = [event];
        let bytes = encode_history_events(&batch).unwrap();
        assert_eq!(
            postcard::take_from_bytes::<u32>(&bytes).unwrap().0,
            HISTORY_BATCH_V3
        );
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            bytes.len() as i64
        );
        assert_eq!(decode_history_events(RunKey::new(), &bytes).unwrap(), batch);
        layouts.push(hex(&bytes));
    }
    assert_eq!(
        layouts,
        [
            "b390ada205010ce41e010000000000000049081000000000000000000000000000000000000178000163000873746f7020e29c930000",
            "b390ada205010ce41e010000000000000049081000000000000000000000000000000000000178000163010873746f7020e29c930000",
        ]
    );
}

#[test]
fn external_initiations_have_frozen_layouts() {
    let mut layouts = Vec::new();
    for signal in [true, false] {
        for flag in [false, true] {
            let event = external_event(signal, flag);
            assert_eq!(requires_v3(&event), flag);
            let batch = [event];
            let bytes = encode_history_events(&batch).unwrap();
            let version = if flag {
                HISTORY_BATCH_V3
            } else {
                HISTORY_BATCH_ENVELOPE_VERSION
            };
            assert_eq!(postcard::take_from_bytes::<u32>(&bytes).unwrap().0, version);
            assert_eq!(
                history_batch_encoded_len(&batch).unwrap(),
                bytes.len() as i64
            );
            assert_eq!(decode_history_events(RunKey::new(), &bytes).unwrap(), batch);
            if flag {
                assert!(
                    envelope_payload(
                        "history_batch.events_data",
                        &[
                            HISTORY_BATCH_ENVELOPE_VERSION,
                            PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION
                        ],
                        RunKey::new(),
                        &bytes
                    )
                    .is_err()
                );
            }
            layouts.push(hex(&bytes));
        }
    }
    assert_eq!(
        layouts,
        [
            "b290ada205010ae41e01000000000000001f08100000000000000000000000000000000000017800017300000163",
            "b390ada205010ae41e010000000000000047081000000000000000000000000000000000000178000173000001630000",
            "b290ada205010ce41e010000000000000022081000000000000000000000000000000000000178000163",
            "b390ada205010ce41e0100000000000000480810000000000000000000000000000000000001780001630000"
        ]
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 5
    // A later child-only request promotes the batch without changing earlier requests.
    #[test]
    fn mixed_external_history_sizes_and_flags(
        flags in prop::collection::vec((any::<bool>(), any::<bool>()), 1..20),
        limit in 48usize..300,
    ) {
        let events: Vec<_> = flags.iter().enumerate().map(|(index, &(signal, flag))| {
            let mut event = external_event(signal, flag);
            event.event_id = index as i64 + 1;
            event
        }).collect();
        let ranges = reset_history_batches(&events, &vec![None; events.len()], limit).unwrap();
        let mut cursor = 0;
        for range in ranges {
            assert_eq!(range.start, cursor);
            cursor = range.end;
            let bytes = encode_history_events(&events[range.clone()]).unwrap();
            assert!(bytes.len() <= limit || range.len() == 1);
            if cursor < events.len() {
                assert!(encode_history_events(&events[range.start..=cursor]).unwrap().len() > limit);
            }
            assert_eq!(postcard::take_from_bytes::<u32>(&bytes).unwrap().0 == HISTORY_BATCH_V3, flags[range.clone()].iter().any(|f| f.1));
            assert_eq!(decode_history_events(RunKey::new(), &bytes).unwrap(), events[range]);
        }
        assert_eq!(cursor, events.len());
    }
}
