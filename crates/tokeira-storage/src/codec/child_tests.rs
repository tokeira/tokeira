//! Child pairs must survive positional decoding before envelope validation.
//! These fixtures pin the legacy ordering and the protected close projection.

use proptest::prelude::*;
use tokeira_kernel::{ChildAtClose, ChildWorkflowState, ParentClosePolicy};
use tokeira_types::{
    BuildId, ExecutionStatus, NamespaceId, RunId, ShardId, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use super::{
    tests::{encoded, layout_state, stored, unchecked, unhex},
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
// The section alone, tag and length included: one child, as a pair holds it.
const YOUNGER: &str = concat!(
    "131f01",
    "017810000000000000000000000000000000",
    "0b000462696c6c00000c0002",
);
const AT_CLOSE: &str = concat!(
    "122a02",
    "0178011000000000000000000000000000000020",
    "06747970652d300a02",
    "01780006747970652d310c02",
);

/// One section as the whole extension of a state.
fn extension(section: &str) -> String {
    format!("d8aeada20501{section}")
}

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
    let with_build = encode_workflow_state(&run).unwrap();
    assert_eq!(
        hex(&with_build),
        format!("{FOUR}{}", extension("110401016200"))
    );
    run.inherited_build_id = None;
    run.children.insert(6, child(6, "x"));
    let repeated = encode_workflow_state(&run).unwrap();
    for version in [
        PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
        WORKFLOW_STATE_ENVELOPE_VERSION,
    ] {
        assert!(decode_workflow_state(run.run_key, &encode(&(version, &run)).unwrap()).is_err());
    }
    run.children.clear();
    run.status = ExecutionStatus::Completed;
    run.closed_children_for_describe = Some(rows(2));
    let closed = encode_workflow_state(&run).unwrap();
    // The positional part is the one with the older child alone.
    assert_eq!(hex(&repeated), format!("{FOUR}{}", extension(YOUNGER)));
    assert_eq!(
        hex(&closed),
        [
            "b4aeada205100000000000000000000000000000000710000000000000000000000000000000",
            "0b08776f726b666c6f77100000000000000000000000000000000c0277660571756575650000",
            "000002040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d1480cab5ee01",
            "0000000100000000000000000601000000000001000001a0380001901c001400000100000000",
            "000000000000000000000000000000000000000000ce1fbe02160d1400000000000000000000",
            "00",
            &extension(AT_CLOSE),
        ]
        .concat()
    );
}

/// The run's round trip, and the section that its children need, if any.
fn check_state(run: &WorkflowState, children: Option<u32>) {
    let bytes = encode_workflow_state(run).unwrap();
    assert_eq!(
        workflow_state_envelope(&bytes),
        WORKFLOW_STATE_ENVELOPE_VERSION
    );
    assert_eq!(workflow_state_encoded_len(run).unwrap(), bytes.len());
    let sections = workflow_state_sections(&bytes);
    let mut expected = Vec::new();
    if has_nexus_attempt_extension(run) {
        expected.push(NEXUS_ATTEMPTS_SECTION);
    }
    if run.inherited_build_id.is_some() || has_activity_builds(run) {
        expected.push(BUILDS_SECTION);
    }
    expected.extend(children);
    assert!(sections.ends_with(&expected), "{sections:?}");
    assert!(
        sections
            .iter()
            .all(|tag| *tag < BUILDS_SECTION || expected.contains(tag))
    );
    let decoded = decode_workflow_state(run.run_key, &bytes).unwrap();
    assert_eq!(&decoded, run);
    assert_eq!(
        crate::derive_operations(&decoded, ShardId(0)).unwrap(),
        crate::derive_operations(run, ShardId(0)).unwrap()
    );
    if children.is_some() {
        for old_version in [
            PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
            PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        ] {
            let mut changed = bytes.clone();
            changed[..5].copy_from_slice(&encode(&old_version).unwrap());
            assert!(decode_workflow_state(run.run_key, &changed).is_err());
        }
    }
}

fn check_invalid_pairs(run: &WorkflowState) {
    let mut invalid = run.clone();
    invalid.children.clear();
    invalid.children.insert(5, child(5, "x"));
    invalid.children.insert(6, child(6, "y"));
    let valid = stored(&invalid, &[]);
    assert_eq!(decode_workflow_state(run.run_key, &valid).unwrap(), invalid);
    let pair = |id, name: &str| (WorkflowId(name.into()), child(id, name));
    let original = encode(&[pair(5, "x"), pair(6, "y")]).unwrap();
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
        // Both are in order, but the younger one belongs in its section.
        [pair(5, "x"), pair(6, "x")],
    ] {
        let mut bytes = valid.clone();
        bytes[offset..offset + original.len()].copy_from_slice(&encode(&bad).unwrap());
        assert!(decode_workflow_state(run.run_key, &bytes).is_err());
    }
    invalid.children.remove(&6);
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
            Some(YOUNGER_CHILDREN_SECTION)
        } else {
            None
        },
    );
    run.children.clear();
    run.children.insert(5, child(5, "x"));
    run.children.insert(6, child(6, "x"));
    check_state(&run, Some(YOUNGER_CHILDREN_SECTION));
    run.children.remove(&6);
    check_state(&run, None);
    run.children.clear();
    run.status = ExecutionStatus::Completed;
    check_state(&run, None);
    for count in [0, 1, 2, copy_size] {
        run.closed_children_for_describe = Some(rows(count));
        check_state(&run, Some(CHILDREN_AT_CLOSE_SECTION));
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
        assert!(decode_workflow_state(run.run_key, &unchecked(&run, &[])).is_err());
    }
    run.closed_children_for_describe = Some(rows(1));
    run.children.insert(5, child(5, "x"));
    assert!(encode_workflow_state(&run).is_err());
    assert!(decode_workflow_state(run.run_key, &unchecked(&run, &[])).is_err());
    run.status = ExecutionStatus::Running;
    run.children.clear();
    assert!(encode_workflow_state(&run).is_err());
    assert!(decode_workflow_state(run.run_key, &unchecked(&run, &[])).is_err());
    check_invalid_pairs(&layout_state());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 4
    // Only active collisions or the close projection need a section for children.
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

// The two requests to another workflow as 0.9.1 stores them: a signal and a
// cancel request, whatever else they say.
const OLDER_SIGNAL: &str =
    "0ae41e01000000000000001f08100000000000000000000000000000000000017800017300000163";
const OLDER_CANCEL: &str =
    "0ce41e010000000000000022081000000000000000000000000000000000000178000163";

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

// The same event as 0.9.1 stores it: of the kind without a deadline (55), and
// without the fields that this release added.
const OLDER_DEADLINE_START: &str = concat!(
    "02e41e0100000000000000",
    "37",
    "01770171",
    "00000000000000000000",
    "01",
    "012600",
    "00",
    "1400",
    "00000000000000000000000000000000000000",
);

/// A start that records its execution deadline, decoded from fixed bytes.
pub(crate) fn deadline_start() -> HistoryEvent {
    let bytes = unhex(&format!("b390ada20501{DEADLINE_START}"));
    let mut batch = decode_history_events(RunKey::new(), &bytes).unwrap();
    assert_eq!(batch.len(), 1);
    batch.remove(0)
}

// Deadlines and external requests each have a detail behind the batch, alone or
// with others. Moving a tag or a field of an event would shift the next one, and
// moving one of a detail the next entry. Their run needs a saved retry limit and
// a younger child at once.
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
    let development = [
        "b390ada20504",
        DEADLINE_START,
        "0ae41e010000000000000047081000000000000000000000000000000000000178000173000001630000",
        "0ce41e0100000000000000480810000000000000000000000000000000000001780001630000",
        "0ce41e010000000000000049081000000000000000000000000000000000000178000163000873746f7020e29c930000",
    ]
    .concat();
    assert_eq!(
        decode_history_events(RunKey::new(), &unhex(&development)).unwrap(),
        batch
    );
    assert_eq!(
        hex(&encoded(&batch)),
        [
            "b290ada20504",
            OLDER_DEADLINE_START,
            OLDER_SIGNAL,
            OLDER_CANCEL,
            OLDER_CANCEL,
            "d8aeada205011b2a04",
            "00010300000101e41e0100001300000000", // no build, no stamp, the deadline
            "01010a0100",                         // for children only
            "02010a0100",
            "03010a00010873746f7020e29c93", // the reason
        ]
        .concat()
    );
    for event in batch {
        assert!(exceeds_snapshot_v8(&event));
        encoded(&[event]);
    }

    let mut run = layout_state();
    run.activities
        .values_mut()
        .next()
        .unwrap()
        .kept_retry_expiration = Some(None);
    run.children.insert(5, child(5, "x"));
    check_state(&run, None);
    run.children.insert(6, child(6, "x"));
    check_state(&run, Some(YOUNGER_CHILDREN_SECTION));
}

#[test]
fn external_cancel_reason_has_frozen_layouts() {
    for (flag, development, detail) in [
        (
            false,
            "b390ada205010ce41e010000000000000049081000000000000000000000000000000000000178000163000873746f7020e29c930000",
            "00010873746f7020e29c93",
        ),
        (
            true,
            "b390ada205010ce41e010000000000000049081000000000000000000000000000000000000178000163010873746f7020e29c930000",
            "01010873746f7020e29c93",
        ),
    ] {
        let batch = [reason_event(flag)];
        assert!(exceeds_snapshot_v8(&batch[0]));
        assert_eq!(
            hex(&encoded(&batch)),
            [
                "b290ada20501",
                OLDER_CANCEL,
                "d8aeada205011b0f0100010a",
                detail
            ]
            .concat()
        );
        let development = unhex(development);
        assert_eq!(
            decode_history_events(RunKey::new(), &development).unwrap(),
            batch
        );
    }
}

#[test]
fn external_initiations_have_frozen_layouts() {
    for (signal, older, development) in [
        (
            true,
            OLDER_SIGNAL,
            "b390ada205010ae41e010000000000000047081000000000000000000000000000000000000178000173000001630000",
        ),
        (
            false,
            OLDER_CANCEL,
            "b390ada205010ce41e0100000000000000480810000000000000000000000000000000000001780001630000",
        ),
    ] {
        let plain = [external_event(signal, false)];
        assert!(!exceeds_snapshot_v8(&plain[0]));
        let bytes = ["b290ada20501", older].concat();
        assert_eq!(hex(&encoded(&plain)), bytes);

        // The same event for 0.9.1, which has no such restriction.
        let child_only = [external_event(signal, true)];
        assert!(exceeds_snapshot_v8(&child_only[0]));
        assert_eq!(
            hex(&encoded(&child_only)),
            bytes + "d8aeada205011b060100010a0100"
        );
        let development = unhex(development);
        assert_eq!(
            decode_history_events(RunKey::new(), &development).unwrap(),
            child_only
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: v132-child-workflow-ids, Property 5
    // A child-only request adds an entry behind its batch without changing the other requests.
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
            let bytes = encoded(&events[range.clone()]);
            assert!(bytes.len() <= limit || range.len() == 1);
            if cursor < events.len() {
                assert!(encode_history_events(&events[range.start..=cursor]).unwrap().len() > limit);
            }
            let mut plain = events[range.clone()].to_vec();
            for (event, (signal, _)) in plain.iter_mut().zip(&flags[range.clone()]) {
                event.kind = external_event(*signal, false).kind;
            }
            let plain = encoded(&plain);
            assert!(bytes.starts_with(&plain));
            assert_eq!(bytes.len() > plain.len(), flags[range].iter().any(|f| f.1));
        }
        assert_eq!(cursor, events.len());
    }
}
