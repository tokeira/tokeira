//! The copy against bytes that 0.9.1 froze, and against 1.32's encoders where
//! a value has no new form.

use tokeira_types::RunKey;
use uuid::Uuid;

use super::{shape, values::*};
use crate::{
    codec as now_codec,
    previous_release::{self as then, codec, forms},
};

/// `codec.rs:1319 @ v0.9.1`, in the envelope `TKW2`.
const FROZEN_LAYOUT_HEX: &str = concat!(
    "b2aeada20510000000000000000000000000000000071000000000000000000000000000",
    "00000b08776f726b666c6f77100000000000000000000000000000000c02776605717565",
    "75650000000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d",
    "1480cab5ee010000000100000000000000000601000000000001000001a0380001901c00",
    "14000001000000000000000000000000010a61637469766974792d610a61637469766974",
    "792d610d61637469766974792d747970650a0e61637469766974792d7175657565010a64",
    "65706c6f796d656e7401056275696c640000030102000000000000000040017800050105",
    "466174616c01d80400013c0001f00100011400ce1fbe02160d140000000001ce1fbe0216",
    "0d160000000001ce1fbe02160d1700000000010e01076661696c7572650108656e636f64",
    "696e670a6a736f6e2f706c61696e000108776f726b65722d610108776f726b65722d6201",
    "010870726f67726573730108656e636f64696e670a6a736f6e2f706c61696e000101ce1f",
    "be02160d1800000000086f70657261746f720b6d61696e74656e616e6365010472756c65",
    "09010101040674656e616e740000c03f01ce1fbe02160d1500000000010774696d65722d",
    "610774696d65722d610cce1fbe02160e14000000000000000000000000000000ce1fbe02",
    "160d140000000000000000000000",
);

/// `codec.rs:1343 @ v0.9.1`, in the envelope `TKWS`: the same state with the
/// activity's input and header, which 0.9.1 reads and drops.
const PREVIOUS_LAYOUT_HEX: &str = concat!(
    "d3aeada20510000000000000000000000000000000071000000000000000000000000000",
    "00000b08776f726b666c6f77100000000000000000000000000000000c02776605717565",
    "75650000000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d",
    "1480cab5ee010000000100000000000000000601000000000001000001a0380001901c00",
    "14000001000000000000000000000000010a61637469766974792d610a61637469766974",
    "792d610d61637469766974792d747970650a0e61637469766974792d7175657565010a64",
    "65706c6f796d656e7401056275696c640105696e7075740108656e636f64696e670a6a73",
    "6f6e2f706c61696e000101057472616365066865616465720108656e636f64696e670a6a",
    "736f6e2f706c61696e00030102000000000000000040017800050105466174616c01d804",
    "00013c0001f00100011400ce1fbe02160d140000000001ce1fbe02160d160000000001ce",
    "1fbe02160d1700000000010e01076661696c7572650108656e636f64696e670a6a736f6e",
    "2f706c61696e000108776f726b65722d610108776f726b65722d6201010870726f677265",
    "73730108656e636f64696e670a6a736f6e2f706c61696e000101ce1fbe02160d18000000",
    "00086f70657261746f720b6d61696e74656e616e6365010472756c650901010104067465",
    "6e616e740000c03f01ce1fbe02160d1500000000010774696d65722d610774696d65722d",
    "610cce1fbe02160e14000000000000000000000000000000ce1fbe02160d140000000000",
    "000000000000",
);

/// Section 8 for that state, `codec.rs:1376 @ v0.9.1`.
const FROZEN_WFT_HEARTBEAT_EXTENSION_HEX: &str = "d8aeada20501080c01ce1fbe02160d1400000000";

/// `dsql/codec.rs:306 @ v0.9.1`: a batch from before the envelopes.
const LEGACY_WORKFLOW_EXECUTION_STARTED_V1: &[u8] = &[
    1, 2, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 0, 16, 102, 105, 120, 116, 117, 114, 101, 45, 119, 111,
    114, 107, 102, 108, 111, 119, 13, 102, 105, 120, 116, 117, 114, 101, 45, 113, 117, 101, 117,
    101, 0, 0, 0, 0, 15, 102, 105, 120, 116, 117, 114, 101, 45, 114, 101, 113, 117, 101, 115, 116,
    14, 102, 105, 120, 116, 117, 114, 101, 45, 119, 111, 114, 107, 101, 114, 0, 0, 0, 0, 1, 0, 0,
    20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

/// Data `1`, metadata `encoding` = `json/plain`, no external payloads. Not a
/// fixture of 0.9.1: `a_payload_stored_with_text_metadata_decodes` in
/// `codec.rs` of 1.32 says that postcard wrote it for metadata of text. 0.9.1
/// froze the same layout around other data in [`FROZEN_LAYOUT_HEX`].
const FROZEN_PAYLOAD_HEX: &str = "01310108656e636f64696e670a6a736f6e2f706c61696e00";

/// What 0.9.1 writes for `shape::full(3)` as a namespace of version 1. It froze
/// no bytes of the shared records. These come from its own code at the tag, run
/// with `shape` and a test that prints them.
const FROZEN_NAMESPACE_HEX: &str = concat!(
    "01100505050505050505050505050505050506746578742d3606746578742d3706746578",
    "742d380207746578742d313107746578742d313206746578742d3907746578742d313001",
    "01011aa01f01d61f11111213a09c010000002aa01f17",
);

/// The same as a deployment.
const FROZEN_DEPLOYMENT_HEX: &str = concat!(
    "100404040404040404040404040404040406746578742d35d41f0808090af85500000001",
    "07746578742d313207746578742d31330107746578742d313407746578742d3135000080",
    "400101ca1f13131415f0ab0100000001d61f19011a1be0da0100000001d21f1f072021d0",
    "890200000046484a07746578742d33380107746578742d3339010208746578742d313632",
    "08746578742d31363301d01fa601162f30a8a80a00000001cc1fac0104353698d70a0000",
    "0001c81fb2010a3b0088860b00000001d41fb801100506f8b40b00000001d01fbe01160b",
    "0ce8e30b00000001cc1fc401041112d8920c00000001c81fca010a1718c8c10c00000000",
    "004e420102d61fd101111e1fa0f80c000000d21fd70117242590a70d0000000208746578",
    "742d323139023c3d0208746578742d32323208746578742d32323308746578742d323234",
    "08746578742d32323502c403c60308746578742d3232380245460208746578742d323331",
    "08746578742d32333208746578742d32333308746578742d32333402d603d80302077465",
    "78742d31380200010107746578742d3139010234350207746578742d323207746578742d",
    "323307746578742d323407746578742d323502343607746578742d32380107746578742d",
    "323901023e3f0207746578742d333207746578742d333307746578742d33340774657874",
    "2d333502484a08746578742d3233370202030108746578742d32333801024f5002087465",
    "78742d32343108746578742d32343208746578742d32343308746578742d32343402f9a3",
    "b8e0a081828304828490b080c182860e06746578742d380106746578742d3901022a2b02",
    "07746578742d313207746578742d313307746578742d313407746578742d313502202207",
    "746578742d33380207746578742d33390207746578742d3430030207746578742d343107",
    "746578742d34320207746578742d343307746578742d343407746578742d343007746578",
    "742d343100cc1f2c142d2e98ef0200000001c81f32023334889e0300000001d41f380839",
    "3af8cc0300000001d01f3e0e0304e8fb0300000001cc1f4414090ad8aa0400000001c81f",
    "4a020f10c8d90400000001d41f50081516b888050000000000a8410101d21f570f1c1d90",
    "bf05000000ce1f5d15222380ee050000000208746578742d313036024b4c020874657874",
    "2d31303908746578742d31313008746578742d31313108746578742d31313202e201e401",
    "07746578742d39370242430208746578742d31303008746578742d31303108746578742d",
    "31303208746578742d31303302d001d2010208746578742d313135020001010874657874",
    "2d313136010255560208746578742d31313908746578742d31323008746578742d313231",
    "08746578742d31323202f601f80108746578742d3132350108746578742d31323601025f",
    "200208746578742d31323908746578742d31333008746578742d31333108746578742d31",
    "3332028a028c0208746578742d3133350202030108746578742d3133360102292a020874",
    "6578742d31333908746578742d31343008746578742d31343108746578742d313432029e",
    "02a00208746578742d3134350108746578742d313436010233340208746578742d313439",
    "08746578742d31353008746578742d31353108746578742d31353202b202b40208746578",
    "742d3135350208746578742d3135360008746578742d313537010208746578742d313538",
    "08746578742d3135390208746578742d31363008746578742d3136314d4e4f5051525354",
    "0207746578742d353307746578742d3534",
);

/// The same as a controller of format 1.
const FROZEN_CONTROLLER_HEX: &str = concat!(
    "01100505050505050505050505050505050506746578742d3606746578742d3706746578",
    "742d380901012a01100b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0c01d21f0f0f1011d08c01",
    "0000000207746578742d31393435363738393a3b3c3d3e3f404142434445464748494a4b",
    "4c4d4e4f505152530201020108015455565758595a5b5c5d5e5f20212223242526272829",
    "2a2b2c2d2e2f30313233010401d01f560e1b1ca8b7050000000200000000000080364001",
    "0000000000c0364001105c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c010507746578742d3933",
    "3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d02000202",
    "09015e5f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d0100",
    "01d41fa00110292ab8f90900000002010000000000804440020000000000a044400110a6",
    "a6a6a6a6a6a6a6a6a6a6a6a6a6a6a6010601d61fa901013233e0bf0a000000d21faf0107",
    "3839d0ee0a000000",
);

/// The same as a projection entry.
const FROZEN_PROJECTION_HEX: &str = concat!(
    "04100505050505050505050505050505050506746578742d360e06746578742d38000674",
    "6578742d39100a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a07746578742d313107746578742d",
    "313205d21f0f0f1011d08c01000000ce1f15151617c0bb0100000001ca1f1b031c1db0ea",
    "0100000001d61f21092223a099020000004a014c4e50520107746578742d343201102b2b",
    "2b2b2b2b2b2b2b2b2b2b2b2b2b2b0107746578742d343401102d2d2d2d2d2d2d2d2d2d2d",
    "2d2d2d2d2d2e0207746578742d34370250510207746578742d353007746578742d353107",
    "746578742d353207746578742d3533026c6e07746578742d353602595a0207746578742d",
    "353907746578742d363007746578742d363107746578742d3632027e8001020774657874",
    "2d363503000000000080304007746578742d36370401",
);

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect()
}

/// The fixture's state as 0.9.1 reads it, and what 0.9.1 would write back.
fn layout_state(hex: &str) -> then::WorkflowState {
    codec::decode_workflow_state(run_key(), &unhex(hex)).expect("0.9.1 reads its fixture")
}

#[test]
fn the_copy_reads_and_writes_the_bytes_0_9_1_froze() {
    let state = layout_state(FROZEN_LAYOUT_HEX);
    let layout = unhex(FROZEN_LAYOUT_HEX);
    let envelope = codec::PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION;
    assert_eq!(codec::encode(&(envelope, &state)).unwrap(), layout);
    assert!(codec::encode_state_extension(&state).unwrap().is_empty());
    // The fixture's own values, so that a swap of two like fields can't hide.
    let activity = &state.activities["activity-a"];
    assert_eq!(activity.task_queue.0, "activity-queue");
    assert_eq!(activity.activity_type, "activity-type");
    assert_eq!(
        (activity.schedule_event_id, activity.attempt),
        (5, 3),
        "schedule event and attempt"
    );
    assert_eq!(activity.started_identity.as_ref().unwrap().0, "worker-a");
    assert_eq!(
        activity.retry_last_worker_identity.as_ref().unwrap().0,
        "worker-b"
    );
    assert_eq!(state.workflow_type.0, "wf");
    assert_eq!(state.task_queue.0, "queue");
    // For the other fields 1.32 says what the bytes mean.
    let now = now_codec::decode_workflow_state(run_key(), &layout).unwrap();
    assert_eq!(forms::of_workflow_state(&now).value.as_ref(), Some(&state));
    // 0.9.1 drops the input and the header that earlier releases kept here.
    assert_eq!(layout_state(PREVIOUS_LAYOUT_HEX), state);

    // Section 8.
    let mut with_origin = layout;
    let section = unhex(FROZEN_WFT_HEARTBEAT_EXTENSION_HEX);
    with_origin.extend(&section);
    let read = codec::decode_workflow_state(run_key(), &with_origin).unwrap();
    let task = read.pending_workflow_task.as_ref().unwrap();
    assert_eq!(task.original_scheduled_at, Some(task.scheduled_at));
    assert_eq!(codec::encode_state_extension(&read).unwrap(), section);

    // Section 7: `section_seven_bytes_are_frozen`,
    // `codec/activity_start_tests.rs @ v0.9.1`.
    let mut receipt = vec![1, 1, b'a'];
    receipt.extend([0; 15]);
    receipt.extend([1, 18, 2, 3, 0]);
    receipt.extend([0; 15]);
    receipt.extend([11, 1, b'q', 0, 0, 8]);
    let mut state = codec::decode_workflow_state(
        run_key(),
        &codec::encode_workflow_state(&then::WorkflowState {
            outbound: Some(then::OutboundState::default()),
            ..state
        })
        .unwrap(),
    )
    .unwrap();
    let mut activity = state.activities.remove("activity-a").unwrap();
    activity.activity_id = "a".into();
    activity.schedule_event_id = 9;
    activity.attempt = 2;
    activity.started_at = Some(activity.scheduled_at);
    activity.started_event_id = Some(-2);
    activity.started_identity = Some(tokeira_types::WorkerIdentity(String::new()));
    state.activities.insert("a".into(), activity);
    let mut bytes = codec::encode_workflow_state(&state).unwrap();
    let section = codec::ExtensionSection {
        tag: codec::ACTIVITY_START_RECEIPTS_SECTION,
        payload: receipt,
    };
    let frame = codec::encode_extension(codec::WORKFLOW_STATE_EXTENSION_MAGIC, &[section]).unwrap();
    bytes.extend(&frame);
    let read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
    assert_eq!(read.activity_start_receipts["a"].offered_stamp, 3);
    assert_eq!(codec::encode_workflow_state(&read).unwrap(), bytes);

    // The first kind of child initiation:
    // `legacy_child_initiation_has_its_frozen_positional_layout`,
    // `codec/outbound_tests.rs @ v0.9.1`.
    let mut kind = vec![23, 0, 0, 0, 0, 0, 16];
    kind.extend([0; 28]);
    let child: then::HistoryEventKind = codec::decode(&kind).unwrap();
    assert!(matches!(
        child,
        then::HistoryEventKind::StartChildWorkflowExecutionInitiated { .. }
    ));
    assert_eq!(codec::encode(&child).unwrap(), kind);
    let batch = vec![then::HistoryEvent {
        event_id: 7,
        happened_at: time::OffsetDateTime::UNIX_EPOCH,
        kind: child,
    }];
    let old = codec::PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION;
    assert_eq!(
        codec::decode_history_events(run_key(), &codec::encode(&(old, &batch)).unwrap()).unwrap(),
        batch
    );

    let started: Vec<then::HistoryEvent> =
        codec::decode(LEGACY_WORKFLOW_EXECUTION_STARTED_V1).unwrap();
    let then::HistoryEventKind::WorkflowExecutionStarted {
        workflow_type,
        task_queue,
        request_id,
        identity,
        ..
    } = &started[0].kind
    else {
        panic!("the fixture is a start");
    };
    assert_eq!(workflow_type.0, "fixture-workflow");
    assert_eq!(task_queue.0, "fixture-queue");
    assert_eq!(
        (request_id.as_str(), identity.as_str()),
        ("fixture-request", "fixture-worker")
    );
    assert_eq!(
        codec::encode(&started).unwrap(),
        LEGACY_WORKFLOW_EXECUTION_STARTED_V1
    );
    // As in 0.9.1, only the enveloped reader refuses it.
    assert!(
        codec::decode_history_events(
            RunKey(Uuid::from_u128(1)),
            LEGACY_WORKFLOW_EXECUTION_STARTED_V1
        )
        .is_err()
    );

    let payload: then::Payload = codec::decode(&unhex(FROZEN_PAYLOAD_HEX)).unwrap();
    assert_eq!(payload.data, b"1");
    assert_eq!(payload.metadata["encoding"], "json/plain");
    assert!(payload.external_payloads.is_empty());
    assert_eq!(codec::encode(&payload).unwrap(), unhex(FROZEN_PAYLOAD_HEX));
}

#[test]
fn the_copy_reads_and_writes_the_shared_records_of_0_9_1() {
    let bytes = unhex(FROZEN_NAMESPACE_HEX);
    let namespace = then::decode_namespace(&bytes).unwrap();
    let expected = then::NamespaceDocument {
        version: 1,
        ..shape::full(3)
    };
    assert_eq!(namespace, expected);
    assert_eq!(then::encode_namespace(&namespace).unwrap(), bytes);
    // `full` counts in the order of the fields, so a swap of two like ones would
    // not show in it. The tag has these in this order.
    assert_eq!(namespace.name, "text-6");
    assert_eq!(namespace.description, "text-7");
    assert_eq!(namespace.owner_email, "text-8");

    let bytes = unhex(FROZEN_DEPLOYMENT_HEX);
    let deployment = then::decode_worker_deployment(&bytes).unwrap();
    assert_eq!(deployment, shape::full(3));
    assert_eq!(then::encode_worker_deployment(&deployment).unwrap(), bytes);

    let bytes = unhex(FROZEN_CONTROLLER_HEX);
    let controller = then::decode_worker_compute_controller(&bytes).unwrap();
    let expected = then::WorkerComputeControllerRecord {
        format_version: 1,
        ..shape::full(3)
    };
    assert_eq!(controller, expected);
    assert_eq!(
        then::encode_worker_compute_controller(&controller).unwrap(),
        bytes
    );
    assert_eq!(controller.key.deployment_name.0, "text-6");
    assert_eq!(controller.key.build_id.0, "text-7");

    let bytes = unhex(FROZEN_PROJECTION_HEX);
    let context = then::decode_projection_context(&bytes).unwrap();
    assert_eq!(context, shape::full(3));
    assert_eq!(codec::encode(&context).unwrap(), bytes);
}

/// The first bytes freeze a few values. This covers every field of a state,
/// against the encoder of 1.32.
#[test]
fn the_copy_agrees_with_1_32_about_a_state_without_new_forms() {
    for round in 0..=40 {
        let state = full_state_then(round);
        assert_eq!(state.activity_start_receipts.len(), state.activities.len());
        let bytes = codec::encode_workflow_state(&state).unwrap();
        assert_eq!(
            codec::decode_workflow_state(run_key(), &bytes).unwrap(),
            state
        );
        let now = upgraded(&state);
        assert_eq!(now_codec::encode_workflow_state(&now).unwrap(), bytes);
        let reading = forms::of_workflow_state(&now);
        assert_eq!((reading.forms.len(), reading.value), (0, Some(state)));
    }
}

/// Every event kind, once with every optional field and once with none.
#[test]
fn the_copy_agrees_with_1_32_about_every_event_without_new_forms() {
    let kinds = shape::variants::<then::HistoryEventKind>();
    assert!(kinds > 50, "0.9.1 has {kinds} event kinds");
    for index in 0..kinds {
        let full = (0..=40).map(|round| shape::full_variant(index, round));
        for kind in full.chain([shape::drawn_variant(index, &[])]) {
            let events = vec![then::HistoryEvent {
                event_id: i64::from(index),
                happened_at: time::OffsetDateTime::UNIX_EPOCH,
                kind,
            }];
            let bytes = codec::encode_history_events(&events).unwrap();
            assert_eq!(
                codec::decode_history_events(run_key(), &bytes).unwrap(),
                events
            );
            let now = now_codec::decode_history_events(run_key(), &bytes).unwrap();
            assert_eq!(now_codec::encode_history_events(&now).unwrap(), bytes);
            let reading = forms::of_history_events(&now);
            assert_eq!((reading.forms.len(), reading.value), (0, Some(events)));
        }
    }
}

/// The bytes above hold one value of each record. This covers more of them.
#[test]
fn the_copy_agrees_with_1_32_about_shared_records_without_new_forms() {
    for round in 0..=40 {
        let document = then::NamespaceDocument {
            version: 1,
            ..shape::full(round)
        };
        let bytes = then::encode_namespace(&document).unwrap();
        assert_eq!(then::decode_namespace(&bytes).unwrap(), document);
        let now: crate::namespace::NamespaceDocumentV1 = codec::decode(&bytes[1..]).unwrap();
        assert_eq!(
            crate::namespace::encode_namespace_document_v1(&now).unwrap(),
            bytes
        );

        let context: then::ProjectionContext = shape::full(round);
        let bytes = codec::encode(&context).unwrap();
        assert_eq!(then::decode_projection_context(&bytes).unwrap(), context);
        let now = now_codec::decode_projection_context(&bytes).unwrap();
        assert_eq!(now_codec::encode_projection_context(&now).unwrap(), bytes);
        let reading = forms::of_projection_context(&now);
        assert_eq!((reading.forms.len(), reading.value), (0, Some(context)));

        let memo: then::Memo = shape::full(round);
        let bytes = codec::encode(&memo).unwrap();
        assert_eq!(
            then::decode_optional_memo(Some(bytes.clone())).unwrap(),
            Some(memo.clone())
        );
        let now: tokeira_types::Memo = now_codec::decode(&bytes).unwrap();
        let reading = forms::of_visibility_memo(&now);
        assert_eq!((reading.forms.len(), reading.value), (0, Some(memo)));
    }
    assert_eq!(then::decode_optional_memo(None).unwrap(), None);
    let mut newer = shape::full::<then::NamespaceDocument>(0);
    for version in [0, 2, 3] {
        newer.version = version;
        assert!(then::decode_namespace(&codec::encode(&newer).unwrap()).is_err());
    }
}

#[cfg(feature = "dsql")]
#[test]
fn the_copy_agrees_with_1_32_about_deployments_and_controllers_without_new_forms() {
    for round in 0..=40 {
        let deployment: then::StoredWorkerDeployment = shape::full(round);
        let bytes = then::encode_worker_deployment(&deployment).unwrap();
        assert_eq!(then::decode_worker_deployment(&bytes).unwrap(), deployment);
        let now = crate::dsql::codec::decode_worker_deployment(&bytes).unwrap();
        assert_eq!(
            crate::dsql::codec::encode_worker_deployment(&now).unwrap(),
            bytes
        );
        let reading = forms::of_worker_deployment(&now);
        assert_eq!((reading.forms.len(), reading.value), (0, Some(deployment)));

        let controller = then::WorkerComputeControllerRecord {
            format_version: 1,
            ..shape::full(round)
        };
        let bytes = then::encode_worker_compute_controller(&controller).unwrap();
        assert_eq!(
            then::decode_worker_compute_controller(&bytes).unwrap(),
            controller
        );
        let now = crate::dsql::codec::decode_worker_compute_controller(&bytes).unwrap();
        assert_eq!(
            crate::dsql::codec::encode_worker_compute_controller(&now).unwrap(),
            bytes
        );
        let reading = forms::of_worker_compute_controller(&now);
        assert_eq!((reading.forms.len(), reading.value), (0, Some(controller)));
    }
}
