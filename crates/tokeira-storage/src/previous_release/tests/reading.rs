//! How 0.9.1 reads: what it ignores, and what makes it stop.

use tokeira_types::WorkflowId;

use super::{shape::full, values::*};
use crate::previous_release::{self as then, codec};

fn child(event: i64) -> then::ChildWorkflowState {
    then::ChildWorkflowState {
        child_workflow_id: WorkflowId("c".into()),
        initiated_event_id: event,
        ..full(0)
    }
}

/// A state's bytes with these sections and nothing else after it.
fn with_sections(state: &then::WorkflowState, sections: &[(u32, Vec<u8>)]) -> Vec<u8> {
    let sections: Vec<_> = sections
        .iter()
        .map(|(tag, payload)| codec::ExtensionSection {
            tag: *tag,
            payload: payload.clone(),
        })
        .collect();
    let mut bytes = codec::encode(&(codec::WORKFLOW_STATE_ENVELOPE_VERSION, state)).unwrap();
    bytes
        .extend(codec::encode_extension(codec::WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap());
    bytes
}

#[test]
fn the_copy_ignores_bytes_after_a_value() {
    let events: Vec<then::HistoryEvent> = full(1);
    let mut bytes = codec::encode_history_events(&events).unwrap();
    bytes.extend([0xff, 0xff]);
    assert_eq!(
        codec::decode_history_events(run_key(), &bytes).unwrap(),
        events
    );
    let deployment: then::StoredWorkerDeployment = full(1);
    let mut bytes = then::encode_worker_deployment(&deployment).unwrap();
    bytes.extend([0xff, 0xff]);
    assert_eq!(then::decode_worker_deployment(&bytes).unwrap(), deployment);
}

#[test]
fn the_copy_refuses_bytes_after_the_state_extension() {
    let mut state = state_then(&[], &[]);
    state.signal_count = 3;
    let mut bytes = codec::encode_workflow_state(&state).unwrap();
    assert_eq!(
        codec::decode_workflow_state(run_key(), &bytes).unwrap(),
        state
    );
    bytes.push(0);
    let error = codec::decode_workflow_state(run_key(), &bytes).unwrap_err();
    assert!(error.to_string().contains("bytes after the extension"));
}

#[test]
fn the_copy_skips_an_unknown_section() {
    let state = state_then(&[], &[]);
    for tag in [16, 99] {
        let bytes = with_sections(&state, &[(tag, vec![0xff])]);
        assert_eq!(
            codec::decode_workflow_state(run_key(), &bytes).unwrap(),
            state
        );
    }
    // One that it knows must be used up, and none may come twice.
    let signals = codec::SIGNAL_COUNT_SECTION;
    for sections in [
        vec![(signals, vec![3, 0])],
        vec![(99, Vec::new()), (99, Vec::new())],
    ] {
        let bytes = with_sections(&state, &sections);
        assert!(codec::decode_workflow_state(run_key(), &bytes).is_err());
    }
}

#[test]
fn the_copy_refuses_binary_metadata() {
    let memo = tokeira_types::Memo([("key".to_owned(), binary_payload())].into());
    let bytes = crate::codec::encode(&memo).unwrap();
    assert!(then::decode_optional_memo(Some(bytes)).is_err());
    let mut state = plain_state();
    let envelope = codec::WORKFLOW_STATE_ENVELOPE_VERSION;
    let read = |state: &tokeira_kernel::WorkflowState| {
        let bytes = crate::codec::encode(&(envelope, state)).unwrap();
        codec::decode_workflow_state(run_key(), &bytes)
    };
    read(&state).unwrap();
    state.memo = memo;
    assert!(read(&state).is_err());
}

#[test]
fn the_copy_keeps_the_later_of_two_children_with_one_id() {
    let state = state_then(&[], &[]);
    assert!(state.children.is_empty());
    // The state's children as pairs: the map of 0.9.1 has no way to hold two.
    #[derive(serde::Serialize)]
    struct Pairs(Vec<(WorkflowId, then::ChildWorkflowState)>);
    let pairs = codec::encode(&Pairs(vec![
        (WorkflowId("c".into()), child(5)),
        (WorkflowId("c".into()), child(9)),
    ]))
    .unwrap();
    let mut marked = state.clone();
    marked.children = [(WorkflowId("c".into()), child(5))].into();
    let one = codec::encode(&marked.children).unwrap();
    let bytes = codec::encode(&(codec::WORKFLOW_STATE_ENVELOPE_VERSION, &marked)).unwrap();
    let at = bytes
        .windows(one.len())
        .position(|window| window == one)
        .unwrap();
    let bytes = [&bytes[..at], &pairs, &bytes[at + one.len()..]].concat();
    let read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
    assert_eq!(read.children, [(WorkflowId("c".into()), child(9))].into());
}
