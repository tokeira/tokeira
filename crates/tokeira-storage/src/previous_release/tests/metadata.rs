//! Payload metadata that isn't text, in the records that every node reads.

use proptest::prelude::*;
use tokeira_kernel::HistoryEventKind;
use tokeira_types::{Memo, Payloads};

use super::{
    listed::buffered,
    shape::{drawn, entropy},
    values::*,
};
use crate::{
    ProjectionContext,
    codec::{self as now_codec},
    previous_release::{self as then, codec},
    value_parts,
};

/// The text that 0.9.1 makes of the metadata in [`binary_payload`].
const TEXT: &str = "\u{fffd}\u{fffd}";

fn memo() -> Memo {
    Memo([("key".to_owned(), binary_payload())].into())
}

fn entry() -> ProjectionContext {
    ProjectionContext {
        memo: memo(),
        ..drawn(&[])
    }
}

fn memo_then(bytes: Vec<u8>) -> then::Memo {
    then::decode_optional_memo(Some(bytes)).unwrap().unwrap()
}

fn text_of(memo: &then::Memo) -> &str {
    &memo.0["key"].metadata["encoding"]
}

#[test]
fn binary_metadata_in_a_memo_reads_as_text_in_the_previous_release() {
    let mut state = plain_state();
    state.memo = memo();
    let bytes = now_codec::encode_workflow_state(&state).unwrap();
    let read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
    assert_eq!(text_of(&read.memo), TEXT);
    assert_eq!(
        now_codec::decode_workflow_state(run_key(), &bytes).unwrap(),
        state
    );

    let bytes = now_codec::encode_projection_context(&entry()).unwrap();
    let read = then::decode_projection_context(&bytes).unwrap();
    assert_eq!(text_of(&read.memo), TEXT);
    assert_eq!(
        now_codec::decode_projection_context(&bytes).unwrap(),
        entry()
    );

    let bytes = now_codec::encode_memo(&memo()).unwrap();
    assert_eq!(text_of(&memo_then(bytes.clone())), TEXT);
    assert_eq!(now_codec::decode_memo(&bytes).unwrap(), memo());
}

#[test]
fn a_buffered_signal_with_binary_metadata_is_readable() {
    let mut state = plain_state();
    state.buffered_events = vec![buffered(HistoryEventKind::WorkflowExecutionSignaled {
        signal_name: "signal".into(),
        input: Payloads(vec![binary_payload()]),
        header: None,
        links: Vec::new(),
        request_id: String::new(),
        identity: None,
    })];
    let bytes = now_codec::encode_workflow_state(&state).unwrap();
    let read = codec::decode_workflow_state(run_key(), &bytes).unwrap();
    let then::HistoryEventKind::WorkflowExecutionSignaled { input, .. } =
        &read.buffered_events[0].kind
    else {
        panic!("the signal that was held back")
    };
    assert_eq!(input.0[0].metadata["encoding"], TEXT);
    assert_eq!(
        now_codec::decode_workflow_state(run_key(), &bytes).unwrap(),
        state
    );
}

/// A large number can be stored in the three bytes of a replacement character.
#[test]
fn other_metadata_leaves_the_rest_of_a_state_in_place() {
    let mut state = plain_state();
    state.transition_seq.0 = 0x6f | 0x3f << 7 | 0x3d << 14 | 1 << 21;
    state.memo = memo();
    let payload = state.memo.0.get_mut("key").unwrap();
    payload.metadata = [("encoding".to_owned(), "\u{fffd}".into())].into();

    let other = with_binary_metadata(&state);
    assert!(std::str::from_utf8(&other.memo.0["key"].metadata["encoding"]).is_err());
    state.memo = other.memo.clone();
    state.transition_seq = other.transition_seq;
    assert_eq!(other, state);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    /// A memo and an entry that 0.9.1 can write have the same bytes in 1.32.
    #[test]
    fn ordinary_values_keep_their_bytes(shape in entropy(300)) {
        let memo = codec::encode(&drawn::<then::Memo>(&shape)).unwrap();
        let read = now_codec::decode_memo(&memo).unwrap();
        prop_assert_eq!(now_codec::encode_memo(&read).unwrap(), memo);
        let entry = codec::encode(&drawn::<then::ProjectionContext>(&shape)).unwrap();
        let read = now_codec::decode_projection_context(&entry).unwrap();
        prop_assert_eq!(now_codec::encode_projection_context(&read).unwrap(), entry);
    }
}

// 0.9.1 publishes a run's entry anew when it owns the partition, and so writes
// the memo without what it didn't see. A list then shows the text until this
// release publishes the run again.
#[test]
fn an_old_writer_drops_only_the_frame() {
    let bytes = now_codec::encode_memo(&memo()).unwrap();
    let rewritten = codec::encode(&memo_then(bytes)).unwrap();
    let mut text = memo();
    let payload = text.0.get_mut("key").unwrap();
    payload.metadata = [("encoding".to_owned(), TEXT.into())].into();
    assert_eq!(now_codec::decode_memo(&rewritten).unwrap(), text);

    let bytes = now_codec::encode_projection_context(&entry()).unwrap();
    let read = then::decode_projection_context(&bytes).unwrap();
    let rewritten = codec::encode(&read).unwrap();
    assert_eq!(
        now_codec::decode_projection_context(&rewritten).unwrap(),
        ProjectionContext {
            memo: text,
            ..entry()
        }
    );
}

// A large value is cut into parts after it is encoded, so a cut can fall
// anywhere in the frame. Both releases join the parts first.
#[test]
fn a_frame_may_cross_the_end_of_a_part() {
    let mut memo = memo();
    let (around_the_data, frame) = (26, 15);
    for before_the_cut in [1, 6, frame - 1] {
        let payload = memo.0.get_mut("key").unwrap();
        payload.data = vec![b'x'; value_parts::PART_BYTES - around_the_data - before_the_cut];
        let bytes = now_codec::encode_memo(&memo).unwrap();
        let split = value_parts::split(&bytes);
        let rest: Vec<_> = split
            .numbered()
            .map(|(number, part)| (number, part.to_vec()))
            .collect();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].1.len(), frame - before_the_cut);
        let first = split.first.to_vec();
        let joined = value_parts::join(|| "memo".into(), first, split.count, rest).unwrap();
        assert_eq!(now_codec::decode_memo(&joined).unwrap(), memo);
        assert_eq!(text_of(&memo_then(joined)), TEXT);
    }
}
