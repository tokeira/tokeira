//! Metadata that isn't text, where it is stored, and the records that are
//! refused because the exact bytes don't fit them. What 0.9.1 makes of the same
//! records is in `previous_release`.

use proptest::prelude::*;
use tokeira_types::{Memo, Payload};

use super::{
    tests::{defect, hex, layout_state, stored},
    text_metadata::{append, measure, restore},
    *,
};
use crate::previous_release::tests::shape::{drawn, entropy};

fn payload(value: &[u8]) -> Payload {
    Payload {
        data: b"1".to_vec(),
        metadata: [("m".to_owned(), value.to_vec())].into(),
        external_payloads: Vec::new(),
    }
}

fn memo(value: &[u8]) -> Memo {
    Memo([("k".to_owned(), payload(value))].into())
}

/// A payload in every shape that serde has for a value around it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Around<T> {
    before: (bool, u64, char, Option<()>),
    some: Option<T>,
    list: Vec<(u8, T)>,
    newtype: Newtype<T>,
    choices: [Choice<T>; 4],
    after: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Newtype<T>(T);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Choice<T> {
    Unit,
    Newtype(T),
    Tuple(i128, T),
    Struct {
        by_name: std::collections::BTreeMap<String, T>,
        last: String,
    },
}

fn around(value: &[u8]) -> Around<Payload> {
    let payload = payload(value);
    Around {
        before: (true, 300, 'é', Some(())),
        some: Some(payload.clone()),
        list: vec![(7, payload.clone()), (8, Payload::new("no metadata"))],
        newtype: Newtype(payload.clone()),
        choices: [
            Choice::Unit,
            Choice::Newtype(payload.clone()),
            Choice::Tuple(-3, payload.clone()),
            Choice::Struct {
                by_name: [("metadata".to_owned(), payload)].into(),
                last: "end".into(),
            },
        ],
        after: Some(0.5),
    }
}

#[test]
fn a_memo_with_binary_metadata_has_frozen_bytes() {
    let exact = memo(&[0xff, 0xfe]);
    let bytes = encode_memo(&exact).unwrap();
    let (value, frame) = (
        "01016b013101016d06efbfbdefbfbd00",
        "d8aeada205011605010802fffe",
    );
    assert_eq!(hex(&bytes), format!("{value}{frame}"));
    assert_eq!(decode_memo(&bytes).unwrap(), exact);
    // Without the frame there is only the text, as after a write by 0.9.1.
    assert_eq!(
        decode_memo(&bytes[..value.len() / 2]).unwrap(),
        memo("\u{fffd}\u{fffd}".as_bytes())
    );
}

// Development builds stored the bytes themselves and no frame.
#[test]
fn exact_metadata_in_the_place_of_text_is_accepted() {
    let exact = memo(&[0xff, 0xfe]);
    assert_eq!(decode_memo(&encode(&exact).unwrap()).unwrap(), exact);
    let mut run = layout_state();
    run.memo = exact;
    let bytes = stored(&run, &state_sections(&run).unwrap());
    assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), run);
}

#[test]
fn a_value_outside_the_known_places_is_found() {
    for value in [
        &[0xff][..],
        b"\xc3",
        b"a\xe2\x82",
        b"\xf0\x90\x80b",
        b"",
        b"ok",
    ] {
        let exact = around(value);
        let (bytes, places) = append(Vec::new(), &exact).unwrap();
        let text = String::from_utf8_lossy(value).into_owned();
        assert_eq!(
            bytes,
            postcard::to_allocvec(&around(text.as_bytes())).unwrap()
        );
        let replaced = if text.as_bytes() == value { 0 } else { 6 };
        assert_eq!(places.len(), replaced);
        assert_eq!(holds_binary_metadata(&exact).unwrap(), replaced != 0);
        assert!(places.iter().all(|(_, exact)| exact == value));
        if replaced != 0 {
            let restored = restore(&bytes, &places).unwrap();
            assert_eq!(restored, postcard::to_allocvec(&exact).unwrap());
        }
    }
}

// The offsets speak of the record, not of what it is written behind.
#[test]
fn a_record_is_written_behind_other_bytes() {
    let (alone, places) = append(Vec::new(), &memo(&[0xff])).unwrap();
    let behind = append(vec![1, 2, 3], &memo(&[0xff])).unwrap();
    assert_eq!(behind, ([&[1, 2, 3], &alone[..]].concat(), places));
}

#[test]
fn a_replaced_value_must_match_its_text() {
    let (bytes, places) = append(Vec::new(), &memo(&[0xff, 0xfe])).unwrap();
    assert_eq!(places, [(8, vec![0xff, 0xfe])]);
    let entry = places[0].clone();
    let order = "exact metadata out of order or out of range";
    let text = "exact metadata disagrees with its text";
    for (places, defect) in [
        (vec![], "empty list of exact metadata"),
        // The data, and the middle of the text, which has no length there.
        (vec![(3, entry.1.clone())], text),
        (
            vec![(9, entry.1.clone())],
            "exact metadata without its text",
        ),
        (vec![(8, vec![0xff])], text),
        (vec![(8, vec![0xff, b'a'])], text),
        (vec![(8, b"text".to_vec())], "exact metadata that is text"),
        (vec![(8, Vec::new())], "exact metadata that is text"),
        (vec![entry.clone(), entry.clone()], order),
        (vec![entry.clone(), (9, vec![0xff])], order),
        (vec![entry.clone(), (0, vec![0xff])], order),
        (vec![(bytes.len() as u64 + 1, vec![0xff])], order),
        (vec![(u64::MAX, vec![0xff])], order),
        (
            vec![(bytes.len() as u64, vec![0xff])],
            "exact metadata without its text",
        ),
    ] {
        assert_eq!(restore(&bytes, &places).unwrap_err(), defect, "{places:?}");
    }
    let mut changed = bytes;
    changed[9] = b'a';
    assert_eq!(restore(&changed, &places).unwrap_err(), text);
}

#[test]
fn bytes_after_a_memo_or_an_entry_are_refused() {
    let exact = memo(&[0xff, 0xfe]);
    let context = ProjectionContext {
        memo: exact.clone(),
        ..drawn(&[])
    };
    let section = |tag, payload: &[u8]| ExtensionSection {
        tag,
        payload: payload.to_vec(),
    };
    let frame = |sections: &[ExtensionSection]| {
        encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, sections).unwrap()
    };
    let list = |offset: u64| encode(&vec![(offset, vec![0xff_u8, 0xfe])]).unwrap();
    let own = section(EXACT_METADATA_SECTION, &list(8));
    let whole = frame(std::slice::from_ref(&own));
    for after in [
        vec![0],
        whole[..whole.len() - 1].to_vec(),
        [&whole[..], &[0]].concat(),
        frame(&[section(99, &[])]),
        frame(&[own.clone(), section(99, &[])]),
        frame(&[own.clone(), own]),
        frame(&[section(EXACT_METADATA_SECTION, &[])]),
        frame(&[section(EXACT_METADATA_SECTION, &[0])]),
        frame(&[section(EXACT_METADATA_SECTION, &list(7))]),
    ] {
        let (bytes, _) = append(Vec::new(), &exact).unwrap();
        decode_memo(&[bytes, after.clone()].concat()).unwrap_err();
        let (bytes, _) = append(Vec::new(), &context).unwrap();
        decode_projection_context(&[bytes, after].concat()).unwrap_err();
    }
}

#[test]
fn an_exact_metadata_section_that_does_not_belong_refuses_the_state() {
    let mut run = layout_state();
    run.memo = memo(&[0xff, 0xfe]);
    let bytes = encode_workflow_state(&run).unwrap();
    assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), run);
    assert!(workflow_state_sections(&bytes).contains(&EXACT_METADATA_SECTION));

    let mut text = run.clone();
    text.memo = memo("\u{fffd}\u{fffd}".as_bytes());
    let refusal = |payload: Vec<u8>| {
        let mut sections = state_sections(&text).unwrap();
        sections.push(ExtensionSection {
            tag: EXACT_METADATA_SECTION,
            payload,
        });
        defect(decode_workflow_state(run.run_key, &stored(&text, &sections)).unwrap_err())
    };
    assert_eq!(refusal(vec![0xff; 3]), "undecodable exact metadata");
    assert_eq!(refusal(vec![0]), "empty list of exact metadata");
    let (_, places) = append(Vec::new(), &run).unwrap();
    assert_eq!(places.len(), 1);
    // No release wrote these envelopes and such a section.
    for version in [
        PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
        PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
        PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
    ] {
        let mut bytes = encode_enveloped(version, &text).unwrap();
        bytes.extend(encode_sections(Vec::new(), &places).unwrap());
        assert_eq!(
            defect(decode_workflow_state(run.run_key, &bytes).unwrap_err()),
            "section that requires the TKW4 envelope"
        );
    }
    let moved: Vec<_> = places
        .into_iter()
        .map(|(offset, exact)| (offset + 1, exact))
        .collect();
    assert_eq!(
        refusal(encode(&moved).unwrap()),
        "exact metadata without its text"
    );
}

/// The exact values are the only difference to postcard's own bytes, and the
/// measured length is the written one.
fn differs_only_in_metadata<T: Serialize>(value: &T) -> std::result::Result<(), TestCaseError> {
    let plain = postcard::to_allocvec(value).unwrap();
    let (bytes, places) = append(Vec::new(), value).unwrap();
    prop_assert_eq!(measure(value).unwrap(), (bytes.len(), places.clone()));
    if places.is_empty() {
        prop_assert_eq!(bytes, plain);
    } else {
        prop_assert_eq!(restore(&bytes, &places).unwrap(), plain);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    /// Every stored type goes through the encoder as through postcard.
    #[test]
    fn the_encoder_changes_nothing_but_metadata(shape in entropy(600)) {
        differs_only_in_metadata(&drawn::<WorkflowState>(&shape))?;
        differs_only_in_metadata(&drawn::<Vec<HistoryEvent>>(&shape))?;
        differs_only_in_metadata(&drawn::<ProjectionContext>(&shape))?;
        differs_only_in_metadata(&drawn::<Memo>(&shape))?;
        differs_only_in_metadata(&drawn::<crate::StoredWorkerDeployment>(&shape))?;
    }

    /// 0.9.1 decodes the outbound state of section 6 too. Of the sections that
    /// it reads this is the only one with types of its own in it.
    #[test]
    fn the_sections_that_0_9_1_reads_hold_no_payload(shape in entropy(600)) {
        let outbound = drawn::<tokeira_kernel::OutboundState>(&shape);
        prop_assert!(append(Vec::new(), &outbound).unwrap().1.is_empty());
    }
}
