//! A record that a later release may have written is told apart from a damaged
//! one, whatever follows its version.

use proptest::prelude::*;

use super::{tests::layout_state, *};
use crate::RunPreparation;

/// The form that `error` reports as unknown, if it reports one.
fn unknown<T>(result: Result<T>) -> Option<u32> {
    UnknownStoredForm::in_chain(&result.err()?).map(|form| form.found)
}

/// The blob's first word, if it is one of `kind`'s envelopes that this release
/// doesn't read.
fn later_envelope(bytes: &[u8], prefix: &[u8; 3], read: &[u8]) -> Option<u32> {
    let (word, _) = postcard::take_from_bytes::<u32>(bytes).ok()?;
    let [first, second, third, version] = word.to_be_bytes();
    ([first, second, third] == *prefix && !read.contains(&version)).then_some(word)
}

proptest! {
    // Exactly the envelopes with a kind's prefix and another last byte are
    // unknown, and no other bytes are.
    #[test]
    fn an_envelope_is_unknown_only_by_its_last_byte(
        arbitrary in prop::collection::vec(any::<u8>(), 0..64),
        version in any::<u8>(),
        framing in 0u8..3,
    ) {
        let key = tests::run_key();
        for (kind, prefix, body) in [
            ("state", b"TKW", encode_workflow_state(&layout_state()).unwrap()),
            ("history", b"TKH", encode_history_events(&[]).unwrap()),
        ] {
            let word = u32::from_be_bytes([prefix[0], prefix[1], prefix[2], version]);
            let bytes = match framing {
                0 => arbitrary.clone(),
                1 => [&encode(&word).unwrap(), &arbitrary[..]].concat(),
                _ => [&encode(&word).unwrap(), &body[5..]].concat(),
            };
            let (found, expected) = if kind == "state" {
                (
                    unknown(decode_workflow_state(key, &bytes)),
                    later_envelope(&bytes, prefix, b"23456S"),
                )
            } else {
                (
                    unknown(decode_history_events(key, &bytes)),
                    later_envelope(&bytes, prefix, b"23B"),
                )
            };
            prop_assert_eq!(found, expected, "{} {:?}", kind, bytes);
        }
    }
}

#[test]
fn a_publication_manifest_is_unknown_only_above_its_version() {
    assert_eq!(unknown(RunPreparation::decode(&[2])), Some(2));
    for damaged in [&[][..], &[0], &[1], &[1, 0xff]] {
        assert!(RunPreparation::decode(damaged).is_err());
        assert_eq!(unknown(RunPreparation::decode(damaged)), None);
    }
}
