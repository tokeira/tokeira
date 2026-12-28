//! Compare the public decoder with prost's derive using the edge's proptest dependency.

use proptest::prelude::*;
use prost::{
    Message,
    encoding::{self, WireType},
};
use tokeira_proto::common::{FastForwardConfig, TimeSkippingConfig};

#[derive(Clone, PartialEq, Message)]
struct Reference {
    #[prost(bool, tag = "1")]
    enabled: bool,
    #[prost(message, optional, tag = "2")]
    fast_forward_config: Option<FastForwardConfig>,
    #[prost(bool, tag = "3")]
    disable_propagation: bool,
    #[prost(int32, tag = "4")]
    max_session_skip_count: i32,
}

impl From<Reference> for TimeSkippingConfig {
    fn from(value: Reference) -> Self {
        Self {
            enabled: value.enabled,
            fast_forward_config: value.fast_forward_config,
            disable_propagation: value.disable_propagation,
            max_session_skip_count: value.max_session_skip_count,
        }
    }
}

fn forward() -> impl Strategy<Value = FastForwardConfig> {
    (
        any::<String>(),
        prop::option::of((any::<i64>(), any::<i32>())),
    )
        .prop_map(|(id, duration)| FastForwardConfig {
            id,
            duration: duration.map(|(seconds, nanos)| prost_types::Duration { seconds, nanos }),
        })
}

fn config() -> impl Strategy<Value = Reference> {
    (
        any::<bool>(),
        prop::option::of(forward()),
        any::<bool>(),
        any::<i32>(),
    )
        .prop_map(
            |(enabled, fast_forward_config, disable_propagation, max_session_skip_count)| {
                Reference {
                    enabled,
                    fast_forward_config,
                    disable_propagation,
                    max_session_skip_count,
                }
            },
        )
}

fn valid_field() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        (
            prop::sample::select(vec![1, 3, 4]),
            prop_oneof![Just(0u64), any::<u64>()]
        )
            .prop_map(|(tag, value)| {
                let mut field = Vec::new();
                encoding::encode_key(tag, WireType::Varint, &mut field);
                encoding::encode_varint(value, &mut field);
                field
            }),
        forward().prop_map(|value| {
            let mut field = Vec::new();
            encoding::message::encode(2, &value, &mut field);
            field
        }),
    ]
}

fn wrong_outer_fields(tag: u32, value: u64, data: &[u8]) -> Vec<Vec<u8>> {
    let expected = if tag == 2 {
        WireType::LengthDelimited
    } else {
        WireType::Varint
    };
    wrong_fields(tag, expected, value, data)
}

fn wrong_fields(tag: u32, expected: WireType, value: u64, data: &[u8]) -> Vec<Vec<u8>> {
    let mut fields = Vec::new();
    for wire in [
        WireType::Varint,
        WireType::SixtyFourBit,
        WireType::LengthDelimited,
        WireType::StartGroup,
        WireType::ThirtyTwoBit,
    ] {
        if wire == expected {
            continue;
        }
        let mut field = Vec::new();
        encoding::encode_key(tag, wire, &mut field);
        match wire {
            WireType::Varint => encoding::encode_varint(value, &mut field),
            WireType::SixtyFourBit => field.extend(value.to_le_bytes()),
            WireType::LengthDelimited => {
                encoding::encode_varint(data.len() as u64, &mut field);
                field.extend(data);
            }
            WireType::StartGroup => {
                encoding::int32::encode(4, &(value as i32), &mut field);
                encoding::encode_key(tag, WireType::EndGroup, &mut field);
            }
            WireType::ThirtyTwoBit => field.extend((value as u32).to_le_bytes()),
            WireType::EndGroup => unreachable!("only valid paired with a start"),
        }
        fields.push(field);
    }
    fields
}

#[test]
fn time_skipping_nested_recursion_matches_prost() {
    // A nested message consumes one of prost's 100 levels (prost 0.14.3
    // src/lib.rs:30, src/encoding.rs:807-817), even when it only skips fields.
    for depth in [99, 100] {
        let mut unknown = vec![0x1b; depth];
        unknown.extend(vec![0x1c; depth]);
        let mut reference = Vec::new();
        encoding::bytes::encode(2, &unknown, &mut reference);
        let mut mismatched = vec![0x0b; depth];
        mismatched.extend(vec![0x0c; depth]);
        let mut bytes = Vec::new();
        encoding::bytes::encode(2, &mismatched, &mut bytes);
        assert_eq!(
            TimeSkippingConfig::decode(bytes.as_slice()).is_ok(),
            Reference::decode(reference.as_slice()).is_ok()
        );
    }
}

proptest! {
    // Feature: v132-gated-surfaces, Property 7: current values keep prost's exact encoding.
    #[test]
    fn time_skipping_encoding_matches_prost(reference in config()) {
        let bytes = reference.encode_to_vec();
        let value = TimeSkippingConfig::from(reference);
        prop_assert_eq!(value.encoded_len(), bytes.len());
        prop_assert_eq!(value.encode_to_vec(), &bytes[..]);
        prop_assert_eq!(TimeSkippingConfig::decode(bytes.as_slice()).unwrap(), value);
    }

    // Feature: v132-gated-surfaces, Property 7: repeated scalars overwrite and messages merge.
    #[test]
    fn time_skipping_decoding_matches_prost(fields in prop::collection::vec(valid_field(), 0..16)) {
        let bytes = fields.concat();
        let expected = Reference::decode(bytes.as_slice()).unwrap();
        prop_assert_eq!(TimeSkippingConfig::decode(bytes.as_slice()).unwrap(), TimeSkippingConfig::from(expected));
    }

    // Feature: v132-gated-surfaces, Property 7: every well-formed mismatch leaves surrounding fields intact.
    #[test]
    fn time_skipping_skips_other_wire_types(value in any::<u64>(), data in prop::collection::vec(any::<u8>(), 0..64)) {
        for tag in 1..=4 {
            for field in wrong_outer_fields(tag, value, &data) {
                let mut bytes = vec![8, 1, 18, 3, 10, 1, b'x', 32, 7];
                bytes.extend(field);
                bytes.extend([24, 1]);
                let actual = TimeSkippingConfig::decode(bytes.as_slice());
                prop_assert_eq!(actual, Ok(TimeSkippingConfig {
                    enabled: true,
                    fast_forward_config: Some(FastForwardConfig { id: "x".into(), duration: None }),
                    disable_propagation: true,
                    max_session_skip_count: 7,
                }));
            }
        }
    }

    // Feature: v132-gated-surfaces, Property 7: a skipped field cannot clear the ID or interrupt a duration merge.
    #[test]
    fn time_skipping_skips_nested_wire_mismatches(value in any::<u64>()) {
        for tag in 1..=2 {
            for field in wrong_fields(tag, WireType::LengthDelimited, value, &[]) {
                let mut nested = vec![10, 1, b'x', 18, 2, 8, 60];
                nested.extend(field);
                nested.extend([18, 2, 16, 1]);
                let mut bytes = vec![8, 1];
                encoding::bytes::encode(2, &nested, &mut bytes);
                bytes.extend([24, 1]);
                prop_assert_eq!(TimeSkippingConfig::decode(bytes.as_slice()), Ok(TimeSkippingConfig {
                    enabled: true,
                    fast_forward_config: Some(FastForwardConfig {
                        id: "x".into(),
                        duration: Some(prost_types::Duration { seconds: 60, nanos: 1 }),
                    }),
                    disable_propagation: true,
                    max_session_skip_count: 0,
                }));
            }
        }
    }

    // Feature: v132-gated-surfaces, Property 7: no partial field is accepted, including skipped fields.
    #[test]
    fn time_skipping_rejects_truncation(field in valid_field(), value in any::<u64>(), data in prop::collection::vec(any::<u8>(), 0..64)) {
        for field in (1..=4).flat_map(|tag| wrong_outer_fields(tag, value, &data)).chain([field]) {
            for end in 1..field.len() {
                prop_assert!(TimeSkippingConfig::decode(&field[..end]).is_err());
            }
        }
    }
}
