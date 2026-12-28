//! Pin released client layouts and the descriptor the custom decoder implements.

use prost::Message;
use prost_types::{
    FileDescriptorSet,
    field_descriptor_proto::{Label, Type},
};
use tokeira_proto::{
    common::{FastForwardConfig, TimeSkippingConfig},
    public::FILE_DESCRIPTOR_SET,
};

#[test]
fn time_skipping_v1628_propagation_and_bounds() {
    for bound in [0x22, 0x2a, 0x32] {
        let bytes = [0x08, 1, 0x10, 1, bound, 2, 0x08, 60];
        assert_eq!(
            TimeSkippingConfig::decode(bytes.as_slice()).unwrap(),
            TimeSkippingConfig {
                enabled: true,
                ..Default::default()
            }
        );
    }
}

#[test]
fn time_skipping_v16212_duration_bounds() {
    for bound in [0x22, 0x2a] {
        let bytes = [bound, 2, 0x08, 60];
        assert_eq!(
            TimeSkippingConfig::decode(bytes.as_slice()).unwrap(),
            TimeSkippingConfig::default()
        );
    }
}

#[test]
fn time_skipping_v1630_fast_forward_duration() {
    let cases: &[&[u8]] = &[
        &[0x12, 2, 8, 1],
        &[0x12, 2, 16, 1],
        &[0x12, 4, 8, 1, 16, 2],
        &[
            0x12, 11, 8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1,
        ],
        &[0x12, 0],
    ];
    for &bytes in cases {
        let actual = TimeSkippingConfig::decode(bytes).unwrap();
        assert_eq!(
            actual,
            TimeSkippingConfig {
                fast_forward_config: Some(FastForwardConfig::default()),
                ..Default::default()
            }
        );
    }
}

#[test]
fn time_skipping_v1630_fast_forward_preserves_propagation() {
    let bytes = [0x12, 4, 8, 1, 16, 2, 0x18, 1];
    assert_eq!(
        TimeSkippingConfig::decode(bytes.as_slice()).unwrap(),
        TimeSkippingConfig {
            fast_forward_config: Some(FastForwardConfig::default()),
            disable_propagation: true,
            ..Default::default()
        }
    );
}

#[test]
fn time_skipping_v1644_nested_propagation_is_unknown() {
    let bytes = [0x12, 5, 0x18, 1, 10, 1, b'x'];
    assert_eq!(
        TimeSkippingConfig::decode(bytes.as_slice()).unwrap(),
        TimeSkippingConfig {
            fast_forward_config: Some(FastForwardConfig {
                id: "x".into(),
                duration: None,
            }),
            ..Default::default()
        }
    );
}

#[test]
fn time_skipping_merges_messages_and_resets_scalars() {
    let bytes = [
        8, 1, 18, 3, 10, 1, b'x', 24, 1, 32, 7, 8, 0, 18, 4, 18, 2, 8, 60, 24, 0, 32, 0,
    ];
    let mut actual = TimeSkippingConfig::decode(bytes.as_slice()).unwrap();
    assert_eq!(
        actual,
        TimeSkippingConfig {
            fast_forward_config: Some(FastForwardConfig {
                id: "x".into(),
                duration: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0
                }),
            }),
            ..Default::default()
        }
    );
    actual.clear();
    assert_eq!(actual, TimeSkippingConfig::default());
}

#[test]
fn time_skipping_rejects_malformed_fields() {
    for field in [
        &[0x80][..],
        &[0x0c],
        &[0x13, 0x1c],
        &[0x22, 0x80],
        &[0x10, 0x80],
        &[0x12, 2, 0x0a, 1],
        &[0x12, 2, 8, 0x80],
        &[0x12, 3, 0x0a, 1, 0xff],
    ] {
        assert!(TimeSkippingConfig::decode(field).is_err());
    }
}

#[test]
fn time_skipping_rejects_mismatched_group_and_overlong_nested_id() {
    for (field, reason) in [
        (&[0x12, 2, 0x0b, 0x14][..], "unexpected end group tag"),
        (&[0x12, 2, 0x0a, 1, 0x18, 1], "delimited length exceeded"),
    ] {
        let error = TimeSkippingConfig::decode(field).unwrap_err();
        assert!(error.to_string().ends_with(reason), "{error}");
    }
}

#[test]
fn time_skipping_fields_match_upstream_descriptor() {
    let descriptors = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).unwrap();
    let fields = |name: &str| {
        let config = descriptors
            .file
            .iter()
            .filter(|file| file.package() == "temporal.api.common.v1")
            .flat_map(|file| &file.message_type)
            .find(|message| message.name() == name)
            .unwrap();
        let mut fields: Vec<_> = config
            .field
            .iter()
            .map(|field| {
                (
                    field.number(),
                    field.name(),
                    field.r#type(),
                    field.type_name(),
                    field.label(),
                )
            })
            .collect();
        fields.sort_unstable_by_key(|field| field.0);
        fields
    };
    assert_eq!(
        fields("TimeSkippingConfig"),
        [
            (1, "enabled", Type::Bool, "", Label::Optional),
            (
                2,
                "fast_forward_config",
                Type::Message,
                ".temporal.api.common.v1.FastForwardConfig",
                Label::Optional
            ),
            (3, "disable_propagation", Type::Bool, "", Label::Optional),
            (
                4,
                "max_session_skip_count",
                Type::Int32,
                "",
                Label::Optional
            ),
        ]
    );
    assert_eq!(
        fields("FastForwardConfig"),
        [
            (1, "id", Type::String, "", Label::Optional),
            (
                2,
                "duration",
                Type::Message,
                ".google.protobuf.Duration",
                Label::Optional
            ),
        ]
    );
}
