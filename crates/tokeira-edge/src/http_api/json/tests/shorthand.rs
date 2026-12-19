//! HTTP response bytes for payloads that can change shape in shorthand.

use time::OffsetDateTime;
use tokeira_kernel::event::{HistoryEvent, HistoryEventKind};
use tokeira_proto::{
    common::{Payload, Payloads},
    conversions::common::payloads_to_domain,
    history::{History, history_event::Attributes},
};
use tokeira_types::RunKey;
use uuid::Uuid;

use super::*;
use crate::translate::history_serializer::serialize_history;

const COMPACT: JsonRepresentation = JsonRepresentation {
    payload_shorthand: true,
    pretty: false,
};

fn plain(data: &[u8]) -> Payload {
    wire_payload(&[(ENCODING, b"json/plain")], data)
}

fn shorthand(data: &[u8]) -> String {
    String::from_utf8(shorthand_of(PAYLOAD, &plain(data).encode_to_vec()).unwrap()).unwrap()
}

proptest! {
    // Feature: edge-http-api-gateway, Property 5
    // Shortest digits recover the same float bits and only the HTTP view changes.
    #[test]
    fn shorthand_preserves_float_bits_and_wire_data(number in any::<f64>()) {
        prop_assume!(number.is_finite());
        static DESCRIPTOR: OnceLock<MessageDescriptor> = OnceLock::new();
        let descriptor = DESCRIPTOR.get_or_init(|| pool().get_message_by_name(PAYLOAD).unwrap());
        let payload = plain(format!(r#"{{"z":{number:e},"a":[]}}"#).as_bytes());
        let message = DynamicMessage::decode(descriptor.clone(), payload.encode_to_vec().as_slice()).unwrap();
        let written = String::from_utf8(encode_json_message(&message, COMPACT).unwrap()).unwrap();
        let digits = written.strip_prefix(r#"{"a":null,"z":"#).unwrap().strip_suffix('}').unwrap();
        prop_assert_eq!(digits.parse::<f64>().unwrap().to_bits(), number.to_bits());
        prop_assert_eq!(digits.contains('e'), number != 0.0 && !(1e-6..1e21).contains(&number.abs()));
        prop_assert_eq!(message.transcode_to::<Payload>().unwrap(), payload);
    }
}

#[test]
fn empty_arrays_in_data_are_null_but_an_empty_payloads_list_is_an_array() {
    assert_eq!(shorthand(b"[]"), "null");
    assert_eq!(
        shorthand(br#"{"a":[[],{},null]}"#),
        r#"{"a":[null,{},null]}"#
    );
    assert_eq!(shorthand_of(PAYLOADS, &[]).unwrap(), b"[]");
    let list = Payloads {
        payloads: vec![plain(b"[]"), plain(b"[[]]"), plain(b"{}")],
    };
    assert_eq!(
        shorthand_of(PAYLOADS, &list.encode_to_vec()).unwrap(),
        b"[null,[null],{}]"
    );
}

#[test]
fn shorthand_numbers_use_the_shortest_float64_and_go_exponents() {
    for (input, expected) in [
        (
            "[9007199254740993,1.0,1e0,-0,-0.0,-1e-400]",
            "[9007199254740992,1,1,-0,-0,-0]",
        ),
        ("[1e-6,1e-7,-1.2e-9,1e-10]", "[0.000001,1e-7,-1.2e-9,1e-10]"),
        (
            "[1e20,1e21,-1.12e22]",
            "[100000000000000000000,1e+21,-1.12e+22]",
        ),
        (
            "[1e-323,5e-324,1.7976931348623157e308]",
            "[1e-323,5e-324,1.7976931348623157e+308]",
        ),
        (
            "[1000000000000000.25,1000000000000000128]",
            "[1000000000000000.2,1000000000000000100]",
        ),
        (
            "[0.1000000000000000055511151231257827021181583404541015625,1.0000000000000002]",
            "[0.1,1.0000000000000002]",
        ),
    ] {
        assert_eq!(shorthand(input.as_bytes()), expected);
    }
}

#[test]
fn shorthand_strings_replace_each_invalid_byte_and_unpaired_surrogate() {
    assert_eq!(
        shorthand(b"{\"bad\xff\":\"\xe2\x82!\\ud800\\u0061\\udc00\\ud83d\\ude03\",\"escaped\":\"\\\\ud800\"}"),
        r#"{"bad�":"��!�a�😃","escaped":"\\ud800"}"#,
    );
    assert_eq!(shorthand(br#"{"\ud800":1,"\udfff":2}"#), r#"{"�":2}"#);
    assert_eq!(
        shorthand(br#""\"\\\/\b\f\n\r\t\u0001""#),
        r#""\"\\/\b\f\n\r\t\u0001""#
    );
}

#[test]
fn shorthand_nesting_counts_only_payload_data_and_stops_at_ten_thousand() {
    let data = format!("{}1.0{}", r#"{"x":["#.repeat(5_000), "]}".repeat(5_000));
    let list = Payloads {
        payloads: vec![plain(data.as_bytes())],
    };
    let encoded = shorthand_of(PAYLOADS, &list.encode_to_vec()).unwrap();
    assert_eq!(
        encoded,
        format!("[{}]", data.replace("1.0", "1")).as_bytes()
    );
    let too_deep = format!("[{data}]");
    let error = shorthand_of(PAYLOAD, &plain(too_deep.as_bytes()).encode_to_vec()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "MaybeMarshalProtoJSON impl for *common.Payload failed: invalid character '[' exceeded max depth",
    );
}

#[test]
fn nested_map_values_sort_data_and_include_the_protobuf_type_in_key_order() {
    let start = tokeira_proto::workflowservice::StartWorkflowExecutionRequest {
        workflow_id: "wf".into(),
        memo: Some(tokeira_proto::common::Memo {
            fields: [
                ("z".into(), plain(br#"{"z":1.0,"a":[]}"#)),
                ("a".into(), wire_payload(
                    &[(ENCODING, b"json/protobuf"), (MESSAGE_TYPE, b"pkg.Msg")],
                    br#"{"z":{"z":9007199254740993,"a":[]},"_protoMessageType":"old","A":"\ud800"}"#,
                )),
            ].into(),
        }),
        ..Default::default()
    };
    let encoded = shorthand_of(
        "temporal.api.workflowservice.v1.StartWorkflowExecutionRequest",
        &start.encode_to_vec(),
    )
    .unwrap();
    assert_eq!(
        String::from_utf8(encoded).unwrap(),
        r#"{"workflowId":"wf","memo":{"fields":{"a":{"A":"�","_protoMessageType":"pkg.Msg","z":{"a":null,"z":9007199254740992}},"z":{"a":null,"z":1}}}}"#
    );
}

#[test]
fn declaration_order_is_independent_of_field_numbers_and_json_map_order() {
    let descriptor = pool()
        .get_message_by_name("temporal.api.failure.v1.Failure")
        .unwrap();
    let failure = decode_json_message(
        descriptor,
        br#"{"cause":{"message":"inner"},"encodedAttributes":{"z":1.0,"a":[]},"message":"outer"}"#,
        true,
    )
    .unwrap();
    let pretty = JsonRepresentation {
        pretty: true,
        ..COMPACT
    };
    assert_eq!(
        String::from_utf8(encode_json_message(&failure, pretty).unwrap()).unwrap(),
        "{\n  \"message\": \"outer\",\n  \"encodedAttributes\": {\n    \"a\": null,\n    \"z\": 1\n  },\n  \"cause\": {\n    \"message\": \"inner\"\n  }\n}"
    );
    let payload = plain(b"[]");
    let canonical =
        decode_json_message(pool().get_message_by_name(PAYLOAD).unwrap(), b"[]", true).unwrap();
    assert_eq!(canonical.transcode_to::<Payload>().unwrap(), payload);
    assert_eq!(
        encode_json_message(&canonical, JsonRepresentation::default()).unwrap(),
        br#"{"metadata":{"encoding":"anNvbi9wbGFpbg=="},"data":"W10="}"#
    );
}

#[test]
fn numeric_map_keys_sort_by_value() {
    let descriptor = pool()
        .get_message_by_name("temporal.api.workflowservice.v1.DescribeTaskQueueResponse")
        .unwrap();
    let response = decode_json_message(
        descriptor,
        br#"{"statsByPriorityKey":{"10":{},"2":{},"-1":{}}}"#,
        false,
    )
    .unwrap();
    assert_eq!(
        encode_json_message(&response, COMPACT).unwrap(),
        br#"{"statsByPriorityKey":{"-1":{},"2":{},"10":{}}}"#
    );
}

#[test]
fn shorthand_leaves_recorded_data_and_grpc_history_unchanged() {
    let original = Payloads {
        payloads: vec![plain(b"{\"z\":[9007199254740993,[]],\"a\":\"\xff\"}")],
    };
    let event = HistoryEvent {
        event_group_markers: Vec::new(),
        user_metadata: None,
        event_id: 5,
        happened_at: OffsetDateTime::UNIX_EPOCH,
        kind: HistoryEventKind::WorkflowExecutionSignaled {
            signal_name: "signal".into(),
            input: payloads_to_domain(&original),
            header: None,
            links: Vec::new(),
            request_id: "request".into(),
            identity: None,
        },
    };
    let stored = tokeira_storage::codec::encode_history_events(&[event]).unwrap();
    let recorded =
        tokeira_storage::codec::decode_history_events(RunKey(Uuid::from_u128(1)), &stored).unwrap();
    let grpc = serialize_history(&recorded);
    let message = DynamicMessage::decode(
        pool()
            .get_message_by_name("temporal.api.history.v1.History")
            .unwrap(),
        grpc.as_slice(),
    )
    .unwrap();
    let http = String::from_utf8(encode_json_message(&message, COMPACT).unwrap()).unwrap();
    assert!(
        http.contains(r#""input":[{"a":"�","z":[9007199254740992,null]}]"#),
        "{http}"
    );
    assert_eq!(message.encode_to_vec(), grpc);
    assert_eq!(
        tokeira_storage::codec::encode_history_events(&recorded).unwrap(),
        stored
    );
    let history = History::decode(grpc.as_slice()).unwrap();
    let Some(Attributes::WorkflowExecutionSignaledEventAttributes(attributes)) =
        &history.events[0].attributes
    else {
        panic!("expected signal");
    };
    assert_eq!(attributes.input.as_ref(), Some(&original));
}

#[test]
fn response_limit_counts_the_whole_body_and_accepts_an_exact_fit() {
    let descriptor = pool().get_message_by_name(PAYLOADS).unwrap();
    let list = Payloads {
        payloads: vec![plain(br#"["\u0000"]"#), plain(b"[2]")],
    };
    let message = DynamicMessage::decode(descriptor, list.encode_to_vec().as_slice()).unwrap();
    for representation in [
        COMPACT,
        JsonRepresentation {
            pretty: true,
            ..COMPACT
        },
        JsonRepresentation::default(),
    ] {
        let bytes = encode_json_message(&message, representation).unwrap();
        let limit = bytes.len();
        assert_eq!(
            writer::encode_with_limit(&message, representation, limit).unwrap(),
            bytes
        );
        for smaller in 0..limit {
            assert_eq!(
                writer::encode_with_limit(&message, representation, smaller),
                Err(HttpApiError::ResponseTooLarge(smaller))
            );
        }
    }
}

#[test]
fn pretty_response_stops_at_the_limit_before_decoding_the_next_payload() {
    let descriptor = pool().get_message_by_name(PAYLOADS).unwrap();
    let data = format!("{}1{}", "[".repeat(12), "]".repeat(12));
    let list = Payloads {
        payloads: vec![plain(data.as_bytes()), plain(b"!")],
    };
    let message =
        DynamicMessage::decode(descriptor.clone(), list.encode_to_vec().as_slice()).unwrap();
    let pretty = JsonRepresentation {
        pretty: true,
        ..COMPACT
    };
    let error = writer::encode_with_limit(&message, pretty, 128).unwrap_err();
    assert_eq!(error, HttpApiError::ResponseTooLarge(128));
    assert!(matches!(
        writer::encode_with_limit(&message, COMPACT, 128),
        Err(HttpApiError::PayloadShorthand(_))
    ));
    let render = |error| {
        crate::http_api::response::render_marshal_error(&descriptor, pretty, error).unwrap()
    };
    let late_error = writer::encode_with_limit(&message, pretty, 1024).unwrap_err();
    assert!(matches!(late_error, HttpApiError::PayloadShorthand(_)));
    let late = render(&late_error);
    let rendered = render(&error);
    assert_eq!(late.status, rendered.status);
    assert_eq!(late.content_type, rendered.content_type);
    assert!(
        late.body
            .starts_with(b"{\n  \"code\": 2,\n  \"message\": \"MaybeMarshalProtoJSON")
    );
    assert_eq!(rendered.status, 500);
    assert_eq!(rendered.content_type, "application/json+pretty");
    assert_eq!(rendered.body, b"{\n  \"code\": 2,\n  \"message\": \"HTTP JSON response exceeds the limit of 128 bytes\"\n}");
}
