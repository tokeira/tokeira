//! Byte fixtures from temporalproto.CustomJSONMarshalOptions in API v1.63.5
//! with Go 1.26.8. Equal round trips alone cannot distinguish decimal ties.

use super::*;

#[test]
fn protobuf_fields_keep_their_declared_types_and_precision() {
    let pool = pool();
    for (name, expected) in [
        (
            "common.v1.RetryPolicy",
            r#"{"backoffCoefficient":2,"maximumAttempts":3}"#,
        ),
        (
            "taskqueue.v1.TaskQueueStats",
            r#"{"tasksAddRate":0.1,"tasksDispatchRate":1}"#,
        ),
        (
            "taskqueue.v1.TaskQueueStats",
            r#"{"approximateBacklogCount":"9007199254740993","approximateBacklogAge":"1.250s","tasksAddRate":0.1,"tasksDispatchRate":1}"#,
        ),
        (
            "taskqueue.v1.TaskQueue",
            r#"{"name":"queue","kind":"TASK_QUEUE_KIND_NORMAL"}"#,
        ),
        ("taskqueue.v1.TaskQueue", r#"{"name":"queue","kind":1234}"#),
        (
            "taskqueue.v1.TaskQueueMetadata",
            r#"{"maxTasksPerSecond":2}"#,
        ),
        (
            "taskqueue.v1.TaskQueueStats",
            r#"{"tasksAddRate":"NaN","tasksDispatchRate":"-Infinity"}"#,
        ),
        (
            "common.v1.RetryPolicy",
            r#"{"backoffCoefficient":"Infinity"}"#,
        ),
    ] {
        let descriptor = pool
            .get_message_by_name(&format!("temporal.api.{name}"))
            .unwrap();
        let message = decode_json_message(descriptor, expected.as_bytes(), false).unwrap();
        assert_eq!(
            encode_json_message(&message, JsonRepresentation::default()).unwrap(),
            expected.as_bytes(),
            "{name}"
        );
    }
}

#[test]
fn protobuf_negative_zero_is_a_populated_field() {
    let pool = pool();
    for (name, tag, bytes, expected) in [
        (
            "common.v1.RetryPolicy",
            0x11,
            (-0.0_f64).to_le_bytes().to_vec(),
            r#"{"backoffCoefficient":-0}"#,
        ),
        (
            "taskqueue.v1.TaskQueueStats",
            0x1d,
            (-0.0_f32).to_le_bytes().to_vec(),
            r#"{"tasksAddRate":-0}"#,
        ),
    ] {
        let descriptor = pool
            .get_message_by_name(&format!("temporal.api.{name}"))
            .unwrap();
        let mut wire = vec![tag];
        wire.extend(bytes);
        let message = DynamicMessage::decode(descriptor, wire.as_slice()).unwrap();
        assert_eq!(
            encode_json_message(&message, JsonRepresentation::default()).unwrap(),
            expected.as_bytes()
        );
    }
}

#[test]
fn status_wraps_a_float_detail_with_its_type_and_shortest_value() {
    let pool = pool();
    let detail = prost_types::Any {
        type_url: "type.googleapis.com/google.protobuf.FloatValue".into(),
        value: 0.1_f32.encode_to_vec(),
    };
    assert_eq!(encode_status(&pool, 3, "", &[detail], JsonRepresentation::default()).unwrap(),
        br#"{"code":3,"details":[{"@type":"type.googleapis.com/google.protobuf.FloatValue","value":0.1}]}"#);
}

#[test]
fn double_value_uses_go_digits_at_ties_and_notation_boundaries() {
    let descriptor = pool()
        .get_message_by_name("google.protobuf.DoubleValue")
        .unwrap();
    for (number, expected) in [
        (-0.0_f64, "-0"),
        (2.0, "2"),
        (0.1, "0.1"),
        (f64::from_bits(0x430c_6bf5_2634_0002), "1000000000000000.2"),
        (f64::from_bits(0x430c_6bf5_2634_0006), "1000000000000000.8"),
        (1e-6_f64.next_down(), "9.999999999999997e-7"),
        (1e-6, "0.000001"),
        (1e-6_f64.next_up(), "0.0000010000000000000002"),
        (1e21_f64.next_down(), "999999999999999900000"),
        (1e21, "1e+21"),
        (1e21_f64.next_up(), "1.0000000000000001e+21"),
        (f64::from_bits(1), "5e-324"),
        (f64::MAX, "1.7976931348623157e+308"),
        (f64::NAN, r#""NaN""#),
        (f64::INFINITY, r#""Infinity""#),
        (f64::NEG_INFINITY, r#""-Infinity""#),
    ] {
        assert_wrapper(&descriptor, ProtoValue::F64(number), expected);
    }
}

#[test]
fn float_value_uses_go_digits_at_ties_and_notation_boundaries() {
    let descriptor = pool()
        .get_message_by_name("google.protobuf.FloatValue")
        .unwrap();
    for (number, expected) in [
        (-0.0_f32, "-0"),
        (2.0, "2"),
        (0.1, "0.1"),
        (f32::from_bits(0x4980_0002), "1048576.2"),
        (f32::from_bits(0x4980_0006), "1048576.8"),
        (1e-6_f32.next_down(), "9.999999e-7"),
        (1e-6, "0.000001"),
        (1e-6_f32.next_up(), "0.0000010000001"),
        (1e21_f32.next_down(), "999999950000000000000"),
        (1e21, "1e+21"),
        (1e21_f32.next_up(), "1.0000001e+21"),
        (f32::from_bits(1), "1e-45"),
        (f32::MAX, "3.4028235e+38"),
        (f32::NAN, r#""NaN""#),
        (f32::INFINITY, r#""Infinity""#),
        (f32::NEG_INFINITY, r#""-Infinity""#),
    ] {
        assert_wrapper(&descriptor, ProtoValue::F32(number), expected);
    }
}

fn assert_wrapper(descriptor: &MessageDescriptor, number: ProtoValue, expected: &str) {
    let mut wrapper = DynamicMessage::new(descriptor.clone());
    wrapper.set_field_by_name("value", number);
    let bytes = encode_json_message(&wrapper, JsonRepresentation::default()).unwrap();
    assert_eq!(std::str::from_utf8(&bytes).unwrap(), expected);
}
