//! Dynamic protobuf success and `google.rpc.Status` HTTP rendering.

use super::{
    HttpApiDispatch, HttpApiError, JsonRepresentation, encode_json_message, json::encode_status,
};
use prost::Message as _;
use prost_reflect::{DynamicMessage, MessageDescriptor};

/// Fully rendered HTTP response payload returned to the app transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpApiRenderedResponse {
    /// HTTP status selected by the gRPC-Gateway mapping in Temporal v1.32.0.
    pub status: u16,
    /// Temporal JSON media type selected for this request.
    pub content_type: &'static str,
    /// JSON response bytes.
    pub body: Vec<u8>,
}

/// Decode one unary response. A broken envelope returns a transport error.
/// A JSON encoding failure returns the same HTTP status body as a failed RPC.
pub fn render_success(
    dispatch: &HttpApiDispatch,
    protobuf: &[u8],
) -> Result<HttpApiRenderedResponse, HttpApiError> {
    let message = DynamicMessage::decode(dispatch.output.clone(), protobuf)
        .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))?;
    match encode_json_message(&message, dispatch.representation) {
        Ok(body) => Ok(HttpApiRenderedResponse {
            status: 200,
            content_type: dispatch.representation.content_type(),
            body,
        }),
        Err(error) => render_marshal_error(&dispatch.output, dispatch.representation, &error),
    }
}

// The stage determines the code. Even descriptor and nested Any decode
// errors are plain errors once the unary message has been decoded
// (grpc-gateway v2.29.0 runtime/handler.go:187-196, runtime/errors.go:80-82,
// service/frontend/http_api_server.go:126-127,303-317 @ v1.32.0,
// API v1.63.5 serviceerror/convert.go:45).
pub(super) fn render_marshal_error(
    source: &MessageDescriptor,
    representation: JsonRepresentation,
    error: &HttpApiError,
) -> Result<HttpApiRenderedResponse, HttpApiError> {
    render_error(source, representation, 2, &error.to_string(), None)
}

/// Render one gRPC status, preferring its serialized `google.rpc.Status` envelope.
pub fn render_error(
    descriptor_source: &MessageDescriptor,
    representation: JsonRepresentation,
    code: i32,
    message: &str,
    status_details: Option<&[u8]>,
) -> Result<HttpApiRenderedResponse, HttpApiError> {
    let pool = descriptor_source.parent_pool();
    let status = if let Some(details) = status_details.filter(|details| !details.is_empty()) {
        RpcStatus::decode(details)
            .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))?
    } else {
        RpcStatus {
            code,
            message: message.to_owned(),
            details: Vec::new(),
        }
    };
    let Ok(body) = encode_status(
        pool,
        status.code,
        &status.message,
        &status.details,
        representation,
    ) else {
        // An error encoding the status itself cannot go through the same
        // marshaler again. This fallback also replaces the selected media
        // type (service/frontend/http_api_server.go:303-313 @ v1.32.0).
        return Ok(HttpApiRenderedResponse {
            status: 500,
            content_type: "application/json",
            body: br#"{"code": 13, "message": "failed to marshal error message"}"#.to_vec(),
        });
    };
    Ok(HttpApiRenderedResponse {
        status: grpc_code_to_http(code),
        content_type: representation.content_type(),
        body,
    })
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

fn grpc_code_to_http(code: i32) -> u16 {
    match code {
        0 => 200,
        1 => 499,
        3 | 9 | 11 => 400,
        16 => 401,
        7 => 403,
        5 => 404,
        6 | 10 => 409,
        8 => 429,
        12 => 501,
        14 => 503,
        4 => 504,
        _ => 500,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use prost_reflect::DescriptorPool;
    use serde_json::Value;

    use super::*;

    #[test]
    fn success_marshal_errors_use_unknown_in_the_selected_representation() {
        let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).unwrap();
        let any = |name: &str, value| {
            prost_types::Any {
                type_url: format!("type.googleapis.com/{name}"),
                value,
            }
            .encode_to_vec()
        };
        let nested = (0..101).fold(Vec::new(), |inner, _| any("google.protobuf.Any", inner));
        for (name, wire) in [
            ("Any", any("no.such.Type", vec![])),
            ("Any", any("temporal.api.common.v1.RetryPolicy", vec![0xff])),
            ("Any", nested),
            (
                "Timestamp",
                prost_types::Timestamp {
                    seconds: 253_402_300_800,
                    nanos: 0,
                }
                .encode_to_vec(),
            ),
            (
                "Duration",
                prost_types::Duration {
                    seconds: 315_576_000_001,
                    nanos: 0,
                }
                .encode_to_vec(),
            ),
        ] {
            for pretty in [true, false] {
                let dispatch = HttpApiDispatch {
                    grpc_path: String::new(),
                    protobuf: Vec::new(),
                    output: pool
                        .get_message_by_name(&format!("google.protobuf.{name}"))
                        .unwrap(),
                    representation: JsonRepresentation {
                        pretty,
                        payload_shorthand: true,
                    },
                    namespace: None,
                };
                let answer = render_success(&dispatch, &wire).unwrap();
                assert_eq!(answer.status, 500, "{name}");
                assert_eq!(answer.content_type, dispatch.representation.content_type());
                let body: Value = serde_json::from_slice(&answer.body).unwrap();
                assert_eq!(body["code"], 2);
                assert!(!body["message"].as_str().unwrap().is_empty());
                assert_eq!(answer.body.starts_with(b"{\n  \"code\":"), pretty);
                assert!(matches!(
                    render_success(&dispatch, &[0xff]),
                    Err(HttpApiError::InvalidGrpcResponse(_))
                ));
            }
        }
    }

    #[test]
    fn routing_unimplemented_maps_to_temporal_501_shape() {
        let pool =
            DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).expect("descriptor");
        let source = pool
            .get_message_by_name("temporal.api.workflowservice.v1.GetSystemInfoResponse")
            .expect("response");
        let rendered = render_error(
            &source,
            JsonRepresentation::default(),
            12,
            "Method Not Allowed",
            None,
        )
        .expect("response");
        assert_eq!(rendered.status, 501);
        assert_eq!(
            std::str::from_utf8(&rendered.body).expect("utf8"),
            r#"{"code":12,"message":"Method Not Allowed"}"#
        );
    }

    #[test]
    fn status_details_render_already_started_run_id() {
        let pool =
            DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).expect("descriptor");
        let source = pool
            .get_message_by_name("temporal.api.workflowservice.v1.GetSystemInfoResponse")
            .expect("response");
        let detail_descriptor = pool
            .get_message_by_name(
                "temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure",
            )
            .expect("detail");
        let run_id = detail_descriptor
            .get_field_by_name("run_id")
            .expect("field");
        let mut detail = DynamicMessage::new(detail_descriptor);
        detail.set_field(&run_id, prost_reflect::Value::String("run-123".to_owned()));
        let status = RpcStatus {
            code: 6,
            message: "already started".to_owned(),
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure".to_owned(),
                value: detail.encode_to_vec(),
            }],
        };
        let rendered = render_error(
            &source,
            JsonRepresentation::default(),
            6,
            "already started",
            Some(&status.encode_to_vec()),
        )
        .expect("response");
        let body = serde_json::from_slice::<Value>(&rendered.body).expect("JSON");
        assert_eq!(body["details"][0]["runId"], "run-123");
    }

    #[test]
    fn typed_status_details_use_the_selected_payload_representation() {
        let pool =
            DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).expect("descriptor");
        let descriptor = pool
            .get_message_by_name("temporal.api.errordetails.v1.QueryFailedFailure")
            .unwrap();
        let render = |input: &[u8], payload_shorthand| {
            let detail =
                crate::http_api::decode_json_message(descriptor.clone(), input, false).unwrap();
            let status = RpcStatus {
                code: 3,
                message: "failed".into(),
                details: vec![prost_types::Any {
                    type_url: format!("type.googleapis.com/{}", descriptor.full_name()),
                    value: detail.encode_to_vec(),
                }],
            };
            render_error(
                &descriptor,
                JsonRepresentation {
                    payload_shorthand,
                    pretty: false,
                },
                3,
                "",
                Some(&status.encode_to_vec()),
            )
            .unwrap()
        };
        let detail = br#"{"failure":{"message":"query","encodedAttributes":{"metadata":{"encoding":"anNvbi9wbGFpbg=="},"data":"W10="}}}"#;
        assert_eq!(render(detail, true).body, br#"{"code":3,"message":"failed","details":[{"@type":"type.googleapis.com/temporal.api.errordetails.v1.QueryFailedFailure","failure":{"message":"query","encodedAttributes":null}}]}"#);
        assert!(String::from_utf8(render(detail, false).body).unwrap().contains(r#""encodedAttributes":{"metadata":{"encoding":"anNvbi9wbGFpbg=="},"data":"W10="}"#));
        let invalid = render(
            br#"{"failure":{"encodedAttributes":{"metadata":{"encoding":"anNvbi9wbGFpbg=="}}}}"#,
            true,
        );
        assert_eq!(invalid.status, 500);
        assert_eq!(
            invalid.body,
            br#"{"code": 13, "message": "failed to marshal error message"}"#
        );
    }

    #[test]
    fn status_omits_proto3_defaults() {
        let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).unwrap();
        let source = pool
            .get_message_by_name("temporal.api.common.v1.RetryPolicy")
            .unwrap();
        for (code, message, expected) in [
            (3, "", r#"{"code":3}"#),
            (0, "ok", r#"{"message":"ok"}"#),
            (0, "", "{}"),
        ] {
            let rendered =
                render_error(&source, JsonRepresentation::default(), code, message, None).unwrap();
            assert_eq!(rendered.body, expected.as_bytes());
        }
        assert_eq!(
            encode_status(
                &pool,
                0,
                "",
                &[prost_types::Any::default()],
                JsonRepresentation::default()
            )
            .unwrap(),
            br#"{"details":[{}]}"#
        );
    }

    #[test]
    fn unresolvable_or_undecodable_details_use_the_fixed_internal_error() {
        let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).unwrap();
        let source = pool
            .get_message_by_name("temporal.api.common.v1.RetryPolicy")
            .unwrap();
        for (name, value) in [("no.such.Type", vec![]), (source.full_name(), vec![0xff])] {
            let status = RpcStatus {
                code: 16,
                message: "denied".into(),
                details: vec![prost_types::Any {
                    type_url: format!("type.googleapis.com/{name}"),
                    value,
                }],
            };
            let rendered = render_error(
                &source,
                JsonRepresentation {
                    pretty: true,
                    payload_shorthand: false,
                },
                status.code,
                &status.message,
                Some(&status.encode_to_vec()),
            )
            .unwrap();
            assert_eq!(rendered.status, 500);
            assert_eq!(rendered.content_type, "application/json");
            assert_eq!(
                rendered.body,
                br#"{"code": 13, "message": "failed to marshal error message"}"#
            );
        }
    }

    #[test]
    fn pretty_error_uses_two_spaces_without_a_trailing_newline() {
        let pool =
            DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).expect("descriptor");
        let source = pool
            .get_message_by_name("temporal.api.workflowservice.v1.GetSystemInfoResponse")
            .expect("response");
        let rendered = render_error(
            &source,
            JsonRepresentation {
                payload_shorthand: true,
                pretty: true,
            },
            5,
            "missing",
            None,
        )
        .expect("response");
        assert_eq!(
            rendered.body,
            b"{\n  \"code\": 5,\n  \"message\": \"missing\"\n}"
        );
    }

    proptest! {
        // Feature: edge-http-api-gateway, Property 9
        // Populated status fields survive and default fields are absent.
        #[test]
        fn status_code_and_message_survive_http_mapping(
            code in 0_i32..=16,
            message in "[A-Za-z0-9 _.-]{0,64}",
        ) {
            let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET)
                .expect("descriptor");
            let source = pool
                .get_message_by_name("temporal.api.workflowservice.v1.GetSystemInfoResponse")
                .expect("response");
            let rendered = render_error(
                &source,
                JsonRepresentation::default(),
                code,
                &message,
                None,
            ).expect("response");
            let body = serde_json::from_slice::<Value>(&rendered.body).expect("JSON");
            prop_assert_eq!(body.get("code").cloned(), (code != 0).then(|| Value::from(code)));
            prop_assert_eq!(body.get("message").cloned(), (!message.is_empty()).then(|| Value::from(message.as_str())));
            prop_assert_eq!(rendered.status, grpc_code_to_http(code));
        }
    }
}
