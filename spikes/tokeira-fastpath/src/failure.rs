//! Server-made failures, encoded in the wire shape v1.31.0 records them in.
//!
//! An activity that times out carries a `temporal.api.failure.v1.Failure` with a
//! `TimeoutFailureInfo`: on the retry bookkeeping of an attempt that will be
//! retried, and on the `ActivityTaskTimedOut` event when retries are over. A
//! Nexus operation that fails without a handler's own failure (an endpoint that
//! does not exist, a call error, a handler error) carries one the server builds
//! too, as does a completion callback for a run that did not succeed. The
//! existing runtime builds all of these from `tokeira-proto`'s generated types
//! (`tokeira-runtime`, `activity_timeout.rs` and `publisher.rs`). The spike does
//! not depend on `tokeira-proto`, so this module encodes the fields those
//! failures use from local message definitions whose tags match the vendored
//! protos (`proto/upstream/temporal/api/failure/v1/message.proto` and
//! `common/v1/message.proto`). A real decoder reads the bytes exactly as it
//! reads the generated types' output.
//!
//! Only the fields these failures set are defined. Payload `external_payloads`
//! (tag 3) is left out: the payloads involved reach the server inline.

use std::collections::BTreeMap;

use prost::Message as _;
use tokeira_types::{Payload, Payloads};

/// The payload encoding of a serialized failure
/// (`tokeira-proto`, `conversions/common.rs`, `failure_to_payload`).
const FAILURE_ENCODING: &str = "temporal/failure+proto";

/// `temporal.api.failure.v1.Failure`, the fields the server's failures set.
///
/// The `failure_info` oneof's arms are plain optional fields: a oneof arm is
/// encoded exactly as an optional field with the same tag, and each builder
/// below sets exactly one.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct WireFailure {
    #[prost(string, tag = "1")]
    message: String,
    #[prost(string, tag = "2")]
    source: String,
    /// An already encoded `Failure`. A nested message and a length-delimited
    /// byte string share one wire encoding, so the cause's bytes are embedded
    /// as they are, without decoding them.
    #[prost(bytes = "vec", optional, tag = "4")]
    cause: Option<Vec<u8>>,
    #[prost(message, optional, tag = "5")]
    application_failure_info: Option<WireApplicationFailureInfo>,
    #[prost(message, optional, tag = "6")]
    timeout_failure_info: Option<WireTimeoutFailureInfo>,
    #[prost(message, optional, tag = "7")]
    canceled_failure_info: Option<WireCanceledFailureInfo>,
    #[prost(message, optional, tag = "8")]
    terminated_failure_info: Option<WireTerminatedFailureInfo>,
    #[prost(message, optional, tag = "13")]
    nexus_operation_execution_failure_info: Option<WireNexusOperationFailureInfo>,
    #[prost(message, optional, tag = "14")]
    nexus_handler_failure_info: Option<WireNexusHandlerFailureInfo>,
}

/// `temporal.api.failure.v1.ApplicationFailureInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct WireApplicationFailureInfo {
    #[prost(string, tag = "1")]
    r#type: String,
    #[prost(bool, tag = "2")]
    non_retryable: bool,
    #[prost(message, optional, tag = "3")]
    details: Option<WirePayloads>,
}

/// `temporal.api.failure.v1.CanceledFailureInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct WireCanceledFailureInfo {
    #[prost(message, optional, tag = "1")]
    details: Option<WirePayloads>,
    #[prost(string, tag = "2")]
    identity: String,
}

/// `temporal.api.failure.v1.TerminatedFailureInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct WireTerminatedFailureInfo {
    #[prost(string, tag = "1")]
    identity: String,
}

/// `temporal.api.failure.v1.NexusOperationFailureInfo`, without the deprecated
/// `operation_id` and the `operation_token` the existing runtime leaves empty.
#[derive(Clone, PartialEq, prost::Message)]
struct WireNexusOperationFailureInfo {
    #[prost(int64, tag = "1")]
    scheduled_event_id: i64,
    #[prost(string, tag = "2")]
    endpoint: String,
    #[prost(string, tag = "3")]
    service: String,
    #[prost(string, tag = "4")]
    operation: String,
}

/// `temporal.api.failure.v1.NexusHandlerFailureInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct WireNexusHandlerFailureInfo {
    #[prost(string, tag = "1")]
    r#type: String,
    /// `NexusHandlerErrorRetryBehavior`; the existing runtime leaves it unset.
    #[prost(int32, tag = "2")]
    retry_behavior: i32,
}

/// `temporal.api.failure.v1.TimeoutFailureInfo`.
#[derive(Clone, PartialEq, prost::Message)]
struct WireTimeoutFailureInfo {
    /// `temporal.api.enums.v1.TimeoutType`; an enum is encoded as an int32.
    #[prost(int32, tag = "1")]
    timeout_type: i32,
    #[prost(message, optional, tag = "2")]
    last_heartbeat_details: Option<WirePayloads>,
}

/// `temporal.api.common.v1.Payloads`.
#[derive(Clone, PartialEq, prost::Message)]
struct WirePayloads {
    #[prost(message, repeated, tag = "1")]
    payloads: Vec<WirePayload>,
}

/// `temporal.api.common.v1.Payload`, without `external_payloads`.
#[derive(Clone, PartialEq, prost::Message)]
struct WirePayload {
    #[prost(btree_map = "string, bytes", tag = "1")]
    metadata: BTreeMap<String, Vec<u8>>,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
}

/// A server-generated timeout failure as a failure payload.
///
/// `source` is `"Server"`, as v1.31.0's `failure.NewTimeoutFailure` sets it
/// (`common/failure/failure.go:36-46 @ v1.31.0`). `cause` is embedded only when
/// it is itself a serialized failure; any other payload cannot be a `Failure`
/// on the wire and is dropped instead of corrupting the message.
pub(crate) fn timeout_failure(
    message: String,
    timeout_type: i32,
    last_heartbeat_details: Option<&Payloads>,
    cause: Option<&Payload>,
) -> Payload {
    let failure = WireFailure {
        message,
        source: "Server".to_owned(),
        cause: cause
            .filter(|cause| {
                cause.metadata.get("encoding").map(String::as_str) == Some(FAILURE_ENCODING)
            })
            .map(|cause| cause.data.clone()),
        timeout_failure_info: Some(WireTimeoutFailureInfo {
            timeout_type,
            last_heartbeat_details: last_heartbeat_details.map(wire_payloads),
        }),
        ..WireFailure::default()
    };
    payload(&failure)
}

/// `failure` as a failure payload (`tokeira-proto`, `failure_to_payload`).
pub(crate) fn payload(failure: &WireFailure) -> Payload {
    Payload {
        data: failure.encode_to_vec(),
        metadata: BTreeMap::from([("encoding".to_owned(), FAILURE_ENCODING.to_owned())]),
        external_payloads: Vec::new(),
    }
}

/// A failure with an `ApplicationFailureInfo` of type `kind`.
pub(crate) fn application(
    message: String,
    kind: &str,
    non_retryable: bool,
    details: Option<&Payloads>,
) -> WireFailure {
    WireFailure {
        message,
        application_failure_info: Some(WireApplicationFailureInfo {
            r#type: kind.to_owned(),
            non_retryable,
            details: details.map(wire_payloads),
        }),
        ..WireFailure::default()
    }
}

/// A Nexus handler error of type `kind` (`BAD_REQUEST`, `INTERNAL`, ...).
pub(crate) fn nexus_handler(
    message: String,
    kind: &str,
    cause: Option<WireFailure>,
) -> WireFailure {
    WireFailure {
        message,
        cause: cause.map(|cause| cause.encode_to_vec()),
        nexus_handler_failure_info: Some(WireNexusHandlerFailureInfo {
            r#type: kind.to_owned(),
            retry_behavior: 0,
        }),
        ..WireFailure::default()
    }
}

/// The failure a Nexus operation fails with: v1.31.0 names the operation on
/// an outer `NexusOperationFailureInfo` and puts what went wrong in its cause
/// (`createNexusOperationFailure`,
/// `components/nexusoperations/executors.go:878-899 @ v1.31.0`).
pub(crate) fn nexus_operation(
    scheduled_event_id: i64,
    endpoint: &str,
    service: &str,
    operation: &str,
    cause: WireFailure,
) -> WireFailure {
    WireFailure {
        message: "nexus operation completed unsuccessfully".to_owned(),
        cause: Some(cause.encode_to_vec()),
        nexus_operation_execution_failure_info: Some(WireNexusOperationFailureInfo {
            scheduled_event_id,
            endpoint: endpoint.to_owned(),
            service: service.to_owned(),
            operation: operation.to_owned(),
        }),
        ..WireFailure::default()
    }
}

/// A failure with a `CanceledFailureInfo` carrying `details`.
pub(crate) fn canceled(message: String, details: Option<&Payloads>) -> WireFailure {
    WireFailure {
        message,
        canceled_failure_info: Some(WireCanceledFailureInfo {
            details: details.map(wire_payloads),
            identity: String::new(),
        }),
        ..WireFailure::default()
    }
}

/// A failure with a `TerminatedFailureInfo`.
pub(crate) fn terminated(message: String) -> WireFailure {
    WireFailure {
        message,
        terminated_failure_info: Some(WireTerminatedFailureInfo {
            identity: String::new(),
        }),
        ..WireFailure::default()
    }
}

/// A failure with an empty `TimeoutFailureInfo`: no timeout type, no details.
pub(crate) fn untyped_timeout(message: String) -> WireFailure {
    WireFailure {
        message,
        timeout_failure_info: Some(WireTimeoutFailureInfo::default()),
        ..WireFailure::default()
    }
}

/// `value` as a JSON string literal, quotes included (RFC 8259 section 7).
pub(crate) fn json_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if u32::from(ch) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(ch))),
            ch => out.push(ch),
        }
    }
    out.push('"');
    out
}

/// Domain payloads in wire form. Domain metadata values are strings; the wire
/// carries them as bytes, as the edge's `payloads_from_domain` converts them.
fn wire_payloads(payloads: &Payloads) -> WirePayloads {
    WirePayloads {
        payloads: payloads
            .0
            .iter()
            .map(|payload| WirePayload {
                metadata: payload
                    .metadata
                    .iter()
                    .map(|(key, value)| (key.clone(), value.as_bytes().to_vec()))
                    .collect(),
                data: payload.data.clone(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(data: &[u8]) -> Payload {
        Payload {
            data: data.to_vec(),
            metadata: BTreeMap::from([("encoding".to_owned(), "binary/plain".to_owned())]),
            external_payloads: Vec::new(),
        }
    }

    #[test]
    fn timeout_failure_round_trips_its_fields() {
        let cause = timeout_failure("first".to_owned(), 1, None, None);
        let details = Payloads(vec![payload(b"progress")]);
        let encoded = timeout_failure("second".to_owned(), 4, Some(&details), Some(&cause));

        assert_eq!(
            encoded.metadata.get("encoding").map(String::as_str),
            Some(FAILURE_ENCODING)
        );
        let decoded = WireFailure::decode(encoded.data.as_slice()).expect("decodes");
        assert_eq!(decoded.message, "second");
        assert_eq!(decoded.source, "Server");
        let info = decoded.timeout_failure_info.expect("timeout info");
        assert_eq!(info.timeout_type, 4);
        let carried = info.last_heartbeat_details.expect("details");
        assert_eq!(carried.payloads.len(), 1);
        assert_eq!(carried.payloads[0].data, b"progress");
        assert_eq!(
            carried.payloads[0]
                .metadata
                .get("encoding")
                .map(Vec::as_slice),
            Some(b"binary/plain".as_slice())
        );
        let cause = WireFailure::decode(decoded.cause.expect("cause").as_slice()).expect("cause");
        assert_eq!(cause.message, "first");
    }

    #[test]
    fn a_nexus_operation_failure_nests_its_cause() {
        let cause = application("boom".to_owned(), "CallError", true, None);
        let encoded = super::payload(&nexus_operation(7, "endpoint", "service", "op", cause));
        let decoded = WireFailure::decode(encoded.data.as_slice()).expect("decodes");
        assert_eq!(decoded.message, "nexus operation completed unsuccessfully");
        let info = decoded
            .nexus_operation_execution_failure_info
            .expect("operation info");
        assert_eq!(
            (info.scheduled_event_id, info.endpoint.as_str()),
            (7, "endpoint")
        );
        let cause = WireFailure::decode(decoded.cause.expect("cause").as_slice()).expect("cause");
        let app = cause.application_failure_info.expect("application info");
        assert_eq!(
            (app.r#type.as_str(), app.non_retryable),
            ("CallError", true)
        );
    }

    #[test]
    fn a_json_string_escapes_what_json_requires() {
        assert_eq!(json_string("a\"b\\c\nd\u{1}"), r#""a\"b\\c\nd\u0001""#);
    }

    #[test]
    fn a_cause_that_is_not_a_failure_is_dropped() {
        let encoded = timeout_failure("timeout".to_owned(), 1, None, Some(&payload(b"x")));
        let decoded = WireFailure::decode(encoded.data.as_slice()).expect("decodes");
        assert_eq!(decoded.cause, None);
    }
}
