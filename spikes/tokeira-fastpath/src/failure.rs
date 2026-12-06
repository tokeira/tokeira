//! Activity timeout failures, encoded in the wire shape v1.31.0 records them in.
//!
//! An activity that times out carries a `temporal.api.failure.v1.Failure` with a
//! `TimeoutFailureInfo`: on the retry bookkeeping of an attempt that will be
//! retried, and on the `ActivityTaskTimedOut` event when retries are over. The
//! existing runtime builds both from `tokeira-proto`'s generated types
//! (`tokeira-runtime`, `activity_timeout.rs`, `timeout_failure_payload` and
//! `terminal_timeout_failure`). The spike does not depend on `tokeira-proto`, so
//! this module encodes the few fields those failures use from local message
//! definitions whose tags match the vendored protos
//! (`proto/upstream/temporal/api/failure/v1/message.proto` and
//! `common/v1/message.proto`). A real decoder reads the bytes exactly as it
//! reads the generated types' output.
//!
//! Only the fields a timeout failure sets are defined. Payload
//! `external_payloads` (tag 3) is left out: heartbeat details reach the server
//! inline.

use std::collections::BTreeMap;

use prost::Message as _;
use tokeira_types::{Payload, Payloads};

/// The payload encoding of a serialized failure
/// (`tokeira-proto`, `conversions/common.rs`, `failure_to_payload`).
const FAILURE_ENCODING: &str = "temporal/failure+proto";

/// `temporal.api.failure.v1.Failure`, the fields a timeout sets.
#[derive(Clone, PartialEq, prost::Message)]
struct WireFailure {
    #[prost(string, tag = "1")]
    message: String,
    #[prost(string, tag = "2")]
    source: String,
    /// An already encoded `Failure`. A nested message and a length-delimited
    /// byte string share one wire encoding, so the cause's bytes are embedded
    /// as they are, without decoding them.
    #[prost(bytes = "vec", optional, tag = "4")]
    cause: Option<Vec<u8>>,
    /// The `failure_info` oneof's `timeout_failure_info` arm. A oneof arm is
    /// encoded exactly as a plain optional field with the same tag.
    #[prost(message, optional, tag = "6")]
    timeout_failure_info: Option<WireTimeoutFailureInfo>,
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
    };
    Payload {
        data: failure.encode_to_vec(),
        metadata: BTreeMap::from([("encoding".to_owned(), FAILURE_ENCODING.to_owned())]),
        external_payloads: Vec::new(),
    }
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
    fn a_cause_that_is_not_a_failure_is_dropped() {
        let encoded = timeout_failure("timeout".to_owned(), 1, None, Some(&payload(b"x")));
        let decoded = WireFailure::decode(encoded.data.as_slice()).expect("decodes");
        assert_eq!(decoded.cause, None);
    }
}
