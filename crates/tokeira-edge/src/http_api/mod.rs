//! Temporal HTTP/JSON gateway translation at the compatibility edge.
//!
//! This module owns descriptor-derived route recognition and protobuf/JSON
//! transcoding. Hyper body collection and invocation of the concrete Tonic
//! router remain in `tokeirad`; workflow semantics remain in the existing edge
//! services and authoritative runtime.

mod go_json;
mod json;
mod policy;
mod response;
mod route;
mod timeout;
mod transcode;

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};

pub use json::{JsonRepresentation, decode_json_message, encode_json_message};
pub(crate) use json::{decode_nexus_json, decode_nexus_plain};
pub use policy::{HttpApiMetadata, HttpApiPolicy};
pub use response::{HttpApiRenderedResponse, render_error, render_success};
pub use route::{HttpApiBinding, HttpApiCatalog, HttpApiMatch, HttpVerb, PathCapture};
pub use timeout::{call_timeout, encode_grpc_timeout};
pub use transcode::{HttpApiDispatch, HttpApiTranscoder};

/// Decode one gRPC binary (`-bin`) metadata value: padded when its length is a multiple of
/// four, unpadded otherwise.
///
/// This is gRPC's own rule, and both halves of Temporal v1.31.0's HTTP API apply it:
/// gRPC-Gateway to a `-bin` request header, and grpc-go to the `grpc-status-details-bin`
/// trailer it reads back (`decodeBinHeader`, `runtime/context.go` @ grpc-gateway v2.27.1 and
/// `internal/transport/http_util.go` @ grpc-go v1.79.3, the versions v1.31.0's `go.mod` pins).
/// Tonic writes binary metadata unpadded, so a padded-only decoder refuses every value whose
/// decoded length is not a multiple of three. A value whose padding is partial, such as
/// `YQ=`, is refused, as it is by gRPC.
pub fn decode_binary_metadata(value: &[u8]) -> Result<Vec<u8>, base64::DecodeError> {
    if value.len().is_multiple_of(4) {
        STANDARD.decode(value)
    } else {
        STANDARD_NO_PAD.decode(value)
    }
}

/// Maximum body bytes read by a binding that declares an HTTP body.
///
/// Temporal applies `rpc.MaxHTTPAPIRequestBytes` through `http.MaxBytesReader`
/// (`service/frontend/http_api_server.go @ v1.31.0`). Generated no-body
/// handlers do not read merely to trigger this limit.
pub const MAX_HTTP_API_REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// Failure while constructing or translating the public HTTP API.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum HttpApiError {
    /// The vendored descriptor set or an annotation is internally inconsistent.
    #[error("HTTP API descriptor error: {0}")]
    Descriptor(String),
    /// A caller supplied an invalid path, query, header, or JSON value.
    #[error("invalid HTTP API request: {0}")]
    InvalidRequest(String),
    /// A caller's `Grpc-Timeout` header is not a count and unit; carries the raw value.
    /// The message is gRPC-Gateway's (`annotateContext`, `runtime/context.go` @ v2.27.1).
    #[error("invalid grpc-timeout: {0}")]
    InvalidGrpcTimeout(String),
    /// The existing Tonic service returned an invalid unary gRPC envelope.
    #[error("invalid inner gRPC response: {0}")]
    InvalidGrpcResponse(String),
    /// A payload in a successful response has data its shorthand can't be written
    /// from, such as `json/plain` data that isn't JSON; carries v1.32.0's whole
    /// message for it.
    #[error("{0}")]
    PayloadShorthand(String),
}

impl HttpApiError {
    /// The gRPC code a response that failed to render with this error answers
    /// with. A payload the shorthand can't write answers code 2 (Unknown), as
    /// v1.32.0's error handler gives the plain error its encoder returns
    /// (`errorHandler`, service/frontend/http_api_server.go:287-317 @ v1.32.0;
    /// `serviceerror.ToStatus`); every other failure is Tokeira's own and
    /// answers code 13 (Internal).
    #[must_use]
    pub fn render_code(&self) -> i32 {
        match self {
            Self::PayloadShorthand(_) => 2,
            _ => 13,
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tonic::metadata::BinaryMetadataValue;

    use super::*;

    #[test]
    fn binary_metadata_refuses_what_grpc_refuses() {
        for value in ["Y", "YQ=", "YQ=a", "Y===", "YQ=="] {
            let decoded = decode_binary_metadata(value.as_bytes());
            assert_eq!(decoded.is_ok(), value == "YQ==", "{value}");
        }
    }

    proptest! {
        // A binary value decodes to its bytes whether Tonic wrote it unpadded or a
        // client padded it.
        #[test]
        fn binary_metadata_decodes_tonic_and_padded_encodings(
            bytes in proptest::collection::vec(any::<u8>(), 0..96),
        ) {
            let tonic = BinaryMetadataValue::from_bytes(&bytes);
            prop_assert_eq!(decode_binary_metadata(tonic.as_encoded_bytes()), Ok(bytes.clone()));
            let padded = STANDARD.encode(&bytes);
            prop_assert_eq!(decode_binary_metadata(padded.as_bytes()), Ok(bytes));
        }
    }
}
