//! Bound outgoing gRPC status messages at the transport boundary.
//!
//! Both initial headers and trailing status frames pass here, including errors
//! produced by tonic before a handler is entered. A message over the bound is
//! truncated in `grpc-message` and in the `google.rpc.Status` that
//! `grpc-status-details-bin` carries. `1.32.0` truncates the message of that one
//! status proto, the proto that also carries the details, and keeps its other
//! fields (`common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`),
//! so a client reading the details sees the truncated message too. Details bytes
//! that are not exactly such a status pass through as they are, since rewriting
//! them could drop what they carry. Response data, status codes, the details
//! themselves, and other metadata pass through unchanged.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use http::{HeaderMap, Request, Response};
use http_body_util::BodyExt as _;
use prost::Message as _;
use tokeira_runtime::MAX_SERVICE_ERROR_MESSAGE_BYTES as MAX_MESSAGE_BYTES;
use tonic::{Status, body::Body, server::NamedService};
use tower::Service;

const TRUNCATED_SUFFIX: &str = "... <truncated>";
const DETAILS_HEADER: &str = "grpc-status-details-bin";

/// The `google.rpc.Status` that `grpc-status-details-bin` carries. Each detail is
/// kept as the encoded `google.protobuf.Any` it arrived as: a repeated `bytes`
/// field has the wire form of a repeated message, so re-encoding after a message
/// change leaves every detail byte for byte as it was.
#[derive(Clone, PartialEq, ::prost::Message)]
struct EncodedStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(bytes = "vec", repeated, tag = "3")]
    details: Vec<Vec<u8>>,
}

/// `details` with the message of the status they encode replaced by `message`.
/// `None` when there are no details, or when they are not exactly a status that
/// [`EncodedStatus`] represents; such details pass through untouched.
///
/// Decoding skips every field the mirror does not declare, so bytes of another
/// message can decode as a status and would lose those fields if re-encoded.
/// The details are rewritten only when re-encoding the decoded status gives
/// back the same bytes, which proves they hold nothing else. `1.32.0` changes
/// only the message and keeps every other field
/// (`service_error_interceptor.go:56-61 @ v1.32.0`); passing other bytes through
/// keeps that guarantee for them, at the cost of an untruncated message inside
/// them. Tokeira's own statuses encode `google.rpc.Status` through prost, so
/// they always round-trip. A status forwarded from an execution owner keeps
/// whatever details it arrived with, which is why this is checked rather than
/// assumed.
fn details_with_message(details: &[u8], message: &str) -> Option<Bytes> {
    if details.is_empty() {
        return None;
    }
    let mut status = EncodedStatus::decode(details).ok()?;
    if status.encode_to_vec() != details {
        return None;
    }
    status.message = message.to_owned();
    Some(status.encode_to_vec().into())
}

/// History calls made inside the engine share the gRPC service error bound.
/// Return only a replacement so the common short-message path need not allocate.
pub(crate) fn limited_message(message: &str) -> Option<String> {
    if message.len() <= MAX_MESSAGE_BYTES {
        return None;
    }
    let mut end = MAX_MESSAGE_BYTES - TRUNCATED_SUFFIX.len();
    // Back up only to a code-point boundary, never pad the result to 4000
    // (common/util/strings.go:9-20 and
    // common/rpc/interceptor/service_error_interceptor.go:54-60 @ v1.32.0).
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    Some(format!("{}{}", &message[..end], TRUNCATED_SUFFIX))
}

/// `status` with its message truncated to the bound, and the same message in
/// the status its details encode; `None` when the message is within the bound.
fn limited_status(status: &Status) -> Option<(Status, bool)> {
    let message = limited_message(status.message())?;
    let details = details_with_message(status.details(), &message);
    let rewrote_details = details.is_some();
    let limited = Status::with_details_and_metadata(
        status.code(),
        message,
        details.unwrap_or_else(|| Bytes::copy_from_slice(status.details())),
        status.metadata().clone(),
    );
    Some((limited, rewrote_details))
}

fn limit_headers(headers: &mut HeaderMap) {
    let Some(status) = Status::from_header_map(headers) else {
        return;
    };
    let Some((limited, rewrote_details)) = limited_status(&status) else {
        return;
    };
    let mut encoded = HeaderMap::new();
    if limited.add_header(&mut encoded).is_err() {
        return;
    }
    if let Some(message) = encoded.remove("grpc-message") {
        headers.insert("grpc-message", message);
    }
    // Details that do not decode as a status keep their original header bytes;
    // only details whose embedded message changed are re-sent.
    if rewrote_details && let Some(details) = encoded.remove(DETAILS_HEADER) {
        headers.insert(DETAILS_HEADER, details);
    }
}

/// A transparent service wrapper applying the Temporal status-message bound.
#[derive(Clone, Debug)]
pub struct StatusMessageLimit<S> {
    inner: S,
}

impl<S> StatusMessageLimit<S> {
    /// Wrap a gRPC service without changing its service name or response data.
    pub fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S: NamedService> NamedService for StatusMessageLimit<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<Request<Body>> for StatusMessageLimit<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let response = self.inner.call(request);
        Box::pin(async move {
            let (mut parts, body) = response.await?.into_parts();
            limit_headers(&mut parts.headers);
            let body = body.map_frame(|mut frame| {
                if let Some(trailers) = frame.trailers_mut() {
                    limit_headers(trailers);
                }
                frame
            });
            Ok(Response::from_parts(parts, Body::new(body)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::convert::Infallible;
    use tonic::{Code, metadata::MetadataMap};

    fn embedded(headers: &HeaderMap) -> EncodedStatus {
        EncodedStatus::decode(Status::from_header_map(headers).unwrap().details()).unwrap()
    }

    #[tokio::test]
    async fn service_limits_initial_and_trailing_status_and_its_embedded_message() {
        for trailing in [false, true] {
            let message = "🦀".repeat(1100);
            let details = EncodedStatus {
                code: Code::InvalidArgument as i32,
                message: message.clone(),
                details: vec![b"first-detail".to_vec(), b"second-detail".to_vec()],
            };
            let original = Status::with_details(
                Code::InvalidArgument,
                message,
                details.encode_to_vec().into(),
            );
            let mut headers = HeaderMap::new();
            original.add_header(&mut headers).unwrap();
            let mut service = StatusMessageLimit::new(tower::service_fn(move |_request| {
                let headers = headers.clone();
                async move {
                    let response = if trailing {
                        let body = http_body_util::Empty::<Bytes>::new()
                            .with_trailers(async move { Some(Ok::<_, Infallible>(headers)) });
                        Response::new(Body::new(body))
                    } else {
                        let mut response = Response::new(Body::empty());
                        *response.headers_mut() = headers;
                        response
                    };
                    Ok::<_, Infallible>(response)
                }
            }));
            let response = service.call(Request::new(Body::empty())).await.unwrap();
            let headers = if trailing {
                response
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .trailers()
                    .unwrap()
                    .clone()
            } else {
                response.headers().clone()
            };
            let limited = Status::from_header_map(&headers).unwrap();
            assert!(limited.message().len() <= MAX_MESSAGE_BYTES);
            assert!(limited.message().ends_with(TRUNCATED_SUFFIX));
            assert_eq!(limited.code(), Code::InvalidArgument);
            assert_eq!(
                embedded(&headers),
                EncodedStatus {
                    message: limited.message().to_owned(),
                    ..details
                }
            );
        }
    }

    #[test]
    fn details_that_are_not_a_status_pass_through_untouched() {
        let original = Status::with_details(
            Code::Internal,
            "x".repeat(5000),
            Bytes::from_static(&[0xff]),
        );
        let mut headers = HeaderMap::new();
        original.add_header(&mut headers).unwrap();
        let before = headers.get(DETAILS_HEADER).cloned();
        limit_headers(&mut headers);
        assert!(
            Status::from_header_map(&headers)
                .unwrap()
                .message()
                .ends_with(TRUNCATED_SUFFIX)
        );
        assert_eq!(headers.get(DETAILS_HEADER), before.as_ref());
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct NotAStatus {
        #[prost(int32, tag = "1")]
        attempt: i32,
        #[prost(string, tag = "7")]
        note: String,
    }

    #[test]
    fn parseable_details_that_are_not_a_status_pass_through_untouched() {
        let bytes = NotAStatus {
            attempt: 3,
            note: "kept".to_owned(),
        }
        .encode_to_vec();
        // The bytes decode as a status, so only the round trip tells them apart.
        assert!(EncodedStatus::decode(bytes.as_slice()).is_ok());
        let original = Status::with_details(Code::Internal, "x".repeat(5000), bytes.into());
        let mut headers = HeaderMap::new();
        original.add_header(&mut headers).unwrap();
        let before = headers.get(DETAILS_HEADER).cloned();
        limit_headers(&mut headers);
        let limited = Status::from_header_map(&headers).unwrap();
        assert!(limited.message().ends_with(TRUNCATED_SUFFIX));
        assert_eq!(headers.get(DETAILS_HEADER), before.as_ref());
        assert_eq!(
            NotAStatus::decode(limited.details()).unwrap(),
            NotAStatus {
                attempt: 3,
                note: "kept".to_owned(),
            }
        );
    }

    #[test]
    fn tokeira_statuses_carry_their_truncated_message_in_the_details() {
        let status = crate::grpc::errors::namespace_not_found_status("n".repeat(5000));
        let mut headers = HeaderMap::new();
        status.add_header(&mut headers).unwrap();
        limit_headers(&mut headers);
        let limited = Status::from_header_map(&headers).unwrap();
        assert!(limited.message().ends_with(TRUNCATED_SUFFIX));
        let embedded = embedded(&headers);
        assert_eq!(embedded.message, limited.message());
        assert_eq!(embedded.code, Code::NotFound as i32);
        assert_eq!(embedded.details.len(), 1);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: v132-lifecycle-fidelity, Property 12: status message truncation
        // Compare a code-point model; the embedded status takes the same message and
        // keeps its code and details (common/util/strings.go:9-20;
        // common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0).
        #[test]
        fn status_message_truncation(chars in prop::collection::vec(any::<char>(), 0..2200), code in 0i32..17,
            details in prop::option::of(prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 0..4))) {
            let message: String = chars.into_iter().collect();
            let mut metadata = MetadataMap::new();
            metadata.insert("test-metadata", "preserved".parse().unwrap());
            let carried = details.map(|details| EncodedStatus { code, message: message.clone(), details });
            let encoded = carried.as_ref().map(|status| status.encode_to_vec()).unwrap_or_default();
            let status = Status::with_details_and_metadata(Code::from_i32(code), &message, encoded.into(), metadata.clone());
            let mut headers = HeaderMap::new();
            status.add_header(&mut headers).unwrap();
            let previous_details = headers.get(DETAILS_HEADER).cloned();
            limit_headers(&mut headers);
            let result = Status::from_header_map(&headers).unwrap();
            let expected = if message.len() > 4000 {
                let mut bytes = 0;
                let prefix: String = message.chars().take_while(|ch| {
                    bytes += ch.len_utf8();
                    bytes <= 4000 - "... <truncated>".len()
                }).collect();
                prefix + "... <truncated>"
            } else { message.clone() };
            prop_assert_eq!(result.message(), expected.as_str());
            prop_assert!(result.message().len() <= 4000);
            prop_assert_eq!(result.code(), Code::from_i32(code));
            prop_assert_eq!(result.metadata().get("test-metadata"), metadata.get("test-metadata"));
            match carried {
                None => prop_assert!(headers.get(DETAILS_HEADER).is_none()),
                Some(_) if message.len() <= 4000 => prop_assert_eq!(headers.get(DETAILS_HEADER), previous_details.as_ref()),
                Some(carried) => prop_assert_eq!(embedded(&headers), EncodedStatus { message: expected, ..carried }),
            }
        }
    }
}
