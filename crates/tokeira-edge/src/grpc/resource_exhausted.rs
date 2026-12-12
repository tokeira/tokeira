//! Send a resource-exhausted answer's cause and scope as response headers.
//!
//! On every `RESOURCE_EXHAUSTED` error that carries a cause and scope, v1.32.0's
//! frontend adds the response headers `X-Resource-Exhausted-Cause` and
//! `X-Resource-Exhausted-Scope`, each the enum value's name, such as
//! `RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW` and `RESOURCE_EXHAUSTED_SCOPE_NAMESPACE`
//! (`NewFrontendServiceErrorInterceptor`,
//! `common/rpc/interceptor/frontend_service_error.go:15-55`, installed in
//! `service/frontend/fx.go:291 @ v1.32.0`). The interceptor sets them with
//! `grpc.SetHeader`, so grpc-go sends them in a header frame of their own ahead of the
//! trailers that carry the status, and a caller reads them as headers, not trailers
//! (`internal/transport/http2_server.go`, `WriteStatus`, in google.golang.org/grpc
//! v1.83.2). An error without a typed cause, such as a transport's own refusal, gets
//! neither header.
//!
//! The edge puts the two values in the status's metadata
//! (`crate::grpc::errors`), and tonic answers an error with one frame that holds the
//! metadata and the status together, which a caller reads as trailers. This layer
//! splits such an answer: the headers it names go in a header frame, and the status
//! follows in the trailers.
//!
//! Only gRPC calls of the public Temporal API are covered, as in
//! [`crate::grpc::deadline`]. v1.32.0's HTTP API writes only the status for an error
//! (`service/frontend/http_api_server.go:290-317 @ v1.32.0`), and so does Tokeira's.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use http::{HeaderMap, Request, Response, header::HeaderName};
use http_body_util::{BodyExt as _, Empty};
use tonic::body::Body;
use tower::{Layer, Service};

use super::deadline::is_public_grpc_call;

/// The response header that names a resource-exhausted answer's cause.
pub(crate) const CAUSE_HEADER: &str = "x-resource-exhausted-cause";

/// The response header that names a resource-exhausted answer's scope.
pub(crate) const SCOPE_HEADER: &str = "x-resource-exhausted-scope";

/// The headers of a gRPC answer that belong in its trailers.
const STATUS_HEADERS: [&str; 3] = ["grpc-status", "grpc-message", "grpc-status-details-bin"];

/// Adds [`ResourceExhaustedHeaders`] to a server, inside [`super::deadline::CallDeadlineLayer`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ResourceExhaustedHeadersLayer;

impl<S> Layer<S> for ResourceExhaustedHeadersLayer {
    type Service = ResourceExhaustedHeaders<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ResourceExhaustedHeaders { inner }
    }
}

/// Service produced by [`ResourceExhaustedHeadersLayer`]: a public Temporal API
/// answer of one frame that names a resource-exhausted cause is sent as a header frame
/// with the cause and scope, then trailers with the status.
#[derive(Clone, Debug)]
pub struct ResourceExhaustedHeaders<S> {
    inner: S,
}

impl<S> Service<Request<Body>> for ResourceExhaustedHeaders<S>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let covered = is_public_grpc_call(&request);
        let response = self.inner.call(request);
        if !covered {
            return Box::pin(response);
        }
        Box::pin(async move { response.await.map(split_status) })
    }
}

/// `response` with its status moved to trailers when it is a one-frame error that
/// names a resource-exhausted cause; any other response unchanged.
fn split_status(response: Response<Body>) -> Response<Body> {
    // `8` is `RESOURCE_EXHAUSTED`. Another status that happens to carry the
    // metadata, such as an update-with-start's failure that wraps a refused start,
    // is not v1.32.0's `ResourceExhausted` error and gets no headers.
    if !response.headers().contains_key(CAUSE_HEADER)
        || response
            .headers()
            .get("grpc-status")
            .is_none_or(|code| code != "8")
    {
        return response;
    }
    let (mut parts, _) = response.into_parts();
    let mut trailers = HeaderMap::new();
    for name in STATUS_HEADERS {
        let name = HeaderName::from_static(name);
        if let Some(value) = parts.headers.remove(&name) {
            trailers.insert(name, value);
        }
    }
    // A one-frame answer has no body, so an empty one carries the trailers. The
    // identity `map_frame` hides the empty body's exact size: given one, hyper
    // would add `content-length: 0` to the header frame, which grpc-go's
    // `writeHeaderLocked` never sends (`internal/transport/http2_server.go`, in
    // google.golang.org/grpc v1.83.2).
    let body = Empty::<Bytes>::new()
        .with_trailers(std::future::ready(Some(Ok(trailers))))
        .map_frame(|frame| frame);
    Response::from_parts(parts, Body::new(body))
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use tonic::{Code, Status, codegen::Body as _, metadata::MetadataMap};

    use super::*;

    fn grpc_request(path: &str) -> Request<Body> {
        Request::builder()
            .uri(path)
            .header("content-type", "application/grpc")
            .body(Body::empty())
            .expect("request")
    }

    fn answering(
        status: Status,
    ) -> impl Service<
        Request<Body>,
        Response = Response<Body>,
        Error = Infallible,
        Future = impl Future<Output = Result<Response<Body>, Infallible>> + Send + 'static,
    > + Clone {
        tower::service_fn(move |_| {
            let status = status.clone();
            async move { Ok::<_, Infallible>(status.into_http::<Body>()) }
        })
    }

    fn exhausted() -> Status {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            CAUSE_HEADER,
            "RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW".parse().unwrap(),
        );
        metadata.insert(
            SCOPE_HEADER,
            "RESOURCE_EXHAUSTED_SCOPE_NAMESPACE".parse().unwrap(),
        );
        Status::with_metadata(Code::ResourceExhausted, "busy", metadata)
    }

    #[tokio::test]
    async fn cause_and_scope_are_headers_and_the_status_is_in_the_trailers() {
        let mut service = ResourceExhaustedHeadersLayer.layer(answering(exhausted()));
        let response = service
            .call(grpc_request(
                "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution",
            ))
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        assert_eq!(body.size_hint().exact(), None, "no content-length is sent");
        assert_eq!(
            parts.headers[CAUSE_HEADER],
            "RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW"
        );
        assert_eq!(
            parts.headers[SCOPE_HEADER],
            "RESOURCE_EXHAUSTED_SCOPE_NAMESPACE"
        );
        assert!(!parts.headers.contains_key("grpc-status"));
        let trailers = body
            .collect()
            .await
            .unwrap()
            .trailers()
            .cloned()
            .expect("trailers");
        let status = Status::from_header_map(&trailers).expect("status in the trailers");
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "busy");
        assert!(!trailers.contains_key(CAUSE_HEADER));
    }

    #[tokio::test]
    async fn other_answers_and_calls_are_left_alone() {
        let mut other = ResourceExhaustedHeadersLayer
            .layer(answering(Status::resource_exhausted("frame limit")));
        let response = other
            .call(grpc_request(
                "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution",
            ))
            .await
            .unwrap();
        assert!(response.headers().contains_key("grpc-status"));
        assert!(!response.headers().contains_key(CAUSE_HEADER));

        let mut internal = ResourceExhaustedHeadersLayer.layer(answering(exhausted()));
        let response = internal
            .call(grpc_request("/tokeira.Internal/Offer"))
            .await
            .unwrap();
        assert!(response.headers().contains_key("grpc-status"));
        assert!(response.headers().contains_key(CAUSE_HEADER));
    }
}
