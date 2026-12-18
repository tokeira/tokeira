//! Answer a public Temporal API call whose deadline passes with a deadline error.
//!
//! A gRPC caller states how long a call may take in the `grpc-timeout` header. When
//! that time runs out before the handler answers, v1.32.0's gRPC server ends the call
//! and the caller's error is `DEADLINE_EXCEEDED` with the message
//! `context deadline exceeded`: that is the status grpc-go writes for a call whose
//! deadline has already passed (`internal/transport/http2_server.go:588-593` in
//! google.golang.org/grpc v1.83.2, the module v1.32.0 builds against), and the status
//! a handler's context error becomes (`status.FromContextError`,
//! `status/status.go:151-157`, same module). Callers tell the two outcomes apart:
//! Temporal's own tests accept a deadline error where they refuse a cancellation
//! (`common.IsContextDeadlineExceededErr`, `common/util.go:324-328 @ v1.32.0`).
//!
//! tonic's server has its own timer for the same header, and when it fires the caller
//! reads `CANCELLED` `Timeout expired`. This layer sits inside that timer and answers
//! first. tonic builds its timer after it has called the service it wraps, and polls
//! that service before its timer, so a timer built in this layer's `call` is never the
//! later of the two and its answer is the one the caller reads. That holds only while
//! this layer is the outermost one a server is given: a layer outside it that defers
//! the call would let tonic's timer be built first.
//!
//! Only unary calls of the public Temporal API (`/temporal.api.…`) over gRPC are
//! covered. Tokeira's node-to-node services keep tonic's answer, because their callers
//! treat a cancelled offer and an expired one differently, and so do gRPC-Web and the
//! HTTP API, whose deadline answers are not gRPC statuses.
//!
//! One difference from v1.32.0 remains. When the deadline passes while a handler runs,
//! grpc-go resets the stream (`http2_server.go:602-609`) and a caller whose own timer
//! has not fired yet reads the reset; Tokeira always sends the status.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use http::{HeaderMap, Request, Response, header::CONTENT_TYPE};
use tonic::{Status, body::Body};
use tower::{Layer, Service};

/// The message of a call that ran out of time: Go's `context.DeadlineExceeded` text,
/// which grpc-go sends as the status message.
pub const DEADLINE_EXCEEDED_MESSAGE: &str = "context deadline exceeded";

/// The path prefix of every public Temporal API method.
const PUBLIC_API_PATH_PREFIX: &str = "/temporal.api.";

/// The time a gRPC caller allows its call, from the `grpc-timeout` header: up to eight
/// digits and one of the units `H`, `M`, `S`, `m`, `u`, `n`. `None` when the header is
/// absent or malformed, which is also when tonic's own timer sets no deadline, so the
/// two timers always agree on whether a call has one.
pub(super) fn grpc_timeout(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get("grpc-timeout")?.to_str().ok()?;
    let (count, unit) = value.split_at(value.len().checked_sub(1)?);
    if count.len() > 8 {
        return None;
    }
    let count: u64 = count.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(count * 60 * 60),
        "M" => Duration::from_secs(count * 60),
        "S" => Duration::from_secs(count),
        "m" => Duration::from_millis(count),
        "u" => Duration::from_micros(count),
        "n" => Duration::from_nanos(count),
        _ => return None,
    })
}

tokio::task_local! {
    static CALL_DEADLINE: tokio::time::Instant;
}

/// Retry delays share the transport's absolute deadline, including time
/// already spent in admission and in earlier attempts.
pub(crate) fn call_deadline() -> Option<tokio::time::Instant> {
    CALL_DEADLINE.try_with(|deadline| *deadline).ok()
}

/// In-process handlers also accept gRPC metadata but can bypass the tower
/// layer. Never restart an existing deadline from the original header.
pub(crate) async fn within_deadline<T>(headers: &HeaderMap, call: impl Future<Output = T>) -> T {
    if call_deadline().is_none()
        && let Some(timeout) = grpc_timeout(headers)
        && let Some(deadline) = tokio::time::Instant::now().checked_add(timeout)
    {
        return CALL_DEADLINE.scope(deadline, call).await;
    }
    call.await
}

/// Whether `request` is a gRPC call of the public Temporal API. gRPC's content type is
/// `application/grpc`, alone or followed by `+` or `;`; gRPC-Web's
/// `application/grpc-web` is a different protocol and is left to its own layer.
pub(crate) fn is_public_grpc_call<B>(request: &Request<B>) -> bool {
    if !request.uri().path().starts_with(PUBLIC_API_PATH_PREFIX) {
        return false;
    }
    request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("application/grpc"))
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('+') || rest.starts_with(';'))
}

/// Adds [`CallDeadline`] to a server. It must be the first layer the server is given,
/// so that it is the outermost: see the module documentation.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallDeadlineLayer;

impl<S> Layer<S> for CallDeadlineLayer {
    type Service = CallDeadline<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CallDeadline { inner }
    }
}

/// Service produced by [`CallDeadlineLayer`]: a public Temporal API call that is
/// still running when its `grpc-timeout` passes is dropped and answered
/// `DEADLINE_EXCEEDED` [`DEADLINE_EXCEEDED_MESSAGE`]. Dropping the handler is what
/// tonic's own timer does; every mutation the handler began is fenced and
/// deduplicated by the runtime.
#[derive(Clone, Debug)]
pub struct CallDeadline<S> {
    inner: S,
}

impl<S> Service<Request<Body>> for CallDeadline<S>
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
        let timeout = is_public_grpc_call(&request)
            .then(|| grpc_timeout(request.headers()))
            .flatten();
        let Some(timeout) = timeout else {
            return Box::pin(self.inner.call(request));
        };
        // Built here, not inside the future: tonic builds its own timer once this
        // call returns, so this deadline is never the later one.
        let expired = tokio::time::sleep(timeout);
        let response = CALL_DEADLINE.scope(expired.deadline(), self.inner.call(request));
        Box::pin(async move {
            tokio::select! {
                // A handler that answers as the deadline passes keeps its answer, as
                // it does under tonic's timer, which polls the handler first.
                biased;
                response = response => response,
                () = expired => Ok(
                    Status::deadline_exceeded(DEADLINE_EXCEEDED_MESSAGE).into_http::<Body>()
                ),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use proptest::prelude::*;
    use tonic::Code;

    use super::*;

    const START: &str = "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution";

    fn request(path: &str, content_type: Option<&str>, timeout: Option<&str>) -> Request<Body> {
        let mut request = Request::builder().uri(path);
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }
        if let Some(timeout) = timeout {
            request = request.header("grpc-timeout", timeout);
        }
        request.body(Body::empty()).unwrap()
    }

    /// A handler that answers `OK` after `delay`.
    fn answering_after(
        delay: Duration,
    ) -> CallDeadline<
        impl Service<
            Request<Body>,
            Response = Response<Body>,
            Error = Infallible,
            Future = impl Future<Output = Result<Response<Body>, Infallible>> + Send + 'static,
        >,
    > {
        CallDeadlineLayer.layer(tower::service_fn(
            move |_request: Request<Body>| async move {
                tokio::time::sleep(delay).await;
                Ok::<_, Infallible>(Status::ok("").into_http::<Body>())
            },
        ))
    }

    async fn status_of(delay: Duration, request: Request<Body>) -> (Status, Duration) {
        let started = tokio::time::Instant::now();
        let response = answering_after(delay).call(request).await.unwrap();
        (
            Status::from_header_map(response.headers()).expect("a gRPC status"),
            started.elapsed(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_still_running_at_its_deadline_answers_deadline_exceeded() {
        for content_type in [
            "application/grpc",
            "application/grpc+proto",
            "application/grpc;charset=utf-8",
        ] {
            let (status, waited) = status_of(
                Duration::from_secs(10),
                request(START, Some(content_type), Some("3S")),
            )
            .await;
            assert_eq!(status.code(), Code::DeadlineExceeded, "{content_type}");
            assert_eq!(status.message(), "context deadline exceeded");
            assert!(status.details().is_empty());
            assert_eq!(waited, Duration::from_secs(3));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_answers_in_time_keeps_its_answer() {
        let (status, waited) = status_of(
            Duration::from_secs(2),
            request(START, Some("application/grpc"), Some("3S")),
        )
        .await;
        assert_eq!(status.code(), Code::Ok);
        assert_eq!(waited, Duration::from_secs(2));
        // An answer ready at the deadline itself is kept too.
        let (status, _) = status_of(
            Duration::from_secs(3),
            request(START, Some("application/grpc"), Some("3S")),
        )
        .await;
        assert_eq!(status.code(), Code::Ok);
    }

    // Calls this layer does not cover run to their own end: no deadline, a
    // malformed one, a node-to-node service, gRPC-Web and plain HTTP.
    #[tokio::test(start_paused = true)]
    async fn other_calls_are_left_alone() {
        let delay = Duration::from_secs(10);
        for request in [
            request(START, Some("application/grpc"), None),
            request(START, Some("application/grpc"), Some("soon")),
            request(START, Some("application/grpc"), Some("123456789S")),
            request(
                "/tokeira.internal.runtime.v1.WorkflowDispatch/Offer",
                Some("application/grpc"),
                Some("3S"),
            ),
            request(START, Some("application/grpc-web"), Some("3S")),
            request(START, Some("application/grpc-web+proto"), Some("3S")),
            request(START, Some("application/json"), Some("3S")),
            request(START, None, Some("3S")),
        ] {
            let (status, waited) = status_of(delay, request).await;
            assert_eq!(status.code(), Code::Ok);
            assert_eq!(waited, delay);
        }
    }

    #[test]
    fn the_timeout_header_is_read_in_grpcs_units() {
        let read = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("grpc-timeout", value.parse().unwrap());
            grpc_timeout(&headers)
        };
        assert_eq!(read("2H"), Some(Duration::from_secs(7200)));
        assert_eq!(read("3M"), Some(Duration::from_secs(180)));
        assert_eq!(read("4S"), Some(Duration::from_secs(4)));
        assert_eq!(read("5m"), Some(Duration::from_millis(5)));
        assert_eq!(read("6u"), Some(Duration::from_micros(6)));
        assert_eq!(read("7n"), Some(Duration::from_nanos(7)));
        assert_eq!(read("0S"), Some(Duration::ZERO));
        assert_eq!(
            read("99999999H"),
            Some(Duration::from_secs(99_999_999 * 3600))
        );
        for malformed in ["", "S", "5", "5s", "-5S", "5.5S", "123456789S", " 5S"] {
            assert_eq!(read(malformed), None, "{malformed:?}");
        }
        assert_eq!(grpc_timeout(&HeaderMap::new()), None);
    }

    proptest! {
        /// Any count of up to eight digits with a unit is a deadline, and the call
        /// is answered `DEADLINE_EXCEEDED` exactly when its handler takes longer.
        #[test]
        fn property_the_deadline_answers_exactly_when_the_handler_is_slower(
            count in 1u64..=99_999_999,
            unit in prop::sample::select(vec![("S", 1_000_000_000u128), ("m", 1_000_000), ("u", 1_000)]),
            slower in any::<bool>(),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            let timeout = Duration::from_nanos(
                u64::try_from(u128::from(count) * unit.1).unwrap_or(u64::MAX),
            );
            let delay = if slower {
                timeout + Duration::from_millis(1)
            } else {
                timeout.saturating_sub(Duration::from_millis(1))
            };
            let header = format!("{count}{}", unit.0);
            let (status, _) = runtime.block_on(status_of(
                delay,
                request(START, Some("application/grpc"), Some(&header)),
            ));
            prop_assert_eq!(
                status.code(),
                if slower { Code::DeadlineExceeded } else { Code::Ok }
            );
        }
    }
}
