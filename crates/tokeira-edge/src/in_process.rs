//! Transport-neutral in-process dispatch for the Temporal gRPC services.
//!
//! The Rust SDK's callback transport exchanges a method name, metadata, and
//! unframed protobuf bytes. Tokeira's generated services still expect normal
//! gRPC HTTP requests, so this module owns the narrow framing bridge and invokes
//! the same tonic router used by the network server. Keeping the bridge at the
//! edge preserves admission, authorization, tracing, and status mapping without
//! coupling the engine to a particular SDK or tonic generation.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};

use bytes::Bytes;
use http::{HeaderMap, Request, Version, header};
use http_body_util::{BodyExt as _, Full};
use tokio::sync::Notify;
use tonic::{Code, Status, body::Body, service::Routes};
use tower::ServiceExt as _;

use crate::grpc::{
    admin_service::AdminServiceGrpc, operator_service::OperatorServiceGrpc,
    workflow_service::WorkflowServiceGrpc,
};

/// One uncompressed unary gRPC call represented at the protobuf boundary.
#[derive(Clone, Debug)]
pub struct InProcessGrpcRequest {
    /// Fully qualified gRPC service name, without a leading slash.
    pub service: String,
    /// RPC method name.
    pub rpc: String,
    /// Request metadata, in the same `http` representation the router reads. A call's
    /// deadline is its `grpc-timeout` entry, as over the network: a task poll without
    /// one is refused with `INVALID_ARGUMENT` "Context timeout is not set.".
    pub headers: HeaderMap,
    /// Unframed protobuf request bytes.
    pub proto: Bytes,
}

/// One successful unary gRPC response represented at the protobuf boundary.
#[derive(Clone, Debug)]
pub struct InProcessGrpcResponse {
    /// Initial and trailing response metadata, excluding transport-owned gRPC fields.
    pub headers: HeaderMap,
    /// Unframed protobuf response bytes.
    pub proto: Vec<u8>,
}

/// Cloneable in-process router over Tokeira's Temporal services.
///
/// ## Execution contract (tokeirad parity)
///
/// Every RPC handler future is polled on the **engine-host runtime** — the
/// Tokio runtime that was current when this service was constructed during
/// embedded engine initialization. This mirrors the listener-backed server,
/// where tonic/hyper poll handler futures on the server's own runtime: any
/// work a handler defers (`tokio::spawn`, timers) inherits the engine's
/// executor lifetime, never the caller's. Without this, an embedded consumer
/// that drives calls from its own short-lived runtime (an SDK worker thread)
/// would silently host engine continuations — e.g. the backoff-delayed
/// activity-retry publish — and kill them at worker shutdown while the engine,
/// and the durable work it owes, live on.
///
/// Cancellation keeps tonic's semantics: dropping a caller's future aborts the
/// spawned handler task at its next await point (the same effect as an h2
/// reset dropping a handler on the network server), releasing long-poll
/// admission permits and other RAII resources promptly.
#[derive(Clone, Debug)]
pub struct InProcessGrpcService {
    /// The assembled router. Cloning it is cheap (the services inside are
    /// shared handles) and each call dispatches through its own clone, so
    /// concurrent long polls never serialize behind one another.
    routes: Routes,
    /// The engine-host runtime handle captured at construction. The embedded
    /// engine does not construct a Tokio runtime of its own — it borrows the
    /// runtime its host initialized it on, and this handle pins all handler
    /// execution to that runtime.
    handler_runtime: tokio::runtime::Handle,
    admission: InProcessAdmission,
}

impl InProcessGrpcService {
    /// Assemble the same Workflow, Operator, and Admin tonic services the network
    /// listener mounts, without constructing or binding a transport.
    ///
    /// Must be called on the engine-host runtime (embedded initialization
    /// already is): the ambient handle is captured here as the executor for
    /// every subsequent RPC handler future, per the execution contract above.
    pub fn new(
        workflow: WorkflowServiceGrpc,
        operator: OperatorServiceGrpc,
        admin: AdminServiceGrpc,
    ) -> Self {
        let routes = Routes::new(workflow.into_service())
            .add_service(operator.into_service())
            .add_service(admin.into_service());
        Self {
            routes,
            handler_runtime: tokio::runtime::Handle::current(),
            admission: InProcessAdmission::new(),
        }
    }

    /// A clone of the assembled Workflow, Operator, and Admin routes.
    ///
    /// The clone dispatches into the same service instances, interceptors, and
    /// status mapping as [`Self::call`]; it is the seam a listener-backed server
    /// uses to serve this engine without constructing a second service graph.
    /// Calls that enter through the clone are not counted by this service's
    /// admission: a network server drains its own handlers through its
    /// transport, exactly as `tokeirad` does.
    pub async fn routes(&self) -> Routes {
        self.routes.clone()
    }

    /// The engine-host runtime every handler future is pinned to.
    ///
    /// A server built from [`Self::routes`] spawns on this handle so its
    /// handlers inherit the engine's executor lifetime, per the execution
    /// contract above, rather than the lifetime of whichever runtime the host
    /// happened to bind the listener from.
    pub fn handler_runtime(&self) -> tokio::runtime::Handle {
        self.handler_runtime.clone()
    }

    /// Synchronously reject every subsequent call while admitted handlers drain.
    ///
    /// This operation is safe from [`Drop`]: it performs no I/O, takes no async
    /// lock, and wakes a pending drain immediately when there are no handlers.
    pub fn begin_shutdown(&self) {
        self.admission.begin_shutdown();
    }

    /// Whether a call that comes now is still admitted: not once
    /// [`Self::begin_shutdown`] has run.
    pub fn admits_calls(&self) -> bool {
        self.admission.inner.accepting.load(Ordering::Acquire)
    }

    /// Await every previously admitted handler within the caller's absolute deadline.
    pub async fn drain(&self, deadline: Instant) -> Result<(), InProcessDrainError> {
        self.admission.drain(deadline).await
    }

    /// Return the current admitted-handler count for bounded diagnostics.
    pub fn in_flight_calls(&self) -> usize {
        self.admission.in_flight()
    }

    /// Dispatch one uncompressed unary call through the assembled tonic router.
    ///
    /// The returned [`Status`] is the edge adapter's original gRPC code, message,
    /// details, and metadata. The handler runs as a task on the engine-host
    /// runtime; the caller's future only awaits (and on drop, aborts) it.
    pub async fn call(
        &self,
        request: InProcessGrpcRequest,
    ) -> Result<InProcessGrpcResponse, Status> {
        self.call_until(request, std::future::pending()).await
    }

    /// Dispatch as [`Self::call`] does, and drop the call once `shut_down`
    /// completes, for an engine that ends.
    ///
    /// The caller then gets `UNAVAILABLE`, unless its handler had finished: a
    /// drain that waited for that handler has ended by then, and the caller of a
    /// call that was carried out must learn so.
    pub async fn call_until(
        &self,
        request: InProcessGrpcRequest,
        shut_down: impl Future<Output = ()>,
    ) -> Result<InProcessGrpcResponse, Status> {
        validate_method_name(&request.service, "service")?;
        validate_method_name(&request.rpc, "rpc")?;
        let admission = self.admission.admit().map_err(|()| {
            Status::unavailable("embedded Tokeira engine is not admitting new calls")
        })?;

        let path = format!("/{}/{}", request.service, request.rpc);
        let mut frame = Vec::with_capacity(request.proto.len() + 5);
        frame.push(0);
        let length = u32::try_from(request.proto.len()).map_err(|_| {
            Status::resource_exhausted("gRPC request exceeds the unary frame limit")
        })?;
        frame.extend_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(&request.proto);

        let mut grpc_request = Request::builder()
            .method("POST")
            .uri(path)
            .version(Version::HTTP_2)
            .body(Body::new(Full::new(Bytes::from(frame))))
            .map_err(|error| Status::invalid_argument(format!("invalid gRPC method: {error}")))?;
        for (name, value) in &request.headers {
            grpc_request
                .headers_mut()
                .append(name.clone(), value.clone());
        }
        // The SDK callback boundary explicitly does not support compression. Force
        // identity after the caller's metadata so a caller cannot accidentally make
        // the generated server return a compressed frame the callback cannot decode.
        grpc_request.headers_mut().insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/grpc"),
        );
        grpc_request
            .headers_mut()
            .insert(header::TE, header::HeaderValue::from_static("trailers"));
        grpc_request.headers_mut().remove("grpc-encoding");
        grpc_request.headers_mut().remove("grpc-accept-encoding");

        let routes = self.routes.clone();
        // Poll the handler on the engine-host runtime, never inline on the
        // caller's executor (see the struct-level execution contract). The
        // guard aborts the handler when the caller's future is dropped, so a
        // cancelled callback or long-poll releases its admission permit and
        // other RAII state exactly as an h2 reset does on the network server.
        let mut handler = AbortOnDropHandler::new(self.handler_runtime.spawn(async move {
            // The guard deliberately lives inside the spawned handler. Caller
            // cancellation aborts this task and drops the guard before the
            // join reports completion, matching transport-level handler drain.
            let _admission = admission;
            let response = routes.oneshot(grpc_request).await.map_err(|error| {
                Status::internal(format!("in-process gRPC dispatch failed: {error}"))
            })?;
            let (parts, body) = response.into_parts();
            let collected = body.collect().await.map_err(|error| {
                Status::internal(format!("failed reading in-process gRPC response: {error}"))
            })?;
            let trailers = collected.trailers().cloned().unwrap_or_default();
            let framed = collected.to_bytes();

            // A gRPC status arrives in the trailers of a normal reply and in the
            // headers of a trailers-only reply; reading both catches either.
            let mut status_headers = parts.headers.clone();
            for (name, value) in &trailers {
                status_headers.append(name, value.clone());
            }
            if let Some(status) = Status::from_header_map(&status_headers)
                && status.code() != Code::Ok
            {
                return Err(status);
            }

            let proto = parse_unary_frame(&framed)?;
            let mut headers = HeaderMap::new();
            copy_response_headers(&parts.headers, &mut headers);
            copy_response_headers(&trailers, &mut headers);
            Ok(InProcessGrpcResponse { headers, proto })
        }));
        let ended = tokio::select! {
            biased;
            ended = &mut handler => ended,
            () = shut_down => {
                // The task may have finished without this future knowing yet.
                // Only its own end tells whether it was in time.
                handler.abort();
                match handler.await {
                    Err(join_error) if join_error.is_cancelled() => {
                        return Err(Status::unavailable("embedded Tokeira engine is shut down"));
                    }
                    ended => ended,
                }
            }
        };
        match ended {
            Ok(result) => result,
            // The handler task ended without producing a result. A panic maps
            // to the same INTERNAL a network server would surface; a
            // cancellation here means the engine-host runtime itself shut down
            // under the call (the caller-side drop path never reaches this
            // arm — dropping the guard abandons the join).
            Err(join_error) if join_error.is_panic() => Err(Status::internal(
                "in-process gRPC handler panicked".to_owned(),
            )),
            Err(_) => Err(Status::unavailable(
                "engine-host runtime shut down before the in-process gRPC call completed"
                    .to_owned(),
            )),
        }
    }
}

/// Failure to drain admitted in-process handlers by the shutdown deadline.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum InProcessDrainError {
    /// At least one admitted handler remained live at the absolute deadline.
    #[error("timed out draining {in_flight} in-process gRPC handlers")]
    DeadlineExceeded {
        /// Handler count observed when the deadline elapsed.
        in_flight: usize,
    },
}

#[derive(Clone, Debug)]
struct InProcessAdmission {
    inner: Arc<InProcessAdmissionInner>,
}

#[derive(Debug)]
struct InProcessAdmissionInner {
    accepting: AtomicBool,
    in_flight: AtomicUsize,
    drained: Notify,
}

impl InProcessAdmission {
    fn new() -> Self {
        Self {
            inner: Arc::new(InProcessAdmissionInner {
                accepting: AtomicBool::new(true),
                in_flight: AtomicUsize::new(0),
                drained: Notify::new(),
            }),
        }
    }

    fn admit(&self) -> Result<InProcessAdmissionGuard, ()> {
        if !self.inner.accepting.load(Ordering::Acquire) {
            return Err(());
        }
        self.inner.in_flight.fetch_add(1, Ordering::AcqRel);
        // The recheck closes the admit-vs-shutdown race: either shutdown sees
        // this count, or the losing caller decrements before returning.
        if !self.inner.accepting.load(Ordering::Acquire) {
            release_admission(&self.inner);
            return Err(());
        }
        Ok(InProcessAdmissionGuard {
            inner: Arc::clone(&self.inner),
        })
    }

    fn begin_shutdown(&self) {
        self.inner.accepting.store(false, Ordering::Release);
        if self.in_flight() == 0 {
            self.inner.drained.notify_waiters();
        }
    }

    async fn drain(&self, deadline: Instant) -> Result<(), InProcessDrainError> {
        loop {
            let notified = self.inner.drained.notified();
            if self.in_flight() == 0 {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline
                || tokio::time::timeout(deadline.saturating_duration_since(now), notified)
                    .await
                    .is_err()
            {
                return Err(InProcessDrainError::DeadlineExceeded {
                    in_flight: self.in_flight(),
                });
            }
        }
    }

    fn in_flight(&self) -> usize {
        self.inner.in_flight.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
struct InProcessAdmissionGuard {
    inner: Arc<InProcessAdmissionInner>,
}

impl Drop for InProcessAdmissionGuard {
    fn drop(&mut self) {
        release_admission(&self.inner);
    }
}

fn release_admission(inner: &InProcessAdmissionInner) {
    if inner.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
        inner.drained.notify_waiters();
    }
}

/// Join handle wrapper that aborts the handler task when dropped before
/// completion.
///
/// Polling forwards to the join handle; once the task's result is observed the
/// guard is disarmed, so a completed call's drop aborts nothing. Dropping the
/// guard while the task is still running aborts it at its next await point —
/// the in-process equivalent of a network reset cancelling a server-side
/// handler — which runs destructors and releases RAII admission state.
struct AbortOnDropHandler<T> {
    handle: Option<tokio::task::JoinHandle<T>>,
}

impl<T> AbortOnDropHandler<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    /// End the task at its next await point. Polling this still tells how it ended.
    fn abort(&self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}

impl<T> std::future::Future for AbortOnDropHandler<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let handle = self
            .handle
            .as_mut()
            .expect("AbortOnDropHandler polled after completion");
        match std::pin::Pin::new(handle).poll(cx) {
            std::task::Poll::Ready(output) => {
                // Disarm: the task is finished; drop must not abort.
                self.handle = None;
                std::task::Poll::Ready(output)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl<T> Drop for AbortOnDropHandler<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

fn validate_method_name(value: &str, field: &str) -> Result<(), Status> {
    if value.is_empty() || value.contains('/') || value.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(Status::invalid_argument(format!(
            "invalid in-process gRPC {field} name"
        )));
    }
    Ok(())
}

/// Append every caller-visible response header: the transport-owned keys
/// (the content type and the three gRPC status fields) are withheld, since
/// the status is delivered through the call's result instead.
fn copy_response_headers(source: &HeaderMap, target: &mut HeaderMap) {
    for (name, value) in source {
        if matches!(
            name.as_str(),
            "content-type" | "grpc-status" | "grpc-message" | "grpc-status-details-bin"
        ) {
            continue;
        }
        target.append(name.clone(), value.clone());
    }
}

fn parse_unary_frame(bytes: &[u8]) -> Result<Vec<u8>, Status> {
    if bytes.len() < 5 {
        return Err(Status::internal(
            "gRPC response omitted its unary message frame",
        ));
    }
    if bytes[0] != 0 {
        return Err(Status::internal(
            "compressed in-process gRPC responses are unsupported",
        ));
    }
    let length = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
    if bytes.len() != length + 5 {
        return Err(Status::internal(format!(
            "gRPC unary frame length {length} does not match {} response bytes",
            bytes.len().saturating_sub(5)
        )));
    }
    Ok(bytes[5..].to_vec())
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    #[test]
    fn response_headers_keep_repeated_values_in_order() {
        let mut emitted = HeaderMap::new();
        emitted.append("x-request-id", HeaderValue::from_static("request-1"));
        emitted.append("x-request-id", HeaderValue::from_static("request-2"));

        let mut visible = HeaderMap::new();
        copy_response_headers(&emitted, &mut visible);

        let values = visible
            .get_all("x-request-id")
            .iter()
            .map(|value| value.to_str().expect("test metadata is ASCII"))
            .collect::<Vec<_>>();
        assert_eq!(values, ["request-1", "request-2"]);
    }

    #[test]
    fn response_bridge_removes_transport_owned_headers() {
        let mut emitted = HeaderMap::new();
        emitted.insert(
            "content-type",
            "application/grpc".parse().expect("static value"),
        );
        emitted.insert("grpc-status", "0".parse().expect("static value"));
        emitted.insert("x-engine", "embedded".parse().expect("static value"));

        let mut visible = HeaderMap::new();
        copy_response_headers(&emitted, &mut visible);

        assert_eq!(
            visible.get("x-engine").expect("metadata retained"),
            "embedded"
        );
        assert!(!visible.contains_key("content-type"));
        assert!(!visible.contains_key("grpc-status"));
    }

    #[tokio::test]
    async fn admission_guards_are_cancellation_safe_and_shutdown_is_bounded() {
        let admission = InProcessAdmission::new();
        let first = admission.admit().expect("first call admitted");
        let second = admission.admit().expect("second call admitted");
        admission.begin_shutdown();
        assert!(admission.admit().is_err());
        assert_eq!(admission.in_flight(), 2);

        drop(first);
        let deadline = Instant::now();
        assert_eq!(
            admission.drain(deadline).await,
            Err(InProcessDrainError::DeadlineExceeded { in_flight: 1 })
        );
        drop(second);
        admission
            .drain(Instant::now() + std::time::Duration::from_secs(1))
            .await
            .expect("last cancelled handler released its guard");
    }
}
