//! Optional listener transport adapter for caller-facing Nexus HTTP requests.
//!
//! Tonic serves both HTTP/1.1 and HTTP/2 on the public socket. This tower
//! layer intercepts only the two Nexus route prefixes, bounds and collects their
//! bodies, and delegates all other requests to tonic unchanged. Protocol and
//! authorization decisions remain in `tokeira-edge::nexus_http`.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use http::{HeaderName, HeaderValue, Request, Response, StatusCode, Version};
use http_body_util::{BodyExt as _, Full};
use hyper::ext::ReasonPhrase;
use tokeira_edge::nexus_http::{
    MAX_NEXUS_PAYLOAD_BYTES, NexusHttpHandler, NexusHttpRequest, NexusHttpResponse,
};
use tonic::body::Body;
use tower::{Layer, Service};

/// Tower layer routing caller-facing Nexus HTTP requests to the edge handler.
#[derive(Clone, Debug)]
pub(crate) struct NexusHttpLayer {
    handler: Arc<NexusHttpHandler>,
}

impl NexusHttpLayer {
    /// Construct the layer around a shared edge handler.
    pub(crate) fn new(handler: Arc<NexusHttpHandler>) -> Self {
        Self { handler }
    }
}

impl<S> Layer<S> for NexusHttpLayer {
    type Service = NexusHttpService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        NexusHttpService {
            inner,
            handler: self.handler.clone(),
        }
    }
}

/// Service produced by [`NexusHttpLayer`].
#[derive(Clone, Debug)]
pub(crate) struct NexusHttpService<S> {
    inner: S,
    handler: Arc<NexusHttpHandler>,
}

impl<S> Service<Request<Body>> for NexusHttpService<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if !NexusHttpHandler::recognizes_path(request.uri().path()) {
            return Box::pin(self.inner.call(request));
        }

        let handler = self.handler.clone();
        Box::pin(async move {
            let (parts, mut body) = request.into_parts();
            let mut collected = Vec::new();
            let mut body_too_large = false;
            let mut body_read_failed = false;
            // Frames are read one at a time so the bound applies before a
            // chunk is copied, exactly as the previous body API allowed.
            while let Some(frame) = body.frame().await {
                match frame {
                    Ok(frame) => {
                        let Ok(chunk) = frame.into_data() else {
                            continue;
                        };
                        if collected.len().saturating_add(chunk.len()) > MAX_NEXUS_PAYLOAD_BYTES {
                            body_too_large = true;
                            break;
                        }
                        collected.extend_from_slice(&chunk);
                    }
                    Err(_) => {
                        body_read_failed = true;
                        break;
                    }
                }
            }
            // Capture first values before the text-only view for routing
            // and authorization. Otherwise a second value can displace a
            // non-UTF-8 first one (common/nexus/nexusrpc/api.go:53-62 and
            // common/nexus/payload_serializer.go:92-97 @ v1.32.0).
            let content_headers = tokeira_runtime::nexus_content_headers(&parts.headers);
            let headers = parts
                .headers
                .iter()
                .filter_map(|(name, value)| {
                    std::str::from_utf8(value.as_bytes())
                        .ok()
                        .map(|value| (name.as_str().to_owned(), value.to_owned()))
                })
                .collect();
            let response = handler
                .handle(NexusHttpRequest {
                    method: parts.method.as_str().to_owned(),
                    path: parts.uri.path().to_owned(),
                    query: parts.uri.query().map(str::to_owned),
                    headers,
                    content_headers,
                    body: collected,
                    body_too_large,
                    body_read_failed,
                })
                .await;
            Ok(to_http_response(response, parts.version))
        })
    }
}

/// Hyper keeps only noncanonical HTTP/1 reason phrases, including an
/// explicitly empty one. Keep this transport type out of the runtime.
pub(crate) fn reason_phrase(extensions: &http::Extensions) -> Option<&[u8]> {
    extensions.get::<ReasonPhrase>().map(ReasonPhrase::as_bytes)
}

fn to_http_response(response: NexusHttpResponse, version: Version) -> Response<Body> {
    let mut result = Response::new(Body::new(Full::new(Bytes::from(response.body))));
    *result.status_mut() =
        StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    *result.version_mut() = version;
    // Validate each field separately so a bad name or value cannot
    // turn a success into a 500 (common/nexus/nexusrpc/api.go:65-69
    // @ v1.32.0 and Go 1.26.8 src/net/http/header.go:198-208).
    for (name, value) in response.headers {
        let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
            continue;
        };
        if let Some(value) = response_header_value(version, value) {
            // Header.Set collapses case variants. Metadata arrives in
            // BTreeMap order, so the last spelling wins deterministically.
            // Nexus links still repeat (common/nexus/nexusrpc/api.go:65-69
            // and common/nexus/nexusrpc/server.go:73-83 @ v1.32.0).
            if name.as_str().starts_with("content-") {
                let _ = result.headers_mut().try_insert(name, value);
            } else {
                let _ = result.headers_mut().try_append(name, value);
            }
        }
    }
    result
}

fn response_header_value(version: Version, mut bytes: Vec<u8>) -> Option<HeaderValue> {
    // HTTP/2 checks the original bytes, so even a leading CR invalidates
    // the field (Go 1.26.8 src/net/http/h2_bundle.go:11096-11121).
    if version == Version::HTTP_2 {
        return HeaderValue::from_maybe_shared(Bytes::from(bytes)).ok();
    }
    // Go replaces CR and LF independently and trims only spaces and tabs.
    // trim_ascii would also hide a form feed. Omit values with any remaining
    // invalid controls (including NUL and DEL) because the safe header type
    // cannot represent them (Go 1.26.8 src/net/http/header.go:139,206-208
    // and src/net/textproto/textproto.go:127-135,148-150).
    for byte in &mut bytes {
        if matches!(*byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    let mut value = bytes.as_slice();
    while let [b' ' | b'\t', rest @ ..] = value {
        value = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = value {
        value = rest;
    }
    HeaderValue::from_bytes(value).ok()
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        future::{Ready, ready},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use tokeira_edge::{
        namespace_cache::{InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace},
        nexus_http::{NexusHttpHandler, NexusHttpWaiterRegistry, PermissiveNexusHttpAuthorizer},
    };
    use tokeira_proto::public::temporal::api::{common::v1::Payload, nexus::v1 as nexus};
    use tokeira_runtime::{
        NexusHttpTaskRequestVariant, NexusTaskBroker, NexusTaskRequest,
        nexus::InMemoryNexusEndpointStore,
    };
    use tokeira_types::{DEFAULT_NAMESPACE_ID, TaskQueueName};

    use super::*;

    #[derive(Clone, Debug)]
    struct CountingService {
        calls: Arc<AtomicUsize>,
    }

    impl Service<Request<Body>> for CountingService {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request<Body>) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            ready(Ok(Response::builder()
                .status(204)
                .body(Body::default())
                .expect("static response")))
        }
    }

    async fn test_handler(broker: NexusTaskBroker) -> Arc<NexusHttpHandler> {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .expect("namespace");
        Arc::new(NexusHttpHandler::new(
            namespaces,
            Arc::new(InMemoryNexusEndpointStore::new()),
            broker,
            NexusHttpWaiterRegistry::default(),
            Arc::new(PermissiveNexusHttpAuthorizer),
        ))
    }

    const START: &str = "/namespaces/default/task-queues/queue/nexus-services/service/operation";

    async fn sync_result(version: Version, fields: &[(&str, &[u8])]) -> http::HeaderMap {
        let broker = NexusTaskBroker::default();
        let handler = test_handler(broker.clone()).await;
        let mut service = NexusHttpLayer::new(handler.clone()).layer(CountingService {
            calls: Arc::default(),
        });
        let request = Request::builder()
            .version(version)
            .method("POST")
            .uri(START)
            .body(Body::default())
            .unwrap();
        let mut response = service.call(request);
        let task = tokio::select! {
            result = &mut response => panic!("unexpected response {result:?}"),
            task = broker.poll(DEFAULT_NAMESPACE_ID, TaskQueueName("queue".into()), std::time::Duration::from_secs(5)) => task.unwrap(),
        };
        let mut payload = Payload {
            metadata: [
                ("encoding".into(), b"unknown/nexus-content".to_vec()),
                ("language".into(), b"fr".to_vec()),
                ("length".into(), b"700".to_vec()),
                ("Length".into(), b"800".to_vec()),
            ]
            .into(),
            data: b"data".to_vec(),
            ..Default::default()
        };
        for &(name, value) in fields {
            payload.metadata.insert(name.into(), value.to_vec());
        }
        let sync = nexus::start_operation_response::Sync {
            payload: Some(payload),
            links: Vec::new(),
        };
        let start = nexus::StartOperationResponse {
            variant: Some(nexus::start_operation_response::Variant::SyncSuccess(sync)),
        };
        let reply = nexus::Response {
            variant: Some(nexus::response::Variant::StartOperation(start)),
        };
        assert!(
            handler
                .complete_http_task_for_test(&task.token.task_id, reply)
                .await
        );
        let (parts, body) = response.await.unwrap().into_parts();
        assert_eq!(parts.status, 200);
        assert_eq!(parts.version, version);
        assert_eq!(body.collect().await.unwrap().to_bytes(), &b"data"[..]);
        assert_eq!(parts.headers["content-language"], "fr");
        assert_eq!(parts.headers.get_all("content-length").iter().count(), 1);
        assert_eq!(parts.headers["content-length"], "4");
        assert!(!parts.headers.contains_key("content-encoding"));
        parts.headers
    }

    #[tokio::test]
    async fn synchronous_results_replace_content_fields_case_insensitively() {
        for version in [Version::HTTP_11, Version::HTTP_2] {
            let fields = sync_result(
                version,
                &[
                    ("type", b"a"),
                    ("Type", b"b"),
                    ("X-Foo", b"1"),
                    ("x-foo", b"2"),
                ],
            )
            .await;
            for (name, expected) in [("content-type", "a"), ("content-x-foo", "2")] {
                assert_eq!(fields.get_all(name).iter().count(), 1);
                assert_eq!(fields[name], expected);
            }
        }
    }

    #[tokio::test]
    async fn synchronous_results_keep_high_bytes_and_tabs_on_both_http_versions() {
        let high: Vec<u8> = (0x80..=0xff).collect();
        for version in [Version::HTTP_11, Version::HTTP_2] {
            let fields = sync_result(version, &[("type", &high), ("custom", b"a\tb")]).await;
            assert_eq!(fields["content-type"].as_bytes(), high);
            assert_eq!(fields["content-custom"].as_bytes(), b"a\tb");
        }
    }

    #[tokio::test]
    async fn synchronous_results_handle_invalid_fields_by_request_version() {
        for version in [Version::HTTP_11, Version::HTTP_2] {
            let fields = sync_result(
                version,
                &[
                    ("bad name", b"ignored"),
                    ("nul", b"a\0b"),
                    ("del", b"a\x7fb"),
                    ("control", b"\x0ca"),
                    ("lines", b"\r\t a\r\nb\rc\nd \t\n"),
                    ("text", "été\nchaud".as_bytes()),
                    ("spaces", b" \tx\t "),
                ],
            )
            .await;
            for name in ["content-nul", "content-del", "content-control"] {
                assert!(!fields.contains_key(name));
            }
            if version == Version::HTTP_11 {
                assert_eq!(fields.len(), 5);
                assert_eq!(fields["content-lines"], "a  b c d");
                assert_eq!(fields["content-text"].as_bytes(), "été chaud".as_bytes());
                assert_eq!(fields["content-spaces"], "x");
            } else {
                assert_eq!(fields.len(), 3);
                assert!(!fields.contains_key("content-lines"));
                assert!(!fields.contains_key("content-text"));
                assert_eq!(fields["content-spaces"].as_bytes(), b" \tx\t ");
            }
        }
    }

    #[tokio::test]
    async fn listener_preserves_the_first_raw_content_header_and_message_type_bytes() {
        for (field, value, key, expected) in [
            (
                "content-language",
                &b"fr\xff"[..],
                "language",
                &b"fr\xff"[..],
            ),
            (
                "content-type",
                b"application/x-protobuf; message-type=\"a\xff\"",
                "messageType",
                b"a\xff",
            ),
            (
                "content-type",
                b"application/x-protobuf; message-type*0*=utf-8'en'a; message-type*1*=%FF",
                "messageType",
                b"a\xff",
            ),
        ] {
            let broker = NexusTaskBroker::default();
            let mut service =
                NexusHttpLayer::new(test_handler(broker.clone()).await).layer(CountingService {
                    calls: Arc::default(),
                });
            let request = Request::builder()
                .method("POST")
                .uri(START)
                .header(field, value)
                .header(field, "ignored")
                .body(Body::new(Full::new(Bytes::from_static(b"data"))))
                .unwrap();
            let task = tokio::select! {
                response = service.call(request) => panic!("unexpected response {response:?}"),
                task = broker.poll(DEFAULT_NAMESPACE_ID, TaskQueueName("queue".into()), std::time::Duration::from_secs(5)) => task.unwrap(),
            };
            let NexusTaskRequest::Http(request) = task.request else {
                panic!("expected HTTP task")
            };
            let NexusHttpTaskRequestVariant::StartOperation {
                payload: Some(payload),
                ..
            } = request.variant
            else {
                panic!("expected start payload")
            };
            assert_eq!(payload.metadata[key], expected);
            assert_eq!(payload.data, b"data");
        }
    }

    #[tokio::test]
    async fn listener_rejects_malformed_temporal_input_before_dispatch() {
        let broker = NexusTaskBroker::default();
        let mut service =
            NexusHttpLayer::new(test_handler(broker.clone()).await).layer(CountingService {
                calls: Arc::default(),
            });
        let request = Request::builder()
            .method("POST")
            .uri(START)
            .header("content-type", "application/x-temporal-payload")
            .body(Body::new(Full::new(Bytes::from_static(&[0xff]))))
            .unwrap();
        let response = service.call(request).await.unwrap();
        assert_eq!(response.status(), 400);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let failure: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(failure["message"], "invalid input");
        assert_eq!(failure["details"]["type"], "BAD_REQUEST");
        assert!(
            broker
                .poll(
                    DEFAULT_NAMESPACE_ID,
                    TaskQueueName("queue".into()),
                    std::time::Duration::ZERO
                )
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn unrelated_requests_are_delegated_to_the_inner_service() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut service = NexusHttpLayer::new(test_handler(NexusTaskBroker::default()).await)
            .layer(CountingService {
                calls: calls.clone(),
            });
        let request = Request::builder()
            .method("POST")
            .uri("/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo")
            .body(Body::default())
            .expect("request");

        let response = service.call(request).await.expect("infallible");
        assert_eq!(response.status(), 204);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn nexus_requests_are_intercepted_and_bounded_on_the_shared_listener() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut service = NexusHttpLayer::new(test_handler(NexusTaskBroker::default()).await)
            .layer(CountingService {
                calls: calls.clone(),
            });
        let request = Request::builder()
            .method("POST")
            .uri("/namespaces/default/task-queues/queue/nexus-services/service/operation")
            .header("content-type", "application/json")
            .body(Body::new(Full::new(Bytes::from(vec![
                b'a';
                MAX_NEXUS_PAYLOAD_BYTES
                    + 1
            ]))))
            .expect("request");

        let response = service.call(request).await.expect("infallible");
        assert_eq!(response.status(), 400);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
