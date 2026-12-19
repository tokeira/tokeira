//! Optional listener transport adapter for Temporal's public HTTP/JSON API.
//!
//! Descriptor and protobuf semantics live in `tokeira-edge::http_api`. This
//! layer owns only body collection and standard unary gRPC framing around
//! the existing inner Tonic router. No loopback socket or second service is
//! created.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use http::{HeaderMap, Method, Request, Response, Version, header};
use http_body_util::{BodyExt as _, Full};
use percent_encoding::percent_decode_str;
use tokeira_edge::{
    http_api::{
        HttpApiCatalog, HttpApiDispatch, HttpApiError, HttpApiPolicy, HttpApiRenderedResponse,
        HttpApiTranscoder, JsonRepresentation, MAX_HTTP_API_REQUEST_BYTES, call_timeout,
        decode_binary_metadata, encode_grpc_timeout, render_error, render_success,
    },
    metrics::record_http_service_request,
};
use tokeira_proto::public::{OPENAPI_V2_JSON, OPENAPI_V3_YAML};
use tonic::{body::Body, transport::server::TcpConnectInfo};
use tower::{Layer, Service};

type HttpApiFuture<E> = Pin<Box<dyn Future<Output = Result<Response<Body>, E>> + Send + 'static>>;

/// Tower layer recognizing annotated HTTP bindings before native Tonic routing.
#[derive(Clone, Debug)]
pub(crate) struct HttpApiLayer {
    catalog: Arc<HttpApiCatalog>,
    policy: Arc<HttpApiPolicy>,
}

impl HttpApiLayer {
    /// Construct a layer from immutable descriptor routes and static policy.
    pub(crate) fn new(catalog: HttpApiCatalog, policy: HttpApiPolicy) -> Self {
        Self {
            catalog: Arc::new(catalog),
            policy: Arc::new(policy),
        }
    }
}

impl<S> Layer<S> for HttpApiLayer {
    type Service = HttpApiService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        HttpApiService {
            inner,
            catalog: self.catalog.clone(),
            policy: self.policy.clone(),
        }
    }
}

/// Service produced by [`HttpApiLayer`].
#[derive(Clone, Debug)]
pub(crate) struct HttpApiService<S> {
    inner: S,
    catalog: Arc<HttpApiCatalog>,
    policy: Arc<HttpApiPolicy>,
}

impl<S> Service<Request<Body>> for HttpApiService<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = HttpApiFuture<Self::Error>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let path = request.uri().path().to_owned();
        // v1.31.0 registers these as GET PathPrefix routes. Its handler passes a
        // content-type argument into the closure but never writes the header, so
        // net/http sniffs both textual documents as `text/plain; charset=utf-8`
        // (service/frontend/openapi_http_handler.go @ v1.31.0).
        if request.method() == Method::GET {
            let document = if path.starts_with("/swagger.json") {
                Some(OPENAPI_V2_JSON)
            } else if path.starts_with("/openapi.yaml") {
                Some(OPENAPI_V3_YAML)
            } else {
                None
            };
            if let Some(document) = document {
                return Box::pin(async move {
                    Ok(response(
                        200,
                        Some("text/plain; charset=utf-8"),
                        document.to_vec(),
                    ))
                });
            }
        }
        // grpc-gateway v2.27.1 allows HTML forms to avoid long GET URLs by
        // routing POST to GET. An explicit override is applied first; without
        // one, GET is tried only after an ordinary POST miss (`runtime/mux.go`).
        let is_form_post = request.method() == Method::POST
            && request
                .headers()
                .get("content-type")
                .is_some_and(|value| value == "application/x-www-form-urlencoded");
        let method_override = is_form_post
            .then(|| {
                request
                    .headers()
                    .get("x-http-method-override")
                    .and_then(|value| value.to_str().ok())
                    .filter(|value| !value.is_empty())
                    .map(str::to_ascii_uppercase)
            })
            .flatten();
        let recognition_method = method_override
            .as_deref()
            .unwrap_or_else(|| request.method().as_str())
            .to_owned();
        let mut form_query = false;
        let matched = match self.catalog.recognize(&recognition_method, &path) {
            Ok(Some(matched)) => matched,
            Ok(None) if is_form_post && method_override.is_none() => {
                match self.catalog.recognize("GET", &path) {
                    Ok(Some(matched)) => {
                        form_query = true;
                        matched
                    }
                    Ok(None) | Err(_) => {
                        return route_miss(self, request, &recognition_method, path);
                    }
                }
            }
            Ok(None) => {
                return route_miss(self, request, &recognition_method, path);
            }
            Err(error) => {
                return Box::pin(async move { Ok(invalid_request_response(&request, error)) });
            }
        };
        if is_form_post && matched.binding.body.is_empty() {
            form_query = true;
        }

        let host = request
            .headers()
            .get("host")
            .and_then(|value| value.to_str().ok())
            .or_else(|| {
                request
                    .uri()
                    .authority()
                    .map(|authority| authority.as_str())
            })
            .unwrap_or_default()
            .to_owned();
        if !self.policy.host_allowed(&host) {
            return Box::pin(async move {
                Ok(response(
                    403,
                    None,
                    br#"{"code": 7, "message": "Host not allowed"}"#.to_vec(),
                ))
            });
        }

        // v1.31.0's gRPC-Gateway reads `Grpc-Timeout` before any other header, so a
        // malformed value is refused ahead of a malformed binary header, and the call's
        // deadline runs from here, before the body is read (`annotateContext`,
        // `runtime/context.go` @ grpc-gateway v2.27.1).
        let timeout = match call_timeout(
            request
                .headers()
                .get("grpc-timeout")
                .map(header::HeaderValue::as_bytes),
        ) {
            Ok(timeout) => timeout,
            Err(error) => {
                let representation = JsonRepresentation::outbound(
                    request
                        .headers()
                        .get("accept")
                        .and_then(|value| value.to_str().ok()),
                    request.uri().query(),
                );
                return Box::pin(async move {
                    Ok(error_response(render_error(
                        &matched.binding.output,
                        representation,
                        3,
                        &error.to_string(),
                        None,
                    )))
                });
            }
        };
        let admitted_at = tokio::time::Instant::now();

        let peer_ip = request
            .extensions()
            .get::<TcpConnectInfo>()
            .and_then(TcpConnectInfo::remote_addr)
            .map(|address| address.ip().to_string());
        let incoming_headers = request
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect::<Vec<_>>();
        let metadata =
            match self
                .policy
                .forward_headers(&incoming_headers, &host, peer_ip.as_deref())
            {
                Ok(metadata) => metadata,
                Err(error) => {
                    return Box::pin(async move { Ok(invalid_request_response(&request, error)) });
                }
            };
        let inbound = JsonRepresentation::inbound(
            request
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
        );
        let outbound = JsonRepresentation::outbound(
            request
                .headers()
                .get("accept")
                .and_then(|value| value.to_str().ok()),
            request.uri().query(),
        );
        let query = request.uri().query().map(ToOwned::to_owned);
        let reads_body = !matched.binding.body.is_empty() || form_query;
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        Box::pin(async move {
            let (mut parts, mut body) = request.into_parts();
            let mut collected = Vec::new();
            if reads_body {
                // Frames are read one at a time so the bound applies before a
                // chunk is copied, exactly as the previous body API allowed.
                while let Some(frame) = body.frame().await {
                    let frame = match frame {
                        Ok(frame) => frame,
                        Err(error) => {
                            return Ok(invalid_request_response_parts(
                                &parts,
                                HttpApiError::InvalidRequest(error.to_string()),
                            ));
                        }
                    };
                    let Ok(chunk) = frame.into_data() else {
                        continue;
                    };
                    if collected.len().saturating_add(chunk.len()) > MAX_HTTP_API_REQUEST_BYTES {
                        return Ok(invalid_request_response_parts(
                            &parts,
                            HttpApiError::InvalidRequest("http: request body too large".to_owned()),
                        ));
                    }
                    collected.extend_from_slice(&chunk);
                }
            }
            let query = if form_query {
                let form = std::str::from_utf8(&collected).unwrap_or_default();
                match query {
                    Some(query) if !query.is_empty() && !form.is_empty() => {
                        Some(format!("{query}&{form}"))
                    }
                    Some(query) if !query.is_empty() => Some(query),
                    _ if !form.is_empty() => Some(form.to_owned()),
                    _ => None,
                }
            } else {
                query
            };
            let dispatch = match HttpApiTranscoder::transcode(
                &matched,
                &collected,
                query.as_deref(),
                inbound,
                outbound,
            ) {
                Ok(dispatch) => dispatch,
                Err(error) => return Ok(invalid_request_response_parts(&parts, error)),
            };
            record_http_service_request(
                &dispatch.grpc_path,
                dispatch.namespace.as_deref().unwrap_or("unknown"),
            );
            let remaining = timeout.map(|timeout| timeout.saturating_sub(admitted_at.elapsed()));
            let grpc_request = synthetic_grpc_request(&mut parts, metadata, &dispatch, remaining);
            let grpc_response = inner.call(grpc_request).await?;
            Ok(render_grpc_response(grpc_response, &dispatch).await)
        })
    }
}

fn route_miss<S>(
    service: &mut HttpApiService<S>,
    request: Request<Body>,
    method: &str,
    path: String,
) -> HttpApiFuture<S::Error>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    match service.catalog.path_exists_for_other_verb(method, &path) {
        Ok(true) => {
            let representation = JsonRepresentation::outbound(
                request
                    .headers()
                    .get("accept")
                    .and_then(|value| value.to_str().ok()),
                request.uri().query(),
            );
            Box::pin(async move {
                Ok(render_edge_error(
                    &request,
                    representation,
                    12,
                    "Method Not Allowed",
                ))
            })
        }
        Ok(false) | Err(_) => Box::pin(service.inner.call(request)),
    }
}

/// The in-process gRPC request for one transcoded HTTP call. `timeout` is what remains of
/// the call's `Grpc-Timeout` deadline, if it set one; the request carries it as gRPC's
/// `grpc-timeout`, which the services read as the caller's deadline.
fn synthetic_grpc_request(
    original: &mut http::request::Parts,
    metadata: Vec<tokeira_edge::http_api::HttpApiMetadata>,
    dispatch: &HttpApiDispatch,
    timeout: Option<std::time::Duration>,
) -> Request<Body> {
    let mut frame = Vec::with_capacity(dispatch.protobuf.len() + 5);
    frame.push(0);
    frame.extend_from_slice(&(dispatch.protobuf.len() as u32).to_be_bytes());
    frame.extend_from_slice(&dispatch.protobuf);
    let mut request = Request::builder()
        .method("POST")
        .uri(&dispatch.grpc_path)
        .version(Version::HTTP_2)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(Body::new(Full::new(Bytes::from(frame))))
        .expect("descriptor-derived gRPC URI and static headers are valid");
    for entry in metadata {
        let Ok(name) = header::HeaderName::from_bytes(entry.name.as_bytes()) else {
            continue;
        };
        let Ok(value) = header::HeaderValue::from_bytes(&entry.value) else {
            continue;
        };
        request.headers_mut().append(name, value);
    }
    if let Some(timeout) = timeout {
        let value = header::HeaderValue::try_from(encode_grpc_timeout(timeout))
            .expect("a gRPC timeout encoding is ASCII digits and a unit");
        request.headers_mut().insert("grpc-timeout", value);
    }
    *request.extensions_mut() = std::mem::take(&mut original.extensions);
    request
}

async fn render_grpc_response(
    response: Response<Body>,
    dispatch: &HttpApiDispatch,
) -> Response<Body> {
    let (parts, body) = response.into_parts();
    let collected = match body.collect().await {
        Ok(collected) => collected,
        Err(error) => {
            return internal_response(dispatch, &format!("failed reading gRPC body: {error}"));
        }
    };
    let trailers = collected.trailers().cloned().unwrap_or_default();
    let data = collected.to_bytes();
    let status = header(&trailers, &parts.headers, "grpc-status")
        .and_then(|value| value.parse::<i32>().ok())
        .unwrap_or(0);
    if status != 0 {
        let encoded_message = header(&trailers, &parts.headers, "grpc-message").unwrap_or_default();
        let message = percent_decode_str(encoded_message)
            .decode_utf8_lossy()
            .into_owned();
        // Tonic writes this trailer unpadded, which `decode_binary_metadata` accepts.
        let details = header(&trailers, &parts.headers, "grpc-status-details-bin")
            .and_then(|value| decode_binary_metadata(value.as_bytes()).ok());
        return match render_error(
            &dispatch.output,
            dispatch.representation,
            status,
            &message,
            details.as_deref(),
        ) {
            Ok(rendered) => rendered_response(rendered),
            Err(error) => internal_response(dispatch, &error.to_string()),
        };
    }
    let protobuf = match parse_unary_frame(&data) {
        Ok(protobuf) => protobuf,
        Err(error) => return internal_response(dispatch, &error.to_string()),
    };
    match render_success(dispatch, protobuf) {
        Ok(rendered) => rendered_response(rendered),
        Err(error) => internal_response(dispatch, &error.to_string()),
    }
}

fn parse_unary_frame(bytes: &[u8]) -> Result<&[u8], HttpApiError> {
    if bytes.len() < 5 {
        return Err(HttpApiError::InvalidGrpcResponse(
            "missing unary message frame".to_owned(),
        ));
    }
    if bytes[0] != 0 {
        return Err(HttpApiError::InvalidGrpcResponse(
            "compressed unary response is unsupported".to_owned(),
        ));
    }
    let length = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
    if bytes.len() != length + 5 {
        return Err(HttpApiError::InvalidGrpcResponse(format!(
            "unary frame length {length} does not match {} body bytes",
            bytes.len().saturating_sub(5)
        )));
    }
    Ok(&bytes[5..])
}

fn header<'a>(trailers: &'a HeaderMap, headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    trailers
        .get(name)
        .or_else(|| headers.get(name))
        .and_then(|value| value.to_str().ok())
}

fn rendered_response(rendered: HttpApiRenderedResponse) -> Response<Body> {
    response(rendered.status, Some(rendered.content_type), rendered.body)
}

fn invalid_request_response(request: &Request<Body>, error: HttpApiError) -> Response<Body> {
    let representation = JsonRepresentation::outbound(
        request
            .headers()
            .get("accept")
            .and_then(|value| value.to_str().ok()),
        request.uri().query(),
    );
    render_edge_error(request, representation, 3, &error.to_string())
}

fn invalid_request_response_parts(
    parts: &http::request::Parts,
    error: HttpApiError,
) -> Response<Body> {
    let representation = JsonRepresentation::outbound(
        parts
            .headers
            .get("accept")
            .and_then(|value| value.to_str().ok()),
        parts.uri.query(),
    );
    let body = if representation.pretty {
        serde_json::to_vec_pretty(&serde_json::json!({"code": 3, "message": error.to_string()}))
    } else {
        serde_json::to_vec(&serde_json::json!({"code": 3, "message": error.to_string()}))
    }
    .expect("static JSON shape");
    response(400, Some(representation.content_type()), body)
}

fn render_edge_error(
    _request: &Request<Body>,
    representation: JsonRepresentation,
    code: i32,
    message: &str,
) -> Response<Body> {
    let body = if representation.pretty {
        serde_json::to_vec_pretty(&serde_json::json!({"code": code, "message": message}))
    } else {
        serde_json::to_vec(&serde_json::json!({"code": code, "message": message}))
    }
    .expect("static JSON shape");
    let status = if code == 12 { 501 } else { 500 };
    response(status, Some(representation.content_type()), body)
}

fn internal_response(dispatch: &HttpApiDispatch, message: &str) -> Response<Body> {
    error_response(render_error(
        &dispatch.output,
        dispatch.representation,
        13,
        message,
        None,
    ))
}

/// A rendered gRPC status, or a fixed internal error when the status could not be rendered.
fn error_response(rendered: Result<HttpApiRenderedResponse, HttpApiError>) -> Response<Body> {
    match rendered {
        Ok(rendered) => rendered_response(rendered),
        Err(_) => response(
            500,
            Some("application/json"),
            br#"{"code":13,"message":"internal HTTP gateway error"}"#.to_vec(),
        ),
    }
}

fn response(status: u16, content_type: Option<&str>, body: Vec<u8>) -> Response<Body> {
    let mut builder = Response::builder().status(status);
    if let Some(content_type) = content_type {
        builder = builder.header("content-type", content_type);
    }
    builder
        .body(Body::new(Full::new(Bytes::from(body))))
        .unwrap_or_else(|_| {
            Response::builder()
                .status(500)
                .body(Body::default())
                .expect("static fallback response")
        })
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        future::{Ready, ready},
        net::SocketAddr,
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use http_body::Frame;
    use http_body_util::StreamBody;
    use hyper::client::conn::http1;
    use hyper_util::rt::TokioIo;
    use proptest::prelude::*;
    use prost::Message as _;
    use tokeira_edge::grpc::status_limit::StatusMessageLimit;
    use tokeira_proto::public::temporal::api::errordetails::v1::WorkflowExecutionAlreadyStartedFailure;
    use tokio_stream::StreamExt as _;

    use super::*;

    #[derive(Clone, Debug)]
    struct Marker;

    #[derive(Clone, Debug, Default)]
    struct MockInner {
        observed: Arc<Mutex<Vec<ObservedCall>>>,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ObservedCall {
        path: String,
        authorization: Vec<Vec<u8>>,
        grpc_timeout: Vec<String>,
        marker: bool,
    }

    impl MockInner {
        fn observations(&self) -> Vec<ObservedCall> {
            self.observed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }
    }

    impl Service<Request<Body>> for MockInner {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Body>) -> Self::Future {
            let authorization = request
                .headers()
                .get_all("authorization")
                .iter()
                .map(|value| value.as_bytes().to_vec())
                .collect();
            let grpc_timeout = request
                .headers()
                .get_all("grpc-timeout")
                .iter()
                .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
                .collect();
            self.observed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(ObservedCall {
                    path: request.uri().path().to_owned(),
                    authorization,
                    grpc_timeout,
                    marker: request.extensions().get::<Marker>().is_some(),
                });
            ready(Ok(Response::builder()
                .status(200)
                .header("content-type", "application/grpc")
                .header("grpc-status", "0")
                .body(Body::new(Full::new(Bytes::from_static(&[0, 0, 0, 0, 0]))))
                .expect("response")))
        }
    }

    #[derive(Clone, Debug, Default)]
    struct PendingInner {
        calls: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    }

    #[derive(Debug)]
    struct PendingResponse {
        dropped: Arc<AtomicBool>,
    }

    impl Future for PendingResponse {
        type Output = Result<Response<Body>, Infallible>;

        fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Pending
        }
    }

    impl Drop for PendingResponse {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl Service<Request<Body>> for PendingInner {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = PendingResponse;

        fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request<Body>) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            PendingResponse {
                dropped: self.dropped.clone(),
            }
        }
    }

    fn test_service(inner: MockInner) -> HttpApiService<MockInner> {
        HttpApiLayer::new(
            HttpApiCatalog::pinned().expect("catalog"),
            HttpApiPolicy::permissive(),
        )
        .layer(inner)
    }

    fn request(method: &str, path: &str, body: Vec<u8>) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(path)
            .header("host", "localhost")
            .body(Body::new(Full::new(Bytes::from(body))))
            .expect("request")
    }

    #[test]
    fn unary_frame_parser_rejects_extra_messages() {
        assert_eq!(
            parse_unary_frame(&[0, 0, 0, 0, 2, 1, 2]).expect("frame"),
            &[1, 2]
        );
        assert!(parse_unary_frame(&[0, 0, 0, 0, 1, 1, 0]).is_err());
        assert!(parse_unary_frame(&[1, 0, 0, 0, 0]).is_err());
    }

    #[tokio::test]
    async fn layer_owns_only_openapi_and_annotated_http_routes() {
        let inner = MockInner::default();
        let mut service = test_service(inner.clone());

        let openapi = service
            .call(request("GET", "/swagger.json/ignored", Vec::new()))
            .await
            .expect("response");
        assert_eq!(openapi.status(), 200);
        assert!(inner.observations().is_empty());

        let delegated = service
            .call(request("GET", "/native/unowned", Vec::new()))
            .await
            .expect("response");
        assert_eq!(delegated.status(), 200);
        assert_eq!(inner.observations().len(), 1);

        let mut annotated = request("GET", "/system-info", Vec::new());
        annotated
            .headers_mut()
            .insert("authorization", "Bearer token".parse().expect("header"));
        annotated.extensions_mut().insert(Marker);
        let response = service.call(annotated).await.expect("response");
        assert_eq!(response.status(), 200);
        let observations = inner.observations();
        assert_eq!(observations.len(), 2);
        assert_eq!(
            observations[1].path,
            "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
        );
        assert_eq!(
            observations[1].authorization,
            vec![b"Bearer token".to_vec()]
        );
        assert!(observations[1].marker);

        let wrong_method = service
            .call(request("PUT", "/system-info", Vec::new()))
            .await
            .expect("response");
        assert_eq!(wrong_method.status(), 501);
        assert_eq!(inner.observations().len(), 2);
    }

    #[tokio::test]
    async fn body_limit_and_form_fallback_match_generated_gateway_admission() {
        let inner = MockInner::default();
        let mut service = test_service(inner.clone());

        let mut exact = vec![b' '; MAX_HTTP_API_REQUEST_BYTES];
        exact[MAX_HTTP_API_REQUEST_BYTES - 2..].copy_from_slice(b"{}");
        let mut exact_request = request("POST", "/namespaces/ns/workflows/wf", exact);
        exact_request
            .headers_mut()
            .insert("content-type", "application/json".parse().expect("header"));
        assert_eq!(
            service
                .call(exact_request)
                .await
                .expect("response")
                .status(),
            200
        );
        assert_eq!(inner.observations().len(), 1);

        let mut malformed = request("POST", "/namespaces/ns/workflows/wf", b"{".to_vec());
        malformed
            .headers_mut()
            .insert("content-type", "application/json".parse().expect("header"));
        assert_eq!(
            service.call(malformed).await.expect("response").status(),
            400
        );
        assert_eq!(inner.observations().len(), 1);

        let chunks = tokio_stream::iter([
            Ok::<_, Infallible>(Bytes::from(vec![b' '; MAX_HTTP_API_REQUEST_BYTES])),
            Ok::<_, Infallible>(Bytes::from_static(b"x")),
        ])
        .map(|chunk| chunk.map(Frame::data));
        let mut oversized = Request::builder()
            .method("POST")
            .uri("/namespaces/ns/workflows/wf")
            .header("host", "localhost")
            .body(Body::new(StreamBody::new(chunks)))
            .expect("request");
        oversized
            .headers_mut()
            .insert("content-type", "application/json".parse().expect("header"));
        assert_eq!(
            service.call(oversized).await.expect("response").status(),
            400
        );
        assert_eq!(inner.observations().len(), 1);

        let get_with_body = request(
            "GET",
            "/system-info",
            vec![0; MAX_HTTP_API_REQUEST_BYTES + 1],
        );
        assert_eq!(
            service
                .call(get_with_body)
                .await
                .expect("response")
                .status(),
            200
        );

        let mut form = request("POST", "/system-info", b"ignored=value".to_vec());
        form.headers_mut().insert(
            "content-type",
            "application/x-www-form-urlencoded".parse().expect("header"),
        );
        assert_eq!(service.call(form).await.expect("response").status(), 200);
        let observations = inner.observations();
        assert_eq!(observations.len(), 3);
        assert_eq!(
            observations[2].path,
            "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
        );
    }

    // A call's `Grpc-Timeout` reaches the service as gRPC's `grpc-timeout`, read as
    // gRPC-Gateway reads it: zero sets no deadline, a negative count has already expired,
    // and a count longer than gRPC's eight digits is still a deadline (`annotateContext`,
    // `runtime/context.go` @ grpc-gateway v2.27.1).
    #[tokio::test(start_paused = true)]
    async fn grpc_timeout_header_sets_the_calls_deadline() {
        let inner = MockInner::default();
        let mut service = test_service(inner.clone());
        for (value, dispatched) in [
            (None, None),
            (Some("5S"), Some("5000000u")),
            (Some("+90M"), Some("5400000m")),
            (Some("100000000S"), Some("1666667M")),
            (Some("0S"), None),
            (Some("-1S"), Some("0n")),
        ] {
            let mut call = request("GET", "/system-info", Vec::new());
            if let Some(value) = value {
                call.headers_mut()
                    .insert("grpc-timeout", value.parse().expect("header"));
            }
            let response = service.call(call).await.expect("response");
            assert_eq!(response.status(), 200, "{value:?}");
            let observed = inner.observations().pop().expect("dispatched");
            assert_eq!(
                observed.grpc_timeout,
                dispatched
                    .map(ToOwned::to_owned)
                    .into_iter()
                    .collect::<Vec<_>>(),
                "{value:?}"
            );
        }
    }

    // Forwarded metadata named `grpc-timeout` sets no deadline: only the header does.
    #[tokio::test(start_paused = true)]
    async fn forwarded_grpc_timeout_metadata_sets_no_deadline() {
        let inner = MockInner::default();
        let mut service = test_service(inner.clone());
        let mut forwarded = request("GET", "/system-info", Vec::new());
        forwarded
            .headers_mut()
            .insert("grpc-metadata-grpc-timeout", "7S".parse().expect("header"));
        service.call(forwarded).await.expect("response");
        let mut both = request("GET", "/system-info", Vec::new());
        both.headers_mut()
            .insert("grpc-metadata-grpc-timeout", "7S".parse().expect("header"));
        both.headers_mut()
            .insert("grpc-timeout", "5S".parse().expect("header"));
        service.call(both).await.expect("response");
        let observations = inner.observations();
        assert!(observations[0].grpc_timeout.is_empty());
        assert_eq!(observations[1].grpc_timeout, vec!["5000000u".to_owned()]);
    }

    // A malformed `Grpc-Timeout` is refused with gRPC-Gateway's INVALID_ARGUMENT before the
    // service is called, and ahead of a malformed binary header in the same request.
    #[tokio::test]
    async fn malformed_grpc_timeout_is_refused_first() {
        let inner = MockInner::default();
        let mut service = test_service(inner.clone());
        for value in ["5x", "S", "1.5S", "99999999999999999999S"] {
            let mut call = request("GET", "/system-info", Vec::new());
            call.headers_mut()
                .insert("grpc-timeout", value.parse().expect("header"));
            call.headers_mut()
                .insert("grpc-metadata-trace-bin", "Y".parse().expect("header"));
            let response = service.call(call).await.expect("response");
            assert_eq!(response.status(), 400, "{value}");
            let body = response
                .into_body()
                .collect()
                .await
                .expect("body")
                .to_bytes();
            let json: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
            assert_eq!(
                json,
                serde_json::json!({"code": 3, "message": format!("invalid grpc-timeout: {value}")})
            );
        }
        assert!(inner.observations().is_empty());
    }

    // The deadline runs from admission, so time spent reading the body is spent from it.
    #[tokio::test(start_paused = true)]
    async fn reading_the_body_spends_the_calls_deadline() {
        let inner = MockInner::default();
        let mut service = test_service(inner.clone());
        let chunks = tokio_stream::iter([Bytes::from_static(b"{}")]).then(|chunk| async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            Ok::<_, Infallible>(Frame::data(chunk))
        });
        let call = Request::builder()
            .method("POST")
            .uri("/namespaces/ns/workflows/wf")
            .header("host", "localhost")
            .header("content-type", "application/json")
            .header("grpc-timeout", "5S")
            .body(Body::new(StreamBody::new(chunks)))
            .expect("request");
        let response = service.call(call).await.expect("response");
        assert_eq!(response.status(), 200);
        assert_eq!(
            inner.observations()[0].grpc_timeout,
            vec!["3000000u".to_owned()]
        );
    }

    #[tokio::test]
    async fn dropping_http_call_drops_the_inline_inner_rpc() {
        let inner = PendingInner::default();
        let mut service = HttpApiLayer::new(
            HttpApiCatalog::pinned().expect("catalog"),
            HttpApiPolicy::permissive(),
        )
        .layer(inner.clone());
        let mut future = service.call(request("GET", "/system-info", Vec::new()));
        std::future::poll_fn(|context| {
            assert!(future.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        assert_eq!(inner.calls.load(Ordering::SeqCst), 1);
        assert!(!inner.dropped.load(Ordering::SeqCst));
        drop(future);
        assert!(inner.dropped.load(Ordering::SeqCst));
    }

    /// Answers every call with Tonic's own trailers-only error response.
    #[derive(Clone, Debug)]
    struct StatusInner {
        code: tonic::Code,
        message: String,
        details: Bytes,
    }

    impl Service<Request<Body>> for StatusInner {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request<Body>) -> Self::Future {
            ready(Ok(tonic::Status::with_details(
                self.code,
                self.message.clone(),
                self.details.clone(),
            )
            .into_http()))
        }
    }

    #[tokio::test]
    async fn unauthenticated_status_has_no_http_challenge() {
        // Temporal replaces grpc-gateway's default handler, which is the
        // only one that sets WWW-Authenticate (service/frontend/http_api_server.go:127,303-317
        // @ v1.32.0 and grpc-gateway v2.29.0 runtime/errors.go:136-138).
        let mut service = HttpApiLayer::new(
            HttpApiCatalog::pinned().unwrap(),
            HttpApiPolicy::permissive(),
        )
        .layer(StatusInner {
            code: tonic::Code::Unauthenticated,
            message: "sign in".into(),
            details: Bytes::new(),
        });
        let response = service
            .call(request("GET", "/system-info", vec![]))
            .await
            .unwrap();
        assert_eq!(response.status(), 401);
        assert!(!response.headers().contains_key("www-authenticate"));
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            r#"{"code":16,"message":"sign in"}"#
        );
    }

    #[tokio::test]
    async fn malformed_status_envelope_keeps_the_transport_decoder_error() {
        let mut service = HttpApiLayer::new(
            HttpApiCatalog::pinned().unwrap(),
            HttpApiPolicy::permissive(),
        )
        .layer(StatusInner {
            code: tonic::Code::InvalidArgument,
            message: "bad".into(),
            details: Bytes::from_static(&[0xff]),
        });
        let response = service
            .call(request("GET", "/system-info?pretty", vec![]))
            .await
            .unwrap();
        assert_eq!(response.status(), 500);
        assert_eq!(
            response.headers()["content-type"],
            "application/json+pretty"
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status["code"], 13);
        assert_eq!(
            status["message"],
            format!(
                "invalid inner gRPC response: {}",
                RpcStatus::decode(&[0xff][..]).unwrap_err()
            )
        );
    }

    /// Answers every call with one successful unary response holding `message`.
    #[derive(Clone, Debug)]
    struct MessageInner {
        message: Bytes,
    }

    impl Service<Request<Body>> for MessageInner {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request<Body>) -> Self::Future {
            let mut frame = vec![0];
            frame.extend_from_slice(
                &u32::try_from(self.message.len())
                    .expect("small message")
                    .to_be_bytes(),
            );
            frame.extend_from_slice(&self.message);
            ready(Ok(Response::builder()
                .status(200)
                .header("content-type", "application/grpc")
                .header("grpc-status", "0")
                .body(Body::new(Full::new(Bytes::from(frame))))
                .expect("response")))
        }
    }

    // A response payload whose data the shorthand can't be written from answers
    // as v1.32.0 does: HTTP 500 with code 2 and the protojson encoder's message,
    // which names the Go type that failed (internal/protojson/json_marshal.go:185-187
    // in go.temporal.io/api v1.63.5; service/frontend/http_api_server.go:287-317
    // @ v1.32.0).
    #[tokio::test]
    async fn payload_data_without_a_shorthand_answers_code_2() {
        let payload = tokeira_proto::common::Payload {
            metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
            data: b"not json".to_vec(),
            ..Default::default()
        };
        let message = tokeira_proto::workflowservice::QueryWorkflowResponse {
            query_result: Some(tokeira_proto::common::Payloads {
                payloads: vec![payload],
            }),
            ..Default::default()
        };
        let mut service = HttpApiLayer::new(
            HttpApiCatalog::pinned().expect("catalog"),
            HttpApiPolicy::permissive(),
        )
        .layer(MessageInner {
            message: message.encode_to_vec().into(),
        });
        let response = service
            .call(request(
                "POST",
                "/namespaces/default/workflows/wf/query/state",
                b"{}".to_vec(),
            ))
            .await
            .expect("response");
        assert_eq!(response.status(), 500);
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        assert_eq!(
            String::from_utf8(body.to_vec()).expect("UTF-8"),
            r#"{"code":2,"message":"MaybeMarshalProtoJSON impl for *common.Payloads failed: invalid character 'o' in literal null (expecting 'u')"}"#
        );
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

    const ALREADY_STARTED_TYPE: &str =
        "type.googleapis.com/temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure";

    // The error body keeps the status's typed details whatever the details' length, so
    // whether or not Tonic's unpadded trailer would need padding
    // (`service/frontend/http_api_server.go:287-318 @ v1.31.0`). Every field of a
    // detail is rendered, including the AlreadyStarted detail's first run of the
    // chain, which v1.32.0 adds (`service/history/api/workflow_id_dedup.go:252-257`;
    // `service/frontend/http_api_server.go:303-307 @ v1.32.0`).
    #[tokio::test]
    async fn error_body_keeps_details_from_tonic_unpadded_trailer() {
        let mut residues = std::collections::BTreeSet::new();
        for run_id in ["run-1", "run-12", "run-123"] {
            let details = RpcStatus {
                code: tonic::Code::AlreadyExists as i32,
                message: "Workflow execution is already running.".to_owned(),
                details: vec![prost_types::Any {
                    type_url: ALREADY_STARTED_TYPE.to_owned(),
                    value: WorkflowExecutionAlreadyStartedFailure {
                        start_request_id: String::new(),
                        run_id: run_id.to_owned(),
                        first_execution_run_id: "first-run".to_owned(),
                    }
                    .encode_to_vec(),
                }],
            }
            .encode_to_vec();
            residues.insert(details.len() % 3);
            let mut service = HttpApiLayer::new(
                HttpApiCatalog::pinned().expect("catalog"),
                HttpApiPolicy::permissive(),
            )
            .layer(StatusInner {
                code: tonic::Code::AlreadyExists,
                message: "Workflow execution is already running.".to_owned(),
                details: details.into(),
            });
            let response = service
                .call(request("GET", "/system-info", Vec::new()))
                .await
                .expect("response");
            assert_eq!(response.status(), 409);
            let body = response
                .into_body()
                .collect()
                .await
                .expect("body")
                .to_bytes();
            let json: serde_json::Value = serde_json::from_slice(&body).expect("JSON body");
            assert_eq!(json["code"], 6, "{json}");
            assert_eq!(json["details"][0]["runId"], run_id, "{json}");
            assert_eq!(
                json["details"][0]["firstExecutionRunId"], "first-run",
                "{json}"
            );
        }
        // Every padding case of the unpadded trailer was exercised.
        assert_eq!(residues.len(), 3);
    }

    /// The body and HTTP status for one call through this layer over `inner`
    /// wrapped in the status-message bound, as the server composes them.
    async fn limited_error(inner: StatusInner) -> (u16, serde_json::Value) {
        let mut service = HttpApiLayer::new(
            HttpApiCatalog::pinned().expect("catalog"),
            HttpApiPolicy::permissive(),
        )
        .layer(StatusMessageLimit::new(inner));
        let response = service
            .call(request("GET", "/system-info", Vec::new()))
            .await
            .expect("response");
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (status, serde_json::from_slice(&body).expect("JSON body"))
    }

    // A status message over 4000 bytes reaches the body as the trailer carries
    // it, cut at a whole character with "... <truncated>" appended, whether the
    // body's message comes from the status details or, with none, from
    // `grpc-message`. v1.32.0's HTTP API sends each call through the frontend's
    // interceptor chain, whose service-error interceptor truncates the one status
    // the error handler renders, details and all
    // (`service/frontend/http_api_server.go:303-307, 405-447`;
    // `service/frontend/fx.go:285-291, 1071`;
    // `common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`).
    #[tokio::test]
    async fn error_body_carries_a_long_message_truncated() {
        let message = "🦀".repeat(1_100);
        // 996 four-byte characters are the most that fit in 4000 bytes less the
        // 15-byte suffix.
        let truncated = format!("{}... <truncated>", "🦀".repeat(996));

        let details = RpcStatus {
            code: tonic::Code::AlreadyExists as i32,
            message: message.clone(),
            details: vec![prost_types::Any {
                type_url: ALREADY_STARTED_TYPE.to_owned(),
                value: WorkflowExecutionAlreadyStartedFailure {
                    start_request_id: "request-1".to_owned(),
                    run_id: "run-1".to_owned(),
                    first_execution_run_id: "run-1".to_owned(),
                }
                .encode_to_vec(),
            }],
        }
        .encode_to_vec();
        let (status, json) = limited_error(StatusInner {
            code: tonic::Code::AlreadyExists,
            message: message.clone(),
            details: details.into(),
        })
        .await;
        assert_eq!(status, 409, "{json}");
        assert_eq!(json["message"], truncated.as_str());
        assert_eq!(json["details"][0]["runId"], "run-1", "{json}");

        let (status, json) = limited_error(StatusInner {
            code: tonic::Code::InvalidArgument,
            message,
            details: Bytes::new(),
        })
        .await;
        assert_eq!(status, 400, "{json}");
        assert_eq!(json["message"], truncated.as_str());
        assert!(json.get("details").is_none(), "{json}");
    }

    /// One HTTP/1.1 POST of `body` to a running server, read to its end.
    async fn post_json(
        address: SocketAddr,
        path: &str,
        body: &serde_json::Value,
    ) -> (u16, serde_json::Value) {
        let stream = tokio::net::TcpStream::connect(address)
            .await
            .expect("connect");
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .expect("handshake");
        let connection = tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("host", address.to_string())
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body.to_string())))
            .expect("request");
        let response = sender.send_request(request).await.expect("response");
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        connection.abort();
        (status, serde_json::from_slice(&body).expect("JSON body"))
    }

    fn http_start(request_id: &str) -> serde_json::Value {
        serde_json::json!({
            "workflowType": {"name": "http-api-type"},
            "taskQueue": {"name": "http-api-queue"},
            "requestId": request_id,
        })
    }

    // A duplicate start over the server's HTTP API is refused with the
    // AlreadyStarted detail naming the first run of the chain, as v1.32.0's is
    // (`service/history/api/workflow_id_dedup.go:252-257 @ v1.32.0`).
    #[tokio::test]
    async fn duplicate_http_start_names_the_first_run() {
        let server =
            crate::TokeiradHandle::start_in_memory("127.0.0.1:0".parse().expect("address"))
                .await
                .expect("server");
        let path = "/api/v1/namespaces/default/workflows/http-api-duplicate";
        let (status, started) =
            post_json(server.bound_addr(), path, &http_start("first-request")).await;
        assert_eq!(status, 200, "{started}");
        let run_id = started["runId"].as_str().expect("run ID").to_owned();

        let (status, refused) =
            post_json(server.bound_addr(), path, &http_start("second-request")).await;
        assert_eq!(status, 409, "{refused}");
        let detail = &refused["details"][0];
        assert_eq!(detail["@type"], ALREADY_STARTED_TYPE, "{refused}");
        assert_eq!(detail["runId"], run_id.as_str(), "{refused}");
        assert_eq!(detail["firstExecutionRunId"], run_id.as_str(), "{refused}");
        server.shutdown().await.expect("shutdown");
    }

    // An error from the server's own workflow service whose message is over 4000
    // bytes reaches the HTTP body truncated: the bound wraps each service the
    // HTTP API calls, as v1.32.0's interceptor chain does
    // (`service/frontend/http_api_server.go:405-447`;
    // `common/rpc/interceptor/service_error_interceptor.go:54-63 @ v1.32.0`). A
    // search attribute's type error repeats its value, which makes it long.
    #[tokio::test]
    async fn long_http_error_message_is_truncated() {
        let server =
            crate::TokeiradHandle::start_in_memory("127.0.0.1:0".parse().expect("address"))
                .await
                .expect("server");
        let mut start = http_start("long-error");
        start["searchAttributes"] = serde_json::json!({
            "indexedFields": {"TemporalSchedulePaused": {
                "metadata": {"encoding": STANDARD.encode("json/plain")},
                "data": STANDARD.encode(format!("\"{}\"", "x".repeat(5_000))),
            }},
        });
        let (status, refused) = post_json(
            server.bound_addr(),
            "/api/v1/namespaces/default/workflows/http-api-long-error",
            &start,
        )
        .await;
        assert_eq!(status, 400, "{refused}");
        let message = refused["message"].as_str().expect("message");
        assert!(
            message.starts_with(
                "invalid value for search attribute TemporalSchedulePaused of type Bool: xxx"
            ),
            "{message}"
        );
        assert!(message.ends_with("x... <truncated>"), "{message}");
        assert_eq!(message.len(), 4_000);
        server.shutdown().await.expect("shutdown");
    }

    proptest! {
        // Feature: edge-http-api-gateway, Property 8
        #[test]
        fn unary_frame_parser_preserves_exact_uncompressed_payload(
            payload in proptest::collection::vec(any::<u8>(), 0..4096),
        ) {
            let mut frame = Vec::with_capacity(payload.len() + 5);
            frame.push(0);
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(&payload);
            prop_assert_eq!(parse_unary_frame(&frame).expect("frame"), payload.as_slice());
            frame.push(0);
            prop_assert!(parse_unary_frame(&frame).is_err());
        }
    }
}
