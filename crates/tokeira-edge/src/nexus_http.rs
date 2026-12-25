//! Caller-facing Nexus HTTP dispatch and namespaced completion admission.
//!
//! Worker dispatch uses the disposable task broker. Completion uses the token
//! to reach the authoritative workflow runtime, after namespace and access
//! checks on the frontend listener.
#![allow(deprecated)]

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration as StdDuration, Instant},
};

use async_trait::async_trait;
use base64::Engine as _;
use percent_encoding::percent_decode_str;
use prost::Message;
use serde::Serialize;
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use time::{Duration, OffsetDateTime};
use tokeira_auth::{
    Access, Authorizer, AuthzDecision, CallClassification, CallTarget, ClaimMapper, Scope,
};
use tokeira_clock::{Clock, system_clock};
use tokeira_proto::{
    conversions::common::payload_to_domain,
    payload_size::GoSize,
    public::temporal::api::{
        common::v1 as common_proto, enums::v1 as enums_proto, failure::v1 as failure_proto,
        nexus::v1 as nexus_v1,
    },
};
use tokeira_runtime::{
    NexusContentHeaders, NexusHttpTaskRequest, NexusHttpTaskRequestVariant, NexusTaskBroker,
    NexusTaskLink, NexusTaskRequest,
    go_quote::{go_quote, go_quote_bytes},
    nexus::{NexusEndpointSpecTarget, NexusEndpointStore, NexusEndpointStoreError},
    nexus_body_to_payload,
};
use tokeira_types::{NamespaceId, TaskQueueName};
use tokio::sync::oneshot;
use url::form_urlencoded;

use crate::{
    client_version::check_user_agent,
    errors::NAMESPACE_STATES_DEFAULT,
    interceptors::authorizer_errors_exposed,
    metrics::{
        record_nexus_latency, record_nexus_request, record_nexus_request_preprocess_error,
        record_service_request,
    },
    namespace_cache::{NamespaceCache, NamespaceState, ResolvedNamespace},
};

/// Nexus checks the decoded name against the same limit as unary requests
/// before authentication (service/frontend/nexus_operation_http_handler.go:131-143 @ v1.32.0).
pub const MAX_NEXUS_ID_LENGTH: usize = crate::namespace_cache::MAX_NAMESPACE_NAME_LENGTH;
/// v1.31.0's raw Nexus HTTP body and converted public Payload limit.
pub const MAX_NEXUS_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;

const START_METHOD: &str = "StartNexusOperation";
const CANCEL_METHOD: &str = "CancelNexusOperation";
const UNKNOWN_ENDPOINT: &str = "_unknown_";
const NAMESPACE_API: &str =
    "/temporal.api.nexusservice.v1.NexusService/DispatchByNamespaceAndTaskQueue";
const ENDPOINT_API: &str = "/temporal.api.nexusservice.v1.NexusService/DispatchByEndpoint";
const REQUEST_TIMEOUT_HEADER: &str = "request-timeout";
const OPERATION_TOKEN_HEADER: &str = "nexus-operation-token";
const FAILURE_SUPPORT_HEADER: &str = "temporal-nexus-failure-support";
const FAILURE_SOURCE_HEADER: &str = "Temporal-Nexus-Failure-Source";
const RETRYABLE_HEADER: &str = "Nexus-Request-Retryable";
const OPERATION_STATE_HEADER: &str = "Nexus-Operation-State";
const LINK_HEADER: &str = "Nexus-Link";
const DISPATCH_TIMEOUT: Duration = Duration::seconds(60);
const CALLER_DEADLINE_BUFFER: Duration = Duration::seconds(1);

/// A bounded request collected by the shared-listener transport adapter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NexusHttpRequest {
    /// HTTP method as received.
    pub method: String,
    /// Percent-encoded URI path.
    pub path: String,
    /// Raw URI query without the leading `?`.
    pub query: Option<String>,
    /// First values of Content-* fields, as bytes even for non-UTF-8 input.
    pub content_headers: NexusContentHeaders,
    /// Text headers used for authorization and routing. When a field repeats, the first value wins.
    pub headers: Vec<(String, String)>,
    /// Raw body bytes collected up to the transport cap.
    pub body: Vec<u8>,
    /// Whether the body exceeded the raw 2 MiB cap while being collected.
    pub body_too_large: bool,
    /// Whether the transport body stream failed while being collected.
    pub body_read_failed: bool,
}

/// A transport-neutral HTTP response returned to the listener adapter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NexusHttpResponse {
    /// HTTP status code.
    pub status: u16,
    /// Content metadata can contain arbitrary bytes. The listener applies
    /// the request protocol's field validation before sending these values.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Response body.
    pub body: Vec<u8>,
}

impl From<crate::CallbackResponse> for NexusHttpResponse {
    fn from(response: crate::CallbackResponse) -> Self {
        // Both listeners must send a typed failure so the callback sender
        // can record the handler's message and retry classification
        // (common/nexus/nexusrpc/server.go:125-139,172-178 @ v1.32.0).
        if response.status == 400 {
            return HandlerError::bad_request(String::from_utf8_lossy(
                response.body.as_deref().unwrap_or_default(),
            ))
            .into_response(false);
        }
        Self {
            status: response.status,
            headers: vec![],
            body: response.body.unwrap_or_default(),
        }
    }
}

/// Edge-owned worker outcome retained only for the lifetime of one caller-facing
/// HTTP request.
///
/// Public protobufs stay in the compatibility plane: runtime correlation carries
/// only the waiter ID and never depends on this wire representation.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum NexusHttpWorkerOutcome {
    /// Worker completed the task with a StartOperation or CancelOperation response.
    Completed(nexus_v1::Response),
    /// Worker failed the task with the modern and/or deprecated failure shape.
    Failed {
        /// Deprecated Nexus handler error.
        error: Option<nexus_v1::HandlerError>,
        /// Modern Temporal Nexus handler failure.
        failure: Option<failure_proto::Failure>,
    },
}

/// Process-local HTTP caller waiters keyed by opaque IDs retained in the
/// runtime delivery broker.
///
/// This registry is deliberately edge-owned and ephemeral. Dropping a caller
/// removes only its waiter; it creates no durable workflow state and cannot
/// complete an operation.
#[derive(Clone)]
pub struct NexusHttpWaiterRegistry {
    identities: Arc<dyn tokeira_types::IdentitySource>,
    inner: Arc<Mutex<HashMap<String, oneshot::Sender<NexusHttpWorkerOutcome>>>>,
}

impl std::fmt::Debug for NexusHttpWaiterRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NexusHttpWaiterRegistry")
            .finish_non_exhaustive()
    }
}

impl Default for NexusHttpWaiterRegistry {
    fn default() -> Self {
        Self {
            inner: Arc::default(),
            identities: Arc::new(tokeira_types::RandomIdentities),
        }
    }
}

impl NexusHttpWaiterRegistry {
    /// Share opaque HTTP correlation IDs with this stack's allocation source.
    pub fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.identities = identities;
        self
    }

    pub(crate) fn register(&self) -> NexusHttpWaiter {
        let waiter_id = self.identities.next_uuid().to_string();
        let (sender, receiver) = oneshot::channel();
        self.lock().insert(waiter_id.clone(), sender);
        NexusHttpWaiter {
            waiter_id,
            registry: self.clone(),
            receiver,
        }
    }

    pub(crate) fn complete(&self, waiter_id: &str, outcome: NexusHttpWorkerOutcome) -> bool {
        self.lock()
            .remove(waiter_id)
            .is_some_and(|sender| sender.send(outcome).is_ok())
    }

    fn remove(&self, waiter_id: &str) {
        self.lock().remove(waiter_id);
    }

    fn lock(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, oneshot::Sender<NexusHttpWorkerOutcome>>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug)]
pub(crate) struct NexusHttpWaiter {
    waiter_id: String,
    registry: NexusHttpWaiterRegistry,
    receiver: oneshot::Receiver<NexusHttpWorkerOutcome>,
}

impl NexusHttpWaiter {
    pub(crate) fn id(&self) -> &str {
        &self.waiter_id
    }

    pub(crate) async fn outcome(
        &mut self,
    ) -> Result<NexusHttpWorkerOutcome, oneshot::error::RecvError> {
        (&mut self.receiver).await
    }
}

impl Drop for NexusHttpWaiter {
    fn drop(&mut self) {
        self.registry.remove(&self.waiter_id);
    }
}

/// The v1.31.0 authorization target for one resolved Nexus dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct NexusAuthorizationTarget {
    /// Temporal frontend API classification name.
    pub api_name: String,
    /// Resolved namespace name.
    pub namespace: String,
    /// Endpoint name for endpoint dispatch, absent for namespace/task-queue dispatch.
    pub nexus_endpoint_name: Option<String>,
}

/// A policy result already adapted to Nexus HTTP semantics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NexusAuthorizationDecision {
    /// Permit dispatch.
    Allow,
    /// Reject with Temporal's optional denial reason.
    Deny { reason: Option<String> },
    /// Reject authentication before the Nexus operation handler is admitted.
    Unauthenticated,
    /// Surface an authorizer failure when the expose-errors gate permits it.
    ExposedError {
        /// Nexus HandlerError type, for example `UNAVAILABLE`.
        error_type: String,
        /// Public error message.
        message: String,
    },
}

/// Authorization seam shared by production policy and the conformance callback
/// adapter.
#[async_trait]
pub trait NexusHttpAuthorizer: Send + Sync {
    /// Decide whether the resolved Nexus request may be dispatched.
    async fn authorize(
        &self,
        target: &NexusAuthorizationTarget,
        headers: &[(String, String)],
    ) -> NexusAuthorizationDecision;
}

/// Permissive policy used when no production identity source is configured.
#[derive(Clone, Copy, Debug, Default)]
pub struct PermissiveNexusHttpAuthorizer;

#[async_trait]
impl NexusHttpAuthorizer for PermissiveNexusHttpAuthorizer {
    async fn authorize(
        &self,
        _target: &NexusAuthorizationTarget,
        _headers: &[(String, String)],
    ) -> NexusAuthorizationDecision {
        NexusAuthorizationDecision::Allow
    }
}

/// Production Nexus adapter over the shared claims and authorizer foundation.
pub struct PolicyNexusHttpAuthorizer {
    claim_mapper: Arc<dyn ClaimMapper>,
    authorizer: Arc<dyn Authorizer>,
    expose_authorizer_errors: bool,
}

impl std::fmt::Debug for PolicyNexusHttpAuthorizer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PolicyNexusHttpAuthorizer")
            .field("expose_authorizer_errors", &self.expose_authorizer_errors)
            .finish_non_exhaustive()
    }
}

impl PolicyNexusHttpAuthorizer {
    /// Construct a Nexus policy adapter sharing the gRPC identity sources.
    pub fn new(
        claim_mapper: Arc<dyn ClaimMapper>,
        authorizer: Arc<dyn Authorizer>,
        expose_authorizer_errors: bool,
    ) -> Self {
        Self {
            claim_mapper,
            authorizer,
            expose_authorizer_errors,
        }
    }
}

#[async_trait]
impl NexusHttpAuthorizer for PolicyNexusHttpAuthorizer {
    async fn authorize(
        &self,
        target: &NexusAuthorizationTarget,
        headers: &[(String, String)],
    ) -> NexusAuthorizationDecision {
        let token = header_value(headers, "authorization").unwrap_or_default();
        let extras = header_value(headers, "authorization-extras").unwrap_or_default();
        let claims = match self.claim_mapper.get_claims(token, extras).await {
            Ok(claims) => claims,
            Err(error) => {
                // Nexus adapts a claim-mapper failure before operation admission,
                // unlike the gRPC interceptor's permission-denied envelope
                // (`service/frontend/nexus_http_handler.go:128-134,179-185 @
                // v1.31.0`). The diagnostic itself remains private.
                tracing::warn!(%error, api = %target.api_name, "Nexus authentication failed");
                return NexusAuthorizationDecision::Unauthenticated;
            }
        };
        let call_target = CallTarget {
            api_name: &target.api_name,
            namespace: Some(&target.namespace),
            classification: CallClassification {
                scope: Scope::Namespace,
                access: Access::Write,
            },
            worker: None,
        };
        match self.authorizer.authorize(Some(&claims), &call_target) {
            Ok(AuthzDecision::Allow { .. }) => NexusAuthorizationDecision::Allow,
            Ok(AuthzDecision::Deny { reason }) => NexusAuthorizationDecision::Deny { reason },
            Err(error) if authorizer_errors_exposed(self.expose_authorizer_errors) => {
                NexusAuthorizationDecision::ExposedError {
                    error_type: "INTERNAL".to_owned(),
                    message: error.to_string(),
                }
            }
            Err(error) => {
                tracing::error!(%error, api = %target.api_name, "Nexus authorizer failed");
                NexusAuthorizationDecision::Deny { reason: None }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ResolvedTarget {
    namespace: String,
    namespace_id: NamespaceId,
    /// The namespace's state, checked once the caller is authorized.
    namespace_state: NamespaceState,
    task_queue: String,
    endpoint_name: Option<String>,
    api_name: &'static str,
    operation_path: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct UnresolvedNamespaceTarget {
    namespace: String,
    task_queue: String,
    operation_path: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PreprocessedTarget {
    Namespace(UnresolvedNamespaceTarget),
    Endpoint(ResolvedTarget),
}

#[derive(Clone, Debug, PartialEq)]
enum ParsedOperation {
    Start {
        service: String,
        operation: String,
        links: Vec<NexusTaskLink>,
        request_timeout: Option<Duration>,
    },
    Cancel {
        service: String,
        operation: String,
        operation_token: String,
        request_timeout: Option<Duration>,
        token_from_header: bool,
    },
}

impl ParsedOperation {
    fn method(&self) -> &'static str {
        match self {
            Self::Start { .. } => START_METHOD,
            Self::Cancel { .. } => CANCEL_METHOD,
        }
    }

    fn request_timeout(&self) -> Option<Duration> {
        match self {
            Self::Start {
                request_timeout, ..
            }
            | Self::Cancel {
                request_timeout, ..
            } => *request_timeout,
        }
    }

    fn is_start(&self) -> bool {
        matches!(self, Self::Start { .. })
    }
}

/// Thin Nexus HTTP service over the live namespace, endpoint, and Nexus task
/// registries.
#[derive(Clone)]
pub struct NexusHttpHandler {
    completion_service: Option<Arc<crate::WorkflowService>>,
    namespaces: Arc<dyn NamespaceCache>,
    endpoints: Arc<dyn NexusEndpointStore>,
    broker: NexusTaskBroker,
    waiters: NexusHttpWaiterRegistry,
    authorizer: Arc<dyn NexusHttpAuthorizer>,
    /// Stamps each request's dispatch deadline and judges the wait for it; the
    /// runtime's clock, which also judges the deadline at the worker.
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for NexusHttpHandler {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NexusHttpHandler")
            .finish_non_exhaustive()
    }
}

impl NexusHttpHandler {
    /// Construct a handler sharing the same registries and broker used by gRPC
    /// endpoint administration and Nexus worker polling.
    pub fn new(
        namespaces: Arc<dyn NamespaceCache>,
        endpoints: Arc<dyn NexusEndpointStore>,
        broker: NexusTaskBroker,
        waiters: NexusHttpWaiterRegistry,
        authorizer: Arc<dyn NexusHttpAuthorizer>,
    ) -> Self {
        Self {
            completion_service: None,
            namespaces,
            endpoints,
            broker,
            waiters,
            authorizer,
            clock: system_clock(),
        }
    }

    /// Read the time from `clock` instead of the system clock. Pass the
    /// runtime's clock.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Bind the frontend callback route to the same workflow repository
    /// and runtime that accepted the Nexus schedule.
    pub fn with_completion_service(mut self, service: Arc<crate::WorkflowService>) -> Self {
        self.completion_service = Some(service);
        self
    }

    /// Deliver a polled task's reply in listener tests without a worker gRPC connection.
    /// Returns false if the HTTP request has already gone away.
    #[cfg(feature = "test-support")]
    pub async fn complete_http_task_for_test(
        &self,
        task_id: &str,
        response: nexus_v1::Response,
    ) -> bool {
        let Some(tokeira_runtime::NexusTaskCorrelation::Http { waiter_id, .. }) =
            self.broker.consume(task_id).await
        else {
            return false;
        };
        self.waiters
            .complete(&waiter_id, NexusHttpWorkerOutcome::Completed(response))
    }

    /// Whether `path` belongs to a caller-facing Nexus route rather than tonic.
    pub fn recognizes_path(path: &str) -> bool {
        let parts = path.trim_start_matches('/').split('/').collect::<Vec<_>>();
        matches!(parts.as_slice(), ["namespaces", _, "nexus", "callback"])
            || (parts.len() >= 7
                && parts.first() == Some(&"namespaces")
                && parts.get(2) == Some(&"task-queues")
                && parts.get(4) == Some(&"nexus-services"))
            || (parts.len() >= 6
                && parts.first() == Some(&"nexus")
                && parts.get(1) == Some(&"endpoints")
                && parts.get(3) == Some(&"services"))
    }

    async fn complete(
        &self,
        name: &str,
        request: &NexusHttpRequest,
    ) -> Result<NexusHttpResponse, HandlerError> {
        let start = Instant::now();
        if request.method != "POST" {
            return Err(HandlerError::not_found("not found"));
        }
        let service = self
            .completion_service
            .as_ref()
            .ok_or_else(|| HandlerError::not_found("not found"))?;
        let header = |name: &str| header_value(&request.headers, name);
        let time = tokeira_runtime::parse_nexus_start_time(header("nexus-operation-start-time"))
            .map_err(HandlerError::bad_request)?;
        let mut token = header(tokeira_runtime::TEMPORAL_CALLBACK_TOKEN_HEADER)
            .and_then(|s| tokeira_runtime::NexusCompletionToken::decode(s).ok())
            .ok_or_else(|| HandlerError::bad_request("invalid callback token"))?;
        // Identity-bearing tokens resolve by ID before comparing the URL. For a
        // legacy token the URL supplies the authorization scope, and the lane
        // enforces that namespace before accepting any outcome
        // (service/frontend/nexus_completion_http_handler.go:125-212 @ v1.32.0).
        let namespace = if let Some(id) = token.namespace_id {
            self.namespaces
                .get_by_id(&id.0.to_string())
                .await
                .map_err(|_| HandlerError::internal("namespace lookup failed"))?
                .ok_or_else(|| {
                    HandlerError::not_found(format!("namespace \"{}\" not found", id.0))
                })?
        } else {
            self.namespace_by_name(&decode_outer_segment(name)?)
                .await
                .map_err(|_| HandlerError::internal("namespace lookup failed"))?
                .ok_or_else(|| HandlerError::not_found("namespace not found"))?
        };
        let name = decode_outer_segment(name)?;
        if namespace.name != name {
            return Err(HandlerError::bad_request("invalid callback token"));
        }
        token.namespace_id = Some(namespace.namespace_id);
        let target = NexusAuthorizationTarget {
            api_name: "/temporal.api.nexusservice.v1.NexusService/CompleteNexusOperation".into(),
            namespace: name.clone(),
            nexus_endpoint_name: None,
        };
        match self.authorizer.authorize(&target, &request.headers).await {
            NexusAuthorizationDecision::Allow => {}
            NexusAuthorizationDecision::Unauthenticated => {
                return Err(HandlerError::unauthenticated("unauthorized"));
            }
            NexusAuthorizationDecision::Deny { .. } => {
                return Err(HandlerError::unauthorized("permission denied"));
            }
            NexusAuthorizationDecision::ExposedError { message, .. } => {
                return Err(HandlerError::internal(message));
            }
        }
        if !NAMESPACE_STATES_DEFAULT.contains(&namespace.state) {
            return Err(HandlerError::bad_request("invalid namespace state"));
        }
        // The last of the request's checks, ahead of what the completion holds
        // (service/frontend/nexus_completion_http_handler.go:201-215,668-671 @ v1.32.0).
        check_user_agent(header("user-agent")).map_err(HandlerError::bad_request)?;
        let operation_token = header(tokeira_runtime::NEXUS_OPERATION_TOKEN_HEADER);
        if let Some(message) = crate::nexus_callback::operation_token_error(operation_token) {
            return Err(HandlerError::bad_request(message));
        }
        if request.body_read_failed || request.body_too_large {
            return Err(HandlerError::bad_request("invalid completion body"));
        }
        let links = parse_links(&request.headers)?
            .iter()
            .filter_map(|link| tokeira_runtime::nexus_handler_link(&link.url, &link.link_type))
            .collect();
        let response = crate::nexus_callback::resolve_callback(
            service.callback_runtime(),
            token,
            operation_token,
            header(tokeira_runtime::NEXUS_OPERATION_STATE_HEADER),
            &request.content_headers,
            &request.body,
            crate::CallbackStart { links, time },
        )
        .await;
        let outcome = match response.status {
            200 => "success",
            400 => "error_bad_request",
            404 => "error_not_found",
            _ => "error_internal",
        };
        crate::metrics::record_nexus_completion_request(&name, outcome);
        crate::metrics::record_nexus_completion_latency(&name, start.elapsed());
        Ok(response.into())
    }

    /// Process one caller-facing Nexus HTTP request through the complete
    /// v1.31.0 admission, dispatch, and response lifecycle.
    pub async fn handle(&self, request: NexusHttpRequest) -> NexusHttpResponse {
        if let Some(name) = request
            .path
            .strip_prefix("/namespaces/")
            .and_then(|s| s.strip_suffix("/nexus/callback"))
            && !name.contains('/')
        {
            return self
                .complete(name, &request)
                .await
                .unwrap_or_else(|err| err.into_response(false));
        }
        let request_started = self.clock.now();
        let metric_started = Instant::now();

        let preprocessed = match self.preprocess(&request.path).await {
            Ok(target) => target,
            Err(error) => {
                record_nexus_request_preprocess_error();
                return error.into_response(false);
            }
        };

        let operation_path = match &preprocessed {
            PreprocessedTarget::Namespace(target) => &target.operation_path,
            PreprocessedTarget::Endpoint(target) => &target.operation_path,
        };
        let operation = match parse_operation(&request, operation_path) {
            Ok(operation) => operation,
            Err(error) => return error.into_response(false),
        };

        let target = match preprocessed {
            PreprocessedTarget::Endpoint(target) => target,
            PreprocessedTarget::Namespace(target) => {
                match self.namespace_by_name(&target.namespace).await {
                    // The registry resolves a namespace in any state; the state
                    // is checked after authorization
                    // (`nexus_handler.go:181-184, 333-379 @ v1.31.0`).
                    Ok(Some(namespace)) => ResolvedTarget {
                        namespace_id: namespace_id(&namespace),
                        namespace_state: namespace.state,
                        namespace: namespace.name,
                        task_queue: target.task_queue,
                        endpoint_name: None,
                        api_name: NAMESPACE_API,
                        operation_path: target.operation_path,
                    },
                    Ok(None) => {
                        // getOperationContext records this outcome itself because it
                        // fails before the deferred latency/service metrics are armed
                        // (service/frontend/nexus_handler.go:361-400 @ v1.32.0).
                        record_nexus_request(
                            &target.namespace,
                            operation.method(),
                            "namespace_not_found",
                            UNKNOWN_ENDPOINT,
                        );
                        return HandlerError::not_found(format!(
                            "namespace not found: {}",
                            go_quote(&target.namespace)
                        ))
                        .into_response(false);
                    }
                    Err(_) => {
                        record_nexus_request(
                            &target.namespace,
                            operation.method(),
                            "namespace_not_found",
                            UNKNOWN_ENDPOINT,
                        );
                        return HandlerError::internal("internal error").into_response(false);
                    }
                }
            }
        };

        let endpoint_metric = target.endpoint_name.as_deref().unwrap_or(UNKNOWN_ENDPOINT);
        let caller_failure_support = header_value(&request.headers, FAILURE_SUPPORT_HEADER)
            .is_some_and(|value| value == "true");

        // The neutral request is intentionally constructed without its Start payload
        // before authorization. v1.31.0 authorizes the resolved dispatch target, then
        // consumes the LazyValue and enforces converted Payload size
        // (`nexus_handler.go:397-439 @ v1.31.0`).
        let mut worker_request = build_worker_request(
            &request,
            &operation,
            &target,
            request_started,
            caller_failure_support,
        );
        let authorization_target = NexusAuthorizationTarget {
            api_name: target.api_name.to_owned(),
            namespace: target.namespace.clone(),
            nexus_endpoint_name: target.endpoint_name.clone(),
        };
        match self
            .authorizer
            .authorize(&authorization_target, &request.headers)
            .await
        {
            NexusAuthorizationDecision::Allow => {}
            NexusAuthorizationDecision::Unauthenticated => {
                // Claim mapping happens in the outer Nexus HTTP handler in
                // v1.31.0, so its failure increments only the preprocess counter
                // and returns the protocol's fixed unauthenticated error.
                record_nexus_request_preprocess_error();
                return HandlerError::unauthenticated("unauthorized")
                    .into_response(caller_failure_support);
            }
            NexusAuthorizationDecision::Deny { reason } => {
                let message = reason.filter(|reason| !reason.is_empty()).map_or_else(
                    || "permission denied".to_owned(),
                    |reason| format!("permission denied: {reason}"),
                );
                record_terminal(
                    &target,
                    endpoint_metric,
                    operation.method(),
                    "unauthorized",
                    metric_started.elapsed(),
                );
                return HandlerError::unauthorized(message).into_response(caller_failure_support);
            }
            NexusAuthorizationDecision::ExposedError {
                error_type,
                message,
            } => {
                record_terminal(
                    &target,
                    endpoint_metric,
                    operation.method(),
                    "internal_auth_error",
                    metric_started.elapsed(),
                );
                return HandlerError::new(error_type, message)
                    .into_response(caller_failure_support);
            }
        }

        // The state check follows authorization. Both dispatch API names fall
        // under the validator's default, a registered or deprecated namespace:
        // its registered-only entry names `DispatchNexusTask`, which neither
        // HTTP route passes. The refusal converts to a bad request that carries
        // no detail (`nexus_handler.go:181-184`; `service/frontend/configs/
        // quotas.go:24-25`; `common/rpc/interceptor/namespace_validator.go:41-56,
        // 359-379`; `common/nexus/failure.go:314-337 @ v1.31.0`).
        if !NAMESPACE_STATES_DEFAULT.contains(&target.namespace_state) {
            record_terminal(
                &target,
                endpoint_metric,
                operation.method(),
                "invalid_namespace_state",
                metric_started.elapsed(),
            );
            return HandlerError::bad_request("bad request").into_response(caller_failure_support);
        }

        // The last check before dispatch, which unlike the state's gives the client
        // its reason (`service/frontend/nexus_handler.go:247-251 @ v1.32.0`).
        if let Err(message) = check_user_agent(header_value(&request.headers, "user-agent")) {
            record_terminal(
                &target,
                endpoint_metric,
                operation.method(),
                "unsupported_client",
                metric_started.elapsed(),
            );
            return HandlerError::bad_request(message).into_response(caller_failure_support);
        }

        if operation.is_start() {
            let payload = if request.body_too_large || request.body_read_failed {
                None
            } else {
                http_body_to_payload(&request).ok()
            };
            let Some(payload) = payload else {
                record_terminal(
                    &target,
                    endpoint_metric,
                    operation.method(),
                    "internal_error",
                    metric_started.elapsed(),
                );
                return HandlerError::bad_request("invalid input")
                    .into_response(caller_failure_support);
            };
            // The limit applies after content headers become metadata
            // (service/frontend/nexus_handler.go:442 @ v1.32.0).
            if payload.go_size() > MAX_NEXUS_PAYLOAD_BYTES {
                record_terminal(
                    &target,
                    endpoint_metric,
                    operation.method(),
                    "internal_error",
                    metric_started.elapsed(),
                );
                return HandlerError::bad_request("input exceeds size limit")
                    .into_response(caller_failure_support);
            }
            if let NexusHttpTaskRequestVariant::StartOperation { payload: slot, .. } =
                &mut worker_request.variant
            {
                *slot = Some(payload_to_domain(&payload));
            }
        }

        let dispatch_deadline = dispatch_deadline(
            request_started,
            operation.request_timeout(),
            self.clock.now(),
        );
        worker_request.dispatch_deadline = dispatch_deadline;
        let mut waiter = self.waiters.register();
        let delivery_lease = match self
            .broker
            .publish_http(
                target.namespace_id,
                TaskQueueName(target.task_queue.clone()),
                waiter.id().to_owned(),
                NexusTaskRequest::Http(worker_request),
            )
            .await
        {
            Ok(lease) => lease,
            Err(_) => {
                record_terminal(
                    &target,
                    endpoint_metric,
                    operation.method(),
                    "matching_timeout",
                    metric_started.elapsed(),
                );
                return HandlerError::matching_timeout().into_response(caller_failure_support);
            }
        };
        let wait_for = (dispatch_deadline - self.clock.now())
            .max(Duration::ZERO)
            .try_into()
            .unwrap_or(StdDuration::ZERO);
        let outcome = tokio::time::timeout(wait_for, waiter.outcome()).await;
        // A normal response and a timeout both finalize synchronously. If the
        // caller disconnects while awaiting, the lease's Drop fallback performs
        // the same transport-only cleanup from the cancelled handler future.
        delivery_lease.cancel().await;
        let (response, outcome_label) = match outcome {
            Ok(Ok(outcome)) => worker_outcome_to_http(outcome, &operation, caller_failure_support),
            Ok(Err(_)) => (
                HandlerError::internal("internal error").into_response(caller_failure_support),
                "internal_error".to_owned(),
            ),
            Err(_) => (
                HandlerError::upstream_timeout("upstream timeout")
                    .with_worker_source()
                    .into_response(caller_failure_support),
                "handler_timeout".to_owned(),
            ),
        };
        record_terminal(
            &target,
            endpoint_metric,
            operation.method(),
            &outcome_label,
            metric_started.elapsed(),
        );
        response
    }

    // Nexus HTTP bypasses gRPC admission. Preserve the handler's normal
    // missing-namespace response without binding an impossible name as text
    // (service/frontend/nexus_handler.go:369-380 @ v1.32.0).
    async fn namespace_by_name(&self, name: &str) -> anyhow::Result<Option<ResolvedNamespace>> {
        if name.contains('\0') {
            return Ok(None);
        }
        self.namespaces.get(name).await
    }

    async fn preprocess(&self, path: &str) -> Result<PreprocessedTarget, HandlerError> {
        let segments = raw_segments(path);
        match segments.as_slice() {
            [
                namespaces,
                namespace,
                task_queues,
                task_queue,
                nexus_services,
                rest @ ..,
            ] if namespaces == "namespaces"
                && task_queues == "task-queues"
                && nexus_services == "nexus-services" =>
            {
                let namespace = decode_outer_segment(namespace)?;
                let task_queue = decode_outer_segment(task_queue)?;
                if namespace.len() > MAX_NEXUS_ID_LENGTH {
                    return Err(HandlerError::bad_request("Namespace length exceeds limit."));
                }
                Ok(PreprocessedTarget::Namespace(UnresolvedNamespaceTarget {
                    namespace,
                    task_queue,
                    operation_path: rest.to_vec(),
                }))
            }
            [nexus, endpoints, endpoint_id, services, rest @ ..]
                if nexus == "nexus" && endpoints == "endpoints" && services == "services" =>
            {
                let endpoint_id = decode_outer_segment(endpoint_id)?;
                let endpoint = match self.endpoints.get(&endpoint_id) {
                    Ok(endpoint) => endpoint,
                    Err(NexusEndpointStoreError::NotFound(_)) => {
                        return Err(HandlerError::not_found("nexus endpoint not found"));
                    }
                    Err(_) => return Err(HandlerError::internal("internal error")),
                };
                let NexusEndpointSpecTarget::Worker {
                    namespace_id: target_namespace_id,
                    task_queue,
                    ..
                } = endpoint.spec.target
                else {
                    return Err(HandlerError::bad_request("invalid endpoint target"));
                };
                let namespace = self
                    .namespaces
                    .get_by_id(&target_namespace_id)
                    .await
                    .map_err(|_| HandlerError::internal("internal error"))?
                    .ok_or_else(|| {
                        HandlerError::not_found("invalid endpoint target").with_retryable(true)
                    })?;
                Ok(PreprocessedTarget::Endpoint(ResolvedTarget {
                    namespace_id: namespace_id(&namespace),
                    namespace_state: namespace.state,
                    namespace: namespace.name,
                    task_queue,
                    endpoint_name: Some(endpoint.spec.name),
                    api_name: ENDPOINT_API,
                    operation_path: rest.to_vec(),
                }))
            }
            _ => Err(HandlerError::not_found("not found")),
        }
    }
}

fn namespace_id(namespace: &ResolvedNamespace) -> NamespaceId {
    namespace.namespace_id
}

fn raw_segments(path: &str) -> Vec<String> {
    path.trim_matches('/')
        .split('/')
        .map(str::to_owned)
        .collect()
}

fn decode_outer_segment(segment: &str) -> Result<String, HandlerError> {
    percent_decode_str(segment)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .map_err(|_| HandlerError::bad_request("invalid URL"))
}

fn decode_operation_segment(segment: &str) -> Result<String, HandlerError> {
    percent_decode_str(segment)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
        .map_err(|_| HandlerError::bad_request("failed to parse URL path"))
}

fn parse_operation(
    request: &NexusHttpRequest,
    path: &[String],
) -> Result<ParsedOperation, HandlerError> {
    if request.method != "POST" {
        return Err(HandlerError::bad_request(format!(
            "invalid request method: expected POST, got {:?}",
            request.method
        )));
    }
    if path.len() < 2 {
        return Err(HandlerError::not_found("not found"));
    }
    let service = decode_operation_segment(&path[0])?;
    let operation = decode_operation_segment(&path[1])?;
    let request_timeout = parse_request_timeout(&request.headers)?;

    if path.len() == 2 {
        return Ok(ParsedOperation::Start {
            service,
            operation,
            links: parse_links(&request.headers)?,
            request_timeout,
        });
    }

    // v1.31.0 still accepts the deprecated token-in-path form. It is a
    // separate route, so the path token wins outright rather than participating
    // in the current route's header→query fallback.
    if path.len() == 4 && path[3] == "cancel" {
        return Ok(ParsedOperation::Cancel {
            service,
            operation,
            operation_token: decode_operation_segment(&path[2])?,
            request_timeout,
            token_from_header: false,
        });
    }

    if path.len() != 3 || path[2] != "cancel" {
        return Err(HandlerError::not_found("not found"));
    }
    if let Some(token) = header_value(&request.headers, OPERATION_TOKEN_HEADER) {
        return Ok(ParsedOperation::Cancel {
            service,
            operation,
            operation_token: token.to_owned(),
            request_timeout,
            token_from_header: true,
        });
    }
    let token = query_value(request.query.as_deref(), "token")
        .filter(|token| !token.is_empty())
        .ok_or_else(|| HandlerError::bad_request("missing operation token"))?;
    Ok(ParsedOperation::Cancel {
        service,
        operation,
        operation_token: token,
        request_timeout,
        token_from_header: false,
    })
}

fn build_worker_request(
    request: &NexusHttpRequest,
    operation: &ParsedOperation,
    target: &ResolvedTarget,
    scheduled_time: OffsetDateTime,
    caller_failure_support: bool,
) -> NexusHttpTaskRequest {
    let (header, variant) = match operation {
        ParsedOperation::Start {
            service,
            operation,
            links,
            ..
        } => {
            let header = general_headers(&request.headers, &["content-", "nexus-callback-"], None);
            let start = NexusHttpTaskRequestVariant::StartOperation {
                service: service.clone(),
                operation: operation.clone(),
                request_id: header_value(&request.headers, "nexus-request-id")
                    .unwrap_or_default()
                    .to_owned(),
                callback: query_value(request.query.as_deref(), "callback").unwrap_or_default(),
                payload: None,
                callback_header: prefixed_headers(&request.headers, "nexus-callback-"),
                links: links.clone(),
            };
            (header, start)
        }
        ParsedOperation::Cancel {
            service,
            operation,
            operation_token,
            token_from_header,
            ..
        } => {
            let excluded_header = token_from_header.then_some(OPERATION_TOKEN_HEADER);
            let header = general_headers(&request.headers, &[], excluded_header);
            let cancel = NexusHttpTaskRequestVariant::CancelOperation {
                service: service.clone(),
                operation: operation.clone(),
                operation_id: operation_token.clone(),
                operation_token: operation_token.clone(),
            };
            (header, cancel)
        }
    };
    NexusHttpTaskRequest {
        header,
        scheduled_time,
        temporal_failure_responses: caller_failure_support,
        endpoint: target.endpoint_name.clone().unwrap_or_default(),
        dispatch_deadline: scheduled_time,
        variant,
    }
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn general_headers(
    headers: &[(String, String)],
    excluded_prefixes: &[&str],
    excluded_header: Option<&str>,
) -> BTreeMap<String, String> {
    let mut result = BTreeMap::new();
    for (name, value) in headers {
        let name = name.to_ascii_lowercase();
        // This Temporal-private capability controls the response envelope and
        // is represented in Request.capabilities instead. It is never worker
        // input (`tests/nexus_api_test.go @ v1.31.0`).
        if name == FAILURE_SUPPORT_HEADER
            || excluded_header.is_some_and(|excluded| name == excluded)
            || excluded_prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            continue;
        }
        result.entry(name).or_insert_with(|| value.clone());
    }
    result
}

fn prefixed_headers(headers: &[(String, String)], prefix: &str) -> BTreeMap<String, String> {
    let mut result = BTreeMap::new();
    for (name, value) in headers {
        let name = name.to_ascii_lowercase();
        if let Some(name) = name.strip_prefix(prefix) {
            result
                .entry(name.to_owned())
                .or_insert_with(|| value.clone());
        }
    }
    result
}

fn query_value(query: Option<&str>, name: &str) -> Option<String> {
    form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn parse_request_timeout(headers: &[(String, String)]) -> Result<Option<Duration>, HandlerError> {
    let Some(value) = header_value(headers, REQUEST_TIMEOUT_HEADER) else {
        return Ok(None);
    };
    let (number, unit) = if let Some(number) = value.strip_suffix("ms") {
        (number, 0.001)
    } else if let Some(number) = value.strip_suffix('s') {
        (number, 1.0)
    } else if let Some(number) = value.strip_suffix('m') {
        (number, 60.0)
    } else {
        return Err(HandlerError::bad_request("invalid request timeout header"));
    };
    if number.is_empty()
        || !number
            .chars()
            .enumerate()
            .all(|(index, character)| character.is_ascii_digit() || (character == '.' && index > 0))
        || number.matches('.').count() > 1
        || number.ends_with('.')
    {
        return Err(HandlerError::bad_request("invalid request timeout header"));
    }
    let seconds = number
        .parse::<f64>()
        .map_err(|_| HandlerError::bad_request("invalid request timeout header"))?
        * unit;
    // A long digit run parses to a magnitude above `i64::MAX` seconds (or `f64`
    // rounds it to INFINITY); `Duration::seconds_f64` *panics* on both. This runs
    // before authorization on the namespace-dispatch route and the server is built
    // `panic = "abort"`, so a panic here is an unauthenticated whole-process abort.
    // Construct the duration totally and reject an unrepresentable value as bad input.
    let timeout = Duration::checked_seconds_f64(seconds)
        .ok_or_else(|| HandlerError::bad_request("invalid request timeout header"))?;
    Ok(Some(timeout))
}

fn dispatch_deadline(
    request_started: OffsetDateTime,
    request_timeout: Option<Duration>,
    now: OffsetDateTime,
) -> OffsetDateTime {
    let dispatch_deadline = now + DISPATCH_TIMEOUT;
    request_timeout
        .filter(|timeout| timeout.is_positive())
        // A caller-supplied `Request-Timeout` can be a valid `Duration` yet large
        // enough (up to ~i64::MAX seconds) to overflow the datetime addition.
        // `OffsetDateTime`'s `+`/`-` panic on overflow, aborting under `panic =
        // "abort"`, so derive the caller deadline with checked arithmetic; an
        // un-representable deadline is treated as "no bound tighter than our own
        // dispatch timeout". `now + DISPATCH_TIMEOUT` above is server-controlled
        // (a small constant added to the current clock) and cannot be driven to
        // overflow by request input.
        .and_then(|timeout| {
            request_started
                .checked_add(timeout)
                .and_then(|deadline| deadline.checked_sub(CALLER_DEADLINE_BUFFER))
        })
        .map(|caller_deadline| caller_deadline.max(now))
        .map_or(dispatch_deadline, |caller_deadline| {
            caller_deadline.min(dispatch_deadline)
        })
}

fn parse_links(headers: &[(String, String)]) -> Result<Vec<NexusTaskLink>, HandlerError> {
    let values = headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("nexus-link"))
        .map(|(_, value)| value.as_str())
        .collect::<Vec<_>>();
    if values.is_empty() {
        return Ok(Vec::new());
    }
    values
        .join(",")
        .split(',')
        .map(parse_link)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| HandlerError::bad_request("invalid \"nexus-link\" header"))
}

/// Strip a single pair of surrounding double quotes from an HTTP header parameter
/// value, returning `None` when the quoting is unbalanced (including a lone `"`).
///
/// A single `"` satisfies both `starts_with('"')` and `ends_with('"')`, so the naive
/// `&value[1..value.len() - 1]` becomes `&value[1..0]` and panics — an unauthenticated
/// process abort under `panic = "abort"`. Requiring a matching closing quote on the
/// post-prefix remainder makes the strip total for any attacker-controlled input:
/// `strip_suffix` on the (possibly empty) remainder yields `None` for a lone quote.
fn strip_optional_quotes(value: &str) -> Option<&str> {
    match value.strip_prefix('"') {
        Some(inner) => inner.strip_suffix('"'),
        None if value.ends_with('"') => None,
        None => Some(value),
    }
}

fn parse_link(value: &str) -> Result<NexusTaskLink, ()> {
    let value = value.trim();
    if !value.starts_with('<') {
        return Err(());
    }
    let end = value.find('>').ok_or(())?;
    let url = value[1..end].trim();
    validate_link_url(url)?;
    let parameters = value[end + 1..].split(';').collect::<Vec<_>>();
    if parameters.len() < 2 || !parameters[0].trim().is_empty() {
        return Err(());
    }
    let mut link_type = None;
    for parameter in &parameters[1..] {
        let parameter = parameter.trim();
        if parameter.is_empty() {
            return Err(());
        }
        let (key, mut value) = parameter.split_once('=').ok_or(())?;
        let key = key.trim();
        value = value.trim();
        value = strip_optional_quotes(value).ok_or(())?;
        if key == "type" {
            validate_link_type(value)?;
            link_type = Some(value.to_owned());
        }
    }
    Ok(NexusTaskLink {
        url: url.to_owned(),
        link_type: link_type.ok_or(())?,
    })
}

fn validate_link_url(value: &str) -> Result<(), ()> {
    if value.is_empty() {
        return Err(());
    }
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len()
                || !bytes[index + 1].is_ascii_hexdigit()
                || !bytes[index + 2].is_ascii_hexdigit()
            {
                return Err(());
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    Ok(())
}

fn validate_link_type(value: &str) -> Result<(), ()> {
    if value.is_empty()
        || !value.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '_' | '.' | '/')
        })
    {
        return Err(());
    }
    Ok(())
}

fn encode_links(links: &[nexus_v1::Link]) -> Result<Vec<(String, Vec<u8>)>, ()> {
    links
        .iter()
        .map(|link| {
            validate_link_url(&link.url)?;
            validate_link_type(&link.r#type)?;
            Ok((
                LINK_HEADER.to_owned(),
                format!("<{}>; type=\"{}\"", link.url, link.r#type).into_bytes(),
            ))
        })
        .collect()
}

fn http_body_to_payload(request: &NexusHttpRequest) -> anyhow::Result<common_proto::Payload> {
    nexus_body_to_payload(&request.body, &request.content_headers)
}

#[cfg(test)]
fn payload_with_encoding(encoding: &str, data: Vec<u8>) -> common_proto::Payload {
    common_proto::Payload {
        metadata: BTreeMap::from([("encoding".to_owned(), encoding.as_bytes().to_vec())]),
        data,
        external_payloads: Vec::new(),
    }
}

fn worker_outcome_to_http(
    outcome: NexusHttpWorkerOutcome,
    operation: &ParsedOperation,
    caller_failure_support: bool,
) -> (NexusHttpResponse, String) {
    match outcome {
        NexusHttpWorkerOutcome::Completed(response) => {
            completed_outcome_to_http(response, operation, caller_failure_support)
        }
        NexusHttpWorkerOutcome::Failed { error, failure } => {
            failed_outcome_to_http(error, failure, caller_failure_support)
        }
    }
}

fn completed_outcome_to_http(
    response: nexus_v1::Response,
    operation: &ParsedOperation,
    caller_failure_support: bool,
) -> (NexusHttpResponse, String) {
    if !operation.is_start() {
        return (
            NexusHttpResponse {
                status: 202,
                headers: Vec::new(),
                body: Vec::new(),
            },
            "success".to_owned(),
        );
    }
    let Some(nexus_v1::response::Variant::StartOperation(start)) = response.variant else {
        return empty_worker_outcome(caller_failure_support);
    };
    match start.variant {
        Some(nexus_v1::start_operation_response::Variant::SyncSuccess(success)) => {
            let links = match encode_links(&success.links) {
                Ok(links) => links,
                Err(()) => {
                    return (
                        NexusHttpResponse {
                            status: 500,
                            headers: Vec::new(),
                            body: Vec::new(),
                        },
                        "sync_success".to_owned(),
                    );
                }
            };
            let mut response = payload_to_http(success.payload.as_ref());
            response.headers.extend(links);
            (response, "sync_success".to_owned())
        }
        Some(nexus_v1::start_operation_response::Variant::AsyncSuccess(success)) => {
            let links = match encode_links(&success.links) {
                Ok(links) => links,
                Err(()) => {
                    return (
                        NexusHttpResponse {
                            status: 500,
                            headers: Vec::new(),
                            body: Vec::new(),
                        },
                        "async_success".to_owned(),
                    );
                }
            };
            let token = if success.operation_token.is_empty() {
                success.operation_id
            } else {
                success.operation_token
            };
            let mut headers = vec![("Content-Type".to_owned(), b"application/json".to_vec())];
            headers.extend(links);
            (
                NexusHttpResponse {
                    status: 201,
                    headers,
                    body: serde_json::to_vec(&json!({"token": token, "state": "running"}))
                        .unwrap_or_default(),
                },
                "async_success".to_owned(),
            )
        }
        Some(nexus_v1::start_operation_response::Variant::OperationError(error)) => {
            let state = error.operation_state;
            let cause = error
                .failure
                .as_ref()
                .map(proto_nexus_failure)
                .unwrap_or_default();
            let failure = operation_error_failure(&state, cause);
            (
                operation_error_response(state, failure, caller_failure_support),
                "operation_error".to_owned(),
            )
        }
        Some(nexus_v1::start_operation_response::Variant::Failure(failure)) => {
            let state = if matches!(
                failure.failure_info,
                Some(failure_proto::failure::FailureInfo::CanceledFailureInfo(_))
            ) {
                "canceled"
            } else {
                "failed"
            };
            let cause = temporal_failure_to_nexus(&failure);
            let failure = operation_error_failure(state, cause);
            (
                operation_error_response(state.to_owned(), failure, caller_failure_support),
                "failure".to_owned(),
            )
        }
        None => empty_worker_outcome(caller_failure_support),
    }
}

fn failed_outcome_to_http(
    error: Option<nexus_v1::HandlerError>,
    failure: Option<failure_proto::Failure>,
    caller_failure_support: bool,
) -> (NexusHttpResponse, String) {
    if let Some(failure) = failure {
        let (error_type, retryable) = nexus_handler_info(&failure)
            .map(|info| {
                (
                    info.r#type.clone(),
                    retry_behavior_override(info.retry_behavior),
                )
            })
            .unwrap_or_else(|| ("INTERNAL".to_owned(), None));
        let response =
            HandlerError::from_failure(error_type.clone(), temporal_failure_to_nexus(&failure))
                .with_retryable_override(retryable)
                .with_worker_source()
                .into_response(caller_failure_support);
        return (response, format!("handler_error:{error_type}"));
    }
    if let Some(error) = error {
        let error_type = error.error_type.clone();
        let cause = error
            .failure
            .as_ref()
            .map(proto_nexus_failure)
            .unwrap_or_default();
        let wrapper = NexusFailure {
            message: String::new(),
            stack_trace: String::new(),
            metadata: Some(BTreeMap::from([(
                "type".to_owned(),
                "nexus.HandlerError".to_owned(),
            )])),
            details: Some(handler_error_details(
                &error_type,
                retry_behavior_override(error.retry_behavior),
                None,
            )),
            cause: Some(Box::new(cause)),
        };
        let response = HandlerError::from_failure(error_type.clone(), wrapper)
            .with_retryable_override(retry_behavior_override(error.retry_behavior))
            .with_worker_source()
            .into_response(caller_failure_support);
        return (response, format!("handler_error:{error_type}"));
    }
    empty_worker_outcome(caller_failure_support)
}

fn empty_worker_outcome(caller_failure_support: bool) -> (NexusHttpResponse, String) {
    (
        HandlerError::internal("empty outcome")
            .with_worker_source()
            .into_response(caller_failure_support),
        "handler_error:EMPTY_OUTCOME".to_owned(),
    )
}

fn payload_to_http(payload: Option<&common_proto::Payload>) -> NexusHttpResponse {
    let (content_headers, body) = match payload {
        None => (BTreeMap::new(), Vec::new()),
        Some(payload) => serialize_payload_content(payload),
    };
    // Only the actual body can set framing, even if the metadata spells
    // length in another case (common/nexus/nexusrpc/server.go:73-83 @ v1.32.0).
    let mut headers = vec![(
        "Content-Length".to_owned(),
        body.len().to_string().into_bytes(),
    )];
    for (name, value) in content_headers {
        if !name.eq_ignore_ascii_case("length") {
            headers.push((format!("Content-{name}"), value));
        }
    }
    NexusHttpResponse {
        status: 200,
        headers,
        body,
    }
}

fn serialize_payload_content(payload: &common_proto::Payload) -> (NexusContentHeaders, Vec<u8>) {
    if payload.metadata.is_empty() {
        return x_temporal_payload(payload);
    }
    // The encoding is compared byte for byte, as v1.32.0 switches on
    // `string(payload.Metadata["encoding"])`
    // (`common/nexus/payload_serializer.go:121 @ v1.32.0`).
    let encoding = payload
        .metadata
        .get("encoding")
        .map(Vec::as_slice)
        .unwrap_or_default();
    // A message type goes into the content-type header with Go's `%q`
    // quoting, which writes a byte that isn't UTF-8 as `\x..`
    // (`common/nexus/payload_serializer.go:122, 135, 140 @ v1.32.0`).
    let message_type = payload
        .metadata
        .get("messageType")
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut header = NexusContentHeaders::new();
    match encoding {
        b"unknown/nexus-content" => {
            // A Go string carries arbitrary bytes. Decoding as UTF-8 here
            // would change the body format for valid binary metadata
            // (common/nexus/payload_serializer.go:120-130 @ v1.32.0).
            header = payload.metadata.clone();
            header.remove("encoding");
        }
        b"json/protobuf" if payload.metadata.len() == 2 && !message_type.is_empty() => {
            header.insert(
                "type".to_owned(),
                format!(
                    "application/json; format=protobuf; message-type={}",
                    go_quote_bytes(message_type)
                )
                .into_bytes(),
            );
        }
        b"binary/protobuf" if payload.metadata.len() == 2 && !message_type.is_empty() => {
            header.insert(
                "type".to_owned(),
                format!(
                    "application/x-protobuf; message-type={}",
                    go_quote_bytes(message_type)
                )
                .into_bytes(),
            );
        }
        // Metadata besides the encoding has no place in an `application/json`
        // body, so such a payload goes proto-marshalled, which keeps it; this
        // is new in v1.32.0 (`common/nexus/payload_serializer.go:141-145
        // @ v1.32.0`).
        b"json/plain" if payload.metadata.len() == 1 => {
            header.insert("type".to_owned(), b"application/json".to_vec());
        }
        b"binary/null" if payload.metadata.len() == 1 => {}
        b"binary/plain" if payload.metadata.len() == 1 => {
            header.insert("type".to_owned(), b"application/octet-stream".to_vec());
        }
        _ => return x_temporal_payload(payload),
    }
    (header, payload.data.clone())
}

fn x_temporal_payload(payload: &common_proto::Payload) -> (NexusContentHeaders, Vec<u8>) {
    (
        BTreeMap::from([(
            "type".to_owned(),
            b"application/x-temporal-payload".to_vec(),
        )]),
        payload.encode_to_vec(),
    )
}

fn operation_error_failure(state: &str, cause: NexusFailure) -> NexusFailure {
    NexusFailure {
        message: "operation error".to_owned(),
        stack_trace: String::new(),
        metadata: Some(BTreeMap::from([(
            "type".to_owned(),
            "nexus.OperationError".to_owned(),
        )])),
        details: Some(json!({"state": state})),
        cause: Some(Box::new(cause)),
    }
}

fn operation_error_response(
    state: String,
    mut failure: NexusFailure,
    caller_failure_support: bool,
) -> NexusHttpResponse {
    if !caller_failure_support && let Some(cause) = failure.cause.take() {
        failure = *cause;
    }
    NexusHttpResponse {
        status: 424,
        headers: vec![
            ("Content-Type".to_owned(), b"application/json".to_vec()),
            (OPERATION_STATE_HEADER.to_owned(), state.into_bytes()),
            (FAILURE_SOURCE_HEADER.to_owned(), b"worker".to_vec()),
        ],
        body: serde_json::to_vec(&failure).unwrap_or_default(),
    }
}

// This wire type is only for sending responses to HTTP callers. History
// conversion needs the original bytes of opaque details and lives in runtime.
fn empty_metadata(value: &Option<BTreeMap<String, String>>) -> bool {
    value.as_ref().is_none_or(BTreeMap::is_empty)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct NexusFailure {
    #[serde(skip_serializing_if = "String::is_empty")]
    message: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    stack_trace: String,
    #[serde(skip_serializing_if = "empty_metadata")]
    metadata: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cause: Option<Box<NexusFailure>>,
}

#[cfg(test)]
fn completion_failure(body: &[u8]) -> anyhow::Result<failure_proto::Failure> {
    let admitted = tokeira_runtime::admit_nexus_completion_failure(body)?;
    Ok(tokeira_runtime::nexus_completion_cause(&admitted, false)?)
}

fn proto_nexus_failure(failure: &nexus_v1::Failure) -> NexusFailure {
    NexusFailure {
        message: failure.message.clone(),
        stack_trace: failure.stack_trace.clone(),
        metadata: (!failure.metadata.is_empty()).then(|| failure.metadata.clone()),
        details: (!failure.details.is_empty())
            .then(|| serde_json::from_slice(&failure.details).ok())
            .flatten(),
        cause: failure
            .cause
            .as_deref()
            .map(proto_nexus_failure)
            .map(Box::new),
    }
}

fn temporal_failure_to_nexus(failure: &failure_proto::Failure) -> NexusFailure {
    let cause = failure
        .cause
        .as_deref()
        .map(temporal_failure_to_nexus)
        .map(Box::new);
    if let Some(info) = nexus_handler_info(failure) {
        let encoded_attributes = failure.encoded_attributes.as_ref().map(|payload| {
            let bytes = serde_json::to_vec(&payload_json(payload)).unwrap_or_default();
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
        });
        return NexusFailure {
            message: failure.message.clone(),
            stack_trace: failure.stack_trace.clone(),
            metadata: Some(BTreeMap::from([(
                "type".to_owned(),
                "nexus.HandlerError".to_owned(),
            )])),
            details: Some(handler_error_details(
                &info.r#type,
                retry_behavior_override(info.retry_behavior),
                encoded_attributes,
            )),
            cause,
        };
    }
    NexusFailure {
        message: failure.message.clone(),
        stack_trace: failure.stack_trace.clone(),
        metadata: Some(BTreeMap::from([(
            "type".to_owned(),
            "temporal.api.failure.v1.Failure".to_owned(),
        )])),
        details: Some(temporal_failure_json(failure, true)),
        cause,
    }
}

fn nexus_handler_info(
    failure: &failure_proto::Failure,
) -> Option<&failure_proto::NexusHandlerFailureInfo> {
    match failure.failure_info.as_ref() {
        Some(failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(info)) => Some(info),
        _ => None,
    }
}

fn retry_behavior_override(value: i32) -> Option<bool> {
    match value {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    }
}

fn handler_error_details(
    error_type: &str,
    retryable: Option<bool>,
    encoded_attributes: Option<String>,
) -> JsonValue {
    let mut details = JsonMap::new();
    if !error_type.is_empty() {
        details.insert("type".to_owned(), JsonValue::String(error_type.to_owned()));
    }
    if let Some(retryable) = retryable {
        details.insert("retryableOverride".to_owned(), JsonValue::Bool(retryable));
    }
    if let Some(encoded_attributes) = encoded_attributes.filter(|value| !value.is_empty()) {
        details.insert(
            "encodedAttributes".to_owned(),
            JsonValue::String(encoded_attributes),
        );
    }
    JsonValue::Object(details)
}

fn temporal_failure_json(failure: &failure_proto::Failure, clear_message_stack: bool) -> JsonValue {
    let mut object = JsonMap::new();
    if !clear_message_stack && !failure.message.is_empty() {
        object.insert(
            "message".to_owned(),
            JsonValue::String(failure.message.clone()),
        );
    }
    if !failure.source.is_empty() {
        object.insert(
            "source".to_owned(),
            JsonValue::String(failure.source.clone()),
        );
    }
    if !clear_message_stack && !failure.stack_trace.is_empty() {
        object.insert(
            "stackTrace".to_owned(),
            JsonValue::String(failure.stack_trace.clone()),
        );
    }
    if let Some(attributes) = failure.encoded_attributes.as_ref() {
        object.insert("encodedAttributes".to_owned(), payload_json(attributes));
    }
    if let Some(cause) = failure.cause.as_deref() {
        object.insert("cause".to_owned(), temporal_failure_json(cause, false));
    }
    if let Some(info) = failure.failure_info.as_ref() {
        use failure_proto::failure::FailureInfo;
        let (name, value) = match info {
            FailureInfo::ApplicationFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_string(&mut value, "type", &info.r#type);
                insert_bool(&mut value, "nonRetryable", info.non_retryable);
                insert_payloads(&mut value, "details", info.details.as_ref());
                insert_duration(&mut value, "nextRetryDelay", info.next_retry_delay.as_ref());
                insert_enum::<enums_proto::ApplicationErrorCategory>(
                    &mut value,
                    "category",
                    info.category,
                );
                ("applicationFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::TimeoutFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_enum::<enums_proto::TimeoutType>(
                    &mut value,
                    "timeoutType",
                    info.timeout_type,
                );
                insert_payloads(
                    &mut value,
                    "lastHeartbeatDetails",
                    info.last_heartbeat_details.as_ref(),
                );
                ("timeoutFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::CanceledFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_payloads(&mut value, "details", info.details.as_ref());
                insert_string(&mut value, "identity", &info.identity);
                ("canceledFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::TerminatedFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_string(&mut value, "identity", &info.identity);
                ("terminatedFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::ServerFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_bool(&mut value, "nonRetryable", info.non_retryable);
                ("serverFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::ResetWorkflowFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_payloads(
                    &mut value,
                    "lastHeartbeatDetails",
                    info.last_heartbeat_details.as_ref(),
                );
                ("resetWorkflowFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::ActivityFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_i64(&mut value, "scheduledEventId", info.scheduled_event_id);
                insert_i64(&mut value, "startedEventId", info.started_event_id);
                insert_string(&mut value, "identity", &info.identity);
                if let Some(activity_type) = info.activity_type.as_ref() {
                    value.insert(
                        "activityType".to_owned(),
                        json!({"name": activity_type.name}),
                    );
                }
                insert_string(&mut value, "activityId", &info.activity_id);
                insert_enum::<enums_proto::RetryState>(&mut value, "retryState", info.retry_state);
                ("activityFailureInfo", JsonValue::Object(value))
            }
            FailureInfo::ChildWorkflowExecutionFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_string(&mut value, "namespace", &info.namespace);
                if let Some(execution) = info.workflow_execution.as_ref() {
                    value.insert(
                        "workflowExecution".to_owned(),
                        json!({
                            "workflowId": execution.workflow_id,
                            "runId": execution.run_id,
                        }),
                    );
                }
                if let Some(workflow_type) = info.workflow_type.as_ref() {
                    value.insert(
                        "workflowType".to_owned(),
                        json!({"name": workflow_type.name}),
                    );
                }
                insert_i64(&mut value, "initiatedEventId", info.initiated_event_id);
                insert_i64(&mut value, "startedEventId", info.started_event_id);
                insert_enum::<enums_proto::RetryState>(&mut value, "retryState", info.retry_state);
                (
                    "childWorkflowExecutionFailureInfo",
                    JsonValue::Object(value),
                )
            }
            FailureInfo::NexusOperationExecutionFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_i64(&mut value, "scheduledEventId", info.scheduled_event_id);
                insert_string(&mut value, "endpoint", &info.endpoint);
                insert_string(&mut value, "service", &info.service);
                insert_string(&mut value, "operation", &info.operation);
                insert_string(&mut value, "operationId", &info.operation_id);
                insert_string(&mut value, "operationToken", &info.operation_token);
                (
                    "nexusOperationExecutionFailureInfo",
                    JsonValue::Object(value),
                )
            }
            FailureInfo::NexusHandlerFailureInfo(info) => {
                let mut value = JsonMap::new();
                insert_string(&mut value, "type", &info.r#type);
                insert_enum::<enums_proto::NexusHandlerErrorRetryBehavior>(
                    &mut value,
                    "retryBehavior",
                    info.retry_behavior,
                );
                ("nexusHandlerFailureInfo", JsonValue::Object(value))
            }
        };
        object.insert(name.to_owned(), value);
    }
    JsonValue::Object(object)
}

fn payload_json(payload: &common_proto::Payload) -> JsonValue {
    let mut object = JsonMap::new();
    if !payload.metadata.is_empty() {
        object.insert(
            "metadata".to_owned(),
            JsonValue::Object(
                payload
                    .metadata
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.clone(),
                            JsonValue::String(
                                base64::engine::general_purpose::STANDARD.encode(value),
                            ),
                        )
                    })
                    .collect(),
            ),
        );
    }
    if !payload.data.is_empty() {
        object.insert(
            "data".to_owned(),
            JsonValue::String(base64::engine::general_purpose::STANDARD.encode(&payload.data)),
        );
    }
    if !payload.external_payloads.is_empty() {
        object.insert(
            "externalPayloads".to_owned(),
            JsonValue::Array(
                payload
                    .external_payloads
                    .iter()
                    .map(|details| json!({"sizeBytes": details.size_bytes.to_string()}))
                    .collect(),
            ),
        );
    }
    JsonValue::Object(object)
}

fn insert_payloads(
    object: &mut JsonMap<String, JsonValue>,
    name: &str,
    payloads: Option<&common_proto::Payloads>,
) {
    if let Some(payloads) = payloads {
        object.insert(
            name.to_owned(),
            json!({
                "payloads": payloads.payloads.iter().map(payload_json).collect::<Vec<_>>()
            }),
        );
    }
}

fn insert_duration(
    object: &mut JsonMap<String, JsonValue>,
    name: &str,
    duration: Option<&prost_types::Duration>,
) {
    if let Some(duration) = duration {
        let value = if duration.nanos == 0 {
            format!("{}s", duration.seconds)
        } else {
            let fractional = format!("{:09}", duration.nanos.unsigned_abs());
            let fractional = fractional.trim_end_matches('0');
            if duration.seconds == 0 && duration.nanos < 0 {
                format!("-0.{fractional}s")
            } else {
                format!("{}.{fractional}s", duration.seconds)
            }
        };
        object.insert(name.to_owned(), JsonValue::String(value));
    }
}

fn insert_string(object: &mut JsonMap<String, JsonValue>, name: &str, value: &str) {
    if !value.is_empty() {
        object.insert(name.to_owned(), JsonValue::String(value.to_owned()));
    }
}

fn insert_bool(object: &mut JsonMap<String, JsonValue>, name: &str, value: bool) {
    if value {
        object.insert(name.to_owned(), JsonValue::Bool(value));
    }
}

fn insert_i64(object: &mut JsonMap<String, JsonValue>, name: &str, value: i64) {
    if value != 0 {
        object.insert(name.to_owned(), JsonValue::String(value.to_string()));
    }
}

trait ProtoEnumName: TryFrom<i32> {
    fn proto_name(&self) -> &'static str;
}

impl ProtoEnumName for enums_proto::ApplicationErrorCategory {
    fn proto_name(&self) -> &'static str {
        self.as_str_name()
    }
}

impl ProtoEnumName for enums_proto::TimeoutType {
    fn proto_name(&self) -> &'static str {
        self.as_str_name()
    }
}

impl ProtoEnumName for enums_proto::RetryState {
    fn proto_name(&self) -> &'static str {
        self.as_str_name()
    }
}

impl ProtoEnumName for enums_proto::NexusHandlerErrorRetryBehavior {
    fn proto_name(&self) -> &'static str {
        self.as_str_name()
    }
}

fn insert_enum<E>(object: &mut JsonMap<String, JsonValue>, name: &str, value: i32)
where
    E: ProtoEnumName,
{
    if value != 0
        && let Ok(value) = E::try_from(value)
    {
        object.insert(
            name.to_owned(),
            JsonValue::String(value.proto_name().to_owned()),
        );
    }
}

fn record_terminal(
    target: &ResolvedTarget,
    endpoint: &str,
    method: &str,
    outcome: &str,
    duration: StdDuration,
) {
    record_nexus_request(&target.namespace, method, outcome, endpoint);
    record_nexus_latency(&target.namespace, method, outcome, endpoint, duration);
    record_service_request(&target.namespace, method);
}

#[derive(Clone, Debug, PartialEq)]
struct HandlerError {
    error_type: String,
    message: String,
    failure: Option<NexusFailure>,
    retryable_override: Option<bool>,
    worker_source: bool,
}

impl HandlerError {
    // No worker has received the task when initialization runs out of
    // time. Both operations leave the failure source unset.
    // service/frontend/nexus_handler.go:450-455,669-674,
    // common/nexus/failure.go:415-422 @ v1.32.0
    fn matching_timeout() -> Self {
        Self::upstream_timeout("request timeout")
    }

    fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            failure: None,
            retryable_override: None,
            worker_source: false,
        }
    }

    fn from_failure(error_type: impl Into<String>, failure: NexusFailure) -> Self {
        Self {
            error_type: error_type.into(),
            message: String::new(),
            failure: Some(failure),
            retryable_override: None,
            worker_source: false,
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new("BAD_REQUEST", message)
    }

    fn unauthorized(message: impl Into<String>) -> Self {
        Self::new("UNAUTHORIZED", message)
    }

    fn unauthenticated(message: impl Into<String>) -> Self {
        Self::new("UNAUTHENTICATED", message)
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self::new("NOT_FOUND", message)
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::new("INTERNAL", message)
    }

    fn upstream_timeout(message: impl Into<String>) -> Self {
        Self::new("UPSTREAM_TIMEOUT", message)
    }

    fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable_override = Some(retryable);
        self
    }

    fn with_retryable_override(mut self, retryable: Option<bool>) -> Self {
        self.retryable_override = retryable;
        self
    }

    fn with_worker_source(mut self) -> Self {
        self.worker_source = true;
        self
    }

    fn into_response(self, caller_failure_support: bool) -> NexusHttpResponse {
        let status = match self.error_type.as_str() {
            "BAD_REQUEST" => 400,
            "REQUEST_TIMEOUT" => 408,
            "CONFLICT" => 409,
            "UNAUTHENTICATED" => 401,
            "UNAUTHORIZED" => 403,
            "NOT_FOUND" => 404,
            "RESOURCE_EXHAUSTED" => 429,
            "INTERNAL" => 500,
            "NOT_IMPLEMENTED" => 501,
            "UNAVAILABLE" => 503,
            "UPSTREAM_TIMEOUT" => 520,
            _ => 500,
        };
        let mut failure = self.failure.unwrap_or_else(|| NexusFailure {
            message: self.message,
            stack_trace: String::new(),
            metadata: Some(BTreeMap::from([(
                "type".to_owned(),
                "nexus.HandlerError".to_owned(),
            )])),
            details: Some(handler_error_details(
                &self.error_type,
                self.retryable_override,
                None,
            )),
            cause: None,
        });
        if !caller_failure_support && let Some(cause) = failure.cause.take() {
            failure = *cause;
        }
        let mut headers = vec![("Content-Type".to_owned(), b"application/json".to_vec())];
        if let Some(retryable) = self.retryable_override {
            headers.push((
                RETRYABLE_HEADER.to_owned(),
                retryable.to_string().into_bytes(),
            ));
        }
        if self.worker_source {
            headers.push((FAILURE_SOURCE_HEADER.to_owned(), b"worker".to_vec()));
        }
        NexusHttpResponse {
            status,
            headers,
            body: serde_json::to_vec(&failure).unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tokeira_runtime::nexus::InMemoryNexusEndpointStore;

    use crate::namespace_cache::{InMemoryNamespaceCache, ResolvedNamespace};

    use super::*;
    use tokeira_runtime::{nexus_content_headers, nexus_content_type_header, parse_media_type};

    #[derive(Debug)]
    struct RecordingAuthorizer {
        decision: NexusAuthorizationDecision,
        targets: Mutex<Vec<NexusAuthorizationTarget>>,
    }

    #[async_trait]
    impl NexusHttpAuthorizer for RecordingAuthorizer {
        async fn authorize(
            &self,
            target: &NexusAuthorizationTarget,
            _headers: &[(String, String)],
        ) -> NexusAuthorizationDecision {
            self.targets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(target.clone());
            self.decision.clone()
        }
    }

    fn start_request(path: String, body: Vec<u8>) -> NexusHttpRequest {
        NexusHttpRequest {
            method: "POST".to_owned(),
            path,
            query: None,
            content_headers: nexus_content_type_header(Some("application/json")),
            headers: vec![],
            body,
            body_too_large: false,
            body_read_failed: false,
        }
    }

    #[test]
    fn matching_lookup_timeout_has_no_worker_source() {
        let response = HandlerError::matching_timeout().into_response(true);
        assert_eq!(response.status, 520);
        assert!(
            !response
                .headers
                .iter()
                .any(|(name, _)| name == FAILURE_SOURCE_HEADER)
        );
        let body: JsonValue = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["message"], "request timeout");
        assert_eq!(body["details"]["type"], "UPSTREAM_TIMEOUT");
    }

    #[tokio::test]
    async fn missing_request_timeout_gives_http_dispatch_the_full_matching_minute() {
        #[derive(Debug)]
        struct FixedClock;
        impl Clock for FixedClock {
            fn now(&self) -> OffsetDateTime {
                OffsetDateTime::UNIX_EPOCH
            }
        }

        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        let broker = NexusTaskBroker::default();
        let handler = NexusHttpHandler::new(
            namespaces,
            Arc::new(InMemoryNexusEndpointStore::new()),
            broker.clone(),
            NexusHttpWaiterRegistry::default(),
            Arc::new(RecordingAuthorizer {
                decision: NexusAuthorizationDecision::Allow,
                targets: Mutex::new(Vec::new()),
            }),
        )
        .with_clock(Arc::new(FixedClock));
        let request = start_request(
            "/namespaces/default/task-queues/queue/nexus-services/service/operation".to_owned(),
            b"\"input\"".to_vec(),
        );
        let task = tokio::select! {
            biased;
            response = handler.handle(request) => panic!("dispatch ended before handout: {response:?}"),
            task = broker.poll(
                tokeira_types::DEFAULT_NAMESPACE_ID,
                TaskQueueName("queue".to_owned()),
                std::time::Duration::from_secs(1),
            ) => task.unwrap(),
        };
        let NexusTaskRequest::Http(http) = task.request else {
            panic!("expected an HTTP task");
        };
        assert_eq!(http.dispatch_deadline - FixedClock.now(), Duration::MINUTE);
    }

    #[test]
    fn completion_failure_distinguishes_absent_empty_and_null_fields() {
        assert!(completion_failure(b"{}").unwrap().failure_info.is_none());
        for (body, has_details) in [
            (br#"{"metadata":{}}"#.as_slice(), false),
            (br#"{"details":null}"#.as_slice(), true),
        ] {
            let Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(info)) =
                completion_failure(body).unwrap().failure_info
            else {
                panic!("expected NexusFailure")
            };
            assert_eq!(info.r#type, "NexusFailure");
            assert_eq!(info.details.is_some(), has_details);
            if let Some(details) = info.details {
                assert_eq!(details.payloads[0].data, body);
            }
        }
    }

    #[test]
    fn loopback_and_native_worker_failures_share_the_history_depth_limit() {
        let mut failure = failure_proto::Failure::default();
        for depth in 1..=110 {
            if matches!(depth, 90 | 91 | 110) {
                let local = tokeira_runtime::NexusCompletionFailureBody {
                    message: "failed".into(),
                    failure: tokeira_proto::conversions::common::failure_to_payload(&failure),
                };
                assert_eq!(completion_failure(&local.encode()).is_ok(), depth == 90);
                let start = nexus_v1::StartOperationResponse {
                    variant: Some(nexus_v1::start_operation_response::Variant::Failure(
                        failure.clone(),
                    )),
                };
                assert_eq!(
                    crate::translate::nexus::proto_start_response_to_resolution(
                        start,
                        &Default::default()
                    )
                    .is_ok(),
                    depth == 90
                );
            }
            failure = failure_proto::Failure {
                cause: Some(Box::new(failure)),
                ..Default::default()
            };
        }
    }

    #[test]
    fn completion_failure_unwraps_only_the_transport_error_and_retains_the_chain() {
        let attributes = payload_with_encoding("json/plain", b"42".to_vec());
        let handler = failure_proto::Failure {
            message: "handler failed".into(),
            stack_trace: "handler stack".into(),
            failure_info: Some(
                failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(
                    failure_proto::NexusHandlerFailureInfo {
                        r#type: "BAD_REQUEST".into(),
                        retry_behavior: enums_proto::NexusHandlerErrorRetryBehavior::NonRetryable
                            as i32,
                    },
                ),
            ),
            encoded_attributes: Some(attributes),
            cause: Some(Box::new(failure_proto::Failure {
                message: "bad amount".into(),
                failure_info: Some(failure_proto::failure::FailureInfo::ApplicationFailureInfo(
                    failure_proto::ApplicationFailureInfo {
                        r#type: "Amount".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        };
        let body = json!({
            "metadata": {"type": "nexus.OperationError", "unwrap-error": "true"},
            "details": {"state": "failed"},
            "cause": temporal_failure_to_nexus(&handler)
        });
        assert_eq!(
            completion_failure(&serde_json::to_vec(&body).unwrap()).unwrap(),
            handler
        );
        assert!(completion_failure(br#"{"metadata":{"type":"nexus.HandlerError"},"details":{"encodedAttributes":"!"}}"#).is_err());
        assert!(
            completion_failure(
                br#"{"metadata":{"type":"nexus.OperationError"},"details":{"state":4}}"#
            )
            .is_err()
        );
    }

    #[test]
    fn handler_error_is_nexusrpc_failure() {
        let response = HandlerError::bad_request("bad input").into_response(false);
        assert_eq!(response.status, 400);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response.body)
                .expect("failure must be JSON"),
            serde_json::json!({
                "message": "bad input",
                "metadata": {"type": "nexus.HandlerError"},
                "details": {"type": "BAD_REQUEST"}
            })
        );
    }

    #[tokio::test]
    async fn http_dispatch_sees_a_just_created_endpoint() {
        let store = Arc::new(InMemoryNexusEndpointStore::new());
        let cache = Arc::new(InMemoryNamespaceCache::new());
        let namespace = ResolvedNamespace::default();
        cache.insert(namespace.clone()).await.unwrap();
        let handler = NexusHttpHandler::new(
            cache,
            store.clone(),
            Default::default(),
            Default::default(),
            Arc::new(PermissiveNexusHttpAuthorizer),
        );
        let endpoint = store
            .create(
                tokeira_runtime::NexusEndpointSpec {
                    name: "fresh".into(),
                    description: vec![],
                    target: NexusEndpointSpecTarget::Worker {
                        namespace_name: namespace.name,
                        namespace_id: namespace.namespace_id.0.to_string(),
                        task_queue: "queue".into(),
                    },
                },
                0,
            )
            .unwrap();
        let path = format!(
            "/nexus/endpoints/{}/services/service/operation",
            endpoint.id
        );
        assert!(
            matches!(handler.preprocess(&path).await,Ok(PreprocessedTarget::Endpoint(target)) if target.endpoint_name.as_deref()==Some("fresh"))
        );
        assert!(NexusHttpHandler::recognizes_path(
            "/namespaces/default/nexus/callback"
        ));
    }

    #[test]
    fn route_recognition_does_not_capture_grpc() {
        assert!(NexusHttpHandler::recognizes_path(
            "/namespaces/default/task-queues/tq/nexus-services/svc/op"
        ));
        assert!(NexusHttpHandler::recognizes_path(
            "/nexus/endpoints/id/services/svc/op"
        ));
        assert!(!NexusHttpHandler::recognizes_path(
            "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
        ));
    }

    #[test]
    fn request_timeout_parser_matches_nexus_duration_grammar() {
        for (value, milliseconds) in [("1ms", 1), ("1.5s", 1_500), ("2m", 120_000)] {
            let headers = vec![("Request-Timeout".to_owned(), value.to_owned())];
            assert_eq!(
                parse_request_timeout(&headers)
                    .expect("valid timeout")
                    .expect("timeout present")
                    .whole_milliseconds(),
                milliseconds
            );
        }
        let headers = vec![("Request-Timeout".to_owned(), "1h".to_owned())];
        assert!(parse_request_timeout(&headers).is_err());
    }

    // Security F1: an unauthenticated `Request-Timeout` header must never reach a
    // panicking duration/datetime constructor — the process runs `panic = "abort"`, so
    // a panic on this pre-authorization path is a whole-node denial of service.
    #[test]
    fn request_timeout_rejects_out_of_range_values_without_panicking() {
        // ~20 digits exceeds i64::MAX seconds; a 400-digit run rounds to f64 INFINITY.
        // Both panic in `Duration::seconds_f64`; both must be clean bad requests.
        let infinity = format!("{}s", "9".repeat(400));
        for value in ["10000000000000000000s", infinity.as_str()] {
            let headers = vec![("Request-Timeout".to_owned(), value.to_owned())];
            assert!(
                parse_request_timeout(&headers).is_err(),
                "expected bad request, not a panic, for {value:?}",
            );
        }
    }

    #[test]
    fn dispatch_deadline_saturates_on_caller_timeout_overflow() {
        // A large-but-valid caller timeout overflows `request_started + timeout`;
        // checked arithmetic must fall back to the dispatch-timeout bound, not panic.
        let now = OffsetDateTime::now_utc();
        let deadline = dispatch_deadline(now, Some(Duration::seconds(i64::MAX)), now);
        assert_eq!(deadline, now + DISPATCH_TIMEOUT);
    }

    // Security F2: a lone `"` satisfied the old balanced-quote guard and drove
    // `&value[1..0]`, a slice panic (→ abort). Quote-stripping must be total.
    #[test]
    fn nexus_link_rejects_lone_quote_parameter_without_panicking() {
        assert!(parse_link("<http://x>; type=\"").is_err());
        let link = parse_link("<http://x>; type=\"application/json\"").expect("valid link");
        assert_eq!(link.link_type, "application/json");
    }

    #[test]
    fn media_type_rejects_lone_quote_parameter_without_panicking() {
        assert!(parse_media_type("text/plain; charset=\"").is_none());
        let (media_type, parameters) =
            parse_media_type("text/plain; charset=\"utf-8\"").expect("valid media type");
        assert_eq!(media_type, "text/plain");
        assert_eq!(parameters["charset"], b"utf-8");
    }

    #[test]
    fn deprecated_cancel_path_uses_its_path_token() {
        let request = NexusHttpRequest {
            method: "POST".to_owned(),
            path: String::new(),
            query: Some("token=query".to_owned()),
            content_headers: NexusContentHeaders::new(),
            headers: vec![(OPERATION_TOKEN_HEADER.to_owned(), "header".to_owned())],
            body: Vec::new(),
            body_too_large: false,
            body_read_failed: false,
        };
        let operation = parse_operation(
            &request,
            &[
                "service".to_owned(),
                "operation".to_owned(),
                "path".to_owned(),
                "cancel".to_owned(),
            ],
        )
        .expect("deprecated route must parse");
        assert!(matches!(
            operation,
            ParsedOperation::Cancel {
                operation_token,
                token_from_header: false,
                ..
            } if operation_token == "path"
        ));
    }

    // Feature: edge-nexus-http-dispatch, Property 1: route recognition and
    // operation parsing preserve every valid caller-selected segment.
    proptest! {
        #[test]
        fn property_route_resolution_and_delegation(
            namespace in "[a-z0-9_-]{1,24}",
            task_queue in "[a-z0-9_-]{1,24}",
            service in "[a-z0-9_-]{1,24}",
            operation in "[a-z0-9_-]{1,24}",
        ) {
            let path = format!(
                "/namespaces/{namespace}/task-queues/{task_queue}/nexus-services/{service}/{operation}"
            );
            prop_assert!(NexusHttpHandler::recognizes_path(&path));
            let segments = raw_segments(&path);
            prop_assert_eq!(decode_outer_segment(&segments[1]).expect("namespace"), namespace);
            prop_assert_eq!(decode_outer_segment(&segments[3]).expect("task queue"), task_queue);

            let request = start_request(path, Vec::new());
            let parsed = parse_operation(&request, &segments[5..]).expect("operation route");
            prop_assert!(
                matches!(
                    parsed,
                    ParsedOperation::Start {
                        service: parsed_service,
                        operation: parsed_operation,
                        ..
                    } if parsed_service == service && parsed_operation == operation
                ),
                "start route fields changed during parsing"
            );
            prop_assert!(!NexusHttpHandler::recognizes_path(
                "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
            ));
        }
    }

    // Feature: edge-nexus-http-dispatch, Property 2: HTTP Start translation
    // preserves Nexus metadata while keeping content and callback headers scoped.
    proptest! {
        #[test]
        fn property_start_request_translation_preserves_fields(
            service in "[a-z]{1,12}",
            operation in "[a-z]{1,12}",
            request_id in "[a-z0-9_-]{1,16}",
            body in proptest::collection::vec(any::<u8>(), 0..128),
        ) {
            let request = NexusHttpRequest {
                method: "POST".to_owned(),
                path: String::new(),
                query: Some("callback=https%3A%2F%2Fcallback.example%2Fcomplete".to_owned()),
                content_headers: nexus_content_type_header(Some("application/json")),
                headers: vec![
                    ("Nexus-Request-Id".to_owned(), request_id.clone()),
                    ("Nexus-Callback-Token".to_owned(), "callback-secret".to_owned()),
                    (
                        "Temporal-Nexus-Failure-Support".to_owned(),
                        "true".to_owned(),
                    ),
                    ("X-General".to_owned(), "general-value".to_owned()),
                ],
                body: body.clone(),
                body_too_large: false,
                body_read_failed: false,
            };
            let parsed_operation = ParsedOperation::Start {
                service: service.clone(),
                operation: operation.clone(),
                links: vec![NexusTaskLink {
                    url: "temporal://namespace/workflow/id".to_owned(),
                    link_type: "type.example/link".to_owned(),
                }],
                request_timeout: Some(Duration::seconds(10)),
            };
            let target = ResolvedTarget {
                namespace: "default".to_owned(),
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                namespace_state: NamespaceState::Registered,
                task_queue: "queue".to_owned(),
                endpoint_name: None,
                api_name: NAMESPACE_API,
                operation_path: Vec::new(),
            };
            let mut translated = build_worker_request(
                &request,
                &parsed_operation,
                &target,
                OffsetDateTime::UNIX_EPOCH,
                true,
            );
            let payload = http_body_to_payload(&request).expect("payload");
            if let NexusHttpTaskRequestVariant::StartOperation { payload: slot, .. } =
                &mut translated.variant
            {
                *slot = Some(payload_to_domain(&payload));
            }

            prop_assert_eq!(translated.header.get("x-general"), Some(&"general-value".to_owned()));
            prop_assert!(!translated.header.contains_key("content-type"));
            prop_assert!(!translated.header.contains_key("nexus-callback-token"));
            prop_assert!(!translated.header.contains_key(FAILURE_SUPPORT_HEADER));
            prop_assert!(translated.temporal_failure_responses);
            match translated.variant {
                NexusHttpTaskRequestVariant::StartOperation {
                    service: actual_service,
                    operation: actual_operation,
                    request_id: actual_request_id,
                    callback,
                    payload,
                    callback_header,
                    links,
                } => {
                    prop_assert_eq!(actual_service, service);
                    prop_assert_eq!(actual_operation, operation);
                    prop_assert_eq!(actual_request_id, request_id);
                    prop_assert_eq!(callback, "https://callback.example/complete");
                    prop_assert_eq!(payload.expect("payload").data, body);
                    prop_assert_eq!(callback_header.get("token"), Some(&"callback-secret".to_owned()));
                    prop_assert_eq!(links.len(), 1);
                }
                other => panic!("unexpected request variant: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn nul_namespace_in_nexus_path_is_absent_without_a_cache_lookup() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::active("ns\0"))
            .await
            .unwrap();
        let handler = NexusHttpHandler::new(
            namespaces,
            Arc::new(InMemoryNexusEndpointStore::new()),
            NexusTaskBroker::default(),
            NexusHttpWaiterRegistry::default(),
            Arc::new(RecordingAuthorizer {
                decision: NexusAuthorizationDecision::Deny { reason: None },
                targets: Mutex::new(Vec::new()),
            }),
        );
        let response = handler
            .handle(start_request(
                "/namespaces/ns%00/task-queues/queue/nexus-services/service/operation".into(),
                Vec::new(),
            ))
            .await;
        assert_eq!(response.status, 404);
        let failure: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(failure["message"], r#"namespace not found: "ns\x00""#);
    }

    #[tokio::test]
    async fn overlong_namespace_precedes_nexus_authorization() {
        let policy = Arc::new(RecordingAuthorizer {
            decision: NexusAuthorizationDecision::Deny { reason: None },
            targets: Mutex::new(Vec::new()),
        });
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let at_limit = "é".repeat(500);
        namespaces
            .insert(ResolvedNamespace::active(&at_limit))
            .await
            .unwrap();
        let handler = NexusHttpHandler::new(
            namespaces,
            Arc::new(InMemoryNexusEndpointStore::new()),
            NexusTaskBroker::default(),
            NexusHttpWaiterRegistry::default(),
            policy.clone(),
        );
        let name = "%C3%A9".repeat(500);
        let response = handler
            .handle(start_request(
                format!("/namespaces/{name}x/task-queues/queue/nexus-services/service/operation"),
                Vec::new(),
            ))
            .await;
        assert_eq!(response.status, 400);
        let failure: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(failure["message"], "Namespace length exceeds limit.");
        assert!(policy.targets.lock().unwrap().is_empty());

        let response = handler
            .handle(start_request(
                format!("/namespaces/{name}/task-queues/queue/nexus-services/service/operation"),
                Vec::new(),
            ))
            .await;
        assert_eq!(response.status, 403);
        let targets = policy.targets.lock().unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].namespace, at_limit);
    }

    #[tokio::test]
    async fn authentication_failure_uses_nexus_unauthenticated_shape() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .expect("namespace");
        let handler = NexusHttpHandler::new(
            namespaces,
            Arc::new(InMemoryNexusEndpointStore::new()),
            NexusTaskBroker::default(),
            NexusHttpWaiterRegistry::default(),
            Arc::new(RecordingAuthorizer {
                decision: NexusAuthorizationDecision::Unauthenticated,
                targets: Mutex::new(Vec::new()),
            }),
        );
        let response = handler
            .handle(start_request(
                "/namespaces/default/task-queues/queue/nexus-services/service/operation".to_owned(),
                b"\"input\"".to_vec(),
            ))
            .await;

        assert_eq!(response.status, 401);
        let failure: serde_json::Value =
            serde_json::from_slice(&response.body).expect("failure JSON");
        assert_eq!(failure["message"], "unauthorized");
        assert_eq!(failure["details"]["type"], "UNAUTHENTICATED");
    }

    /// A namespace in any state resolves, and its state is checked once the
    /// caller is authorized: a deleted namespace is a bad request with no
    /// detail, and a deprecated one is dispatched to
    /// (`nexus_handler.go:160-184`; `common/nexus/failure.go:314-337 @ v1.31.0`).
    #[tokio::test]
    async fn namespace_state_is_checked_after_authorization() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        let deleted = ResolvedNamespace {
            state: NamespaceState::Deleted,
            ..ResolvedNamespace::active("deleted")
        };
        for namespace in [
            deleted.clone(),
            ResolvedNamespace {
                state: NamespaceState::Deprecated,
                ..ResolvedNamespace::active("deprecated")
            },
        ] {
            namespaces.insert(namespace).await.expect("namespace");
        }
        let endpoints = Arc::new(InMemoryNexusEndpointStore::new());
        let endpoint = endpoints
            .create(
                tokeira_runtime::nexus::NexusEndpointSpec {
                    name: "to-deleted".to_owned(),
                    description: Vec::new(),
                    target: tokeira_runtime::nexus::NexusEndpointSpecTarget::Worker {
                        namespace_name: "deleted".to_owned(),
                        namespace_id: deleted.namespace_id.0.to_string(),
                        task_queue: "queue".to_owned(),
                    },
                },
                0,
            )
            .expect("endpoint");
        let handler = |decision| {
            let authorizer = Arc::new(RecordingAuthorizer {
                decision,
                targets: Mutex::new(Vec::new()),
            });
            (
                NexusHttpHandler::new(
                    namespaces.clone(),
                    endpoints.clone(),
                    NexusTaskBroker::default(),
                    NexusHttpWaiterRegistry::default(),
                    authorizer.clone(),
                ),
                authorizer,
            )
        };
        let by_namespace = |namespace: &str| {
            format!("/namespaces/{namespace}/task-queues/queue/nexus-services/service/operation")
        };
        let failure = |response: &NexusHttpResponse| -> serde_json::Value {
            serde_json::from_slice(&response.body).expect("failure JSON")
        };

        // Both routes refuse the deleted namespace after asking the authorizer.
        for path in [
            by_namespace("deleted"),
            format!(
                "/nexus/endpoints/{}/services/service/operation",
                endpoint.id
            ),
        ] {
            let (handler, authorizer) = handler(NexusAuthorizationDecision::Allow);
            let response = handler
                .handle(start_request(path, b"\"input\"".to_vec()))
                .await;
            assert_eq!(response.status, 400);
            let failure = failure(&response);
            assert_eq!(failure["message"], "bad request");
            assert_eq!(failure["details"]["type"], "BAD_REQUEST");
            let targets = authorizer
                .targets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            assert_eq!(targets.len(), 1);
            assert_eq!(targets[0].namespace, "deleted");
        }

        // A caller without access learns nothing about the state.
        let (denying, _) = handler(NexusAuthorizationDecision::Deny { reason: None });
        let response = denying
            .handle(start_request(
                by_namespace("deleted"),
                b"\"input\"".to_vec(),
            ))
            .await;
        assert_eq!(failure(&response)["details"]["type"], "UNAUTHORIZED");

        // A deprecated namespace passes the check: the request goes on to the
        // input check that follows it.
        let (handler, _) = handler(NexusAuthorizationDecision::Allow);
        let mut oversized = start_request(by_namespace("deprecated"), Vec::new());
        oversized.body_too_large = true;
        let response = handler.handle(oversized.clone()).await;
        assert_eq!(response.status, 400);
        assert_eq!(failure(&response)["message"], "invalid input");

        // The client's version stands between the two
        // (`service/frontend/nexus_handler.go:181-184,247-251 @ v1.32.0`).
        let refusal = "Client version 2.0.0 is not supported. Server supports Nexus-go-sdk \
                       versions: <2.0.0";
        for (namespace, version, message) in [
            ("deleted", "2.0.0", "bad request"),
            ("deprecated", "2.0.0", refusal),
            ("deprecated", "1.99.99", "invalid input"),
        ] {
            let mut request = oversized.clone();
            request.path = by_namespace(namespace);
            request
                .headers
                .push(("User-Agent".to_owned(), format!("Nexus-go-sdk/v{version}")));
            let response = handler.handle(request).await;
            assert_eq!(response.status, 400);
            let failure = failure(&response);
            assert_eq!(failure["message"], message, "{namespace} {version}");
            assert_eq!(failure["details"]["type"], "BAD_REQUEST");
        }
    }

    #[test]
    fn a_sync_result_wraps_unrecognized_encodings_and_extra_json_metadata() {
        let payload = |metadata: &[(&str, &[u8])]| common_proto::Payload {
            metadata: metadata
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.to_vec()))
                .collect(),
            data: vec![0xc3, 0x28],
            ..Default::default()
        };
        for sent in [
            payload(&[("encoding", b"json/plain\xff")]),
            payload(&[("encoding", b"json/plain"), ("key-id", b"\xff\x00")]),
        ] {
            let response = payload_to_http(Some(&sent));
            assert!(response.headers.iter().any(|(name, value)| {
                name == "Content-type" && value == b"application/x-temporal-payload"
            }));
            assert_eq!(
                common_proto::Payload::decode(response.body.as_slice()).expect("payload"),
                sent
            );
        }
    }

    /// A message type is written with Go's `%q` quoting and read back as Go's
    /// `mime.ParseMediaType` reads it, so one with a quote or a backslash
    /// comes back as it was, and a byte that isn't UTF-8 arrives as the text
    /// of its escape, as it does from v1.32.0.
    #[test]
    fn a_message_type_is_quoted_as_go_quotes_it() {
        let payload = |encoding: &[u8], message_type: &[u8]| common_proto::Payload {
            metadata: BTreeMap::from([
                ("encoding".to_owned(), encoding.to_vec()),
                ("messageType".to_owned(), message_type.to_vec()),
            ]),
            data: b"{}".to_vec(),
            ..Default::default()
        };
        for (sent, content_type, received) in [
            (
                payload(b"binary/protobuf", b"pkg.Msg"),
                r#"application/x-protobuf; message-type="pkg.Msg""#,
                &b"pkg.Msg"[..],
            ),
            (
                payload(b"json/protobuf", br#"a"b\c"#),
                r#"application/json; format=protobuf; message-type="a\"b\\c""#,
                br#"a"b\c"#,
            ),
            (
                payload(b"json/protobuf", b"pkg.\xff"),
                r#"application/json; format=protobuf; message-type="pkg.\xff""#,
                br"pkg.\xff",
            ),
        ] {
            let response = payload_to_http(Some(&sent));
            assert_eq!(
                response
                    .headers
                    .iter()
                    .find(|(name, _)| name == "Content-type")
                    .map(|(_, value)| value.as_slice()),
                Some(content_type.as_bytes())
            );
            assert_eq!(response.body, sent.data);
            let mut request = start_request(String::new(), response.body.clone());
            request.content_headers = nexus_content_type_header(Some(content_type));
            let read = http_body_to_payload(&request).expect("payload");
            assert_eq!(read.metadata["encoding"], sent.metadata["encoding"]);
            assert_eq!(read.metadata["messageType"], received);
        }
    }

    // A quoted parameter is read whole, `;` inside it included, and an unclosed
    // quote makes the content type unreadable, which holds the body as
    // `unknown/nexus-content`, as `mime.ParseMediaType` and v1.32.0 read them.
    #[test]
    fn a_quoted_parameter_is_read_whole() {
        let read = |content_type: &str| {
            let mut request = start_request(String::new(), b"{}".to_vec());
            request.content_headers = nexus_content_type_header(Some(content_type));
            http_body_to_payload(&request).expect("payload").metadata
        };
        let metadata = read(r#"application/json; format=protobuf; message-type="a;b""#);
        assert_eq!(metadata["encoding"], b"json/protobuf");
        assert_eq!(metadata["messageType"], b"a;b");

        let unclosed = r#"application/x-protobuf; message-type="abc"#;
        assert_eq!(
            read(unclosed),
            BTreeMap::from([
                ("encoding".to_owned(), b"unknown/nexus-content".to_vec()),
                ("type".to_owned(), unclosed.as_bytes().to_vec()),
            ])
        );
    }

    #[test]
    fn incoming_media_type_and_extended_charset_use_go_lowercase() {
        let mut request = start_request(String::new(), b"{}".to_vec());
        request.content_headers = nexus_content_type_header(Some(
            "applİcation/json; format=protobuf; message-type*=\"us-ascİİ''pkg.Msg\"",
        ));
        let payload = http_body_to_payload(&request).unwrap();
        assert_eq!(payload.metadata["encoding"], b"json/protobuf");
        assert_eq!(payload.metadata["messageType"], b"pkg.Msg");
    }

    #[test]
    fn converted_payload_limit_counts_public_proto_metadata() {
        let request = start_request(String::new(), vec![b'a'; MAX_NEXUS_PAYLOAD_BYTES - 10]);
        let payload = http_body_to_payload(&request).expect("payload");
        assert!(
            payload.encoded_len() > MAX_NEXUS_PAYLOAD_BYTES,
            "the public Payload representation, not the raw HTTP body, owns the limit"
        );
    }

    #[tokio::test]
    async fn start_limit_counts_an_empty_content_header() {
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        let broker = NexusTaskBroker::default();
        let handler = NexusHttpHandler::new(
            namespaces,
            Arc::new(InMemoryNexusEndpointStore::new()),
            broker.clone(),
            NexusHttpWaiterRegistry::default(),
            Arc::new(RecordingAuthorizer {
                decision: NexusAuthorizationDecision::Allow,
                targets: Mutex::new(Vec::new()),
            }),
        );
        let mut start = start_request(
            "/namespaces/default/task-queues/queue/nexus-services/service/operation".to_owned(),
            Vec::new(),
        );
        // The transport separates content from routing headers. Even an empty
        // first value becomes metadata (common/nexus/nexusrpc/api.go:53-62 and
        // common/nexus/payload_serializer.go:37-39,92-97 @ v1.32.0).
        let http = http::Request::builder()
            .header("Content-Type", "application/x-unknown")
            .header("Content-X", "")
            .body(())
            .unwrap();
        start.content_headers = nexus_content_headers(http.headers());
        // Go counts the value tag and zero length that prost omits.
        let metadata_size = http_body_to_payload(&start).unwrap().encoded_len() + 2;
        let limit = MAX_NEXUS_PAYLOAD_BYTES;
        for size in [limit - 1, limit, limit + 1] {
            let mut request = start.clone();
            // Just below 2 MiB the data field has a tag and a three-byte length.
            request.body.resize(size - metadata_size - 4, b'a');
            let payload = http_body_to_payload(&request).unwrap();
            assert_eq!(payload.metadata["x"], b"");
            assert_eq!(payload.encoded_len() + 2, size);
            assert_eq!(payload.go_size(), size);

            tokio::select! {
                biased;
                response = handler.handle(request) => {
                    assert!(size > limit, "refused {size} bytes");
                    assert_eq!(response.status, 400);
                    let failure: JsonValue = serde_json::from_slice(&response.body).unwrap();
                    assert_eq!(failure["message"], "input exceeds size limit");
                }
                task = broker.poll(
                    tokeira_types::DEFAULT_NAMESPACE_ID,
                    TaskQueueName("queue".to_owned()),
                    StdDuration::from_secs(1),
                ) => {
                    task.expect("start dispatched to worker");
                    assert!(size <= limit, "dispatched {size} bytes");
                }
            }
        }
    }

    // Feature: edge-nexus-http-dispatch, Property 3: current-route cancellation
    // uses header then query, while the deprecated route owns its path token.
    proptest! {
        #[test]
        fn property_cancel_operation_token_precedence(
            header_token in "[a-z0-9_-]{1,16}",
            query_token in "[a-z0-9_-]{1,16}",
            path_token in "[a-z0-9_-]{1,16}",
        ) {
            let mut request = NexusHttpRequest {
                method: "POST".to_owned(),
                path: String::new(),
                query: Some(format!("token={query_token}")),
                content_headers: NexusContentHeaders::new(),
                headers: vec![(OPERATION_TOKEN_HEADER.to_owned(), header_token.clone())],
                body: Vec::new(),
                body_too_large: false,
                body_read_failed: false,
            };
            let current = parse_operation(
                &request,
                &["service".to_owned(), "operation".to_owned(), "cancel".to_owned()],
            )
            .expect("current cancel route");
            prop_assert!(
                matches!(
                    current,
                    ParsedOperation::Cancel { operation_token, token_from_header: true, .. }
                        if operation_token == header_token
                ),
                "header token did not win on the current route"
            );

            request.headers.clear();
            let query = parse_operation(
                &request,
                &["service".to_owned(), "operation".to_owned(), "cancel".to_owned()],
            )
            .expect("query cancel route");
            prop_assert!(
                matches!(
                    query,
                    ParsedOperation::Cancel { operation_token, token_from_header: false, .. }
                        if operation_token == query_token
                ),
                "query token was not used when the header was absent"
            );

            request.headers.push((OPERATION_TOKEN_HEADER.to_owned(), header_token));
            let deprecated = parse_operation(
                &request,
                &[
                    "service".to_owned(),
                    "operation".to_owned(),
                    path_token.clone(),
                    "cancel".to_owned(),
                ],
            )
            .expect("deprecated cancel route");
            prop_assert!(
                matches!(
                    deprecated,
                    ParsedOperation::Cancel { operation_token, token_from_header: false, .. }
                        if operation_token == path_token
                ),
                "deprecated route did not retain its path token"
            );
        }
    }

    // Feature: edge-nexus-http-dispatch, Property 4: a waiter accepts exactly
    // one outcome and cannot be completed again after delivery.
    proptest! {
        #[test]
        fn property_http_waiter_single_delivery(operation_token in "[a-z0-9_-]{1,24}") {
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            runtime.block_on(async move {
                let registry = NexusHttpWaiterRegistry::default();
                let mut waiter = registry.register();
                let outcome = NexusHttpWorkerOutcome::Completed(nexus_v1::Response {
                    variant: Some(nexus_v1::response::Variant::StartOperation(
                        nexus_v1::StartOperationResponse {
                            variant: Some(
                                nexus_v1::start_operation_response::Variant::AsyncSuccess(
                                    nexus_v1::start_operation_response::Async {
                                        operation_token,
                                        ..Default::default()
                                    },
                                ),
                            ),
                        },
                    )),
                });
                prop_assert!(registry.complete(waiter.id(), outcome.clone()));
                prop_assert!(!registry.complete(waiter.id(), outcome.clone()));
                prop_assert_eq!(waiter.outcome().await.expect("outcome"), outcome);
                Ok(())
            })?;
        }
    }

    // Feature: edge-nexus-http-dispatch, Property 5: every completed/failed
    // worker outcome preserves the status, body and metadata of its response.
    proptest! {
        #[test]
        fn property_worker_outcome_response_serialization(
            payload in proptest::collection::vec(any::<u8>(), 0..128),
            metadata in proptest::collection::vec(any::<u8>(), 0..128),
            operation_token in "[a-z0-9_-]{1,24}",
            operation_state in "[a-z]{1,12}",
            error_type in prop_oneof![Just("BAD_REQUEST"), Just("UNAVAILABLE"), Just("INTERNAL")],
        ) {
            let operation = ParsedOperation::Start {
                service: "service".to_owned(),
                operation: "operation".to_owned(),
                links: Vec::new(),
                request_timeout: None,
            };
            let sync = nexus_v1::Response {
                variant: Some(nexus_v1::response::Variant::StartOperation(
                    nexus_v1::StartOperationResponse {
                        variant: Some(
                            nexus_v1::start_operation_response::Variant::SyncSuccess(
                                nexus_v1::start_operation_response::Sync {
                                    payload: Some(payload_with_encoding("binary/plain", payload.clone())),
                                    links: Vec::new(),
                                },
                            ),
                        ),
                    },
                )),
            };
            let (sync_response, sync_outcome) =
                completed_outcome_to_http(sync, &operation, false);
            prop_assert_eq!(sync_response.status, 200);
            prop_assert_eq!(&sync_response.body, &payload);
            prop_assert_eq!(sync_outcome, "sync_success");

            let mut opaque = payload_with_encoding("unknown/nexus-content", payload);
            opaque.metadata.insert("custom".into(), metadata.clone());
            opaque.metadata.insert("length".into(), b"wrong".to_vec());
            let response = payload_to_http(Some(&opaque));
            prop_assert_eq!(response.status, 200);
            prop_assert_eq!(response.body, opaque.data);
            prop_assert_eq!(response.headers, vec![
                ("Content-Length".to_owned(), sync_response.body.len().to_string().into_bytes()),
                ("Content-custom".to_owned(), metadata),
            ]);

            let asynchronous = nexus_v1::Response {
                variant: Some(nexus_v1::response::Variant::StartOperation(
                    nexus_v1::StartOperationResponse {
                        variant: Some(
                            nexus_v1::start_operation_response::Variant::AsyncSuccess(
                                nexus_v1::start_operation_response::Async {
                                    operation_token: operation_token.clone(),
                                    ..Default::default()
                                },
                            ),
                        ),
                    },
                )),
            };
            let (async_response, async_outcome) =
                completed_outcome_to_http(asynchronous, &operation, false);
            prop_assert_eq!(async_response.status, 201);
            let body: serde_json::Value =
                serde_json::from_slice(&async_response.body).expect("async response JSON");
            prop_assert_eq!(body["token"].as_str(), Some(operation_token.as_str()));
            prop_assert_eq!(body["state"].as_str(), Some("running"));
            prop_assert_eq!(async_outcome, "async_success");

            let operation_error = nexus_v1::Response {
                variant: Some(nexus_v1::response::Variant::StartOperation(
                    nexus_v1::StartOperationResponse {
                        variant: Some(
                            nexus_v1::start_operation_response::Variant::OperationError(
                                nexus_v1::UnsuccessfulOperationError {
                                    operation_state: operation_state.clone(),
                                    failure: Some(nexus_v1::Failure {
                                        message: "failed".to_owned(),
                                        details: b"{}".to_vec(),
                                        ..Default::default()
                                    }),
                                },
                            ),
                        ),
                    },
                )),
            };
            let (error_response, error_outcome) =
                completed_outcome_to_http(operation_error, &operation, true);
            prop_assert_eq!(error_response.status, 424);
            let carries_operation_state = error_response.headers.iter().any(|(name, value)| {
                name == OPERATION_STATE_HEADER && value == operation_state.as_bytes()
            });
            prop_assert!(carries_operation_state);
            prop_assert_eq!(error_outcome, "operation_error");

            let temporal_failure = failure_proto::Failure {
                message: "failed".to_owned(),
                ..Default::default()
            };
            let direct_failure = nexus_v1::Response {
                variant: Some(nexus_v1::response::Variant::StartOperation(
                    nexus_v1::StartOperationResponse {
                        variant: Some(
                            nexus_v1::start_operation_response::Variant::Failure(
                                temporal_failure.clone(),
                            ),
                        ),
                    },
                )),
            };
            let (failure_response, failure_outcome) =
                completed_outcome_to_http(direct_failure, &operation, true);
            prop_assert_eq!(failure_response.status, 424);
            prop_assert_eq!(failure_outcome, "failure");

            let cancel_operation = ParsedOperation::Cancel {
                service: "service".to_owned(),
                operation: "operation".to_owned(),
                operation_token: operation_token.clone(),
                request_timeout: None,
                token_from_header: true,
            };
            let (cancel_response, cancel_outcome) = completed_outcome_to_http(
                nexus_v1::Response {
                    variant: Some(nexus_v1::response::Variant::CancelOperation(
                        nexus_v1::CancelOperationResponse {},
                    )),
                },
                &cancel_operation,
                false,
            );
            prop_assert_eq!(cancel_response.status, 202);
            prop_assert_eq!(cancel_outcome, "success");

            let modern_failure = failure_proto::Failure {
                message: "handler failed".to_owned(),
                failure_info: Some(
                    failure_proto::failure::FailureInfo::NexusHandlerFailureInfo(
                        failure_proto::NexusHandlerFailureInfo {
                            r#type: error_type.to_owned(),
                            retry_behavior: 0,
                        },
                    ),
                ),
                ..Default::default()
            };
            let (modern_response, modern_outcome) =
                failed_outcome_to_http(None, Some(modern_failure), true);
            let modern_failure_source = modern_response.headers.iter().any(|(name, value)| {
                name == FAILURE_SOURCE_HEADER && value == b"worker"
            });
            prop_assert!(modern_failure_source);
            prop_assert_eq!(modern_outcome, format!("handler_error:{error_type}"));

            let (deprecated_response, deprecated_outcome) = failed_outcome_to_http(
                Some(nexus_v1::HandlerError {
                    error_type: error_type.to_owned(),
                    failure: Some(nexus_v1::Failure::default()),
                    retry_behavior: 0,
                }),
                None,
                false,
            );
            let deprecated_failure_source =
                deprecated_response.headers.iter().any(|(name, value)| {
                name == FAILURE_SOURCE_HEADER && value == b"worker"
            });
            prop_assert!(deprecated_failure_source);
            prop_assert_eq!(deprecated_outcome, format!("handler_error:{error_type}"));

            let (empty_response, empty_outcome) =
                completed_outcome_to_http(nexus_v1::Response::default(), &operation, false);
            prop_assert_eq!(empty_response.status, 500);
            prop_assert_eq!(empty_outcome, "handler_error:EMPTY_OUTCOME");
        }
    }

    // Feature: edge-nexus-http-dispatch, Property 6: authorization observes
    // the resolved target before invalid input can be converted or published.
    proptest! {
        #[test]
        fn property_authorization_precedes_payload_and_publication(
            reason in "[a-z ]{0,24}",
        ) {
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            runtime.block_on(async move {
                let namespaces = Arc::new(InMemoryNamespaceCache::new());
                namespaces
                    .insert(ResolvedNamespace::default())
                    .await
                    .expect("namespace");
                let broker = NexusTaskBroker::default();
                let authorizer = Arc::new(RecordingAuthorizer {
                    decision: NexusAuthorizationDecision::Deny {
                        reason: Some(reason.clone()),
                    },
                    targets: Mutex::new(Vec::new()),
                });
                let handler = NexusHttpHandler::new(
                    namespaces,
                    Arc::new(InMemoryNexusEndpointStore::new()),
                    broker.clone(),
                    NexusHttpWaiterRegistry::default(),
                    authorizer.clone(),
                );
                let mut request = start_request(
                    "/namespaces/default/task-queues/queue/nexus-services/service/operation"
                        .to_owned(),
                    Vec::new(),
                );
                request.body_too_large = true;
                let response = handler.handle(request).await;
                let body: serde_json::Value =
                    serde_json::from_slice(&response.body).expect("denial JSON");
                let expected = if reason.is_empty() {
                    "permission denied".to_owned()
                } else {
                    format!("permission denied: {reason}")
                };
                prop_assert_eq!(body["message"].as_str(), Some(expected.as_str()));
                let targets = authorizer
                    .targets
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                prop_assert_eq!(targets.len(), 1);
                prop_assert_eq!(targets[0].namespace.as_str(), "default");
                prop_assert_eq!(targets[0].api_name.as_str(), NAMESPACE_API);
                prop_assert!(
                    broker
                        .poll(
                            tokeira_types::DEFAULT_NAMESPACE_ID,
                            TaskQueueName("queue".to_owned()),
                            tokio::time::Duration::ZERO,
                        )
                        .await
                        .is_none()
                );
                Ok(())
            })?;
        }
    }
}
