//! Outbound Nexus HTTP client (`HttpNexusClient`) — the real implementation of
//! the [`crate::nexus::NexusHttpClient`] trait that tokeirad wires for
//! External-target Nexus endpoints.
//!
//! This sits on the **runtime** plane: it is a derived dispatch effect invoked by
//! `RuntimeDispatchPublisher::handle_schedule_nexus_operation` /
//! `handle_cancel_nexus_operation`. It owns no durable state; its outcomes flow
//! back through the existing `NexusResolution` → kernel-event path (history is
//! authority, AGENTS §3).
//!
//! An external callback travels with the caller's event link when a
//! template is configured (common/nexus/nexusrpc/client.go:260-279 @ v1.32.0).
//! Worker and system endpoints bypass this client. The publisher decides
//! whether to retry, so each call here makes one attempt.

mod failure;
mod failure_json;
mod media_type;
mod payload;
mod post_url;
mod redirect;
mod status;
mod tls;
pub use failure::{
    InvalidNexusCompletion, NexusWorkerFailureError, admit_nexus_completion_failure,
    nexus_completion_cause,
};
pub(crate) use failure_json::only_this_release_takes;
pub use failure_json::{completion_failure_body, nexus_failure_details};
pub use media_type::parse_media_type;
pub use post_url::post_error;

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use opentelemetry::KeyValue;
use percent_encoding::{percent_decode_str, utf8_percent_encode};
use post_url::{SEGMENT, query_escape};
use prost::Message as _;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;
use status::ResponseStatus;
use std::collections::BTreeMap;
#[cfg(feature = "test-support")]
use std::sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering},
};
use time::Duration;
use tokeira_kernel::{Link, LinkWorkflowEventReference};
use tokeira_proto::payload_size::GoSize;
use tokeira_types::{Payload, Payloads};
use tonic::codegen::http;
use url::Url;

use crate::{
    go_quote::go_quote_bytes,
    nexus::{
        CompletionContext, CompletionDeliveryOutcome, NEXUS_MIN_REQUEST_TIMEOUT,
        NEXUS_OPERATION_STATE_HEADER, NEXUS_OPERATION_TOKEN_HEADER, NEXUS_REQUEST_TIMEOUT,
        NexusCancelResult, NexusCompletion, NexusCompletionClient, NexusHttpClient,
        NexusHttpFailureBody, NexusRequestOptions, NexusStartCallback, NexusStartResult,
        NexusTransportError, TEMPORAL_CALLBACK_TOKEN_HEADER,
    },
};

// Keep the lowercase wire names when forwarding the map to a worker
// (common/nexus/nexusrpc/api.go:23-25 @ v1.32.0).
const HEADER_REQUEST_ID: &str = "nexus-request-id";
const HEADER_LINK: &str = "nexus-link";
/// The Nexus per-request deadline header (`nexus.HeaderRequestTimeout`,
/// `common/nexus/nexusrpc/api.go:134 @ v1.32.0`), carrying the timeout for THIS single
/// start/cancel request (not the whole-operation schedule-to-close). Value is
/// `FormatDuration` = "<ms>ms".
const HEADER_REQUEST_TIMEOUT: &str = "Request-Timeout";
/// Nexus SDK Go v0.6.0 spells this without a prefix (nexus/api.go:37).
/// Temporal copies the key directly (common/nexus/nexusrpc/api.go:122-126 @ v1.32.0).
pub(crate) const HEADER_OPERATION_TIMEOUT: &str = "operation-timeout";

/// The headers as an HTTP client sends them, or the error of one that it can't send.
// Commands check disallowed keys and total size. HTTP syntax is checked
// at send time, including on the path through the frontend to a worker
// (components/nexusoperations/workflow/commands.go:162-181 @ v1.32.0,
// net/http/transport.go:573-585,607-610 in Go 1.26.8). Never echo the value.
pub fn http_headers(headers: &BTreeMap<String, String>) -> Result<HeaderMap, NexusTransportError> {
    let mut result = HeaderMap::new();
    for (name, value) in headers {
        let (key, value) = http_field(name, value.as_bytes())?;
        result.insert(key, value);
    }
    Ok(result)
}

fn http_field(name: &str, bytes: &[u8]) -> Result<(HeaderName, HeaderValue), NexusTransportError> {
    let key = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
        NexusTransportError::Request(format!(
            "net/http: invalid header field name {}",
            go_quote_bytes(name.as_bytes())
        ))
    })?;
    let value = HeaderValue::from_bytes(bytes).map_err(|_| {
        // Header.Set canonicalizes valid field names before validation
        // (src/net/textproto/reader.go:653-671 in Go 1.26.8).
        let mut upper = true;
        let canonical: String = key
            .as_str()
            .chars()
            .map(|ch| {
                let letter = if upper { ch.to_ascii_uppercase() } else { ch };
                upper = ch == '-';
                letter
            })
            .collect();
        NexusTransportError::Request(format!(
            "net/http: invalid header field value for {canonical:?}"
        ))
    })?;
    Ok((key, value))
}

/// Add what the server itself says to the handler of a start.
// Both destinations use the same client defaults. User fields replace
// defaults, except for failure negotiation which the executor sets last
// (common/nexus/nexusrpc/client.go:37,276-284, handle.go:30-33 and
// components/nexusoperations/executors.go:248-251,773 @ v1.32.0).
pub fn start_headers(headers: &mut BTreeMap<String, String>, id: &str, link: Option<&Link>) {
    headers
        .entry(HEADER_REQUEST_ID.into())
        .or_insert_with(|| id.into());
    headers
        .entry("user-agent".into())
        .or_insert_with(|| NEXUS_USER_AGENT.into());
    if let Some(value) = link.and_then(encode_nexus_link) {
        headers.entry(HEADER_LINK.into()).or_insert(value);
    }
    headers.insert("temporal-nexus-failure-support".into(), "true".into());
}

/// [`start_headers`] for the handler of a cancellation.
pub fn cancel_headers(headers: &mut BTreeMap<String, String>, token: &str) {
    headers
        .entry("user-agent".into())
        .or_insert_with(|| NEXUS_USER_AGENT.into());
    headers
        .entry(NEXUS_OPERATION_TOKEN_HEADER.to_ascii_lowercase())
        .or_insert_with(|| token.into());
}

fn with_timeouts(
    request: reqwest::RequestBuilder,
    options: NexusRequestOptions,
) -> Result<reqwest::RequestBuilder, NexusTransportError> {
    // Header.Set replaces generated fields. Appending a second value would
    // hide a caller override from a handler that reads only the first value
    // (common/nexus/nexusrpc/api.go:122-126, client.go:276-284 and handle.go:30-33 @ v1.32.0).
    let headers = http_headers(&options.headers)?;
    Ok(request
        .timeout(options.request)
        .header(
            HEADER_REQUEST_TIMEOUT,
            format!("{}ms", options.request.as_millis()),
        )
        .headers(headers))
}

// Keep the URL out of the cause. reqwest may have extracted credentials
// into Authorization, and only post_error may render the original URL.
fn transport_error(url: &Url, error: reqwest::Error) -> NexusTransportError {
    transport_failure_cause(url, error.is_timeout(), &error.without_url())
}

// Once headers arrive the POST has returned. The client passes the body
// reader's own error through without a second URL wrapper
// (common/nexus/nexusrpc/client.go:323-327,404-412 and
// common/nexus/nexusrpc/handle.go:34-43 @ v1.32.0).
fn transport_failure_cause(
    url: &Url,
    timed_out: bool,
    error: &(dyn std::error::Error + 'static),
) -> NexusTransportError {
    if timed_out {
        NexusTransportError::Deadline("context deadline exceeded".into())
    } else {
        NexusTransportError::Request(transport_cause(url, error))
    }
}

// Prefer the OS error kind. The resolver and TLS backend expose some
// causes only through Display. reqwest does not expose the local socket,
// DNS server or resolved peer on failure, so use the endpoint authority
// where Go can include socket addresses (net/net.go:198,501-523,649,717-727,
// net/dial.go:541,806 and crypto/tls/common.go:1817 in Go 1.26.8).
fn transport_cause(url: &Url, error: &(dyn std::error::Error + 'static)) -> String {
    let host = url.host_str().unwrap_or_default();
    let peer = || match url.port_or_known_default() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let mut dns = false;
    let mut last = String::new();
    for source in std::iter::successors(Some(error), |e| e.source()) {
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            match io.kind() {
                std::io::ErrorKind::ConnectionRefused => {
                    return format!("dial tcp {}: connect: connection refused", peer());
                }
                std::io::ErrorKind::ConnectionReset => {
                    return format!("read tcp {}: read: connection reset by peer", peer());
                }
                std::io::ErrorKind::UnexpectedEof => return "unexpected EOF".into(),
                _ => {}
            }
        }
        last = source.to_string();
        let text = last.to_ascii_lowercase();
        dns |= text.contains("dns error") || text.contains("failed to lookup address");
        if text.contains("unknownissuer") || text.contains("unknown issuer") {
            return "tls: failed to verify certificate: x509: certificate signed by unknown authority".into();
        }
        if text.contains("handshakefailure") || text.contains("handshake failure") {
            return "remote error: tls: handshake failure".into();
        }
        if text.contains("invalid peer certificate") {
            return format!("tls: failed to verify certificate: {last}");
        }
    }
    if dns {
        let text = last.to_ascii_lowercase();
        if text.contains("name or service not known")
            || text.contains("nodename nor servname")
            || text.contains("no such host")
            || text.contains("no address associated")
        {
            last = "no such host".into();
        }
        return format!("dial tcp: lookup {host}: {last}");
    }
    last
}

// These are the only client-side response checks that end a start.
// Cancel retries even a response read failure (components/nexusoperations/executors.go:308-315,
// 547-554,861-865,969-971 @ v1.32.0).
#[derive(Debug, thiserror::Error)]
pub(crate) enum NexusResponseError {
    #[error("http: response body too large")]
    TooLarge,
    #[error("invalid operation token: length exceeds allowed limit ({0}/{limit})", limit = crate::MAX_NEXUS_OPERATION_TOKEN_LENGTH)]
    InvalidToken(usize),
}

/// Raw bodies and decoded protobuf results have separate checks with the
/// same default (common/rpc/grpc.go:37, common/dynamicconfig/constants.go:387-390,
/// components/nexusoperations/response_size_limiter.go:52 and
/// components/nexusoperations/executors.go:308-315 @ v1.32.0).
pub(crate) const NEXUS_PAYLOAD_SIZE_LIMIT: usize = 2 * 1024 * 1024;

// Completion and start agree on these protocol fields, including legacy
// unsuccessful responses (common/nexus/nexusrpc/api.go:23-28,37,43,
// common/nexus/nexusrpc/completion.go:124-135 and common/nexus/nexusrpc/client.go:37,346-376,454-462
// @ v1.32.0).
const HEADER_OPERATION_STATE: &str = NEXUS_OPERATION_STATE_HEADER;
/// When the workflow started or the activity was scheduled, as an HTTP date.
pub const HEADER_OPERATION_START_TIME: &str = "nexus-operation-start-time";
/// When the workflow or activity closed, as RFC 3339.
pub const HEADER_OPERATION_CLOSE_TIME: &str = "nexus-operation-close-time";
const HEADER_RETRYABLE: &str = "nexus-request-retryable";
const NEXUS_USER_AGENT: &str = "temporalio/server";
const CONTENT_TYPE_JSON: &str = "application/json";
const STATUS_OPERATION_UNSUCCESSFUL: u16 = 424;

// Reference types use the short message names, while the link type uses
// its full protobuf name (common/nexus/link_converter.go:20,52-53,142-163
// and common/nexus/links.go:16-45 @ v1.32.0).
const LINK_TYPE_WORKFLOW_EVENT: &str = "temporal.api.common.v1.Link.WorkflowEvent";
const URL_SCHEME_TEMPORAL: &str = "temporal";
const EVENT_REFERENCE_TYPE: &str = "EventReference";
const REQUEST_ID_REFERENCE_TYPE: &str = "RequestIdReference";

#[cfg(feature = "test-support")]
static MANUAL_HTTP: OnceLock<reqwest::Client> = OnceLock::new();
#[cfg(feature = "test-support")]
static MANUAL_HTTP_BUILDS: AtomicUsize = AtomicUsize::new(0);

#[cfg(feature = "test-support")]
fn manual_http() -> reqwest::Client {
    MANUAL_HTTP
        .get_or_init(|| {
            // Native roots can require a keychain read. Reuse that setup, but never
            // retain idle connections whose driver belongs to a previous runtime.
            let http = tls::builder()
                .pool_max_idle_per_host(0)
                .build()
                .expect("manual Nexus HTTP client construction");
            MANUAL_HTTP_BUILDS.fetch_add(1, Ordering::Relaxed);
            http
        })
        .clone()
}

/// Number of native-root-loading client builds performed for manual stacks.
///
/// This counts only the shared client's initialization; ordinary clients keep
/// their independent construction and pooling policy.
#[cfg(feature = "test-support")]
pub fn manual_http_client_build_count() -> usize {
    MANUAL_HTTP_BUILDS.load(Ordering::Relaxed)
}

/// reqwest-backed [`NexusHttpClient`]. The inner client is cheaply cloneable and
/// connection-pools, so a single instance is shared across all dispatches.
#[derive(Debug)]
pub struct HttpNexusClient {
    http: reqwest::Client,
    reason_phrase: fn(&http::Extensions) -> Option<&[u8]>,
}

impl Default for HttpNexusClient {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpNexusClient {
    /// Use the process-wide, non-pooling client across isolated test runtimes.
    #[cfg(feature = "test-support")]
    pub fn for_manual_stack() -> Self {
        Self {
            http: manual_http(),
            reason_phrase: |_| None,
        }
    }

    /// Use a pooled client. The engine supplies the HTTP/1 extension
    /// reader through [`Self::with_reason_phrase`].
    pub fn new() -> Self {
        Self {
            http: tls::builder()
                .build()
                .expect("Nexus HTTP client construction"),
            reason_phrase: |_| None,
        }
    }

    /// Preserve the HTTP/1 reason available to the transport on start and
    /// cancellation errors. The parser supplies an empty reason for bytes
    /// above 0x7F (httparse 1.10.1 src/lib.rs:839-883), so only the code
    /// survives. An absent extension leaves the canonical reason.
    pub fn with_reason_phrase(mut self, read: fn(&http::Extensions) -> Option<&[u8]>) -> Self {
        self.reason_phrase = read;
        self
    }

    #[cfg(test)]
    pub fn with_client(http: reqwest::Client) -> Self {
        Self {
            http,
            reason_phrase: |_| None,
        }
    }
}

fn with_start_callback(
    client: &reqwest::Client,
    url: &mut Url,
    callback: Option<&NexusStartCallback>,
) -> reqwest::RequestBuilder {
    if let Some(callback) = callback {
        // Callback headers are prefixed independently of the request
        // headers so the handler can forward them unchanged
        // (components/nexusoperations/executors.go:258-265 @ v1.32.0).
        if !callback.url.is_empty() {
            url.query_pairs_mut().append_pair("callback", &callback.url);
        }
        return client
            .post(url.clone())
            .header("nexus-callback-temporal-callback-token", &callback.token);
    }
    client.post(url.clone())
}

impl HttpNexusClient {
    async fn send_start(
        &self,
        address: &str,
        operation_id: &str,
        service: &str,
        operation: &str,
        input: &Payloads,
        timeouts: NexusRequestOptions,
        trace_headers: &[KeyValue],
        callback: Option<&NexusStartCallback>,
    ) -> Result<NexusStartResult> {
        // Escape each segment independently so a slash in the operation
        // cannot alter the route (common/nexus/nexusrpc/client.go:258 @ v1.32.0).
        let mut url =
            Url::parse(address).map_err(|e| anyhow!("invalid nexus endpoint url: {e}"))?;
        let segments = [service, operation];
        let failed =
            |error| post_error(address, &segments, callback.map(|c| c.url.as_str()), error);
        url.path_segments_mut()
            .map_err(|_| anyhow!("nexus endpoint url cannot be a base"))?
            .pop_if_empty()
            .extend(segments);

        let mut request = with_start_callback(&self.http, &mut url, callback);
        let mut timeouts = timeouts;
        start_headers(
            &mut timeouts.headers,
            operation_id,
            callback.map(|c| &c.link),
        );
        let (body, content) = nexus_payload_to_body(input);
        let content_headers = content_http_headers(&content).map_err(failed)?;
        request = request.headers(content_headers);
        for kv in trace_headers {
            request = request.header(kv.key.as_str(), kv.value.as_str().as_ref());
        }
        request = with_timeouts(request, timeouts).map_err(failed)?;
        request = request.body(body);

        let response = redirect::send(request, &url, failed).await?;

        read_start_response(response, &url, self.reason_phrase).await
    }
}

async fn read_start_response(
    mut response: reqwest::Response,
    url: &Url,
    reason_phrase: fn(&http::Extensions) -> Option<&[u8]>,
) -> Result<NexusStartResult> {
    let status = ResponseStatus::read(&response, reason_phrase);
    let headers = std::mem::take(response.headers_mut());
    let bytes = read_response_body_limited(response, url).await?;
    start_response(status, &headers, &bytes)
}

fn decode_percent_bytes(bytes: &[u8]) -> Option<Vec<u8>> {
    // percent_decode leaves a malformed escape in place. Go rejects the
    // entire MIME piece or query pair (Go 1.26.8 src/mime/mediatype.go:345-377
    // and src/net/url/url.go:106-121,959-988).
    for (i, &byte) in bytes.iter().enumerate() {
        if byte == b'%' && !bytes.get(i + 1..i + 3)?.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
    }
    Some(percent_encoding::percent_decode(bytes).collect())
}

fn response_json(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|v| parse_media_type(v.as_bytes()))
        .is_some_and(|(mime, _)| mime == CONTENT_TYPE_JSON)
}

fn unexpected(message: String, headers: &HeaderMap, body: &[u8]) -> String {
    // A JSON failure can add detail even to a malformed response
    // (common/nexus/nexusrpc/client.go:62-74 @ v1.32.0).
    if response_json(headers)
        && let Some(detail) = failure_message(body)
    {
        return format!("{message}: {detail}");
    }
    message
}

// Start, cancel and completion first try a typed handler failure. Older handlers use
// the status and optional retry header, with the body as the cause.
// An unmapped status has no handler retry override
// (common/nexus/nexusrpc/client.go:89-134,425-462 and
// common/nexus/nexusrpc/failure_converter.go:27-40,133-156 @ v1.32.0).
pub(crate) fn handler_response(
    status: impl Into<ResponseStatus>,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(String, Option<NexusHttpFailureBody>, bool)> {
    let status = status.into();
    let failure = response_json(headers)
        .then(|| NexusHttpFailureBody::from_http(body).ok())
        .flatten();
    if let Some(f) = &failure {
        f.validate_error_types().map_err(|error| {
            anyhow::anyhow!(
                "{}",
                unexpected(
                    format!("failed to convert Failure to error: {error}"),
                    headers,
                    body
                )
            )
        })?;
        if f.metadata_value("type") == Some("nexus.HandlerError") {
            let (kind, retry_override) = f.handler_fields()?;
            let retryable = retry_override.unwrap_or(!matches!(
                kind.as_str(),
                "BAD_REQUEST"
                    | "UNAUTHENTICATED"
                    | "UNAUTHORIZED"
                    | "NOT_FOUND"
                    | "NOT_IMPLEMENTED"
                    | "CONFLICT"
            ));
            return Ok((kind, failure, retryable));
        }
    }
    let Some(default) = mapped_handler_error_retryable(status.code.as_u16()) else {
        bail!(
            "{}",
            unexpected(
                format!("unexpected response status: {}", status.quoted()),
                headers,
                body
            )
        );
    };
    let kind = handler_error_type_for_status(status.code.as_u16());
    let retry_override = headers
        .get(HEADER_RETRYABLE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| match value.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        });
    let failure = if let Some(retryable) = retry_override {
        Some(NexusHttpFailureBody {
            metadata: Some([("type".into(), "nexus.HandlerError".into())].into()),
            details: Some(serde_json::json!({"type":kind,"retryableOverride":retryable})),
            cause: failure.map(Box::new),
            ..Default::default()
        })
    } else {
        failure
    };
    Ok((kind.to_owned(), failure, retry_override.unwrap_or(default)))
}

pub(crate) fn start_response(
    status: impl Into<ResponseStatus>,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<NexusStartResult> {
    let status = status.into();
    // Link parsing precedes status classification, so even a 400 with
    // malformed links is an unexpected response
    // (common/nexus/nexusrpc/client.go:291-306,330-376,414-423 @ v1.32.0).
    let links = parse_response_links(headers).map_err(|error| {
        let values = headers
            .get_all(HEADER_LINK)
            .iter()
            .map(|v| go_quote_bytes(v.as_bytes()))
            .collect::<Vec<_>>()
            .join(" ");
        anyhow!(
            "{}: {error}",
            unexpected(format!("invalid links header: [{values}]"), headers, body)
        )
    })?;
    match status.code.as_u16() {
        200 => {
            let result = body_to_payloads(body, &nexus_content_headers(headers))?;
            ensure_successful_payload_size(&result)?;
            Ok(NexusStartResult::SyncCompleted { result, links })
        }
        201 | STATUS_OPERATION_UNSUCCESSFUL if !response_json(headers) => {
            let content = headers
                .get("content-type")
                .map_or(&[][..], |h| h.as_bytes());
            bail!("invalid response content type: {}", go_quote_bytes(content));
        }
        201 => {
            let info: OperationInfo = serde_json::from_slice(body)?;
            if info.state != "running" {
                bail!(
                    "{}",
                    unexpected(
                        format!(
                            "invalid operation state in response info: {}",
                            go_quote_bytes(info.state.as_bytes())
                        ),
                        headers,
                        body
                    )
                );
            }
            if info.token.is_empty() {
                bail!(
                    "{}",
                    unexpected("empty operation token in response".into(), headers, body)
                );
            }
            if info.token.len() > crate::MAX_NEXUS_OPERATION_TOKEN_LENGTH {
                return Err(NexusResponseError::InvalidToken(info.token.len()).into());
            }
            Ok(NexusStartResult::AsyncAccepted {
                operation_token: info.token,
                links,
            })
        }
        STATUS_OPERATION_UNSUCCESSFUL => {
            let failure = NexusHttpFailureBody::from_http(body)?;
            failure.validate_error_types()?;
            let operation_state;
            let state = if failure.metadata_value("type") == Some("nexus.OperationError") {
                operation_state = failure.operation_state()?;
                Some(operation_state.as_str())
            } else {
                headers
                    .get(HEADER_OPERATION_STATE)
                    .and_then(|v| v.to_str().ok())
            };
            match state.unwrap_or_default() {
                // A legacy state header describes the underlying failure.
                // The client wraps it and history immediately unwraps it
                // (common/nexus/nexusrpc/client.go:346-374, common/nexus/nexusrpc/api.go:289-296
                // and components/nexusoperations/completion.go:55-82 @ v1.32.0).
                state @ ("failed" | "canceled") => {
                    let canceled = state == "canceled";
                    let failure = failure.into_operation_cause();
                    if canceled {
                        Ok(NexusStartResult::SyncCanceled { failure })
                    } else {
                        Ok(NexusStartResult::SyncFailed { failure })
                    }
                }
                other => bail!(
                    "{}",
                    unexpected(
                        format!("invalid operation state header: {other:?}"),
                        headers,
                        body
                    )
                ),
            }
        }
        _ => {
            let (error_type, failure, retryable) = handler_response(status, headers, body)?;
            Ok(NexusStartResult::HandlerError {
                error_type,
                failure,
                retryable,
            })
        }
    }
}

#[async_trait]
impl NexusHttpClient for HttpNexusClient {
    async fn start_operation(
        &self,
        address: &str,
        operation_id: &str,
        service: &str,
        operation: &str,
        input: &Payloads,
        schedule_to_close_timeout: Option<Duration>,
        trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult> {
        // Direct provider calls have no workflow event. Their supplied
        // duration is the available budget at invocation.
        let request = schedule_to_close_timeout
            .filter(|d| d.is_positive())
            .map_or(NEXUS_REQUEST_TIMEOUT, |d| d.min(NEXUS_REQUEST_TIMEOUT));
        if request < NEXUS_MIN_REQUEST_TIMEOUT {
            bail!(
                "nexus start: remaining operation timeout {}ms is below the minimum request timeout {}ms",
                request.whole_milliseconds(),
                NEXUS_MIN_REQUEST_TIMEOUT.whole_milliseconds()
            );
        }
        self.send_start(
            address,
            operation_id,
            service,
            operation,
            input,
            NexusRequestOptions {
                request: request.unsigned_abs(),
                headers: BTreeMap::new(),
            },
            trace_headers,
            None,
        )
        .await
    }

    async fn start_with_callback(
        &self,
        address: &str,
        pending: &tokeira_kernel::PendingNexusOperation,
        callback: &NexusStartCallback,
        timeouts: NexusRequestOptions,
        trace_headers: &[KeyValue],
    ) -> Result<NexusStartResult> {
        self.send_start(
            address,
            &pending.operation_id,
            &pending.service,
            &pending.operation,
            &pending.input,
            timeouts,
            trace_headers,
            Some(callback),
        )
        .await
    }

    async fn cancel_operation(
        &self,
        address: &str,
        service: &str,
        operation: &str,
        operation_token: &str,
        timeouts: NexusRequestOptions,
        trace_headers: &[KeyValue],
    ) -> Result<NexusCancelResult> {
        // `serviceBaseURL.JoinPath(escape(service), escape(operation), "cancel")`
        // with the token in the `Nexus-Operation-Token` header
        // (`common/nexus/nexusrpc/handle.go:25-30 @ v1.32.0`).
        let mut url =
            Url::parse(address).map_err(|e| anyhow!("invalid nexus endpoint url: {e}"))?;
        let segments = [service, operation, "cancel"];
        let failed = |error| post_error(address, &segments, None, error);
        url.path_segments_mut()
            .map_err(|_| anyhow!("nexus endpoint url cannot be a base"))?
            .pop_if_empty()
            .extend(segments);

        let mut timeouts = timeouts;
        cancel_headers(&mut timeouts.headers, operation_token);
        let mut request = self.http.post(url.clone());
        for kv in trace_headers {
            request = request.header(kv.key.as_str(), kv.value.as_str().as_ref());
        }
        request = with_timeouts(request, timeouts).map_err(failed)?;

        let response = redirect::send(request, &url, failed).await?;

        read_cancel_response(response, &url, self.reason_phrase).await
    }
}

async fn read_cancel_response(
    mut response: reqwest::Response,
    url: &Url,
    reason_phrase: fn(&http::Extensions) -> Option<&[u8]>,
) -> Result<NexusCancelResult> {
    let status = ResponseStatus::read(&response, reason_phrase);
    let headers = std::mem::take(response.headers_mut());
    // Even a 202 is acknowledged only after the body has been read
    // (common/nexus/nexusrpc/handle.go:39-48 @ v1.32.0).
    let body = read_response_body_limited(response, url).await?;
    if status.code.as_u16() == 202 {
        return Ok(NexusCancelResult::Succeeded);
    }
    Ok(match handler_response(status, &headers, &body) {
        Ok((error_type, failure, retryable)) => NexusCancelResult::HandlerError {
            error_type,
            failure,
            retryable,
        },
        Err(error) => NexusCancelResult::UnexpectedResponse {
            message: error.to_string(),
        },
    })
}

/// reqwest-backed [`NexusCompletionClient`]. Like [`HttpNexusClient`] the inner
/// client connection-pools, so one instance is shared across all completion
/// deliveries.
#[derive(Debug)]
pub struct HttpNexusCompletionClient {
    http: reqwest::Client,
    reason_phrase: fn(&http::Extensions) -> Option<&[u8]>,
}

impl Default for HttpNexusCompletionClient {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpNexusCompletionClient {
    /// Use the same non-pooling client as manual stacks' outbound Nexus calls.
    #[cfg(feature = "test-support")]
    pub fn for_manual_stack() -> Self {
        Self {
            http: manual_http(),
            reason_phrase: |_| None,
        }
    }

    /// Use a pooled client. The engine supplies the HTTP/1 extension
    /// reader through [`Self::with_reason_phrase`].
    pub fn new() -> Self {
        Self {
            http: tls::builder()
                .build()
                .expect("Nexus HTTP client construction"),
            reason_phrase: |_| None,
        }
    }

    /// Read a noncanonical HTTP/1 reason from the transport's response
    /// extensions. An empty phrase is distinct from an absent extension,
    /// which leaves the standard phrase in effect.
    pub fn with_reason_phrase(mut self, read: fn(&http::Extensions) -> Option<&[u8]>) -> Self {
        self.reason_phrase = read;
        self
    }

    #[cfg(test)]
    pub fn with_client(http: reqwest::Client) -> Self {
        Self {
            http,
            reason_phrase: |_| None,
        }
    }
}

/// The fallback is only a diagnostic for unmapped statuses. They cannot
/// acquire a retry override (common/nexus/nexusrpc/client.go:425-462 @ v1.32.0).
fn handler_error_type_for_status(status: u16) -> &'static str {
    match status {
        400 => "BAD_REQUEST",
        401 => "UNAUTHENTICATED",
        403 => "UNAUTHORIZED",
        404 => "NOT_FOUND",
        408 => "REQUEST_TIMEOUT",
        409 => "CONFLICT",
        429 => "RESOURCE_EXHAUSTED",
        500 => "INTERNAL",
        501 => "NOT_IMPLEMENTED",
        503 => "UNAVAILABLE",
        520 => "UPSTREAM_TIMEOUT",
        _ => "INTERNAL",
    }
}

/// Only a mapped handler error allows the response header to override
/// retryability. Completion retries an unmapped response unconditionally
/// (components/callbacks/nexus_invocation.go:105-110 and
/// common/nexus/nexusrpc/client.go:425-462 @ v1.32.0, SDK Go v0.6.0 nexus/errors.go:255-279).
fn mapped_handler_error_retryable(status: u16) -> Option<bool> {
    match status {
        408 | 429 => Some(true),
        400 | 401 | 403 | 404 | 409 | 501 => Some(false),
        500 | 503 | 520 => Some(true),
        // Unmapped → UnexpectedResponseError (non-HandlerError) → always retryable.
        _ => None,
    }
}

#[async_trait]
impl NexusCompletionClient for HttpNexusCompletionClient {
    async fn complete_operation(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let context = CompletionContext {
            header: &BTreeMap::new(),
            links,
            start_time: None,
            close_time: None,
        };
        self.complete_with_context(url, token, operation_token, completion, &context)
            .await
    }

    async fn complete_with_context(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        context: &CompletionContext<'_>,
    ) -> Result<CompletionDeliveryOutcome> {
        let state = completion.operation_state();
        let (bytes, content) = match completion {
            // Reuse the exact payload→body mapping the start path uses
            // (`payloadSerializer.Serialize @ v1.32.0`).
            NexusCompletion::Succeeded(payloads) => nexus_payload_to_body(&payloads),
            // failed/canceled both carry a JSON Nexus failure body.
            NexusCompletion::Failed(json) | NexusCompletion::Canceled(json) => {
                (json, nexus_content_type_header(Some(CONTENT_TYPE_JSON)))
            }
        };
        let headers =
            nexus_completion_headers(url, state, token, operation_token, &content, context);
        let headers = match headers {
            Ok(headers) => headers,
            Err(outcome) => return Ok(outcome),
        };
        let target = match Url::parse(url) {
            Ok(target) => target,
            Err(error) => {
                return Ok(CompletionDeliveryOutcome::RetryableError {
                    detail: error.to_string(),
                });
            }
        };
        let request = self
            .http
            .post(target.clone())
            // An activity's close waits for this answer before it returns to its
            // caller, so an address that never answers must not hold it for good
            // (chasm/lib/callback/config.go:23-27, components/callbacks/config.go:18-22
            // @ v1.32.0).
            .timeout(NEXUS_REQUEST_TIMEOUT.unsigned_abs())
            .headers(headers)
            .body(bytes);

        let failed = |error| post_error(url, &[], None, error);
        let response = match redirect::send(request, &target, failed).await {
            Ok(response) => response,
            // No handler has answered. The sender retries a transport error
            // (components/callbacks/nexus_invocation.go:105-111 @ v1.32.0).
            Err(error) => {
                return Ok(CompletionDeliveryOutcome::RetryableError {
                    detail: error.to_string(),
                });
            }
        };

        Ok(completion_response(response, self.reason_phrase).await)
    }
}

async fn completion_response(
    mut response: reqwest::Response,
    reason_phrase: fn(&http::Extensions) -> Option<&[u8]>,
) -> CompletionDeliveryOutcome {
    if response.status().is_success() {
        return CompletionDeliveryOutcome::Delivered;
    }

    // The bounded reader consumes the response, including its extensions.
    let status = ResponseStatus::read(&response, reason_phrase);
    let headers = std::mem::take(response.headers_mut());
    let target = response.url().clone();
    let body = match read_response_body_limited(response, &target).await {
        Ok(body) => body,
        // Keep the same peer memory bound as start and cancel. On overflow
        // no prefix can establish a complete failure, so use the status and
        // retry header as for an absent body. Actual read errors still retry
        // (common/nexus/nexusrpc/completion.go:81-86 and
        // common/nexus/nexusrpc/client.go:98-134,404-411,425-462 @ v1.32.0).
        Err(error) if matches!(error.downcast_ref(), Some(NexusResponseError::TooLarge)) => {
            Vec::new()
        }
        Err(error) => {
            return CompletionDeliveryOutcome::RetryableError {
                detail: error.to_string(),
            };
        }
    };
    // Only a typed HandlerError owns a message. A legacy failure is its
    // cause and does not contribute to Error() (common/nexus/nexusrpc/client.go:98-109,121-133
    // @ v1.32.0 and Nexus SDK Go v0.6.0 nexus/errors.go:282-291).
    let (kind, failure, retryable) = match handler_response(status, &headers, &body) {
        Ok(handler) => handler,
        Err(error) => {
            return CompletionDeliveryOutcome::RetryableError {
                detail: error.to_string(),
            };
        }
    };
    let kind = if kind.is_empty() { "INTERNAL" } else { &kind };
    let mut detail = format!("handler error ({kind})");
    if let Some(failure) = failure
        && failure.metadata_value("type") == Some("nexus.HandlerError")
        && !failure.message.is_empty()
    {
        detail.push_str(": ");
        detail.push_str(&failure.message);
    }
    if retryable {
        CompletionDeliveryOutcome::RetryableError { detail }
    } else {
        CompletionDeliveryOutcome::NonRetryableError { detail }
    }
}

/// `OperationInfo` JSON returned on a 201 async start (`OperationInfo` schema,
/// nexus-rpc SPEC.md; `api.go @ v1.32.0`).
#[derive(Deserialize)]
struct OperationInfo {
    #[serde(default)]
    token: String,
    #[serde(default)]
    state: String,
}

/// Minimal `Failure` JSON shape — we only surface the message, which is all the
/// `SyncFailed` variant carries onward to the kernel failure payload.
#[derive(Deserialize)]
struct NexusFailureBody {
    message: Option<String>,
}

fn failure_message(bytes: &[u8]) -> Option<String> {
    serde_json::from_slice::<NexusFailureBody>(bytes)
        .ok()
        .and_then(|f| f.message)
        .filter(|m| !m.is_empty())
}

/// Map a Nexus link `eventType` query value to the kernel's i32 event type.
///
/// Mirrors `enumspb.EventTypeFromString` (`enums/v1/event_type.go-helpers.pb.go @
/// api-go`), which `link_converter.go @ v1.32.0` uses to decode the link. The
/// quirk: Temporal's `EventType.String()` is **custom** and emits the PascalCase
/// shorthand (`WorkflowExecutionStarted`), not the protojson SCREAMING_CASE name,
/// so that is what the link query actually carries. `EventTypeFromString` accepts
/// *both* forms (two maps). prost's `from_str_name` only knows the SCREAMING_CASE
/// name, so a shorthand value is expanded to `EVENT_TYPE_<SCREAMING_SNAKE>` and
/// retried. Unknown values default to UNSPECIFIED (0): a cosmetic link must never
/// fail the operation.
fn event_type_from_link_value(s: &str) -> i32 {
    use tokeira_proto::enums::EventType;
    if let Some(e) = EventType::from_str_name(s) {
        return e as i32;
    }
    // PascalCase shorthand -> EVENT_TYPE_SCREAMING_SNAKE: a separating underscore
    // precedes every uppercase letter (the leading "EVENT_TYPE" supplies the first).
    let mut screaming = String::from("EVENT_TYPE");
    for ch in s.chars() {
        if ch.is_ascii_uppercase() {
            screaming.push('_');
        }
        screaming.push(ch.to_ascii_uppercase());
    }
    EventType::from_str_name(&screaming)
        .map(|e| e as i32)
        .unwrap_or(0)
}

/// A Nexus payload's `Content-*` headers as the Nexus SDK holds them: each name
/// lower-cased and without its `Content-` prefix, so `Content-Type` is `type`,
/// with the first value of each as bytes (`prefixStrippedHTTPHeaderToNexusHeader`
/// and `addContentHeaderToHTTPHeader`,
/// `common/nexus/nexusrpc/api.go:53-70 @ v1.32.0`).
pub type NexusContentHeaders = BTreeMap<String, Vec<u8>>;

/// The `Content-*` headers of a request or response, as [`NexusContentHeaders`].
/// A value keeps its bytes whether or not it is UTF-8, as v1.32.0 keeps them
/// (`setUnknownNexusContent`, `common/nexus/payload_serializer.go:92-97
/// @ v1.32.0`).
#[must_use]
pub fn nexus_content_headers(headers: &reqwest::header::HeaderMap) -> NexusContentHeaders {
    let mut content = NexusContentHeaders::new();
    for (name, value) in headers {
        // `HeaderName` is lower-case already.
        if let Some(name) = name.as_str().strip_prefix("content-") {
            content
                .entry(name.to_owned())
                .or_insert_with(|| value.as_bytes().to_vec());
        }
    }
    content
}

/// The `Content-*` headers a content type alone gives.
#[must_use]
pub fn nexus_content_type_header(content_type: Option<&str>) -> NexusContentHeaders {
    content_type
        .map(|value| NexusContentHeaders::from([("type".to_owned(), value.as_bytes().to_vec())]))
        .unwrap_or_default()
}

// Go validates every field before the request writer supplies the actual
// length (src/net/http/transport.go:573-585,607-610 and request.go:99-105,
// Go 1.26.8). Even a discarded Content-Length can therefore fail a POST.
fn content_http_headers(content: &NexusContentHeaders) -> Result<HeaderMap, NexusTransportError> {
    let mut headers = HeaderMap::new();
    for (name, value) in content {
        let (key, value) = http_field(&format!("Content-{name}"), value)?;
        if key != reqwest::header::CONTENT_LENGTH {
            headers
                .try_insert(key, value)
                .map_err(|_| NexusTransportError::Request("too many HTTP headers".into()))?;
        }
    }
    Ok(headers)
}

/// Refuse an input that an HTTP client couldn't send as a request body.
// Local dispatch bypasses HTTP, but a rejected POST must still back off
// before publishing anything to a worker (chasm/lib/nexusoperation/fx.go:155-172 @ v1.32.0).
pub fn validate_worker_content(input: &Payloads) -> Result<(), NexusTransportError> {
    if input.0.first().is_some_and(|p| {
        p.metadata.get("encoding").map(Vec::as_slice) == Some(b"unknown/nexus-content")
    }) {
        let (_, content) = nexus_payload_to_body(input);
        content_http_headers(&content)?;
    }
    Ok(())
}

/// Headers of the callback that Go checks but never sends. It works them out from the
/// request itself (`reqWriteExcludeHeader`, src/net/http/request.go:97-103 in Go 1.26.8).
const HEADERS_OF_THE_TRANSPORT: [HeaderName; 4] = [
    reqwest::header::HOST,
    reqwest::header::CONTENT_LENGTH,
    reqwest::header::TRANSFER_ENCODING,
    reqwest::header::TRAILER,
];

/// All headers of a completion, the same for HTTP and in-process callbacks.
///
/// The callback's own headers go over those of the outcome, the operation's state
/// included. What the server has to add stays out where the callback has a value of its own
/// (`applyToHTTPRequest`, common/nexus/nexusrpc/completion.go:113-182 @ v1.32.0).
///
/// A transport rejection backs off delivery without reaching the caller
/// (components/callbacks/nexus_invocation.go:71-86,105-111 @ v1.32.0).
pub fn nexus_completion_headers(
    url: &str,
    state: &str,
    token: &str,
    operation_token: &str,
    content: &NexusContentHeaders,
    context: &CompletionContext<'_>,
) -> Result<HeaderMap, CompletionDeliveryOutcome> {
    let build = || {
        let too_many = |_: http::header::MaxSizeReached| {
            NexusTransportError::Request("too many HTTP headers".into())
        };
        let mut headers = content_http_headers(content)?;
        let (key, value) = http_field(HEADER_OPERATION_STATE, state.as_bytes())?;
        headers.try_insert(key, value).map_err(too_many)?;
        // v1.32.0 lowers the names when it takes the callback. Of two that differ only in
        // case the first counts here, as it does for the token, hence the reverse order.
        for (name, value) in context.header.iter().rev() {
            let (key, value) = http_field(name, value.as_bytes())?;
            if !HEADERS_OF_THE_TRANSPORT.contains(&key) {
                headers.try_insert(key, value).map_err(too_many)?;
            }
        }
        let start = context.start_time.and_then(utc);
        let close = context.close_time.and_then(utc);
        let defaults = [
            ("user-agent", NEXUS_USER_AGENT.to_owned()),
            (TEMPORAL_CALLBACK_TOKEN_HEADER, token.to_owned()),
            (NEXUS_OPERATION_TOKEN_HEADER, operation_token.to_owned()),
            (
                HEADER_OPERATION_START_TIME,
                // An HTTP date has whole seconds only.
                start.map_or_else(String::new, |time| {
                    time.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
                }),
            ),
            (
                HEADER_OPERATION_CLOSE_TIME,
                close.map_or_else(String::new, |time| {
                    time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                }),
            ),
        ];
        let absent =
            |headers: &HeaderMap, name: &str| headers.get(name).is_none_or(HeaderValue::is_empty);
        for (name, value) in defaults {
            if !value.is_empty() && absent(&headers, name) {
                let (key, value) = http_field(name, value.as_bytes())?;
                headers.try_insert(key, value).map_err(too_many)?;
            }
        }
        if absent(&headers, HEADER_LINK) {
            headers.remove(HEADER_LINK);
            for link in context.links.iter().filter_map(encode_nexus_link) {
                let (key, value) = http_field(HEADER_LINK, link.as_bytes())?;
                headers.try_append(key, value).map_err(too_many)?;
            }
        }
        Ok::<_, NexusTransportError>(headers)
    };
    build().map_err(|error| CompletionDeliveryOutcome::RetryableError {
        detail: post_error(url, &[], None, error).to_string(),
    })
}

/// Serialize a Nexus operation input or a completion's result into an HTTP body
/// and its `Content-*` headers, as v1.32.0's `payloadSerializer.Serialize` does
/// (`common/nexus/payload_serializer.go:99-161 @ v1.32.0`). Nexus operations take
/// a single input, so only the first payload is sent; an empty `Payloads` is the
/// nil body with no headers, matching the SDK's nil serializer.
///
/// The mapping is keyed on the Temporal payload `encoding` metadata. The common
/// SDK cases (`json/plain`, `binary/plain`, the protobuf encodings, `binary/null`)
/// map to their wire content types, and `unknown/nexus-content` writes its
/// metadata back as the headers it was read from; anything else (including a
/// payload with no metadata) falls back to `application/x-temporal-payload`
/// carrying the proto-marshalled `Payload`, exactly as the Go serializer does.
/// This is what lets a handler reconstruct the original payload byte-for-byte.
pub fn nexus_payload_to_body(input: &Payloads) -> (Vec<u8>, NexusContentHeaders) {
    let Some(payload) = input.0.first() else {
        return (Vec::new(), NexusContentHeaders::new());
    };

    // The encoding is compared byte for byte, as v1.32.0 switches on
    // `string(payload.Metadata["encoding"])`
    // (`common/nexus/payload_serializer.go:121 @ v1.32.0`).
    let encoding = payload.metadata.get("encoding").map(Vec::as_slice);
    // The message type goes into the content-type header with Go's `%q`
    // quoting, which writes a byte that isn't UTF-8 as `\x..`, and an empty one
    // sends the proto-marshalled payload, as in v1.32.0
    // (`common/nexus/payload_serializer.go:122, 131-140 @ v1.32.0`).
    let message_type = payload
        .metadata
        .get("messageType")
        .map(Vec::as_slice)
        .filter(|value| !value.is_empty());
    let typed = |content_type: String| {
        (
            payload.data.clone(),
            nexus_content_type_header(Some(&content_type)),
        )
    };

    match encoding {
        // Keep the field spelling for invalid-name diagnostics. Go validates
        // only when sending (common/nexus/nexusrpc/api.go:65-70 @ v1.32.0).
        Some(b"unknown/nexus-content") => {
            let mut headers = payload.metadata.clone();
            headers.remove("encoding");
            (payload.data.clone(), headers)
        }
        // Metadata besides the encoding has no place in an `application/json`
        // body, so such a payload goes proto-marshalled, which keeps it; this
        // is new in v1.32.0 (`common/nexus/payload_serializer.go:141-145
        // @ v1.32.0`).
        Some(b"json/plain") if payload.metadata.len() == 1 => typed("application/json".to_owned()),
        Some(b"binary/plain") if payload.metadata.len() == 1 => {
            typed("application/octet-stream".to_owned())
        }
        // Unset type: a null payload carries no content-type and no body.
        Some(b"binary/null") if payload.metadata.len() == 1 => {
            (payload.data.clone(), NexusContentHeaders::new())
        }
        Some(b"json/protobuf") if payload.metadata.len() == 2 && message_type.is_some() => {
            typed(format!(
                "application/json; format=protobuf; message-type={}",
                go_quote_bytes(message_type.expect("guarded by is_some in this match arm"))
            ))
        }
        Some(b"binary/protobuf") if payload.metadata.len() == 2 && message_type.is_some() => {
            typed(format!(
                "application/x-protobuf; message-type={}",
                go_quote_bytes(message_type.expect("guarded by is_some in this match arm"))
            ))
        }
        _ => x_temporal_payload(payload),
    }
}

fn x_temporal_payload(payload: &Payload) -> (Vec<u8>, NexusContentHeaders) {
    (
        x_temporal_payload_bytes(payload),
        nexus_content_type_header(Some("application/x-temporal-payload")),
    )
}

/// Proto-marshal a tokeira `Payload` as a `temporal.api.common.v1.Payload` — the
/// `application/x-temporal-payload` fallback body, the whole payload as
/// `payload.Marshal()` writes it (`xTemporalPayload`,
/// `common/nexus/payload_serializer.go:163-172 @ v1.32.0`).
fn x_temporal_payload_bytes(payload: &Payload) -> Vec<u8> {
    tokeira_proto::conversions::common::payload_from_domain(payload).encode_to_vec()
}

/// Enforce the raw limit before buffering a chunk. The error text reaches
/// the caller (components/nexusoperations/response_size_limiter.go:11-33,44-53 @ v1.32.0).
async fn read_response_body_limited(mut response: reqwest::Response, url: &Url) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| transport_failure_cause(url, error.is_timeout(), &error.without_url()))?
    {
        if body.len().saturating_add(chunk.len()) > NEXUS_PAYLOAD_SIZE_LIMIT {
            return Err(NexusResponseError::TooLarge.into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

// The raw limit already includes any unknown fields on a protobuf body.
// Other media types can gain metadata in conversion, so the resulting
// event must also fit (components/nexusoperations/response_size_limiter.go:49-52
// and components/nexusoperations/executors.go:308-315 @ v1.32.0).
fn ensure_successful_payload_size(result: &Payloads) -> Result<()> {
    if result.0.iter().any(|payload| {
        tokeira_proto::conversions::common::payload_from_domain(payload).go_size()
            > NEXUS_PAYLOAD_SIZE_LIMIT
    }) {
        return Err(NexusResponseError::TooLarge.into());
    }
    Ok(())
}

/// Decode a sync (200) result body or a succeeded completion's body into
/// `Payloads` from its `Content-*` headers, as v1.32.0's
/// `payloadSerializer.Deserialize` does (`common/nexus/payload_serializer.go:19-90
/// @ v1.32.0`). The result is always a single-element `Payloads` (a Nexus result
/// is one value).
///
/// - `Content-Encoding` and `Content-Length` are ignored. Any other header
///   besides the content type, an unreadable content type, a content type with
///   parameters its media type doesn't take, or an unknown media type holds the
///   body as `unknown/nexus-content`, every remaining header copied into the
///   metadata: `application/json; charset=utf-8` reads as that encoding with
///   `type` set to the content type.
/// - No content type: an empty body with no other header is `binary/null`, and
///   anything else is `unknown/nexus-content`.
/// - A malformed `application/x-temporal-payload` is a retryable call error
///   for a synchronous result, and a bad request for an incoming completion
///   (components/nexusoperations/executors.go:1233-1237,561-576 and
///   service/frontend/nexus_completion_http_handler.go:219-224 @ v1.32.0).
pub fn body_to_payloads(body: &[u8], content: &NexusContentHeaders) -> Result<Payloads> {
    let payload = nexus_body_to_payload(body, content)?;
    Ok(Payloads(vec![
        tokeira_proto::conversions::common::payload_to_domain(&payload),
    ]))
}

/// Decode a Nexus body, checking the raw protobuf size before discarding
/// unknown fields. The edge also checks the converted size including
/// metadata and references before dispatch
/// (service/frontend/nexus_handler.go:438-445 @ v1.32.0).
pub fn nexus_body_to_payload(
    body: &[u8],
    content: &NexusContentHeaders,
) -> Result<tokeira_proto::common::Payload> {
    let mut headers = content.clone();
    headers.remove("encoding");
    headers.remove("length");
    let unknown = |headers: NexusContentHeaders| {
        let mut metadata = headers;
        metadata.insert("encoding".to_owned(), b"unknown/nexus-content".to_vec());
        metadata
    };
    let with_encoding =
        |encoding: &str| BTreeMap::from([("encoding".to_owned(), encoding.as_bytes().to_vec())]);
    let with_message_type = |encoding: &str, message_type: &[u8]| {
        let mut metadata = with_encoding(encoding);
        metadata.insert("messageType".to_owned(), message_type.to_vec());
        metadata
    };

    let content_type = headers.get("type").filter(|value| !value.is_empty());
    let metadata = if headers.len() > 1 {
        unknown(headers)
    } else if let Some(content_type) = content_type {
        match parse_media_type(content_type) {
            None => unknown(headers),
            Some((media_type, params)) => match media_type.as_str() {
                "application/x-temporal-payload" => {
                    // The wire body includes unknown fields which the domain
                    // payload cannot retain. Apply the existing transport bound
                    // before skipping them, including on embedded deliveries
                    // (common/nexus/payload_serializer.go:58-63 @ v1.32.0 and
                    // protobuf-go v1.36.11 internal/impl/decode.go:216-229).
                    if body.len() > NEXUS_PAYLOAD_SIZE_LIMIT {
                        return Err(NexusResponseError::TooLarge.into());
                    }
                    return payload::decode(body).map_err(|error| {
                        anyhow!("error deserializing using Proto3 encoding: {error}")
                    });
                }
                "application/json" if params.is_empty() => with_encoding("json/plain"),
                "application/json"
                    if params.len() == 2
                        && params
                            .get("format")
                            .is_some_and(|value| value == b"protobuf")
                        && params
                            .get("message-type")
                            .is_some_and(|value| !value.is_empty()) =>
                {
                    with_message_type("json/protobuf", &params["message-type"])
                }
                "application/x-protobuf"
                    if params.len() == 1
                        && params
                            .get("message-type")
                            .is_some_and(|value| !value.is_empty()) =>
                {
                    with_message_type("binary/protobuf", &params["message-type"])
                }
                "application/octet-stream" if params.is_empty() => with_encoding("binary/plain"),
                _ => unknown(headers),
            },
        }
    } else if headers.is_empty() && body.is_empty() {
        with_encoding("binary/null")
    } else {
        unknown(headers)
    };
    Ok(tokeira_proto::common::Payload {
        data: body.to_vec(),
        metadata,
        external_payloads: Vec::new(),
    })
}

const LINK_TYPE_ACTIVITY: &str = "temporal.api.common.v1.Link.Activity";

/// Completion and start replies use the same link syntax. A malformed
/// header fails the request, while an unknown link type is ignored
/// (common/nexus/nexusrpc/completion.go:251-255 and common/nexus/links.go:16-45 @ v1.32.0).
pub fn parse_response_links(headers: &reqwest::header::HeaderMap) -> Result<Vec<Link>> {
    let mut links = Vec::new();
    for header in headers.get_all(HEADER_LINK) {
        for encoded in header.to_str()?.split(',') {
            let (url, kind) = decode_link_header(encoded.trim())?;
            if let Some(link) = nexus_handler_link(&url, &kind) {
                links.push(link);
            }
        }
    }
    Ok(links)
}

/// Parse only link types supported on a Nexus response. Decode each path
/// component separately so an escaped slash remains part of an identifier
/// (common/nexus/link_converter.go:96-128 @ v1.32.0).
pub fn nexus_handler_link(value: &str, kind: &str) -> Option<Link> {
    match kind {
        LINK_TYPE_WORKFLOW_EVENT => nexus_url_to_workflow_event_link(value),
        LINK_TYPE_ACTIVITY => {
            let url = Url::parse(value).ok()?;
            let parts: Vec<_> = url.path_segments()?.collect();
            let [
                "namespaces",
                namespace,
                "activities",
                activity_id,
                run_id,
                "details",
            ] = parts.as_slice()
            else {
                return None;
            };
            if url.scheme() != URL_SCHEME_TEMPORAL
                || namespace.is_empty()
                || activity_id.is_empty()
                || run_id.is_empty()
            {
                return None;
            }
            let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
            Some(Link::Activity {
                namespace: decode(namespace),
                activity_id: decode(activity_id),
                run_id: decode(run_id),
            })
        }
        _ => None,
    }
}

/// A link as v1.32.0 writes it, for a start request and for a completion
/// (common/nexus/link_converter.go:78-94,142-166,234-242,261-267 @ v1.32.0).
fn encode_nexus_link(link: &Link) -> Option<String> {
    let segment = |value| utf8_percent_encode(value, SEGMENT);
    let (namespace, rest, kind) = match link {
        Link::Activity {
            namespace,
            activity_id,
            run_id,
        } => (
            namespace,
            format!(
                "activities/{}/{}/details",
                segment(activity_id),
                segment(run_id)
            ),
            LINK_TYPE_ACTIVITY,
        ),
        Link::WorkflowEvent {
            namespace,
            workflow_id,
            run_id,
            reference,
        } => {
            // `url.Values.Encode` sorts the keys, and an event without an ID has none.
            let query = match reference {
                None => String::new(),
                Some(LinkWorkflowEventReference::Event {
                    event_id,
                    event_type,
                }) => {
                    let id = (*event_id > 0).then(|| format!("eventID={event_id}&"));
                    format!(
                        "?{}eventType={}&referenceType={EVENT_REFERENCE_TYPE}",
                        id.unwrap_or_default(),
                        event_type_link_value(*event_type)?
                    )
                }
                Some(LinkWorkflowEventReference::RequestId {
                    request_id,
                    event_type,
                }) => format!(
                    "?eventType={}&referenceType={REQUEST_ID_REFERENCE_TYPE}&requestID={}",
                    event_type_link_value(*event_type)?,
                    query_escape(request_id.as_bytes())
                ),
            };
            let (workflow_id, run_id) = (segment(workflow_id), segment(run_id));
            (
                namespace,
                format!("workflows/{workflow_id}/{run_id}/history{query}"),
                LINK_TYPE_WORKFLOW_EVENT,
            )
        }
        _ => return None,
    };
    let namespace = segment(namespace);
    Some(format!(
        r#"<temporal:///namespaces/{namespace}/{rest}>; type="{kind}""#
    ))
}

/// The name that Go's `EventType.String()` gives, for example `WorkflowExecutionStarted`.
/// It is the inverse of [`event_type_from_link_value`].
fn event_type_link_value(event_type: i32) -> Option<String> {
    let event_type = tokeira_proto::enums::EventType::try_from(event_type).ok()?;
    let words = event_type.as_str_name().strip_prefix("EVENT_TYPE_")?;
    let words = words.split('_').map(|word| {
        let (first, rest) = word.split_at(1);
        format!("{first}{}", rest.to_ascii_lowercase())
    });
    Some(words.collect())
}

/// The start time that a completion names, or the message of its refusal.
///
/// Nothing uses the close time, but a completion with a malformed one is refused too. An
/// empty header counts as absent (common/nexus/nexusrpc/completion.go:236-250 @ v1.32.0).
pub fn completion_start_time(
    start: Option<&str>,
    close: Option<&str>,
) -> Result<Option<time::OffsetDateTime>, &'static str> {
    let start = start
        .filter(|value| !value.is_empty())
        .map(|value| nexus_start_time(value).ok_or("failed to parse operation start time header"))
        .transpose()?;
    let close = close.filter(|value| !value.is_empty());
    if close.is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_err()) {
        return Err("failed to parse operation close time header");
    }
    Ok(start)
}

fn utc(time: time::OffsetDateTime) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::from_timestamp(time.unix_timestamp(), time.nanosecond())
}

/// Accept the three HTTP date layouts tried by Go's net/http/header.go:120-137.
/// RFC 850 and asctime dates also represent UTC on this wire.
pub fn nexus_start_time(header: &str) -> Option<time::OffsetDateTime> {
    let date = [
        "%a, %d %b %Y %H:%M:%S GMT",
        "%A, %d-%b-%y %H:%M:%S GMT",
        "%a %b %e %H:%M:%S %Y",
    ]
    .into_iter()
    .find_map(|layout| chrono::NaiveDateTime::parse_from_str(header, layout).ok())?;
    time::OffsetDateTime::from_unix_timestamp(date.and_utc().timestamp()).ok()
}

// A malformed parameter invalidates the whole response, even on a
// link of an unknown type (common/nexus/nexusrpc/api.go:154-228,242-250 @ v1.32.0).
fn decode_link_header(encoded: &str) -> Result<(String, String)> {
    let encoded = encoded.trim();
    if encoded.is_empty() {
        bail!("failed to parse link header: value is empty");
    }
    let invalid = || anyhow!("failed to parse link header: invalid format: {encoded}");
    let (url, tail) = encoded
        .strip_prefix('<')
        .and_then(|s| s.split_once('>'))
        .ok_or_else(invalid)?;
    let url = url.trim();
    if url.is_empty() {
        bail!("failed to parse link header: url is empty");
    }
    let params = tail.trim_start().strip_prefix(';').ok_or_else(invalid)?;
    let mut link_type = None;
    for param in params.split(';').map(str::trim) {
        if param.is_empty() {
            bail!("failed to parse link header: parameter is empty: {encoded}");
        }
        let (key, raw) = param.split_once('=').ok_or_else(|| {
            anyhow!("failed to parse link header: invalid parameter format: {param}")
        })?;
        let raw = raw.trim();
        let value = match raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            Some(v) => v,
            None if raw.starts_with('"') || raw.ends_with('"') => {
                bail!("failed to parse link header: parameter value missing double-quote: {param}")
            }
            None => raw,
        };
        if key.trim() == "type" {
            if value.is_empty() {
                bail!("failed to parse link header: link type is empty");
            }
            if !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_./".contains(&b))
            {
                bail!(
                    "failed to parse link header: link type contains invalid char (valid chars: alphanumeric, '_', '.', '/')"
                );
            }
            link_type = Some(value.to_owned());
        }
    }
    let kind = link_type
        .ok_or_else(|| anyhow!("failed to parse link header: \"type\" key not found: {encoded}"))?;
    Ok((url.to_owned(), kind))
}

/// Convert a `temporal://` workflow-event link URL into a kernel `Link`
/// (`ConvertNexusLinkToLinkWorkflowEvent @ v1.32.0`). Returns `None` if the URL
/// does not match the `/namespaces/{ns}/workflows/{wf}/{run}/history` shape or the
/// reference query is unrecognised — the caller treats that as "no kernel link".
fn nexus_url_to_workflow_event_link(url_str: &str) -> Option<Link> {
    let url = Url::parse(url_str).ok()?;
    if url.scheme() != URL_SCHEME_TEMPORAL {
        return None;
    }
    // Expect path `/namespaces/{ns}/workflows/{wf}/{run}/history` (segments are
    // percent-encoded; decode each).
    let segments: Vec<String> = url
        .path_segments()?
        .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned())
        .collect();
    if segments.len() != 6
        || segments[0] != "namespaces"
        || segments[2] != "workflows"
        || segments[5] != "history"
    {
        return None;
    }
    let namespace = segments[1].clone();
    let workflow_id = segments[3].clone();
    let run_id = segments[4].clone();

    let mut reference_type = None;
    let mut event_id = 0i64;
    let mut event_type_name = None;
    let mut request_id = String::new();
    for (k, v) in url.query_pairs() {
        match k.as_ref() {
            "referenceType" => reference_type = Some(v.into_owned()),
            "eventID" => event_id = v.parse().unwrap_or(0),
            "eventType" => event_type_name = Some(v.into_owned()),
            "requestID" => request_id = v.into_owned(),
            _ => {}
        }
    }
    let event_type = event_type_name
        .as_deref()
        .map(event_type_from_link_value)
        .unwrap_or(0);

    let reference = match reference_type.as_deref() {
        Some(EVENT_REFERENCE_TYPE) => Some(LinkWorkflowEventReference::Event {
            event_id,
            event_type,
        }),
        Some(REQUEST_ID_REFERENCE_TYPE) => Some(LinkWorkflowEventReference::RequestId {
            request_id,
            event_type,
        }),
        _ => None,
    };

    Some(Link::WorkflowEvent {
        namespace,
        workflow_id,
        run_id,
        reference,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tokeira_types::ExternalPayloadDetail;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    // The exact `Nexus-Link` header value Temporal's
    // `ConvertLinkWorkflowEventToNexusLink` produces for the SyncCompletion test's
    // handler link (`tests/nexus_workflow_test.go @ v1.32.0`): namespace
    // "handler-ns", workflow "handler-wf-id", run "handler-run-id", EventRef with
    // EVENT_TYPE_WORKFLOW_EXECUTION_STARTED and no event id. `url.Values.Encode`
    // sorts keys, so `eventType` precedes `referenceType`. The `eventType` value is
    // the PascalCase shorthand `WorkflowExecutionStarted` because Temporal's
    // `EventType.String()` is custom (NOT the SCREAMING_CASE protojson name).
    const HANDLER_LINK_HEADER: &str = "<temporal:///namespaces/handler-ns/workflows/handler-wf-id/handler-run-id/history?eventType=WorkflowExecutionStarted&referenceType=EventReference>; type=\"temporal.api.common.v1.Link.WorkflowEvent\"";

    #[test]
    fn a_nexus_result_counts_empty_metadata_at_the_payload_limit() {
        for size in [
            NEXUS_PAYLOAD_SIZE_LIMIT - 1,
            NEXUS_PAYLOAD_SIZE_LIMIT,
            NEXUS_PAYLOAD_SIZE_LIMIT + 1,
        ] {
            // The map entry takes nine bytes including its empty value.
            // Just below 2 MiB the data field has a three-byte length.
            let payload = tokeira_proto::common::Payload {
                metadata: [("key".into(), Vec::new())].into(),
                data: vec![0; size - 9 - 4],
                ..Default::default()
            };
            assert_eq!(payload.encoded_len() + 2, size);
            let result = Payloads(vec![tokeira_proto::conversions::common::payload_to_domain(
                &payload,
            )]);
            assert_eq!(
                ensure_successful_payload_size(&result).is_err(),
                size > NEXUS_PAYLOAD_SIZE_LIMIT
            );
        }
    }

    #[test]
    fn decodes_workflow_event_link_header() {
        let (url, link_type) = decode_link_header(HANDLER_LINK_HEADER).unwrap();
        assert_eq!(link_type, LINK_TYPE_WORKFLOW_EVENT);
        let link = nexus_url_to_workflow_event_link(&url).unwrap();
        // WorkflowExecutionStarted is enum value 1; the converter maps the enum
        // name string back to that i32.
        let started = tokeira_proto::enums::EventType::WorkflowExecutionStarted as i32;
        assert_eq!(
            link,
            Link::WorkflowEvent {
                namespace: "handler-ns".to_owned(),
                workflow_id: "handler-wf-id".to_owned(),
                run_id: "handler-run-id".to_owned(),
                reference: Some(LinkWorkflowEventReference::Event {
                    event_id: 0,
                    event_type: started,
                }),
            }
        );
    }

    #[test]
    fn event_type_accepts_both_shorthand_and_canonical() {
        let started = tokeira_proto::enums::EventType::WorkflowExecutionStarted as i32;
        // Temporal's link writes the PascalCase shorthand; we must also accept the
        // SCREAMING_CASE protojson name (EventTypeFromString accepts both).
        assert_eq!(
            event_type_from_link_value("WorkflowExecutionStarted"),
            started
        );
        assert_eq!(
            event_type_from_link_value("EVENT_TYPE_WORKFLOW_EXECUTION_STARTED"),
            started
        );
        // A multi-word shorthand round-trips too.
        let scheduled = tokeira_proto::enums::EventType::NexusOperationScheduled as i32;
        assert_eq!(
            event_type_from_link_value("NexusOperationScheduled"),
            scheduled
        );
        // Unknown -> UNSPECIFIED (0), never a panic.
        assert_eq!(event_type_from_link_value("NotAnEventType"), 0);
    }

    #[test]
    fn http_timeout_sets_transport_and_distinct_wire_headers() {
        let client = reqwest::Client::new();
        for value in [Some("7500ms"), Some("3s"), Some(""), None] {
            let mut headers = BTreeMap::from([("x-tenant".into(), "acme".into())]);
            if let Some(value) = value {
                headers.insert("operation-timeout".into(), value.to_owned());
            }
            let request = with_timeouts(
                client
                    .post("https://example.test/operation")
                    .header("x-tenant", "generated"),
                NexusRequestOptions {
                    request: std::time::Duration::from_micros(1500999),
                    headers,
                },
            )
            .unwrap()
            .build()
            .unwrap();
            assert_eq!(request.headers()["x-tenant"], "acme");
            assert_eq!(request.headers().get_all("x-tenant").iter().count(), 1);
            assert_eq!(
                request.timeout(),
                Some(&std::time::Duration::from_micros(1500999))
            );
            assert_eq!(request.headers()["request-timeout"], "1500ms");
            assert_eq!(
                request
                    .headers()
                    .get("operation-timeout")
                    .map(|h| h.to_str().unwrap()),
                value
            );
        }
    }

    #[test]
    fn response_read_errors_keep_the_cause_without_a_post_wrapper() {
        let url = Url::parse("https://user:p%40ss@h/svc/op/cancel").unwrap();
        let timeout = std::io::Error::from(std::io::ErrorKind::TimedOut);
        let error = transport_failure_cause(&url, true, &timeout);
        assert!(matches!(error, NexusTransportError::Deadline(_)));
        assert_eq!(error.to_string(), "context deadline exceeded");
        let eof = std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
        assert_eq!(
            transport_failure_cause(&url, false, &eof).to_string(),
            "unexpected EOF"
        );
    }

    #[test]
    fn transport_failures_use_go_post_errors_and_mask_passwords() {
        let url = Url::parse("https://user:p%40ss@h/svc/op/cancel").unwrap();
        let transport_failure = |url: &Url, timed_out, error: &std::io::Error| {
            post_error(
                url.as_str(),
                &[],
                None,
                transport_failure_cause(url, timed_out, error),
            )
        };
        let deadline = transport_failure(
            &url,
            true,
            &std::io::Error::from(std::io::ErrorKind::TimedOut),
        );
        assert!(matches!(deadline, NexusTransportError::Deadline(_)));
        assert_eq!(
            deadline.to_string(),
            r#"Post "https://user:***@h/svc/op/cancel": context deadline exceeded"#
        );
        for (error, cause) in [
            (
                std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
                "dial tcp h:443: connect: connection refused",
            ),
            (
                std::io::Error::from(std::io::ErrorKind::ConnectionReset),
                "read tcp h:443: read: connection reset by peer",
            ),
            (
                std::io::Error::other(
                    "failed to lookup address information: Name or service not known",
                ),
                "dial tcp: lookup h: no such host",
            ),
            (
                std::io::Error::other("invalid peer certificate: UnknownIssuer"),
                "tls: failed to verify certificate: x509: certificate signed by unknown authority",
            ),
            (
                std::io::Error::other("received fatal alert: HandshakeFailure"),
                "remote error: tls: handshake failure",
            ),
            (
                std::io::Error::other("unexpected protocol"),
                "unexpected protocol",
            ),
        ] {
            let error = transport_failure(&url, false, &error);
            assert!(matches!(error, NexusTransportError::Request(_)));
            assert_eq!(
                error.to_string(),
                format!(r#"Post "https://user:***@h/svc/op/cancel": {cause}"#)
            );
        }
        let start = Url::parse("http://127.0.0.1:8181/svc/op").unwrap();
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert_eq!(
            transport_failure(&start, false, &refused).to_string(),
            r#"Post "http://127.0.0.1:8181/svc/op": dial tcp 127.0.0.1:8181: connect: connection refused"#
        );
    }

    #[test]
    fn invalid_http_header_is_a_retryable_request_error_without_its_value() {
        let error =
            http_headers(&[("x-tenant".into(), "secret\nvalue".into())].into()).unwrap_err();
        assert!(matches!(error, NexusTransportError::Request(_)));
        assert!(!error.to_string().contains("secret"));
        for path in [
            "service/operation?callback=https%3A%2F%2Fcaller",
            "service/operation/cancel",
        ] {
            let url = format!("https://user:p%40ss@example.test/{path}");
            let err = with_timeouts(
                reqwest::Client::new().post(&url),
                NexusRequestOptions {
                    request: std::time::Duration::from_secs(3),
                    headers: [("x-tenant".into(), "secret\nvalue".into())].into(),
                },
            )
            .map_err(|error| post_error(&url, &[], None, error))
            .unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    r#"Post "https://user:***@example.test/{path}": net/http: invalid header field value for "X-Tenant""#
                )
            );
        }
    }

    #[test]
    fn external_start_encodes_callback_once_and_omits_it_without_a_template() {
        let client = reqwest::Client::new();
        let url = "https://handler.example/service/operation";
        let callback = NexusStartCallback {
            url: "https://frontend/namespaces/acme/nexus/callback?x=1&y=2".into(),
            token: r#"{"v":1,"d":"abc="}"#.into(),
            link: Link::WorkflowEvent {
                namespace: "acme".into(),
                workflow_id: "a/b".into(),
                run_id: "run".into(),
                reference: Some(LinkWorkflowEventReference::Event {
                    event_id: 5,
                    event_type: tokeira_proto::enums::EventType::NexusOperationScheduled as i32,
                }),
            },
        };
        let mut headers =
            BTreeMap::from([("temporal-nexus-failure-support".into(), "false".into())]);
        start_headers(&mut headers, "request", Some(&callback.link));
        let mut start_url = Url::parse(url).unwrap();
        let request = with_timeouts(
            with_start_callback(&client, &mut start_url, Some(&callback)),
            NexusRequestOptions {
                request: std::time::Duration::from_secs(3),
                headers,
            },
        )
        .unwrap()
        .build()
        .unwrap();
        assert_eq!(
            request.url().query_pairs().into_owned().collect::<Vec<_>>(),
            vec![("callback".into(), callback.url)]
        );
        assert_eq!(
            request.headers()["nexus-callback-temporal-callback-token"],
            callback.token
        );
        assert_eq!(
            parse_response_links(request.headers()).unwrap(),
            vec![callback.link]
        );
        assert_eq!(
            request.headers()["nexus-link"],
            r#"<temporal:///namespaces/acme/workflows/a%2Fb/run/history?eventID=5&eventType=NexusOperationScheduled&referenceType=EventReference>; type="temporal.api.common.v1.Link.WorkflowEvent""#
        );
        assert_eq!(request.headers()["user-agent"], "temporalio/server");
        assert_eq!(request.headers()["temporal-nexus-failure-support"], "true");
        assert_eq!(request.headers()["nexus-request-id"], "request");
        assert_eq!(request.headers()["request-timeout"], "3000ms");
        assert_eq!(request.headers().len(), 6);
        let mut headers = BTreeMap::new();
        cancel_headers(&mut headers, "token");
        let cancel = with_timeouts(
            client.post(url),
            NexusRequestOptions {
                request: std::time::Duration::from_secs(2),
                headers,
            },
        )
        .unwrap()
        .build()
        .unwrap();
        assert_eq!(cancel.headers()["user-agent"], "temporalio/server");
        assert_eq!(cancel.headers()["nexus-operation-token"], "token");
        assert_eq!(cancel.headers()["request-timeout"], "2000ms");
        assert_eq!(cancel.headers().len(), 3);
        let plain = with_start_callback(&client, &mut Url::parse(url).unwrap(), None)
            .build()
            .unwrap();
        assert_eq!(plain.url().as_str(), url);
        assert!(
            !plain
                .headers()
                .contains_key("nexus-callback-temporal-callback-token")
        );
    }

    /// The enum's `String()` in enums/v1/event_type.pb.go of API v1.63.5, and
    /// `url.PathEscape`, `url.QueryEscape` and `url.Values.Encode` in Go 1.26.8.
    #[test]
    fn a_link_is_written_as_v1_32_0_writes_it() {
        let options_updated =
            tokeira_proto::enums::EventType::WorkflowExecutionOptionsUpdated as i32;
        let event = |reference| Link::WorkflowEvent {
            namespace: "n s".into(),
            workflow_id: "a/b,c&d".into(),
            run_id: "run".into(),
            reference,
        };
        let request = LinkWorkflowEventReference::RequestId {
            request_id: "r+1 ~*,&".into(),
            event_type: options_updated,
        };
        let without_id = LinkWorkflowEventReference::Event {
            event_id: 0,
            event_type: 1,
        };
        let activity = Link::Activity {
            namespace: "ns".into(),
            activity_id: "a/b,c".into(),
            run_id: "run".into(),
        };
        for (link, address, kind) in [
            (
                event(Some(request)),
                "n%20s/workflows/a%2Fb%2Cc&d/run/history?eventType=WorkflowExecutionOptionsUpdated&referenceType=RequestIdReference&requestID=r%2B1+~%2A%2C%26",
                "WorkflowEvent",
            ),
            (
                event(Some(without_id)),
                "n%20s/workflows/a%2Fb%2Cc&d/run/history?eventType=WorkflowExecutionStarted&referenceType=EventReference",
                "WorkflowEvent",
            ),
            (
                event(None),
                "n%20s/workflows/a%2Fb%2Cc&d/run/history",
                "WorkflowEvent",
            ),
            (activity, "ns/activities/a%2Fb%2Cc/run/details", "Activity"),
        ] {
            assert_eq!(
                encode_nexus_link(&link).unwrap(),
                format!(
                    r#"<temporal:///namespaces/{address}>; type="temporal.api.common.v1.Link.{kind}""#
                )
            );
        }
        let unnamed = LinkWorkflowEventReference::Event {
            event_id: 1,
            event_type: -1,
        };
        assert_eq!(encode_nexus_link(&event(Some(unnamed))), None);
        for event_type in 0..=tokeira_proto::enums::EventType::WorkflowExecutionUnpaused as i32 {
            if let Some(name) = event_type_link_value(event_type) {
                assert_eq!(event_type_from_link_value(&name), event_type, "{name}");
            }
        }
    }

    #[test]
    fn callback_links_keep_activity_and_request_references() {
        let expected = [
            Link::Activity {
                namespace: "ns".into(),
                activity_id: "a/b,c".into(),
                run_id: "run".into(),
            },
            Link::WorkflowEvent {
                namespace: "ns".into(),
                workflow_id: "wf".into(),
                run_id: "run".into(),
                reference: Some(LinkWorkflowEventReference::RequestId {
                    request_id: "r+1".into(),
                    event_type: tokeira_proto::enums::EventType::WorkflowExecutionOptionsUpdated
                        as i32,
                }),
            },
        ];
        let mut headers = reqwest::header::HeaderMap::new();
        for link in &expected {
            headers.append(
                HEADER_LINK,
                encode_nexus_link(link).unwrap().parse().unwrap(),
            );
        }
        assert_eq!(parse_response_links(&headers).unwrap(), expected);
        assert_eq!(
            nexus_start_time("Thu, 01 Jan 1970 00:00:00 GMT"),
            Some(time::OffsetDateTime::UNIX_EPOCH)
        );
    }

    #[test]
    fn non_workflow_event_link_type_is_skipped() {
        // A link with an unmodelled type decodes at the header level but yields no
        // kernel link (it is observability metadata we do not represent).
        let header = "<http://example.test/x>; type=\"com.example.Other\"";
        let mut map = reqwest::header::HeaderMap::new();
        map.append(HEADER_LINK, header.parse().unwrap());
        assert!(parse_response_links(&map).unwrap().is_empty());
    }

    #[test]
    fn temporal_body_skips_mismatched_data() {
        assert_eq!(temporal_body(&[0x10, 1]).unwrap(), Default::default());
    }

    #[test]
    fn temporal_body_skips_mismatched_metadata() {
        assert_eq!(temporal_body(&[0x08, 1]).unwrap(), Default::default());
    }

    fn temporal_body(bytes: &[u8]) -> Result<tokeira_proto::common::Payload> {
        nexus_body_to_payload(
            bytes,
            &nexus_content_type_header(Some("application/x-temporal-payload")),
        )
    }

    #[test]
    fn temporal_body_keeps_known_fields_around_unknown_fields() {
        let bytes = [
            0x20, 0xff, 1, 0x12, 1, b'x', 0x21, 0, 0, 0, 0, 0, 0, 0, 0, 0x0a, 6, 0x0a, 1, b'k',
            0x12, 1, 1, 0x22, 1, 0xff, 0x0a, 10, 8, 0, 10, 1, b'k', 16, 1, 18, 1, 0xff, 0x25, 0, 0,
            0, 0, 0x12, 2, b'o', b'k', 0x18, 1, 0x1a, 6, 8, 2, 10, 0, 8, 3, 0x23, 0x12, 1, 0, 0x24,
            0x1a, 2, 8, 4,
        ];
        let payload = temporal_body(&bytes).unwrap();
        assert_eq!(payload.metadata, BTreeMap::from([("k".into(), vec![0xff])]));
        assert_eq!(payload.data, b"ok");
        assert_eq!(
            payload
                .external_payloads
                .iter()
                .map(|p| p.size_bytes)
                .collect::<Vec<_>>(),
            [3, 4]
        );
    }

    #[test]
    fn temporal_body_limits_field_numbers_except_in_skipped_groups() {
        // 2^29 with wire type 0 fits ConsumeTag inside a skipped group.
        // Message and map decoders additionally enforce MaxValidNumber
        // (protobuf-go v1.36.11 internal/impl/decode.go:153-159,
        // internal/impl/codec_map.go:130-137, encoding/protowire/wire.go:130-149,525-531).
        let field = [0x80, 0x80, 0x80, 0x80, 0x10, 1];
        assert!(temporal_body(&field).is_err());
        let mut entry = vec![0x0a, 6];
        entry.extend(field);
        assert!(temporal_body(&entry).is_err());
        let mut skipped = vec![0x23];
        skipped.extend(field);
        skipped.extend([0x24, 0x12, 1, b'x']);
        assert_eq!(temporal_body(&skipped).unwrap().data, b"x");
    }

    #[test]
    fn temporal_body_bounds_unknown_group_nesting() {
        let groups = |nested: usize| {
            let mut bytes = vec![0x23; nested + 1];
            bytes.extend(std::iter::repeat_n(0x24, nested + 1));
            bytes.extend([0x12, 1, 7]);
            bytes
        };
        assert!(temporal_body(&groups(10_001)).is_err());
        assert_eq!(temporal_body(&groups(10_000)).unwrap().data, [7]);
    }

    #[test]
    fn temporal_body_rejects_damaged_wire_and_invalid_map_keys() {
        for bytes in [
            &[0][..],
            &[0x80],
            &[0x80, 0x80, 0x80, 0x80, 0x10, 0],
            &[0xff; 10],
            &[0x26],
            &[0x27],
            &[0x20, 0x80],
            &[0x21, 0],
            &[0x25, 0],
            &[0x12, 2, 1],
            &[0x0a, 1, 0x12],
            &[0x1a, 1, 8],
            &[0x23],
            &[0x24],
            &[0x23, 0x2c],
            &[0x23, 0x2b, 0x24, 0x2c],
            &[0x23, 0, 0x24],
            &[0x10],
        ] {
            assert_eq!(
                temporal_body(bytes).unwrap_err().to_string(),
                "error deserializing using Proto3 encoding: proto: cannot parse invalid wire-format data",
                "{bytes:?}"
            );
        }
        assert_eq!(
            temporal_body(&[8, 1, 10, 3, 10, 1, 0xff])
                .unwrap_err()
                .to_string(),
            "error deserializing using Proto3 encoding: string field contains invalid UTF-8"
        );
        assert!(
            temporal_body(&[8, 1, 10, 3, 10, 1, b'k'])
                .unwrap()
                .metadata
                .contains_key("k")
        );
    }

    #[test]
    fn temporal_body_counts_skipped_bytes_against_limit() {
        let mut bytes = vec![0x22, 0xfc, 0xff, 0x7f];
        bytes.resize(NEXUS_PAYLOAD_SIZE_LIMIT, 0);
        assert_eq!(temporal_body(&bytes).unwrap(), Default::default());
        bytes.extend([0x20, 1]);
        assert!(temporal_body(&bytes).is_err());
    }

    #[test]
    fn sync_result_with_mismatched_wire_type_completes() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            "application/x-temporal-payload".parse().unwrap(),
        );
        let NexusStartResult::SyncCompleted { result, .. } =
            start_response(reqwest::StatusCode::OK, &headers, &[8, 1, 0x12, 1, b'x']).unwrap()
        else {
            panic!("expected a completed result")
        };
        assert_eq!(result.0[0].data, b"x");
    }

    #[test]
    fn json_plain_payload_maps_to_application_json() {
        let input = Payloads(vec![Payload {
            data: b"\"input\"".to_vec(),
            metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
            external_payloads: Vec::new(),
        }]);
        let (body, content) = nexus_payload_to_body(&input);
        assert_eq!(body, b"\"input\"");
        assert_eq!(content, nexus_content_type_header(Some("application/json")));
    }

    #[test]
    fn metadata_the_header_form_cannot_carry_travels_in_the_payload_body() {
        let payload = |metadata: &[(&str, &[u8])]| Payload {
            data: vec![0x80, 0x01],
            metadata: metadata
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.to_vec()))
                .collect(),
            external_payloads: vec![ExternalPayloadDetail { size_bytes: 7 }],
        };
        for sent in [
            // An encoding is matched byte for byte: one byte off is unknown.
            payload(&[("encoding", b"json/plain\xff")]),
            // JSON with other metadata goes whole, as from v1.32.0.
            payload(&[("encoding", b"json/plain"), ("key-id", b"\xff\x00")]),
            payload(&[("encoding", b"json/protobuf"), ("messageType", b"")]),
            payload(&[
                ("encoding", b"binary/encrypted"),
                ("key", &[0xff, 0x00, 0xfe]),
            ]),
        ] {
            let (body, content) = nexus_payload_to_body(&Payloads(vec![sent.clone()]));
            assert_eq!(
                content,
                nexus_content_type_header(Some("application/x-temporal-payload"))
            );
            assert_eq!(
                body_to_payloads(&body, &content).unwrap(),
                Payloads(vec![sent])
            );
        }
    }

    /// A message type is written with Go's `%q` quoting and read back as Go's
    /// `mime.ParseMediaType` reads it, so one with a quote or a backslash
    /// comes back as it was, and a byte that isn't UTF-8 arrives as the text
    /// of its escape, as it does from v1.32.0.
    #[test]
    fn a_message_type_is_quoted_as_go_quotes_it() {
        let payload = |encoding: &[u8], message_type: &[u8]| Payload {
            data: b"{}".to_vec(),
            metadata: BTreeMap::from([
                ("encoding".to_owned(), encoding.to_vec()),
                ("messageType".to_owned(), message_type.to_vec()),
            ]),
            external_payloads: Vec::new(),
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
                payload(b"binary/protobuf", b"pkg.\xc3\x28"),
                r#"application/x-protobuf; message-type="pkg.\xc3(""#,
                br"pkg.\xc3(",
            ),
        ] {
            let (body, written) = nexus_payload_to_body(&Payloads(vec![sent.clone()]));
            assert_eq!(written, nexus_content_type_header(Some(content_type)));
            assert_eq!(body, sent.data);
            let read = body_to_payloads(&body, &written).unwrap();
            assert_eq!(read.0[0].metadata["encoding"], sent.metadata["encoding"]);
            assert_eq!(read.0[0].metadata["messageType"], received);
        }
    }

    #[test]
    fn a_quoted_media_parameter_is_read_as_go_reads_it() {
        for (value, read) in [
            (r#""pkg.Msg""#, Some(("pkg.Msg", ""))),
            (r#""a\"b\\c" rest"#, Some((r#"a"b\c"#, " rest"))),
            (r#""a\;b\=c""#, Some(("a;b=c", ""))),
            (r#""pkg.\xffé\n""#, Some((r"pkg.\xffé\n", ""))),
            ("\"caf\u{e9}\"", Some(("caf\u{e9}", ""))),
            (r#""unclosed"#, None),
            (r#""escaped close\""#, None),
            ("\"line\nbreak\"", None),
            ("unquoted", None),
        ] {
            assert_eq!(
                media_type::read_quoted_media_parameter(value.as_bytes()),
                read.map(|(text, rest)| (text.as_bytes().to_vec(), rest.as_bytes())),
                "{value:?}"
            );
        }
    }

    // A content type is read as `mime.ParseMediaType` reads it: a quoted value
    // whole, and an unclosed quote, a missing value or a repeated name with a
    // different value as an error.
    #[test]
    fn a_content_type_is_read_as_go_parses_it() {
        let parsed = |value: &str| {
            parse_media_type(value)
                .map(|(media_type, params)| (media_type, params.into_iter().collect::<Vec<_>>()))
        };
        let some = |media_type: &str, params: &[(&str, &str)]| {
            Some((
                media_type.to_owned(),
                params
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.as_bytes().to_vec()))
                    .collect::<Vec<_>>(),
            ))
        };
        assert_eq!(
            parsed(r#"application/x-protobuf; message-type="a;b""#),
            some("application/x-protobuf", &[("message-type", "a;b")])
        );
        assert_eq!(
            parsed(r#" Application/JSON ;Format = protobuf;  MESSAGE-TYPE="x" ; "#),
            some(
                "application/json",
                &[("format", "protobuf"), ("message-type", "x")]
            )
        );
        assert_eq!(parsed("text/plain;"), some("text/plain", &[]));
        assert_eq!(parsed("text"), some("text", &[]));
        assert_eq!(
            parsed(r#"text/plain; a="""#),
            some("text/plain", &[("a", "")])
        );
        assert_eq!(
            parsed("text/plain; a=1; a=1"),
            some("text/plain", &[("a", "1")])
        );
        assert_eq!(
            parsed("application/json; a*=x; a*=x"),
            some("application/json", &[])
        );
        for invalid in [
            r#"application/x-protobuf; message-type="abc"#,
            "text/plain; a=1; a=2",
            "application/json; a*=x; a*=y",
            "application/json; a*0=x; a*0=y",
            "text/plain; charset",
            "text/plain; charset=",
            "text/plain; a=1 b=2",
            "text/plain; ;",
            "text/",
            "/plain",
            "text/plain extra",
            "",
            "t\u{e9}xt/plain",
        ] {
            assert_eq!(parsed(invalid), None, "{invalid:?}");
        }
    }

    // A received result keeps every `Content-*` header but its encoding and
    // length: a header besides the content type, or a content type the known
    // media types don't take, holds the body as `unknown/nexus-content` with
    // each header in its metadata, bytes that aren't UTF-8 included.
    #[test]
    fn a_received_result_keeps_its_content_headers() {
        let headers = |pairs: &[(&str, &[u8])]| -> NexusContentHeaders {
            pairs
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.to_vec()))
                .collect()
        };
        let unknown = |pairs: &[(&str, &[u8])]| {
            let mut metadata = headers(pairs);
            metadata.insert("encoding".to_owned(), b"unknown/nexus-content".to_vec());
            metadata
        };
        for (content, metadata) in [
            (
                headers(&[("type", b"application/json"), ("language", b"fr\xff")]),
                unknown(&[("type", b"application/json"), ("language", b"fr\xff")]),
            ),
            (
                headers(&[("type", b"application/json; charset=utf-8")]),
                unknown(&[("type", b"application/json; charset=utf-8")]),
            ),
            (
                headers(&[(
                    "type",
                    br#"application/json; format=protobuf; message-type="a;b"; x=1"#,
                )]),
                unknown(&[(
                    "type",
                    br#"application/json; format=protobuf; message-type="a;b"; x=1"#,
                )]),
            ),
            (
                headers(&[("type", b"application/x-protobuf; message-type=\"abc")]),
                unknown(&[("type", b"application/x-protobuf; message-type=\"abc")]),
            ),
            (
                headers(&[("type", b"application/octet-stream; a=1")]),
                unknown(&[("type", b"application/octet-stream; a=1")]),
            ),
            (headers(&[]), unknown(&[])),
            (
                headers(&[
                    ("type", b"application/json"),
                    ("length", b"4"),
                    ("encoding", b"gzip"),
                ]),
                headers(&[("encoding", b"json/plain")]),
            ),
            (
                headers(&[("type", br#"application/x-protobuf; message-type="a;b""#)]),
                headers(&[("encoding", b"binary/protobuf"), ("messageType", b"a;b")]),
            ),
        ] {
            let read = body_to_payloads(b"body", &content).unwrap();
            assert_eq!(read.0[0].metadata, metadata, "{content:?}");
            assert_eq!(read.0[0].data, b"body");
        }
        assert_eq!(
            body_to_payloads(b"", &headers(&[("length", b"0")]))
                .unwrap()
                .0[0]
                .metadata,
            headers(&[("encoding", b"binary/null")])
        );
    }

    // Metadata keeps every byte until the HTTP transport validates it.
    #[test]
    fn unknown_nexus_content_is_written_as_headers() {
        let payload = |metadata: &[(&str, &[u8])]| Payload {
            data: b"body".to_vec(),
            metadata: metadata
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.to_vec()))
                .collect(),
            external_payloads: Vec::new(),
        };
        let sent = payload(&[
            ("encoding", b"unknown/nexus-content"),
            ("type", b"text/plain; charset=\"latin-1\""),
            ("language", b"caf\xe9"),
        ]);
        let (body, content) = nexus_payload_to_body(&Payloads(vec![sent.clone()]));
        assert_eq!(body, b"body");
        assert_eq!(
            content,
            NexusContentHeaders::from([
                (
                    "type".to_owned(),
                    b"text/plain; charset=\"latin-1\"".to_vec()
                ),
                ("language".to_owned(), b"caf\xe9".to_vec()),
            ])
        );
        assert_eq!(
            body_to_payloads(&body, &content).unwrap(),
            Payloads(vec![sent])
        );

        // Go's request writer leaves out a caller's `Content-Length`.
        let (_, content) = nexus_payload_to_body(&Payloads(vec![payload(&[
            ("encoding", b"unknown/nexus-content"),
            ("length", b"99"),
        ])]));
        assert!(content_http_headers(&content).unwrap().is_empty());
        for (name, value, message) in [
            (
                "type",
                "a\nb",
                r#"net/http: invalid header field value for "Content-Type""#,
            ),
            (
                "bad name",
                "x",
                r#"net/http: invalid header field name "Content-bad name""#,
            ),
            (
                "Length",
                "\x7f",
                r#"net/http: invalid header field value for "Content-Length""#,
            ),
        ] {
            let input = Payloads(vec![payload(&[
                ("encoding", b"unknown/nexus-content"),
                (name, value.as_bytes()),
            ])]);
            let (_, content) = nexus_payload_to_body(&input);
            assert_eq!(
                content_http_headers(&content).unwrap_err().to_string(),
                message
            );
            assert_eq!(
                validate_worker_content(&input).unwrap_err().to_string(),
                message
            );
        }
    }

    #[test]
    fn sync_result_reads_extended_and_quoted_message_type_bytes() {
        for value in [
            &b"application/json; format*=UTF-8''proto%62uf; message-type*=us-ascii'en'a%FF"[..],
            b"application/json; format=protobuf; message-type*1*=%ff; message-type*0*=utf-8''a",
            b"application/json; format=protobuf; message-type=\"a\xff\"",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_bytes(value).unwrap());
            let NexusStartResult::SyncCompleted { result, .. } =
                start_response(reqwest::StatusCode::OK, &headers, b"{}").unwrap()
            else {
                panic!("expected a synchronous result")
            };
            assert_eq!(result.0[0].metadata["encoding"], b"json/protobuf");
            assert_eq!(result.0[0].metadata["messageType"], b"a\xff");
        }
    }

    #[test]
    fn mime_folds_single_unicode_scalars_only_where_go_accepts_them() {
        assert_eq!(
            parse_media_type("applİcation/K").unwrap().0,
            "application/k"
        );
        let (_, params) =
            parse_media_type("application/json; format=protobuf; message-type*=\"us-ascİİ''a%FF\"")
                .unwrap();
        assert_eq!(params["message-type"], b"a\xff");
        assert!(parse_media_type("appli\u{307}cation/json").is_none());
        assert!(parse_media_type("application/json; tİtle=a").is_none());
        assert!(parse_media_type("application/json; x*=us-ascİİ''a").is_none());
    }

    #[test]
    fn extended_parameters_follow_go_precedence_and_piece_errors() {
        for (parts, expected) in [
            ("x=a; x*=utf-8'en'b%3Bc; x*0=d", Some("b;c")),
            ("x=a; x*=latin-1''b; x*0=c", Some("a")),
            ("x*=utf-8''%zz; x*0=b", None),
            ("x*=utf-8'one", None),
            ("x*0*=utf-8''a; x*1=b; x*1*=%21; x*3=d", Some("ab")),
            ("x*0*=bad; x*1*=%; x*2=z", Some("z")),
            ("x*0*=bad", Some("")),
            ("x*0=a; x*1*=%2b+; x*2=\";\"", Some("a++;")),
            ("x*01=bad; x*99999999999=z", None),
        ] {
            let (_, values) = parse_media_type(format!("text/plain; {parts}")).unwrap();
            assert_eq!(
                values.get("x").map(Vec::as_slice),
                expected.map(str::as_bytes),
                "{parts}"
            );
        }
    }

    #[test]
    fn empty_input_is_nil_body() {
        let (body, content) = nexus_payload_to_body(&Payloads(Vec::new()));
        assert!(body.is_empty());
        assert!(content.is_empty());
    }

    #[test]
    fn application_json_body_decodes_to_json_plain() {
        let payloads = body_to_payloads(
            b"\"result\"",
            &nexus_content_type_header(Some("application/json")),
        )
        .unwrap();
        assert_eq!(payloads.0.len(), 1);
        assert_eq!(payloads.0[0].data, b"\"result\"");
        assert_eq!(
            payloads.0[0].metadata.get("encoding").map(Vec::as_slice),
            Some(b"json/plain".as_slice())
        );
    }

    /// Serve exactly one HTTP request from a fresh loopback listener, replying with
    /// `response`. Reads the full request (headers + Content-Length body) first so
    /// reqwest does not see a reset before its body write completes. Returns the
    /// `http://addr` base. No sleeps: the bound address is known before the client
    /// connects, and the accept future drives the exchange.
    async fn serve_once(response: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = socket.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(header_end) = find_header_end(&buf) {
                    let content_length = parse_content_length(&buf[..header_end]);
                    if buf.len() >= header_end + content_length {
                        break;
                    }
                }
            }
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.flush().await.unwrap();
        });
        format!("http://{addr}")
    }

    fn find_header_end(buf: &[u8]) -> Option<usize> {
        buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
    }

    fn parse_content_length(headers: &[u8]) -> usize {
        let text = String::from_utf8_lossy(headers);
        for line in text.lines() {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-length")
            {
                return v.trim().parse().unwrap_or(0);
            }
        }
        0
    }

    fn empty_input() -> Payloads {
        Payloads(Vec::new())
    }

    #[tokio::test]
    async fn start_sync_200_yields_completed_with_link() {
        let response = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nNexus-Link: <temporal:///namespaces/handler-ns/workflows/handler-wf-id/handler-run-id/history?eventType=WorkflowExecutionStarted&referenceType=EventReference>; type=\"temporal.api.common.v1.Link.WorkflowEvent\"\r\nContent-Length: 8\r\n\r\n\"result\"";
        let base = serve_once(response).await;
        let client = HttpNexusClient::new();
        let result = client
            .start_operation(
                &base,
                "req-1",
                "service",
                "operation",
                &empty_input(),
                None,
                &[],
            )
            .await
            .unwrap();
        match result {
            NexusStartResult::SyncCompleted { result, links } => {
                assert_eq!(result.0[0].data, b"\"result\"");
                assert_eq!(links.len(), 1, "handler link must be carried through");
                let started = tokeira_proto::enums::EventType::WorkflowExecutionStarted as i32;
                assert_eq!(
                    links[0],
                    Link::WorkflowEvent {
                        namespace: "handler-ns".to_owned(),
                        workflow_id: "handler-wf-id".to_owned(),
                        run_id: "handler-run-id".to_owned(),
                        reference: Some(LinkWorkflowEventReference::Event {
                            event_id: 0,
                            event_type: started,
                        }),
                    },
                    "handler link must round-trip with its event_type"
                );
            }
            other => panic!("expected SyncCompleted, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn start_sync_rejects_result_whose_public_payload_exceeds_blob_limit() {
        // The raw body is deliberately below 2 MiB. Its `encoding=json/plain`
        // metadata pushes the public protobuf Payload over the limit, matching the
        // Tier 7.37 corpus boundary case.
        let body = "x".repeat(NEXUS_PAYLOAD_SIZE_LIMIT - 10);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let base = serve_once(Box::leak(response.into_boxed_str())).await;
        let client = HttpNexusClient::new();
        let error = client
            .start_operation(
                &base,
                "req-oversized-payload",
                "service",
                "operation",
                &empty_input(),
                None,
                &[],
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "http: response body too large");
    }

    // A synchronous result carries its `Content-*` headers into the payload:
    // with a header besides the content type it is `unknown/nexus-content`,
    // as v1.32.0 reads it.
    #[tokio::test]
    async fn start_sync_result_keeps_its_content_headers() {
        let base = serve_once(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Language: fr\r\nContent-Length: 2\r\n\r\n{}",
        )
        .await;
        let started = HttpNexusClient::new()
            .start_operation(
                &base,
                "req-headers",
                "service",
                "operation",
                &empty_input(),
                None,
                &[],
            )
            .await
            .unwrap();
        let NexusStartResult::SyncCompleted { result, .. } = started else {
            panic!("expected a synchronous result: {started:?}");
        };
        assert_eq!(
            result.0[0].metadata,
            BTreeMap::from([
                ("encoding".to_owned(), b"unknown/nexus-content".to_vec()),
                ("language".to_owned(), b"fr".to_vec()),
                ("type".to_owned(), b"application/json".to_vec()),
            ])
        );
        assert_eq!(result.0[0].data, b"{}");
    }

    #[tokio::test]
    async fn start_sync_rejects_raw_response_over_transport_limit() {
        let body = "x".repeat(NEXUS_PAYLOAD_SIZE_LIMIT + 1);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let base = serve_once(Box::leak(response.into_boxed_str())).await;
        let client = HttpNexusClient::new();
        let error = client
            .start_operation(
                &base,
                "req-oversized-body",
                "service",
                "operation",
                &empty_input(),
                None,
                &[],
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "http: response body too large");
    }

    #[tokio::test]
    async fn start_async_201_yields_accepted_with_token() {
        let response = "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 35\r\n\r\n{\"token\":\"tok-1\",\"state\":\"running\"}";
        let base = serve_once(response).await;
        let client = HttpNexusClient::new();
        let result = client
            .start_operation(
                &base,
                "req-1",
                "service",
                "operation",
                &empty_input(),
                None,
                &[],
            )
            .await
            .unwrap();
        match result {
            NexusStartResult::AsyncAccepted {
                operation_token,
                links,
            } => {
                assert_eq!(operation_token, "tok-1");
                assert!(links.is_empty());
            }
            other => panic!("expected AsyncAccepted, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn start_unsuccessful_424_yields_sync_failed() {
        let response = "HTTP/1.1 424 Failed Dependency\r\nNexus-Operation-State: failed\r\nContent-Type: application/json\r\nContent-Length: 18\r\n\r\n{\"message\":\"boom\"}";
        let base = serve_once(response).await;
        let client = HttpNexusClient::new();
        let result = client
            .start_operation(
                &base,
                "req-1",
                "service",
                "operation",
                &empty_input(),
                None,
                &[],
            )
            .await
            .unwrap();
        match result {
            NexusStartResult::SyncFailed { failure } => assert_eq!(failure.message, "boom"),
            other => panic!("expected SyncFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn start_handler_error_preserves_v1_31_retry_classification() {
        let base =
            serve_once("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n").await;
        let client = HttpNexusClient::new();
        assert_eq!(
            client
                .start_operation(
                    &base,
                    "req-1",
                    "service",
                    "operation",
                    &empty_input(),
                    None,
                    &[],
                )
                .await
                .unwrap(),
            NexusStartResult::HandlerError {
                error_type: "INTERNAL".to_owned(),
                failure: None,
                retryable: true,
            },
        );

        let base = serve_once(
            "HTTP/1.1 400 Bad Request\r\nNexus-Request-Retryable: true\r\nContent-Length: 0\r\n\r\n",
        )
        .await;
        assert_eq!(
            client
                .start_operation(
                    &base,
                    "req-2",
                    "service",
                    "operation",
                    &empty_input(),
                    None,
                    &[],
                )
                .await
                .unwrap(),
            NexusStartResult::HandlerError {
                error_type: "BAD_REQUEST".to_owned(),
                failure: Some(NexusHttpFailureBody {
                    metadata: Some([("type".into(), "nexus.HandlerError".into())].into()),
                    details: Some(
                        serde_json::json!({"type":"BAD_REQUEST","retryableOverride":true})
                    ),
                    ..Default::default()
                }),
                retryable: true,
            },
        );
    }

    #[tokio::test]
    async fn cancel_classifies_success_and_handler_errors() {
        let timeouts = || NexusRequestOptions {
            request: NEXUS_REQUEST_TIMEOUT.unsigned_abs(),
            headers: BTreeMap::new(),
        };
        let base = serve_once("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n").await;
        let client = HttpNexusClient::new();
        let result = client
            .cancel_operation(&base, "service", "operation", "tok-1", timeouts(), &[])
            .await
            .unwrap();
        assert_eq!(result, NexusCancelResult::Succeeded);

        let base =
            serve_once("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n").await;
        assert_eq!(
            client
                .cancel_operation(&base, "service", "operation", "tok-1", timeouts(), &[])
                .await
                .unwrap(),
            NexusCancelResult::HandlerError {
                error_type: "INTERNAL".to_string(),
                failure: None,
                retryable: true,
            }
        );

        let base = serve_once(
            "HTTP/1.1 400 Bad Request\r\nNexus-Request-Retryable: false\r\nContent-Type: application/json\r\nContent-Length: 17\r\n\r\n{\"message\":\"bad\"}",
        )
        .await;
        assert_eq!(
            client
                .cancel_operation(&base, "service", "operation", "tok-1", timeouts(), &[])
                .await
                .unwrap(),
            NexusCancelResult::HandlerError {
                error_type: "BAD_REQUEST".to_string(),
                failure: Some(NexusHttpFailureBody {
                    metadata: Some([("type".into(), "nexus.HandlerError".into())].into()),
                    details: Some(
                        serde_json::json!({"type":"BAD_REQUEST","retryableOverride":false})
                    ),
                    cause: Some(Box::new(NexusHttpFailureBody {
                        message: "bad".to_string(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                retryable: false,
            }
        );
    }

    // ---- nexus-async-completion Wave 3: completion client ----

    /// Like [`serve_once`] but also hands the captured raw request back to the caller
    /// so a test can assert the wire shape (method, headers, body).
    async fn serve_once_capture(
        response: &'static str,
    ) -> (String, tokio::sync::oneshot::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = socket.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(header_end) = find_header_end(&buf) {
                    let content_length = parse_content_length(&buf[..header_end]);
                    if buf.len() >= header_end + content_length {
                        break;
                    }
                }
            }
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.flush().await.unwrap();
            let _ = tx.send(String::from_utf8_lossy(&buf).into_owned());
        });
        (format!("http://{addr}"), rx)
    }

    #[test]
    fn completion_status_classification_matches_v1_31_0() {
        // Retryable 4xx (`retryable4xxErrorTypes`, `nexus_invocation.go:22 @ v1.32.0`).
        assert_eq!(mapped_handler_error_retryable(408), Some(true));
        assert_eq!(mapped_handler_error_retryable(429), Some(true));
        // Terminal mapped handler errors.
        for terminal in [400u16, 401, 403, 404, 409, 501] {
            assert_eq!(
                mapped_handler_error_retryable(terminal),
                Some(false),
                "{terminal} must be terminal"
            );
        }
        // Retryable mapped 5xx.
        for retry in [500u16, 503, 520] {
            assert_eq!(
                mapped_handler_error_retryable(retry),
                Some(true),
                "{retry} must be retryable"
            );
        }
        // Unmapped → None: v1.32.0 makes these UnexpectedResponseError → always retryable.
        for unmapped in [402u16, 405, 410, 418, 451, 599] {
            assert_eq!(
                mapped_handler_error_retryable(unmapped),
                None,
                "{unmapped} is unmapped"
            );
        }
    }

    #[tokio::test]
    async fn completion_succeeded_posts_state_token_and_payload_body() {
        let (base, rx) = serve_once_capture("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
        let outcome = HttpNexusCompletionClient::new()
            .complete_operation(
                &base,
                "tok-abc",
                "operation-token",
                NexusCompletion::Succeeded(Payloads(vec![Payload {
                    data: b"\"r\"".to_vec(),
                    metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
                    external_payloads: Vec::new(),
                }])),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(outcome, CompletionDeliveryOutcome::Delivered);

        let req = rx.await.unwrap();
        assert!(req.starts_with("POST "), "must be a POST: {req}");
        let lower = req.to_lowercase();
        assert!(lower.contains("nexus-operation-state: succeeded"));
        assert!(lower.contains("temporal-callback-token: tok-abc"));
        assert!(lower.contains("nexus-operation-token: operation-token"));
        assert!(lower.contains("user-agent: temporalio/server"));
        assert!(lower.contains("content-type: application/json"));
        assert!(req.contains("\"r\""), "result payload is the body: {req}");
    }

    // An `unknown/nexus-content` result is posted with its metadata as the
    // `Content-*` headers it was read from, not as a proto-marshalled payload.
    #[tokio::test]
    async fn completion_posts_unknown_nexus_content_as_headers() {
        let (base, rx) = serve_once_capture("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
        let outcome = HttpNexusCompletionClient::new()
            .complete_operation(
                &base,
                "tok-abc",
                "operation-token",
                NexusCompletion::Succeeded(Payloads(vec![Payload {
                    data: b"plain text".to_vec(),
                    metadata: BTreeMap::from([
                        ("encoding".to_owned(), b"unknown/nexus-content".to_vec()),
                        ("type".to_owned(), b"text/plain; charset=utf-8".to_vec()),
                        ("language".to_owned(), b"fr".to_vec()),
                    ]),
                    external_payloads: Vec::new(),
                }])),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(outcome, CompletionDeliveryOutcome::Delivered);

        let lower = rx.await.unwrap().to_lowercase();
        assert!(
            lower.contains("content-type: text/plain; charset=utf-8"),
            "{lower}"
        );
        assert!(lower.contains("content-language: fr"), "{lower}");
        assert!(lower.ends_with("plain text"), "{lower}");
    }

    #[tokio::test]
    async fn completion_canceled_posts_json_failure_body() {
        let (base, rx) = serve_once_capture("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
        let outcome = HttpNexusCompletionClient::new()
            .complete_operation(
                &base,
                "tok",
                "operation-token",
                NexusCompletion::Canceled(b"{\"message\":\"operation canceled\"}".to_vec()),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(outcome, CompletionDeliveryOutcome::Delivered);

        let req = rx.await.unwrap();
        let lower = req.to_lowercase();
        // Canceled is delivered as state=canceled with a JSON failure body, NOT failed
        // (`GetNexusCompletion` canceled arm @ v1.32.0).
        assert!(lower.contains("nexus-operation-state: canceled"));
        assert!(lower.contains("content-type: application/json"));
        assert!(req.contains("operation canceled"));
    }

    /// The headers that `applyToHTTPRequest` of v1.32.0 set and Go then sent, without the
    /// `Accept-Encoding` that Go's transport adds
    /// (common/nexus/nexusrpc/completion.go:113-182 @ v1.32.0).
    #[test]
    fn completion_headers_are_those_of_v1_32_0() {
        const LINK: &str = r#"<temporal:///namespaces/ns/workflows/w/r/history?eventID=1&eventType=WorkflowExecutionStarted&referenceType=EventReference>; type="temporal.api.common.v1.Link.WorkflowEvent""#;
        const START: &str = "Fri, 02 Jan 2026 03:04:05 GMT";
        let start = time::OffsetDateTime::from_unix_timestamp(1_767_323_045).unwrap();
        let zone = time::UtcOffset::from_hms(1, 0, 0).unwrap();
        let links = [Link::WorkflowEvent {
            namespace: "ns".into(),
            workflow_id: "w".into(),
            run_id: "r".into(),
            reference: Some(LinkWorkflowEventReference::Event {
                event_id: 1,
                event_type: 1,
            }),
        }];
        let sent = |own: &[(&str, &str)], close_time| {
            let header = own
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect();
            let context = CompletionContext {
                header: &header,
                links: &links,
                start_time: Some(start),
                close_time: Some(close_time),
            };
            let own = |name| header.get(name).map(String::as_str).unwrap_or_default();
            let headers = nexus_completion_headers(
                "http://h",
                "failed",
                own("temporal-callback-token"),
                own("nexus-operation-token"),
                &nexus_content_type_header(Some(CONTENT_TYPE_JSON)),
                &context,
            )
            .unwrap();
            let headers = headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()));
            headers.collect::<std::collections::BTreeSet<_>>()
        };
        let expected = |headers: &[(&str, &str)]| {
            let headers = headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()));
            headers.collect::<std::collections::BTreeSet<_>>()
        };
        let without_own = |close| {
            expected(&[
                ("content-type", "application/json"),
                ("nexus-link", LINK),
                ("nexus-operation-close-time", close),
                ("nexus-operation-start-time", START),
                ("nexus-operation-state", "failed"),
                ("user-agent", "temporalio/server"),
            ])
        };

        let mut plain = without_own("2026-01-02T03:04:05.120Z");
        plain.extend(expected(&[
            ("nexus-operation-token", "op"),
            ("temporal-callback-token", "tok"),
            ("x-tenant", "a"),
        ]));
        let own = [
            ("temporal-callback-token", "tok"),
            ("nexus-operation-token", "op"),
            ("x-tenant", "a"),
        ];
        assert_eq!(sent(&own, start + Duration::milliseconds(120)), plain);
        for (close, text) in [
            (start, "2026-01-02T03:04:05Z"),
            (
                start + Duration::nanoseconds(120),
                "2026-01-02T03:04:05.000000120Z",
            ),
            (
                (start + Duration::microseconds(120)).to_offset(zone),
                "2026-01-02T03:04:05.000120Z",
            ),
        ] {
            assert_eq!(sent(&[], close), without_own(text));
        }
        // An empty value of the callback's own doesn't count as one.
        let empty = [
            "user-agent",
            "nexus-link",
            "nexus-operation-start-time",
            "nexus-operation-close-time",
        ];
        assert_eq!(
            sent(&empty.map(|name| (name, "")), start),
            without_own("2026-01-02T03:04:05Z")
        );

        let overrides = [
            ("user-agent", "me"),
            ("nexus-operation-state", "canceled"),
            ("content-type", "text/plain"),
            ("nexus-link", "mine"),
            ("nexus-operation-start-time", "s"),
            ("nexus-operation-close-time", "c"),
            ("nexus-operation-token", "op"),
            ("connection", "close"),
        ];
        let of_the_transport = [
            ("content-length", "3"),
            ("host", "elsewhere"),
            ("transfer-encoding", "chunked"),
            ("trailer", "x"),
        ];
        assert_eq!(
            sent(&[&overrides[..], &of_the_transport].concat(), start),
            expected(&overrides)
        );
        // Of two names that differ only in case the first counts, as for the token.
        assert_eq!(
            sent(&[("X-Tenant", "a"), ("x-tenant", "b")], start),
            sent(&[("x-tenant", "a")], start)
        );
    }

    /// What isn't sent is checked all the same (src/net/http/transport.go:573-585,607-610
    /// in Go 1.26.8).
    #[test]
    fn a_callback_header_that_http_cannot_carry_is_tried_again_later() {
        for name in ["x-tenant", "content-length"] {
            let header = BTreeMap::from([(name.to_owned(), "secret\nvalue".to_owned())]);
            let context = CompletionContext {
                header: &header,
                links: &[],
                start_time: None,
                close_time: None,
            };
            let content = NexusContentHeaders::new();
            let refused =
                nexus_completion_headers("http://h/c", "failed", "", "", &content, &context);
            let Err(CompletionDeliveryOutcome::RetryableError { detail }) = refused else {
                panic!("expected a retryable error, got {refused:?}")
            };
            assert!(detail.contains("invalid header field value"), "{detail}");
            assert!(!detail.contains("secret"), "{detail}");
        }
    }

    /// Drive `complete_operation` against a fixed response and return the outcome.
    async fn deliver_against(response: &'static str) -> CompletionDeliveryOutcome {
        let (base, _rx) = serve_once_capture(response).await;
        HttpNexusCompletionClient::new()
            .complete_operation(
                &base,
                "tok",
                "operation-token",
                NexusCompletion::Succeeded(empty_input()),
                &[],
            )
            .await
            .unwrap()
    }

    // One request has ten seconds, and the sender then tries again
    // (chasm/lib/callback/config.go:23-27, chasm/lib/callback/tasks.go:132-138 and
    // chasm/lib/callback/invocable_outbound.go:90-96 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn a_completion_that_nobody_answers_ends_after_ten_seconds() {
        // The system accepts the connection, and nothing reads from it.
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", silent.local_addr().unwrap());
        let client = HttpNexusCompletionClient::new();
        let sent = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            client.complete_operation(
                &url,
                "tok",
                "operation-token",
                NexusCompletion::Succeeded(empty_input()),
                &[],
            ),
        )
        .await
        .expect("a completion request has a time limit")
        .unwrap();
        assert_eq!(sent.elapsed().as_secs(), 10);
        let CompletionDeliveryOutcome::RetryableError { detail } = outcome else {
            panic!("expected a retryable error, got {outcome:?}")
        };
        assert!(detail.contains("context deadline exceeded"), "{detail}");
    }

    #[tokio::test]
    async fn callback_errors_quote_http2_status() {
        let mut errors = Vec::new();
        for code in [599, 413, 414, 416] {
            let response = http::Response::builder()
                .status(code)
                .version(http::Version::HTTP_2)
                .body(Vec::<u8>::new())
                .unwrap();
            let CompletionDeliveryOutcome::RetryableError { detail } =
                completion_response(response.into(), |_| None).await
            else {
                panic!("expected a retryable error")
            };
            errors.push(detail);
        }
        assert_eq!(
            errors,
            [
                r#"unexpected response status: "599 ""#,
                r#"unexpected response status: "413 Request Entity Too Large""#,
                r#"unexpected response status: "414 Request URI Too Long""#,
                r#"unexpected response status: "416 Requested Range Not Satisfiable""#,
            ]
        );
    }

    #[tokio::test]
    async fn operation_errors_quote_http1_and_http2_status() {
        fn read(ext: &http::Extensions) -> Option<&[u8]> {
            ext.get::<&[u8]>().copied()
        }

        let url = Url::parse("https://example.test/").unwrap();
        let mut errors = Vec::new();
        for (version, code) in [
            (http::Version::HTTP_11, 502),
            (http::Version::HTTP_2, 413),
            (http::Version::HTTP_2, 599),
        ] {
            let response = || {
                http::Response::builder()
                    .status(code)
                    .version(version)
                    .extension(&b"Upstream Broke"[..])
                    .body(Vec::<u8>::new())
                    .unwrap()
                    .into()
            };
            let start = read_start_response(response(), &url, read)
                .await
                .unwrap_err();
            let NexusCancelResult::UnexpectedResponse { message } =
                read_cancel_response(response(), &url, read).await.unwrap()
            else {
                panic!("expected an unexpected response")
            };
            errors.push(start.to_string());
            errors.push(message);
        }
        assert_eq!(
            errors,
            [
                r#"unexpected response status: "502 Upstream Broke""#,
                r#"unexpected response status: "502 Upstream Broke""#,
                r#"unexpected response status: "413 Request Entity Too Large""#,
                r#"unexpected response status: "413 Request Entity Too Large""#,
                r#"unexpected response status: "599 ""#,
                r#"unexpected response status: "599 ""#,
            ]
        );
    }

    #[tokio::test]
    async fn callback_errors_quote_the_received_status() {
        for (code, phrase, expected) in [
            (
                502,
                "Upstream Broke",
                r#"unexpected response status: "502 Upstream Broke""#,
            ),
            (599, "", r#"unexpected response status: "599""#),
            (
                502,
                r#"bad "reply""#,
                r#"unexpected response status: "502 bad \"reply\"""#,
            ),
        ] {
            let response = http::Response::builder()
                .status(code)
                .extension(phrase.as_bytes())
                .body(Vec::<u8>::new())
                .unwrap();
            assert_eq!(
                completion_response(response.into(), |ext| ext.get::<&[u8]>().copied()).await,
                CompletionDeliveryOutcome::RetryableError {
                    detail: expected.into()
                }
            );
        }
    }

    #[tokio::test]
    async fn oversized_callback_errors_use_status_and_retry_header() {
        for (code, header, retryable, expected) in [
            (400, None, false, "handler error (BAD_REQUEST)"),
            (400, Some("True"), true, "handler error (BAD_REQUEST)"),
            (503, Some("FALSE"), false, "handler error (UNAVAILABLE)"),
            (503, Some("invalid"), true, "handler error (UNAVAILABLE)"),
            (
                502,
                Some("false"),
                true,
                r#"unexpected response status: "502 Bad Gateway""#,
            ),
        ] {
            let mut response = http::Response::builder()
                .status(code)
                .header("content-type", "application/json");
            if let Some(value) = header {
                response = response.header(HEADER_RETRYABLE, value);
            }
            let mut body = br#"{"metadata":{"type":"nexus.HandlerError"},"message":"discard","details":{"type":"INTERNAL"}}"#.to_vec();
            body.resize(3 * 1024 * 1024, b' ');
            let response = response.body(body).unwrap();
            let detail = expected.to_owned();
            assert_eq!(
                completion_response(response.into(), |_| None).await,
                if retryable {
                    CompletionDeliveryOutcome::RetryableError { detail }
                } else {
                    CompletionDeliveryOutcome::NonRetryableError { detail }
                }
            );
        }
    }

    #[tokio::test]
    async fn callback_error_at_the_limit_keeps_the_handler_message() {
        let mut body = br#"{"metadata":{"type":"nexus.HandlerError"},"message":"try later","details":{"type":"INTERNAL"}}"#.to_vec();
        body.resize(NEXUS_PAYLOAD_SIZE_LIMIT, b' ');
        let response = http::Response::builder()
            .status(400)
            .header(HEADER_RETRYABLE, "false")
            .header("content-type", "application/json")
            .body(body)
            .unwrap();
        assert_eq!(
            completion_response(response.into(), |_| None).await,
            CompletionDeliveryOutcome::RetryableError {
                detail: "handler error (INTERNAL): try later".into(),
            }
        );
    }

    #[tokio::test]
    async fn completion_400_is_non_retryable() {
        let outcome =
            deliver_against("HTTP/1.1 400 Bad Request\r\nContent-Length: 3\r\n\r\nbad").await;
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::NonRetryableError { .. }),
            "got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn completion_503_is_retryable() {
        let outcome =
            deliver_against("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n").await;
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::RetryableError { .. }),
            "got {outcome:?}"
        );
    }

    /// A Nexus `HandlerError` response is recorded using the error text produced by
    /// the v1.32.0 Nexus failure converter, not as an opaque HTTP status/body dump.
    /// This is the value `DescribeWorkflowExecution.CallbackInfo` exposes after a
    /// retryable callback attempt (`components/callbacks/statemachine.go @ v1.32.0`).
    #[tokio::test]
    async fn completion_handler_error_body_surfaces_converted_error_text() {
        let outcome = deliver_against(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{\"message\":\"intentional error\",\"metadata\":{\"type\":\"nexus.HandlerError\"},\"details\":{\"type\":\"INTERNAL\"}}",
        )
        .await;

        assert_eq!(
            outcome,
            CompletionDeliveryOutcome::RetryableError {
                detail: "handler error (INTERNAL): intentional error".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn completion_unmapped_4xx_is_retryable() {
        // 418 is not a mapped handler-error status → UnexpectedResponseError → retryable
        // (the bug the Wave 3 review caught: an unmapped 4xx must not be terminal).
        let outcome = deliver_against("HTTP/1.1 418 Teapot\r\nContent-Length: 0\r\n\r\n").await;
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::RetryableError { .. }),
            "unmapped 4xx must be retryable: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn completion_retryable_header_overrides_terminal_status() {
        // 400 is normally terminal, but `nexus-request-retryable: true` forces a retry
        // (`retryBehaviorFromHeader`, `nexusrpc/client.go:455 @ v1.32.0`).
        let outcome = deliver_against(
            "HTTP/1.1 400 Bad Request\r\nnexus-request-retryable: true\r\nContent-Length: 0\r\n\r\n",
        )
        .await;
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::RetryableError { .. }),
            "got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn completion_unmapped_status_ignores_retryable_false_header() {
        // For an unmapped status v1.32.0 never consults the header (it is not a
        // HandlerError), so it stays retryable even with `nexus-request-retryable: false`.
        let outcome = deliver_against(
            "HTTP/1.1 418 Teapot\r\nnexus-request-retryable: false\r\nContent-Length: 0\r\n\r\n",
        )
        .await;
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::RetryableError { .. }),
            "header must be ignored for an unmapped status: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn completion_transport_error_is_retryable() {
        // An unroutable address yields a transport error → retryable (no response).
        let outcome = HttpNexusCompletionClient::new()
            .complete_operation(
                "http://127.0.0.1:1",
                "tok",
                "operation-token",
                NexusCompletion::Succeeded(empty_input()),
                &[],
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::RetryableError { .. }),
            "got {outcome:?}"
        );
    }
}
