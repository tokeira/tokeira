//! Inbound `/nexus/callback` completion handler (Wave 5).
//!
//! Receives an async Nexus operation's eventual outcome — `POST`ed by the handler side
//! to the callback URL the caller minted at schedule time — and resolves the originator
//! (caller) workflow's pending operation. This is the inbound half of the loopback the
//! firing client (Wave 4, `tokeira-runtime`) drives: in single-cluster operation the
//! firing `POST` lands right back here.
//!
//! Mirrors `completionHTTPHandler.ServeHTTP` + `nexusoperations.CompletionHandler`
//! (`common/nexus/nexusrpc/completion.go`, `components/nexusoperations/completion.go @
//! v1.31.0`):
//!
//! - the `nexus-operation-state` header selects the resolution shape (succeeded / failed /
//!   canceled); any other value is a bad request;
//! - the `Nexus-Operation-Token` header is retained so a completion that arrives before
//!   the async-start response atomically records Started before the terminal event;
//! - `failed`/`canceled` require `Content-Type: application/json` and a decodable failure
//!   body, matching the server's `isMediaTypeJSON` + `json.Unmarshal` guards;
//! - a missing / undecodable / wrong-version callback token is a bad request
//!   (`DecodeCallbackToken` → `InvalidArgument`);
//! - an already-resolved or absent operation resolves to "not found" (v1.31.0 maps the
//!   `hsm.ErrInvalidTransition` from a closed operation to `serviceerror.NewNotFound`,
//!   completion.go:198-200) — idempotent, no second terminal event.
//!
//! The handler is deliberately transport-agnostic: it takes already-extracted header
//! values and the raw body, so it is unit-testable without an HTTP server and the
//! `tokeirad` hyper listener (Wave 5.3) only has to extract headers and map the
//! [`CallbackResponse`] status onto the wire.

use tokeira_kernel::{NexusCompletionOutcome, NexusResolution};
use tokeira_runtime::{
    NexusCompletionFailureBody, NexusCompletionToken, NexusContentHeaders, body_to_payloads,
    parse_media_type,
};

use crate::workflow_service::WorkflowRuntimeApi;

/// Transport-agnostic result of handling a completion `POST`. The caller (the hyper
/// listener) writes `status` as the HTTP status and `body`, if any, as the response body.
#[derive(Clone, Debug, PartialEq)]
pub struct CallbackResponse {
    /// HTTP status code: `200` accepted, `400` malformed request, `404` no such pending
    /// operation (absent or already resolved — idempotent), `503` transient internal error.
    pub status: u16,
    /// Optional response body (a short diagnostic for non-2xx; the firing client keys off
    /// the status, not the body).
    pub body: Option<Vec<u8>>,
}

impl CallbackResponse {
    fn accepted() -> Self {
        Self {
            status: 200,
            body: None,
        }
    }

    fn bad_request(detail: impl Into<String>) -> Self {
        Self {
            status: 400,
            body: Some(detail.into().into_bytes()),
        }
    }

    fn not_found() -> Self {
        Self {
            status: 404,
            body: Some(b"operation not found".to_vec()),
        }
    }

    fn internal() -> Self {
        Self {
            status: 503,
            body: Some(b"completion resolution failed".to_vec()),
        }
    }
}

/// Handle an inbound Nexus completion `POST`, resolving the originator's pending operation.
///
/// `callback_token_header` / `operation_token_header` / `operation_state_header`
/// are the extracted values of `Temporal-Callback-Token`, `Nexus-Operation-Token` and
/// `nexus-operation-state`; `content_headers` are the request's `Content-*` headers,
/// which a succeeded completion's result is read from; `body` is the raw request body.
/// See the module docs for the status taxonomy.
pub async fn handle_nexus_callback(
    runtime: &dyn WorkflowRuntimeApi,
    callback_token_header: Option<&str>,
    operation_token_header: Option<&str>,
    operation_state_header: Option<&str>,
    content_headers: &NexusContentHeaders,
    body: &[u8],
) -> CallbackResponse {
    // Decode and version-check the callback token. A missing, malformed, or
    // wrong-version token is a bad request (`DecodeCallbackToken` → `InvalidArgument`).
    let Some(token_str) = callback_token_header
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return CallbackResponse::bad_request("missing Temporal-Callback-Token header");
    };
    let token = match NexusCompletionToken::decode(token_str) {
        Ok(token) => token,
        Err(error) => {
            return CallbackResponse::bad_request(format!("invalid callback token: {error}"));
        }
    };
    // The operation token may be empty for old senders, but it must still travel with
    // the callback: if completion wins the race with the async-start response, v1.31.0
    // uses this value to fabricate the Started event before the terminal event.
    let operation_token = operation_token_header
        .map(str::trim)
        .unwrap_or_default()
        .to_owned();

    // The operation state selects the resolution shape; it is mandatory.
    let Some(state) = operation_state_header
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return CallbackResponse::bad_request("missing nexus-operation-state header");
    };

    let outcome = match state {
        "succeeded" => NexusCompletionOutcome::Succeeded {
            result: body_to_payloads(body, content_headers),
            // Nexus-Link parsing is deferred to `nexus-multi-cluster` (design "Out of
            // Scope"); a single-cluster loopback carries no inbound links.
            links: Vec::new(),
        },
        "failed" | "canceled" => {
            // v1.31.0 requires JSON content-type and a decodable failure for both states
            // (completion.go:257-268). We validate identically; `canceled` discards the
            // decoded failure (`NexusResolution::Canceled` carries none) but a malformed
            // body is still a bad request, matching the server's strictness.
            if !content_type_is_json(content_headers) {
                return CallbackResponse::bad_request(format!(
                    "{state} completion requires Content-Type: application/json"
                ));
            }
            let failure_body = match NexusCompletionFailureBody::decode(body) {
                Ok(failure_body) => failure_body,
                Err(error) => {
                    return CallbackResponse::bad_request(format!(
                        "invalid completion failure body: {error}"
                    ));
                }
            };
            if state == "failed" {
                // Wrap the handler's failure (the cause) in a NexusOperationFailureInfo so
                // the caller decodes a NexusOperationError, exactly as the worker
                // handler-error and External start paths do — storing it raw would surface
                // only the inner ApplicationError/Terminated/Timeout. The operation target
                // rides on the (opaque, version-checked) completion token, so no run load is
                // needed here. v1.31.0 createNexusOperationFailure.
                let cause =
                    tokeira_proto::conversions::common::payload_to_failure(&failure_body.failure);
                NexusCompletionOutcome::Failed {
                    failure: crate::translate::nexus::wrap_completion_failure(
                        cause,
                        token.endpoint.clone(),
                        token.service.clone(),
                        token.operation.clone(),
                        token.scheduled_event_id,
                        operation_token.clone(),
                    ),
                }
            } else {
                NexusCompletionOutcome::Canceled
            }
        }
        other => {
            return CallbackResponse::bad_request(format!(
                "unsupported nexus-operation-state: {other}"
            ));
        }
    };
    let resolution = NexusResolution::CompletionReceived {
        operation_token,
        outcome,
    };

    match runtime
        .resolve_nexus_operation(
            token.originator_run_key,
            token.operation_id,
            token.scheduled_event_id,
            None,
            resolution,
        )
        .await
    {
        // A new terminal event was recorded.
        Ok(true) => CallbackResponse::accepted(),
        // The kernel rejected the command: the run is absent, or the operation is stale /
        // already resolved. Idempotent — report not-found and record no second event,
        // matching v1.31.0's `serviceerror.NewNotFound` for `ErrInvalidTransition`.
        Ok(false) => CallbackResponse::not_found(),
        // A transient internal failure (lane submit / load); the firing client retries.
        Err(_) => CallbackResponse::internal(),
    }
}

/// Whether the `Content-Type` value's media type is `application/json`, read as
/// `mime.ParseMediaType` reads it, so parameters such as `charset=utf-8` and
/// case don't matter and an unreadable value isn't JSON (`isMediaTypeJSON`,
/// `common/nexus/nexusrpc/api.go:45-51 @ v1.32.0`).
fn content_type_is_json(content_headers: &NexusContentHeaders) -> bool {
    content_headers
        .get("type")
        .and_then(|value| std::str::from_utf8(value).ok())
        .and_then(parse_media_type)
        .is_some_and(|(media_type, _)| media_type == "application/json")
}
