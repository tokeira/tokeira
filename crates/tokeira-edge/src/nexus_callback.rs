//! Shared completion admission for the local listener and the namespaced
//! frontend route. A valid callback can win the race with the start reply.
//! Its token, links and start time then supply the missing start in the
//! same transition as the terminal event
//! (components/nexusoperations/completion.go:138-163,211-223 @ v1.32.0).

use tokeira_kernel::{NexusCompletionOutcome, NexusResolution};
use tokeira_runtime::{
    NexusCompletionToken, NexusContentHeaders, body_to_payloads, parse_media_type,
};

use crate::{client_version::check_user_agent, workflow_service::WorkflowRuntimeApi};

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
    handle_nexus_callback_with_start(
        runtime,
        None,
        callback_token_header,
        operation_token_header,
        operation_state_header,
        content_headers,
        body,
        CallbackStart::default(),
    )
    .await
}

/// The operation handler can supply the missing start's event metadata on
/// any terminal outcome (components/nexusoperations/completion.go:138-163 @ v1.32.0).
#[derive(Debug, Default)]
pub struct CallbackStart {
    /// Links returned by the backing workflow or activity.
    pub links: Vec<tokeira_kernel::Link>,
    /// The handler's reported start time, if available.
    pub time: Option<time::OffsetDateTime>,
}

/// Resolve an early completion with its start metadata under the same
/// operation fence as a completion following an accepted start.
///
/// `user_agent` names the client that posted the completion, if one did. A client
/// whose version isn't supported is refused once its token has been read
/// (`service/frontend/nexus_completion_http_handler.go:127-137,201,668-671 @ v1.32.0`).
pub async fn handle_nexus_callback_with_start(
    runtime: &dyn WorkflowRuntimeApi,
    user_agent: Option<&str>,
    callback_token_header: Option<&str>,
    operation_token_header: Option<&str>,
    operation_state_header: Option<&str>,
    content_headers: &NexusContentHeaders,
    body: &[u8],
    start: CallbackStart,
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
    if let Err(message) = check_user_agent(user_agent) {
        return CallbackResponse::bad_request(message);
    }
    if let Some(message) = operation_token_error(operation_token_header) {
        return CallbackResponse::bad_request(message);
    }
    resolve_callback(
        runtime,
        token,
        operation_token_header,
        operation_state_header,
        content_headers,
        body,
        start,
    )
    .await
}

// The callback and the start response share the namespace's byte limit
// (components/nexusoperations/config.go:61-66 @ v1.32.0).
pub(crate) fn operation_token_error(header: Option<&str>) -> Option<String> {
    let len = header.unwrap_or_default().len();
    let limit = crate::workflow_service::MAX_NEXUS_OPERATION_TOKEN_LENGTH;
    (len > limit).then(|| format!("operation token length exceeds allowed limit ({len}/{limit})"))
}

pub(crate) async fn resolve_callback(
    runtime: &dyn WorkflowRuntimeApi,
    token: NexusCompletionToken,
    operation_token_header: Option<&str>,
    operation_state_header: Option<&str>,
    content_headers: &NexusContentHeaders,
    body: &[u8],
    start: CallbackStart,
) -> CallbackResponse {
    if token.request_id.is_empty() || token.request_id != token.operation_id {
        return CallbackResponse::not_found();
    }
    let operation_token = operation_token_header.unwrap_or_default().to_owned();

    // The operation state selects the resolution shape; it is mandatory.
    let Some(state) = operation_state_header
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return CallbackResponse::bad_request("missing nexus-operation-state header");
    };

    let outcome = match state {
        "succeeded" => NexusCompletionOutcome::Succeeded {
            // Reject the body before resolving anything. The sender sees
            // BAD_REQUEST, not the decoder's internal error
            // (service/frontend/nexus_completion_http_handler.go:219-224 @ v1.32.0).
            result: match body_to_payloads(body, content_headers) {
                Ok(result) => result,
                Err(_) => return CallbackResponse::bad_request("invalid result content"),
            },
        },
        "failed" | "canceled" => {
            // Both states require a decodable JSON failure, even when the
            // cancellation carries no result (common/nexus/nexusrpc/completion.go:257-276 @ v1.32.0).
            if !content_type_is_json(content_headers) {
                return CallbackResponse::bad_request(format!(
                    "{state} completion requires Content-Type: application/json"
                ));
            }
            let Ok(failure) = tokeira_runtime::admit_nexus_completion_failure(body) else {
                return CallbackResponse::bad_request("failed to decode Failure from request body");
            };
            if state == "failed" {
                NexusCompletionOutcome::Failed { failure }
            } else {
                NexusCompletionOutcome::Canceled { failure }
            }
        }
        other => {
            return CallbackResponse::bad_request(format!(
                "unsupported nexus-operation-state: {other}"
            ));
        }
    };
    let resolution = NexusResolution::CompletionReceived {
        namespace_id: token.namespace_id,
        workflow_id: token.workflow_id,
        start_links: start.links,
        start_time: start.time,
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
        // A malformed cause is visible only after history matches a live
        // operation (service/frontend/nexus_completion_http_handler.go:236-249
        // and common/nexus/failure.go:338-348 @ v1.32.0).
        Err(error) if error.is::<tokeira_runtime::InvalidNexusCompletion>() => {
            CallbackResponse::bad_request("bad request")
        }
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
        .and_then(parse_media_type)
        .is_some_and(|(media_type, _)| media_type == "application/json")
}
