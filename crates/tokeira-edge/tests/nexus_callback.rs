//! Focused tests for the inbound `/nexus/callback` completion handler (Wave 5, P9).
//!
//! These drive [`handle_nexus_callback`] directly with a scripted [`FakeRuntime`]
//! `WorkflowRuntimeApi` so the transport-agnostic handler can be exercised without an HTTP
//! server: token decode / state selection / content-type + body validation → status, and
//! the `resolve_nexus_operation` result → status mapping (200 / 404 / 503).

// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]
use std::sync::Mutex;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use proptest::prelude::*;
use tokeira_edge::{
    CallbackResponse, WorkflowMutationOutcome, WorkflowRuntimeApi, handle_nexus_callback,
    translate::nexus::nexus_task_to_proto_request,
};
use tokeira_kernel::{
    CancelRequest, NexusCompletionOutcome, NexusResolution, ResetRequest, SignalRequest,
    StartRequest, TerminateRequest, WorkflowTaskCompletedRequest,
};
use tokeira_proto::public::temporal::api::nexus::v1::request::Variant;
use tokeira_runtime::{
    AdmittedUpdateRequest, NexusCompletionFailureBody, NexusCompletionToken, NexusTaskRequest,
    QueryResult, ResetWorkflowResult, SYSTEM_CALLBACK_URL, SignalWithStartResult,
    StartWorkflowResult, TEMPORAL_CALLBACK_TOKEN_HEADER, UpdateLifecycleSnapshot,
    UpdateTransportResolution, UpdateWaitPolicy, nexus_content_type_header,
};
use tokeira_types::{
    ActivityTaskToken, ExecutionRef, Payload, Payloads, QueueKey, RequestContext, RunKey,
    WorkerIdentity,
};
use uuid::Uuid;

/// What the fake runtime returns from `resolve_nexus_operation`.
#[derive(Clone, Copy)]
enum Behavior {
    /// A new terminal event was recorded.
    Accepted,
    /// The kernel rejected the command (absent / stale / already resolved).
    Rejected,
    /// A transient internal failure.
    Errored,
}

/// A `WorkflowRuntimeApi` whose only live method is `resolve_nexus_operation`: it records
/// the forwarded arguments and returns a scripted outcome. Every other method is
/// unreachable — the callback handler never calls them.
struct FakeRuntime {
    behavior: Behavior,
    upgrade_unfinished: bool,
    calls: Mutex<Vec<(RunKey, String, i64, NexusResolution)>>,
}

impl FakeRuntime {
    fn new(behavior: Behavior) -> Self {
        Self {
            behavior,
            upgrade_unfinished: false,
            calls: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<(RunKey, String, i64, NexusResolution)> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl WorkflowRuntimeApi for FakeRuntime {
    fn upgrade_unfinished(&self) -> bool {
        self.upgrade_unfinished
    }

    async fn resolve_nexus_operation(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        _expected_attempt: Option<u32>,
        mut resolution: NexusResolution,
    ) -> Result<bool> {
        if let NexusResolution::CompletionReceived { outcome, .. } = &mut resolution
            && matches!(self.behavior, Behavior::Accepted)
        {
            let canceled = matches!(outcome, NexusCompletionOutcome::Canceled { .. });
            if let NexusCompletionOutcome::Failed { failure }
            | NexusCompletionOutcome::Canceled { failure } = outcome
            {
                let cause = tokeira_runtime::nexus_completion_cause(failure, canceled)?;
                *failure = tokeira_proto::conversions::common::failure_to_payload(&cause);
            }
        }
        self.calls
            .lock()
            .unwrap()
            .push((run_key, operation_id, scheduled_event_id, resolution));
        match self.behavior {
            Behavior::Accepted => Ok(true),
            Behavior::Rejected => Ok(false),
            Behavior::Errored => Err(anyhow!("simulated transient lane failure")),
        }
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _requested_event_id: i64,
        _expected_attempt: u32,
        _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        unreachable!("callback handler never records cancellation attempts")
    }

    async fn start_workflow(&self, _req: StartRequest) -> Result<WorkflowMutationOutcome> {
        unreachable!("callback handler never starts workflows")
    }

    async fn start_workflow_with_policy(&self, _req: StartRequest) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        _req: StartRequest,
        _completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn signal_with_start_workflow(
        &self,
        _req: tokeira_kernel::SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        unreachable!()
    }

    async fn signal_workflow(
        &self,
        _run_key: RunKey,
        _req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn poll_workflow_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
        unreachable!()
    }

    async fn complete_workflow_task(
        &self,
        _req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn poll_activity_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
        unreachable!()
    }

    async fn complete_activity_task(
        &self,
        _token: ActivityTaskToken,
        _result: Payloads,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn fail_activity_task(
        &self,
        _token: ActivityTaskToken,
        _failure: Payload,
        _failure_classification: tokeira_runtime::retry::ActivityFailure,
        _last_heartbeat_details: Option<Payloads>,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<()> {
        unreachable!()
    }

    async fn record_activity_heartbeat(
        &self,
        _token: ActivityTaskToken,
        _details: Option<Payloads>,
        _identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        unreachable!()
    }

    async fn terminate_workflow(
        &self,
        _run_key: RunKey,
        _req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn cancel_workflow(
        &self,
        _run_key: RunKey,
        _req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn reset_workflow(
        &self,
        _execution: ExecutionRef,
        _req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        unreachable!()
    }

    async fn query_workflow(
        &self,
        _execution: ExecutionRef,
        _query_type: String,
        _query_args: Payloads,
        _reject_condition: tokeira_proto::enums::QueryRejectCondition,
        _timeout: std::time::Duration,
    ) -> Result<QueryResult> {
        unreachable!()
    }

    async fn update_workflow(
        &self,
        _execution: ExecutionRef,
        _update: tokeira_runtime::AdmittedUpdateRequest,
        _request: RequestContext,
        _timeout: std::time::Duration,
        _wait_policy: UpdateWaitPolicy,
        _request_bytes: u64,
        _callbacks_without_request_id: bool,
    ) -> Result<UpdateLifecycleSnapshot> {
        unreachable!()
    }

    async fn pending_update_transports(
        &self,
        _run_key: RunKey,
        _include_sent: bool,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        unreachable!()
    }

    async fn resolve_update_transport(
        &self,
        _run_key: RunKey,
        _update_id: String,
        _resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        unreachable!()
    }

    async fn peek_update_info(
        &self,
        _run_key: RunKey,
        _update_id: String,
    ) -> Result<Option<AdmittedUpdateRequest>> {
        unreachable!()
    }
}

/// Build a valid encoded callback token for `(run_key, operation_id, scheduled_event_id)`.
fn encoded_token(run_key: RunKey, operation_id: &str, scheduled_event_id: i64) -> String {
    NexusCompletionToken {
        namespace_id: None,
        workflow_id: None,
        originator_run_key: run_key,
        operation_id: operation_id.to_string(),
        scheduled_event_id,
        request_id: operation_id.to_string(),
        endpoint: "endpoint".to_string(),
        service: "service".to_string(),
        operation: "operation".to_string(),
    }
    .encode()
    .expect("token encodes")
}

/// A serialized failure body (the shape the firing client sends for failed/canceled).
fn failure_body(message: &str) -> Vec<u8> {
    NexusCompletionFailureBody {
        message: message.to_string(),
        failure: Payload {
            data: b"failure-detail".to_vec(),
            metadata: std::collections::BTreeMap::from([(
                "encoding".to_string(),
                b"json/plain".to_vec(),
            )]),
            external_payloads: Vec::new(),
        },
    }
    .encode()
}

proptest! {
    // Feature: v132-nexus, Property 5: worker handlers receive the system callback URL
    // A worker can echo the wire callback header unchanged to resolve the scheduled operation.
    #[test]
    fn worker_callback_header_routes_to_scheduled_operation(
        run in any::<u128>(),
        operation_id in "[a-z0-9_-]{1,32}",
        event_id in 1..=i64::MAX,
    ) {
        let run_key = RunKey(Uuid::from_u128(run));
        let request = NexusTaskRequest::StartOperation {
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            request_id: operation_id.clone(),
            payload: None,
            scheduled_time: None,
            callback_url: Some(SYSTEM_CALLBACK_URL.into()),
            callback_token: Some(encoded_token(run_key, &operation_id, event_id)),
        };
        let wire = nexus_task_to_proto_request(&request).unwrap();
        let Some(Variant::StartOperation(start)) = wire.variant else {
            panic!("expected a start operation");
        };
        prop_assert_eq!(start.callback, "temporal://system");
        let runtime = FakeRuntime::new(Behavior::Accepted);
        let response = tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(
            handle_nexus_callback(
                &runtime,
                start.callback_header.get(TEMPORAL_CALLBACK_TOKEN_HEADER).map(String::as_str),
                Some("operation-token"),
                Some("succeeded"),
                &nexus_content_type_header(None),
                b"",
            )
        );
        prop_assert_eq!(response.status, 200);
        let calls = runtime.calls();
        prop_assert_eq!(calls.len(), 1);
        let (key, op, event, _) = &calls[0];
        prop_assert_eq!((*key, op, *event), (run_key, &operation_id, event_id));
    }
}

#[tokio::test]
async fn succeeded_callback_skips_wrong_wire_types_before_resolution() {
    let token = encoded_token(RunKey::new(), "op-1", 7);
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        None,
        Some("succeeded"),
        &nexus_content_type_header(Some("application/x-temporal-payload")),
        &[0x10, 1, 0x12, 2, b'o', b'k'],
    )
    .await;
    assert_eq!(response.status, 200);
    let calls = runtime.calls();
    let NexusResolution::CompletionReceived {
        outcome: NexusCompletionOutcome::Succeeded { result },
        ..
    } = &calls[0].3
    else {
        panic!("expected a succeeded result")
    };
    assert_eq!(result.0[0].data, b"ok");
}

#[tokio::test]
async fn succeeded_callback_rejects_malformed_wire_before_resolution_and_keeps_raw_types() {
    let token = encoded_token(RunKey::new(), "op-1", 7);
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let rejected = handle_nexus_callback(
        &runtime,
        Some(&token),
        None,
        Some("succeeded"),
        &nexus_content_type_header(Some("application/x-temporal-payload")),
        &[0xff],
    )
    .await;
    assert!(runtime.calls().is_empty());
    assert_eq!(rejected.status, 400);
    assert_eq!(
        rejected.body.as_deref(),
        Some(b"invalid result content".as_slice())
    );
    let http = tokeira_edge::nexus_http::NexusHttpResponse::from(rejected);
    let failure: serde_json::Value = serde_json::from_slice(&http.body).unwrap();
    assert_eq!(failure["details"]["type"], "BAD_REQUEST");
    assert_eq!(failure["message"], "invalid result content");

    for value in [
        &b"application/x-protobuf; message-type=\"x\xff\""[..],
        b"application/x-protobuf; message-type*0=x; message-type*1*=%ff",
    ] {
        let content = [("type".into(), value.to_vec())].into();
        let response = handle_nexus_callback(
            &runtime,
            Some(&token),
            None,
            Some("succeeded"),
            &content,
            b"result",
        )
        .await;
        assert_eq!(response.status, 200);
        let calls = runtime.calls();
        let NexusResolution::CompletionReceived {
            outcome: NexusCompletionOutcome::Succeeded { result },
            ..
        } = &calls.last().unwrap().3
        else {
            panic!("expected a succeeded result")
        };
        assert_eq!(result.0[0].metadata["messageType"], b"x\xff");
    }
}

#[tokio::test]
async fn succeeded_completion_resolves_and_returns_200() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let run_key = RunKey::new();
    let token = encoded_token(run_key, "op-1", 7);

    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        Some("operation-token"),
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(
        response,
        CallbackResponse {
            status: 200,
            body: None
        }
    );
    let calls = runtime.calls();
    assert_eq!(calls.len(), 1, "exactly one resolution submitted");
    let (forwarded_key, forwarded_op, forwarded_event, resolution) = &calls[0];
    assert_eq!(*forwarded_key, run_key);
    assert_eq!(forwarded_op, "op-1");
    assert_eq!(*forwarded_event, 7);
    assert!(
        matches!(
            resolution,
            NexusResolution::CompletionReceived {
                operation_token,
                outcome: NexusCompletionOutcome::Succeeded { .. },
                ..
            } if operation_token == "operation-token"
        ),
        "succeeded → completion callback with operation token, got {resolution:?}"
    );
}

#[tokio::test]
async fn external_operation_failure_keeps_the_handler_message_and_start_metadata() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let token = encoded_token(RunKey::new(), "op-2", 11);
    let start = tokeira_edge::CallbackStart {
        links: vec![],
        time: Some(time::OffsetDateTime::UNIX_EPOCH),
    };
    let response = tokeira_edge::handle_nexus_callback_with_start(
        &runtime, None, Some(&token), None, Some("failed"),
        &nexus_content_type_header(Some("application/json")),
        br#"{"message":"test operation failed","metadata":{"type":"nexus.OperationError"},"details":{"state":"failed"}}"#,
        start,
    ).await;
    assert_eq!(response.status, 200);
    let calls = runtime.calls();
    let NexusResolution::CompletionReceived {
        start_time,
        outcome: NexusCompletionOutcome::Failed { failure },
        ..
    } = &calls[0].3
    else {
        panic!("expected a failed completion")
    };
    assert_eq!(*start_time, Some(time::OffsetDateTime::UNIX_EPOCH));
    let decoded = tokeira_proto::conversions::common::payload_to_failure(failure);
    assert_eq!(decoded.message, "test operation failed");
}

/// The listener refuses an unsupported client after its token is read and before
/// anything else (`service/frontend/nexus_completion_http_handler.go:127-137,201-210
/// @ v1.32.0`).
#[tokio::test]
async fn an_unsupported_client_completes_nothing() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let token = encoded_token(RunKey::new(), "op-2", 11);
    let long = "x".repeat(4097);
    let post = async |user_agent, token, operation_token| {
        let response = tokeira_edge::handle_nexus_callback_with_start(
            &runtime,
            Some(user_agent),
            Some(token),
            Some(operation_token),
            Some("succeeded"),
            &nexus_content_type_header(Some("application/json")),
            b"null",
            tokeira_edge::CallbackStart::default(),
        )
        .await;
        let body = String::from_utf8(response.body.unwrap_or_default()).unwrap();
        (response.status, body)
    };

    let (status, body) = post("Nexus-go-sdk/v2.0.0", "unreadable", "token").await;
    assert_eq!(status, 400);
    assert!(body.starts_with("invalid callback token"), "{body}");
    assert_eq!(
        post("Nexus-go-sdk/v2.0.0", &token, &long).await,
        (
            400,
            "Client version 2.0.0 is not supported. Server supports Nexus-go-sdk versions: <2.0.0"
                .to_owned()
        )
    );
    assert!(runtime.calls().is_empty());

    assert_eq!(post("Nexus-go-sdk/v1.99.99", &token, "token").await.0, 200);
    assert_eq!(runtime.calls().len(), 1);
}

#[tokio::test]
async fn failed_completion_forwards_cause_and_token_for_fenced_wrapping() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let token = encoded_token(RunKey::new(), "op-2", 11);

    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        Some("operation-token"),
        Some("failed"),
        &nexus_content_type_header(Some("application/json")),
        &failure_body("boom"),
    )
    .await;

    assert_eq!(response.status, 200);
    let calls = runtime.calls();
    assert_eq!(calls.len(), 1);
    match &calls[0].3 {
        NexusResolution::CompletionReceived {
            operation_token,
            outcome: NexusCompletionOutcome::Failed { failure },
            ..
        } => {
            assert_eq!(operation_token, "operation-token");
            assert_eq!(
                failure.metadata.get("encoding").map(Vec::as_slice),
                Some(b"temporal/failure+proto".as_slice())
            );
        }
        other => panic!("failed → Failed, got {other:?}"),
    }
}

#[tokio::test]
async fn callback_preserves_sdk_bytes_and_rejects_excess_depth_before_resolution() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let token = encoded_token(RunKey::new(), "op-2", 11);
    let leaf = r#"{"metadata":{"type":"other"},"details":{"z":1.00,"a":"<>&\"&"},"cause":{"message":"inner<&>","details":null}}"#;
    for depth in [91, 110, 90] {
        let wrappers = depth - 2;
        let body = format!(
            r#"{{"metadata":{{"type":"nexus.OperationError","unwrap-error":"true"}},"details":{{"state":"failed"}},"cause":{}{}{}}}"#,
            r#"{"cause":"#.repeat(wrappers),
            leaf,
            "}".repeat(wrappers)
        );
        let response = handle_nexus_callback(
            &runtime,
            Some(&token),
            None,
            Some("failed"),
            &nexus_content_type_header(Some("application/json")),
            body.as_bytes(),
        )
        .await;
        if depth > 90 {
            assert_eq!(response.status, 400);
            assert_eq!(response.body.as_deref(), Some(b"bad request".as_slice()));
            assert!(runtime.calls().is_empty());
            continue;
        }
        assert_eq!(response.status, 200);
        let calls = runtime.calls();
        let NexusResolution::CompletionReceived {
            outcome: NexusCompletionOutcome::Failed { failure },
            ..
        } = &calls[0].3
        else {
            panic!()
        };
        let cause = tokeira_proto::conversions::common::payload_to_failure(failure);
        let mut chain = std::iter::successors(Some(&cause), |f| f.cause.as_deref());
        assert_eq!(chain.clone().count(), depth);
        let opaque = chain.nth(wrappers).unwrap();
        let Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(info)) =
            &opaque.failure_info
        else {
            panic!()
        };
        assert_eq!(info.details.as_ref().unwrap().payloads[0].data,
            br#"{"metadata":{"type":"other"},"details":{"z":1.00,"a":"\u003c\u003e\u0026\"\u0026"},"cause":{"message":"inner\u003c\u0026\u003e","details":null}}"#);
    }
}

#[tokio::test]
async fn canceled_completion_resolves_to_canceled_and_returns_200() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let token = encoded_token(RunKey::new(), "op-3", 13);

    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        Some("operation-token"),
        Some("canceled"),
        // A charset parameter must not defeat the content-type check.
        &nexus_content_type_header(Some("application/json; charset=utf-8")),
        &failure_body("user canceled"),
    )
    .await;

    assert_eq!(response.status, 200);
    let calls = runtime.calls();
    assert_eq!(calls.len(), 1);
    assert!(matches!(
        calls[0].3,
        NexusResolution::CompletionReceived {
            ref operation_token,
            outcome: NexusCompletionOutcome::Canceled { ref failure },
            ..
        } if operation_token == "operation-token" && matches!(
            tokeira_proto::conversions::common::payload_to_failure(failure).failure_info,
            Some(tokeira_proto::failure::failure::FailureInfo::CanceledFailureInfo(_))
        )
    ));
}

#[tokio::test]
async fn already_resolved_or_absent_operation_returns_404() {
    let runtime = FakeRuntime::new(Behavior::Rejected);
    let token = encoded_token(RunKey::new(), "op-4", 17);

    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        None,
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(
        response.status, 404,
        "kernel rejection → not-found (idempotent)"
    );
    assert_eq!(runtime.calls().len(), 1, "resolution was attempted");
}

#[tokio::test]
async fn transient_runtime_error_returns_503() {
    let runtime = FakeRuntime::new(Behavior::Errored);
    let token = encoded_token(RunKey::new(), "op-5", 19);

    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        None,
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(
        response.status, 503,
        "transient internal failure → retryable 503"
    );
}

#[tokio::test]
async fn missing_token_is_bad_request_and_does_not_resolve() {
    let runtime = FakeRuntime::new(Behavior::Accepted);

    let response = handle_nexus_callback(
        &runtime,
        None,
        None,
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(response.status, 400);
    assert!(
        runtime.calls().is_empty(),
        "no resolution for a missing token"
    );
}

#[tokio::test]
async fn undecodable_token_is_bad_request_and_does_not_resolve() {
    let runtime = FakeRuntime::new(Behavior::Accepted);

    let response = handle_nexus_callback(
        &runtime,
        Some("not-a-valid-token"),
        None,
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(response.status, 400);
    assert!(runtime.calls().is_empty());
}

#[tokio::test]
async fn wrong_version_token_is_bad_request() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    // A well-formed `{v,d}` envelope carrying an unsupported version: the envelope parses
    // but the version check fails (`DecodeCallbackToken` → InvalidArgument @ v1.32.0).
    let valid = encoded_token(RunKey::new(), "op-6", 23);
    let wrong_version = valid.replace("\"v\":1", "\"v\":2");
    assert_ne!(valid, wrong_version, "the version substitution took effect");

    let response = handle_nexus_callback(
        &runtime,
        Some(&wrong_version),
        None,
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(response.status, 400);
    assert!(runtime.calls().is_empty());
}

/// The messages of `completionHTTPHandler.ServeHTTP`
/// (`common/nexus/nexusrpc/completion.go:257-303 @ v1.32.0`), and of the handler behind it
/// for a result (`service/frontend/nexus_completion_http_handler.go:219-224 @ v1.32.0`).
#[tokio::test]
async fn a_completion_that_cannot_be_read_is_refused_in_the_words_of_v1_32_0() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let token = encoded_token(RunKey::new(), "op-7", 29);
    let json = Some("application/json");
    for (state, content_type, body, message) in [
        (None, None, "", r#"invalid request operation state: """#),
        (
            Some("run\"ning"),
            json,
            "{}",
            r#"invalid request operation state: "run\"ning""#,
        ),
        (
            Some("failed"),
            None,
            "{}",
            r#"invalid request content type: """#,
        ),
        (
            Some("canceled"),
            Some(r#"text/plain; charset="x""#),
            "{}",
            r#"invalid request content type: "text/plain; charset=\"x\"""#,
        ),
        (
            Some("failed"),
            json,
            "{ this is not valid json",
            "failed to decode Failure from request body",
        ),
        (
            Some("succeeded"),
            Some("application/x-temporal-payload"),
            "\u{7f}",
            "invalid result content",
        ),
    ] {
        let response = handle_nexus_callback(
            &runtime,
            Some(&token),
            None,
            state,
            &nexus_content_type_header(content_type),
            body.as_bytes(),
        )
        .await;
        assert_eq!(response, CallbackResponse::bad_request(message));
    }
    // 0.9.1 tries again after a 413 only, and its form of a failure can be the larger one.
    let upgrading = FakeRuntime {
        upgrade_unfinished: true,
        ..FakeRuntime::new(Behavior::Accepted)
    };
    for (state, message, during_an_upgrade) in [
        (
            Some("failed"),
            "failed to read Failure from request body",
            413,
        ),
        (
            Some("canceled"),
            "failed to read Failure from request body",
            413,
        ),
        (Some("succeeded"), "invalid result content", 400),
        (None, r#"invalid request operation state: """#, 400),
    ] {
        let refusal = CallbackResponse::bad_request(message);
        assert_eq!(tokeira_edge::unreadable_body(state), refusal);
        assert_eq!(tokeira_edge::oversized_body(&runtime, state), refusal);
        assert_eq!(
            tokeira_edge::oversized_body(&upgrading, state),
            CallbackResponse {
                status: during_an_upgrade,
                ..refusal
            }
        );
    }
    assert!(runtime.calls().is_empty());
}

/// A token whose argument identifier exercises the `Uuid`-backed run key end to end:
/// the handler must forward the exact run key without mangling it.
#[tokio::test]
async fn forwards_exact_run_key_from_token() {
    let runtime = FakeRuntime::new(Behavior::Accepted);
    let run_key = RunKey(Uuid::from_u128(0x1234_5678_9abc_def0_1122_3344_5566_7788));
    let token = encoded_token(run_key, "op-11", 43);

    let response = handle_nexus_callback(
        &runtime,
        Some(&token),
        None,
        Some("succeeded"),
        &nexus_content_type_header(None),
        b"",
    )
    .await;

    assert_eq!(response.status, 200);
    assert_eq!(runtime.calls()[0].0, run_key);
}
