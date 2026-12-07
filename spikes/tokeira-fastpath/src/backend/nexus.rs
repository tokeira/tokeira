//! Nexus operations a fast-path run calls: the start and cancel requests its
//! scheduled operations owe, and the outcomes that come back for them.
//!
//! A [`CrossRunEffect::NexusStart`] or [`CrossRunEffect::NexusCancel`] reaches
//! the `cross_run` delivery loop after the commit that owes it, as v1.31.0's
//! outbound queue runs an invocation or cancelation task after the workflow
//! task that scheduled it (`executeInvocationTask`, `executeCancelationTask`,
//! `components/nexusoperations/executors.go` @ v1.31.0). The calls follow the
//! existing runtime's driver (`tokeira-runtime`,
//! `publisher/outbound/nexus.rs`), with the fast path's storage:
//!
//! - **External endpoint.** The call is an HTTP request; its answer is recorded
//!   on the run at once, fenced on the attempt the effect names.
//! - **Worker endpoint.** The request goes to the shared Nexus task broker,
//!   which a worker polls; the worker's answer arrives through the edge and is
//!   recorded by [`FastPath::resolve_nexus_operation`] or
//!   [`FastPath::record_nexus_cancellation_attempt`]. A start carries a
//!   completion callback to the engine's own listener, so an async operation's
//!   completion is recorded the same way.
//! - **No such endpoint.** The start fails the operation, and a cancel fails
//!   without retry, as v1.31.0 answers both.
//!
//! **Retries and timeouts.** The kernel holds an operation's attempt count and
//! backoff; the run arms a pure task at the end of each backoff and at each
//! deadline (`workflow.rs`, `NexusRetryDue`, `NexusCancelRetryDue`,
//! `NexusTimeout`). A call checks the deadlines again before it is made, as the
//! driver does, so a call that ran late never outlives its operation.
//!
//! **Idempotency.** Each outcome is recorded with the attempt the call was made
//! for; the kernel refuses one for an attempt that has moved on, and the effect
//! is owed only while its attempt is current (`WorkflowRun::owes`). A repeat
//! after a crash makes the call again with the same request id, as v1.31.0
//! retries an invocation task it could not record.

use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;
use time::OffsetDateTime;
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{
    NexusCancellationAttemptOutcome, NexusCancellationAttemptedRequest,
    NexusOperationResolvedRequest, NexusResolution, PendingNexusOperation, WorkflowState,
};
use tokeira_runtime::{
    EndpointTarget, KernelRejected, NexusCancelResult, NexusCompletionClient,
    NexusCompletionRuntimeConfig, NexusCompletionToken, NexusEndpointRegistry, NexusHttpClient,
    NexusHttpFailureBody, NexusQueueKey, NexusStartResult, NexusTaskBroker, NexusTaskRequest,
    NexusWorkflowAttempt, NoopNexusCompletionClient, NoopNexusHttpClient, evaluate_nexus_timeout,
    metrics, nexus_operation_next_attempt_at, system_callback_post_url,
};
use tokeira_types::{NamespaceId, Payload, Payloads, RunKey, TaskQueueName};

use super::{FastPath, at};
use crate::{
    failure::{self, WireFailure},
    workflow::{CrossRunEffect, pending_nexus},
};

/// What a fast-path run's Nexus calls go through. A serving process passes
/// the existing runtime's: the same endpoint registry the operator API edits,
/// the same HTTP clients, the broker workers poll, and the callback listener's
/// address.
#[derive(Clone)]
pub struct NexusDeps {
    /// Endpoints by name.
    pub endpoints: NexusEndpointRegistry,
    /// Calls to external endpoints.
    pub http: Arc<dyn NexusHttpClient>,
    /// The queue workers poll for worker endpoints' tasks.
    pub tasks: NexusTaskBroker,
    /// Deliveries of completion callbacks.
    pub completions: Arc<dyn NexusCompletionClient>,
    /// Where an async operation's completion is sent, and how callbacks are
    /// delivered.
    pub completion_config: NexusCompletionRuntimeConfig,
}

impl Default for NexusDeps {
    /// No endpoints, and clients that make no calls: an operation fails as one
    /// whose endpoint does not exist.
    fn default() -> Self {
        Self {
            endpoints: NexusEndpointRegistry::default(),
            http: Arc::new(NoopNexusHttpClient),
            tasks: NexusTaskBroker::default(),
            completions: Arc::new(NoopNexusCompletionClient),
            completion_config: NexusCompletionRuntimeConfig::default(),
        }
    }
}

impl std::fmt::Debug for NexusDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NexusDeps")
            .field("completion_config", &self.completion_config)
            .finish_non_exhaustive()
    }
}

impl FastPath {
    /// Make attempt `attempt` of the start call of the operation scheduled at
    /// `scheduled` on the run at `source`, if it is still owed.
    pub(super) async fn nexus_start(
        &self,
        source: &ExecutionKey,
        scheduled: i64,
        attempt: u32,
    ) -> Result<()> {
        let effect = CrossRunEffect::NexusStart {
            scheduled_event_id: scheduled,
            attempt,
        };
        let Some((state, op)) = self.owed_nexus(source, &effect, scheduled).await? else {
            return Ok(());
        };
        if self.timed_out(&state, &op).await? {
            return Ok(());
        }
        let resolution = match self.nexus.endpoints.resolve(&op.endpoint) {
            // An unknown endpoint fails the operation itself, not wrapped in a
            // NexusOperationFailureInfo, as the existing runtime records it.
            None => NexusResolution::Failed {
                failure: failure::payload(&failure::application(
                    format!("nexus endpoint not found: {}", op.endpoint),
                    "NexusOperationFailure",
                    false,
                    None,
                )),
            },
            Some(config) => match &config.target {
                EndpointTarget::External { address } => {
                    // Trace headers carry the caller's span; the fast path
                    // keeps no spans across the call.
                    let called = std::time::Instant::now();
                    let result = self
                        .nexus
                        .http
                        .start_operation(
                            address,
                            &op.operation_id,
                            &op.service,
                            &op.operation,
                            &op.input,
                            op.schedule_to_close_timeout,
                            &[],
                        )
                        .await;
                    let outcome = match &result {
                        Ok(NexusStartResult::SyncCompleted { .. }) => "successful".to_owned(),
                        Ok(NexusStartResult::AsyncAccepted { .. }) => "pending".to_owned(),
                        Ok(NexusStartResult::SyncFailed { .. }) => {
                            "operation-unsuccessful:failed".to_owned()
                        }
                        Ok(NexusStartResult::HandlerError { error_type, .. }) => {
                            format!("handler-error:{error_type}")
                        }
                        Err(_) => "unknown-error".to_owned(),
                    };
                    self.outbound_metric(
                        state.namespace_id,
                        "StartOperation",
                        &outcome,
                        called.elapsed(),
                    )
                    .await;
                    start_resolution(&op, result)
                }
                EndpointTarget::Worker {
                    namespace_id,
                    task_queue,
                } => {
                    self.publish_start(&state, &op, *namespace_id, task_queue.clone())
                        .await;
                    return Ok(());
                }
            },
        };
        self.resolve_nexus_operation(
            state.run_key,
            op.operation_id,
            scheduled,
            Some(attempt),
            resolution,
        )
        .await
        .map(drop)
    }

    /// Deliver attempt `attempt` of the cancellation requested at `requested`
    /// to the operation scheduled at `scheduled`, if it is still owed.
    pub(super) async fn nexus_cancel(
        &self,
        source: &ExecutionKey,
        scheduled: i64,
        requested: i64,
        attempt: u32,
    ) -> Result<()> {
        let effect = CrossRunEffect::NexusCancel {
            scheduled_event_id: scheduled,
            requested_event_id: requested,
            attempt,
        };
        let Some((state, op)) = self.owed_nexus(source, &effect, scheduled).await? else {
            return Ok(());
        };
        if self.timed_out(&state, &op).await? {
            return Ok(());
        }
        let outcome = match self.nexus.endpoints.resolve(&op.endpoint) {
            None => NexusCancellationAttemptOutcome::NonRetryableFailure {
                failure: failure::payload(&failure::application(
                    format!("nexus endpoint not found: {}", op.endpoint),
                    "CallError",
                    true,
                    None,
                )),
            },
            Some(config) => match &config.target {
                EndpointTarget::External { address } => {
                    let called = std::time::Instant::now();
                    let result = self
                        .nexus
                        .http
                        .cancel_operation(
                            address,
                            &op.service,
                            &op.operation,
                            &op.operation_token,
                            &[],
                        )
                        .await;
                    let outcome = match &result {
                        Ok(NexusCancelResult::Succeeded) => "successful".to_owned(),
                        Ok(NexusCancelResult::HandlerError { error_type, .. }) => {
                            format!("handler-error:{error_type}")
                        }
                        Ok(NexusCancelResult::UnexpectedResponse { .. }) | Err(_) => {
                            "unknown-error".to_owned()
                        }
                    };
                    self.outbound_metric(
                        state.namespace_id,
                        "CancelOperation",
                        &outcome,
                        called.elapsed(),
                    )
                    .await;
                    let now = OffsetDateTime::now_utc();
                    match result {
                        Ok(NexusCancelResult::Succeeded) => {
                            NexusCancellationAttemptOutcome::Succeeded
                        }
                        Ok(NexusCancelResult::HandlerError {
                            error_type,
                            failure,
                            retryable,
                        }) => cancel_failure(
                            &op,
                            handler_failure(&error_type, failure.as_ref()),
                            retryable,
                            now,
                        ),
                        Ok(NexusCancelResult::UnexpectedResponse { message }) => cancel_failure(
                            &op,
                            failure::application(message, "CallError", false, None),
                            true,
                            now,
                        ),
                        Err(error) => cancel_failure(
                            &op,
                            failure::application(error.to_string(), "CallError", false, None),
                            true,
                            now,
                        ),
                    }
                }
                EndpointTarget::Worker {
                    namespace_id,
                    task_queue,
                } => {
                    let request = NexusTaskRequest::CancelOperation {
                        service: op.service.clone(),
                        operation_id: op.operation_id.clone(),
                        operation: op.operation.clone(),
                        operation_token: op.operation_token.clone(),
                    };
                    let delivery = NexusWorkflowAttempt {
                        generation: attempt,
                        requested_event_id: Some(requested),
                    };
                    self.publish(
                        &state,
                        &op,
                        *namespace_id,
                        task_queue.clone(),
                        delivery,
                        request,
                    )
                    .await;
                    return Ok(());
                }
            },
        };
        self.record_nexus_cancellation_attempt(
            state.run_key,
            op.operation_id,
            scheduled,
            requested,
            attempt,
            outcome,
        )
        .await
        .map(drop)
    }

    /// Record an outcome of the operation scheduled at `scheduled_event_id`
    /// on the fast-path run `run_key`: a call's answer, a worker's response,
    /// an async completion or a timeout. `expected_attempt` fences a call's
    /// answer to the attempt it was made for.
    ///
    /// `Ok(false)` when the kernel refuses it as stale or already recorded, or
    /// the run has closed, as the existing runtime answers; the edge counts that
    /// as a repeat.
    pub async fn resolve_nexus_operation(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        expected_attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool> {
        let key = self.key_of(run_key)?;
        let outcome = self
            .transition(
                &key,
                |c, ctx| {
                    let request = NexusOperationResolvedRequest {
                        expected_attempt,
                        operation_id: operation_id.clone(),
                        scheduled_event_id,
                        resolution: resolution.clone(),
                        now: at(ctx.now_unix_nanos()),
                    };
                    c.resolve_nexus(request, ctx).map(|t| t.next_state)
                },
                |_| Ok(()),
            )
            .await;
        self.recorded(outcome).await
    }

    /// Record one attempt to deliver the cancellation requested at
    /// `requested_event_id` to the operation scheduled at `scheduled_event_id`.
    /// `Ok(false)` as for [`Self::resolve_nexus_operation`].
    pub async fn record_nexus_cancellation_attempt(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        requested_event_id: i64,
        expected_attempt: u32,
        outcome: NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        let key = self.key_of(run_key)?;
        let result = self
            .transition(
                &key,
                |c, ctx| {
                    let request = NexusCancellationAttemptedRequest {
                        expected_attempt,
                        operation_id: operation_id.clone(),
                        scheduled_event_id,
                        requested_event_id,
                        outcome: outcome.clone(),
                        now: at(ctx.now_unix_nanos()),
                    };
                    c.record_nexus_cancellation(request, ctx)
                        .map(|t| t.next_state)
                },
                |_| Ok(()),
            )
            .await;
        self.recorded(result).await
    }

    /// Count one call to an external endpoint, tagged by the caller's
    /// namespace name, as v1.31.0's history service counts it
    /// (`OutboundRequestCounter`, `OutboundRequestLatency`,
    /// `components/nexusoperations/executors.go:320-331` @ v1.31.0) and the
    /// existing runtime's publisher records it, with the same helpers and
    /// outcome tags (`startCallOutcomeTag`). A call to an external endpoint
    /// never passes through Tokeira's frontend, so its failure source is
    /// unknown. A worker endpoint's call is counted by the edge when the
    /// worker answers. Without a namespace name (a test harness, or a
    /// namespace being deleted) nothing is counted rather than a wrong tag.
    async fn outbound_metric(
        &self,
        namespace_id: NamespaceId,
        method: &str,
        outcome: &str,
        latency: std::time::Duration,
    ) {
        let Ok((Some(namespace), _)) = self.namespace_name(namespace_id).await else {
            return;
        };
        metrics::record_nexus_outbound_request(&namespace, method, "_unknown_", outcome);
        metrics::record_nexus_outbound_latency(&namespace, method, latency);
    }

    /// Wake history long-polls for a recorded outcome; a refused one is no
    /// error.
    async fn recorded(&self, outcome: Result<WorkflowState>) -> Result<bool> {
        match outcome {
            Ok(state) => {
                self.waits.notify(state.run_key, state.last_event_id).await;
                Ok(true)
            }
            Err(error) if error.downcast_ref::<KernelRejected>().is_some() => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// The run's state and the pending operation, while `effect` is owed.
    async fn owed_nexus(
        &self,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        scheduled: i64,
    ) -> Result<Option<(WorkflowState, PendingNexusOperation)>> {
        self.read(source, |c| {
            if !c.owes(effect) {
                return Ok(None);
            }
            Ok(c.state()?.and_then(|state| {
                let op = pending_nexus(&state, scheduled).cloned()?;
                Some((state, op))
            }))
        })
        .await
    }

    /// Time the operation out instead of calling, if a deadline has passed: a
    /// call discovered late gets no new time (`executeInvocationTask`,
    /// `components/nexusoperations/executors.go` @ v1.31.0; the existing
    /// driver checks the same before its I/O).
    async fn timed_out(&self, state: &WorkflowState, op: &PendingNexusOperation) -> Result<bool> {
        let Some(timeout_type) = evaluate_nexus_timeout(op, OffsetDateTime::now_utc()) else {
            return Ok(false);
        };
        self.resolve_nexus_operation(
            state.run_key,
            op.operation_id.clone(),
            op.scheduled_event_id,
            None,
            NexusResolution::TimedOut { timeout_type },
        )
        .await?;
        Ok(true)
    }

    /// Queue a start for a worker endpoint, with a completion callback to the
    /// engine's listener. A worker handler posts its async outcome there, which
    /// is v1.31.0's callback-URL-template mode (`UseSystemCallbackURL` off,
    /// `components/nexusoperations/executors.go:122-160` @ v1.31.0); the
    /// existing runtime attaches the same callback, with its request id set to
    /// the operation id.
    async fn publish_start(
        &self,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
    ) {
        let token = NexusCompletionToken {
            originator_run_key: state.run_key,
            operation_id: op.operation_id.clone(),
            scheduled_event_id: op.scheduled_event_id,
            request_id: op.operation_id.clone(),
            endpoint: op.endpoint.clone(),
            service: op.service.clone(),
            operation: op.operation.clone(),
        };
        let (callback_url, callback_token) = match token.encode() {
            Ok(encoded) => (
                Some(system_callback_post_url(
                    &self.nexus.completion_config.system_callback_url,
                )),
                Some(encoded),
            ),
            // Dispatch without a callback rather than drop the operation; the
            // caller then waits on its timeouts. The existing runtime does the
            // same.
            Err(error) => {
                tracing::warn!(?error, operation_id = %op.operation_id, "completion token did not encode");
                (None, None)
            }
        };
        let request = NexusTaskRequest::StartOperation {
            service: op.service.clone(),
            operation: op.operation.clone(),
            request_id: op.operation_id.clone(),
            payload: op.input.0.first().cloned(),
            scheduled_time: Some(op.scheduled_at),
            callback_url,
            callback_token,
        };
        let delivery = NexusWorkflowAttempt {
            generation: op.attempt,
            requested_event_id: None,
        };
        self.publish(state, op, namespace_id, task_queue, delivery, request)
            .await;
    }

    /// Queue a task for a worker endpoint. The broker keeps the route back to
    /// this run and attempt; the worker's response reaches the run through the
    /// edge. The queue is in memory: a restart loses it, and the outbox
    /// rebuild queues every task still owed again.
    async fn publish(
        &self,
        state: &WorkflowState,
        op: &PendingNexusOperation,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        delivery: NexusWorkflowAttempt,
        request: NexusTaskRequest,
    ) {
        self.nexus
            .tasks
            .publish_workflow_versioned(
                NexusQueueKey::from_version(namespace_id, task_queue, state.effective_deployment()),
                state.run_key,
                op.operation_id.clone(),
                op.scheduled_event_id,
                delivery,
                request,
            )
            .await;
    }
}

/// An external endpoint's answer to a start, as the existing driver maps it.
/// A failure names the operation on a `NexusOperationFailureInfo` whose cause
/// is the call's own failure (`handleNonRetryableStartOperationError`,
/// `createNexusOperationFailure`, `components/nexusoperations/executors.go:
/// 533-560, 878-899` @ v1.31.0).
fn start_resolution(
    op: &PendingNexusOperation,
    result: Result<NexusStartResult>,
) -> NexusResolution {
    let failed = |cause: WireFailure| NexusResolution::Failed {
        failure: failure::payload(&failure::nexus_operation(
            op.scheduled_event_id,
            &op.endpoint,
            &op.service,
            &op.operation,
            cause,
        )),
    };
    match result {
        Ok(NexusStartResult::SyncCompleted { result, links }) => {
            NexusResolution::Completed { result, links }
        }
        Ok(NexusStartResult::AsyncAccepted {
            operation_token,
            links,
        }) => NexusResolution::Started {
            operation_token,
            links,
        },
        Ok(NexusStartResult::SyncFailed { message }) => failed(failure::application(
            message,
            "NexusOperationFailure",
            false,
            None,
        )),
        Ok(NexusStartResult::HandlerError {
            error_type,
            failure,
            ..
        }) => failed(handler_failure(&error_type, failure.as_ref())),
        Err(error) => failed(failure::application(
            error.to_string(),
            "CallError",
            true,
            None,
        )),
    }
}

/// A handler error as v1.31.0 turns a Nexus failure into a Temporal one
/// (`NexusFailureToTemporalFailure`, `common/nexus/failure.go:181-305`
/// @ v1.31.0): a `NexusHandlerFailureInfo` of the error's type, caused by an
/// application failure of type `NexusFailure` whose details carry the
/// handler's failure, message cleared, as JSON, so an SDK recovers its
/// metadata and details. The existing runtime's `external_handler_failure`
/// writes the same object, with its fields in this order.
fn handler_failure(error_type: &str, body: Option<&NexusHttpFailureBody>) -> WireFailure {
    let cause = body.map(|body| {
        let details = (!body.metadata.is_empty() || !body.details.is_null()).then(|| {
            let mut fields = vec![format!("{}:\"\"", failure::json_string("message"))];
            if !body.metadata.is_empty() {
                let entries: Vec<String> = body
                    .metadata
                    .iter()
                    .map(|(key, value)| {
                        format!(
                            "{}:{}",
                            failure::json_string(key),
                            failure::json_string(value)
                        )
                    })
                    .collect();
                fields.push(format!(
                    "{}:{{{}}}",
                    failure::json_string("metadata"),
                    entries.join(",")
                ));
            }
            if !body.details.is_null() {
                fields.push(format!(
                    "{}:{}",
                    failure::json_string("details"),
                    body.details
                ));
            }
            Payloads(vec![Payload {
                data: format!("{{{}}}", fields.join(",")).into_bytes(),
                metadata: BTreeMap::from([("encoding".to_owned(), "json/plain".to_owned())]),
                external_payloads: Vec::new(),
            }])
        });
        failure::application(
            body.message.clone(),
            "NexusFailure",
            false,
            details.as_ref(),
        )
    });
    let message = body.map(|body| body.message.clone()).unwrap_or_default();
    failure::nexus_handler(message, error_type, cause)
}

/// A failed cancel delivery's outcome: retried with the operation's backoff
/// while that leaves time before its schedule-to-close deadline, as the
/// existing runtime's `cancellation_failure_outcome` decides.
fn cancel_failure(
    op: &PendingNexusOperation,
    failure: WireFailure,
    retryable: bool,
    now: OffsetDateTime,
) -> NexusCancellationAttemptOutcome {
    let failure = failure::payload(&failure);
    let failed_attempts = op
        .cancellation
        .as_ref()
        .map(|cancellation| cancellation.attempt)
        .unwrap_or_default();
    if retryable
        && let Some(next_attempt_at) = nexus_operation_next_attempt_at(
            failed_attempts,
            op.scheduled_at,
            op.schedule_to_close_timeout,
            now,
        )
    {
        return NexusCancellationAttemptOutcome::RetryableFailure {
            failure,
            next_attempt_at,
        };
    }
    NexusCancellationAttemptOutcome::NonRetryableFailure { failure }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_handler_failure_carries_its_body_as_json_details() {
        let body = NexusHttpFailureBody {
            message: "bad \"input\"".to_owned(),
            metadata: BTreeMap::from([("k".to_owned(), "v".to_owned())]),
            details: Default::default(),
        };
        let encoded = failure::payload(&handler_failure("BAD_REQUEST", Some(&body)));
        let text = String::from_utf8_lossy(&encoded.data);
        assert!(
            text.contains(r#"{"message":"","metadata":{"k":"v"}}"#),
            "{text}"
        );
        assert!(text.contains("BAD_REQUEST"));
    }

    // An external endpoint's answer maps as the existing driver maps it: a
    // sync result or async start passes through; an operation failure or a
    // failed call fails the operation, naming it.
    #[test]
    fn an_external_start_answer_maps_as_the_driver_maps_it() {
        let op = PendingNexusOperation {
            operation_id: "op-1".into(),
            scheduled_event_id: 5,
            endpoint: "external-endpoint".into(),
            service: "greeter".into(),
            operation: "greet".into(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
            started: false,
            started_at: None,
            attempt: 0,
            last_attempt_failure: None,
            next_attempt_at: None,
            operation_token: String::new(),
            input: Payloads(Vec::new()),
            cancellation: None,
        };
        let result = Payloads(vec![Payload::new(b"done".to_vec())]);
        assert_eq!(
            start_resolution(
                &op,
                Ok(NexusStartResult::SyncCompleted {
                    result: result.clone(),
                    links: Vec::new(),
                }),
            ),
            NexusResolution::Completed {
                result,
                links: Vec::new(),
            }
        );
        assert_eq!(
            start_resolution(
                &op,
                Ok(NexusStartResult::AsyncAccepted {
                    operation_token: "token-1".into(),
                    links: Vec::new(),
                }),
            ),
            NexusResolution::Started {
                operation_token: "token-1".into(),
                links: Vec::new(),
            }
        );
        let failed = [
            (
                Ok(NexusStartResult::SyncFailed {
                    message: "refused".into(),
                }),
                "NexusOperationFailure",
            ),
            (Err(anyhow::anyhow!("connection reset")), "CallError"),
        ];
        for (answer, cause) in failed {
            let NexusResolution::Failed { failure } = start_resolution(&op, answer) else {
                panic!("expected a failure");
            };
            let text = String::from_utf8_lossy(&failure.data);
            assert!(text.contains("external-endpoint"), "{text}");
            assert!(text.contains(cause), "{text}");
        }
    }
}
