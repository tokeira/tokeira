//! One durable Nexus attempt lifecycle, independent of timeout tracking. Due
//! timeouts win before I/O; backoff transitions preserve the stored deadline and
//! worker correlations retain the dispatching acquisition through the reply.

use std::{
    borrow::Cow,
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

use anyhow::{Result, ensure};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    Command, HistoryEventKind, Link, LinkWorkflowEventReference, NexusCancellationAttemptOutcome,
    NexusCancellationAttemptedRequest, NexusCancellationRetryRequest,
    NexusOperationResolvedRequest, NexusOperationRetryRequest, NexusResolution, NexusTimeoutType,
    OperationKind, PendingNexusOperation, WorkflowState, limits::SYSTEM_NEXUS_ENDPOINT,
};
use tokeira_proto::{conversions::common::failure_to_payload, enums::EventType};
use tokeira_storage::{CommitResult, OperationRow, RecoveryError, RunRepository};
use tokeira_types::NamespaceId;

use super::super::{
    RuntimeDispatchPublisher, call_error_failure, cancellation_failure_outcome,
    external_handler_failure, handler_failure, terminal_nexus_failure,
};
use crate::{
    circuit_breaker::{Destination, Permit},
    nexus::{
        EndpointTarget, NEXUS_MIN_REQUEST_TIMEOUT, NEXUS_REQUEST_TIMEOUT, NexusCancelResult,
        NexusDeliveryAuthority, NexusDeliveryState, NexusEndpointConfig, NexusRequestOptions,
        NexusStartCallback, NexusStartResult, NexusTaskRequest, NexusTransportError,
        NexusWindowEnd, NexusWorkflowAttempt, evaluate_nexus_timeout, nexus_backoff_at,
    },
    nexus_http::{
        HEADER_OPERATION_TIMEOUT, NexusResponseError, cancel_headers, http_headers, post_error,
        start_headers, validate_worker_content,
    },
    outbound::driver::Attempt,
    shard::ShardOwner,
};

/// What an operation's scheduled event says that the run's state doesn't.
struct ScheduledCall {
    headers: BTreeMap<String, String>,
    /// `None` if the event has the endpoint's name once more, as 0.9.1 wrote it.
    endpoint_id: Option<String>,
}

/// What becomes of an attempt before its call.
enum Call {
    /// It fails for good, because its endpoint doesn't exist.
    NoEndpoint,
    /// Its operation has less time left than a call needs.
    TooLate(NexusTimeoutType),
    Ready {
        endpoint: NexusEndpointConfig,
        headers: BTreeMap<String, String>,
        /// With a place in the queue, if workers take the call.
        attempt: Attempt,
    },
}

fn remaining(limit: Option<Duration>, elapsed: Duration) -> Option<Duration> {
    limit
        .filter(|d| d.is_positive())
        .map(|d| d.saturating_sub(elapsed))
}

fn request_timeout(
    limit: Option<(Duration, NexusTimeoutType)>,
) -> Result<std::time::Duration, NexusTimeoutType> {
    let Some((left, kind)) = limit else {
        return Ok(NEXUS_REQUEST_TIMEOUT.unsigned_abs());
    };
    if left < NEXUS_MIN_REQUEST_TIMEOUT {
        return Err(kind);
    }
    Ok(left.min(NEXUS_REQUEST_TIMEOUT).unsigned_abs())
}

/// How long the call that starts the operation may take, or the timeout that has
/// already ended the operation.
///
/// A positive schedule-to-start takes precedence even for an untrimmed
/// event. HTTP and history both resolve the returned type without calling
/// the handler (components/nexusoperations/executors.go:220-230,271-276,555-557 @ v1.32.0).
pub fn start_request_timeout(
    pending: &PendingNexusOperation,
    now: OffsetDateTime,
) -> Result<std::time::Duration, NexusTimeoutType> {
    let elapsed = now - pending.scheduled_at;
    request_timeout(
        remaining(pending.schedule_to_start_timeout, elapsed)
            .map(|d| (d, NexusTimeoutType::ScheduleToStart))
            .or_else(|| {
                remaining(pending.schedule_to_close_timeout, elapsed)
                    .map(|d| (d, NexusTimeoutType::ScheduleToClose))
            }),
    )
}

/// Tell the handler how long the operation may take, unless the workflow already set
/// that header.
pub fn set_operation_timeout(
    pending: &PendingNexusOperation,
    now: OffsetDateTime,
    headers: &mut BTreeMap<String, String>,
) {
    if headers
        .get(HEADER_OPERATION_TIMEOUT)
        .is_some_and(|s| !s.is_empty())
    {
        return;
    }
    // Start-to-close has not begun. Only the whole operation has spent
    // time waiting for dispatch (components/nexusoperations/executors.go:231-247
    // and common/nexus/util.go:14-16 @ v1.32.0).
    let computed = pending
        .start_to_close_timeout
        .filter(|d| d.is_positive())
        .into_iter()
        .chain(remaining(
            pending.schedule_to_close_timeout,
            now - pending.scheduled_at,
        ))
        .min();
    if let Some(timeout) = computed {
        headers.insert(
            HEADER_OPERATION_TIMEOUT.into(),
            format!("{}ms", timeout.whole_milliseconds()),
        );
    }
}

/// [`start_request_timeout`] for the call that cancels the operation.
pub fn cancel_request_timeout(
    pending: &PendingNexusOperation,
    now: OffsetDateTime,
) -> Result<std::time::Duration, NexusTimeoutType> {
    // The second cap sets the error type even if the first left less time.
    // Cancel only forwards the original header (components/nexusoperations/executors.go:715-736,773,836-851 @ v1.32.0).
    let started = pending
        .started_at
        .and_then(|at| remaining(pending.start_to_close_timeout, now - at));
    let limit = match remaining(
        pending.schedule_to_close_timeout,
        now - pending.scheduled_at,
    ) {
        Some(close) => Some((
            started.map_or(close, |d| d.min(close)),
            NexusTimeoutType::ScheduleToClose,
        )),
        None => started.map(|d| (d, NexusTimeoutType::StartToClose)),
    };
    request_timeout(limit)
}

/// The metric's outcome for a call that got no answer.
pub fn transport_outcome(error: &anyhow::Error) -> &'static str {
    // The deadline belongs to the call, not the operation timer
    // (components/nexusoperations/executors.go:975-977,1007-1009 @ v1.32.0).
    match error.downcast_ref::<NexusTransportError>() {
        Some(NexusTransportError::Deadline(_)) => "request-timeout",
        _ => "unknown-error",
    }
}

/// Whether this start counts against its endpoint in the circuit breaker
/// ([`crate::circuit_breaker::Permit::finish`]).
// Classify the call itself, before translating the reply or committing
// history. Operation results, size and token errors speak for a reachable
// handler (components/nexusoperations/executors.go:339-343,797-801,1023-1047 @ v1.32.0).
pub fn start_down(result: &Result<NexusStartResult>) -> bool {
    match result {
        Err(error) => !error.is::<NexusResponseError>(),
        Ok(NexusStartResult::HandlerError { retryable, .. }) => *retryable,
        Ok(_) => false,
    }
}

/// [`start_down`] for the call that cancels an operation.
pub fn cancel_down(result: &Result<NexusCancelResult>) -> bool {
    match result {
        Err(error) => !error.is::<NexusResponseError>(),
        Ok(NexusCancelResult::HandlerError { retryable, .. }) => *retryable,
        Ok(NexusCancelResult::UnexpectedResponse { .. }) => true,
        Ok(NexusCancelResult::Succeeded) => false,
    }
}

/// The metric's outcome for a start call.
// The retry decision and metric must agree about what kind of request
// failed (components/nexusoperations/executors.go:529-576,962-995 @ v1.32.0).
pub fn start_outcome(result: &Result<NexusStartResult>) -> Cow<'static, str> {
    match result {
        Ok(NexusStartResult::SyncCompleted { .. }) => "successful",
        Ok(NexusStartResult::AsyncAccepted { .. }) => "pending",
        Ok(NexusStartResult::SyncFailed { .. }) => "operation-unsuccessful:failed",
        Ok(NexusStartResult::SyncCanceled { .. }) => "operation-unsuccessful:canceled",
        Ok(NexusStartResult::HandlerError { error_type, .. }) => {
            return format!("handler-error:{error_type}").into();
        }
        Err(error)
            if matches!(
                error.downcast_ref::<NexusResponseError>(),
                Some(NexusResponseError::InvalidToken(_))
            ) =>
        {
            "invalid-operation-token"
        }
        Err(error) => transport_outcome(error),
    }
    .into()
}

/// What an external handler's answer to a start means for the operation. An error means
/// that the answer can't be written to history, so the attempt has no outcome.
pub fn start_resolution(
    identities: &dyn tokeira_types::IdentitySource,
    pending: &PendingNexusOperation,
    result: Result<NexusStartResult>,
    now: OffsetDateTime,
) -> Result<NexusResolution> {
    let failure = match result {
        Ok(NexusStartResult::SyncCompleted { result, links }) => {
            return Ok(NexusResolution::Completed { result, links });
        }
        Ok(NexusStartResult::AsyncAccepted {
            operation_token,
            links,
        }) => {
            return Ok(NexusResolution::Started {
                operation_token,
                links,
            });
        }
        Ok(NexusStartResult::SyncCanceled { failure }) => {
            let cause = super::super::nexus_failure_to_temporal(&failure)?;
            let cause = crate::normalize_nexus_cancellation(cause);
            return Ok(NexusResolution::CanceledWithFailure {
                failure: super::super::wrapped_operation_failure(pending, cause),
            });
        }
        Ok(NexusStartResult::SyncFailed { failure }) => {
            return Ok(terminal_nexus_failure(
                pending,
                super::super::nexus_failure_to_temporal(&failure)?,
            ));
        }
        Ok(NexusStartResult::HandlerError {
            error_type,
            failure,
            retryable,
        }) => {
            let failure = external_handler_failure(&error_type, failure.as_ref())?;
            if !retryable {
                return Ok(terminal_nexus_failure(pending, failure));
            }
            failure
        }
        Err(error) if error.is::<NexusResponseError>() => {
            return Ok(terminal_nexus_failure(
                pending,
                call_error_failure(error.to_string(), true),
            ));
        }
        Err(error) => {
            // Only start replaces a deadline error with the public timeout text.
            let message = match error.downcast_ref::<NexusTransportError>() {
                Some(NexusTransportError::Deadline(_)) => "request timed out".to_owned(),
                _ => error.to_string(),
            };
            call_error_failure(message, false)
        }
    };
    Ok(NexusResolution::AttemptFailed {
        failure: failure_to_payload(&failure),
        completed_at: now,
        next_attempt_at: nexus_backoff_at(identities, pending.attempt, now),
    })
}

fn cancel_transport_failure(
    identities: &dyn tokeira_types::IdentitySource,
    attempt: u32,
    error: &anyhow::Error,
    now: OffsetDateTime,
) -> NexusCancellationAttemptOutcome {
    NexusCancellationAttemptOutcome::RetryableFailure {
        failure: failure_to_payload(&call_error_failure(error.to_string(), false)),
        completed_at: now,
        next_attempt_at: nexus_backoff_at(identities, attempt, now),
    }
}

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    /// Take one of the endpoint's places for a call to its workers. The driver has one
    /// already for a row that waited.
    fn with_place(
        &self,
        acquisition: &Attempt,
        caller: NamespaceId,
        endpoint: &str,
        cancel: bool,
    ) -> Result<Attempt> {
        let mut attempt = acquisition.clone();
        if !attempt
            .place
            .as_ref()
            .is_some_and(|place| place.is_for(caller, endpoint, cancel))
        {
            let place = self
                .nexus_broker
                .places
                .take(caller, endpoint, cancel)
                .inspect_err(|_| {
                    crate::metrics::record_nexus_wait_for_place(if cancel {
                        "CancelOperation"
                    } else {
                        "StartOperation"
                    });
                })?;
            attempt.place = Some(Arc::new(place));
        }
        Ok(attempt)
    }

    async fn stop_nexus_delivery(
        &self,
        row: &OperationRow,
        pending: &PendingNexusOperation,
        acquisition: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        self.source_outcome(
            row,
            Command::NexusDeliveryStopped {
                operation_id: pending.operation_id.clone(),
                incarnation: row.incarnation,
                now: self.clock.now(),
            },
            acquisition,
            owner,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn drive_nexus(
        &self,
        row: OperationRow,
        acquisition: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        acquisition.validate(owner)?;
        // Rediscovery can run many times while a worker has the task. The
        // disposable deadline may suppress a duplicate send, but only the
        // durable source can authorize a result, including a timeout.
        let delivery = match self.nexus_broker.delivery_state(&row).await {
            NexusDeliveryState::Open => return Ok(()),
            NexusDeliveryState::Over(delivery, end) => Some((delivery, end)),
            NexusDeliveryState::Unknown => None,
        };
        let source = match self.operation_source(&row, &acquisition, owner).await {
            Err(error)
                if matches!(
                    error.downcast_ref::<RecoveryError>(),
                    Some(RecoveryError::Obsolete)
                ) =>
            {
                if let Some((delivery, _)) = delivery {
                    self.nexus_broker.retire_delivery(&delivery).await;
                }
                return Err(error);
            }
            other => other?,
        };
        let pending = source
            .pending_nexus_operations
            .values()
            .find(|operation| operation.scheduled_event_id == row.incarnation.key.initiating_event)
            .cloned()
            .ok_or(RecoveryError::Obsolete)?;
        // Storage failure or a lease lapse can interrupt the original
        // write. A saturated acquisition must only retry that write.
        if acquisition.nexus_stop().is_some() {
            return self
                .stop_nexus_delivery(&row, &pending, &acquisition, owner)
                .await;
        }
        if let Some((delivery, end)) = delivery {
            if let Some(error) = end.handler_error() {
                return self
                    .expire_worker_delivery(
                        delivery,
                        end,
                        error,
                        &pending,
                        source.namespace_id,
                        owner,
                    )
                    .await;
            }
            // The queue's node can't take the call before its upgrade. The backoff of a
            // counted attempt would outlast that, so the same attempt begins again.
            end.record();
            delivery.release_destination();
            self.nexus_broker.retire_delivery(&delivery).await;
        }
        let now = self.clock.now();
        // An already due timer takes priority over redispatch. Discovery
        // can be delayed indefinitely without granting a new timeout anchor.
        if let Some(timeout_type) = evaluate_nexus_timeout(&pending, now) {
            self.source_outcome(
                &row,
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    expected_attempt: None,
                    operation_id: pending.operation_id,
                    scheduled_event_id: pending.scheduled_event_id,
                    resolution: NexusResolution::TimedOut { timeout_type },
                    now,
                }),
                &acquisition,
                owner,
            )
            .await?;
            return Ok(());
        }
        if row.due_at > now {
            return Ok(());
        }
        let retry = match row.incarnation.key.kind {
            OperationKind::NexusStart if pending.next_attempt_at.is_some() => {
                Some(Command::NexusOperationRetry(NexusOperationRetryRequest {
                    operation_id: pending.operation_id.clone(),
                    scheduled_event_id: pending.scheduled_event_id,
                    now,
                }))
            }
            OperationKind::NexusCancel
                if pending
                    .cancellation
                    .as_ref()
                    .is_some_and(|c| c.next_attempt_at.is_some()) =>
            {
                Some(Command::NexusCancellationRetry(
                    NexusCancellationRetryRequest {
                        operation_id: pending.operation_id.clone(),
                        scheduled_event_id: pending.scheduled_event_id,
                        requested_event_id: row.incarnation.requested_event,
                        now,
                    },
                ))
            }
            _ => None,
        };
        if let Some(command) = retry {
            self.source_outcome(&row, command, &acquisition, owner)
                .await?;
            // Reload through discovery after the retry transition; never invoke
            // using the phase snapshot that existed before it committed.
            return Ok(());
        }
        // Discovery learns the endpoint on the first source read. A held
        // incarnation is recognized before the next slot or source read. What
        // it was held for says which of the two admissions it has got.
        let (look, call) = match acquisition.take_reservation() {
            Some(permit) if permit.is_look() => (Some(permit), None),
            call => (None, call),
        };
        let permit = match call {
            Some(permit) => permit,
            None => self.nexus_broker.breakers.after_load(
                &row,
                Destination::nexus(
                    source.namespace_id,
                    &pending.endpoint,
                    row.incarnation.key.kind == OperationKind::NexusCancel,
                ),
                now,
            )?,
        };
        match row.incarnation.key.kind {
            OperationKind::NexusStart => {
                self.invoke_nexus_start(&row, &source, pending, &acquisition, owner, permit, look)
                    .await
            }
            OperationKind::NexusCancel => {
                self.invoke_nexus_cancel(&row, &source, pending, &acquisition, owner, permit, look)
                    .await
            }
            _ => Err(RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "Nexus handler received a different operation kind",
            }
            .into()),
        }
    }

    // Rediscovery settles the original call without holding an outbound
    // driver slot while matching waits. A lost broker has no deadline to
    // settle. The acquisition and incarnation that published the delivery
    // must still be current when the lane commits its failure.
    async fn expire_worker_delivery(
        &self,
        delivery: NexusDeliveryAuthority,
        end: NexusWindowEnd,
        (error_type, message): (&str, &str),
        pending: &PendingNexusOperation,
        namespace_id: tokeira_types::NamespaceId,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        // Both frontend methods return the same handler error, with no
        // explicit retry override (service/matching/matching_engine.go:2713-2717,
        // service/frontend/nexus_handler.go:483-486,702-705 and
        // common/nexus/failure.go:231-250 @ v1.32.0).
        let row = &delivery.row;
        let now = delivery.deadline();
        if end.counts_against_endpoint() {
            delivery.report_destination(true, now);
        } else {
            delivery.release_destination();
        }
        let failure = failure_to_payload(&handler_failure(error_type, message));
        let attempt = row.incarnation.attempt;
        let next_attempt_at = nexus_backoff_at(self.identities.as_ref(), attempt, now);
        let operation_id = pending.operation_id.clone();
        let scheduled_event_id = pending.scheduled_event_id;
        let (method, command) = match row.incarnation.key.kind {
            OperationKind::NexusStart => (
                "StartOperation",
                Command::NexusOperationResolved(NexusOperationResolvedRequest {
                    operation_id,
                    scheduled_event_id,
                    expected_attempt: Some(attempt),
                    resolution: NexusResolution::AttemptFailed {
                        failure,
                        completed_at: now,
                        next_attempt_at,
                    },
                    now,
                }),
            ),
            OperationKind::NexusCancel => (
                "CancelOperation",
                Command::NexusCancellationAttempted(NexusCancellationAttemptedRequest {
                    operation_id,
                    scheduled_event_id,
                    expected_attempt: attempt,
                    requested_event_id: row.incarnation.requested_event,
                    outcome: NexusCancellationAttemptOutcome::RetryableFailure {
                        failure,
                        completed_at: now,
                        next_attempt_at,
                    },
                    now,
                }),
            ),
            _ => return Err(RecoveryError::Obsolete.into()),
        };
        let result = self
            .source_outcome(row, command, &delivery.attempt, owner)
            .await;
        if matches!(
            result,
            Ok(CommitResult::Applied { .. } | CommitResult::Duplicate)
        ) {
            self.nexus_broker.retire_delivery(&delivery).await;
            end.record();
            if let Some(namespace) = self.resolve_namespace_name(namespace_id).await {
                // Only a timeout is laid at the worker's door, also when no worker had the
                // task (service/frontend/nexus_handler.go:450-455,483-486 @ v1.32.0).
                let source = match end {
                    NexusWindowEnd::Unanswered => "worker",
                    _ => "_unknown_",
                };
                crate::metrics::record_nexus_outbound_request(
                    &namespace,
                    method,
                    source,
                    &format!("handler-error:{error_type}"),
                );
                crate::metrics::record_nexus_outbound_latency(
                    &namespace,
                    method,
                    delivery.latency(),
                );
            }
        } else {
            // An OCC loss can be unrelated. Retain evidence across transient
            // failures, but a superseding incarnation will never rediscover
            // this route. Only discard the exact delivery that lost the race.
            if !delivery.attempt.acquisition.valid()
                || matches!(self.operation_source(row, &delivery.attempt, owner).await,
                    Err(ref error) if matches!(error.downcast_ref::<RecoveryError>(), Some(RecoveryError::Obsolete)))
            {
                self.nexus_broker.retire_delivery(&delivery).await;
            }
            result?;
        }
        Ok(())
    }

    // Each admitted attempt reloads exactly one event. The pending
    // projection carries durations and anchors but neither headers nor the
    // endpoint's ID. A failed read must leave the attempt pending rather than
    // silently change its request
    // (components/nexusoperations/executors.go:366-393,820-851 @ v1.32.0).
    async fn scheduled_call(
        &self,
        row: &OperationRow,
        pending: &PendingNexusOperation,
    ) -> Result<ScheduledCall> {
        let run = row.incarnation.key.source_run;
        let event = self.delivery_event(run, pending.scheduled_event_id).await?;
        match event.kind {
            HistoryEventKind::NexusOperationScheduled {
                operation_id,
                nexus_header,
                endpoint,
                endpoint_id,
                ..
            } if operation_id == pending.operation_id => Ok(ScheduledCall {
                headers: nexus_header,
                endpoint_id: Some(endpoint_id).filter(|id| !id.is_empty() && *id != endpoint),
            }),
            _ => Err(RecoveryError::InvalidIdentity {
                run,
                detail: "Nexus scheduled event does not match pending operation",
            }
            .into()),
        }
    }

    // All three targets use the same pre-call gate. Count a skipped call
    // here, but count the operation timeout only after the fenced commit
    // (components/nexusoperations/executors.go:271-278,318-337,502-510 @ v1.32.0).
    pub(super) async fn start_budget(
        &self,
        row: &OperationRow,
        pending: &PendingNexusOperation,
        now: OffsetDateTime,
    ) -> Result<std::time::Duration, NexusTimeoutType> {
        let budget = start_request_timeout(pending, now);
        if let Err(timeout_type) = budget {
            tracing::debug!(operation_id = %pending.operation_id, ?timeout_type, "Nexus start below minimum request timeout");
            self.record_nexus_outbound_metric(
                row.incarnation.key.source_run,
                "StartOperation",
                "operation-timeout",
                std::time::Duration::ZERO,
            )
            .await;
        }
        budget
    }

    // Worker dispatch is local. For a pre-send error, describe the equivalent
    // POST through the configured frontend listener (chasm/lib/nexusoperation/fx.go:155-157
    // and common/nexus/routes.go:18-22 @ v1.32.0).
    fn worker_request_error(
        &self,
        pending: &PendingNexusOperation,
        endpoint: &NexusEndpointConfig,
        cancel: bool,
        error: NexusTransportError,
    ) -> NexusTransportError {
        let mut segments = vec![
            "nexus",
            "endpoints",
            &endpoint.id,
            "services",
            &pending.service,
            &pending.operation,
        ];
        if cancel {
            segments.push("cancel");
        }
        post_error(
            &self.nexus_completion_config.system_callback_url,
            &segments,
            (!cancel).then_some(crate::SYSTEM_CALLBACK_URL),
            error,
        )
    }

    /// Where the call goes and what its event says.
    ///
    /// The endpoint is the one with the ID that the event has. If that one is gone, or
    /// if 0.9.1 wrote the event, it is the one that has the name now
    /// (components/nexusoperations/executors.go:929-942 @ v1.32.0). The name is looked
    /// up first all the same. Nearly always that is the right endpoint already, and
    /// lookups by name are shared by all who call it, so the ID costs a look only after
    /// the name went to another endpoint or to none.
    async fn nexus_call(
        &self,
        row: &OperationRow,
        caller: NamespaceId,
        pending: &PendingNexusOperation,
        acquisition: &Attempt,
        cancel: bool,
        look: Option<Permit>,
    ) -> Result<Call> {
        let Some((mut endpoint, event)) = self.endpoint_of(row, pending, look).await? else {
            return Ok(Call::NoEndpoint);
        };
        // The caller checks the time again, because the reads from here on spend it too.
        let now = self.clock.now();
        let budget = if cancel {
            cancel_request_timeout(pending, now)
        } else {
            self.start_budget(row, pending, now).await
        };
        if let Err(timeout_type) = budget {
            return Ok(Call::TooLate(timeout_type));
        }
        let mut attempt = acquisition.clone();
        // Before the read of the history, which is the dear part of a refused look. The
        // time to answer begins later, so a row that waits here loses nothing of it.
        if matches!(endpoint.target, EndpointTarget::Worker { .. }) {
            attempt = self.with_place(&attempt, caller, &pending.endpoint, cancel)?;
        }
        let event = match event {
            Some(event) => event,
            None => {
                let event = self.scheduled_call(row, pending).await?;
                if let Some(id) = event.endpoint_id.as_ref().filter(|id| **id != endpoint.id)
                    && let Some(renamed) = self.nexus_registry.resolve_id(id).await?
                {
                    attempt = match renamed.target {
                        EndpointTarget::Worker { .. } => {
                            self.with_place(&attempt, caller, &pending.endpoint, cancel)?
                        }
                        EndpointTarget::External { .. } => acquisition.clone(),
                    };
                    endpoint = renamed;
                }
                event
            }
        };
        Ok(Call::Ready {
            endpoint,
            headers: event.headers,
            attempt,
        })
    }

    /// The endpoint that an operation was scheduled at, though its name is missing now.
    async fn renamed_endpoint(
        &self,
        row: &OperationRow,
        pending: &PendingNexusOperation,
    ) -> Result<Option<(NexusEndpointConfig, ScheduledCall)>> {
        let event = self.scheduled_call(row, pending).await?;
        let Some(id) = &event.endpoint_id else {
            return Ok(None);
        };
        let endpoint = self.nexus_registry.resolve_id(id).await?;
        Ok(endpoint.map(|endpoint| (endpoint, event)))
    }

    /// The endpoint that has the operation's name, or else the one that had it when the
    /// operation was scheduled. Then the event comes with it. `None` means that the
    /// operation fails for good.
    ///
    /// An operation that waits for its endpoint
    /// ([`NexusEndpointRegistry::known_to_wait`](crate::nexus::NexusEndpointRegistry::known_to_wait))
    /// is held like one whose destination is down. Nothing is written and no attempt
    /// is counted, so any number of them can wait without load, and their backoff
    /// doesn't grow. Of all that wait here for one name, one looks each 30 seconds.
    /// `look` says that it is this one's turn.
    async fn endpoint_of(
        &self,
        row: &OperationRow,
        pending: &PendingNexusOperation,
        mut look: Option<Permit>,
    ) -> Result<Option<(NexusEndpointConfig, Option<ScheduledCall>)>> {
        let registry = &self.nexus_registry;
        let breakers = &self.nexus_broker.breakers;
        let missing = Destination::missing_endpoint(&pending.endpoint);
        // The time until the next look counts from here, however long the store takes.
        let now = self.clock.now();
        let hold = || breakers.after_load(row, missing.clone(), now);
        if look.is_none() && registry.known_to_wait(pending.scheduled_at) {
            look = match hold() {
                Ok(look) => Some(look),
                Err(blocked) => {
                    // The name is missing, and others wait for it. This operation needn't:
                    // its endpoint can have got another name since.
                    let renamed = self.renamed_endpoint(row, pending).await;
                    if !matches!(renamed, Ok(None)) {
                        breakers.forget_row(row.incarnation);
                    }
                    return match renamed? {
                        Some((endpoint, event)) => Ok(Some((endpoint, Some(event)))),
                        None => Err(blocked.into()),
                    };
                }
            };
        }
        let found = async {
            if let Some(endpoint) = registry.resolve(&pending.endpoint).await? {
                return Ok((Some((endpoint, None)), false));
            }
            if let Some((endpoint, event)) = self.renamed_endpoint(row, pending).await? {
                return Ok((Some((endpoint, Some(event))), false));
            }
            if registry.waits_if_missing(pending.scheduled_at, now).await? {
                return Ok((None, true));
            }
            // Before it fails for good, the name has the last word. The operation's own
            // endpoint can have been renamed before the first look and deleted before the
            // second, while another endpoint got its name. v1.32.0 looks for the ID first
            // and then for the name, so it finds that one
            // (components/nexusoperations/executors.go:933-942 @ v1.32.0).
            let named = registry.resolve(&pending.endpoint).await?;
            Ok::<_, anyhow::Error>((named.map(|endpoint| (endpoint, None)), false))
        };
        let (found, waits) = match found.await {
            Ok(found) => found,
            // Nobody knows whether the endpoint exists. The driver comes back to this
            // operation. If others wait for the name, they wait on: otherwise each of
            // them would ask the silent store in its turn.
            Err(error) => {
                if let Some(look) = look
                    && breakers.blocked(&missing)
                {
                    look.finish(true, now);
                }
                return Err(error);
            }
        };
        if !waits {
            // If the name is missing all the same, those who wait for it look once more.
            if let Some(look) = look {
                look.finish(false, now);
            }
            return Ok(found);
        }
        let look = match look {
            Some(look) => look,
            None => hold()?,
        };
        look.finish(true, now);
        hold()?;
        // Another look has found the endpoint in the meantime, or there is no room to
        // remember one more name. The driver comes back to the row by itself.
        anyhow::bail!("endpoint not registered")
    }

    async fn invoke_nexus_start(
        &self,
        row: &OperationRow,
        source: &tokeira_kernel::WorkflowState,
        pending: PendingNexusOperation,
        acquisition: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
        permit: Permit,
        look: Option<Permit>,
    ) -> Result<()> {
        let operation_id = pending.operation_id.clone();
        let endpoint_name = pending.endpoint.clone();
        let service = pending.service.clone();
        let operation = pending.operation.clone();
        let input = pending.input.clone();
        let originator_run_key = row.incarnation.key.source_run;
        let scheduled_event_id = pending.scheduled_event_id;
        let scheduled_at = pending.scheduled_at;
        let delivery = NexusWorkflowAttempt {
            generation: pending.attempt,
            requested_event_id: None,
        };
        let caller = || async {
            let namespace = self
                .resolve_namespace_name(source.namespace_id)
                .await
                .ok_or_else(|| anyhow::anyhow!("cannot resolve Nexus caller namespace"))?;
            Ok::<_, anyhow::Error>(Link::WorkflowEvent {
                namespace,
                workflow_id: source.workflow_id.0.clone(),
                run_id: source.run_id.0.to_string(),
                reference: Some(LinkWorkflowEventReference::Event {
                    event_id: scheduled_event_id,
                    event_type: EventType::NexusOperationScheduled as i32,
                }),
            })
        };
        let token = || {
            crate::nexus::NexusCompletionToken {
                namespace_id: Some(source.namespace_id),
                workflow_id: Some(source.workflow_id.clone()),
                originator_run_key,
                operation_id: operation_id.clone(),
                scheduled_event_id,
                request_id: operation_id.clone(),
                endpoint: endpoint_name.clone(),
                service: service.clone(),
                operation: operation.clone(),
            }
            .encode()
        };
        // The target commits first. Rediscovery repeats the same operation ID
        // if the caller loses ownership before source_outcome can commit
        // (components/nexusoperations/executors.go:274-276,1118-1145 @ v1.32.0).
        let resolution = if endpoint_name == SYSTEM_NEXUS_ENDPOINT {
            // System dispatch resolves service errors (including an unavailable
            // peer) internally. None signal a down destination
            // (components/nexusoperations/executors.go:1023-1028 @ v1.32.0).
            permit.finish(false, self.clock.now());
            self.invoke_system(row, source.namespace_id, &pending, acquisition, owner)
                .await?
        } else {
            // Without an answer from the store nobody knows whether the endpoint
            // exists. The error leaves the operation as it is, and the driver comes
            // back to it (components/nexusoperations/executors.go:183-191 @ v1.32.0).
            let call =
                self.nexus_call(row, source.namespace_id, &pending, acquisition, false, look);
            match call.await? {
                Call::TooLate(timeout_type) => {
                    permit.finish(false, self.clock.now());
                    NexusResolution::TimedOut { timeout_type }
                }
                Call::Ready {
                    endpoint,
                    mut headers,
                    attempt,
                } => 'start: {
                    let acquisition = &attempt;
                    let callback = if matches!(endpoint.target, EndpointTarget::External { .. }) {
                        // Missing configuration fails the invocation task before the call
                        // (components/nexusoperations/executors.go:143-146,194-197 @ v1.32.0).
                        // Returning an error leaves the operation intact and lets the
                        // outbound driver delay rediscovery without counting a handler failure.
                        let Some(template) = callback_template(
                            self.nexus_completion_config
                                .callback_url_template
                                .as_deref(),
                        ) else {
                            tracing::warn!(
                                endpoint = %endpoint_name,
                                operation_id = %operation_id,
                                "External Nexus start deferred. Set policy.nexus_completion.callback_url_template to a frontend callback URL reachable by the handler."
                            );
                            anyhow::bail!("policy.nexus_completion.callback_url_template is unset");
                        };
                        let link = caller().await?;
                        let Link::WorkflowEvent { namespace, .. } = &link else {
                            unreachable!()
                        };
                        let callback = NexusStartCallback {
                            url: render_callback(
                                &template,
                                namespace,
                                &source.namespace_id.0.to_string(),
                            )?,
                            token: token()?,
                            link,
                        };
                        Some(callback)
                    } else {
                        None
                    };
                    let worker_link = if callback.is_none() && self.namespace_resolver.is_some() {
                        Some(caller().await?)
                    } else {
                        None
                    };
                    // Storage latency spends the same budget as queue time
                    // (components/nexusoperations/executors.go:220-247,387-393 @ v1.32.0).
                    let now = self.clock.now();
                    let request = match self.start_budget(row, &pending, now).await {
                        Ok(request) => request,
                        Err(timeout_type) => {
                            permit.finish(false, now);
                            break 'start NexusResolution::TimedOut { timeout_type };
                        }
                    };
                    set_operation_timeout(&pending, now, &mut headers);
                    let timeouts = NexusRequestOptions { request, headers };
                    match &endpoint.target {
                        EndpointTarget::External { address } => {
                            let trace_headers = self.nexus_trace_headers();
                            let started_at = std::time::Instant::now();
                            let start_result = self
                                .nexus_client
                                .start_with_callback(
                                    address,
                                    &pending,
                                    callback
                                        .as_ref()
                                        .expect("external callback prepared before dispatch"),
                                    timeouts,
                                    &trace_headers,
                                )
                                .await;
                            let latency = started_at.elapsed();
                            permit.finish(start_down(&start_result), self.clock.now());
                            let outcome = start_outcome(&start_result);
                            self.record_nexus_outbound_metric(
                                originator_run_key,
                                "StartOperation",
                                &outcome,
                                latency,
                            )
                            .await;

                            match start_resolution(
                                self.identities.as_ref(),
                                &pending,
                                start_result,
                                self.clock.now(),
                            ) {
                                Ok(resolution) => resolution,
                                Err(error) => {
                                    if acquisition
                                        .retry_nexus_conversion(self.identities.as_ref(), &error)
                                    {
                                        return self
                                            .stop_nexus_delivery(row, &pending, acquisition, owner)
                                            .await;
                                    }
                                    return Err(error);
                                }
                            }
                        }
                        EndpointTarget::Worker {
                            namespace_id,
                            task_queue,
                        } => {
                            let mut timeouts = timeouts;
                            start_headers(
                                &mut timeouts.headers,
                                &operation_id,
                                worker_link.as_ref(),
                            );
                            if let Err(error) = http_headers(&timeouts.headers)
                                .and_then(|_| validate_worker_content(&input))
                            {
                                permit.finish(true, self.clock.now());
                                let error =
                                    self.worker_request_error(&pending, &endpoint, false, error);
                                self.record_nexus_outbound_metric(
                                    originator_run_key,
                                    "StartOperation",
                                    "unknown-error",
                                    std::time::Duration::ZERO,
                                )
                                .await;
                                break 'start start_resolution(
                                    self.identities.as_ref(),
                                    &pending,
                                    Err(error.into()),
                                    self.clock.now(),
                                )?;
                            }
                            // The handler copies this URL onto its backing workflow. Resolve
                            // the listener only when that workflow closes, so admission needs
                            // no external address rule for worker callbacks (components/nexusoperations/executors.go:124-141,
                            // 258-265 @ v1.32.0). The token and request share the operation id
                            // so completion can identify the original scheduled event.
                            let (callback_url, callback_token) = match token() {
                                Ok(encoded) => (
                                    Some(crate::nexus::SYSTEM_CALLBACK_URL.to_owned()),
                                    Some(encoded),
                                ),
                                Err(error) => {
                                    // Encoding a small struct cannot realistically fail; if it
                                    // somehow does, dispatch without a callback rather than
                                    // dropping the operation (the caller would then rely on its
                                    // schedule-to-close timeout). Never abort the dispatch.
                                    tracing::warn!(
                                        ?error,
                                        operation_id = %operation_id,
                                        "failed to encode nexus completion token; dispatching without callback"
                                    );
                                    (None, None)
                                }
                            };
                            let request = NexusTaskRequest::StartOperation {
                                endpoint: endpoint.name.clone(),
                                service,
                                operation,
                                request_id: operation_id.clone(),
                                payload: input.0.first().cloned(),
                                scheduled_time: Some(scheduled_at),
                                callback_url,
                                callback_token,
                            };
                            // Routing can wait on storage. Charge that wait to the same
                            // call as matching and the worker reply (components/nexusoperations/executors.go:253-276 @ v1.32.0).
                            let authority = NexusDeliveryAuthority::for_operation(
                                row.clone(),
                                acquisition.clone(),
                                now,
                                timeouts.request,
                                &pending,
                            )
                            .with_breaker(permit)
                            .counted_as(source.effective_deployment());
                            self.nexus_broker
                                .publish_recoverable_workflow(
                                    self.nexus_broker
                                        .dispatch_queue(*namespace_id, task_queue.clone())
                                        .await?,
                                    originator_run_key,
                                    operation_id,
                                    scheduled_event_id,
                                    delivery,
                                    request,
                                    authority,
                                    timeouts.headers,
                                )
                                .await;
                            return Ok(());
                        }
                    }
                }
                // Deletion between admission and delivery is terminal
                // (components/nexusoperations/executors.go:174-191 @ v1.32.0),
                // except for an operation that an upgrade has brought along.
                Call::NoEndpoint => {
                    permit.finish(false, self.clock.now());
                    terminal_nexus_failure(
                        &pending,
                        handler_failure("NOT_FOUND", "endpoint not registered"),
                    )
                }
            }
        };

        let command = Command::NexusOperationResolved(NexusOperationResolvedRequest {
            expected_attempt: Some(pending.attempt),
            operation_id,
            scheduled_event_id,
            resolution,
            now: self.clock.now(),
        });
        self.source_outcome(row, command, acquisition, owner)
            .await?;
        Ok(())
    }

    async fn invoke_nexus_cancel(
        &self,
        row: &OperationRow,
        source: &WorkflowState,
        pending: PendingNexusOperation,
        acquisition: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
        permit: Permit,
        look: Option<Permit>,
    ) -> Result<()> {
        let operation_id = pending.operation_id.clone();
        let endpoint_name = pending.endpoint.clone();
        let service = pending.service.clone();
        let originator_run_key = row.incarnation.key.source_run;
        let scheduled_event_id = pending.scheduled_event_id;
        let requested_event_id = row.incarnation.requested_event;
        let cancellation = pending
            .cancellation
            .as_ref()
            .ok_or(RecoveryError::Obsolete)?;
        ensure!(
            cancellation.requested_event_id == requested_event_id,
            RecoveryError::Obsolete
        );
        let delivery = NexusWorkflowAttempt {
            generation: cancellation.attempt,
            requested_event_id: Some(requested_event_id),
        };
        // Only an asynchronous operation can reach cancellation. The
        // system endpoint serves a single synchronous operation
        // (chasm/lib/workflow/nexus_service.go:63-67 @ v1.32.0).
        ensure!(
            endpoint_name != SYSTEM_NEXUS_ENDPOINT,
            RecoveryError::Obsolete
        );
        // As for a start, a store that doesn't answer fails no attempt.
        let call = self.nexus_call(row, source.namespace_id, &pending, acquisition, true, look);
        let call = match call.await? {
            Call::NoEndpoint => {
                permit.finish(false, self.clock.now());
                // The cancellation records the handler failure directly
                // (components/nexusoperations/executors.go:694-709,864-871 @ v1.32.0).
                let failure = handler_failure("NOT_FOUND", "endpoint not registered");
                self.persist_nexus_cancel(
                    row,
                    acquisition,
                    owner,
                    &pending,
                    requested_event_id,
                    NexusCancellationAttemptOutcome::NonRetryableFailure {
                        failure: failure_to_payload(&failure),
                    },
                )
                .await?;
                return Ok(());
            }
            Call::TooLate(timeout_type) => Err(timeout_type),
            // The reads before the call count against both clocks
            // (components/nexusoperations/executors.go:673-736,844-851 @ v1.32.0).
            Call::Ready {
                endpoint,
                headers,
                attempt,
            } => {
                let sent_at = self.clock.now();
                cancel_request_timeout(&pending, sent_at).map(|request| {
                    let timeouts = NexusRequestOptions { request, headers };
                    (endpoint, attempt, sent_at, timeouts)
                })
            }
        };
        let (endpoint, attempt, sent_at, timeouts) = match call {
            Ok(call) => call,
            Err(timeout_type) => {
                // A failed cancellation leaves the operation running. The
                // operation timer or completion can still win the race
                // (components/nexusoperations/executors.go:45-47,784-792,858-889,998-1006,1081-1089 @ v1.32.0).
                permit.finish(false, self.clock.now());
                tracing::debug!(%operation_id, ?timeout_type, "Nexus cancel below minimum request timeout");
                self.record_nexus_outbound_metric(
                    originator_run_key,
                    "CancelOperation",
                    "operation-timeout",
                    std::time::Duration::ZERO,
                )
                .await;
                let name = crate::nexus::nexus_timeout_name(timeout_type);
                let failure = call_error_failure(
                    format!("not enough time to execute another request before {name} timeout"),
                    true,
                );
                return self
                    .persist_nexus_cancel(
                        row,
                        acquisition,
                        owner,
                        &pending,
                        requested_event_id,
                        NexusCancellationAttemptOutcome::NonRetryableFailure {
                            failure: failure_to_payload(&failure),
                        },
                    )
                    .await;
            }
        };
        let acquisition = &attempt;
        match &endpoint.target {
            EndpointTarget::External { address } => {
                let trace_headers = self.nexus_trace_headers();
                let started_at = std::time::Instant::now();
                let result = self
                    .nexus_client
                    .cancel_operation(
                        address,
                        &service,
                        &pending.operation,
                        &pending.operation_token,
                        timeouts,
                        &trace_headers,
                    )
                    .await;
                let latency = started_at.elapsed();
                permit.finish(cancel_down(&result), self.clock.now());
                let metric_outcome = match &result {
                    Ok(NexusCancelResult::Succeeded) => "successful".to_string(),
                    Ok(NexusCancelResult::HandlerError { error_type, .. }) => {
                        format!("handler-error:{error_type}")
                    }
                    Err(error) => transport_outcome(error).to_string(),
                    Ok(NexusCancelResult::UnexpectedResponse { .. }) => "unknown-error".to_string(),
                };
                self.record_nexus_outbound_metric(
                    originator_run_key,
                    "CancelOperation",
                    &metric_outcome,
                    latency,
                )
                .await;

                let now = self.clock.now();
                let outcome = match result {
                    Ok(NexusCancelResult::Succeeded) => NexusCancellationAttemptOutcome::Succeeded,
                    Ok(NexusCancelResult::HandlerError {
                        error_type,
                        failure,
                        retryable,
                    }) => cancellation_failure_outcome(
                        self.identities.as_ref(),
                        &pending,
                        match external_handler_failure(&error_type, failure.as_ref()) {
                            Ok(failure) => failure,
                            Err(error) => {
                                if acquisition
                                    .retry_nexus_conversion(self.identities.as_ref(), &error)
                                {
                                    return self
                                        .stop_nexus_delivery(row, &pending, acquisition, owner)
                                        .await;
                                }
                                return Err(error);
                            }
                        },
                        retryable,
                        now,
                    ),
                    Ok(NexusCancelResult::UnexpectedResponse { message }) => {
                        cancellation_failure_outcome(
                            self.identities.as_ref(),
                            &pending,
                            call_error_failure(message, false),
                            true,
                            now,
                        )
                    }
                    Err(error) => cancel_transport_failure(
                        self.identities.as_ref(),
                        cancellation.attempt,
                        &error,
                        now,
                    ),
                };
                self.persist_nexus_cancel(
                    row,
                    acquisition,
                    owner,
                    &pending,
                    requested_event_id,
                    outcome,
                )
                .await?;
            }
            EndpointTarget::Worker {
                namespace_id,
                task_queue,
            } => {
                let mut timeouts = timeouts;
                cancel_headers(&mut timeouts.headers, &pending.operation_token);
                if let Err(error) = http_headers(&timeouts.headers) {
                    permit.finish(true, self.clock.now());
                    let error = self.worker_request_error(&pending, &endpoint, true, error);
                    self.record_nexus_outbound_metric(
                        originator_run_key,
                        "CancelOperation",
                        "unknown-error",
                        std::time::Duration::ZERO,
                    )
                    .await;
                    let outcome = cancel_transport_failure(
                        self.identities.as_ref(),
                        cancellation.attempt,
                        &error.into(),
                        self.clock.now(),
                    );
                    return self
                        .persist_nexus_cancel(
                            row,
                            acquisition,
                            owner,
                            &pending,
                            requested_event_id,
                            outcome,
                        )
                        .await;
                }
                let request = NexusTaskRequest::CancelOperation {
                    endpoint: endpoint.name.clone(),
                    service,
                    operation_id: operation_id.clone(),
                    operation: pending.operation.clone(),
                    operation_token: pending.operation_token.clone(),
                };
                let authority = NexusDeliveryAuthority::for_operation(
                    row.clone(),
                    acquisition.clone(),
                    sent_at,
                    timeouts.request,
                    &pending,
                )
                .with_breaker(permit)
                .counted_as(source.effective_deployment());
                self.nexus_broker
                    .publish_recoverable_workflow(
                        self.nexus_broker
                            .dispatch_queue(*namespace_id, task_queue.clone())
                            .await?,
                        originator_run_key,
                        operation_id,
                        scheduled_event_id,
                        delivery,
                        request,
                        authority,
                        timeouts.headers,
                    )
                    .await;
            }
        }
        Ok(())
    }

    async fn persist_nexus_cancel(
        &self,
        row: &OperationRow,
        acquisition: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
        pending: &PendingNexusOperation,
        requested_event_id: i64,
        outcome: NexusCancellationAttemptOutcome,
    ) -> Result<()> {
        self.source_outcome(
            row,
            Command::NexusCancellationAttempted(NexusCancellationAttemptedRequest {
                expected_attempt: row.incarnation.attempt,
                operation_id: pending.operation_id.clone(),
                scheduled_event_id: pending.scheduled_event_id,
                requested_event_id,
                outcome,
                now: self.clock.now(),
            }),
            acquisition,
            owner,
        )
        .await?;
        Ok(())
    }
}

/// The template for the callback address that an external handler gets. `None` if there
/// is none, and then a start has to wait.
pub fn callback_template(configured: Option<&str>) -> Option<Cow<'_, str>> {
    // The harness can explicitly disable a configured address. Both executors
    // treat "unset" as absent (chasm/lib/nexusoperation/config.go:161-173 and
    // components/nexusoperations/executors.go:143-146 @ v1.32.0).
    #[cfg(feature = "conformance")]
    for key in [
        "nexusoperation.callback.endpoint.template",
        "component.nexusoperations.callback.endpoint.template",
    ] {
        if let Some(value) = (crate::conformance::reads().read_text)(key) {
            return (value != "unset").then_some(Cow::Owned(value));
        }
    }
    configured
        .filter(|value| *value != "unset")
        .map(Cow::Borrowed)
}

/// The callback address for the caller's namespace.
// Expand only the two namespace fields in the original template. A namespace
// containing template syntax must never be interpreted as another expression
// (components/nexusoperations/executors.go:143-159 @ v1.32.0).
pub fn render_callback(mut template: &str, name: &str, id: &str) -> Result<String> {
    let mut url = String::new();
    while let Some((prefix, expression)) = template.split_once("{{") {
        url.push_str(prefix);
        let (field, rest) = expression
            .split_once("}}")
            .ok_or_else(|| anyhow::anyhow!("unterminated Nexus callback template field"))?;
        url.push_str(match field.trim() {
            ".NamespaceName" => name,
            ".NamespaceID" => id,
            _ => anyhow::bail!("unknown Nexus callback template field"),
        });
        template = rest;
    }
    url.push_str(template);
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        nexus::{
            CompletionDeliveryOutcome, NexusCompletion, NexusCompletionClient, NexusHttpClient,
        },
        nexus_http::{
            HttpNexusClient, HttpNexusCompletionClient, handler_response, start_response,
        },
        publisher::{MAX_NEXUS_FAILURE_DEPTH, attempt_failure_payload, nexus_failure_to_temporal},
    };
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use proptest::prelude::*;
    use prost::Message as _;
    use reqwest::{StatusCode, header::HeaderMap};
    use tokeira_kernel::{BasicKernel, Kernel, LoadedRun, NexusCompletionOutcome};
    use tokeira_proto::{conversions::common::payload_to_failure, failure::failure::FailureInfo};

    #[test]
    fn breaker_classifies_calls_independently_of_persistence() {
        for retryable in [false, true] {
            assert_eq!(
                start_down(&Ok(NexusStartResult::HandlerError {
                    error_type: "INTERNAL".into(),
                    failure: None,
                    retryable
                })),
                retryable
            );
            assert_eq!(
                cancel_down(&Ok(NexusCancelResult::HandlerError {
                    error_type: "INTERNAL".into(),
                    failure: None,
                    retryable
                })),
                retryable
            );
        }
        for error in [
            NexusResponseError::TooLarge,
            NexusResponseError::InvalidToken(10000),
        ] {
            assert!(!start_down(&Err(error.into())));
        }
        for error in [
            NexusResponseError::TooLarge,
            NexusResponseError::InvalidToken(10000),
        ] {
            assert!(!cancel_down(&Err(error.into())));
        }
        assert!(!start_down(&Ok(NexusStartResult::SyncFailed {
            failure: Default::default()
        })));
        assert!(!start_down(&Ok(NexusStartResult::SyncCanceled {
            failure: Default::default()
        })));
        assert!(!cancel_down(&Ok(NexusCancelResult::Succeeded)));
        assert!(cancel_down(&Ok(NexusCancelResult::UnexpectedResponse {
            message: "unexpected".into()
        })));
        assert!(start_down(&Err(NexusTransportError::Deadline(
            "timeout".into()
        )
        .into())));
        assert!(cancel_down(&Err(NexusTransportError::Request(
            "disconnected".into()
        )
        .into())));
        for (delivery, down) in [
            (Ok(CompletionDeliveryOutcome::Delivered), false),
            (
                Ok(CompletionDeliveryOutcome::NonRetryableError {
                    detail: String::new(),
                }),
                false,
            ),
            (
                Ok(CompletionDeliveryOutcome::RetryableError {
                    detail: String::new(),
                }),
                true,
            ),
            (Err(anyhow::anyhow!("timeout")), true),
        ] {
            assert_eq!(crate::publisher::callback_down(&delivery), down);
        }
    }

    fn pending() -> PendingNexusOperation {
        PendingNexusOperation {
            delivery_stopped: false,
            operation_id: "operation".into(),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "work".into(),
            scheduled_event_id: 5,
            input: Default::default(),
            schedule_to_close_timeout: Some(Duration::seconds(12)),
            schedule_to_start_timeout: Some(Duration::seconds(6)),
            start_to_close_timeout: Some(Duration::seconds(9)),
            scheduled_at: OffsetDateTime::UNIX_EPOCH,
            started: false,
            started_at: None,
            attempt: 0,
            last_attempt_complete_time: None,
            last_attempt_failure: None,
            next_attempt_at: None,
            operation_token: String::new(),
            cancellation: None,
        }
    }

    #[test]
    fn start_hides_only_the_deadline_and_cancel_keeps_the_post_error() {
        let op = pending();
        let error: anyhow::Error = post_error(
            "https://h/svc/op/cancel",
            &[],
            None,
            NexusTransportError::Deadline("context deadline exceeded".into()),
        )
        .into();
        let NexusCancellationAttemptOutcome::RetryableFailure { failure, .. } =
            cancel_transport_failure(&tokeira_types::RandomIdentities, 0, &error, op.scheduled_at)
        else {
            panic!("expected retry")
        };
        assert_eq!(
            payload_to_failure(&failure).message,
            r#"Post "https://h/svc/op/cancel": context deadline exceeded"#
        );
        for (error, expected) in [
            (error, "request timed out"),
            (
                post_error(
                    "https://h/svc/op",
                    &[],
                    None,
                    NexusTransportError::Request("dial tcp: lookup h: no such host".into()),
                )
                .into(),
                r#"Post "https://h/svc/op": dial tcp: lookup h: no such host"#,
            ),
        ] {
            let NexusResolution::AttemptFailed { failure, .. } = start_resolution(
                &tokeira_types::RandomIdentities,
                &op,
                Err(error),
                op.scheduled_at,
            )
            .unwrap() else {
                panic!("expected retry")
            };
            assert_eq!(payload_to_failure(&failure).message, expected);
        }
    }

    #[test]
    fn synchronous_failure_preserves_typed_and_unwrapped_causes() {
        let op = pending();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("nexus-operation-state", "failed".parse().unwrap());
        let resolve = |body| {
            let result = start_response(StatusCode::FAILED_DEPENDENCY, &headers, body);
            assert_eq!(start_outcome(&result), "operation-unsuccessful:failed");
            let NexusResolution::Failed { failure } = start_resolution(
                &tokeira_types::RandomIdentities,
                &op,
                result,
                op.scheduled_at,
            )
            .unwrap() else {
                panic!("expected terminal failure")
            };
            let wrapper = payload_to_failure(&failure);
            assert!(matches!(
                wrapper.failure_info,
                Some(FailureInfo::NexusOperationExecutionFailureInfo(_))
            ));
            wrapper.cause.unwrap()
        };
        let typed = resolve(br#"{"message":"rejected","metadata":{"type":"nexus.OperationError"},"details":{"state":"failed"},"cause":{"message":"detail"}}"#);
        assert_eq!(typed.message, "rejected");
        assert!(
            matches!(typed.failure_info, Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "OperationError" && info.non_retryable)
        );
        assert_eq!(typed.cause.unwrap().message, "detail");
        let legacy = resolve(br#"{"message":"detail"}"#);
        assert_eq!(legacy.message, "detail");
        assert!(legacy.failure_info.is_none());
        assert_eq!(resolve(br#"{"metadata":{"type":"nexus.OperationError","unwrap-error":"true"},"details":{"state":"failed"},"cause":{"message":"detail"}}"#), legacy);
    }

    fn failed_reply(bytes: &[u8]) -> Result<NexusResolution> {
        let op = pending();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("nexus-operation-state", "failed".parse().unwrap());
        let response = start_response(StatusCode::FAILED_DEPENDENCY, &headers, bytes);
        start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            response,
            op.scheduled_at,
        )
    }

    #[test]
    fn unknown_nexus_failure_keeps_the_sdk_json_and_converted_cause() {
        let bytes = r#"{
            "message":"outer","stackTrace":"redacted",
            "metadata":{"type":"other","a":"<&>"},
            "details": { "z": 1.00, "a": "with spaces <>&SEPARATORS\"&" },
            "cause":{"message":"inner <>&SEPARATORS\"&","stackTrace":"trace","metadata":{"type":"custom"},
                "details":[1, 2],"cause":{"message":"root"}}
        }"#.replace("SEPARATORS", "\u{2028}\u{2029}");
        let NexusResolution::Failed { failure } = failed_reply(bytes.as_bytes()).unwrap() else {
            panic!()
        };
        let cause = payload_to_failure(&failure).cause.unwrap();
        assert_eq!(cause.message, "outer");
        assert_eq!(cause.stack_trace, "redacted");
        let inner = cause.cause.unwrap();
        assert_eq!(inner.message, "inner <>&\u{2028}\u{2029}\"&");
        assert_eq!(inner.cause.unwrap().message, "root");
        let Some(FailureInfo::ApplicationFailureInfo(info)) = cause.failure_info else {
            panic!()
        };
        assert_eq!(info.r#type, "NexusFailure");
        let payload = &info.details.unwrap().payloads[0];
        assert_eq!(payload.metadata["encoding"], b"json/plain");
        assert_eq!(payload.data, br#"{"metadata":{"a":"\u003c\u0026\u003e","type":"other"},"details":{"z":1.00,"a":"with spaces \u003c\u003e\u0026\u2028\u2029\"\u0026"},"cause":{"message":"inner \u003c\u003e\u0026\u2028\u2029\"\u0026","stackTrace":"trace","metadata":{"type":"custom"},"details":[1,2],"cause":{"message":"root"}}}"#);
    }

    #[test]
    fn empty_nexus_metadata_selects_generic_failure_even_without_details() {
        for (body, expected) in [
            (r#"{"metadata":{}}"#, None),
            (
                r#"{"metadata":{},"details":null}"#,
                Some(br#"{"details":null}"#.as_slice()),
            ),
        ] {
            let NexusResolution::Failed { failure } = failed_reply(body.as_bytes()).unwrap() else {
                panic!()
            };
            let Some(FailureInfo::ApplicationFailureInfo(info)) =
                payload_to_failure(&failure).cause.unwrap().failure_info
            else {
                panic!()
            };
            assert_eq!(info.r#type, "NexusFailure");
            assert_eq!(
                info.details.as_ref().map(|p| p.payloads[0].data.as_slice()),
                expected
            );
        }
        let failure =
            nexus_failure_to_temporal(&serde_json::from_str(r#"{"metadata":null}"#).unwrap())
                .unwrap();
        assert!(failure.failure_info.is_none());
    }

    #[test]
    fn malformed_nested_nexus_errors_fail_conversion_before_a_terminal_result() {
        for (kind, details) in [
            ("nexus.HandlerError", serde_json::json!({"type":1})),
            (
                "nexus.HandlerError",
                serde_json::json!({"retryableOverride":"false"}),
            ),
            ("nexus.OperationError", serde_json::json!(["failed"])),
            ("nexus.OperationError", serde_json::json!({"state":false})),
        ] {
            let body = serde_json::json!({"cause":{"metadata":{"type":kind},"details":details}});
            let bytes = serde_json::to_vec(&body).unwrap();
            assert!(nexus_failure_to_temporal(&serde_json::from_slice(&bytes).unwrap()).is_err());
            let NexusResolution::AttemptFailed { failure, .. } = failed_reply(&bytes).unwrap()
            else {
                panic!("malformed error should retry: {body}")
            };
            assert!(matches!(payload_to_failure(&failure).failure_info,
                Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "CallError" && !info.non_retryable));
        }
    }

    #[test]
    fn only_handler_attributes_refuse_unknown_payload_fields() {
        for attributes in [
            serde_json::json!({"unknown":null}),
            serde_json::json!({"externalPayloads":[{"unknown":1}]}),
        ] {
            let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&attributes).unwrap());
            let handler = serde_json::json!({"metadata":{"type":"nexus.HandlerError"},
                "details":{"type":"BAD_REQUEST","encodedAttributes":encoded}});
            let body = serde_json::from_value(handler.clone()).unwrap();
            assert!(external_handler_failure("BAD_REQUEST", Some(&body)).is_err());
            assert!(failed_reply(&serde_json::to_vec(&handler).unwrap()).is_err());
            let temporal = serde_json::json!({"metadata":{"type":"temporal.api.failure.v1.Failure"},
                "details":{"encodedAttributes":attributes}});
            assert!(
                nexus_failure_to_temporal(&serde_json::from_value(temporal).unwrap())
                    .unwrap()
                    .encoded_attributes
                    .is_some()
            );
        }
    }

    fn nested_failure(nexus: usize, temporal: usize) -> String {
        let body = if temporal == 0 {
            r#"{"message":"leaf"}"#.to_string()
        } else {
            let leaf = r#"{"message":"leaf","applicationFailureInfo":{"details":{"payloads":[{"externalPayloads":[{"sizeBytes":"3"}]}]}}}"#;
            let details = format!(
                "{}{}{}",
                r#"{"cause":"#.repeat(temporal - 1),
                leaf,
                "}".repeat(temporal - 1)
            );
            format!(
                r#"{{"metadata":{{"type":"temporal.api.failure.v1.Failure"}},"details":{details}}}"#
            )
        };
        let wrappers = nexus - usize::from(temporal == 0);
        format!(
            "{}{}{}",
            r#"{"cause":"#.repeat(wrappers),
            body,
            "}".repeat(wrappers)
        )
    }

    #[test]
    fn nexus_and_temporal_causes_share_the_history_decode_budget() {
        let limit = MAX_NEXUS_FAILURE_DEPTH;
        for (nexus, temporal) in [(limit, 0), (0, limit), (limit / 2, limit - limit / 2)] {
            let body = nested_failure(nexus, temporal);
            let NexusResolution::Failed { failure } = failed_reply(body.as_bytes()).unwrap() else {
                panic!()
            };
            let decoded = payload_to_failure(&failure);
            let chain =
                std::iter::successors(decoded.cause.as_deref(), |node| node.cause.as_deref());
            assert_eq!(chain.clone().count(), limit);
            let leaf = chain.last().unwrap();
            assert_eq!(leaf.message, "leaf");
            if temporal != 0 {
                let Some(FailureInfo::ApplicationFailureInfo(info)) = &leaf.failure_info else {
                    panic!()
                };
                assert_eq!(
                    info.details.as_ref().unwrap().payloads[0].external_payloads[0].size_bytes,
                    3
                );
            }
            let too_deep = nested_failure(nexus + 1, temporal);
            assert!(
                failed_reply(too_deep.as_bytes())
                    .unwrap_err()
                    .to_string()
                    .contains("too deep")
            );
        }
    }

    #[test]
    fn retry_header_uses_the_reserved_handler_slot() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        for header in [None, Some("true"), Some("false")] {
            if let Some(value) = header {
                headers.insert("nexus-request-retryable", value.parse().unwrap());
            }
            for depth in [MAX_NEXUS_FAILURE_DEPTH, MAX_NEXUS_FAILURE_DEPTH + 1] {
                let bytes = nested_failure(depth, 0);
                let (kind, body, retry) =
                    handler_response(StatusCode::SERVICE_UNAVAILABLE, &headers, bytes.as_bytes())
                        .unwrap();
                assert_eq!(retry, header != Some("false"));
                let result = external_handler_failure(&kind, body.as_ref());
                if depth == MAX_NEXUS_FAILURE_DEPTH {
                    let handler = result.unwrap();
                    assert_eq!(
                        std::iter::successors(handler.cause.as_deref(), |f| f.cause.as_deref())
                            .count(),
                        depth
                    );
                } else {
                    assert!(result.unwrap_err().to_string().contains("too deep"));
                }
            }
        }
    }

    #[test]
    fn handler_root_reserves_one_slot_across_http_and_worker_formats() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        for depth in [MAX_NEXUS_FAILURE_DEPTH, MAX_NEXUS_FAILURE_DEPTH + 1] {
            let tail = nested_failure(depth, 0);
            let wire = format!(
                r#"{{"metadata":{{"type":"nexus.HandlerError"}},"details":{{"type":"UNAVAILABLE"}},"cause":{tail}}}"#
            );
            let (kind, body, _) =
                handler_response(StatusCode::SERVICE_UNAVAILABLE, &headers, wire.as_bytes())
                    .unwrap();
            let expected = depth == MAX_NEXUS_FAILURE_DEPTH;
            assert_eq!(
                external_handler_failure(&kind, body.as_ref()).is_ok(),
                expected
            );
            let mut native = handler_failure("UNAVAILABLE", "");
            for _ in 0..depth {
                native.cause = Some(Box::new(tokeira_proto::failure::Failure {
                    cause: native.cause.take(),
                    ..Default::default()
                }));
            }
            assert_eq!(crate::validate_nexus_failure(&native).is_ok(), expected);
            let admitted = crate::admit_nexus_completion_failure(wire.as_bytes()).unwrap();
            assert_eq!(
                crate::nexus_completion_cause(&admitted, false).is_ok(),
                expected
            );
        }
    }

    #[test]
    fn explicit_nexus_cause_replaces_but_still_validates_the_temporal_tail() {
        let leaf = r#"{"metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{"cause":{"cause":{"message":"discarded"}}},"cause":{"message":"kept"}}"#;
        let wrappers = MAX_NEXUS_FAILURE_DEPTH - 2;
        let body = format!(
            "{}{}{}",
            r#"{"cause":"#.repeat(wrappers),
            leaf,
            "}".repeat(wrappers)
        );
        let NexusResolution::Failed { failure } = failed_reply(body.as_bytes()).unwrap() else {
            panic!()
        };
        let decoded = payload_to_failure(&failure);
        let chain = std::iter::successors(decoded.cause.as_deref(), |f| f.cause.as_deref());
        assert_eq!(chain.clone().count(), MAX_NEXUS_FAILURE_DEPTH);
        assert_eq!(chain.last().unwrap().message, "kept");
        let malformed = body.replace(r#""discarded""#, "42");
        assert!(
            failed_reply(malformed.as_bytes())
                .unwrap_err()
                .to_string()
                .contains("invalid string")
        );
    }

    #[test]
    fn opaque_cause_copies_count_toward_the_encoded_transaction_limit() {
        let limit = super::super::super::nexus_failure_budget();
        let raw = format!(
            r#"{{"message":"{}","metadata":{{"type":"a"}},"cause":{{"metadata":{{"type":"b"}},"cause":{{"details":"{}"}}}}}}"#,
            "x".repeat(512),
            "d".repeat(limit / 3 - 1024)
        );
        assert!(raw.len() < crate::nexus_http::NEXUS_PAYLOAD_SIZE_LIMIT);
        let mut body = crate::NexusHttpFailureBody::from_completion(raw.as_bytes()).unwrap();
        let initial = nexus_failure_to_temporal(&body).unwrap().encoded_len();
        body.message
            .extend(std::iter::repeat_n('x', limit - initial));
        assert_eq!(
            nexus_failure_to_temporal(&body).unwrap().encoded_len(),
            limit
        );
        let start = crate::runtime::tests::sample_start_request(None, None);
        let mut state = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap()
            .next_state;
        state.pending_workflow_task = None;
        let mut op = pending();
        op.service = "s".repeat(1000);
        op.operation = "o".repeat(1000);
        op.endpoint = "e".repeat(1000);
        state
            .pending_nexus_operations
            .insert(op.operation_id.clone(), op.clone());
        let mut request = NexusOperationResolvedRequest {
            operation_id: op.operation_id,
            scheduled_event_id: op.scheduled_event_id,
            expected_attempt: None,
            now: op.scheduled_at,
            resolution: NexusResolution::CompletionReceived {
                namespace_id: None,
                workflow_id: None,
                start_links: Vec::new(),
                start_time: None,
                operation_token: "t".repeat(crate::MAX_NEXUS_OPERATION_TOKEN_LENGTH),
                outcome: NexusCompletionOutcome::Failed {
                    failure: failure_to_payload(&nexus_failure_to_temporal(&body).unwrap()),
                },
            },
        };
        crate::nexus::prepare_callback(&state, &mut request).unwrap();
        let transition = BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::NexusOperationResolved(request),
            )
            .unwrap();
        assert!(transition.history_events.len() >= 3);
        let bytes = tokeira_storage::codec::history_batch_encoded_len(&transition.history_events)
            .unwrap() as usize;
        assert!(bytes > limit && bytes <= crate::run_growth::run_growth_limits().transaction_size);
        body.message.push('x');
        assert!(
            nexus_failure_to_temporal(&body)
                .unwrap_err()
                .to_string()
                .contains("transaction size")
        );
    }

    #[test]
    fn prost_rejects_a_chain_still_accepted_by_json() {
        let body = nested_failure(105, 0);
        let failure: crate::NexusHttpFailureBody = serde_json::from_str(&body).unwrap();
        assert!(nexus_failure_to_temporal(&failure).is_err());
        let mut proto = tokeira_proto::failure::Failure {
            message: "leaf".into(),
            ..Default::default()
        };
        for _ in 1..105 {
            proto = tokeira_proto::failure::Failure {
                cause: Some(Box::new(proto)),
                ..Default::default()
            };
        }
        let stored = failure_to_payload(&proto);
        assert!(tokeira_proto::failure::Failure::decode(stored.data.as_slice()).is_err());
        let fallback = payload_to_failure(&stored);
        assert!(fallback.cause.is_none());
        assert_eq!(fallback.message, String::from_utf8_lossy(&stored.data));
    }

    fn temporal_cause() -> serde_json::Value {
        serde_json::json!({
            "message":"handler detail","stackTrace":"worker.go:17",
            "metadata":{"type":"temporal.api.failure.v1.Failure"},
            "details":{
                "source":"GoSDK","message":"omitted","stackTrace":"omitted",
                "encodedAttributes":{"metadata":{"encoding":"AP8="},"data":"YWJj"},
                "applicationFailureInfo":{
                    "type":"MyError","nonRetryable":true,"nextRetryDelay":"1.250s",
                    "details":{"payloads":[{"data":"AAE=","externalPayloads":[{"sizeBytes":"500"}]}]}
                },
                "futureField":true,
                "cause":{"message":"duplicate"}
            },
            "cause":{
                "metadata":{"type":"temporal.api.failure.v1.Failure"},
                "message":"root",
                "details":{"timeoutFailureInfo":{"timeoutType":"TIMEOUT_TYPE_START_TO_CLOSE"}}
            }
        })
    }

    fn assert_temporal_cause(cause: &tokeira_proto::failure::Failure) {
        assert_eq!(cause.message, "handler detail");
        assert_eq!(cause.stack_trace, "worker.go:17");
        assert_eq!(cause.source, "GoSDK");
        let attrs = cause.encoded_attributes.as_ref().unwrap();
        assert_eq!(attrs.data, b"abc");
        assert_eq!(attrs.metadata["encoding"], [0, 255]);
        let Some(FailureInfo::ApplicationFailureInfo(info)) = &cause.failure_info else {
            panic!("missing application cause")
        };
        assert_eq!(info.r#type, "MyError");
        assert!(info.non_retryable);
        assert_eq!(
            info.next_retry_delay,
            Some(prost_types::Duration {
                seconds: 1,
                nanos: 250_000_000
            })
        );
        let detail = &info.details.as_ref().unwrap().payloads[0];
        assert_eq!(detail.data, [0, 1]);
        assert_eq!(detail.external_payloads[0].size_bytes, 500);
        let root = cause.cause.as_ref().unwrap();
        assert_eq!(root.message, "root");
        assert!(
            matches!(&root.failure_info,Some(FailureInfo::TimeoutFailureInfo(info)) if info.timeout_type == 1)
        );
    }

    fn operation_reply(state: &str, cause: serde_json::Value) -> NexusResolution {
        let op = pending();
        let body = serde_json::to_vec(&serde_json::json!({
            "metadata":{"type":"nexus.OperationError","unwrap-error":"true"},
            "details":{"state":state},
            "cause":cause,
        }))
        .unwrap();
        let headers = HeaderMap::from_iter([(
            reqwest::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        )]);
        let response = start_response(StatusCode::FAILED_DEPENDENCY, &headers, &body);
        assert!(response.is_ok(), "{response:?}");
        start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            response,
            op.scheduled_at,
        )
        .unwrap()
    }

    #[test]
    fn temporal_operation_failure_preserves_proto_details_and_nested_cause() {
        let NexusResolution::Failed { failure } = operation_reply("failed", temporal_cause())
        else {
            panic!()
        };
        assert_temporal_cause(&payload_to_failure(&failure).cause.unwrap());
        let mut broken = temporal_cause();
        broken["details"]["encodedAttributes"]["data"] = serde_json::json!("invalid!");
        let body = serde_json::from_value(broken).unwrap();
        assert!(super::super::super::nexus_failure_to_temporal(&body).is_err());
    }

    #[test]
    fn temporal_handler_failure_preserves_encoded_attributes_and_cause_on_both_methods() {
        let op = pending();
        let headers = HeaderMap::from_iter([(
            reqwest::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        )]);
        let body = serde_json::to_vec(&serde_json::json!({
            "metadata":{"type":"nexus.HandlerError"},
            "details":{"type":"UNAVAILABLE","encodedAttributes":"eyJkYXRhIjoiWVdKaiJ9"},
            "cause":temporal_cause()
        }))
        .unwrap();
        let result = start_response(StatusCode::SERVICE_UNAVAILABLE, &headers, &body);
        let NexusResolution::AttemptFailed { failure, .. } = start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            result,
            op.scheduled_at,
        )
        .unwrap() else {
            panic!()
        };
        let (kind, body, retry) =
            handler_response(StatusCode::SERVICE_UNAVAILABLE, &headers, &body).unwrap();
        let handler = external_handler_failure(&kind, body.as_ref()).unwrap();
        let NexusCancellationAttemptOutcome::RetryableFailure {
            failure: cancel, ..
        } = cancellation_failure_outcome(
            &tokeira_types::RandomIdentities,
            &op,
            handler,
            retry,
            op.scheduled_at,
        )
        else {
            panic!()
        };
        assert_eq!(failure, cancel);
        let handler = payload_to_failure(&failure);
        assert_eq!(handler.encoded_attributes.unwrap().data, b"abc");
        assert_temporal_cause(&handler.cause.unwrap());
    }

    #[test]
    fn synchronous_cancellation_normalizes_only_non_canceled_causes() {
        for native in [false, true] {
            let mut cause = temporal_cause();
            if native {
                cause["details"]
                    .as_object_mut()
                    .unwrap()
                    .remove("applicationFailureInfo");
                cause["details"]["canceledFailureInfo"] = serde_json::json!({"identity":"caller","details":{"payloads":[{"data":"YQ=="}]}});
            }
            let NexusResolution::CanceledWithFailure { failure } =
                operation_reply("canceled", cause)
            else {
                panic!()
            };
            let wrapper = payload_to_failure(&failure);
            assert!(matches!(
                wrapper.failure_info,
                Some(FailureInfo::NexusOperationExecutionFailureInfo(_))
            ));
            let canceled = wrapper.cause.unwrap();
            assert_eq!(canceled.message, "handler detail");
            assert_eq!(canceled.stack_trace, "worker.go:17");
            assert_eq!(canceled.cause.unwrap().message, "root");
            let Some(FailureInfo::CanceledFailureInfo(info)) = canceled.failure_info else {
                panic!()
            };
            if native {
                assert_eq!(info.identity, "caller");
                assert_eq!(info.details.unwrap().payloads[0].data, b"a");
                assert_eq!(canceled.encoded_attributes.unwrap().data, b"abc");
            } else {
                assert_eq!(info, Default::default());
                assert!(canceled.encoded_attributes.is_none());
            }
        }
    }

    #[test]
    fn typed_handler_defaults_include_non_retryable_conflict() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        for kind in [
            "BAD_REQUEST",
            "UNAUTHENTICATED",
            "UNAUTHORIZED",
            "NOT_FOUND",
            "NOT_IMPLEMENTED",
            "CONFLICT",
            "INTERNAL",
            "UPSTREAM_TIMEOUT",
            "UNKNOWN",
        ] {
            let body = serde_json::json!({"metadata":{"type":"nexus.HandlerError"}, "details":{"type":kind}});
            let (actual, _, retryable) = handler_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &headers,
                &serde_json::to_vec(&body).unwrap(),
            )
            .unwrap();
            assert_eq!(actual, kind);
            assert_eq!(
                retryable,
                matches!(kind, "INTERNAL" | "UPSTREAM_TIMEOUT" | "UNKNOWN")
            );
        }
    }

    #[test]
    fn unavailable_backs_off_with_direct_handler_failure() {
        let op = pending();
        let headers = HeaderMap::from_iter([(
            reqwest::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        )]);
        let body = br#"{"message":"overloaded","metadata":{"type":"nexus.HandlerError"},"details":{"type":"UNAVAILABLE"}}"#;
        let result = start_response(StatusCode::SERVICE_UNAVAILABLE, &headers, body);
        assert_eq!(start_outcome(&result), "handler-error:UNAVAILABLE");
        let NexusResolution::AttemptFailed {
            failure,
            completed_at,
            next_attempt_at,
        } = start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            result,
            op.scheduled_at,
        )
        .unwrap()
        else {
            panic!("expected backoff")
        };
        assert_eq!(completed_at, op.scheduled_at);
        assert!(
            (Duration::milliseconds(800)..Duration::SECOND)
                .contains(&(next_attempt_at - completed_at))
        );
        let cause = payload_to_failure(&failure);
        assert_eq!(cause.message, "overloaded");
        assert!(
            matches!(cause.failure_info, Some(FailureInfo::NexusHandlerFailureInfo(info)) if info.r#type == "UNAVAILABLE" && info.retry_behavior == 0)
        );
        assert!(cause.cause.is_none());
        let plain = start_response(StatusCode::SERVICE_UNAVAILABLE, &HeaderMap::new(), b"");
        assert!(matches!(
            start_resolution(
                &tokeira_types::RandomIdentities,
                &op,
                plain,
                op.scheduled_at
            )
            .unwrap(),
            NexusResolution::AttemptFailed { .. }
        ));
    }

    #[test]
    fn bad_request_terminates_unless_overridden() {
        let op = pending();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        let body = br#"{"message":"bad input"}"#;
        let result = start_response(StatusCode::BAD_REQUEST, &headers, body);
        assert_eq!(start_outcome(&result), "handler-error:BAD_REQUEST");
        let NexusResolution::Failed { failure } = start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            result,
            op.scheduled_at,
        )
        .unwrap() else {
            panic!("expected terminal failure")
        };
        let wrapped = payload_to_failure(&failure);
        let handler = wrapped.cause.unwrap();
        assert!(
            matches!(handler.failure_info, Some(FailureInfo::NexusHandlerFailureInfo(info)) if info.r#type == "BAD_REQUEST")
        );
        assert_eq!(handler.cause.unwrap().message, "bad input");
        headers.insert("nexus-request-retryable", "true".parse().unwrap());
        let result = start_response(StatusCode::BAD_REQUEST, &headers, body);
        let NexusResolution::AttemptFailed { failure, .. } = start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            result,
            op.scheduled_at,
        )
        .unwrap() else {
            panic!("expected backoff")
        };
        assert!(
            matches!(payload_to_failure(&failure).failure_info, Some(FailureInfo::NexusHandlerFailureInfo(info)) if info.retry_behavior == 1)
        );
    }

    #[test]
    fn cancel_handler_response_uses_retry_override_and_direct_failure() {
        let op = pending();
        for (status, override_value, retry, kind) in [
            (StatusCode::SERVICE_UNAVAILABLE, None, true, "UNAVAILABLE"),
            (StatusCode::BAD_REQUEST, None, false, "BAD_REQUEST"),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Some("false"),
                false,
                "UNAVAILABLE",
            ),
            (StatusCode::BAD_REQUEST, Some("true"), true, "BAD_REQUEST"),
        ] {
            let mut headers = HeaderMap::new();
            if let Some(value) = override_value {
                headers.insert("nexus-request-retryable", value.parse().unwrap());
            }
            let (error_type, body, retryable) = handler_response(status, &headers, b"").unwrap();
            assert_eq!(retryable, retry);
            let failure = external_handler_failure(&error_type, body.as_ref()).unwrap();
            let outcome = cancellation_failure_outcome(
                &tokeira_types::RandomIdentities,
                &op,
                failure,
                retryable,
                op.scheduled_at,
            );
            let failure = match outcome {
                NexusCancellationAttemptOutcome::RetryableFailure { failure, .. } if retry => {
                    failure
                }
                NexusCancellationAttemptOutcome::NonRetryableFailure { failure } if !retry => {
                    failure
                }
                _ => panic!("unexpected cancellation outcome"),
            };
            assert!(
                matches!(payload_to_failure(&failure).failure_info, Some(FailureInfo::NexusHandlerFailureInfo(info)) if info.r#type == kind)
            );
        }
    }

    fn assert_start_backoff(result: Result<NexusStartResult>, expected: &str) {
        let op = pending();
        let NexusResolution::AttemptFailed {
            failure,
            next_attempt_at,
            ..
        } = start_resolution(
            &tokeira_types::RandomIdentities,
            &op,
            result,
            op.scheduled_at,
        )
        .unwrap()
        else {
            panic!("expected a retryable start attempt")
        };
        assert!(next_attempt_at > op.scheduled_at);
        assert_eq!(
            payload_to_failure(&failure),
            call_error_failure(expected.into(), false)
        );
    }

    #[test]
    fn malformed_temporal_result_is_a_retryable_deserialization_error() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            "application/x-temporal-payload".parse().unwrap(),
        );
        headers.insert("nexus-request-retryable", "false".parse().unwrap());
        for (body, reason) in [
            (&[0xff][..], "proto: cannot parse invalid wire-format data"),
            (&[10, 3, 10, 1, 0xff], "string field contains invalid UTF-8"),
        ] {
            assert_start_backoff(
                start_response(StatusCode::OK, &headers, body),
                &format!("error deserializing using Proto3 encoding: {reason}"),
            );
        }
    }

    #[tokio::test]
    async fn unusable_endpoint_urls_back_off_start_and_cancel_without_connecting() {
        let http = reqwest::Client::builder()
            .proxy(reqwest::Proxy::custom(|url| -> Option<reqwest::Url> {
                panic!("unexpected connection attempt to {url}")
            }))
            .build()
            .unwrap();
        let client = HttpNexusClient::with_client(http);
        let op = pending();
        for (base, reason) in [
            ("http://", "empty host"),
            ("https://", "empty host"),
            ("http://h:99999", "invalid port number"),
        ] {
            let message = format!("invalid nexus endpoint url: {reason}");
            assert_start_backoff(
                client
                    .start_operation(base, "id", "svc", "op", &op.input, None, &[])
                    .await,
                &message,
            );

            let options = NexusRequestOptions {
                request: NEXUS_REQUEST_TIMEOUT.unsigned_abs(),
                headers: Default::default(),
            };
            let error = client
                .cancel_operation(base, "svc", "op", "token", options, &[])
                .await
                .unwrap_err();
            let NexusCancellationAttemptOutcome::RetryableFailure {
                failure,
                next_attempt_at,
                ..
            } = cancel_transport_failure(
                &tokeira_types::RandomIdentities,
                0,
                &error,
                op.scheduled_at,
            )
            else {
                panic!("expected a retryable cancel attempt")
            };
            assert!(next_attempt_at > op.scheduled_at);
            assert_eq!(
                payload_to_failure(&failure),
                call_error_failure(message, false)
            );
        }
    }

    #[tokio::test]
    async fn invalid_headers_back_off_start_cancel_and_callback_without_sending() {
        let input = tokeira_types::Payloads(vec![tokeira_types::Payload {
            metadata: [
                ("encoding".into(), b"unknown/nexus-content".to_vec()),
                ("language".into(), b"secret\nvalue".to_vec()),
            ]
            .into(),
            data: vec![],
            external_payloads: vec![],
        }]);
        let client = HttpNexusClient::new();
        let base = "https://user:secret@EXample.test:443";
        assert_start_backoff(
            client
                .start_operation(base, "id", "svc", "op", &input, None, &[])
                .await,
            r#"Post "https://user:***@EXample.test:443/svc/op": net/http: invalid header field value for "Content-Language""#,
        );

        let options = NexusRequestOptions {
            request: NEXUS_REQUEST_TIMEOUT.unsigned_abs(),
            headers: [("x-invalid".into(), "secret\r".into())].into(),
        };
        let error = client
            .cancel_operation(base, "svc", "op", "token", options, &[])
            .await
            .unwrap_err();
        let op = pending();
        let NexusCancellationAttemptOutcome::RetryableFailure { failure, .. } =
            cancel_transport_failure(&tokeira_types::RandomIdentities, 0, &error, op.scheduled_at)
        else {
            panic!("expected a retryable cancel attempt")
        };
        assert_eq!(payload_to_failure(&failure), call_error_failure(
            r#"Post "https://user:***@EXample.test:443/svc/op/cancel": net/http: invalid header field value for "X-Invalid""#.into(), false));

        let result = HttpNexusCompletionClient::new()
            .complete_operation(
                "https://user:secret@EXample.test:443",
                "token",
                "operation",
                NexusCompletion::Succeeded(input),
                &[],
            )
            .await
            .unwrap();
        let CompletionDeliveryOutcome::RetryableError { detail } = result else {
            panic!("expected callback backoff")
        };
        let failure = payload_to_failure(&attempt_failure_payload(&detail, false));
        assert_eq!(
            failure.message,
            r#"Post "https://user:***@EXample.test:443": net/http: invalid header field value for "Content-Language""#
        );
        assert_eq!(
            failure.failure_info,
            Some(FailureInfo::ApplicationFailureInfo(Default::default()))
        );
        assert!(failure.cause.is_none());
    }

    #[test]
    fn bad_result_content_is_terminal_for_the_callback_sender() {
        let detail = "handler error (BAD_REQUEST): invalid result content";
        let failure = payload_to_failure(&attempt_failure_payload(detail, true));
        assert_eq!(failure.message, detail);
        assert!(
            matches!(failure.failure_info, Some(FailureInfo::ApplicationFailureInfo(info))
            if info.non_retryable && info.r#type.is_empty())
        );
    }

    #[test]
    fn unexpected_responses_retry_as_call_errors() {
        let op = pending();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("nexus-request-retryable", "false".parse().unwrap());
        let mut malformed = headers.clone();
        malformed.insert("nexus-link", "bad".parse().unwrap());
        for result in [
            start_response(StatusCode::CREATED, &headers, b"no"),
            start_response(StatusCode::CREATED, &HeaderMap::new(), b"{}"),
            start_response(
                StatusCode::CREATED,
                &headers,
                br#"{"state":"done","token":"a"}"#,
            ),
            start_response(StatusCode::CREATED, &headers, br#"{"state":"running"}"#),
            start_response(StatusCode::OK, &malformed, b""),
            start_response(StatusCode::IM_A_TEAPOT, &headers, b""),
        ] {
            assert_eq!(start_outcome(&result), "unknown-error");
            let message = result.as_ref().unwrap_err().to_string();
            let NexusResolution::AttemptFailed { failure, .. } = start_resolution(
                &tokeira_types::RandomIdentities,
                &op,
                result,
                op.scheduled_at,
            )
            .unwrap() else {
                panic!("expected backoff")
            };
            let failure = payload_to_failure(&failure);
            assert_eq!(failure.message, message);
            assert!(
                matches!(failure.failure_info, Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "CallError" && !info.non_retryable)
            );
        }
        assert!(handler_response(StatusCode::IM_A_TEAPOT, &headers, b"").is_err());
    }

    #[test]
    fn oversized_response_and_token_end_start_only() {
        let op = pending();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        let info = serde_json::to_vec(&serde_json::json!({"state":"running","token":"a".repeat(crate::MAX_NEXUS_OPERATION_TOKEN_LENGTH+1)})).unwrap();
        let large = vec![b'a'; crate::nexus_http::NEXUS_PAYLOAD_SIZE_LIMIT];
        for (result, outcome, expected) in [
            (
                start_response(StatusCode::OK, &headers, &large),
                "unknown-error",
                "http: response body too large",
            ),
            (
                start_response(StatusCode::CREATED, &headers, &info),
                "invalid-operation-token",
                "invalid operation token: length exceeds allowed limit (4097/4096)",
            ),
        ] {
            assert_eq!(start_outcome(&result), outcome);
            let error = result.as_ref().unwrap_err();
            assert!(matches!(
                cancel_transport_failure(
                    &tokeira_types::RandomIdentities,
                    0,
                    error,
                    op.scheduled_at
                ),
                NexusCancellationAttemptOutcome::RetryableFailure { .. }
            ));
            let NexusResolution::Failed { failure } = start_resolution(
                &tokeira_types::RandomIdentities,
                &op,
                result,
                op.scheduled_at,
            )
            .unwrap() else {
                panic!("expected terminal failure")
            };
            let cause = payload_to_failure(&failure).cause.unwrap();
            assert_eq!(cause.message, expected);
            assert!(
                matches!(cause.failure_info, Some(FailureInfo::ApplicationFailureInfo(info)) if info.r#type == "CallError" && info.non_retryable)
            );
        }
    }

    #[test]
    fn start_timeout_uses_scheduled_time_and_separate_operation_header() {
        let mut op = pending();
        let now = op.scheduled_at + Duration::milliseconds(4500);
        assert_eq!(
            start_request_timeout(&op, now).unwrap(),
            std::time::Duration::from_millis(1500)
        );
        let header = |op: &PendingNexusOperation, at, original: Option<&str>| {
            let mut headers = BTreeMap::new();
            if let Some(value) = original {
                headers.insert(HEADER_OPERATION_TIMEOUT.into(), value.to_owned());
            }
            set_operation_timeout(op, at, &mut headers);
            headers.remove(HEADER_OPERATION_TIMEOUT)
        };
        assert_eq!(header(&op, now, None).as_deref(), Some("7500ms"));
        assert_eq!(header(&op, now, Some("30s")).as_deref(), Some("30s"));
        assert_eq!(header(&op, now, Some("")).as_deref(), Some("7500ms"));
        assert_eq!(
            start_request_timeout(&op, now + Duration::NANOSECOND),
            Err(NexusTimeoutType::ScheduleToStart)
        );
        op.schedule_to_start_timeout = Some(Duration::ZERO);
        assert_eq!(
            start_request_timeout(&op, now).unwrap(),
            std::time::Duration::from_millis(7500)
        );
        assert_eq!(
            start_request_timeout(&op, op.scheduled_at + Duration::seconds(11)),
            Err(NexusTimeoutType::ScheduleToClose)
        );
        assert_eq!(
            start_request_timeout(&op, op.scheduled_at).unwrap(),
            std::time::Duration::from_secs(10)
        );
        assert_eq!(
            header(&op, op.scheduled_at, None).as_deref(),
            Some("9000ms")
        );
        op.schedule_to_close_timeout = None;
        assert_eq!(header(&op, now, None).as_deref(), Some("9000ms"));
        op.start_to_close_timeout = None;
        assert_eq!(header(&op, now, None), None);
        assert_eq!(header(&op, now, Some("")).as_deref(), Some(""));
    }

    #[test]
    fn cancel_timeout_uses_both_anchors() {
        let mut op = pending();
        op.started = true;
        op.started_at = Some(op.scheduled_at + Duration::seconds(2));
        let now = op.scheduled_at + Duration::seconds(9);
        assert_eq!(
            cancel_request_timeout(&op, now).unwrap(),
            std::time::Duration::from_secs(2)
        );
        let later = now + Duration::seconds(1);
        assert_eq!(
            cancel_request_timeout(&op, later),
            Err(NexusTimeoutType::ScheduleToClose)
        );
        op.schedule_to_close_timeout = None;
        assert_eq!(
            cancel_request_timeout(&op, later),
            Err(NexusTimeoutType::StartToClose)
        );
        op.schedule_to_close_timeout = Some(Duration::milliseconds(10500));
        assert_eq!(
            cancel_request_timeout(&op, now).unwrap(),
            std::time::Duration::from_millis(1500)
        );
    }

    proptest! {
        // Feature: v132-nexus, Property 12: namespace substitution is single-pass
        // Text inserted for either field stays literal, even if it contains a field.
        #[test]
        fn callback_fields_remain_literal(name in ".{0,64}", id in ".{0,64}") {
            let value = format!("{name}{{{{.NamespaceID}}}}");
            let template = "{{.NamespaceName}}/{{.NamespaceID}}/{{ .NamespaceName }}";
            prop_assert_eq!(render_callback(template, &value, &id).unwrap(), format!("{value}/{id}/{value}"));
        }
    }

    #[test]
    fn callback_substitutes_both_fields_once() {
        assert!(callback_template(None).is_none());
        assert!(callback_template(Some("unset")).is_none());
        assert_eq!(
            render_callback(
                "http://frontend/{{.NamespaceID}}/{{ .NamespaceName }}/{{.NamespaceID}}",
                "{{.NamespaceID}}",
                "id"
            )
            .unwrap(),
            "http://frontend/id/{{.NamespaceID}}/id"
        );
        assert!(render_callback("{{.Other}}", "ns", "id").is_err());
        assert!(render_callback("{{", "ns", "id").is_err());
    }

    #[cfg(feature = "conformance")]
    #[test]
    fn both_callback_keys_supply_the_template() {
        crate::conformance::install_registry_reads();
        let configured = Some("https://configured");
        let hsm = "component.nexusoperations.callback.endpoint.template";
        let chasm = "nexusoperation.callback.endpoint.template";
        let overrides = tokeira_conformance::overrides();
        for key in [hsm, chasm] {
            overrides
                .set(
                    key,
                    tokeira_conformance::OverrideValue::Text("http://frontend".into()),
                )
                .unwrap();
            assert_eq!(
                callback_template(configured).as_deref(),
                Some("http://frontend")
            );
            overrides
                .set(
                    key,
                    tokeira_conformance::OverrideValue::Text("unset".into()),
                )
                .unwrap();
            assert!(callback_template(configured).is_none());
            overrides.clear(key);
            assert_eq!(callback_template(configured).as_deref(), configured);
        }
        for key in [hsm, chasm] {
            overrides
                .set(key, tokeira_conformance::OverrideValue::Text(key.into()))
                .unwrap();
        }
        assert_eq!(callback_template(configured).as_deref(), Some(chasm));
        overrides.clear(chasm);
        overrides.clear(hsm);
    }
}
