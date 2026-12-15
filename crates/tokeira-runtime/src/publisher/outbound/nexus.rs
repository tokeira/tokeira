//! One durable Nexus attempt lifecycle, independent of timeout tracking. Due
//! timeouts win before I/O; backoff transitions preserve the stored deadline and
//! worker correlations retain the dispatching acquisition through the reply.

use std::{
    borrow::Cow,
    sync::{Arc, RwLock},
};

use anyhow::{Result, ensure};
use tokeira_kernel::{
    Command, Link, LinkWorkflowEventReference, NexusCancellationAttemptOutcome,
    NexusCancellationAttemptedRequest, NexusCancellationRetryRequest,
    NexusOperationResolvedRequest, NexusOperationRetryRequest, NexusResolution, OperationKind,
    PendingNexusOperation, WorkerDeploymentVersionRef, limits::SYSTEM_NEXUS_ENDPOINT,
};
use tokeira_proto::{conversions::common::failure_to_payload, enums::EventType};
use tokeira_storage::{OperationRow, RecoveryError, RunRepository};

use super::super::{
    RuntimeDispatchPublisher, call_error_failure, cancellation_failure_outcome,
    external_handler_error_resolution, external_handler_failure,
    terminal_nexus_call_failure_resolution,
};
use crate::{
    nexus::{
        EndpointTarget, NexusCancelResult, NexusDeliveryAuthority, NexusHttpFailureBody,
        NexusQueueKey, NexusStartCallback, NexusStartResult, NexusTaskRequest,
        NexusWorkflowAttempt, evaluate_nexus_timeout,
    },
    outbound::driver::Attempt,
    shard::ShardOwner,
};

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    pub(super) async fn drive_nexus(
        &self,
        row: OperationRow,
        acquisition: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        acquisition.validate(owner)?;
        let source = self.operation_source(&row, &acquisition, owner).await?;
        let pending = source
            .pending_nexus_operations
            .values()
            .find(|operation| operation.scheduled_event_id == row.incarnation.key.initiating_event)
            .cloned()
            .ok_or(RecoveryError::Obsolete)?;
        let now = self.clock.now();
        // Invocation timeout precedence follows executeInvocationTask in
        // components/nexusoperations/executors.go @ v1.31.0. Discovery can be
        // delayed indefinitely without granting a new timeout anchor.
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
        let version = source.effective_deployment().cloned();
        match row.incarnation.key.kind {
            OperationKind::NexusStart => {
                self.invoke_nexus_start(&row, &source, pending, version, &acquisition, owner)
                    .await
            }
            OperationKind::NexusCancel => {
                self.invoke_nexus_cancel(&row, pending, version, &acquisition, owner)
                    .await
            }
            _ => Err(RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "Nexus handler received a different operation kind",
            }
            .into()),
        }
    }

    async fn invoke_nexus_start(
        &self,
        row: &OperationRow,
        source: &tokeira_kernel::WorkflowState,
        mut pending: PendingNexusOperation,
        originator_version: Option<WorkerDeploymentVersionRef>,
        acquisition: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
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
            // Temporal trims both timeouts at scheduling. Apply the same
            // bounds to the invocation copy so a stored untrimmed duration
            // cannot extend the call or its retry window
            // (components/nexusoperations/workflow/commands.go:193-218 and
            // chasm/lib/workflow/nexus_commands.go:186-211 @ v1.32.0).
            let close = pending
                .schedule_to_close_timeout
                .filter(|d| d.is_positive());
            let run = source.workflow_run_timeout.filter(|d| d.is_positive());
            if let Some(limit) = close.into_iter().chain(run).min() {
                pending.schedule_to_close_timeout = Some(limit);
                pending.schedule_to_start_timeout =
                    pending.schedule_to_start_timeout.map(|d| d.min(limit));
            }
            self.invoke_system(row, source.namespace_id, &pending, acquisition, owner)
                .await?
        } else {
            match self.nexus_registry.resolve(&endpoint_name) {
                Some(config) => match &config.target {
                    EndpointTarget::External { address } => {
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
                        let trace_headers = self.nexus_trace_headers();
                        let started_at = std::time::Instant::now();
                        let start_result = self
                            .nexus_client
                            .start_with_callback(address, &pending, &callback, &trace_headers)
                            .await;
                        let latency = started_at.elapsed();
                        // Record the outbound StartOperation outcome (`startCallOutcomeTag @
                        // v1.31.0`). External calls do not flow through tokeira's own frontend,
                        // so the failure source stays unset → `_unknown_`
                        // (`SetFailureSourceOnContext` is worker-path only,
                        // `components/nexusoperations/fx.go @ v1.31.0`).
                        let outcome = match &start_result {
                            Ok(NexusStartResult::SyncCompleted { .. }) => "successful".to_string(),
                            Ok(NexusStartResult::AsyncAccepted { .. }) => "pending".to_string(),
                            Ok(NexusStartResult::SyncFailed { .. }) => {
                                "operation-unsuccessful:failed".to_string()
                            }
                            Ok(NexusStartResult::HandlerError { error_type, .. }) => {
                                format!("handler-error:{error_type}")
                            }
                            Err(_) => "unknown-error".to_string(),
                        };
                        self.record_external_outbound_metric(
                            originator_run_key,
                            "StartOperation",
                            &outcome,
                            latency,
                        )
                        .await;

                        // Preserve the existing External-endpoint failure classification.
                        // The source outcome below is still bound to the original
                        // acquisition and scheduled-attempt identity.
                        match start_result {
                            Ok(NexusStartResult::SyncCompleted { result, links }) => {
                                tokeira_kernel::NexusResolution::Completed { result, links }
                            }
                            Ok(NexusStartResult::AsyncAccepted {
                                operation_token,
                                links,
                            }) => tokeira_kernel::NexusResolution::Started {
                                operation_token,
                                links,
                            },
                            Ok(NexusStartResult::SyncFailed { message }) => {
                                terminal_nexus_call_failure_resolution(
                                    message,
                                    "NexusOperationFailure",
                                    false,
                                    &endpoint_name,
                                    &service,
                                    &operation,
                                    scheduled_event_id,
                                )
                            }
                            Ok(NexusStartResult::HandlerError {
                                error_type,
                                failure,
                                ..
                            }) => external_handler_error_resolution(
                                &error_type,
                                failure.as_ref(),
                                &endpoint_name,
                                &service,
                                &operation,
                                scheduled_event_id,
                            ),
                            Err(error) => terminal_nexus_call_failure_resolution(
                                error.to_string(),
                                "CallError",
                                true,
                                &endpoint_name,
                                &service,
                                &operation,
                                scheduled_event_id,
                            ),
                        }
                    }
                    EndpointTarget::Worker {
                        namespace_id,
                        task_queue,
                    } => {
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
                            service,
                            operation,
                            request_id: operation_id.clone(),
                            payload: input.0.first().cloned(),
                            scheduled_time: Some(scheduled_at),
                            callback_url,
                            callback_token,
                        };
                        self.nexus_broker
                            .publish_recoverable_workflow(
                                NexusQueueKey::from_version(
                                    *namespace_id,
                                    task_queue.clone(),
                                    originator_version.as_ref(),
                                ),
                                originator_run_key,
                                operation_id,
                                scheduled_event_id,
                                delivery,
                                request,
                                NexusDeliveryAuthority::new(row.clone(), acquisition.clone()),
                            )
                            .await;
                        return Ok(());
                    }
                },
                // Deletion between admission and delivery is terminal
                // (components/nexusoperations/executors.go:174-191 @ v1.32.0).
                None => external_handler_error_resolution(
                    "NOT_FOUND",
                    Some(&missing_endpoint()),
                    &endpoint_name,
                    &service,
                    &operation,
                    scheduled_event_id,
                ),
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
        pending: PendingNexusOperation,
        originator_version: Option<WorkerDeploymentVersionRef>,
        acquisition: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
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
        let Some(config) = self.nexus_registry.resolve(&endpoint_name) else {
            // The cancellation records the handler failure directly
            // (components/nexusoperations/executors.go:694-709,864-871 @ v1.32.0).
            let failure = external_handler_failure("NOT_FOUND", Some(&missing_endpoint()));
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
        };

        match &config.target {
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
                        &trace_headers,
                    )
                    .await;
                let latency = started_at.elapsed();
                let metric_outcome = match &result {
                    Ok(NexusCancelResult::Succeeded) => "successful".to_string(),
                    Ok(NexusCancelResult::HandlerError { error_type, .. }) => {
                        format!("handler-error:{error_type}")
                    }
                    Ok(NexusCancelResult::UnexpectedResponse { .. }) | Err(_) => {
                        "unknown-error".to_string()
                    }
                };
                self.record_external_outbound_metric(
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
                        &pending,
                        external_handler_failure(&error_type, failure.as_ref()),
                        retryable,
                        now,
                    ),
                    Ok(NexusCancelResult::UnexpectedResponse { message }) => {
                        cancellation_failure_outcome(
                            &pending,
                            call_error_failure(message, false),
                            true,
                            now,
                        )
                    }
                    Err(error) => cancellation_failure_outcome(
                        &pending,
                        call_error_failure(error.to_string(), false),
                        true,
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
                let request = NexusTaskRequest::CancelOperation {
                    service,
                    operation_id: operation_id.clone(),
                    operation: pending.operation.clone(),
                    operation_token: pending.operation_token.clone(),
                };
                self.nexus_broker
                    .publish_recoverable_workflow(
                        NexusQueueKey::from_version(
                            *namespace_id,
                            task_queue.clone(),
                            originator_version.as_ref(),
                        ),
                        originator_run_key,
                        operation_id,
                        scheduled_event_id,
                        delivery,
                        request,
                        NexusDeliveryAuthority::new(row.clone(), acquisition.clone()),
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

fn missing_endpoint() -> NexusHttpFailureBody {
    NexusHttpFailureBody {
        message: "endpoint not registered".into(),
        ..Default::default()
    }
}

fn callback_template(configured: Option<&str>) -> Option<Cow<'_, str>> {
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

// Expand only the two namespace fields in the original template. A namespace
// containing template syntax must never be interpreted as another expression
// (components/nexusoperations/executors.go:143-159 @ v1.32.0).
fn render_callback(mut template: &str, name: &str, id: &str) -> Result<String> {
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
    use proptest::prelude::*;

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
