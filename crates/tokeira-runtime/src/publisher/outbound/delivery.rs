//! Destination-only hydration. Every accepted command is reconstructed from a
//! committed operation or immutable intent, then guarded in its effect transaction.
//! No receiver writes source outcomes, chooses child seeds, or forwards recursively.

use std::sync::{Arc, RwLock};

use anyhow::{Result, ensure};
use time::OffsetDateTime;
use tokeira_kernel::{
    CancelRequest, ChildOutcomeMetadata, ChildResolution, ChildResolvedRequest, Command,
    ExternalWorkflowExecution, HistoryEvent, HistoryEventKind, LoadedRun, OperationKind,
    ParentChildStartRecordedRequest, ParentClosePolicy, SignalRequest, TerminateRequest,
    WorkflowIdReusePolicy, WorkflowState,
};
use tokeira_storage::{CommitResult, DeliveryGuard, IntentPayload, RecoveryError, RunRepository};
use tokeira_types::{RequestContext, RequestId, RunKey, execution_home_bundle};

use super::RuntimeDispatchPublisher;
use crate::{
    DeliveryPhase, OutboundDeliveryReference, lane::OutboundSubmission, outbound::driver::Attempt,
    shard::ShardOwner,
};

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    pub(crate) async fn receive_outbound(
        &self,
        reference: &OutboundDeliveryReference,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<CommitResult> {
        attempt.validate(owner)?;
        ensure!(
            attempt.acquisition.shard_id == reference.destination_home,
            RecoveryError::Obsolete
        );
        let (command, replacement, guard, namespace, workflow, required_parent) =
            self.hydrate_delivery(reference).await.map_err(|error| {
                // A missing recipe dependency is not a definitive external target
                // refusal. Only the admitted destination command can produce one.
                if error.downcast_ref::<crate::KernelRejected>().is_some() {
                    anyhow::anyhow!("outbound recipe dependency unavailable")
                } else {
                    error
                }
            })?;
        let home = execution_home_bundle(
            namespace.0.as_bytes(),
            workflow.0.as_bytes(),
            owner
                .read()
                .expect("shard owner lock poisoned")
                .shard_count(),
        );
        ensure!(home == reference.destination_home, RecoveryError::Obsolete);
        attempt.validate(owner)?;
        self.pick_lane(reference.destination)?
            .submit_outbound(
                reference.destination,
                command,
                OutboundSubmission {
                    required_parent,
                    attempt,
                    authority: guard,
                    source_fence: reference.source_fence.clone(),
                },
                replacement,
            )
            .await
    }

    async fn delivery_state(&self, run: RunKey) -> Result<WorkflowState> {
        match self.repo.load_outbound_source(run).await? {
            LoadedRun::Existing(state) => Ok(state),
            LoadedRun::Absent => {
                Err(crate::KernelRejected(tokeira_kernel::Reject::MissingRun).into())
            }
        }
    }

    /// Missing history cannot authorize sending a request with default
    /// attributes. The caller must leave the same attempt available for retry.
    pub(super) async fn delivery_event(&self, run: RunKey, id: i64) -> Result<HistoryEvent> {
        ensure!(id > 0, RecoveryError::Obsolete);
        self.repo.read_history_event(run, id).await?.ok_or_else(|| {
            RecoveryError::InvalidIdentity {
                run,
                detail: "outbound recipe history missing",
            }
            .into()
        })
    }

    async fn hydrate_delivery(
        &self,
        reference: &OutboundDeliveryReference,
    ) -> Result<(
        Command,
        Option<Box<Command>>,
        DeliveryGuard,
        tokeira_types::NamespaceId,
        tokeira_types::WorkflowId,
        Option<(tokeira_types::WorkflowId, tokeira_types::RunId)>,
    )> {
        let now = self.clock.now();
        let target = reference.destination;
        let mut guard = reference.authority;
        let mut replacement = None;
        let mut required_parent = None;
        let (command, namespace, workflow) = match guard {
            DeliveryGuard::Operation { incarnation }
            | DeliveryGuard::CurrentOperation { incarnation, .. } => {
                let LoadedRun::Existing(source) =
                    self.repo.load_run(incarnation.key.source_run).await?
                else {
                    return Err(RecoveryError::Obsolete.into());
                };
                let home = match &reference.source_fence {
                    tokeira_storage::WriteFence::Lease(fence) => fence.home,
                    tokeira_storage::WriteFence::Unfenced => tokeira_types::ShardId(0),
                };
                ensure!(
                    tokeira_storage::derive_operations(&source, home)?
                        .iter()
                        .any(|row| row.incarnation == incarnation),
                    RecoveryError::Obsolete
                );
                let initiation = incarnation.key.initiating_event;
                match (reference.phase, incarnation.key.kind) {
                    (
                        DeliveryPhase::ChildStart | DeliveryPhase::ChildReplace,
                        OperationKind::ChildStart,
                    ) => {
                        // Enforce the same self-replacement refusal on a peer.
                        // Only a later discovery can decide whether the parent
                        // still owes the start (service/history/transfer_queue_active_task_executor.go:824-842,866-886 @ v1.32.0).
                        ensure!(
                            reference.phase != DeliveryPhase::ChildReplace
                                || target != source.run_key,
                            "child start is waiting for its parent"
                        );
                        let event = self.delivery_event(source.run_key, initiation).await?;
                        let start = super::child::child_start_request(&source, &event, now)?;
                        let current = self
                            .repo
                            .find_latest_run(start.namespace_id, &start.workflow_id)
                            .await?;
                        let expected = match guard {
                            DeliveryGuard::CurrentOperation {
                                expected_current, ..
                            } => expected_current,
                            _ => Some(target),
                        };
                        ensure!(current == expected, RecoveryError::Obsolete);
                        let command = if reference.phase == DeliveryPhase::ChildStart {
                            ensure!(start.run_key == target, RecoveryError::Obsolete);
                            Command::Start(start.clone())
                        } else {
                            ensure!(
                                event.kind.child_reuse_policy().or_else(|| source
                                    .outbound
                                    .as_ref()
                                    .and_then(|outbound| outbound
                                        .legacy_child_policies
                                        .get(&initiation)
                                        .copied()))
                                    == Some(WorkflowIdReusePolicy::TerminateIfRunning),
                                RecoveryError::Obsolete
                            );
                            let child = self.delivery_state(target).await?;
                            ensure!(
                                child.is_open()
                                    && child.namespace_id == start.namespace_id
                                    && child.workflow_id == start.workflow_id,
                                RecoveryError::Obsolete
                            );
                            let termination = crate::runtime::replacement_termination(
                                start.run_id,
                                internal_request(
                                    format!(
                                        "child-replace:{}:{target:?}",
                                        start.request.request_id.0
                                    ),
                                    now,
                                ),
                                now,
                            );
                            replacement = Some(Box::new(Command::Start(start.clone())));
                            Command::Terminate(termination)
                        };
                        // The accepted reuse decision and current pointer must
                        // survive until the same transaction creates/replaces it.
                        guard = DeliveryGuard::CurrentOperation {
                            incarnation,
                            expected_current: current,
                        };
                        (command, start.namespace_id, start.workflow_id)
                    }
                    (DeliveryPhase::ChildRelease, OperationKind::ChildRelease) => {
                        let release = source
                            .outbound
                            .as_ref()
                            .and_then(|outbound| outbound.child_releases.get(&initiation))
                            .ok_or(RecoveryError::Obsolete)?;
                        ensure!(
                            target
                                == RunKey::derive(
                                    release.namespace_id,
                                    &release.workflow_id,
                                    release.child_run_id
                                ),
                            RecoveryError::Obsolete
                        );
                        let child = self.delivery_state(target).await?;
                        ensure!(
                            self.child_release_matches(&source, &child, release).await?,
                            RecoveryError::Obsolete
                        );
                        let parent_run_key = child.parent_run_key.ok_or(RecoveryError::Obsolete)?;
                        (
                            Command::ParentChildStartRecorded(ParentChildStartRecordedRequest {
                                parent_run_key,
                                initiating_event: initiation,
                                first_child_run_id: release.child_run_id,
                                parent_started_event_id: release
                                    .parent_started_event_id
                                    .ok_or(RecoveryError::Obsolete)?,
                                now,
                            }),
                            release.namespace_id,
                            release.workflow_id.clone(),
                        )
                    }
                    (
                        DeliveryPhase::External,
                        OperationKind::ExternalSignal | OperationKind::ExternalCancel,
                    ) => {
                        let event = self.delivery_event(source.run_key, initiation).await?;
                        let signal = incarnation.key.kind == OperationKind::ExternalSignal;
                        let (namespace, workflow, run_id, command) =
                            external_command(&source, &event, signal, now)?;
                        ensure!(
                            source.namespace_id != namespace || source.workflow_id != workflow,
                            RecoveryError::Obsolete
                        );
                        let selected = match run_id {
                            Some(run) => Some(RunKey::derive(namespace, &workflow, run)),
                            None => self.repo.find_latest_run(namespace, &workflow).await?,
                        };
                        ensure!(selected == Some(target), RecoveryError::Obsolete);
                        // The issuer chooses the destination, but the receiver
                        // re-reads both the flag and the sender from storage
                        // (service/history/transfer_queue_active_task_executor.go:1620-1670 @ v1.32.0).
                        if event.kind.child_workflow_only() {
                            required_parent = Some((source.workflow_id.clone(), source.run_id));
                        }
                        if run_id.is_none() {
                            // Selection can change again while queued at the lane.
                            guard = DeliveryGuard::CurrentOperation {
                                incarnation,
                                expected_current: selected,
                            };
                        }
                        (command, namespace, workflow)
                    }
                    _ => return Err(RecoveryError::Obsolete.into()),
                }
            }
            DeliveryGuard::Intent(key) | DeliveryGuard::CurrentIntent { key, .. } => {
                let intent = self
                    .repo
                    .load_intent(key)
                    .await?
                    .ok_or(RecoveryError::Obsolete)?;
                reference.source_fence.ensure_home(intent.source_home)?;
                let source = self.delivery_state(key.source_run).await?;
                match (&intent.payload, reference.phase) {
                    (IntentPayload::ChildRelease { release }, DeliveryPhase::ChildRelease) => {
                        let child = self.delivery_state(target).await?;
                        ensure!(
                            !source.is_open()
                                && self.child_release_matches(&source, &child, release).await?,
                            RecoveryError::Obsolete
                        );
                        guard = DeliveryGuard::Intent(key);
                        (
                            Command::ParentChildStartRecorded(ParentChildStartRecordedRequest {
                                parent_run_key: child
                                    .parent_run_key
                                    .ok_or(RecoveryError::Obsolete)?,
                                initiating_event: release.initiating_event,
                                first_child_run_id: release.child_run_id,
                                parent_started_event_id: release
                                    .parent_started_event_id
                                    .ok_or(RecoveryError::Obsolete)?,
                                now,
                            }),
                            release.namespace_id,
                            release.workflow_id.clone(),
                        )
                    }
                    (
                        IntentPayload::ParentClose {
                            namespace_id,
                            workflow_id,
                            initiating_event,
                            first_child_run,
                            policy,
                        },
                        DeliveryPhase::ParentClose,
                    ) => {
                        ensure!(
                            self.repo
                                .find_latest_run(*namespace_id, workflow_id)
                                .await?
                                == Some(target),
                            RecoveryError::Obsolete
                        );
                        let child = self.delivery_state(target).await?;
                        let first = first_child_run.ok_or(RecoveryError::Obsolete)?;
                        ensure!(
                            !source.is_open()
                                && child.namespace_id == *namespace_id
                                && child.workflow_id == *workflow_id
                                && self
                                    .child_belongs_to(&source, &child, *initiating_event)
                                    .await?
                                && self.began_chain(first, &child).await?,
                            RecoveryError::Obsolete
                        );
                        guard = DeliveryGuard::CurrentIntent {
                            key,
                            expected_current: Some(target),
                        };
                        let request_id =
                            format!("parent-close:{}:{}", key.source_run.0, key.storage_id());
                        let command = parent_close_command(&source, *policy, request_id, now)
                            .ok_or(RecoveryError::Obsolete)?;
                        (command, *namespace_id, workflow_id.clone())
                    }
                    (
                        IntentPayload::ChildResult {
                            parent_run,
                            identity,
                            terminal_event,
                        },
                        DeliveryPhase::ChildResult,
                    ) => {
                        let (parent, identity) = self
                            .result_parent(&source, *parent_run, *identity)
                            .await?
                            .filter(|(parent, _)| parent.run_key == target)
                            .ok_or(RecoveryError::Obsolete)?;
                        let event = self.delivery_event(source.run_key, *terminal_event).await?;
                        (
                            child_result_command(&source, identity, &event, now)?,
                            parent.namespace_id,
                            parent.workflow_id,
                        )
                    }
                    _ => return Err(RecoveryError::Obsolete.into()),
                }
            }
        };
        Ok((
            command,
            replacement,
            guard,
            namespace,
            workflow,
            required_parent,
        ))
    }
}

fn internal_request(id: String, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id),
        caller_identity: Some("history-service".into()),
        principal: None,
        received_at: now,
    }
}

/// What the closed run `parent` has a child do by its close policy, or `None` if the child
/// goes on without it (`applyParentClosePolicy`,
/// `service/history/transfer_queue_active_task_executor.go:1928-1999 @ v1.32.0`).
///
/// The command doesn't say which chain it is for. Whoever sends it makes sure that the run
/// that gets it is still a child of `parent`, and of the chain that `parent` started.
pub fn parent_close_command(
    parent: &WorkflowState,
    policy: ParentClosePolicy,
    request_id: String,
    now: OffsetDateTime,
) -> Option<Command> {
    let request = internal_request(request_id, now);
    match policy {
        ParentClosePolicy::Terminate => Some(Command::Terminate(TerminateRequest {
            first_execution_run_id: None,
            reason: "by parent close policy".into(),
            details: None,
            identity: "history-service".into(),
            links: Vec::new(),
            request,
            now,
        })),
        ParentClosePolicy::RequestCancel => Some(Command::Cancel(CancelRequest {
            first_execution_run_id: None,
            reason: String::new(),
            external_initiator: Some(ExternalWorkflowExecution {
                namespace_id: parent.namespace_id,
                workflow_id: parent.workflow_id.clone(),
                run_id: parent.run_id,
            }),
            external_initiated_event_id: 0,
            links: Vec::new(),
            request,
            now,
        })),
        ParentClosePolicy::Abandon => None,
    }
}

/// The target of a signal or cancel that the run `source` initiated at `event`, and
/// the command that the target gets.
///
/// Its request ID names the source run and the event, so a repeated delivery finds the
/// first one's record on the target. An event that initiates neither, or not the one
/// that `signal` asks for, is refused as obsolete.
pub fn external_command(
    source: &WorkflowState,
    event: &HistoryEvent,
    signal: bool,
    now: OffsetDateTime,
) -> Result<(
    tokeira_types::NamespaceId,
    tokeira_types::WorkflowId,
    Option<tokeira_types::RunId>,
    Command,
)> {
    let request = internal_request(
        format!(
            "ext-{}-{:?}-{}",
            if signal { "signal" } else { "cancel" },
            source.run_key,
            event.event_id
        ),
        now,
    );
    match &event.kind {
        HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
            namespace_id,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            ..
        }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
            namespace_id,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            ..
        } if signal => Ok((
            *namespace_id,
            target_workflow_id.clone(),
            *target_run_id,
            Command::Signal(SignalRequest {
                signal_name: signal_name.clone(),
                input: input.clone(),
                header: header.clone(),
                links: Vec::new(),
                request,
                now,
            }),
        )),
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
            namespace_id,
            target_workflow_id,
            target_run_id,
            ..
        }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
            namespace_id,
            target_workflow_id,
            target_run_id,
            ..
        }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            namespace_id,
            target_workflow_id,
            target_run_id,
            ..
        } if !signal => Ok((
            *namespace_id,
            target_workflow_id.clone(),
            *target_run_id,
            Command::Cancel(CancelRequest {
                first_execution_run_id: None,
                // Both routes hydrate this exact initiation. Even an empty
                // reason becomes the target's cause, independently of who sent it
                // (service/history/transfer_queue_active_task_executor.go:1620-1635
                // and service/history/historybuilder/event_factory.go:588-594 @ v1.32.0).
                reason: event.kind.external_cancel_reason().to_owned(),
                external_initiator: Some(ExternalWorkflowExecution {
                    namespace_id: source.namespace_id,
                    workflow_id: source.workflow_id.clone(),
                    run_id: source.run_id,
                }),
                external_initiated_event_id: event.event_id,
                links: Vec::new(),
                request,
                now,
            }),
        )),
        _ => Err(RecoveryError::Obsolete.into()),
    }
}

/// The command that tells a parent how its child `source` ended, from the child's close
/// `event`.
///
/// A close that names a next run doesn't end the child, so it is refused as obsolete:
/// the last run of the chain reports.
pub fn child_result_command(
    source: &WorkflowState,
    identity: tokeira_kernel::ChildOutcomeIdentity,
    event: &HistoryEvent,
    now: OffsetDateTime,
) -> Result<Command> {
    let mut metadata = ChildOutcomeMetadata {
        identity,
        retry_state: None,
        cancellation_details: None,
    };
    let resolution = match &event.kind {
        HistoryEventKind::WorkflowExecutionCompleted {
            result,
            new_execution_run_id: None,
            ..
        } => ChildResolution::Completed {
            result: result.clone(),
        },
        HistoryEventKind::WorkflowExecutionFailed {
            failure,
            retry_state,
            new_execution_run_id: None,
            ..
        } => {
            metadata.retry_state = Some(retry_state.clone());
            ChildResolution::Failed {
                failure: failure.clone(),
            }
        }
        HistoryEventKind::WorkflowExecutionCanceled { details, .. } => {
            metadata.cancellation_details = details.clone();
            ChildResolution::Canceled
        }
        HistoryEventKind::WorkflowExecutionTerminated { .. } => ChildResolution::Terminated,
        HistoryEventKind::WorkflowExecutionTimedOut {
            retry_state,
            new_execution_run_id: None,
            ..
        } => {
            metadata.retry_state = Some(retry_state.clone());
            ChildResolution::TimedOut
        }
        _ => return Err(RecoveryError::Obsolete.into()),
    };
    Ok(Command::ChildResolvedV2 {
        request: ChildResolvedRequest {
            child_workflow_id: source.workflow_id.clone(),
            resolved_run_id: Some(identity.child_final_run),
            resolution,
            now,
        },
        metadata,
    })
}
