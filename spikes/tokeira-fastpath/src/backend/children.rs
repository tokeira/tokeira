//! Child workflows: a parent's child start, the child's first-task release, a
//! closed child's result, and a closed parent's close policy.
//!
//! Each is a [`CrossRunEffect`] the `cross_run` delivery loop carries out after
//! the commit that owes it, as v1.31.0 carries each out as a transfer task
//! (`transfer_queue_active_task_executor.go` @ v1.31.0). They follow the
//! existing runtime's child protocol (`tokeira-runtime`,
//! `publisher/outbound/child.rs` and `delivery.rs`) with the fast path's own
//! storage:
//!
//! 1. **Start.** The parent commits a seed (the child's run id and request id)
//!    once, so every attempt starts the same run; the start then answers a
//!    repeat from the run's request-id record. The parent records
//!    `ChildWorkflowExecutionStarted` or `StartChildWorkflowExecutionFailed`.
//! 2. **Release.** The kernel holds a started child's first workflow task until
//!    the parent's started event is durable; the release lets it go, then the
//!    parent forgets the release.
//! 3. **Result.** The last run of the child's chain reports its close to the
//!    parent, which records `ChildWorkflowExecution{Completed,...}`.
//! 4. **Close policy.** A closing parent terminates or cancels each started
//!    child whose policy says so.
//!
//! Every step is checked against the other run before it is applied, and a
//! repeat is refused by the kernel or answered as a repeat, so a duplicate
//! delivery does nothing. Steps 3 and 4, and the release of an `ABANDON` child
//! of a closed parent, are owed by a closed run: the close wrote them down
//! (`WorkflowData::post_close`) and the other run shows whether they are done.
//!
//! **Scope.** Children are started in the parent's namespace only (see
//! `refuse_foreign_targets`), and not with the `TerminateIfRunning` reuse
//! policy, which is refused before the initiation commits, as it is on a
//! start. A child with a retry policy or a cron schedule runs its chain as any
//! run does; its parent is told when the chain ends. Worker versioning is out
//! of the spike's scope, so a child inherits no versioning.

use anyhow::{Result, anyhow, bail};
use time::OffsetDateTime;
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{
    CancelRequest, ChildStartConfirmedRequest, ChildStartResult, ChildStartSeed, Command,
    ExternalWorkflowExecution, HistoryEvent, ParentChildStartRecordedRequest, Reject,
    TerminateRequest, WorkflowIdReusePolicy, WorkflowState, merge_priority,
};
use tokeira_runtime::{KernelRejected, StartWorkflowResult};
use tokeira_types::{ExecutionStatus, RequestId, RunId, RunKey, Uuid};

use super::{
    FastPath,
    cross_run::{HISTORY_SERVICE, NAMESPACE_NOT_FOUND, internal_request},
};
use crate::{
    child::{self, Initiated},
    workflow::{CrossRunEffect, WorkflowError},
};

/// `START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS`: the
/// child's workflow id is running, or its last run's status rules out reuse
/// (`transfer_queue_active_task_executor.go:1050-1075` @ v1.31.0).
const WORKFLOW_ALREADY_EXISTS: &str = "WORKFLOW_ALREADY_EXISTS";

/// Whether `error` is a closed run's refusal.
fn refused_as_closed(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(Reject::RunClosed(_)))
    )
}

impl FastPath {
    /// v1.31.0's `processStartChildExecution` for a running parent
    /// (`transfer_queue_active_task_executor.go:767-1100` @ v1.31.0): an
    /// unregistered child namespace, or a workflow id the reuse policy does not
    /// free, fails the start; otherwise the child starts and the parent records
    /// it. Any other error is retried.
    pub(super) async fn start_child(&self, source: &ExecutionKey, initiated: i64) -> Result<()> {
        let effect = CrossRunEffect::StartChild {
            initiated_event_id: initiated,
        };
        let owed = self
            .read(source, |c| {
                if !c.owes(&effect) {
                    return Ok(None);
                }
                let (Some(state), Some(event)) = (c.state()?, c.event(initiated)?) else {
                    return Ok(None);
                };
                Ok(Some((state, event)))
            })
            .await?;
        // Recorded already, or the parent closed: v1.31.0 never starts a closed
        // parent's unstarted child (:816-834 there).
        let Some((state, event)) = owed else {
            return Ok(());
        };
        let target = child::initiated(&event)
            .ok_or_else(|| anyhow!("event {initiated} is not a child initiation"))?;
        let now = OffsetDateTime::now_utc();
        let committed = state
            .outbound
            .as_ref()
            .and_then(|outbound| outbound.child_seeds.get(&initiated))
            .cloned();
        let seed = match committed {
            Some(seed) => seed,
            None => {
                let candidate = self.child_seed(&state, initiated, &target, now).await?;
                let seeded = self
                    .transition(
                        source,
                        |c, ctx| {
                            c.seed_child(initiated, &candidate, ctx)
                                .map_err(WorkflowError::Chasm)
                        },
                        |_| Ok(()),
                    )
                    .await;
                match seeded {
                    Ok(Some(seed)) => seed,
                    Ok(None) => return Ok(()),
                    Err(error) if refused_as_closed(&error) => return Ok(()),
                    Err(error) => return Err(error),
                }
            }
        };
        let result = self
            .child_start_result(&state, &event, &target, &seed, now)
            .await?;
        let command = Command::ChildStartConfirmed(ChildStartConfirmedRequest {
            child_workflow_id: target.child_workflow_id,
            initiated_event_id: initiated,
            result,
            now: OffsetDateTime::now_utc(),
        });
        self.record_on_source(state.run_key, command).await
    }

    /// The identity a child start uses, chosen once and committed on the parent
    /// before the first attempt (the existing runtime's `ChildStartSeed`).
    async fn child_seed(
        &self,
        source: &WorkflowState,
        initiated: i64,
        target: &Initiated,
        now: OffsetDateTime,
    ) -> Result<ChildStartSeed> {
        let parent_namespace_name = match self.namespace_name(source.namespace_id).await? {
            (Some(name), _) => Some(name),
            // A parent namespace deleted since is named by its id
            // (`transfer_queue_active_task_executor.go:878-886` @ v1.31.0).
            (None, true) => Some(source.namespace_id.0.to_string()),
            (None, false) => None,
        };
        Ok(ChildStartSeed {
            child_run_id: RunId(Uuid::new_v4()),
            request_id: RequestId(format!("child-start:{}:{initiated}", source.run_key.0)),
            prepared_at: now,
            parent_namespace_name,
            root_workflow_id: Some(
                source
                    .root_workflow_id
                    .clone()
                    .unwrap_or_else(|| source.workflow_id.clone()),
            ),
            root_run_id: Some(source.root_run_id.unwrap_or(source.run_id)),
            // `priorities.Merge(parent, command)`, :1040 there.
            effective_priority: merge_priority(source.priority.as_ref(), target.priority.as_ref()),
            versioning_info: None,
        })
    }

    /// Start the child, or decide that it cannot start, for the parent
    /// `source`.
    async fn child_start_result(
        &self,
        source: &WorkflowState,
        event: &HistoryEvent,
        target: &Initiated,
        seed: &ChildStartSeed,
        now: OffsetDateTime,
    ) -> Result<ChildStartResult> {
        let started = || ChildStartResult::Started {
            child_run_id: seed.child_run_id,
            workflow_type: target.workflow_type.clone(),
        };
        let failed = |cause: &str| ChildStartResult::Failed {
            cause: cause.into(),
        };
        if self.namespace_name(target.namespace_id).await?.1 {
            return Ok(failed(NAMESPACE_NOT_FOUND));
        }
        let child = RunKey::derive(
            target.namespace_id,
            &target.child_workflow_id,
            seed.child_run_id,
        );
        // An earlier attempt started it; its reply, or the parent's record of
        // it, was lost.
        if self.owns_run(child) {
            self.verify_child(source, event.event_id, child).await?;
            return Ok(started());
        }
        let reuse_policy = target
            .reuse_policy
            .ok_or_else(|| anyhow!("child initiation {} has no reuse policy", event.event_id))?;
        // The start's own id dedupe (`resolveWorkflowIDReusePolicy`,
        // `service/history/api/workflow_id_dedup.go` @ v1.31.0), answered here
        // so a refusal becomes the parent's failure cause. Looking the id up
        // starts an owed successor first, so a continued-as-new chain is
        // judged by its current run.
        if let Some((_, current)) = self
            .current(target.namespace_id, &target.child_workflow_id)
            .await?
        {
            let denied = current.is_open()
                || match reuse_policy {
                    WorkflowIdReusePolicy::RejectDuplicate => true,
                    WorkflowIdReusePolicy::AllowDuplicateFailedOnly => !matches!(
                        current.status,
                        ExecutionStatus::Failed
                            | ExecutionStatus::Cancelled
                            | ExecutionStatus::Terminated
                            | ExecutionStatus::TimedOut
                    ),
                    _ => false,
                };
            if denied {
                return Ok(failed(WORKFLOW_ALREADY_EXISTS));
            }
        }
        let start = child::start_request(source, event, seed, now)
            .ok_or_else(|| anyhow!("child initiation {} cannot start", event.event_id))?;
        match Box::pin(self.start_indexed(start, None)).await? {
            StartWorkflowResult::Started { .. } | StartWorkflowResult::Deduped { .. } => {
                self.verify_child(source, event.event_id, child).await?;
                Ok(started())
            }
            // Another start took the id between the look-up and this start;
            // the next attempt finds it and fails the child.
            other => bail!("a child start lost its workflow id: {other:?}"),
        }
    }

    /// Check that the run at `child` is the child the parent `source`
    /// initiated at `initiated`, before the parent records it as started (the
    /// existing runtime's `verify_child_start`).
    async fn verify_child(
        &self,
        source: &WorkflowState,
        initiated: i64,
        child: RunKey,
    ) -> Result<()> {
        let key = self.key_of(child)?;
        let state = self
            .read(&key, |c| c.state())
            .await?
            .ok_or_else(|| anyhow!("child run {:?} has no state yet", child.0))?;
        if state.parent_run_key != Some(source.run_key)
            || state.parent_initiated_event_id != initiated
        {
            bail!(
                "run {:?} is not the child initiated at event {initiated} of {:?}",
                child.0,
                source.run_key.0
            );
        }
        Ok(())
    }

    /// Let the child initiated at `initiated` schedule its first workflow task,
    /// now that the parent's `ChildWorkflowExecutionStarted` is durable
    /// (`createFirstWorkflowTask`, `transfer_queue_active_task_executor.go:
    /// 838-860` @ v1.31.0). A child that is closed, or released already (a
    /// cancel request releases it too), needs nothing. Then the parent forgets
    /// the release; a closed parent cannot, and needs not: the child shows it.
    pub(super) async fn release_child(&self, source: &ExecutionKey, initiated: i64) -> Result<()> {
        let effect = CrossRunEffect::ReleaseChild {
            initiated_event_id: initiated,
        };
        let owed = self
            .read(source, |c| {
                if !c.owes(&effect) {
                    return Ok(None);
                }
                let Some(state) = c.state()? else {
                    return Ok(None);
                };
                let release = state
                    .outbound
                    .as_ref()
                    .and_then(|outbound| outbound.child_releases.get(&initiated))
                    .cloned();
                Ok(release.map(|release| (state.run_key, release)))
            })
            .await?;
        let Some((parent, release)) = owed else {
            return Ok(());
        };
        let parent_started_event_id = release
            .parent_started_event_id
            .ok_or_else(|| anyhow!("child release {initiated} has no started event"))?;
        let child = RunKey::derive(
            release.namespace_id,
            &release.workflow_id,
            release.child_run_id,
        );
        if self.owns_run(child) {
            let key = self.key_of(child)?;
            let gated = self
                .read(&key, |c| {
                    Ok(c.state()?.is_some_and(|state| {
                        state.is_open()
                            && state
                                .outbound
                                .as_ref()
                                .and_then(|outbound| outbound.child_gate.as_ref())
                                .is_some_and(|gate| !gate.released)
                    }))
                })
                .await?;
            if gated {
                let command = Command::ParentChildStartRecorded(ParentChildStartRecordedRequest {
                    parent_run_key: parent,
                    initiating_event: initiated,
                    first_child_run_id: release.child_run_id,
                    parent_started_event_id,
                    now: OffsetDateTime::now_utc(),
                });
                match self.apply(&key, command).await {
                    Ok(_) => {}
                    Err(error) if refused_as_closed(&error) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        let forgot = self
            .transition(
                source,
                |c, ctx| {
                    c.forget_child_release(initiated, ctx)
                        .map_err(WorkflowError::Chasm)
                },
                |_| Ok(()),
            )
            .await;
        match forgot {
            Err(error) if !refused_as_closed(&error) => Err(error),
            _ => Ok(()),
        }
    }

    /// Report the closed child at `source` to its parent: v1.31.0's
    /// `processCloseExecution` (`transfer_queue_active_task_executor.go:347-483`
    /// @ v1.31.0) records the child's close on a running parent that still
    /// holds it pending. A closed parent, or one that holds another child under
    /// the same workflow id, needs nothing.
    pub(super) async fn report_child_result(&self, source: &ExecutionKey) -> Result<()> {
        let owed = self
            .read(source, |c| {
                if !c.owes(&CrossRunEffect::ChildResult) {
                    return Ok(None);
                }
                let Some(state) = c.state()? else {
                    return Ok(None);
                };
                let close = c
                    .history()?
                    .into_iter()
                    .rev()
                    .map(|(event, _)| event)
                    .find(|event| child::continues(&event.kind).is_some());
                Ok(close.map(|close| (state, close)))
            })
            .await?;
        let Some((child, close)) = owed else {
            return Ok(());
        };
        let Some(parent) = child.parent_run_key.filter(|parent| self.owns_run(*parent)) else {
            return Ok(());
        };
        let parent_key = self.key_of(parent)?;
        let pending = self
            .read(&parent_key, |c| {
                Ok(c.state()?
                    .filter(WorkflowState::is_open)
                    .and_then(|state| state.children.get(&child.workflow_id).cloned()))
            })
            .await?;
        let first_run = child.first_execution_run_id.unwrap_or(child.run_id);
        let Some(pending) = pending.filter(|pending| {
            pending.namespace_id == child.namespace_id
                && pending.initiated_event_id == child.parent_initiated_event_id
                && pending.child_run_id.is_none_or(|run| run == first_run)
        }) else {
            return Ok(());
        };
        let command =
            child::result_command(&child, &close, OffsetDateTime::now_utc()).ok_or_else(|| {
                anyhow!(
                    "event {} does not end child {}",
                    close.event_id,
                    pending.child_workflow_id.0
                )
            })?;
        self.record_on_source(parent, command).await
    }

    /// Apply a closed parent's close policy to one of its started children:
    /// v1.31.0's `applyParentClosePolicy`
    /// (`transfer_queue_active_task_executor.go:1846-1920` @ v1.31.0)
    /// terminates or cancels the current run of the child's chain, and only if
    /// it is still that parent's child (`FirstExecutionRunId`,
    /// `ChildWorkflowOnly`). A child closed already needs nothing.
    pub(super) async fn apply_parent_close(
        &self,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
    ) -> Result<()> {
        let CrossRunEffect::ParentClose {
            namespace_id,
            child_workflow_id,
            child_run_id,
            terminate,
        } = effect
        else {
            bail!("{effect:?} is not a parent close policy");
        };
        let parent = self
            .read(
                source,
                |c| {
                    if c.owes(effect) { c.state() } else { Ok(None) }
                },
            )
            .await?;
        let Some(parent) = parent else {
            return Ok(());
        };
        let Some((_, child)) = self.current(*namespace_id, child_workflow_id).await? else {
            return Ok(());
        };
        if !child.is_open()
            || child.parent_run_key != Some(parent.run_key)
            || child.first_execution_run_id.unwrap_or(child.run_id) != *child_run_id
        {
            return Ok(());
        }
        let now = OffsetDateTime::now_utc();
        let request = internal_request(
            format!(
                "parent-close:{:?}:{}:{}",
                parent.run_key.0, child_workflow_id.0, child_run_id.0
            ),
            now,
        );
        let outcome = if *terminate {
            self.terminate(
                child.run_key,
                TerminateRequest {
                    reason: "by parent close policy".into(),
                    details: None,
                    identity: HISTORY_SERVICE.into(),
                    links: Vec::new(),
                    request,
                    now,
                },
            )
            .await
        } else {
            self.request_cancel(
                child.run_key,
                CancelRequest {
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
                },
            )
            .await
        };
        match outcome {
            Err(error) if !refused_as_closed(&error) => Err(error),
            _ => Ok(()),
        }
    }
}
